"""Review fixes for fill identity, pins, fees, and a fresh wallet."""

import asyncio
import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.application.engine.service import TradingEngineService
from snapper.application.oneshot_roundtrip.evidence import refuse_unconfirmed_buy_price
from snapper.application.oneshot_roundtrip.evidence import require_unrotated_submit
from snapper.application.oneshot_roundtrip.records import AdmissionRequest
from snapper.application.oneshot_roundtrip.records import OneshotCredentialRotationError
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade.command_request import order_request_from_command
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import loaded_credential_setting_key
from snapper.data.repository import read_loaded_credential_witness
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.messaging.executors.base import _fee_breakdown_payload
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Fill
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import close_order
from tests.application.oneshot_roundtrip.support import command_identity
from tests.application.oneshot_roundtrip.support import fill_command
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import later
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_engine import _commands
from tests.application.oneshot_roundtrip.test_engine import _engine
from tests.application.oneshot_roundtrip.test_engine import _instrument
from tests.application.oneshot_roundtrip.test_engine import _submit
from tests.application.oneshot_roundtrip.test_strategy import _bind
from tests.application.oneshot_roundtrip.test_strategy import _strategy
from tests.application.oneshot_roundtrip.test_strategy import _tick
from tests.application.oneshot_roundtrip.test_venue_events import guard
from tests.application.oneshot_roundtrip.test_venue_events import guard_fact
from tests.application.oneshot_roundtrip.test_workflow import _admitted_buy
from tests.messaging.executors.test_executor_base import _orphan_trade
from tests.messaging.executors.test_executor_base import _place_with_test_client
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_execution_evidence import _executor

MANUAL = GuardKey(WALLET, EXCHANGE, "manual-order", 0)


def _quantity(raw: str) -> str:
    """Point the enabled process at a different base quantity."""
    config = json.loads(raw)
    config["parameters"]["params"]["quantity"] = 0.00007
    config["parameters"]["max_order_base_qty"] = 0.00007
    return json.dumps(config)


def _disable(raw: str) -> str:
    """Turn the enabled process off."""
    config = json.loads(raw)
    config["enabled"] = False
    return json.dumps(config)


def _rotate(raw: str) -> str:
    """Move the witnessed credential timestamp."""
    payload = json.loads(raw)
    payload[EXCHANGE]["timestamp"] = (NOW + timedelta(seconds=1)).isoformat()
    return json.dumps(payload, sort_keys=True)


def _unnamed_order(instrument_id: str) -> Order:
    """Return a live order that has no client id."""
    return Order(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=9,
        timestamp=NOW,
        instrument_public_id=instrument_id,
        mode="live",
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        client_order_id=None,
        created_at=NOW,
        side="buy",
        order_type="market",
        size=float(QUANTITY),
        status="open",
        filled_size=0.0,
    )


def _unnamed_event() -> VenueEvent:
    """Return a live venue event with no command id and no client id."""
    return VenueEvent(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=9,
        timestamp=NOW,
        event_type="order_open",
        shard_key=shard_key(),
        wallet_public_id=WALLET,
        command_public_id=None,
        exchange=EXCHANGE,
        instrument=INSTRUMENT,
        mode="live",
        client_order_id=None,
        status="open",
        received_at=NOW,
        liquidity_role="unknown",
    )


def _record(sent: list[SignalData]) -> Callable[[str, SignalData], object]:
    """Return a publisher callback that stores payloads."""

    async def send(topic: str, payload: SignalData) -> None:
        del topic
        sent.append(payload)

    return send


def _publisher(send: object) -> object:
    """Return a publisher double with a real sequence tracker."""
    publisher = type("Publisher", (), {"tracker": SequenceTracker()})()
    publisher.send = send
    return publisher


async def _rewrite(repo: SQLAlchemyRepository, key: str, mutate: Callable[[str], str]) -> None:
    """Replace one open setting value."""
    async with repo.session() as session:
        row = await session.scalar(
            select(Setting).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
        )
        assert row is not None
        row.value = mutate(row.value)
        await session.commit()


async def _cover(repo: SQLAlchemyRepository) -> None:
    """Move the checkpoint watermark to the newest venue event."""
    async with repo.session() as session:
        newest = await session.scalar(select(func.max(VenueEvent.id)))
    await set_position(repo, float(QUANTITY), 0 if newest is None else int(newest))


async def _close_checkpoint(repo: SQLAlchemyRepository) -> None:
    """Close the seeded checkpoint so the scope looks untouched."""
    async with repo.session() as session:
        row = await session.scalar(select(TradeProjectionCheckpoint))
        assert row is not None
        row.known_to = NOW
        await session.commit()


async def _open_checkpoints(repo: SQLAlchemyRepository) -> int:
    """Count open checkpoint rows."""
    async with repo.session() as session:
        found = await session.scalar(
            select(func.count())
            .select_from(TradeProjectionCheckpoint)
            .where(TradeProjectionCheckpoint.known_to == KNOWN_TO_MAX)
        )
    return int(found or 0)


async def _prove(repo: SQLAlchemyRepository) -> tuple[str, str]:
    """Fill the buy with a production-shaped event and leave the book long."""
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    fill = Fill("buy")
    fill.omit_command_id = True
    event_id = await fill_command(repo, row.buy_command_public_id, client, instrument_id, fill)
    await set_position(repo, float(QUANTITY), event_id)
    filled = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert filled.phase == "buy_filled"
    return client, instrument_id


async def _leg(
    repo: SQLAlchemyRepository,
    engine: TradingEngineService,
    signal: SignalData,
    book: tuple[float, float, str, int],
) -> str:
    """Admit one leg and attach one production-shaped fill."""
    target, position, instrument_id, sequence = book
    command = await _submit(engine, signal, target, position)
    assert command is not None
    client = engine.pending_client_order_id
    assert isinstance(client, str)
    fill = Fill("buy" if target > 0 else "sell")
    fill.omit_command_id = True
    fill.scope_sequence = sequence
    event_id = await fill_command(repo, command, client, instrument_id, fill)
    await set_position(repo, target, event_id)
    return fill.exec_id


async def _ready(
    monkeypatch: pytest.MonkeyPatch, repo: SQLAlchemyRepository, send: object
) -> OneShotRoundtrip:
    """Bind a strategy that has seen one fresh tick."""
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    monkeypatch.setattr(
        "snapper.strategies.oneshot_roundtrip.datetime", SimpleNamespace(now=lambda _tz: NOW)
    )
    strategy._clock = lambda: NOW + timedelta(seconds=2)
    strategy.msg_publisher = _publisher(send)
    await strategy.on_tick(INSTRUMENT, _tick(NOW))
    return strategy


async def _loaded(repo: SQLAlchemyRepository) -> tuple[str, datetime]:
    """Return the credential revision pinned by the journal."""
    row = await journal(repo)
    assert row is not None
    return row.credential_public_id, row.credential_timestamp


def _order_for(client: str) -> OrderRequestData:
    """Return a live order request for one client id."""
    return make_order(
        exchange="kraken",
        instrument=INSTRUMENT,
        mode="live",
        side="buy",
        order_type="market",
        price=None,
        quantity=float(QUANTITY),
        client_order_id=client,
        wallet_public_id=WALLET,
    )


async def test_managed_round_trip_matches_executor_fills(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The strategy and engine finish flat on fills that omit the command id.

    Given: A fresh price and a publisher.
    When: Each leg fills through the engine with the executor's event shape.
    Then: Two commands exist, the book is flat, and the buy stores the exec id.
    """
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, _record(sent))
    await strategy._poll_once()
    engine = _engine(repo)
    instrument_id = await _instrument(repo)
    buy = await _leg(repo, engine, sent[0], (float(QUANTITY), 0.0, instrument_id, 1))
    await strategy._poll_once()
    await strategy._poll_once()
    await _leg(repo, engine, sent[-1], (0.0, float(QUANTITY), instrument_id, 2))
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.phase == "done" and finished.outcome == "success"
    assert finished.buy_execution_public_id == buy
    assert await _commands(repo) == 2
    async with repo.session() as session:
        events = list((await session.scalars(select(VenueEvent))).all())
    assert events
    assert all(event.command_public_id is None for event in events)
    assert all(event.event_type == "fill_observed" and event.exec_id for event in events)


def _distinct(signal: str, sequence: int) -> AdmissionRequest:
    """Return an admission whose command identity is unique."""
    chosen = Admit()
    chosen.identity = lambda sequence=sequence: command_identity(sequence)
    return admission(signal, chosen)


async def test_two_sqlite_admissions_insert_one_command(repo: SQLAlchemyRepository) -> None:
    """Concurrent admissions on two SQLite connections insert one command.

    Given: One committed buy claim and two repository connections.
    When: Both admissions run together.
    Then: Both are handled and exactly one trade command exists.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    other = SQLAlchemyRepository(repo.db_url)
    try:
        signal = claimed.envelope.public_id
        results = await asyncio.gather(
            admit_oneshot(repo, _distinct(signal, 1)),
            admit_oneshot(other, _distinct(signal, 2)),
        )
    finally:
        await other.engine.dispose()
    assert all(item.handled for item in results)
    assert len([item for item in results if item.client_order_id is not None]) == 1
    assert await _commands(repo) == 1


async def test_credential_rotation_between_legs_is_an_incident(
    repo: SQLAlchemyRepository,
) -> None:
    """A new loaded revision after the buy stops the exit.

    Given: A filled buy pinned to the original witness.
    When: The witness timestamp changes before the sell is claimed.
    Then: The journal is a credential incident and no sell command exists.
    """
    await _prove(repo)
    await _rewrite(repo, loaded_credential_setting_key(WALLET), _rotate)
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert result.outcome == "incident" and result.envelope is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == "credential"
    assert row.sell_command_public_id is None


async def test_retarget_between_legs_does_not_sell(repo: SQLAlchemyRepository) -> None:
    """A changed quantity does not sell a different scope.

    Given: A filled buy.
    When: The enabled process quantity changes.
    Then: The journal is a retarget incident and no sell command exists.
    """
    await _prove(repo)
    await _rewrite(repo, f"process_{NAME}", _quantity)
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    row = await journal(repo)
    assert result.envelope is None
    assert row is not None and row.incident_reason == "retarget"
    assert row.sell_command_public_id is None


async def test_disable_between_legs_halts(repo: SQLAlchemyRepository) -> None:
    """Disabling the process between legs halts instead of selling.

    Given: A filled buy.
    When: The process is disabled.
    Then: The journal is a halt incident.
    """
    await _prove(repo)
    await _rewrite(repo, f"process_{NAME}", _disable)
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    row = await journal(repo)
    assert result.envelope is None
    assert row is not None and row.incident_reason == "halt"


async def test_clock_after_the_lock_expires_before_insert(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The deadline is read again immediately before the command insert.

    Given: A claim whose deadline is still ahead at the first locked read.
    When: The clock passes the deadline before the insert.
    Then: The journal incidents and no command is stored.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    calls = {"count": 0}

    def clock() -> datetime:
        calls["count"] += 1
        if calls["count"] < 3:
            return NOW
        return later()

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", clock)
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert result.handled is True and result.client_order_id is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == "deadline"
    assert await _commands(repo) == 0


async def test_publish_crash_is_not_retried(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed publish after the claim commits does not publish again.

    Given: A fresh price and a publisher that raises.
    When: The poll claims the buy and the next poll runs.
    Then: The journal stays buy_sent and the second poll sends nothing.
    """

    async def boom(topic: str, payload: SignalData) -> None:
        del topic, payload
        raise RuntimeError("bus down")

    strategy = await _ready(monkeypatch, repo, boom)
    await strategy._poll_once()
    row = await journal(repo)
    assert row is not None and row.phase == "buy_sent"
    sent: list[SignalData] = []
    assert strategy.msg_publisher is not None
    monkeypatch.setattr(strategy.msg_publisher, "send", _record(sent))
    await strategy._poll_once()
    assert sent == []
    assert await _commands(repo) == 0


async def test_publish_without_admission_is_not_repeated(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A published buy is not published again before the engine admits it.

    Given: A committed buy whose publish succeeded.
    When: The engine never admits it and the strategy polls again.
    Then: The phase stays buy_sent, no command exists, and nothing is resent.
    """
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, _record(sent))
    await strategy._poll_once()
    await strategy._poll_once()
    row = await journal(repo)
    assert len(sent) == 1
    assert row is not None and row.phase == "buy_sent"
    assert await _commands(repo) == 0


async def test_stale_price_is_not_published(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Freshness is checked again after the claim, before the publish.

    Given: A price that is fresh when the claim starts.
    When: The clock moves past the age limit before publish.
    Then: The claim records a price-stale incident and the publisher is not called.
    """
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, _record(sent))

    async def age(repository: SQLAlchemyRepository, poll: object) -> object:
        result = await advance_oneshot(repository, poll)
        strategy._clock = lambda: NOW + timedelta(seconds=30)
        return result

    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.advance_oneshot", age)
    await strategy._poll_once()
    assert sent == []
    row = await journal(repo)
    assert row is not None and row.phase == "done" and row.incident_reason == "price-stale"


async def test_split_fills_sum_before_the_buy_is_proven(repo: SQLAlchemyRepository) -> None:
    """Partial executions and fill events prove the buy when they sum exactly.

    Given: An admitted buy.
    When: Two partial executions and two fill events sum to the quantity.
    Then: The buy is proven and the journal stores both execution ids.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    first = Fill("buy", filled=0.00003)
    first.omit_command_id = True
    first.execution_status = "partial"
    await fill_command(repo, row.buy_command_public_id, client, instrument_id, first)
    await close_order(repo, client, status="filled", filled=float(QUANTITY))
    second = str(uuid7())
    await _second_half(repo, client, second)
    await _cover(repo)
    filled = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    stored = await journal(repo)
    assert filled.phase == "buy_filled"
    assert stored is not None and stored.buy_execution_public_id is not None
    assert first.exec_id in stored.buy_execution_public_id
    assert second in stored.buy_execution_public_id


async def _second_half(repo: SQLAlchemyRepository, client: str, exec_id: str) -> None:
    """Attach a second partial execution and fill event to one order."""
    async with repo.session() as session:
        order = await session.scalar(select(Order).where(Order.client_order_id == client))
        assert order is not None
        order_id = order.public_id
    await persist(
        repo,
        Execution(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=2,
            timestamp=NOW,
            order_public_id=order_id,
            wallet_public_id=WALLET,
            exchange=EXCHANGE,
            mode="live",
            scope_sequence=2,
            side="buy",
            status="partial",
            price=100.0,
            size=0.00003,
            fee=0.01,
            fee_asset="EUR",
        ),
        VenueEvent(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=2,
            timestamp=NOW,
            event_type="fill_observed",
            shard_key=shard_key(),
            wallet_public_id=WALLET,
            command_public_id=None,
            exchange=EXCHANGE,
            instrument=INSTRUMENT,
            mode="live",
            client_order_id=client,
            exec_id=exec_id,
            fill_size=0.00003,
            fill_price=100.0,
            fee=0.01,
            fee_asset="EUR",
            payload_json='[{"asset":"EUR","quantity":"0.01"}]',
            side="buy",
            status="filled",
            received_at=NOW,
            liquidity_role="unknown",
        ),
    )


async def test_lagging_checkpoint_waits_until_the_deadline(repo: SQLAlchemyRepository) -> None:
    """A checkpoint behind the fill waits, then the deadline wins.

    Given: A filled order whose checkpoint has not consumed the fill.
    When: The poll runs before the deadline and again after it.
    Then: The journal waits, then finishes as a deadline incident.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    fill = Fill("buy")
    fill.omit_command_id = True
    await fill_command(repo, row.buy_command_public_id, client, instrument_id, fill)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=30))))
    assert waiting.phase == "buy_sent" and waiting.outcome is None
    finished = await advance_oneshot(repo, request(Poll(now=later())))
    stored = await journal(repo)
    assert finished.outcome == "incident"
    assert stored is not None and stored.incident_reason == "deadline"


async def test_foreign_venue_tick_does_not_replace_the_price(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tick for another venue or instrument leaves the pinned price.

    Given: A fresh Kraken price for the output.
    When: A futures tick and another instrument arrive.
    Then: The request still uses the original price.
    """
    strategy = _strategy(monkeypatch)
    started = datetime.now(UTC)
    strategy._clock = lambda: started + timedelta(seconds=2)
    await strategy.on_tick(INSTRUMENT, _tick(started))
    foreign = _tick(started, last=40.0)
    foreign.exchange = ExchangeEnum.KRAKEN_FUTURES
    await strategy.on_tick(INSTRUMENT, foreign)
    other = _tick(started, last=30.0)
    other.instrument = "ETH-EUR"
    await strategy.on_tick(INSTRUMENT, other)
    assert strategy._request().price == 100.0


async def test_base_asset_fee_breakdown_is_an_incident(repo: SQLAlchemyRepository) -> None:
    """A quote fee row plus a base-asset fee stops the buy.

    Given: An admitted buy whose collapsed fee asset is the quote.
    When: The preserved breakdown also charges the base asset.
    Then: The journal is a fee-asset incident.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    fill = Fill("buy", fee_asset="EUR")
    fill.payload_json = json.dumps(
        [{"asset": "EUR", "quantity": "0.01"}, {"asset": "BTC", "quantity": "0.00000001"}],
        sort_keys=True,
    )
    event_id = await fill_command(repo, row.buy_command_public_id, client, instrument_id, fill)
    await set_position(repo, float(QUANTITY), event_id)
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    stored = await journal(repo)
    assert result.outcome == "incident"
    assert stored is not None and stored.incident_reason == "fee-asset"


async def test_unnamed_order_blocks_the_sell(repo: SQLAlchemyRepository) -> None:
    """A live order with no client id blocks the flat exit.

    Given: A filled buy and a current checkpoint.
    When: An open order with no client id is in the scope.
    Then: The sell is not claimed.
    """
    _client, instrument_id = await _prove(repo)
    await persist(repo, _unnamed_order(instrument_id))
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    stored = await journal(repo)
    assert result.envelope is None
    assert stored is not None and stored.incident_reason == "open-order"


async def test_unnamed_venue_event_blocks_sell_admission(repo: SQLAlchemyRepository) -> None:
    """A live venue event with no command id blocks sell admission.

    Given: A committed flat exit and a checkpoint that has consumed the event.
    When: The event has neither a command id nor a client id.
    Then: Admission incidents and inserts no sell command.
    """
    await _prove(repo)
    claimed = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert claimed.envelope is not None
    await persist(repo, _unnamed_event())
    await _cover(repo)
    result = await admit_oneshot(
        repo,
        admission(
            claimed.envelope.public_id,
            Admit(
                now=NOW + timedelta(seconds=6),
                strength=0.0,
                command_side="sell",
                position=float(QUANTITY),
            ),
        ),
    )
    stored = await journal(repo)
    assert result.client_order_id is None
    assert stored is not None and stored.incident_reason == "open-order"
    assert stored.sell_command_public_id is None


async def test_untouched_scope_bootstraps_a_flat_checkpoint(repo: SQLAlchemyRepository) -> None:
    """A fresh wallet with cash proof and no venue history can start.

    Given: The seeded checkpoint is closed and no venue event exists.
    When: The buy claim runs.
    Then: A flat checkpoint and a buy claim are committed.
    """
    await _close_checkpoint(repo)
    result = await advance_oneshot(repo, request())
    assert result.envelope is not None
    assert await _open_checkpoints(repo) == 1
    async with repo.session() as session:
        row = await session.scalar(
            select(TradeProjectionCheckpoint).where(
                TradeProjectionCheckpoint.known_to == KNOWN_TO_MAX
            )
        )
    assert row is not None and row.position_qty == 0.0


async def test_venue_history_without_a_checkpoint_stays_idle(
    repo: SQLAlchemyRepository,
) -> None:
    """Venue history does not become a flat checkpoint by assumption.

    Given: A closed checkpoint and one venue event in the scope.
    When: The buy claim runs.
    Then: The buy waits for a proven position. No journal row and no open checkpoint
        are written.
    """
    await _close_checkpoint(repo)
    await persist(repo, _unnamed_event())
    result = await advance_oneshot(repo, request())
    assert (result.envelope, result.waiting) == (None, "position-unproven")
    assert await journal(repo) is None
    assert await _open_checkpoints(repo) == 0


def _order_event(event_type: str, **values: str | float | None) -> VenueEvent:
    """Return one event of an earlier manual order in the same scope."""
    event = _unnamed_event()
    event.event_type = event_type
    event.client_order_id = MANUAL.client_order_id
    event.exchange_order_id = "OVDHBI-LBZYK-NW2PD5"
    event.status = None
    for name, value in values.items():
        setattr(event, name, value)
    return event


async def test_an_order_that_ended_unfilled_leaves_the_scope_untouched(
    repo: SQLAlchemyRepository,
) -> None:
    """The first round trip can follow a manual order that was cancelled unfilled.

    Given: No checkpoint, and an accepted order that Kraken ended with nothing filled.
    When: The buy claim runs.
    Then: A flat checkpoint and a buy claim are committed.
    """
    await _close_checkpoint(repo)
    await persist(repo, _order_event("order_accepted"))
    await persist(repo, _order_event("order_terminal", status="canceled", cum_fill_size=0.0))
    result = await advance_oneshot(repo, request())
    assert result.envelope is not None
    assert await _open_checkpoints(repo) == 1


@pytest.mark.parametrize(
    "history",
    [
        [("order_accepted", {})],
        [("order_terminal", {"status": "canceled"})],
        [("order_terminal", {"status": "canceled", "cum_fill_size": 0.00002})],
        [
            ("order_terminal", {"status": "canceled", "cum_fill_size": 0.0}),
            ("fill_observed", {"status": "canceled", "fill_size": 0.00002}),
        ],
        [
            ("order_terminal", {"status": "canceled", "cum_fill_size": 0.0}),
            ("order_terminal_quantity", {"status": "canceled", "cum_fill_size": 0.00002}),
        ],
        [
            ("order_accepted", {"exchange_order_id": "another"}),
            ("order_terminal", {"status": "canceled", "cum_fill_size": 0.0}),
        ],
        [("order_terminal", {"status": "canceled", "cum_fill_size": 0.0, "client_order_id": ""})],
        [("order_terminal", {"status": "canceled", "cum_fill_size": 0.0, "client_order_id": None})],
        [("order_terminal", {"status": "canceled", "cum_fill_size": 0.0, "exchange_order_id": ""})],
    ],
    ids=[
        "still-works",
        "quantity-not-proven",
        "partly-filled",
        "late-fill",
        "quantity-corrected",
        "another-order-id",
        "empty-client-id",
        "no-client-id",
        "empty-order-id",
    ],
)
async def test_an_order_without_a_proven_empty_end_keeps_the_scope_touched(
    repo: SQLAlchemyRepository, history: list[tuple[str, dict[str, str | float | None]]]
) -> None:
    """Only a proven end with nothing filled is left out of the venue history.

    Given: No checkpoint, and an earlier order whose empty end isn't proven.
    When: The buy claim runs.
    Then: No journal row and no open checkpoint are written.
    """
    await _close_checkpoint(repo)
    for event_type, values in history:
        await persist(repo, _order_event(event_type, **values))
    result = await advance_oneshot(repo, request())
    assert result.envelope is None
    assert await journal(repo) is None
    assert await _open_checkpoints(repo) == 0


async def _refused_order(repo: SQLAlchemyRepository) -> None:
    """Store a sent order that Kraken refused, with a closed reservation and an open guard."""
    order = {"wallet_id": WALLET, "client_id": MANUAL.client_order_id}
    await persist(repo, LiveWalletReservation(**order, intent={}, upper_eur="1"))
    for fact in ("started", "closed"):
        await persist(repo, LiveWalletReservationFact(**order, fact=fact, recorded_at=NOW))
    await guard(repo, key=MANUAL)
    await persist(repo, _order_event("order_rejected", exchange_order_id=None))


@pytest.mark.parametrize("stored_position", [True, False], ids=["traded-before", "untouched"])
async def test_a_round_trip_can_follow_an_order_that_kraken_refused(
    repo: SQLAlchemyRepository, stored_position: bool
) -> None:
    """One refused order doesn't keep every later run from buying (snapper#919).

    Given: An earlier order that was sent and refused, with or without a stored
        position. Its reservation is closed.
    When: The buy claim runs before and after the order's guard is released.
    Then: The run waits first and buys afterwards.
    """
    if not stored_position:
        await _close_checkpoint(repo)
    await _refused_order(repo)
    waits = await advance_oneshot(repo, request())
    assert waits.envelope is None
    assert waits.waiting == ("open-order" if stored_position else "position-unproven")
    await guard_fact(repo, "released", "owner_reset", MANUAL)
    result = await advance_oneshot(repo, request())
    assert result.envelope is not None
    assert await _open_checkpoints(repo) == 1


async def test_finished_orders_do_not_hold_up_the_sale(repo: SQLAlchemyRepository) -> None:
    """The run sells its Bitcoin although other orders ended after its purchase.

    Given: A proven buy, then a refused order that is settled and a cancelled one that
        ended unfilled. The stored position doesn't cover their events.
    When: The sell is claimed and admitted.
    Then: Snapper creates the sell command.
    """
    await _prove(repo)
    await _refused_order(repo)
    await guard_fact(repo, "released", "owner_reset", MANUAL)
    other: dict[str, str | float | None] = {"client_order_id": "cancelled-order"}
    await persist(repo, _order_event("order_accepted", **other))
    empty: dict[str, str | float | None] = {"status": "canceled", "cum_fill_size": 0.0}
    await persist(repo, _order_event("order_terminal", **other, **empty))
    later_on = NOW + timedelta(seconds=6)
    claimed = await advance_oneshot(repo, request(Poll(now=later_on)))
    assert claimed.envelope is not None
    exit_order = Admit(now=later_on, strength=0.0, command_side="sell", position=float(QUANTITY))
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id, exit_order))
    stored = await journal(repo)
    assert stored is not None and stored.incident_reason is None
    assert result.client_order_id is not None
    assert stored.sell_command_public_id is not None


async def test_submit_rechecks_the_loaded_revision(repo: SQLAlchemyRepository) -> None:
    """Venue submit incidents when the loaded revision no longer matches.

    Given: An admitted buy pinned to the witness.
    When: Submit runs with the pinned revision and then with another one.
    Then: The first call returns and the second incidents the journal.
    """
    client, _instrument_id = await _prove(repo)
    pinned = await _loaded(repo)
    assert await _submit_guard(repo, client, pinned)
    assert (await journal(repo)) is not None
    with pytest.raises(OneshotCredentialRotationError):
        await _submit_guard(repo, client, (pinned[0], NOW + timedelta(seconds=5)))
    stored = await journal(repo)
    assert stored is not None and stored.phase == "done" and stored.incident_reason == "credential"
    with pytest.raises(OneshotCredentialRotationError, match="terminal"):
        await _submit_guard(repo, client, pinned)
    assert not await _submit_guard(repo, "missing-client", None)


async def test_submit_ignores_a_command_outside_the_journal(repo: SQLAlchemyRepository) -> None:
    """A command that is not on an open journal is not incidented.

    Given: An admitted buy whose command id is removed from the journal.
    When: Submit runs for that client id.
    Then: The call returns and the phase stays buy_sent.
    """
    client, _instrument_id = await _admitted_buy(repo)
    async with repo.session() as session:
        current = await session.scalar(
            select(OneshotRoundtripJournal).where(OneshotRoundtripJournal.strategy_name == NAME)
        )
        assert current is not None
        current.buy_command_public_id = str(uuid7())
        await session.commit()
    assert not await _submit_guard(repo, client, None)
    stored = await journal(repo)
    assert stored is not None and stored.phase == "buy_sent"


async def _submit_guard(
    repo: SQLAlchemyRepository, client: str, loaded: tuple[str, datetime] | None
) -> bool:
    """Run the CREATE boundary as the scoped fixture executor."""
    return await require_unrotated_submit(
        repo, client, loaded, wallet_public_id=WALLET, exchange=EXCHANGE
    )


async def _duplicate_create_attempts(
    repo: SQLAlchemyRepository, client: str, scopes: tuple[tuple[str, str, str], ...]
) -> str:
    """Add current commands sharing a client ID and return the real CREATE ID."""
    async with repo.session() as session:
        original = await session.scalar(
            select(TradeCommand).where(
                TradeCommand.client_order_id == client, TradeCommand.known_to == KNOWN_TO_MAX
            )
        )
        assert original is not None
        values = {
            column.key: getattr(original, column.key)
            for column in TradeCommand.__table__.columns
            if column.key not in {"id", "public_id", "idempotency_key"}
        }
        for exchange, wallet, kind in scopes:
            session.add(
                TradeCommand(
                    **(
                        values
                        | {
                            "public_id": str(uuid7()),
                            "exchange": exchange,
                            "wallet_public_id": wallet,
                            "command_type": kind,
                        }
                    )
                )
            )
        await session.commit()
        return original.public_id


async def test_rotation_guard_looks_past_cancel_and_other_scopes(
    repo: SQLAlchemyRepository,
) -> None:
    """A same-ID CANCEL or cross-scope command cannot hide the journal's CREATE.

    Given: A journaled CREATE and earlier current rows sharing its client ID.
    When: The executor checks the right revision, then loses the loaded revision and retries.
    Then: The matching CREATE permits the first check and the terminal journal refuses retries.
    """
    client, _instrument_id = await _admitted_buy(repo)
    command = await _duplicate_create_attempts(
        repo,
        client,
        (
            ("kraken_futures", WALLET, "create"),
            (EXCHANGE, str(uuid7()), "create"),
            (EXCHANGE, WALLET, "cancel"),
        ),
    )
    await repo.update_trade_command_status(
        command, "filled", NOW + timedelta(seconds=1), str(uuid7()), 10
    )
    pinned = await _loaded(repo)
    assert await _submit_guard(repo, client, pinned)
    with pytest.raises(OneshotCredentialRotationError):
        await _submit_guard(repo, client, None)
    with pytest.raises(OneshotCredentialRotationError, match="terminal"):
        await _submit_guard(repo, client, pinned)


async def test_multiple_current_creates_hold_dispatch(repo: SQLAlchemyRepository) -> None:
    """Competing CREATE rows hold dispatch.

    Given: Two active CREATE rows in the exact wallet and exchange with the same client ID.
    When: The executor checks which command owns the journal pin.
    Then: The guard reports durable command ambiguity.
    """
    client, _instrument_id = await _admitted_buy(repo)
    await _duplicate_create_attempts(repo, client, ((EXCHANGE, WALLET, "create"),))
    with pytest.raises(TradeCommandMaterialUnavailableError, match="ambiguous_durable_create"):
        await _submit_guard(repo, client, await _loaded(repo))


async def test_executor_submit_uses_the_loaded_revision(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The executor sends only while its loaded revision matches the pin.

    Given: An admitted buy and the executor's loaded credential.
    When: Live submit runs, then the loaded timestamp changes.
    Then: The first call reaches the venue and the second does not.
    """
    client, _instrument_id = await _admitted_buy(repo)
    public_id, stamp = await _loaded(repo)
    executor = _executor(repo)
    executor.wallet_public_id = WALLET
    executor._credential_version = CredentialVersion(
        public_id, WALLET, EXCHANGE, "api_key_secret", stamp
    )
    created = AsyncMock(
        return_value=SimpleNamespace(id="venue-1", db_order_id=None, db_order_public_id=None)
    )
    assert executor.exchange_client is not None
    monkeypatch.setattr(executor.exchange_client, "create_order", created)
    monkeypatch.setattr(
        executor, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
    )

    async def allow(order: object) -> None:
        del order

    monkeypatch.setattr(executor, "_require_consistent_command_material", allow)
    monkeypatch.setattr(
        "snapper.messaging.executors.base.product_execution_refusal", lambda *_args: None
    )
    assert await executor._execute_live_order(_order_for(client)) == "venue-1"
    executor._credential_version = CredentialVersion(
        public_id, WALLET, EXCHANGE, "api_key_secret", NOW + timedelta(seconds=9)
    )
    with pytest.raises(OneshotCredentialRotationError):
        await executor._execute_live_order(_order_for(client))
    executor._credential_version = CredentialVersion(
        public_id, WALLET, EXCHANGE, "api_key_secret", stamp
    )
    with pytest.raises(OneshotCredentialRotationError, match="terminal"):
        await executor._execute_live_order(_order_for(client))
    created.assert_called_once()
    stored = await journal(repo)
    assert stored is not None and stored.incident_reason == "credential"


@pytest.mark.parametrize("failure", ["none", "journal", "phase", "publish"])
async def test_executor_limit_refusal_fences_redelivery(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """A refused wire price closes the journal before the executor rejects the command.

    Given: The outbox payload derived from an admitted durable one-shot buy.
    When: The adapter cannot preserve its price and the frame may be redelivered.
    Then: A committed incident stops the replay and loss of publication leaves recovery open.
    """
    client, _instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    cmd = await repo.get_trade_command_by_public_id(row.buy_command_public_id, datetime.now(UTC))
    assert cmd is not None
    order = order_request_from_command(cmd)
    assert not await refuse_unconfirmed_buy_price(
        repo, client, wallet_public_id=OPERATOR, exchange=EXCHANGE
    )
    scoped = await journal(repo)
    assert scoped is not None and scoped.phase == "buy_sent"
    executor = _executor(repo)
    executor.wallet_public_id = WALLET
    executor._credential_version = CredentialVersion(
        row.credential_public_id, WALLET, EXCHANGE, "api_key_secret", row.credential_timestamp
    )
    publish = AsyncMock(side_effect=[True, failure != "publish", True])
    create = AsyncMock(side_effect=OrderLimitPriceUnconfirmedError("price increment changed"))
    assert executor.exchange_client is not None
    monkeypatch.setattr(executor.exchange_client, "create_order", create)
    monkeypatch.setattr(
        executor, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
    )
    monkeypatch.setattr(executor, "_publish_order_status", publish)
    monkeypatch.setattr(executor, "_refuse_before_live_submit", AsyncMock(return_value=False))
    monkeypatch.setattr(
        "snapper.messaging.executors.base.product_execution_refusal", lambda *_args: None
    )
    if failure == "journal":
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.evidence._commit_submit_incident",
            AsyncMock(side_effect=RuntimeError("write failed")),
        )
    if failure == "phase":
        monkeypatch.setattr(
            "snapper.messaging.executors.base.refuse_unconfirmed_buy_price",
            AsyncMock(return_value=False),
        )
    await executor._process_order(order)
    assert create.await_args is not None
    sent = create.await_args.args[0]
    assert sent.price == row.buy_limit_price and sent.preserve_limit_price and sent.prefer_quote_fee
    stored = await journal(repo)
    assert stored is not None
    if failure in {"journal", "phase"}:
        assert stored.phase == "buy_sent"
        publish.assert_awaited_once_with(order, OrderEventEnum.SUBMITTED)
        assert not await repo.has_venue_event(client, "order_rejected")
    else:
        assert (stored.phase, stored.outcome, stored.incident_reason) == (
            "done",
            "incident",
            "price-limit",
        )
        assert await repo.has_venue_event(client, "order_rejected") == (failure == "none")
        publish.assert_any_await(order, OrderEventEnum.REJECTED, reason=None)
        await executor._process_order(order)
        assert not await refuse_unconfirmed_buy_price(
            repo, client, wallet_public_id=WALLET, exchange=EXCHANGE
        )
        replayed = await journal(repo)
        assert replayed is not None and replayed.updated_at == stored.updated_at
    create.assert_awaited_once()


async def test_executor_limit_refusal_without_journal_repository(
    repo: SQLAlchemyRepository,
) -> None:
    """Keep a price refusal unconfirmed when the journal cannot accept its proof.

    Given: A submit adapter that reports a local price refusal without a journal repository.
    When: The executor asks for a durable disposition of that one-shot refusal.
    Then: The original refusal is chained to the command-material error.
    """
    executor = _executor(repo)
    executor.repository = None
    error = OrderLimitPriceUnconfirmedError("price increment changed")
    request = ExchangeOrderRequest(
        symbol=INSTRUMENT,
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=float(QUANTITY),
        price=100,
        client_order_id="price-refused",
        preserve_limit_price=True,
    )
    with pytest.raises(
        TradeCommandMaterialUnavailableError, match="oneshot_limit_refusal_unavailable"
    ) as refusal:
        await executor._record_unconfirmed_limit(request, error)
    assert refusal.value.__cause__ is error


async def test_rotated_submit_does_not_publish_rejected(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Credential rotation is not reported to the venue as a rejection.

    Given: An executor whose live submit raises credential rotation.
    When: The order is processed.
    Then: Submitted may be published and rejected is not.
    """
    executor = _executor(repo)
    published: list[object] = []

    async def answer(*_args: object, **_kwargs: object) -> bool:
        return False

    async def publish(order: object, event: object, reason: str | None = None) -> bool:
        del order, reason
        published.append(event)
        return True

    async def rotated(order: object) -> str:
        del order
        raise OneshotCredentialRotationError("rotated")

    monkeypatch.setattr(executor, "_hold_duplicate_or_inconsistent_submit", answer)
    monkeypatch.setattr(executor, "_reject_if_replay_origin", answer)
    monkeypatch.setattr(executor, "_reject_if_stale", answer)
    monkeypatch.setattr(executor, "_is_live_trading_interlocked", answer)
    monkeypatch.setattr(executor, "_publish_order_status", publish)
    monkeypatch.setattr(executor, "_execute_live_order", rotated)
    monkeypatch.setattr("snapper.messaging.executors.base.is_tradeable", lambda *_args: True)
    await executor._process_order(_order_for("rotate-client"))
    assert OrderEventEnum.REJECTED not in published


async def test_loaded_revision_is_published_and_not_invented(
    repo: SQLAlchemyRepository,
) -> None:
    """Only a real loaded credential version is written as a witness.

    Given: An executor with a mock revision and then a real one.
    When: The witness is published.
    Then: The mock writes nothing and the real revision is readable.
    """
    executor = _executor(repo)
    executor._credential_version = object()
    assert executor.loaded_credential_revision() is None
    await executor._publish_loaded_credential()
    wallet = "00000000-0000-7000-8000-000000000099"
    stamp = NOW + timedelta(minutes=5)
    executor._credential_version = CredentialVersion(
        "00000000-0000-7000-8000-000000000098", wallet, EXCHANGE, "api_key_secret", stamp
    )
    await executor._publish_loaded_credential()
    async with repo.session() as session:
        found = await read_loaded_credential_witness(session, wallet, EXCHANGE)
    assert found is not None and found[1] == stamp
    executor.repository = MagicMock()
    await executor._publish_loaded_credential()


def test_fee_breakdown_keeps_each_asset() -> None:
    """The venue fee list is stored even when the scalar fee collapses.

    Given: An execution with no fees and one with two fee rows.
    When: The payload is built.
    Then: The empty list and both asset quantities are preserved.
    """
    empty = _orphan_trade("order-1", "exec-1", cum_qty=1.0, last_qty=1.0, price=100.0)
    assert _fee_breakdown_payload(empty, 1.0) == "[]"
    charged = replace(
        empty,
        fees=[
            ExecutionFeeBreakdown("EUR", 0.01, "0.010"),
            ExecutionFeeBreakdown("BTC", 0.00001, None),
            ExecutionFeeBreakdown("USD", 0.0, ""),
        ],
    )
    payload = json.loads(_fee_breakdown_payload(charged, 1.0))
    assert payload[0] == {"asset": "EUR", "quantity": "0.010"}
    assert payload[1]["asset"] == "BTC"
    assert payload[1]["quantity"] == format(Decimal(str(0.00001)), "f")
    assert payload[2]["asset"] == "USD"
