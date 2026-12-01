"""Engine admission for one committed round-trip claim."""

import math
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.service import _StrategyOrderProvenance
from snapper.application.oneshot_roundtrip.records import AdmissionResult
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.partitioning import ShardOwnership
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import TradeCommand
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import SignalData
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Fill
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import fill_command
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_strategy import _bind
from tests.application.oneshot_roundtrip.test_strategy import _strategy
from tests.application.oneshot_roundtrip.test_strategy import _tick


def _policy() -> LiveStrategyOrderPolicy:
    """Return the fixture cap pinned to the one-shot registry name."""
    return LiveStrategyOrderPolicy(NAME, WALLET, OPERATOR, QUANTITY, "oneshot_roundtrip")


def _engine(
    repo: SQLAlchemyRepository,
    wallet: str = WALLET,
    ownership: ShardOwnership | None = None,
) -> TradingEngineService:
    """Build a live engine over the fixture repository."""
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = SequenceTracker()
    return TradingEngineService(
        INSTRUMENT,
        publisher,
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=wallet,
        operator_public_id=OPERATOR,
        repository=repo,
        outbox=MagicMock(spec=OutboxDispatcher),
        ownership=ownership,
        instrument_specs={
            INSTRUMENT: {
                "public_id": "instrument",
                "lot_size": 1e-8,
                "quantity_unit": "base_asset",
                "native_order_quantity_unit": "base_asset",
            }
        },
    )


def _unowned() -> ShardOwnership:
    """Return a shard owner that does not own the fixture wallet."""
    key = shard_key()
    for instance in range(8):
        owner = ShardOwnership(instance, 8)
        if not owner.owns(key):
            return owner
    raise AssertionError("fixture shard has no foreign owner")


def test_oneshot_close_requires_a_venue_lot(repo: SQLAlchemyRepository) -> None:
    """Use a certified lot to remove decimal representation noise from close sizing.

    Given: The float-backed position is one representable value below the pinned long.
    When: The one-shot strategy requests a flat position.
    Then: The entire exact lot is prepared only when the venue lot is known.
    """
    engine = _engine(repo)
    engine.position_qty = math.nextafter(float(QUANTITY), 0.0)
    prepared = engine.prepare_desired_units(0.0, 100.0, _policy())
    assert prepared is not None and isinstance(prepared.quantity, _LiveQuantity)
    assert prepared.quantity.exact == QUANTITY
    engine.instrument_specs[INSTRUMENT].pop("lot_size")
    assert engine.prepare_desired_units(0.0, 100.0, _policy()) is None


async def _instrument(repo: SQLAlchemyRepository) -> str:
    """Return the seeded instrument id."""
    async with repo.session() as session:
        found = await session.scalar(select(Instrument.public_id))
    assert isinstance(found, str)
    return found


async def _commands(repo: SQLAlchemyRepository) -> int:
    """Count logical trade commands."""
    async with repo.session() as session:
        found = await session.scalar(select(func.count(func.distinct(TradeCommand.public_id))))
    return int(found or 0)


async def _submit(
    engine: TradingEngineService, signal: SignalData, target: float, position: float
) -> str | None:
    """Submit one signal after clearing local engine intent."""
    engine.order_in_flight = False
    engine.pending_client_order_id = None
    engine.position_qty = position
    return await engine.execute_desired_units(
        target,
        100.0,
        policy=_policy(),
        signal_public_id=signal.public_id,
        signal_side=signal.side,
        signal_strength=signal.strength,
        origin="live",
    )


async def test_send_order_refuses_a_missing_journal(repo: SQLAlchemyRepository) -> None:
    """A one-shot policy without a claim does not insert a command.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A one-shot policy without a claim does not insert a command.
    """
    engine = _engine(repo)
    called = False

    async def capture(side: str, quantity: float, price: float, options: object) -> None:
        nonlocal called
        del side, quantity, price, options
        called = True
        return None

    engine._dispatch_oneshot_order = capture
    assert await engine._send_order("buy", float(QUANTITY), 100.0, "buy", policy=_policy()) is None
    assert called is True
    assert (
        await engine.execute_desired_units(
            float(QUANTITY),
            100.0,
            policy=_policy(),
            signal_public_id=str(uuid7()),
            signal_side="buy",
            signal_strength=float(QUANTITY),
        )
        is None
    )
    assert await _commands(repo) == 0
    identity = engine._oneshot_command_identity()
    assert identity.sequence_id >= 1


async def test_dispatch_refuses_incomplete_admission(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing scope, a lost claim, and an empty command id publish nothing.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Missing scope, a lost claim, and an empty command id publish nothing.
    """
    engine = _engine(repo)
    assert await engine._dispatch_oneshot_order("buy", float(QUANTITY), 100.0, {}) is None
    engine._repository = None
    assert (
        await engine._dispatch_oneshot_order("buy", float(QUANTITY), 100.0, {"policy": _policy()})
        is None
    )
    empty = _engine(repo, wallet="")
    assert (
        await empty._dispatch_oneshot_order("buy", float(QUANTITY), 100.0, {"policy": _policy()})
        is None
    )
    present = _engine(repo)
    assert await present._admit_oneshot_order("buy", float(QUANTITY), 100.0, {}, None) is None
    present._repository = None
    assert (
        await present._admit_oneshot_order(
            "buy", float(QUANTITY), 100.0, {"policy": _policy()}, None
        )
        is None
    )
    quoted = _engine(repo)
    assert await quoted._quote_oneshot_notional("buy", float(QUANTITY), _policy()) is None

    @asynccontextmanager
    async def guard(submission: object) -> object:
        del submission
        yield type("Guard", (), {"submitted_notional_usd": 12.5})()

    enforcer = MagicMock()
    enforcer.guard_service_principal = guard
    quoted._caps_enforcer = enforcer
    assert await quoted._quote_oneshot_notional("buy", float(QUANTITY), _policy()) == 12.5
    captured: dict[str, object] = {}

    async def remember(repository: object, admission: object) -> AdmissionResult:
        del repository
        captured["strength"] = admission.strength
        captured["side"] = admission.side
        return AdmissionResult(False, None)

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.admit_oneshot", remember)
    await _engine(repo)._admit_oneshot_order(
        "buy",
        float(QUANTITY),
        100.0,
        {"policy": _policy(), "provenance": _StrategyOrderProvenance()},
        None,
    )
    assert captured["side"] == ""
    assert isinstance(captured["strength"], float) and math.isnan(captured["strength"])
    scripted = [
        None,
        AdmissionResult(False, None),
        AdmissionResult(True, None),
        AdmissionResult(True, "client-only", None),
        AdmissionResult(True, "client", "command"),
        AdmissionResult(True, "client-2", "command-2"),
    ]

    async def script(repository: object, admission: object) -> AdmissionResult | None:
        del repository, admission
        return scripted.pop(0)

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.admit_oneshot", script)
    routed = _engine(repo)
    for _ in range(4):
        assert (
            await routed._dispatch_oneshot_order(
                "buy", float(QUANTITY), 100.0, {"policy": _policy()}
            )
            is None
        )
    routed._outbox = None
    quiet = await routed._dispatch_oneshot_order(
        "buy", float(QUANTITY), 100.0, {"policy": _policy()}
    )
    assert quiet is not None and quiet.command_public_id == "command"
    notified = _engine(repo)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.admit_oneshot", script)
    sent = await notified._dispatch_oneshot_order(
        "buy", float(QUANTITY), 100.0, {"policy": _policy()}
    )
    assert sent is not None and notified._outbox is not None
    notified._outbox.notify.assert_called_once()


async def test_foreign_shard_and_store_error_place_no_order(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A foreign shard and a store error leave the claim without a command.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A foreign shard and a store error leave the claim without a command.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    engine = _engine(repo, ownership=_unowned())
    assert (
        await engine.execute_desired_units(
            float(QUANTITY),
            100.0,
            policy=_policy(),
            signal_public_id=claimed.envelope.public_id,
            signal_side="buy",
            signal_strength=float(QUANTITY),
        )
        is None
    )
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is None

    async def down(repository: object, admission: object) -> AdmissionResult:
        del repository, admission
        raise RoundtripStoreError("down")

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.admit_oneshot", down)
    owned = _engine(repo)
    assert (
        await owned._dispatch_oneshot_order("buy", float(QUANTITY), 100.0, {"policy": _policy()})
        is None
    )


async def test_strategy_round_trip_ends_flat(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The strategy publishes each leg and the engine admits it once.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The strategy publishes each leg and the engine admits it once.
    """
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    monkeypatch.setattr(
        "snapper.strategies.oneshot_roundtrip.datetime", SimpleNamespace(now=lambda _tz: NOW)
    )
    strategy._clock = lambda: NOW + timedelta(seconds=2)
    sent: list[SignalData] = []

    async def send(topic: str, payload: SignalData) -> None:
        del topic
        sent.append(payload)

    publisher = type("Publisher", (), {"tracker": SequenceTracker()})()
    publisher.send = send
    strategy.msg_publisher = publisher
    await strategy.on_tick(INSTRUMENT, _tick(NOW))
    await strategy._poll_once()
    assert sent and sent[0].strength == float(QUANTITY)
    engine = _engine(repo)
    buy = await _submit(engine, sent[0], float(QUANTITY), 0.0)
    assert buy is not None
    buy_client = engine.pending_client_order_id
    assert await _submit(engine, sent[0], float(QUANTITY), 0.0) is None
    assert await _commands(repo) == 1
    instrument_id = await _instrument(repo)
    assert isinstance(buy_client, str)
    event_id = await fill_command(repo, buy, buy_client, instrument_id, Fill("buy"))
    await set_position(repo, float(QUANTITY), event_id)
    await strategy._poll_once()
    filled = await journal(repo)
    assert filled is not None
    assert filled.phase == "buy_filled"
    await strategy._poll_once()
    assert sent[-1].strength == 0.0
    sell = await _submit(engine, sent[-1], 0.0, float(QUANTITY))
    assert sell is not None
    sell_client = engine.pending_client_order_id
    assert isinstance(sell_client, str)
    sell_fill = Fill("sell")
    sell_fill.scope_sequence = 2
    sold = await fill_command(repo, sell, sell_client, instrument_id, sell_fill)
    await set_position(repo, 0.0, sold)
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None
    assert finished.phase == "done" and finished.outcome == "success"
    assert await _commands(repo) == 2


async def test_oneshot_buy_ignores_synthetic_zero_cash_and_admits_with_observed_cash(
    repo: SQLAlchemyRepository,
) -> None:
    """Do not drop a one-shot BUY due to synthetic zero checkpoint cash.

    Given: A bootstrapped wallet whose synthetic engine portfolio cash is zero
        while attested observed free EUR covers notional, fee, and buffer.
    When: The engine prepares and executes the claimed one-shot BUY signal.
    Then: The BUY is not dropped by synthetic projection cash and admits one command.
    """
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balances_json = (
            '[{"currency":"EUR","total":10,"free":10,"free_decimal":"10","used":0}]'
        )
        await session.commit()
    claimed = await advance_oneshot(repo, request(Poll(price=80_000.0)))
    assert claimed.envelope is not None
    engine = _engine(repo)
    engine.portfolio.cash = 0.0
    engine.peak_equity = 10_000.0
    command_id = await engine.execute_desired_units(
        float(QUANTITY),
        80_000.0,
        policy=_policy(),
        signal_public_id=claimed.envelope.public_id,
        signal_side="buy",
        signal_strength=float(QUANTITY),
        origin="live",
    )
    assert command_id is not None
    assert await _commands(repo) == 1


async def test_oneshot_buy_fails_closed_when_observed_cash_becomes_insufficient(
    repo: SQLAlchemyRepository,
) -> None:
    """Fail closed with cash-proof incident when observed cash drops before admission.

    Given: A claimed buy where synthetic engine portfolio cash is 10,000 EUR
        but attested observed free EUR drops to 4.80 EUR before admission.
    When: The engine executes the claimed one-shot BUY signal at 80,000 EUR.
    Then: No command is inserted and the journal incidents as cash-proof.
    """
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balances_json = (
            '[{"currency":"EUR","total":10,"free":10,"free_decimal":"10","used":0}]'
        )
        await session.commit()
    claimed = await advance_oneshot(repo, request(Poll(price=80_000.0)))
    assert claimed.envelope is not None
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balances_json = (
            '[{"currency":"EUR","total":4.8,"free":4.8,"free_decimal":"4.80","used":0}]'
        )
        await session.commit()
    engine = _engine(repo)
    engine.portfolio.cash = 10_000.0
    command_id = await engine.execute_desired_units(
        float(QUANTITY),
        80_000.0,
        policy=_policy(),
        signal_public_id=claimed.envelope.public_id,
        signal_side="buy",
        signal_strength=float(QUANTITY),
        origin="live",
    )
    assert command_id is None
    assert await _commands(repo) == 0
    row = await journal(repo)
    assert row is not None and row.phase == "done" and row.outcome == "incident"
    assert row.incident_reason == "cash-proof"
