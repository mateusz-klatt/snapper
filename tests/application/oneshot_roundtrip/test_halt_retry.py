"""Tests for retryable live halt refusals on one-shot round-trip exits."""

import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.service import _StrategyOrderProvenance
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.oneshot_roundtrip.workflow import refuse_oneshot_signal
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade import live_halt_admission
from snapper.application.trade import live_wallet_admission
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt_sweep import stop_live_trading
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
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
from tests.application.oneshot_roundtrip.support import fill_command
from tests.application.oneshot_roundtrip.support import interrupt_cap_exemption
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import observe_wallet_inventory
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_halt import seed_cap_reduction_exemption


def _policy(cap: Decimal = QUANTITY) -> LiveStrategyOrderPolicy:
    """Build the one-shot live strategy policy for the fixture wallet."""
    return LiveStrategyOrderPolicy(NAME, WALLET, OPERATOR, cap, "oneshot_roundtrip")


async def _real_engine(repo: SQLAlchemyRepository) -> TradingEngineService:
    """Build a live TradingEngineService wired with the real TradingCapsEnforcer."""
    async with repo.session() as session:
        instrument_id = await session.scalar(select(Instrument.public_id))
    assert isinstance(instrument_id, str)
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = SequenceTracker()
    enforcer = TradingCapsEnforcer(repository=repo, pricing=USDConverter(repository=repo))
    return TradingEngineService(
        INSTRUMENT,
        publisher,
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        repository=repo,
        outbox=MagicMock(spec=OutboxDispatcher),
        caps_enforcer=enforcer,
        instrument_specs={
            INSTRUMENT: {
                "public_id": instrument_id,
                "lot_size": 1e-8,
                "quantity_unit": "base_asset",
                "native_order_quantity_unit": "base_asset",
            }
        },
    )


async def _prove_buy(repo: SQLAlchemyRepository) -> None:
    """Run the buy leg to a proven filled long position in the fixture database."""
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.client_order_id is not None
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    async with repo.session() as session:
        instrument_id = await session.scalar(select(Instrument.public_id))
    assert isinstance(instrument_id, str)
    event_id = await fill_command(
        repo,
        row.buy_command_public_id,
        admitted.client_order_id,
        instrument_id,
        Fill("buy"),
    )
    await set_position(repo, float(QUANTITY), event_id)
    async with repo.session() as session:
        session.add(
            Position(
                wallet_public_id=WALLET,
                instrument_public_id=instrument_id,
                mode="live",
                quantity=float(QUANTITY),
                realized_pnl=0.0,
                source_venue_event_id=event_id,
                timestamp=NOW,
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()
    proven = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert proven.phase == "buy_filled"


async def _seed_sibling_sell(repo: SQLAlchemyRepository, client_id: str) -> None:
    """Insert a resting sell command that claims the held lot on the same wallet."""
    now = datetime.now(UTC)
    async with repo.session() as session:
        session.add(
            TradeCommand(
                public_id=str(uuid7()),
                command_type="create",
                shard_key=shard_key(),
                wallet_public_id=WALLET,
                exchange="kraken",
                instrument=INSTRUMENT,
                mode="live",
                strategy_id="sibling",
                client_order_id=client_id,
                venue_client_id=client_id,
                side="sell",
                order_type="limit",
                quantity=float(QUANTITY),
                price=100.0,
                status="accepted",
                created_at=now,
                exchange_order_id=f"venue-{client_id}",
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=now,
            )
        )
        session.add(
            LiveWalletReservation(wallet_id=WALLET, client_id=client_id, intent={}, upper_eur="1")
        )
        await session.flush()
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET,
                client_id=client_id,
                fact="started",
                recorded_at=now,
                detail={
                    "quantity": str(QUANTITY),
                    "account_id": "account",
                    "deadline": now.isoformat(),
                },
            )
        )
        await session.commit()


async def _cancel_sibling(repo: SQLAlchemyRepository, client_id: str) -> None:
    """End the sibling sell as Kraken reports a cancel that executed nothing.

    Store the close fact produced by wallet reconciliation after confirming
    the zero-fill report with an agreeing snapshot pair.
    """
    now = datetime.now(UTC)
    async with repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == client_id)
            .values(status="cancelled", timestamp=now - timedelta(hours=1))
        )
        for fact, detail in (("terminal", {"filled": "0"}), ("closed", {"basis": "snapshot"})):
            session.add(
                LiveWalletReservationFact(
                    wallet_id=WALLET, client_id=client_id, fact=fact, recorded_at=now, detail=detail
                )
            )
        await session.commit()


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize("read_error", [TimeoutError, OSError], ids=["timeout", "transport"])
async def test_oneshot_latch_read_recovers_the_exact_claim_after_connection_loss(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    side: str,
    read_error: type[OSError],
) -> None:
    """Record the halt refusal after an interrupted read invalidates its transaction.

    Given: The one-shot journal owns a buy or sell signal with no command for that leg.
    When: The latch read fails after invalidating the borrowed SQLite connection.
    Then: The buy records the exact incident and the sell can claim a fresh signal.
    """
    now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    selling = side == "sell"
    if selling:
        await _prove_buy(repo)
    claim = await advance_oneshot(repo, request(Poll(now=now)))
    assert claim.envelope is not None
    attempt = admission(
        claim.envelope.public_id,
        Admit(
            now=now,
            command_side=side,
            strength=claim.envelope.strength,
            position=float(QUANTITY) if selling else 0.0,
        ),
    )

    async def interrupted_read(session: AsyncSession) -> None:
        """Invalidate an in-flight database transaction before surfacing a read failure."""
        connection = await session.connection()
        await connection.invalidate()
        raise read_error("interrupted latch read")

    read = AsyncMock(side_effect=interrupted_read)
    with monkeypatch.context() as fault:
        fault.setattr(live_halt_admission, "read_live_halt", read)
        result = await admit_oneshot(repo, attempt)

    read.assert_awaited_once()
    assert result.handled and result.command_public_id is None
    row = await journal(repo)
    assert row is not None
    assert row.phase == ("buy_filled" if selling else "done")
    assert row.incident_reason == (None if selling else LIVE_HALT_STATE_UNAVAILABLE)
    assert row.outcome == (None if selling else "incident")
    assert row.sell_signal_public_id is None
    assert row.sell_command_public_id is None
    async with repo.session() as session:
        sides = (
            await session.scalars(
                select(TradeCommand.side).where(TradeCommand.known_to == KNOWN_TO_MAX)
            )
        ).all()
    assert sides == (["buy"] if selling else [])
    if selling:
        retried = await advance_oneshot(repo, request(Poll(now=now)))
        assert retried.envelope is not None and retried.phase == "sell_sent"
        assert retried.envelope.public_id != claim.envelope.public_id


async def _record_stale_inventory(repo: SQLAlchemyRepository) -> None:
    """Make the last account read older than the admission allows."""
    async with repo.live_wallet_writer(WALLET) as session:
        store = await LiveWalletStore.open(session, WALLET)
        requested_at = datetime.now(UTC) - timedelta(seconds=120)
        evidence = WalletEvidence({"BTC": QUANTITY}, {})
        store.record_snapshot(requested_at, WalletSnapshot(requested_at, ACCOUNT_A, evidence))
        await session.commit()


async def _interrupt_reservation(_repo: SQLAlchemyRepository, store: LiveWalletStore) -> None:
    """Break the admission transaction as a timed out database read does."""
    connection = await store.session.connection()
    await connection.invalidate()
    raise TimeoutError("interrupted wallet read")


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize("interrupted", [False, True], ids=["stale", "interrupted"])
async def test_oneshot_sell_waits_for_wallet_evidence(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, side: str, interrupted: bool
) -> None:
    """Sell at a later poll when the wallet could not be proven at first.

    Given: A claimed buy or sell, and account evidence that is stale or whose read breaks
        the transaction.
    When: The claimed leg is admitted, and the sell is polled again after a fresh read.
    Then: The buy ends as an incident, and the sell returns to the poll and commits once.
    """
    now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    selling = side == "sell"
    if selling:
        await _prove_buy(repo)
    claim = await advance_oneshot(repo, request(Poll(now=now)))
    assert claim.envelope is not None
    terms = Admit(
        now=now,
        command_side=side,
        strength=claim.envelope.strength,
        position=float(QUANTITY) if selling else 0.0,
    )
    with monkeypatch.context() as broken:
        if interrupted:
            broken.setattr(
                live_wallet_admission,
                "reserve_wallet_order",
                lambda repository, store, *_: _interrupt_reservation(repository, store),
            )
        else:
            await _record_stale_inventory(repo)
        refused = await admit_oneshot(repo, admission(claim.envelope.public_id, terms))

    assert refused.handled and refused.command_public_id is None
    row = await journal(repo)
    assert row is not None
    if not selling:
        assert (row.outcome, row.incident_reason) == ("incident", LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        return
    assert (row.phase, row.outcome, row.sell_signal_public_id) == ("buy_filled", None, None)

    await observe_wallet_inventory(repo, QUANTITY)
    retried = await advance_oneshot(repo, request(Poll(now=now)))
    assert retried.envelope is not None
    sold = await admit_oneshot(repo, admission(retried.envelope.public_id, terms))
    assert sold.command_public_id is not None
    final = await journal(repo)
    assert final is not None and final.sell_command_public_id == sold.command_public_id


@pytest.mark.parametrize("stage", ["order cap", "reservation"])
@pytest.mark.parametrize("side", ["buy", "sell"])
async def test_oneshot_exemption_read_recovers_the_claim_after_connection_loss(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, side: str, stage: str
) -> None:
    """Keep the journal usable when the exemption's read invalidates the transaction.

    Given: A claimed leg that a size cap refuses.
    When: The opt-in read times out after invalidating the admission connection.
    Then: The buy records the cap as its incident and the sell can claim a fresh signal.
    """
    now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    selling = side == "sell"
    if selling:
        await _prove_buy(repo)
    claim = await advance_oneshot(repo, request(Poll(now=now)))
    assert claim.envelope is not None
    attempt = admission(
        claim.envelope.public_id,
        Admit(
            now=now,
            command_side=side,
            strength=claim.envelope.strength,
            position=float(QUANTITY) if selling else 0.0,
        ),
    )

    async def interrupted_read(session: AsyncSession) -> bool:
        """Invalidate the admission transaction before surfacing the timeout."""
        connection = await session.connection()
        await connection.invalidate()
        raise TimeoutError("interrupted opt-in read")

    read = AsyncMock(side_effect=interrupted_read)
    with monkeypatch.context() as fault:
        await interrupt_cap_exemption(repo, fault, stage, read)
        result = await admit_oneshot(repo, attempt)

    read.assert_awaited_once()
    assert result.handled and result.command_public_id is None
    row = await journal(repo)
    assert row is not None
    cap = (
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
        if stage == "order cap"
        else LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
    )
    assert (row.phase, row.outcome, row.incident_reason) == (
        ("buy_filled", None, None) if selling else ("done", "incident", cap)
    )
    assert row.sell_signal_public_id is None and row.sell_command_public_id is None
    if selling:
        retried = await advance_oneshot(repo, request(Poll(now=now)))
        assert retried.envelope is not None and retried.phase == "sell_sent"
        assert retried.envelope.public_id != claim.envelope.public_id


@pytest.mark.asyncio
async def test_oneshot_sell_releases_claim_and_retries_through_real_caps_enforcer(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Release the sell claim on retryable halt refusals from the real caps enforcer.

    Given: A proven one-shot long, a latched halt, and a working sibling sell
        that causes TradingCapsEnforcer to refuse with LIVE_HALT_REDUCTION_UNPROVEN.
    When: TradingEngineService executes the claimed sell, then retries when the
        halt latch is unreadable, and finally executes once the sibling's closed
        wallet reservation proves its cancel executed nothing and the latch is
        readable again.
    Then: Neither retryable refusal records an incident; each returns the journal
        to buy_filled so the next poll re-claims and submits the sell command.
    """
    sell_time = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time)
    await _prove_buy(repo)
    await stop_live_trading(repo, "Operator stop", LiveHaltActor("owner", "owner-1", "rest"))

    engine = await _real_engine(repo)
    claim_one = await advance_oneshot(repo, request(Poll(now=sell_time)))
    assert claim_one.envelope is not None and claim_one.phase == "sell_sent"
    await _seed_sibling_sell(repo, "sibling-sell-1")

    engine.position_qty = float(QUANTITY)
    first_result = await engine.execute_desired_units(
        0.0,
        100.0,
        policy=_policy(),
        signal_public_id=claim_one.envelope.public_id,
        signal_side=claim_one.envelope.side,
        signal_strength=claim_one.envelope.strength,
        origin="live",
    )
    assert first_result is None
    assert engine.last_sizing_refusal_reason == LIVE_HALT_REDUCTION_UNPROVEN
    after_unproven = await journal(repo)
    assert after_unproven is not None
    assert after_unproven.phase == "buy_filled"
    assert after_unproven.sell_signal_public_id is None
    assert after_unproven.outcome is None

    await _cancel_sibling(repo, "sibling-sell-1")

    sell_time_two = NOW + timedelta(seconds=7)
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time_two
    )
    claim_two = await advance_oneshot(repo, request(Poll(now=sell_time_two)))
    assert claim_two.envelope is not None
    assert claim_two.envelope.public_id != claim_one.envelope.public_id

    async with repo.session() as session:
        await session.execute(
            update(LiveHaltLatch).values(known_to=datetime(2020, 1, 1, tzinfo=UTC))
        )
        await session.commit()

    engine.position_qty = float(QUANTITY)
    second_result = await engine.execute_desired_units(
        0.0,
        100.0,
        policy=_policy(),
        signal_public_id=claim_two.envelope.public_id,
        signal_side=claim_two.envelope.side,
        signal_strength=claim_two.envelope.strength,
        origin="live",
    )
    assert second_result is None
    after_unavailable = await journal(repo)
    assert after_unavailable is not None
    assert after_unavailable.phase == "buy_filled"
    assert after_unavailable.sell_signal_public_id is None
    assert after_unavailable.outcome is None

    async with repo.session() as session:
        await session.execute(
            update(LiveHaltLatch)
            .where(LiveHaltLatch.state == "latched")
            .values(known_to=KNOWN_TO_MAX)
        )
        await session.commit()

    sell_time_three = NOW + timedelta(seconds=8)
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time_three
    )
    claim_three = await advance_oneshot(repo, request(Poll(now=sell_time_three)))
    assert claim_three.envelope is not None

    engine.position_qty = float(QUANTITY)
    sold_command_id = await engine.execute_desired_units(
        0.0,
        100.0,
        policy=_policy(),
        signal_public_id=claim_three.envelope.public_id,
        signal_side=claim_three.envelope.side,
        signal_strength=claim_three.envelope.strength,
        origin="live",
    )
    assert sold_command_id is not None
    final_row = await journal(repo)
    assert final_row is not None
    assert final_row.sell_command_public_id == sold_command_id
    assert final_row.outcome is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code",
    [LIVE_HALT_REDUCTION_UNPROVEN, LIVE_CAP_REDUCTION_UNPROVEN, LIVE_WALLET_EXIT_CONTESTED],
)
async def test_oneshot_over_cap_exemption_retryable_refusal_releases_sell_claim(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Release the sell claim when _prove_over_cap_close_exemption refuses with a retryable code.

    Given: A proven one-shot long with a claimed sell over the strategy cap.
    When: prove_reduction_exemption raises a retryable code inside _send_order.
    Then: The claim returns to buy_filled with no incident so the sale can retry.
    """
    sell_time = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time)
    await _prove_buy(repo)
    claim = await advance_oneshot(repo, request(Poll(now=sell_time)))
    assert claim.envelope is not None and claim.phase == "sell_sent"

    monkeypatch.setattr(
        "snapper.application.engine.service.prove_reduction_exemption",
        AsyncMock(side_effect=LiveSubmitRefusalError(code)),
    )
    engine = await _real_engine(repo)
    engine.position_qty = float(QUANTITY)
    over_cap_qty = _LiveQuantity(QUANTITY, float(QUANTITY), over_cap=True)
    result = await engine._send_order(
        TradeSideEnum.SELL,
        over_cap_qty,
        100.0,
        "engine-sell",
        policy=_policy(),
        provenance=_StrategyOrderProvenance(
            signal_public_id=claim.envelope.public_id,
            signal_side=claim.envelope.side,
            signal_strength=claim.envelope.strength,
            origin="live",
        ),
    )
    assert result is None
    row = await journal(repo)
    assert row is not None
    assert row.phase == "buy_filled"
    assert row.sell_signal_public_id is None
    assert row.outcome is None


@pytest.mark.asyncio
async def test_oneshot_final_sell_refusal_and_buy_refusals_still_commit_incident(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep incident behavior for buys, final sell refusals, and expired sell deadlines.

    Given: A latched halt with a claimed buy (state unavailable) and separately
        a claimed sell that has no held position (final LIVE_HALT_LATCHED) or
        whose deadline has passed.
    When: Each refusal runs through TradingEngineService with the real caps
        enforcer or refuse_oneshot_signal.
    Then: Every one of them commits a terminal incident with the exact reason.
    """
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)
    buy_claim = await advance_oneshot(repo, request())
    assert buy_claim.envelope is not None
    async with repo.session() as session:
        await session.execute(
            update(LiveHaltLatch).values(known_to=datetime(2020, 1, 1, tzinfo=UTC))
        )
        await session.commit()

    engine = await _real_engine(repo)
    with pytest.raises(CapsViolationError) as buy_exc:
        await engine.execute_desired_units(
            float(QUANTITY),
            100.0,
            policy=_policy(),
            signal_public_id=buy_claim.envelope.public_id,
            signal_side=buy_claim.envelope.side,
            signal_strength=buy_claim.envelope.strength,
            origin="live",
        )
    assert buy_exc.value.cap_type == LIVE_HALT_STATE_UNAVAILABLE
    buy_row = await journal(repo)
    assert buy_row is not None
    assert (buy_row.outcome, buy_row.incident_reason) == ("incident", LIVE_HALT_STATE_UNAVAILABLE)

    async with repo.session() as session:
        await session.execute(update(LiveHaltLatch).values(known_to=KNOWN_TO_MAX))
        row_obj = await journal(repo)
        assert row_obj is not None
        await session.delete(await session.merge(row_obj))
        await session.commit()

    sell_time = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time)
    await _prove_buy(repo)
    await stop_live_trading(repo, "Operator stop", LiveHaltActor("owner", "owner-1", "rest"))
    sell_claim = await advance_oneshot(repo, request(Poll(now=sell_time)))
    assert sell_claim.envelope is not None
    async with repo.session() as session:
        await session.execute(update(Position).values(quantity=0.0))
        await session.commit()
    engine.position_qty = float(QUANTITY)
    with pytest.raises(CapsViolationError) as sell_exc:
        await engine.execute_desired_units(
            0.0,
            100.0,
            policy=_policy(),
            signal_public_id=sell_claim.envelope.public_id,
            signal_side=sell_claim.envelope.side,
            signal_strength=sell_claim.envelope.strength,
            origin="live",
        )
    assert sell_exc.value.cap_type == LIVE_HALT_LATCHED
    sell_row = await journal(repo)
    assert sell_row is not None
    assert (sell_row.outcome, sell_row.incident_reason) == ("incident", LIVE_HALT_LATCHED)


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [LIVE_HALT_REDUCTION_UNPROVEN, LIVE_WALLET_EXPOSURE_UNVERIFIABLE])
async def test_oneshot_sell_retryable_refusal_past_deadline_still_commits_incident(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Commit a deadline incident when a retryable refusal arrives after the sell deadline.

    Given: A proven one-shot long with a claimed sell past its exit deadline.
    When: refuse_oneshot_signal is called with a retryable refusal code.
    Then: The deadline takes precedence and records an incident.
    """
    sell_time = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)
    await _prove_buy(repo)
    claim_late = await advance_oneshot(repo, request(Poll(now=sell_time)))
    assert claim_late.envelope is not None
    expired_time = sell_time + timedelta(hours=2)
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: expired_time
    )
    assert (
        await refuse_oneshot_signal(
            repo,
            SignalRefusal(
                strategy_name=NAME,
                signal_public_id=claim_late.envelope.public_id,
                wallet_public_id=WALLET,
                exchange="kraken",
                instrument=INSTRUMENT,
                shard_key=shard_key(),
                reason=code,
            ),
        )
        is True
    )
    expired_row = await journal(repo)
    assert expired_row is not None
    assert (expired_row.outcome, expired_row.incident_reason) == ("incident", "deadline")


@pytest.mark.asyncio
async def test_oneshot_over_cap_close_audits_atomically_and_rechecks_in_journal_lock(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stage strategy over-cap exemption inside one-shot admission without orphan audits.

    Given: A proven one-shot long with reduction exemption enabled and an over-cap
        sell signal.
    When: One-shot admission runs after the opt-in flips off before the journal
        lock, and separately when admission commits normally.
    Then: The refused admission leaves zero orphan audit rows, while the committed
        admission writes one audit row naming ``client_order_id`` and
        ``strategy_max_order_base_qty``.
    """
    sell_time = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_time)
    await seed_cap_reduction_exemption(repo, "true")
    await _prove_buy(repo)
    claim = await advance_oneshot(repo, request(Poll(now=sell_time)))
    assert claim.envelope is not None and claim.phase == "sell_sent"

    engine = await _real_engine(repo)
    engine.position_qty = float(QUANTITY)
    over_cap_qty = _LiveQuantity(QUANTITY, float(QUANTITY), over_cap=True)
    provenance = _StrategyOrderProvenance(
        signal_public_id=claim.envelope.public_id,
        signal_side=claim.envelope.side,
        signal_strength=claim.envelope.strength,
        origin="live",
    )

    real_admit = engine._admit_oneshot_order

    async def disable_before_lock(
        side: TradeSideEnum,
        quantity: float,
        price: float,
        options: dict[str, object],
        notional: float | None,
    ) -> object:
        async with repo.session() as session:
            await session.execute(
                update(Setting)
                .where(Setting.key == LIVE_CAP_REDUCTION_EXEMPTION)
                .values(value="false")
            )
            await session.commit()
        return await real_admit(side, quantity, price, options, notional)

    monkeypatch.setattr(engine, "_admit_oneshot_order", disable_before_lock)
    refused = await engine._send_order(
        TradeSideEnum.SELL,
        over_cap_qty,
        100.0,
        "engine-sell",
        policy=_policy(),
        provenance=provenance,
    )
    assert refused is None
    async with repo.session() as session:
        refused_audits = (
            await session.scalars(
                select(Control.payload).where(Control.message_type == "live-cap-exemption")
            )
        ).all()
    assert refused_audits == []

    monkeypatch.setattr(engine, "_admit_oneshot_order", real_admit)
    async with repo.session() as session:
        await session.execute(
            update(Setting).where(Setting.key == LIVE_CAP_REDUCTION_EXEMPTION).values(value="true")
        )
        await session.execute(
            update(OneshotRoundtripJournal).values(
                phase="buy_filled",
                outcome=None,
                incident_reason=None,
                sell_signal_public_id=None,
                sell_command_public_id=None,
            )
        )
        await session.commit()
    claim_ok = await advance_oneshot(repo, request(Poll(now=sell_time + timedelta(seconds=1))))
    assert claim_ok.envelope is not None
    dispatched = await engine._send_order(
        TradeSideEnum.SELL,
        over_cap_qty,
        100.0,
        "engine-sell",
        policy=_policy(),
        provenance=_StrategyOrderProvenance(
            signal_public_id=claim_ok.envelope.public_id,
            signal_side=claim_ok.envelope.side,
            signal_strength=claim_ok.envelope.strength,
            origin="live",
        ),
    )
    assert dispatched is not None
    async with repo.session() as session:
        audits = [
            json.loads(payload)
            for payload in (
                await session.scalars(
                    select(Control.payload).where(Control.message_type == "live-cap-exemption")
                )
            ).all()
            if payload is not None
        ]
    assert len(audits) == 1
    assert audits[0]["client_order_id"] == dispatched.client_order_id
    assert "quantity exceeds live strategy cap" in audits[0]["caps"]
