"""Exits that Snapper refused before the venue saw them go back to the poll."""

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.records import AdmissionResult
from snapper.application.oneshot_roundtrip.records import AdvanceResult
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.oneshot_roundtrip.workflow import refuse_oneshot_signal
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.executors import base as executor_base
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import record_reservation_fact
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_config_fence import _add_catalog_scope
from tests.application.oneshot_roundtrip.test_engine import _commands
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _RoundTrip
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _roundtrip
from tests.application.oneshot_roundtrip.test_halt_retry import _prove_buy
from tests.application.oneshot_roundtrip.test_review_fixes import _ready

_SELL_AT = NOW + timedelta(seconds=6)
_OUTBOX_EXPIRY = "expired by outbox dispatch TTL (31.0s > 30.0s)"

_ELSEWHERE = WalletVenueOrder(
    None,
    WalletOrderTerms("BTC-USD", "sell", "limit", QUANTITY, Decimal(200), None),
    Decimal(0),
    "placed-elsewhere",
)


async def _bought(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> tuple[_RoundTrip, OneShotRoundtrip]:
    """Buy through the managed rails and prove the long for its exit."""
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    monkeypatch.setattr(run.venue.client, "find_order_by_client_id", AsyncMock(return_value=None))
    monkeypatch.setattr(executor_base, "_LIVE_HALT_RETRY_DELAY_S", 0)
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    await run.venue.fill(0, "0.00006", "0.00006")
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    await run.observe_venue()
    row = await journal(repo)
    assert row is not None and row.phase == "buy_filled"
    return run, strategy


async def _every_hold_ended(run: _RoundTrip) -> None:
    """Wait until the executor holds no exit, because one hold can start the next."""
    while holds := tuple(run.executor._live_halt_retry_tasks):
        await asyncio.gather(*holds)
        await asyncio.sleep(0)


async def test_contested_exit_is_sold_once_after_the_claim_ends(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sell exactly once after another order stops claiming the held lot.

    Given: A proven long whose whole lot an order on another pair also claims.
    When: The executor holds the exit until its dispatch TTL ends, and the other
        order goes away.
    Then: The refused exit returns to the poll and one new exit closes the position.
    """
    run, strategy = await _bought(repo, monkeypatch)
    working_orders = run.venue.working_orders

    async def with_other_pair() -> WalletWorkingOrders:
        """Report the order placed outside Snapper beside the simulated ones."""
        return WalletWorkingOrders((*(await working_orders()).readable, _ELSEWHERE))

    with monkeypatch.context() as contested:
        contested.setattr(run.venue.client, "read_wallet_working_orders", with_other_pair)
        await strategy._poll_once()
        first = await journal(repo)
        assert first is not None and first.sell_command_public_id is not None
        await run.outbox._dispatch_batch()
        assert run.executor._live_halt_retry_tasks
        contested.setattr(run.executor.settings, "trade_command_dispatch_ttl_s", 1e-6)
        await _every_hold_ended(run)
    await run.reconciler._reconcile_cycle()
    assert len(run.venue.orders) == 1

    await strategy._poll_once()
    released = await journal(repo)
    assert released is not None
    assert (released.phase, released.outcome, released.incident_reason) == (
        "buy_filled",
        None,
        None,
    )

    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 2
    await run.venue.fill(1, "0.00006", "0.00006")
    await run.reconciler._reconcile_cycle()
    await run.observe_venue()
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.outcome == "success"
    assert finished.sell_command_public_id != first.sell_command_public_id
    assert await _commands(repo) == 3


@dataclass(frozen=True)
class SellEnd:
    """How a sell command ended, and the event that Snapper stored about it."""

    status: str
    error: str | None = None
    event_type: str | None = None


STALE = SellEnd("rejected", event_type="order_rejected")


async def sell_journal(repo: SQLAlchemyRepository) -> OneshotRoundtripJournal:
    """Return the journal row, which every test here has."""
    row = await journal(repo)
    assert row is not None
    return row


async def poll_exit(repo: SQLAlchemyRepository, seconds: int = 0) -> AdvanceResult:
    """Poll the journal some seconds after the exit was first claimed."""
    return await advance_oneshot(repo, request(Poll(now=_SELL_AT + timedelta(seconds=seconds))))


async def admit_exit(
    repo: SQLAlchemyRepository, signal_public_id: str, *, pending: str | None = None
) -> AdmissionResult:
    """Admit the claimed exit, optionally while the engine still waits for an order."""
    terms = Admit(now=_SELL_AT, strength=0.0, command_side="sell", position=float(QUANTITY))
    terms.pending = pending
    terms.in_flight = pending is not None
    return await admit_oneshot(repo, admission(signal_public_id, terms))


async def send_exit(repo: SQLAlchemyRepository) -> tuple[str, str]:
    """Claim and admit one exit, and return its client and command ids."""
    claimed = await poll_exit(repo)
    assert claimed.envelope is not None
    admitted = await admit_exit(repo, claimed.envelope.public_id)
    assert admitted.client_order_id is not None and admitted.command_public_id is not None
    return admitted.client_order_id, admitted.command_public_id


async def end_exit(repo: SQLAlchemyRepository, sent: tuple[str, str], end: SellEnd) -> None:
    """Store the end of a sell the way the executor, the fold, or the outbox does."""
    client_id, command_id = sent
    if end.event_type is not None:
        await persist(
            repo,
            VenueEvent(
                event_type=end.event_type,
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=_SELL_AT,
                received_at=_SELL_AT,
                shard_key=shard_key(),
                wallet_public_id=WALLET,
                exchange=EXCHANGE,
                instrument=INSTRUMENT,
                mode="live",
                client_order_id=client_id,
                side="sell",
                error=end.error,
            ),
        )
    await repo.update_trade_command_status(
        command_id, end.status, _SELL_AT, str(uuid7()), 40, last_error=end.error
    )


async def closing_fact(
    repo: SQLAlchemyRepository, client_id: str
) -> LiveWalletReservationFact | None:
    """Return the fact that ends a reservation, if there is one."""
    async with repo.session() as session:
        return await session.get(LiveWalletReservationFact, (WALLET, client_id, "closed"))


async def check_unsent_exit_is_sold_again(
    repo: SQLAlchemyRepository, end: SellEnd, *, reconciled: bool = False
) -> None:
    """End an exit before its send and follow the journal to the next command.

    Also runs on PostgreSQL, where the identities have native column types.
    """
    await _prove_buy(repo)
    sent = await send_exit(repo)
    deadline = (await sell_journal(repo)).exit_deadline
    await end_exit(repo, sent, end)
    if reconciled:
        await record_reservation_fact(repo, sent[0], "closed", {"basis": "never_sent"})

    released = await poll_exit(repo, 2)
    assert (released.envelope, released.phase, released.outcome) == (None, "buy_filled", None)
    row = await sell_journal(repo)
    assert (row.sell_signal_public_id, row.sell_command_public_id) == (None, None)
    assert row.exit_deadline == deadline
    closed = await closing_fact(repo, sent[0])
    assert closed is not None and closed.detail == {"basis": "never_sent"}

    again = await send_exit(repo)
    assert again[0] != sent[0] and again[1] != sent[1]
    working = await poll_exit(repo, 4)
    assert (working.phase, working.outcome) == ("sell_sent", None)
    assert (await sell_journal(repo)).sell_command_public_id == again[1]


@pytest.mark.parametrize(
    ("end", "reconciled"),
    [
        (STALE, False),
        (STALE, True),
        (SellEnd("expired", _OUTBOX_EXPIRY), False),
        (SellEnd("failed", LIVE_HALT_STATE_UNAVAILABLE, "order_interlock_blocked"), False),
        (SellEnd("failed", LIVE_WALLET_EXPOSURE_UNVERIFIABLE, "order_interlock_blocked"), False),
        (SellEnd("failed", LIVE_WALLET_EXIT_CONTESTED, "order_interlock_blocked"), False),
        (SellEnd("failed", "Circuit breaker open", "order_breaker_open"), False),
    ],
    ids=[
        "stale",
        "already-closed",
        "outbox-expiry",
        "unread-latch",
        "unread-wallet",
        "contested",
        "breaker-open",
    ],
)
async def test_unsent_exit_is_sold_again(
    repo: SQLAlchemyRepository, end: SellEnd, reconciled: bool
) -> None:
    """Try another exit when the first one ended before it was sent.

    Given: A proven long whose exit command ended without a send claim, and a
        reservation that wallet reconciliation may have closed already.
    When: The strategy polls again within the exit deadline.
    Then: The old reservation is closed for good, the journal waits for the exit again
        with the same deadline, and a new command can be admitted and observed.
    """
    await check_unsent_exit_is_sold_again(repo, end, reconciled=reconciled)


@pytest.mark.parametrize(
    ("end", "claimed"),
    [
        (SellEnd("cancelled"), False),
        (SellEnd("failed", LIVE_WALLET_EXIT_NOT_COVERED, "order_interlock_blocked"), False),
        (SellEnd("expired", event_type="order_submit_unknown"), False),
        (STALE, True),
    ],
    ids=["cancelled", "final-refusal", "unknown-outcome", "claimed-for-sending"],
)
async def test_exit_that_is_decided_or_unproven_is_not_sold_again(
    repo: SQLAlchemyRepository, end: SellEnd, claimed: bool
) -> None:
    """Keep the incident unless the exit provably never left and may be repeated.

    Given: An exit that somebody cancelled, that Snapper refused for good, whose
        submit outcome is unknown, or that was claimed for sending.
    When: The strategy polls again within the exit deadline.
    Then: The round trip ends as an incident that keeps the command, and its
        reservation stays as it was.
    """
    await _prove_buy(repo)
    sent = await send_exit(repo)
    if claimed:
        await record_reservation_fact(repo, sent[0], "started")
    await end_exit(repo, sent, end)

    ended = await poll_exit(repo, 2)
    assert ended.outcome == "incident"
    row = await sell_journal(repo)
    assert (row.incident_reason, row.sell_command_public_id) == (end.status, sent[1])
    assert await closing_fact(repo, sent[0]) is None


async def test_send_claim_that_wins_the_fence_stops_the_retry(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Look for the send claim only while the wallet fence is held.

    Given: An exit whose command ended, and an executor that claims it for sending
        while the poll still waits for the wallet fence.
    When: The poll gets the fence.
    Then: It sees the claim and ends the round trip instead of selling again.
    """
    await _prove_buy(repo)
    sent = await send_exit(repo)
    await end_exit(repo, sent, STALE)
    take_fence = repo._acquire_execution_fence_lock

    async def after_the_claim(session: AsyncSession, wallet: str) -> None:
        """Hand the fence over once the executor's claim is stored."""
        await take_fence(session, wallet)
        LiveWalletStore(session, WALLET).record_fact(sent[0], "started")
        await session.flush()

    monkeypatch.setattr(repo, "_acquire_execution_fence_lock", after_the_claim)
    assert (await poll_exit(repo, 2)).outcome == "incident"
    assert (await sell_journal(repo)).sell_command_public_id == sent[1]
    assert await closing_fact(repo, sent[0]) is None


async def test_unsent_exit_of_another_signal_is_not_sold_again(repo: SQLAlchemyRepository) -> None:
    """Leave a command that isn't the journal's exit to an operator.

    Given: An exit that ended before it was sent, and that names another signal than
        the one the journal has claimed.
    When: The strategy polls again within the exit deadline.
    Then: The round trip ends as an incident about the mismatch.
    """
    await _prove_buy(repo)
    sent = await send_exit(repo)
    await end_exit(repo, sent, STALE)
    async with repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == sent[1], TradeCommand.known_to == KNOWN_TO_MAX)
            .values(signal_public_id=str(uuid7()))
        )
        await session.commit()
    assert (await poll_exit(repo, 2)).outcome == "incident"
    assert (await sell_journal(repo)).incident_reason == "quantity-mismatch"


async def test_unsent_exit_is_not_sold_after_the_deadline(repo: SQLAlchemyRepository) -> None:
    """End the round trip when the exit deadline passed before the refusal was seen.

    Given: An exit that ended before it was sent.
    When: The next poll comes at the exit deadline.
    Then: The journal records the deadline and no exit follows.
    """
    await _prove_buy(repo)
    await end_exit(repo, await send_exit(repo), STALE)
    deadline = (await sell_journal(repo)).exit_deadline
    assert deadline is not None
    ended = await advance_oneshot(repo, request(Poll(now=deadline)))
    assert ended.outcome == "incident"
    assert (await sell_journal(repo)).incident_reason == "deadline"
    assert await _commands(repo) == 2


@pytest.mark.parametrize("stage", ["sizing", "admission"])
async def test_exit_waits_until_the_engine_forgets_its_last_order(
    repo: SQLAlchemyRepository, stage: str
) -> None:
    """Claim the exit again while the engine still waits for the end of an order.

    Given: A claimed exit, and an engine that has not heard yet how its last order ended.
    When: The engine refuses to size the exit, or hands it over with that order pending.
    Then: Nothing is stored, and a later poll claims and admits a new exit.
    """
    await _prove_buy(repo)
    claimed = await poll_exit(repo)
    assert claimed.envelope is not None
    if stage == "sizing":
        refusal = SignalRefusal(
            strategy_name=NAME,
            signal_public_id=claimed.envelope.public_id,
            wallet_public_id=WALLET,
            exchange=EXCHANGE,
            instrument=INSTRUMENT,
            shard_key=shard_key(),
            reason="order-in-flight",
            ownership=None,
        )
        assert await refuse_oneshot_signal(repo, refusal)
    else:
        blocked = await admit_exit(repo, claimed.envelope.public_id, pending="earlier-order")
        assert blocked.handled and blocked.client_order_id is None
    row = await sell_journal(repo)
    assert (row.phase, row.sell_signal_public_id, row.outcome) == ("buy_filled", None, None)
    assert await _commands(repo) == 1
    await send_exit(repo)
    assert await _commands(repo) == 2


async def test_late_frame_of_an_expired_exit_never_reaches_the_venue(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse the first exit for good once the journal has given it up.

    Given: An exit that the outbox expired, which leaves no venue event.
    When: The strategy takes the exit back. Then the old command arrives late at one
        executor, and another one passed its dispatch guard before the command ended.
    Then: The guard stops the first, the send claim is refused to the second, and the
        next exit sells the lot once.
    """
    run, strategy = await _bought(repo, monkeypatch)
    await strategy._poll_once()
    first = await sell_journal(repo)
    expired: list[TradeCommandRow] = []

    async def expire(command: TradeCommandRow) -> None:
        """Keep the command for its late delivery and release the engine as production does."""
        expired.append(command)
        await run.trader._on_command_expired(command)

    with monkeypatch.context() as outage:
        outage.setattr(run.outbox, "_dispatch_ttl_s", 1e-6)
        outage.setattr(run.outbox, "_expire_fn", expire)
        await run.outbox._dispatch_batch()
    [late] = expired
    assert late["public_id"] == first.sell_command_public_id

    await strategy._poll_once()
    assert (await sell_journal(repo)).phase == "buy_filled"
    with monkeypatch.context() as racing:
        racing.setattr(run.executor, "_refuse_before_live_submit", AsyncMock(return_value=False))
        claims = AsyncMock(side_effect=LiveWalletStore.has_send_claim)
        racing.setattr(LiveWalletStore, "has_send_claim", claims)
        await run.send_order(late)
        claims.assert_not_awaited()
        racing.setattr(run.executor, "_require_dispatch_guard", AsyncMock())
        await run.send_order(late)
        claims.assert_awaited_once()
    assert len(run.venue.orders) == 1

    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 2
    assert run.venue.orders[1].client_order_id != late["client_order_id"]
