"""Synthetic witnesses for the unsent Kraken wallet reservation boundary."""

import asyncio
import sqlite3
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.pool import PoolProxiedConnection

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletReleaseRefusedError
from snapper.application.trade.live_wallet_reconciliation import _SubmitTiming
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import close_and_insert_existing
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

type WalletFenceWitness = Callable[[WalletCase, pytest.MonkeyPatch], Awaitable[None]]


async def _change_status(
    case: WalletCase,
    command_id: str,
    new_status: str,
    *,
    dispatched_at: datetime | None = None,
) -> None:
    """Record a real, current local command revision for the fixture."""
    now = datetime.now(UTC)
    assert await case.primary.update_trade_command_status(
        public_id=command_id,
        new_status=new_status,
        bus_time=now,
        session_id=str(uuid7()),
        sequence_id=2,
        dispatched_at=(dispatched_at or now) if new_status == "dispatched" else None,
    )


async def _is_closed_as_never_sent(case: WalletCase, client_id: str) -> bool:
    """Read the exact reason on the durable closed fact, if present."""
    wallet_id = case.credential.wallet_public_id
    async with case.rival.session() as session:
        fact = await session.get(LiveWalletReservationFact, (wallet_id, client_id, "closed"))
        return fact is not None and fact.detail == {"basis": "never_sent"}


@pytest.mark.parametrize("status", ["failed", "created", "dispatched"])
async def test_refresh_retires_only_a_terminal_local_failure(
    wallet_case: WalletCase, status: str
) -> None:
    """A complete snapshot only releases capacity with terminal local proof.

    Given: A real committed reservation whose local command has the supplied status.
    When: A wallet refresh finds no venue order and there is no durable send claim.
    Then: Only a local terminal failure earns a never-sent closure.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    command_id = await wallet_case.command(request)
    if status != "created":
        await _change_status(wallet_case, command_id, status)
    await wallet_case.gate().refresh()

    assert await wallet_case.facts(request.client_order_id) == (
        {"closed"} if status == "failed" else set()
    )
    assert await _is_closed_as_never_sent(wallet_case, request.client_order_id) is (
        status == "failed"
    )
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("ttl,age", [(0.0, 200), (30.0, 7200)])
@pytest.mark.parametrize("lookup_fails", [False, True])
async def test_aged_dispatched_order_stays_reserved_without_proof(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    ttl: float,
    age: int,
    lookup_fails: bool,
) -> None:
    """The actual sweep may observe old dispatched orders without retiring them.

    Given: An unclaimed dispatched reservation with disabled TTL or age over one hour.
    When: Two real sweeps receive no venue match or time out, followed by a wallet refresh.
    Then: Neither path emits a rejection or retires the reservation from age alone. One
        ``unknown`` alerts the operator.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    row = wallet_case.command_row(request)
    row["created_at"] -= timedelta(seconds=age)
    _, command_id = await insert_wallet_admitted_command(wallet_case.primary, row)
    await _change_status(
        wallet_case,
        command_id,
        "dispatched",
        dispatched_at=row["created_at"] + timedelta(seconds=1),
    )
    executor = wallet_admission_tests._wallet_executor(wallet_case)
    monkeypatch.setattr(executor, "_resolve_dispatch_ttl", lambda: ttl)
    lookup = AsyncMock(side_effect=TimeoutError if lookup_fails else None, return_value=None)
    monkeypatch.setattr(wallet_case.client, "find_order_by_client_id", lookup)
    publish = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_order_status", publish)
    record = AsyncMock()
    monkeypatch.setattr(executor, "_record_venue_event", record)

    await executor._verify_unresolved_dispatched(set())
    await executor._verify_unresolved_dispatched(set())
    await wallet_case.gate().refresh()

    assert lookup.await_count == 2
    assert executor._dispatched_absence_counts.get(request.client_order_id, 0) == (
        0 if lookup_fails else 2
    )
    assert [call.args[1] for call in publish.await_args_list] == ["unknown"]
    record.assert_not_awaited()
    assert await wallet_case.primary.get_current_trade_command_status(command_id) == "dispatched"
    assert await wallet_case.facts(request.client_order_id) == set()
    wallet_case.venue.create_order.assert_not_awaited()


async def test_started_uncertain_send_survives_local_failure_and_late_replay(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A permanent send fact survives local failure and inconclusive venue evidence.

    Given: A timed-out submit recorded started before touching the fake venue.
    When: The local command fails, reports time out past the deadline and a late frame replays.
    Then: The reservation stays started and replay cannot call create_order again.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    command_id = await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    await _change_status(wallet_case, command_id, "failed")
    report = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(wallet_case.client, "read_wallet_order_report", report)
    await wallet_case.refresh_after(7200)

    report.assert_awaited_once_with(request.client_order_id)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await wallet_case.gate(wallet_case.rival).submit(request)
    wallet_case.venue.create_order.assert_awaited_once()


def _fence_entry(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, sqlite_retry: asyncio.Event
) -> asyncio.Future[int | None]:
    """Capture a SQLite busy result or identify the PostgreSQL waiter."""
    entered: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    if repository.dialect_name == "sqlite":
        begin = repository._begin_execution_insert_transaction

        async def watch_begin(session: AsyncSession) -> None:
            """Prove the native writer refused entry, then retry after release."""
            if not entered.done():
                await _assert_sqlite_writer_busy(repository, session, begin)
                entered.set_result(None)
                await sqlite_retry.wait()
            await begin(session)

        monkeypatch.setattr(repository, "_begin_execution_insert_transaction", watch_begin)
    else:
        lock = repository._acquire_execution_fence_lock

        async def watch_lock(session: AsyncSession, wallet_id: str) -> None:
            """Identify the backend immediately before its native lock attempt."""
            if not entered.done():
                entered.set_result(await _writer_pid(session))
            await lock(session, wallet_id)

        monkeypatch.setattr(repository, "_acquire_execution_fence_lock", watch_lock)
    return entered


async def _assert_sqlite_writer_busy(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    begin: Callable[[AsyncSession], Awaitable[None]],
) -> None:
    """Require the actual rival BEGIN IMMEDIATE to return SQLITE_BUSY."""
    timeout: int | None = None

    def fail_immediately(
        connection: DBAPIConnection, _record: ConnectionPoolEntry, _proxy: PoolProxiedConnection
    ) -> None:
        """Disable the wait only on the connection that attempts the native BEGIN."""
        nonlocal timeout
        cursor = connection.cursor()
        try:
            cursor.execute("PRAGMA busy_timeout")
            row = cursor.fetchone()
            assert row is not None
            timeout = int(row[0])
            cursor.execute("PRAGMA busy_timeout = 0")
        finally:
            cursor.close()

    engine = repository.engine.sync_engine
    event.listen(engine, "checkout", fail_immediately)
    try:
        with pytest.raises(OperationalError) as caught:
            await begin(session)
    finally:
        event.remove(engine, "checkout", fail_immediately)
    assert caught.value.statement == "BEGIN IMMEDIATE"
    assert getattr(caught.value.orig, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY
    assert timeout is not None
    await session.execute(text(f"PRAGMA busy_timeout = {timeout}"))
    await session.rollback()


async def _writer_pid(session: AsyncSession) -> int | None:
    """Return the ID of the PostgreSQL writer owning this session."""
    if session.get_bind().dialect.name == "sqlite":
        return None
    pid = await session.scalar(text("SELECT pg_backend_pid()"))
    assert isinstance(pid, int)
    return pid


async def _wait_for_contention(
    case: WalletCase, entered: asyncio.Future[int | None], winner_pid: int | None
) -> None:
    """Observe the native contention before allowing the winner to commit."""
    rival_pid = await entered
    if rival_pid is None:
        assert winner_pid is None
        return
    assert winner_pid is not None and rival_pid != winner_pid
    blocked = text(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks "
        "WHERE pid = :rival AND locktype = 'advisory' AND objsubid = 2 AND NOT granted "
        "AND :winner = ANY(pg_catalog.pg_blocking_pids(pid)))"
    )
    async with case.primary.session() as observer:
        while not await observer.scalar(blocked, {"rival": rival_pid, "winner": winner_pid}):
            await asyncio.sleep(0.01)


async def _submit_refuses(gate: KrakenWalletAdmission, request: ExchangeOrderRequest) -> None:
    """Run the real final admission boundary and require a typed refusal."""
    with pytest.raises(LiveSubmitRefusalError):
        await gate.submit(request)


async def _assert_close_wins(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> None:
    """Witness native contention, then let SQLite retry after the closure commits."""
    await case.observation("0")
    request = case.request(0.2)
    await _change_status(case, await case.command(request), "failed")
    closer = case.gate()
    observed = KrakenWalletAdmission._observe
    staged: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    proceed = asyncio.Event()
    sqlite_retry = asyncio.Event()
    entered = _fence_entry(case.rival, monkeypatch, sqlite_retry)

    async def pause_before_commit(
        gate: KrakenWalletAdmission, store: LiveWalletStore, *, timing: _SubmitTiming | None = None
    ) -> WalletSnapshot:
        """Keep the real terminal-local closure uncommitted at the fence."""
        snapshot = await observed(gate, store, timing=timing)
        if gate is not closer:
            return snapshot
        fact = await store.session.get(
            LiveWalletReservationFact, (store.wallet_id, request.client_order_id, "closed")
        )
        assert fact is not None and fact.detail == {"basis": "never_sent"}
        staged.set_result(await _writer_pid(store.session))
        await proceed.wait()
        return snapshot

    monkeypatch.setattr(KrakenWalletAdmission, "_observe", pause_before_commit)
    rival = case.gate(case.rival)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        refresh = tasks.create_task(closer.refresh())
        winner_pid = await staged
        send = tasks.create_task(_submit_refuses(rival, request))
        await _wait_for_contention(case, entered, winner_pid)
        assert not send.done()
        case.venue.create_order.assert_not_awaited()
        proceed.set()
        if case.rival.dialect_name == "sqlite":
            await refresh
            assert await _is_closed_as_never_sent(case, request.client_order_id)
            sqlite_retry.set()
    await _submit_refuses(rival, request)
    assert await case.facts(request.client_order_id) == {"closed"}
    assert await _is_closed_as_never_sent(case, request.client_order_id)
    case.venue.create_order.assert_not_awaited()


async def _stage_local_failure(store: LiveWalletStore, command_id: str) -> None:
    """Use the already-held fixture transaction to stage an independent local failure.

    This is test setup for the ordering witness. The normal command writer opens
    a new transaction, which cannot run while this SQLite writer owns the fence.
    """
    identity = TradeCommand.public_id == command_id
    existing = await store.session.scalar(
        select(TradeCommand).where(identity, TradeCommand.known_to == KNOWN_TO_MAX)
    )
    assert existing is not None
    now = datetime.now(UTC)
    await close_and_insert_existing(
        store.session,
        TradeCommand,
        [identity],
        {
            **SQLAlchemyRepository._trade_command_carry_kwargs(existing),
            "status": "failed",
            "terminal_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 2,
        },
        now,
    )


async def _assert_claim_wins(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> None:
    """Pause a real send claim while an independent reconciliation tries to enter."""
    await case.observation("0")
    request = case.request(0.2)
    command_id = await case.command(request)
    claimant, rival = case.gate(), case.gate(case.rival)
    claim = KrakenWalletAdmission._claim_observed
    observe = KrakenWalletAdmission._observe
    staged: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    proceed, rival_observed = asyncio.Event(), asyncio.Event()
    refresh_finished = asyncio.Event()
    entered = _fence_entry(case.rival, monkeypatch, proceed)

    async def accept_after_refresh(_request: ExchangeOrderRequest) -> SimpleNamespace:
        """Let the rival observe the claim before the venue acknowledges it."""
        await refresh_finished.wait()
        return SimpleNamespace(id="OACCEPTED")

    async def pause_before_commit(
        gate: KrakenWalletAdmission,
        store: LiveWalletStore,
        send: WalletSendRequest,
        snapshot: WalletSnapshot,
    ) -> datetime:
        """Make the started fact visible inside the winner's real transaction."""
        deadline = await claim(gate, store, send, snapshot)
        if gate is not claimant:
            return deadline
        await store.session.flush()
        assert await store.has_send_claim(request.client_order_id)
        await _stage_local_failure(store, command_id)
        staged.set_result(await _writer_pid(store.session))
        await proceed.wait()
        return deadline

    async def observe_terminal_proof(
        gate: KrakenWalletAdmission, store: LiveWalletStore, *, timing: _SubmitTiming | None = None
    ) -> WalletSnapshot:
        """Check the rival sees both facts before real settlement runs."""
        if gate is rival:
            assert await store.command_failed_before_send(request.client_order_id)
            assert await store.has_send_claim(request.client_order_id)
            rival_observed.set()
        return await observe(gate, store, timing=timing)

    monkeypatch.setattr(KrakenWalletAdmission, "_claim_observed", pause_before_commit)
    monkeypatch.setattr(KrakenWalletAdmission, "_observe", observe_terminal_proof)
    case.venue.create_order.side_effect = accept_after_refresh
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        tasks.create_task(claimant.submit(request))
        winner_pid = await staged
        close = tasks.create_task(rival.refresh())
        await _wait_for_contention(case, entered, winner_pid)
        assert not close.done()
        assert not rival_observed.is_set()
        case.venue.create_order.assert_not_awaited()
        proceed.set()
        await close
        refresh_finished.set()
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await rival.submit(request)
    assert rival_observed.is_set()
    assert await case.facts(request.client_order_id) == {"started"}
    case.venue.create_order.assert_awaited_once()


@pytest.mark.parametrize("winner", [_assert_close_wins, _assert_claim_wins], ids=["close", "claim"])
async def test_wallet_fence_orders_closure_and_claim_on_sqlite(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    winner: WalletFenceWitness,
) -> None:
    """The wallet writer fence serializes both orders on separate SQLite connections.

    Given: Two writers and a deterministic barrier holding the winner before commit.
    When: Refresh and submit contend for the same wallet.
    Then: The loser waits, and the final facts and fake venue sends agree with the winner.
    """
    await winner(wallet_case, monkeypatch)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("winner", [_assert_close_wins, _assert_claim_wins], ids=["close", "claim"])
async def test_wallet_fence_orders_closure_and_claim_on_postgresql(
    monkeypatch: pytest.MonkeyPatch, winner: WalletFenceWitness
) -> None:
    """The same two orderings are available on an isolated PostgreSQL schema.

    Given: Two independent connections to the configured scratch database.
    When: Refresh and submit contend for a wallet under the advisory fence.
    Then: The loser waits and the fake venue sees the same outcome as on SQLite.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        await winner(case, monkeypatch)


async def test_closed_reservation_replay_needs_no_account_observation(
    wallet_case: WalletCase,
) -> None:
    """Deny a late submit for a committed never-sent closure before any venue read.

    Given: A committed never-sent closure backed by a terminal local failure.
    When: A late submit reaches the wallet gate after the close has committed.
    Then: The stored closure denies the submit before any venue read or send.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _change_status(wallet_case, await wallet_case.command(request), "failed")
    await wallet_case.gate().refresh()
    assert await _is_closed_as_never_sent(wallet_case, request.client_order_id)
    wallet_case.venue.calls.clear()

    await _submit_refuses(wallet_case.gate(wallet_case.rival), request)

    wallet_case.venue.create_order.assert_not_awaited()
    assert wallet_case.venue.calls == []


@pytest.mark.parametrize("basis", ["never_sent", "operator", "unreserved"])
async def test_unclaimable_order_refuses_without_account_observation(
    wallet_case: WalletCase,
    basis: str,
) -> None:
    """Deny closed or unreserved orders inside the writer fence before venue reads.

    Given: A never-sent closed reservation, an operator-released reservation, or an unreserved ID.
    When: Submit reaches the wallet gate.
    Then: The writer fence denies submit immediately with zero venue reads and zero sends.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    if basis == "never_sent":
        await _change_status(wallet_case, await wallet_case.command(request), "failed")
        await wallet_case.gate().refresh()
        assert await _is_closed_as_never_sent(wallet_case, request.client_order_id)
    elif basis == "operator":
        await wallet_case.command(request)
        async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
            released = await wallet_case.gate().release(session, request.client_order_id)
            await session.commit()
        assert released["basis"] == "operator"
    wallet_case.venue.calls.clear()

    await _submit_refuses(wallet_case.gate(wallet_case.rival), request)

    wallet_case.venue.create_order.assert_not_awaited()
    assert wallet_case.venue.calls == []


@pytest.mark.parametrize("terminal_status", ["failed", "rejected", "cancelled", "expired"])
async def test_locally_failed_unsent_order_closes_and_refuses_without_account_observation(
    wallet_case: WalletCase,
    terminal_status: str,
) -> None:
    """Close and deny an un-refreshed locally terminal unsent order without venue calls.

    Given: An unclaimed reservation whose local command already ended before any refresh ran.
    When: A late submit reaches the wallet gate.
    Then: The writer fence records never_sent closure and denies submit with zero venue calls.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _change_status(wallet_case, await wallet_case.command(request), terminal_status)
    wallet_case.venue.calls.clear()

    await _submit_refuses(wallet_case.gate(wallet_case.rival), request)

    assert await _is_closed_as_never_sent(wallet_case, request.client_order_id)
    wallet_case.venue.create_order.assert_not_awaited()
    assert wallet_case.venue.calls == []


async def test_probe_admission_preserved_while_closed_probe_replay_skips_observation(
    wallet_case: WalletCase,
) -> None:
    """Preserve fresh probe observation while denying a closed probe replay before venue reads.

    Given: An unguarded fresh probe and an already-closed never-sent reservation.
    When: Both requests are submitted with probe=True.
    Then: The fresh probe observes and fails at dispatch guard while the closed replay makes no reads.
    """
    fresh_probe = wallet_case.request(0.1)
    wallet_case.venue.calls.clear()
    with pytest.raises(DispatchGuardUnavailableError):
        await wallet_case.gate().submit(fresh_probe, probe=True)
    assert wallet_case.venue.calls != []
    wallet_case.venue.create_order.assert_not_awaited()

    closed_request = wallet_case.request(0.1)
    await _change_status(wallet_case, await wallet_case.command(closed_request), "failed")
    await wallet_case.gate().refresh()
    assert await _is_closed_as_never_sent(wallet_case, closed_request.client_order_id)
    wallet_case.venue.calls.clear()

    with pytest.raises(LiveSubmitRefusalError):
        await wallet_case.gate(wallet_case.rival).submit(closed_request, probe=True)
    wallet_case.venue.create_order.assert_not_awaited()
    assert wallet_case.venue.calls == []


@pytest.mark.parametrize("status", ["failed", "rejected", "cancelled", "expired"])
async def test_next_order_gets_the_room_of_one_that_was_never_sent(
    wallet_case: WalletCase, status: str
) -> None:
    """A dead order frees its room at once, not with the next account reading.

    Given: An order that takes the rest of the wallet's cap and ends before it is sent.
    When: Another order needs the same room, and the account isn't read in between.
    Then: It is admitted, the dead one is closed as never sent, and its late frame sends nothing.
    """
    await wallet_case.observation("0.8")
    dead = wallet_case.request(0.2)
    await _change_status(wallet_case, await wallet_case.command(dead), status)
    following = await wallet_case.other_buy(0.2)
    wallet_case.venue.calls.clear()

    assert await wallet_case.command(following, wallet_case.rival)

    assert await _is_closed_as_never_sent(wallet_case, dead.client_order_id)
    assert await wallet_case.facts(following.client_order_id) == set()
    await _submit_refuses(wallet_case.gate(), dead)
    wallet_case.venue.create_order.assert_not_awaited()
    assert wallet_case.venue.calls == []


@pytest.mark.parametrize("state", ["created", "dispatched", "known to Kraken", "no answer"])
async def test_order_that_may_still_live_keeps_its_room(
    wallet_case: WalletCase, state: str
) -> None:
    """Only an order that was certainly never sent gives its room away.

    Given: An order that takes the rest of the wallet's cap. It is still on its way, or its
        command failed although Kraken lists the order or never answered the send.
    When: Another order needs the same room.
    Then: It is refused, and the first reservation stays open.
    """
    await wallet_case.observation("0.8")
    first = wallet_case.request(0.2)
    command_id = await wallet_case.command(first)
    if state == "no answer":
        wallet_case.venue.create_order.side_effect = TimeoutError
        with pytest.raises(TimeoutError):
            await wallet_case.gate().submit(first)
    if state != "created":
        now = "dispatched" if state == "dispatched" else "failed"
        await _change_status(wallet_case, command_id, now)
    if state == "known to Kraken":
        wallet_case.venue.accept(first)
        await wallet_case.gate().refresh()

    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(await wallet_case.other_buy(0.2), wallet_case.rival)

    assert await wallet_case.facts(first.client_order_id) == (
        {"started"} if state == "no answer" else set()
    )


async def test_exit_replaces_a_dead_one_without_another_account_reading(
    wallet_case: WalletCase,
) -> None:
    """An exit that ended before it was sent doesn't hold back the next one.

    Given: A halted wallet and a sale of everything it holds.
    When: The same sale is asked for again, before and after the first one expired.
    Then: It waits while the first one may still be sent, and passes as soon as that is over.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.observation("1")
    await wallet_admission_tests._store_cash_position(wallet_case, 1.0)
    await wallet_admission_tests._stop(wallet_case.rival)
    first = wallet_case.request(1, OrderSideEnum.SELL)
    command_id = await wallet_case.command(first)
    again = wallet_case.request(1, OrderSideEnum.SELL)
    with pytest.raises(CapsViolationError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await wallet_case.command(again)

    await _change_status(wallet_case, command_id, "expired")

    assert await wallet_case.command(again)
    assert await _is_closed_as_never_sent(wallet_case, first.client_order_id)


@pytest.mark.parametrize("operation", ["submit", "refresh"])
@pytest.mark.parametrize("sibling", ["cancel", "paper", "plain", "replay_cancel", "replay_create"])
async def test_failed_sibling_command_never_closes_active_live_reservation(
    wallet_case: WalletCase,
    operation: str,
    sibling: str,
) -> None:
    """Keep an active live reservation open when a same-CID sibling command fails.

    Given: An admitted dispatched live CREATE and an optional failed sibling sharing its CID.
    When: Either submit or refresh runs on the wallet gate.
    Then: Neither path commits a false never_sent closure and the plain control claims cleanly.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    create_id = await wallet_case.command(request)
    await _change_status(wallet_case, create_id, "dispatched")
    if sibling != "plain":
        row = wallet_case.command_row(request)
        if "cancel" in sibling:
            row["command_type"] = "cancel"
            row["supersedes_command_id"] = create_id
        if sibling == "paper":
            row["mode"] = "paper"
        if "replay" in sibling:
            row["origin"] = "replay"
        if sibling == "replay_create":
            row["status"] = "failed"
            sibling_id = str(uuid7())
            async with wallet_case.primary.session() as session:
                session.add(TradeCommand(**row, public_id=sibling_id))
                await session.commit()
        else:
            _, sibling_id = await wallet_case.primary.insert_trade_command(row)
            await _change_status(wallet_case, sibling_id, "failed")
    wallet_case.venue.calls.clear()

    if operation == "submit":
        if sibling == "replay_create":
            with pytest.raises(DispatchGuardUnavailableError):
                await wallet_case.gate(wallet_case.rival).submit(request)
        else:
            await wallet_case.gate(wallet_case.rival).submit(request)
            assert "started" in await wallet_case.facts(request.client_order_id)
    else:
        await wallet_case.gate(wallet_case.rival).refresh()
        assert await wallet_case.facts(request.client_order_id) == set()

    assert not await _is_closed_as_never_sent(wallet_case, request.client_order_id)


async def test_sqlite_uuid_alias_and_venue_activity_govern_unsent_closure(
    wallet_case: WalletCase,
) -> None:
    """Match SQLite UUID spelling aliases while withholding closure on any venue activity.

    Given: One uppercase-wallet failed live CREATE and one failed live CREATE with venue unknown.
    When: Submit and refresh evaluate pre-send failure proof.
    Then: Uppercase UUID closes as never_sent without venue reads while unknown stays reserved.
    """
    await wallet_case.observation("0")

    upper_request = wallet_case.request(0.1)
    upper_row = wallet_case.command_row(upper_request)
    upper_row["wallet_public_id"] = wallet_case.credential.wallet_public_id.upper()
    _, upper_id = await insert_wallet_admitted_command(wallet_case.primary, upper_row)
    await _change_status(wallet_case, upper_id, "failed")
    wallet_case.venue.calls.clear()
    await _submit_refuses(wallet_case.gate(wallet_case.rival), upper_request)
    assert await _is_closed_as_never_sent(wallet_case, upper_request.client_order_id)
    assert wallet_case.venue.calls == []

    ambiguous_request = await wallet_case.other_buy(0.1)
    ambiguous_id = await wallet_case.command(ambiguous_request)
    await _change_status(wallet_case, ambiguous_id, "failed")
    now = datetime.now(UTC)
    async with wallet_case.primary.session() as session:
        session.add(
            VenueEvent(
                event_type="order_submit_unknown",
                shard_key="wallet-test",
                exchange="kraken",
                instrument="ETH-EUR",
                mode="live",
                client_order_id=ambiguous_request.client_order_id,
                wallet_public_id=wallet_case.credential.wallet_public_id.upper(),
                received_at=now,
                timestamp=now,
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()

    await wallet_case.gate(wallet_case.rival).refresh()
    assert not await _is_closed_as_never_sent(wallet_case, ambiguous_request.client_order_id)
    assert await wallet_case.facts(ambiguous_request.client_order_id) == set()


@pytest.mark.parametrize(
    "operation",
    ["open-refresh", "open-submit-after-refresh", "terminal-refresh", "terminal-submit"],
)
async def test_owned_venue_evidence_preserves_reservation(
    wallet_case: WalletCase, operation: str
) -> None:
    """Preserve reservations backed by authenticated open or terminal venue evidence.

    Given: A reservation with no send claim whose local command failed while Kraken holds the order.
    When: Refresh observes the open order or refresh and submit run after an operator release read.
    Then: No never_sent closure commits and zero new orders reach Kraken.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    wallet_id, cid = wallet_case.credential.wallet_public_id, request.client_order_id
    await _change_status(wallet_case, await wallet_case.command(request), "failed")
    assert await wallet_case.facts(cid) == set()
    native_id = wallet_case.venue.accept(request)
    gate = wallet_case.gate()
    if operation.startswith("terminal"):
        wallet_case.venue.finish(native_id, "0.1", record=False)
        async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
            with pytest.raises(WalletReleaseRefusedError, match="settlement delay"):
                await gate.release(session, cid)
        async with wallet_case.primary.session() as session:
            terminal = await session.get(LiveWalletReservationFact, (wallet_id, cid, "terminal"))
            assert terminal is not None
            assert terminal.detail == {"exchange_id": native_id, "filled": "0.1"}
            reservation = (await LiveWalletStore(session, wallet_id).reservations())[cid]
            assert reservation.accepted and reservation.send is None
        assert await wallet_case.facts(cid) == {"terminal"}

    wallet_case.venue.calls.clear()
    if operation == "terminal-submit":
        with pytest.raises(LiveSubmitRefusalError):
            await gate.submit(request)
        assert wallet_case.venue.calls == []
    elif operation == "open-submit-after-refresh":
        await gate.refresh()
        wallet_case.venue.finish(native_id, "0.1", record=False)
        wallet_case.venue.calls.clear()
        with pytest.raises(LiveSubmitRefusalError):
            await gate.submit(request)
        assert wallet_case.venue.calls == []
        await gate.refresh()
    else:
        await gate.refresh()

    if operation == "open-refresh":
        assert "OpenOrders" in wallet_case.venue.calls
        assert wallet_case.venue.open[native_id]["cl_ord_id"] == cid
        assert await wallet_case.venue_id(cid) == native_id
        async with wallet_case.primary.session() as session:
            snapshot = await LiveWalletStore(session, wallet_id).last_snapshot()
            assert snapshot is not None
            assert [order.client_id for order in snapshot.evidence.orders] == [cid]
    else:
        assert wallet_case.venue.closed[native_id]["cl_ord_id"] == cid
    wallet_case.venue.create_order.assert_not_awaited()
    async with wallet_case.primary.session() as session:
        closed = await session.get(LiveWalletReservationFact, (wallet_id, cid, "closed"))
        assert closed is None
