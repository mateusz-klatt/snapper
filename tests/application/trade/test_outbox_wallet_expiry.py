"""Wallet send and outbox expiry must choose one durable winner."""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.outbox import _ExpiryOutcome
from snapper.data import order_resolution_dispatch
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock


async def _stale_create(case: WalletCase) -> tuple[ExchangeOrderRequest, TradeCommandRow]:
    """Admit an order whose outbox TTL has already elapsed."""
    await case.observation("0")
    request = case.request(0.2)
    row = case.command_row(request)
    row["created_at"] -= timedelta(seconds=80)
    _, public_id = await insert_wallet_admitted_command(case.primary, row)
    command = await case.primary.get_trade_command_by_public_id(public_id, datetime.now(UTC))
    assert command is not None
    return request, command


async def _check_expiry_replay(
    case: WalletCase,
    request: ExchangeOrderRequest,
    command: TradeCommandRow,
    callback: AsyncMock,
    *,
    expired: bool,
) -> None:
    """Retry the stale delivery on new dispatcher and gate instances after both commits."""
    outbox = OutboxDispatcher(repository=case.rival, dispatch_ttl_s=30, expire_fn=callback)
    outcome = await outbox._expire_if_stale(command)
    assert outcome is (_ExpiryOutcome.HANDLED if expired else _ExpiryOutcome.SUBMIT_EVIDENCE)
    with pytest.raises(
        LiveSubmitRefusalError if expired else LiveWalletSubmitAlreadyStartedError
    ) as refusal:
        await case.gate().submit(request)
    assert refusal.value.__cause__ is None, repr(refusal.value.__cause__)
    current = await case.primary.get_trade_command_by_public_id(
        command["public_id"], datetime.now(UTC)
    )
    assert current is not None
    assert current["status"] == ("expired" if expired else "created")
    assert await case.facts(request.client_order_id) == ({"closed"} if expired else {"started"})
    assert case.venue.create_order.await_count == int(not expired)
    assert callback.await_count == int(expired)


@pytest.mark.parametrize("expired", [True, False])
async def test_wallet_claim_and_expiry_replay(wallet_case: WalletCase, expired: bool) -> None:
    """Keep TTL cleanup and a wallet send mutually exclusive across restart.

    Given: A delayed CREATE and an admitted wallet reservation.
    When: Expiry or a wallet send commits first, then both paths retry.
    Then: The loser cannot publish, expire a sent order or release its reservation.
    """
    case = wallet_case
    request, command = await _stale_create(case)
    callback = AsyncMock()
    outbox = OutboxDispatcher(repository=case.primary, dispatch_ttl_s=30, expire_fn=callback)
    if expired:
        await outbox._expire_if_stale(command)
        callback.assert_awaited_once_with(command)
    else:
        await case.gate().submit(request)
        key = GuardKey(request.wallet_public_id, "kraken", request.client_order_id)
        assert not await case.primary.has_order_submit_evidence(key)
        for wallet, exchange in ((str(uuid7()), "kraken"), (key.wallet_public_id, "coinbase")):
            other = GuardKey(wallet, exchange, key.client_order_id)
            assert not await case.primary.has_order_submit_evidence(other, include_started=True)
        now = datetime.now(UTC)
        assert not await case.primary.cas_trade_command_status(
            command["public_id"],
            "created",
            "expired",
            now,
            command["session_id"],
            command["sequence_id"],
        )
    await _check_expiry_replay(case, request, command, callback, expired=expired)


async def _wait_for_blocked_writer(case: WalletCase, blocker: int) -> None:
    """Observe the competing database connection actually waiting for the winning transaction."""
    async with asyncio.timeout(5), case.primary.session() as watcher:
        query = text(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks WHERE NOT granted "
            "AND locktype = 'advisory' AND objsubid = 2 AND :pid = ANY(pg_blocking_pids(pid)))"
        )
        while not await watcher.scalar(query, {"pid": blocker}):
            await asyncio.sleep(0.01)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("expired", [True, False])
async def test_postgresql_expiry_waits_for_wallet_claim_or_wins(
    monkeypatch: pytest.MonkeyPatch, expired: bool
) -> None:
    """Serialize a delayed executor and a TTL writer on separate database connections.

    Given: A CREATE already read by the outbox and a delayed executor.
    When: Either reaches the decision under lock while its competitor starts.
    Then: The competitor waits, loses and cannot undo the decision on restart.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        request, command = await _stale_create(case)
        callback = AsyncMock()
        outbox = OutboxDispatcher(repository=case.primary, dispatch_ttl_s=30, expire_fn=callback)
        ready: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        release = asyncio.Event()
        lock = case.primary._lock_lifecycle_command
        unsent = order_resolution_dispatch._require_unsent

        async def pause(session: AsyncSession) -> None:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            ready.set_result(pid)
            await release.wait()

        async def locked(
            session: AsyncSession, public_id: str, resurrecting: bool, *, expiring: bool
        ) -> TradeCommand | None:
            result = await lock(session, public_id, resurrecting, expiring=expiring)
            await pause(session)
            return result

        async def checked(session: AsyncSession, key: GuardKey, row: TradeCommand) -> None:
            await unsent(session, key, row)
            await pause(session)

        async def send() -> None:
            if expired:
                with pytest.raises(LiveSubmitRefusalError):
                    await case.gate(case.rival).submit(request)
            else:
                await case.gate(case.rival).submit(request)

        async def expire() -> None:
            assert await outbox._expire_if_stale(command) is _ExpiryOutcome.HANDLED

        if expired:
            monkeypatch.setattr(case.primary, "_lock_lifecycle_command", locked)
        else:
            monkeypatch.setattr(order_resolution_dispatch, "_require_unsent", checked)
        async with asyncio.TaskGroup() as group:
            group.create_task(expire() if expired else send())
            pid = await asyncio.wait_for(ready, 5)
            group.create_task(send() if expired else expire())
            await _wait_for_blocked_writer(case, pid)
            release.set()
        await _check_expiry_replay(case, request, command, callback, expired=expired)


@pytest.mark.parametrize("same_wallet", [True, False])
async def test_expiry_rechecks_scoped_venue_evidence(
    wallet_case: WalletCase, same_wallet: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recheck events that committed between the optimistic outbox probe and expiry.

    Given: A delayed command with no previous evidence.
    When: A venue event becomes durable for this wallet or a different wallet.
    Then: Only evidence for the same wallet prevents expiry and its release callback.
    """
    case = wallet_case
    request, command = await _stale_create(case)
    callback = AsyncMock()
    outbox = OutboxDispatcher(repository=case.primary, dispatch_ttl_s=30, expire_fn=callback)
    probe = case.primary.has_order_submit_evidence

    async def record_after_probe(identity: GuardKey, *, include_started: bool) -> bool:
        result = await probe(identity, include_started=include_started)
        assert not result
        now = datetime.now(UTC)
        async with case.rival.session() as session:
            session.add(
                VenueEvent(
                    event_type="order_submit_unknown",
                    shard_key="wallet-test",
                    exchange="kraken",
                    instrument=request.symbol,
                    mode="live",
                    client_order_id=request.client_order_id,
                    wallet_public_id=identity.wallet_public_id if same_wallet else str(uuid7()),
                    received_at=now,
                    timestamp=now,
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
            await session.commit()
        return result

    monkeypatch.setattr(case.primary, "has_order_submit_evidence", record_after_probe)
    await outbox._expire_if_stale(command)
    assert callback.await_count == int(not same_wallet)
    status = await case.primary.get_current_trade_command_status(command["public_id"])
    assert status == ("created" if same_wallet else "expired")
    case.venue.create_order.assert_not_awaited()
