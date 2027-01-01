"""Exercise bounded Kraken trade-group capture with synthetic reads and a real wallet fence."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import ccxt
import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_trade_group_capture as capture
from snapper.application.portfolio.margin_cash_trade_group_capture import SpotTradeGroupGap
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.data.kraken_spot_trade_group_store import load_spot_trade_group_evidence
from snapper.data.margin_capture_binding import load_margin_capture_binding
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.models import LiveWalletReservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookupOperation
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from tests.data.test_margin_capture_binding import _observe
from tests.data.test_margin_capture_binding import capture_database
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.infrastructure.exchanges.test_kraken_spot_consolidation import _ORDER
from tests.infrastructure.exchanges.test_kraken_spot_consolidation import _TIME
from tests.infrastructure.exchanges.test_kraken_spot_consolidation import _Venue


class _Capture:
    """Use the real pending scope and store with an instrumented offline provider."""

    def __init__(self, repository: SQLAlchemyRepository, scope: MarginCashPendingScope) -> None:
        """Bind the fake client's selected key to the fixture's active SQL revision."""
        self.repo = repository
        self.usable = True
        self.gap = SpotTradeGroupGap(scope, "group", frozenset({_ORDER}))
        self.venue = _Venue()
        self.client = MagicMock(spec=KrakenExchangeClient)
        self.client.execution_client_selection.return_value = ExecutionClientSelection(
            wallet_public_id=scope.wallet_public_id,
            exchange=scope.exchange,
            mode=scope.mode,
            environment="production",
            credential_public_id=scope.credential_public_id,
            credential_timestamp=scope.credential_timestamp,
            public_api_origin="https://api.kraken.com",
        )
        self.client.private_rest_busy.return_value = False
        self.client.read_spot_trade_group_lookup.side_effect = self.venue.read

    async def run(self) -> bool:
        """Call the public acquisition boundary with this cycle's sticky guard."""
        return await capture.capture_spot_trade_group_evidence(
            self.repo, self.client, self.gap, lambda: self.usable
        )

    async def saved(self) -> tuple[KrakenSpotTradeGroup, ...]:
        """Read both possible aggregates through the actual scoped evidence store."""
        async with self.repo.session() as session:
            return await load_spot_trade_group_evidence(
                session, self.gap.scope, frozenset({"group", "other-group"}), datetime.now(UTC)
            )


@pytest.fixture
async def cycle(tmp_path: Path) -> AsyncIterator[_Capture]:
    """Build the actual active wallet, key and reconciliation method for capture."""
    async with capture_database(tmp_path) as repo:
        identity = await _observe(repo)
        async with repo.session() as session:
            bound = await load_margin_capture_binding(session, identity, NOW)
        assert bound is not None
        key = identity.credential
        yield _Capture(
            repo,
            MarginCashPendingScope(
                WALLET,
                bound.method_config_public_id,
                bound.method_config_revision_id,
                "account",
                key.public_id,
                key.timestamp,
            ),
        )


async def test_exact_provider_group_is_read_before_any_wallet_fence(cycle: _Capture) -> None:
    """Persist just the requested group after all native response checks finish.

    Given: The authenticated order has two valid consolidations.
    When: Each provider callback can independently take the actual wallet fence.
    Then: The exact lookup and the two order views run first, and only the named group commits.
    """
    venue = cycle.venue
    time = _TIME + Decimal("0.000000001")
    venue.rows["part-c"] = venue.rows["part-a"] | {"trade_id": 3, "time": time}
    venue.rows["part-d"] = venue.rows["part-b"] | {"trade_id": 4, "time": time}
    venue.rows["other-group"] = venue.rows["group"] | {"time": time, "ledgers": ["ledger-2"]}
    venue.false.extend(("part-c", "part-d"))
    venue.true.append("other-group")
    venue.executed = "0.00400000"

    async def unlocked(
        operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Witness the released fence and absence of partial evidence before every request."""
        async with cycle.repo.live_wallet_writer(WALLET) as session:
            await session.commit()
        assert await cycle.saved() == ()
        return await venue.read(operation, params)

    cycle.client.read_spot_trade_group_lookup.side_effect = unlocked
    assert await cycle.run()
    assert venue.calls[0] == ("QueryTrades", {"txid": "group", "ledgers": True})
    assert [operation for operation, _ in venue.calls] == [
        "QueryTrades",
        "QueryOrders",
        "QueryOrders",
        "QueryTrades",
    ]
    (stored,) = await cycle.saved()
    assert stored.order_id == _ORDER
    assert stored.aggregate_trade_id == "group"
    assert stored.ledger_ids == ("ledger-1",)


@pytest.mark.parametrize("stop", ["guard", "busy", "key", "empty"])
async def test_initial_veto_skips_all_private_reads(cycle: _Capture, stop: str) -> None:
    """Leave the venue untouched when the initial budget or binding is not usable.

    Given: A known gap on a live wallet.
    When: The client is busy, the key differs, the cycle is interrupted or no candidate exists.
    Then: Nothing reaches Kraken and no proof is saved.
    """
    if stop == "guard":
        cycle.usable = False
    elif stop == "busy":
        cycle.client.private_rest_busy.return_value = True
    elif stop == "key":
        cycle.client.execution_client_selection.return_value = None
    else:
        cycle.gap = replace(cycle.gap, candidate_order_ids=frozenset())
    assert not await cycle.run()
    cycle.client.read_spot_trade_group_lookup.assert_not_awaited()
    assert await cycle.saved() == ()


@pytest.mark.parametrize("veto", ["foreign_order", "interrupted", "wrong_group"])
async def test_lookup_stops_at_the_first_invalid_boundary(cycle: _Capture, veto: str) -> None:
    """Refuse a foreign order, a mid-read interruption or proof for another group.

    Given: The initial aggregate lookup reads one native trade.
    When: It does not lead to an uninterrupted proof for the requested aggregate.
    Then: No unauthorized order lookup or partial evidence is kept.
    """
    if veto == "foreign_order":
        cycle.gap = replace(cycle.gap, candidate_order_ids=frozenset({"other"}))
    if veto == "wrong_group":
        cycle.venue.rows["other-group"] = cycle.venue.rows["group"]
        cycle.venue.true = ["other-group"]

    async def read(
        operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Expose the interruption after receiving the complete first response."""
        reply = await cycle.venue.read(operation, params)
        if veto == "interrupted":
            cycle.usable = False
        return reply

    cycle.client.read_spot_trade_group_lookup.side_effect = read
    assert not await cycle.run()
    assert len(cycle.venue.calls) == (4 if veto == "wrong_group" else 1)
    assert await cycle.saved() == ()


async def test_authentication_budget_caps_large_order_lookup(cycle: _Capture) -> None:
    """Decline before a seventh authenticated request can be sent.

    Given: More raw parts than the three trade batches left after discovery and the two order reads.
    When: The resolver requests a fourth batch.
    Then: The capture refuses the partial result after six actual calls.
    """
    for i in range(65):
        key = f"additional-{i}"
        cycle.venue.false.append(key)
        cycle.venue.rows[key] = cycle.venue.rows["part-a"] | {"trade_id": i + 3}
    assert not await cycle.run()
    assert len(cycle.venue.calls) == 6
    assert await cycle.saved() == ()


@pytest.mark.parametrize("changed", ["credential", "method", "reservation"])
async def test_capture_revalidates_current_scope_and_orders_under_fence(
    cycle: _Capture, changed: str
) -> None:
    """Reject evidence when committed SQL authority changes during the venue reads.

    Given: The executor's key and scope match before the first read.
    When: Another transaction rotates the key, replaces the method or reserves a live order.
    Then: Complete native responses cannot be saved under the stale or busy scope.
    """

    async def change_scope() -> None:
        """Commit the competitor in the provider phase, before the capture takes the fence."""
        if changed == "credential":
            await cycle.repo.rotate_wallet_credential(
                cycle.gap.scope.credential_public_id, "replacement", None, SESSION, 7, NOW
            )
        elif changed == "method":
            await cycle.repo.set_portfolio_reconciliation_method_config(
                WALLET, "kraken", "live", "spot_execution_replay", SESSION, 7, NOW
            )
        else:
            async with cycle.repo.live_wallet_writer(WALLET) as session:
                session.add(
                    LiveWalletReservation(
                        wallet_id=WALLET, client_id="busy", intent={}, upper_eur="1"
                    )
                )
                await session.commit()

    async def read(
        operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Commit the change after all expected native rows are available."""
        reply = await cycle.venue.read(operation, params)
        if len(cycle.venue.calls) == 4:
            await change_scope()
        return reply

    cycle.client.read_spot_trade_group_lookup.side_effect = read
    assert not await cycle.run()
    assert len(cycle.venue.calls) == 4
    assert await cycle.saved() == ()


@pytest.mark.parametrize("boundary", ["fence", "method", "store", "deadline"])
async def test_interruption_under_fence_prevents_commit(
    cycle: _Capture, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    """Discard uncommitted evidence if the cycle ends inside the wallet fence.

    Given: A validated group reaches its persistence transaction.
    When: The guard revokes permission at a database boundary or the deadline expires.
    Then: The writer leaves no durable row.
    """
    fence = capture.lock_wallet_fence
    method = capture._active_method
    store = capture.store_spot_trade_group_evidence
    deadline_entered = asyncio.Event()

    async def lock(session: AsyncSession, dialect: str, wallet_id: str) -> None:
        """Take the original fence before invalidating the guard in that scenario."""
        await fence(session, dialect, wallet_id)
        if boundary == "fence":
            cycle.usable = False

    async def check_method(session: AsyncSession, scope: MarginCashPendingScope) -> bool:
        """Read the actual method and simulate an interruption before staging a row."""
        active = await method(session, scope)
        if boundary == "method":
            cycle.usable = False
        return active

    async def stage(
        session: AsyncSession,
        scope: MarginCashPendingScope,
        order_id: str,
        groups: tuple[KrakenSpotTradeGroup, ...],
        observed_at: datetime,
    ) -> None:
        """Stage through the real store before simulating an interrupted cycle."""
        await store(session, scope, order_id, groups, observed_at)
        await session.flush()
        if boundary == "deadline":
            deadline_entered.set()
            await asyncio.Future[None]()
        cycle.usable = False

    monkeypatch.setattr(capture, "lock_wallet_fence", lock)
    monkeypatch.setattr(capture, "_active_method", check_method)
    monkeypatch.setattr(capture, "store_spot_trade_group_evidence", stage)
    if boundary == "deadline":
        monkeypatch.setattr(capture, "_CAPTURE_TIMEOUT_S", 0.5)
    assert not await cycle.run()
    assert deadline_entered.is_set() is (boundary == "deadline")
    assert await cycle.saved() == ()


async def test_provider_failure_never_retries_or_surfaces_the_message(cycle: _Capture) -> None:
    """Treat a permitted provider failure as an ordinary refused observation.

    Given: The authenticated lookup raises a transport error with private details.
    When: The capture attempts the first read.
    Then: The caller gets false, no retry occurs and no evidence is written.
    """
    cycle.client.read_spot_trade_group_lookup.side_effect = ccxt.NetworkError(
        "private exchange text"
    )
    assert not await cycle.run()
    cycle.client.read_spot_trade_group_lookup.assert_awaited_once()
    assert await cycle.saved() == ()


@pytest.mark.parametrize("external", [False, True])
async def test_timeout_and_cancellation_stop_capture_without_writes(
    cycle: _Capture, monkeypatch: pytest.MonkeyPatch, external: bool
) -> None:
    """Bound the local pass and propagate cancellation from its parent task.

    Given: The first private await is backed by a shielded transport invocation.
    When: The capture deadline expires or the scheduler cancels its task.
    Then: No next call or write can occur, and external cancellation remains visible.
    """
    started, release = asyncio.Event(), asyncio.Event()

    async def reply() -> dict[str, object]:
        """Finish independently after the caller has abandoned the private read."""
        await release.wait()
        return {"group": {"ordertxid": _ORDER}}

    worker = asyncio.create_task(reply())

    async def stall(_operation: str, _params: dict[str, object]) -> dict[str, object]:
        """Mirror the client's shield around a blocking private REST invocation."""
        started.set()
        return await asyncio.shield(worker)

    cycle.client.read_spot_trade_group_lookup = AsyncMock(side_effect=stall)
    try:
        if not external:
            monkeypatch.setattr(capture, "_CAPTURE_TIMEOUT_S", 0.05)
            assert not await cycle.run()
        else:
            task = asyncio.create_task(cycle.run())
            await asyncio.wait_for(started.wait(), timeout=1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert not worker.done()
    finally:
        release.set()
        await worker
    cycle.client.read_spot_trade_group_lookup.assert_awaited_once()
    assert await cycle.saved() == ()
