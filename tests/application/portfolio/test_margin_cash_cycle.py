"""Exercise the actual wallet fence and pending store without contacting Kraken."""

import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import uuid7

import pytest

from snapper.application.portfolio.margin_cash_cycle import MarginCashCycle
from snapper.application.portfolio.margin_cash_cycle import current_margin_cash_method
from snapper.application.portfolio.margin_cash_cycle import margin_cash_key_current
from snapper.application.portfolio.margin_cash_observation import PendingMarginRead
from snapper.application.portfolio.margin_cash_writer import restore_pending_margin_cash_capture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import list_eligible_margin_cash_pending
from snapper.data.margin_cash_pending import load_margin_cash_pending
from tests.application.portfolio.test_margin_cash_writer import _CAPTURE
from tests.data.test_margin_capture_binding import _observe
from tests.data.test_margin_capture_binding import _read
from tests.data.test_margin_capture_binding import capture_database
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET


@pytest.fixture
async def cycle(tmp_path: Path) -> AsyncIterator[MarginCashCycle]:
    """Select the actual current credential and classification from SQLite."""
    async with capture_database(tmp_path) as repo:
        assert await current_margin_cash_method(repo, WALLET) is None
        identity = await _observe(repo)
        method = await current_margin_cash_method(repo, WALLET)
        assert method is not None
        yield MarginCashCycle(repo, identity, method, NOW, lambda: NOW + timedelta(seconds=82))


async def _reading(cycle: MarginCashCycle) -> PendingMarginRead:
    """Bind the example raw reply to the genuine observed poll."""
    key = cycle.identity.credential
    binding = await _read(cycle.repository, cycle.identity)
    assert binding is not None
    capture = replace(
        _CAPTURE,
        wallet_public_id=WALLET,
        scope=NativeLedgerScope("account", key.public_id, key.timestamp.isoformat()),
        started_at=NOW + timedelta(seconds=5),
        completed_at=NOW + timedelta(seconds=15),
        watermark_before=0,
        watermark_after=0,
    )
    return PendingMarginRead(str(uuid7()), binding, capture)


async def _insert(cycle: MarginCashCycle) -> PendingMarginRead:
    """Commit just the candidate as the observer would before waiting."""
    pending = await _reading(cycle)
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert await cycle.append(session, pending)
        await session.commit()
    return pending


async def _decision(
    cycle: MarginCashCycle, pending: PendingMarginRead
) -> PortfolioMarginCashPendingDisposition | None:
    """Inspect a committed disposition from a separate session."""
    async with cycle.repository.session() as session:
        return await session.get(PortfolioMarginCashPendingDisposition, pending.public_id)


async def test_cycle_rechecks_credential_without_requiring_a_new_capture(
    cycle: MarginCashCycle,
) -> None:
    """Allow an ordinary ledger pass only with the executor's actual key.

    Given: One loaded API credential.
    When: The exchange, public key ID, kind or timestamp changes.
    Then: The old identity no longer passes the key check.
    """
    key = cycle.identity.credential
    assert await margin_cash_key_current(cycle.repository, key)
    for other in (
        replace(key, timestamp=NOW),
        replace(key, public_id=str(uuid7())),
        replace(key, exchange="kraken_futures"),
        replace(key, credential_type="other"),
    ):
        assert not await margin_cash_key_current(cycle.repository, other)


async def test_cycle_ignores_nonmargin_method(tmp_path: Path) -> None:
    """Leave other methods to the generic dispatcher.

    Given: A wallet classified for Spot execution replay.
    When: Its active method is resolved.
    Then: It cannot run a margin cash cycle.
    """
    async with capture_database(tmp_path) as repo:
        await _observe(repo, "spot_execution_replay")
        assert await current_margin_cash_method(repo, WALLET) is None


async def test_candidate_cannot_be_reclaimed_after_restart(cycle: MarginCashCycle) -> None:
    """Bind a pending row to the unique owner of its insert.

    Given: The observer committed one capture and restarted before processing.
    When: The same evidence is presented to the old and new cycles.
    Then: Only the original cycle ever owns it and it can only expire after restart.
    """
    pending = await _insert(cycle)
    assert cycle.owns(pending)
    assert not cycle.owns(replace(pending, public_id=str(uuid7())))
    restarted = replace(cycle)
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert not await cycle.append(session, await _reading(cycle))
        assert not await restarted.append(session, pending)
        await session.commit()
    assert not restarted.owns(pending)
    await restarted.finish("observation_failed")
    assert await _decision(cycle, pending) is None
    restarted.clock = lambda: pending.binding.authoritative_until + timedelta(microseconds=1)
    await restarted.finish("observation_failed")
    decision = await _decision(cycle, pending)
    assert decision is not None
    assert (decision.status, decision.reason) == ("expired", "capture_expired")


async def test_refusal_keeps_original_raw_evidence_and_deadline(cycle: MarginCashCycle) -> None:
    """Record an interruption once without overwriting its later audit.

    Given: A candidate and a completed order before its receipt arrived.
    When: The refusal is recorded and cleanup is retried at a later time.
    Then: The immutable decision, account, key, state and timestamps survive.
    """
    pending = await _insert(cycle)
    at = cycle.clock()
    await cycle.finish("order_interrupted_capture")
    cycle.clock = lambda: pending.binding.authoritative_until
    await cycle.finish("capture_superseded")
    decision = await _decision(cycle, pending)
    assert decision is not None
    assert (decision.status, decision.reason, decision.processed_at) == (
        "refused",
        "order_interrupted_capture",
        at,
    )
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        row = await load_margin_cash_pending(session, pending.public_id)
        assert row is not None
        assert row.raw_evidence["balances_json"] == pending.capture.balances_json
        assert row.scope.account_scope == pending.capture.scope.account_id
        assert row.scope.credential_timestamp == cycle.identity.credential.timestamp
        assert row.scope.method_config_revision_id == cycle.method.revision_id
        assert row.authoritative_until == pending.binding.authoritative_until
        assert row.venue_account_state_id == cycle.identity.state_id
        assert row.venue_account_observation_id == pending.binding.observation_id


async def test_open_inventory_is_already_refused_when_the_row_commits(
    cycle: MarginCashCycle,
) -> None:
    """Bind the raw evidence and refusal in the same wallet transaction.

    Given: A stable read with an open native lot.
    When: The capture is retained and a fresh cycle tries to find candidates.
    Then: The original facts are available for inspection but never eligible for settlement.
    """
    base = await _reading(cycle)
    inventory = '{"orders":{},"positions":{"T1":{"ordertxid":"O1","vol":"1.0"}}}'
    pending = replace(
        base, capture=replace(base.capture, position_ids=("T1",), open_inventory_json=inventory)
    )
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert await cycle.append(session, pending)
        await session.rollback()
    assert await _decision(cycle, pending) is None
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert await load_margin_cash_pending(session, pending.public_id) is None
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert await cycle.append(session, pending)
        await session.commit()
    assert not cycle.owns(pending)
    assert not replace(cycle).owns(pending)
    decision = await _decision(cycle, pending)
    assert decision is not None
    assert (decision.status, decision.reason) == ("refused", "account_capture_position_not_flat")
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        row = await load_margin_cash_pending(session, pending.public_id)
        assert row is not None
        assert restore_pending_margin_cash_capture(row).open_inventory_json == inventory
        assert not await list_eligible_margin_cash_pending(
            session, row.scope, wire_end_at=cycle.clock(), now=cycle.clock(), limit=1
        )
        legacy = replace(
            row,
            raw_evidence={
                key: value for key, value in row.raw_evidence.items() if key != "open_inventory_v1"
            },
        )
        recovered = restore_pending_margin_cash_capture(legacy)
        assert recovered.open_inventory_json is None
        assert recovered.position_ids == ("T1",)


async def test_refused_capture_limits_the_whole_serialized_record(
    cycle: MarginCashCycle,
) -> None:
    """Bound the stored row even when the inventory projection itself is small.

    Given: One open lot and a large balance envelope.
    When: The observer tries to append the refused evidence.
    Then: Neither capture nor disposition is written.
    """
    base = await _reading(cycle)
    balances = json.dumps(
        {"ZEUR": {"balance": "20", "hold_trade": "0", "extra": "0" * (130 * 1024)}}
    )
    pending = replace(
        base,
        capture=replace(
            base.capture,
            balances_json=balances,
            position_ids=("T1",),
            open_inventory_json='{"orders":{},"positions":{"T1":{"vol":"1.0"}}}',
        ),
    )
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert not await cycle.append(session, pending)
        assert await load_margin_cash_pending(session, pending.public_id) is None
        await session.commit()
    assert await _decision(cycle, pending) is None


async def test_candidate_cannot_cross_method_poll_or_clock(cycle: MarginCashCycle) -> None:
    """Reject the wrong attempt before persisting private data.

    Given: Valid native data and a current observation.
    When: Either method identifier, the state ID or the ordinary clock differs.
    Then: No candidate is accepted under the changed binding.
    """
    pending = await _reading(cycle)
    for other in (
        replace(cycle, identity=replace(cycle.identity, state_id=cycle.identity.state_id + 1)),
        replace(cycle, method=replace(cycle.method, public_id=str(uuid7()))),
        replace(cycle, method=replace(cycle.method, revision_id=cycle.method.revision_id + 1)),
        replace(cycle, account_started_at=pending.capture.started_at + timedelta(microseconds=1)),
        replace(cycle, account_started_at=pending.capture.started_at - timedelta(seconds=61)),
    ):
        async with cycle.repository.live_wallet_writer(WALLET) as session:
            assert not await other.append(session, pending)
            assert not other.owns(pending)
            assert await load_margin_cash_pending(session, pending.public_id) is None


async def test_cycle_cleanup_tolerates_rollback_and_timeout(cycle: MarginCashCycle) -> None:
    """Keep transient cleanup failures separate from verdict publication.

    Given: An insert rolled back during commit, followed by another attempt.
    When: A later cleanup times out before it takes its fence.
    Then: Neither failure manufactures a decision and the next cycle can expire the row.
    """
    pending = await _reading(cycle)
    async with cycle.repository.live_wallet_writer(WALLET) as session:
        assert await cycle.append(session, pending)
        await session.rollback()
    await cycle.finish("capture_superseded")
    assert await _decision(cycle, pending) is None
    other = replace(cycle)
    later = await _insert(other)
    with patch.object(other.repository, "live_wallet_writer", side_effect=TimeoutError):
        await other.finish("observation_failed")
    assert await _decision(cycle, later) is None
    other.clock = lambda: later.binding.authoritative_until + timedelta(seconds=1)
    await other.finish("observation_failed")
    decision = await _decision(other, later)
    assert decision is not None and decision.status == "expired"
