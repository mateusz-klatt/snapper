"""Regression coverage for loss of execution-only exposure during venue gap repair."""

import json
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import update

from snapper.application.engine.gap_coverage import replay_covers_executions
from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Order
from snapper.data.models import OrderBookedFill
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from tests.application.engine import test_order_resolution_trader as fixtures
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import seed_instrument
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET

repository = fixtures.repository
SHARD = f"kraken.BTC-USD.live.w{WALLET[-12:]}"


async def _order(repo: SQLAlchemyRepository, name: str, size: float, when: datetime) -> str:
    """Persist an independently filled order on the same live instrument."""
    pid = str(uuid7())
    async with repo.session() as session:
        session.add(
            Order(
                public_id=pid,
                instrument_public_id=BTC,
                mode="live",
                wallet_public_id=WALLET,
                client_order_id=name,
                exchange_order_id=f"native-{name}",
                created_at=when,
                side="buy",
                order_type="market",
                size=size,
                status="filled",
                timestamp=when,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=10 if name == "old" else 12,
            )
        )
        await session.commit()
    return pid


async def _venue(repo: SQLAlchemyRepository, name: str, size: float, when: datetime) -> int:
    """Record an independent venue fill with both native aliases."""
    return await repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": SHARD,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "mode": "live",
            "instrument": "BTC-USD",
            "side": "buy",
            "status": "filled",
            "timestamp": when,
            "received_at": when,
            "venue_timestamp": when,
            "session_id": SESSION,
            "sequence_id": 1 if name == "old" else 2,
            "client_order_id": name,
            "exchange_order_id": f"native-{name}",
            "exec_id": f"E-{name}",
            "trade_id": f"T-{name}",
            "fill_size": size,
            "cum_fill_size": size,
            "fill_price": 100.0,
            "fee": 0.0,
            "fee_asset": "USD",
        }
    )


async def _legacy(repo: SQLAlchemyRepository, booked: bool) -> None:
    """Persist legacy exposure independently of any venue witness."""
    pid = await _order(repo, "old", 1.0, NOW)
    await repo.insert_execution(
        order_public_id=pid,
        timestamp=NOW,
        executed_at=NOW,
        side="buy",
        status="filled",
        price=100.0,
        size=1.0,
        fee=0.0,
        fee_asset="USD",
        session_id=SESSION,
        sequence_id=11,
        wallet_public_id=WALLET,
        exec_id="E-old",
        trade_id="T-old",
    )
    if booked:
        async with repo.session() as session:
            session.add(
                OrderBookedFill(
                    wallet_public_id=WALLET,
                    exchange="kraken",
                    client_order_id="old",
                    exec_key="E-old",
                    quantity=1.0,
                    shard_key=SHARD,
                    booked_at=NOW,
                )
            )
            await session.commit()


@pytest.mark.parametrize("size", [0.5, 1.0])
@pytest.mark.parametrize("history", ["mixed", "booked", "mirrored", "venue"])
@pytest.mark.parametrize("path", ["fresh", "overlay", "forced", "behind"])
async def test_mixed_restart(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
    size: float,
    history: str,
    path: str,
) -> None:
    """Protect legacy exposure on both restart paths.

    Given: distinct old and fresh orders with optional prior checkpoint and venue mirror.
    When: the same coordinator recovery runs twice against persisted state.
    Then: only complete venue histories replace exposure and advance the checkpoint.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    if history != "venue":
        await _legacy(repository, history == "booked")
    if history == "mirrored":
        await _venue(repository, "old", 1.0, NOW)
    if path != "fresh" and history != "venue":
        initial = fixtures._restart_coordinator(monkeypatch, repository)
        await initial._recover_engine_state()
        assert SHARD in initial._trusted_recovery_shards
        if path == "forced":
            async with repository.session() as session:
                await session.execute(
                    update(TradeProjectionCheckpoint).values(projection_calc_version=1)
                )
                await session.commit()
    prior = await repository.get_checkpoint(SHARD, datetime.now(UTC))
    when = datetime.now(UTC)
    await _order(repository, "new", size, when)
    last = await _venue(repository, "new", size, when)
    if path == "behind" and prior:
        async with repository.session() as session:
            await session.execute(
                update(TradeProjectionCheckpoint).values(last_venue_event_id=last)
            )
            await session.commit()
        prior = await repository.get_checkpoint(SHARD, datetime.now(UTC))
    for _ in range(2):
        coord = fixtures._restart_coordinator(monkeypatch, repository)
        await coord._recover_engine_state()
        engine = next(e for e in coord.engines.values() if e._shard_key == SHARD)
        cp = await repository.get_checkpoint(SHARD, datetime.now(UTC))
        guard = fixtures.guard_of(coord)
        assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "old")) == (
            {"E-old"} if history == "booked" else set()
        )
        assert not coord._recovery_certification_failed
        if history in {"mixed", "booked"}:
            assert SHARD not in coord._trusted_recovery_shards
            assert coord._refuse_failed_recovery_shard(SHARD)
            assert cp == prior
            assert coord._consumed_venue_event_watermarks.get(SHARD, 0) == (
                last if path == "behind" else 0
            )
            expected = 1.0 + (size if path == "overlay" else 0.0)
        else:
            assert SHARD in coord._trusted_recovery_shards
            expected = size + float(history == "mirrored")
            assert cp and cp["last_venue_event_id"] == last
            assert cp["position_qty"] == expected
            assert "E-new" in json.loads(cp["seen_exec_ids"] or "[]")
        assert engine.position_qty == expected
        assert engine.portfolio.cash == 10000.0 - 100.0 * expected
        assert engine.portfolio.turnover == 100.0 * expected
        assert engine.entry_price == 100.0
        if history != "venue":
            assert "E-old" in engine.seen_exec_ids


async def test_exact_matching_and_absorption(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
) -> None:
    """Consume only complete one-to-one witnesses or a proven cumulative prefix.

    Given: one execution with a matching venue mirror.
    When: varying native aliases, duplicates, partial fills and cumulative economics.
    Then: no witness is reused and missing or contradictory deltas prevent replacement.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    await _legacy(repository, False)
    await _venue(repository, "old", 1.0, NOW)
    (event,) = await repository.get_venue_events_after(SHARD, 0)
    (row,) = await repository.get_executions_for_recovery(as_of=None)
    rows = [row]
    monkeypatch.setattr(repository, "get_executions_for_recovery", AsyncMock(return_value=rows))

    async def covers(*events: VenueEventRow) -> bool:
        """Check candidate fills against the controlled recovery snapshot."""
        return await replay_covers_executions(repository, SHARD, WALLET, list(events), set())

    assert await covers(event, event)
    assert not await covers(event, {**event, "fee": 0.1})
    prior: VenueEventRow = {
        **event,
        "id": 0,
        "exec_id": None,
        "trade_id": None,
        "fill_size": 0.25,
        "cum_fill_size": 0.25,
    }
    anchor: VenueEventRow = {**event, "fill_size": 0.75}
    assert await covers(prior, anchor)
    assert not await covers(anchor)
    assert not await covers({**prior, "fill_price": 101.0}, anchor)
    assert not await covers({**prior, "fee": 1.0}, anchor)
    assert not await covers({**prior, "wallet_public_id": SESSION}, anchor)
    assert not await covers({**event, "exchange_order_id": "foreign"})
    row["exec_id"] = None
    row["trade_id"] = "E-old"
    assert await covers(event)
    row["trade_id"] = None
    idless: VenueEventRow = {**event, "exec_id": None, "trade_id": None}
    assert await covers(idless)
    rows.append(row)
    assert not await covers(idless, idless)
    row["size"] = float("inf")
    assert not await covers(idless)


async def test_lineage_and_read_failures(
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
) -> None:
    """Only proven sibling strategies or foreign wallets may be excluded.

    Given: a prior execution with no matching venue fill on this shard.
    When: lineage is ambiguous, inconsistent or unavailable.
    Then: recovery withholds trust even when a checkpoint has no surviving aliases.
    """
    await seed_instrument(repository, BTC, "BTC-USD", None)
    await _legacy(repository, False)
    (row,) = await repository.get_executions_for_recovery(as_of=None)
    snapshot = AsyncMock(return_value=[row])
    monkeypatch.setattr(repository, "get_executions_for_recovery", snapshot)
    lineage = AsyncMock(return_value=({}, {"old"}))
    monkeypatch.setattr(repository, "get_fill_shard_keys_by_client_order_ids", lineage)

    async def covers(key: str = SHARD) -> bool:
        """Try to replace the execution with an empty replay."""
        return await replay_covers_executions(repository, key, WALLET, [], set())

    assert not await covers("bad")
    assert not await covers()
    lineage.return_value = ({}, set())
    assert not await covers()
    lineage.return_value = ({"old": (SHARD, SESSION)}, set())
    assert not await covers()
    lineage.return_value = ({"old": (f"{SHARD}.sibling", WALLET)}, set())
    assert await covers()
    row["wallet_public_id"] = "11111111" + WALLET[8:]
    lineage.return_value = ({}, set())
    assert await covers()
    snapshot.return_value = None
    assert not await covers()
    snapshot.side_effect = OSError("read failed")
    unavailable = fixtures._restart_coordinator(monkeypatch, repository)
    assert not await unavailable._gap_replay_safe(SHARD, WALLET, [])
    assert not unavailable._recovery_certification_failed
    snapshot.side_effect = ExecutionChainError("corrupt chain")
    coord = fixtures._restart_coordinator(monkeypatch, repository)
    assert not await coord._gap_replay_safe(SHARD, WALLET, [])
    assert coord._recovery_certification_failed
