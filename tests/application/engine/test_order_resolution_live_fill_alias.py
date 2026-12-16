"""Verify that live coordinator accounting shares the durable native fill identity."""

from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow
from tests.application.engine import test_order_resolution_trader as trader_fixtures
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row

_TOPIC = "orders.events.kraken.BTC-USD.executed"
_KEY = GuardKey(WALLET, "kraken", "cid-1")


@pytest.fixture
async def alias_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated store for venue events, checkpoints and bookings."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'aliases.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _wire_live_handler(
    monkeypatch: pytest.MonkeyPatch, repo: SQLAlchemyRepository
) -> tuple[TraderCoordinator, TradingEngineService]:
    """Set up the real coordinator booking and checkpoint paths for a single live engine."""
    coord = trader_fixtures.coordinator(monkeypatch, repo)
    live = trader_fixtures.engine()
    coord.engines["live"] = live
    monkeypatch.setattr(coord, "_project_paired_execution_leg_fill", AsyncMock())
    monkeypatch.setattr(coord, "_sync_position_cycle_on_fill", AsyncMock())
    monkeypatch.setattr(coord, "_persist_position_projection", AsyncMock())
    return coord, live


async def _record_native_fill(
    repo: SQLAlchemyRepository, engine: TradingEngineService, sequence: int
) -> None:
    """Record a fill whose native identifiers both name the same durable execution."""
    fields: VenueEventInsertRow = {
        "exec_id": f"E{sequence}",
        "trade_id": f"T{sequence}",
        "cum_fill_size": float(sequence),
        "sequence_id": sequence,
        "venue_timestamp": NOW,
        "fee_asset": "USD",
        "fee": 0.0,
    }
    await trader_fixtures._record_recovery_fill(repo, engine._shard_key, fields)


@pytest.mark.parametrize(("first", "redelivery"), [("E1", "T1"), ("T1", "E1")])
async def test_live_redelivery_uses_one_booking_for_both_native_ids(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    first: str,
    redelivery: str,
) -> None:
    """Apply each execution once across native aliases.

    Given: A durable fill with both native aliases and a separate equal-size fill.
    When: Both aliases arrive for the first fill, then the separate fill arrives.
    Then: The engine and trade service each book both distinct fills once.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    persist = AsyncMock(wraps=coord._persist_checkpoint)
    monkeypatch.setattr(coord, "_persist_checkpoint", persist)

    publication = trader_fixtures.fill(first)
    await coord._handle_execution_fill(_TOPIC, publication)
    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill(redelivery))

    guard = trader_fixtures.guard_of(coord)
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert await guard.booked_exec_keys(_KEY) == {"E1"}
    assert coord._unbooked_fills == {}
    persist.assert_awaited_once_with(live._shard_key, consumed_fill=publication)
    assert publication.trade_id == first

    await _record_native_fill(alias_repo, live, 2)
    distinct = trader_fixtures.fill("T2").model_copy(update={"size": 2.0, "sequence_id": 2})
    await coord._handle_execution_fill(_TOPIC, distinct)

    assert live.position_qty == 2.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 2.0
    assert await guard.booked_exec_keys(_KEY) == {"E1", "E2"}


@pytest.mark.parametrize(("previous", "redelivery"), [("E1", "T1"), ("T1", "E1")])
@pytest.mark.parametrize("durable_booking", [False, True])
async def test_live_redelivery_matches_legacy_and_pending_alias_bookings(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    previous: str,
    redelivery: str,
    durable_booking: bool,
) -> None:
    """Suppress a redelivery while either alias is already booked.

    Given: A fill is pending or durably booked under one of its native aliases.
    When: The other native alias arrives for the same fill.
    Then: Positions and booking records stay unchanged and the guard stays closed.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    reopen = AsyncMock()
    guard = trader_fixtures.guard_of(coord)
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)
    await _record_native_fill(alias_repo, live, 1)
    row = booked_row("cid-1", previous, 1.0)
    if durable_booking:
        await alias_repo.upsert_checkpoint(checkpoint_row(), booked_fills=[row])
    else:
        coord._unbooked_fills[live._shard_key] = [row]

    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill(redelivery))

    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    if durable_booking:
        assert await guard.booked_exec_keys(_KEY) == {previous}
    else:
        assert coord._unbooked_fills[live._shard_key] == [row]


@pytest.mark.parametrize("foreign_scope", ["wallet_public_id", "exchange", "client_order_id"])
async def test_live_redelivery_checks_pending_bookings_in_the_same_order_scope(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    foreign_scope: str,
) -> None:
    """Compare pending booking aliases within the same order scope.

    Given: An alias is pending for a different wallet, exchange or order.
    When: A proven fill arrives with that alias in its own scope.
    Then: Both pending records remain and the new fill changes only its own position.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    foreign = booked_row("cid-1", "T1", 1.0)
    if foreign_scope == "wallet_public_id":
        foreign["wallet_public_id"] = "another-wallet"
    elif foreign_scope == "exchange":
        foreign["exchange"] = "kraken_futures"
    else:
        foreign["client_order_id"] = "another-client-order"
    coord._unbooked_fills[live._shard_key] = [foreign]
    monkeypatch.setattr(coord, "_persist_checkpoint", AsyncMock())

    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert [row["exec_key"] for row in coord._unbooked_fills[live._shard_key]] == ["T1", "E1"]


@pytest.mark.parametrize("failure", ["ambiguous", "unavailable"])
async def test_live_alias_lookup_failure_keeps_the_engine_and_projection_unchanged(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    failure: str,
) -> None:
    """Quarantine the projection when native alias evidence cannot be verified.

    Given: The durable lookup fails or returns contradictory alias evidence.
    When: A live fill arrives with a native identifier.
    Then: The guard is not reopened and no position or booking is updated.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    publication = trader_fixtures.fill("T1")
    reopen = AsyncMock()
    monkeypatch.setattr(trader_fixtures.guard_of(coord), "reopen_after_late_fill", reopen)
    if failure == "ambiguous":
        event = coord._live_fill_event(publication, live)
        event["exec_id"] = "E1"
        contradictory = event.copy()
        contradictory["exec_id"] = "E2"
        lookup = AsyncMock(return_value=[event, contradictory])
    else:
        lookup = AsyncMock(side_effect=OSError("store unavailable"))
    monkeypatch.setattr(alias_repo, "get_fill_venue_events_for_order_identity", lookup)

    with pytest.raises((OSError, ValueError), match="store unavailable|ambiguous execution alias"):
        await coord._handle_execution_fill(_TOPIC, publication)

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    assert coord._unbooked_fills == {}
