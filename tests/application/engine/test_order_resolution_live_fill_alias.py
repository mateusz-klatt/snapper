"""Verify that live coordinator accounting shares the durable native fill identity."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from pydantic import BaseModel

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import OrderExchange
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _historical_shard_key_for_symbol
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import ExecutionData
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
    repo: SQLAlchemyRepository,
    engine: TradingEngineService,
    sequence: int,
    overrides: VenueEventInsertRow | None = None,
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
    if overrides:
        fields.update(overrides)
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
        row["wallet_public_id"] = WALLET.replace("-", "").upper()
        coord._unbooked_fills[live._shard_key] = [row]
    live.seen_exec_ids[previous] = None
    cross_order_lookup = AsyncMock(side_effect=OSError("store unavailable"))
    monkeypatch.setattr(
        alias_repo, "get_live_fill_venue_events_touching_aliases", cross_order_lookup
    )

    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill(redelivery))

    reopen.assert_not_awaited()
    cross_order_lookup.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    if durable_booking:
        assert await guard.booked_exec_keys(_KEY) == {previous}
    else:
        assert coord._unbooked_fills[live._shard_key] == [row]


@pytest.mark.parametrize("foreign_scope", ["wallet_public_id", "exchange"])
async def test_live_redelivery_checks_pending_bookings_in_the_same_order_scope(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    foreign_scope: str,
) -> None:
    """Compare pending booking aliases within the same order scope.

    Given: An alias is pending for a different wallet or exchange.
    When: A proven fill arrives with that alias in its own scope.
    Then: Both pending records remain and the new fill changes only its own position.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    foreign = booked_row("cid-1", "T1", 1.0)
    if foreign_scope == "wallet_public_id":
        foreign["wallet_public_id"] = "another-wallet"
    else:
        foreign["exchange"] = "kraken_futures"
    coord._unbooked_fills[live._shard_key] = [foreign]
    monkeypatch.setattr(coord, "_persist_checkpoint", AsyncMock())

    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert [row["exec_key"] for row in coord._unbooked_fills[live._shard_key]] == ["T1", "E1"]


@pytest.mark.parametrize("cache", ["warm", "restored", "evicted"])
async def test_live_fill_quarantines_an_alias_reused_by_another_order(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    cache: str,
) -> None:
    """Keep live engine and trade projection aligned when an order reuses an alias.

    Given: Distinct orders in one shard have native execution IDs and a shared
        native trade alias, and the first fill is already accounted for.
    When: The second fill arrives with that alias during runtime, after restore,
        or after both in-memory caches forget the first execution.
    Then: The guard is not reopened and the second fill has no booking or projection.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("E1"))

    checkpoint = await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] is not None
    if cache == "restored":
        coord, live = _wire_live_handler(monkeypatch, alias_repo)
        coord._restore_trade_service_from_checkpoint(checkpoint, live._shard_key, [])
        coord._restore_engine_from_shard(live, live._shard_key, live.instrument)
    if cache == "evicted":
        live.seen_exec_ids.clear()
        coord.trade_service._shards[live._shard_key].seen_exec_ids.clear()
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)
    await _record_native_fill(
        alias_repo, live, 2, {"client_order_id": "cid-2", "trade_id": "T1", "cum_fill_size": 1.0}
    )
    second = trader_fixtures.fill("T1").model_copy(
        update={
            "client_order_id": "cid-2",
            "sequence_id": 2,
            "public_id": "00000000-0000-7000-8000-000000000002",
        }
    )

    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await coord._handle_execution_fill(_TOPIC, second)

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert await guard.booked_exec_keys(_KEY) == {"E1"}
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-2")) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC)) == checkpoint


@pytest.mark.parametrize(("client_id", "published_alias"), [("cid-1", "E1"), ("cid-2", "E2")])
async def test_live_fill_refuses_each_order_when_both_alias_claims_are_already_durable(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    client_id: str,
    published_alias: str,
) -> None:
    """Keep both orders unbooked when neither has unique durable ownership.

    Given: Two orders have committed observations for the same native trade.
    When: Either order's publication arrives first using its distinct execution ID.
    Then: The shared trade alias prevents any booking, guard reopen or checkpoint.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    await _record_native_fill(
        alias_repo, live, 2, {"client_order_id": "cid-2", "trade_id": "T1", "cum_fill_size": 1.0}
    )
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)
    publication = trader_fixtures.fill(published_alias).model_copy(
        update={"client_order_id": client_id}
    )

    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await coord._handle_execution_fill(_TOPIC, publication)

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    assert coord._unbooked_fills == {}
    assert await guard.booked_exec_keys(_KEY) == set()
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-2")) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC)) is None


async def test_live_fill_quarantines_a_pending_alias_on_another_order(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository
) -> None:
    """Hold an alias clash before a conflicting pending booking can be checkpointed.

    Given: Another order in the same shard has a pending booking for the alias.
    When: A newly witnessed fill arrives carrying that alias.
    Then: The pending booking remains alone and the new fill changes no state.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    previous = booked_row("cid-2", "T1", 1.0)
    previous["wallet_public_id"] = WALLET.replace("-", "").upper()
    coord._unbooked_fills[live._shard_key] = [previous]
    reopen = AsyncMock()
    monkeypatch.setattr(trader_fixtures.guard_of(coord), "reopen_after_late_fill", reopen)

    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    assert coord._unbooked_fills[live._shard_key] == [previous]


@pytest.mark.parametrize("retained_alias", ["E1", "T1"])
async def test_live_fill_quarantines_an_alias_only_the_engine_retains(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, retained_alias: str
) -> None:
    """Keep the guard untouched if the engine would reject a new booking.

    Given: The engine remembers a fill ID that the trade projection no longer holds.
    When: A newly witnessed fill arrives with that ID among its native aliases.
    Then: The receipt is refused and neither projection nor the guard changes.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    live.seen_exec_ids[retained_alias] = None
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)

    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    assert await guard.booked_exec_keys(_KEY) == set()


async def _restore_legacy_checkpoint(
    coord: TraderCoordinator,
    live: TradingEngineService,
    repo: SQLAlchemyRepository,
    watermark: int,
    seen_aliases: str = '["E1"]',
) -> TradeProjectionCheckpointRow:
    """Persist and restore a legacy fill checkpoint without any booking receipt."""
    row = checkpoint_row(position=1.0)
    row["shard_key"] = live._shard_key
    row["entry_price"] = 100.0
    row["seen_exec_ids"] = seen_aliases
    row["last_venue_event_id"] = watermark
    await repo.upsert_checkpoint(row)
    checkpoint = await repo.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    coord._restore_trade_service_from_checkpoint(checkpoint, live._shard_key, [])
    coord._restore_engine_from_shard(live, live._shard_key, live.instrument)
    coord._recovered_venue_event_watermarks[live._shard_key] = watermark
    return checkpoint


@pytest.mark.parametrize("redelivery", ["E1", "T1"])
async def test_live_fill_drops_a_proven_legacy_checkpoint_redelivery(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, redelivery: str
) -> None:
    """Keep a settled legacy receipt-free order harmless after restore.

    Given: A durable checkpoint includes a fill's alias and covers its first witness.
    When: Either alias is redelivered for the same order with no durable booking row.
    Then: Positions and checkpoint stay unchanged without reopening or quarantine.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    events = await alias_repo.get_venue_events_after(live._shard_key, 0)
    checkpoint = await _restore_legacy_checkpoint(coord, live, alias_repo, events[0]["id"])
    await _record_native_fill(
        alias_repo,
        live,
        2,
        {
            "exec_id": "E1",
            "trade_id": "T1",
            "cum_fill_size": 1.0,
            "wallet_public_id": WALLET.replace("-", "").upper(),
        },
    )
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    persist = AsyncMock(wraps=coord._persist_checkpoint)
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)
    monkeypatch.setattr(coord, "_persist_checkpoint", persist)

    await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill(redelivery))

    assert not coord._recovery_certification_failed
    reopen.assert_not_awaited()
    persist.assert_not_awaited()
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert await guard.booked_exec_keys(_KEY) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC)) == checkpoint


@pytest.mark.parametrize(
    "checkpoint_proof", ["known-alias", "no-alias", "foreign-wallet", "future-wallet"]
)
async def test_live_fill_requires_legacy_alias_proof_at_watermark_with_empty_caches(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, checkpoint_proof: str
) -> None:
    """Treat the watermark as a replay signal and require the persisted alias.

    Given: The checkpoint covers a durable fill with no booking receipt,
        and neither in-memory cache retains its alias.
    When: The same order's execution is redelivered.
    Then: The alias proves a harmless repeat only for the fill's own wallet.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    witness = (await alias_repo.get_venue_events_after(live._shard_key, 0))[0]
    seen = "[]" if checkpoint_proof == "no-alias" else '["E1"]'
    checkpoint = await _restore_legacy_checkpoint(
        coord, live, alias_repo, witness["id"], seen_aliases=seen
    )
    if checkpoint_proof in ("foreign-wallet", "future-wallet"):
        foreign_wallet = "01975a8b-3c7d-7000-8001-aaaaaaaaaaaa"
        row = checkpoint_row(sequence=2, position=1.0)
        row["shard_key"] = live._shard_key
        row["wallet_public_id"] = foreign_wallet
        row["seen_exec_ids"] = seen
        row["last_venue_event_id"] = witness["id"]
        now = datetime.now(UTC)
        if checkpoint_proof == "future-wallet":
            row["bus_time"] = now + timedelta(minutes=1)
        await alias_repo.upsert_checkpoint(row)
        if checkpoint_proof == "future-wallet":
            assert await alias_repo.get_checkpoint(live._shard_key, now) == checkpoint
        checkpoint = await alias_repo.get_checkpoint(live._shard_key, as_of=None)
        assert checkpoint is not None
        assert checkpoint["wallet_public_id"] == foreign_wallet
    live.seen_exec_ids.clear()
    coord.trade_service._shards[live._shard_key].seen_exec_ids.clear()
    assert coord._recovered_venue_event_watermarks[live._shard_key] == witness["id"]
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)
    publication = trader_fixtures.fill("T1")

    if checkpoint_proof == "known-alias":
        await coord._handle_execution_fill(_TOPIC, publication)
    else:
        with pytest.raises(ValueError, match="live fill aliases conflict"):
            await coord._handle_execution_fill(_TOPIC, publication)

    assert coord._recovery_certification_failed == (checkpoint_proof != "known-alias")
    reopen.assert_not_awaited()
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert await guard.booked_exec_keys(_KEY) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, as_of=None) == checkpoint


@pytest.mark.parametrize(
    "gap",
    [
        "unseen_in_checkpoint",
        "malformed_scope_keys",
        "malformed_alias_elements",
        "empty_scope_keys",
        "before_witness",
        "later_collision",
        "foreign_scope",
        "bounded_overflow",
        "partial_witness",
        "read_failure",
    ],
)
async def test_live_fill_refuses_legacy_overlap_without_consumption_and_ownership(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, gap: str
) -> None:
    """Require both durable consumption and immutable provenance before dropping a fill.

    Given: A live engine remembers the alias but the durable proof is incomplete.
    When: The execution arrives for the same order.
    Then: No receipt, guard or position changes and the coordinator quarantines.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 2, {"client_order_id": "unrelated"})
    await _record_native_fill(alias_repo, live, 1)
    events = await alias_repo.get_venue_events_after(live._shard_key, 0)
    watermark = events[0]["id"] if gap == "before_witness" else events[1]["id"]
    aliases = {
        "unseen_in_checkpoint": '["unrelated"]',
        "malformed_scope_keys": "{}",
        "malformed_alias_elements": '[null, "E1"]',
        "empty_scope_keys": "",
    }
    checkpoint = await _restore_legacy_checkpoint(
        coord, live, alias_repo, watermark, aliases.get(gap, '["E1"]')
    )
    live.seen_exec_ids["E1"] = None
    coord._consumed_venue_event_watermarks[live._shard_key] = events[1]["id"]
    await _set_up_alias_witness_gap(monkeypatch, alias_repo, live, gap)
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)

    with pytest.raises((ValueError, OSError), match="live fill aliases conflict|store unavailable"):
        await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 1.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 1.0
    assert await guard.booked_exec_keys(_KEY) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC)) == checkpoint


async def _set_up_alias_witness_gap(
    monkeypatch: pytest.MonkeyPatch,
    repo: SQLAlchemyRepository,
    live: TradingEngineService,
    gap: str,
) -> None:
    """Make the shard-wide alias lookup incomplete or contradictory."""
    later: VenueEventInsertRow = {"exec_id": "E1", "trade_id": "T1", "cum_fill_size": 1.0}
    if gap == "later_collision":
        later["exec_id"] = "E3"
        later["client_order_id"] = "cid-2"
    elif gap == "foreign_scope":
        later["wallet_public_id"] = "01975a8b-3c7d-7000-8000-cccccccccccc"
    elif gap == "bounded_overflow":
        monkeypatch.setattr("snapper.data.repository._LIVE_FILL_ALIAS_WITNESS_LIMIT", 1)
    elif gap == "partial_witness":
        candidates = await repo.get_venue_events_after(live._shard_key, 0)
        candidate = candidates[-1]
        candidate["trade_id"] = None
        monkeypatch.setattr(
            repo, "get_live_fill_venue_events_touching_aliases", AsyncMock(return_value=[candidate])
        )
    elif gap == "read_failure":
        monkeypatch.setattr(
            repo,
            "get_live_fill_venue_events_touching_aliases",
            AsyncMock(side_effect=OSError("store unavailable")),
        )
    elif gap == "missing_witness":
        monkeypatch.setattr(
            repo, "get_live_fill_venue_events_touching_aliases", AsyncMock(return_value=[])
        )
    if gap in ("later_collision", "foreign_scope", "bounded_overflow"):
        await _record_native_fill(repo, live, 3, later)


@pytest.mark.parametrize(
    "gap",
    ["foreign_scope", "bounded_overflow", "partial_witness", "read_failure", "missing_witness"],
)
async def test_live_fill_refuses_an_unproven_new_alias_owner_with_empty_caches(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, gap: str
) -> None:
    """Quarantine an otherwise new fill if its aliases cannot be tied to one owner.

    Given: The order-specific lookup succeeds, but scope-wide alias evidence is unusable.
    When: A publication arrives with neither in-memory cache containing the alias.
    Then: The receipt, guard and both projections stay untouched.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    await _set_up_alias_witness_gap(monkeypatch, alias_repo, live, gap)
    guard = trader_fixtures.guard_of(coord)
    reopen = AsyncMock()
    monkeypatch.setattr(guard, "reopen_after_late_fill", reopen)

    with pytest.raises((ValueError, OSError), match="live fill aliases conflict|store unavailable"):
        await coord._handle_execution_fill(_TOPIC, trader_fixtures.fill("T1"))

    assert coord._recovery_certification_failed
    reopen.assert_not_awaited()
    assert live.position_qty == 0.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 0.0
    assert await guard.booked_exec_keys(_KEY) == set()
    assert await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC)) is None


@pytest.mark.parametrize("reverse", [False, True], ids=["in-order", "out-of-order"])
async def test_live_fills_on_different_orders_with_distinct_aliases_keep_booking(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, reverse: bool
) -> None:
    """Apply independent fills even when their economics match within the shard.

    Given: Separate orders have identical fill economics and different aliases,
        and their source rows commit in sequence.
    When: The publications arrive in that sequence or in reverse.
    Then: Both positions reflect two executions and each order has its own receipt.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    await _record_native_fill(alias_repo, live, 1)
    await _record_native_fill(
        alias_repo, live, 2, {"client_order_id": "cid-2", "cum_fill_size": 1.0}
    )

    first = trader_fixtures.fill("E1")
    second = trader_fixtures.fill("E2").model_copy(
        update={
            "client_order_id": "cid-2",
            "sequence_id": 2,
            "public_id": "00000000-0000-7000-8000-000000000002",
        }
    )
    earlier, later = (second, first) if reverse else (first, second)
    await coord._handle_execution_fill(_TOPIC, earlier)
    observations = await alias_repo.get_venue_events_after(live._shard_key, 0)
    first_observation = observations[1 if reverse else 0]
    assert coord._consumed_venue_event_watermarks[live._shard_key] == first_observation["id"]
    await coord._handle_execution_fill(_TOPIC, later)

    guard = trader_fixtures.guard_of(coord)
    assert not coord._recovery_certification_failed
    assert live.position_qty == 2.0
    assert coord.trade_service.get_position(live._shard_key).position_qty == 2.0
    assert await guard.booked_exec_keys(_KEY) == {"E1"}
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-2")) == {"E2"}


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


class _RenameReplayExecutor(ExchangeExecutorService[ExchangeClientBase]):
    """Concrete Kraken executor harness for recovery-to-coordinator replay tests."""

    def _create_exchange_client(self) -> ExchangeClientBase:
        """Return a strict mock exchange client."""
        return MagicMock(spec=ExchangeClientBase)

    def _get_exchange_name(self) -> OrderExchange:
        """Return the Kraken exchange discriminator."""
        return ExchangeEnum.KRAKEN


async def _seed_renamed_instrument_order(
    repo: SQLAlchemyRepository,
    t0: datetime,
    t_rename: datetime,
) -> tuple[str, str]:
    """Seed SCD2 XBT-USD -> BTC-USD rename, competing XBT-USD reuse, and active order."""
    sym_a = "00000000-0000-7000-8000-000000000a01"
    sym_b = "00000000-0000-7000-8000-000000000a02"
    inst_a = "00000000-0000-7000-8000-000000000b01"
    inst_b = "00000000-0000-7000-8000-000000000b02"
    ord_a = "00000000-0000-7000-8000-000000000c01"
    session_id = "00000000-0000-7000-8000-000000000901"
    async with repo.session() as s:
        s.add_all(
            [
                Symbol(
                    public_id=sym_a,
                    native_symbol="XBT-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    created_at=t0,
                    timestamp=t0,
                    known_to=t_rename,
                    session_id=session_id,
                    sequence_id=1,
                ),
                Symbol(
                    public_id=sym_a,
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    created_at=t0,
                    timestamp=t_rename,
                    known_to=KNOWN_TO_MAX,
                    session_id=session_id,
                    sequence_id=2,
                ),
                Symbol(
                    public_id=sym_b,
                    native_symbol="XBT-USD",
                    base="XBT",
                    quote="USD",
                    asset_type="crypto",
                    created_at=t_rename,
                    timestamp=t_rename,
                    known_to=KNOWN_TO_MAX,
                    session_id=session_id,
                    sequence_id=3,
                ),
                Instrument(
                    public_id=inst_a,
                    symbol_public_id=sym_a,
                    exchange="kraken",
                    timestamp=t0,
                    known_to=KNOWN_TO_MAX,
                    session_id=session_id,
                    sequence_id=1,
                ),
                Instrument(
                    public_id=inst_b,
                    symbol_public_id=sym_b,
                    exchange="kraken",
                    timestamp=t_rename,
                    known_to=KNOWN_TO_MAX,
                    session_id=session_id,
                    sequence_id=2,
                ),
                Order(
                    public_id=ord_a,
                    instrument_public_id=inst_a,
                    wallet_public_id=WALLET,
                    mode="live",
                    client_order_id="cid-rename",
                    exchange_order_id="OID-A",
                    created_at=t0,
                    timestamp=t0,
                    side="buy",
                    order_type="limit",
                    price=100.0,
                    size=1.0,
                    filled_size=0.0,
                    status="open",
                    session_id=session_id,
                    sequence_id=1,
                    known_to=KNOWN_TO_MAX,
                ),
            ]
        )
        await s.commit()
    return inst_a, session_id


async def _seed_unpublished_rename_fills(
    repo: SQLAlchemyRepository,
    destination_shard: str,
    session_id: str,
    pre_rename_at: datetime,
    post_rename_at: datetime,
) -> tuple[int, str, str]:
    """Insert one valid pre-rename fill plus competing reused and unrelated fills."""
    historical_shard = _historical_shard_key_for_symbol(destination_shard, "BTC-USD", "XBT-USD")
    eth_shard = _historical_shard_key_for_symbol(destination_shard, "BTC-USD", "ETH-USD")
    assert historical_shard is not None
    assert eth_shard is not None
    pre_rename_id = await repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": historical_shard,
            "exchange": "kraken",
            "instrument": "XBT-USD",
            "mode": "live",
            "client_order_id": "cid-rename",
            "side": "buy",
            "status": "partially_filled",
            "fill_price": 100.0,
            "fill_size": 0.4,
            "cum_fill_size": 0.4,
            "fee": 0.02,
            "fee_asset": "USD",
            "exec_id": "e-pre-rename",
            "trade_id": "t-pre-rename",
            "exchange_order_id": "OID-A",
            "wallet_public_id": WALLET,
            "received_at": pre_rename_at,
            "venue_timestamp": pre_rename_at,
            "session_id": session_id,
            "sequence_id": 1,
            "timestamp": pre_rename_at,
        }
    )
    for seq, shard, symbol, at, exec_id in (
        (2, historical_shard, "XBT-USD", post_rename_at, "e-competing-reused"),
        (3, eth_shard, "ETH-USD", pre_rename_at, "e-unrelated"),
    ):
        await repo.insert_venue_event(
            {
                "event_type": "fill_observed",
                "shard_key": shard,
                "exchange": "kraken",
                "instrument": symbol,
                "mode": "live",
                "client_order_id": "cid-rename",
                "side": "buy",
                "status": "partially_filled",
                "fill_price": 100.0,
                "fill_size": 0.6,
                "cum_fill_size": 1.0,
                "fee": 0.02,
                "fee_asset": "USD",
                "exec_id": exec_id,
                "trade_id": f"t-{seq}",
                "exchange_order_id": "   ",
                "wallet_public_id": WALLET,
                "received_at": at,
                "venue_timestamp": at,
                "session_id": session_id,
                "sequence_id": seq,
                "timestamp": at,
            }
        )
    return pre_rename_id, historical_shard, WALLET


async def test_unpublished_pre_rename_fill_replays_to_coordinator_once_and_denies_reused_symbol(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Book a durable-but-unpublished pre-rename fill once and reject reused-symbol rows.

    Given: An active order whose symbol renamed from ``XBT-USD`` to ``BTC-USD`` after
        recording an unpublished ``0.4`` fill on the ``XBT-USD`` shard, plus competing
        post-rename ``XBT-USD`` and unrelated ``ETH-USD`` rows sharing the same CID.
    When: Executor startup recovery republishes under ``BTC-USD`` into the coordinator,
        redeliveries arrive under both native aliases, and a publication claims the
        competing reused-symbol execution ID.
    Then: The coordinator verifies the pre-rename durable witness, books ``0.4`` once,
        advances the consumed watermark without mutating the durable row, dedupes
        redeliveries, and refuses the reused-symbol fill fail-closed.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    t0 = NOW - timedelta(hours=2)
    t_rename = NOW - timedelta(hours=1)
    inst_a, session_id = await _seed_renamed_instrument_order(alias_repo, t0, t_rename)
    pre_rename_at = t0 + timedelta(minutes=5)
    post_rename_at = t_rename + timedelta(minutes=5)
    pre_rename_id, historical_shard, compact_wallet = await _seed_unpublished_rename_fills(
        alias_repo,
        live._shard_key,
        session_id,
        pre_rename_at,
        post_rename_at,
    )

    forwarded: list[ExecutionData] = []

    async def _publish_to_coordinator(topic: str, payload: BaseModel) -> None:
        if isinstance(payload, ExecutionData):
            forwarded.append(payload)
            await coord._handle_execution_fill(topic, payload)

    recovery_rows = await alias_repo.get_active_orders_for_recovery(
        as_of=None, exchange="kraken", wallet_public_id=WALLET
    )
    assert [row["instrument"] for row in recovery_rows] == ["BTC-USD"]
    assert recovery_rows[0].get("instrument_public_id") == inst_a

    executor = _RenameReplayExecutor(wallet_public_id=WALLET)
    executor.repository, executor.running = alias_repo, True
    executor.exchange_client = MagicMock(spec=ExchangeClientBase)
    executor.msg_publisher = cast(MessagePublisher, SimpleNamespace(send=_publish_to_coordinator))
    venue_snap = ExchangeOrderSnapshot(
        id="OID-A",
        client_order_id="cid-rename",
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.OPEN,
        amount=1.0,
        filled=0.4,
        remaining=0.6,
        price=100.0,
        timestamp=post_rename_at.timestamp(),
    )

    assert (
        await executor._recover_single_order(
            recovery_rows[0], {"OID-A": venue_snap}, ExchangeEnum.KRAKEN
        )
        is True
    )
    assert [(item.instrument, item.trade_id) for item in forwarded] == [("BTC-USD", "e-pre-rename")]
    replayed = forwarded[0]

    guard = trader_fixtures.guard_of(coord)
    rename_key = GuardKey(WALLET, "kraken", "cid-rename")
    assert not coord._recovery_certification_failed
    assert live.position_qty == pytest.approx(0.4)
    assert coord.trade_service.get_position(live._shard_key).position_qty == pytest.approx(0.4)
    assert await guard.booked_exec_keys(rename_key) == {"e-pre-rename"}
    assert pre_rename_id > 0
    assert coord._consumed_venue_event_watermarks.get(live._shard_key, 0) == 0
    checkpoint = await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == 0
    stored_historical = await alias_repo.get_venue_events_after(historical_shard, 0)
    assert stored_historical[0]["instrument"] == "XBT-USD"
    assert stored_historical[0]["shard_key"] == historical_shard
    assert stored_historical[0]["wallet_public_id"] == compact_wallet

    await coord._handle_execution_fill(_TOPIC, replayed)
    await coord._handle_execution_fill(
        _TOPIC, replayed.model_copy(update={"trade_id": "t-pre-rename"})
    )
    assert live.position_qty == pytest.approx(0.4)
    assert coord.trade_service.get_position(live._shard_key).position_qty == pytest.approx(0.4)

    forged_reused = replayed.model_copy(
        update={
            "trade_id": "e-competing-reused",
            "size": 1.0,
            "last_size": 0.6,
            "executed_at": post_rename_at,
            "status": FillStatusEnum.PARTIAL,
        }
    )
    with pytest.raises(ValueError, match="no durable fill witness"):
        await coord._handle_execution_fill(_TOPIC, forged_reused)
    assert coord._recovery_certification_failed
    assert live.position_qty == pytest.approx(0.4)


async def test_pre_rename_witness_verifies_destination_shard_and_cross_rename_alias_uniqueness(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Reject mismatched destination shards and cross-rename alias reuse across orders.

    Given: An instrument renamed from ``XBT-USD`` to ``BTC-USD``.
    When: One pre-rename fill was recorded on a different wallet shard suffix, and
        another valid pre-rename fill's native alias is later reused by a post-rename
        order on ``BTC-USD``.
    Then: The wrong-shard fill is rejected with ``contradicts its durable fill witness``
        and the cross-rename alias collision is quarantined with ``live fill aliases conflict``.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    t0 = NOW - timedelta(hours=2)
    t_rename = NOW - timedelta(hours=1)
    _inst_a, session_id = await _seed_renamed_instrument_order(alias_repo, t0, t_rename)
    pre_rename_at = t0 + timedelta(minutes=5)
    post_rename_at = t_rename + timedelta(minutes=5)

    await alias_repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.XBT-USD.live.w99999999",
            "exchange": "kraken",
            "instrument": "XBT-USD",
            "mode": "live",
            "client_order_id": "cid-wrong-shard",
            "side": "buy",
            "status": "filled",
            "fill_price": 100.0,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "e-wrong-shard",
            "trade_id": "t-wrong-shard",
            "exchange_order_id": "native-order-1",
            "wallet_public_id": WALLET,
            "received_at": pre_rename_at,
            "venue_timestamp": pre_rename_at,
            "session_id": session_id,
            "sequence_id": 1,
            "timestamp": pre_rename_at,
        }
    )
    wrong_shard_pub = trader_fixtures.fill("e-wrong-shard").model_copy(
        update={
            "client_order_id": "cid-wrong-shard",
            "exchange_order_id": "native-order-1",
            "executed_at": pre_rename_at,
        }
    )
    with pytest.raises(ValueError, match="contradicts its durable fill witness"):
        await coord._handle_execution_fill(_TOPIC, wrong_shard_pub)
    assert live.position_qty == 0.0

    coord2, live2 = _wire_live_handler(monkeypatch, alias_repo)
    historical_shard = _historical_shard_key_for_symbol(live2._shard_key, "BTC-USD", "XBT-USD")
    assert historical_shard is not None
    await alias_repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": historical_shard,
            "exchange": "kraken",
            "instrument": "XBT-USD",
            "mode": "live",
            "client_order_id": "cid-rename",
            "side": "buy",
            "status": "filled",
            "fill_price": 100.0,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "E-HIST",
            "trade_id": "T-SHARED",
            "exchange_order_id": "native-order-1",
            "wallet_public_id": WALLET,
            "received_at": pre_rename_at,
            "venue_timestamp": pre_rename_at,
            "session_id": session_id,
            "sequence_id": 2,
            "timestamp": pre_rename_at,
        }
    )
    first_pub = trader_fixtures.fill("E-HIST").model_copy(
        update={
            "client_order_id": "cid-rename",
            "exchange_order_id": "native-order-1",
            "executed_at": pre_rename_at,
        }
    )
    await coord2._handle_execution_fill(_TOPIC, first_pub)
    assert live2.position_qty == 1.0

    await _record_native_fill(
        alias_repo,
        live2,
        3,
        {
            "client_order_id": "cid-post",
            "exec_id": "E-POST",
            "trade_id": "T-SHARED",
            "cum_fill_size": 1.0,
            "venue_timestamp": post_rename_at,
        },
    )
    second_pub = trader_fixtures.fill("T-SHARED").model_copy(
        update={
            "client_order_id": "cid-post",
            "sequence_id": 3,
            "executed_at": post_rename_at,
        }
    )
    with pytest.raises(ValueError, match="live fill aliases conflict"):
        await coord2._handle_execution_fill(_TOPIC, second_pub)
    assert coord2._recovery_certification_failed
    assert live2.position_qty == 1.0


async def test_delayed_destination_fill_with_pre_rename_venue_timestamp_preserves_witness(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Book an exact destination-shard fill whose venue timestamp predates a symbol rename.

    Given: An instrument renamed from ``XBT-USD`` to ``BTC-USD`` at ``t_rename``.
    When: A delayed observation received after the rename is persisted directly onto
        the ``BTC-USD`` destination shard carrying a pre-rename ``venue_timestamp``.
    Then: The coordinator preserves the exact destination-shard witness, books once,
        and advances the destination checkpoint watermark to that row's ID.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    t0 = NOW - timedelta(hours=2)
    t_rename = NOW - timedelta(hours=1)
    _inst_a, session_id = await _seed_renamed_instrument_order(alias_repo, t0, t_rename)
    pre_rename_at = t0 + timedelta(minutes=50)
    post_rename_at = t_rename + timedelta(minutes=1)

    dest_id = await alias_repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": live._shard_key,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": "cid-rename",
            "side": "buy",
            "status": "filled",
            "fill_price": 100.0,
            "fill_size": 1.0,
            "cum_fill_size": 1.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "E-DELAYED",
            "trade_id": "T-DELAYED",
            "exchange_order_id": "OID-A",
            "wallet_public_id": WALLET,
            "received_at": pre_rename_at,
            "venue_timestamp": pre_rename_at,
            "session_id": session_id,
            "sequence_id": 1,
            "timestamp": post_rename_at,
        }
    )
    delayed_pub = trader_fixtures.fill("E-DELAYED").model_copy(
        update={
            "client_order_id": "cid-rename",
            "exchange_order_id": "OID-A",
            "executed_at": pre_rename_at,
        }
    )
    await coord._handle_execution_fill(_TOPIC, delayed_pub)
    await coord._handle_execution_fill(
        _TOPIC, delayed_pub.model_copy(update={"trade_id": "T-DELAYED"})
    )

    assert not coord._recovery_certification_failed
    assert live.position_qty == pytest.approx(1.0)
    assert coord._consumed_venue_event_watermarks[live._shard_key] == dest_id
    checkpoint = await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == dest_id


async def test_interleaved_historical_booking_does_not_skip_unseen_destination_delta_on_restart(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Keep destination checkpoint cursor behind unseen destination fills across historical replay.

    Given: An unseen valid destination fill sits at event ID 1 on ``BTC-USD`` while a
        distinct pre-rename historical fill sits at event ID 2 on ``XBT-USD``.
    When: The coordinator books the historical ID 2 fill first and then restarts and
        loads checkpoint delta events for ``BTC-USD``.
    Then: The destination checkpoint keeps ``last_venue_event_id == 0``, delta loading
        returns destination ID 1 without skipping it, and replay folds both fills once.
    """
    coord, live = _wire_live_handler(monkeypatch, alias_repo)
    t0 = NOW - timedelta(hours=2)
    t_rename = NOW - timedelta(hours=1)
    _inst_a, session_id = await _seed_renamed_instrument_order(alias_repo, t0, t_rename)
    pre_rename_at = t0 + timedelta(minutes=10)
    post_rename_at = t_rename + timedelta(minutes=10)
    historical_shard = _historical_shard_key_for_symbol(live._shard_key, "BTC-USD", "XBT-USD")
    assert historical_shard is not None

    dest_id = await alias_repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": live._shard_key,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": "cid-dest",
            "side": "buy",
            "status": "filled",
            "fill_price": 100.0,
            "fill_size": 0.6,
            "cum_fill_size": 0.6,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "E-DEST-1",
            "trade_id": "T-DEST-1",
            "exchange_order_id": "OID-DEST",
            "wallet_public_id": WALLET,
            "received_at": post_rename_at,
            "venue_timestamp": post_rename_at,
            "session_id": session_id,
            "sequence_id": 1,
            "timestamp": post_rename_at,
        }
    )
    hist_id = await alias_repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": historical_shard,
            "exchange": "kraken",
            "instrument": "XBT-USD",
            "mode": "live",
            "client_order_id": "cid-rename",
            "side": "buy",
            "status": "partially_filled",
            "fill_price": 100.0,
            "fill_size": 0.4,
            "cum_fill_size": 0.4,
            "fee": 0.0,
            "fee_asset": "USD",
            "exec_id": "E-HIST-2",
            "trade_id": "T-HIST-2",
            "exchange_order_id": "OID-A",
            "wallet_public_id": WALLET,
            "received_at": pre_rename_at,
            "venue_timestamp": pre_rename_at,
            "session_id": session_id,
            "sequence_id": 2,
            "timestamp": pre_rename_at,
        }
    )
    assert dest_id < hist_id

    hist_pub = trader_fixtures.fill("E-HIST-2", status="partial").model_copy(
        update={
            "client_order_id": "cid-rename",
            "exchange_order_id": "OID-A",
            "size": 0.4,
            "last_size": 0.4,
            "executed_at": pre_rename_at,
        }
    )
    await coord._handle_execution_fill(_TOPIC, hist_pub)
    checkpoint = await alias_repo.get_checkpoint(live._shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == 0

    restarted, restarted_live = _wire_live_handler(monkeypatch, alias_repo)
    delta = await restarted._load_checkpoint_delta_events(checkpoint, restarted_live._shard_key)
    assert delta is not None
    assert [row["id"] for row in delta] == [dest_id]
    restarted._restore_trade_service_from_checkpoint(checkpoint, restarted_live._shard_key, delta)
    restarted._restore_engine_from_shard(
        restarted_live, restarted_live._shard_key, restarted_live.instrument
    )
    assert restarted_live.position_qty == pytest.approx(1.0)
    assert restarted.trade_service.get_position(
        restarted_live._shard_key
    ).position_qty == pytest.approx(1.0)

    await restarted._handle_execution_fill(_TOPIC, hist_pub)
    assert restarted_live.position_qty == pytest.approx(1.0)
