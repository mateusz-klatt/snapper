"""Refuse conflicting duplicate execution fills in memory before mutating state."""

import math
from collections import OrderedDict
from datetime import UTC
from datetime import datetime
from typing import Literal
from typing import TypedDict
from typing import Unpack
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock

import pytest

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import SPOT_POOL_DUST_QUANTITY
from snapper.application.portfolio.fill_booking import ConflictingFillError
from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import FillStatusEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSideEnum
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine.test_checkpoint_recovery import _make_coord
from tests.application.engine.test_seen_execution_aliases import _SHARD
from tests.application.engine.test_seen_execution_aliases import _checkpoint_for_events
from tests.application.engine.test_seen_execution_aliases import _coord_with_events
from tests.application.engine.test_seen_execution_aliases import _fill

_WALLET = "019503ab-7b31-7a90-81bc-1f12d6a90001"
_PAPER_SHARD = "paper.BTC-USD.paper.w1f12d6a9.alpha"
_LIVE_SHARD = "kraken.BTC-USD.live.w1f12d6a9"
_PAPER_TOPIC = "orders.events.paper.BTC-USD.executed"


class _ExecutionOverride(TypedDict, total=False):
    """Typed single-field overrides for conflicting ExecutionData cases."""

    trade_id: str | None
    client_order_id: str
    exchange_order_id: str | None
    exchange: OrderExchange
    side: TradeSideEnum
    last_size: float
    last_price: float
    fee: float
    fee_asset: str


class _VenueFillOverride(TypedDict, total=False):
    """Typed single-field overrides for conflicting VenueEventRow cases."""

    shard_key: str
    exchange: str
    mode: str
    exec_id: str | None
    trade_id: str | None
    client_order_id: str | None
    exchange_order_id: str | None
    side: str | None
    fill_size: float | None
    fill_price: float | None
    fee: float | None
    fee_asset: str | None
    spot_financing: Literal["spot", "margin"] | None


def _make_engine(exchange: OrderExchange = ExchangeEnum.PAPER) -> TradingEngineService:
    """Create a standalone TradingEngineService with a mock publisher."""
    publisher = MagicMock(spec=MessagePublisher)
    return TradingEngineService(
        "BTC-USD",
        execution_socket=publisher,
        cfg=EngineConfigModel(initial_cash=100_000.0, fee_bps=0.0),
        exchange=exchange,
        strategy_tag="alpha" if exchange == ExchangeEnum.PAPER else None,
        wallet_public_id=_WALLET,
    )


def _make_execution(**overrides: Unpack[_ExecutionOverride]) -> ExecutionData:
    """Build a delta execution fill frame for unit tests."""
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    last_size = overrides.get("last_size", 0.5)
    last_price = overrides.get("last_price", 50_000.0)
    return ExecutionData(
        public_id="019503ab-7b31-7a90-81bc-1f12d6a90099",
        timestamp=now,
        session_id="sess-1",
        sequence_id=1,
        trade_id=overrides.get("trade_id", "exec-1"),
        client_order_id=overrides.get("client_order_id", "cid-1"),
        exchange_order_id=overrides.get("exchange_order_id", "oid-1"),
        exchange=overrides.get("exchange", ExchangeEnum.PAPER),
        instrument="BTC-USD",
        side=overrides.get("side", TradeSideEnum.BUY),
        size=max(last_size, 0.0) if math.isfinite(last_size) else 0.5,
        price=last_price if math.isfinite(last_price) and last_price > 0 else 50_000.0,
        last_size=last_size,
        last_price=last_price,
        fee=overrides.get("fee", 1.25),
        fee_asset=overrides.get("fee_asset", "USD"),
        status=FillStatusEnum.FILLED,
        executed_at=now,
        wallet_public_id=_WALLET,
    )


def _make_venue_fill(event_id: int, **overrides: Unpack[_VenueFillOverride]) -> VenueEventRow:
    """Build a fill_observed VenueEventRow for TradeService unit tests."""
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    fill_size = overrides.get("fill_size", 0.5)
    spot_financing = overrides.get("spot_financing", "spot")
    row: VenueEventRow = {
        "id": event_id,
        "public_id": f"ve-{event_id}",
        "timestamp": now,
        "session_id": "sess-1",
        "sequence_id": event_id,
        "event_type": "fill_observed",
        "shard_key": overrides.get("shard_key", _LIVE_SHARD),
        "command_public_id": None,
        "exchange": overrides.get("exchange", ExchangeEnum.KRAKEN),
        "instrument": "BTC-USD",
        "mode": overrides.get("mode", ExecutionModeEnum.LIVE),
        "exchange_order_id": overrides.get("exchange_order_id", "oid-1"),
        "client_order_id": overrides.get("client_order_id", "cid-1"),
        "venue_client_id": None,
        "side": overrides.get("side", "buy"),
        "status": FillStatusEnum.FILLED,
        "fill_price": overrides.get("fill_price", 50_000.0),
        "fill_size": fill_size,
        "cum_fill_size": fill_size,
        "fee": overrides.get("fee", 1.25),
        "fee_asset": overrides.get("fee_asset", "USD"),
        "exec_id": overrides.get("exec_id", "exec-1"),
        "trade_id": overrides.get("trade_id", "trade-1"),
        "error": None,
        "venue_timestamp": now,
        "received_at": now,
        "wallet_public_id": _WALLET,
    }
    if spot_financing is not None:
        row["spot_financing"] = spot_financing
    return row


def test_engine_ignores_identical_and_normalized_duplicate_fill() -> None:
    """Allow true duplicate fills whose normalized economic fingerprint matches.

    Given: an engine that booked a fill with zero fee and empty optional identifiers,
    When: the same trade_id arrives with signed -0.0 fee and None optional strings,
    Then: apply_fill returns False without changing position or cash.
    """
    engine = _make_engine()
    first = _make_execution(
        trade_id="dup-norm",
        exchange_order_id="",
        fee=0.0,
        fee_asset="",
    )
    assert engine.apply_fill(first) is True
    cash_after_first = engine.portfolio.cash

    duplicate = _make_execution(
        trade_id="dup-norm",
        exchange_order_id=None,
        fee=-0.0,
        fee_asset="",
    )
    assert engine.apply_fill(duplicate) is False
    assert engine.position_qty == pytest.approx(0.5)
    assert engine.portfolio.cash == pytest.approx(cash_after_first)


@pytest.mark.parametrize(
    "override",
    [
        _ExecutionOverride(client_order_id="cid-other"),
        _ExecutionOverride(exchange_order_id="oid-other"),
        _ExecutionOverride(side=TradeSideEnum.SELL),
        _ExecutionOverride(last_size=0.75),
        _ExecutionOverride(last_price=51_000.0),
        _ExecutionOverride(fee=2.50),
        _ExecutionOverride(fee_asset="EUR"),
    ],
)
def test_engine_refuses_conflicting_duplicate_fill_without_mutating_state(
    override: _ExecutionOverride,
) -> None:
    """Reject duplicate execution IDs carrying different economic fields.

    Given: an engine that already booked trade_id 'exec-1',
    When: another fill with trade_id 'exec-1' differs in order, side, size, price, or fee,
    Then: ConflictingFillError is raised and engine/portfolio state stays unchanged.
    """
    engine = _make_engine()
    original = _make_execution()
    assert engine.apply_fill(original) is True
    expected_cash = engine.portfolio.cash
    expected_fp = engine.seen_exec_fingerprints["exec-1"]

    conflicting = original.model_copy(update=dict(override))
    with pytest.raises(ConflictingFillError, match="conflicting duplicate execution exec-1"):
        engine.apply_fill(conflicting)

    assert engine.position_qty == pytest.approx(0.5)
    assert engine.entry_price == pytest.approx(50_000.0)
    assert engine.portfolio.cash == pytest.approx(expected_cash)
    assert engine.seen_exec_fingerprints["exec-1"] == expected_fp


def test_engine_legacy_seeded_exec_id_without_fingerprint_drops_duplicate() -> None:
    """Preserve duplicate suppression when seen_exec_ids was restored from JSON only.

    Given: an engine whose seen_exec_ids contains 'legacy-id' with no fingerprint entry,
    When: 'legacy-id' arrives with usable amounts,
    Then: apply_fill returns False cleanly without mutating state.
    """
    engine = _make_engine()
    engine.seen_exec_ids["legacy-id"] = None
    assert engine.apply_fill(_make_execution(trade_id="legacy-id")) is False
    assert engine.position_qty == 0.0


def test_engine_evicts_oldest_fingerprint_with_seen_exec_ids_at_capacity() -> None:
    """Evict seen_exec_fingerprints in lockstep with the 10 000 seen_exec_ids cap.

    Given: an engine with 10 000 booked execution IDs and fingerprints,
    When: one more distinct execution is applied,
    Then: the oldest ID and its fingerprint are both evicted while newer ones remain enforced.
    """
    engine = _make_engine()
    first = _make_execution(trade_id="id-0", last_size=0.01, last_price=10.0, fee=0.0)
    assert engine.apply_fill(first) is True
    for idx in range(1, 10_000):
        key = f"id-{idx}"
        engine.seen_exec_ids[key] = None
        engine.seen_exec_fingerprints[key] = engine.seen_exec_fingerprints["id-0"]

    newest = _make_execution(trade_id="id-10000", last_size=0.01, last_price=10.0, fee=0.0)
    assert engine.apply_fill(newest) is True
    assert "id-0" not in engine.seen_exec_ids
    assert "id-0" not in engine.seen_exec_fingerprints
    assert "id-10000" in engine.seen_exec_fingerprints
    assert len(engine.seen_exec_ids) == 10_000

    with pytest.raises(ConflictingFillError):
        engine.apply_fill(newest.model_copy(update={"last_price": 12.0}))


def test_trade_service_ignores_identical_cross_plane_duplicate() -> None:
    """Allow identical redeliveries across native aliases and normalized zero fees.

    Given: TradeService that booked a fill with exec_id='E-1', trade_id='T-1', fee=0.0,
    When: a second event sharing only trade_id='T-1' arrives with uppercase side and -0.0 fee,
    Then: can_apply_venue_event is True (above and below watermark) and state does not double-book.
    """
    svc = TradeService()
    first = _make_venue_fill(
        10,
        exchange_order_id="",
        fee=0.0,
        fee_asset="",
    )
    svc.apply_venue_event(first)

    redelivery_above = _make_venue_fill(
        11,
        exec_id=None,
        trade_id="trade-1",
        exchange_order_id=None,
        side="BUY",
        fee=-0.0,
        fee_asset=None,
    )
    redelivery_below = _make_venue_fill(
        9,
        exec_id="exec-1",
        trade_id=None,
        exchange_order_id=None,
        side="BUY",
        fee=None,
        fee_asset=None,
    )
    assert svc.can_apply_venue_event(redelivery_above) is True
    assert svc.can_apply_venue_event(redelivery_below) is True

    svc.apply_venue_event(redelivery_above)
    assert svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)


@pytest.mark.parametrize(
    "override",
    [
        _VenueFillOverride(client_order_id="cid-other"),
        _VenueFillOverride(exchange_order_id="oid-other"),
        _VenueFillOverride(side="sell"),
        _VenueFillOverride(fill_size=0.75),
        _VenueFillOverride(fill_price=51_000.0),
        _VenueFillOverride(fee=2.50),
        _VenueFillOverride(fee_asset="EUR"),
    ],
)
def test_trade_service_refuses_conflicting_duplicate_fill_without_mutation(
    override: _VenueFillOverride,
) -> None:
    """Reject conflicting duplicate fills on TradeService before mutating shard state.

    Given: a TradeService shard that booked fill 'exec-1' / 'trade-1',
    When: a second event sharing either alias carries a different economic field,
    Then: can_apply_venue_event returns False (above and below watermark) and apply_venue_event raises.
    """
    svc = TradeService()
    first = _make_venue_fill(10)
    svc.apply_venue_event(first)
    before = svc.snapshot_for_checkpoint(_LIVE_SHARD)

    conflicting_above = _make_venue_fill(
        11,
        **{
            **override,
            "exec_id": "exec-2",
            "trade_id": "trade-1",
        },
    )
    conflicting_below = _make_venue_fill(
        10,
        **{
            **override,
            "exec_id": "exec-1",
            "trade_id": "trade-2",
        },
    )

    assert svc.can_apply_venue_event(conflicting_above) is False
    assert svc.can_apply_venue_event(conflicting_below) is False

    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias"):
        svc.apply_venue_event(conflicting_above)
    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias"):
        svc.apply_venue_event(conflicting_below)

    after = svc.snapshot_for_checkpoint(_LIVE_SHARD)
    assert after["position_qty"] == before["position_qty"]
    assert after["cash"] == before["cash"]
    assert after["realized_pnl"] == before["realized_pnl"]
    assert after["turnover"] == before["turnover"]
    assert after["last_venue_event_id"] == 10


def test_trade_service_refuses_unusable_duplicate_scalars_and_protects_spot_dust() -> None:
    """Reject NaN duplicate scalars and block close_superseded_spot_dust on conflicts.

    Given: a Kraken Spot shard holding one-step dust from a fill with exec_id='dust-1',
    When: a conflicting margin duplicate or a NaN-fee duplicate arrives under 'dust-1',
    Then: both are refused and the shard's dust position remains intact.
    """
    svc = TradeService()
    dust = _make_venue_fill(
        1,
        exec_id="dust-1",
        trade_id=None,
        fill_size=SPOT_POOL_DUST_QUANTITY,
        fill_price=50_000.0,
        fee=0.0,
        spot_financing="spot",
    )
    svc.apply_venue_event(dust)

    nan_dup = _make_venue_fill(
        2,
        exec_id="dust-1",
        trade_id=None,
        fill_size=SPOT_POOL_DUST_QUANTITY,
        fill_price=50_000.0,
        fee=math.nan,
    )
    assert svc.can_apply_venue_event(nan_dup) is False
    with pytest.raises(UnusableFillAmountError):
        svc.apply_venue_event(nan_dup)

    conflicting_margin = _make_venue_fill(
        3,
        exec_id="dust-1",
        trade_id=None,
        fill_size=0.5,
        fill_price=50_000.0,
        fee=0.0,
        spot_financing="margin",
    )
    with pytest.raises(ConflictingFillError):
        svc.close_superseded_spot_dust(conflicting_margin)
    with pytest.raises(ConflictingFillError):
        svc.close_superseded_spot_dust({**conflicting_margin, "id": 1})
    assert (
        svc.close_superseded_spot_dust(
            _make_venue_fill(1, exec_id="unseen-below", trade_id=None, spot_financing="margin")
        )
        is False
    )
    assert svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(SPOT_POOL_DUST_QUANTITY)


def test_trade_service_project_overlay_checkpoint_and_eviction() -> None:
    """Enforce unbounded batch consistency, overlay fingerprints, and 10k LRU eviction.

    Given: venue event histories with empty, identical, and conflicting duplicates,
    When: project_fill_state_from_events, restore_from_checkpoint, overlay_fill_state,
        and 10k+ shard fills run,
    Then: conflicts raise ConflictingFillError, overlays restore fingerprints, and
        evicted aliases drop old fingerprints cleanly.
    """
    svc = TradeService()
    empty_proj = svc.project_fill_state_from_events([])
    assert empty_proj["position_qty"] == 0.0
    assert empty_proj.get("seen_exec_fingerprints") == {}

    e1 = _make_venue_fill(1, exec_id="E-1", trade_id="T-1", fill_size=0.5, fill_price=100.0)
    terminal: VenueEventRow = {**_make_venue_fill(2), "event_type": "order_terminal"}
    e1_dup = _make_venue_fill(3, exec_id="E-1", trade_id="T-1", fill_size=0.5, fill_price=100.0)
    valid_proj = svc.project_fill_state_from_events([e1, terminal, e1_dup])
    assert valid_proj["position_qty"] == pytest.approx(0.5)
    assert valid_proj["last_venue_event_id"] == 3
    assert "E-1" in valid_proj.get("seen_exec_fingerprints", {})

    e1_conflict = _make_venue_fill(
        4, exec_id="E-9", trade_id="T-1", fill_size=0.8, fill_price=100.0
    )
    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias T-1"):
        svc.project_fill_state_from_events([e1, terminal, e1_conflict])

    svc.restore_from_checkpoint(
        shard_key=_LIVE_SHARD,
        position_qty=0.5,
        entry_price=100.0,
        cash=99_950.0,
        peak_equity=100_000.0,
        realized_pnl=-1.25,
        turnover=50.0,
        last_venue_event_id=3,
        open_command_ids=[],
        seen_exec_ids=OrderedDict.fromkeys(["E-1", "T-1"]),
    )
    assert svc.can_apply_venue_event(
        _make_venue_fill(5, exec_id="E-1", fill_size=0.5, fill_price=100.0)
    )

    svc.overlay_fill_state(_LIVE_SHARD, valid_proj)
    assert (
        svc.can_apply_venue_event(
            _make_venue_fill(5, exec_id="E-1", fill_size=0.9, fill_price=100.0)
        )
        is False
    )

    shard = svc._get_or_create_shard(_LIVE_SHARD)
    for idx in range(10_000):
        key = f"cap-{idx}"
        shard.seen_exec_ids[key] = None
        shard.seen_exec_fingerprints[key] = shard.seen_exec_fingerprints["E-1"]
    svc.apply_venue_event(_make_venue_fill(20_000, exec_id="cap-new", trade_id=None))
    assert "E-1" not in shard.seen_exec_ids
    assert "E-1" not in shard.seen_exec_fingerprints
    assert "cap-new" in shard.seen_exec_fingerprints


async def test_coordinator_holds_paper_shard_on_conflicting_duplicate_fill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse conflicting paper duplicate fills in TraderCoordinator and hold the shard.

    Given: a paper engine owned by TraderCoordinator in a trusted shard,
    When: a fill arrives, an identical duplicate arrives, and then a conflicting duplicate
        sharing the same trade_id arrives,
    Then: the first applies, the identical duplicate is ignored, and the conflicting
        duplicate leaves state at 0.5 while un-trusting and holding the shard.
    """
    coord = _make_coord(monkeypatch)
    engine = _make_engine(exchange=ExchangeEnum.PAPER)
    engine._shard_key = _PAPER_SHARD
    coord.engines["paper-btc"] = engine
    coord._trusted_recovery_shards.add(_PAPER_SHARD)

    failure = AsyncMock()
    monkeypatch.setattr(coord, "_record_recovery_shard_failure", failure)
    monkeypatch.setattr(coord, "_find_engine_for_fill", Mock(return_value=engine))
    monkeypatch.setattr(coord, "_project_paired_execution_leg_fill", AsyncMock())
    monkeypatch.setattr(coord, "_sync_position_cycle_on_fill", AsyncMock())

    first = _make_execution(trade_id="paper-fill-1", exchange=ExchangeEnum.PAPER)
    await coord._handle_execution_fill(_PAPER_TOPIC, first)
    assert engine.position_qty == pytest.approx(0.5)
    assert coord.trade_service.get_position(_PAPER_SHARD).position_qty == pytest.approx(0.5)
    assert _PAPER_SHARD in coord._trusted_recovery_shards

    await coord._handle_execution_fill(_PAPER_TOPIC, first)
    assert engine.position_qty == pytest.approx(0.5)
    assert _PAPER_SHARD in coord._trusted_recovery_shards
    failure.assert_not_awaited()

    conflicting = first.model_copy(update={"last_price": 55_000.0})
    await coord._handle_execution_fill(_PAPER_TOPIC, conflicting)

    assert engine.position_qty == pytest.approx(0.5)
    assert coord.trade_service.get_position(_PAPER_SHARD).position_qty == pytest.approx(0.5)
    assert _PAPER_SHARD not in coord._trusted_recovery_shards
    failure.assert_awaited_once_with(
        _PAPER_SHARD,
        durable_wallet_public_id=_WALLET,
        anchor=conflicting.executed_at,
    )


def test_fill_events_sound_rejects_fee_and_fee_asset_contradictions() -> None:
    """Require shared fill aliases in recovery to agree on fee and fee_asset.

    Given: two durable fill_observed events sharing exec_id='exec-1',
    When: _fill_events_sound compares normalized zero fees vs differing fees or fee_assets,
    Then: normalized zero fees pass while differing fee or fee_asset returns False.
    """
    first = _make_venue_fill(1, fee=0.0, fee_asset="")
    zero_dup = _make_venue_fill(2, fee=-0.0, fee_asset=None)
    none_dup = _make_venue_fill(3, fee=None, fee_asset=None)
    assert TraderCoordinator._fill_events_sound([first, zero_dup, none_dup]) is True

    diff_fee = _make_venue_fill(4, fee=1.5, fee_asset="USD")
    base_fee = _make_venue_fill(5, fee=0.5, fee_asset="USD")
    diff_asset = _make_venue_fill(6, fee=0.5, fee_asset="EUR")
    assert TraderCoordinator._fill_events_sound([base_fee, diff_fee]) is False
    assert TraderCoordinator._fill_events_sound([base_fee, diff_asset]) is False


async def test_checkpoint_verification_hydrates_shard_and_engine_fingerprints(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Copy verified replay fingerprints onto the restored shard and engine.

    Given: a checkpoint verified against one durable fill event,
    When: _verify_checkpoint_against_venue_events and _restore_engine_from_shard run,
    Then: both shard and engine carry seen_exec_fingerprints and reject conflicting duplicates.
    """
    durable = _fill(1)
    coord = _coord_with_events(monkeypatch, [durable])
    checkpoint = _checkpoint_for_events(coord, [durable], ["E-1", "T-1"])
    coord._restore_trade_service_from_checkpoint(checkpoint, _SHARD, [])

    verified = await coord._checkpoint_fill_digest_certain(
        _SHARD,
        "w-1",
        checkpoint,
        [durable],
        now=datetime(2024, 6, 2, tzinfo=UTC),
    )
    assert verified is True

    engine = _make_engine(exchange=ExchangeEnum.KRAKEN)
    engine._shard_key = _SHARD
    coord._restore_engine_from_shard(engine, _SHARD, "BTC-USD")
    assert "E-1" in engine.seen_exec_fingerprints
    assert "T-1" in engine.seen_exec_fingerprints

    conflicting_event: VenueEventRow = {**durable, "id": 99, "fill_price": 250.0}
    assert coord.trade_service.can_apply_venue_event(conflicting_event) is False
    with pytest.raises(ConflictingFillError):
        engine.apply_fill(
            _make_execution(
                trade_id="E-1",
                client_order_id="client-1",
                exchange_order_id="order-1",
                exchange=ExchangeEnum.KRAKEN,
                last_size=0.1,
                last_price=250.0,
            )
        )


def test_trade_service_below_watermark_reconciles_stale_events_and_bridges_alias() -> None:
    """Handle non-fill, unseen stale fill, and bridge duplicate below the watermark.

    Given: a shard at watermark 10 that booked exec_id='A' without trade_id,
    When: stale non-fill, unseen stale fill, and stale bridge fill ('A' + 'B') arrive,
    Then: state and watermark stay intact while 'B' is learned for later dedup and conflict checks.
    """
    svc = TradeService()
    svc.apply_venue_event(_make_venue_fill(10, exec_id="A", trade_id=None))

    stale_non_fill: VenueEventRow = {**_make_venue_fill(8), "event_type": "order_terminal"}
    svc.apply_venue_event(stale_non_fill)

    stale_unseen = _make_venue_fill(7, exec_id="UNSEEN", trade_id=None, fill_size=0.9)
    assert svc.can_apply_venue_event(stale_unseen) is False
    svc.apply_venue_event(stale_unseen)
    assert svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)
    assert svc.last_venue_event_id(_LIVE_SHARD) == 10

    stale_bridge = _make_venue_fill(9, exec_id="A", trade_id="B")
    assert svc.can_apply_venue_event(stale_bridge) is True
    svc.apply_venue_event(stale_bridge)
    assert svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)
    assert svc.last_venue_event_id(_LIVE_SHARD) == 10

    follow_b_same = _make_venue_fill(11, exec_id=None, trade_id="B")
    svc.apply_venue_event(follow_b_same)
    assert svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)

    follow_b_conflict = _make_venue_fill(12, exec_id=None, trade_id="B", fill_price=55_000.0)
    assert svc.can_apply_venue_event(follow_b_conflict) is False
    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias B"):
        svc.apply_venue_event(follow_b_conflict)


def test_trade_service_chained_alias_bridge_in_live_and_replay_projection() -> None:
    """Preserve newly learned aliases across identical bridge duplicates in live and replay paths.

    Given: fill observations (1) exec_id='A', (2) exec_id='A' + trade_id='B', (3) trade_id='B',
    When: applied incrementally or replayed via dedup_fill_events and project_fill_state_from_events,
    Then: the third observation never double-books and conflicting 'B' observations are refused.
    """
    e1 = _make_venue_fill(1, exec_id="A", trade_id=None)
    e2_bridge = _make_venue_fill(2, exec_id="A", trade_id="B")
    e3_only_b = _make_venue_fill(3, exec_id=None, trade_id="B")
    e4_conflict_b = _make_venue_fill(4, exec_id=None, trade_id="B", fill_size=0.9)

    deduped = TradeService.dedup_fill_events([e1, e2_bridge, e3_only_b])
    assert [row["id"] for row in deduped] == [1]

    live_svc = TradeService()
    live_svc.apply_venue_event(e1)
    live_svc.apply_venue_event(e2_bridge)
    live_svc.apply_venue_event(e3_only_b)
    assert live_svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)
    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias B"):
        live_svc.apply_venue_event(e4_conflict_b)

    replay_svc = TradeService()
    projection = replay_svc.project_fill_state_from_events([e1, e2_bridge, e3_only_b])
    assert projection["position_qty"] == pytest.approx(0.5)
    assert projection["last_venue_event_id"] == live_svc.last_venue_event_id(_LIVE_SHARD) == 3
    assert "A" in projection["seen_exec_ids"]
    assert "B" in projection["seen_exec_ids"]
    assert "B" in projection.get("seen_exec_fingerprints", {})

    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias B"):
        replay_svc.project_fill_state_from_events([e1, e2_bridge, e4_conflict_b])

    replay_svc.overlay_fill_state(_LIVE_SHARD, projection)
    replay_svc.apply_venue_event(_make_venue_fill(5, exec_id=None, trade_id="B"))
    assert replay_svc.get_position(_LIVE_SHARD).position_qty == pytest.approx(0.5)
    with pytest.raises(ConflictingFillError, match="conflicting duplicate fill alias B"):
        replay_svc.apply_venue_event(_make_venue_fill(6, exec_id=None, trade_id="B", fee=9.99))
