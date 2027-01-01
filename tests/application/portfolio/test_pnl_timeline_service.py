"""Tests for the async P&L timeline orchestrator + mark builder (Phase 5A).

Covers the seam between the repository reads and the pure builder: zero-safe
flow mapping, canonical-source PAPER marks, batched candle loading, total-work
budgeting, durable fill-gap withholding, and end-to-end orchestration.
"""

import json
import math
from collections import Counter
from collections.abc import AsyncIterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Literal
from typing import Never
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import UUID

import pytest
from sqlalchemy import create_engine

from snapper.application.portfolio import pnl_timeline_service
from snapper.application.portfolio.average_cost import FLAT_EPSILON
from snapper.application.portfolio.basket_valuation import ValuationEvidence
from snapper.application.portfolio.basket_valuation import value_currency
from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.fx_conversion_shadow import FxShadowPinContext
from snapper.application.portfolio.fx_conversion_shadow import activate_fx_shadow_context
from snapper.application.portfolio.fx_conversion_shadow import carried_minutes_for
from snapper.application.portfolio.fx_conversion_shadow import fx_shadow_evaluation_completeness
from snapper.application.portfolio.fx_conversion_shadow import fx_shadow_pin_metrics
from snapper.application.portfolio.fx_conversion_shadow import reset_fx_shadow_pin_metrics
from snapper.application.portfolio.fx_rates import convert_amount
from snapper.application.portfolio.fx_rates import currency_pair_key
from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.application.portfolio.pnl_snapshotter_checkpoint import checkpoint_anchor_identity
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReasonEntry
from snapper.application.portfolio.pnl_timeline import PnlTimelinePoint
from snapper.application.portfolio.pnl_timeline import PnlTimelineResult
from snapper.application.portfolio.pnl_timeline import PnlTimelineWorkBudgetError
from snapper.application.portfolio.pnl_timeline import TimelineExecution
from snapper.application.portfolio.pnl_timeline import TimelineWindow
from snapper.application.portfolio.pnl_timeline import build_pnl_timeline
from snapper.application.portfolio.pnl_timeline_service import _UNSAMPLED_EQUITY_COVERAGE
from snapper.application.portfolio.pnl_timeline_service import PNL_ANCHOR_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_CARRIED_ANCHOR_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_SAMPLE_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MARK_SOURCE
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MARKER_LIMIT
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MAX_WORK_UNITS
from snapper.application.portfolio.pnl_timeline_service import PnlAiDecisionMarker
from snapper.application.portfolio.pnl_timeline_service import PnlAnchorEvidenceError
from snapper.application.portfolio.pnl_timeline_service import PnlEquityCoverage
from snapper.application.portfolio.pnl_timeline_service import PnlFillMarker
from snapper.application.portfolio.pnl_timeline_service import PnlPointEquityOverlay
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayMetadata
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayOptions
from snapper.application.portfolio.pnl_timeline_service import PnlSignalMarker
from snapper.application.portfolio.pnl_timeline_service import _build_equity_overlay
from snapper.application.portfolio.pnl_timeline_service import _build_execution_lineage
from snapper.application.portfolio.pnl_timeline_service import _ceil_to_minute
from snapper.application.portfolio.pnl_timeline_service import _conversion_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _convert_equity_overlay
from snapper.application.portfolio.pnl_timeline_service import _covered_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _derive_series_replay_metadata
from snapper.application.portfolio.pnl_timeline_service import _EquityOverlayRequest
from snapper.application.portfolio.pnl_timeline_service import _EquityOverlayResult
from snapper.application.portfolio.pnl_timeline_service import _event_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _EventFxContext
from snapper.application.portfolio.pnl_timeline_service import _execution_rows_with_effective_time
from snapper.application.portfolio.pnl_timeline_service import _finalize_wallet_pnl_series
from snapper.application.portfolio.pnl_timeline_service import _mark_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _merge_instrument_fx_minutes
from snapper.application.portfolio.pnl_timeline_service import _opening_mark_requirements
from snapper.application.portfolio.pnl_timeline_service import _opening_marks_from_candles
from snapper.application.portfolio.pnl_timeline_service import _opening_nonflat_instruments
from snapper.application.portfolio.pnl_timeline_service import _parse_anchor
from snapper.application.portfolio.pnl_timeline_service import _parse_sample_coverage
from snapper.application.portfolio.pnl_timeline_service import _point_equity_overlays
from snapper.application.portfolio.pnl_timeline_service import _preferred_fx_plane
from snapper.application.portfolio.pnl_timeline_service import _qualified_sample_overlays
from snapper.application.portfolio.pnl_timeline_service import _resolve_equity_overlay
from snapper.application.portfolio.pnl_timeline_service import _sample_coverage_flags
from snapper.application.portfolio.pnl_timeline_service import _sample_point_overlay
from snapper.application.portfolio.pnl_timeline_service import _SeriesAssembly
from snapper.application.portfolio.pnl_timeline_service import _to_timeline_accrual
from snapper.application.portfolio.pnl_timeline_service import _to_timeline_execution
from snapper.application.portfolio.pnl_timeline_service import _with_instrument_display_identities
from snapper.application.portfolio.pnl_timeline_service import _withhold_series_for_global_reason
from snapper.application.portfolio.pnl_timeline_service import build_fx_rates
from snapper.application.portfolio.pnl_timeline_service import build_marks
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_timeline
from snapper.application.portfolio.pnl_timeline_service import ensure_wallet_pnl_anchor
from snapper.application.portfolio.pnl_timeline_service import load_basket_fiat_evidence
from snapper.application.portfolio.pnl_timeline_service import load_basket_fiat_evidence_by_minute
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import PnlTimelineAnchorEvidenceMismatchError
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlFxRatePlane
from snapper.data.repository_types import PnlFxRateRow
from snapper.data.repository_types import PnlTimelineAccrualRow
from snapper.data.repository_types import PnlTimelineAiDecisionMarkerRow
from snapper.data.repository_types import PnlTimelineAppliedAnnulment
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PnlTimelineExecutionLineageRow
from snapper.data.repository_types import PnlTimelineExecutionPrefix
from snapper.data.repository_types import PnlTimelineExecutionPrefixBundle
from snapper.data.repository_types import PnlTimelineOpeningExecutionRow
from snapper.data.repository_types import PnlTimelineSignalMarkerRow
from snapper.data.repository_types import PortfolioPnlAnchorRow
from snapper.data.repository_types import PortfolioPnlAnchorWriteEvidence
from snapper.data.repository_types import PortfolioPnlSampleRow

_T0 = datetime(2026, 7, 20, 10, 0, tzinfo=UTC)
_I1 = "00000000-0000-7000-8000-000000000b01"
_I2 = "00000000-0000-7000-8000-000000000b02"
_FX_SESSION = "00000000-0000-7000-8000-000000000b03"
_W1 = "00000000-0000-7000-8000-000000000b04"
_ANCHOR_SESSION = "00000000-0000-7000-8000-000000000b05"
_EMPTY_ANCHOR_T0 = _T0 - timedelta(days=365)


@dataclass(frozen=True, slots=True)
class _TestFillWitness:
    """One exact fill identity visible to the fake bundle boundary."""

    observed_at: datetime
    exec_id: str
    shard_key: str
    size: float


def _m(minute: int) -> datetime:
    """Return the grid minute ``_T0 + minute``."""
    return _T0 + timedelta(minutes=minute)


def _empty_anchor(
    wallet_public_id: str,
    mode: Literal["live", "paper"],
    valuation_ccy: str,
    point_time: datetime = _EMPTY_ANCHOR_T0,
    watermarks: dict[str, int] | None = None,
) -> PortfolioPnlAnchorRow:
    """Build one canonical empty v2 anchor immediately before the test window."""
    public_id = portfolio_pnl_anchor_public_id(wallet_public_id, mode, valuation_ccy)
    return {
        "public_id": public_id,
        "session_id": _ANCHOR_SESSION,
        "sequence_id": 1,
        "timestamp": point_time,
        "wallet_public_id": wallet_public_id,
        "mode": mode,
        "valuation_ccy": valuation_ccy,
        "point_time": point_time,
        "point_kind": "anchor",
        "epoch_public_id": public_id,
        "calc_version": PNL_ANCHOR_CALC_VERSION,
        "valuation_status": "complete",
        "realized_pnl": 0.0,
        "fee_pnl": 0.0,
        "accrual_pnl": 0.0,
        "unrealized_pnl": 0.0,
        "external_flow_adjustment": 0.0,
        "cash_usd": None,
        "position_value_usd": None,
        "drawdown": None,
        "mark_source": PNL_TIMELINE_MARK_SOURCE,
        "mark_time": point_time,
        "watermarks_json": json.dumps(
            watermarks or {},
            separators=(",", ":"),
            sort_keys=True,
        ),
        "opening_basket_json": json.dumps(
            {"annulments": [], "native_basket": {}, "pools": [], "schema_version": 3},
            separators=(",", ":"),
            sort_keys=True,
        ),
        "contributions_json": json.dumps(
            {"pools": [], "schema_version": 3},
            separators=(",", ":"),
            sort_keys=True,
        ),
    }


def _canonical_test_json(value: object) -> str:
    """Serialize one test payload with the production canonical JSON shape."""
    return json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)


def _test_anchor_pool(
    *,
    instrument_public_id: str = _I1,
    shard_key: str = "shard-a",
    exchange: str = "kraken",
    position_qty: float = 1.0,
    historical_entry_price: float = 100.0,
    t0_mark: float = 110.0,
    opening_unrealized_value: float = 10.0,
) -> dict[str, object]:
    """Build one canonical persisted opening-pool payload for parser tests."""
    return {
        "instrument_public_id": instrument_public_id,
        "shard_key": shard_key,
        "exchange": exchange,
        "position_qty": position_qty,
        "historical_entry_price": historical_entry_price,
        "t0_mark": t0_mark,
        "opening_unrealized_value": opening_unrealized_value,
    }


def _test_anchor_contribution(
    *,
    instrument_public_id: str = _I1,
    shard_key: str = "shard-a",
    exchange: str = "kraken",
    quantity: float = 1.0,
) -> dict[str, object]:
    """Build one canonical persisted contribution-pool payload."""
    return {
        "instrument_public_id": instrument_public_id,
        "shard_key": shard_key,
        "exchange": exchange,
        "weights": [
            {
                "origin": "unattributed",
                "strategy_name": None,
                "quantity": quantity,
            }
        ],
    }


_ANNULMENT_ID = "00000000-0000-7000-8000-0000000000d9"
_PHANTOM_EXECUTION_ID = "00000000-0000-7000-8000-0000000000e1"
_PHANTOM_DIGEST = "ab" * 32


def _applied_annulment(
    correction_time: datetime = _T0,
    scope_sequence: int = 1,
) -> PnlTimelineAppliedAnnulment:
    """Build one correction as the certification fold reports it applied."""
    return {
        "public_id": _ANNULMENT_ID,
        "target_execution_public_id": _PHANTOM_EXECUTION_ID,
        "target_execution_digest": _PHANTOM_DIGEST,
        "exchange": "kraken",
        "scope_sequence": scope_sequence,
        "reason": "unwitnessed_phantom",
        "correction_time": correction_time,
    }


def _anchor_recording(
    watermarks: dict[str, int],
    corrections: list[dict[str, object]],
) -> PortfolioPnlAnchorRow:
    """Build one flat anchor whose v3 opening audit records exactly these corrections."""
    row = _empty_anchor(_W1, "live", "USD", point_time=_m(1), watermarks=watermarks)
    row["opening_basket_json"] = _canonical_test_json(
        {
            "schema_version": 3,
            "pools": [],
            "annulments": corrections,
            "native_basket": {},
        }
    )
    return row


def _test_anchor_annulment(
    *,
    public_id: str = _ANNULMENT_ID,
    target_execution_digest: str = _PHANTOM_DIGEST,
    exchange: str = "kraken",
    scope_sequence: int = 1,
) -> dict[str, object]:
    """Build one canonical persisted correction-audit payload for parser tests."""
    return {
        "public_id": public_id,
        "target_execution_public_id": _PHANTOM_EXECUTION_ID,
        "target_execution_digest": target_execution_digest,
        "exchange": exchange,
        "scope_sequence": scope_sequence,
    }


def _one_pool_anchor() -> PortfolioPnlAnchorRow:
    """Build one valid non-flat anchor for persisted-payload poison tests."""
    row = _empty_anchor(_W1, "live", "USD", point_time=_m(1))
    return _anchor_with_pool(row, _I1, "shard-a", {})


def _anchor_with_pool(
    row: PortfolioPnlAnchorRow,
    instrument: str,
    shard: str,
    audit: dict[str, object],
) -> PortfolioPnlAnchorRow:
    """Populate an anchor fixture with one non-flat opening shard."""
    row["unrealized_pnl"] = 10.0
    row["opening_basket_json"] = _canonical_test_json(
        {
            "schema_version": 3,
            "pools": [_test_anchor_pool(instrument_public_id=instrument, shard_key=shard) | audit],
            "annulments": [],
            "native_basket": {instrument: 1.0},
        }
    )
    row["contributions_json"] = _canonical_test_json(
        {
            "schema_version": 3,
            "pools": [_test_anchor_contribution(instrument_public_id=instrument, shard_key=shard)],
        }
    )
    return row


@pytest.mark.parametrize(
    "audit",
    [
        {},
        {"t0_mark_source_minute": "2026-07-20T10:00:00Z"},
        {"t0_mark_source_minute": "2026-07-20T10:01:00Z"},
    ],
)
def test_carried_anchor_reader_accepts_optional_source(audit: dict[str, object]) -> None:
    """Rebase on the frozen mark for each supported source minute shape.

    Given: A carried-version row with an absent, earlier, or equal source minute.
    When: The reader validates the persisted opening audit.
    Then: The stored price seeds the opening basis and the mark at t0.
    """
    row = _anchor_with_pool(_empty_anchor(_W1, "live", "USD", _m(1)), _I1, "shard-a", audit)
    row["calc_version"] = PNL_CARRIED_ANCHOR_CALC_VERSION
    parsed = _parse_anchor(row)
    assert parsed.opening.pools[0].entry_price == 110.0
    assert parsed.marks == {(_I1, _m(1)): 110.0}


@pytest.mark.parametrize(
    ("version", "source", "message"),
    [
        ("5A.13", "2026-07-20T10:00:00Z", "payload validation failed"),
        ("5A.14-carry", None, "payload JSON is not canonical"),
        ("5A.14-carry", 1784541600, "payload validation failed"),
        ("5A.14-carry", "2026-07-20T10:00:00+00:00", "payload JSON is not canonical"),
        ("5A.14-carry", "2026-07-20T10:00:00", "UTC minute"),
        ("5A.14-carry", "2026-07-20T11:00:00+01:00", "UTC minute"),
        ("5A.14-carry", "2026-07-20T10:00:01Z", "UTC minute"),
        ("5A.14-carry", "2026-07-20T10:00:00.000001Z", "UTC minute"),
        ("5A.14-carry", "2026-07-20T10:02:00Z", "UTC minute"),
    ],
)
def test_carried_anchor_reader_rejects_bad_source(
    version: str,
    source: object,
    message: str,
) -> None:
    """Keep the legacy audit closed and enforce the carried timestamp contract.

    Given: A legacy row with a carry field or a carried row with invalid evidence.
    When: The reader validates the persisted opening audit.
    Then: It refuses the row with the corresponding evidence error.
    """
    row = _anchor_with_pool(
        _empty_anchor(_W1, "live", "USD", _m(1)),
        _I1,
        "shard-a",
        {"t0_mark_source_minute": source},
    )
    row["calc_version"] = version
    with pytest.raises(PnlAnchorEvidenceError, match=message):
        _parse_anchor(row)


def _reason_rows(point: PnlTimelinePoint) -> list[tuple[str, str, str, str | None]]:
    """Project structured point reasons into concise assertion rows."""
    return [
        (
            entry.reason,
            entry.withholding_tier,
            entry.withholding_scope,
            entry.trigger_instrument_public_id,
        )
        for entry in point.incompleteness_reasons
    ]


@pytest.fixture
async def conflicting_fx_repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create one pre-revision GBP-PLN rate whose later quote conflicts."""
    db_path = tmp_path / "pnl-service-fx.db"
    schema_engine = create_engine(f"sqlite:///{db_path}")
    Symbol.__table__.create(schema_engine)
    Instrument.__table__.create(schema_engine)
    Candle.__table__.create(schema_engine)
    schema_engine.dispose()
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    revision_at = _m(1)
    async with repository.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id="sym-gbpx-service",
                    native_symbol="GBP-X",
                    base="GBP",
                    quote="PLN",
                    asset_type="forex",
                    created_at=_m(-2),
                    timestamp=_m(-2),
                    known_to=revision_at,
                    session_id=_FX_SESSION,
                    sequence_id=1,
                ),
                Symbol(
                    public_id="sym-gbpx-service",
                    native_symbol="GBP-X",
                    base="GBP",
                    quote="USD",
                    asset_type="forex",
                    created_at=_m(-2),
                    timestamp=revision_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=_FX_SESSION,
                    sequence_id=2,
                ),
                Instrument(
                    public_id="ins-gbpx-service",
                    symbol_public_id="sym-gbpx-service",
                    exchange="walutomat",
                    requires_ai_review=False,
                    timestamp=_m(-2),
                    known_to=KNOWN_TO_MAX,
                    session_id=_FX_SESSION,
                    sequence_id=1,
                ),
                Candle(
                    instrument_public_id="ins-gbpx-service",
                    open_at=_m(-1),
                    timeframe="1m",
                    open=5.0,
                    high=5.0,
                    low=5.0,
                    close=5.0,
                    volume=1.0,
                    source="native",
                    complete=True,
                    timestamp=_m(-1),
                    known_to=KNOWN_TO_MAX,
                    session_id=_FX_SESSION,
                    sequence_id=1,
                ),
            ]
        )
        await session.commit()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _exec_row(
    instrument: str,
    scope: int,
    minute: int,
    side: str,
    size: float,
    price: float,
    fee: float,
    fee_asset: str,
    exchange: str = "kraken",
    shard_key: str | None = None,
) -> PnlTimelineOpeningExecutionRow:
    """Build one execution row as the exact prefix read returns it."""
    return {
        "public_id": f"execution-{instrument}-{scope}",
        "instrument_public_id": instrument,
        "exchange": exchange,
        "scope_sequence": scope,
        "order_public_id": f"order-{instrument}-{scope}",
        "client_order_id": f"client-{instrument}-{scope}",
        "shard_key": shard_key or f"{exchange}:live:{instrument}:untagged",
        "side": side,
        "status": "filled",
        "size": size,
        "price": price,
        "fee": fee,
        "fee_asset": fee_asset,
        "executed_at": None,
        "timestamp": _m(minute),
        "exec_id": f"exec-{scope}",
        "trade_id": f"trade-{scope}",
    }


def _lineage_row(
    order_public_id: str,
    source_surface: str | None,
    plan_public_id: str | None = None,
    signal_public_id: str | None = None,
    origin: str | None = "live",
    strategy_name: str | None = None,
) -> PnlTimelineExecutionLineageRow:
    """Build one row as the exact execution-lineage read returns it."""
    return {
        "order_public_id": order_public_id,
        "source_surface": source_surface,
        "plan_public_id": plan_public_id,
        "signal_public_id": signal_public_id,
        "origin": origin,
        "strategy_name": strategy_name,
    }


def _signal_row(
    public_id: str,
    marker_time: datetime,
    has_execution: bool,
    instrument: str = _I1,
    price: float | None = 101.0,
) -> PnlTimelineSignalMarkerRow:
    """Build one independently sourced signal-marker row."""
    return {
        "public_id": public_id,
        "instrument_public_id": instrument,
        "fired_at": marker_time,
        "side": "buy",
        "strategy_name": "momentum",
        "strength": 0.8,
        "reason": "breakout",
        "price": price,
        "has_execution": has_execution,
    }


def _ai_decision_row(
    public_id: str,
    marker_time: datetime,
    decision: str | int | None,
    new_status: str,
    has_execution: bool,
    rationale: str | int | None = "reviewed",
) -> PnlTimelineAiDecisionMarkerRow:
    """Build one append-only AI decision-event marker row."""
    return {
        "event_public_id": public_id,
        "review_public_id": f"review-{public_id}",
        "instrument_public_id": _I1,
        "strategy_public_id": "strategy-1",
        "occurred_at": marker_time,
        "new_status": new_status,
        "payload": {"decision": decision, "rationale": rationale},
        "has_execution": has_execution,
    }


def _accrual_row(
    instrument: str,
    minute: int,
    amount: float,
    amount_asset: str,
) -> PnlTimelineAccrualRow:
    """Build one accrual row as ``get_accruals_for_pnl`` returns it."""
    return {
        "instrument_public_id": instrument,
        "exchange": "kraken",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": _m(minute),
        "amount": amount,
        "amount_asset": amount_asset,
    }


def _ref(
    instrument: str,
    native_symbol: str,
    quote: str | None,
    exchange: str = "kraken",
    instrument_exchange: str | None = None,
    valid_from: datetime = _T0 - timedelta(days=1),
    valid_to: datetime = datetime.max.replace(tzinfo=UTC),
    base: str | None = None,
) -> InstrumentSymbolRefRow:
    """Build one symbol reference row as ``get_instrument_symbol_refs`` returns it."""
    return {
        "instrument_public_id": instrument,
        "native_symbol": native_symbol,
        "exchange": exchange,
        "instrument_exchange": (exchange if instrument_exchange is None else instrument_exchange),
        "base_currency": native_symbol.split("-", maxsplit=1)[0] if base is None else base,
        "quote_currency": quote,
        "valid_from": valid_from,
        "valid_to": valid_to,
    }


def _candle(
    open_at: datetime,
    close: float | None,
    instrument: str = _I1,
) -> PnlTimelineCandleRow:
    """Build one row as the batched timeline candle read returns it."""
    return {
        "instrument_public_id": instrument,
        "open_at": open_at,
        "close": close,
    }


def _fx_row(
    base: str, quote: str, minute: int, close: float, exchange: str = "kraken"
) -> PnlFxRateRow:
    """Build one FX candle row whose bar CLOSES at grid minute ``minute``."""
    return {
        "base": base,
        "quote": quote,
        "exchange": exchange,
        "open_at": _m(minute - 1),
        "close": close,
        "native_symbol": f"{base}-{quote}",
        "instrument_public_id": f"ins-{base.lower()}{quote.lower()}-{exchange}",
        "candle_id": minute,
        "candle_public_id": f"cdl-{base.lower()}{quote.lower()}-{minute}",
        "candle_session_id": _FX_SESSION,
        "candle_sequence_id": minute,
        "candle_timestamp": _m(minute - 1),
        "candle_known_to": datetime.max.replace(tzinfo=UTC),
    }


def _latest_usable_open(closes: Sequence[tuple[datetime, float]]) -> datetime | None:
    """Find the latest open whose closes are positive, finite and all equal."""
    by_open: dict[datetime, set[float]] = {}
    for open_at, close in closes:
        by_open.setdefault(open_at, set()).add(close)
    usable = [
        open_at
        for open_at, values in by_open.items()
        if len(values) == 1 and all(0 < value < math.inf for value in values)
    ]
    return max(usable, default=None)


class FakeRepo:
    """Minimal repository double exposing only the reads the service uses."""

    def __init__(
        self,
        executions: Sequence[PnlTimelineOpeningExecutionRow] = (),
        accruals: Sequence[PnlTimelineAccrualRow] = (),
        refs: Sequence[InstrumentSymbolRefRow] = (),
        candles: Sequence[PnlTimelineCandleRow] = (),
        signals: Sequence[PnlTimelineSignalMarkerRow] = (),
        ai_decisions: Sequence[PnlTimelineAiDecisionMarkerRow] = (),
        lineage: Sequence[PnlTimelineExecutionLineageRow] = (),
        has_fill_gap: bool = False,
        fx_rows: Sequence[PnlFxRateRow] | None = None,
        fx_repository: SQLAlchemyRepository | None = None,
        has_anchor: bool = True,
        anchor: PortfolioPnlAnchorRow | None = None,
        record_winner: PortfolioPnlAnchorRow | None = None,
        execution_prefix_error: Exception | None = None,
        execution_watermarks: dict[str, int] | None = None,
    ) -> None:
        """Store the canned read results and record the calls made."""
        self._executions = list(executions)
        self._accruals = list(accruals)
        self._refs = list(refs)
        self._candles = list(candles)
        self._signals = list(signals)
        self._ai_decisions = list(ai_decisions)
        self._lineage = list(lineage)
        self._has_fill_gap = has_fill_gap
        self._fx_rows: list[PnlFxRateRow] = list(fx_rows or [])
        self.fx_exact_minute_calls: list[tuple[list[PnlFxRatePlane], list[datetime]]] = []
        self.fx_exact_candidate_calls: list[list[datetime]] = []
        self._fx_repository = fx_repository
        self._has_anchor = has_anchor
        self._anchor = anchor
        self._record_winner = record_winner
        self._execution_prefix_error = execution_prefix_error
        self._fill_witness_digest = "c" * 64
        self._execution_watermarks = execution_watermarks
        self._applied_annulments: list[PnlTimelineAppliedAnnulment] = []
        self._annulments_known_from = _EMPTY_ANCHOR_T0
        self._captured_present = _T0
        self._samples: list[PortfolioPnlSampleRow] = []
        self.sample_calls: list[tuple[PortfolioPnlSampleQuery, datetime, datetime, str | None]] = []
        self.atomic_anchor_error: Exception | None = None
        self._fill_witnesses: list[_TestFillWitness] | None = None
        self.fx_pair_calls: list[list[tuple[str, str]]] = []
        self.fx_plane_calls: list[list[PnlFxRatePlane]] = []
        self.fx_candidate_pair_calls: list[list[tuple[str, str]]] = []
        self.fx_candidate_range_calls: list[tuple[datetime, datetime]] = []
        self.fx_candidate_interval_calls: list[Sequence[tuple[datetime, datetime]]] = []
        self.fx_range_calls: list[tuple[datetime, datetime]] = []
        self.fx_interval_calls: list[Sequence[tuple[datetime, datetime]]] = []
        self.symbol_ref_calls: list[list[str]] = []
        self.candle_calls: list[
            tuple[list[InstrumentSymbolRefRow], datetime, datetime, datetime]
        ] = []
        self.fill_gap_calls: list[tuple[str, str, datetime]] = []
        self.fill_gap_prefixes: list[PnlTimelineExecutionPrefix] = []
        self.execution_calls: list[tuple[str, str, datetime]] = []
        self.execution_prefix_intents: list[datetime | None] = []
        self.execution_bundle_calls: list[tuple[str, str, datetime, datetime]] = []
        self.execution_prefix_bundles: list[PnlTimelineExecutionPrefixBundle] = []
        self.execution_prefixes: list[PnlTimelineExecutionPrefix] = []
        self.lineage_calls: list[tuple[list[str], datetime]] = []
        self.accrual_calls: list[tuple[str, str, datetime]] = []
        self.symbol_ref_as_of_calls: list[datetime] = []
        self.signal_calls: list[tuple[str, str, datetime, datetime, datetime, int]] = []
        self.ai_decision_calls: list[tuple[str, str, datetime, datetime, datetime, int]] = []
        self.anchor_calls: list[tuple[str, str, str, datetime | None]] = []
        self.anchor_record_calls: list[PortfolioPnlAnchorRow] = []
        self.anchor_write_evidence: list[PortfolioPnlAnchorWriteEvidence] = []

    async def pnl_timeline_scope_has_fill_gap(
        self,
        wallet_public_id: str,
        mode: str,
        as_of: datetime | None,
        execution_prefix: PnlTimelineExecutionPrefix | None = None,
    ) -> bool:
        """Record one scope analysis and return its canned gap status."""
        assert execution_prefix is not None
        self.fill_gap_calls.append((wallet_public_id, mode, as_of))
        self.fill_gap_prefixes.append(execution_prefix)
        return self._has_fill_gap

    async def get_pnl_timeline_executions(
        self,
        wallet_public_id: str,
        mode: str,
        as_of: datetime | None,
        since_scope_sequence: int | None = None,
    ) -> list[PnlTimelineOpeningExecutionRow]:
        """Return the canned execution rows."""
        del since_scope_sequence
        self.execution_calls.append((wallet_public_id, mode, as_of))
        return list(self._executions)

    async def get_pnl_timeline_execution_prefix(
        self,
        wallet_public_id: str,
        mode: str,
        as_of: datetime | None,
        *,
        capture_fill_witness_cut: bool = False,
    ) -> PnlTimelineExecutionPrefix:
        """Resolve the nullable intent and prove one exact request prefix."""
        self.execution_prefix_intents.append(as_of)
        resolved_as_of = self._captured_present if as_of is None else as_of
        self.execution_calls.append((wallet_public_id, mode, resolved_as_of))
        if self._execution_prefix_error is not None:
            raise self._execution_prefix_error
        prefix = self._execution_prefix_at(resolved_as_of)
        self._validate_exact_fill_witnesses(prefix, resolved_as_of)
        if capture_fill_witness_cut:
            prefix["fill_witness_cut"] = {"watermarks": {}, "digest": self._fill_witness_digest}
        self.execution_prefixes.append(prefix)
        return prefix

    def _execution_prefix_at(
        self,
        as_of: datetime,
    ) -> PnlTimelineExecutionPrefix:
        """Build one independently captured exact prefix at a test horizon."""
        watermarks: dict[str, int] = {}
        for row in self._executions:
            if row["timestamp"] <= as_of:
                watermarks[row["exchange"]] = max(
                    watermarks.get(row["exchange"], 0),
                    row["scope_sequence"],
                )
        if self._execution_watermarks is not None:
            watermarks = dict(self._execution_watermarks)
        executions = [
            row
            for row in self._executions
            if row["scope_sequence"] <= watermarks.get(row["exchange"], 0)
        ]
        prefix = PnlTimelineExecutionPrefix(
            watermarks=watermarks,
            executions=executions,
            annulments=(
                list(self._applied_annulments) if self._annulments_known_from <= as_of else []
            ),
        )
        return prefix

    def apply_annulments(
        self,
        annulments: Sequence[PnlTimelineAppliedAnnulment],
        known_from: datetime = _EMPTY_ANCHOR_T0,
    ) -> None:
        """Make every certified prefix report these applied corrections.

        The canned executions are supplied already effective, exactly as the
        repository returns them, so a test states the fold's OUTPUT rather than
        re-implementing the exclusion in the fake.

        ``known_from`` mirrors the real filter exactly: the manifest query keys
        on the row's SERVER-stamped knowledge instant, never on the operator's
        declared ``correction_time``. Modelling it as a separate value is the
        whole point — a fake that filtered on ``correction_time`` would let a
        backdated correction look foldable here while the repository refuses it,
        and the disclosure tests would then be pinning the wrong doctrine.
        """
        self._applied_annulments = list(annulments)
        self._annulments_known_from = known_from

    def require_exact_fill_witnesses(
        self,
        witnesses: Sequence[_TestFillWitness],
    ) -> None:
        """Make bundle construction prove exact bidirectional fill identities."""
        self._fill_witnesses = list(witnesses)

    def _validate_exact_fill_witnesses(
        self,
        prefix: PnlTimelineExecutionPrefix,
        as_of: datetime,
    ) -> None:
        """Refuse aggregate-equal fill evidence with different identities."""
        if self._fill_witnesses is None:
            return
        execution_evidence = Counter(
            (
                row["exec_id"] or row["trade_id"] or row["public_id"],
                row["shard_key"],
                row["size"],
            )
            for row in prefix["executions"]
        )
        fill_evidence = Counter(
            (witness.exec_id, witness.shard_key, witness.size)
            for witness in self._fill_witnesses
            if witness.observed_at <= as_of
        )
        if execution_evidence != fill_evidence:
            raise RuntimeError("exact fill identity mismatch")

    async def get_pnl_timeline_execution_prefix_bundle(
        self,
        wallet_public_id: str,
        mode: str,
        request_as_of: datetime | None,
        activation_as_of: datetime | None,
    ) -> PnlTimelineExecutionPrefixBundle:
        """Return independently captured request and activation snapshots.

        Mirrors the repository's own resolution so a test that requests NO
        horizon exercises the same derivation the production read performs:
        ``None`` for the request cut captures a present, and ``None`` for the
        activation cut is that present's own minute.
        """
        resolved_request = self._captured_present if request_as_of is None else request_as_of
        resolved_activation = (
            resolved_request.replace(second=0, microsecond=0)
            if activation_as_of is None
            else activation_as_of
        )
        self.execution_calls.append((wallet_public_id, mode, resolved_request))
        self.execution_bundle_calls.append(
            (wallet_public_id, mode, resolved_request, resolved_activation)
        )
        if self._execution_prefix_error is not None:
            raise self._execution_prefix_error
        bundle = PnlTimelineExecutionPrefixBundle(
            request=self._execution_prefix_at(resolved_request),
            activation=self._execution_prefix_at(resolved_activation),
            request_as_of=resolved_request,
            activation_as_of=resolved_activation,
        )
        self._validate_exact_fill_witnesses(
            bundle["activation"],
            resolved_activation,
        )
        self._validate_exact_fill_witnesses(
            bundle["request"],
            resolved_request,
        )
        self.execution_prefixes.append(bundle["request"])
        self.execution_prefix_bundles.append(bundle)
        return bundle

    async def get_portfolio_pnl_anchor(
        self,
        wallet_public_id: str,
        mode: str,
        valuation_ccy: str,
        as_of: datetime | None,
    ) -> PortfolioPnlAnchorRow | None:
        """Return a canonical pre-window anchor unless a test disables it."""
        self.anchor_calls.append((wallet_public_id, mode, valuation_ccy, as_of))
        if not self._has_anchor:
            return None
        anchor = (
            self._anchor
            if self._anchor is not None
            else _empty_anchor(wallet_public_id, mode, valuation_ccy)
        )
        if as_of is not None and anchor["timestamp"] > as_of:
            return None
        return anchor

    async def record_portfolio_pnl_anchor(
        self,
        anchor: PortfolioPnlAnchorRow,
    ) -> PortfolioPnlAnchorRow:
        """Record and retain one candidate anchor."""
        self.anchor_record_calls.append(anchor)
        self._anchor = self._record_winner or anchor
        self._has_anchor = True
        return self._anchor

    async def record_portfolio_pnl_anchor_if_execution_prefix_matches(
        self,
        anchor: PortfolioPnlAnchorRow,
        evidence: PortfolioPnlAnchorWriteEvidence,
    ) -> PortfolioPnlAnchorRow:
        """Record one atomic candidate and its expected derivation evidence."""
        self.anchor_write_evidence.append(evidence)
        if self.atomic_anchor_error is not None:
            raise self.atomic_anchor_error
        return await self.record_portfolio_pnl_anchor(anchor)

    async def get_pnl_timeline_execution_lineage(
        self,
        order_public_ids: Sequence[str],
        as_of: datetime,
    ) -> list[PnlTimelineExecutionLineageRow]:
        """Record the exact order scope and return its canned lineage rows."""
        requested = set(order_public_ids)
        self.lineage_calls.append((list(order_public_ids), as_of))
        return [row for row in self._lineage if row["order_public_id"] in requested]

    async def get_pnl_timeline_signals(
        self,
        wallet_public_id: str,
        mode: str,
        from_time: datetime,
        to_time: datetime,
        as_of: datetime,
        limit: int,
    ) -> list[PnlTimelineSignalMarkerRow]:
        """Record one bounded signal read and return its newest rows."""
        self.signal_calls.append((wallet_public_id, mode, from_time, to_time, as_of, limit))
        return list(self._signals[:limit])

    async def get_pnl_timeline_ai_decisions(
        self,
        wallet_public_id: str,
        mode: str,
        from_time: datetime,
        to_time: datetime,
        as_of: datetime,
        limit: int,
    ) -> list[PnlTimelineAiDecisionMarkerRow]:
        """Record one bounded AI-event read and return its newest rows."""
        self.ai_decision_calls.append((wallet_public_id, mode, from_time, to_time, as_of, limit))
        return list(self._ai_decisions[:limit])

    async def get_accruals_for_pnl(
        self,
        wallet_public_id: str,
        mode: str,
        as_of: datetime,
        *,
        after_exclusive: datetime | None = None,
        through: datetime | None = None,
    ) -> list[PnlTimelineAccrualRow]:
        """Return the canned accrual rows bounded by optional ``(after_exclusive, through]``."""
        self.accrual_calls.append((wallet_public_id, mode, as_of))
        return [
            row
            for row in self._accruals
            if (after_exclusive is None or row["accrued_at"] > after_exclusive)
            and (through is None or row["accrued_at"] <= through)
        ]

    async def get_instrument_symbol_refs(
        self, instrument_public_ids: Sequence[str], as_of: datetime
    ) -> list[InstrumentSymbolRefRow]:
        """Record the requested ids and return the matching refs."""
        self.symbol_ref_calls.append(list(instrument_public_ids))
        self.symbol_ref_as_of_calls.append(as_of)
        requested = set(instrument_public_ids)
        return [ref for ref in self._refs if ref["instrument_public_id"] in requested]

    async def get_pnl_timeline_candles(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Record one batched read and return candles for the requested ids."""
        ref_list = list(refs)
        self.candle_calls.append((ref_list, start, end, as_of))
        requested = {ref["instrument_public_id"] for ref in refs}
        return [candle for candle in self._candles if candle["instrument_public_id"] in requested]

    async def get_pnl_timeline_candles_in(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        open_intervals: Sequence[tuple[datetime, datetime]],
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return the range read's candles that open inside one of the intervals."""
        start = min(lower for lower, _ in open_intervals)
        end = max(upper for _, upper in open_intervals)
        return [
            row
            for row in await self.get_pnl_timeline_candles(refs, start, end, as_of)
            if any(lower <= row["open_at"] <= upper for lower, upper in open_intervals)
        ]

    async def get_pnl_latest_timeline_candles(
        self,
        ref: InstrumentSymbolRefRow,
        open_intervals: Sequence[tuple[datetime, datetime]],
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return the candles of each interval's latest agreeing positive minute."""
        found: list[PnlTimelineCandleRow] = []
        for lower, upper in open_intervals:
            rows = [
                row
                for row in self._candles
                if row["instrument_public_id"] == ref["instrument_public_id"]
                and lower <= row["open_at"] <= upper
            ]
            latest = _latest_usable_open([(row["open_at"], row["close"]) for row in rows])
            found.extend(row for row in rows if row["open_at"] == latest)
        return found

    async def get_pnl_latest_fx_rate_candles(
        self,
        plane: PnlFxRatePlane,
        open_intervals: Sequence[tuple[datetime, datetime]],
        as_of: datetime,
    ) -> list[PnlFxRateRow]:
        """Return the rates of each interval's latest agreeing positive minute."""
        found: list[PnlFxRateRow] = []
        for lower, upper in open_intervals:
            rows = await self.get_pnl_fx_rate_candles([plane], lower, upper, as_of)
            latest = _latest_usable_open([(row["open_at"], row["close"]) for row in rows])
            found.extend(row for row in rows if row["open_at"] == latest)
        return found

    async def get_pnl_fx_rate_exchanges(
        self,
        pairs: Sequence[tuple[str, str]],
        start: datetime,
        end: datetime,
        as_of: datetime,
        *,
        open_intervals: Sequence[tuple[datetime, datetime]] = (),
    ) -> list[PnlFxRatePlane]:
        """Discover venue-qualified FX planes with bounded canned evidence."""
        self.fx_candidate_pair_calls.append(list(pairs))
        self.fx_candidate_range_calls.append((start, end))
        self.fx_candidate_interval_calls.append(open_intervals)
        if self._fx_repository is not None:
            return await self._fx_repository.get_pnl_fx_rate_exchanges(
                pairs,
                start,
                end,
                as_of,
                open_intervals=open_intervals,
            )
        requested = set(pairs)
        return sorted(
            {
                (row["base"], row["quote"], row["exchange"])
                for row in self._fx_rows
                if (row["base"], row["quote"]) in requested
                and start <= row["open_at"] <= end
                and (
                    not open_intervals
                    or any(lower <= row["open_at"] <= upper for lower, upper in open_intervals)
                )
            }
        )

    async def get_pnl_fx_rate_exchanges_at(
        self,
        pairs: Sequence[tuple[str, str]],
        open_ats: Sequence[datetime],
        as_of: datetime,
    ) -> list[PnlFxRatePlane]:
        """Discover venue-qualified FX planes with canned evidence at exact opens."""
        self.fx_candidate_pair_calls.append(list(pairs))
        self.fx_exact_candidate_calls.append(list(open_ats))
        if self._fx_repository is not None:
            return await self._fx_repository.get_pnl_fx_rate_exchanges_at(pairs, open_ats, as_of)
        requested = set(pairs)
        wanted = set(open_ats)
        return sorted(
            {
                (row["base"], row["quote"], row["exchange"])
                for row in self._fx_rows
                if (row["base"], row["quote"]) in requested and row["open_at"] in wanted
            }
        )

    async def get_pnl_fx_rate_candles_at(
        self,
        planes: Sequence[PnlFxRatePlane],
        open_ats: Sequence[datetime],
        as_of: datetime,
    ) -> list[PnlFxRateRow]:
        """Return canned candles for exactly the requested opens."""
        plane_list = list(planes)
        self.fx_exact_minute_calls.append((plane_list, list(open_ats)))
        requested = set(plane_list)
        wanted = set(open_ats)
        return [
            row
            for row in self._fx_rows
            if (row["base"], row["quote"], row["exchange"]) in requested
            and row["open_at"] in wanted
        ]

    async def get_pnl_fx_rate_candles(
        self,
        planes: Sequence[PnlFxRatePlane],
        start: datetime,
        end: datetime,
        as_of: datetime,
        *,
        open_intervals: Sequence[tuple[datetime, datetime]] = (),
    ) -> list[PnlFxRateRow]:
        """Record exact venue planes and return their bounded canned candles."""
        plane_list = list(planes)
        self.fx_plane_calls.append(plane_list)
        self.fx_pair_calls.append([(base, quote) for base, quote, _ in plane_list])
        self.fx_range_calls.append((start, end))
        self.fx_interval_calls.append(open_intervals)
        if self._fx_repository is not None:
            return await self._fx_repository.get_pnl_fx_rate_candles(
                planes,
                start,
                end,
                as_of,
                open_intervals=open_intervals,
            )
        requested = set(planes)
        return [
            row
            for row in self._fx_rows
            if (row["base"], row["quote"], row["exchange"]) in requested
            and start <= row["open_at"] <= end
            and (
                not open_intervals
                or any(lower <= row["open_at"] <= upper for lower, upper in open_intervals)
            )
        ]

    def load_samples(self, samples: Sequence[PortfolioPnlSampleRow]) -> None:
        """Install the canned sample rows the range read returns."""
        self._samples = list(samples)

    async def get_portfolio_pnl_samples(
        self,
        query: PortfolioPnlSampleQuery,
        window_start: datetime,
        window_end: datetime,
        *,
        status: str | None = None,
    ) -> list[PortfolioPnlSampleRow]:
        """Record one bounded sample read and return the matching canned rows."""
        self.sample_calls.append((query, window_start, window_end, status))
        return [
            row
            for row in self._samples
            if row["epoch_public_id"] == query.epoch_public_id
            and row["calc_version"] == query.calc_version
            and row["wallet_public_id"] == query.wallet_public_id
            and row["mode"] == query.mode
            and row["valuation_ccy"] == query.valuation_ccy
            and window_start <= row["point_time"] <= window_end
            and (status is None or row["valuation_status"] == status)
        ]

    async def get_portfolio_pnl_samples_at(
        self,
        query: PortfolioPnlSampleQuery,
        point_times: Sequence[datetime],
        *,
        status: str | None = None,
    ) -> list[PortfolioPnlSampleRow]:
        """Serve an exact-minute read as one recorded one-minute read per minute."""
        return [
            row
            for minute in point_times
            for row in await self.get_portfolio_pnl_samples(query, minute, minute, status=status)
        ]


class TestToTimelineExecution:
    """Cover the execution row mapping and fee currency discipline."""

    def test_maps_fields_and_uses_timestamp_as_event_time(self) -> None:
        """Row fields map through and ``event_time`` is the timestamp axis."""
        row = _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.5, "USD")
        mapped = _to_timeline_execution(row, "USD", {})
        assert mapped.instrument_public_id == _I1
        assert mapped.order_public_id == f"order-{_I1}-1"
        assert mapped.event_time == _m(3)
        assert mapped.size == 2.0
        assert mapped.price == 100.0
        assert mapped.fee == 0.5
        assert mapped.fee_asset == "USD"
        assert mapped.price_incompleteness_reason is None
        assert mapped.fee_incompleteness_reason is None

    def test_maps_base_fee_to_net_position_delta_before_fee_conversion(self) -> None:
        """A base fee changes quantity using its native amount before FX conversion.

        Given: A 20.04 EUR BUY with a 0.04 EUR fee and a USD P&L valuation,
        When: the repository row is mapped to the pure timeline input,
        Then: its position delta is 20.00 EUR even though fee P&L needs FX evidence.
        """
        row = _exec_row(_I1, 1, 3, "buy", 20.04, 4.3836, 0.04, "EUR")
        mapped = _to_timeline_execution(row, "USD", {}, base_asset="EUR")
        assert mapped.position_delta == pytest.approx(20.0)
        assert math.isnan(mapped.fee)

    def test_maps_futures_base_fee_without_changing_contract_delta(self) -> None:
        """A futures collateral fee remains separate from contract exposure.

        Given: A five-contract ETH perpetual fill with a 0.001 ETH fee,
        When: it is mapped into the P&L replay using its futures venue identity,
        Then: the position delta remains five contracts.
        """
        row = _exec_row(
            _I1,
            1,
            3,
            "buy",
            5.0,
            3000.0,
            0.001,
            "ETH",
            exchange="kraken_futures",
        )
        mapped = _to_timeline_execution(row, "USD", {}, base_asset="ETH")
        assert mapped.position_delta == pytest.approx(5.0)

    def test_non_valuation_currency_fee_is_unknown_not_zero(self) -> None:
        """A fee in another asset is UNKNOWN (NaN), never a silent zero.

        Substituting zero would understate a real cost and fabricate a favourable
        P&L; NaN routes through the builder's finiteness guard so the point is
        withheld instead (the deferred-FX stance).
        """
        row = _exec_row(_I2, 1, 3, "buy", 2.0, 100.0, 0.9, "EUR")
        mapped = _to_timeline_execution(row, "USD", {})
        assert math.isnan(mapped.fee)
        assert mapped.fee_asset == "EUR"
        assert mapped.fee_incompleteness_reason == "fx_conversion_unproven"

    def test_exact_zero_fee_is_currency_invariant_with_empty_asset(self) -> None:
        """Production's fee-free empty asset maps to a real zero, not NaN."""
        row = _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.0, "")
        mapped = _to_timeline_execution(row, "USD", {})
        assert mapped.fee == 0.0
        assert mapped.fee_asset == ""
        assert mapped.fee_incompleteness_reason is None

    def test_missing_price_conversion_stamps_exact_cause(self) -> None:
        """A failed positive foreign price conversion carries the FX cause."""
        row = _exec_row(_I1, 1, 3, "buy", 2.0, 100.0, 0.0, "USD")
        mapped = _to_timeline_execution(
            row,
            "USD",
            {},
            price_currency="EUR",
            venues={},
        )
        assert math.isnan(mapped.price)
        assert mapped.price_incompleteness_reason == "fx_conversion_unproven"


class TestBuildExecutionLineage:
    """Cover fail-closed projection of repository lineage candidates."""

    def test_maps_each_unique_order_candidate(self) -> None:
        """A unique row preserves every raw discriminator for the pure engine."""
        manual_order = f"order-{_I1}-1"
        system_order = f"order-{_I1}-2"
        mapped = _build_execution_lineage(
            [
                _lineage_row(manual_order, "rest", plan_public_id="manual-plan"),
                _lineage_row(
                    system_order,
                    "strategy",
                    signal_public_id="signal-1",
                    strategy_name="momentum",
                ),
            ]
        )
        assert set(mapped) == {manual_order, system_order}
        assert mapped[manual_order].source_surface == "rest"
        assert mapped[manual_order].plan_public_id == "manual-plan"
        assert mapped[manual_order].signal_public_id is None
        assert mapped[manual_order].origin == "live"
        assert mapped[manual_order].strategy_name is None
        assert mapped[system_order].source_surface == "strategy"
        assert mapped[system_order].signal_public_id == "signal-1"
        assert mapped[system_order].strategy_name == "momentum"

    def test_omits_every_repeated_order_candidate(self) -> None:
        """Duplicate rows never acquire lineage through first-row selection."""
        ambiguous_order = f"order-{_I1}-1"
        mapped = _build_execution_lineage(
            [
                _lineage_row(ambiguous_order, "rest", plan_public_id="plan-1"),
                _lineage_row(
                    ambiguous_order,
                    "strategy",
                    signal_public_id="signal-1",
                    strategy_name="momentum",
                ),
                _lineage_row(ambiguous_order, "rest", plan_public_id="plan-1"),
            ]
        )
        assert mapped == {}


class TestToTimelineAccrual:
    """Cover the accrual mapping and currency-invariant exact zero."""

    def test_valuation_currency_amount_maps_through(self) -> None:
        """A nonzero valuation-currency accrual remains finite."""
        mapped = _to_timeline_accrual(_accrual_row(_I1, 1, 3.0, "USD"), "USD", {})
        assert mapped.instrument_public_id == _I1
        assert mapped.accrued_at == _m(1)
        assert mapped.amount_usd == 3.0
        assert mapped.incompleteness_reason is None

    def test_exact_zero_is_currency_invariant(self) -> None:
        """A zero accrual needs no FX conversion even with a foreign asset."""
        mapped = _to_timeline_accrual(_accrual_row(_I1, 1, 0.0, "EUR"), "USD", {})
        assert mapped.amount_usd == 0.0
        assert mapped.incompleteness_reason is None

    def test_nonzero_foreign_amount_is_unknown(self) -> None:
        """A nonzero foreign accrual maps to NaN for builder withholding."""
        mapped = _to_timeline_accrual(_accrual_row(_I1, 1, 3.0, "EUR"), "USD", {})
        assert math.isnan(mapped.amount_usd)
        assert mapped.incompleteness_reason == "fx_conversion_unproven"


class TestBuildMarks:
    """Cover the mark builder's quote gate and open_at keying."""

    async def test_only_marks_matching_quote_currency(self) -> None:
        """Only a USD-quote instrument produces marks; EUR and null are skipped."""
        refs = [
            _ref(_I1, "BTC-USD", "USD"),
            _ref(_I2, "BTC-EUR", "EUR"),
            _ref("i3", "SPX", None),
        ]
        repo = FakeRepo(candles=[_candle(_m(-1), 105.0)])
        marks = await build_marks(repo, refs, _T0, _m(2), _T0, "USD")
        assert marks == {(_I1, _T0): 105.0}
        assert len(repo.candle_calls) == 1
        assert repo.candle_calls[0][0] == [refs[0]]

    async def test_no_matching_quote_skips_the_batch_read(self) -> None:
        """A wholly foreign ref set yields no marks without querying candles."""
        refs = [_ref(_I1, "BTC-EUR", "EUR"), _ref(_I2, "SPX", None)]
        repo = FakeRepo()
        marks = await build_marks(repo, refs, _T0, _m(2), _T0, "USD")
        assert marks == {}
        assert repo.candle_calls == []

    async def test_keys_mark_one_minute_after_open_at(self) -> None:
        """A bar covering [M-1m, M) is keyed at minute M (no look-ahead)."""
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 110.0), _candle(_m(1), 120.0)]
        repo = FakeRepo(candles=candles)
        marks = await build_marks(repo, refs, _T0, _m(2), _T0, "USD")
        assert marks == {(_I1, _m(0)): 100.0, (_I1, _m(1)): 110.0, (_I1, _m(2)): 120.0}

    @pytest.mark.parametrize(
        "bad_close",
        [0.0, -5.0, None, float("nan"), float("inf")],
    )
    async def test_non_positive_or_non_finite_close_is_omitted(
        self, bad_close: float | None
    ) -> None:
        """An invalid candle close leaves no mark-map key behind."""
        refs = [_ref(_I1, "BTC-USD", "USD")]
        repo = FakeRepo(candles=[_candle(_m(-1), bad_close)])
        marks = await build_marks(repo, refs, _T0, _T0, _T0, "USD")
        assert marks == {}

    async def test_candle_read_window_floors_from_and_backs_one_minute(self) -> None:
        """The candle range starts one minute before the floored grid start."""
        refs = [_ref(_I1, "BTC-USD", "USD")]
        repo = FakeRepo()
        await build_marks(repo, refs, _T0 + timedelta(seconds=30), _m(2), _T0, "USD")
        call = repo.candle_calls[0]
        assert call[1] == _m(-1)
        assert call[2] == _m(2)
        assert call[3] == _T0


class TestBuildWalletPnlSeries:
    """Cover the end-to-end orchestration."""

    async def test_end_to_end_series_with_marks(self) -> None:
        """A single USD instrument produces complete points with the expected net."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")]
        lineage = [
            _lineage_row(
                executions[0]["order_public_id"],
                "strategy",
                signal_public_id="signal-1",
                strategy_name="momentum",
            )
        ]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 105.0), _candle(_m(0), 110.0), _candle(_m(1), 120.0)]
        repo = FakeRepo(
            executions=executions,
            lineage=lineage,
            refs=refs,
            candles=candles,
        )
        as_of = _m(3)
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(2), "1m", as_of)
        assert result.granularity == "1m"
        assert result.valuation_ccy == "USD"
        assert [p.valuation_status for p in result.points] == ["complete"] * 3
        assert result.points[0].realized_pnl == 0.0
        assert result.points[0].fee_pnl == -0.5
        assert result.points[0].unrealized_pnl == 5.0
        assert result.points[0].net_pnl == 4.5
        contribution = result.points[0].per_instrument[0]
        assert contribution.native_symbol == "BTC-USD"
        assert contribution.exchange == "kraken"
        assert result.points[2].unrealized_pnl == 20.0
        assert result.points[2].net_pnl == 19.5
        assert len(result.points[0].attribution) == 1
        attribution = result.points[0].attribution[0]
        assert attribution.origin == "system"
        assert attribution.strategy_name == "momentum"
        assert attribution.fee_pnl == -0.5
        assert attribution.unrealized_pnl == 5.0
        assert repo.fill_gap_calls == [(_W1, "live", as_of)]
        assert repo.execution_calls == [(_W1, "live", as_of)]
        assert repo.lineage_calls == [([executions[0]["order_public_id"]], as_of)]
        assert repo.accrual_calls == [(_W1, "live", as_of)]
        assert repo.symbol_ref_as_of_calls == [as_of]
        assert repo.candle_calls[0][3] == as_of

    async def test_empty_asset_zero_fee_keeps_the_series_complete(self) -> None:
        """A fee-free production fill cannot poison an otherwise complete series."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 100.0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(1), "1m", _T0)
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert [point.fee_pnl for point in result.points] == [0.0, 0.0]
        assert [point.net_pnl for point in result.points] == [0.0, 0.0]

    async def test_accrual_only_contribution_uses_the_same_as_of_identity_read(self) -> None:
        """A uniquely proven accrual-only identity is resolved without a second lookup."""
        as_of = _m(1)
        repo = FakeRepo(
            accruals=[
                _accrual_row(_I2, 0, 3.0, "USD"),
                _accrual_row(_I2, 1, 2.0, "USD"),
            ],
            refs=[_ref(_I2, "ETH-USD", "USD")],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(1), "1m", as_of)
        contribution = result.points[0].per_instrument[0]
        assert contribution.instrument_public_id == _I2
        assert contribution.native_symbol == "ETH-USD"
        assert contribution.exchange == "kraken"
        assert result.points[1].per_instrument[0].native_symbol == "ETH-USD"
        assert repo.symbol_ref_calls == [[_I2]]
        assert repo.symbol_ref_as_of_calls == [as_of]

    @pytest.mark.parametrize("bad_close", [0.0, -5.0])
    async def test_non_positive_mark_close_is_mark_incomplete(self, bad_close: float) -> None:
        """A non-positive mark withholds stock values but keeps cumulatives."""
        executions = [_exec_row(_I1, 1, 0, "buy", 10.0, 100.0, 0.0, "USD")]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), bad_close)],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", _T0)
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, None, None)

    async def test_nonzero_foreign_fee_withholds_the_series(self) -> None:
        """A nonzero foreign fee remains unknown and cannot become a zero cost."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "EUR")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 100.0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(1), "1m", _T0)
        assert [point.valuation_status for point in result.points] == [
            "incomplete",
            "incomplete",
        ]
        assert all(point.fee_pnl is None for point in result.points)
        assert all(point.net_pnl is None for point in result.points)
        assert all(
            _reason_rows(point) == [("fx_conversion_unproven", "untrusted", "instrument", _I1)]
            for point in result.points
        )

    @pytest.mark.parametrize("direct_close", [0.0, -1.25])
    async def test_non_positive_direct_fx_fee_withholds_series(self, direct_close: float) -> None:
        """A zero or negative direct FX close cannot erase or reverse a real fee."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.04, "EUR")]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0)],
            fx_rows=[_fx_row("EUR", "USD", 0, direct_close)],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.fee_pnl is None
        assert point.net_pnl is None

    async def test_valuation_currency_accrual_becomes_accrual_pnl(self) -> None:
        """A USD accrual becomes accrual P&L with the holder-pays sign."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        accruals = [_accrual_row(_I1, 1, 3.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 100.0), _candle(_m(1), 100.0)]
        repo = FakeRepo(
            executions=executions,
            accruals=accruals,
            refs=refs,
            candles=candles,
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert result.points[0].accrual_pnl == 0.0
        assert result.points[1].accrual_pnl == -3.0
        assert result.points[2].accrual_pnl == -3.0

    async def test_zero_foreign_accrual_keeps_the_series_complete(self) -> None:
        """A zero foreign accrual is real zero and does not poison cumulatives."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        accruals = [_accrual_row(_I1, 1, 0.0, "EUR")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 100.0), _candle(_m(1), 100.0)]
        repo = FakeRepo(executions=executions, accruals=accruals, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert [point.valuation_status for point in result.points] == ["complete"] * 3
        assert [point.accrual_pnl for point in result.points] == [0.0, 0.0, 0.0]

    async def test_non_valuation_currency_accrual_withholds_the_point(self) -> None:
        """A EUR accrual is UNKNOWN (NaN), so the point is withheld, never dropped.

        Silently dropping it would understate the funding cost and overstate P&L;
        the builder's finiteness guard withholds every component instead.
        """
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        accruals = [_accrual_row(_I1, 1, 99.0, "EUR")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 100.0), _candle(_m(0), 100.0), _candle(_m(1), 100.0)]
        repo = FakeRepo(
            executions=executions,
            accruals=accruals,
            refs=refs,
            candles=candles,
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert result.points[0].accrual_pnl == 0.0
        assert result.points[1].valuation_status == "incomplete"
        assert result.points[1].accrual_pnl is None
        assert result.points[1].net_pnl is None
        assert _reason_rows(result.points[1]) == [
            ("fx_conversion_unproven", "untrusted", "instrument", _I1)
        ]

    async def test_paper_instrument_uses_source_venue_marks_with_paper_key(self) -> None:
        """A PAPER instrument resolves Kraken candles and remains the mark key."""
        executions = [
            _exec_row(
                _I1,
                1,
                0,
                "buy",
                1.0,
                100.0,
                0.0,
                "USD",
                exchange="paper",
            )
        ]
        refs = [
            _ref(
                _I1,
                "BTC-USD",
                "USD",
                exchange="kraken",
                instrument_exchange="paper",
            )
        ]
        candles = [_candle(_m(-1), 105.0), _candle(_m(0), 110.0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(repo, _W1, "paper", _T0, _m(1), "1m", _T0)
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert result.points[0].unrealized_pnl == 5.0
        assert result.points[1].unrealized_pnl == 10.0
        assert repo.candle_calls[0][0] == refs
        assert repo.candle_calls[0][0][0]["exchange"] == "kraken"
        assert result.points[0].per_instrument[0].instrument_public_id == _I1
        assert result.points[0].per_instrument[0].native_symbol == "BTC-USD"
        assert result.points[0].per_instrument[0].exchange == "kraken"

    async def test_proven_fill_gap_withholds_every_monetary_field(self) -> None:
        """Any scoped shard gap makes every aggregate and contribution untrusted."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 105.0)]
        repo = FakeRepo(
            executions=executions,
            lineage=[
                _lineage_row(
                    executions[0]["order_public_id"],
                    "rest",
                    plan_public_id="manual-once-plan",
                )
            ],
            refs=refs,
            candles=candles,
            has_fill_gap=True,
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(1), "1m", _T0)
        assert result.granularity == "1m"
        assert result.valuation_ccy == "USD"
        assert repo.fill_gap_calls == [(_W1, "live", _T0)]
        for index, point in enumerate(result.points):
            assert point.valuation_status == "incomplete"
            assert point.realized_pnl is None
            assert point.fee_pnl is None
            assert point.accrual_pnl is None
            assert point.unrealized_pnl is None
            assert point.net_pnl is None
            assert len(point.per_instrument) == 1
            contribution = point.per_instrument[0]
            assert contribution.instrument_public_id == _I1
            assert contribution.native_symbol == "BTC-USD"
            assert contribution.exchange == "kraken"
            assert contribution.realized_pnl is None
            assert contribution.fee_pnl is None
            assert contribution.accrual_pnl is None
            assert contribution.unrealized_pnl is None
            assert len(point.attribution) == 1
            attribution = point.attribution[0]
            assert attribution.origin == "manual"
            assert attribution.strategy_name is None
            assert attribution.realized_pnl is None
            assert attribution.fee_pnl is None
            assert attribution.accrual_pnl is None
            assert attribution.unrealized_pnl is None
            expected_reasons = [("fill_evidence_gap", "untrusted", "global", None)]
            if index == 1:
                expected_reasons.append(("mark_unavailable", "mark_incomplete", "instrument", _I1))
            assert _reason_rows(point) == expected_reasons

    async def test_ambiguous_lineage_falls_back_to_unattributed(self) -> None:
        """Conflicting command candidates are omitted instead of choosing one."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")]
        order_public_id = executions[0]["order_public_id"]
        repo = FakeRepo(
            executions=executions,
            lineage=[
                _lineage_row(order_public_id, "rest", plan_public_id="manual-plan"),
                _lineage_row(
                    order_public_id,
                    "strategy",
                    signal_public_id="signal-1",
                    strategy_name="momentum",
                ),
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0)],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        assert len(result.points[0].attribution) == 1
        attribution = result.points[0].attribution[0]
        assert attribution.origin == "unattributed"
        assert attribution.strategy_name is None
        assert attribution.fee_pnl == -0.5
        assert repo.lineage_calls == [([order_public_id], _m(1))]

    async def test_lineage_read_uses_distinct_execution_orders_and_as_of(self) -> None:
        """The read receives only deduplicated order ids from the replay prefix."""
        first = _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")
        second = _exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD")
        third = _exec_row(_I1, 3, 0, "buy", 1.0, 100.0, 0.0, "USD")
        second["order_public_id"] = first["order_public_id"]
        as_of = _m(4)
        repo = FakeRepo(executions=[first, second, third])
        await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", as_of)
        assert repo.lineage_calls == [([first["order_public_id"], third["order_public_id"]], as_of)]

    async def test_total_work_budget_counts_execution_and_accrual_instruments(self) -> None:
        """Two instruments halve the permitted raw minute span and fail actionably."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        accruals = [_accrual_row(_I2, 1, 0.0, "USD")]
        repo = FakeRepo(executions=executions, accruals=accruals)
        oversized_end = _m(PNL_TIMELINE_MAX_WORK_UNITS // 2)
        with pytest.raises(PnlTimelineWorkBudgetError) as exc_info:
            await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                oversized_end,
                "1m",
                _T0,
            )
        assert "131,042 minute-instrument work units" in str(exc_info.value)
        assert "Shorten the window" in str(exc_info.value)
        assert repo.symbol_ref_calls == []
        assert repo.candle_calls == []

    async def test_resolves_distinct_instruments_once(self) -> None:
        """Repeated instrument ids collapse to a single deduped ref lookup."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 1, "sell", 1.0, 110.0, 0.0, "USD"),
            _exec_row(_I2, 1, 0, "buy", 1.0, 50.0, 0.0, "USD"),
        ]
        refs = [_ref(_I1, "BTC-USD", "USD"), _ref(_I2, "ETH-USD", "USD")]
        repo = FakeRepo(executions=executions, refs=refs)
        await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(2), "1m", _T0)
        assert repo.symbol_ref_calls == [[_I1, _I2]]

    async def test_empty_scope_yields_only_incomplete_or_flat_points(self) -> None:
        """With no executions the series still spans the grid at the granularity."""
        repo = FakeRepo()
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert len(result.points) == 3
        assert repo.symbol_ref_calls == []


class TestExecutionQuoteCurrencyProof:
    """Cover fail-closed proof of replayed execution-price denomination."""

    async def test_foreign_quote_round_trip_is_fully_withheld(self) -> None:
        """A USD gain can never be published as complete EUR P&L."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "USD"),
        ]
        repo = FakeRepo(executions=executions, refs=[_ref(_I1, "BTC-USD", "USD")])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            valuation_ccy="EUR",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        assert len(point.per_instrument) == 1
        contribution = point.per_instrument[0]
        assert contribution.instrument_public_id == _I1
        assert (
            contribution.realized_pnl,
            contribution.fee_pnl,
            contribution.accrual_pnl,
            contribution.unrealized_pnl,
        ) == (None, None, None, None)
        assert len(point.attribution) == 1
        attribution = point.attribution[0]
        assert (
            attribution.realized_pnl,
            attribution.fee_pnl,
            attribution.accrual_pnl,
            attribution.unrealized_pnl,
        ) == (None, None, None, None)

    async def test_same_currency_round_trip_remains_complete(self) -> None:
        """One unique EUR quote proves a EUR execution-price realization."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "EUR"),
        ]
        repo = FakeRepo(executions=executions, refs=[_ref(_I1, "BTC-EUR", "EUR")])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            valuation_ccy="EUR",
        )
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (10.0, 0.0, 0.0, 0.0, 10.0)

    async def test_response_time_successor_cannot_relabel_closed_round_trip(self) -> None:
        """A USD successor beginning after PLN fills cannot certify their prices."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "USD"),
        ]
        refs = [
            _ref(
                _I1,
                "BTC-X",
                "USD",
                valid_from=_m(1),
            )
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(2),
            valuation_ccy="USD",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl is None
        assert point.net_pnl is None
        assert _reason_rows(point) == [
            (
                "execution_price_provenance_unproven",
                "untrusted",
                "instrument",
                _I1,
            )
        ]

    async def test_response_time_successor_does_not_relabel_proven_fill_identity(self) -> None:
        """A later display revision cannot replace the ref that covered replay."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "USD"),
        ]
        refs = [
            _ref(_I1, "BTC-USD", "USD", valid_to=_m(1)),
            _ref(
                _I1,
                "XBT-USD",
                "USD",
                exchange="coinbase",
                instrument_exchange="coinbase",
                base="BTC",
                valid_from=_m(1),
            ),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(2),
        )
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.realized_pnl == 10.0
        contribution = point.per_instrument[0]
        assert contribution.native_symbol == "BTC-USD"
        assert contribution.exchange == "kraken"

    async def test_symbol_and_exchange_revision_inside_fill_span_withholds(self) -> None:
        """No single identity can certify fills that straddle a venue re-key."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(
                _I1,
                2,
                2,
                "sell",
                1.0,
                110.0,
                0.0,
                "USD",
            ),
        ]
        refs = [
            _ref(_I1, "BTC-USD", "USD", valid_to=_m(1)),
            _ref(
                _I1,
                "XBT-USD",
                "USD",
                exchange="coinbase",
                valid_from=_m(1),
            ),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
        )
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert all(point.realized_pnl is None for point in result.points)
        assert all(point.net_pnl is None for point in result.points)
        assert all(
            contribution.native_symbol is None and contribution.exchange is None
            for point in result.points
            for contribution in point.per_instrument
        )

    async def test_quote_revision_after_closed_span_withholds_prior_prices(self) -> None:
        """A later quote correction invalidates the earlier denomination claim."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "EUR"),
        ]
        refs = [
            _ref(_I1, "BTC-X", "EUR", valid_to=_m(1)),
            _ref(_I1, "BTC-X", "USD", valid_from=_m(1)),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        contribution = point.per_instrument[0]
        assert contribution.native_symbol == "BTC-X"
        assert contribution.exchange == "kraken"

    async def test_same_projection_revisions_are_merged_before_price_proof(self) -> None:
        """Metadata-only version churn does not blank a covered round trip."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 2, "sell", 1.0, 110.0, 0.0, "USD"),
        ]
        refs = [
            _ref(_I1, "BTC-USD", "USD", valid_to=_m(1)),
            _ref(
                _I1,
                "BTC-USD",
                "USD",
                valid_from=_T0,
                valid_to=_m(2),
            ),
            _ref(_I1, "BTC-USD", "USD", valid_from=_m(2)),
        ]
        repo = FakeRepo(executions=executions, refs=refs)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _m(2),
            _m(2),
            "1m",
            _m(3),
        )
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.realized_pnl == 10.0
        assert point.net_pnl == 10.0
        merged_refs = repo.candle_calls[0][0]
        assert len(merged_refs) == 1
        assert merged_refs[0]["valid_from"] == refs[0]["valid_from"]
        assert merged_refs[0]["valid_to"] == refs[2]["valid_to"]

    async def test_same_projection_gap_remains_untrusted(self) -> None:
        """Equal denomination projections cannot bridge a knowledge gap."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 2, "sell", 1.0, 110.0, 0.0, "USD"),
        ]
        refs = [
            _ref(_I1, "BTC-USD", "USD", valid_to=_m(1)),
            _ref(
                _I1,
                "BTC-USD",
                "USD",
                valid_from=_m(1) + timedelta(seconds=1),
            ),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
        )
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert all(point.realized_pnl is None for point in result.points)
        assert all(
            contribution.native_symbol is None and contribution.exchange is None
            for point in result.points
            for contribution in point.per_instrument
        )

    async def test_execution_venue_must_match_historical_instrument_venue(self) -> None:
        """A unique same-quote ref cannot certify fills from another venue."""
        executions = [
            _exec_row(
                _I1,
                1,
                0,
                "buy",
                1.0,
                100.0,
                0.0,
                "USD",
                exchange="coinbase",
            ),
            _exec_row(
                _I1,
                2,
                0,
                "sell",
                1.0,
                110.0,
                0.0,
                "USD",
                exchange="coinbase",
            ),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(
                executions=executions,
                refs=[_ref(_I1, "BTC-USD", "USD", instrument_exchange="kraken")],
            ),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl is None
        assert point.net_pnl is None
        contribution = point.per_instrument[0]
        assert contribution.native_symbol == "BTC-USD"
        assert contribution.exchange == "kraken"

    async def test_missing_symbol_reference_withholds_round_trip(self) -> None:
        """An absent reference cannot prove the execution-price currency."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "EUR"),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            valuation_ccy="EUR",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        contribution = point.per_instrument[0]
        assert contribution.native_symbol is None
        assert contribution.exchange is None

    async def test_multiple_symbol_references_withhold_round_trip(self) -> None:
        """One matching candidate cannot override a second ambiguous reference."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "EUR"),
        ]
        refs = [
            _ref(_I1, "BTC-EUR", "EUR"),
            _ref(_I1, "BTC-USD", "USD", exchange="other"),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(executions=executions, refs=refs),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            valuation_ccy="EUR",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)

    async def test_untrusted_instrument_preserves_proven_peer_and_withholds_total(self) -> None:
        """One untrusted instrument cannot blank a separately proven contribution."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "EUR"),
            _exec_row(_I2, 3, 1, "buy", 1.0, 200.0, 0.25, "EUR"),
            _exec_row(_I2, 4, 1, "sell", 1.0, 220.0, 0.25, "EUR"),
        ]
        lineage = [
            _lineage_row(executions[0]["order_public_id"], "rest"),
            _lineage_row(executions[1]["order_public_id"], "rest"),
            _lineage_row(
                executions[2]["order_public_id"],
                "strategy",
                signal_public_id="signal-1",
                strategy_name="momentum",
            ),
            _lineage_row(
                executions[3]["order_public_id"],
                "strategy",
                signal_public_id="signal-2",
                strategy_name="momentum",
            ),
        ]
        refs = [
            _ref(_I1, "BTC-EUR", "EUR"),
            _ref(_I2, "ETH-USD", "USD"),
        ]
        result = await build_wallet_pnl_series(
            FakeRepo(
                executions=executions,
                accruals=[_accrual_row(_I2, 1, 3.0, "EUR")],
                refs=refs,
                lineage=lineage,
            ),
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(1),
            valuation_ccy="EUR",
        )
        proven_point, untrusted_point = result.points
        assert proven_point.valuation_status == "complete"
        assert proven_point.realized_pnl == 10.0
        assert proven_point.net_pnl == 10.0
        assert [item.instrument_public_id for item in proven_point.per_instrument] == [_I1]
        assert proven_point.per_instrument[0].realized_pnl == 10.0
        assert len(proven_point.attribution) == 1
        assert proven_point.attribution[0].origin == "manual"
        assert proven_point.attribution[0].realized_pnl == 10.0
        assert untrusted_point.valuation_status == "incomplete"
        assert (
            untrusted_point.realized_pnl,
            untrusted_point.fee_pnl,
            untrusted_point.accrual_pnl,
            untrusted_point.unrealized_pnl,
            untrusted_point.net_pnl,
        ) == (None, None, None, None, None)
        assert [item.instrument_public_id for item in untrusted_point.per_instrument] == [
            _I1,
            _I2,
        ]
        proven_contribution, untrusted_contribution = untrusted_point.per_instrument
        assert (
            proven_contribution.realized_pnl,
            proven_contribution.fee_pnl,
            proven_contribution.accrual_pnl,
            proven_contribution.unrealized_pnl,
        ) == (10.0, 0.0, 0.0, 0.0)
        assert (
            untrusted_contribution.realized_pnl,
            untrusted_contribution.fee_pnl,
            untrusted_contribution.accrual_pnl,
            untrusted_contribution.unrealized_pnl,
        ) == (None, None, None, None)
        assert {(item.origin, item.strategy_name) for item in untrusted_point.attribution} == {
            ("manual", None),
            ("system", "momentum"),
            ("unattributed", None),
        }
        assert all(
            contribution.realized_pnl is None
            and contribution.fee_pnl is None
            and contribution.accrual_pnl is None
            and contribution.unrealized_pnl is None
            for contribution in untrusted_point.attribution
        )


class TestCrossCurrencyPrices:
    """Cover exact-minute conversion of execution prices and historical marks."""

    def test_same_minute_rates_from_two_venues_remain_distinct(self) -> None:
        """The selected venue answers while its same-minute rival is ignored."""
        rows = [
            _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
            _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
        ]
        rates = build_fx_rates(rows)
        pair = currency_pair_key("EUR", "PLN")
        assert rates[("EUR", "PLN", "polygon", _T0)] == 2.0
        assert rates[("EUR", "PLN", "walutomat", _T0)] == 4.0
        assert (
            convert_amount(
                1.0,
                "EUR",
                "PLN",
                _T0,
                rates,
                {pair: ("EUR", "PLN", "walutomat")},
            )
            == 4.0
        )

    def test_conflicting_rows_on_one_full_plane_are_refused(self) -> None:
        """Two closes for one full identity cannot let row order choose money."""
        rows = [
            _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
            _fx_row("EUR", "PLN", 0, 4.1, exchange="walutomat"),
        ]
        rates = build_fx_rates(rows)
        pair = currency_pair_key("EUR", "PLN")
        assert math.isnan(rates[("EUR", "PLN", "walutomat", _T0)])
        assert (
            convert_amount(
                1.0,
                "EUR",
                "PLN",
                _T0,
                rates,
                {pair: ("EUR", "PLN", "walutomat")},
            )
            is None
        )

    async def test_eur_pln_identity_forces_walutomat_despite_polygon_collision(
        self,
    ) -> None:
        """A held EUR-PLN instrument values flat in EUR on its own venue."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                )
            ],
            refs=[_ref(_I1, "EUR-PLN", "PLN", exchange="walutomat")],
            candles=[_candle(_m(-1), 4.0), _candle(_m(0), 5.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 10.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        point = result.points[1]
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl == 0.0
        assert point.net_pnl == 0.0
        assert point.per_instrument[0].realized_pnl == 0.0
        assert point.per_instrument[0].unrealized_pnl == 0.0
        assert [
            (
                source.source_currency,
                source.valuation_currency,
                source.base_currency,
                source.quote_currency,
                source.exchange,
            )
            for source in result.rate_sources
        ] == [("PLN", "EUR", "EUR", "PLN", "walutomat")]
        assert repo.fx_candidate_pair_calls == []
        assert repo.fx_plane_calls == [
            [("EUR", "PLN", "walutomat")],
            [("EUR", "PLN", "walutomat")],
        ]

    async def test_identity_plane_uses_held_orientation_when_reverse_is_also_complete(
        self,
    ) -> None:
        """The held symbol's own series cancels its mark despite a reverse rival."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                )
            ],
            refs=[_ref(_I1, "EUR-PLN", "PLN", exchange="walutomat")],
            candles=[_candle(_m(-1), 4.0), _candle(_m(0), 5.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("PLN", "EUR", 0, 0.24, exchange="walutomat"),
                _fx_row("PLN", "EUR", 1, 0.19, exchange="walutomat"),
            ],
        )
        shadow_context = FxShadowPinContext(calculation_version="5B.2", evaluations=[])
        with activate_fx_shadow_context(shadow_context):
            result = await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _m(1),
                "1m",
                _m(2),
                valuation_ccy="EUR",
            )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert result.points[1].unrealized_pnl == 0.0
        assert result.points[1].net_pnl == 0.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "walutomat")]
        owned = [
            evaluation
            for evaluation in shadow_context.evaluations
            if evaluation.scope_kind == "instrument_owned"
        ]
        assert len(owned) == 1
        assert owned[0].consumer_instrument_public_id == _I1
        assert owned[0].pair == currency_pair_key("EUR", "PLN")
        assert owned[0].candidate_planes == frozenset({("EUR", "PLN", "walutomat")})

    async def test_identity_plane_gap_does_not_switch_to_reverse_orientation(
        self,
    ) -> None:
        """A reverse symbol cannot fill a held symbol's missing mark-rate minute."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                )
            ],
            refs=[_ref(_I1, "EUR-PLN", "PLN", exchange="walutomat")],
            candles=[_candle(_m(-1), 4.0), _candle(_m(0), 5.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("PLN", "EUR", 1, 0.19, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        assert result.points[0].valuation_status == "complete"
        assert result.points[0].unrealized_pnl == 0.0
        point = result.points[1]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl is None
        assert point.net_pnl is None

    async def test_gap_minutes_resolve_by_bounded_carry_from_an_older_mark(self) -> None:
        """A plane with no exact mark is pinned and carried through the real path.

        Given: A held walutomat symbol whose only EUR-PLN mark closed 15 and 16
            minutes before the two required conversion minutes,
        When: The wallet series runs under an active shadow context,
        Then: The evidence read widens past the old exact-minute window, the
            identity plane is pinned on carry coverage alone, and the election
            resolves as carried rather than refused.

        This walks the REAL producer chain — discovery, bounded row load, plane
        resolution, shadow collection — against a repository double that honors
        its query bounds, so the mark can only arrive if the loader genuinely
        asked for the widened window. The 16-minute distance also exceeds the
        original 15-minute bound, so this locks the raised ceiling in place.
        """
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                )
            ],
            refs=[_ref(_I1, "EUR-PLN", "PLN", exchange="walutomat")],
            candles=[_candle(_m(-1), 4.0), _candle(_m(0), 5.0)],
            fx_rows=[_fx_row("EUR", "PLN", -15, 3.9, exchange="walutomat")],
        )
        shadow_context = FxShadowPinContext(calculation_version="5B.2", evaluations=[])
        with activate_fx_shadow_context(shadow_context):
            result = await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _m(1),
                "1m",
                _m(2),
                valuation_ccy="EUR",
            )
        assert min(start for start, _ in repo.fx_range_calls) <= _m(-16)
        owned = [
            evaluation
            for evaluation in shadow_context.evaluations
            if evaluation.scope_kind == "instrument_owned"
        ]
        assert len(owned) == 1
        evaluation = owned[0]
        assert evaluation.selected_plane == ("EUR", "PLN", "walutomat")
        assert fx_shadow_evaluation_completeness(evaluation) == "carried"
        carried_row = evaluation.rows[0]
        assert carried_minutes_for(_m(0), carried_row) == 15
        assert carried_minutes_for(_m(1), carried_row) == 16
        assert all(point.valuation_status == "incomplete" for point in result.points)

    def test_carry_only_election_prefers_the_freshest_mark_over_the_name(self) -> None:
        """Among planes that can only carry, the nearest mark wins, not the alphabet.

        Given: Two venues reaching one gap minute, the alphabetically earlier
            one from eighteen minutes back and the later one from two,
        When: The plane is elected with no exact coverage anywhere,
        Then: The nearer mark's venue wins, and an exact mark still outranks both

        Coverage is computed by the production builder rather than hand-written,
        so this exercises the real distance accounting; only the election is
        called directly, because reaching a two-venue shared pair through the
        whole series would say more about fixture shape than about the rule.
        """
        pair = currency_pair_key("EUR", "PLN")
        minutes = {_m(0)}
        stale = _fx_row("EUR", "PLN", -18, 4.0, exchange="alpha")
        fresh = _fx_row("EUR", "PLN", -2, 4.5, exchange="zeta")
        planes = {("EUR", "PLN", "alpha"), ("EUR", "PLN", "zeta")}

        carried_only = _covered_fx_minutes({pair: minutes}, [stale, fresh])
        assert _preferred_fx_plane(pair, minutes, planes, carried_only, "PLN") == (
            "EUR",
            "PLN",
            "zeta",
        )

        exact = _fx_row("EUR", "PLN", 0, 4.2, exchange="alpha")
        with_exact = _covered_fx_minutes({pair: minutes}, [stale, fresh, exact])
        assert _preferred_fx_plane(pair, minutes, planes, with_exact, "PLN") == (
            "EUR",
            "PLN",
            "alpha",
        )

    async def test_pinned_fill_venue_does_not_switch_to_rival_for_mark(self) -> None:
        """A missing canonical-venue mark rate withholds instead of venue-hopping."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                )
            ],
            refs=[_ref(_I1, "EUR-PLN", "PLN", exchange="walutomat")],
            candles=[_candle(_m(-1), 4.0), _candle(_m(0), 5.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        assert result.points[0].valuation_status == "complete"
        assert result.points[0].unrealized_pnl == 0.0
        point = result.points[1]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, None, None)
        contribution = point.per_instrument[0]
        assert (
            contribution.realized_pnl,
            contribution.fee_pnl,
            contribution.accrual_pnl,
            contribution.unrealized_pnl,
        ) == (0.0, 0.0, 0.0, None)

    async def test_identity_gap_withholds_only_itself_without_cross_plane_borrowing(
        self,
    ) -> None:
        """A peer uses Polygon while the held pair keeps its gapped Walutomat plane."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, -5, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(
                    _I2,
                    2,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
            ],
            refs=[
                _ref(_I1, "XRP-PLN", "PLN"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="walutomat"),
            ],
            candles=[
                _candle(_m(-1), 12.0),
                _candle(_m(0), 15.0),
                _candle(_m(-1), 4.0, instrument=_I2),
                _candle(_m(0), 5.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", -5, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        first_point, gapped_point = result.points
        assert first_point.valuation_status == "complete"
        assert first_point.unrealized_pnl == 1.0
        first_peer, first_identity = first_point.per_instrument
        assert first_peer.instrument_public_id == _I1
        assert first_peer.unrealized_pnl == 1.0
        assert first_identity.instrument_public_id == _I2
        assert first_identity.unrealized_pnl == 0.0
        assert gapped_point.valuation_status == "incomplete"
        assert gapped_point.unrealized_pnl is None
        assert gapped_point.net_pnl is None
        peer, identity = gapped_point.per_instrument
        assert peer.instrument_public_id == _I1
        assert peer.unrealized_pnl == 2.5
        assert identity.instrument_public_id == _I2
        assert identity.realized_pnl == 0.0
        assert identity.unrealized_pnl is None
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [
            ("EUR", "PLN", "polygon"),
            ("EUR", "PLN", "walutomat"),
        ]
        assert repo.fx_candidate_pair_calls == [
            [("EUR", "PLN"), ("PLN", "EUR")],
            [("EUR", "PLN"), ("PLN", "EUR")],
        ]

    @pytest.mark.parametrize("pointwise_exact_fx", [False, True])
    async def test_zero_coverage_identity_does_not_displace_peer_plane(
        self, pointwise_exact_fx: bool
    ) -> None:
        """An empty canonical plane withholds its claimant but not a covered peer."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, -5, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(
                    _I2,
                    2,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
            ],
            refs=[
                _ref(_I1, "XRP-PLN", "PLN"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="walutomat"),
            ],
            candles=[
                _candle(_m(-1), 12.0),
                _candle(_m(-1), 4.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", -5, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
            ],
        )
        shadow = FxShadowPinContext(calculation_version=PNL_SAMPLE_CALC_VERSION, evaluations=[])
        with activate_fx_shadow_context(shadow):
            result = await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "1m",
                _m(1),
                valuation_ccy="EUR",
                options=PnlSeriesReplayOptions(pointwise_exact_fx=pointwise_exact_fx),
            )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        peer, identity = point.per_instrument
        assert peer.instrument_public_id == _I1
        assert peer.unrealized_pnl == 1.0
        assert identity.instrument_public_id == _I2
        assert identity.unrealized_pnl is None
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]
        if pointwise_exact_fx:
            (owned,) = [
                evaluation
                for evaluation in shadow.evaluations
                if evaluation.scope_kind == "instrument_owned"
            ]
            assert owned.consumer_instrument_public_id == _I2
            assert owned.selected_plane == ("EUR", "PLN", "walutomat")
            assert not owned.rows
            assert fx_shadow_evaluation_completeness(owned) == "refused"

    async def test_complete_identity_and_peer_publish_mixed_plane_total(self) -> None:
        """Individually proven Walutomat and Polygon legs form one honest total."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, -5, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(
                    _I2,
                    2,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
            ],
            refs=[
                _ref(_I1, "XRP-PLN", "PLN"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="walutomat"),
            ],
            candles=[
                _candle(_m(-1), 12.0),
                _candle(_m(0), 15.0),
                _candle(_m(-1), 4.0, instrument=_I2),
                _candle(_m(0), 5.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", -5, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert [point.unrealized_pnl for point in result.points] == [1.0, 2.5]
        assert [point.net_pnl for point in result.points] == [1.0, 2.5]
        assert [
            [contribution.unrealized_pnl for contribution in point.per_instrument]
            for point in result.points
        ] == [[1.0, 0.0], [2.5, 0.0]]
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [
            ("EUR", "PLN", "polygon"),
            ("EUR", "PLN", "walutomat"),
        ]

    async def test_identity_only_minutes_do_not_outvote_peer_plane(self) -> None:
        """Shared-plane coverage ranks only minutes required by general consumers."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, -5, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(_I1, 2, -5, "sell", 1.0, 12.0, 0.0, ""),
                _exec_row(
                    _I2,
                    3,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
            ],
            refs=[
                _ref(_I1, "XRP-PLN", "PLN"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="walutomat"),
            ],
            candles=[
                _candle(_m(-1), 20.0),
                _candle(_m(0), 21.0),
                _candle(_m(1), 22.0),
                _candle(_m(2), 23.0),
                _candle(_m(-1), 4.0, instrument=_I2),
                _candle(_m(0), 5.0, instrument=_I2),
                _candle(_m(1), 6.0, instrument=_I2),
                _candle(_m(2), 7.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", -5, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 6.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 3, 7.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(3),
            "1m",
            _m(4),
            valuation_ccy="EUR",
        )
        assert [point.valuation_status for point in result.points] == [
            "complete",
            "complete",
            "complete",
            "complete",
        ]
        assert [point.realized_pnl for point in result.points] == [1.0, 1.0, 1.0, 1.0]
        assert [point.unrealized_pnl for point in result.points] == [0.0, 0.0, 0.0, 0.0]
        assert [point.net_pnl for point in result.points] == [1.0, 1.0, 1.0, 1.0]
        assert [
            [
                (
                    contribution.instrument_public_id,
                    contribution.realized_pnl,
                    contribution.unrealized_pnl,
                )
                for contribution in point.per_instrument
            ]
            for point in result.points
        ] == [
            [(_I1, 1.0, 0.0), (_I2, 0.0, 0.0)],
            [(_I1, 1.0, 0.0), (_I2, 0.0, 0.0)],
            [(_I1, 1.0, 0.0), (_I2, 0.0, 0.0)],
            [(_I1, 1.0, 0.0), (_I2, 0.0, 0.0)],
        ]
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [
            ("EUR", "PLN", "polygon"),
            ("EUR", "PLN", "walutomat"),
        ]

    async def test_regression_shadow_marks_do_not_steer_shared_fx_plane(self) -> None:
        """Marks inside a scope-order regression shadow cannot outvote a valid peer."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I2, 1, 0, "buy", 1.0, 20.0, 0.0, ""),
                _exec_row(_I2, 2, 10, "buy", 1.0, 30.0, 0.0, ""),
                _exec_row(_I2, 3, 1, "sell", 2.0, 25.0, 0.0, ""),
                _exec_row(_I1, 4, 11, "buy", 1.0, 10.0, 0.0, ""),
            ],
            refs=[
                _ref(_I1, "XRP-EUR", "EUR"),
                _ref(_I2, "BTC-EUR", "EUR"),
            ],
            candles=[
                _candle(_m(10), 10.0),
                _candle(_m(11), 12.0),
                _candle(_m(0), 20.0, instrument=_I2),
                _candle(_m(1), 20.0, instrument=_I2),
                _candle(_m(2), 20.0, instrument=_I2),
                _candle(_m(3), 20.0, instrument=_I2),
                _candle(_m(4), 20.0, instrument=_I2),
                _candle(_m(5), 20.0, instrument=_I2),
                _candle(_m(6), 20.0, instrument=_I2),
                _candle(_m(7), 20.0, instrument=_I2),
                _candle(_m(8), 20.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 10, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 11, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 12, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 2, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 3, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 4, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 5, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 6, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 7, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 8, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 9, 4.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(12),
            "1m",
            _m(13),
            valuation_ccy="PLN",
        )
        peer_point = result.points[12]
        assert peer_point.valuation_status == "complete"
        assert peer_point.realized_pnl == 0.0
        assert peer_point.unrealized_pnl == 4.0
        assert peer_point.net_pnl == 4.0
        peer_contribution = next(
            contribution
            for contribution in peer_point.per_instrument
            if contribution.instrument_public_id == _I1
        )
        assert peer_contribution.realized_pnl == 0.0
        assert peer_contribution.unrealized_pnl == 4.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]

    async def test_untrusted_instrument_regression_shadow_does_not_steer_peer_plane(
        self,
    ) -> None:
        """A global shadow remains binding when its instrument identity is untrusted."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I2, 1, 0, "buy", 1.0, 20.0, 0.0, ""),
                _exec_row(_I2, 2, 10, "buy", 1.0, 30.0, 0.0, ""),
                _exec_row(_I2, 3, 1, "sell", 2.0, 25.0, 0.0, ""),
                _exec_row(_I1, 4, 0, "buy", 1.0, 10.0, 0.0, ""),
            ],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(minute - 1), 10.0 if minute == 0 else 12.0) for minute in range(12)
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 10, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 11, 2.0, exchange="polygon"),
                *[
                    _fx_row("EUR", "PLN", minute, 4.0, exchange="walutomat")
                    for minute in range(1, 10)
                ],
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(11),
            "1m",
            _m(12),
            valuation_ccy="PLN",
        )
        peer_unrealized = [
            next(
                contribution.unrealized_pnl
                for contribution in result.points[index].per_instrument
                if contribution.instrument_public_id == _I1
            )
            for index in (0, 10, 11)
        ]
        assert peer_unrealized == [0.0, 4.0, 4.0]
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]

    async def test_future_predecessor_regression_shadow_does_not_steer_peer_plane(
        self,
    ) -> None:
        """Scope order retains a future predecessor that shadows the current chart."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I2, 1, 0, "buy", 1.0, 20.0, 0.0, ""),
                _exec_row(_I2, 2, 20, "buy", 1.0, 30.0, 0.0, ""),
                _exec_row(_I2, 3, 1, "sell", 2.0, 25.0, 0.0, ""),
                _exec_row(_I1, 4, 0, "buy", 1.0, 10.0, 0.0, ""),
            ],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(minute - 1), 10.0 if minute == 0 else 12.0) for minute in range(12)
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                *[
                    _fx_row("EUR", "PLN", minute, 4.0, exchange="walutomat")
                    for minute in range(1, 12)
                ],
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(11),
            "1m",
            _m(21),
            valuation_ccy="PLN",
        )
        peer_contribution = next(
            contribution
            for contribution in result.points[0].per_instrument
            if contribution.instrument_public_id == _I1
        )
        assert peer_contribution.realized_pnl == 0.0
        assert peer_contribution.unrealized_pnl == 0.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]

    @pytest.mark.parametrize(
        "bad_size",
        [
            pytest.param(-1.0, id="negative"),
            pytest.param(math.nan, id="nan"),
            pytest.param(math.inf, id="infinite"),
        ],
    )
    async def test_invalid_size_instrument_does_not_steer_shared_fx_plane(
        self,
        bad_size: float,
    ) -> None:
        """An already-invalid consumer cannot outvote a covered valid peer."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(_I1, 2, 1, "sell", 1.0, 12.0, 0.0, ""),
                _exec_row(_I2, 3, 2, "buy", bad_size, 20.0, 0.0, ""),
                _exec_row(_I2, 4, 3, "buy", 1.0, 21.0, 0.0, ""),
                _exec_row(_I2, 5, 4, "buy", 1.0, 22.0, 0.0, ""),
                _exec_row(_I2, 6, 5, "buy", 1.0, 23.0, 0.0, ""),
            ],
            refs=[
                _ref(_I1, "XRP-EUR", "EUR"),
                _ref(_I2, "BTC-EUR", "EUR"),
            ],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 12.0),
                _candle(_m(1), 20.0, instrument=_I2),
                _candle(_m(2), 21.0, instrument=_I2),
                _candle(_m(3), 22.0, instrument=_I2),
                _candle(_m(4), 23.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 2, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 3, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 4, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 5, 4.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(5),
            "1m",
            _m(6),
            valuation_ccy="PLN",
        )
        valid_point = result.points[1]
        assert valid_point.valuation_status == "complete"
        assert valid_point.realized_pnl == 4.0
        assert valid_point.unrealized_pnl == 0.0
        assert valid_point.net_pnl == 4.0
        assert [
            (
                contribution.instrument_public_id,
                contribution.realized_pnl,
                contribution.unrealized_pnl,
            )
            for contribution in valid_point.per_instrument
        ] == [(_I1, 4.0, 0.0)]
        invalid_point = result.points[2]
        invalid_contribution = next(
            contribution
            for contribution in invalid_point.per_instrument
            if contribution.instrument_public_id == _I2
        )
        assert (
            invalid_contribution.realized_pnl,
            invalid_contribution.fee_pnl,
            invalid_contribution.accrual_pnl,
            invalid_contribution.unrealized_pnl,
        ) == (None, None, None, None)
        final_invalid_contribution = next(
            contribution
            for contribution in result.points[-1].per_instrument
            if contribution.instrument_public_id == _I2
        )
        assert (
            final_invalid_contribution.realized_pnl,
            final_invalid_contribution.fee_pnl,
            final_invalid_contribution.accrual_pnl,
            final_invalid_contribution.unrealized_pnl,
        ) == (None, None, None, None)
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]

    @pytest.mark.parametrize(
        "invalid_price",
        [
            pytest.param(0.0, id="zero"),
            pytest.param(-1.0, id="negative"),
            pytest.param(math.nan, id="nan"),
            pytest.param(math.inf, id="infinite"),
        ],
    )
    async def test_invalid_price_instrument_does_not_steer_shared_fx_plane(
        self,
        invalid_price: float,
    ) -> None:
        """A known-invalid raw price cannot make later marks outvote a valid peer."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(_I1, 2, 1, "sell", 1.0, 12.0, 0.0, ""),
                _exec_row(_I2, 3, 2, "buy", 1.0, invalid_price, 0.0, ""),
                _exec_row(_I2, 4, 3, "buy", 1.0, 21.0, 0.0, ""),
                _exec_row(_I2, 5, 4, "buy", 1.0, 22.0, 0.0, ""),
                _exec_row(_I2, 6, 5, "buy", 1.0, 23.0, 0.0, ""),
            ],
            refs=[
                _ref(_I1, "XRP-EUR", "EUR"),
                _ref(_I2, "BTC-EUR", "EUR"),
            ],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 12.0),
                _candle(_m(1), 20.0, instrument=_I2),
                _candle(_m(2), 21.0, instrument=_I2),
                _candle(_m(3), 22.0, instrument=_I2),
                _candle(_m(4), 23.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 2, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 3, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 4, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 5, 4.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(5),
            "1m",
            _m(6),
            valuation_ccy="PLN",
        )
        valid_point = result.points[1]
        assert valid_point.valuation_status == "complete"
        assert valid_point.realized_pnl == 4.0
        assert valid_point.unrealized_pnl == 0.0
        assert valid_point.net_pnl == 4.0
        assert [
            (
                contribution.instrument_public_id,
                contribution.realized_pnl,
                contribution.unrealized_pnl,
            )
            for contribution in valid_point.per_instrument
        ] == [(_I1, 4.0, 0.0)]
        invalid_point = result.points[2]
        invalid_contribution = next(
            contribution
            for contribution in invalid_point.per_instrument
            if contribution.instrument_public_id == _I2
        )
        assert invalid_contribution.unrealized_pnl is None
        final_invalid_contribution = next(
            contribution
            for contribution in result.points[-1].per_instrument
            if contribution.instrument_public_id == _I2
        )
        assert final_invalid_contribution.realized_pnl == 0.0
        assert final_invalid_contribution.unrealized_pnl is None
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "polygon")]

    async def test_neither_venue_complete_pins_best_coverage_and_withholds_gap(
        self,
    ) -> None:
        """A higher-coverage venue stays pinned when a rival alone has one mark."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 12.0),
                _candle(_m(1), 13.0),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 6.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        assert result.points[0].valuation_status == "complete"
        assert result.points[1].valuation_status == "complete"
        point = result.points[2]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl is None
        assert point.net_pnl is None

    async def test_pinned_orientation_gap_does_not_switch_to_reverse_series(self) -> None:
        """A reverse-oriented candle cannot fill the selected series' later gap."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 10.0),
                _candle(_m(1), 10.0),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 4.0, exchange="walutomat"),
                _fx_row("PLN", "EUR", 2, 0.27, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        assert [point.valuation_status for point in result.points] == [
            "complete",
            "complete",
            "incomplete",
        ]
        assert result.points[0].unrealized_pnl == 0.0
        assert result.points[1].unrealized_pnl == 0.0
        assert result.points[2].unrealized_pnl is None
        assert result.points[2].net_pnl is None
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "walutomat")]

    async def test_complete_nonidentity_pln_tie_prefers_walutomat(self) -> None:
        """Complete PLN planes use Walutomat despite a lexical Polygon rival."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(1), 12.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 2, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 4.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        assert result.points[2].valuation_status == "complete"
        assert result.points[2].unrealized_pnl == 8.0
        assert result.points[2].net_pnl == 8.0

    async def test_complete_orientation_tie_pins_requested_direction_once(self) -> None:
        """Equal orientations elect source-to-valuation once for the whole request."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 12.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("PLN", "EUR", 0, 0.24, exchange="walutomat"),
                _fx_row("PLN", "EUR", 1, 0.19, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        assert result.points[1].valuation_status == "complete"
        assert result.points[1].unrealized_pnl == 20.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "walutomat")]

    async def test_pre_first_fill_mark_gap_does_not_demote_walutomat(self) -> None:
        """An unused pre-position mark cannot steer the request-wide FX plane."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 1, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 10.0),
                _candle(_m(1), 12.0),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 2, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 4.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        before_fill, fill_point, marked_point = result.points
        assert before_fill.valuation_status == "complete"
        assert before_fill.per_instrument == ()
        assert (
            before_fill.realized_pnl,
            before_fill.fee_pnl,
            before_fill.accrual_pnl,
            before_fill.unrealized_pnl,
            before_fill.net_pnl,
        ) == (0.0, 0.0, 0.0, 0.0, 0.0)
        assert fill_point.unrealized_pnl == 0.0
        assert marked_point.valuation_status == "complete"
        assert marked_point.unrealized_pnl == 8.0
        assert marked_point.net_pnl == 8.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("EUR", "PLN", "walutomat")]

    async def test_marks_before_a_future_first_fill_need_no_fx_plane(self) -> None:
        """An instrument absent throughout the window cannot create FX requirements."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 2, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 11.0)],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert all(point.per_instrument == () and point.net_pnl == 0.0 for point in result.points)
        assert result.rate_sources == ()
        assert repo.fx_candidate_pair_calls == []
        assert repo.fx_plane_calls == []

    async def test_complete_rival_beats_gapped_walutomat_for_the_whole_span(
        self,
    ) -> None:
        """A complete Polygon plane prices both fill and mark when Walutomat gaps."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 12.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 3.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert result.points[0].unrealized_pnl == 0.0
        assert result.points[1].unrealized_pnl == 16.0
        assert result.points[1].net_pnl == 16.0
        assert [source.exchange for source in result.rate_sources] == ["polygon"]

    @pytest.mark.parametrize("pointwise_exact_fx", [False, True])
    async def test_conflicting_full_key_does_not_count_as_coverage(
        self, pointwise_exact_fx: bool
    ) -> None:
        """A duplicate conflict cannot outrank a genuinely complete venue."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 12.0)],
            fx_rows=[
                _fx_row("EUR", "USD", 0, 1.0, exchange="alpha"),
                _fx_row("EUR", "USD", 0, 1.1, exchange="alpha"),
                _fx_row("EUR", "USD", 1, 1.0, exchange="alpha"),
                _fx_row("EUR", "USD", 0, 2.0, exchange="zeta"),
                _fx_row("EUR", "USD", 1, 2.0, exchange="zeta"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="USD",
            options=PnlSeriesReplayOptions(pointwise_exact_fx=pointwise_exact_fx),
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        expected = -8.0 if pointwise_exact_fx else 4.0
        assert result.points[1].unrealized_pnl == expected
        assert result.points[1].net_pnl == expected
        assert {source.exchange for source in result.rate_sources} == (
            {"alpha", "zeta"} if pointwise_exact_fx else {"zeta"}
        )

    async def test_two_held_canonical_venues_each_use_their_own_plane(self) -> None:
        """Divergent venue series independently certify both held instruments."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
                _exec_row(
                    _I2,
                    2,
                    0,
                    "buy",
                    1.0,
                    2.0,
                    0.0,
                    "",
                    exchange="polygon",
                ),
            ],
            refs=[
                _ref(_I1, "EUR-PLN", "PLN", exchange="walutomat"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="polygon"),
            ],
            candles=[
                _candle(_m(-1), 4.0),
                _candle(_m(0), 5.0),
                _candle(_m(-1), 2.0, instrument=_I2),
                _candle(_m(0), 3.0, instrument=_I2),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 0, 2.0, exchange="polygon"),
                _fx_row("EUR", "PLN", 1, 3.0, exchange="polygon"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="EUR",
        )
        assert [
            (
                point.valuation_status,
                point.realized_pnl,
                point.unrealized_pnl,
                point.net_pnl,
            )
            for point in result.points
        ] == [
            ("complete", 0.0, 0.0, 0.0),
            ("complete", 0.0, 0.0, 0.0),
        ]
        assert [
            [
                (contribution.instrument_public_id, contribution.unrealized_pnl)
                for contribution in point.per_instrument
            ]
            for point in result.points
        ] == [
            [(_I1, 0.0), (_I2, 0.0)],
            [(_I1, 0.0), (_I2, 0.0)],
        ]
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [
            ("EUR", "PLN", "polygon"),
            ("EUR", "PLN", "walutomat"),
        ]
        assert repo.fx_candidate_pair_calls == []

    @pytest.mark.parametrize(
        "valuation_ccy,fx_rows,expected_sources",
        [
            pytest.param(
                "PLN",
                [_fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat")],
                [("EUR", "PLN", "EUR", "PLN", "walutomat")],
                id="pln",
            ),
            pytest.param(
                "EUR",
                [_fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat")],
                [("PLN", "EUR", "EUR", "PLN", "walutomat")],
                id="eur",
            ),
            pytest.param(
                "USD",
                [
                    _fx_row("EUR", "USD", 0, 1.2),
                    _fx_row("USD", "PLN", 0, 4.0, exchange="walutomat"),
                ],
                [
                    ("EUR", "USD", "EUR", "USD", "kraken"),
                    ("PLN", "USD", "USD", "PLN", "walutomat"),
                ],
                id="usd",
            ),
        ],
    )
    async def test_real_wallet_quote_shapes_complete_with_exact_pair_evidence(
        self,
        valuation_ccy: str,
        fx_rows: list[PnlFxRateRow],
        expected_sources: list[tuple[str, str, str, str, str]],
    ) -> None:
        """XRP-EUR and EUR-PLN coexist when each foreign quote has its own pair."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, ""),
                _exec_row(
                    _I2,
                    2,
                    0,
                    "buy",
                    1.0,
                    4.0,
                    0.0,
                    "",
                    exchange="walutomat",
                ),
            ],
            refs=[
                _ref(_I1, "XRP-EUR", "EUR"),
                _ref(_I2, "EUR-PLN", "PLN", exchange="walutomat"),
            ],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(-1), 4.0, instrument=_I2),
            ],
            fx_rows=fx_rows,
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
            valuation_ccy=valuation_ccy,
        )
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.net_pnl == 0.0
        assert [item.instrument_public_id for item in point.per_instrument] == [_I1, _I2]
        assert all(item.unrealized_pnl == 0.0 for item in point.per_instrument)
        assert [
            (
                source.source_currency,
                source.valuation_currency,
                source.base_currency,
                source.quote_currency,
                source.exchange,
            )
            for source in result.rate_sources
        ] == expected_sources

    async def test_different_buy_mark_and_sell_rates_keep_pool_in_one_currency(self) -> None:
        """Buy basis, later mark, and sell all use their own PLN conversion rate."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 2.0, 10.0, 0.0, "PLN"),
            _exec_row(_I1, 2, 2, "sell", 2.0, 11.0, 0.0, "PLN"),
        ]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 12.0),
                _candle(_m(1), 11.0),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 6.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            valuation_ccy="PLN",
        )
        buy_point, mark_point, sell_point = result.points
        assert buy_point.valuation_status == "complete"
        assert buy_point.unrealized_pnl == 0.0
        assert mark_point.valuation_status == "complete"
        assert mark_point.unrealized_pnl == 40.0
        assert mark_point.net_pnl == 40.0
        assert sell_point.valuation_status == "complete"
        assert sell_point.realized_pnl == 52.0
        assert sell_point.unrealized_pnl == 0.0
        assert sell_point.net_pnl == 52.0

    async def test_inverse_pair_converts_execution_and_mark(self) -> None:
        """A PLN-EUR candle proves both EUR execution and mark values by inverse."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "PLN")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 12.0)],
            fx_rows=[
                _fx_row("PLN", "EUR", 0, 0.25, exchange="walutomat"),
                _fx_row("PLN", "EUR", 1, 0.2, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        assert [point.valuation_status for point in result.points] == ["complete", "complete"]
        assert result.points[0].unrealized_pnl == 0.0
        assert result.points[1].unrealized_pnl == 20.0
        assert [
            (source.base_currency, source.quote_currency, source.exchange)
            for source in result.rate_sources
        ] == [("PLN", "EUR", "walutomat")]

    async def test_missing_exact_mark_rate_is_mark_incomplete_without_carry_forward(
        self,
    ) -> None:
        """The prior minute's EUR-PLN close cannot price the next minute's mark."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "PLN")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[
                _candle(_m(-1), 10.0),
                _candle(_m(0), 12.0),
                _candle(_m(1), 13.0),
            ],
            fx_rows=[
                _fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 2, 6.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        assert result.points[0].valuation_status == "complete"
        point = result.points[1]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, None, None)
        contribution = point.per_instrument[0]
        assert (
            contribution.realized_pnl,
            contribution.fee_pnl,
            contribution.accrual_pnl,
            contribution.unrealized_pnl,
        ) == (0.0, 0.0, 0.0, None)
        assert _reason_rows(point) == [
            ("fx_conversion_unproven", "mark_incomplete", "instrument", _I1)
        ]
        recovered = result.points[2]
        assert recovered.valuation_status == "complete"
        assert recovered.unrealized_pnl == 38.0
        assert recovered.net_pnl == 38.0

    async def test_missing_opening_fill_rate_keeps_mark_independent_cumulatives(self) -> None:
        """An unconvertible opening price leaves basis unknown without tainting flows."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "PLN")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(0), 12.0)],
            fx_rows=[_fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat")],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _m(1),
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, None, None)
        assert _reason_rows(point) == [
            ("fx_conversion_unproven", "mark_incomplete", "instrument", _I1)
        ]

    async def test_missing_same_side_add_rate_keeps_mark_independent_cumulatives(self) -> None:
        """An unconvertible add poisons basis but does not invent a realization."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, -1, "buy", 1.0, 10.0, 0.0, "PLN"),
                _exec_row(_I1, 2, 0, "buy", 1.0, 11.0, 0.0, "PLN"),
            ],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(0), 12.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", -1, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 1, 5.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _m(1),
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, None, None)

    @pytest.mark.parametrize(
        "closing_size",
        [
            pytest.param(0.5, id="reduction"),
            pytest.param(1.0, id="close"),
            pytest.param(2.0, id="flip"),
        ],
    )
    async def test_missing_reducing_fill_rate_latches_instrument_untrusted(
        self,
        closing_size: float,
    ) -> None:
        """A close component without its exact FX rate makes realization unknowable."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "PLN"),
                _exec_row(_I1, 2, 1, "sell", closing_size, 11.0, 0.0, "PLN"),
            ],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(0), 12.0)],
            fx_rows=[_fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat")],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        assert result.points[0].valuation_status == "complete"
        point = result.points[1]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        contribution = point.per_instrument[0]
        assert (
            contribution.realized_pnl,
            contribution.fee_pnl,
            contribution.accrual_pnl,
            contribution.unrealized_pnl,
        ) == (None, None, None, None)
        assert _reason_rows(point) == [("fx_conversion_unproven", "untrusted", "instrument", _I1)]

    async def test_shared_foreign_quote_loads_one_pair_set_per_rate_plane(self) -> None:
        """Two EUR instruments request pair evidence by currency, not instrument."""
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 10.0, 0.0, "PLN"),
                _exec_row(_I2, 2, 0, "buy", 1.0, 20.0, 0.0, "PLN"),
            ],
            refs=[_ref(_I1, "XRP-EUR", "EUR"), _ref(_I2, "BTC-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0), _candle(_m(-1), 20.0, instrument=_I2)],
            fx_rows=[_fx_row("EUR", "PLN", 0, 4.0, exchange="walutomat")],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
            valuation_ccy="PLN",
        )
        assert result.points[0].valuation_status == "complete"
        assert repo.fx_candidate_pair_calls == [
            [("EUR", "PLN"), ("PLN", "EUR")],
            [("EUR", "PLN"), ("PLN", "EUR")],
        ]
        assert repo.fx_pair_calls == [
            [("EUR", "PLN")],
            [("EUR", "PLN")],
        ]

    async def test_pre_window_fill_and_marks_use_separate_fx_ranges(self) -> None:
        """An old basis rate does not widen the current mark-rate candle read.

        Both reads carry the fixed ``_FX_CARRY_WINDOW`` look-back for bounded
        carry-forward, but they stay separate: the ten-hour-old fill widens its
        own event read only, never the chart-window mark read.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, -600, "buy", 1.0, 10.0, 0.0, "PLN")],
            refs=[_ref(_I1, "XRP-EUR", "EUR")],
            candles=[_candle(_m(-1), 10.0)],
            fx_rows=[
                _fx_row("EUR", "PLN", -600, 4.0, exchange="walutomat"),
                _fx_row("EUR", "PLN", 0, 5.0, exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
            valuation_ccy="PLN",
        )
        assert result.points[0].valuation_status == "complete"
        assert result.points[0].unrealized_pnl == 10.0
        assert repo.fx_range_calls == [
            (_m(-21), _T0),
            (_m(-621), _m(-600)),
        ]


class TestBuildWalletPnlTimeline:
    """Cover independent marker sourcing, outcomes, ordering, and capping."""

    async def test_preactivation_window_still_emits_proven_fill_markers(self) -> None:
        """Activation withholds P&L but does not erase earlier decision evidence."""
        anchor = _empty_anchor(
            _W1,
            "live",
            "USD",
            point_time=_m(2),
            watermarks={"kraken": 1},
        )
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            anchor=anchor,
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(3),
        )
        assert result.series.points[0].valuation_status == "incomplete"
        assert (
            "before_activation",
            "untrusted",
            "global",
            None,
        ) in _reason_rows(result.series.points[0])
        assert [
            marker.execution_public_id
            for marker in result.markers
            if isinstance(marker, PnlFillMarker)
        ] == [f"execution-{_I1}-1"]
        assert repo.execution_calls == [(_W1, "live", _m(3))]

    async def test_historical_no_anchor_keeps_independent_marker_overlay(self) -> None:
        """An empty historical series may still carry exactly proven decisions."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            has_anchor=False,
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )
        assert result.series.points == ()
        assert [
            marker.execution_public_id
            for marker in result.markers
            if isinstance(marker, PnlFillMarker)
        ] == [f"execution-{_I1}-1"]
        assert repo.execution_calls == [(_W1, "live", _m(1))]
        assert repo.anchor_record_calls == []

    async def test_marker_overlay_refuses_an_unprovable_exact_prefix(self) -> None:
        """Pre-activation and no-anchor timelines never silently omit fill markers."""
        repo = FakeRepo(
            has_anchor=False,
            execution_prefix_error=RuntimeError("forced marker-prefix failure"),
        )
        as_of = _m(1)
        historical_policy = PnlSeriesReadPolicy(allow_anchor_creation=False)
        with pytest.raises(RuntimeError, match="marker-prefix"):
            await build_wallet_pnl_timeline(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "1m",
                as_of,
                policy=historical_policy,
            )
        assert repo.execution_calls == [(_W1, "live", _m(1))]

    async def test_null_signal_price_needs_no_denomination_span(self) -> None:
        """A source signal with no price remains a marker without price proof."""
        repo = FakeRepo(signals=[_signal_row("signal-null-price", _T0, False, price=None)])
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
        )
        assert len(result.markers) == 1
        marker = result.markers[0]
        assert isinstance(marker, PnlSignalMarker)
        assert marker.price is None

    async def test_emits_all_marker_kinds_and_preserves_no_fill_decisions(self) -> None:
        """Rejected and never-executed decisions survive without fill lineage."""
        executions = [
            _exec_row(_I1, 1, -1, "buy", 1.0, 99.0, 0.0, "USD"),
            _exec_row(_I1, 2, 1, "buy", 1.0, 100.0, 0.0, "USD"),
        ]
        signals = [
            _signal_row("signal-no-fill", _m(0), False),
            _signal_row("signal-executed", _m(2), True),
        ]
        ai_decisions = [
            _ai_decision_row(
                "ai-reject",
                _m(0),
                "reject",
                "resolved_rejected",
                False,
            ),
            _ai_decision_row(
                "ai-status-reject",
                _m(0) + timedelta(seconds=1),
                7,
                "resolved_rejected",
                True,
                rationale=9,
            ),
            _ai_decision_row(
                "ai-executed",
                _m(1),
                "approve",
                "resolved_approved",
                True,
            ),
            _ai_decision_row(
                "ai-no-fill",
                _m(1) + timedelta(seconds=1),
                "approve",
                "resolved_approved",
                False,
                rationale=None,
            ),
        ]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [
            _candle(_m(-1), 100.0),
            _candle(_m(0), 101.0),
            _candle(_m(1), 102.0),
        ]
        repo = FakeRepo(
            executions=executions,
            signals=signals,
            ai_decisions=ai_decisions,
            refs=refs,
            candles=candles,
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
        )
        assert result.marker_limit == PNL_TIMELINE_MARKER_LIMIT
        assert result.markers_truncated is False
        assert len(result.series.points) == 3
        assert repo.execution_calls == [(_W1, "live", _m(3))]
        assert repo.signal_calls == [
            (_W1, "live", _T0, _m(2), _m(3), PNL_TIMELINE_MARKER_LIMIT + 1)
        ]
        assert repo.ai_decision_calls == [
            (_W1, "live", _T0, _m(2), _m(3), PNL_TIMELINE_MARKER_LIMIT + 1)
        ]
        assert [marker.marker_time for marker in result.markers] == sorted(
            marker.marker_time for marker in result.markers
        )
        fills = [marker for marker in result.markers if isinstance(marker, PnlFillMarker)]
        assert len(fills) == 1
        assert fills[0].execution_public_id == f"execution-{_I1}-2"
        assert fills[0].order_public_id == f"order-{_I1}-2"
        assert fills[0].status == "filled"
        assert fills[0].outcome == "executed"
        assert fills[0].price == 100.0
        signal_markers = {
            marker.signal_public_id: marker
            for marker in result.markers
            if isinstance(marker, PnlSignalMarker)
        }
        assert signal_markers["signal-no-fill"].outcome == "no_fill"
        assert signal_markers["signal-no-fill"].status == "no_fill"
        assert signal_markers["signal-executed"].outcome == "executed"
        assert signal_markers["signal-executed"].status == "executed"
        assert signal_markers["signal-executed"].price == 101.0
        ai_markers = {
            marker.event_public_id: marker
            for marker in result.markers
            if isinstance(marker, PnlAiDecisionMarker)
        }
        assert ai_markers["ai-reject"].outcome == "rejected"
        assert ai_markers["ai-status-reject"].outcome == "rejected"
        assert ai_markers["ai-status-reject"].decision is None
        assert ai_markers["ai-status-reject"].rationale is None
        assert ai_markers["ai-executed"].outcome == "executed"
        assert ai_markers["ai-no-fill"].outcome == "no_fill"
        assert ai_markers["ai-no-fill"].rationale is None

    @pytest.mark.parametrize("bad_price", [0.0, -1.25, float("nan")])
    async def test_invalid_opening_price_is_mark_incomplete_until_later_close(
        self, bad_price: float
    ) -> None:
        """Unknown opening basis keeps cumulatives until realization is attempted."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, bad_price, 0.25, "USD"),
            _exec_row(_I1, 2, 1, "sell", 1.0, 110.0, 0.5, "USD"),
        ]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 110.0)],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
        )
        opening_point, closing_point = result.series.points
        assert opening_point.valuation_status == "incomplete"
        assert (
            opening_point.realized_pnl,
            opening_point.fee_pnl,
            opening_point.accrual_pnl,
            opening_point.unrealized_pnl,
            opening_point.net_pnl,
        ) == (0.0, -0.25, 0.0, None, None)
        assert closing_point.valuation_status == "incomplete"
        assert (
            closing_point.realized_pnl,
            closing_point.fee_pnl,
            closing_point.accrual_pnl,
            closing_point.unrealized_pnl,
            closing_point.net_pnl,
        ) == (None, None, None, None, None)
        fills = [marker for marker in result.markers if isinstance(marker, PnlFillMarker)]
        assert [marker.price for marker in fills] == [None, 110.0]

    @pytest.mark.parametrize("bad_price", [0.0, -1.25, float("nan")])
    async def test_invalid_add_price_is_mark_incomplete_not_untrusted(
        self, bad_price: float
    ) -> None:
        """An invalid same-side add poisons basis without inventing realization."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 1, "buy", 1.0, bad_price, 0.25, "USD"),
        ]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 110.0)],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
        )
        opening_point, add_point = result.series.points
        assert opening_point.valuation_status == "complete"
        assert add_point.valuation_status == "incomplete"
        assert (
            add_point.realized_pnl,
            add_point.fee_pnl,
            add_point.accrual_pnl,
            add_point.unrealized_pnl,
            add_point.net_pnl,
        ) == (0.0, -0.25, 0.0, None, None)
        fills = [marker for marker in result.markers if isinstance(marker, PnlFillMarker)]
        assert [marker.price for marker in fills] == [100.0, None]

    @pytest.mark.parametrize("bad_price", [0.0, -1.25, float("nan")])
    @pytest.mark.parametrize(
        "closing_size",
        [
            pytest.param(0.5, id="reduction"),
            pytest.param(1.0, id="close"),
            pytest.param(2.0, id="flip"),
        ],
    )
    async def test_invalid_reduction_close_or_flip_price_is_untrusted(
        self,
        bad_price: float,
        closing_size: float,
    ) -> None:
        """Any invalid-price closing quantity makes cumulatives unprovable."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 1, "sell", closing_size, bad_price, 0.25, "USD"),
        ]
        repo = FakeRepo(
            executions=executions,
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 110.0)],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(2),
        )
        opening_point, closing_point = result.series.points
        assert opening_point.valuation_status == "complete"
        assert closing_point.valuation_status == "incomplete"
        assert (
            closing_point.realized_pnl,
            closing_point.fee_pnl,
            closing_point.accrual_pnl,
            closing_point.unrealized_pnl,
            closing_point.net_pnl,
        ) == (None, None, None, None, None)
        fills = [marker for marker in result.markers if isinstance(marker, PnlFillMarker)]
        assert [marker.price for marker in fills] == [100.0, None]

    async def test_foreign_fill_and_signal_only_prices_are_withheld(self) -> None:
        """Raw marker prices cannot escape without direct denomination proof."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR")]
        signals = [_signal_row("signal-foreign", _m(0), False, _I2, 250.0)]
        repo = FakeRepo(
            executions=executions,
            signals=signals,
            refs=[
                _ref(_I1, "BTC-USD", "USD"),
                _ref(_I2, "ETH-PLN", "PLN", exchange="walutomat"),
            ],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
            valuation_ccy="EUR",
        )
        fill = next(marker for marker in result.markers if isinstance(marker, PnlFillMarker))
        signal = next(marker for marker in result.markers if isinstance(marker, PnlSignalMarker))
        assert fill.price is None
        assert signal.price is None
        assert repo.symbol_ref_calls == [[_I1], [_I1, _I2]]

    async def test_signal_only_same_currency_price_remains_visible(self) -> None:
        """A signal-only instrument gets an independent direct-currency proof."""
        repo = FakeRepo(
            signals=[_signal_row("signal-usd", _T0, False, _I2, 250.0)],
            refs=[_ref(_I2, "ETH-USD", "USD")],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        signal = next(marker for marker in result.markers if isinstance(marker, PnlSignalMarker))
        assert signal.price == 250.0
        assert repo.symbol_ref_calls == [[_I2]]

    @pytest.mark.parametrize("bad_price", [0.0, -1.25])
    async def test_signal_price_needs_value_proof_not_only_currency_proof(
        self, bad_price: float
    ) -> None:
        """A proven currency does not make a non-positive signal price publishable.

        Signal prices are captured from the same candle-close plane the mark
        filter rejects, so currency proof alone would republish exactly the
        corruption that filter exists to withhold. The fill marker already
        applies both halves of the gate; a signal marker on the same overlay
        must not disagree with it about whether zero is a real price.
        """
        repo = FakeRepo(
            signals=[_signal_row("signal-bad", _T0, False, _I2, bad_price)],
            refs=[_ref(_I2, "ETH-USD", "USD")],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        signal = next(marker for marker in result.markers if isinstance(marker, PnlSignalMarker))
        assert signal.price is None

    async def test_future_quote_revision_withholds_historical_window(self) -> None:
        """A known future quote correction invalidates historical fill prices."""
        executions = [
            _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "sell", 1.0, 110.0, 0.0, "USD"),
            _exec_row(_I1, 3, 3, "buy", 1.0, 120.0, 0.0, "USD"),
        ]
        repo = FakeRepo(
            executions=executions,
            refs=[
                _ref(_I1, "BTC-USD", "USD", valid_to=_m(2)),
                _ref(_I1, "XBT-EUR", "EUR", valid_from=_m(2)),
            ],
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(4),
        )
        point = result.series.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        fills = [marker for marker in result.markers if isinstance(marker, PnlFillMarker)]
        assert len(fills) == 2
        assert [marker.price for marker in fills] == [None, None]

    async def test_exact_cap_is_complete_and_over_cap_keeps_latest(self) -> None:
        """The exact cap is complete; one extra drops the oldest with disclosure."""
        exact_rows = [
            _signal_row(f"signal-{index:04d}", _T0, False)
            for index in reversed(range(PNL_TIMELINE_MARKER_LIMIT))
        ]
        exact = await build_wallet_pnl_timeline(
            FakeRepo(signals=exact_rows),
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        assert len(exact.markers) == PNL_TIMELINE_MARKER_LIMIT
        assert exact.markers_truncated is False
        over_rows = [
            _signal_row(f"signal-{index:04d}", _T0, False)
            for index in reversed(range(PNL_TIMELINE_MARKER_LIMIT + 1))
        ]
        over_repo = FakeRepo(signals=over_rows)
        over = await build_wallet_pnl_timeline(
            over_repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        assert len(over.markers) == PNL_TIMELINE_MARKER_LIMIT
        assert over.markers_truncated is True
        first = over.markers[0]
        last = over.markers[-1]
        assert isinstance(first, PnlSignalMarker)
        assert isinstance(last, PnlSignalMarker)
        assert first.signal_public_id == "signal-0001"
        assert last.signal_public_id == f"signal-{PNL_TIMELINE_MARKER_LIMIT:04d}"
        assert over_repo.signal_calls[0][-1] == PNL_TIMELINE_MARKER_LIMIT + 1
        assert over_repo.ai_decision_calls[0][-1] == PNL_TIMELINE_MARKER_LIMIT + 1


def test_provenance_constants_are_stable() -> None:
    """Pin the public reconstruction provenance and work-budget constants.

    Given: The P&L timeline service's public constants,
    When: Their values are inspected,
    Then: The documented source, version, and total-work limit remain stable.
    """
    assert PNL_TIMELINE_MARK_SOURCE == "finalized_1m_candle_close"
    assert PNL_TIMELINE_CALC_VERSION == "5A.21"
    assert PNL_ANCHOR_CALC_VERSION == "5A.13"
    assert PNL_TIMELINE_MAX_WORK_UNITS == 131_040
    assert PNL_TIMELINE_MARKER_LIMIT == 2_000


class TestForeignFeeConversion:
    """Cover the live-UAT blocker: a foreign fee must convert, not poison."""

    def _repo(self, fx_rows: list[PnlFxRateRow]) -> FakeRepo:
        """Build a USD-quoted scope whose single fill charges a EUR fee."""
        return FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.04, "EUR")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 100.0)],
            fx_rows=fx_rows,
        )

    async def test_foreign_fee_converts_and_keeps_the_series_complete(self) -> None:
        """A EUR fee priced by a EUR-USD candle no longer withholds the series.

        This is the exact production case found in live UAT: a 0.04 EUR fee on a
        USD-valued series withheld 1432 of 1441 points because the flow was
        unconvertible. With the pair available the fee becomes real money and the
        point is complete again.
        """
        repo = self._repo([_fx_row("EUR", "USD", 0, 1.25)])
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.fee_pnl == pytest.approx(-0.05)
        assert point.realized_pnl == 0.0
        assert repo.fx_candidate_pair_calls == [[("EUR", "USD"), ("USD", "EUR")]]
        assert repo.fx_pair_calls == [[("EUR", "USD")]]

    async def test_inverse_pair_also_converts(self) -> None:
        """Only a USD-EUR listing still prices the fee, by reciprocal."""
        repo = self._repo([_fx_row("USD", "EUR", 0, 0.8)])
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        assert result.points[0].fee_pnl == pytest.approx(-0.05)
        assert repo.fx_candidate_pair_calls == [[("EUR", "USD"), ("USD", "EUR")]]
        assert repo.fx_pair_calls == [[("USD", "EUR")]]

    async def test_unresolvable_pair_still_withholds(self) -> None:
        """With no pair at all the fee stays unknown and the point is withheld.

        The conversion must not silently substitute a zero or a stale rate — an
        unpriceable cost is still unknown, and saying so is the whole point.
        """
        repo = self._repo([])
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        assert result.points[0].valuation_status == "incomplete"
        assert result.points[0].fee_pnl is None

    async def test_conflicting_rate_denomination_withholds_nonzero_fee(
        self,
        conflicting_fx_repository: SQLAlchemyRepository,
    ) -> None:
        """A quote conflict known after authoring turns a proven fee unknown."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.04, "GBP")],
            refs=[_ref(_I1, "BTC-PLN", "PLN")],
            candles=[_candle(_m(-1), 100.0)],
            fx_repository=conflicting_fx_repository,
        )
        before = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(0),
            valuation_ccy="PLN",
        )
        before_point = before.points[0]
        assert before_point.valuation_status == "complete"
        assert (
            before_point.realized_pnl,
            before_point.fee_pnl,
            before_point.accrual_pnl,
            before_point.unrealized_pnl,
            before_point.net_pnl,
        ) == (0.0, -0.2, 0.0, 0.0, -0.2)
        assert [
            (
                source.base_currency,
                source.quote_currency,
                source.exchange,
            )
            for source in before.rate_sources
        ] == [("GBP", "PLN", "walutomat")]
        after = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(2),
            valuation_ccy="PLN",
        )
        after_point = after.points[0]
        assert after_point.valuation_status == "incomplete"
        assert (
            after_point.realized_pnl,
            after_point.fee_pnl,
            after_point.accrual_pnl,
            after_point.unrealized_pnl,
            after_point.net_pnl,
        ) == (None, None, None, None, None)
        assert _reason_rows(after_point) == [
            ("fx_conversion_unproven", "untrusted", "instrument", _I1)
        ]
        assert after.rate_sources == ()

    @pytest.mark.parametrize("pointwise_exact_fx", [False, True])
    async def test_rate_from_another_minute_is_not_borrowed(self, pointwise_exact_fx: bool) -> None:
        """Keep a foreign fee unknown without a close for its own minute.

        Given a EUR fee and a rate only for a later minute.
        When the P&L series uses either range or pointwise exact FX.
        Then the fee remains unpriced and the series publishes no rate source.
        """
        repo = self._repo([_fx_row("EUR", "USD", 3, 1.25)])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(0),
            "1m",
            _T0,
            options=PnlSeriesReplayOptions(pointwise_exact_fx=pointwise_exact_fx),
        )
        assert result.points[0].valuation_status == "incomplete"
        assert result.points[0].fee_pnl is None
        assert result.rate_sources == ()


class TestFxRangeCoversPreWindowFlows:
    """Cover the production defect: a foreign fee that predates the window."""

    async def test_pointwise_fx_uses_the_consumer_minute_after_a_split(self) -> None:
        """Widening a replay window cannot reprice an earlier fee, accrual or mark."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 1.0, "EUR")],
            accruals=[_accrual_row(_I1, 1, 2.0, "EUR")],
            refs=[_ref(_I1, "BTC-EUR", "EUR")],
            candles=[_candle(_m(0), 110.0), _candle(_m(1), 120.0)],
            fx_rows=[
                _fx_row("EUR", "USD", 0, 1.25, exchange="coinbase"),
                _fx_row("EUR", "USD", 1, 1.25, exchange="coinbase"),
                _fx_row("EUR", "USD", 0, 1.5),
                _fx_row("EUR", "USD", 1, 1.5),
                _fx_row("EUR", "USD", 2, 1.5),
            ],
        )
        options = PnlSeriesReplayOptions(pointwise_exact_fx=True)
        policy = PnlSeriesReadPolicy(allow_anchor_creation=False)
        shadow = FxShadowPinContext(calculation_version=PNL_SAMPLE_CALC_VERSION, evaluations=[])
        with activate_fx_shadow_context(shadow):
            wide = await build_wallet_pnl_series(
                repo, _W1, "live", _m(1), _m(2), "1m", _m(3), policy=policy, options=options
            )
        first = await build_wallet_pnl_series(
            repo, _W1, "live", _m(1), _m(1), "1m", _m(3), policy=policy, options=options
        )
        second = await build_wallet_pnl_series(
            repo, _W1, "live", _m(2), _m(2), "1m", _m(3), policy=policy, options=options
        )
        public = await build_wallet_pnl_series(
            repo, _W1, "live", _m(1), _m(2), "1m", _m(3), policy=policy
        )

        assert wide.points == first.points + second.points
        assert [point.fee_pnl for point in wide.points] == [-1.25, -1.25]
        assert [point.accrual_pnl for point in wide.points] == [-2.5, -2.5]
        assert [point.unrealized_pnl for point in wide.points] == [12.5, 55.0]
        assert public.points[0].fee_pnl == -1.5
        assert {
            evaluation.required_minutes: (evaluation.selected_plane, evaluation.event_minutes)
            for evaluation in shadow.evaluations
        } == {
            frozenset({_m(0)}): (("EUR", "USD", "coinbase"), frozenset({_m(0)})),
            frozenset({_m(1)}): (("EUR", "USD", "coinbase"), frozenset({_m(1)})),
            frozenset({_m(2)}): (("EUR", "USD", "kraken"), frozenset()),
        }
        assert all(
            {row["open_at"] + timedelta(minutes=1) for row in evaluation.rows}
            == evaluation.required_minutes
            for evaluation in shadow.evaluations
        )

    async def test_fee_before_the_window_still_converts(self) -> None:
        """A fill older than `from_time` is replayed, so its fee needs ITS rate.

        Found on prod: the wallet's only foreign-currency fill happened before the
        requested 24h window. The fill is still replayed — it seeds the pool the
        window opens with — but rates were loaded for the WINDOW only, so its fee
        stayed unconvertible and withheld all 1441 points. The rate range must
        follow the flows, not the window.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, -600, "buy", 1.0, 100.0, 0.04, "EUR")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 100.0)],
            fx_rows=[_fx_row("EUR", "USD", -600, 1.25)],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.fee_pnl == pytest.approx(-0.05)
        requested_start, requested_end = repo.fx_range_calls[0]
        assert requested_start <= _m(-600)
        assert requested_end >= _m(-600)

    async def test_no_foreign_flow_skips_the_rate_read_entirely(self) -> None:
        """An all-native scope never touches the FX candle read."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 100.0)],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        assert result.points[0].valuation_status == "complete"
        assert repo.fx_pair_calls == []

    async def test_zero_foreign_fee_needs_no_rate(self) -> None:
        """A zero fee in another currency is invariant and asks for no rate."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "EUR")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 100.0)],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        assert result.points[0].valuation_status == "complete"
        assert repo.fx_pair_calls == []

    async def test_nonzero_fee_with_unknown_denomination_is_withheld(self) -> None:
        """A nonzero fee with an EMPTY asset cannot be priced, so it withholds.

        Production writes an empty `fee_asset` for fee-free fills; a NONZERO
        amount carrying no denomination is a different thing entirely — there is
        no currency to convert from, so no pair can be requested and the value
        must stay unknown rather than be guessed at par.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.04, "")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 100.0)],
        )
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(0), "1m", _T0)
        assert result.points[0].valuation_status == "incomplete"
        assert result.points[0].fee_pnl is None
        assert repo.fx_pair_calls == []


class TestDurableActivationAnchor:
    """Cover exact-prefix anchor creation, parsing, and runtime boundaries."""

    @pytest.mark.parametrize("endpoint", ["series", "timeline"])
    @pytest.mark.parametrize(
        "policy",
        [
            pytest.param(
                PnlSeriesReadPolicy(current_truth_horizon=True), id="current-trade-reader"
            ),
            pytest.param(PnlSeriesReadPolicy(allow_anchor_creation=False), id="historical-reader"),
            pytest.param(
                PnlSeriesReadPolicy(allow_anchor_creation=False, current_truth_horizon=True),
                id="current-auditor",
            ),
        ],
    )
    async def test_existing_anchor_uses_one_certified_request_cut(
        self,
        endpoint: Literal["series", "timeline"],
        policy: PnlSeriesReadPolicy,
    ) -> None:
        """Preserve nullable horizon intent while avoiding an unused activation proof."""
        repo = FakeRepo()
        as_of = _T0 + timedelta(seconds=30)
        repo._captured_present = as_of
        reader = build_wallet_pnl_series if endpoint == "series" else build_wallet_pnl_timeline

        await reader(repo, _W1, "live", _T0, _T0, "1m", as_of, policy=policy)

        assert repo.execution_prefix_intents == [None if policy.current_truth_horizon else as_of]
        assert repo.execution_calls == [(_W1, "live", as_of)]
        assert repo.execution_bundle_calls == []
        assert len(repo.execution_prefixes) == 1
        assert repo.fill_gap_prefixes == [repo.execution_prefixes[0]]
        assert repo.fill_gap_prefixes[0] is repo.execution_prefixes[0]
        assert len(repo.anchor_calls) == 1
        assert repo.anchor_record_calls == []

    @pytest.mark.parametrize("endpoint", ["series", "timeline"])
    async def test_existing_anchor_single_cut_refuses_damaged_fill_identity(
        self,
        endpoint: Literal["series", "timeline"],
    ) -> None:
        """A request-only proof still rejects aggregate-equal, identity-mismatched evidence."""
        execution = _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")
        repo = FakeRepo(executions=[execution])
        repo.require_exact_fill_witnesses(
            [
                _TestFillWitness(
                    observed_at=_T0,
                    exec_id="different-original-fill",
                    shard_key=execution["shard_key"],
                    size=execution["size"],
                )
            ]
        )
        reader = build_wallet_pnl_series if endpoint == "series" else build_wallet_pnl_timeline

        with pytest.raises(RuntimeError, match="exact fill identity mismatch"):
            await reader(repo, _W1, "live", _T0, _T0, "1m", _T0)

        assert repo.execution_prefix_intents == [_T0]
        assert repo.execution_bundle_calls == []
        assert repo.fill_gap_calls == []
        assert repo.anchor_record_calls == []

    @pytest.mark.parametrize("endpoint", ["series", "timeline"])
    async def test_current_truth_activation_retains_two_independent_cuts(
        self,
        endpoint: Literal["series", "timeline"],
    ) -> None:
        """New anchors retain actual request and minute activation proof with nullable intent."""
        repo = FakeRepo(has_anchor=False)
        as_of = _T0 + timedelta(seconds=30)
        repo._captured_present = as_of
        reader = build_wallet_pnl_series if endpoint == "series" else build_wallet_pnl_timeline

        await reader(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            as_of,
            policy=PnlSeriesReadPolicy(current_truth_horizon=True),
        )

        assert repo.execution_prefix_intents == []
        assert repo.execution_bundle_calls == [(_W1, "live", as_of, _T0)]
        assert len(repo.execution_prefix_bundles) == 1
        bundle = repo.execution_prefix_bundles[0]
        assert repo.fill_gap_prefixes[0] is bundle["activation"]
        assert repo.fill_gap_prefixes[1] is bundle["request"]
        assert repo.anchor_write_evidence[0]["requested_as_of"] is None
        assert repo.anchor_write_evidence[0]["requested_activation_as_of"] is None
        assert repo.anchor_write_evidence[0]["execution_prefix_bundle"] is bundle

    @pytest.mark.parametrize(
        ("endpoint", "has_anchor"),
        [
            pytest.param("series", False, id="series-lazy-activation"),
            pytest.param("series", True, id="series-existing-anchor"),
            pytest.param("timeline", False, id="timeline-lazy-activation"),
            pytest.param("timeline", True, id="timeline-existing-anchor"),
        ],
    )
    async def test_request_reuses_one_sealed_execution_prefix(
        self,
        endpoint: Literal["series", "timeline"],
        has_anchor: bool,
    ) -> None:
        """Series and markers share one request proof, retaining activation only when needed."""
        repo = FakeRepo(has_anchor=has_anchor)
        as_of = _T0 + timedelta(seconds=30)

        if endpoint == "series":
            await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "1m",
                as_of,
            )
        else:
            await build_wallet_pnl_timeline(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "1m",
                as_of,
            )

        assert repo.execution_calls == [(_W1, "live", as_of)]
        assert len(repo.execution_prefixes) == 1
        if has_anchor:
            assert repo.execution_bundle_calls == []
            assert repo.execution_prefix_bundles == []
            assert repo.fill_gap_calls == [(_W1, "live", as_of)]
            assert len(repo.fill_gap_prefixes) == 1
            assert repo.fill_gap_prefixes[0] is repo.execution_prefixes[0]
        else:
            assert repo.execution_bundle_calls == [(_W1, "live", as_of, _T0)]
            assert len(repo.execution_prefix_bundles) == 1
            bundle = repo.execution_prefix_bundles[0]
            assert repo.fill_gap_calls == [
                (_W1, "live", _T0),
                (_W1, "live", as_of),
            ]
            assert len(repo.fill_gap_prefixes) == 2
            assert repo.fill_gap_prefixes[0] is bundle["activation"]
            assert repo.fill_gap_prefixes[1] is bundle["request"]
        assert len(repo.anchor_calls) == 1
        assert len(repo.anchor_record_calls) == (0 if has_anchor else 1)

    async def test_subminute_lazy_activation_reuses_full_prefix_after_t0_cut(
        self,
    ) -> None:
        """A current-minute fill stays out of t0 but remains in suffix replay."""
        execution = _exec_row(
            _I1,
            1,
            0,
            "buy",
            1.0,
            100.0,
            0.0,
            "USD",
        )
        execution["timestamp"] = _T0 + timedelta(seconds=15)
        as_of = _T0 + timedelta(seconds=30)
        repo = FakeRepo(
            executions=[execution],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_T0, 110.0)],
            has_anchor=False,
        )
        repo.require_exact_fill_witnesses(
            [
                _TestFillWitness(
                    observed_at=execution["timestamp"],
                    exec_id=cast(str, execution["exec_id"]),
                    shard_key=execution["shard_key"],
                    size=execution["size"],
                )
            ]
        )

        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            as_of,
        )

        assert repo.execution_calls == [(_W1, "live", as_of)]
        assert repo.execution_bundle_calls == [(_W1, "live", as_of, _T0)]
        assert len(repo.execution_prefix_bundles) == 1
        assert len(repo.execution_prefixes) == 1
        assert json.loads(repo.anchor_record_calls[0]["watermarks_json"]) == {}
        assert repo.lineage_calls == [([f"order-{_I1}-1"], as_of)]
        assert repo.fill_gap_calls == [
            (_W1, "live", _T0),
            (_W1, "live", as_of),
        ]
        bundle = repo.execution_prefix_bundles[0]
        assert repo.fill_gap_prefixes[0] is bundle["activation"]
        assert repo.fill_gap_prefixes[0]["executions"] == []
        assert repo.fill_gap_prefixes[1] is bundle["request"]
        assert result.points[-1].unrealized_pnl == 10.0
        assert result.points[-1].net_pnl == 10.0

    async def test_activation_bundle_refuses_same_aggregate_orphan_fill(
        self,
    ) -> None:
        """An id-mismatched pre-t0 fill cannot stand in for the proper later fill."""
        execution = _exec_row(
            _I1,
            1,
            0,
            "buy",
            1.0,
            100.0,
            0.0,
            "USD",
        )
        as_of = _T0 + timedelta(seconds=30)
        repo = FakeRepo(
            executions=[execution],
            has_anchor=False,
        )
        repo.require_exact_fill_witnesses(
            [
                _TestFillWitness(
                    observed_at=_T0 + timedelta(seconds=15),
                    exec_id=cast(str, execution["exec_id"]),
                    shard_key=execution["shard_key"],
                    size=execution["size"],
                ),
                _TestFillWitness(
                    observed_at=_T0 - timedelta(seconds=1),
                    exec_id="orphan-exec-2",
                    shard_key=execution["shard_key"],
                    size=execution["size"],
                ),
            ]
        )

        to_time = _m(1)
        with pytest.raises(PnlAnchorEvidenceError, match="cannot be proven"):
            await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                to_time,
                "1m",
                as_of,
            )

        assert repo.execution_calls == [(_W1, "live", as_of)]
        assert repo.execution_bundle_calls == [(_W1, "live", as_of, _T0)]
        assert repo.execution_prefix_bundles == []
        assert repo.fill_gap_calls == []
        assert repo.anchor_record_calls == []

    @pytest.mark.parametrize(
        ("request_watermarks", "activation_watermarks", "message"),
        [
            pytest.param(
                {},
                {"kraken": 1},
                "regressed",
                id="activation-exchange-missing-from-request",
            ),
            pytest.param(
                {"kraken": 1},
                {"kraken": 2},
                "regressed",
                id="request-sequence-below-activation",
            ),
            pytest.param(
                {"Kraken": 1},
                {},
                "not canonical",
                id="request-exchange-not-canonical",
            ),
        ],
    )
    async def test_bundle_watermark_regression_refuses_anchor_before_write(
        self,
        monkeypatch: pytest.MonkeyPatch,
        request_watermarks: dict[str, int],
        activation_watermarks: dict[str, int],
        message: str,
    ) -> None:
        """Invalid request-to-activation watermark relations cannot persist."""
        repo = FakeRepo(has_anchor=False)
        bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(
                watermarks=request_watermarks,
                executions=[],
                annulments=[],
            ),
            activation=PnlTimelineExecutionPrefix(
                watermarks=activation_watermarks,
                executions=[],
                annulments=[],
            ),
            request_as_of=_T0,
            activation_as_of=_T0,
        )

        async def load_bundle(
            wallet_public_id: str,
            mode: str,
            request_as_of: datetime | None,
            activation_as_of: datetime,
        ) -> PnlTimelineExecutionPrefixBundle:
            """Return one deliberately invalid independently captured bundle."""
            del wallet_public_id, mode, request_as_of, activation_as_of
            return bundle

        monkeypatch.setattr(repo, "get_pnl_timeline_execution_prefix_bundle", load_bundle)

        activation_time = _m(1)
        knowledge_horizon = _m(2)
        with pytest.raises(PnlAnchorEvidenceError, match=message):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_time,
                knowledge_horizon,
            )

        assert repo.anchor_record_calls == []

    async def test_request_only_exchange_after_activation_is_legal(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A new exchange in the later request cut does not regress activation."""
        repo = FakeRepo(has_anchor=False)
        bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(
                watermarks={"zonda": 1},
                executions=[],
                annulments=[],
            ),
            activation=PnlTimelineExecutionPrefix(
                watermarks={},
                executions=[],
                annulments=[],
            ),
            request_as_of=_T0,
            activation_as_of=_T0,
        )

        async def load_bundle(
            wallet_public_id: str,
            mode: str,
            request_as_of: datetime | None,
            activation_as_of: datetime,
        ) -> PnlTimelineExecutionPrefixBundle:
            """Return a monotonic bundle with one request-only exchange."""
            del wallet_public_id, mode, request_as_of, activation_as_of
            return bundle

        monkeypatch.setattr(repo, "get_pnl_timeline_execution_prefix_bundle", load_bundle)

        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(2),
        )

        assert len(repo.anchor_record_calls) == 1
        assert row["watermarks_json"] == "{}"

    async def test_atomic_writer_mismatch_is_mapped_to_anchor_evidence_error(
        self,
    ) -> None:
        """A fence-time prefix change cannot escape as a repository detail."""
        repo = FakeRepo(has_anchor=False)
        repo.atomic_anchor_error = PnlTimelineAnchorEvidenceMismatchError("prefix changed")

        activation_time = _m(1)
        knowledge_horizon = _m(2)
        with pytest.raises(
            PnlAnchorEvidenceError,
            match="changed before anchor persistence",
        ):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_time,
                knowledge_horizon,
            )

        assert repo.anchor_record_calls == []
        assert len(repo.anchor_write_evidence) == 1
        evidence = repo.anchor_write_evidence[0]
        assert evidence["wallet_public_id"] == _W1
        assert evidence["mode"] == "live"
        assert evidence["requested_as_of"] == _m(2)
        assert evidence["requested_activation_as_of"] == _m(1)
        assert evidence["execution_prefix_bundle"] is repo.execution_prefix_bundles[0]

    async def test_wallet_uuid_aliases_create_and_reuse_one_anchor(self) -> None:
        """Service calls canonicalize UUID spelling before every anchor boundary."""
        repo = FakeRepo(has_anchor=False)

        created = await ensure_wallet_pnl_anchor(
            repo,
            _W1.upper(),
            "live",
            "USD",
            _m(1),
            _m(2),
        )
        repeated = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(3),
        )

        assert created["wallet_public_id"] == _W1
        assert repeated == created
        assert len(repo.anchor_record_calls) == 1
        assert all(call[0] == _W1 for call in repo.anchor_calls)

    async def test_creates_canonical_rebased_anchor_and_reuses_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Pin the exact writer's canonical row bytes to master at 3fe18490.

        Given: A non-flat position, an exact opening mark, and fixed provenance.
        When: The writer mints the anchor and a later call asks for the same scope.
        Then: The canonical bytes match master and the later call reuses the anchor.
        """
        monkeypatch.setattr(pnl_timeline_service, "uuid7", lambda: UUID(_ANCHOR_SESSION))
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    2.0,
                    100.0,
                    0.0,
                    "USD",
                    shard_key="shard-a",
                )
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
            has_anchor=False,
        )
        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "usd",
            _m(1),
            _m(2),
        )
        parsed = _parse_anchor(row)
        assert row["calc_version"] == "5A.13"
        assert checkpoint_anchor_identity(row)[1] == (
            "034e9b87cf9a7dfbb5afc1a2094b2a3c29625701b223e959f176dc405fba4960"
        )
        assert row["unrealized_pnl"] == 20.0
        assert row["watermarks_json"] == '{"kraken":1}'
        assert len(parsed.opening.pools) == 1
        pool = parsed.opening.pools[0]
        assert pool.shard_key == "shard-a"
        assert pool.position_qty == 2.0
        assert pool.entry_price == 110.0
        opening_payload = json.loads(row["opening_basket_json"] or "")
        assert opening_payload["native_basket"] == {_I1: 2.0}
        assert opening_payload["pools"][0]["historical_entry_price"] == 100.0
        assert opening_payload["pools"][0]["t0_mark"] == 110.0
        assert opening_payload["pools"][0]["opening_unrealized_value"] == 20.0
        again = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(3),
        )
        assert again == row
        assert len(repo.anchor_record_calls) == 1

    async def test_opposing_shards_keep_raw_value_but_public_t0_is_zero(self) -> None:
        """Net-zero aggregate inventory cannot hide two non-flat opening shards."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    100.0,
                    0.0,
                    "USD",
                    shard_key="long-shard",
                ),
                {
                    **_exec_row(
                        _I1,
                        2,
                        0,
                        "sell",
                        1.0,
                        120.0,
                        0.0,
                        "USD",
                        shard_key="short-shard",
                    ),
                    "spot_financing": "margin",
                },
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
            has_anchor=False,
        )
        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(2),
        )
        assert row["unrealized_pnl"] == 20.0
        payload = json.loads(row["opening_basket_json"] or "")
        assert payload["native_basket"] == {_I1: 0.0}
        assert len(payload["pools"]) == 2
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _m(1),
            _m(1),
            "1m",
            _m(2),
        )
        point = result.points[0]
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (0.0, 0.0, 0.0, 0.0, 0.0)

    async def test_fully_flat_prefix_needs_no_t0_mark(self) -> None:
        """Historical round trips freeze watermarks without a phantom mark need."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    100.0,
                    0.0,
                    "USD",
                    shard_key="flat-shard",
                ),
                _exec_row(
                    _I1,
                    2,
                    1,
                    "sell",
                    1.0,
                    105.0,
                    0.0,
                    "USD",
                    shard_key="flat-shard",
                ),
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            has_anchor=False,
        )
        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(2),
            _m(2),
        )
        assert row["unrealized_pnl"] == 0.0
        assert json.loads(row["opening_basket_json"] or "")["pools"] == []
        assert repo.candle_calls == []

    @pytest.mark.parametrize(
        ("refs", "candles"),
        [
            pytest.param([], [], id="missing-reference"),
            pytest.param([_ref(_I1, "BTC-USD", "USD")], [], id="missing-mark"),
            pytest.param(
                [_ref(_I1, "BTC-EUR", "EUR")],
                [_candle(_m(0), 110.0)],
                id="missing-fx",
            ),
        ],
    )
    async def test_refuses_unproven_opening_evidence(
        self,
        refs: list[InstrumentSymbolRefRow],
        candles: list[PnlTimelineCandleRow],
    ) -> None:
        """Missing price identity, t0 mark, or exact FX refuses persistence."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    100.0,
                    0.0,
                    "USD",
                    shard_key="shard-a",
                )
            ],
            refs=refs,
            candles=candles,
            has_anchor=False,
        )
        activation_time = _m(1)
        knowledge_horizon = _m(2)
        with pytest.raises(PnlAnchorEvidenceError):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_time,
                knowledge_horizon,
            )
        assert repo.anchor_record_calls == []

    async def test_race_loser_uses_the_canonical_different_minute_winner(self) -> None:
        """The scope UUID, not candidate t0, arbitrates concurrent first reads."""
        winner = _empty_anchor(_W1, "live", "USD", point_time=_m(0))
        repo = FakeRepo(
            has_anchor=False,
            record_winner=winner,
        )
        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(2),
        )
        assert row == winner
        assert repo.anchor_record_calls[0]["point_time"] == _m(1)
        assert repo.execution_bundle_calls == [(_W1, "live", _m(2), _m(1))]
        assert len(repo.execution_prefix_bundles) == 1
        assert repo.fill_gap_prefixes[0] is repo.execution_prefix_bundles[0]["activation"]

    async def test_historical_missing_anchor_returns_empty_without_creation(self) -> None:
        """An explicit historical horizon never mutates durable activation state."""
        repo = FakeRepo(has_anchor=False)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )
        assert result.points == ()
        assert repo.anchor_record_calls == []
        assert repo.execution_calls == []
        assert repo.execution_bundle_calls == []
        assert repo.execution_prefix_bundles == []
        assert repo.execution_prefixes == []
        assert repo.fill_gap_calls == []

    async def test_historical_horizon_before_anchor_timestamp_cannot_see_or_create_it(
        self,
    ) -> None:
        """Knowledge-time visibility excludes a later-created durable anchor."""
        anchor = _empty_anchor(_W1, "live", "USD", point_time=_m(0))
        anchor["timestamp"] = _m(2)
        repo = FakeRepo(anchor=anchor)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(1),
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )
        assert result.points == ()
        assert repo.anchor_record_calls == []
        assert repo.execution_calls == []

    async def test_current_empty_scope_creates_a_zero_anchor(self) -> None:
        """An exact empty prefix is a valid activation cut and public zero."""
        repo = FakeRepo(has_anchor=False)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
        )
        assert len(repo.anchor_record_calls) == 1
        assert result.points[0].valuation_status == "complete"
        assert result.points[0].net_pnl == 0.0

    async def test_first_current_request_wholly_before_lazy_t0_is_withheld(
        self,
    ) -> None:
        """Lazy activation cannot turn an older requested window into a 500."""
        repo = FakeRepo(has_anchor=False)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(1),
            "1m",
            _m(3),
        )
        assert len(repo.anchor_record_calls) == 1
        assert repo.anchor_record_calls[0]["point_time"] == _m(3)
        assert len(result.points) == 2
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert all(point.net_pnl is None for point in result.points)
        assert all(
            ("before_activation", "untrusted", "global", None) in _reason_rows(point)
            for point in result.points
        )

    async def test_late_pre_activation_suffix_globally_withholds(self) -> None:
        """A post-watermark row timestamped at t0 is retained but never trusted."""
        anchor = _empty_anchor(_W1, "live", "USD", point_time=_T0)
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    100.0,
                    0.0,
                    "USD",
                )
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0)],
            anchor=anchor,
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(1),
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.net_pnl is None
        assert (
            "late_pre_activation_execution",
            "untrusted",
            "global",
            None,
        ) in _reason_rows(point)

    async def test_prefix_regression_below_anchor_is_refused(self) -> None:
        """A missing frozen exchange range cannot be interpreted as a flat suffix."""
        anchor = _empty_anchor(
            _W1,
            "live",
            "USD",
            point_time=_m(-1),
            watermarks={"kraken": 2},
        )
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            anchor=anchor,
        )
        as_of = _m(1)
        with pytest.raises(PnlAnchorEvidenceError, match="regressed"):
            await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "1m",
                as_of,
            )

    async def test_suffix_after_window_does_not_expand_accounting_evidence(
        self,
    ) -> None:
        """A future-only suffix pool needs no refs, marks, FX, or work fan-out."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    10,
                    "buy",
                    1.0,
                    100.0,
                    1.0,
                    "EUR",
                )
            ],
            anchor=_empty_anchor(_W1, "live", "USD", point_time=_m(-1)),
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(10),
        )
        point = result.series.points[0]
        assert point.valuation_status == "complete"
        assert point.net_pnl == 0.0
        assert result.markers == ()
        assert repo.execution_calls == [(_W1, "live", _m(10))]
        assert repo.symbol_ref_calls == []
        assert repo.candle_calls == []
        assert repo.fx_pair_calls == []

    async def test_regressed_suffix_after_future_row_withholds_without_fx(
        self,
    ) -> None:
        """A regressed row is shadowed at its effective time without fake flows."""
        shard_key = "kraken:live:future-regression"
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    10,
                    "buy",
                    1.0,
                    100.0,
                    1.0,
                    "EUR",
                    shard_key=shard_key,
                ),
                _exec_row(
                    _I1,
                    2,
                    0,
                    "sell",
                    1.0,
                    110.0,
                    1.0,
                    "EUR",
                    shard_key=shard_key,
                ),
            ],
            refs=[_ref(_I1, "BTC-EUR", "EUR")],
            anchor=_empty_anchor(_W1, "live", "USD", point_time=_m(-1)),
        )
        result = await build_wallet_pnl_timeline(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(10),
        )
        point = result.series.points[0]
        assert point.valuation_status == "incomplete"
        assert (
            "scope_order_regression",
            "untrusted",
            "global",
            _I1,
        ) in _reason_rows(point)
        assert (
            point.realized_pnl,
            point.fee_pnl,
            point.accrual_pnl,
            point.unrealized_pnl,
            point.net_pnl,
        ) == (None, None, None, None, None)
        assert [
            marker.execution_public_id
            for marker in result.markers
            if isinstance(marker, PnlFillMarker)
        ] == [f"execution-{_I1}-2"]
        assert repo.execution_calls == [(_W1, "live", _m(10))]
        assert repo.candle_calls == []
        assert repo.fx_pair_calls == []

    async def test_parser_rejects_noncanonical_and_inconsistent_payloads(self) -> None:
        """Whitespace and poisoned raw arithmetic cannot survive restart parsing."""
        repo = FakeRepo(
            executions=[
                _exec_row(
                    _I1,
                    1,
                    0,
                    "buy",
                    1.0,
                    100.0,
                    0.0,
                    "USD",
                    shard_key="shard-a",
                )
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
            has_anchor=False,
        )
        row = await ensure_wallet_pnl_anchor(
            repo,
            _W1,
            "live",
            "USD",
            _m(1),
            _m(2),
        )
        noncanonical = row.copy()
        noncanonical["opening_basket_json"] = f" {row['opening_basket_json']}"
        with pytest.raises(PnlAnchorEvidenceError, match="not canonical"):
            _parse_anchor(noncanonical)
        inconsistent = row.copy()
        inconsistent["unrealized_pnl"] = 11.0
        with pytest.raises(PnlAnchorEvidenceError, match="does not reconcile"):
            _parse_anchor(inconsistent)

    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            pytest.param(
                {"wallet_public_id": "not-a-wallet"},
                "scope identity",
                id="wallet",
            ),
            pytest.param({"mode": "backtest"}, "scope identity", id="mode"),
            pytest.param({"valuation_ccy": "usd"}, "metadata", id="currency"),
            pytest.param(
                {"public_id": "00000000-0000-7000-8000-000000000bee"},
                "metadata",
                id="public-id",
            ),
            pytest.param(
                {"epoch_public_id": "00000000-0000-7000-8000-000000000bee"},
                "metadata",
                id="epoch-id",
            ),
            pytest.param({"calc_version": "5A.12"}, "metadata", id="version"),
            pytest.param({"realized_pnl": False}, "metadata", id="boolean-zero"),
            pytest.param({"fee_pnl": 1.0}, "metadata", id="nonzero-component"),
            pytest.param({"cash_usd": 0.0}, "metadata", id="phase-5b-field"),
            pytest.param({"session_id": "not-a-uuid"}, "must be a UUID", id="session-uuid"),
            pytest.param(
                {"session_id": _ANCHOR_SESSION.upper()},
                "must be canonical",
                id="session-uuid-case",
            ),
            pytest.param({"sequence_id": True}, "sequence_id", id="boolean-sequence"),
            pytest.param({"sequence_id": 0}, "sequence_id", id="zero-sequence"),
            pytest.param(
                {"timestamp": datetime(2026, 7, 20, 10, 0)},
                "timestamps",
                id="naive-timestamp",
            ),
            pytest.param(
                {"timestamp": _m(0)},
                "timestamps",
                id="timestamp-before-t0",
            ),
            pytest.param({"unrealized_pnl": None}, "raw opening", id="null-raw"),
            pytest.param({"unrealized_pnl": 0}, "raw opening", id="integer-raw"),
            pytest.param({"unrealized_pnl": math.nan}, "raw opening", id="nan-raw"),
        ],
    )
    def test_parser_rejects_poisoned_row_metadata(
        self,
        overrides: dict[str, object],
        message: str,
    ) -> None:
        """Every persisted row-level invariant is rechecked after restart."""
        row = cast(PortfolioPnlAnchorRow, _one_pool_anchor() | overrides)
        with pytest.raises(PnlAnchorEvidenceError, match=message):
            _parse_anchor(row)

    @pytest.mark.parametrize(
        ("field_name", "payload", "message"),
        [
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 1,
                        "pools": [_test_anchor_pool()],
                        "annulments": [],
                        "native_basket": {_I1: 1.0},
                    }
                ),
                "payload validation",
                id="opening-schema",
            ),
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_pool(shard_key=" shard-a")],
                        "annulments": [],
                        "native_basket": {_I1: 1.0},
                    }
                ),
                "payload validation",
                id="opening-identity",
            ),
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_pool(t0_mark=0.0)],
                        "annulments": [],
                        "native_basket": {_I1: 1.0},
                    }
                ),
                "payload validation",
                id="opening-mark",
            ),
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_pool(exchange="Kraken")],
                        "annulments": [],
                        "native_basket": {_I1: 1.0},
                    }
                ),
                "payload validation",
                id="opening-exchange",
            ),
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_pool(position_qty=0.0)],
                        "annulments": [],
                        "native_basket": {_I1: 0.0},
                    }
                ),
                "payload validation",
                id="opening-flat",
            ),
            pytest.param(
                "opening_basket_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_pool()],
                        "annulments": [],
                        "native_basket": {_I1: 2.0},
                    }
                ),
                "native basket",
                id="native-basket",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json({"schema_version": 3, "pools": []}),
                "do not match",
                id="missing-contribution",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_contribution(shard_key="")],
                    }
                ),
                "payload validation",
                id="contribution-identity",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_contribution(exchange="Kraken")],
                    }
                ),
                "payload validation",
                id="contribution-canonical-exchange",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_contribution(quantity=0.0)],
                    }
                ),
                "payload validation",
                id="contribution-positive-weight",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_contribution(exchange="coinbase")],
                    }
                ),
                "inconsistent",
                id="contribution-exchange",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [_test_anchor_contribution(quantity=2.0)],
                    }
                ),
                "inconsistent",
                id="contribution-weight",
            ),
            pytest.param(
                "contributions_json",
                _canonical_test_json(
                    {
                        "schema_version": 3,
                        "pools": [
                            {
                                **_test_anchor_contribution(),
                                "weights": [
                                    {
                                        "origin": "unattributed",
                                        "strategy_name": None,
                                        "quantity": 0.5,
                                    },
                                    {
                                        "origin": "unattributed",
                                        "strategy_name": None,
                                        "quantity": 0.5,
                                    },
                                ],
                            }
                        ],
                    }
                ),
                "inconsistent",
                id="multiple-weights",
            ),
            pytest.param(
                "watermarks_json",
                '{"kraken":1, "walutomat":2}',
                "not canonical",
                id="json-whitespace",
            ),
            pytest.param(
                "watermarks_json",
                '{"Kraken":1}',
                "not canonical",
                id="watermark-key",
            ),
            pytest.param(
                "watermarks_json",
                '{"kraken":0}',
                "not canonical",
                id="watermark-value",
            ),
            pytest.param(
                "opening_basket_json",
                (
                    '{"annulments":[],"native_basket":{"' + _I1 + '":1.0},'
                    '"pools":[{"exchange":"kraken",'
                    '"historical_entry_price":100.0,"instrument_public_id":"'
                    + _I1
                    + '","opening_unrealized_value":NaN,"position_qty":1.0,'
                    '"shard_key":"shard-a","t0_mark":110.0}],"schema_version":3}'
                ),
                "payload validation",
                id="nonfinite-json",
            ),
        ],
    )
    def test_parser_rejects_payload_poison(
        self,
        field_name: str,
        payload: str,
        message: str,
    ) -> None:
        """Strict JSON, topology, contribution, and arithmetic checks fail closed."""
        row = cast(
            PortfolioPnlAnchorRow,
            _one_pool_anchor() | {field_name: payload},
        )
        with pytest.raises(PnlAnchorEvidenceError, match=message):
            _parse_anchor(row)


class TestAnchorEvidenceDefenses:
    """Cover refusal branches that protect durable activation evidence."""

    async def test_anchor_creation_rejects_gap_prefix_failure_and_bad_watermark(
        self,
    ) -> None:
        """No candidate persists when the exact activation prefix is unprovable."""
        gapped = FakeRepo(has_fill_gap=True, has_anchor=False)
        failed = FakeRepo(
            has_anchor=False,
            execution_prefix_error=RuntimeError("forced prefix failure"),
        )
        bad_watermark = FakeRepo(
            has_anchor=False,
            execution_watermarks={"Kraken": 1},
        )
        for repo, message in (
            (gapped, "gap"),
            (failed, "cannot be proven"),
            (bad_watermark, "watermarks"),
        ):
            activation_time = _m(1)
            knowledge_horizon = _m(2)
            with pytest.raises(PnlAnchorEvidenceError, match=message):
                await ensure_wallet_pnl_anchor(
                    repo,
                    _W1,
                    "live",
                    "USD",
                    activation_time,
                    knowledge_horizon,
                )
            assert repo.anchor_record_calls == []

    async def test_anchor_creation_normalizes_public_input_errors(self) -> None:
        """Invalid public mode and time cuts fail before any repository write."""
        repo = FakeRepo(has_anchor=False)
        activation_minute = _m(1)
        horizon_minute = _m(2)
        unaligned_activation = activation_minute + timedelta(seconds=1)
        naive_horizon = datetime(2026, 7, 20, 10, 2)
        with pytest.raises(ValueError, match="mode"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "backtest",
                "USD",
                activation_minute,
                horizon_minute,
            )
        with pytest.raises(ValueError, match="UTC minute"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                unaligned_activation,
                horizon_minute,
            )
        with pytest.raises(ValueError, match="knowledge_horizon"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_minute,
                naive_horizon,
            )
        with pytest.raises(ValueError, match="knowledge_horizon"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                horizon_minute,
                activation_minute,
            )
        assert repo.anchor_calls == []
        assert repo.anchor_record_calls == []

    async def test_anchor_creation_wraps_kernel_derivation_refusal(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A pure-kernel opening refusal becomes typed evidence failure."""

        def refuse_derivation(*_args: object, **_kwargs: object) -> Never:
            raise ValueError("forced derivation refusal")

        monkeypatch.setattr(
            pnl_timeline_service,
            "derive_timeline_opening",
            refuse_derivation,
        )
        repo = FakeRepo(has_anchor=False)
        activation_time = _m(1)
        knowledge_horizon = _m(2)
        with pytest.raises(PnlAnchorEvidenceError, match="opening replay"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_time,
                knowledge_horizon,
            )
        assert repo.anchor_record_calls == []

    async def test_visible_anchor_cannot_cross_requested_scope(self) -> None:
        """A repository scope leak is rejected even when the row is canonical."""
        other_wallet = "00000000-0000-7000-8000-000000000bee"
        repo = FakeRepo(anchor=_empty_anchor(other_wallet, "live", "USD"))
        activation_time = _m(1)
        knowledge_horizon = _m(2)
        with pytest.raises(PnlAnchorEvidenceError, match="crossed"):
            await ensure_wallet_pnl_anchor(
                repo,
                _W1,
                "live",
                "USD",
                activation_time,
                knowledge_horizon,
            )

    async def test_empty_historical_result_still_validates_granularity(self) -> None:
        """No-anchor history cannot bypass the public granularity contract."""
        repo = FakeRepo(has_anchor=False)
        historical_policy = PnlSeriesReadPolicy(allow_anchor_creation=False)
        with pytest.raises(ValueError, match="unsupported granularity"):
            await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _T0,
                _T0,
                "30m",
                _T0,
                policy=historical_policy,
            )

    def test_opening_pool_scan_rejects_identity_scope_and_numeric_poison(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Shard replay refuses malformed identities, scopes, and arithmetic."""
        valid = _exec_row(
            _I1,
            1,
            0,
            "buy",
            1.0,
            100.0,
            0.0,
            "USD",
            shard_key="shard-a",
        )
        missing_identity = valid.copy()
        missing_identity["shard_key"] = ""
        with pytest.raises(PnlAnchorEvidenceError, match="identity"):
            _opening_nonflat_instruments([missing_identity], {_I1: "BTC"})

        crossed_exchange = _exec_row(
            _I1,
            2,
            0,
            "buy",
            1.0,
            100.0,
            0.0,
            "USD",
            exchange="coinbase",
            shard_key="shard-a",
        )
        with pytest.raises(PnlAnchorEvidenceError, match="multiple exchanges"):
            _opening_nonflat_instruments([valid, crossed_exchange], {_I1: "BTC"})

        invalid_size = valid.copy()
        invalid_size["size"] = math.nan
        with pytest.raises(PnlAnchorEvidenceError, match="size"):
            _opening_nonflat_instruments([invalid_size], {_I1: "BTC"})

        def invalid_quantity(*_args: object, **_kwargs: object) -> float:
            return math.nan

        with monkeypatch.context() as patch:
            patch.setattr(
                pnl_timeline_service,
                "booked_signed_quantity",
                invalid_quantity,
            )
            with pytest.raises(PnlAnchorEvidenceError, match="quantity arithmetic"):
                _opening_nonflat_instruments([valid], {_I1: "BTC"})

        first_huge = valid.copy()
        first_huge["size"] = 1e308
        second_huge = valid.copy()
        second_huge["scope_sequence"] = 2
        second_huge["size"] = 1e308
        with pytest.raises(PnlAnchorEvidenceError, match="overflowed"):
            _opening_nonflat_instruments([first_huge, second_huge], {_I1: "BTC"})

    def test_opening_mark_helpers_ignore_irrelevant_rows_and_refuse_poison(
        self,
    ) -> None:
        """Only one positive t0 close may seed each non-flat instrument."""
        t0 = _m(1)
        irrelevant = _candle(_m(0), 50.0, _I2)
        valid = _candle(_m(0), 110.0)
        requirements = _opening_mark_requirements(
            [irrelevant, valid],
            {_I1},
            {_I1: "EUR"},
            "USD",
            t0,
        )
        assert requirements == {_I1: {("EUR", "USD"): {t0}}}
        assert _opening_marks_from_candles(
            [irrelevant, valid],
            {_I1},
            {_I1: "USD"},
            "USD",
            {},
            {},
            t0,
        ) == {_I1: 110.0}
        with pytest.raises(PnlAnchorEvidenceError, match="duplicated"):
            _opening_marks_from_candles(
                [valid, valid],
                {_I1},
                {_I1: "USD"},
                "USD",
                {},
                {},
                t0,
            )
        zero_close = _candle(_m(0), 0.0)
        with pytest.raises(PnlAnchorEvidenceError, match="positive and finite"):
            _opening_marks_from_candles(
                [zero_close],
                {_I1},
                {_I1: "USD"},
                "USD",
                {},
                {},
                t0,
            )

    def test_mark_fx_requirements_support_pre_anchor_callers(self) -> None:
        """The optional opening remains compatible with an empty starting pool."""
        requirements = _mark_fx_minutes(
            [_candle(_m(-1), 100.0)],
            [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            _EventFxContext({_I1: "BTC"}, {_I1: "EUR"}, "USD"),
            _T0,
            _T0,
        )
        assert requirements == {_I1: {("EUR", "USD"): {_T0}}}

    def test_event_fx_requirements_stop_accruals_after_invalid_execution(self) -> None:
        """An invalid execution suppresses later accrual FX but not earlier evidence."""
        requirements = _event_fx_minutes(
            [_exec_row(_I1, 1, 0, "buy", -1.0, 100.0, 0.0, "USD")],
            [
                _accrual_row(_I1, -1, 3.0, "EUR"),
                _accrual_row(_I1, 1, 4.0, "EUR"),
            ],
            _EventFxContext({_I1: "BTC"}, {_I1: "USD"}, "USD"),
        )
        assert requirements == {_I1: {("EUR", "USD"): {_m(-1)}}}

    @pytest.mark.parametrize(
        ("opening_pools", "contribution_pools", "native_basket", "raw", "message"),
        [
            pytest.param(
                [
                    _test_anchor_pool(
                        instrument_public_id=_I2,
                        shard_key="shard-b",
                    ),
                    _test_anchor_pool(),
                ],
                [
                    _test_anchor_contribution(
                        instrument_public_id=_I2,
                        shard_key="shard-b",
                    ),
                    _test_anchor_contribution(),
                ],
                {_I1: 1.0, _I2: 1.0},
                20.0,
                "stably ordered",
                id="pool-order",
            ),
            pytest.param(
                [_test_anchor_pool(), _test_anchor_pool()],
                [_test_anchor_contribution(), _test_anchor_contribution()],
                {_I1: 2.0},
                20.0,
                "not unique",
                id="duplicate-pool",
            ),
            pytest.param(
                [
                    _test_anchor_pool(),
                    _test_anchor_pool(
                        shard_key="shard-b",
                        t0_mark=111.0,
                        opening_unrealized_value=11.0,
                    ),
                ],
                [
                    _test_anchor_contribution(),
                    _test_anchor_contribution(shard_key="shard-b"),
                ],
                {_I1: 2.0},
                21.0,
                "conflicting t0 marks",
                id="conflicting-mark",
            ),
            pytest.param(
                [
                    _test_anchor_pool(
                        position_qty=1e308,
                        historical_entry_price=1.0,
                        t0_mark=1.0,
                        opening_unrealized_value=0.0,
                    ),
                    _test_anchor_pool(
                        shard_key="shard-b",
                        position_qty=1e308,
                        historical_entry_price=1.0,
                        t0_mark=1.0,
                        opening_unrealized_value=0.0,
                    ),
                ],
                [
                    _test_anchor_contribution(quantity=1e308),
                    _test_anchor_contribution(shard_key="shard-b", quantity=1e308),
                ],
                {_I1: 0.0},
                0.0,
                "native basket audit overflows",
                id="native-overflow",
            ),
            pytest.param(
                [
                    _test_anchor_pool(
                        historical_entry_price=1.0,
                        t0_mark=1e308,
                        opening_unrealized_value=1e308,
                    ),
                    _test_anchor_pool(
                        instrument_public_id=_I2,
                        shard_key="shard-b",
                        historical_entry_price=1.0,
                        t0_mark=1e308,
                        opening_unrealized_value=1e308,
                    ),
                ],
                [
                    _test_anchor_contribution(),
                    _test_anchor_contribution(
                        instrument_public_id=_I2,
                        shard_key="shard-b",
                    ),
                ],
                {_I1: 1.0, _I2: 1.0},
                0.0,
                "raw opening audit overflows",
                id="raw-overflow",
            ),
        ],
    )
    def test_parser_rejects_multi_pool_poison(
        self,
        opening_pools: list[dict[str, object]],
        contribution_pools: list[dict[str, object]],
        native_basket: dict[str, float],
        raw: float,
        message: str,
    ) -> None:
        """Cross-pool ordering, uniqueness, mark, and finite-sum invariants hold."""
        row = _one_pool_anchor()
        row["unrealized_pnl"] = raw
        row["opening_basket_json"] = _canonical_test_json(
            {
                "schema_version": 3,
                "pools": opening_pools,
                "annulments": [],
                "native_basket": native_basket,
            }
        )
        row["contributions_json"] = _canonical_test_json(
            {
                "schema_version": 3,
                "pools": contribution_pools,
            }
        )
        with pytest.raises(PnlAnchorEvidenceError, match=message):
            _parse_anchor(row)


class TestAnchorAnnulmentAudit:
    """The permanent anchor's record of the corrections its opening folded."""

    async def test_anchor_records_the_corrections_its_opening_folded(self) -> None:
        """A v3 opening audit states which repudiations produced it.

        Given: A certified prefix whose effective rows are the survivors of one
            applied correction.
        When: The activation anchor is derived and persisted.
        Then: The opening payload carries the correction's manifest id, target
            id, canonical row digest, and scope coordinate under schema version
            3, and the anchor parses back cleanly. Without this an anchor
            derived from a corrected ledger would be indistinguishable from one
            derived before any correction existed — and an anchor is permanent.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 2, 0, "buy", 2.0, 100.0, 0.0, "USD", shard_key="shard-a")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
            has_anchor=False,
        )
        repo.apply_annulments([_applied_annulment()])

        row = await ensure_wallet_pnl_anchor(repo, _W1, "live", "USD", _m(1), _m(2))

        opening_payload = json.loads(row["opening_basket_json"] or "")
        assert opening_payload["schema_version"] == 3
        assert opening_payload["annulments"] == [
            {
                "public_id": _ANNULMENT_ID,
                "target_execution_public_id": _PHANTOM_EXECUTION_ID,
                "target_execution_digest": _PHANTOM_DIGEST,
                "exchange": "kraken",
                "scope_sequence": 1,
            }
        ]
        assert _parse_anchor(row).watermarks == {"kraken": 2}

    @pytest.mark.parametrize(
        ("annulments", "message"),
        [
            pytest.param(
                [
                    _test_anchor_annulment(scope_sequence=2),
                    _test_anchor_annulment(),
                ],
                "not stably ordered",
                id="unordered",
            ),
            pytest.param(
                [
                    _test_anchor_annulment(),
                    _test_anchor_annulment(
                        public_id="00000000-0000-7000-8000-0000000000da",
                    ),
                ],
                "not uniquely targeted",
                id="duplicate-target",
            ),
            pytest.param(
                [_test_anchor_annulment(public_id="not-a-uuid")],
                "payload validation",
                id="unparseable-identity",
            ),
            pytest.param(
                [_test_anchor_annulment(public_id=_ANNULMENT_ID.upper())],
                "payload validation",
                id="noncanonical-identity",
            ),
            pytest.param(
                [_test_anchor_annulment(target_execution_digest="AB" * 32)],
                "payload validation",
                id="noncanonical-digest",
            ),
            pytest.param(
                [_test_anchor_annulment(exchange="Kraken")],
                "payload validation",
                id="noncanonical-exchange",
            ),
            pytest.param(
                [_test_anchor_annulment(scope_sequence=0)],
                "payload validation",
                id="nonpositive-sequence",
            ),
        ],
    )
    def test_parser_rejects_poisoned_correction_audits(
        self,
        annulments: list[dict[str, object]],
        message: str,
    ) -> None:
        """The correction audit is held to the manifest's own guarantees.

        Unordered entries would make the persisted canonical JSON depend on read
        order rather than on which corrections applied; a repeated target would
        claim a forked correction history the manifest's TOTAL unique indexes
        make impossible; and a non-canonical identity, digest, exchange, or
        coordinate is not something the certification fold could ever have
        produced.
        """
        row = _one_pool_anchor()
        row["opening_basket_json"] = _canonical_test_json(
            {
                "schema_version": 3,
                "pools": [_test_anchor_pool()],
                "annulments": annulments,
                "native_basket": {_I1: 1.0},
            }
        )
        with pytest.raises(PnlAnchorEvidenceError, match=message):
            _parse_anchor(row)

    async def test_markers_omit_the_repudiated_booking_and_disclose_it(self) -> None:
        """A correction is not activity, and the result says a correction applied.

        Given: A certified prefix that has already excluded one repudiated
            booking and names the correction that excluded it.
        When: The marker timeline is built.
        Then: No fill marker is emitted for the repudiated booking — it never
            happened economically, so showing it as executed activity would
            contradict the series it no longer contributes to — while the
            surviving fill still marks, and the applied correction rides out on
            the result so the series-level disclosure channel can surface it
            without re-deriving the fold.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            anchor=_empty_anchor(_W1, "live", "USD", point_time=_m(2), watermarks={"kraken": 2}),
        )
        repo.apply_annulments([_applied_annulment()])

        result = await build_wallet_pnl_timeline(repo, _W1, "live", _T0, _T0, "1m", _m(3))

        assert [
            marker.execution_public_id
            for marker in result.markers
            if isinstance(marker, PnlFillMarker)
        ] == [f"execution-{_I1}-2"]
        assert result.applied_annulments == (_applied_annulment(),)


class TestSeriesCorrectionDisclosure:
    """The series-level channel that makes an operator correction permanent (A3)."""

    async def test_series_discloses_the_corrections_its_own_fold_applied(self) -> None:
        """The numbers and the correction that shaped them travel together.

        Given: A certified prefix that has already excluded one repudiated
            booking and names the correction that excluded it.
        When: The plain series is built.
        Then: The series result carries that correction. The marker endpoint is
            not the only disclosure surface — a caller that asks only for the
            numbers must still be told they are a corrected history, or the
            correction becomes silent for exactly the consumer least able to
            notice it.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
        )
        repo.apply_annulments([_applied_annulment()])

        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", _m(3))

        assert result.applied_annulments == (_applied_annulment(),)

    async def test_uncorrected_scope_discloses_no_correction(self) -> None:
        """An untouched ledger names nothing, so the envelope can say as-recorded."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
        )

        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", _m(3))

        assert result.applied_annulments == ()

    async def test_correction_later_than_the_horizon_is_neither_folded_nor_disclosed(
        self,
    ) -> None:
        """A read that predates the correction's knowledge stamp cannot borrow it.

        Given: A correction WRITTEN after the read's knowledge horizon whose
            operator-declared ``correction_time`` is backdated well before it —
            the exact shape of a request that would like an already-answered
            historical read to be re-answered.
        When: A historical series is built at that horizon.
        Then: Nothing is disclosed, because nothing was folded. The fold keys on
            the instant the correction became KNOWN, which no caller sets, so a
            backdated declaration cannot reach back into a reconstruction the
            system has already produced.
        """
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
        )
        repo.apply_annulments([_applied_annulment(correction_time=_T0)], known_from=_m(5))

        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(3),
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )

        assert result.applied_annulments == ()

    async def test_horizon_at_the_knowledge_stamp_folds_and_discloses_it(self) -> None:
        """The knowledge horizon is inclusive, matching the manifest filter."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
        )
        repo.apply_annulments([_applied_annulment()], known_from=_m(3))

        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", _m(3))

        assert result.applied_annulments == (_applied_annulment(),)

    async def test_series_built_without_execution_evidence_discloses_nothing(self) -> None:
        """A result that folded no prefix at all must not claim a correction.

        Given: A historical horizon with no visible anchor, so no certified
            prefix is ever read.
        When: The series is built.
        Then: The empty result discloses no correction. Its history is vacuously
            as-recorded: there is no fold to report, and inventing one from a
            manifest this result never consulted would be a claim about numbers
            that were never produced.
        """
        repo = FakeRepo(has_anchor=False)
        repo.apply_annulments([_applied_annulment()])

        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _m(3),
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )

        assert result.points == ()
        assert result.applied_annulments == ()
        assert repo.execution_calls == []

    async def test_marker_timeline_series_carries_the_same_disclosure(self) -> None:
        """Both endpoints of one corrected scope agree on what was corrected."""
        repo = FakeRepo(
            executions=[_exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
        )
        repo.apply_annulments([_applied_annulment()])

        result = await build_wallet_pnl_timeline(repo, _W1, "live", _T0, _T0, "1m", _m(3))

        assert result.applied_annulments == (_applied_annulment(),)
        assert result.series.applied_annulments == result.applied_annulments


class TestAnchorManifestDrift:
    """The post-anchor drift fence over an anchor's frozen coverage."""

    @staticmethod
    def _repo_with_two_bookings(anchor: PortfolioPnlAnchorRow) -> FakeRepo:
        """Build one two-execution scope behind a caller-supplied anchor."""
        return FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD"),
                _exec_row(_I1, 2, 1, "buy", 1.0, 100.0, 0.0, "USD"),
            ],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(1), 100.0), _candle(_m(2), 100.0)],
            anchor=anchor,
        )

    async def test_a_correction_inside_the_anchor_coverage_refuses_the_series(self) -> None:
        """A repudiation below the watermark can never be silently absorbed.

        Given: An anchor whose opening was derived with NO corrections, and a
            manifest that now repudiates a booking at or below that anchor's
            per-exchange watermark.
        When: The series is built.
        Then: It fails closed by name. The anchor's opening economics are frozen
            and the replay only ever covers the suffix ABOVE the watermark, so
            nothing else in the pipeline can notice that the opening was derived
            from a history the ledger no longer has — the series would keep
            reporting a wrong opening forever, silently.
        """
        repo = self._repo_with_two_bookings(_anchor_recording({"kraken": 1}, []))
        repo.apply_annulments([_applied_annulment()])

        from_time, to_time, as_of = _m(1), _m(2), _m(3)
        with pytest.raises(ExecutionChainError, match="anchor_manifest_drift"):
            await build_wallet_pnl_series(repo, _W1, "live", from_time, to_time, "1m", as_of)

    async def test_a_correction_above_the_watermark_replays_as_today(self) -> None:
        """A repudiation in the replayed suffix needs no anchor agreement.

        Given: The same anchor, and a correction targeting a booking ABOVE its
            watermark.
        When: The series is built.
        Then: It builds. That correction never touched the frozen opening — the
            suffix is re-derived on every read — so demanding the anchor record
            it would refuse a scope that is in fact perfectly consistent.
        """
        repo = self._repo_with_two_bookings(_anchor_recording({"kraken": 1}, []))
        repo.apply_annulments([_applied_annulment(scope_sequence=2)])

        result = await build_wallet_pnl_series(repo, _W1, "live", _m(1), _m(2), "1m", _m(3))

        assert result.applied_annulments == (_applied_annulment(scope_sequence=2),)

    async def test_an_anchor_that_recorded_the_correction_still_certifies(self) -> None:
        """Agreement between the anchor's audit and the live manifest is the pass case.

        Given: An anchor whose opening audit records exactly the correction the
            current manifest applies inside its coverage.
        When: The series is built.
        Then: It builds and discloses that correction — the fence refuses
            divergence, not correction itself.
        """
        repo = self._repo_with_two_bookings(
            _anchor_recording({"kraken": 1}, [_test_anchor_annulment()])
        )
        repo.apply_annulments([_applied_annulment()])

        result = await build_wallet_pnl_series(repo, _W1, "live", _m(1), _m(2), "1m", _m(3))

        assert result.applied_annulments == (_applied_annulment(),)

    async def test_a_rebound_correction_is_drift_even_at_the_same_coordinate(self) -> None:
        """Same correction id, different row content, is still a changed history.

        Given: An anchor recording a correction whose target digest differs from
            the one the current manifest carries for the same coordinate.
        When: The series is built.
        Then: It fails closed. The digest is what says WHICH row content was
            repudiated, so a comparison on ids alone would accept an opening
            derived from different economics.
        """
        repo = self._repo_with_two_bookings(
            _anchor_recording(
                {"kraken": 1},
                [_test_anchor_annulment(target_execution_digest="cd" * 32)],
            )
        )
        repo.apply_annulments([_applied_annulment()])

        from_time, to_time, as_of = _m(1), _m(2), _m(3)
        with pytest.raises(ExecutionChainError, match="anchor_manifest_drift"):
            await build_wallet_pnl_series(repo, _W1, "live", from_time, to_time, "1m", as_of)


class TestSeriesReplayMetadata:
    """Engine replay-metadata output for the Phase-5B late-fill boundary (R3)."""

    def test_ceil_to_minute_keeps_aligned_instant(self) -> None:
        """A minute-aligned instant is its own ceiling."""
        assert _ceil_to_minute(_m(1)) == _m(1)

    def test_ceil_to_minute_rounds_up_within_minute(self) -> None:
        """A sub-minute instant ceils to the next minute."""
        assert _ceil_to_minute(_m(1) + timedelta(seconds=30)) == _m(2)

    def test_effective_time_reuses_the_pool_clamp(self) -> None:
        """An out-of-order fill in one pool clamps forward to the running max."""
        rows = [
            _exec_row(_I1, 1, 5, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD"),
        ]
        pairs = _execution_rows_with_effective_time(rows)
        assert [effective for _, effective in pairs] == [_m(5), _m(5)]

    def test_earliest_affected_uses_clamped_not_raw_order(self) -> None:
        """The earliest affected minute is the clamped effective, never the raw."""
        rows = [
            _exec_row(_I1, 1, 5, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD"),
        ]
        metadata = _derive_series_replay_metadata(rows, {}, _m(10))
        assert metadata.earliest_affected_minute == _m(5)
        assert metadata.max_scope_sequence_by_exchange == {"kraken": 2}

    def test_watermark_excludes_effective_beyond_to_time(self) -> None:
        """A fill whose clamped effective is past ``to_time`` never advances it."""
        rows = [_exec_row(_I1, 3, 5, "buy", 1.0, 100.0, 0.0, "USD")]
        metadata = _derive_series_replay_metadata(rows, {}, _m(4))
        assert metadata.max_scope_sequence_by_exchange == {}
        assert metadata.earliest_affected_minute == _m(5)

    def test_baseline_above_sequence_reports_no_affected_minute(self) -> None:
        """A fill at or below the caller's baseline is not a late fill."""
        rows = [_exec_row(_I1, 2, 1, "buy", 1.0, 100.0, 0.0, "USD")]
        metadata = _derive_series_replay_metadata(rows, {"kraken": 5}, _m(10))
        assert metadata.earliest_affected_minute is None
        assert metadata.max_scope_sequence_by_exchange == {"kraken": 2}

    async def test_series_without_baseline_omits_metadata(self) -> None:
        """An existing caller that omits the baseline gets no replay metadata."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 105.0), _candle(_m(0), 110.0), _candle(_m(1), 120.0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _m(2), "1m", _m(3))
        assert result.replay_metadata is None

    async def test_series_with_baseline_reports_metadata(self) -> None:
        """A baseline watermark map flows the R3 boundary into the result."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(-1), 105.0), _candle(_m(0), 110.0), _candle(_m(1), 120.0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _m(3),
            options=PnlSeriesReplayOptions(baseline_watermarks={}),
        )
        assert isinstance(result.replay_metadata, PnlSeriesReplayMetadata)
        assert result.replay_metadata.max_scope_sequence_by_exchange == {"kraken": 1}
        assert result.replay_metadata.earliest_affected_minute == _m(0)

    def test_max_scope_sequence_keeps_the_highest_seen(self) -> None:
        """A later fill with a lower scope_sequence never lowers the watermark."""
        rows = [
            _exec_row(_I1, 2, 0, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I2, 1, 1, "buy", 1.0, 100.0, 0.0, "USD"),
        ]
        metadata = _derive_series_replay_metadata(rows, {}, _m(10))
        assert metadata.max_scope_sequence_by_exchange == {"kraken": 2}
        assert metadata.earliest_affected_minute == _m(0)


class TestLoadBasketFiatEvidence:
    """Fiat forex evidence discovery for Phase-5B basket valuation (D6/R8)."""

    async def test_walutomat_eur_and_pln_price_via_forex_planes(self) -> None:
        """EUR and PLN legs value off EUR-USD and inverse USD-PLN candles."""
        reset_fx_shadow_pin_metrics()
        fx_rows = [
            _fx_row("EUR", "USD", 1, 1.1, exchange="kraken"),
            _fx_row("EUR", "USD", 2, 1.1, exchange="kraken"),
            _fx_row("USD", "PLN", 1, 4.0, exchange="walutomat"),
            _fx_row("USD", "PLN", 2, 4.0, exchange="walutomat"),
        ]
        repo = FakeRepo(fx_rows=fx_rows)
        rates, venues, versions = await load_basket_fiat_evidence(
            repo, frozenset({"EUR", "PLN"}), _m(1), _m(2), _m(3)
        )
        evidence = ValuationEvidence(
            fiat_rates=rates, fiat_venues=venues, fiat_versions=versions, crypto_planes={}
        )
        eur_leg = value_currency("walutomat", "EUR", 100.0, _m(1), evidence)
        pln_leg = value_currency("walutomat", "PLN", 400.0, _m(1), evidence)
        assert eur_leg.usd_value == pytest.approx(110.0)
        assert pln_leg.usd_value == pytest.approx(100.0)
        assert eur_leg.provenance is not None
        assert eur_leg.provenance.candle is not None
        assert fx_shadow_pin_metrics().failure == 0

    async def test_missing_pln_close_at_minute_fails_that_minute_closed(self) -> None:
        """A fiat pair with no close at a minute withholds that minute's leg."""
        fx_rows = [_fx_row("USD", "PLN", 1, 4.0, exchange="walutomat")]
        repo = FakeRepo(fx_rows=fx_rows)
        rates, venues, versions = await load_basket_fiat_evidence(
            repo, frozenset({"PLN"}), _m(1), _m(2), _m(3)
        )
        evidence = ValuationEvidence(
            fiat_rates=rates, fiat_venues=venues, fiat_versions=versions, crypto_planes={}
        )
        assert value_currency(
            "walutomat", "PLN", 400.0, _m(1), evidence
        ).usd_value == pytest.approx(100.0)
        withheld = value_currency("walutomat", "PLN", 400.0, _m(2), evidence)
        assert withheld.usd_value is None
        assert withheld.reason == "missing_fiat_rate"

    async def test_usd_only_currency_set_requests_nothing(self) -> None:
        """A basket of only the valuation currency loads no fiat evidence."""
        rates, venues, versions = await load_basket_fiat_evidence(
            FakeRepo(), frozenset({"USD"}), _m(1), _m(2), _m(3)
        )
        assert (rates, venues, versions) == ({}, {}, {})

    async def test_crypto_currency_yields_no_forex_plane(self) -> None:
        """A crypto currency finds no forex plane and stays out of the venue map."""
        rates, venues, versions = await load_basket_fiat_evidence(
            FakeRepo(), frozenset({"BTC"}), _m(1), _m(2), _m(3)
        )
        assert venues == {}
        assert versions == {}

    async def test_pointwise_basket_keeps_venue_and_availability_across_a_split(self) -> None:
        """Only the consumed minute chooses its rate, and a past plane cannot supply a rate."""
        repo = FakeRepo(
            fx_rows=[
                _fx_row("USD", "PLN", 1, 4.0, exchange="walutomat"),
                _fx_row("USD", "PLN", 1, 8.0),
                _fx_row("USD", "PLN", 2, 8.0),
            ]
        )
        amounts = {1: 100.0, 2: 50.0, 3: None}
        shadow = FxShadowPinContext(calculation_version=PNL_SAMPLE_CALC_VERSION, evaluations=[])
        with activate_fx_shadow_context(shadow):
            wide_rates, wide_venues, wide_versions = await load_basket_fiat_evidence_by_minute(
                repo, frozenset({"PLN"}), _m(1), _m(3), _m(4)
            )
        wide = ValuationEvidence(wide_rates, {}, wide_versions, {}, wide_venues)
        for minute, expected in amounts.items():
            point_time = _m(minute)
            rates, venues, versions = await load_basket_fiat_evidence_by_minute(
                repo, frozenset({"PLN"}), point_time, point_time, _m(4)
            )
            split = ValuationEvidence(rates, {}, versions, {}, venues)
            wide_leg = value_currency("walutomat", "PLN", 400.0, point_time, wide)
            assert wide_leg == value_currency("walutomat", "PLN", 400.0, point_time, split)
            assert wide_leg.usd_value == expected
        assert value_currency("walutomat", "PLN", 400.0, _m(3), wide).reason == "missing_fiat_rate"
        first, second, missing = shadow.evaluations
        assert first.selected_plane == ("USD", "PLN", "walutomat")
        assert second.selected_plane == ("USD", "PLN", "kraken")
        assert missing.required_minutes == frozenset({_m(3)})
        assert not missing.rows
        assert fx_shadow_evaluation_completeness(missing) == "refused"

    async def test_pointwise_basket_keeps_lookback_boundary_across_a_split(self) -> None:
        """A candidate whose close is at the lookback boundary has one classification."""
        repo = FakeRepo(fx_rows=[_fx_row("USD", "PLN", 1, 4.0, exchange="walutomat")])
        point_time = _m(1) + pnl_timeline_service._FX_CARRY_WINDOW
        earlier = point_time - timedelta(minutes=1)
        as_of = point_time + timedelta(minutes=1)
        rates, venues, versions = await load_basket_fiat_evidence_by_minute(
            repo, frozenset({"PLN"}), earlier, point_time, as_of
        )
        wide = ValuationEvidence(rates, {}, versions, {}, venues)
        rates, venues, versions = await load_basket_fiat_evidence_by_minute(
            repo, frozenset({"PLN"}), point_time, point_time, as_of
        )
        split = ValuationEvidence(rates, {}, versions, {}, venues)
        assert value_currency("walutomat", "PLN", 400.0, point_time, wide) == value_currency(
            "walutomat", "PLN", 400.0, point_time, split
        )


def _default_epoch() -> str:
    """Return the current-anchor epoch id the default FakeRepo anchor exposes."""
    return portfolio_pnl_anchor_public_id(_W1, "live", "USD")


def _sample_audit(
    *,
    venue_scope: str = "spot_only",
    external_flows_adjusted: bool = False,
) -> str:
    """Serialize one complete sample's canonical coverage-bearing audit envelope."""
    return _canonical_test_json(
        {
            "coverage": {
                "leveraged_inventory_excluded": False,
                "non_finite_position_excluded": False,
                "venue_scope": venue_scope,
                "external_flows_adjusted": external_flows_adjusted,
            },
            "observations": [],
            "valuation": [],
        }
    )


def _sample_row(
    point_time: datetime,
    *,
    cash_usd: float | None = 400.0,
    position_value_usd: float | None = 600.0,
    drawdown: float | None = 0.1,
    audit_json: str | None = None,
) -> PortfolioPnlSampleRow:
    """Build one complete persisted sample row for the current live USD epoch.

    The epoch, calc version, scope and status are the exact-predicate values the
    overlay read matches; tests needing an incomplete row mutate the returned dict.
    """
    return {
        "public_id": f"sample-{point_time.isoformat()}",
        "session_id": _ANCHOR_SESSION,
        "sequence_id": 1,
        "timestamp": point_time,
        "wallet_public_id": _W1,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": point_time,
        "point_kind": "sample",
        "epoch_public_id": _default_epoch(),
        "calc_version": PNL_SAMPLE_CALC_VERSION,
        "valuation_status": "complete",
        "realized_pnl": 0.0,
        "fee_pnl": 0.0,
        "accrual_pnl": 0.0,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": 5.0,
        "cash_usd": cash_usd,
        "position_value_usd": position_value_usd,
        "drawdown": drawdown,
        "mark_source": PNL_TIMELINE_MARK_SOURCE,
        "mark_time": point_time,
        "audit_json": _sample_audit() if audit_json is None else audit_json,
        "watermarks_json": "{}",
    }


def _incomplete_sample_row(point_time: datetime) -> PortfolioPnlSampleRow:
    """Build one incomplete sample row whose equity plane is withheld."""
    row = _sample_row(point_time, cash_usd=None, position_value_usd=None, drawdown=None)
    row["valuation_status"] = "incomplete"
    row["unrealized_pnl"] = None
    return row


def _grid_point(point_time: datetime) -> PnlTimelinePoint:
    """Build one minimal complete grid point at ``point_time`` for overlay tests."""
    return PnlTimelinePoint(
        point_time=point_time,
        realized_pnl=0.0,
        fee_pnl=0.0,
        accrual_pnl=0.0,
        unrealized_pnl=0.0,
        net_pnl=0.0,
        valuation_status="complete",
        incompleteness_reasons=(),
        per_instrument=(),
        attribution=(),
    )


def _overlay_request(
    points: Sequence[PnlTimelinePoint] = (),
    *,
    current_truth: bool = True,
    valuation_ccy: str = "USD",
    epoch_public_id: str = "",
    to_time: datetime | None = None,
) -> _EquityOverlayRequest:
    """Build one equity-overlay request over the ``[_T0, _m(2)]`` grid window.

    ``activation_t0`` is pinned to the window start so the sample read is never
    clamped away. A test proving the pre-activation guard restates it with
    ``dataclasses.replace`` rather than widening this signature past the
    five-parameter limit.
    """
    return _EquityOverlayRequest(
        wallet_public_id=_W1,
        mode="live",
        valuation_ccy=valuation_ccy,
        epoch_public_id=epoch_public_id or _default_epoch(),
        activation_t0=_T0,
        from_time=_T0,
        to_time=to_time or _m(2),
        current_truth=current_truth,
        as_of=to_time or _m(2),
        points=tuple(points),
        granularity="1m",
    )


class TestSamplePointOverlay:
    """Cover the per-minute finiteness gate and equity derivation (R4)."""

    def test_complete_sample_overlays_the_equity_sum(self) -> None:
        """A finite complete sample overlays cash, position value, drawdown and sum."""
        overlay = _sample_point_overlay(
            _sample_row(_m(1), cash_usd=400.0, position_value_usd=600.0)
        )
        assert overlay is not None
        assert overlay.cash == 400.0
        assert overlay.position_value == 600.0
        assert overlay.drawdown == 0.1
        assert overlay.equity == 1000.0

    def test_equity_is_the_bit_exact_sum_of_the_persisted_floats(self) -> None:
        """Equity is ``cash + position_value`` from the SAME floats, never rounded."""
        overlay = _sample_point_overlay(_sample_row(_m(1), cash_usd=0.1, position_value_usd=0.2))
        assert overlay is not None
        assert overlay.equity == 0.1 + 0.2

    @pytest.mark.parametrize(
        ("cash", "position_value", "drawdown"),
        [
            (None, 600.0, 0.1),
            (400.0, None, 0.1),
            (400.0, 600.0, None),
            (math.inf, 600.0, 0.1),
            (400.0, math.nan, 0.1),
            (400.0, 600.0, math.inf),
            (400.0, 600.0, 1.5),
            (400.0, 600.0, -0.1),
        ],
    )
    def test_non_finite_or_out_of_range_term_withholds_the_minute(
        self,
        cash: float | None,
        position_value: float | None,
        drawdown: float | None,
    ) -> None:
        """A null, non-finite, or out-of-[0,1] term yields no overlay for the minute."""
        overlay = _sample_point_overlay(
            _sample_row(
                _m(1),
                cash_usd=cash,
                position_value_usd=position_value,
                drawdown=drawdown,
            )
        )
        assert overlay is None

    def test_finite_terms_summing_to_infinity_withhold_the_minute(self) -> None:
        """Two finite terms that overflow to infinity still withhold the overlay."""
        overlay = _sample_point_overlay(
            _sample_row(_m(1), cash_usd=1e308, position_value_usd=1e308, drawdown=0.1)
        )
        assert overlay is None


class TestQualifiedSampleOverlays:
    """Cover the malformed-row drop-and-log validation pass (M1/R4)."""

    def test_valid_rows_qualify_and_malformed_rows_are_dropped(self) -> None:
        """A complete row with a null money term is dropped, leaving the valid ones."""
        samples_by_minute = {
            _m(1): _sample_row(_m(1), cash_usd=100.0, position_value_usd=200.0),
            _m(2): _sample_row(_m(2), cash_usd=None),
        }
        qualified = _qualified_sample_overlays(_overlay_request(), samples_by_minute)
        assert set(qualified) == {_m(1)}
        assert qualified[_m(1)].equity == 300.0


class TestPointEquityOverlays:
    """Cover endpoint-selection: exact-minute match, never aggregation (D13)."""

    def test_only_endpoint_minutes_with_qualified_overlays_are_selected(self) -> None:
        """A point overlays only when its exact minute has a qualified overlay."""
        points = [_grid_point(_m(1)), _grid_point(_m(2))]
        qualified = {
            _m(2): PnlPointEquityOverlay(
                equity=1000.0,
                cash=400.0,
                position_value=600.0,
                drawdown=0.1,
            )
        }
        overlays = _point_equity_overlays(points, qualified)
        assert set(overlays) == {_m(2)}
        assert overlays[_m(2)].equity == 1000.0


class TestParseSampleCoverage:
    """Cover the audit coverage-block parser."""

    def test_valid_audit_returns_scope_and_flag(self) -> None:
        """A canonical coverage block yields its venue scope and flow flag."""
        assert _parse_sample_coverage(_sample_audit()) == ("spot_only", False)

    def test_unreadable_audit_returns_none(self) -> None:
        """An unparsable or coverage-less audit envelope yields ``None``."""
        assert _parse_sample_coverage("not-json") is None
        assert _parse_sample_coverage(_canonical_test_json({"observations": []})) is None


class TestSampleCoverageFlags:
    """Cover the uniform-coverage fold and its fail-closed cases (R11)."""

    def test_uniform_spot_only_coverage_folds(self) -> None:
        """Agreeing spot-only coverage folds to one disclosure tuple."""
        samples = [_sample_row(_m(1)), _sample_row(_m(2))]
        assert _sample_coverage_flags(samples) == ("spot_only", False)

    def test_unreadable_sample_fails_closed(self) -> None:
        """One unreadable audit withholds the whole disclosure."""
        samples = [_sample_row(_m(1)), _sample_row(_m(2), audit_json="not-json")]
        assert _sample_coverage_flags(samples) is None

    def test_disagreeing_flow_flag_fails_closed(self) -> None:
        """Samples disagreeing on the flow flag withhold the disclosure."""
        samples = [
            _sample_row(_m(1), audit_json=_sample_audit(external_flows_adjusted=False)),
            _sample_row(_m(2), audit_json=_sample_audit(external_flows_adjusted=True)),
        ]
        assert _sample_coverage_flags(samples) is None

    def test_unsupported_venue_scope_fails_closed(self) -> None:
        """A non spot-only venue scope is unsupported and withholds the overlay."""
        samples = [_sample_row(_m(1), audit_json=_sample_audit(venue_scope="futures_only"))]
        assert _sample_coverage_flags(samples) is None


class TestBuildEquityOverlay:
    """Cover the bounded-read fold, fail-closed guards and coverage (R4/D13)."""

    def test_no_samples_is_unsampled(self) -> None:
        """An eligible window with no complete sample reports unsampled coverage."""
        result = _build_equity_overlay(_overlay_request(), [])
        assert result.coverage.sampled is False
        assert result.coverage.complete_minutes == 0
        assert dict(result.overlay) == {}

    def test_duplicate_active_minute_fails_closed(self) -> None:
        """More than one active sample for a minute withholds the whole overlay."""
        samples = [_sample_row(_m(1)), _sample_row(_m(1), cash_usd=1.0)]
        result = _build_equity_overlay(_overlay_request([_grid_point(_m(1))]), samples)
        assert result.coverage.sampled is False
        assert dict(result.overlay) == {}

    def test_coverage_disagreement_fails_closed(self) -> None:
        """Disagreeing coverage blocks withhold the whole overlay."""
        samples = [
            _sample_row(_m(1), audit_json=_sample_audit(external_flows_adjusted=False)),
            _sample_row(_m(2), audit_json=_sample_audit(external_flows_adjusted=True)),
        ]
        result = _build_equity_overlay(_overlay_request([_grid_point(_m(1))]), samples)
        assert result.coverage.sampled is False
        assert dict(result.overlay) == {}

    def test_happy_path_folds_coverage_and_overlays(self) -> None:
        """Agreeing complete samples fold into a sampled disclosure and overlays."""
        samples = [
            _sample_row(_m(1), cash_usd=100.0, position_value_usd=200.0),
            _sample_row(_m(2), cash_usd=400.0, position_value_usd=600.0),
        ]
        result = _build_equity_overlay(
            _overlay_request([_grid_point(_m(1)), _grid_point(_m(2))]),
            samples,
        )
        assert result.coverage == PnlEquityCoverage(
            sampled=True,
            venue_scope="spot_only",
            external_flows_adjusted=False,
            complete_minutes=2,
            first_minute=_m(1),
            last_minute=_m(2),
            sample_calc_version=PNL_SAMPLE_CALC_VERSION,
            valuation_basis="USD",
            converted_from=None,
            conversion_rate_source=None,
            conversion_withheld_minutes=0,
            drawdown_withheld_reason=None,
        )
        assert result.overlay[_m(1)].equity == 300.0
        assert result.overlay[_m(2)].equity == 1000.0

    def test_lone_malformed_complete_row_is_unsampled(self) -> None:
        """A single malformed complete row leaves the disclosure unsampled (M1)."""
        samples = [_sample_row(_m(1), cash_usd=None)]
        result = _build_equity_overlay(_overlay_request([_grid_point(_m(1))]), samples)
        assert result.coverage.sampled is False
        assert result.coverage.complete_minutes == 0
        assert dict(result.overlay) == {}

    def test_mixed_valid_and_malformed_counts_only_the_valid(self) -> None:
        """A malformed complete row never inflates the coverage of the valid rows (M1)."""
        samples = [
            _sample_row(_m(1), cash_usd=100.0, position_value_usd=200.0),
            _sample_row(_m(2), drawdown=1.5),
        ]
        result = _build_equity_overlay(
            _overlay_request([_grid_point(_m(1)), _grid_point(_m(2))]),
            samples,
        )
        assert result.coverage.sampled is True
        assert result.coverage.complete_minutes == 1
        assert (result.coverage.first_minute, result.coverage.last_minute) == (_m(1), _m(1))
        assert set(result.overlay) == {_m(1)}


class TestConvertEquityOverlay:
    """Cover the read-time restatement of a USD overlay into another basis (#91)."""

    @staticmethod
    def _eur_repo(minutes: Sequence[int]) -> FakeRepo:
        """Build a repo whose EUR-USD plane closes at 1.25 for each grid minute."""
        return FakeRepo(fx_rows=[_fx_row("EUR", "USD", minute, 1.25) for minute in minutes])

    async def test_every_stock_restates_at_the_minute_close(self) -> None:
        """Restate every stock at its own minute close.

        Given a USD overlay minute backed by a proven EUR-USD close
        When the overlay is requested in EUR
        Then every stock divides by that exact close and the partition survives.
        """
        repo = self._eur_repo([1])
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(
            repo, _overlay_request([_grid_point(_m(1))], valuation_ccy="EUR")
        )
        overlay = result.overlay[_m(1)]
        equity, cash, position_value = overlay.equity, overlay.cash, overlay.position_value
        assert equity is not None
        assert cash is not None
        assert position_value is not None
        assert equity == pytest.approx(1000.0 / 1.25)
        assert cash == pytest.approx(400.0 / 1.25)
        assert position_value == pytest.approx(600.0 / 1.25)
        assert cash == pytest.approx(equity - position_value)
        assert result.coverage.sampled is True
        assert result.coverage.valuation_basis == "EUR"
        assert result.coverage.converted_from == "USD"
        assert result.coverage.conversion_rate_source == "EUR/USD@kraken"

    async def test_drawdown_is_withheld_on_a_converted_basis(self) -> None:
        """Withhold the drawdown whenever the basis changed.

        Given a converted overlay
        When the response is assembled
        Then the USD-peak drawdown fraction is withheld with its disclosed reason.
        """
        repo = self._eur_repo([1])
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(
            repo, _overlay_request([_grid_point(_m(1))], valuation_ccy="EUR")
        )
        assert result.overlay[_m(1)].drawdown is None
        assert result.coverage.drawdown_withheld_reason == "currency_basis_unsupported"

    async def test_unproven_minutes_are_withheld_and_counted(self) -> None:
        """Drop an unproven minute instead of approximating it.

        Given two sampled minutes with a close for only the first
        When the overlay is requested in EUR
        Then the unproven minute is dropped and disclosed, never approximated.
        """
        repo = self._eur_repo([1])
        repo.load_samples([_sample_row(_m(1)), _sample_row(_m(2))])
        result = await _resolve_equity_overlay(
            repo,
            _overlay_request([_grid_point(_m(1)), _grid_point(_m(2))], valuation_ccy="EUR"),
        )
        assert set(result.overlay) == {_m(1)}
        assert result.coverage.complete_minutes == 1
        assert result.coverage.conversion_withheld_minutes == 1

    async def test_a_drained_wallet_without_a_plane_degrades_to_unsampled(self) -> None:
        """Never serve a converted coverage that names no plane.

        Given a zero-equity minute and no elected plane for the target pair
        When the overlay is requested in EUR
        Then it degrades to the unsampled disclosure counting that minute withheld.

        A zero amount short-circuits inside ``convert_amount`` and restates to
        ``0.0`` without ever consulting a rate, so a drained wallet yields a
        non-empty converted map on a pair that was never priced. Serving it would
        emit a sampled coverage with no rate source, which the transport contract
        refuses outright and which would surface as a 500 instead of a gap.
        """
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1), cash_usd=0.0, position_value_usd=0.0)])
        result = await _resolve_equity_overlay(
            repo, _overlay_request([_grid_point(_m(1))], valuation_ccy="EUR")
        )
        assert dict(result.overlay) == {}
        assert result.coverage.sampled is False
        assert result.coverage.conversion_rate_source is None
        assert result.coverage.converted_from == "USD"
        assert result.coverage.conversion_withheld_minutes == 1

    async def test_the_read_never_reaches_before_the_requesting_scope_activation(
        self,
    ) -> None:
        """Clamp the sample read to the requesting scope's own activation.

        Given a scope activated later than the requested window start
        When the overlay resolves
        Then the bounded read starts at that activation, not at the window start.

        The epoch is the USD anchor's, so it no longer bounds the read to the
        requested currency's activation. Without this clamp a currency anchored
        after USD would be valued over minutes its own anchor proves nothing about.
        """
        repo = self._eur_repo([2])
        repo.load_samples([_sample_row(_m(2))])
        result = await _resolve_equity_overlay(
            repo,
            replace(
                _overlay_request(
                    [_grid_point(_m(1)), _grid_point(_m(2))],
                    valuation_ccy="EUR",
                ),
                activation_t0=_m(2),
            ),
        )
        assert repo.sample_calls[0][1] == _m(2)
        assert set(result.overlay) == {_m(2)}

    async def test_usd_request_is_never_converted(self) -> None:
        """Serve a USD request natively.

        Given a USD request
        When the overlay resolves
        Then it is served natively with no conversion disclosure at all.
        """
        repo = self._eur_repo([1])
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(repo, _overlay_request([_grid_point(_m(1))]))
        assert result.overlay[_m(1)].equity == 1000.0
        assert result.overlay[_m(1)].drawdown is not None
        assert result.coverage.valuation_basis == "USD"
        assert result.coverage.converted_from is None
        assert result.coverage.conversion_withheld_minutes == 0
        assert repo.fx_plane_calls == []

    async def test_each_minute_uses_its_own_close(self) -> None:
        """Price every minute at its own rate.

        Given two sampled minutes whose planes close at different rates
        When the overlay is restated
        Then each minute divides by its own close, never a cached first rate.
        """
        repo = FakeRepo(fx_rows=[_fx_row("EUR", "USD", 1, 1.25), _fx_row("EUR", "USD", 2, 2.0)])
        repo.load_samples([_sample_row(_m(1)), _sample_row(_m(2))])
        result = await _resolve_equity_overlay(
            repo,
            _overlay_request([_grid_point(_m(1)), _grid_point(_m(2))], valuation_ccy="EUR"),
        )
        first, second = result.overlay[_m(1)], result.overlay[_m(2)]
        assert first.equity == pytest.approx(1000.0 / 1.25)
        assert second.equity == pytest.approx(1000.0 / 2.0)

    async def test_the_partition_is_exact_under_an_awkward_rate(self) -> None:
        """Keep the partition literally exact, not merely close.

        Given a close whose division does not terminate in binary
        When the stocks are restated
        Then equity equals cash plus position value bit for bit, because equity
        is composed from them rather than divided independently.
        """
        repo = FakeRepo(fx_rows=[_fx_row("EUR", "USD", 1, 1.132799)])
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(
            repo, _overlay_request([_grid_point(_m(1))], valuation_ccy="EUR")
        )
        overlay = result.overlay[_m(1)]
        equity, cash, position_value = overlay.equity, overlay.cash, overlay.position_value
        assert equity is not None
        assert cash is not None
        assert position_value is not None
        assert equity == cash + position_value

    def test_a_null_stock_refuses_its_whole_minute(self) -> None:
        """Refuse a minute whose stocks are incomplete.

        Given a minute whose stocks are not all present
        When the overlay is restated
        Then that minute is refused rather than partly converted.
        """
        result = _EquityOverlayResult(
            overlay={
                _m(1): PnlPointEquityOverlay(
                    equity=10.0, cash=None, position_value=4.0, drawdown=None
                )
            },
            coverage=_UNSAMPLED_EQUITY_COVERAGE,
        )
        converted = _convert_equity_overlay(
            result,
            "EUR",
            {("EUR", "USD", "kraken", _m(1)): 1.25},
            {("EUR", "USD"): ("EUR", "USD", "kraken")},
        )
        assert converted.overlay == {}
        assert converted.coverage.conversion_withheld_minutes == 1

    def test_an_overflowing_sum_refuses_its_minute(self) -> None:
        """Refuse a minute whose restated stocks cannot be summed.

        Given two stocks that convert finitely but whose sum overflows
        When equity is composed from them
        Then the minute is refused rather than served as an infinity.
        """
        huge = 9.0e307
        result = _EquityOverlayResult(
            overlay={
                _m(1): PnlPointEquityOverlay(
                    equity=huge, cash=huge, position_value=huge, drawdown=None
                )
            },
            coverage=_UNSAMPLED_EQUITY_COVERAGE,
        )
        converted = _convert_equity_overlay(
            result,
            "EUR",
            {("EUR", "USD", "kraken", _m(1)): 1.0},
            {("EUR", "USD"): ("EUR", "USD", "kraken")},
        )
        assert converted.overlay == {}
        assert converted.coverage.conversion_withheld_minutes == 1

    async def test_conversion_requests_only_the_overlay_minutes(self) -> None:
        """Ask the store for the overlay's exact opens, never the span.

        Given a sparse overlay whose minutes are scattered across a wide span
        When its conversion evidence is loaded
        Then the candle read names exactly those opens, so a daily window can
        never pull every minute it covers.
        """
        repo = self._eur_repo([2, 500])
        repo.load_samples([_sample_row(_m(2)), _sample_row(_m(500))])
        await _resolve_equity_overlay(
            repo,
            _overlay_request(
                [_grid_point(_m(2)), _grid_point(_m(500))],
                valuation_ccy="EUR",
                to_time=_m(500),
            ),
        )
        assert repo.fx_exact_minute_calls[-1][1] == [_m(1), _m(499)]


class TestResolveEquityOverlay:
    """Cover the eligibility gate and the single bounded sample read (R4/D13)."""

    async def test_non_current_truth_skips_the_read(self) -> None:
        """A historical request resolves an unsampled overlay without a read."""
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(repo, _overlay_request(current_truth=False))
        assert result.coverage.sampled is False
        assert repo.sample_calls == []

    async def test_non_usd_reads_the_usd_scope_and_withholds_without_a_plane(self) -> None:
        """A non-USD scope reads the persisted USD samples and refuses unproven minutes.

        Samples exist in USD alone, so the read is USD-scoped whatever the caller
        asked for; with no electable plane every minute is withheld and the
        disclosure names the attempted basis rather than pretending the scope was
        never sampled.
        """
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(
            repo, _overlay_request([_grid_point(_m(1))], valuation_ccy="EUR")
        )
        assert result.coverage.sampled is False
        assert result.overlay == {}
        assert result.coverage.valuation_basis == "EUR"
        assert result.coverage.converted_from == "USD"
        assert result.coverage.conversion_withheld_minutes == 1
        assert [call[0].valuation_ccy for call in repo.sample_calls] == ["USD"]

    async def test_eligible_scope_reads_once_and_folds(self) -> None:
        """An eligible scope issues exactly one exact-predicate sample read."""
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1))])
        result = await _resolve_equity_overlay(repo, _overlay_request([_grid_point(_m(1))]))
        assert result.coverage.sampled is True
        assert len(repo.sample_calls) == 1
        query, window_start, window_end, status = repo.sample_calls[0]
        assert query.epoch_public_id == _default_epoch()
        assert query.calc_version == PNL_SAMPLE_CALC_VERSION
        assert (window_start, window_end, status) == (_T0, _m(2), "complete")

    async def test_non_usd_request_reads_the_usd_anchor_epoch_not_its_own(self) -> None:
        """Scope the sample read by the USD anchor's epoch, never the request's.

        Given a PLN request carrying the PLN anchor's epoch while every stored
        sample carries the USD anchor's epoch, exactly as production persists them
        When the overlay resolves
        Then the read names the USD epoch and the PLN overlay is served, because
        the R4 predicate set pairs ``valuation_ccy`` with ``epoch_public_id``, so
        asking for USD rows under the PLN epoch matches nothing and would strand
        the whole non-USD equity series unsampled forever.
        """
        usd_epoch = portfolio_pnl_anchor_public_id(_W1, "live", "USD")
        pln_epoch = portfolio_pnl_anchor_public_id(_W1, "live", "PLN")
        assert usd_epoch != pln_epoch
        sample = _sample_row(_m(1))
        assert sample["epoch_public_id"] == usd_epoch
        repo = FakeRepo(fx_rows=[_fx_row("PLN", "USD", 1, 0.25)])
        repo.load_samples([sample])
        result = await _resolve_equity_overlay(
            repo,
            _overlay_request(
                [_grid_point(_m(1))],
                valuation_ccy="PLN",
                epoch_public_id=pln_epoch,
            ),
        )
        assert repo.sample_calls[0][0].epoch_public_id == usd_epoch
        assert result.coverage.sampled is True
        assert result.coverage.complete_minutes == 1
        assert result.coverage.valuation_basis == "PLN"
        assert result.coverage.converted_from == "USD"
        assert result.coverage.conversion_rate_source == "PLN/USD@kraken"
        overlay = result.overlay[_m(1)]
        assert overlay.equity == pytest.approx(1000.0 / 0.25)
        assert overlay.cash == pytest.approx(400.0 / 0.25)
        assert overlay.position_value == pytest.approx(600.0 / 0.25)

    async def test_usd_request_derives_the_very_epoch_it_carries(self) -> None:
        """Derive, for a USD request, exactly the epoch that request already passes.

        Given a USD request carrying the USD anchor's epoch, as production does
        When the overlay resolves
        Then the read names that same epoch and the native USD overlay — both
        stocks and the drawdown — is served exactly as before, so deriving the
        epoch changes the non-USD read alone.
        """
        usd_epoch = portfolio_pnl_anchor_public_id(_W1, "live", "USD")
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1))])
        request = _overlay_request([_grid_point(_m(1))], epoch_public_id=usd_epoch)
        assert request.epoch_public_id == usd_epoch
        result = await _resolve_equity_overlay(repo, request)
        assert repo.sample_calls[0][0].epoch_public_id == usd_epoch
        overlay = result.overlay[_m(1)]
        assert (overlay.equity, overlay.cash, overlay.position_value) == (1000.0, 400.0, 600.0)
        assert overlay.drawdown == 0.1
        assert result.coverage.sampled is True
        assert result.coverage.valuation_basis == "USD"
        assert result.coverage.converted_from is None
        assert result.coverage.drawdown_withheld_reason is None


class TestBuildWalletSeriesEquityOverlay:
    """Cover the overlay end-to-end through the public series builder (R4/D13)."""

    async def test_current_usd_series_carries_overlay_from_one_read(self) -> None:
        """A current USD series overlays each sampled minute from one bounded read."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0, 1, 2)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples(
            [
                _sample_row(_T0, cash_usd=100.0, position_value_usd=50.0),
                _sample_row(_m(1), cash_usd=400.0, position_value_usd=600.0),
                _sample_row(_m(2), cash_usd=700.0, position_value_usd=300.0),
            ]
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert result.equity_coverage == PnlEquityCoverage(
            sampled=True,
            venue_scope="spot_only",
            external_flows_adjusted=False,
            complete_minutes=3,
            first_minute=_T0,
            last_minute=_m(2),
            sample_calc_version=PNL_SAMPLE_CALC_VERSION,
            valuation_basis="USD",
            converted_from=None,
            conversion_rate_source=None,
            conversion_withheld_minutes=0,
            drawdown_withheld_reason=None,
        )
        assert result.equity_overlay_at(_T0).equity == 150.0
        assert result.equity_overlay_at(_m(1)).cash == 400.0
        assert result.equity_overlay_at(_m(2)).position_value == 300.0
        assert len(repo.sample_calls) == 1

    async def test_current_non_usd_series_still_overlays_its_sampled_minute(self) -> None:
        """Overlay a non-USD series too, never USD alone.

        Given a current-truth PLN scope whose anchor epoch is the PLN one, while
        every persisted sample is USD and carries the USD anchor's epoch
        When the series is built
        Then the sampled minute is served restated at its proven close, rather
        than the equity series and its cash/position split silently vanishing on
        every non-USD basis while USD keeps them. The drawdown stays withheld on
        a converted basis, which is the intended disclosure, not a loss.
        """
        repo = FakeRepo(fx_rows=[_fx_row("PLN", "USD", 1, 0.25)])
        repo.load_samples([_sample_row(_m(1))])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            valuation_ccy="PLN",
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert repo.anchor_calls[0][2] == "PLN"
        assert repo.sample_calls[0][0].epoch_public_id == portfolio_pnl_anchor_public_id(
            _W1,
            "live",
            "USD",
        )
        assert result.equity_coverage.sampled is True
        assert result.equity_coverage.complete_minutes == 1
        assert result.equity_coverage.valuation_basis == "PLN"
        assert result.equity_coverage.converted_from == "USD"
        assert result.equity_coverage.drawdown_withheld_reason == "currency_basis_unsupported"
        overlay = result.equity_overlay_at(_m(1))
        assert overlay.equity == pytest.approx(4000.0)
        assert overlay.cash == pytest.approx(1600.0)
        assert overlay.position_value == pytest.approx(2400.0)

    async def test_overlay_equity_uses_persisted_floats_bit_exact(self) -> None:
        """The served equity equals ``cash + position_value`` of the stored floats."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples([_sample_row(_T0, cash_usd=0.1, position_value_usd=0.2)])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert result.equity_overlay_at(_T0).equity == 0.1 + 0.2

    async def test_missing_and_incomplete_minutes_render_null(self) -> None:
        """A minute with no complete sample stays null (chart gap, checklist #7)."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0, 1, 2)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples(
            [
                _sample_row(_m(1), cash_usd=400.0, position_value_usd=600.0),
                _incomplete_sample_row(_m(2)),
            ]
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert result.equity_overlay_at(_T0).equity is None
        assert result.equity_overlay_at(_m(1)).equity == 1000.0
        assert result.equity_overlay_at(_m(2)).equity is None
        assert result.equity_coverage.complete_minutes == 1

    async def test_downsampled_series_selects_the_bucket_endpoint(self) -> None:
        """A downsampled point overlays its bucket endpoint minute, never a sum."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0, 1, 2)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples(
            [
                _sample_row(_m(1), cash_usd=100.0, position_value_usd=200.0),
                _sample_row(_m(2), cash_usd=400.0, position_value_usd=600.0),
            ]
        )
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _m(2),
            "1d",
            _T0,
            policy=PnlSeriesReadPolicy(current_truth=True),
        )
        assert [point.point_time for point in result.points] == [_m(2)]
        assert result.equity_overlay_at(_m(2)).equity == 1000.0
        assert result.equity_overlay_at(_m(1)).equity is None
        assert result.equity_coverage.complete_minutes == 1
        assert result.equity_coverage.first_minute == _m(2)
        assert result.equity_coverage.last_minute == _m(2)
        assert [call[1:3] for call in repo.sample_calls] == [(_m(2), _m(2))]

    async def test_downsampled_overlay_never_reads_before_activation(self) -> None:
        """A coarse read keeps the pre-activation clamp of the minute read."""
        repo = FakeRepo()
        repo.load_samples([_sample_row(_m(1)), _sample_row(_m(2))])
        request = replace(
            _overlay_request([_grid_point(_m(1)), _grid_point(_m(2))]),
            granularity="1h",
            activation_t0=_m(2),
        )
        result = await _resolve_equity_overlay(cast(Repository, repo), request)
        assert list(result.overlay) == [_m(2)]
        assert [call[1:3] for call in repo.sample_calls] == [(_m(2), _m(2))]

    async def test_historical_request_has_no_overlay(self) -> None:
        """A historical ``as_of`` request never overlays and never reads samples."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples([_sample_row(_T0)])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(allow_anchor_creation=False),
        )
        assert result.equity_coverage.sampled is False
        assert result.equity_overlay_at(_T0).equity is None
        assert repo.sample_calls == []

    async def test_current_truth_omitted_gives_no_overlay(self) -> None:
        """The default policy discloses no overlay and reads no samples (B1)."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples([_sample_row(_T0, cash_usd=100.0, position_value_usd=50.0)])
        result = await build_wallet_pnl_series(repo, _W1, "live", _T0, _T0, "1m", _T0)
        assert result.equity_coverage.sampled is False
        assert result.equity_overlay_at(_T0).equity is None
        assert repo.sample_calls == []

    async def test_anchor_creation_alone_does_not_disclose_overlay(self) -> None:
        """Permitting anchor creation without ``current_truth`` discloses no equity (B1)."""
        executions = [_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")]
        refs = [_ref(_I1, "BTC-USD", "USD")]
        candles = [_candle(_m(n), 100.0) for n in (-1, 0)]
        repo = FakeRepo(executions=executions, refs=refs, candles=candles)
        repo.load_samples([_sample_row(_T0, cash_usd=100.0, position_value_usd=50.0)])
        result = await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            policy=PnlSeriesReadPolicy(allow_anchor_creation=True),
        )
        assert result.equity_coverage.sampled is False
        assert result.equity_overlay_at(_T0).equity is None
        assert repo.sample_calls == []


def _captured_timeline_result() -> PnlTimelineResult:
    """Build one non-empty timeline result carrying a captured closing checkpoint."""
    captured = build_pnl_timeline(
        (
            TimelineExecution(
                instrument_public_id=_I1,
                shard_key=f"kraken:live:{_I1}:untagged",
                exchange="kraken",
                scope_sequence=1,
                event_time=_m(1),
                side="buy",
                size=1.0,
                position_delta=1.0,
                price=100.0,
                fee=0.0,
                fee_asset="USD",
                order_public_id=f"order-{_I1}-1",
            ),
        ),
        (),
        {(_I1, _m(1)): 105.0},
        TimelineWindow(
            from_time=_T0,
            to_time=_m(1),
            granularity="1m",
            valuation_ccy="USD",
            recovery_budget_per_point=True,
            capture_checkpoint=True,
        ),
    )
    assert captured.closing_checkpoint is not None
    return captured


class TestClosingCheckpointForwarding:
    """Cover preservation and global withholding of closing checkpoints across wrappers."""

    def test_display_identity_wrapper_forwards_closing_checkpoint_and_refusal(self) -> None:
        """Preserve both closing checkpoint fields across display-identity attachment.

        Given: A built timeline result carrying a closing checkpoint and another carrying
            a capture refusal reason.
        When: ``_with_instrument_display_identities`` wraps each result.
        Then: Display identities attach while ``closing_checkpoint`` and
            ``closing_checkpoint_refusal`` remain unchanged.
        """
        captured = _captured_timeline_result()
        decorated = _with_instrument_display_identities(captured, {_I1: ("BTC-USD", "kraken")})
        assert decorated.closing_checkpoint is captured.closing_checkpoint
        assert decorated.closing_checkpoint_refusal is None
        assert decorated.points[-1].per_instrument[0].native_symbol == "BTC-USD"

        refused = PnlTimelineResult(
            points=captured.points,
            granularity=captured.granularity,
            valuation_ccy=captured.valuation_ccy,
            closing_checkpoint=None,
            closing_checkpoint_refusal="carried_event_inputs",
        )
        decorated_refused = _with_instrument_display_identities(
            refused, {_I1: ("BTC-USD", "kraken")}
        )
        assert decorated_refused.closing_checkpoint is None
        assert decorated_refused.closing_checkpoint_refusal == "carried_event_inputs"

    def test_global_withhold_clears_closing_checkpoint_with_global_withhold_reason(self) -> None:
        """Clear any captured closing checkpoint when a global ledger withhold applies.

        Given: A timeline result carrying a captured closing checkpoint and a global
            ``fill_evidence_gap`` incompleteness entry.
        When: ``_withhold_series_for_global_reason`` withholds the series.
        Then: ``closing_checkpoint`` is cleared to ``None`` and
            ``closing_checkpoint_refusal`` is forced to ``"global_withhold"``.
        """
        captured = _captured_timeline_result()
        withheld = _withhold_series_for_global_reason(
            captured,
            PnlIncompletenessReasonEntry(
                reason="fill_evidence_gap",
                withholding_tier="untrusted",
                withholding_scope="global",
                trigger_instrument_public_id=None,
            ),
        )
        assert withheld.closing_checkpoint is None
        assert withheld.closing_checkpoint_refusal == "global_withhold"

    async def test_finalize_wallet_pnl_series_forwards_closing_checkpoint_and_refusal(
        self,
    ) -> None:
        """Forward both closing checkpoint fields onto ``PnlWalletSeriesResult``.

        Given: One timeline result carrying a closing checkpoint and another carrying
            ``closing_checkpoint_refusal="global_withhold"``.
        When: ``_finalize_wallet_pnl_series`` assembles each ``PnlWalletSeriesResult``.
        Then: Both ``closing_checkpoint`` and ``closing_checkpoint_refusal`` survive
            onto the returned ``PnlWalletSeriesResult``.
        """
        repo = FakeRepo()
        captured = _captured_timeline_result()
        assembly = _SeriesAssembly(
            rate_sources=(),
            replay_metadata=None,
            applied_annulments=(),
            overlay_request=_overlay_request(captured.points, current_truth=False),
        )
        finalized_captured = await _finalize_wallet_pnl_series(repo, captured, assembly)
        assert finalized_captured.closing_checkpoint is captured.closing_checkpoint
        assert finalized_captured.closing_checkpoint_refusal is None

        refused = PnlTimelineResult(
            points=captured.points,
            granularity=captured.granularity,
            valuation_ccy=captured.valuation_ccy,
            closing_checkpoint=None,
            closing_checkpoint_refusal="global_withhold",
        )
        finalized_refused = await _finalize_wallet_pnl_series(repo, refused, assembly)
        assert finalized_refused.closing_checkpoint is None
        assert finalized_refused.closing_checkpoint_refusal == "global_withhold"


_I3_5C6 = "00000000-0000-7000-8000-000000000b06"


def _conversion_minute_replay_fixture() -> tuple[
    list[PnlTimelineOpeningExecutionRow],
    list[PnlTimelineAccrualRow],
    dict[str, str],
    dict[str, str],
]:
    """Build executions and accruals covering every trust and basis early return."""
    executions = [
        _exec_row(_I1, 1, 1, "buy", 2.0, 100.0, 0.5, "GBP"),
        _exec_row(_I1, 2, 3, "sell", 1.0, 0.0, 0.25, "GBP"),
        _exec_row(_I1, 3, 4, "buy", 1.0, 110.0, 0.4, "GBP"),
        _exec_row(_I2, 1, 7, "buy", 0.0, 95.0, 0.0, "GBP"),
        _exec_row(_I2, 2, 8, "buy", 1.0, 0.0, 0.0, "GBP"),
        _exec_row(_I2, 3, 9, "buy", 1.0, 105.0, 0.0, "GBP"),
    ]
    accruals = [
        _accrual_row(_I1, 2, 3.0, "CHF"),
        _accrual_row(_I1, 5, 4.0, "CHF"),
        _accrual_row(_I1, 6, 0.0, "CHF"),
    ]
    return executions, accruals, {_I1: "BTC", _I2: "BTC"}, {_I1: "EUR", _I2: "EUR"}


def _flatten_fx_requirements(
    requirements: Mapping[str, Mapping[tuple[str, str], set[datetime]]],
) -> set[tuple[str, tuple[str, str], datetime]]:
    """Flatten nested instrument FX requirements into comparable triples."""
    return {
        (instrument_public_id, pair, minute)
        for instrument_public_id, pair_map in requirements.items()
        for pair, minutes in pair_map.items()
        for minute in minutes
    }


def _expected_event_conversion_queries(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    accrual_rows: Sequence[PnlTimelineAccrualRow],
    quotes: Mapping[str, str],
    valuation_ccy: str,
) -> set[tuple[str, tuple[str, str], datetime]]:
    """Compute exact (instrument, pair, minute) queries for execution and accrual sites."""
    expected: set[tuple[str, tuple[str, str], datetime]] = set()
    for row in execution_rows:
        instrument = row["instrument_public_id"]
        minute = row["timestamp"].replace(second=0, microsecond=0)
        fee = row["fee"]
        if math.isfinite(fee) and fee != 0.0 and row["fee_asset"] != valuation_ccy:
            expected.add((instrument, currency_pair_key(row["fee_asset"], valuation_ccy), minute))
        quote_currency = quotes.get(instrument)
        if (
            quote_currency is not None
            and quote_currency != valuation_ccy
            and math.isfinite(row["price"])
            and row["price"] > 0.0
        ):
            expected.add((instrument, currency_pair_key(quote_currency, valuation_ccy), minute))
    for accrual in accrual_rows:
        amount = accrual["amount"]
        if math.isfinite(amount) and amount != 0.0 and accrual["amount_asset"] != valuation_ccy:
            expected.add(
                (
                    accrual["instrument_public_id"],
                    currency_pair_key(accrual["amount_asset"], valuation_ccy),
                    accrual["accrued_at"].replace(second=0, microsecond=0),
                )
            )
    return expected


def _is_nonflat_at_mark(
    instrument: str,
    mark_minute: datetime,
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
) -> bool:
    """Return whether any shard of ``instrument`` is non-flat at ``mark_minute``."""
    pools: dict[str, float] = {}
    for row in execution_rows:
        if row["instrument_public_id"] != instrument or row["timestamp"] > mark_minute:
            continue
        size = row["size"]
        if not math.isfinite(size) or size < 0.0:
            continue
        delta = size if row["side"] == "buy" else -size
        updated = pools.get(row["shard_key"], 0.0) + delta
        pools[row["shard_key"]] = 0.0 if abs(updated) < FLAT_EPSILON else updated
    return any(abs(quantity) >= FLAT_EPSILON for quantity in pools.values())


def _expected_nonflat_mark_queries(
    candles: Sequence[PnlTimelineCandleRow],
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    quotes: Mapping[str, str],
    window_bounds: tuple[datetime, datetime],
    valuation_ccy: str,
) -> set[tuple[str, tuple[str, str], datetime]]:
    """Compute exact mark FX queries for positive closes while non-flat, ignoring latches."""
    expected: set[tuple[str, tuple[str, str], datetime]] = set()
    start_time, end_time = window_bounds
    for candle in candles:
        instrument = candle["instrument_public_id"]
        quote_currency = quotes.get(instrument)
        close = candle["close"]
        mark_minute = candle["open_at"] + timedelta(minutes=1)
        if (
            quote_currency is None
            or quote_currency == valuation_ccy
            or close is None
            or not math.isfinite(close)
            or close <= 0.0
            or not (start_time <= mark_minute <= end_time)
        ):
            continue
        if _is_nonflat_at_mark(instrument, mark_minute, execution_rows):
            expected.add(
                (instrument, currency_pair_key(quote_currency, valuation_ccy), mark_minute)
            )
    return expected


class TestSnapshotter5C6ServiceWiring:
    """Cover 5C.6 conversion-minute requests, engine fallback wiring, and anchor parity."""

    def test_event_fx_minutes_flag_false_preserves_trust_and_basis_exclusions(self) -> None:
        """Keep _event_fx_minutes trust and basis exclusions invariant across flag values.

        Given executions with an invalid-price foreign-fee close, a later foreign-fee fill on
            the untrusted instrument, a post-untrusted foreign accrual, a basis-unknown
            increasing fill, and a zero-size foreign-priced fill.
        When _event_fx_minutes runs with request_all_conversion_minutes omitted, False, or True.
        Then all three calls return identical requirement sets excluding all five non-publishable
            or non-entering conversion minutes.
        """
        executions, accruals, bases, quotes = _conversion_minute_replay_fixture()
        expected = {
            _I1: {
                ("EUR", "USD"): {_m(1)},
                ("GBP", "USD"): {_m(1)},
                ("CHF", "USD"): {_m(2)},
            }
        }
        omitted = _event_fx_minutes(executions, accruals, _EventFxContext(bases, quotes, "USD"))
        explicit_false = _event_fx_minutes(
            executions,
            accruals,
            _EventFxContext(bases, quotes, "USD", request_all_conversion_minutes=False),
        )
        explicit_true = _event_fx_minutes(
            executions,
            accruals,
            _EventFxContext(bases, quotes, "USD", request_all_conversion_minutes=True),
        )
        assert omitted == expected
        assert explicit_false == expected
        assert explicit_true == expected

    def test_event_fx_minutes_flag_true_requests_every_service_conversion_minute(self) -> None:
        """Request every finite nonzero fee, positive-price, and accrual minute for 5C.6.

        Given untrusted, basis-unknown, zero-size, untrusted-provenance, zero-amount, and
            non-finite execution and accrual rows.
        When _conversion_fx_minutes runs over the full conversion population.
        Then the requirements include every finite nonzero foreign fee minute (including on an
            untrusted-provenance instrument), every quoted positive-price minute, and every
            finite nonzero foreign accrual minute while excluding zero, non-finite, or unquoted
            conversions and covering the _event_fx_minutes baseline.
        """
        executions, accruals, bases, quotes = _conversion_minute_replay_fixture()
        context = _EventFxContext(bases, quotes, "USD", request_all_conversion_minutes=True)
        baseline = _event_fx_minutes(executions, accruals, context)
        full_executions = [
            *executions,
            _exec_row(_I3_5C6, 1, 10, "buy", 1.0, 120.0, 0.75, "GBP"),
            _exec_row(_I1, 4, 11, "buy", 1.0, 0.0, math.nan, "GBP"),
        ]
        full_accruals = [
            *accruals,
            _accrual_row(_I1, 12, math.nan, "CHF"),
        ]
        all_conversions = _conversion_fx_minutes(full_executions, full_accruals, context)
        assert all_conversions == {
            _I1: {
                ("EUR", "USD"): {_m(1), _m(4)},
                ("GBP", "USD"): {_m(1), _m(3), _m(4)},
                ("CHF", "USD"): {_m(2), _m(5)},
            },
            _I2: {
                ("EUR", "USD"): {_m(7), _m(9)},
            },
            _I3_5C6: {
                ("GBP", "USD"): {_m(10)},
            },
        }
        for instrument, pairs in baseline.items():
            for pair, minutes in pairs.items():
                assert minutes <= all_conversions[instrument][pair]

    async def test_series_wires_snapshotter_conversion_minutes_and_unrealized_fallback(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Enable conversion-minute completeness and compensated fallback only for pointwise FX.

        Given PNL_SAMPLE_CALC_VERSION == "5C.6", a wallet series repository, and spies wrapping
            _mark_fx_minutes, _event_fx_minutes, _conversion_fx_minutes, and
            _timed_build_pnl_timeline.
        When build_wallet_pnl_series runs once with pointwise_exact_fx=True and once with
            pointwise_exact_fx=False.
        Then the pointwise read passes True on the FX context, calls _conversion_fx_minutes
            once, and enables compensated_unrealized_fallback, while the non-pointwise read
            passes False and never calls _conversion_fx_minutes.
        """
        assert PNL_SAMPLE_CALC_VERSION == "5C.6"
        repo = FakeRepo(
            executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(-1), 100.0), _candle(_m(0), 105.0)],
        )
        mark_spy = Mock(wraps=_mark_fx_minutes)
        event_spy = Mock(wraps=_event_fx_minutes)
        conversion_spy = Mock(wraps=_conversion_fx_minutes)
        timeline_spy = Mock(wraps=pnl_timeline_service._timed_build_pnl_timeline)
        monkeypatch.setattr(pnl_timeline_service, "_mark_fx_minutes", mark_spy)
        monkeypatch.setattr(pnl_timeline_service, "_event_fx_minutes", event_spy)
        monkeypatch.setattr(pnl_timeline_service, "_conversion_fx_minutes", conversion_spy)
        monkeypatch.setattr(pnl_timeline_service, "_timed_build_pnl_timeline", timeline_spy)

        await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            options=PnlSeriesReplayOptions(pointwise_exact_fx=True),
        )
        await build_wallet_pnl_series(
            repo,
            _W1,
            "live",
            _T0,
            _T0,
            "1m",
            _T0,
            options=PnlSeriesReplayOptions(pointwise_exact_fx=False),
        )

        mark_contexts = [call.args[2] for call in mark_spy.call_args_list]
        assert all(isinstance(context, _EventFxContext) for context in mark_contexts)
        assert [
            context.request_all_conversion_minutes
            for context in mark_contexts
            if isinstance(context, _EventFxContext)
        ] == [True, False]
        contexts = [call.args[2] for call in event_spy.call_args_list]
        assert all(isinstance(context, _EventFxContext) for context in contexts)
        assert [
            context.request_all_conversion_minutes
            for context in contexts
            if isinstance(context, _EventFxContext)
        ] == [True, False]
        assert len(conversion_spy.call_args_list) == 1
        conversion_context = conversion_spy.call_args_list[0].args[2]
        assert isinstance(conversion_context, _EventFxContext)
        assert conversion_context.request_all_conversion_minutes is True
        windows = [call.args[3] for call in timeline_spy.call_args_list]
        assert all(isinstance(window, TimelineWindow) for window in windows)
        assert [
            window.compensated_unrealized_fallback
            for window in windows
            if isinstance(window, TimelineWindow)
        ] == [True, False]

    async def test_anchor_derivation_keeps_event_fx_conversion_flag_disabled(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Keep activation-anchor FX-minute derivation unchanged under 5C.6.

        Given an unanchored wallet with a pre-activation foreign-fee execution and spies on
            _event_fx_minutes and _conversion_fx_minutes.
        When ensure_wallet_pnl_anchor derives and records the activation anchor.
        Then _event_fx_minutes receives request_all_conversion_minutes False and
            _conversion_fx_minutes is never called.
        """
        execution = _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.5, "EUR", shard_key="shard-a")
        repo = FakeRepo(
            executions=[execution],
            refs=[_ref(_I1, "BTC-USD", "USD")],
            candles=[_candle(_m(0), 110.0)],
            fx_rows=[_fx_row("EUR", "USD", 0, 1.25)],
            has_anchor=False,
        )
        event_spy = Mock(wraps=_event_fx_minutes)
        conversion_spy = Mock(wraps=_conversion_fx_minutes)
        monkeypatch.setattr(pnl_timeline_service, "_event_fx_minutes", event_spy)
        monkeypatch.setattr(pnl_timeline_service, "_conversion_fx_minutes", conversion_spy)

        await ensure_wallet_pnl_anchor(repo, _W1, "live", "USD", _m(1), _m(2))

        assert len(event_spy.call_args_list) == 1
        anchor_context = event_spy.call_args_list[0].args[2]
        assert isinstance(anchor_context, _EventFxContext)
        assert anchor_context.request_all_conversion_minutes is False
        assert conversion_spy.call_args_list == []

    async def test_pointwise_series_mark_latch_repro_is_chunk_width_independent(self) -> None:
        """Keep M2 complete after a snap-flat invalid fill across [M2, M2] and [M2, M3].

        Given a 1e-13 BTC buy at price 0 at M0 that snaps flat, a 1 BTC buy at EUR 100 at M1,
            a zero-size EUR-priced fill at M2+30s, BTC-EUR mark 105 at M2, and EUR/USD 1.25 at
            M1 and M2 (plus an isolated variant without the M2+30s fill).
        When build_wallet_pnl_series runs with pointwise_exact_fx=True over [M2, M2], [M2, M3],
            and the isolated [M2, M2] book.
        Then M2 is complete with no incompleteness reasons and $6.25 unrealized P&L in every
            read, and the isolated mark walk requests M2's FX candle directly.
        """
        dust_zero_price = _exec_row(_I1, 1, 0, "buy", 1e-13, 0.0, 0.0, "USD")
        valid_buy = _exec_row(_I1, 2, 1, "buy", 1.0, 100.0, 0.0, "USD")
        later_zero_size: PnlTimelineOpeningExecutionRow = {
            **_exec_row(_I1, 3, 2, "buy", 0.0, 100.0, 0.0, "USD"),
            "timestamp": _m(2) + timedelta(seconds=30),
        }
        refs = [_ref(_I1, "BTC-EUR", "EUR")]
        candles = [_candle(_m(1), 105.0, _I1), _candle(_m(2), 105.0, _I1)]
        fx_rows = [
            _fx_row("EUR", "USD", 1, 1.25),
            _fx_row("EUR", "USD", 2, 1.25),
            _fx_row("EUR", "USD", 3, 1.25),
        ]
        pointwise = PnlSeriesReplayOptions(pointwise_exact_fx=True)
        narrow_repo = FakeRepo(
            executions=[dust_zero_price, valid_buy, later_zero_size],
            refs=refs,
            candles=candles,
            fx_rows=fx_rows,
        )
        wide_repo = FakeRepo(
            executions=[dust_zero_price, valid_buy, later_zero_size],
            refs=refs,
            candles=candles,
            fx_rows=fx_rows,
        )
        narrow = await build_wallet_pnl_series(
            narrow_repo,
            _W1,
            "live",
            _m(2),
            _m(2),
            "1m",
            _m(3),
            options=pointwise,
        )
        wide = await build_wallet_pnl_series(
            wide_repo,
            _W1,
            "live",
            _m(2),
            _m(3),
            "1m",
            _m(3),
            options=pointwise,
        )
        assert narrow.points[0].valuation_status == "complete"
        assert narrow.points[0].incompleteness_reasons == ()
        assert narrow.points[0].unrealized_pnl == pytest.approx(6.25)
        assert narrow.points[0] == wide.points[0]

        mark_only_repo = FakeRepo(
            executions=[dust_zero_price, valid_buy],
            refs=refs,
            candles=[_candle(_m(1), 105.0, _I1)],
            fx_rows=[_fx_row("EUR", "USD", 1, 1.25), _fx_row("EUR", "USD", 2, 1.25)],
        )
        mark_only = await build_wallet_pnl_series(
            mark_only_repo,
            _W1,
            "live",
            _m(2),
            _m(2),
            "1m",
            _m(2),
            options=pointwise,
        )
        assert mark_only.points[0].valuation_status == "complete"
        assert mark_only.points[0].incompleteness_reasons == ()
        assert mark_only.points[0].unrealized_pnl == pytest.approx(6.25)
        requested_opens = {
            open_at for _, opens in mark_only_repo.fx_exact_minute_calls for open_at in opens
        }
        assert _m(1) in requested_opens

    async def test_pointwise_series_untrusted_provenance_fee_requests_exact_fx(self) -> None:
        """Convert foreign fees on price-provenance-untrusted fills during pointwise reads.

        Given a buy at M1 with a EUR 0.50 fee, no symbol ref (excluding the instrument from
            quote_by_instrument and trusted_replayed_rows), and exact EUR/USD 1.25 at M1.
        When build_wallet_pnl_series runs with pointwise_exact_fx=True over [M1, M1], with and
            without a same-minute EUR accrual.
        Then the FX read loads M1's candle open, M1 never carries fx_conversion_unproven, and
            its incompleteness reasons match the accrual-pinned run.
        """
        execution = _exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.5, "EUR")
        fx_rows = [_fx_row("EUR", "USD", 1, 1.25)]
        pointwise = PnlSeriesReplayOptions(pointwise_exact_fx=True)
        fee_only_repo = FakeRepo(executions=[execution], refs=[], fx_rows=fx_rows)
        accrual_repo = FakeRepo(
            executions=[execution],
            accruals=[_accrual_row(_I1, 1, 2.0, "EUR")],
            refs=[],
            fx_rows=fx_rows,
        )

        fee_only = await build_wallet_pnl_series(
            fee_only_repo,
            _W1,
            "live",
            _m(1),
            _m(1),
            "1m",
            _m(1),
            options=pointwise,
        )
        with_accrual = await build_wallet_pnl_series(
            accrual_repo,
            _W1,
            "live",
            _m(1),
            _m(1),
            "1m",
            _m(1),
            options=pointwise,
        )

        requested_opens = {
            open_at for _, opens in fee_only_repo.fx_exact_minute_calls for open_at in opens
        }
        assert _m(0) in requested_opens
        assert _reason_rows(fee_only.points[0]) == [
            ("execution_price_provenance_unproven", "untrusted", "instrument", _I1)
        ]
        expected_reasons = with_accrual.points[0].incompleteness_reasons
        assert fee_only.points[0].incompleteness_reasons == expected_reasons

    def test_flag_on_requirement_union_covers_every_conversion_site(self) -> None:
        """Cover all four service conversion sites under the 5C.6 requirement union.

        Given one constellation combining an untrusted-provenance row with a foreign fee, an
            invalid-price snap-flat fill followed by a valid position and a positive foreign
            mark, a zero-size foreign-priced fill, and a foreign accrual after an invalid fill.
        When building the expected (instrument, pair, minute) queries from the four conversion
            predicates and comparing them to the flag-on requirement union.
        Then _mark_fx_minutes union _event_fx_minutes union _conversion_fx_minutes covers every
            expected query, whereas the flag-off union omits all four 5C.6 edge cases.
        """
        bases = {_I1: "BTC", _I2: "BTC"}
        quotes = {_I1: "EUR", _I2: "EUR"}
        loaded_executions = [
            _exec_row(_I1, 1, 0, "buy", 1e-13, 0.0, 0.0, "USD"),
            _exec_row(_I1, 2, 1, "buy", 1.0, 100.0, 0.0, "USD"),
            _exec_row(_I2, 1, 3, "buy", 0.0, 95.0, 0.0, "USD"),
            _exec_row(_I2, 2, 4, "buy", -1.0, 0.0, 0.0, "USD"),
            _exec_row(_I3_5C6, 1, 6, "buy", 1.0, 120.0, 0.5, "GBP"),
        ]
        trusted_replayed_rows = [
            row for row in loaded_executions if row["instrument_public_id"] in quotes
        ]
        accruals = [_accrual_row(_I2, 5, 4.0, "CHF")]
        candles = [
            _candle(_m(-1), 102.0, _I1),
            _candle(_m(1), 105.0, _I1),
        ]
        event_queries = _expected_event_conversion_queries(
            loaded_executions,
            accruals,
            quotes,
            "USD",
        )
        mark_queries = _expected_nonflat_mark_queries(
            candles,
            loaded_executions,
            quotes,
            (_m(0), _m(6)),
            "USD",
        )
        expected_queries = event_queries | mark_queries
        assert expected_queries == {
            (_I1, ("EUR", "USD"), _m(1)),
            (_I1, ("EUR", "USD"), _m(2)),
            (_I2, ("EUR", "USD"), _m(3)),
            (_I2, ("CHF", "USD"), _m(5)),
            (_I3_5C6, ("GBP", "USD"), _m(6)),
        }

        flag_on = _EventFxContext(bases, quotes, "USD", request_all_conversion_minutes=True)
        flag_on_union = _merge_instrument_fx_minutes(
            _mark_fx_minutes(candles, loaded_executions, flag_on, _m(0), _m(6)),
            _merge_instrument_fx_minutes(
                _event_fx_minutes(trusted_replayed_rows, accruals, flag_on),
                _conversion_fx_minutes(loaded_executions, accruals, flag_on),
            ),
        )
        assert expected_queries <= _flatten_fx_requirements(flag_on_union)
        assert _flatten_fx_requirements(flag_on_union) == expected_queries

        flag_off = _EventFxContext(bases, quotes, "USD", request_all_conversion_minutes=False)
        flag_off_union = _merge_instrument_fx_minutes(
            _mark_fx_minutes(candles, loaded_executions, flag_off, _m(0), _m(6)),
            _event_fx_minutes(trusted_replayed_rows, accruals, flag_off),
        )
        assert _flatten_fx_requirements(flag_off_union) == {(_I1, ("EUR", "USD"), _m(1))}

    async def test_pointwise_5c6_cold_read_preserves_loaded_conversion_fx_for_deferred_execution(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Preserve master's loaded-row conversion union on cold 5C.6 reads with deferred fills.

        Given PNL_SAMPLE_CALC_VERSION == "5C.6", a wallet read over [M0, M3], and a deferred
            execution on I2 whose timestamp is M2 (inside [M0, M3]) while its effective_time
            is clamped to M4 (> to_time=M3) with a foreign EUR fee priced on walutomat at M2.
        When build_wallet_pnl_series runs a cold pointwise read over [M0, M3].
        Then _conversion_fx_minutes receives all loaded executions, M2 enters event FX and
            shadow requirements, walutomat is disclosed in rate_sources, M0..M1 are complete,
            and M2..M3 carry the exact master scope_order_regression withholding.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
        """
        assert PNL_SAMPLE_CALC_VERSION == "5C.6"
        repo = FakeRepo(
            executions=[
                _exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD", shard_key="s1"),
                _exec_row(_I1, 2, 1, "sell", 1.0, 100.0, 0.0, "USD", shard_key="s1"),
                _exec_row(
                    _I2, 1, 4, "buy", 1.0, 100.0, 0.0, "USD", exchange="kucoin", shard_key="s2"
                ),
                _exec_row(
                    _I2, 2, 2, "buy", 1.0, 100.0, 1.0, "EUR", exchange="kucoin", shard_key="s2"
                ),
            ],
            refs=[
                _ref(_I1, "BTC-EUR", "EUR"),
                _ref(_I2, "BTC-USD", "USD", exchange="kucoin"),
            ],
            candles=[_candle(_m(minute), 100.0, _I1) for minute in range(-1, 4)],
            fx_rows=[
                _fx_row("EUR", "USD", 0, 1.25),
                _fx_row("EUR", "USD", 1, 1.25),
                _fx_row("EUR", "USD", 2, 1.30, exchange="walutomat"),
            ],
        )
        conversion_spy = Mock(wraps=_conversion_fx_minutes)
        observed_event_reqs: list[dict[str, dict[tuple[str, str], set[datetime]]]] = []
        original_load_fx = pnl_timeline_service._load_wallet_series_fx

        async def spy_load_fx(
            repo_arg: FakeRepo,
            request: pnl_timeline_service._FxRequest,
            options_arg: PnlSeriesReplayOptions,
            policy_arg: PnlSeriesReadPolicy,
        ) -> pnl_timeline_service._SeriesFxEvidence:
            """Record event FX requirements requested by the cold 5C.6 read."""
            observed_event_reqs.append(
                {
                    inst: {pair: set(mins) for pair, mins in pairs.items()}
                    for inst, pairs in request.event_requirements.items()
                }
            )
            return await original_load_fx(repo_arg, request, options_arg, policy_arg)

        monkeypatch.setattr(pnl_timeline_service, "_conversion_fx_minutes", conversion_spy)
        monkeypatch.setattr(pnl_timeline_service, "_load_wallet_series_fx", spy_load_fx)
        shadow_ctx = FxShadowPinContext(calculation_version="5C.6", evaluations=[])
        with activate_fx_shadow_context(shadow_ctx):
            result = await build_wallet_pnl_series(
                repo,
                _W1,
                "live",
                _m(0),
                _m(3),
                "1m",
                _m(6),
                options=PnlSeriesReplayOptions(pointwise_exact_fx=True),
            )
        assert len(conversion_spy.call_args_list) == 1
        assert len(conversion_spy.call_args_list[0].args[0]) == 4
        assert _m(2) in observed_event_reqs[0].get(_I2, {}).get(("EUR", "USD"), set())
        assert any(
            ev.scope_kind == "shared_pair"
            and _m(2) in ev.event_minutes
            and _m(2) in ev.required_minutes
            for ev in shadow_ctx.evaluations
        )
        assert "walutomat" in {source.exchange for source in result.rate_sources}
        assert [point.valuation_status for point in result.points] == [
            "complete",
            "complete",
            "incomplete",
            "incomplete",
        ]
        assert [point.realized_pnl for point in result.points] == [0.0, 0.0, None, None]
        assert [
            tuple(entry.reason for entry in point.incompleteness_reasons) for point in result.points
        ] == [(), (), ("scope_order_regression",), ("scope_order_regression",)]


@pytest.mark.parametrize("keeper_missing", [False, True])
async def test_public_read_policy_threads_to_window_and_preserves_disclosure(
    monkeypatch: pytest.MonkeyPatch,
    keeper_missing: bool,
) -> None:
    """Thread ``public_read`` into ``TimelineWindow`` and keep disclosure across display decoration.

    Given: A valid seeded scope and a stubbed pure timeline returning one adjusted
        ``PnlTimelinePoint`` with both instrument and attribution absorber metadata.
    When: A public series is read with or without a keeper fill missing from the ledger.
    Then: The window receives the public policy and preserves adjustment disclosures on
        valued points. Points at or after the omitted keeper fill are withheld.
    """
    seen_windows: list[TimelineWindow] = []
    adjusted_point = PnlTimelinePoint(
        point_time=_m(0),
        realized_pnl=-0.07997460753815056,
        fee_pnl=0.0,
        accrual_pnl=0.0,
        unrealized_pnl=0.0,
        net_pnl=-0.07997460753815056,
        valuation_status="complete",
        incompleteness_reasons=(),
        per_instrument=(),
        attribution=(),
        total_rounding_adjusted=True,
        total_deviation_ulps=1.85,
        absorber_deviation_ulps=1.77,
        instrument_absorber_id=_I1,
        attribution_absorber_key=("manual", None),
    )

    def fake_build(
        executions: object,
        accruals: object,
        marks: object,
        window: TimelineWindow,
        **_kwargs: object,
    ) -> PnlTimelineResult:
        """Capture the forwarded window and return the adjusted point fixture."""
        del executions, accruals, marks
        seen_windows.append(window)
        return PnlTimelineResult(
            points=(adjusted_point, replace(adjusted_point, point_time=_m(1))),
            granularity=window.granularity,
            valuation_ccy=window.valuation_ccy,
        )

    monkeypatch.setattr(pnl_timeline_service, "_timed_build_pnl_timeline", fake_build)
    keeper_gap = AsyncMock(return_value=_m(1) if keeper_missing else None)
    monkeypatch.setattr(pnl_timeline_service, "first_keeper_pnl_gap", keeper_gap)
    repo = FakeRepo(executions=[_exec_row(_I1, 1, 0, "buy", 1.0, 100.0, 0.0, "USD")])
    result = await build_wallet_pnl_series(
        cast(Repository, repo),
        _W1,
        "live",
        _m(0),
        _m(1),
        "1m",
        _m(1),
        policy=PnlSeriesReadPolicy(allow_anchor_creation=False, public_read=True),
    )
    assert len(seen_windows) == 1
    assert seen_windows[0].public_read is True
    keeper_gap.assert_awaited_once_with(repo, _W1, _EMPTY_ANCHOR_T0, _m(1), _m(1))
    assert result.points[0] == adjusted_point
    last = result.points[1]
    if keeper_missing:
        assert last.valuation_status == "incomplete"
        assert last.net_pnl is None
        assert last.realized_pnl is None
        assert [entry.reason for entry in last.incompleteness_reasons] == ["fill_evidence_gap"]
    else:
        assert last == replace(adjusted_point, point_time=_m(1))
