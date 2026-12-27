"""Tests for the pure P&L timeline series builder (Phase 5A core).

Exercises :func:`build_pnl_timeline` across the soundness contract: the shared
average-cost replay (realized decomposition), the separate fee and accrual
components with their expense / holder-pays signs, anchor seeding with the
shard-aware t0 rebase guard, honest-incomplete valuation on missing marks and
unknown seeded entries, the event-time regression shadow guard, the flow/stock
downsampling reduction, and the degenerate empty and invalid-granularity edges.
"""

import math
import sys
from collections.abc import Iterable
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from unittest.mock import patch

import pytest

from snapper.api.schemas.pnl_timeline import PnlIncompletenessReasonData
from snapper.application.portfolio import pnl_faithful_recovery
from snapper.application.portfolio import pnl_timeline
from snapper.application.portfolio.average_cost import FLAT_EPSILON
from snapper.application.portfolio.exact_sum import ExactSum
from snapper.application.portfolio.exact_sum import exact_units_of
from snapper.application.portfolio.exact_sum import faithful_roundings
from snapper.application.portfolio.exact_sum import project_units
from snapper.application.portfolio.pnl_adjusted_total import AdjustedFlowProjection
from snapper.application.portfolio.pnl_faithful_recovery import FaithfulRecoveryBudget
from snapper.application.portfolio.pnl_opening_checkpoint import checkpoint_from_json
from snapper.application.portfolio.pnl_opening_checkpoint import checkpoint_to_json
from snapper.application.portfolio.pnl_timeline import AttributionKey
from snapper.application.portfolio.pnl_timeline import MarkMap
from snapper.application.portfolio.pnl_timeline import OpeningPool
from snapper.application.portfolio.pnl_timeline import OpeningPoolValuation
from snapper.application.portfolio.pnl_timeline import PnlCarriedInput
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReason
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReasonEntry
from snapper.application.portfolio.pnl_timeline import PnlInstrumentContribution
from snapper.application.portfolio.pnl_timeline import PnlTimelinePoint
from snapper.application.portfolio.pnl_timeline import TimelineAccrual
from snapper.application.portfolio.pnl_timeline import TimelineExecution
from snapper.application.portfolio.pnl_timeline import TimelineExecutionLineage
from snapper.application.portfolio.pnl_timeline import TimelineOpening
from snapper.application.portfolio.pnl_timeline import TimelineOpeningDerivation
from snapper.application.portfolio.pnl_timeline import TimelineWindow
from snapper.application.portfolio.pnl_timeline import _allocate_by_weights
from snapper.application.portfolio.pnl_timeline import _ExactCumulatives
from snapper.application.portfolio.pnl_timeline import _PointCumulatives
from snapper.application.portfolio.pnl_timeline import _PointValuationContext
from snapper.application.portfolio.pnl_timeline import _Pool
from snapper.application.portfolio.pnl_timeline import _prepare_executions
from snapper.application.portfolio.pnl_timeline import _published_flow_family
from snapper.application.portfolio.pnl_timeline import _PublishedFlowFamily
from snapper.application.portfolio.pnl_timeline import _reconcile_weights
from snapper.application.portfolio.pnl_timeline import _regression_shadow_deltas
from snapper.application.portfolio.pnl_timeline import _regression_shadow_trigger_changes
from snapper.application.portfolio.pnl_timeline import _RegressionShadow
from snapper.application.portfolio.pnl_timeline import _valuation_pool_index
from snapper.application.portfolio.pnl_timeline import _value_point
from snapper.application.portfolio.pnl_timeline import _values_with_residue
from snapper.application.portfolio.pnl_timeline import build_pnl_timeline
from snapper.application.portfolio.pnl_timeline import canonical_incompleteness_reasons
from snapper.application.portfolio.pnl_timeline import derive_timeline_opening

_T0 = datetime(2026, 7, 20, 10, 0, tzinfo=UTC)


def _m(minute: int) -> datetime:
    """Return the grid minute ``_T0 + minute``."""
    return _T0 + timedelta(minutes=minute)


def _empty_exact_cumulatives() -> _ExactCumulatives:
    """Return one empty exact flow family for hand-built point contexts."""
    return _ExactCumulatives(by_instrument={}, by_attribution={}, total=ExactSum())


def _exec(
    instrument: str,
    scope: int,
    minute: int,
    side: str,
    size: float,
    price: float,
    fee: float = 0.0,
    exchange: str = "kraken",
    position_delta: float | None = None,
    shard_key: str | None = None,
) -> TimelineExecution:
    """Build one timeline execution at the given grid minute."""
    resolved_position_delta = (
        position_delta if position_delta is not None else size if side == "buy" else -size
    )
    return TimelineExecution(
        instrument_public_id=instrument,
        shard_key=shard_key or f"shard-{instrument}",
        exchange=exchange,
        scope_sequence=scope,
        event_time=_m(minute),
        side=side,
        size=size,
        position_delta=resolved_position_delta,
        price=price,
        fee=fee,
        fee_asset="USD",
        order_public_id=f"order-{instrument}-{scope}",
    )


def _opening_pool(
    instrument: str,
    position_qty: float,
    entry_price: float | None,
    *,
    shard_key: str | None = None,
    exchange: str = "kraken",
) -> OpeningPool:
    """Build one stable opening shard seed."""
    return OpeningPool(
        instrument_public_id=instrument,
        shard_key=shard_key or f"shard-{instrument}",
        exchange=exchange,
        position_qty=position_qty,
        entry_price=entry_price,
    )


def _window(
    from_minute: int = 0,
    to_minute: int = 5,
    granularity: str = "1m",
) -> TimelineWindow:
    """Build a valuation window spanning the given grid minutes."""
    return TimelineWindow(
        from_time=_m(from_minute),
        to_time=_m(to_minute),
        granularity=granularity,
        valuation_ccy="USD",
    )


def _assert_exact_attribution_sums(point: PnlTimelinePoint) -> None:
    """Assert exact instrument/attribution sums and the direct public net identity."""
    instrument_realized = [contribution.realized_pnl for contribution in point.per_instrument]
    instrument_fees = [contribution.fee_pnl for contribution in point.per_instrument]
    instrument_accruals = [contribution.accrual_pnl for contribution in point.per_instrument]
    instrument_unrealized = [contribution.unrealized_pnl for contribution in point.per_instrument]
    realized = [contribution.realized_pnl for contribution in point.attribution]
    fees = [contribution.fee_pnl for contribution in point.attribution]
    accruals = [contribution.accrual_pnl for contribution in point.attribution]
    unrealized = [contribution.unrealized_pnl for contribution in point.attribution]
    assert None not in instrument_realized
    assert None not in instrument_fees
    assert None not in instrument_accruals
    assert None not in instrument_unrealized
    assert None not in realized
    assert None not in fees
    assert None not in accruals
    assert None not in unrealized
    assert sum(value for value in instrument_realized if value is not None) == point.realized_pnl
    assert sum(value for value in instrument_fees if value is not None) == point.fee_pnl
    assert sum(value for value in instrument_accruals if value is not None) == point.accrual_pnl
    assert (
        sum(value for value in instrument_unrealized if value is not None) == point.unrealized_pnl
    )
    assert sum(value for value in realized if value is not None) == point.realized_pnl
    assert sum(value for value in fees if value is not None) == point.fee_pnl
    assert sum(value for value in accruals if value is not None) == point.accrual_pnl
    assert sum(value for value in unrealized if value is not None) == point.unrealized_pnl
    assert point.net_pnl == (
        point.realized_pnl + point.fee_pnl + point.accrual_pnl + point.unrealized_pnl
    )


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


class TestMachineReadableIncompletenessReasons:
    """Pin causal threading, canonical form, and reason/status equivalence."""

    def test_domain_rejects_both_status_reason_mismatches(self) -> None:
        """Complete-with-reason and incomplete-without-reason both fail loudly."""
        reason = PnlIncompletenessReasonEntry(
            reason="before_activation",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )
        point_time = _m(0)
        with pytest.raises(ValueError, match="complete point cannot carry"):
            PnlTimelinePoint(
                point_time=point_time,
                realized_pnl=None,
                fee_pnl=None,
                accrual_pnl=None,
                unrealized_pnl=None,
                net_pnl=None,
                valuation_status="complete",
                incompleteness_reasons=(reason,),
                per_instrument=(),
                attribution=(),
            )
        with pytest.raises(ValueError, match="incomplete point must carry"):
            PnlTimelinePoint(
                point_time=point_time,
                realized_pnl=None,
                fee_pnl=None,
                accrual_pnl=None,
                unrealized_pnl=None,
                net_pnl=None,
                valuation_status="incomplete",
                incompleteness_reasons=(),
                per_instrument=(),
                attribution=(),
            )

    def test_domain_rejects_noncanonical_and_instrumentless_reasons(self) -> None:
        """Instrument scope needs identity and point reasons must be sorted and unique."""
        with pytest.raises(ValueError, match="requires a triggering instrument"):
            PnlIncompletenessReasonEntry(
                reason="mark_unavailable",
                withholding_tier="mark_incomplete",
                withholding_scope="instrument",
                trigger_instrument_public_id=None,
            )
        first = PnlIncompletenessReasonEntry(
            reason="execution_size_invalid",
            withholding_tier="untrusted",
            withholding_scope="instrument",
            trigger_instrument_public_id="I2",
        )
        second = PnlIncompletenessReasonEntry(
            reason="before_activation",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )
        third = PnlIncompletenessReasonEntry(
            reason="fx_conversion_unproven",
            withholding_tier="untrusted",
            withholding_scope="instrument",
            trigger_instrument_public_id="I1",
        )
        fourth = PnlIncompletenessReasonEntry(
            reason="mark_unavailable",
            withholding_tier="mark_incomplete",
            withholding_scope="instrument",
            trigger_instrument_public_id="I1",
        )
        fifth = PnlIncompletenessReasonEntry(
            reason="execution_price_invalid",
            withholding_tier="mark_incomplete",
            withholding_scope="instrument",
            trigger_instrument_public_id="I1",
        )
        point_time = _m(0)
        with pytest.raises(ValueError, match="deduplicated and sorted"):
            PnlTimelinePoint(
                point_time=point_time,
                realized_pnl=None,
                fee_pnl=None,
                accrual_pnl=None,
                unrealized_pnl=None,
                net_pnl=None,
                valuation_status="incomplete",
                incompleteness_reasons=(first, second, first),
                per_instrument=(),
                attribution=(),
            )
        assert canonical_incompleteness_reasons((first, third, fourth, second, fifth, first)) == (
            second,
            fifth,
            fourth,
            third,
            first,
        )

    def test_instrument_reconciliation_reason_is_shared_with_api_schema(self) -> None:
        """The new global reason belongs to both domain and transport contracts."""
        domain = PnlIncompletenessReasonEntry(
            reason="instrument_reconciliation_failed",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )
        transport = PnlIncompletenessReasonData(
            reason=domain.reason,
            withholding_tier=domain.withholding_tier,
            withholding_scope=domain.withholding_scope,
            trigger_instrument_public_id=domain.trigger_instrument_public_id,
        )
        assert canonical_incompleteness_reasons((domain,)) == (domain,)
        assert transport.reason == "instrument_reconciliation_failed"

    def test_mark_and_untrusted_instruments_coexist_without_precedence(self) -> None:
        """A missing mark on A and invalid close on B remain two causal entries."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            _exec("I2", 2, 0, "buy", 1.0, 50.0),
            _exec("I2", 3, 1, "sell", 1.0, float("nan")),
        )
        point = build_pnl_timeline(executions, (), {}, _window(1, 1)).points[0]
        assert _reason_rows(point) == [
            ("mark_unavailable", "mark_incomplete", "instrument", "I1"),
            ("execution_price_invalid", "untrusted", "instrument", "I2"),
        ]
        first, second = point.per_instrument
        assert first.instrument_public_id == "I1"
        assert first.realized_pnl == 0.0
        assert first.unrealized_pnl is None
        assert second.instrument_public_id == "I2"
        assert second.realized_pnl is None

    def test_invalid_close_preserves_distinct_preexisting_basis_cause(self) -> None:
        """A direct bad close does not erase an earlier FX-unprovable entry basis."""
        opening = TimelineExecution(
            instrument_public_id="I1",
            shard_key="shard-I1",
            exchange="kraken",
            scope_sequence=1,
            event_time=_m(0),
            side="buy",
            size=1.0,
            position_delta=1.0,
            price=float("nan"),
            fee=0.0,
            fee_asset="USD",
            order_public_id="order-I1-1",
            price_incompleteness_reason="fx_conversion_unproven",
        )
        closing = _exec("I1", 2, 1, "sell", 1.0, float("nan"))
        result = build_pnl_timeline(
            (opening, closing),
            (),
            {("I1", _m(0)): 100.0},
            _window(0, 1),
        )
        assert _reason_rows(result.points[0]) == [
            ("fx_conversion_unproven", "mark_incomplete", "instrument", "I1")
        ]
        assert _reason_rows(result.points[1]) == [
            ("execution_price_invalid", "untrusted", "instrument", "I1"),
            ("fx_conversion_unproven", "untrusted", "instrument", "I1"),
        ]

    def test_valid_close_of_bad_basis_reports_only_the_root_cause(self) -> None:
        """Synthetic NaN realization cannot create a derivative cumulative reason."""
        opening = TimelineExecution(
            instrument_public_id="I1",
            shard_key="shard-I1",
            exchange="kraken",
            scope_sequence=1,
            event_time=_m(0),
            side="buy",
            size=1.0,
            position_delta=1.0,
            price=float("nan"),
            fee=0.0,
            fee_asset="USD",
            order_public_id="order-I1-1",
            price_incompleteness_reason="fx_conversion_unproven",
        )
        closing = _exec("I1", 2, 1, "sell", 1.0, 110.0)
        point = build_pnl_timeline((opening, closing), (), {}, _window(1, 1)).points[0]
        assert _reason_rows(point) == [("fx_conversion_unproven", "untrusted", "instrument", "I1")]

    def test_global_early_return_keeps_latched_instrument_cause(self) -> None:
        """A regression shadow retains an independently established size cause."""
        executions = (
            _exec("I2", 1, 0, "buy", -1.0, 100.0),
            _exec("I1", 2, 3, "buy", 1.0, 100.0),
            _exec("I1", 3, 1, "buy", 1.0, 100.0),
        )
        point = build_pnl_timeline(executions, (), {}, _window(1, 1)).points[0]
        assert _reason_rows(point) == [
            ("scope_order_regression", "untrusted", "global", "I1"),
            ("execution_size_invalid", "untrusted", "instrument", "I2"),
        ]

    def test_downsampling_keeps_only_endpoint_reasons(self) -> None:
        """A hidden missing-mark minute cannot contaminate a complete endpoint."""
        execution = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        marks: MarkMap = {
            ("I1", _m(1)): 101.0,
            ("I1", _m(2)): 102.0,
            ("I1", _m(3)): 103.0,
            ("I1", _m(4)): 104.0,
        }
        raw = build_pnl_timeline((execution,), (), marks, _window(0, 4))
        sampled = build_pnl_timeline((execution,), (), marks, _window(0, 4, "5m"))
        assert _reason_rows(raw.points[0]) == [
            ("mark_unavailable", "mark_incomplete", "instrument", "I1")
        ]
        assert raw.points[4].valuation_status == "complete"
        assert raw.points[4].incompleteness_reasons == ()
        assert sampled.points == (raw.points[4],)

    @pytest.mark.parametrize(
        ("granularity", "endpoints"),
        [("5m", [*range(4, 90, 5), 90]), ("1h", [59, 90]), ("1d", [90])],
    )
    def test_coarse_series_equals_the_minute_series_and_values_only_endpoints(
        self,
        monkeypatch: pytest.MonkeyPatch,
        granularity: str,
        endpoints: list[int],
    ) -> None:
        """Reaching an endpoint without valuing the minutes before it changes nothing.

        Given: Fills, accruals and an order regression between the endpoints,
        When: The same window is built per minute and at a coarse interval,
        Then: Every endpoint is identical and no other minute was valued.
        """
        executions = (
            _exec("I1", 1, 1, "buy", 2.0, 100.0, fee=0.3),
            _exec("I1", 2, 31, "sell", 0.5, 104.0, fee=0.1),
            _exec("I1", 3, 57, "sell", 0.5, 103.0, fee=0.1),
            _exec("I1", 4, 52, "buy", 0.25, 101.0, fee=0.1),
            _exec("I2", 5, 62, "buy", 1.0, 50.0, fee=0.2),
        )
        accruals = (TimelineAccrual("I1", _m(33), -0.7), TimelineAccrual("I2", _m(71), 0.4))
        marks: MarkMap = {
            (instrument, _m(minute)): price + minute / 10
            for instrument, price in (("I1", 100.0), ("I2", 50.0))
            for minute in range(91)
        }
        raw = build_pnl_timeline(executions, accruals, marks, _window(0, 90))
        valued: list[datetime] = []
        value_point = pnl_timeline._value_point

        def record_value_point(context: _PointValuationContext) -> PnlTimelinePoint:
            """Record each valued minute and delegate to the real valuation."""
            valued.append(context.point_time)
            return value_point(context)

        monkeypatch.setattr(pnl_timeline, "_value_point", record_value_point)
        coarse = build_pnl_timeline(executions, accruals, marks, _window(0, 90, granularity))

        assert coarse.points == tuple(raw.points[index] for index in endpoints)
        assert valued == [_m(index) for index in endpoints]

    def test_unstamped_unavailable_basis_fails_loudly(self) -> None:
        """A future basis path cannot silently invent a fallback reason."""
        unstamped_basis_context = _PointValuationContext(
            point_time=_m(0),
            pools={
                ("I1", "shard-I1"): _Pool(
                    position_qty=1.0,
                    entry_price=None,
                )
            },
            pool_index={"I1": (("I1", "shard-I1"),)},
            weights_by_pool={},
            marks={("I1", _m(0)): 100.0},
            seen=["I1"],
            attribution_seen=[],
            cumulatives=_PointCumulatives(
                realized_by_instrument={},
                fee_by_instrument={},
                accrual_by_instrument={},
                realized_by_attribution={},
                fee_by_attribution={},
                accrual_by_attribution={},
                realized_total=0.0,
                fee_total=0.0,
                accrual_total=0.0,
                realized_exact=_empty_exact_cumulatives(),
                fee_exact=_empty_exact_cumulatives(),
                accrual_exact=_empty_exact_cumulatives(),
            ),
            activation_time=None,
            global_reasons=(),
            untrusted_reasons_by_instrument={},
            basis_reasons_by_pool={},
            mark_incompleteness_reasons={},
            mark_carried_inputs={},
            carried_event_inputs=(),
        )
        with pytest.raises(ValueError, match="requires a stamped causal reason"):
            _value_point(unstamped_basis_context)


class TestAttribution:
    """Prove composite origin/strategy allocation and fail-closed lineage."""

    def _faithful_fee_fixture(
        self,
    ) -> tuple[tuple[TimelineExecution, ...], dict[str, TimelineExecutionLineage]]:
        """Return six exact fee deltas with manual, plan and system ownership."""
        unit = math.ulp(20.0)
        deltas = (32.0, 0.875 * unit, 120.0, 1.875 * unit, -132.0, 2.875 * unit)
        executions = tuple(
            _exec("I1", index, index - 7, "buy", 0.0, 100.0, fee=-delta)
            for index, delta in enumerate(deltas, start=1)
        )
        owners = (
            TimelineExecutionLineage("rest", None, None, "live", None),
            TimelineExecutionLineage("strategy", "plan-1", "signal-1", "live", "dca"),
            TimelineExecutionLineage("strategy", None, "signal-2", "live", "rebalance"),
        )
        return executions, {
            execution.order_public_id: owners[index // 2]
            for index, execution in enumerate(executions)
        }

    @pytest.mark.parametrize("granularity", ["1m", "5m", "1h", "1d"])
    def test_faithful_multi_bucket_fee_split_publishes_every_endpoint(
        self, granularity: str
    ) -> None:
        """Publish a coherent multi-bucket split through every downsampling endpoint.

        Given: Three exact buckets whose faithful split moves two buckets,
        When: The complete 24-hour timeline is built and downsampled,
        Then: Every published point preserves the same total and ownership.

        Each bucket has two faithful choices, but no single-bucket adjustment
        reaches either faithful total. Both dimensions must choose the same
        total, including endpoints selected by downsampling.
        """
        executions, lineage = self._faithful_fee_fixture()

        result = build_pnl_timeline(
            executions, (), {}, _window(0, 1440, granularity), lineage=lineage
        )

        assert result.points[-1].point_time == _m(1440)
        for point in result.points:
            assert point.valuation_status == "complete"
            assert point.fee_pnl == 20.00000000000002
            assert [(bucket.origin, bucket.strategy_name) for bucket in point.attribution] == [
                ("manual", None),
                ("plan", "dca"),
                ("system", "rebalance"),
            ]
            assert {
                (bucket.origin, bucket.strategy_name): bucket.fee_pnl
                for bucket in point.attribution
            } == {
                ("manual", None): 32.00000000000001,
                ("plan", "dca"): 120.00000000000001,
                ("system", "rebalance"): -132.0,
            }
            _assert_exact_attribution_sums(point)

    @pytest.mark.parametrize("granularity", ["1m", "5m"])
    def test_partial_budget_retains_the_same_legacy_reason_at_idle_endpoints(
        self, monkeypatch: pytest.MonkeyPatch, granularity: str
    ) -> None:
        """Retain historical refusal after an interrupted paired search.

        Given: A Class W family with only 21 of its required 22 visits,
        When: Idle raw points and a downsampled endpoint repeat the same state,
        Then: Every refusal has the same legacy reason and no partial publication.
        """

        def budget_factory() -> FaithfulRecoveryBudget:
            """Give this build an allowance below its first successful split."""
            return FaithfulRecoveryBudget(21)

        monkeypatch.setattr(pnl_timeline, "FaithfulRecoveryBudget", budget_factory)
        executions, lineage = self._faithful_fee_fixture()
        result = build_pnl_timeline(executions, (), {}, _window(0, 5, granularity), lineage=lineage)
        assert result.points[-1].point_time == _m(5)
        for point in result.points:
            assert point.valuation_status == "incomplete"
            assert _reason_rows(point) == [
                ("attribution_sum_unrepresentable", "untrusted", "global", None)
            ]

    def test_legacy_success_remains_available_after_recovery_exhaustion(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep successful historical passes independent of recovery allowance.

        Given: An initially unrecoverable family and a zero recovery allowance,
        When: A later ordinary fee makes a historical absorber pass succeed,
        Then: That later point publishes with its original faithful total.
        """

        def budget_factory() -> FaithfulRecoveryBudget:
            """Disable only the new search, preserving historical publication."""
            return FaithfulRecoveryBudget(0)

        monkeypatch.setattr(pnl_timeline, "FaithfulRecoveryBudget", budget_factory)
        executions, lineage = self._faithful_fee_fixture()
        later = _exec("I1", 7, 1, "buy", 0.0, 100.0, fee=0.875 * math.ulp(20.0))
        lineage[later.order_public_id] = TimelineExecutionLineage("rest", None, None, "live", None)
        result = build_pnl_timeline((*executions, later), (), {}, _window(0, 1), lineage=lineage)
        assert result.points[0].valuation_status == "incomplete"
        assert result.points[1].valuation_status == "complete"
        assert result.points[1].fee_pnl == 20.0 + 4 * math.ulp(20.0)
        _assert_exact_attribution_sums(result.points[1])

    def test_per_point_allowance_matches_a_separately_replayed_minute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep the same recovery opportunity at each sampled minute.

        Given: Two distinct fee states that each require the full allowance,
        When: A built series values both minutes or starts directly at the second,
        Then: Per-point recovery yields identical second points, and a public
            request still shares its single allowance across the two minutes.
        """

        def budget_factory() -> FaithfulRecoveryBudget:
            """Allow exactly one completed family search."""
            return FaithfulRecoveryBudget(22)

        monkeypatch.setattr(pnl_timeline, "FaithfulRecoveryBudget", budget_factory)
        first, lineage = self._faithful_fee_fixture()
        second = tuple(
            replace(
                execution,
                event_time=_m(1),
                scope_sequence=execution.scope_sequence + len(first),
                order_public_id=f"later-{execution.order_public_id}",
            )
            for execution in first
        )
        lineage.update(
            {
                later.order_public_id: lineage[earlier.order_public_id]
                for earlier, later in zip(first, second, strict=True)
            }
        )
        executions = (*first, *second)
        default_window = _window(0, 1)
        pointwise_window = replace(default_window, recovery_budget_per_point=True)
        public = build_pnl_timeline(executions, (), {}, default_window, lineage=lineage)
        wide = build_pnl_timeline(executions, (), {}, pointwise_window, lineage=lineage)
        resumed = build_pnl_timeline(
            executions, (), {}, replace(pointwise_window, from_time=_m(1)), lineage=lineage
        )

        assert [point.valuation_status for point in public.points] == ["complete", "incomplete"]
        assert [point.valuation_status for point in wide.points] == ["complete", "complete"]
        assert wide.points[1:] == resumed.points

    def _lineage(self) -> dict[str, TimelineExecutionLineage]:
        """Return manual, system, and non-manual plan lineage for one cycle."""
        return {
            "order-I1-1": TimelineExecutionLineage(
                source_surface="rest",
                plan_public_id="manual-once-plan",
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
            "order-I1-2": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id=None,
                signal_public_id="signal-1",
                origin="live",
                strategy_name="momentum",
            ),
            "order-I1-3": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id="plan-1",
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
            "order-I1-4": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id="plan-1",
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
        }

    def _cycle(self) -> tuple[TimelineExecution, ...]:
        """Return a mixed-origin add, reduce, flip, and full-close cycle."""
        return (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=0.1),
            _exec("I1", 2, 1, "buy", 2.0, 110.0, fee=0.2),
            _exec("I1", 3, 2, "sell", 1.0, 120.0, fee=0.3),
            replace(_exec("I1", 4, 3, "sell", 3.0, 125.0, fee=0.7), spot_financing="margin"),
            _exec("I1", 5, 4, "buy", 1.0, 115.0, fee=0.2),
        )

    def test_manual_once_precedes_its_plan_and_signal_uses_strategy_name(self) -> None:
        """REST manual_once stays manual while a signal fill is system-labelled."""
        marks: MarkMap = {
            ("I1", _m(0)): 100.0,
            ("I1", _m(1)): 110.0,
            ("I1", _m(2)): 120.0,
            ("I1", _m(3)): 120.0,
        }
        accruals = (TimelineAccrual("I1", _m(1) + timedelta(seconds=30), 0.1),)
        result = build_pnl_timeline(
            self._cycle(), accruals, marks, _window(0, 4), lineage=self._lineage()
        )
        opening_buckets = result.points[0].attribution
        assert [(bucket.origin, bucket.strategy_name) for bucket in opening_buckets] == [
            ("manual", None)
        ]
        second_buckets = result.points[1].attribution
        assert ("manual", None) in {
            (bucket.origin, bucket.strategy_name) for bucket in second_buckets
        }
        assert ("system", "momentum") in {
            (bucket.origin, bucket.strategy_name) for bucket in second_buckets
        }

    def test_reduce_flip_and_full_close_allocate_and_sum_exactly(self) -> None:
        """Every flow and stock sums exactly after reduction, flip, and close."""
        marks: MarkMap = {
            ("I1", _m(0)): 100.0,
            ("I1", _m(1)): 110.0,
            ("I1", _m(2)): 120.0,
            ("I1", _m(3)): 120.0,
        }
        accruals = (TimelineAccrual("I1", _m(1) + timedelta(seconds=30), 0.1),)
        result = build_pnl_timeline(
            self._cycle(), accruals, marks, _window(0, 4), lineage=self._lineage()
        )
        reduced = result.points[2]
        flipped = result.points[3]
        closed = result.points[4]
        for point in (reduced, flipped, closed):
            _assert_exact_attribution_sums(point)
        reduced_plan = next(bucket for bucket in reduced.attribution if bucket.origin == "plan")
        assert reduced_plan.realized_pnl == 0.0
        assert reduced_plan.fee_pnl == 0.0
        flipped_plan = next(bucket for bucket in flipped.attribution if bucket.origin == "plan")
        assert flipped_plan.unrealized_pnl == pytest.approx(5.0)
        assert flipped_plan.fee_pnl == pytest.approx(-0.7 / 3.0)
        assert closed.unrealized_pnl == 0.0
        assert all(bucket.unrealized_pnl == 0.0 for bucket in closed.attribution)
        assert ("unattributed", None) in {
            (bucket.origin, bucket.strategy_name) for bucket in closed.attribution
        }

    def test_base_fee_flip_allocates_fee_by_net_position_delta(self) -> None:
        """A base-fee flip allocates its fee across the net closed and opened legs.

        Given: A manual one-unit long and a system SELL whose gross 1.5 units
            plus 0.1 base fee produce a negative 1.6-unit position delta,
        When: the fill flips the pool into a 0.6-unit short,
        Then: fee attribution uses the net delta without overallocating the close.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            replace(
                _exec(
                    "I1",
                    2,
                    1,
                    "sell",
                    1.5,
                    110.0,
                    fee=0.1,
                    position_delta=-1.6,
                ),
                spot_financing="margin",
            ),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage(
                source_surface="rest",
                plan_public_id=None,
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
            "order-I1-2": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id=None,
                signal_public_id="signal-flip",
                origin="live",
                strategy_name="flip-strategy",
            ),
        }
        point = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(1)): 111.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert buckets[("manual", None)].fee_pnl == pytest.approx(-0.0625)
        assert buckets[("system", "flip-strategy")].fee_pnl == pytest.approx(-0.0375)
        assert point.fee_pnl == pytest.approx(-0.1)
        assert point.unrealized_pnl == pytest.approx(-0.6)
        _assert_exact_attribution_sums(point)

    def test_missing_unknown_and_replay_lineage_are_unattributed(self) -> None:
        """A plan id alone, absent row, and replay provenance never get guessed."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            _exec("I2", 2, 0, "buy", 1.0, 100.0),
            _exec("I3", 3, 0, "buy", 1.0, 100.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage(
                source_surface=None,
                plan_public_id="plan-alone",
                signal_public_id="signal-unknown-source",
                origin="live",
                strategy_name="linked-only",
            ),
            "order-I2-2": TimelineExecutionLineage(
                source_surface="rest",
                plan_public_id="manual-plan",
                signal_public_id="signal-replay",
                origin="replay",
                strategy_name="replay-strategy",
            ),
        }
        marks: MarkMap = {
            ("I1", _m(0)): 100.0,
            ("I2", _m(0)): 100.0,
            ("I3", _m(0)): 100.0,
        }
        point = build_pnl_timeline(executions, (), marks, _window(0, 0), lineage=lineage).points[0]
        assert {bucket.origin for bucket in point.attribution} == {"unattributed"}
        assert {bucket.strategy_name for bucket in point.attribution} == {
            None,
            "linked-only",
            "replay-strategy",
        }
        _assert_exact_attribution_sums(point)

    def test_null_surface_planless_legacy_lineage_is_unattributed(self) -> None:
        """A fail-closed legacy command cannot be reclassified as manual."""
        execution = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        lineage = {
            execution.order_public_id: TimelineExecutionLineage(
                source_surface=None,
                plan_public_id=None,
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            )
        }
        marks: MarkMap = {("I1", _m(0)): 110.0}
        point = build_pnl_timeline((execution,), (), marks, _window(0, 0), lineage=lineage).points[
            0
        ]
        assert {bucket.origin for bucket in point.attribution} == {"unattributed"}
        assert point.attribution[0].unrealized_pnl == 10.0
        _assert_exact_attribution_sums(point)

    def test_invalid_weight_pool_falls_back_to_unattributed(self) -> None:
        """An unusable internal weight pool never fabricates a proven owner."""
        reconciled = _reconcile_weights(
            {("manual", None): float("nan"), ("system", None): -1.0}, 2.0
        )
        assert reconciled == {("unattributed", None): 2.0}
        assert _reconcile_weights({}, 2.0) == {("unattributed", None): 2.0}

    def test_mixed_finite_and_nonfinite_weights_fail_closed_as_one_pool(self) -> None:
        """One invalid owner invalidates the map instead of inflating a survivor."""
        weights: dict[AttributionKey, float] = {
            ("manual", None): 1.0,
            ("system", None): math.inf,
        }
        assert _allocate_by_weights(2.0, weights) == {("unattributed", None): 2.0}
        assert _reconcile_weights(weights, 2.0) == {("unattributed", None): 2.0}

    def test_nonfinite_pro_rata_allocations_fail_closed(self) -> None:
        """Every non-finite direct or final allocation collapses the whole map."""
        assert _allocate_by_weights(
            math.inf,
            {("manual", None): 1.0, ("system", None): 1.0},
        ) == {("unattributed", None): math.inf}
        assert _allocate_by_weights(math.inf, {("manual", None): 1.0}) == {
            ("unattributed", None): math.inf
        }

    def test_finite_weight_total_full_overflow_fails_closed(self) -> None:
        """A finite map whose total overflows cannot prove any surviving owner."""
        weights: dict[AttributionKey, float] = {
            ("manual", None): 1e308,
            ("system", None): 1e308,
        }
        assert _allocate_by_weights(2.0, weights) == {("unattributed", None): 2.0}
        assert _reconcile_weights(weights, 1e308) == {("unattributed", None): 1e308}

    def test_unrepresentable_positive_weights_fall_back_to_unattributed(self) -> None:
        """Quantity residue cannot turn a tiny proven ownership weight negative."""
        reconciled = _reconcile_weights(
            {
                ("manual", None): 1e16,
                ("plan", None): 1.0,
                ("system", None): 1.0,
            },
            1e16,
        )
        assert reconciled == {("unattributed", None): 1e16}

    def test_near_epsilon_close_assigns_all_fee_to_pre_fill_weights(self) -> None:
        """A snap-to-flat close is not a flip even when the kernel reports overshoot."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            _exec("I1", 2, 0, "sell", 1.0 + FLAT_EPSILON / 2.0, 110.0, fee=1.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I1-2": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
        }
        point = build_pnl_timeline(executions, (), {}, _window(0, 0), lineage=lineage).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert point.valuation_status == "complete"
        assert buckets[("manual", None)].fee_pnl == -1.0
        assert buckets[("system", "momentum")].fee_pnl == 0.0
        assert buckets[("manual", None)].realized_pnl == pytest.approx(10.0)
        assert buckets[("system", "momentum")].realized_pnl == 0.0
        _assert_exact_attribution_sums(point)

    def test_dust_pool_overshoot_assigns_new_side_to_incoming_fill(self) -> None:
        """A kernel ``open`` that closes dust still splits old and new ownership."""
        opening = TimelineOpening(
            pools=(_opening_pool("I1", FLAT_EPSILON / 2.0, 100.0),),
            t0=_m(0),
        )
        execution = replace(
            _exec("I1", 1, 0, "sell", 1.0, 110.0, fee=1.0),
            event_time=_m(0) + timedelta(seconds=1),
            spot_financing="margin",
        )
        lineage = {
            execution.order_public_id: TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            )
        }
        point = build_pnl_timeline(
            (execution,),
            (),
            {("I1", _m(1)): 100.0},
            _window(1, 1),
            opening,
            lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        unattributed = buckets[("unattributed", None)]
        system = buckets[("system", "momentum")]
        assert unattributed.realized_pnl == pytest.approx(5e-12)
        assert unattributed.fee_pnl == pytest.approx(-FLAT_EPSILON / 2.0)
        assert unattributed.unrealized_pnl == 0.0
        assert system.realized_pnl == 0.0
        assert system.fee_pnl == pytest.approx(-(1.0 - FLAT_EPSILON / 2.0))
        assert system.unrealized_pnl == pytest.approx(10.0 * (1.0 - FLAT_EPSILON / 2.0))
        _assert_exact_attribution_sums(point)

    def test_unrepresentable_float_residue_withholds_the_point(self) -> None:
        """A complete point never exposes buckets that cannot equal their aggregate.

        The momentum bucket's exact value is ``1e20 - 1``, which no double can
        hold, and no faithful rounding of it makes the stable-order bucket sum
        land on the exact total of ``1.0``. The exact accumulators prove the
        money conserves, so the refusal carries no suspicion — it is stamped
        ``attribution_sum_unrepresentable``, the row-preserving reason, rather
        than the reconciliation failure this exact case produced when the
        accumulators themselves drifted.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=-1e20),
            _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=1e20),
            _exec("I3", 3, 0, "buy", 0.0, 100.0, fee=-1.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I2-2": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
            "order-I3-3": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
        }
        point = build_pnl_timeline(executions, (), {}, _window(0, 0), lineage=lineage).points[0]
        assert point.valuation_status == "incomplete"
        assert point.fee_pnl is None
        assert all(bucket.realized_pnl is None for bucket in point.attribution)
        assert all(bucket.fee_pnl is None for bucket in point.attribution)
        assert all(bucket.accrual_pnl is None for bucket in point.attribution)
        assert all(bucket.unrealized_pnl is None for bucket in point.attribution)
        assert _reason_rows(point) == [
            ("attribution_sum_unrepresentable", "untrusted", "global", None)
        ]

    def test_reversed_cancellation_recovers_the_exact_fee_total(self) -> None:
        """Catastrophic cancellation across buckets publishes the true total.

        A running ``+=`` absorbed the 5000 into ``1e20`` and answered ``0.0``,
        and the point rightly withheld rather than publish that lie. The exact
        accumulators cancel the two ``1e20`` fees to a true zero in the plan
        bucket, so the point now publishes the number the money actually says.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=1e20),
            _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=5000.0),
            _exec("I3", 3, 0, "buy", 0.0, 100.0, fee=-1e20),
            _exec("I4", 4, 0, "buy", 0.0, 100.0, fee=0.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("strategy", "plan-1", None, "live", None),
            "order-I2-2": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I3-3": TimelineExecutionLineage("strategy", "plan-1", None, "live", None),
            "order-I4-4": TimelineExecutionLineage("strategy", None, None, "live", None),
        }
        point = build_pnl_timeline(executions, (), {}, _window(0, 0), lineage=lineage).points[0]
        assert point.valuation_status == "complete"
        assert point.fee_pnl == -5000.0
        fee_by_origin = {bucket.origin: bucket.fee_pnl for bucket in point.attribution}
        assert fee_by_origin == {"manual": -5000.0, "plan": 0.0, "system": 0.0}
        _assert_exact_attribution_sums(point)

    def test_unrepresentable_unrealized_residue_withholds_the_point(self) -> None:
        """Unrealized attribution also fails closed under catastrophic cancellation."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1e20),
            _exec("I3", 3, 0, "buy", 1.0, 1.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I2-2": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
            "order-I3-3": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
        }
        marks: MarkMap = {
            ("I1", _m(0)): 1e20,
            ("I2", _m(0)): 1.0,
            ("I3", _m(0)): 2.0,
        }
        point = build_pnl_timeline(executions, (), marks, _window(0, 0), lineage=lineage).points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert all(bucket.unrealized_pnl is None for bucket in point.attribution)
        assert _reason_rows(point) == [
            ("attribution_reconciliation_failed", "untrusted", "global", None)
        ]

    def test_adjacent_final_float_can_absorb_residue_exactly(self) -> None:
        """The final key takes a one-ULP correction when direct subtraction differs."""
        keys: list[AttributionKey] = [("manual", None), ("plan", None), ("system", None)]
        values = {
            keys[0]: -552.6911013183604,
            keys[1]: -647.3623389539209,
            keys[2]: 619.8804889202258,
        }
        total = 0.0
        for key in keys:
            total += values[key]
        reconciled = _values_with_residue(values, keys, total)
        assert reconciled is not None
        assert reconciled[keys[-1]] == math.nextafter(values[keys[-1]], -math.inf)
        assert sum(reconciled[key] for key in keys) == total

    def test_generic_residue_reconciliation_accepts_instrument_keys(self) -> None:
        """The same bounded proof reconciles deterministic string-keyed maps."""
        keys = ["I1", "I2", "I3"]
        values = {
            keys[0]: -552.6911013183604,
            keys[1]: -647.3623389539209,
            keys[2]: 619.8804889202258,
        }
        total = 0.0
        for key in keys:
            total += values[key]
        reconciled = _values_with_residue(values, keys, total)
        assert reconciled is not None
        assert reconciled[keys[-1]] == math.nextafter(values[keys[-1]], -math.inf)
        assert sum(reconciled[key] for key in keys) == total

    def test_instrument_cancellation_no_longer_depends_on_event_order(self) -> None:
        """Exact accumulation makes chronological and sorted sums one number.

        This exact stream once withheld: the chronological ``+=`` total
        absorbed the ``-1.0`` into ``-1e16`` and answered ``0.0``, while the
        sorted instrument sum recovered ``1.0``, and neither could be proven
        right. In exact units there is only one total — ``1.0`` — and the
        published instrument buckets re-sum to it in stable order.
        """
        executions = (
            replace(
                _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=-1e16),
                event_time=_T0 + timedelta(seconds=10),
            ),
            replace(
                _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=-1.0),
                event_time=_T0 + timedelta(seconds=20),
            ),
            replace(
                _exec("I3", 3, 0, "buy", 0.0, 100.0, fee=1e16),
                event_time=_T0 + timedelta(seconds=30),
            ),
        )
        point = build_pnl_timeline(executions, (), {}, _window(1, 1)).points[0]
        assert point.valuation_status == "complete"
        assert point.fee_pnl == 1.0
        assert point.net_pnl == 1.0
        fee_rows = {row.instrument_public_id: row.fee_pnl for row in point.per_instrument}
        assert fee_rows == {"I1": 1e16, "I2": 1.0, "I3": -1e16}
        assert sum(fee_rows[key] for key in sorted(fee_rows)) == 1.0
        _assert_exact_attribution_sums(point)

    def test_adjacent_unrealized_instrument_residue_is_reconciled(self) -> None:
        """A one-ULP instrument correction makes complete unrealized sums exact."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1000.0),
            _exec("I2", 2, 0, "buy", 1.0, 1000.0),
            _exec("I3", 3, 0, "buy", 1.0, 1.0),
        )
        marks: MarkMap = {
            ("I1", _m(0)): 447.30889868163956,
            ("I2", _m(0)): 352.6376610460791,
            ("I3", _m(0)): 620.8804889202258,
        }
        point = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        instrument_values = [contribution.unrealized_pnl for contribution in point.per_instrument]
        assert point.valuation_status == "complete"
        assert None not in instrument_values
        assert instrument_values[-1] == math.nextafter(619.8804889202258, -math.inf)
        assert (
            sum(value for value in instrument_values if value is not None) == point.unrealized_pnl
        )
        _assert_exact_attribution_sums(point)

    def test_unrepresentable_unrealized_instrument_residue_withholds_point(self) -> None:
        """A larger sorted-instrument discrepancy is never transported."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1.0),
            _exec("I3", 3, 0, "buy", 1.0, 1e9),
        )
        marks: MarkMap = {
            ("I1", _m(0)): 100000000010.1,
            ("I2", _m(0)): 0.1,
            ("I3", _m(0)): 0.05,
        }
        point = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl is None
        assert point.unrealized_pnl is None
        assert _reason_rows(point) == [
            ("instrument_reconciliation_failed", "untrusted", "global", None)
        ]

    def test_nonfinite_direct_residue_cannot_be_reconciled(self) -> None:
        """An overflowing final subtraction is rejected rather than transported."""
        keys: list[AttributionKey] = [("manual", None), ("system", None)]
        values = {keys[0]: -1e308, keys[1]: 0.0}
        assert _values_with_residue(values, keys, 1e308) is None

    @pytest.mark.parametrize("total", [1.0, math.inf, -math.inf, math.nan])
    def test_empty_reconciliation_keys_require_exact_zero(self, total: float) -> None:
        """An empty exposed grouping cannot reconcile a nonzero or nonfinite total."""
        values: dict[AttributionKey, float] = {}
        assert _values_with_residue(values, [], 0.0) == {}
        assert _values_with_residue(values, [], total) is None

    @pytest.mark.parametrize(
        ("values", "total"),
        (
            ({("manual", None): 0.0}, math.inf),
            ({("manual", None): math.inf}, 0.0),
        ),
    )
    def test_nonfinite_total_or_final_value_cannot_be_reconciled(
        self,
        values: dict[AttributionKey, float],
        total: float,
    ) -> None:
        """Neither side of reconciliation may contain a non-finite value."""
        assert _values_with_residue(values, [("manual", None)], total) is None

    def test_large_pro_rata_reduction_preserves_each_proven_owner(self) -> None:
        """Representable shares survive multiply-first intermediate overflow."""
        weight = 1e200
        executions = (
            _exec("I1", 1, 0, "buy", weight, 1.0),
            _exec("I1", 2, 0, "buy", 1.0, 1.0),
            _exec("I1", 3, 0, "buy", weight, 1.0),
            _exec("I1", 4, 0, "sell", weight, 1.0),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("strategy", None, None, "live", None),
            "order-I1-2": TimelineExecutionLineage("strategy", "plan-1", None, "live", None),
            "order-I1-3": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I1-4": TimelineExecutionLineage("rest", None, None, "live", None),
        }
        marks: MarkMap = {("I1", _m(0)): 2.0}
        point = build_pnl_timeline(executions, (), marks, _window(0, 0), lineage=lineage).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert point.valuation_status == "complete"
        assert buckets[("manual", None)].unrealized_pnl == pytest.approx(weight / 2.0)
        assert buckets[("plan", None)].unrealized_pnl == pytest.approx(0.5)
        assert buckets[("system", None)].unrealized_pnl == pytest.approx(weight / 2.0)
        _assert_exact_attribution_sums(point)


class TestCompensatedUnrealizedFallback:
    """Cover the opt-in 5C.6 compensated-total unrealized fallback."""

    @staticmethod
    def _unrealized_book(
        values: tuple[float, ...],
    ) -> tuple[tuple[TimelineExecution, ...], MarkMap]:
        """Build exact per-instrument unrealized values in ``I1..In`` order.

        Args:
            values: Signed target unrealized values; non-negative entries open at
                1.0 with mark 2.0, negative entries open at 2.0 with mark 1.0.

        Returns:
            Ordered executions and minute-zero marks realizing ``values`` exactly.
        """
        executions = tuple(
            _exec(
                f"I{index}",
                index,
                0,
                "buy",
                abs(value),
                1.0 if value >= 0.0 else 2.0,
            )
            for index, value in enumerate(values, start=1)
        )
        marks: MarkMap = {
            (f"I{index}", _m(0)): 2.0 if value >= 0.0 else 1.0
            for index, value in enumerate(values, start=1)
        }
        return executions, marks

    @staticmethod
    def _three_owner_lineage() -> dict[str, TimelineExecutionLineage]:
        """Assign ``{I1, I4}`` manual, ``{I2, I5}`` plan, and ``{I3}`` system."""
        manual = TimelineExecutionLineage("rest", None, None, "live", None)
        plan = TimelineExecutionLineage("strategy", "plan-1", None, "live", None)
        system = TimelineExecutionLineage("strategy", None, "signal-1", "live", "alpha")
        return {
            "order-I1-1": manual,
            "order-I2-2": plan,
            "order-I3-3": system,
            "order-I4-4": manual,
            "order-I5-5": plan,
        }

    def test_builtin_float_sum_is_compensated(self) -> None:
        """Pin the interpreter behaviour the fallback's ``T1`` and buckets depend on.

        The 5C.6 fallback uses the builtin ``sum`` for the ``T1`` candidate and for
        the compensated attribution buckets. CPython compensates float sums only
        from 3.12; an older or different interpreter sums naively, and on the R2
        owner repro ``math.fsum`` raises where ``sum`` returns the exact result, so
        neither substitute is acceptable. This test fails before any deploy if the
        interpreter's ``sum`` bits change.

        Given: Cancelling float inputs whose naive and compensated sums differ.
        When: The builtin ``sum`` adds them.
        Then: It returns the compensated bits for the probe and both 5C.6 vectors.
        """
        assert sum([1e100, 1.0, -1e100]) == 1.0
        assert sum([2.11, 0.03, -2.11]) == float.fromhex("0x1.eb851eb851eb8p-6")
        assert sum([1.5, 0.04, -1.78]) == float.fromhex("-0x1.eb851eb851eb9p-3")
        large = sys.float_info.max
        small = math.ulp(large) / 4
        assert sum([large, small, small, small, -large]) == 3 * small

    def test_compensated_fallback_publishes_point_needing_compensated_attribution(self) -> None:
        """Publish complete point when both total and attribution need compensation.

        Given: Three instruments with exact unrealized ``[2.11, 0.03, -2.11]`` under
            one unattributed owner whose naive ``+=`` sum drifts to ``0x1.eb851eb851e80p-6``,
        When: Building the timeline with ``compensated_unrealized_fallback`` off and on,
        Then: The default window withholds ``instrument_reconciliation_failed`` while
            the opt-in fallback publishes ``0x1.eb851eb851eb8p-6`` with exact sums.
        """
        values = (
            float.fromhex("0x1.0e147ae147ae1p+1"),
            float.fromhex("0x1.eb851eb851eb8p-6"),
            float.fromhex("-0x1.0e147ae147ae1p+1"),
        )
        assert (values[0] + values[1]) + values[2] == float.fromhex("0x1.eb851eb851e80p-6")
        expected_t1 = float.fromhex("0x1.eb851eb851eb8p-6")
        executions, marks = self._unrealized_book(values)
        point_off = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        point_on = build_pnl_timeline(executions, (), marks, window_on).points[0]
        assert point_off.valuation_status == "incomplete"
        assert _reason_rows(point_off) == [
            ("instrument_reconciliation_failed", "untrusted", "global", None)
        ]
        assert point_on.valuation_status == "complete"
        assert point_on.unrealized_pnl == expected_t1
        instrument_values = [item.unrealized_pnl for item in point_on.per_instrument]
        assert None not in instrument_values
        assert sum(value for value in instrument_values if value is not None) == expected_t1
        _assert_exact_attribution_sums(point_on)
        assert len(point_on.attribution) == 1
        assert point_on.attribution[0].unrealized_pnl == expected_t1

    def test_allocation_lists_are_filled_only_under_the_fallback(self) -> None:
        """Keep the per-key allocation lists empty on paths that can never use them.

        Given: The ``[2.11, 0.03, -2.11]`` book and a recorder around each point
            accumulator the engine creates,
        When: The timeline is built with ``compensated_unrealized_fallback`` off and on,
        Then: Every accumulator keeps empty allocation lists with the option off, while
            the option-on run records the ordered shares the fallback re-sums.
        """
        values = (
            float.fromhex("0x1.0e147ae147ae1p+1"),
            float.fromhex("0x1.eb851eb851eb8p-6"),
            float.fromhex("-0x1.0e147ae147ae1p+1"),
        )
        executions, marks = self._unrealized_book(values)
        original = pnl_timeline._PointAccumulator
        created: list[pnl_timeline._PointAccumulator] = []

        def record(
            *,
            point_reasons: set[PnlIncompletenessReasonEntry],
            carried_inputs: set[PnlCarriedInput],
        ) -> pnl_timeline._PointAccumulator:
            """Create a real accumulator and remember it for inspection."""
            accumulator = original(point_reasons=point_reasons, carried_inputs=carried_inputs)
            created.append(accumulator)
            return accumulator

        with patch.object(pnl_timeline, "_PointAccumulator", side_effect=record):
            build_pnl_timeline(executions, (), marks, _window(0, 0))
        assert created
        assert all(not item.unrealized_allocations_by_attribution for item in created)

        created.clear()
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        with patch.object(pnl_timeline, "_PointAccumulator", side_effect=record):
            build_pnl_timeline(executions, (), marks, window_on)
        assert any(
            list(item.unrealized_allocations_by_attribution.values()) == [list(values)]
            for item in created
        )

    def test_compensated_fallback_keeps_naive_attribution_when_it_reconciles(self) -> None:
        """Keep naive attribution buckets without consulting compensated shares.

        Given: Exact unrealized ``[1.5, 0.04, -1.78]`` where ``T1`` sits one ULP
            from naive ``T0`` so the single naive bucket reconciles directly,
        When: Building the timeline with ``compensated_unrealized_fallback`` enabled,
        Then: The point publishes complete and ``_compensated_attribution_buckets``
            is never called.
        """
        values = (1.5, 0.04, -1.78)
        naive_t0 = (values[0] + values[1]) + values[2]
        expected_t1 = sum(values)
        assert math.nextafter(naive_t0, expected_t1) == expected_t1
        executions, marks = self._unrealized_book(values)
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        with patch.object(
            pnl_timeline,
            "_compensated_attribution_buckets",
            wraps=pnl_timeline._compensated_attribution_buckets,
        ) as compensated_spy:
            point = build_pnl_timeline(executions, (), marks, window_on).points[0]
        compensated_spy.assert_not_called()
        assert point.valuation_status == "complete"
        assert point.unrealized_pnl == expected_t1
        _assert_exact_attribution_sums(point)

    def test_compensated_fallback_explicit_false_matches_default_window_bits(self) -> None:
        """Preserve byte-for-byte point equality when the fallback flag is False.

        Given: Both compensated-fallback vectors and the existing unrepresentable
            instrument residue constellation,
        When: Comparing default ``TimelineWindow`` builds against explicit
            ``compensated_unrealized_fallback=False``,
        Then: All ``PnlTimelineResult.points`` tuples match identically.
        """
        existing_executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1.0),
            _exec("I3", 3, 0, "buy", 1.0, 1e9),
        )
        existing_marks: MarkMap = {
            ("I1", _m(0)): 100000000010.1,
            ("I2", _m(0)): 0.1,
            ("I3", _m(0)): 0.05,
        }
        constellations = (
            self._unrealized_book((2.11, 0.03, -2.11)),
            self._unrealized_book((1.5, 0.04, -1.78)),
            (existing_executions, existing_marks),
        )
        default_window = _window(0, 0)
        explicit_false = replace(default_window, compensated_unrealized_fallback=False)
        for executions, marks in constellations:
            default_result = build_pnl_timeline(executions, (), marks, default_window)
            false_result = build_pnl_timeline(executions, (), marks, explicit_false)
            assert false_result.points == default_result.points

    def test_compensated_fallback_flag_false_pins_master_engine_base_bits(self) -> None:
        """Pin exact IEEE-754 bits from master 379bd8d6 when the fallback is False.

        The hex float literals below come directly from master 379bd8d6's engine
        so any drift in flag-off residue reconciliation or withholding fails
        immediately.

        Given: The adjacent unrealized instrument residue constellation and the
            ``[2.11, 0.03, -2.11]`` book built with explicit
            ``compensated_unrealized_fallback=False``,
        When: Evaluating minute zero on both constellations,
        Then: The adjacent-residue point publishes complete with master's exact
            aggregate and per-instrument hex bits, and ``[2.11, 0.03, -2.11]``
            withholds with ``instrument_reconciliation_failed`` and ``None``
            unrealized P&L.
        """
        window_off = replace(_window(0, 0), compensated_unrealized_fallback=False)
        adjacent_executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1000.0),
            _exec("I2", 2, 0, "buy", 1.0, 1000.0),
            _exec("I3", 3, 0, "buy", 1.0, 1.0),
        )
        adjacent_marks: MarkMap = {
            ("I1", _m(0)): 447.30889868163956,
            ("I2", _m(0)): 352.6376610460791,
            ("I3", _m(0)): 620.8804889202258,
        }
        adjacent_point = build_pnl_timeline(
            adjacent_executions,
            (),
            adjacent_marks,
            window_off,
        ).points[0]
        assert adjacent_point.valuation_status == "complete"
        assert adjacent_point.unrealized_pnl is not None
        assert adjacent_point.net_pnl is not None
        assert adjacent_point.unrealized_pnl.hex() == "-0x1.2216234518706p+9"
        assert adjacent_point.net_pnl.hex() == "-0x1.2216234518706p+9"
        instrument_hex = [
            contribution.unrealized_pnl.hex()
            for contribution in adjacent_point.per_instrument
            if contribution.unrealized_pnl is not None
        ]
        assert len(instrument_hex) == 3
        assert instrument_hex == [
            "-0x1.145876020c4a5p+9",
            "-0x1.43ae611f72942p+9",
            "0x1.35f0b3dc666e1p+9",
        ]

        withheld_executions, withheld_marks = self._unrealized_book((2.11, 0.03, -2.11))
        withheld_point = build_pnl_timeline(
            withheld_executions,
            (),
            withheld_marks,
            window_off,
        ).points[0]
        assert withheld_point.valuation_status == "incomplete"
        assert _reason_rows(withheld_point) == [
            ("instrument_reconciliation_failed", "untrusted", "global", None)
        ]
        assert withheld_point.unrealized_pnl is None

    def test_compensated_fallback_withholds_point_when_fsum_overflows(self) -> None:
        """Catch ``math.fsum`` ``OverflowError`` and withhold when ``T1`` fails owners.

        Given: Five instruments ``[L, s, s, s, -L]`` split across two owners so
            ``T1`` fails both attribution representations and ``math.fsum`` overflows,
        When: Building the timeline with ``compensated_unrealized_fallback`` enabled,
        Then: No exception escapes and the point stays withheld as
            ``instrument_reconciliation_failed``.
        """
        large = sys.float_info.max
        small = math.ulp(large) / 4.0
        executions, marks = self._unrealized_book((large, small, small, small, -large))
        owner_a = TimelineExecutionLineage("rest", None, None, "live", None)
        owner_b = TimelineExecutionLineage("strategy", None, "signal-b", "live", "beta")
        lineage = {
            "order-I1-1": owner_a,
            "order-I2-2": owner_a,
            "order-I3-3": owner_b,
            "order-I4-4": owner_b,
            "order-I5-5": owner_b,
        }
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        with patch.object(pnl_timeline.math, "fsum", wraps=math.fsum) as fsum_spy:
            point = build_pnl_timeline(
                executions,
                (),
                marks,
                window_on,
                lineage=lineage,
            ).points[0]
        fsum_spy.assert_called_once()
        assert point.valuation_status == "incomplete"
        assert _reason_rows(point) == [
            ("instrument_reconciliation_failed", "untrusted", "global", None)
        ]

    def test_compensated_fallback_publishes_single_owner_max_float_lazily(self) -> None:
        """Publish single-owner ``[L, s, s, s, -L]`` at ``T1`` without calling ``fsum``.

        Given: Five instruments ``[L, s, s, s, -L]`` under one unattributed owner,
        When: Building the timeline with ``compensated_unrealized_fallback`` enabled,
        Then: ``T1 == 3 * s`` publishes complete and ``math.fsum`` is never evaluated.
        """
        large = sys.float_info.max
        small = math.ulp(large) / 4.0
        executions, marks = self._unrealized_book((large, small, small, small, -large))
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        with patch.object(pnl_timeline.math, "fsum", wraps=math.fsum) as fsum_spy:
            point = build_pnl_timeline(executions, (), marks, window_on).points[0]
        fsum_spy.assert_not_called()
        assert point.valuation_status == "complete"
        assert point.unrealized_pnl == 3.0 * small
        assert point.unrealized_pnl == 1.4968802321510399e292
        _assert_exact_attribution_sums(point)

    def test_compensated_fallback_leaves_point_and_state_unmutated_on_failure(self) -> None:
        """Return the exact option-off point whenever every candidate is rejected.

        Given: Constellations where ``T1`` overflows to ``inf``, raises ``OverflowError``
            at ``T2``, or fails instrument reconciliation at ``T2``,
        When: Building with ``compensated_unrealized_fallback`` both off and on,
        Then: Every rejected fallback returns the exact option-off point untouched.
        """
        large = sys.float_info.max
        small = math.ulp(large) / 4.0
        two_owner_lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I2-2": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I3-3": TimelineExecutionLineage("strategy", None, "s1", "live", "b"),
            "order-I4-4": TimelineExecutionLineage("strategy", None, "s1", "live", "b"),
            "order-I5-5": TimelineExecutionLineage("strategy", None, "s1", "live", "b"),
        }
        cases = (
            (*self._unrealized_book((large, small, small, small, -large)), two_owner_lineage),
            (*self._unrealized_book((large, small, small, small)), None),
            (
                *self._unrealized_book((2.0**200, 2.0**100, 1.0, -(2.0**200), -(2.0**100))),
                self._three_owner_lineage(),
            ),
        )
        window_off = _window(0, 0)
        window_on = replace(window_off, compensated_unrealized_fallback=True)
        for executions, marks, lineage in cases:
            point_off = build_pnl_timeline(
                executions,
                (),
                marks,
                window_off,
                lineage=lineage,
            ).points[0]
            point_on = build_pnl_timeline(
                executions,
                (),
                marks,
                window_on,
                lineage=lineage,
            ).points[0]
            assert point_on == point_off

    def test_compensated_fallback_accepts_fsum_candidate_after_sum_misses(self) -> None:
        """Advance from rejected ``T1`` to ``math.fsum`` ``T2`` when ``T2`` reconciles.

        Given: Five exact power-of-two positions ``[2^106, 2^53, 1, -2^106, -2^53]``
            across three owners where Neumaier ``sum`` rounds to ``0.0`` and fails
            attribution while ``math.fsum`` recovers ``1.0``,
        When: Building the timeline with ``compensated_unrealized_fallback`` off and on,
        Then: Option off withholds while option on publishes ``1.0`` via ``T2``.
        """
        values = (2.0**106, 2.0**53, 1.0, -(2.0**106), -(2.0**53))
        executions, marks = self._unrealized_book(values)
        lineage = self._three_owner_lineage()
        point_off = build_pnl_timeline(
            executions,
            (),
            marks,
            _window(0, 0),
            lineage=lineage,
        ).points[0]
        window_on = replace(_window(0, 0), compensated_unrealized_fallback=True)
        point_on = build_pnl_timeline(
            executions,
            (),
            marks,
            window_on,
            lineage=lineage,
        ).points[0]
        assert point_off.valuation_status == "incomplete"
        assert point_on.valuation_status == "complete"
        assert point_on.unrealized_pnl == 1.0
        _assert_exact_attribution_sums(point_on)

    def test_compensated_fallback_skips_incomplete_attribution_and_duplicates(self) -> None:
        """Deduplicate candidates, skip ``None`` rows, and mirror incomplete attribution.

        Given: Duplicate candidate totals, a ``None`` instrument contribution, and a
            point accumulator with ``unrealized_incomplete`` set,
        When: Invoking the compensated candidate and reconciliation helpers directly,
        Then: Duplicate totals are skipped, ``None`` contributions are omitted,
            incomplete attribution bypasses bucket trials, and failed runs leave
            the accumulator unmutated.
        """
        assert list(pnl_timeline._compensated_unrealized_candidates([1.0, 2.0], 3.0)) == []
        contributions = [
            PnlInstrumentContribution("I1", None, None, 0.0, 0.0, 0.0, 2.11),
            PnlInstrumentContribution("I2", None, None, 0.0, 0.0, 0.0, 0.03),
            PnlInstrumentContribution("I3", None, None, 0.0, 0.0, 0.0, -2.11),
        ]
        with_missing = [
            *contributions,
            PnlInstrumentContribution("I4", None, None, 0.0, 0.0, 0.0, None),
        ]
        assert set(pnl_timeline._unrealized_by_instrument(with_missing)) == {"I1", "I2", "I3"}
        empty_flow = _empty_exact_cumulatives()
        context = _PointValuationContext(
            point_time=_m(0),
            pools={},
            pool_index={},
            weights_by_pool={},
            marks={},
            seen=["I1", "I2", "I3"],
            attribution_seen=[("unattributed", None)],
            cumulatives=_PointCumulatives(
                realized_by_instrument={},
                fee_by_instrument={},
                accrual_by_instrument={},
                realized_by_attribution={},
                fee_by_attribution={},
                accrual_by_attribution={},
                realized_total=0.0,
                fee_total=0.0,
                accrual_total=0.0,
                realized_exact=empty_flow,
                fee_exact=empty_flow,
                accrual_exact=empty_flow,
            ),
            activation_time=None,
            global_reasons=(),
            untrusted_reasons_by_instrument={},
            basis_reasons_by_pool={},
            mark_incompleteness_reasons={},
            mark_carried_inputs={},
            carried_event_inputs=(),
            compensated_unrealized_fallback=True,
        )
        naive_t0 = (2.11 + 0.03) - 2.11
        rejected = pnl_timeline._PointAccumulator(
            contributions=list(contributions),
            unrealized_total=naive_t0,
        )
        rejected.unrealized_by_attribution[("unattributed", None)] = 100.0
        assert not pnl_timeline._reconcile_compensated_unrealized(
            context,
            rejected,
            [("unattributed", None)],
        )
        assert rejected.unrealized_total == naive_t0
        assert dict(rejected.unrealized_by_attribution) == {("unattributed", None): 100.0}
        assert rejected.contributions == contributions
        incomplete = pnl_timeline._PointAccumulator(
            contributions=list(contributions),
            unrealized_incomplete={("unattributed", None)},
            unrealized_total=naive_t0,
        )
        incomplete.unrealized_by_attribution[("unattributed", None)] = 100.0
        assert pnl_timeline._reconcile_compensated_unrealized(
            context,
            incomplete,
            [("unattributed", None)],
        )
        assert incomplete.unrealized_total == sum((2.11, 0.03, -2.11))
        assert dict(incomplete.unrealized_by_attribution) == {("unattributed", None): 100.0}
        assert incomplete.unrealized_by_attribution.default_factory is float


class TestRoundTrip:
    """Cover a complete open-hold-close cycle valued against marks."""

    def _result(self) -> tuple[TimelineExecution, ...]:
        """Return the buy-then-sell round-trip executions."""
        return (
            _exec("I1", 1, 0, "buy", 2.0, 100.0, fee=0.5),
            _exec("I1", 2, 2, "sell", 2.0, 110.0, fee=0.5),
        )

    def test_open_point_values_unrealized_and_fee(self) -> None:
        """The opening point carries the held unrealized minus the paid fee."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._result(), (), marks, _window())
        point = result.points[0]
        assert point.realized_pnl == 0.0
        assert point.fee_pnl == pytest.approx(-0.5)
        assert point.unrealized_pnl == pytest.approx(10.0)
        assert point.net_pnl == pytest.approx(9.5)
        assert point.valuation_status == "complete"

    def test_open_point_uses_base_fee_adjusted_position_delta(self) -> None:
        """The pure pool values only the net base inventory received by a BUY.

        Given: A gross 20.04-unit BUY mapped to a 20.00-unit position delta,
        When: the timeline values it one price unit above entry,
        Then: unrealized P&L is based on 20.00 units rather than the gross fill.
        """
        execution = _exec(
            "I1",
            1,
            0,
            "buy",
            20.04,
            4.0,
            fee=0.04,
            position_delta=20.0,
        )
        point = build_pnl_timeline(
            (execution,),
            (),
            {("I1", _m(0)): 5.0},
            _window(0, 0),
        ).points[0]
        assert point.unrealized_pnl == pytest.approx(20.0)

    def test_hold_point_tracks_mark_move(self) -> None:
        """A held minute revalues the open position against its own mark."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._result(), (), marks, _window())
        assert result.points[1].unrealized_pnl == pytest.approx(12.0)
        assert result.points[1].net_pnl == pytest.approx(11.5)

    def test_close_point_realizes_and_nets_fees(self) -> None:
        """Closing realizes price P&L and the flat book needs no mark."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._result(), (), marks, _window())
        point = result.points[2]
        assert point.realized_pnl == pytest.approx(20.0)
        assert point.fee_pnl == pytest.approx(-1.0)
        assert point.unrealized_pnl == 0.0
        assert point.net_pnl == pytest.approx(19.0)
        assert point.valuation_status == "complete"

    def test_post_close_points_are_flat_and_stable(self) -> None:
        """After the close every later minute holds the realized net."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._result(), (), marks, _window())
        assert [p.net_pnl for p in result.points[3:]] == pytest.approx([19.0, 19.0, 19.0])

    def test_flat_instrument_still_reports_cumulative_contribution(self) -> None:
        """A closed instrument keeps its realized contribution with zero unrealized."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._result(), (), marks, _window())
        contribution = result.points[2].per_instrument[0]
        assert contribution.instrument_public_id == "I1"
        assert contribution.realized_pnl == pytest.approx(20.0)
        assert contribution.fee_pnl == pytest.approx(-1.0)
        assert contribution.unrealized_pnl == 0.0

    def test_incomplete_fee_stamps_its_instrument_cause(self) -> None:
        """Caller-stamped fee conversion failure withholds the affected point."""
        execution = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=float("nan")),
            fee_incompleteness_reason="fx_conversion_unproven",
        )
        point = build_pnl_timeline(
            (execution,),
            (),
            {("I1", _m(0)): 100.0},
            _window(0, 0),
        ).points[0]
        assert _reason_rows(point) == [("fx_conversion_unproven", "untrusted", "instrument", "I1")]


class TestIncompleteMarks:
    """Cover the honest-incomplete valuation gates."""

    def test_missing_mark_on_held_instrument_is_incomplete(self) -> None:
        """A held minute without a mark yields incomplete with realized intact."""
        executions = (_exec("I1", 1, 0, "buy", 2.0, 100.0, fee=0.5),)
        marks: MarkMap = {("I1", _m(0)): 105.0}
        result = build_pnl_timeline(executions, (), marks, _window())
        point = result.points[1]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert point.fee_pnl == pytest.approx(-0.5)
        assert point.realized_pnl == 0.0
        assert point.attribution[0].realized_pnl == 0.0
        assert point.attribution[0].fee_pnl == pytest.approx(-0.5)
        assert point.attribution[0].accrual_pnl == 0.0
        assert point.attribution[0].unrealized_pnl is None
        assert _reason_rows(point) == [("mark_unavailable", "mark_incomplete", "instrument", "I1")]

    def test_none_valued_mark_is_treated_as_absent(self) -> None:
        """An explicit ``None`` mark is the same as a missing one."""
        executions = (_exec("I1", 1, 0, "buy", 2.0, 100.0),)
        marks: MarkMap = {("I1", _m(0)): None}
        result = build_pnl_timeline(executions, (), marks, _window())
        assert result.points[0].valuation_status == "incomplete"


class TestOpeningDerivation:
    """Prove shard-aware exact-prefix replay and fail-closed t0 rebasing."""

    def test_empty_prefix_produces_valid_empty_opening(self) -> None:
        """An exact empty prefix needs no marks and seeds no pools."""
        result = derive_timeline_opening((), {}, _T0)
        assert result == TimelineOpeningDerivation(
            opening=TimelineOpening(pools=(), t0=_T0),
            per_pool=(),
            raw_opening_unrealized_value=0.0,
        )

    def test_same_shard_offsetting_prefix_discards_flat_pool(self) -> None:
        """A true same-shard round trip is flat and needs no t0 mark."""
        executions = (
            _exec("I1", 1, 0, "buy", 2.0, 100.0),
            _exec("I1", 2, 1, "sell", 1.0, 110.0),
            _exec("I1", 3, 2, "sell", 1.0, 120.0),
        )
        result = derive_timeline_opening(executions, {}, _T0)
        assert result.opening.pools == ()
        assert result.per_pool == ()
        assert result.raw_opening_unrealized_value == 0.0

    def test_long_add_and_reduce_retain_average_cost_pool(self) -> None:
        """Historical VWAP is audited while the build basis becomes the t0 mark."""
        executions = (
            _exec("I1", 1, 0, "buy", 2.0, 100.0),
            _exec("I1", 2, 1, "buy", 2.0, 120.0),
            _exec("I1", 3, 2, "sell", 1.0, 130.0),
        )
        result = derive_timeline_opening(executions, {"I1": 125.0}, _T0)
        assert result == TimelineOpeningDerivation(
            opening=TimelineOpening(
                pools=(_opening_pool("I1", 3.0, 125.0),),
                t0=_T0,
            ),
            per_pool=(
                OpeningPoolValuation(
                    instrument_public_id="I1",
                    shard_key="shard-I1",
                    exchange="kraken",
                    position_qty=3.0,
                    historical_entry_price=110.0,
                    t0_mark=125.0,
                    opening_unrealized_value=45.0,
                ),
            ),
            raw_opening_unrealized_value=45.0,
        )

    def test_short_add_and_reduce_retain_average_cost_pool(self) -> None:
        """Short additions retain historical VWAP only in the audit."""
        executions = (
            replace(_exec("I1", 1, 0, "sell", 2.0, 100.0), spot_financing="margin"),
            replace(_exec("I1", 2, 1, "sell", 2.0, 80.0), spot_financing="margin"),
            _exec("I1", 3, 2, "buy", 1.0, 70.0),
        )
        result = derive_timeline_opening(executions, {"I1": 75.0}, _T0)
        assert result.opening.pools == (
            replace(_opening_pool("I1", -3.0, 75.0), spot_financing="margin"),
        )
        assert result.per_pool[0].historical_entry_price == 90.0
        assert result.per_pool[0].opening_unrealized_value == 45.0
        assert result.raw_opening_unrealized_value == 45.0

    def test_both_flip_directions_reset_basis_to_overshoot_fill(self) -> None:
        """Historical audits reflect flips while build seeds use t0 marks."""
        long_to_short = (
            _exec("I1", 1, 0, "buy", 2.0, 100.0),
            replace(_exec("I1", 2, 1, "sell", 3.0, 120.0), spot_financing="margin"),
        )
        short_to_long = (
            replace(_exec("I2", 1, 0, "sell", 2.0, 100.0), spot_financing="margin"),
            _exec("I2", 2, 1, "buy", 3.0, 80.0),
        )
        short_result = derive_timeline_opening(long_to_short, {"I1": 110.0}, _T0)
        long_result = derive_timeline_opening(short_to_long, {"I2": 90.0}, _T0)
        assert short_result.opening.pools == (
            replace(_opening_pool("I1", -1.0, 110.0), spot_financing="margin"),
        )
        assert short_result.per_pool[0].historical_entry_price == 120.0
        assert short_result.raw_opening_unrealized_value == 10.0
        assert long_result.opening.pools == (
            replace(_opening_pool("I2", 1.0, 90.0), spot_financing="margin"),
        )
        assert long_result.per_pool[0].historical_entry_price == 80.0
        assert long_result.raw_opening_unrealized_value == 10.0

    def test_opposing_shards_survive_zero_net_instrument(self) -> None:
        """Distinct long/short shards never collapse through instrument netting."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="shard-long"),
            replace(
                _exec("I1", 2, 0, "sell", 1.0, 120.0, shard_key="shard-short"),
                spot_financing="margin",
            ),
        )
        result = derive_timeline_opening(executions, {"I1": 110.0}, _T0)
        assert result.opening.pools == (
            _opening_pool("I1", 1.0, 110.0, shard_key="shard-long"),
            replace(
                _opening_pool("I1", -1.0, 110.0, shard_key="shard-short"),
                spot_financing="margin",
            ),
        )
        assert [audit.opening_unrealized_value for audit in result.per_pool] == [
            10.0,
            10.0,
        ]
        assert result.raw_opening_unrealized_value == 20.0
        point = build_pnl_timeline(
            (),
            (),
            {("I1", _T0): 110.0},
            _window(0, 0),
            result.opening,
        ).points[0]
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl == 0.0
        assert point.net_pnl == 0.0
        assert point.per_instrument[0].unrealized_pnl == 0.0
        assert point.attribution[0].unrealized_pnl == 0.0
        _assert_exact_attribution_sums(point)

    def test_caller_resolved_base_fee_quantity_is_authoritative(self) -> None:
        """A resolved net quantity survives even when fee valuation is unavailable."""
        execution = replace(
            _exec(
                "I1",
                1,
                0,
                "buy",
                20.04,
                4.0,
                fee=float("nan"),
                position_delta=20.0,
            ),
            fee_incompleteness_reason="fx_conversion_unproven",
        )
        result = derive_timeline_opening((execution,), {"I1": 5.0}, _T0)
        assert result.opening.pools == (_opening_pool("I1", 20.0, 5.0),)
        assert result.per_pool[0].historical_entry_price == 4.0
        assert result.raw_opening_unrealized_value == 20.0

    def test_independent_prefix_interleaving_has_deterministic_output(self) -> None:
        """Cross-exchange interleaving cannot change stable valuation ordering."""
        first = _exec("I2", 1, 0, "buy", 0.1, 0.2, exchange="walutomat")
        second = replace(
            _exec("I1", 1, 0, "sell", 0.2, 0.3, exchange="kraken"), spot_financing="margin"
        )
        marks = {"I1": 0.1, "I2": 0.3}
        left = derive_timeline_opening((first, second), marks, _T0)
        right = derive_timeline_opening((second, first), marks, _T0)
        assert left == right
        assert [item.instrument_public_id for item in left.per_pool] == ["I1", "I2"]
        expected_total = 0.0
        for item in left.per_pool:
            expected_total += item.opening_unrealized_value
        assert left.raw_opening_unrealized_value == expected_total

    def test_rebased_t0_components_are_zero_under_cancellation(self) -> None:
        """Fsum retains ``[1e16, 1, -1e16]`` while public t0 stays rebased."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1.0),
            replace(_exec("I3", 3, 0, "sell", 1.0, 1.0), spot_financing="margin"),
        )
        t0_marks = {"I1": 1e16, "I2": 2.0, "I3": 1e16}
        derivation = derive_timeline_opening(executions, t0_marks, _T0)
        marks: MarkMap = {
            ("I1", _T0): t0_marks["I1"],
            ("I2", _T0): t0_marks["I2"],
            ("I3", _T0): t0_marks["I3"],
        }
        point = build_pnl_timeline(
            (),
            (),
            marks,
            _window(0, 0),
            opening=derivation.opening,
        ).points[0]
        assert derivation.raw_opening_unrealized_value == 1.0
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl == 0.0
        assert point.net_pnl == 0.0
        assert all(item.unrealized_pnl == 0.0 for item in point.per_instrument)
        _assert_exact_attribution_sums(point)

    def test_zero_position_delta_is_a_harmless_no_op(self) -> None:
        """A finite zero inventory delta matches the existing builder contract."""
        execution = replace(
            _exec("I1", 1, 0, "buy", 0.0, float("nan"), position_delta=0.0),
            price_incompleteness_reason="fx_conversion_unproven",
            fee=float("nan"),
            fee_incompleteness_reason="fx_conversion_unproven",
        )
        result = derive_timeline_opening(
            (execution,),
            {},
            _T0,
        )
        assert result.opening.pools == ()
        assert result.raw_opening_unrealized_value == 0.0
        assert result.per_pool == ()

    def test_exact_epsilon_quantity_remains_non_flat(self) -> None:
        """The shared kernel's exact flat boundary survives and requires a mark."""
        execution = _exec(
            "I1",
            1,
            0,
            "buy",
            FLAT_EPSILON,
            100.0,
        )
        result = derive_timeline_opening((execution,), {"I1": 101.0}, _T0)
        assert result.opening.pools[0].position_qty == FLAT_EPSILON

    @pytest.mark.parametrize(
        "t0",
        [
            datetime(2026, 7, 20, 10, 0),
            datetime(
                2026,
                7,
                20,
                12,
                0,
                tzinfo=timezone(timedelta(hours=2)),
            ),
            datetime(2026, 7, 20, 10, 0, 1, tzinfo=UTC),
            datetime(2026, 7, 20, 10, 0, 0, 1, tzinfo=UTC),
        ],
    )
    def test_rejects_non_utc_or_non_minute_anchor_time(self, t0: datetime) -> None:
        """An opening must identify one exact UTC grid minute."""
        with pytest.raises(ValueError, match="aligned to a UTC minute"):
            derive_timeline_opening((), {}, t0)

    def test_rejects_invalid_identities_and_scope_order(self) -> None:
        """Blank identities and non-increasing scope evidence refuse replay."""
        valid = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        blank_instrument = replace(valid, instrument_public_id="")
        blank_shard = replace(valid, shard_key="")
        blank_exchange = replace(valid, exchange="")
        zero_scope = replace(valid, scope_sequence=0)
        repeated_scope = replace(valid, order_public_id="order-2")
        with pytest.raises(ValueError, match="instrument identity"):
            derive_timeline_opening((blank_instrument,), {}, _T0)
        with pytest.raises(ValueError, match="shard identity"):
            derive_timeline_opening((blank_shard,), {}, _T0)
        with pytest.raises(ValueError, match="exchange identity"):
            derive_timeline_opening((blank_exchange,), {}, _T0)
        with pytest.raises(ValueError, match="increasing positive"):
            derive_timeline_opening((zero_scope,), {}, _T0)
        with pytest.raises(ValueError, match="increasing positive"):
            derive_timeline_opening((valid, repeated_scope), {}, _T0)

    def test_rejects_instrument_or_shard_identity_spanning_scopes(self) -> None:
        """One durable pool identity cannot span instruments or venues."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, exchange="kraken"),
            _exec("I1", 1, 0, "buy", 1.0, 100.0, exchange="walutomat"),
        )
        with pytest.raises(ValueError, match="multiple exchanges"):
            derive_timeline_opening(executions, {}, _T0)
        crossed_shard = (
            _exec("I1", 1, 0, "buy", 0.0, 1.0, shard_key="shared"),
            _exec("I2", 2, 0, "buy", 0.0, 1.0, shard_key="shared"),
        )
        with pytest.raises(ValueError, match="shard cannot span"):
            derive_timeline_opening(crossed_shard, {}, _T0)

    def test_rejects_invalid_side_size_and_position_delta(self) -> None:
        """Malformed fill dimensions never enter average-cost arithmetic."""
        valid = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        invalid_sides = (
            replace(valid, side="hold"),
            replace(valid, side="buy", position_delta=-1.0),
            replace(valid, side="sell", position_delta=1.0),
        )
        for execution in invalid_sides:
            with pytest.raises(ValueError, match="side"):
                derive_timeline_opening((execution,), {}, _T0)
        invalid_sizes = (
            replace(valid, size=-1.0),
            replace(valid, size=float("nan")),
        )
        for execution in invalid_sizes:
            with pytest.raises(ValueError, match="size"):
                derive_timeline_opening((execution,), {}, _T0)
        invalid_deltas = (replace(valid, position_delta=float("inf")),)
        for execution in invalid_deltas:
            with pytest.raises(ValueError, match="position delta"):
                derive_timeline_opening((execution,), {}, _T0)

    def test_rejects_numeric_and_causal_price_failures(self) -> None:
        """Non-positive, non-finite, or causally untrusted prices refuse replay."""
        valid = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        invalid_prices = (0.0, -1.0, float("nan"), float("inf"))
        for price in invalid_prices:
            invalid_price_execution = replace(valid, price=price)
            with pytest.raises(ValueError, match="price must be positive"):
                derive_timeline_opening((invalid_price_execution,), {}, _T0)
        stamped = replace(valid, price_incompleteness_reason="fx_conversion_unproven")
        with pytest.raises(ValueError, match="provenance"):
            derive_timeline_opening((stamped,), {}, _T0)
        untrusted_reasons: dict[str, tuple[PnlIncompletenessReason, ...]] = {
            "I1": ("execution_price_provenance_unproven",)
        }
        with pytest.raises(ValueError, match="provenance"):
            derive_timeline_opening(
                (valid,),
                {},
                _T0,
                untrusted_reasons,
            )

    def test_rejects_non_finite_pool_arithmetic(self) -> None:
        """Reject invalid pool outputs while retaining a finite high-notional VWAP."""
        quantity_overflow = (
            _exec("I1", 1, 0, "buy", 1e308, 1.0),
            _exec("I1", 2, 0, "buy", 1e308, 1.0),
        )
        with pytest.raises(ValueError, match="quantity arithmetic"):
            derive_timeline_opening(quantity_overflow, {}, _T0)
        basis_overflow = (
            _exec("I1", 1, 0, "buy", 1e308, 2.0),
            _exec("I1", 2, 0, "buy", 1.0, 1.0),
        )
        result = derive_timeline_opening(basis_overflow, {"I1": 2.0}, _T0)
        assert result.per_pool[0].historical_entry_price == 2.0
        with (
            patch(
                "snapper.application.portfolio.average_cost.weighted_average_price",
                return_value=math.inf,
            ),
            pytest.raises(ValueError, match="cost basis arithmetic"),
        ):
            derive_timeline_opening(basis_overflow, {"I1": 2.0}, _T0)

    @pytest.mark.parametrize(
        "mark",
        [None, float("nan"), float("inf"), 0.0, -10.0],
    )
    def test_rejects_missing_or_invalid_surviving_mark(self, mark: float | None) -> None:
        """Every surviving pool needs a positive finite mark at exactly t0."""
        execution = _exec("I1", 1, 0, "buy", 1.0, 100.0)
        with pytest.raises(ValueError, match="positive finite t0 mark"):
            derive_timeline_opening((execution,), {"I1": mark}, _T0)

    def test_rejects_instrument_and_total_unrealized_overflow(self) -> None:
        """Finite inputs must still produce finite per-pool and aggregate values."""
        one = _exec("I1", 1, 0, "buy", 1e308, 1.0)
        with pytest.raises(ValueError, match="pool unrealized"):
            derive_timeline_opening((one,), {"I1": 3.0}, _T0)
        two = _exec("I2", 1, 0, "buy", 1e308, 1.0, exchange="walutomat")
        with pytest.raises(ValueError, match="total unrealized"):
            derive_timeline_opening((one, two), {"I1": 2.0, "I2": 2.0}, _T0)

    def test_rejects_nonfinite_fsum_result(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A non-finite aggregate result is refused even after finite pool audits."""

        def nonfinite_fsum(_values: Iterable[float]) -> float:
            """Stand in for a corrupt aggregate result."""
            return math.inf

        monkeypatch.setattr(math, "fsum", nonfinite_fsum)
        with pytest.raises(ValueError, match="total unrealized"):
            derive_timeline_opening((), {}, _T0)


class TestOpeningAnchor:
    """Cover rebased close mathematics and opening-pool validation."""

    @staticmethod
    def _long_opening(quantity: float = 2.0) -> TimelineOpening:
        """Return a long seed rebased from historical 100 to t0 mark 110."""
        return derive_timeline_opening(
            (_exec("I1", 1, -1, "buy", quantity, 100.0),),
            {"I1": 110.0},
            _T0,
        ).opening

    def test_opening_plots_change_from_rebased_entry(self) -> None:
        """The public unrealized component is directly activation-relative."""
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, 105.0),),
            t0=_m(-10),
        )
        marks: MarkMap = {("I1", _m(0)): 110.0}
        result = build_pnl_timeline((), (), marks, _window(0, 0), opening=opening)
        point = result.points[0]
        assert point.unrealized_pnl == pytest.approx(5.0)
        assert point.net_pnl == pytest.approx(5.0)

    def test_t0_drops_equal_accrual_and_precedes_post_watermark_replay(self) -> None:
        """The exact activation point exposes zero before any later-ledger flow."""
        execution = _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=2.0)
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, 100.0),),
            t0=_T0,
        )
        points = build_pnl_timeline(
            (execution,),
            (TimelineAccrual("I1", _T0, 3.0),),
            {("I1", _m(1)): 100.0},
            _window(0, 1),
            opening,
        ).points
        assert (
            points[0].realized_pnl,
            points[0].fee_pnl,
            points[0].accrual_pnl,
            points[0].unrealized_pnl,
            points[0].net_pnl,
        ) == (0.0, 0.0, 0.0, 0.0, 0.0)
        _assert_exact_attribution_sums(points[0])
        assert points[1].fee_pnl == -2.0
        assert points[1].accrual_pnl == 0.0
        assert points[1].net_pnl == -2.0
        _assert_exact_attribution_sums(points[1])

    def test_partial_close_releases_only_since_activation_pnl(self) -> None:
        """A partial close splits t0-relative P&L into realized and unrealized."""
        closing = _exec("I1", 2, 1, "sell", 1.0, 120.0)
        points = build_pnl_timeline(
            (closing,),
            (),
            {("I1", _m(0)): 110.0, ("I1", _m(1)): 120.0},
            _window(0, 1),
            self._long_opening(),
        ).points
        assert (
            points[0].realized_pnl,
            points[0].unrealized_pnl,
            points[0].net_pnl,
        ) == (0.0, 0.0, 0.0)
        assert (
            points[1].realized_pnl,
            points[1].unrealized_pnl,
            points[1].net_pnl,
        ) == (10.0, 10.0, 20.0)
        _assert_exact_attribution_sums(points[1])

    def test_full_close_moves_all_since_activation_pnl_to_realized(self) -> None:
        """A full close has no hidden baseline after the shard becomes flat."""
        closing = _exec("I1", 2, 1, "sell", 2.0, 120.0)
        point = build_pnl_timeline(
            (closing,),
            (),
            {},
            _window(1, 1),
            self._long_opening(),
        ).points[0]
        assert point.realized_pnl == 20.0
        assert point.unrealized_pnl == 0.0
        assert point.net_pnl == 20.0
        _assert_exact_attribution_sums(point)

    def test_same_side_add_then_reduce_uses_rebased_vwap(self) -> None:
        """New inventory VWAPs with t0-valued legacy inventory before reduction."""
        executions = (
            _exec("I1", 2, 1, "buy", 1.0, 120.0),
            _exec("I1", 3, 2, "sell", 1.0, 130.0),
        )
        point = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(2)): 130.0},
            _window(2, 2),
            self._long_opening(1.0),
        ).points[0]
        assert point.realized_pnl == 15.0
        assert point.unrealized_pnl == 15.0
        assert point.net_pnl == 30.0
        _assert_exact_attribution_sums(point)

    def test_flip_closes_rebased_legacy_then_opens_overshoot(self) -> None:
        """A flip realizes the legacy t0 move and marks only the new side."""
        flip = replace(_exec("I1", 2, 1, "sell", 1.5, 120.0), spot_financing="margin")
        point = build_pnl_timeline(
            (flip,),
            (),
            {("I1", _m(1)): 115.0},
            _window(1, 1),
            self._long_opening(1.0),
        ).points[0]
        assert point.realized_pnl == 10.0
        assert point.unrealized_pnl == 2.5
        assert point.net_pnl == 12.5
        _assert_exact_attribution_sums(point)

    def test_short_to_long_flip_is_symmetric_after_rebase(self) -> None:
        """A short legacy pool closes at t0 basis before its long overshoot opens."""
        opening = derive_timeline_opening(
            (replace(_exec("I1", 1, -1, "sell", 1.0, 100.0), spot_financing="margin"),),
            {"I1": 90.0},
            _T0,
        ).opening
        flip = _exec("I1", 2, 1, "buy", 1.5, 80.0)
        point = build_pnl_timeline(
            (flip,),
            (),
            {("I1", _m(1)): 85.0},
            _window(1, 1),
            opening,
        ).points[0]
        assert point.realized_pnl == 10.0
        assert point.unrealized_pnl == 2.5
        assert point.net_pnl == 12.5
        _assert_exact_attribution_sums(point)

    def test_opposing_nonflat_shards_require_instrument_mark(self) -> None:
        """Gross exposure cannot look flat because shard quantities net to zero."""
        opening = TimelineOpening(
            pools=(
                _opening_pool("I1", 1.0, 110.0, shard_key="long"),
                _opening_pool("I1", -1.0, 110.0, shard_key="short"),
            ),
            t0=_T0,
        )
        point = build_pnl_timeline((), (), {}, _window(1, 1), opening).points[0]
        assert _reason_rows(point) == [("mark_unavailable", "mark_incomplete", "instrument", "I1")]

    def test_seeded_position_without_entry_is_incomplete(self) -> None:
        """A held seed whose entry is unknown cannot be valued."""
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, None),),
            t0=_m(-10),
        )
        marks: MarkMap = {("I1", _m(0)): 110.0}
        result = build_pnl_timeline((), (), marks, _window(0, 0), opening=opening)
        assert result.points[0].valuation_status == "incomplete"

    @pytest.mark.parametrize(
        "entry_price",
        [0.0, -1.0, math.inf, -math.inf, math.nan],
    )
    def test_nonpositive_or_nonfinite_seeded_entry_stamps_cost_basis_cause(
        self,
        entry_price: float,
    ) -> None:
        """A held seed accepts only a positive finite rebased entry."""
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, entry_price),),
            t0=_m(0),
        )
        point = build_pnl_timeline(
            (),
            (),
            {("I1", _m(0)): 100.0},
            _window(0, 0),
            opening,
        ).points[0]
        assert _reason_rows(point) == [
            ("cost_basis_unavailable", "mark_incomplete", "instrument", "I1")
        ]

    def test_same_side_add_cannot_cleanse_invalid_seeded_basis(self) -> None:
        """A positive computed VWAP cannot erase an invalid opening basis cause."""
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, 0.0),),
            t0=_m(0),
        )
        result = build_pnl_timeline(
            (_exec("I1", 1, 1, "buy", 1.0, 100.0),),
            (),
            {("I1", _m(1)): 100.0},
            _window(0, 1),
            opening,
        )
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert _reason_rows(result.points[1]) == [
            ("cost_basis_unavailable", "mark_incomplete", "instrument", "I1")
        ]

    def test_opening_rejects_duplicate_unstable_and_cross_scope_pools(self) -> None:
        """One stable tuple cannot duplicate or contradict durable pool identity."""
        pool = _opening_pool("I1", 1.0, 100.0, shard_key="a")
        later_shard_pool = _opening_pool("I1", 1.0, 100.0, shard_key="b")
        shard_sharing_pool = _opening_pool("I2", 1.0, 100.0, shard_key="a")
        other_exchange_pool = _opening_pool(
            "I1",
            1.0,
            100.0,
            shard_key="b",
            exchange="walutomat",
        )
        with pytest.raises(ValueError, match="stably ordered"):
            TimelineOpening(
                pools=(
                    later_shard_pool,
                    pool,
                ),
                t0=_T0,
            )
        with pytest.raises(ValueError, match="unique instrument and shard"):
            TimelineOpening(pools=(pool, pool), t0=_T0)
        with pytest.raises(ValueError, match="shard cannot span"):
            TimelineOpening(
                pools=(
                    pool,
                    shard_sharing_pool,
                ),
                t0=_T0,
            )
        with pytest.raises(ValueError, match="instrument cannot span"):
            TimelineOpening(
                pools=(
                    pool,
                    other_exchange_pool,
                ),
                t0=_T0,
            )

    @pytest.mark.parametrize(
        "pool",
        [
            OpeningPool("", "shard", "kraken", 1.0, 100.0),
            OpeningPool("I1", "", "kraken", 1.0, 100.0),
            OpeningPool("I1", "shard", "", 1.0, 100.0),
        ],
    )
    def test_opening_rejects_empty_pool_identity(self, pool: OpeningPool) -> None:
        """Every serialized seed carries all three durable scope identities."""
        with pytest.raises(ValueError, match="identities must be non-empty"):
            TimelineOpening(pools=(pool,), t0=_T0)

    @pytest.mark.parametrize(
        "t0",
        [
            _T0.astimezone(timezone(timedelta(hours=1))),
            _T0.replace(second=1),
            _T0.replace(microsecond=1),
        ],
    )
    def test_opening_requires_an_exact_utc_grid_minute(self, t0: datetime) -> None:
        """A manually constructed seed cannot bypass activation-time validation."""
        with pytest.raises(ValueError, match="aligned to a UTC minute"):
            TimelineOpening(pools=(), t0=t0)

    @pytest.mark.parametrize(
        "execution",
        [
            replace(_exec("I1", 1, 0, "buy", 1.0, 100.0), instrument_public_id=""),
            replace(_exec("I1", 1, 0, "buy", 1.0, 100.0), shard_key=""),
            replace(_exec("I1", 1, 0, "buy", 1.0, 100.0), exchange=""),
        ],
    )
    def test_builder_rejects_empty_execution_pool_identity(
        self,
        execution: TimelineExecution,
    ) -> None:
        """Post-anchor replay requires the same durable pool identities as its seed."""
        anchor_window = _window(0, 0)
        with pytest.raises(ValueError, match="pool identities must be non-empty"):
            build_pnl_timeline((execution,), (), {}, anchor_window)

    def test_builder_rejects_execution_pool_scope_collisions(self) -> None:
        """A shard or instrument cannot change its durable scope during replay."""
        anchor_window = _window(0, 0)
        crossed_shard = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="shared"),
            _exec("I2", 2, 0, "buy", 1.0, 100.0, shard_key="shared"),
        )
        with pytest.raises(ValueError, match="shard cannot span"):
            build_pnl_timeline(crossed_shard, (), {}, anchor_window)
        crossed_instrument = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="kraken"),
            _exec(
                "I1",
                1,
                0,
                "buy",
                1.0,
                100.0,
                shard_key="walutomat",
                exchange="walutomat",
            ),
        )
        with pytest.raises(ValueError, match="instrument cannot span"):
            build_pnl_timeline(crossed_instrument, (), {}, anchor_window)


class TestShortSide:
    """Cover short-side valuation and the sell-signed replay."""

    def test_open_short_profits_when_price_drops(self) -> None:
        """A leveraged held short marks up when the price falls below entry."""
        executions = (replace(_exec("I1", 1, 0, "sell", 2.0, 100.0), spot_financing="margin"),)
        marks: MarkMap = {("I1", _m(0)): 90.0}
        result = build_pnl_timeline(executions, (), marks, _window(0, 0))
        assert result.points[0].unrealized_pnl == pytest.approx(20.0)

    def test_unleveraged_spot_sell_from_flat_has_zero_unrealized_pnl(self) -> None:
        """Unleveraged spot sale of unrecorded coins never creates phantom short P&L."""
        executions = (_exec("I1", 1, 1, "sell", 1.0, 2000.0, fee=2.0, exchange="kraken"),)
        opening = TimelineOpening(pools=(), t0=_m(0))
        marks: MarkMap = {("I1", _m(1)): 1800.0, ("I1", _m(2)): 1800.0}
        result = build_pnl_timeline(executions, (), marks, _window(1, 2), opening=opening)
        for point in result.points:
            assert point.valuation_status == "complete"
            assert point.realized_pnl == pytest.approx(0.0)
            assert point.fee_pnl == pytest.approx(-2.0)
            assert point.unrealized_pnl == pytest.approx(0.0)
            assert point.net_pnl == pytest.approx(-2.0)
            assert len(point.per_instrument) == 1
            assert point.per_instrument[0].realized_pnl == pytest.approx(0.0)
            assert point.per_instrument[0].fee_pnl == pytest.approx(-2.0)
            assert point.per_instrument[0].unrealized_pnl == pytest.approx(0.0)
            _assert_exact_attribution_sums(point)

    def test_unleveraged_spot_sell_overshoot_closes_recorded_long_to_flat(self) -> None:
        """Unleveraged spot SELL larger than recorded long closes recorded lot without flipping."""
        executions = (
            _exec("I1", 1, 0, "buy", 0.4, 1800.0, fee=0.0, exchange="kraken"),
            _exec("I1", 2, 1, "sell", 1.0, 2000.0, fee=2.0, exchange="kraken"),
        )
        marks: MarkMap = {("I1", _m(0)): 1800.0, ("I1", _m(1)): 1500.0}
        result = build_pnl_timeline(executions, (), marks, _window(1, 1))
        point = result.points[0]
        assert point.valuation_status == "complete"
        assert point.realized_pnl == pytest.approx(80.0)
        assert point.fee_pnl == pytest.approx(-2.0)
        assert point.unrealized_pnl == pytest.approx(0.0)
        assert point.net_pnl == pytest.approx(78.0)
        _assert_exact_attribution_sums(point)

    def test_pre_activation_unleveraged_spot_sell_leaves_opening_empty(self) -> None:
        """An unrecorded pre-activation spot SELL does not seed a negative opening pool."""
        executions = (_exec("I1", 1, 0, "sell", 1.0, 2000.0, exchange="kraken"),)
        result = derive_timeline_opening(executions, {}, _T0)
        assert result.opening.pools == ()
        assert result.per_pool == ()
        assert result.raw_opening_unrealized_value == 0.0

    def test_pre_activation_unleveraged_spot_sell_ignores_missing_price_fx(self) -> None:
        """A clamped zero-delta pre-activation cash SELL requires no price conversion."""
        executions = (
            replace(
                _exec("I1", 1, 0, "sell", 1.0, math.nan, exchange="kraken"),
                price_incompleteness_reason="fx_conversion_unproven",
                spot_financing="spot",
            ),
        )
        result = derive_timeline_opening(executions, {}, _T0)
        assert result.opening.pools == ()
        assert result.per_pool == ()

    def test_existing_negative_opening_anchor_not_deepened_by_cash_sell(self) -> None:
        """An unleveraged cash SELL never deepens an existing negative opening pool."""
        opening = TimelineOpening(
            pools=(
                OpeningPool(
                    instrument_public_id="I1",
                    shard_key="shard-I1",
                    exchange="kraken",
                    position_qty=-0.10,
                    entry_price=2000.0,
                ),
            ),
            t0=_m(0),
        )
        cash_sell = replace(
            _exec("I1", 1, 1, "sell", 0.05, 1900.0, fee=1.0, exchange="kraken"),
            spot_financing="spot",
        )
        marks: MarkMap = {("I1", _m(0)): 2000.0, ("I1", _m(1)): 1800.0, ("I1", _m(2)): 1800.0}
        result = build_pnl_timeline((cash_sell,), (), marks, _window(0, 1), opening=opening)
        assert result.points[1].valuation_status == "incomplete"
        assert result.points[1].unrealized_pnl is None
        assert any(r.reason == "fill_evidence_gap" for r in result.points[1].incompleteness_reasons)

        margin_sell = replace(cash_sell, spot_financing="margin")
        margin_close = replace(
            _exec("I1", 2, 2, "buy", 0.15, 1800.0, fee=0.0, exchange="kraken"),
            spot_financing="margin",
        )
        margin_result = build_pnl_timeline(
            (margin_sell, margin_close), (), marks, _window(0, 2), opening=opening
        )
        assert margin_result.points[1].valuation_status == "complete"
        assert margin_result.points[1].unrealized_pnl == pytest.approx(25.0)
        assert margin_result.points[2].valuation_status == "complete"
        assert margin_result.points[2].realized_pnl == pytest.approx(25.0)
        assert margin_result.points[2].unrealized_pnl == pytest.approx(0.0)

    def test_partial_oversell_fee_attribution_matches_two_fill_split(self) -> None:
        """A single manual oversell splits closing vs excess fee identically to two fills."""
        strategy_buy = replace(
            _exec("I1", 1, 0, "buy", 0.4, 1800.0, fee=0.0, exchange="kraken"),
            order_public_id="order-strategy",
            spot_financing="spot",
        )
        single_oversell = replace(
            _exec("I1", 2, 1, "sell", 1.0, 2000.0, fee=2.0, exchange="kraken"),
            order_public_id="order-manual",
            spot_financing="spot",
        )
        split_close = replace(
            _exec("I1", 2, 1, "sell", 0.4, 2000.0, fee=0.8, exchange="kraken"),
            order_public_id="order-manual",
            spot_financing="spot",
        )
        split_excess = replace(
            _exec("I1", 3, 1, "sell", 0.6, 2000.0, fee=1.2, exchange="kraken"),
            order_public_id="order-manual",
            spot_financing="spot",
        )
        lineage = {
            "order-strategy": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id=None,
                signal_public_id="sig-1",
                origin="live",
                strategy_name="trend",
            ),
            "order-manual": TimelineExecutionLineage(
                source_surface="rest",
                plan_public_id=None,
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
        }
        marks: MarkMap = {("I1", _m(0)): 1800.0, ("I1", _m(1)): 1500.0}
        single_point = build_pnl_timeline(
            (strategy_buy, single_oversell), (), marks, _window(1, 1), lineage=lineage
        ).points[0]
        split_point = build_pnl_timeline(
            (strategy_buy, split_close, split_excess), (), marks, _window(1, 1), lineage=lineage
        ).points[0]
        assert single_point == split_point
        by_bucket = {(row.origin, row.strategy_name): row for row in single_point.attribution}
        assert by_bucket[("system", "trend")].realized_pnl == pytest.approx(80.0)
        assert by_bucket[("system", "trend")].fee_pnl == pytest.approx(-0.8)
        assert by_bucket[("manual", None)].realized_pnl == pytest.approx(0.0)
        assert by_bucket[("manual", None)].fee_pnl == pytest.approx(-1.2)
        _assert_exact_attribution_sums(single_point)

    def test_ambiguous_spot_financing_withholds_timeline_and_refuses_opening(self) -> None:
        """Unproven Kraken Spot sell financing fails closed instead of guessing cash or margin."""
        ambiguous = replace(
            _exec("I1", 1, 1, "sell", 0.1, 2000.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        marks: MarkMap = {("I1", _m(1)): 1800.0}
        result = build_pnl_timeline((ambiguous,), (), marks, _window(1, 1))
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert any(r.reason == "fill_evidence_gap" for r in point.incompleteness_reasons)
        with pytest.raises(ValueError, match="unproven financing"):
            derive_timeline_opening((ambiguous,), {}, _T0)

    def test_mixed_cash_and_margin_fills_on_same_kraken_shard_fail_closed(self) -> None:
        """Mixing cash and margin on an active Kraken Spot shard fails closed everywhere."""
        marks: MarkMap = {
            ("I1", _m(0)): 100.0,
            ("I1", _m(1)): 110.0,
            ("I1", _m(2)): 120.0,
            ("I1", _m(3)): 130.0,
        }
        margin_buy = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="margin",
        )
        cash_sell = replace(
            _exec("I1", 2, 1, "sell", 1.0, 110.0, fee=0.0, exchange="kraken"),
            spot_financing="spot",
        )
        margin_sell = replace(
            _exec("I1", 3, 2, "sell", 1.0, 120.0, fee=0.0, exchange="kraken"),
            spot_financing="margin",
        )
        forward = build_pnl_timeline((margin_buy, cash_sell, margin_sell), (), marks, _window(0, 3))
        assert forward.points[-1].valuation_status == "incomplete"
        assert forward.points[-1].unrealized_pnl is None
        assert any(
            r.reason == "fill_evidence_gap" for r in forward.points[-1].incompleteness_reasons
        )
        with pytest.raises(ValueError, match="conflicts with open position pool financing"):
            derive_timeline_opening((margin_buy, cash_sell), {"I1": 110.0}, _m(1))

        captured = build_pnl_timeline(
            (margin_buy,),
            (),
            marks,
            replace(_window(0, 0), capture_checkpoint=True, recovery_budget_per_point=1),
        )
        assert captured.closing_checkpoint is not None
        restored = checkpoint_from_json(checkpoint_to_json(captured.closing_checkpoint))
        assert restored.pools[0].spot_financing == "margin"
        resumed = build_pnl_timeline(
            (cash_sell,),
            (),
            marks,
            replace(_window(1, 1), recovery_budget_per_point=1),
            opening=restored,
        )
        assert resumed.points[0].valuation_status == "incomplete"
        assert any(
            r.reason == "fill_evidence_gap" for r in resumed.points[0].incompleteness_reasons
        )

        margin_short = replace(
            _exec("I1", 1, 0, "sell", 1.0, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="margin",
        )
        cash_buy = replace(
            _exec("I1", 2, 1, "buy", 1.0, 110.0, fee=0.0, exchange="kraken"),
            spot_financing="spot",
        )
        cash_close = replace(
            _exec("I1", 3, 2, "sell", 1.0, 120.0, fee=0.0, exchange="kraken"),
            spot_financing="spot",
        )
        reverse = build_pnl_timeline((margin_short, cash_buy, cash_close), (), marks, _window(0, 3))
        assert reverse.points[-1].valuation_status == "incomplete"
        assert reverse.points[-1].net_pnl is None
        assert any(
            r.reason == "fill_evidence_gap" for r in reverse.points[-1].incompleteness_reasons
        )

    def test_unknown_spot_sell_closing_long_within_flat_tolerance_stays_complete(self) -> None:
        """Homogeneous legacy rounding dust closes cleanly while mixed or conflicting flows hold."""
        marks: MarkMap = {
            ("I1", _m(0)): 100.0,
            ("I1", _m(1)): 100.0,
            ("I1", _m(2)): 130.0,
        }
        buy_unknown = replace(
            _exec("I1", 1, 0, "buy", 0.3, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        sell_part_unknown = replace(
            _exec("I1", 2, 1, "sell", 0.1, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        sell_rest_unknown = replace(
            _exec("I1", 3, 2, "sell", 0.2, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        sell_all_unknown = replace(
            _exec("I1", 2, 2, "sell", 0.3, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        split_point = build_pnl_timeline(
            (buy_unknown, sell_part_unknown, sell_rest_unknown), (), marks, _window(2, 2)
        ).points[0]
        single_point = build_pnl_timeline(
            (buy_unknown, sell_all_unknown), (), marks, _window(2, 2)
        ).points[0]
        assert split_point.valuation_status == "complete"
        assert single_point.valuation_status == "complete"
        assert split_point.realized_pnl == pytest.approx(0.0)
        assert split_point.unrealized_pnl == pytest.approx(0.0)
        assert split_point.net_pnl == pytest.approx(0.0)
        assert split_point == single_point

        material_overshoot = replace(
            _exec("I1", 3, 2, "sell", 0.200001, 100.0, fee=0.0, exchange="kraken"),
            spot_financing="unknown",
        )
        over_point = build_pnl_timeline(
            (buy_unknown, sell_part_unknown, material_overshoot), (), marks, _window(2, 2)
        ).points[0]
        assert over_point.valuation_status == "incomplete"

        buy_spot = replace(buy_unknown, spot_financing="spot")
        sell_margin = replace(sell_all_unknown, spot_financing="margin", price=120.0)
        sell_conflict = replace(sell_all_unknown, spot_financing="conflict", price=120.0)
        buy_conflict = replace(buy_unknown, spot_financing="conflict")
        for blocked in (
            (buy_spot, sell_all_unknown),
            (buy_spot, sell_part_unknown),
            (buy_spot, sell_conflict),
            (buy_unknown, sell_margin),
            (buy_unknown, replace(sell_part_unknown, spot_financing="spot")),
            (buy_conflict,),
        ):
            held = build_pnl_timeline(blocked, (), marks, _window(2, 2)).points[0]
            assert held.valuation_status == "incomplete"
            assert any(r.reason == "fill_evidence_gap" for r in held.incompleteness_reasons)

    def test_simultaneous_clamped_cash_sell_preserves_margin_funding_attribution(self) -> None:
        """A zero-effective cash sell on a peer shard never strips simultaneous funding lineage."""
        margin_short = replace(
            _exec(
                "I1",
                1,
                0,
                "sell",
                1.0,
                100.0,
                fee=0.0,
                exchange="kraken",
                shard_key="shard-margin",
            ),
            order_public_id="ord-strategy",
            spot_financing="margin",
        )
        clamped_cash = replace(
            _exec(
                "I1",
                2,
                1,
                "sell",
                1.0,
                110.0,
                fee=0.0,
                exchange="kraken",
                shard_key="shard-cash",
            ),
            order_public_id="ord-manual",
            spot_financing="spot",
        )
        funding = TimelineAccrual(instrument_public_id="I1", accrued_at=_m(1), amount_usd=5.0)
        lineage = {
            "ord-strategy": TimelineExecutionLineage(
                source_surface="strategy",
                plan_public_id=None,
                signal_public_id="sig-1",
                origin="live",
                strategy_name="trend",
            ),
            "ord-manual": TimelineExecutionLineage(
                source_surface="rest",
                plan_public_id=None,
                signal_public_id=None,
                origin="live",
                strategy_name=None,
            ),
        }
        marks: MarkMap = {("I1", _m(0)): 100.0, ("I1", _m(1)): 100.0}
        point = build_pnl_timeline(
            (margin_short, clamped_cash),
            (funding,),
            marks,
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        assert point.valuation_status == "complete"
        by_bucket = {(row.origin, row.strategy_name): row for row in point.attribution}
        assert by_bucket[("system", "trend")].accrual_pnl == pytest.approx(-5.0)
        assert ("unattributed", None) not in by_bucket

        same_shard_cash = replace(clamped_cash, shard_key="shard-margin")
        mixed_point = build_pnl_timeline(
            (margin_short, same_shard_cash),
            (funding,),
            marks,
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        assert mixed_point.valuation_status == "incomplete"
        assert any(r.reason == "fill_evidence_gap" for r in mixed_point.incompleteness_reasons)


class TestAccruals:
    """Cover the separate funding accrual component."""

    def test_positive_accrual_reduces_net(self) -> None:
        """A holder-pays accrual contributes a negative P&L at its minute."""
        accruals = (TimelineAccrual(instrument_public_id="I1", accrued_at=_m(1), amount_usd=3.0),)
        result = build_pnl_timeline((), accruals, {}, _window())
        assert result.points[0].accrual_pnl == 0.0
        assert result.points[1].accrual_pnl == pytest.approx(-3.0)
        assert result.points[1].net_pnl == pytest.approx(-3.0)
        contribution = result.points[1].per_instrument[0]
        assert contribution.instrument_public_id == "I1"
        assert contribution.accrual_pnl == pytest.approx(-3.0)
        assert contribution.unrealized_pnl == 0.0

    def test_accrual_only_instrument_absent_before_its_minute(self) -> None:
        """An accrual-only instrument appears only once its accrual applies."""
        accruals = (TimelineAccrual(instrument_public_id="I1", accrued_at=_m(1), amount_usd=3.0),)
        result = build_pnl_timeline((), accruals, {}, _window())
        assert result.points[0].per_instrument == ()

    def test_instrument_accrual_combines_current_weights_from_all_shards(self) -> None:
        """A shardless accrual allocates over the instrument's gross pool weights."""
        executions = (
            replace(
                _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="manual-shard"),
                event_time=_m(0) + timedelta(seconds=10),
            ),
            replace(
                _exec("I1", 2, 0, "buy", 3.0, 100.0, shard_key="system-shard"),
                event_time=_m(0) + timedelta(seconds=20),
            ),
        )
        lineage = {
            executions[0].order_public_id: TimelineExecutionLineage(
                "rest",
                None,
                None,
                "live",
                None,
            ),
            executions[1].order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                "signal-1",
                "live",
                "momentum",
            ),
        }
        point = build_pnl_timeline(
            executions,
            (TimelineAccrual("I1", _m(0) + timedelta(seconds=30), 4.0),),
            {("I1", _m(1)): 110.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert buckets[("manual", None)].accrual_pnl == -1.0
        assert buckets[("system", "momentum")].accrual_pnl == -3.0
        assert buckets[("manual", None)].unrealized_pnl == 10.0
        assert buckets[("system", "momentum")].unrealized_pnl == 30.0
        assert point.unrealized_pnl == 40.0
        _assert_exact_attribution_sums(point)

    def test_exact_time_merge_uses_only_strictly_earlier_fill_weights(self) -> None:
        """An intra-minute accrual precedes a later fill instead of seeing minute-end state."""
        manual = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="manual-shard"),
            event_time=_T0 + timedelta(seconds=10),
        )
        system = replace(
            _exec("I1", 2, 0, "buy", 3.0, 100.0, shard_key="system-shard"),
            event_time=_T0 + timedelta(seconds=40),
        )
        lineage = {
            manual.order_public_id: TimelineExecutionLineage("rest", None, None, "live", None),
            system.order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                "signal-1",
                "live",
                "momentum",
            ),
        }
        point = build_pnl_timeline(
            (manual, system),
            (TimelineAccrual("I1", _T0 + timedelta(seconds=30), 4.0),),
            {("I1", _m(1)): 100.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert buckets[("manual", None)].accrual_pnl == -4.0
        assert buckets[("system", "momentum")].accrual_pnl == 0.0
        assert point.accrual_pnl == -4.0
        _assert_exact_attribution_sums(point)

    def test_equal_time_position_change_makes_accrual_unattributed(self) -> None:
        """Same-instant ownership ambiguity preserves value but refuses attribution."""
        manual = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="manual-shard"),
            event_time=_T0 + timedelta(seconds=10),
        )
        system = replace(
            _exec("I1", 2, 0, "buy", 3.0, 100.0, shard_key="system-shard"),
            event_time=_T0 + timedelta(seconds=30),
        )
        lineage = {
            manual.order_public_id: TimelineExecutionLineage("rest", None, None, "live", None),
            system.order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                "signal-1",
                "live",
                "momentum",
            ),
        }
        point = build_pnl_timeline(
            (manual, system),
            (TimelineAccrual("I1", _T0 + timedelta(seconds=30), 4.0),),
            {("I1", _m(1)): 100.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert point.accrual_pnl == -4.0
        assert buckets[("manual", None)].accrual_pnl == 0.0
        assert buckets[("system", "momentum")].accrual_pnl == 0.0
        assert buckets[("unattributed", None)].accrual_pnl == -4.0
        _assert_exact_attribution_sums(point)

    def test_clamped_position_change_makes_effective_time_accrual_unattributed(
        self,
    ) -> None:
        """A regressed fill participates in its clamped exact-time ambiguity batch."""
        manual = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            event_time=_T0 + timedelta(seconds=10),
        )
        no_op = replace(
            _exec("I1", 2, 0, "buy", 0.0, 100.0, position_delta=0.0),
            event_time=_T0 + timedelta(seconds=30),
        )
        system = replace(
            _exec("I1", 3, 0, "buy", 3.0, 100.0),
            event_time=_T0 + timedelta(seconds=20),
        )
        lineage = {
            manual.order_public_id: TimelineExecutionLineage(
                "rest",
                None,
                None,
                "live",
                None,
            ),
            system.order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                "signal-1",
                "live",
                "momentum",
            ),
        }
        point = build_pnl_timeline(
            (manual, no_op, system),
            (TimelineAccrual("I1", _T0 + timedelta(seconds=30), 4.0),),
            {("I1", _m(1)): 100.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert point.valuation_status == "complete"
        assert point.accrual_pnl == -4.0
        assert buckets[("manual", None)].accrual_pnl == 0.0
        assert buckets[("system", "momentum")].accrual_pnl == 0.0
        assert buckets[("unattributed", None)].accrual_pnl == -4.0
        _assert_exact_attribution_sums(point)

    def test_equal_time_zero_delta_does_not_create_ownership_ambiguity(self) -> None:
        """A no-op fill at the accrual instant leaves strictly earlier weights usable."""
        manual = replace(
            _exec("I1", 1, 0, "buy", 1.0, 100.0, shard_key="manual-shard"),
            event_time=_T0 + timedelta(seconds=10),
        )
        no_op = replace(
            _exec(
                "I1",
                2,
                0,
                "buy",
                0.0,
                100.0,
                position_delta=0.0,
                shard_key="system-shard",
            ),
            event_time=_T0 + timedelta(seconds=30),
        )
        lineage = {
            manual.order_public_id: TimelineExecutionLineage("rest", None, None, "live", None),
            no_op.order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                "signal-1",
                "live",
                "momentum",
            ),
        }
        point = build_pnl_timeline(
            (manual, no_op),
            (TimelineAccrual("I1", _T0 + timedelta(seconds=30), 4.0),),
            {("I1", _m(1)): 100.0},
            _window(1, 1),
            lineage=lineage,
        ).points[0]
        buckets = {(bucket.origin, bucket.strategy_name): bucket for bucket in point.attribution}
        assert buckets[("manual", None)].accrual_pnl == -4.0
        assert buckets[("system", "momentum")].accrual_pnl == 0.0
        assert ("unattributed", None) not in buckets
        _assert_exact_attribution_sums(point)

    def test_equal_time_fills_retain_exchange_scope_sequence_order(self) -> None:
        """Equal-time pool replay follows scope sequence even when input is reversed."""
        event_time = _T0 + timedelta(seconds=30)
        executions = (
            replace(_exec("I1", 3, 0, "sell", 1.0, 150.0), event_time=event_time),
            replace(_exec("I1", 2, 0, "buy", 1.0, 200.0), event_time=event_time),
            replace(_exec("I1", 1, 0, "buy", 1.0, 100.0), event_time=event_time),
        )
        point = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(1)): 160.0},
            _window(1, 1),
        ).points[0]
        assert point.realized_pnl == 0.0
        assert point.unrealized_pnl == 10.0
        assert point.net_pnl == 10.0
        _assert_exact_attribution_sums(point)

    def test_incomplete_accrual_stamps_its_instrument_cause(self) -> None:
        """Caller-stamped accrual conversion failure withholds the affected point."""
        accrual = TimelineAccrual(
            "I1",
            _m(0),
            float("nan"),
            incompleteness_reason="fx_conversion_unproven",
        )
        point = build_pnl_timeline((), (accrual,), {}, _window(0, 0)).points[0]
        assert _reason_rows(point) == [("fx_conversion_unproven", "untrusted", "instrument", "I1")]


class TestRegressionGuard:
    """Cover the event-time regression shadow taint."""

    def _executions(self) -> tuple[TimelineExecution, ...]:
        """Return a scope-ordered stream whose second fill regresses in time."""
        return (
            _exec("I1", 1, 3, "buy", 2.0, 100.0),
            _exec("I1", 2, 1, "buy", 2.0, 100.0),
            _exec("I1", 3, 4, "buy", 1.0, 100.0),
        )

    def test_shadowed_minutes_withhold_every_component(self) -> None:
        """Minutes shadowed by the clamped regression are fully untrusted.

        A scope-order regression makes the cumulatives themselves unreliable at
        the shadowed instant (an economically-present fill is not yet applied), so
        realized / fee / accrual / unrealized / net are ALL withheld, not just the
        unrealized.
        """
        marks: MarkMap = {("I1", _m(3)): 100.0, ("I1", _m(4)): 100.0, ("I1", _m(5)): 100.0}
        result = build_pnl_timeline(self._executions(), (), marks, _window())
        assert result.points[1].valuation_status == "incomplete"
        assert result.points[2].valuation_status == "incomplete"
        assert result.points[1].unrealized_pnl is None
        assert result.points[1].realized_pnl is None
        assert result.points[1].fee_pnl is None
        assert result.points[1].accrual_pnl is None
        assert result.points[1].net_pnl is None
        assert result.points[1].per_instrument == ()
        assert _reason_rows(result.points[1]) == [
            ("scope_order_regression", "untrusted", "global", "I1")
        ]

    def test_unshadowed_minutes_stay_complete(self) -> None:
        """Minutes outside the shadow window value normally after the clamp."""
        marks: MarkMap = {("I1", _m(3)): 100.0, ("I1", _m(4)): 100.0, ("I1", _m(5)): 100.0}
        result = build_pnl_timeline(self._executions(), (), marks, _window())
        assert result.points[0].valuation_status == "complete"
        assert result.points[3].valuation_status == "complete"
        assert result.points[4].valuation_status == "complete"

    def test_event_time_regression_clock_is_independent_per_shard(self) -> None:
        """A later-listed second shard may have an earlier event time without taint."""
        executions = (
            _exec("I1", 1, 2, "buy", 1.0, 100.0, shard_key="shard-a"),
            _exec("I1", 2, 0, "sell", 1.0, 100.0, shard_key="shard-b"),
        )
        point = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(0)): 100.0},
            _window(0, 0),
        ).points[0]
        assert point.valuation_status == "complete"
        assert point.incompleteness_reasons == ()
        assert point.unrealized_pnl == 0.0

    def test_future_only_regressed_pool_stays_outside_valuation_index(self) -> None:
        """Regression proof retains future rows without unbudgeted valuation pools."""
        executions = (
            _exec("I1", 1, 10, "buy", 1.0, 100.0, shard_key="future-shard"),
            _exec("I1", 2, 0, "sell", 1.0, 100.0, shard_key="future-shard"),
        )

        prepared, shadows = _prepare_executions(executions)
        pool_index = _valuation_pool_index({}, prepared, _m(0))

        assert pool_index == {}
        assert [(shadow.start, shadow.end) for shadow in shadows] == [(_m(0), _m(10))]

    def test_subminute_regression_shadow_rounds_to_grid_boundaries(self) -> None:
        """Half-open shadow bounds activate only intersecting valuation minutes."""
        executions = (
            replace(
                _exec("I1", 1, 2, "buy", 1.0, 100.0),
                event_time=_m(2) + timedelta(seconds=30),
            ),
            replace(
                _exec("I1", 2, 0, "sell", 1.0, 100.0),
                event_time=_m(0) + timedelta(seconds=30),
            ),
        )
        result = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(3)): 100.0},
            _window(0, 3),
        )

        assert [point.valuation_status for point in result.points] == [
            "complete",
            "incomplete",
            "incomplete",
            "complete",
        ]

    def test_overlapping_shadows_emit_the_smallest_active_trigger(self) -> None:
        """Boundary changes select one real trigger and restore its predecessor."""
        executions = (
            _exec("I2", 1, 3, "buy", 1.0, 100.0),
            _exec("I2", 2, 0, "sell", 1.0, 100.0),
            _exec("I1", 3, 2, "buy", 1.0, 100.0),
            _exec("I1", 4, 1, "sell", 1.0, 100.0),
        )

        result = build_pnl_timeline(executions, (), {}, _window(0, 3))

        assert [_reason_rows(point) for point in result.points] == [
            [("scope_order_regression", "untrusted", "global", "I2")],
            [("scope_order_regression", "untrusted", "global", "I1")],
            [("scope_order_regression", "untrusted", "global", "I2")],
            [],
        ]

    def test_same_trigger_shadow_intervals_merge_without_extra_changes(self) -> None:
        """Reference counts retain one trigger across nested interval boundaries."""
        reason = PnlIncompletenessReasonEntry(
            reason="scope_order_regression",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id="I1",
        )
        shadows = (
            _RegressionShadow(_m(0), _m(3), reason),
            _RegressionShadow(_m(1), _m(2), reason),
        )

        assert _regression_shadow_trigger_changes(shadows, _m(0), 4) == {
            0: "I1",
            3: None,
        }

    def test_shadow_without_trigger_is_rejected(self) -> None:
        """The sparse schedule refuses an impossible anonymous regression."""
        shadow = _RegressionShadow(
            _m(0),
            _m(1),
            PnlIncompletenessReasonEntry(
                reason="scope_order_regression",
                withholding_tier="untrusted",
                withholding_scope="global",
                trigger_instrument_public_id=None,
            ),
        )

        schedule_start = _m(0)
        with pytest.raises(ValueError, match="requires a triggering instrument"):
            _regression_shadow_deltas((shadow,), schedule_start, 2)

    def test_thousand_distinct_future_pools_use_bounded_shadow_changes(self) -> None:
        """A 24-hour window emits one trigger without minute-instrument fan-out."""
        executions = tuple(
            execution
            for index in range(1_000)
            for execution in (
                _exec(
                    f"I{index:04d}",
                    2 * index + 1,
                    1_440,
                    "buy",
                    1.0,
                    100.0,
                    shard_key=f"future-shard-{index}",
                ),
                _exec(
                    f"I{index:04d}",
                    2 * index + 2,
                    0,
                    "sell",
                    1.0,
                    100.0,
                    shard_key=f"future-shard-{index}",
                ),
            )
        )

        prepared, shadows = _prepare_executions(executions)
        pool_index = _valuation_pool_index({}, prepared, _m(1_439))
        deltas = _regression_shadow_deltas(shadows, _m(0), 1_440)
        trigger_changes = _regression_shadow_trigger_changes(
            shadows,
            _m(0),
            1_440,
        )
        result = build_pnl_timeline(
            executions,
            (),
            {},
            _window(0, 1_439),
        )

        assert len(shadows) == 1_000
        assert pool_index == {}
        assert set(deltas) == {0, 1_440}
        assert sum(len(bucket) for bucket in deltas.values()) == 2_000
        assert trigger_changes == {0: "I0000", 1_440: None}
        assert len(result.points) == 1_440
        assert {tuple(_reason_rows(point)) for point in result.points} == {
            (("scope_order_regression", "untrusted", "global", "I0000"),)
        }
        assert all(point.per_instrument == () for point in result.points)


class TestDownsampling:
    """Cover the flow/stock endpoint downsampling reduction."""

    def _executions(self) -> tuple[TimelineExecution, ...]:
        """Return the round-trip executions reused for downsampling."""
        return (
            _exec("I1", 1, 0, "buy", 2.0, 100.0, fee=0.5),
            _exec("I1", 2, 2, "sell", 2.0, 110.0, fee=0.5),
        )

    def test_five_minute_buckets_take_endpoints(self) -> None:
        """5m granularity emits the last 1m point of each bucket."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._executions(), (), marks, _window(0, 5, "5m"))
        assert [p.point_time for p in result.points] == [_m(4), _m(5)]
        assert result.points[0].net_pnl == pytest.approx(19.0)

    def test_daily_bucket_collapses_to_one_endpoint(self) -> None:
        """1d granularity collapses the window to a single endpoint point."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._executions(), (), marks, _window(0, 5, "1d"))
        assert len(result.points) == 1
        assert result.points[0].point_time == _m(5)

    def test_hourly_bucket_collapses_to_one_endpoint(self) -> None:
        """1h granularity collapses the six-minute window to one point."""
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I1", _m(1)): 106.0}
        result = build_pnl_timeline(self._executions(), (), marks, _window(0, 5, "1h"))
        assert len(result.points) == 1
        assert result.points[0].point_time == _m(5)


class TestEdges:
    """Cover the degenerate window and invalid-granularity edges."""

    def test_empty_window_yields_no_points(self) -> None:
        """A window whose end precedes its start emits no points."""
        result = build_pnl_timeline((), (), {}, _window(5, 0))
        assert result.points == ()

    def test_flat_book_needs_no_marks(self) -> None:
        """With nothing held every point is complete at zero net."""
        result = build_pnl_timeline((), (), {}, _window(0, 1))
        assert [p.net_pnl for p in result.points] == pytest.approx([0.0, 0.0])
        assert result.points[0].valuation_status == "complete"

    def test_unsupported_granularity_raises(self) -> None:
        """An unknown granularity is rejected before any work."""
        unsupported_window = _window(0, 5, "2w")
        with pytest.raises(ValueError, match="unsupported granularity"):
            build_pnl_timeline((), (), {}, unsupported_window)

    def test_result_echoes_window_metadata(self) -> None:
        """The result carries the requested granularity and valuation currency."""
        result = build_pnl_timeline((), (), {}, _window(0, 1))
        assert result.granularity == "1m"
        assert result.valuation_ccy == "USD"


class TestUntrustedCumulatives:
    """Cover global and instrument-scoped untrusted cumulative paths."""

    def test_instrument_untrust_preserves_independent_contribution(self) -> None:
        """An untrusted instrument withholds the total but not a proven peer."""
        executions = (
            _exec("I1", 1, 0, "buy", 2.0, 100.0, fee=1.0),
            _exec("I2", 2, 0, "buy", 1.0, 50.0),
        )
        accruals = (TimelineAccrual(instrument_public_id="I1", accrued_at=_m(0), amount_usd=3.0),)
        marks: MarkMap = {("I1", _m(0)): 110.0, ("I2", _m(0)): 55.0}
        point = build_pnl_timeline(
            executions,
            accruals,
            marks,
            _window(0, 0),
            untrusted_price_reasons_by_instrument={"I2": {"execution_price_provenance_unproven"}},
        ).points[0]
        contributions = {
            contribution.instrument_public_id: contribution for contribution in point.per_instrument
        }
        proven = contributions["I1"]
        assert proven.realized_pnl == 0.0
        assert proven.fee_pnl == pytest.approx(-1.0)
        assert proven.accrual_pnl == pytest.approx(-3.0)
        assert proven.unrealized_pnl == pytest.approx(20.0)
        withheld = contributions["I2"]
        assert withheld.realized_pnl is None
        assert withheld.fee_pnl is None
        assert withheld.accrual_pnl is None
        assert withheld.unrealized_pnl is None
        assert point.realized_pnl is None
        assert point.fee_pnl is None
        assert point.accrual_pnl is None
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert all(
            bucket.realized_pnl is None
            and bucket.fee_pnl is None
            and bucket.accrual_pnl is None
            and bucket.unrealized_pnl is None
            for bucket in point.attribution
        )
        assert _reason_rows(point) == [
            (
                "execution_price_provenance_unproven",
                "untrusted",
                "instrument",
                "I2",
            )
        ]

    def test_nonfinite_instrument_cumulative_preserves_finite_peer(self) -> None:
        """An attributable NaN preserves its peer while aggregate overflow stays global."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=2.0),
            _exec("I2", 2, 0, "buy", 1.0, 50.0, fee=float("nan")),
        )
        marks: MarkMap = {("I1", _m(0)): 105.0, ("I2", _m(0)): 55.0}
        point = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        contributions = {
            contribution.instrument_public_id: contribution for contribution in point.per_instrument
        }
        assert contributions["I1"].realized_pnl == 0.0
        assert contributions["I1"].fee_pnl == pytest.approx(-2.0)
        assert contributions["I1"].accrual_pnl == 0.0
        assert contributions["I1"].unrealized_pnl == pytest.approx(5.0)
        assert contributions["I2"].realized_pnl is None
        assert contributions["I2"].fee_pnl is None
        assert contributions["I2"].accrual_pnl is None
        assert contributions["I2"].unrealized_pnl is None
        assert point.realized_pnl is None
        assert point.fee_pnl is None
        assert point.accrual_pnl is None
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert _reason_rows(point) == [("cumulative_non_finite", "untrusted", "instrument", "I2")]
        overflow_executions = (
            _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=-1e308),
            _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=-1e308),
        )
        overflow_point = build_pnl_timeline(overflow_executions, (), {}, _window(0, 0)).points[0]
        assert overflow_point.realized_pnl is None
        assert overflow_point.fee_pnl is None
        assert overflow_point.accrual_pnl is None
        assert overflow_point.unrealized_pnl is None
        assert overflow_point.net_pnl is None
        assert all(
            contribution.realized_pnl is None
            and contribution.fee_pnl is None
            and contribution.accrual_pnl is None
            and contribution.unrealized_pnl is None
            for contribution in overflow_point.per_instrument
        )
        assert _reason_rows(overflow_point) == [
            ("cumulative_non_finite", "untrusted", "global", None)
        ]

    def test_unprovable_close_preserves_finite_peer(self) -> None:
        """An invalid reducing price taints only its own instrument contribution."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=2.0),
            _exec("I2", 2, 0, "buy", 1.0, 50.0),
            _exec("I2", 3, 1, "sell", 1.0, float("nan")),
        )
        marks: MarkMap = {("I1", _m(1)): 105.0}
        point = build_pnl_timeline(executions, (), marks, _window(1, 1)).points[0]
        contributions = {
            contribution.instrument_public_id: contribution for contribution in point.per_instrument
        }
        assert contributions["I1"].realized_pnl == 0.0
        assert contributions["I1"].fee_pnl == pytest.approx(-2.0)
        assert contributions["I1"].accrual_pnl == 0.0
        assert contributions["I1"].unrealized_pnl == pytest.approx(5.0)
        assert contributions["I2"].realized_pnl is None
        assert contributions["I2"].fee_pnl is None
        assert contributions["I2"].accrual_pnl is None
        assert contributions["I2"].unrealized_pnl is None
        assert point.realized_pnl is None
        assert point.fee_pnl is None
        assert point.accrual_pnl is None
        assert point.unrealized_pnl is None
        assert point.net_pnl is None

    def test_unknown_seeded_basis_held_is_untrusted(self) -> None:
        """A non-flat opening position with no entry price withholds every component.

        A second flat opening position with no entry price is NOT flagged, so the
        seed guard distinguishes an unknown-cost holding from a flat placeholder.
        """
        opening = TimelineOpening(
            pools=(
                _opening_pool("I1", 1.0, None),
                _opening_pool("I2", 0.0, None),
            ),
            t0=_m(0),
        )
        result = build_pnl_timeline((), (), {("I1", _m(0)): 105.0}, _window(), opening)
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert result.points[0].realized_pnl is None
        assert result.points[0].net_pnl is None
        assert _reason_rows(result.points[0]) == [
            ("cost_basis_unavailable", "untrusted", "instrument", "I1")
        ]

    def test_unknown_seeded_basis_realization_permanently_taints(self) -> None:
        """Selling unknown-basis inventory taints realized for the rest of the series.

        The kernel cannot realize against an unknown entry, so a close that flushes
        the position flat still leaves the cumulative realized unknowable — every
        later point stays untrusted even though the pool is now flat.
        """
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, None),),
            t0=_m(0),
        )
        executions = (_exec("I1", 1, 1, "sell", 1.0, 110.0),)
        result = build_pnl_timeline(executions, (), {}, _window(), opening)
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert result.points[5].realized_pnl is None
        assert _reason_rows(result.points[5]) == [
            ("cost_basis_unavailable", "untrusted", "instrument", "I1")
        ]

    def test_unknown_basis_add_stays_untrusted(self) -> None:
        """Adding to unknown-basis inventory keeps the position untrusted.

        A same-direction add neither realizes nor flushes the position flat, so the
        unknown seeded cost is still baked into the pool and every point remains
        untrusted.
        """
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, None),),
            t0=_m(0),
        )
        executions = (_exec("I1", 1, 1, "buy", 1.0, 100.0),)
        result = build_pnl_timeline(executions, (), {}, _window(), opening)
        assert all(point.valuation_status == "incomplete" for point in result.points)

    def test_non_finite_mark_is_mark_incomplete_not_untrusted(self) -> None:
        """A NaN mark withholds the unrealized but KEEPS the trusted cumulatives."""
        executions = (_exec("I1", 1, 0, "buy", 1.0, 100.0, fee=0.5),)
        marks: MarkMap = {("I1", _m(0)): float("nan")}
        result = build_pnl_timeline(executions, (), marks, _window())
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert point.realized_pnl == 0.0
        assert point.fee_pnl == pytest.approx(-0.5)


class TestActivationBaseline:
    """Cover the pre-activation accrual filter (net P&L starts at zero at t0)."""

    def test_pre_t0_accrual_is_dropped(self) -> None:
        """An accrual before the anchor t0 does not contaminate the baseline.

        The assertion reads at and after t0 (points before t0 are withheld as
        untrusted), where the dropped pre-t0 accrual must leave the accrual
        component and net P&L at zero.
        """
        opening = TimelineOpening(pools=(), t0=_m(2))
        accruals = (TimelineAccrual(instrument_public_id="I1", accrued_at=_m(1), amount_usd=3.0),)
        result = build_pnl_timeline((), accruals, {}, _window(), opening)
        assert result.points[2].accrual_pnl == 0.0
        assert result.points[5].accrual_pnl == 0.0
        assert result.points[5].net_pnl == 0.0

    def test_post_t0_accrual_is_kept(self) -> None:
        """An accrual at or after the anchor t0 contributes normally."""
        opening = TimelineOpening(pools=(), t0=_m(0))
        accruals = (TimelineAccrual(instrument_public_id="I1", accrued_at=_m(1), amount_usd=3.0),)
        result = build_pnl_timeline((), accruals, {}, _window(), opening)
        assert result.points[0].accrual_pnl == 0.0
        assert result.points[1].accrual_pnl == pytest.approx(-3.0)


class TestUntrustedEdgeCases:
    """Cover the residual untrusted holes closed after the second review pass."""

    def test_exact_epsilon_close_of_unknown_basis_stays_untrusted(self) -> None:
        """An exact-FLAT_EPSILON close against unknown basis still taints realized.

        Any POSITIVE realization against an unknown entry is unknowable, so the
        taint keys on ``closed_qty > 0``, not ``> FLAT_EPSILON`` — otherwise a
        boundary-sized close would flush the position flat and escape the taint.
        """
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 2 * FLAT_EPSILON, None),),
            t0=_m(0),
        )
        executions = (
            _exec("I1", 1, 1, "sell", FLAT_EPSILON, 100.0),
            _exec("I1", 2, 2, "sell", FLAT_EPSILON, 100.0),
        )
        result = build_pnl_timeline(executions, (), {}, _window(), opening)
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert result.points[5].realized_pnl is None

    def test_nan_fee_makes_point_untrusted(self) -> None:
        """A non-finite fee corrupts the cumulative and withholds every component."""
        executions = (_exec("I1", 1, 0, "buy", 1.0, 100.0, fee=float("nan")),)
        marks: MarkMap = {("I1", _m(0)): 100.0}
        result = build_pnl_timeline(executions, (), marks, _window())
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl is None
        assert point.fee_pnl is None
        assert len(point.attribution) == 1
        assert point.attribution[0].origin == "unattributed"
        assert point.attribution[0].realized_pnl is None
        assert point.attribution[0].fee_pnl is None
        assert point.attribution[0].accrual_pnl is None
        assert point.attribution[0].unrealized_pnl is None
        assert _reason_rows(point) == [("cumulative_non_finite", "untrusted", "instrument", "I1")]

    def test_nan_entry_price_is_mark_incomplete(self) -> None:
        """A position opened at a NaN price withholds only its unrealized."""
        executions = (_exec("I1", 1, 0, "buy", 1.0, float("nan")),)
        marks: MarkMap = {("I1", _m(0)): 100.0}
        result = build_pnl_timeline(executions, (), marks, _window())
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.realized_pnl == 0.0
        assert _reason_rows(point) == [
            ("execution_price_invalid", "mark_incomplete", "instrument", "I1")
        ]

    def test_overflow_unrealized_is_mark_incomplete(self) -> None:
        """A finite mark and entry whose difference overflows withhold the unrealized."""
        executions = (_exec("I1", 1, 0, "buy", 1.0, 1e308),)
        marks: MarkMap = {("I1", _m(0)): -1e308}
        result = build_pnl_timeline(executions, (), marks, _window())
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.realized_pnl == 0.0
        assert _reason_rows(point) == [
            ("unrealized_non_finite", "mark_incomplete", "instrument", "I1")
        ]


class TestActivationBoundary:
    """Cover the pre-activation withholding (no backward certification of t0)."""

    def test_pre_activation_points_are_withheld(self) -> None:
        """Grid points before the anchor t0 are untrusted; t0 itself values normally.

        The anchor proves no position state before t0, so valuing a pre-t0 minute
        from the seeded book would fabricate history. The point at t0 (the seed's
        own instant) is complete.
        """
        opening = TimelineOpening(
            pools=(_opening_pool("I1", 1.0, 105.0),),
            t0=_m(2),
        )
        marks: MarkMap = {("I1", _m(0)): 90.0, ("I1", _m(1)): 95.0, ("I1", _m(2)): 105.0}
        result = build_pnl_timeline((), (), marks, _window(), opening)
        assert result.points[0].valuation_status == "incomplete"
        assert result.points[1].valuation_status == "incomplete"
        assert result.points[0].net_pnl is None
        assert result.points[2].valuation_status == "complete"
        assert result.points[2].net_pnl == pytest.approx(0.0)
        assert _reason_rows(result.points[0]) == [
            ("before_activation", "untrusted", "global", None)
        ]


class TestCorruptInputGuards:
    """Cover the fabrication/sign-dimension input guards and summation overflow."""

    def test_non_finite_seed_quantity_is_untrusted(self) -> None:
        """A seed with a non-finite quantity is tainted, never replayed.

        A NaN quantity would fabricate a finite-but-bogus realized on close (the
        kernel compares against NaN), so the instrument is withheld at ingestion.
        """
        opening = TimelineOpening(
            pools=(_opening_pool("I1", float("nan"), 100.0),),
            t0=_m(0),
        )
        result = build_pnl_timeline((), (), {("I1", _m(0)): 110.0}, _window(), opening)
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert result.points[0].realized_pnl is None
        assert _reason_rows(result.points[0]) == [
            ("seed_quantity_non_finite", "untrusted", "instrument", "I1")
        ]

    def test_negative_fill_size_is_untrusted(self) -> None:
        """A negative fill size is tainted, not sign-inverted into a short."""
        executions = (_exec("I1", 1, 0, "buy", -1.0, 100.0),)
        result = build_pnl_timeline(executions, (), {("I1", _m(0)): 90.0}, _window())
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert _reason_rows(result.points[0]) == [
            ("execution_size_invalid", "untrusted", "instrument", "I1")
        ]

    def test_non_finite_position_delta_is_untrusted(self) -> None:
        """A non-finite caller-resolved inventory delta never enters the pool."""
        executions = (_exec("I1", 1, 0, "buy", 1.0, 100.0, position_delta=float("nan")),)
        result = build_pnl_timeline(executions, (), {("I1", _m(0)): 90.0}, _window())
        assert all(point.valuation_status == "incomplete" for point in result.points)
        assert _reason_rows(result.points[0]) == [
            ("execution_size_invalid", "untrusted", "instrument", "I1")
        ]

    def test_replay_entry_arithmetic_failure_stamps_cost_basis_cause(self) -> None:
        """Finite fill inputs whose VWAP is unusable cannot escape without a cause."""
        executions = (
            _exec("I1", 1, 0, "buy", 1e308, 1e308),
            _exec("I1", 2, 0, "buy", 1e308, 1e308),
        )
        point = build_pnl_timeline(
            executions,
            (),
            {("I1", _m(0)): 1e308},
            _window(0, 0),
        ).points[0]
        assert _reason_rows(point) == [
            ("cost_basis_unavailable", "mark_incomplete", "instrument", "I1")
        ]

    def test_aggregate_unrealized_overflow_is_incomplete(self) -> None:
        """Finite per-instrument unrealizeds that overflow when summed withhold net.

        Two positions near +1e308 and two near -1e308 sum to zero in exact math,
        but floating accumulation overflows to inf; the aggregate must be withheld
        while the mark-independent cumulatives survive.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1.0),
            _exec("I3", 3, 0, "buy", 1.0, 1e308),
            _exec("I4", 4, 0, "buy", 1.0, 1e308),
        )
        marks: MarkMap = {
            ("I1", _m(0)): 1e308,
            ("I2", _m(0)): 1e308,
            ("I3", _m(0)): 1.0,
            ("I4", _m(0)): 1.0,
        }
        lineage = {
            execution.order_public_id: TimelineExecutionLineage(
                "strategy",
                None,
                f"signal-{index}",
                "live",
                f"strategy-{index}",
            )
            for index, execution in enumerate(executions)
        }
        result = build_pnl_timeline(
            executions,
            (),
            marks,
            _window(0, 0),
            lineage=lineage,
        )
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.unrealized_pnl is None
        assert point.net_pnl is None
        assert point.realized_pnl == 0.0
        assert _reason_rows(point) == [
            ("net_non_finite", "mark_incomplete", "global", None),
            ("unrealized_non_finite", "mark_incomplete", "global", None),
        ]

    def test_net_overflow_from_finite_components_is_incomplete(self) -> None:
        """A finite realized and a finite unrealized whose sum overflows withhold net."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I1", 2, 0, "sell", 1.0, 1e308),
            _exec("I2", 3, 0, "buy", 1.0, 1.0),
        )
        marks: MarkMap = {("I2", _m(0)): 1e308}
        result = build_pnl_timeline(executions, (), marks, _window(0, 0))
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.realized_pnl == pytest.approx(1e308)
        assert point.net_pnl is None
        assert point.unrealized_pnl is None
        assert _reason_rows(point) == [("net_non_finite", "mark_incomplete", "global", None)]

    def test_per_instrument_fee_overflow_is_untrusted(self) -> None:
        """Interleaved fees keep the aggregate finite while one instrument overflows.

        Cancelling ±1e308 fees across two instruments leave the summed fee total at
        zero, yet each instrument's independently accumulated fee overflows to ±inf.
        The per-instrument finiteness gate withholds the whole point so no complete
        contribution ever carries a non-finite number.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0, fee=-1e308),
            _exec("I2", 2, 0, "buy", 1.0, 100.0, fee=1e308),
            _exec("I1", 3, 0, "sell", 1.0, 100.0, fee=-1e308),
            _exec("I2", 4, 0, "sell", 1.0, 100.0, fee=1e308),
        )
        result = build_pnl_timeline(executions, (), {}, _window(0, 0))
        point = result.points[0]
        assert point.valuation_status == "incomplete"
        assert point.fee_pnl is None
        assert all(contribution.fee_pnl is None for contribution in point.per_instrument)

    def test_per_attribution_fee_overflow_is_untrusted(self) -> None:
        """Composite overflow is caught even when instrument and total fees stay finite."""
        executions = (
            _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=-1e308),
            _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=1e308),
            _exec("I3", 3, 0, "buy", 0.0, 100.0, fee=-1e308),
            _exec("I4", 4, 0, "buy", 0.0, 100.0, fee=1e308),
        )
        lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I2-2": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
            "order-I3-3": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I4-4": TimelineExecutionLineage(
                "strategy", None, "signal-1", "live", "momentum"
            ),
        }
        point = build_pnl_timeline(executions, (), {}, _window(0, 0), lineage=lineage).points[0]
        assert point.valuation_status == "incomplete"
        assert point.fee_pnl is None
        assert {bucket.origin for bucket in point.attribution} == {"manual", "system"}
        assert all(bucket.fee_pnl is None for bucket in point.attribution)
        assert _reason_rows(point) == [
            ("attribution_value_non_finite", "untrusted", "global", None)
        ]

    def test_unrealized_attribution_overflow_names_triggering_instrument(self) -> None:
        """Finite instrument values can overflow one bucket and retain its trigger."""
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 1.0),
            _exec("I2", 2, 0, "buy", 1.0, 1.0),
        )
        marks: MarkMap = {
            ("I1", _m(0)): 1e308,
            ("I2", _m(0)): 1e308,
        }
        point = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        assert _reason_rows(point) == [
            (
                "attribution_value_non_finite",
                "mark_incomplete",
                "instrument",
                "I2",
            )
        ]


class TestAllocateByWeightsConservation:
    """What the pro-rata split does and does NOT guarantee.

    The docstring on ``_allocate_by_weights`` asserted for a long time that the
    shares sum back to the source amount. They do not, and three separate P&L
    designs leaned on that false invariant before a measurement caught it. These
    tests pin the truth so the fourth does not.
    """

    def test_the_split_does_not_conserve_the_amount(self) -> None:
        """A reproducing counterexample, hex for hex.

        ``amount - sum(others)`` repairs ONE pairing; re-summing every key is a
        DIFFERENT pairing, and since CPython 3.12 the builtin ``sum`` is
        Neumaier-compensated, so the two do not agree. A naive left-to-right sum
        of this same input DOES land on the amount — the compensation the rest of
        the module depends on is exactly what exposes the gap.
        """
        amount = float.fromhex("0x1.e9074940cb723p-30")
        weights = {
            ("plan", "s0"): float.fromhex("0x1.47363da6833a8p+19"),
            ("plan", "s1"): float.fromhex("0x1.c34ca4df56dc2p+19"),
            ("plan", "s2"): float.fromhex("0x1.a75e1050ccab3p+19"),
            ("plan", "s3"): float.fromhex("0x1.7f4bc9abe1a09p+15"),
        }
        shares = _allocate_by_weights(amount, weights)
        assert sum(shares.values()) != amount
        assert math.fsum([*shares.values(), -amount]) != 0.0

    def test_a_conserving_split_is_still_the_common_case(self) -> None:
        """The residue rule works most of the time, which is why this went unseen."""
        amount = 100.0
        weights = {("plan", "a"): 1.0, ("plan", "b"): 3.0}
        shares = _allocate_by_weights(amount, weights)
        assert math.fsum([*shares.values(), -amount]) == 0.0


def _exact(units: int) -> ExactSum:
    """Return an accumulator holding ``units`` exact scale units."""
    accumulator = ExactSum()
    accumulator.add_units(units)
    return accumulator


class TestPublishedFlowFamily:
    """The publication rule: conservation, faithful totals, neighbour finals."""

    def test_point_publication_never_recovers_a_conservation_failure(self) -> None:
        """Preserve the corruption refusal before bounded recovery.

        Given: A family whose exact aggregate has no matching instrument units,
        When: Point publication receives otherwise finite cumulative values,
        Then: It retains the reconciliation failure and spends no recovery visits.
        """
        empty = _empty_exact_cumulatives()
        corrupt = _ExactCumulatives({}, {}, _exact(exact_units_of(1.0)))
        cumulatives = _PointCumulatives(
            realized_by_instrument={},
            fee_by_instrument={},
            accrual_by_instrument={},
            realized_by_attribution={},
            fee_by_attribution={},
            accrual_by_attribution={},
            realized_total=1.0,
            fee_total=0.0,
            accrual_total=0.0,
            realized_exact=corrupt,
            fee_exact=empty,
            accrual_exact=empty,
        )
        result = pnl_timeline._published_point_flows(cumulatives, ["I1"], [("manual", None)])
        assert result == "instrument_reconciliation_failed"
        assert cumulatives.flow_recoveries[0].budget.remaining_key_visits == 262_144

    @pytest.mark.parametrize("extra_zero_keys", [0, 63])
    def test_recovery_snapshots_absent_zero_keys_only_inside_its_size_bound(
        self, extra_zero_keys: int
    ) -> None:
        """Bound signature construction while preserving every admitted zero key.

        Given: Empty exact maps and complete ordered publication keys,
        When: Their total count is either admitted or greater than 64,
        Then: Recovery preserves admitted zeros and refuses oversized work untouched.
        """
        keys: list[AttributionKey] = [("manual", None)]
        keys.extend(("system", f"zero-{index}") for index in range(extra_zero_keys))
        recovery = pnl_timeline._new_flow_recoveries()[0]
        projection = pnl_timeline._recover_flow_family(
            _empty_exact_cumulatives(), ["I1"], keys, recovery
        )
        if extra_zero_keys:
            assert projection is None
            assert recovery.budget.remaining_key_visits == 262_144
        else:
            assert projection is not None
            assert projection.by_instrument == {"I1": 0.0}
            assert projection.by_attribution == {("manual", None): 0.0}

    def test_a_conservation_violation_fails_with_suspicion(self) -> None:
        """A bucket the key list cannot see is corruption, not rounding."""
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={},
                by_attribution={},
                total=_exact(exact_units_of(1.0)),
            ),
            ["I1"],
            [("manual", None)],
        )
        assert family == "instrument_reconciliation_failed"

    def test_attribution_conservation_is_checked_separately(self) -> None:
        """Instrument buckets conserving cannot excuse attribution buckets."""
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={"I1": _exact(exact_units_of(1.0))},
                by_attribution={},
                total=_exact(exact_units_of(1.0)),
            ),
            ["I1"],
            [("manual", None)],
        )
        assert family == "attribution_reconciliation_failed"

    def test_unrepresentable_instrument_buckets_fail_without_suspicion(self) -> None:
        """A bucket of exactly ``1e20 - 1`` has no faithful float projection."""
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={
                    "I1": _exact(-exact_units_of(1e20)),
                    "I2": _exact(exact_units_of(1e20) - exact_units_of(1.0)),
                },
                by_attribution={("manual", None): _exact(-exact_units_of(1.0))},
                total=_exact(-exact_units_of(1.0)),
            ),
            ["I1", "I2"],
            [("manual", None)],
        )
        assert family == "instrument_sum_unrepresentable"

    def test_the_second_faithful_rounding_can_carry_the_point(self) -> None:
        """When the nearest double cannot be summed to, its neighbour may be.

        The bucket units come from a measured constellation whose exact total
        sits between two doubles, and only the farther faithful rounding is
        reachable by the stable-order sum. Publishing it is legitimate — it
        still brackets the exact value — where any third candidate would not
        be a rounding at all.
        """
        bucket_units = (
            exact_units_of(-0.047064),
            exact_units_of(-0.013618) - 2,
            exact_units_of(0.041677) - 2,
        )
        total_units = sum(bucket_units)
        candidates = faithful_roundings(total_units)
        assert candidates == (-0.019005000000000005, -0.019005)
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={
                    "I1": _exact(bucket_units[0]),
                    "I2": _exact(bucket_units[1]),
                    "I3": _exact(bucket_units[2]),
                },
                by_attribution={("manual", None): _exact(total_units)},
                total=_exact(total_units),
            ),
            ["I1", "I2", "I3"],
            [("manual", None)],
        )
        assert isinstance(family, _PublishedFlowFamily)
        assert family.total == -0.019005
        instrument_values = [family.by_instrument[key] for key in ("I1", "I2", "I3")]
        assert sum(instrument_values) == family.total
        assert sum(family.by_attribution.values()) == family.total

    def test_the_production_outage_head_minutes_publish_after_widening(self) -> None:
        """The 2026-08-04 22:04-22:06Z constellation, in its exact unit states.

        The whole attribution total sits in the manual bucket while the
        unattributed bucket is an exact zero, so the final-bucket absorber has
        nothing to absorb with, and the two instrument fee buckets only re-sum
        under a one-ULP deviation of a NON-final bucket. The narrow pass
        withheld these three dark minutes; the widened single-bucket-absorber
        pass publishes them at the nearest faithful total with both dimensions
        re-summing exactly. Unit states captured read-only from production by
        the holzera session on 2026-08-26.
        """
        first_instrument_units = int(
            "-31378767094001690293669370977473783373828376043451609560158"
            "628152779256245858175634088633858837577766606739788017970483"
            "758397051507786221916898114386704187961460738307888839501061"
            "639150440069930251252338841490926609350634857959490270239661"
            "618829403922788457461004232236273328372288263456057836202531"
            "188462363667119076278272"
        )
        second_instrument_units = int(
            "-23004432904149005275989883835267863685199748614853026719369"
            "402429353451572236394680734334070877075510514934425463958816"
            "670144897911112238929110868360190382790233175362177792664256"
            "662437508953565813481030854454027271402589357426186717040838"
            "910386903924883751047883161899729303769771926429298156189185"
            "36861490481317049008128"
        )
        first_key = "019e874c-d555-72c3-847d-915741bc8d0e"
        second_key = "019e874d-cf71-72f4-9771-aae3856fea0a"
        total_units = first_instrument_units + second_instrument_units
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={
                    first_key: _exact(first_instrument_units),
                    second_key: _exact(second_instrument_units),
                },
                by_attribution={
                    ("manual", None): _exact(total_units),
                    ("unattributed", None): _exact(0),
                },
                total=_exact(total_units),
            ),
            [first_key, second_key],
            [("manual", None), ("unattributed", None)],
        )
        assert isinstance(family, _PublishedFlowFamily)
        assert family.total == -0.1663974083
        assert family.by_instrument[first_key] + family.by_instrument[second_key] == family.total
        assert (
            sum(
                (
                    family.by_attribution[("manual", None)],
                    family.by_attribution[("unattributed", None)],
                )
            )
            == family.total
        )
        assert family.by_attribution[("unattributed", None)] == 0.0

    def test_an_infinite_accrual_latches_instead_of_raising(self) -> None:
        """A non-finite flow rides the allocation's latch path and withholds.

        ``math.fsum`` would raise here; the exact accumulators must instead
        latch the unattributed bucket and let the point withhold under the
        established non-finite reason.
        """
        executions = (_exec("I1", 1, 0, "buy", 1.0, 100.0),)
        accruals = (TimelineAccrual("I1", _m(0) + timedelta(seconds=30), math.inf),)
        marks: MarkMap = {("I1", _m(1)): 100.0}
        point = build_pnl_timeline(executions, accruals, marks, _window(0, 1)).points[1]
        assert point.valuation_status == "incomplete"
        assert point.accrual_pnl is None
        assert ("cumulative_non_finite", "untrusted", "instrument", "I1") in _reason_rows(point)

    def test_a_finite_total_never_publishes_an_infinity(self) -> None:
        """The reviewer's counterexample: buckets whose float sum overflows.

        The exact total is finite (one unit above the largest double's count),
        but the stable-order bucket sum overflows every candidate. Before the
        infinite-neighbour fix the ``inf`` faithful-rounding candidate matched
        that overflow and the point PUBLISHED ``inf`` under a mark-failure
        reason, escaping the row-preserving withhold set. It must refuse as a
        pure representability failure instead.
        """
        max_units = exact_units_of(1.7976931348623157e308)
        bucket_units = (max_units, max_units, -max_units + 1)
        family = _published_flow_family(
            _ExactCumulatives(
                by_instrument={
                    "I1": _exact(bucket_units[0]),
                    "I2": _exact(bucket_units[1]),
                    "I3": _exact(bucket_units[2]),
                },
                by_attribution={("manual", None): _exact(sum(bucket_units))},
                total=_exact(sum(bucket_units)),
            ),
            ["I1", "I2", "I3"],
            [("manual", None)],
        )
        assert family == "instrument_sum_unrepresentable"

    def test_an_infinite_fee_on_a_flip_latches_the_opening_bucket(self) -> None:
        """The flip split cannot express a non-finite fee in exact units.

        The closing share and the opening remainder both inherit the
        infinity, so the whole attribution family latches and the point
        withholds under the instrument's non-finite reason instead of raising
        inside ``as_integer_ratio``.
        """
        executions = (
            _exec("I1", 1, 0, "buy", 1.0, 100.0),
            _exec("I1", 2, 0, "sell", 2.0, 100.0, fee=math.inf),
        )
        marks: MarkMap = {("I1", _m(0)): 100.0}
        point = build_pnl_timeline(executions, (), marks, _window(0, 0)).points[0]
        assert point.valuation_status == "incomplete"
        assert point.fee_pnl is None
        assert ("cumulative_non_finite", "untrusted", "instrument", "I1") in _reason_rows(point)


class TestAdjustedTotalFallback:
    """Cover the 5A.18 (a″) public-read adjusted-total flow fallback."""

    _PLN_TOTAL = (
        -16187040773089496689807813778615044681873555847504026964709744282801324220636663165141420382999691947667737329626062877669405702741424182330992699763554396228386556886607244170576859028906793708002794870342794738304763884267161140975065380223652479163254244609630524029572230521452066859450989515298031448105643567097053184
    )
    _PLN_INST = (
        5361476197134840320096735317440546918520996399417344764382578331621090648590857901786894243669468614905325299253947376625787145163081905307946713932148370702392918455230133447041578288870780239940661915775715845443631879060247800307003540034719339353640155446539419963913051893705241878671894422578636794903279211867275264,
        -112164005775907702666686220246966565620777309509136256407691393787668115464736441634535938865555355429056828434059161354702954508170558866159192566833205993835219791543018946787285655173245396494637753481040334352474621014061538369487798964455533222381259743213793472643126434325689830651866824453359369815080251510717677568,
        90615488805683365656781671150910974020382757262214884678599071173245700595508920567607624238886194866483765805179151100407761660266052778520253153137503226904440316201181569169667217855467822546694296694921823768726225250734129428205730044197161403864365343157623528649641151910532521913743940515482701572071328731753349120,
    )
    _PLN_ATTR = (
        -102487506302311749445472305063199727752442905566769588598069958233747763487429829947722515539591971378672815641467717170021876982787320767818859678549992612942370688053644763016454268763561576421322763633113261963003452712972741387650513242708956567096885611408519695897324066021364506479756910441762607296829607598792638464,
        86300465529222252755664491284584683070569349719265561633360213950946439266793166782581095156592279431005078311841654292352471280045896585487866978786438216713984131167037518845877409734654782713319968762770467224698688828705580246675447862485304087933631366798889171867751835499912439620305920926464575848723964031695585280,
    )

    def _decompose_units(self, units: int) -> list[float]:
        """Decompose an exact unit integer into exact IEEE-754 double summands."""
        remaining = units
        terms: list[float] = []
        while remaining:
            term = project_units(remaining)
            terms.append(term)
            remaining -= exact_units_of(term)
        return terms

    def _pln_realized_constellation(
        self,
    ) -> tuple[tuple[TimelineExecution, ...], dict[str, TimelineExecutionLineage]]:
        """Build round-trip executions matching the exact PLN fixture units."""
        cells: tuple[tuple[str, tuple[str, str | None], int], ...] = (
            ("I0", ("manual", None), self._PLN_INST[0]),
            ("I2", ("plan", "dca"), self._PLN_ATTR[1] - (self._PLN_ATTR[1] - self._PLN_INST[2])),
            ("I1", ("manual", None), self._PLN_ATTR[0] - self._PLN_INST[0]),
            ("I1", ("plan", "dca"), self._PLN_ATTR[1] - self._PLN_INST[2]),
        )
        executions: list[TimelineExecution] = []
        lineage: dict[str, TimelineExecutionLineage] = {}
        scope_by_inst = {"I0": 0, "I1": 0, "I2": 0}
        for instrument, (origin, strategy), cell_units in cells:
            for term in self._decompose_units(cell_units):
                open_price, close_price = (
                    (term, 2.0 * term) if term > 0.0 else (2.0 * (-term), -term)
                )
                for side, price in (("buy", open_price), ("sell", close_price)):
                    scope_by_inst[instrument] += 1
                    seq = scope_by_inst[instrument]
                    fill = _exec(instrument, seq, 0, side, 1.0, price)
                    executions.append(fill)
                    if origin == "manual":
                        lineage[fill.order_public_id] = TimelineExecutionLineage(
                            "rest", None, None, "live", None
                        )
                    else:
                        lineage[fill.order_public_id] = TimelineExecutionLineage(
                            "strategy", None, "sig-1", "live", strategy
                        )
        return tuple(executions), lineage

    def test_pln_fixture_realized_constellation_publishes_only_on_public_read(self) -> None:
        """Gate the adjusted-total fallback strictly behind ``TimelineWindow.public_read``.

        Given: A timeline replay reproducing the exact PLN fixture realized family.
        When: Built with ``public_read=False`` and again with ``public_read=True``.
        Then: ``public_read=False`` withholds with ``attribution_sum_unrepresentable`` and
            no disclosure, while ``public_read=True`` publishes ``-0.07997460753815056``,
            exact sum invariants in both dimensions, and full absorber disclosure.
        """
        executions, lineage = self._pln_realized_constellation()
        withheld = build_pnl_timeline(executions, (), {}, _window(0, 0), lineage=lineage).points[0]
        assert withheld.valuation_status == "incomplete"
        assert _reason_rows(withheld) == [
            ("attribution_sum_unrepresentable", "untrusted", "global", None)
        ]
        assert withheld.total_rounding_adjusted is False
        assert withheld.total_deviation_ulps is None
        assert withheld.absorber_deviation_ulps is None
        assert withheld.instrument_absorber_id is None
        assert withheld.attribution_absorber_key is None

        public_window = replace(_window(0, 0), public_read=True)
        published = build_pnl_timeline(executions, (), {}, public_window, lineage=lineage).points[0]
        assert published.valuation_status == "complete"
        assert published.realized_pnl == -0.07997460753815056
        assert published.total_rounding_adjusted is True
        assert published.total_deviation_ulps == pytest.approx(1.85, abs=0.01)
        assert published.absorber_deviation_ulps == pytest.approx(1.77, abs=0.01)
        assert published.instrument_absorber_id == "I0"
        assert published.attribution_absorber_key is None
        _assert_exact_attribution_sums(published)

    def test_usd_native_published_points_are_bit_identical_across_public_read(self) -> None:
        """Keep existing Pass 1, Pass 2, and faithful-recovery points bit-identical.

        Given: Native executions publishing under Pass 1, Pass 2 widening, and
            bounded faithful recovery.
        When: Built with ``public_read=False`` and ``public_read=True``.
        Then: Every published point is bit-identical and leaves
            ``total_rounding_adjusted`` at ``False``.
        """
        unit = math.ulp(20.0)
        deltas = (32.0, 0.875 * unit, 120.0, 1.875 * unit, -132.0, 2.875 * unit)
        executions = tuple(
            _exec("I1", index, 0, "buy", 0.0, 100.0, fee=-delta)
            for index, delta in enumerate(deltas, start=1)
        ) + (
            _exec("I1", 7, 0, "buy", 1.0, 100.0),
            _exec("I2", 1, 0, "buy", 1.0, 100.0),
        )
        owners = (
            TimelineExecutionLineage("rest", None, None, "live", None),
            TimelineExecutionLineage("strategy", "plan-1", "signal-1", "live", "dca"),
            TimelineExecutionLineage("strategy", None, "signal-2", "live", "rebalance"),
        )
        lineage = {
            execution.order_public_id: owners[index // 2]
            for index, execution in enumerate(executions[:6])
        }
        lineage[executions[6].order_public_id] = owners[0]
        lineage[executions[7].order_public_id] = owners[1]
        marks: MarkMap = {("I1", _m(0)): 101.0, ("I2", _m(0)): 99.0}
        baseline = build_pnl_timeline(executions, (), marks, _window(0, 0), lineage=lineage)
        public = build_pnl_timeline(
            executions,
            (),
            marks,
            replace(_window(0, 0), public_read=True),
            lineage=lineage,
        )
        assert baseline == public
        assert public.points[0].valuation_status == "complete"
        assert public.points[0].fee_pnl == 20.00000000000002
        assert public.points[0].total_rounding_adjusted is False

    def test_public_read_never_runs_adjusted_fallback_after_budget_or_cap_abort(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Do not invoke ``(a″)`` after budget exhaustion, branch-cap, or key-cap aborts.

        Given: The PLN fixture under zero budget, 13 inexact branches, or >64 keys,
            with ``adjust_flow_family`` guarded to fail if called.
        When: Built or evaluated with ``public_read=True``.
        Then: Every point withholds with the historical reason and ``(a″)`` is never called.
        """
        executions, lineage = self._pln_realized_constellation()
        public_window = replace(_window(0, 0), public_read=True)

        def forbid_adjust(*_args: object, **_kwargs: object) -> None:
            """Fail immediately if ``(a″)`` is reached after any abort."""
            raise AssertionError("adjust_flow_family must not run on budget or cap aborts")

        monkeypatch.setattr(pnl_faithful_recovery, "adjust_flow_family", forbid_adjust)

        def zero_budget() -> FaithfulRecoveryBudget:
            """Return an exhausted budget forcing a recovery abort."""
            return FaithfulRecoveryBudget(0)

        monkeypatch.setattr(pnl_timeline, "FaithfulRecoveryBudget", zero_budget)
        budget_point = build_pnl_timeline(
            executions, (), {}, public_window, lineage=lineage
        ).points[0]
        assert budget_point.valuation_status == "incomplete"
        assert _reason_rows(budget_point) == [
            ("attribution_sum_unrepresentable", "untrusted", "global", None)
        ]
        assert budget_point.total_rounding_adjusted is False

        monkeypatch.undo()
        monkeypatch.setattr(pnl_faithful_recovery, "adjust_flow_family", forbid_adjust)
        u = math.ulp(1.0)
        branch_execs: list[TimelineExecution] = []
        for idx in range(12):
            branch_execs.append(_exec(f"B{idx:02d}", 1, 0, "buy", 0.0, 100.0, fee=-1.0))
            branch_execs.append(_exec(f"B{idx:02d}", 2, 0, "buy", 0.0, 100.0, fee=-0.375 * u))
        branch_execs.append(_exec("B12", 1, 0, "buy", 0.0, 100.0, fee=12.0))
        branch_execs.append(_exec("B12", 2, 0, "buy", 0.0, 100.0, fee=-0.375 * u))
        branch_point = build_pnl_timeline(tuple(branch_execs), (), {}, public_window).points[0]
        assert branch_point.valuation_status == "incomplete"
        assert branch_point.total_rounding_adjusted is False

        assert (
            pnl_timeline._resolve_unrepresentable_family(
                _empty_exact_cumulatives(),
                ([f"I{idx:02d}" for idx in range(65)], [("manual", None)]),
                pnl_timeline._new_flow_recoveries()[0],
                public_read=True,
            )
            is None
        )

    def test_public_read_disclosure_covers_attribution_absorber_mark_incomplete_and_refusal(
        self,
    ) -> None:
        """Disclose attribution absorbers, retain flow adjustment on mark gaps, and fail closed.

        Given: An open-position PLN constellation missing its mark (mark-incomplete),
            an attribution-absorber unit constellation, and an unrepresentable
            >8u family under ``public_read=True``.
        When: Point valuation runs across all three cases.
        Then: Mark-incomplete retains ``total_rounding_adjusted=True``, attribution
            absorbers populate ``attribution_absorber_key``, and >8u refuses cleanly.
        """
        executions, lineage = self._pln_realized_constellation()
        open_fill = _exec("I0", 99, 0, "buy", 1.0, 100.0)
        lineage[open_fill.order_public_id] = TimelineExecutionLineage(
            "rest", None, None, "live", None
        )
        mark_incomplete = build_pnl_timeline(
            (*executions, open_fill),
            (),
            {},
            replace(_window(0, 0), public_read=True),
            lineage=lineage,
        ).points[0]
        assert mark_incomplete.valuation_status == "incomplete"
        assert _reason_rows(mark_incomplete) == [
            ("mark_unavailable", "mark_incomplete", "instrument", "I0")
        ]
        assert mark_incomplete.realized_pnl == -0.07997460753815056
        assert mark_incomplete.total_rounding_adjusted is True
        assert mark_incomplete.instrument_absorber_id == "I0"
        assert mark_incomplete.attribution_absorber_key is None

        attr_family = _ExactCumulatives(
            by_instrument={f"I{idx}": _exact(units) for idx, units in enumerate(self._PLN_ATTR)},
            by_attribution={
                ("manual", None): _exact(self._PLN_INST[0]),
                ("plan", "dca"): _exact(self._PLN_INST[1]),
                ("system", "s"): _exact(self._PLN_INST[2]),
            },
            total=_exact(self._PLN_TOTAL),
        )
        attr_cumulatives = _PointCumulatives(
            realized_by_instrument={},
            fee_by_instrument={},
            accrual_by_instrument={},
            realized_by_attribution={},
            fee_by_attribution={},
            accrual_by_attribution={},
            realized_total=0.0,
            fee_total=0.0,
            accrual_total=0.0,
            realized_exact=attr_family,
            fee_exact=_empty_exact_cumulatives(),
            accrual_exact=_empty_exact_cumulatives(),
        )
        attr_outcome = pnl_timeline._published_point_flows_outcome(
            attr_cumulatives,
            ["I0", "I1"],
            [("manual", None), ("plan", "dca"), ("system", "s")],
            public_read=True,
        )
        assert not isinstance(attr_outcome, str)
        disclosure = attr_outcome[3]
        assert disclosure.total_rounding_adjusted is True
        assert disclosure.instrument_absorber_id is None
        assert disclosure.attribution_absorber_key == ("manual", None)

        too_far_execs = (
            _exec("I1", 1, 0, "buy", 0.0, 100.0, fee=1e20),
            _exec("I2", 2, 0, "buy", 0.0, 100.0, fee=-1e20),
            _exec("I3", 3, 0, "buy", 0.0, 100.0, fee=1.0),
        )
        too_far_lineage = {
            "order-I1-1": TimelineExecutionLineage("rest", None, None, "live", None),
            "order-I2-2": TimelineExecutionLineage("strategy", None, "s1", "live", "momentum"),
            "order-I3-3": TimelineExecutionLineage("strategy", None, "s1", "live", "momentum"),
        }
        refused = build_pnl_timeline(
            too_far_execs,
            (),
            {},
            replace(_window(0, 0), public_read=True),
            lineage=too_far_lineage,
        ).points[0]
        assert refused.valuation_status == "incomplete"
        assert _reason_rows(refused) == [
            ("attribution_sum_unrepresentable", "untrusted", "global", None)
        ]
        assert refused.total_rounding_adjusted is False

    def test_public_read_disclosure_merges_multiple_adjusted_families_and_legacy_helper(
        self,
    ) -> None:
        """Aggregate multi-family disclosure maxima while keeping legacy helpers private.

        Given: A point cumulatives object whose realized family adjusts on an
            instrument absorber, whose fee family adjusts on an attribution
            absorber, and a native exact family for the legacy helper.
        When: ``_published_point_flows_outcome(..., public_read=True)`` and
            legacy ``_published_point_flows(...)`` run.
        Then: Point disclosure takes ``max`` deviations and reports absorber
            identities only for the family with the largest total deviation
            (ties resolved realized, fee, accrual), while legacy ``_published_point_flows``
            still withholds the fixture under default ``public_read=False`` and
            returns a three-tuple on exact inputs.
        """
        inst_family = _ExactCumulatives(
            by_instrument={f"I{idx}": _exact(units) for idx, units in enumerate(self._PLN_INST)},
            by_attribution={
                ("manual", None): _exact(self._PLN_ATTR[0]),
                ("plan", "dca"): _exact(self._PLN_ATTR[1]),
            },
            total=_exact(self._PLN_TOTAL),
        )
        attr_family = _ExactCumulatives(
            by_instrument={f"I{idx}": _exact(units) for idx, units in enumerate(self._PLN_ATTR)},
            by_attribution={
                ("manual", None): _exact(self._PLN_INST[0]),
                ("plan", "dca"): _exact(self._PLN_INST[1]),
                ("system", "s"): _exact(self._PLN_INST[2]),
            },
            total=_exact(self._PLN_TOTAL),
        )
        multi = _PointCumulatives(
            realized_by_instrument={},
            fee_by_instrument={},
            accrual_by_instrument={},
            realized_by_attribution={},
            fee_by_attribution={},
            accrual_by_attribution={},
            realized_total=0.0,
            fee_total=0.0,
            accrual_total=0.0,
            realized_exact=inst_family,
            fee_exact=attr_family,
            accrual_exact=_empty_exact_cumulatives(),
        )
        assert (
            pnl_timeline._published_point_flows(
                multi, ["I0", "I1", "I2"], [("manual", None), ("plan", "dca"), ("system", "s")]
            )
            == "attribution_sum_unrepresentable"
        )
        merged = pnl_timeline._published_point_flows_outcome(
            multi,
            ["I0", "I1", "I2"],
            [("manual", None), ("plan", "dca"), ("system", "s")],
            public_read=True,
        )
        assert not isinstance(merged, str)
        disclosure = merged[3]
        assert disclosure.total_rounding_adjusted is True
        assert disclosure.total_deviation_ulps == pytest.approx(1.85, abs=0.01)
        assert disclosure.absorber_deviation_ulps == pytest.approx(1.77, abs=0.01)
        assert disclosure.instrument_absorber_id == "I0"
        assert disclosure.attribution_absorber_key is None

        native = _PointCumulatives(
            realized_by_instrument={},
            fee_by_instrument={},
            accrual_by_instrument={},
            realized_by_attribution={},
            fee_by_attribution={},
            accrual_by_attribution={},
            realized_total=0.0,
            fee_total=0.0,
            accrual_total=0.0,
            realized_exact=_empty_exact_cumulatives(),
            fee_exact=_empty_exact_cumulatives(),
            accrual_exact=_empty_exact_cumulatives(),
        )
        legacy = pnl_timeline._published_point_flows(native, ["I0"], [("manual", None)])
        assert isinstance(legacy, tuple)
        assert len(legacy) == 3
        assert legacy[0].total == 0.0


def test_disclosure_reports_the_family_with_the_largest_exact_deviation() -> None:
    """Pick the reported absorber by exact deviation units, not float quotients.

    Given: Two adjusted families whose float ``total_deviation_ulps`` tie while
        their exact deviation units differ, the larger one second.
    When: The point disclosure is aggregated.
    Then: The absorber identity comes from the family with the larger exact
        deviation, and the earlier family wins a genuine exact tie.
    """
    first = AdjustedFlowProjection[str, AttributionKey](
        total=0.0,
        instruments={},
        attributions={},
        total_deviation_ulps=2.0,
        absorber_deviation_ulps=1.0,
        absorber_key="I0",
        absorber_dimension="instrument",
        total_deviation_units=10,
    )
    second = AdjustedFlowProjection[str, AttributionKey](
        total=0.0,
        instruments={},
        attributions={},
        total_deviation_ulps=2.0,
        absorber_deviation_ulps=3.0,
        absorber_key=("manual", None),
        absorber_dimension="attribution",
        total_deviation_units=11,
    )
    disclosure = pnl_timeline._disclosure_from_adjustments([first, second])
    assert disclosure.attribution_absorber_key == ("manual", None)
    assert disclosure.instrument_absorber_id is None
    assert disclosure.absorber_deviation_ulps == 3.0
    tied = pnl_timeline._disclosure_from_adjustments(
        [first, replace(second, total_deviation_units=10)]
    )
    assert tied.instrument_absorber_id == "I0"
    assert tied.attribution_absorber_key is None
