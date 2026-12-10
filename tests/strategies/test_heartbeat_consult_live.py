"""Tests for the live HeartbeatConsultLive strategy.

Covers construction fail-fast validation (live-only venue, single output,
configured lot, exit and ceiling parameter bounds), the restart-reconcile
flat target, AI-approved lot entries, the veto semantics of every
non-approved consult outcome (a timeout is a veto, never a fall-through),
the strategy-side notional ceiling, the rule-based time and stop exits,
fail-soft emission and the replay reset. The consult itself is mocked, and
the approved entry test inspects the envelope produced by the real emitter.
"""

import math
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.ai_review.service import AiReviewDecisionOutcome
from snapper.application.services.signals.service import signal_service
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import AiReviewStatusEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSideEnum
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies.base import StrategyConfig
from snapper.strategies.heartbeat_consult import DEFAULT_CONSULT_DEADLINE_SECONDS
from snapper.strategies.heartbeat_consult_live import DEFAULT_MAX_ENTRY_NOTIONAL
from snapper.strategies.heartbeat_consult_live import DEFAULT_MAX_HOLD_BARS
from snapper.strategies.heartbeat_consult_live import DEFAULT_STOP_LOSS_PCT
from snapper.strategies.heartbeat_consult_live import HeartbeatConsultLive
from snapper.strategies.heartbeat_consult_live import _int_param
from snapper.strategies.heartbeat_consult_live import _positive_float_param

_OPEN_AT = datetime(2026, 7, 3, 12, 0, tzinfo=UTC)
_INSTRUMENT = "BTC-EUR"
_LOT = 0.0004
_ENTRY_CLOSE = 50000.0


@pytest.fixture(autouse=True)
def _mock_signal_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace signal persistence with a no-op for these unit tests."""
    monkeypatch.setattr(signal_service, "store_signal", AsyncMock(return_value=""))


def _live_params(**overrides: JsonValue) -> JsonObject:
    """Build valid live consult params, overridable per test."""
    params: JsonObject = {
        "ai_review_user_public_id": str(uuid7()),
        "ai_review_strategy_public_id": str(uuid7()),
        "ai_review_deadline_seconds": DEFAULT_CONSULT_DEADLINE_SECONDS,
        "max_hold_bars": 2,
        "stop_loss_pct": 3.0,
        "max_entry_notional": 25.0,
    }
    params.update(overrides)
    return params


def _config(
    *,
    exchange: OrderExchange = ExchangeEnum.KRAKEN,
    outputs: list[str] | None = None,
    params: JsonObject | None = None,
    order_base_qty: int | float | None = _LOT,
    max_order_base_qty: int | float = _LOT,
) -> StrategyConfig:
    """Build a scoped strategy config with live Kraken defaults."""
    return StrategyConfig(
        name="heartbeat_consult_live_test",
        strategy_class="HeartbeatConsultLive",
        inputs=["market.kraken.BTC-EUR.candles.1h"],
        outputs=[_INSTRUMENT] if outputs is None else outputs,
        exchange=exchange,
        params=_live_params() if params is None else params,
        wallet_public_id=str(uuid7()),
        operator_public_id=str(uuid7()),
        order_base_qty=order_base_qty,
        max_order_base_qty=max_order_base_qty,
    )


def _candle(bar: int = 0, close: float = _ENTRY_CLOSE) -> CandleData:
    """Build a 1h kraken BTC-EUR candle ``bar`` windows after the first."""
    open_at = _OPEN_AT + timedelta(hours=bar)
    return CandleData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        instrument=_INSTRUMENT,
        timeframe="1h",
        open=close - 100,
        high=close + 100,
        low=close - 200,
        close=close,
        volume=10.0,
        exchange="kraken",
        timestamp=open_at,
        open_at=open_at,
    )


def _outcome(status: AiReviewStatusEnum) -> AiReviewDecisionOutcome:
    """Build a terminal consult outcome with the given status."""
    return AiReviewDecisionOutcome(
        review_public_id=str(uuid7()),
        status=status,
        resolution_mode=None,
        decision=None,
        rationale=None,
        dispatch_version=1,
        responding_delegate_public_id=str(uuid7()),
    )


def _approved_outcome() -> AiReviewDecisionOutcome:
    """Build a terminal approved outcome."""
    return _outcome(AiReviewStatusEnum.RESOLVED_APPROVED)


def _rejected_outcome() -> AiReviewDecisionOutcome:
    """Build a terminal rejected outcome."""
    return _outcome(AiReviewStatusEnum.RESOLVED_REJECTED)


async def _drain_round(strategy: HeartbeatConsultLive) -> None:
    """Await the strategy's detached consult round to completion."""
    task = strategy._consult_task
    if task is not None:
        await task


class _Harness:
    """A live strategy with its consult and emit paths replaced by mocks.

    Attributes:
        strategy: The strategy under test.
        consult: Mock standing in for ``_consult``.
        emit: Mock standing in for ``emit_signal``.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        outcome: AiReviewDecisionOutcome | None,
        config: StrategyConfig | None = None,
    ) -> None:
        """Construct the strategy and install the mocks.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            outcome: The outcome every consult resolves to.
            config: Optional config; the default valid live config otherwise.
        """
        self.strategy = HeartbeatConsultLive(config if config is not None else _config())
        self.consult = AsyncMock(return_value=outcome)
        self.emit = AsyncMock()
        monkeypatch.setattr(self.strategy, "_consult", self.consult)
        monkeypatch.setattr(self.strategy, "emit_signal", self.emit)

    async def feed(self, bar: int, close: float = _ENTRY_CLOSE) -> None:
        """Deliver one candle and drain any detached consult round.

        Args:
            bar: Window index relative to the first window.
            close: Candle close price.
        """
        assert await self.strategy.on_candle(_INSTRUMENT, _candle(bar, close)) is None
        await _drain_round(self.strategy)

    async def enter(self) -> None:
        """Reconcile on window 0 and open the position on window 1."""
        await self.feed(0)
        await self.feed(1)
        assert self.strategy.in_position

    def strengths(self) -> list[float]:
        """Return the strength of every emitted signal, in order."""
        return [call.args[0].strength for call in self.emit.await_args_list]


class TestParamValidators:
    """Branch coverage for the module-level parameter validators."""

    @pytest.mark.parametrize("value", [True, "5", None, 2.5])
    def test_int_param_rejects_non_integers(self, value: object) -> None:
        """Verify booleans, strings, None and fractional floats are rejected.

        Given: A value that is not an integral number,
        When: _int_param validates it,
        Then: ValueError names the integer requirement.
        """
        with pytest.raises(ValueError, match="'bars' must be an integer"):
            _int_param("bars", value, 1, 10)

    @pytest.mark.parametrize(("value", "expected"), [(3, 3), (3.0, 3), (1, 1), (10, 10)])
    def test_int_param_accepts_integral_values(self, value: object, expected: int) -> None:
        """Verify ints and integral floats inside the inclusive range pass.

        Given: An integral value on or inside the bounds,
        When: _int_param validates it,
        Then: The exact int is returned.
        """
        result = _int_param("bars", value, 1, 10)
        assert result == expected
        assert type(result) is int

    @pytest.mark.parametrize("value", [0, 11, -1, 11.0])
    def test_int_param_rejects_out_of_range(self, value: object) -> None:
        """Verify values outside the inclusive range are rejected.

        Given: An integral value outside [1, 10],
        When: _int_param validates it,
        Then: ValueError names the range.
        """
        with pytest.raises(ValueError, match=r"'bars' must be in \[1, 10\]"):
            _int_param("bars", value, 1, 10)

    @pytest.mark.parametrize("value", [False, "3.0", None])
    def test_positive_float_param_rejects_non_numbers(self, value: object) -> None:
        """Verify booleans, strings and None are rejected.

        Given: A non-numeric value,
        When: _positive_float_param validates it,
        Then: ValueError names the number requirement.
        """
        with pytest.raises(ValueError, match="'pct' must be a number"):
            _positive_float_param("pct", value)

    @pytest.mark.parametrize("value", [math.inf, -math.inf, math.nan, 0, 0.0, -1.5])
    def test_positive_float_param_rejects_non_finite_or_non_positive(self, value: object) -> None:
        """Verify non-finite, zero and negative values are rejected.

        Given: A value that is not a finite positive number,
        When: _positive_float_param validates it,
        Then: ValueError names the finite-and-positive requirement.
        """
        with pytest.raises(ValueError, match="'pct' must be finite and positive"):
            _positive_float_param("pct", value, 50.0)

    def test_positive_float_param_rejects_above_upper_bound(self) -> None:
        """Verify a value above the inclusive upper bound is rejected.

        Given: A value just above the bound,
        When: _positive_float_param validates it,
        Then: ValueError names the bound.
        """
        with pytest.raises(ValueError, match="'pct' must be at most 50.0"):
            _positive_float_param("pct", 50.01, 50.0)

    def test_positive_float_param_accepts_valid_values(self) -> None:
        """Verify ints, floats, the bound itself and unbounded values pass.

        Given: Finite positive values with and without an upper bound,
        When: _positive_float_param validates them,
        Then: Each is returned as a float.
        """
        assert _positive_float_param("pct", 3, 50.0) == 3.0
        assert type(_positive_float_param("pct", 3, 50.0)) is float
        assert _positive_float_param("pct", 50.0, 50.0) == 50.0
        assert _positive_float_param("notional", 1e9) == 1e9


class TestHeartbeatConsultLiveConstruction:
    """Fail-fast validation at construction time."""

    def test_valid_live_config_constructs(self) -> None:
        """Verify a scoped kraken config constructs with its lot and exit rules.

        Given: A live config with an explicit lot and exit params,
        When: HeartbeatConsultLive is instantiated,
        Then: The lot, exit, ceiling and proposed strength are set and it starts flat.
        """
        strategy = HeartbeatConsultLive(
            _config(params=_live_params(max_hold_bars=12.0, stop_loss_pct=5, max_entry_notional=30))
        )
        assert strategy.lot == Decimal("0.0004")
        assert strategy.max_hold_bars == 12
        assert strategy.stop_loss_pct == 5.0
        assert strategy.max_entry_notional == 30.0
        assert strategy.consult_signal_strength == float(strategy.lot)
        assert strategy.consult_signal_strength == _LOT
        assert strategy.PAPER_ONLY is False
        assert not strategy.in_position

    def test_exit_and_ceiling_params_default_when_absent(self) -> None:
        """Verify absent exit and ceiling params fall back to the module defaults.

        Given: A live config carrying only the consult identity params,
        When: HeartbeatConsultLive is instantiated,
        Then: The documented defaults apply.
        """
        params = _live_params()
        for name in ("max_hold_bars", "stop_loss_pct", "max_entry_notional"):
            del params[name]
        strategy = HeartbeatConsultLive(_config(params=params))
        assert strategy.max_hold_bars == DEFAULT_MAX_HOLD_BARS
        assert strategy.stop_loss_pct == DEFAULT_STOP_LOSS_PCT
        assert strategy.max_entry_notional == DEFAULT_MAX_ENTRY_NOTIONAL

    def test_paper_exchange_rejected(self) -> None:
        """Verify the paper exchange is rejected.

        Given: An otherwise valid config targeting paper,
        When: HeartbeatConsultLive is instantiated,
        Then: ValueError marks the strategy live-only.
        """
        with pytest.raises(ValueError, match="live-only"):
            HeartbeatConsultLive(_config(exchange=ExchangeEnum.PAPER))

    def test_multiple_outputs_rejected(self) -> None:
        """Verify more than one output instrument is rejected.

        Given: A live config with two outputs,
        When: HeartbeatConsultLive is instantiated,
        Then: ValueError requires exactly one output.
        """
        with pytest.raises(ValueError, match="needs one output"):
            HeartbeatConsultLive(_config(outputs=[_INSTRUMENT, "BTC-USD"]))

    def test_missing_order_base_qty_rejected(self) -> None:
        """Verify a live config without a lot is rejected.

        Given: A live config with a cap but no order_base_qty,
        When: HeartbeatConsultLive is instantiated,
        Then: ValueError requires order_base_qty.
        """
        with pytest.raises(ValueError, match="needs order_base_qty"):
            HeartbeatConsultLive(_config(order_base_qty=None))

    @pytest.mark.parametrize(
        ("name", "value", "message"),
        [
            ("max_hold_bars", True, "must be an integer"),
            ("max_hold_bars", "24", "must be an integer"),
            ("max_hold_bars", 1.5, "must be an integer"),
            ("max_hold_bars", 0, r"must be in \[1, 720\]"),
            ("max_hold_bars", 721, r"must be in \[1, 720\]"),
            ("stop_loss_pct", False, "must be a number"),
            ("stop_loss_pct", "3", "must be a number"),
            ("stop_loss_pct", 0.0, "must be finite and positive"),
            ("stop_loss_pct", -3.0, "must be finite and positive"),
            ("stop_loss_pct", math.nan, "must be finite and positive"),
            ("stop_loss_pct", 50.5, "must be at most 50.0"),
            ("max_entry_notional", None, "must be a number"),
            ("max_entry_notional", math.inf, "must be finite and positive"),
            ("max_entry_notional", 0, "must be finite and positive"),
        ],
    )
    def test_invalid_exit_or_ceiling_param_rejected(
        self, name: str, value: JsonValue, message: str
    ) -> None:
        """Verify each invalid exit or ceiling param fails construction.

        Given: A live config with one invalid exit or ceiling param,
        When: HeartbeatConsultLive is instantiated,
        Then: ValueError names the param and the violated rule.
        """
        config = _config(params=_live_params(**{name: value}))
        with pytest.raises(ValueError, match=f"'{name}' {message}"):
            HeartbeatConsultLive(config)


class TestHeartbeatConsultLiveReconcile:
    """Restart reconciliation on the first window."""

    @pytest.mark.asyncio
    async def test_first_window_emits_flat_and_never_consults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the first window flattens instead of consulting.

        Given: A freshly constructed strategy whose consult would approve,
        When: The first candle arrives, then the same window is republished,
        Then: Exactly one flat target is emitted and that window never consults.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.feed(0)
        await harness.feed(0)
        harness.emit.assert_awaited_once()
        assert harness.emit.await_args is not None
        signal = harness.emit.await_args.args[0]
        assert signal.strength == 0.0
        assert signal.instrument == _INSTRUMENT
        assert signal.price == _ENTRY_CLOSE
        assert "restart reconcile" in signal.reason
        assert harness.emit.await_args.kwargs == {}
        harness.consult.assert_not_awaited()
        assert harness.strategy._consult_task is None
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_window_after_reconcile_consults(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the window after the reconcile opens a consult round.

        Given: A reconciled strategy,
        When: The next window arrives,
        Then: Exactly one consult is dispatched for that window's candle.
        """
        harness = _Harness(monkeypatch, None)
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.consult.await_args is not None
        assert harness.consult.await_args.args[0] == _INSTRUMENT
        assert harness.consult.await_args.args[1].open_at == _OPEN_AT + timedelta(hours=1)


class TestHeartbeatConsultLiveEntry:
    """AI-approved entries and veto semantics."""

    @pytest.mark.asyncio
    async def test_approved_outcome_emits_lot_buy(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify an approved consult emits the exact lot with attribution.

        Given: A reconciled strategy and a consult resolving RESOLVED_APPROVED,
        When: The next window arrives and the round drains,
        Then: The published BUY carries the lot and review attribution and the strategy is long.
        """
        strategy = HeartbeatConsultLive(_config())
        outcome = _approved_outcome()
        consult = AsyncMock(return_value=outcome)
        send = AsyncMock()
        monkeypatch.setattr(strategy, "_consult", consult)
        monkeypatch.setattr(
            strategy, "msg_publisher", MagicMock(tracker=SequenceTracker(), send=send)
        )

        reconcile = _candle(0)
        entry = _candle(1)
        assert await strategy.on_candle(_INSTRUMENT, reconcile) is None
        assert await strategy.on_candle(_INSTRUMENT, entry) is None
        await _drain_round(strategy)

        consult.assert_awaited_once_with(_INSTRUMENT, entry)
        assert send.await_count == 2
        flat = send.await_args_list[0].args[1]
        assert isinstance(flat, SignalData)
        assert flat.strength == 0.0
        assert flat.ai_review_public_id is None
        assert flat.ai_review_dispatch_version is None
        topic, signal = send.await_args_list[1].args
        assert topic == strategy.output_topics[0]
        assert isinstance(signal, SignalData)
        assert signal.side == TradeSideEnum.BUY
        assert signal.instrument == _INSTRUMENT
        assert signal.strength == _LOT
        assert signal.price == _ENTRY_CLOSE
        assert signal.ai_review_public_id == outcome.review_public_id
        assert signal.ai_review_dispatch_version == outcome.dispatch_version
        assert strategy.in_position

    @pytest.mark.asyncio
    async def test_live_timeout_is_a_veto(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a timed-out consult is a veto, never a fall-through entry.

        Given: A reconciled strategy and a consult resolving TIMEOUT,
        When: The next window arrives and the round drains,
        Then: Only the reconcile flat was emitted and the strategy stays flat.
        """
        harness = _Harness(monkeypatch, _outcome(AiReviewStatusEnum.TIMEOUT))
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status",
        [
            AiReviewStatusEnum.PENDING,
            AiReviewStatusEnum.FANOUT_DISPATCHED,
            AiReviewStatusEnum.SUPERSEDED,
        ],
    )
    async def test_other_consult_statuses_are_vetoes(
        self, monkeypatch: pytest.MonkeyPatch, status: AiReviewStatusEnum
    ) -> None:
        """Verify other review states also veto the entry.

        Given: A reconciled strategy and a pending, fanout-dispatched or superseded outcome,
        When: The next window arrives and the round drains,
        Then: No entry is emitted and the strategy stays flat.
        """
        harness = _Harness(monkeypatch, _outcome(status))
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_rejected_outcome_does_not_enter(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a rejected consult never enters.

        Given: A reconciled strategy and a consult resolving RESOLVED_REJECTED,
        When: The next window arrives and the round drains,
        Then: No entry is emitted and the strategy stays flat.
        """
        harness = _Harness(monkeypatch, _rejected_outcome())
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_none_outcome_does_not_enter(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a consult that produced no decision never enters.

        Given: A reconciled strategy and a consult returning None,
        When: The next window arrives and the round drains,
        Then: No entry is emitted and the strategy stays flat.
        """
        harness = _Harness(monkeypatch, None)
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_vetoed_window_is_not_reconsulted_but_next_is(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a veto consumes its window and the next window consults again.

        Given: A reconciled strategy whose consult rejects,
        When: The vetoed window is republished and then a new window arrives,
        Then: The republish does not consult and the new window does.
        """
        harness = _Harness(monkeypatch, _rejected_outcome())
        await harness.feed(0)
        await harness.feed(1)
        await harness.feed(1)
        assert harness.consult.await_count == 1
        await harness.feed(2)
        assert harness.consult.await_count == 2


class TestHeartbeatConsultLiveNotionalCeiling:
    """Strategy-side entry guards applied after approval."""

    @pytest.mark.asyncio
    async def test_notional_above_ceiling_skips_entry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an approved entry above the notional ceiling is not emitted.

        Given: An approval on a close where lot x close is 28 against a ceiling of 25,
        When: The round drains,
        Then: No entry is emitted and the strategy stays flat.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.feed(0)
        await harness.feed(1, close=70000.0)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_notional_exactly_at_ceiling_enters(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the ceiling is inclusive.

        Given: An approval on a close where lot x close equals the ceiling of 25,
        When: The round drains,
        Then: The lot entry is emitted.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.feed(0)
        await harness.feed(1, close=62500.0)
        assert harness.strengths() == [0.0, _LOT]
        assert harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_unsizable_entry_is_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify an entry the base sizing refuses is not emitted.

        Given: An approval for a lot that cannot round-trip through a float,
        When: The round drains,
        Then: No entry is emitted and the strategy stays flat.
        """
        lot = 2**53 + 1
        config = _config(
            order_base_qty=lot,
            max_order_base_qty=lot,
            params=_live_params(max_entry_notional=1e22),
        )
        harness = _Harness(monkeypatch, _approved_outcome(), config)
        await harness.feed(0)
        await harness.feed(1)
        harness.consult.assert_awaited_once()
        assert harness.strengths() == [0.0]
        assert not harness.strategy.in_position


class TestHeartbeatConsultLiveExit:
    """Rule-based exits that never wait for AI approval."""

    @pytest.mark.asyncio
    async def test_time_exit_after_max_hold_bars(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the position closes after max_hold_bars new windows.

        Given: A long position with max_hold_bars=2,
        When: Two further windows arrive,
        Then: The first holds, the second emits a flat target and clears the position.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(2)
        assert harness.strategy.in_position
        assert harness.strategy._bars_held == 1
        assert harness.strengths() == [0.0, _LOT]
        await harness.feed(3)
        assert harness.strengths() == [0.0, _LOT, 0.0]
        assert harness.emit.await_args is not None
        assert harness.emit.await_args.args[0].reason == "max hold 2 bars"
        assert harness.emit.await_args.kwargs == {}
        assert not harness.strategy.in_position
        assert harness.strategy._bars_held == 0
        assert harness.strategy._last_held_open_at is None

    @pytest.mark.asyncio
    async def test_stop_exit_below_threshold(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a close below the stop threshold closes the position.

        Given: A long position entered at 50000 with a 3% stop,
        When: The next window closes at 48000,
        Then: A flat target is emitted with the stop reason and the position clears.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(2, close=48000.0)
        assert harness.strengths() == [0.0, _LOT, 0.0]
        assert harness.emit.await_args is not None
        signal = harness.emit.await_args.args[0]
        assert signal.reason == "stop loss 3.0%"
        assert signal.price == 48000.0
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_stop_exit_exactly_at_threshold(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the stop threshold is inclusive.

        Given: A long position entered at 50000 with a 50% stop,
        When: The next window closes at exactly 25000,
        Then: The stop exit fires.
        """
        config = _config(params=_live_params(stop_loss_pct=50.0, max_hold_bars=10))
        harness = _Harness(monkeypatch, _approved_outcome(), config)
        await harness.enter()
        await harness.feed(2, close=25000.0)
        assert harness.strengths() == [0.0, _LOT, 0.0]
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_close_above_stop_keeps_holding(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a close just above the stop threshold does not exit.

        Given: A long position entered at 50000 with a 3% stop,
        When: The next window closes at 48600,
        Then: Nothing is emitted and the position stays open.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(2, close=48600.0)
        assert harness.strengths() == [0.0, _LOT]
        assert harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_republished_or_older_window_does_not_count_a_bar(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify same-or-older windows while long neither count nor exit.

        Given: A long position entered on window 1,
        When: Window 1 is republished below the stop and window 0 replays,
        Then: No bar is counted and no exit is emitted.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(1, close=1000.0)
        await harness.feed(0, close=1000.0)
        assert harness.strategy._bars_held == 0
        assert harness.strategy.in_position
        assert harness.strengths() == [0.0, _LOT]
        await harness.feed(2)
        await harness.feed(2, close=1000.0)
        assert harness.strategy._bars_held == 1
        assert harness.strategy.in_position
        assert harness.strengths() == [0.0, _LOT]

    @pytest.mark.asyncio
    async def test_no_consult_while_long(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify no consult is dispatched while the position is open.

        Given: A long position opened by one consult,
        When: A further window arrives and is held,
        Then: The consult count stays at one.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        assert harness.consult.await_count == 1
        await harness.feed(2)
        assert harness.strategy.in_position
        assert harness.consult.await_count == 1

    @pytest.mark.asyncio
    async def test_exit_window_not_consulted_but_next_window_is(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the exit window is consumed and re-entry waits for the next one.

        Given: A position stopped out on window 2,
        When: Window 2 is republished and then window 3 arrives,
        Then: The republish does not consult; window 3 consults and re-enters.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(2, close=48000.0)
        assert not harness.strategy.in_position
        await harness.feed(2, close=48000.0)
        assert harness.consult.await_count == 1
        assert not harness.strategy.in_position
        await harness.feed(3, close=48000.0)
        assert harness.consult.await_count == 2
        assert harness.strategy.in_position
        assert harness.strategy._entry_price == 48000.0
        assert harness.strengths() == [0.0, _LOT, 0.0, _LOT]

    def test_exit_reason_is_none_without_entry(self) -> None:
        """Verify a flat strategy never reports an exit reason.

        Given: A strategy with no open position,
        When: _exit_reason is evaluated on a collapsing close,
        Then: It returns None.
        """
        strategy = HeartbeatConsultLive(_config())
        assert strategy._exit_reason(_candle(5, close=1.0)) is None


class TestHeartbeatConsultLiveFailSoftAndReset:
    """Fail-soft emission and replay reset."""

    @pytest.mark.asyncio
    async def test_entry_emit_failure_is_swallowed_and_stays_flat(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an emit failure inside the round never arms a position.

        Given: A reconciled strategy, an approval and emit_signal raising,
        When: The round drains and publishing recovers for the next window,
        Then: The failed round leaves the strategy flat and a later approval can enter.
        """
        outcome = _approved_outcome()
        harness = _Harness(monkeypatch, outcome)
        await harness.feed(0)
        harness.emit.reset_mock()
        harness.emit.side_effect = RuntimeError("publisher down")
        await harness.feed(1)
        harness.emit.assert_awaited_once()
        assert not harness.strategy.in_position

        harness.emit.side_effect = None
        await harness.feed(2)
        assert harness.consult.await_count == 2
        assert harness.emit.await_count == 2
        assert harness.emit.await_args is not None
        assert harness.emit.await_args.kwargs == {"outcome": outcome}
        assert harness.emit.await_args.args[0].strength == _LOT
        assert harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_reset_clears_position_and_requires_fresh_reconcile(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify reset forgets the position and re-arms the reconcile flat.

        Given: A long strategy that has held for one window,
        When: reset runs and the original candle windows are replayed,
        Then: The first emits a reconcile flat without consulting; the second consults.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.feed(2)
        assert harness.strategy._bars_held == 1
        await harness.strategy.reset()
        assert not harness.strategy.in_position
        assert harness.strategy._bars_held == 0
        assert harness.strategy._last_held_open_at is None
        assert harness.strategy._last_consult_open_at is None
        await harness.feed(0)
        await harness.feed(0)
        assert harness.consult.await_count == 1
        assert harness.strengths() == [0.0, _LOT, 0.0]
        assert harness.emit.await_args is not None
        assert "restart reconcile" in harness.emit.await_args.args[0].reason
        assert not harness.strategy.in_position
        await harness.feed(1)
        assert harness.consult.await_count == 2
        assert harness.strengths() == [0.0, _LOT, 0.0, _LOT]
        assert harness.strategy.in_position
