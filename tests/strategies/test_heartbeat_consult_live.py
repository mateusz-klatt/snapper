"""Tests for the live HeartbeatConsultLive strategy.

Covers construction fail-fast validation, arming only on a dedicated wallet,
adoption of leftover lots, AI-approved lot entries, the veto semantics of
every non-approved consult outcome (a timeout is a veto, never a
fall-through), the discarding of stale approvals, the notional ceiling, and
the wallet guard whose time and stop exits run without any input candle and
repeat until the wallet is empty. The consult and the repository are faked;
the approved entry test inspects the envelope produced by the real emitter.
"""

import asyncio
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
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
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSideEnum
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies import heartbeat_consult_live as live_module
from snapper.strategies.base import BaseStrategy
from snapper.strategies.base import StrategyConfig
from snapper.strategies.base import StrategySignal
from snapper.strategies.heartbeat_consult import DEFAULT_CONSULT_DEADLINE_SECONDS
from snapper.strategies.heartbeat_consult_live import DEFAULT_MAX_ENTRY_NOTIONAL
from snapper.strategies.heartbeat_consult_live import DEFAULT_MAX_HOLD_HOURS
from snapper.strategies.heartbeat_consult_live import DEFAULT_STOP_LOSS_PCT
from snapper.strategies.heartbeat_consult_live import ENTRY_SETTLE_GRACE
from snapper.strategies.heartbeat_consult_live import EXIT_ALERT_ATTEMPTS
from snapper.strategies.heartbeat_consult_live import Degradation
from snapper.strategies.heartbeat_consult_live import HeartbeatConsultLive
from snapper.strategies.heartbeat_consult_live import _int_param
from snapper.strategies.heartbeat_consult_live import _positive_float_param

_OPEN_AT = datetime(2026, 7, 3, 12, 0, tzinfo=UTC)
_INSTRUMENT = "BTC-EUR"
_LOT = 0.0004
_ENTRY_CLOSE = 50000.0


@pytest.fixture(autouse=True)
def _recent_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Anchor window 0 so that it closes as each test starts."""
    monkeypatch.setitem(globals(), "_OPEN_AT", datetime.now(UTC) - timedelta(hours=1))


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
        "max_hold_hours": 2,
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


class _Wallet:
    """Fake repository exposing one wallet and one price series.

    Attributes:
        positions: Rows returned by ``get_positions``.
        orders: Rows returned by ``get_active_orders_for_recovery``.
        price: Newest one-minute close, or ``None`` for no candle at all.
        price_age: Age of that candle's open.
        error: Raised by the wallet reads when set.
        price_error: Raised by the price read when set.
    """

    def __init__(self) -> None:
        """Start with an empty wallet and a fresh price."""
        self.positions: list[JsonObject] = []
        self.orders: list[JsonObject] = []
        self.price: float | None = _ENTRY_CLOSE
        self.price_age = timedelta(minutes=1)
        self.error: Exception | None = None
        self.price_error: Exception | None = None
        self.wallets: list[str] = []
        self.stall: asyncio.Event | None = None
        self.owned: float | None = None

    def hold(
        self,
        quantity: float = _LOT,
        average_price: float | None = _ENTRY_CLOSE,
        instrument: str = _INSTRUMENT,
        exchange: str = "kraken",
    ) -> None:
        """Replace the wallet's positions with a single one."""
        self.positions = [
            {
                "instrument": instrument,
                "exchange": exchange,
                "quantity": quantity,
                "average_price": average_price,
            }
        ]

    @asynccontextmanager
    async def session(self) -> AsyncIterator[_Wallet]:
        """Yield the wallet itself as the session of the ownership read."""
        yield self

    def recorded(self) -> Decimal:
        """Return the owned quantity, by default everything held on BTC-EUR."""
        if self.owned is not None:
            return Decimal(str(self.owned))
        return sum(
            (
                Decimal(str(row["quantity"]))
                for row in self.positions
                if row["instrument"] == _INSTRUMENT
            ),
            Decimal(0),
        )

    def order(self, instrument: str = _INSTRUMENT, exchange: str = "kraken") -> None:
        """Replace the wallet's working orders with a single one."""
        self.orders = [{"instrument": instrument, "exchange": exchange}]

    async def get_positions(
        self, as_of: datetime, wallet_public_ids: list[str]
    ) -> list[JsonObject]:
        """Return the configured positions."""
        assert as_of > datetime.now(UTC)
        self.wallets.extend(wallet_public_ids)
        if self.error is not None:
            raise self.error
        return self.positions

    async def get_active_orders_for_recovery(
        self, exchange: str | None, as_of: datetime, wallet_public_id: str
    ) -> list[JsonObject]:
        """Return the configured working orders across every exchange."""
        assert exchange is None
        if self.stall is not None:
            await self.stall.wait()
        assert as_of <= datetime.now(UTC)
        self.wallets.append(wallet_public_id)
        return self.orders

    async def get_candles(
        self, *query: str | datetime, limit: int, order: str, complete: bool
    ) -> list[dict[str, float | datetime]]:
        """Return the newest final one-minute candle."""
        assert complete
        instrument, timeframe, start, end, exchange, as_of = query
        assert (instrument, timeframe, exchange) == (_INSTRUMENT, "1m", "kraken")
        assert (limit, order) == (1, "desc")
        assert isinstance(start, datetime)
        assert isinstance(as_of, datetime)
        assert end == as_of > start
        if self.price_error is not None:
            raise self.price_error
        if self.price is None:
            return []
        return [{"close": self.price, "open_at": as_of - self.price_age}]


async def _load_owned(session: _Wallet, scope: StrategyInventoryScope, as_of: datetime) -> Decimal:
    """Stand in for the recorded-fill read of the fake wallet."""
    assert as_of > datetime.now(UTC)
    assert (scope.exchange, scope.instrument) == ("kraken", _INSTRUMENT)
    return session.recorded()


class _Harness:
    """A live strategy on a fake wallet with its consult and emit mocked.

    Attributes:
        strategy: The strategy under test.
        wallet: The fake wallet behind every repository read.
        consult: Mock standing in for ``_consult``.
        emit: Mock standing in for ``emit_signal``.
    """

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        outcome: AiReviewDecisionOutcome | None = None,
        config: StrategyConfig | None = None,
    ) -> None:
        """Construct the strategy and install the fakes.

        Args:
            monkeypatch: Pytest monkeypatch fixture.
            outcome: The outcome every consult resolves to.
            config: Optional config; the default valid live config otherwise.
        """
        self.strategy = HeartbeatConsultLive(config if config is not None else _config())
        self.wallet = _Wallet()
        self.consult = AsyncMock(return_value=outcome)
        self.emit = AsyncMock()
        monkeypatch.setattr(live_module, "get_repository", lambda _url: self.wallet)
        monkeypatch.setattr(live_module, "load_open_owned_quantity", _load_owned)
        monkeypatch.setattr(self.strategy, "_consult", self.consult)
        monkeypatch.setattr(self.strategy, "emit_signal", self.emit)

    async def feed(self, bar: int, *, complete: bool = True) -> None:
        """Deliver one candle and drain any detached consult round.

        Args:
            bar: Window index relative to the first window.
            complete: Whether the window has closed.
        """
        candle = _candle(bar).model_copy(update={"complete": complete})
        assert await self.strategy.on_candle(_INSTRUMENT, candle) is None
        await _drain_round(self.strategy)

    async def enter(self, *, fill: bool = True) -> None:
        """Open the tracked entry on window 0 and optionally fill it.

        Args:
            fill: Whether the wallet then shows the lot.
        """
        await self.feed(0)
        assert self.strategy.in_position
        if fill:
            self.wallet.hold()
            await self.check()

    async def check(self) -> None:
        """Run one wallet guard pass."""
        await self.strategy._check_wallet()

    def age_entry(self, age: timedelta) -> None:
        """Move the tracked entry into the past.

        Args:
            age: How long ago the entry was opened.
        """
        assert self.strategy._entry is not None
        self.strategy._entry.opened_at = datetime.now(UTC) - age

    def strengths(self) -> list[float]:
        """Return the strength of every emitted signal, in order."""
        return [call.args[0].strength for call in self.emit.await_args_list]

    def reasons(self) -> list[str]:
        """Return the reason of every emitted signal, in order."""
        return [call.args[0].reason for call in self.emit.await_args_list]


def _advance_clock(monkeypatch: pytest.MonkeyPatch, elapsed: timedelta) -> None:
    """Advance the strategy clock and the fake repository's view of it."""
    instant = datetime.now(UTC) + elapsed

    class AdvancedClock(datetime):
        """Return the chosen instant while preserving datetime behavior."""

        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            """Read the fixed instant in the requested timezone."""
            return cls.fromtimestamp(instant.timestamp(), tz)

    monkeypatch.setattr(live_module, "datetime", AdvancedClock)
    monkeypatch.setitem(globals(), "datetime", AdvancedClock)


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
            _config(
                params=_live_params(max_hold_hours=12.0, stop_loss_pct=5, max_entry_notional=30)
            )
        )
        assert strategy.lot == Decimal("0.0004")
        assert strategy.max_hold_hours == 12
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
        for name in ("max_hold_hours", "stop_loss_pct", "max_entry_notional"):
            del params[name]
        strategy = HeartbeatConsultLive(_config(params=params))
        assert strategy.max_hold_hours == DEFAULT_MAX_HOLD_HOURS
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
            ("max_hold_hours", True, "must be an integer"),
            ("max_hold_hours", "24", "must be an integer"),
            ("max_hold_hours", 1.5, "must be an integer"),
            ("max_hold_hours", 0, r"must be in \[1, 720\]"),
            ("max_hold_hours", 721, r"must be in \[1, 720\]"),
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


class TestHeartbeatConsultLiveWallet:
    """The strategy only enters on a wallet of its own."""

    @pytest.mark.asyncio
    async def test_empty_wallet_consults_on_first_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an empty wallet needs no flat target first.

        Given: A fresh strategy on a wallet with only a closed-out ETH row,
        When: The first completed window arrives,
        Then: It consults, emits nothing and reads only its own wallet.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold(0.0, instrument="ETH-EUR")
        await harness.feed(0)
        harness.consult.assert_awaited_once()
        harness.emit.assert_not_awaited()
        assert harness.strategy.degraded_reason is None
        assert set(harness.wallet.wallets) == {harness.strategy.config.wallet_public_id}

    @pytest.mark.asyncio
    async def test_leftover_lot_is_closed_next_to_foreign_inventory(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify foreign inventory blocks entries but never the exit of a lot.

        Given: A restart with one leftover lot, an ETH position and an ETH order,
        When: A window arrives, the lot closes, and another window arrives,
        Then: The lot is flattened, ETH is only reported and nothing consults.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        harness.wallet.hold()
        lot_row = harness.wallet.positions[0]
        harness.wallet.hold(1.0, instrument="ETH-EUR")
        harness.wallet.positions.append(lot_row)
        harness.wallet.order("ETH-EUR")
        await harness.feed(0)
        assert harness.strengths() == [0.0]
        assert harness.emit.await_args is not None
        assert harness.emit.await_args.args[0].instrument == _INSTRUMENT
        reason = str(harness.strategy.degraded_reason)
        assert "position kraken:ETH-EUR" in reason
        assert "order kraken:ETH-EUR" in reason
        harness.wallet.positions.remove(lot_row)
        await harness.feed(1)
        assert harness.emit.await_count == 1
        harness.consult.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("instrument", [_INSTRUMENT, "ETH-EUR"])
    async def test_open_order_blocks_entry(
        self, monkeypatch: pytest.MonkeyPatch, instrument: str
    ) -> None:
        """Verify an open order on any instrument blocks entries.

        Given: A wallet with a working order,
        When: A window arrives,
        Then: The strategy reports the order and does not consult.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.order(instrument)
        await harness.feed(0)
        harness.consult.assert_not_awaited()
        assert "order" in str(harness.strategy.degraded_reason)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("quantity", [-_LOT, _LOT * 2])
    async def test_position_the_strategy_cannot_own_blocks_entry(
        self, monkeypatch: pytest.MonkeyPatch, quantity: float
    ) -> None:
        """Verify a short or oversized position is left alone.

        Given: A traded-instrument position that is not at most one long lot,
        When: A window arrives,
        Then: The strategy neither consults nor flattens it.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold(quantity)
        harness.wallet.owned = 0.0
        await harness.feed(0)
        harness.consult.assert_not_awaited()
        assert "is not the strategy's to close" in str(harness.strategy.degraded_reason)
        harness.emit.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unreadable_wallet_blocks_entry(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a failed wallet read is never taken for an empty wallet.

        Given: A repository that raises,
        When: A window arrives,
        Then: The strategy does not consult.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.error = RuntimeError("db down")
        await harness.feed(0)
        harness.consult.assert_not_awaited()
        assert "inventory unavailable" in str(harness.strategy.degraded_reason)

    @pytest.mark.asyncio
    async def test_leftover_lot_is_closed_after_restart(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a lot left by a previous run is closed, not held.

        Given: A fresh strategy whose wallet holds one lot with float noise,
        When: Guard passes run until the wallet is empty,
        Then: Flat targets repeat and tracking ends once the lot is gone.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold(0.00040000000000000013)
        await harness.check()
        await harness.check()
        assert harness.strengths() == [0.0, 0.0]
        assert all(
            call.args[0].max_close_base_qty == Decimal(str(_LOT))
            for call in harness.emit.await_args_list
        )
        assert set(harness.reasons()) == {"unmanaged position"}
        harness.wallet.hold(1e-8)
        await harness.check()
        assert not harness.strategy.in_position
        assert harness.emit.await_count == 2


class TestHeartbeatConsultLiveEntry:
    """AI-approved entries and veto semantics."""

    @pytest.mark.asyncio
    async def test_approved_outcome_emits_lot_buy(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify an approved consult emits the exact lot with attribution.

        Given: An empty wallet, a fresh price and an approving consult,
        When: A window arrives and the round drains,
        Then: The published BUY carries the lot, the fresh price and the attribution.
        """
        strategy = HeartbeatConsultLive(_config())
        wallet = _Wallet()
        wallet.price = 48000.0
        outcome = _approved_outcome()
        consult = AsyncMock(return_value=outcome)
        send = AsyncMock()
        monkeypatch.setattr(live_module, "get_repository", lambda _url: wallet)
        monkeypatch.setattr(live_module, "load_open_owned_quantity", _load_owned)
        monkeypatch.setattr(strategy, "_consult", consult)
        monkeypatch.setattr(
            strategy, "msg_publisher", MagicMock(tracker=SequenceTracker(), send=send)
        )
        before = datetime.now(UTC)
        entry = _candle(0)
        assert await strategy.on_candle(_INSTRUMENT, entry) is None
        await _drain_round(strategy)

        consult.assert_awaited_once_with(_INSTRUMENT, entry)
        send.assert_awaited_once()
        assert send.await_args is not None
        topic, signal = send.await_args.args
        assert topic == strategy.output_topics[0]
        assert isinstance(signal, SignalData)
        assert signal.side == TradeSideEnum.BUY
        assert signal.instrument == _INSTRUMENT
        assert signal.strength == _LOT
        assert signal.price == 48000.0
        assert signal.fired_at >= before
        assert signal.ai_review_public_id == outcome.review_public_id
        assert signal.ai_review_dispatch_version == outcome.dispatch_version
        assert strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "outcome",
        [
            None,
            _rejected_outcome(),
            _outcome(AiReviewStatusEnum.TIMEOUT),
            _outcome(AiReviewStatusEnum.PENDING),
            _outcome(AiReviewStatusEnum.FANOUT_DISPATCHED),
            _outcome(AiReviewStatusEnum.SUPERSEDED),
        ],
    )
    async def test_every_other_outcome_is_a_veto(
        self, monkeypatch: pytest.MonkeyPatch, outcome: AiReviewDecisionOutcome | None
    ) -> None:
        """Verify only an approval enters; a timeout never falls through.

        Given: A consult that resolves to anything but an approval,
        When: The window arrives, is republished, and a new one follows,
        Then: Nothing is emitted and only the new window consults again.
        """
        harness = _Harness(monkeypatch, outcome)
        await harness.feed(0)
        await harness.feed(0)
        assert harness.consult.await_count == 1
        await harness.feed(1)
        assert harness.consult.await_count == 2
        harness.emit.assert_not_awaited()
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    async def test_incomplete_candle_is_ignored(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a provisional bar neither consults nor consumes its window.

        Given: A strategy on an empty wallet,
        When: A forming bar arrives and then the same window completes,
        Then: Only the completed bar consults.
        """
        harness = _Harness(monkeypatch)
        await harness.feed(0, complete=False)
        harness.consult.assert_not_awaited()
        await harness.feed(0)
        harness.consult.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("seconds", "consults"), [(290, 1), (301, 0)])
    async def test_late_bar_does_not_consult(
        self, monkeypatch: pytest.MonkeyPatch, seconds: int, consults: int
    ) -> None:
        """Verify a bar delivered long after its window closed opens nothing.

        Given: A window that closed just inside or outside the five-minute limit,
        When: Its bar finally arrives,
        Then: Only the bar inside the limit consults.
        """
        monkeypatch.setitem(globals(), "_OPEN_AT", _OPEN_AT - timedelta(seconds=seconds))
        harness = _Harness(monkeypatch)
        await harness.feed(0)
        assert harness.consult.await_count == consults

    @pytest.mark.asyncio
    async def test_late_bar_never_delays_an_exit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the age limit applies to entries only.

        Given: A lot past its maximum hold,
        When: A bar arrives hours late,
        Then: The exit is emitted and nothing consults.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))
        late = _candle(1)
        monkeypatch.setattr(harness.strategy, "_window_open_at", None)
        late = late.model_copy(update={"open_at": late.open_at - timedelta(hours=9)})
        assert await harness.strategy.on_candle(_INSTRUMENT, late) is None
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.consult.await_count == 1

    @pytest.mark.asyncio
    async def test_approval_after_newer_window_is_discarded(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a late approval never enters on an old window.

        Given: A consult still deliberating on window 0,
        When: Window 1 arrives before the approval,
        Then: The approval is discarded and nothing is emitted.
        """
        harness = _Harness(monkeypatch)
        release = asyncio.Event()

        async def _slow(_instrument: str, _candle_arg: CandleData) -> AiReviewDecisionOutcome:
            """Approve only once released."""
            await release.wait()
            return _approved_outcome()

        harness.consult.side_effect = _slow
        assert await harness.strategy.on_candle(_INSTRUMENT, _candle(0)) is None
        await asyncio.sleep(0)
        assert await harness.strategy.on_candle(_INSTRUMENT, _candle(1)) is None
        release.set()
        await _drain_round(harness.strategy)
        harness.emit.assert_not_awaited()
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change", ["position", "foreign", "unreadable", "stale", "missing", "late"]
    )
    async def test_approval_is_discarded_when_conditions_changed(
        self, monkeypatch: pytest.MonkeyPatch, change: str
    ) -> None:
        """Verify wallet and price are checked again after the consult.

        Given: A wallet or price that changes while the delegate deliberates,
        When: The approval arrives,
        Then: Nothing is emitted.
        """
        harness = _Harness(monkeypatch)

        async def _consult(_instrument: str, _candle_arg: CandleData) -> AiReviewDecisionOutcome:
            """Change the world, then approve."""
            if change == "position":
                harness.wallet.hold()
            elif change == "foreign":
                harness.wallet.order("ETH-EUR")
            elif change == "unreadable":
                harness.wallet.error = RuntimeError("db down")
            elif change == "stale":
                harness.wallet.price_age = timedelta(minutes=6)
            elif change == "late":
                monkeypatch.setattr(live_module, "ENTRY_BAR_MAX_AGE", timedelta(0))
            else:
                harness.wallet.price = None
            return _approved_outcome()

        harness.consult.side_effect = _consult
        await harness.feed(0)
        harness.consult.assert_awaited_once()
        harness.emit.assert_not_awaited()
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("price", "enters"), [(62500.0, True), (62600.0, False)])
    async def test_notional_ceiling_is_inclusive(
        self, monkeypatch: pytest.MonkeyPatch, price: float, enters: bool
    ) -> None:
        """Verify the ceiling applies to the fresh price, inclusively.

        Given: A ceiling of 25 and a fresh price at or just above it,
        When: The approval arrives,
        Then: Only the entry at the ceiling is emitted.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        harness.wallet.price = price
        await harness.feed(0)
        assert harness.strategy.in_position is enters
        assert harness.emit.await_count == int(enters)

    @pytest.mark.asyncio
    async def test_unsizable_entry_is_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify an entry the base sizing refuses is not emitted.

        Given: An approval for a lot that cannot round-trip through a float,
        When: The round drains,
        Then: No entry is emitted and nothing is tracked.
        """
        lot = 2**53 + 1
        config = _config(
            order_base_qty=lot,
            max_order_base_qty=lot,
            params=_live_params(max_entry_notional=1e22),
        )
        harness = _Harness(monkeypatch, _approved_outcome(), config)
        await harness.feed(0)
        harness.consult.assert_awaited_once()
        harness.emit.assert_not_awaited()
        assert not harness.strategy.in_position


class TestHeartbeatConsultLiveGuard:
    """Exits driven by the wallet guard, independent of input candles."""

    @pytest.mark.asyncio
    async def test_holds_then_exits_on_time_without_any_candle(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the time exit needs neither a candle nor a price.

        Given: A filled lot just under, then at, its maximum hold,
        When: Guard passes run with no candle and no price available,
        Then: The first holds and the second emits a flat target at the last known price.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = None
        harness.age_entry(timedelta(hours=1, minutes=59))
        await harness.check()
        assert harness.strengths() == [_LOT]
        assert harness.strategy.degraded_reason == "no fresh price for the stop"
        harness.age_entry(timedelta(hours=2))
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.reasons()[-1] == "max hold 2 hours"
        assert harness.emit.await_args is not None
        assert harness.emit.await_args.args[0].price == _ENTRY_CLOSE
        assert harness.emit.await_args.kwargs == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("price", "exits"), [(49471.0, False), (49470.0, True)])
    async def test_stop_uses_the_filled_price(
        self, monkeypatch: pytest.MonkeyPatch, price: float, exits: bool
    ) -> None:
        """Verify the stop is inclusive and tracks the fresh price.

        Given: A lot approved at 50000 but filled at 51000, with a 3% stop,
        When: The fresh price sits just above or at the threshold,
        Then: Only the price at the threshold exits.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.hold(average_price=51000.0)
        harness.wallet.price = price
        await harness.check()
        assert harness.strengths() == ([_LOT, 0.0] if exits else [_LOT])
        assert harness.strategy.degraded_reason is None

    @pytest.mark.asyncio
    async def test_stale_price_never_triggers_the_stop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an old price is reported instead of acted on.

        Given: A filled lot and a collapsed but stale price,
        When: A guard pass runs,
        Then: Nothing is emitted and the missing stop is reported.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = 1000.0
        harness.wallet.price_age = timedelta(minutes=6)
        await harness.check()
        assert harness.strengths() == [_LOT]
        assert harness.strategy.degraded_reason == "no fresh price for the stop"

    @pytest.mark.asyncio
    async def test_dropped_exit_repeats_and_alerts_until_wallet_is_empty(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an exit is re-asserted even after the price recovers.

        Given: A stopped-out lot whose flat targets are being dropped,
        When: Guard passes continue and the lot finally goes, order included,
        Then: Every pass re-emits, the fourth reports it, and tracking ends only when settled.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = 48000.0
        await harness.check()
        harness.wallet.price = 52000.0
        await harness.check()
        await harness.check()
        assert harness.strategy.degraded_reason is None
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0, 0.0, 0.0, 0.0]
        assert set(harness.reasons()[1:]) == {"stop loss 3.0%"}
        assert "not settled after 4 attempts" in str(harness.strategy.degraded_reason)
        assert harness.strategy.degraded_code == "exit_unsettled"
        harness.wallet.error = RuntimeError("db down")
        await harness.check()
        assert harness.strategy.degraded_code == "exit_unsettled"
        assert harness.emit.await_count == 5
        harness.wallet.error = None
        await harness.feed(1)
        assert harness.consult.await_count == 1

        harness.wallet.positions = []
        harness.wallet.order()
        await harness.check()
        assert harness.strategy.in_position
        harness.wallet.orders = []
        await harness.feed(2)
        assert harness.consult.await_count == 2
        assert harness.strategy.degraded_reason is None

    @pytest.mark.asyncio
    async def test_failed_exit_emit_is_retried(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify the exit latches before the emit.

        Given: A lot past its maximum hold and a publisher that fails once,
        When: Two guard passes run,
        Then: The second pass emits the same exit.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))
        harness.emit.side_effect = [RuntimeError("publisher down"), None]
        with pytest.raises(RuntimeError, match="publisher down"):
            await harness.check()
        await harness.check()
        assert harness.reasons()[1:] == ["max hold 2 hours", "max hold 2 hours"]

    @pytest.mark.asyncio
    async def test_unreadable_wallet_holds_the_exit_and_pages(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify nothing is sold without proof of ownership.

        Given: A tracked lot past its maximum hold and an unreadable wallet,
        When: A guard pass runs, then the wallet can be read again,
        Then: The first reports an unguarded position and the second exits.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))
        harness.wallet.error = RuntimeError("db down")
        harness.wallet.price_error = RuntimeError("db down")
        await harness.check()
        assert harness.strengths() == [_LOT]
        assert harness.strategy.degraded_reason == "wallet inventory unavailable"
        assert harness.strategy.degraded_code == "position_unguarded"
        harness.wallet.error = None
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]

    @pytest.mark.asyncio
    async def test_unfilled_entry_is_forgotten_after_the_grace(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an entry without fills ends without any flat target.

        Given: An emitted entry that never shows in the wallet or the fills,
        When: Guard passes run inside and past the grace, and a late fill lands,
        Then: Tracking ends silently after the grace and the late lot is closed.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter(fill=False)
        await harness.check()
        assert harness.strategy.in_position
        harness.age_entry(timedelta(minutes=10))
        await harness.check()
        assert not harness.strategy.in_position
        assert harness.strengths() == [_LOT]
        harness.wallet.hold()
        await harness.check()
        assert harness.reasons()[-1] == "unmanaged position"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("quantity", [0.0, _LOT / 2])
    async def test_recorded_fill_with_smaller_position_blocks_exit(
        self, monkeypatch: pytest.MonkeyPatch, quantity: float
    ) -> None:
        """Keep tracking and page when the position falls short of ownership.

        Given: A stopped entry whose recorded fill exceeds the wallet position,
        When: Several passes and a new window arrive,
        Then: Nothing is sold, entries stay blocked, and the stop stays latched.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.positions = []
        if quantity:
            harness.wallet.hold(quantity)
        harness.wallet.owned = _LOT
        harness.wallet.price = 48000.0
        await harness.feed(1)
        await harness.check()
        assert harness.strengths() == [_LOT]
        assert harness.consult.await_count == 1
        assert harness.strategy.in_position
        assert harness.strategy.degraded_code is None
        _advance_clock(monkeypatch, timedelta(seconds=121))
        await harness.check()
        assert harness.strategy.degraded_code == "position_unguarded"
        harness.wallet.hold()
        harness.wallet.price = _ENTRY_CLOSE
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.reasons()[-1] == "stop loss 3.0%"

    @pytest.mark.asyncio
    async def test_stale_order_without_a_fill_is_reported(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an order alone cannot block new entries silently.

        Given: A tracked entry with an open order, zero quantity and no fills,
        When: The order remains open past the entry settle grace,
        Then: The guard reports foreign inventory and blocks new entries.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter(fill=False)
        harness.wallet.order()
        await harness.check()
        assert harness.strategy.degraded_code is None
        harness.age_entry(ENTRY_SETTLE_GRACE)
        await harness.feed(1)
        assert harness.strategy.degraded_code == "foreign_inventory"
        assert "open order" in str(harness.strategy.degraded_reason)
        assert harness.consult.await_count == 1
        assert harness.strengths() == [_LOT]

    @pytest.mark.asyncio
    async def test_position_without_ownership_is_never_sold(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep a manual holding in the wallet after restart.

        Given: A fresh strategy and a long with no recorded ownership,
        When: The guard and a new window arrive,
        Then: Neither an exit nor a consult is emitted.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        harness.wallet.hold()
        harness.wallet.owned = 0.0
        await harness.check()
        await harness.feed(0)
        harness.emit.assert_not_awaited()
        harness.consult.assert_not_awaited()
        assert harness.strategy.degraded_code == "unowned_position"

    @pytest.mark.asyncio
    async def test_exit_caps_ownership_with_foreign_dust_before_entry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Cap the stop at the reviewed lot even with dust in the wallet.

        Given: A wallet with dust from another source before entry,
        When: The entry fills and price reaches the stop,
        Then: Its flat signal carries only the owned quantity.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        dust = 0.000001
        harness.wallet.hold(dust)
        harness.wallet.owned = 0.0
        await harness.enter(fill=False)
        harness.wallet.hold(_LOT + dust)
        harness.wallet.owned = _LOT
        harness.wallet.price = 48500.0
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.emit.await_args_list[-1].args[0].max_close_base_qty == Decimal(str(_LOT))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("remaining", "recorded", "working"),
        [
            ("0.0008", "0.0004", False),
            ("0.0008", "0.0004", True),
            ("0.0006", "0.0004", False),
            ("0.0004", "0.0004", False),
            ("0.0008", "0.0002", False),
            ("0.0006", "0.0002", False),
        ],
        ids=[
            "both-reads-stale",
            "fill-delayed",
            "cancelled-partial",
            "looks-owned",
            "fill-before-position",
            "partial-sale-settled",
        ],
    )
    async def test_shared_wallet_emits_only_one_exit(
        self, monkeypatch: pytest.MonkeyPatch, remaining: str, recorded: str, working: bool
    ) -> None:
        """Keep the original attempt across stale reads, cancellations and partial fills.

        Given: An entry followed by a manual buy of the same size,
        When: The stop fires and wallet views settle in either order,
        Then: The shared entry pages after one attempt and emits no second sell.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(minutes=3))
        harness.wallet.hold(2 * _LOT)
        harness.wallet.owned = _LOT
        await harness.check()
        assert harness.strategy.degraded_code == "foreign_inventory"
        harness.wallet.price = 48500.0
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.emit.await_args_list[-1].args[0].max_close_base_qty == Decimal(str(_LOT))
        assert harness.strategy.degraded_code == "exit_unsettled"
        _advance_clock(monkeypatch, timedelta(seconds=61))
        harness.wallet.hold(float(remaining))
        harness.wallet.owned = float(recorded)
        if working:
            harness.wallet.order()
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.strategy.degraded_code == "exit_unsettled"
        harness.wallet.orders = []
        harness.wallet.hold(_LOT)
        harness.wallet.owned = 0.0
        await harness.feed(1)
        _advance_clock(monkeypatch, timedelta(seconds=121))
        await harness.check()
        assert not harness.strategy.in_position
        assert harness.strategy.degraded_code == "unowned_position"
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.consult.await_count == 1

    @pytest.mark.asyncio
    async def test_manual_buy_after_first_attempt_consumes_shared_allowance(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An earlier exit uses the only attempt once a surplus is observed.

        Given: An emitted stop followed by a visible manual buy during the grace,
        When: The guard would repeat the stopped exit,
        Then: The new surplus makes the earlier attempt final.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = 48000.0
        await harness.check()
        harness.wallet.owned = _LOT
        harness.wallet.hold(2 * _LOT)
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.strategy.degraded_code == "exit_unsettled"

    @pytest.mark.asyncio
    async def test_stop_waits_for_a_recorded_fill(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify no flat target goes out before the entry is known to be filled.

        Given: An entry still on its way while the price drops through the stop,
        When: Guard passes run before and after its fill is recorded and the price recovers,
        Then: The later pass emits the latched stop.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter(fill=False)
        harness.wallet.price = 48000.0
        await harness.check()
        assert harness.strategy.in_position
        assert harness.strengths() == [_LOT]
        harness.wallet.price = _ENTRY_CLOSE
        harness.wallet.owned = _LOT
        await harness.check()
        assert harness.strengths() == [_LOT]
        harness.wallet.hold()
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.reasons()[-1] == "stop loss 3.0%"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("wallet_unreadable", [True, False])
    async def test_crossed_stop_is_latched_while_exit_is_blocked(
        self, monkeypatch: pytest.MonkeyPatch, wallet_unreadable: bool
    ) -> None:
        """Verify the stop survives recovery while the position cannot be sold.

        Given: A tracked lot whose inventory is unreadable or whose fill is unproven,
        When: The price crosses the stop and recovers before the inventory clears,
        Then: Each pass reads the price once, and only the cleared pass emits a flat target.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        latest = AsyncMock(wraps=harness.strategy._latest_price)
        monkeypatch.setattr(harness.strategy, "_latest_price", latest)
        if wallet_unreadable:
            harness.wallet.error = RuntimeError("db down")
        else:
            harness.wallet.owned = 0.0
        harness.wallet.price = 48000.0
        await harness.check()
        latest.assert_awaited_once()
        assert harness.strengths() == [_LOT]
        harness.wallet.price = _ENTRY_CLOSE
        harness.wallet.error = None
        harness.wallet.owned = _LOT
        await harness.check()
        assert latest.await_count == 2
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.reasons()[-1] == "stop loss 3.0%"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position_present", [True, False])
    async def test_restart_recovers_a_recorded_fill_with_a_working_order(
        self, monkeypatch: pytest.MonkeyPatch, position_present: bool
    ) -> None:
        """Verify a restart does not forget a fill whose position row is missing.

        Given: A fresh strategy with a recorded open fill and a working order,
        When: The guard runs with or without a visible position,
        Then: It adopts immediately and exits only with a visible lot.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        harness.wallet.owned = _LOT
        harness.wallet.order()
        if position_present:
            harness.wallet.hold()
        await harness.feed(0)
        assert harness.strategy.in_position
        assert harness.reasons() == (["unmanaged position"] if position_present else [])
        assert harness.strategy.degraded_code is None
        if position_present:
            for _ in range(EXIT_ALERT_ATTEMPTS):
                await harness.check()
            assert harness.strategy.degraded_code == "exit_unsettled"
        else:
            _advance_clock(monkeypatch, timedelta(seconds=121))
            await harness.check()
            assert harness.strategy.degraded_code == "position_unguarded"
            harness.emit.assert_not_awaited()
        harness.wallet.orders = []
        harness.consult.assert_not_awaited()
        harness.wallet.positions = []
        harness.wallet.owned = 0.0
        await harness.check()
        assert not harness.strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fill_first", [False, True], ids=["position-first", "record-first"])
    @pytest.mark.parametrize("overdue", [False, True], ids=["inside-grace", "past-grace"])
    async def test_entry_mismatch_grace_starts_at_first_observation(
        self, monkeypatch: pytest.MonkeyPatch, fill_first: bool, overdue: bool
    ) -> None:
        """Give late entry rows the full mismatch grace in either write order.

        Given: An entry emitted three minutes before either wallet read reflects its fill,
        When: One read leads and the other catches up inside or past the grace,
        Then: Only a prolonged mismatch pages and a prolonged surplus limits the exit.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter(fill=False)
        harness.age_entry(timedelta(minutes=3))
        harness.wallet.owned = _LOT if fill_first else 0.0
        if not fill_first:
            harness.wallet.hold()
        await harness.check()
        assert harness.strategy.degraded_code is None

        _advance_clock(monkeypatch, timedelta(seconds=121 if overdue else 60))
        await harness.check()
        expected = "position_unguarded" if fill_first else "unowned_position"
        assert harness.strategy.degraded_code == (expected if overdue else None)

        harness.wallet.hold()
        harness.wallet.owned = _LOT
        await harness.check()
        harness.wallet.price = 48000.0
        await harness.check()
        await harness.check()
        single_exit = overdue and not fill_first
        assert harness.strengths() == ([_LOT, 0.0] if single_exit else [_LOT, 0.0, 0.0])
        assert harness.strategy.degraded_code == ("exit_unsettled" if single_exit else None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fill_first", [False, True], ids=["position-first", "record-first"])
    @pytest.mark.parametrize("overdue", [False, True], ids=["inside-grace", "past-grace"])
    @pytest.mark.parametrize("remaining", [0.0, _LOT / 2], ids=["full", "partial"])
    async def test_exit_mismatch_blocks_retries_in_either_order(
        self, monkeypatch: pytest.MonkeyPatch, fill_first: bool, overdue: bool, remaining: float
    ) -> None:
        """Wait for both reads after a full or partial sale.

        Given: A dedicated lot whose stop has been emitted and one read reflects a sale,
        When: The other read catches up inside or past the mismatch grace,
        Then: Only a prolonged mismatch pages and an agreed partial can retry inside the grace.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = 48000.0
        await harness.check()

        harness.wallet.hold(_LOT if fill_first else remaining)
        harness.wallet.owned = remaining if fill_first else _LOT
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.strategy.degraded_code is None

        _advance_clock(monkeypatch, timedelta(seconds=121 if overdue else 60))
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        expected = (
            ("exit_unsettled" if remaining else "unowned_position")
            if fill_first
            else "position_unguarded"
        )
        assert harness.strategy.degraded_code == (expected if overdue else None)

        harness.wallet.hold(remaining)
        harness.wallet.owned = remaining
        await harness.check()
        if remaining and not overdue:
            assert harness.strengths() == [_LOT, 0.0, 0.0]
            assert harness.emit.await_args_list[-1].args[0].max_close_base_qty == Decimal(
                str(remaining)
            )
        else:
            assert harness.strengths() == [_LOT, 0.0]
        assert harness.strategy.in_position == bool(remaining)
        assert harness.strategy.degraded_code == (
            "exit_unsettled" if remaining and overdue else None
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("first_filled", [False, True])
    async def test_adopted_partial_record_can_finish_closing_after_catch_up(
        self, monkeypatch: pytest.MonkeyPatch, first_filled: bool
    ) -> None:
        """Let an adopted entry finish closing once the reads catch up.

        Given: A restart with a full position and ownership proven for only half,
        When: The first exit is dropped or fills and both reads catch up within the grace,
        Then: A second exit can close what remains.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold()
        harness.wallet.owned = _LOT / 2
        await harness.check()
        assert harness.strengths() == [0.0]
        assert harness.emit.await_args_list[-1].args[0].max_close_base_qty == Decimal(str(_LOT / 2))
        await harness.check()
        assert harness.strengths() == [0.0]

        _advance_clock(monkeypatch, timedelta(seconds=60))
        remaining = _LOT / 2 if first_filled else _LOT
        harness.wallet.hold(remaining)
        harness.wallet.owned = remaining
        await harness.check()
        assert harness.strengths() == [0.0, 0.0]
        assert harness.emit.await_args_list[-1].args[0].max_close_base_qty == Decimal(
            str(remaining)
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("observe_expiry", [False, True])
    async def test_manual_replacement_cannot_reopen_exit_after_missing_sale_record(
        self, monkeypatch: pytest.MonkeyPatch, observe_expiry: bool
    ) -> None:
        """Keep a spent exit blocked when a hand buy restores stale ownership parity.

        Given: A sale whose position vanishes while the record remains open,
        When: An equally sized manual buy appears after the grace,
        Then: Agreement clears the deficit report and the original attempt bars another sale.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.wallet.price = 48000.0
        await harness.check()
        harness.wallet.positions = []
        harness.wallet.owned = _LOT
        await harness.check()
        assert harness.strategy.degraded_code is None
        _advance_clock(monkeypatch, timedelta(seconds=121))
        if observe_expiry:
            await harness.check()
            assert harness.strategy.degraded_code == "position_unguarded"

        harness.wallet.hold()
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        assert harness.strategy.degraded_code == "exit_unsettled"
        assert harness.strategy.in_position

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("quantity", "owned", "working"),
        [(_LOT, 0.0, True), (0.0, _LOT, True), (0.0, 0.0, False)],
    )
    async def test_stale_order_requires_working_order_without_position_or_record(
        self, monkeypatch: pytest.MonkeyPatch, quantity: float, owned: float, working: bool
    ) -> None:
        """Exclude a position, record or absent order from the stale-order diagnosis.

        Given: A tracked entry past the grace with one of those conditions,
        When: Order tracking is classified,
        Then: The open-order-only diagnosis is absent.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter(fill=False)
        harness.age_entry(ENTRY_SETTLE_GRACE)
        harness.wallet.owned = owned
        if quantity:
            harness.wallet.hold(quantity)
        if working:
            harness.wallet.order()
        inventory = await harness.strategy._read_inventory()
        assert inventory is not None
        assert not harness.strategy._has_untracked_order(inventory, datetime.now(UTC))

    @pytest.mark.asyncio
    async def test_stalled_read_counts_as_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a read that never returns cannot hold the guard.

        Given: A lot past its maximum hold and a wallet read that hangs once,
        When: Two guard passes run,
        Then: The first times out and reports it, and the second exits.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))
        harness.wallet.stall = asyncio.Event()
        monkeypatch.setattr(live_module, "READ_TIMEOUT_SECONDS", 0.01)
        await asyncio.wait_for(harness.check(), timeout=5)
        assert harness.strengths() == [_LOT]
        assert harness.strategy.degraded_code == "position_unguarded"
        harness.wallet.stall = None
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]

    @pytest.mark.asyncio
    async def test_stalled_emit_releases_the_wallet(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify a hanging publish cannot hold the guard forever.

        Given: A lot past its maximum hold and an emit that hangs once,
        When: Two guard passes run,
        Then: The first is cut off and the second emits the exit again.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))

        async def _hang(_signal: StrategySignal) -> None:
            """Never return."""
            await asyncio.Event().wait()

        harness.emit.side_effect = _hang
        with monkeypatch.context() as patch:
            patch.setattr(live_module, "PASS_TIMEOUT_SECONDS", 0.05)
            with pytest.raises(TimeoutError):
                await harness.check()
        harness.emit.side_effect = None
        await harness.check()
        assert harness.reasons()[1:] == ["max hold 2 hours", "max hold 2 hours"]

    @pytest.mark.asyncio
    async def test_failed_entry_emit_stays_tracked(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify an entry whose publish raised is still watched.

        Given: An approval whose emit fails after possibly reaching the bus,
        When: The round drains and the lot then appears in the wallet,
        Then: The strategy treats it as its own entry and holds it.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        harness.emit.side_effect = RuntimeError("store down")
        await harness.feed(0)
        assert harness.strategy.in_position
        harness.wallet.hold()
        await harness.check()
        assert harness.emit.await_count == 1
        assert harness.strategy._entry is not None
        assert harness.strategy._entry.exit_reason is None

    @pytest.mark.asyncio
    async def test_foreign_inventory_blocks_entries_but_not_exits(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify inventory added later never traps a tracked position.

        Given: A filled lot past its maximum hold and a new ETH order,
        When: A guard pass runs, the lot closes, and a window arrives,
        Then: The exit is emitted, the order is reported and nothing consults.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        harness.age_entry(timedelta(hours=3))
        harness.wallet.order("ETH-EUR")
        await harness.check()
        assert harness.strengths() == [_LOT, 0.0]
        harness.wallet.positions = []
        await harness.feed(1)
        assert not harness.strategy.in_position
        assert harness.consult.await_count == 1
        assert "not dedicated" in str(harness.strategy.degraded_reason)

    @pytest.mark.asyncio
    async def test_oversized_position_appearing_later_is_left_alone(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an untracked position above one lot is only reported.

        Given: A running strategy with nothing tracked,
        When: More than one lot appears in the wallet,
        Then: It is reported, not flattened.
        """
        harness = _Harness(monkeypatch)
        await harness.check()
        harness.wallet.hold(_LOT * 3)
        harness.wallet.owned = 0.0
        await harness.check()
        harness.emit.assert_not_awaited()
        assert "is not the strategy's to close" in str(harness.strategy.degraded_reason)

    @pytest.mark.asyncio
    async def test_exit_without_any_price_is_reported(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify an exit waits for a price rather than inventing one.

        Given: A leftover lot with no average price and no candle,
        When: A guard pass runs and a price then appears,
        Then: The first reports the gap and the second emits the flat target.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold(average_price=None)
        harness.wallet.price = None
        await harness.check()
        harness.emit.assert_not_awaited()
        assert "no reference price" in str(harness.strategy.degraded_reason)
        harness.wallet.price = 50000.0
        await harness.check()
        assert harness.strengths() == [0.0]


class TestHeartbeatConsultLiveLifecycle:
    """Guard task lifecycle, reporting and reset."""

    @pytest.mark.asyncio
    async def test_start_runs_guard_and_stop_cancels_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the guard starts with the strategy and survives a failing pass.

        Given: A strategy whose first guard pass fails,
        When: It starts, the loop runs on, and it stops,
        Then: The failure is reported, a later pass closes the leftover lot and the task ends.
        """
        harness = _Harness(monkeypatch)
        harness.wallet.hold()
        exited = asyncio.Event()
        harness.emit.side_effect = [RuntimeError("publisher down"), None]
        real_set = harness.strategy._set_degraded
        reported: list[tuple[str, str] | None] = []

        def _record(problem: Degradation | None) -> None:
            """Record each reported state and signal the recovered pass."""
            reported.append(None if problem is None else (problem.code, problem.reason))
            real_set(problem)
            if len(reported) == 2:
                exited.set()

        async def _base_start(strategy: BaseStrategy) -> None:
            """Mark the strategy running without any sockets."""
            strategy._running = True

        monkeypatch.setattr(harness.strategy, "_set_degraded", _record)
        monkeypatch.setattr(live_module, "GUARD_INTERVAL_SECONDS", 0.0)
        monkeypatch.setattr(BaseStrategy, "start", _base_start)
        await harness.strategy.start()
        task = harness.strategy._guard_task
        assert task is not None
        await asyncio.wait_for(exited.wait(), timeout=5)
        harness.emit.side_effect = None
        await harness.strategy.stop()
        assert task.cancelled()
        assert harness.strategy._guard_task is None
        failure = ("position_unguarded", "wallet guard failed: RuntimeError('publisher down')")
        assert reported[:2] == [failure, None]
        assert harness.strengths()[:2] == [0.0, 0.0]

    @pytest.mark.asyncio
    async def test_guard_loop_ends_when_strategy_stops_running(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify the guard loop follows the running flag.

        Given: A strategy that is not running,
        When: The guard loop and then stop run without a guard task,
        Then: Both return without touching the wallet.
        """
        harness = _Harness(monkeypatch)
        await harness.strategy._guard_loop()
        await harness.strategy.stop()
        assert harness.wallet.wallets == []

    @pytest.mark.asyncio
    async def test_degraded_reason_turns_heartbeat_to_warning(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify a degraded strategy reports WARNING, never better than its lag.

        Given: A strategy before and after a foreign order blocks it,
        When: Heartbeats are built with low and very high lag,
        Then: Low lag moves from HEALTHY to WARNING and high lag stays ERROR.
        """
        harness = _Harness(monkeypatch)
        monitor = harness.strategy._health_monitor
        topic = "system.heartbeats.strategy.test"
        healthy = monitor.build_heartbeat_envelope(0, topic)
        assert healthy.status == HealthStatusEnum.HEALTHY
        assert healthy.meta is not None
        assert "degraded_reason" not in healthy.meta
        assert healthy.meta["exit_guard"]
        harness.wallet.order("ETH-EUR")
        await harness.check()
        degraded = monitor.build_heartbeat_envelope(0, topic)
        assert degraded.status == HealthStatusEnum.WARNING
        assert degraded.meta is not None
        assert "order kraken:ETH-EUR" in str(degraded.meta["degraded_reason"])
        assert degraded.meta["degraded_code"] == "foreign_inventory"
        assert monitor.build_heartbeat_envelope(60000, topic).status == HealthStatusEnum.ERROR

    @pytest.mark.asyncio
    async def test_reset_requires_the_wallet_to_be_checked_again(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify reset forgets everything and the lot is then closed.

        Given: A strategy holding a filled lot,
        When: reset runs and a guard pass follows,
        Then: State is cleared and the lot is adopted as unmanaged and closed.
        """
        harness = _Harness(monkeypatch, _approved_outcome())
        await harness.enter()
        await harness.strategy.reset()
        assert not harness.strategy.in_position
        assert harness.strategy._window_open_at is None
        assert harness.strategy._last_consult_open_at is None
        await harness.check()
        assert harness.reasons()[-1] == "unmanaged position"
