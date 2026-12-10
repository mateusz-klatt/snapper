"""Live heartbeat CONSULT strategy: a simple entry rule with an AI veto.

The live variant of :class:`snapper.strategies.heartbeat_consult.HeartbeatConsult`
for a small owner-capped account. The decision rule is deliberately simple:

- **Entry.** While flat, every new completed candle opens one CONSULT round
  proposing a long of the configured lot (``order_base_qty``). Only a
  ``RESOLVED_APPROVED`` outcome emits the entry. Rejected, timed-out,
  superseded and failed rounds are a VETO: the window is skipped and the
  strategy never falls through to a non-AI decision.
- **Notional ceiling.** Before emitting, the strategy multiplies the lot by
  the consulted close and refuses the entry when the result exceeds
  ``max_entry_notional`` (quote currency; EUR for the default ``BTC-EUR``
  pair). This is a strategy-side guard only. The authoritative per-order,
  wallet-exposure and drawdown limits are enforced server-side by trade
  admission and the live kill switch, not here.
- **Exit.** Risk-reducing exits never wait for AI approval. While long,
  each new window counts one bar held, and the strategy emits a flat
  target when the hold reaches ``max_hold_bars`` or the close falls
  ``stop_loss_pct`` percent below the entry close.
- **Restart reconciliation.** The first window after construction or
  :meth:`reset` emits a flat target before any consult. An entry is an
  absolute target, so a flat target from an already-flat book is a no-op,
  while a position orphaned by a restart is closed instead of being held
  with no exit timer.

Entry state is assumed from emission: a signal refused downstream (for
example by trade admission) still arms the exit timer, whose flat target is
then a harmless no-op.
"""

import math
from datetime import datetime
from decimal import Decimal
from typing import ClassVar

from loguru import logger

from snapper.core.types import AiReviewStatusEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import StrategyConfig
from snapper.strategies.base import StrategySignal
from snapper.strategies.decorators import create_strategy_process
from snapper.strategies.decorators import register_strategy
from snapper.strategies.heartbeat_consult import DEFAULT_CONSULT_DEADLINE_SECONDS
from snapper.strategies.heartbeat_consult import DEFAULT_MACRO_CONTRACT_SYMBOL
from snapper.strategies.heartbeat_consult import DEFAULT_MACRO_STALE_AFTER_MINUTES
from snapper.strategies.heartbeat_consult import HeartbeatConsult

DEFAULT_MAX_HOLD_BARS = 24
"""Default hold before the time exit; one day on the default 1h input."""

MIN_MAX_HOLD_BARS = 1
MAX_MAX_HOLD_BARS = 720

DEFAULT_STOP_LOSS_PCT = 3.0
"""Default close-based stop below the entry close, in percent."""

MAX_STOP_LOSS_PCT = 50.0

DEFAULT_MAX_ENTRY_NOTIONAL = 25.0
"""Default strategy-side entry ceiling in quote currency (EUR on BTC-EUR)."""

DEFAULT_ORDER_BASE_QTY = 0.0004
"""Default BTC lot; about 18 EUR at a 45,000 EUR price."""


def _int_param(name: str, value: object, low: int, high: int) -> int:
    """Validate an integral parameter inside an inclusive range.

    Args:
        name: Parameter name for the error message.
        value: Raw JSON value; integral floats are accepted.
        low: Inclusive lower bound.
        high: Inclusive upper bound.

    Returns:
        The validated integer.

    Raises:
        ValueError: The value is boolean, non-numeric, non-integral or out of range.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"param '{name}' must be an integer, got {value!r}")
    if isinstance(value, float) and not value.is_integer():
        raise ValueError(f"param '{name}' must be an integer, got {value!r}")
    result = int(value)
    if not low <= result <= high:
        raise ValueError(f"param '{name}' must be in [{low}, {high}], got {result}")
    return result


def _positive_float_param(name: str, value: object, high: float | None = None) -> float:
    """Validate a finite positive float parameter with an optional upper bound.

    Args:
        name: Parameter name for the error message.
        value: Raw JSON value.
        high: Optional inclusive upper bound.

    Returns:
        The validated float.

    Raises:
        ValueError: The value is boolean, non-numeric, non-finite, not positive
            or above ``high``.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"param '{name}' must be a number, got {value!r}")
    result = float(value)
    if not math.isfinite(result) or result <= 0.0:
        raise ValueError(f"param '{name}' must be finite and positive, got {result}")
    if high is not None and result > high:
        raise ValueError(f"param '{name}' must be at most {high}, got {result}")
    return result


@register_strategy("HeartbeatConsultLive")
@create_strategy_process(
    process_name="strategy_heartbeat_consult_live_btc_eur_1h",
    default_config={
        "name": "heartbeat_consult_live_btc_eur_1h",
        "inputs": ["market.kraken.BTC-EUR.candles.1h"],
        "outputs": ["BTC-EUR"],
        "exchange": ExchangeEnum.KRAKEN,
        "wallet_public_id": "",
        "operator_public_id": "",
        "order_base_qty": DEFAULT_ORDER_BASE_QTY,
        "max_order_base_qty": DEFAULT_ORDER_BASE_QTY,
        "params": {
            "ai_review_user_public_id": "",
            "ai_review_strategy_public_id": "",
            "ai_review_deadline_seconds": DEFAULT_CONSULT_DEADLINE_SECONDS,
            "macro_contract_symbol": DEFAULT_MACRO_CONTRACT_SYMBOL,
            "macro_stale_after_minutes": DEFAULT_MACRO_STALE_AFTER_MINUTES,
            "max_hold_bars": DEFAULT_MAX_HOLD_BARS,
            "stop_loss_pct": DEFAULT_STOP_LOSS_PCT,
            "max_entry_notional": DEFAULT_MAX_ENTRY_NOTIONAL,
        },
    },
)
class HeartbeatConsultLive(HeartbeatConsult):
    """Live-only heartbeat: AI-approved lot entries with rule-based exits.

    Attributes:
        lot: Exact configured base quantity for every entry.
        max_hold_bars: Bars held before the time exit.
        stop_loss_pct: Close-based stop distance below the entry, in percent.
        max_entry_notional: Strategy-side entry ceiling in quote currency.
    """

    PAPER_ONLY: ClassVar[bool] = False

    def __init__(self, config: StrategyConfig) -> None:
        """Validate the live venue, lot, exit and ceiling parameters.

        Args:
            config: Strategy configuration on a live exchange with exactly
                one output, a configured ``order_base_qty`` and the consult
                identity params required by :class:`HeartbeatConsult`.

        Raises:
            ValueError: Paper exchange, not exactly one output, missing lot,
                or an invalid ``max_hold_bars``, ``stop_loss_pct`` or
                ``max_entry_notional``.
        """
        super().__init__(config)
        if config.exchange == ExchangeEnum.PAPER:
            raise ValueError(
                f"Strategy {config.name}: HeartbeatConsultLive is live-only; "
                f"use HeartbeatConsult for paper"
            )
        if len(self.outputs) != 1:
            raise ValueError(f"Strategy {config.name}: HeartbeatConsultLive needs one output")
        lot = self.order_base_qty
        if lot is None:
            raise ValueError(f"Strategy {config.name}: HeartbeatConsultLive needs order_base_qty")
        self.lot: Decimal = lot
        self.max_hold_bars = _int_param(
            "max_hold_bars",
            self.params.get("max_hold_bars", DEFAULT_MAX_HOLD_BARS),
            MIN_MAX_HOLD_BARS,
            MAX_MAX_HOLD_BARS,
        )
        self.stop_loss_pct = _positive_float_param(
            "stop_loss_pct",
            self.params.get("stop_loss_pct", DEFAULT_STOP_LOSS_PCT),
            MAX_STOP_LOSS_PCT,
        )
        self.max_entry_notional = _positive_float_param(
            "max_entry_notional",
            self.params.get("max_entry_notional", DEFAULT_MAX_ENTRY_NOTIONAL),
        )
        self.consult_signal_strength = float(lot)
        self._reconciled = False
        self._entry_price: float | None = None
        self._bars_held = 0
        self._last_held_open_at: datetime | None = None

    @property
    def in_position(self) -> bool:
        """Report the strategy's position state.

        Returns:
            Whether the strategy believes it holds its configured lot.
        """
        return self._entry_price is not None

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Reconcile, manage the open position, or consult for an entry.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The triggering candle.

        Returns:
            Always ``None``; every signal is emitted directly so the
            AI-review attribution stays on entries.
        """
        if not self._reconciled:
            self._reconciled = True
            self._last_consult_open_at = candle.open_at
            await self._emit_flat(instrument, candle, "start flat (restart reconcile)")
            return None
        if self.in_position:
            await self._manage_position(instrument, candle)
            return None
        return await super().on_candle(instrument, candle)

    def _exit_reason(self, candle: CandleData) -> str | None:
        """Return why the open position must close on this candle, if at all.

        Args:
            candle: The newest completed candle.

        Returns:
            The exit reason, or ``None`` to keep holding.
        """
        entry = self._entry_price
        if entry is None:
            return None
        if self._bars_held >= self.max_hold_bars:
            return f"max hold {self.max_hold_bars} bars"
        if candle.close <= entry * (1.0 - self.stop_loss_pct / 100.0):
            return f"stop loss {self.stop_loss_pct}%"
        return None

    async def _manage_position(self, instrument: str, candle: CandleData) -> None:
        """Count one held bar per new window and exit when a rule trips.

        Args:
            instrument: The traded instrument.
            candle: The triggering candle.
        """
        if self._last_held_open_at is not None and candle.open_at <= self._last_held_open_at:
            return
        self._last_held_open_at = candle.open_at
        self._bars_held += 1
        reason = self._exit_reason(candle)
        if reason is None:
            return
        await self._emit_flat(instrument, candle, reason)
        self._clear_position()
        self._last_consult_open_at = candle.open_at

    async def _emit_flat(self, instrument: str, candle: CandleData, reason: str) -> None:
        """Publish a flat absolute target for ``instrument``.

        Args:
            instrument: The instrument to flatten.
            candle: Candle supplying the stamped price.
            reason: Human-readable reason stamped on the signal.
        """
        logger.info(f"Strategy {self.name}: flat target for {instrument} — {reason}")
        await self.emit_signal(self.emit_flat(instrument, reason, candle.close))

    def _clear_position(self) -> None:
        """Forget the open position and its hold counters."""
        self._entry_price = None
        self._bars_held = 0
        self._last_held_open_at = None

    def _entry_signal(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Build the sized entry, or ``None`` when it must not be emitted.

        Args:
            instrument: The traded instrument.
            candle: The consulted candle supplying the entry price.

        Returns:
            The lot-sized BUY target, or ``None`` when sizing fails or the
            notional exceeds ``max_entry_notional``.
        """
        signal = self._size_entry_signal(
            StrategySignal(
                instrument=instrument,
                side=TradeSideEnum.BUY,
                strength=self.consult_signal_strength,
                reason="heartbeat live approved",
                price=candle.close,
            )
        )
        if signal is None:
            logger.warning(f"Strategy {self.name}: entry skipped — lot cannot be emitted exactly")
            return None
        notional = self.lot * Decimal(str(candle.close))
        if notional > Decimal(str(self.max_entry_notional)):
            logger.warning(
                f"Strategy {self.name}: entry skipped — notional {notional} exceeds "
                f"max_entry_notional {self.max_entry_notional}"
            )
            return None
        return signal

    async def _consult_round(self, instrument: str, candle: CandleData) -> None:
        """Run one consult; only an approved outcome may open the position.

        Every non-approved outcome, including a timeout, is a veto and
        emits nothing. Failures are logged and swallowed like the paper
        round; cancellation propagates so ``stop``/``reset`` can drain it.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The consulted candle.
        """
        try:
            outcome = await self._consult(instrument, candle)
            if outcome is None or outcome.status != AiReviewStatusEnum.RESOLVED_APPROVED:
                status = "no decision" if outcome is None else outcome.status.value
                logger.info(f"Strategy {self.name}: entry vetoed ({status})")
                return
            signal = self._entry_signal(instrument, candle)
            if signal is None:
                return
            await self.emit_signal(signal, outcome=outcome)
            self._entry_price = float(candle.close)
            self._bars_held = 0
            self._last_held_open_at = candle.open_at
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: live heartbeat round failed — {exc}")

    async def reset(self) -> None:
        """Reset consult state and require a fresh flat reconcile."""
        await super().reset()
        self._clear_position()
        self._reconciled = False
