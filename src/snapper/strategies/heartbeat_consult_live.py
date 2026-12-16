"""Live heartbeat CONSULT strategy: a simple entry rule with an AI veto.

The live variant of :class:`snapper.strategies.heartbeat_consult.HeartbeatConsult`
for a small owner-capped account. The decision rule is deliberately simple:

- **Entry.** While the wallet is empty, every new completed candle opens one
  CONSULT round proposing a long of the configured lot (``order_base_qty``).
  Only a ``RESOLVED_APPROVED`` outcome emits the entry. Rejected, timed-out,
  superseded and failed rounds are a VETO: the window is skipped and the
  strategy never falls through to a non-AI decision. An approval is also
  discarded when a newer window arrived during the consult, when the wallet
  stopped being empty, or when there is no fresh price. A bar is refused once
  its window closed more than ``ENTRY_BAR_MAX_AGE`` ago, both when it arrives
  and when the approval comes back. Exits never look at the age of a bar.
- **Notional ceiling.** The entry is refused when the lot at the fresh price
  exceeds ``max_entry_notional`` (quote currency; EUR for the default
  ``BTC-EUR`` pair). This is a strategy-side guard only. The authoritative
  per-order, wallet-exposure and drawdown limits are enforced server-side by
  trade admission and the live kill switch, not here.
- **Wallet guard.** A background loop re-reads the wallet's positions, its
  working orders and the newest one-minute price every
  ``GUARD_INTERVAL_SECONDS``. Exits belong to this loop, so a late or missing
  input candle can neither delay nor skip one.
- **Exit.** The guard latches the time or price stop even while it cannot
  sell. A flat target is capped at the smaller of the configured lot and
  durable ownership. A position below that record blocks emission. A
  mismatch blocks retries immediately and has two minutes to settle.
- **Dedicated wallet.** A surplus above the lot or a prolonged mismatch
  can limit an entry to one attempt. Hand sales also reduce the durable
  record and can leave the stop unable to sell. See docs/strategies.md
  for the limits.

Blocked entries, unreadable inventory, a missing price while holding and an
exit that does not settle are reported through
:attr:`HeartbeatConsultLive.degraded_reason`, which turns the strategy
heartbeat to WARNING and pages the operators through the system-degradation
alert. Each kind of problem pages separately, and an unsettled exit keeps
paging until it clears.
"""

import asyncio
import contextlib
import math
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import ClassVar

from loguru import logger

from snapper.application.ai_review.service import AiReviewDecisionOutcome
from snapper.application.data_quality.candle_audit import candle_timeframe_seconds
from snapper.config.settings import get_bootstrap_settings
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_FOREIGN_INVENTORY
from snapper.core.degraded_codes import DEGRADED_GUARD_FAILED
from snapper.core.degraded_codes import DEGRADED_INVENTORY_UNAVAILABLE
from snapper.core.degraded_codes import DEGRADED_NO_FRESH_PRICE
from snapper.core.degraded_codes import DEGRADED_POSITION_UNGUARDED
from snapper.core.degraded_codes import DEGRADED_UNOWNED_POSITION
from snapper.core.types import AiReviewStatusEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import get_repository
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import StrategyConfig
from snapper.strategies.base import StrategySignal
from snapper.strategies.decorators import create_strategy_process
from snapper.strategies.decorators import register_strategy
from snapper.strategies.heartbeat_consult import DEFAULT_CONSULT_DEADLINE_SECONDS
from snapper.strategies.heartbeat_consult import DEFAULT_MACRO_CONTRACT_SYMBOL
from snapper.strategies.heartbeat_consult import DEFAULT_MACRO_STALE_AFTER_MINUTES
from snapper.strategies.heartbeat_consult import HeartbeatConsult

DEFAULT_MAX_HOLD_HOURS = 24
"""Default wall-clock hold before the time exit."""

MIN_MAX_HOLD_HOURS = 1
MAX_MAX_HOLD_HOURS = 720

GUARD_INTERVAL_SECONDS = 60.0
"""Pause between wallet guard passes, which bounds the exit reaction time."""

OWNERSHIP_SETTLE_GRACE = timedelta(minutes=2)
"""Time for the position and recorded ownership to agree after a mismatch.

The position and fills are written by different processes. The guard blocks
unsafe emissions from the first observation and lets ordinary lag settle.
"""

PRICE_TIMEFRAME = "1m"
PRICE_LOOKBACK = timedelta(days=1)

PRICE_MAX_AGE = timedelta(minutes=5)
"""Oldest candle open that still counts as a fresh price.

One-minute candles normally land 73 to 85 seconds after they open and at
worst a few minutes after.
"""

ENTRY_BAR_MAX_AGE = timedelta(minutes=5)
"""Longest time after its window closed that a bar may still open a position."""

ENTRY_SETTLE_GRACE = timedelta(minutes=10)
"""How long an entry that shows nothing in the wallet is still tracked."""

INVENTORY_CLOCK_SKEW = timedelta(minutes=1)
"""Read horizon slack, so a row stamped by a fast clock is not missed."""

READ_TIMEOUT_SECONDS = 10.0
"""Longest wait for one database read before it counts as unavailable."""

PASS_TIMEOUT_SECONDS = 45.0
"""Longest time one guard pass or entry may hold the wallet lock."""

EXIT_ALERT_ATTEMPTS = 3
"""Number of dedicated-wallet attempts before reporting an unsettled exit."""

DUST_FRACTION = Decimal("0.01")
"""Relative tolerance for wallet balances and differences in ownership."""

DEFAULT_STOP_LOSS_PCT = 3.0
"""Default stop below the entry price, in percent."""

MAX_STOP_LOSS_PCT = 50.0

DEFAULT_MAX_ENTRY_NOTIONAL = 20.0
"""Default strategy-side entry ceiling in quote currency (EUR on BTC-EUR).

Kept below the 25 EUR server-side order cap so that a price rise while
holding does not push the closing order over that cap.
"""

DEFAULT_ORDER_BASE_QTY = 0.0004
"""Default BTC lot; about 18 EUR at a 45,000 EUR price."""


@dataclass(frozen=True, slots=True)
class WalletInventory:
    """What the strategy's wallet holds at one point in time.

    Attributes:
        quantity: Signed live position on the traded instrument.
        average_price: Average entry price of that position, when known.
        working: Whether the traded instrument has a working order.
        foreign: Descriptions of positions and orders on anything else.
        owned: Quantity the strategy's own recorded fills still hold.
    """

    quantity: Decimal
    average_price: float | None
    working: bool
    foreign: tuple[str, ...]
    owned: Decimal


@dataclass(frozen=True, slots=True)
class Degradation:
    """A condition that needs operator attention.

    Attributes:
        code: Stable code from :mod:`snapper.core.degraded_codes`.
        reason: Human-readable description.
    """

    code: str
    reason: str


@dataclass(slots=True)
class TrackedEntry:
    """An entry the strategy is responsible for closing.

    Attributes:
        price: Filled average price, or the reference price until it fills.
        opened_at: When the entry was emitted or the lot was adopted.
        filled: Whether the wallet has shown a position since.
        exit_reason: Latched exit reason, or ``None`` while holding.
        exit_attempts: Flat targets emitted for this exit.
        single_exit: Whether this entry is limited to one exit attempt.
        mismatch_since: When the current disagreement was first observed.
    """

    price: float | None
    opened_at: datetime
    filled: bool = False
    exit_reason: str | None = None
    exit_attempts: int = 0
    single_exit: bool = False
    mismatch_since: datetime | None = None

    def mismatch_overdue(self, now: datetime) -> bool:
        """Report whether a recorded mismatch has reached its grace deadline.

        Args:
            now: Time at which inventory was observed.

        Returns:
            Whether the mismatch has lasted at least the grace period.
        """
        return (
            self.mismatch_since is not None and now - self.mismatch_since >= OWNERSHIP_SETTLE_GRACE
        )


def _exit_unsettled(entry: TrackedEntry) -> Degradation:
    """Describe an overdue exit with the latched reason and attempt count."""
    return Degradation(
        DEGRADED_EXIT_UNSETTLED,
        f"exit not settled after {entry.exit_attempts} attempts: {entry.exit_reason}",
    )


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
            "max_hold_hours": DEFAULT_MAX_HOLD_HOURS,
            "stop_loss_pct": DEFAULT_STOP_LOSS_PCT,
            "max_entry_notional": DEFAULT_MAX_ENTRY_NOTIONAL,
        },
    },
)
class HeartbeatConsultLive(HeartbeatConsult):
    """Live-only heartbeat: AI-approved lot entries with rule-based exits.

    Attributes:
        lot: Exact configured base quantity for every entry.
        max_hold_hours: Wall-clock hours held before the time exit.
        stop_loss_pct: Stop distance below the entry, in percent.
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
                or an invalid ``max_hold_hours``, ``stop_loss_pct`` or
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
        self._dust = lot * DUST_FRACTION
        self.max_hold_hours = _int_param(
            "max_hold_hours",
            self.params.get("max_hold_hours", DEFAULT_MAX_HOLD_HOURS),
            MIN_MAX_HOLD_HOURS,
            MAX_MAX_HOLD_HOURS,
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
        self._window_open_at: datetime | None = None
        self._entry: TrackedEntry | None = None
        self._degraded: Degradation | None = None
        self._wallet_lock = asyncio.Lock()
        self._guard_task: asyncio.Task[None] | None = None

    @property
    def in_position(self) -> bool:
        """Report whether an entry is being tracked.

        Returns:
            True from just before an entry is emitted, or a leftover lot is
            adopted, until the wallet is read back empty.
        """
        return self._entry is not None

    @property
    def degraded_reason(self) -> str | None:
        """Report why the strategy needs operator attention.

        Returns:
            The blocking condition, or ``None`` while operating normally.
        """
        return None if self._degraded is None else self._degraded.reason

    @property
    def degraded_code(self) -> str | None:
        """Report the stable code of the blocking condition.

        Returns:
            The code, or ``None`` while operating normally.
        """
        return None if self._degraded is None else self._degraded.code

    async def start(self) -> None:
        """Start the strategy, then its wallet guard."""
        await super().start()
        self._guard_task = asyncio.create_task(self._guard_loop())

    async def stop(self) -> None:
        """Stop the wallet guard before the publisher it emits through."""
        task = self._guard_task
        self._guard_task = None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await super().stop()

    async def _guard_loop(self) -> None:
        """Check the wallet at a fixed cadence for as long as the strategy runs."""
        while self._running:
            try:
                await self._check_wallet()
            except Exception as exc:
                self._set_degraded(
                    self._unguarded(DEGRADED_GUARD_FAILED, f"wallet guard failed: {exc!r}")
                )
            await asyncio.sleep(GUARD_INTERVAL_SECONDS)

    def _unguarded(self, idle_code: str, reason: str) -> Degradation:
        """Describe a pass that could not check the wallet.

        Args:
            idle_code: Code to report while no entry is tracked.
            reason: What went wrong.

        Returns:
            The condition, raised to an unprotected-position code while an
            entry is tracked and to an unsettled exit once that is overdue.
        """
        entry = self._entry
        if entry is None:
            return Degradation(idle_code, reason)
        overdue = entry.exit_attempts > (0 if entry.single_exit else EXIT_ALERT_ATTEMPTS)
        return Degradation(
            DEGRADED_EXIT_UNSETTLED if overdue else DEGRADED_POSITION_UNGUARDED, reason
        )

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Consult once per completed window while the wallet is empty.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The triggering candle.

        Returns:
            Always ``None``; every signal is emitted directly so the
            AI-review attribution stays on entries.
        """
        if not candle.complete:
            return None
        if self._window_open_at is not None and candle.open_at <= self._window_open_at:
            return None
        self._window_open_at = candle.open_at
        if not self._can_enter(await self._check_wallet()) or self._is_late(candle):
            return None
        return await super().on_candle(instrument, candle)

    def _is_late(self, candle: CandleData) -> bool:
        """Refuse an entry decision on a bar whose window closed long ago.

        Args:
            candle: The completed candle behind the entry.

        Returns:
            True once the window closed more than ``ENTRY_BAR_MAX_AGE`` ago.
        """
        window_end = candle.open_at + timedelta(seconds=candle_timeframe_seconds(candle.timeframe))
        age = datetime.now(UTC) - window_end
        if age <= ENTRY_BAR_MAX_AGE:
            return False
        logger.warning(
            f"Strategy {self.name}: entry refused — window {candle.open_at.isoformat()} "
            f"closed {age.total_seconds():.0f} s ago"
        )
        return True

    def _can_enter(self, inventory: WalletInventory | None) -> bool:
        """Decide whether the wallet admits a new entry.

        Args:
            inventory: The wallet inventory, or ``None`` when unreadable.

        Returns:
            True only with nothing tracked, recorded or held in the wallet.
        """
        if inventory is None or self.in_position:
            return False
        return (
            abs(inventory.quantity) <= self._dust
            and not inventory.working
            and not inventory.foreign
            and not self._has_record(inventory)
        )

    async def _check_wallet(self) -> WalletInventory | None:
        """Run one guard pass: settle or adopt, then apply the exit rules.

        Returns:
            The inventory this pass acted on, or ``None`` when unreadable.
        """
        async with asyncio.timeout(PASS_TIMEOUT_SECONDS), self._wallet_lock:
            inventory = await self._read_inventory()
            now = datetime.now(UTC)
            if inventory is not None:
                self._sync_entry(inventory, now)
            problem = None
            if self._entry is not None:
                problem = await self._manage_entry(self._entry, inventory, now)
            self._set_degraded(problem or self._inventory_problem(inventory, now))
            return inventory

    def _has_record(self, inventory: WalletInventory) -> bool:
        """Report whether the recorded fills still hold more than dust.

        Args:
            inventory: The wallet inventory.

        Returns:
            True while the strategy's own buys are not accounted for.
        """
        return inventory.owned > self._dust

    async def _read_inventory(self) -> WalletInventory | None:
        """Read every position and working order of the configured wallet.

        Orders are read first: an order that fills between the two reads then
        shows up at least once. Atomic admission is the server's job.

        Returns:
            The wallet inventory, or ``None`` when it cannot be read.
        """
        wallet = self.config.wallet_public_id
        own = (self.outputs[0], str(self.exchange))
        scope = StrategyInventoryScope(
            strategy_public_id=self.consult_strategy_public_id,
            wallet_public_id=wallet,
            exchange=own[1],
            instrument=own[0],
        )
        try:
            repo = get_repository(get_bootstrap_settings().db_url)
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                now = datetime.now(UTC)
                horizon = now + INVENTORY_CLOCK_SKEW
                orders = await repo.get_active_orders_for_recovery(None, now, wallet)
                positions = await repo.get_positions(horizon, wallet_public_ids=[wallet])
                async with repo.session() as session:
                    owned = await load_open_owned_quantity(session, scope, horizon)
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: wallet inventory unavailable — {exc!r}")
            return None
        quantity = Decimal(0)
        average_price: float | None = None
        foreign: list[str] = []
        for row in positions:
            size = Decimal(str(row["quantity"]))
            if (row["instrument"], row["exchange"]) == own:
                quantity += size
                average_price = row["average_price"]
            elif size != 0:
                foreign.append(f"position {row['exchange']}:{row['instrument']}")
        own_orders = [row for row in orders if (row["instrument"], row["exchange"]) == own]
        foreign.extend(
            f"order {row['exchange']}:{row['instrument']}"
            for row in orders
            if (row["instrument"], row["exchange"]) != own
        )
        return WalletInventory(quantity, average_price, bool(own_orders), tuple(foreign), owned)

    def _inventory_problem(
        self, inventory: WalletInventory | None, now: datetime
    ) -> Degradation | None:
        """Describe why the wallet is not exclusively this strategy's.

        Args:
            inventory: The wallet inventory, or ``None`` when unreadable.
            now: Time at which the inventory was reconciled.

        Returns:
            The problem, or ``None`` for a wallet holding at most one lot.
        """
        if inventory is None:
            return self._unguarded(DEGRADED_INVENTORY_UNAVAILABLE, "wallet inventory unavailable")
        entry = self._entry
        has_position = abs(inventory.quantity) > self._dust
        if has_position and not self._has_record(inventory):
            if (
                entry is not None
                and entry.mismatch_since is not None
                and not entry.mismatch_overdue(now)
            ):
                return None
            return Degradation(
                DEGRADED_UNOWNED_POSITION,
                f"position {inventory.quantity} is not the strategy's to close "
                f"(recorded {inventory.owned}, lot {self.lot})",
            )
        if entry is not None and entry.single_exit and not entry.exit_attempts:
            return Degradation(
                DEGRADED_FOREIGN_INVENTORY,
                "surplus was observed on the traded instrument",
            )
        if inventory.foreign:
            return Degradation(
                DEGRADED_FOREIGN_INVENTORY,
                f"wallet is not dedicated: {', '.join(inventory.foreign)}",
            )
        if self._has_untracked_order(inventory, now):
            return Degradation(
                DEGRADED_FOREIGN_INVENTORY,
                "open order on the traded instrument that the strategy is not tracking",
            )
        return None

    def _has_untracked_order(self, inventory: WalletInventory, now: datetime) -> bool:
        """Identify a working order without an entry or a fill within its grace.

        Args:
            inventory: The readable inventory.
            now: Time at which the inventory was reconciled.

        Returns:
            Whether the traded instrument has a working order without a tracked fill.
        """
        entry = self._entry
        return inventory.working and (
            entry is None
            or (
                abs(inventory.quantity) <= self._dust
                and not self._has_record(inventory)
                and now - entry.opened_at >= ENTRY_SETTLE_GRACE
            )
        )

    def _set_degraded(self, problem: Degradation | None) -> None:
        """Record the attention state and log each change of kind once.

        Args:
            problem: The blocking condition, or ``None`` when clear.
        """
        if problem is not None and problem.code != self.degraded_code:
            logger.warning(f"Strategy {self.name}: degraded — {problem.reason}")
        self._degraded = problem

    def _sync_entry(self, inventory: WalletInventory, now: datetime) -> None:
        """Reconcile the tracked entry with what the wallet really holds.

        Keep tracking an entry through its settle grace or while an order
        or recorded lot remains. Adopt any proven lot after a restart or
        a late fill, including while an order is working.

        Args:
            inventory: The wallet inventory.
            now: Current time.
        """
        entry = self._entry
        has_record = self._has_record(inventory)
        has_position = abs(inventory.quantity) > self._dust
        if entry is None:
            if not has_record:
                return
            entry = TrackedEntry(
                price=inventory.average_price,
                opened_at=now,
                filled=True,
                exit_reason="unmanaged position",
            )
            self._entry = entry
        self._sync_mismatch(entry, inventory, now)
        if has_record:
            if (
                inventory.quantity > self._dust
                and inventory.quantity - inventory.owned <= self._dust
            ):
                entry.filled = True
                entry.price = inventory.average_price or entry.price
            return
        if inventory.working or (
            has_position and not (entry.exit_attempts and entry.mismatch_overdue(now))
        ):
            return
        if not entry.filled and now - entry.opened_at < ENTRY_SETTLE_GRACE:
            return
        outcome = "position closed" if entry.filled else "entry left no position"
        logger.info(f"Strategy {self.name}: {outcome} (exit: {entry.exit_reason})")
        self._entry = None

    def _sync_mismatch(
        self, entry: TrackedEntry, inventory: WalletInventory, now: datetime
    ) -> None:
        """Track continuous disagreement and keep its exit restriction latched.

        Assess the grace before clearing the timestamp. Agreement first seen
        after the deadline cannot prove that a sent exit's missing fill had
        settled before the deadline.

        Args:
            entry: The tracked entry.
            inventory: The readable inventory.
            now: Time at which the two quantities were observed.
        """
        delta = inventory.quantity - inventory.owned
        overdue = entry.mismatch_overdue(now)
        if abs(delta) <= self._dust:
            entry.mismatch_since = None
        elif entry.mismatch_since is None:
            entry.mismatch_since = now
        surplus = delta > self._dust
        if (overdue and (surplus or entry.exit_attempts)) or (
            surplus and inventory.quantity - self.lot > self._dust
        ):
            entry.single_exit = True

    async def _latest_price(self) -> tuple[float, bool] | None:
        """Read the newest final one-minute close of the traded instrument.

        Returns:
            The close and whether it is fresh, or ``None`` without any price.
        """
        try:
            repo = get_repository(get_bootstrap_settings().db_url)
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                now = datetime.now(UTC)
                rows = await repo.get_candles(
                    self.outputs[0],
                    PRICE_TIMEFRAME,
                    now - PRICE_LOOKBACK,
                    now,
                    self.exchange,
                    now,
                    limit=1,
                    order="desc",
                    complete=True,
                )
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: price unavailable — {exc!r}")
            return None
        if not rows:
            return None
        age = datetime.now(UTC) - rows[0]["open_at"]
        return float(rows[0]["close"]), age <= PRICE_MAX_AGE

    async def _manage_entry(
        self, entry: TrackedEntry, inventory: WalletInventory | None, now: datetime
    ) -> Degradation | None:
        """Apply the exit rules, or re-assert an exit that has not settled.

        The exit latches even when inventory blocks emission. A dedicated
        wallet may retry an exit on the next pass. Only the price stop needs
        a fresh price to trigger.

        Args:
            entry: The tracked entry.
            inventory: The wallet inventory, or ``None`` when unreadable.
            now: Time at which the inventory was reconciled.

        Returns:
            The condition to report, or ``None`` when all is well.
        """
        latest = await self._latest_price()
        if entry.exit_reason is None:
            entry.exit_reason = self._exit_rule(entry, latest, now)
        if inventory is None:
            return None
        has_record = self._has_record(inventory)
        if has_record and inventory.owned - inventory.quantity > self._dust:
            if not entry.mismatch_overdue(now):
                return None
            return Degradation(
                DEGRADED_POSITION_UNGUARDED,
                "wallet position is smaller than the recorded fills. Reconcile the records.",
            )
        if entry.single_exit and entry.exit_attempts:
            return _exit_unsettled(entry)
        if not has_record or inventory.quantity <= self._dust:
            return None
        if entry.exit_reason is None:
            if (
                entry.single_exit
                or entry.mismatch_since is not None
                or (latest is not None and latest[1])
            ):
                return None
            return Degradation(DEGRADED_NO_FRESH_PRICE, "no fresh price for the stop")
        if entry.exit_attempts and entry.mismatch_since is not None:
            return None
        return await self._emit_exit(entry, inventory, latest, now)

    async def _emit_exit(
        self,
        entry: TrackedEntry,
        inventory: WalletInventory,
        latest: tuple[float, bool] | None,
        now: datetime,
    ) -> Degradation | None:
        """Publish the capped close, counting attempts before publication.

        Args:
            entry: The tracked entry with a latched exit.
            inventory: The readable inventory authorizing this order.
            latest: Latest reference price, if available.
            now: Signal timestamp.

        Returns:
            The degradation to report if the exit remains unsettled.
        """
        reason = entry.exit_reason
        assert reason is not None
        price = entry.price if latest is None else latest[0]
        if price is None:
            return Degradation(
                DEGRADED_EXIT_UNSETTLED, f"exit has no reference price: {entry.exit_reason}"
            )
        entry.exit_attempts += 1
        instrument = self.outputs[0]
        logger.info(
            f"Strategy {self.name}: flat target for {instrument} — {reason} "
            f"(attempt {entry.exit_attempts})"
        )
        await self.emit_signal(
            self.emit_flat(
                instrument, reason, price, now, max_close_base_qty=min(self.lot, inventory.owned)
            )
        )
        if entry.single_exit or entry.exit_attempts > EXIT_ALERT_ATTEMPTS:
            return _exit_unsettled(entry)
        return None

    def _exit_rule(
        self, entry: TrackedEntry, latest: tuple[float, bool] | None, now: datetime
    ) -> str | None:
        """Return why the tracked position must close now, if at all.

        Args:
            entry: The tracked entry.
            latest: Newest price and whether it is fresh.
            now: Current time.

        Returns:
            The exit reason, or ``None`` to keep holding.
        """
        if now - entry.opened_at >= timedelta(hours=self.max_hold_hours):
            return f"max hold {self.max_hold_hours} hours"
        if latest is None or not latest[1] or entry.price is None:
            return None
        if latest[0] <= entry.price * (1.0 - self.stop_loss_pct / 100.0):
            return f"stop loss {self.stop_loss_pct}%"
        return None

    def _entry_signal(self, instrument: str, price: float, now: datetime) -> StrategySignal | None:
        """Build the sized entry, or ``None`` when it must not be emitted.

        Args:
            instrument: The traded instrument.
            price: Fresh price of the instrument.
            now: Current time.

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
                price=price,
                timestamp=now,
            )
        )
        if signal is None:
            logger.warning(f"Strategy {self.name}: entry skipped — lot cannot be emitted exactly")
            return None
        notional = self.lot * Decimal(str(price))
        if notional > Decimal(str(self.max_entry_notional)):
            logger.warning(
                f"Strategy {self.name}: entry skipped — notional {notional} exceeds "
                f"max_entry_notional {self.max_entry_notional}"
            )
            return None
        return signal

    async def _enter(
        self, instrument: str, candle: CandleData, outcome: AiReviewDecisionOutcome
    ) -> None:
        """Re-check window, wallet and price, then track and emit the entry.

        Holds the wallet lock, so no guard pass can interleave. Tracking
        starts before the emit: a publish that fails half-way may still reach
        the venue, and the guard settles it from the wallet.

        Args:
            instrument: The traded instrument.
            candle: The consulted candle.
            outcome: The approving outcome stamped on the signal.
        """
        async with asyncio.timeout(PASS_TIMEOUT_SECONDS), self._wallet_lock:
            inventory = await self._read_inventory()
            latest = await self._latest_price()
            now = datetime.now(UTC)
            if self._window_open_at != candle.open_at:
                logger.warning(f"Strategy {self.name}: approval discarded — newer window arrived")
                return
            if self._is_late(candle):
                return
            if not self._can_enter(inventory):
                logger.warning(f"Strategy {self.name}: approval discarded — wallet is not empty")
                return
            if latest is None or not latest[1]:
                logger.warning(f"Strategy {self.name}: approval discarded — no fresh price")
                return
            signal = self._entry_signal(instrument, latest[0], now)
            if signal is None:
                return
            self._entry = TrackedEntry(price=latest[0], opened_at=now)
            await self.emit_signal(signal, outcome=outcome)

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
            await self._enter(instrument, candle, outcome)
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: live heartbeat round failed — {exc!r}")

    async def reset(self) -> None:
        """Reset consult state and require the wallet to be checked again."""
        await super().reset()
        async with self._wallet_lock:
            self._entry = None
            self._window_open_at = None
            self._degraded = None
