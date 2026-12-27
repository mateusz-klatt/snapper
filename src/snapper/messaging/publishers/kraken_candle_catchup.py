"""Bounded native history reconciliation independent of live market events."""

import asyncio
import contextlib
import math
import time
from collections import deque
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import lru_cache
from time import monotonic
from typing import Protocol

from loguru import logger

from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.publishers.native_candle_finalizer import is_complete_historical_minute
from snapper.messaging.publishers.native_candle_finalizer import window_seconds


class ClosedMinuteCandle(Protocol):
    """Structural contract for one validated closed 1m venue candle."""

    @property
    def open(self) -> float:
        """Return opening price.

        Returns:
            Minute opening price.
        """
        ...

    @property
    def high(self) -> float:
        """Return high price.

        Returns:
            Minute high price.
        """
        ...

    @property
    def low(self) -> float:
        """Return low price.

        Returns:
            Minute low price.
        """
        ...

    @property
    def close(self) -> float:
        """Return closing price.

        Returns:
            Minute closing price.
        """
        ...

    @property
    def volume(self) -> float:
        """Return traded volume.

        Returns:
            Minute traded volume.
        """
        ...

    @property
    def vwap(self) -> float | None:
        """Return optional volume-weighted average price.

        Returns:
            Volume-weighted average price, or ``None`` when unavailable.
        """
        ...

    @property
    def trades(self) -> int | None:
        """Return optional trade count.

        Returns:
            Executed trade count, or ``None`` when unavailable.
        """
        ...

    @property
    def interval_begin(self) -> datetime:
        """Return UTC minute opening timestamp.

        Returns:
            Timezone-aware UTC minute start timestamp.
        """
        ...


class ClosedCandleHistoryClient(Protocol):
    """Structural contract for bounded closed-1m venue REST catchup."""

    async def get_closed_1m_candles(
        self, symbol: str, start: datetime, end: datetime
    ) -> Sequence[ClosedMinuteCandle]:
        """Fetch closed native 1m candles inside ``[start, end)``.

        Args:
            symbol: Native instrument symbol.
            start: Inclusive UTC range start.
            end: Exclusive UTC range end.

        Returns:
            Ordered sequence of validated closed 1m candles.
        """
        ...


class CatchupDeferredError(RuntimeError):
    """Distinguish cooperative live-writer admission deferral from a successful replay."""


def _now() -> datetime:
    """Return the actual UTC acquisition/write clock.

    Returns:
        Current timezone-aware UTC instant.
    """
    return datetime.now(UTC)


@dataclass(frozen=True)
class CatchupPolicy:
    """Finite history, symbol, wall-time and scheduling budgets for one worker.

    The priority symbols are the pairs that value wallets and convert currencies.
    A minute of P&L stays incomplete while one of them has no recent candle.
    They are a minimum: the publisher adds the pairs that value what is held.

    ``priority_history_minutes`` is the longest window of one native response.
    Priority symbols use it in every pass, and a sweep uses it for every symbol.
    ``history_minutes`` limits the other symbols of a regular pass.
    """

    history_minutes: int = 120
    priority_history_minutes: int = 719
    symbols_per_pass: int = 3
    attempt_seconds: float = 5.0
    pass_seconds: float = 20.0
    interval_seconds: float = 60.0
    minimum_spacing_seconds: float = 5.0
    priority_symbols: tuple[str, ...] = (
        "XRP-EUR",
        "EUR-USD",
        "BTC-EUR",
        "BTC-USD",
        "ETH-USD",
        "ETH-EUR",
        "USDC-EUR",
        "USDC-USD",
        "USDT-EUR",
        "USDT-USD",
        "XRP-USD",
        "SOL-USD",
    )
    sweep_spacing_seconds: float = 3.0
    allow_unknown_statistics: bool = False
    notify_unchanged: bool = False

    def __post_init__(self) -> None:
        """Reject policies that would remove a resource or pacing bound."""
        values = (
            self.history_minutes,
            self.priority_history_minutes,
            self.symbols_per_pass,
            self.attempt_seconds,
            self.pass_seconds,
            self.interval_seconds,
            self.minimum_spacing_seconds,
            self.sweep_spacing_seconds,
        )
        if any(not math.isfinite(value) or value <= 0 for value in values):
            raise ValueError("Kraken catchup budgets must be positive and finite")
        if (
            not self.history_minutes <= self.priority_history_minutes <= 719
            or self.minimum_spacing_seconds > self.interval_seconds
        ):
            raise ValueError("Kraken catchup exceeds its history or scheduling bound")
        if self.priority_symbols and self.symbols_per_pass < 2:
            raise ValueError("Kraken priority catchup must retain a fair symbol slot")
        if any(not symbol.strip() for symbol in self.priority_symbols):
            raise ValueError("Kraken catchup priority symbols must be canonical names")


@dataclass(frozen=True)
class CatchupCallbacks:
    """Publisher callbacks for identity, persistence and repairs after acknowledged changes."""

    symbols: Callable[[], list[str]]
    resolve: Callable[[str], Awaitable[str | None]]
    committed: Callable[[str, datetime, datetime, frozenset[datetime]], Awaitable[None]]
    active: Callable[[], bool]
    tracker: SequenceTracker
    clock: Callable[[], datetime] = _now
    insert_missing: Callable[[list[CandleUpsertRow]], Awaitable[list[CandleUpsertRow]]] | None = (
        None
    )
    correct_zero: Callable[[list[CandleUpsertRow]], Awaitable[list[CandleUpsertRow]]] | None = None
    strategy_priority: Callable[[list[str], tuple[str, ...]], list[str]] | None = None
    valuation_priority: Callable[[], tuple[str, ...]] = tuple
    refresh_strategy: Callable[[], asyncio.Task[None] | None] | None = None
    pending_identity: Callable[[CandleUpsertRow], bool] = lambda _row: False
    interrupted_hour: Callable[[str, datetime, set[datetime]], datetime | None] = (
        lambda _symbol, _now, _changes: None
    )


@dataclass(frozen=True)
class CatchupRepairWindow:
    """One closed higher-timeframe window proved by its entire minute grid."""

    timeframe: str
    begin: datetime
    minutes: frozenset[datetime]


def _floor(value: datetime, seconds: int) -> datetime:
    """Floor an instant to its canonical UTC business boundary.

    Args:
        value: Timezone-aware business instant.
        seconds: Positive interval width.

    Returns:
        UTC interval start.
    """
    return datetime.fromtimestamp(int(value.timestamp()) // seconds * seconds, UTC)


def _failure_label(error: Exception) -> str:
    """Name a failed attempt, adding the reason only for a validation refusal.

    Validation refusals carry fixed wording about the product or its response.
    Other failures are named by class alone, because transport errors can quote
    arbitrary remote content.

    Args:
        error: The failure that left a symbol or pass unresolved.

    Returns:
        The exception class, followed by its message for a ValueError.
    """
    name = type(error).__name__
    return f"{name}: {error}" if isinstance(error, ValueError) else name


def repair_read_start(start: datetime, timeframes: list[str]) -> datetime:
    """Include full enclosing windows when reconciling committed minute inputs.

    Args:
        start: First minute considered by the catchup pass.
        timeframes: Supported higher timeframes selected by the publisher.

    Returns:
        Earliest required higher-timeframe boundary, or the unchanged start.
    """
    return min((_floor(start, window_seconds(tf)) for tf in timeframes), default=start)


@lru_cache(maxsize=4096)
def _catchup_window_minutes(begin: datetime, width: int) -> frozenset[datetime]:
    """Return the full minute grid of one higher-timeframe window, shared across symbols.

    Args:
        begin: UTC start of the window.
        width: Window width in seconds.

    Returns:
        Frozen set of every minute boundary within the window.
    """
    return frozenset(begin + timedelta(minutes=i) for i in range(width // 60))


def complete_repair_windows(
    rows: list[CandleRow],
    start: datetime,
    end: datetime,
    timeframes: list[str],
    *,
    allow_unknown_statistics: bool = False,
) -> list[CatchupRepairWindow]:
    """Prove contiguous full minute grids without filling any absent minute.

    Args:
        rows: Persisted minute versions from one committed read cut.
        start: First minute reconciled by the native history pass.
        end: Exclusive closed-minute horizon of that pass.
        timeframes: Supported higher timeframes to reconcile.
        allow_unknown_statistics: Permit ``vwap=None`` and ``trades=None`` on
            venues whose native history omits those fields.

    Returns:
        Closed windows whose every canonical minute is present exactly once.
    """
    valid: set[datetime] = set()
    invalid: set[datetime] = set()
    for row in rows:
        stamp = row["open_at"]
        if stamp in valid or not is_complete_historical_minute(
            row, end, allow_unknown_statistics=allow_unknown_statistics
        ):
            invalid.add(stamp)
        valid.add(stamp)
    valid.difference_update(invalid)
    result: list[CatchupRepairWindow] = []
    for timeframe in timeframes:
        width = window_seconds(timeframe)
        begin = _floor(start, width)
        while begin + timedelta(seconds=width) <= end:
            minutes = _catchup_window_minutes(begin, width)
            if minutes.issubset(valid):
                result.append(CatchupRepairWindow(timeframe, begin, minutes))
            begin += timedelta(seconds=width)
    return result


def _chunks(
    rows: list[CandleUpsertRow],
    inserts: set[datetime],
    corrections: set[datetime],
) -> Iterator[tuple[list[CandleUpsertRow], list[CandleUpsertRow]]]:
    """Correct the known false zeros of a chunk before its missing minutes are inserted.

    The independent repair worker can announce a complete grid between commits
    or after a deferral. An open gap keeps it from announcing a false zero.
    """
    for offset in range(0, len(rows), 100):
        chunk = rows[offset : offset + 100]
        missing = [row for row in chunk if row["open_at"] in inserts]
        zeros = [row for row in chunk if row["open_at"] in corrections]
        if missing and zeros:
            yield [], zeros
            zeros = []
        yield missing, zeros


class KrakenCandleCatchup:
    """Reconcile finite native history fairly while live ingestion keeps running."""

    def __init__(
        self,
        repository: Repository,
        client: ClosedCandleHistoryClient,
        callbacks: CatchupCallbacks,
        policy: CatchupPolicy = CatchupPolicy(),
    ) -> None:
        """Bind the publisher's routed REST transport, candle repository, callbacks and policy.

        Args:
            repository: Canonical candle store that inserts absent minutes and
                corrects disproved synthesized zeros.
            client: Existing publisher client owning routed public REST transport.
            callbacks: Publisher identity, provenance and repair boundaries.
            policy: Finite per-pass, provenance and scheduling budgets.
        """
        self._repository = repository
        self._client = client
        self._callbacks = callbacks
        self._policy = policy
        self._allow_unknown_statistics = policy.allow_unknown_statistics
        self._notify_unchanged = policy.notify_unchanged
        self._priority_cursor = 0
        self._fair_cursor = 0
        self._priority_size = 0
        self._fair_size = 0
        self._initial = True
        self._requested = asyncio.Event()
        self._sweep_requested = True
        self._strategy_replay_minute: datetime | None = None
        self._strategy_refresh: asyncio.Task[None] | None = None
        self._phase: tuple[str, float] = ("idle", time.monotonic())
        self._unresolved_strategy: dict[str, None] = {}

    @staticmethod
    def _rotate(symbols: list[str], cursor: int, count: int) -> list[str]:
        """Select a bounded pool slice without advancing unattempted symbols."""
        return [symbols[(cursor + i) % len(symbols)] for i in range(count)]

    def _record_strategy_outcome(self, symbol: str, *, track: bool, retryable: bool) -> None:
        """Keep failed strategy symbols ahead of routine rotation until one succeeds.

        Args:
            symbol: Canonical native symbol whose attempt just finished.
            track: Whether the attempt served an active strategy symbol.
            retryable: Whether the failure is transient and eligible for retry.
        """
        self._unresolved_strategy.pop(symbol, None)
        if track and retryable:
            self._unresolved_strategy[symbol] = None

    def _select_priority_work(
        self, priority: list[str], strategy: list[str], count: int
    ) -> list[tuple[str, bool, int | None]]:
        """Place unresolved strategy symbols ahead of routine priority rotation.

        Args:
            priority: Permitted priority symbols in priority-pool order.
            strategy: Active strategy symbols within the permitted roster.
            count: Number of priority slots allocated to this pass.

        Returns:
            Selected ``(symbol, True, next_cursor)`` tuples for this pass, where
            ``next_cursor`` is ``None`` for urgent retries so the routine cursor
            stays unchanged.
        """
        active_strategy = set(strategy)
        for symbol in list(self._unresolved_strategy):
            if symbol not in active_strategy:
                del self._unresolved_strategy[symbol]
        urgent = list(self._unresolved_strategy)[:count]
        urgent_set = set(urgent)
        size = len(priority)
        rotated = [
            (candidate, (idx + 1) % size)
            for offset in range(size)
            if (candidate := priority[idx := (self._priority_cursor + offset) % size])
            not in urgent_set
        ][: count - len(urgent)]
        return [(s, True, None) for s in urgent] + [
            (s, True, next_cursor) for s, next_cursor in rotated
        ]

    def _select_symbols(
        self, symbols: list[str], strategy: list[str]
    ) -> list[tuple[str, bool, int | None]]:
        """Reserve fair work without increasing the fixed request budget."""
        allowed = set(symbols)
        priority = list(
            dict.fromkeys(s for s in (*strategy, *self._valuation_priority()) if s in allowed)
        )
        fair = sorted(allowed.difference(priority))
        self._priority_size, self._fair_size = len(priority), len(fair)
        count = min(self._policy.symbols_per_pass, len(allowed))
        if self._initial or not priority or not fair:
            priority_count = min(len(priority), count)
        else:
            priority_count = min(len(priority), count - 1)
        fair_count = min(len(fair), count - priority_count)
        priority_count = min(len(priority), count - fair_count)
        priority_work = self._select_priority_work(priority, strategy, priority_count)
        fair_work = [(s, False, None) for s in self._rotate(fair, self._fair_cursor, fair_count)]
        if self._initial:
            return priority_work + fair_work
        return fair_work[:1] + priority_work + fair_work[1:]

    def _valuation_priority(self) -> tuple[str, ...]:
        """Name the fixed pairs, then the ones that value what is held now."""
        return (*self._policy.priority_symbols, *self._callbacks.valuation_priority())

    def _strategy_priority(self, symbols: list[str]) -> list[str]:
        """Get the publisher's cached strategy subset for the permitted roster."""
        callback = self._callbacks.strategy_priority
        return [] if callback is None else callback(symbols, self._valuation_priority())

    def _record_attempt(self, priority: bool, *, next_cursor: int | None = None) -> None:
        """Advance only the selected pool after a symbol actually starts work.

        Args:
            priority: Whether the attempt uses a priority-pool slot.
            next_cursor: Next priority-pool cursor index for routine priority work,
                or ``None`` when an urgent strategy retry leaves the cursor alone.
        """
        self._initial = False
        if priority:
            if next_cursor is not None:
                self._priority_cursor = next_cursor
        else:
            self._fair_cursor = (self._fair_cursor + 1) % self._fair_size

    def request(self) -> None:
        """Coalesce reconnects into a strategy replay and a full roster sweep."""
        refresh = self._callbacks.refresh_strategy
        if self._strategy_replay_minute is None and refresh is not None:
            self._strategy_refresh = refresh()
        self._sweep_requested = True
        self._strategy_replay_minute = _floor(self._callbacks.clock(), 60)
        self._requested.set()

    async def run(self) -> None:
        """Supervise bounded passes without blocking live consumer startup.

        Raises:
            asyncio.CancelledError: Propagated so publisher shutdown joins this worker.
        """
        await asyncio.sleep(0)
        while self._callbacks.active():
            self._requested.clear()
            sweep = self._sweep_requested
            self._sweep_requested = False
            try:
                await (self.run_sweep() if sweep else self.run_pass())
            except Exception as error:
                logger.warning("Kraken candle catchup pass unresolved: {}", _failure_label(error))
            await asyncio.sleep(self._policy.minimum_spacing_seconds)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._requested.wait(),
                    self._policy.interval_seconds - self._policy.minimum_spacing_seconds,
                )

    async def run_sweep(self) -> None:
        """Run a regular pass first and between paced steps of a full roster sweep.

        Advance the roster while the interrupted minute is open. Once it closes,
        replay the current strategy symbols and give retryable failures one more
        paced attempt. Advance the roster once between replays, even when the
        next replay carries over to another sweep. A break in a later minute
        during the final wait leaves the replay to the follow-up sweep.

        A symbol whose attempt fails for a passing reason gets one more visit
        after the roster, because no regular pass reaches a large roster before
        the lost minutes are too old to request.
        """
        next_pass = await self._sweep_pass()
        symbols = sorted(set(self._callbacks.symbols()))
        if not symbols:
            self._strategy_replay_minute = None
            return
        remaining = dict.fromkeys(symbols, True)
        replay: deque[tuple[str, bool]] = deque()
        roster_step_due = True
        while (
            remaining
            or replay
            or (not roster_step_due and self._strategy_replay_minute is not None)
        ) and self._callbacks.active():
            minute = self._strategy_replay_minute
            if monotonic() >= next_pass:
                next_pass = await self._sweep_pass()
                if not self._callbacks.active() or (
                    not (remaining or replay) and self._strategy_replay_minute != minute
                ):
                    return
            strategy = self._strategy_priority(symbols)
            replay_due = self._strategy_replay_due()
            if replay_due and strategy and not (replay or roster_step_due):
                self._strategy_replay_minute = None
                replay.extend((symbol, True) for symbol in dict.fromkeys(strategy))
            if replay:
                roster_step_due = True
                symbol, can_retry = replay.popleft()
                remaining.pop(symbol, None)
                retryable = await self._sweep_symbol(symbol, priority=True)
                if retryable and can_retry:
                    replay.append((symbol, False))
            elif remaining:
                await self._sweep_roster_step(remaining, strategy)
                roster_step_due = False
            elif replay_due:
                self._strategy_replay_minute = None
                return
            else:
                await asyncio.sleep(self._policy.sweep_spacing_seconds)
                roster_step_due = self._strategy_replay_minute != minute

    async def _sweep_roster_step(self, remaining: dict[str, bool], strategy: list[str]) -> None:
        """Visit the next roster symbol and queue its only retry behind the others.

        Strategy symbols come first among the first visits. Retries wait until
        every symbol had its first visit.

        Args:
            remaining: Symbols still to visit in this sweep, each with whether
                a passing failure earns it one more visit. Updated in place.
            strategy: Active strategy symbols within the permitted roster.
        """
        symbol = next((s for s in strategy if remaining.get(s)), next(iter(remaining)))
        can_retry = remaining.pop(symbol)
        if await self._sweep_symbol(symbol, priority=symbol in strategy) and can_retry:
            remaining[symbol] = False

    def _strategy_replay_due(self) -> bool:
        """Check that the interrupted minute is closed and the refresh has finished."""
        minute = self._strategy_replay_minute
        refresh = self._strategy_refresh
        return (
            minute is not None
            and _floor(self._callbacks.clock(), 60) > minute
            and (refresh is None or refresh.done())
        )

    async def _sweep_symbol(self, symbol: str, *, priority: bool) -> bool:
        """Run and pace a single sweep attempt regardless of its outcome.

        Every symbol is asked for the longest window of one native response. A
        sweep of a large roster takes hours, so a shorter window that ends at
        the visit would no longer hold the minutes lost before the sweep.

        Args:
            symbol: Next permitted symbol to reconcile.
            priority: Whether the symbol is being served as strategy work.

        Returns:
            Whether the failed attempt is eligible for a retry.
        """
        end = _floor(self._callbacks.clock(), 60)
        start = self._history_start(end, priority=True)
        retryable = False
        try:
            async with asyncio.timeout(self._policy.attempt_seconds):
                await self._reconcile_symbol(symbol, start, end)
        except CatchupDeferredError as error:
            retryable = True
            logger.info("Kraken candle catchup sweep deferred: symbol={} reason={}", symbol, error)
        except Exception as error:
            retryable = not isinstance(error, ValueError)
            phase, phase_s = self._phase
            logger.warning(
                "Kraken candle catchup sweep unresolved: symbol={} error={} phase={} phase_s={:.3f}",
                symbol,
                _failure_label(error),
                phase,
                time.monotonic() - phase_s,
            )
        self._record_strategy_outcome(symbol, track=priority, retryable=retryable)
        await asyncio.sleep(self._policy.sweep_spacing_seconds)
        return retryable

    async def _sweep_pass(self) -> float:
        """Run one regular pass inside a sweep and return the time the next one is due.

        A failed pass is logged and the sweep continues; the pause afterwards
        keeps the sweep's pacing for live writes.

        Returns:
            Monotonic time at which the sweep should run its next regular pass.
        """
        try:
            await self.run_pass()
        except Exception as error:
            logger.warning("Kraken candle catchup pass unresolved: {}", _failure_label(error))
        next_pass = monotonic() + self._policy.interval_seconds
        await asyncio.sleep(self._policy.sweep_spacing_seconds)
        return next_pass

    def _history_start(self, end: datetime, *, priority: bool) -> datetime:
        """Reach back further for priority symbols, still within one native response.

        Args:
            end: Exclusive UTC end of the requested closed-minute window.
            priority: Whether the symbol is in the catchup priority pool.

        Returns:
            Inclusive start of the requested history window.
        """
        if priority:
            return end - timedelta(minutes=self._policy.priority_history_minutes)
        return end - timedelta(minutes=self._policy.history_minutes)

    async def run_pass(self) -> None:
        """Visit a fair slice before paced strategy retries within the same deadline."""
        symbols = sorted(set(self._callbacks.symbols()))
        if not symbols:
            return
        strategy = self._strategy_priority(symbols)
        strategy_set = set(strategy)
        selected = self._select_symbols(symbols, strategy)
        end = _floor(self._callbacks.clock(), 60)
        retries: list[str] = []
        active_strategy_symbol: str | None = None
        try:
            async with asyncio.timeout(self._policy.pass_seconds):
                for symbol, priority, next_cursor in selected:
                    if not self._callbacks.active():
                        return
                    self._record_attempt(priority, next_cursor=next_cursor)
                    start = self._history_start(end, priority=priority)
                    is_strategy = symbol in strategy_set
                    active_strategy_symbol = symbol if is_strategy else None
                    retry_due = await self._pass_symbol(symbol, start, end, is_strategy=is_strategy)
                    active_strategy_symbol = None
                    if retry_due and is_strategy:
                        retries.append(symbol)
                for symbol in retries:
                    await asyncio.sleep(self._policy.sweep_spacing_seconds)
                    if not self._callbacks.active():
                        return
                    active_strategy_symbol = symbol
                    await self._pass_symbol(
                        symbol, self._history_start(end, priority=True), end, is_strategy=True
                    )
                    active_strategy_symbol = None
        except TimeoutError:
            if active_strategy_symbol is not None:
                self._record_strategy_outcome(active_strategy_symbol, track=True, retryable=True)
            raise

    async def _pass_symbol(
        self, symbol: str, start: datetime, end: datetime, *, is_strategy: bool = False
    ) -> bool:
        """Attempt one regular-pass request and report a timeout or deferral.

        Args:
            symbol: Canonical symbol selected by the pass.
            start: Inclusive history start.
            end: Exclusive closed-minute horizon.
            is_strategy: Whether the symbol is currently served as strategy work.

        Returns:
            Whether the failure qualifies for a strategy retry.
        """
        try:
            async with asyncio.timeout(self._policy.attempt_seconds):
                await self._reconcile_symbol(symbol, start, end)
        except CatchupDeferredError as error:
            self._record_strategy_outcome(symbol, track=is_strategy, retryable=True)
            logger.info("Kraken candle catchup deferred: symbol={} reason={}", symbol, error)
            return True
        except Exception as error:
            self._record_strategy_outcome(
                symbol, track=is_strategy, retryable=not isinstance(error, ValueError)
            )
            phase, phase_s = self._phase
            logger.warning(
                "Kraken candle catchup symbol unresolved: symbol={} error={} phase={} phase_s={:.3f}",
                symbol,
                _failure_label(error),
                phase,
                time.monotonic() - phase_s,
            )
            return isinstance(error, TimeoutError)
        self._record_strategy_outcome(symbol, track=is_strategy, retryable=False)
        return False

    def _enter_phase(self, phase: str) -> None:
        """Note the step a symbol's reconciliation is in, so a timeout can name it.

        A timeout covers fetching history through the egress pool and
        writing under the candle fence alike; the phase tells them apart:
        ``resolve``, ``fetch`` (REST history), ``read`` (missing and
        false-zero lookups) or ``commit`` (writes under the fence).

        Args:
            phase: Name of the step being entered.
        """
        self._phase = (phase, time.monotonic())

    async def _reconcile_symbol(self, symbol: str, start: datetime, end: datetime) -> None:
        """Reconcile native minutes and schedule repairs only when a change commits.

        Validate the entire response and check both operations once before
        taking the identity gate. A single instrument and timeframe make the
        opening minute sufficient to identify candidates within this response.
        The repository still rechecks the candidates under its writer fence.

        When the interrupted hour needs a write, leave other minutes for
        later passes so the repair worker can take the same gate to persist
        the aggregate before publishing it.
        A pending identity alone must never keep the rest of history waiting.

        Args:
            symbol: Canonical native symbol selected by persistence policy.
            start: Inclusive UTC start of the requested history window.
            end: Exclusive UTC end of the requested closed-minute window.

        Raises:
            ValueError: When the persisted instrument has no canonical identity.
            Exception: Propagates acquisition, commit or repair-read failures.
        """
        self._enter_phase("resolve")
        instrument = await self._callbacks.resolve(symbol)
        if instrument is None:
            raise ValueError("Kraken catchup instrument identity is unresolved")
        self._enter_phase("fetch")
        candles = await self._client.get_closed_1m_candles(symbol, start, end)
        if symbol not in self._callbacks.symbols():
            raise ValueError("Kraken catchup symbol left the permitted persistence roster")
        author = self._callbacks.clock()
        rows = [self._row(candle, instrument, author) for candle in candles]
        self._enter_phase("read")
        missing = await self._filter_missing(rows)
        zeros = await self._correct_false_zeros(rows, dry_run=True)
        inserts = {row["open_at"] for row in missing}
        corrections = {row["open_at"] for row in zeros}
        changes = inserts | corrections
        inserts.update(row["open_at"] for row in rows if self._callbacks.pending_identity(row))
        candidates = inserts | corrections
        if not candidates:
            if self._notify_unchanged:
                await self._callbacks.committed(symbol, start, end, frozenset())
            return
        hour = self._callbacks.interrupted_hour(symbol, self._callbacks.clock(), changes)
        if hour is not None:
            start, end = hour, min(hour + timedelta(hours=1), end)
            candidates = {minute for minute in candidates if start <= minute < end}
        work = sorted(
            (row for row in rows if row["open_at"] in candidates),
            key=lambda row: row["open_at"],
            reverse=True,
        )
        chunks = _chunks(work, inserts, corrections)
        self._enter_phase("commit")
        await self._commit_chunks(symbol, start, end, chunks)

    async def _filter_missing(self, rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Delegate absent-minute preflight with the configured statistics policy."""
        if self._allow_unknown_statistics:
            return await self._repository.filter_missing_candles(
                rows, allow_unknown_statistics=True
            )
        return await self._repository.filter_missing_candles(rows)

    async def _insert_missing_default(self, rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Insert missing 1m rows with the configured statistics policy."""
        if self._allow_unknown_statistics:
            return await self._repository.insert_missing_candles(
                rows, allow_unknown_statistics=True
            )
        return await self._repository.insert_missing_candles(rows)

    async def _correct_false_zeros(
        self, rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        """Run false-zero preflight or correction under the configured statistics policy."""
        if self._allow_unknown_statistics:
            return await self._repository.correct_false_zero_candles_from_ohlcv(
                rows, dry_run=dry_run
            )
        return await self._repository.correct_false_zero_candles(rows, dry_run=dry_run)

    async def _commit_chunks(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
        chunks: Iterator[tuple[list[CandleUpsertRow], list[CandleUpsertRow]]],
    ) -> None:
        """Notify repairs of acknowledged changes even if a later commit fails or defers."""
        changed: set[datetime] = set()
        insert = self._callbacks.insert_missing or self._insert_missing_default
        correct = self._callbacks.correct_zero or self._correct_false_zeros
        try:
            for missing, zeros in chunks:
                if missing:
                    changed.update(row["open_at"] for row in await insert(missing))
                if zeros:
                    changed.update(row["open_at"] for row in await correct(zeros))
                await asyncio.sleep(0)
            if not changed and self._notify_unchanged:
                await self._callbacks.committed(symbol, start, end, frozenset())
        finally:
            if changed:
                await self._callbacks.committed(symbol, start, end, frozenset(changed))

    def _row(
        self, candle: ClosedMinuteCandle, instrument: str, author: datetime
    ) -> CandleUpsertRow:
        """Preserve venue fields with actual knowledge time and producer provenance.

        Args:
            candle: Full native closed-minute observation.
            instrument: Resolved canonical instrument identity.
            author: Actual time the native response was learned.

        Returns:
            A native complete row for insertion or a false-zero correction.
        """
        return {
            "instrument_public_id": instrument,
            "timeframe": "1m",
            "open_at": candle.interval_begin,
            "timestamp": author,
            "session_id": self._callbacks.tracker.session_id,
            "sequence_id": self._callbacks.tracker.next_sequence("candles.catchup"),
            "open": candle.open,
            "high": candle.high,
            "low": candle.low,
            "close": candle.close,
            "volume": candle.volume,
            "vwap": candle.vwap,
            "trades": candle.trades,
            "source": "native",
            "complete": True,
        }
