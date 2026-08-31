"""Synthesize higher-timeframe OHLCV candles from a live 1m candle stream.

Phase 1 of the candle synthesis layer (see
``proprietary/plans/plan_2026_06_14_candle_synthesis_layer.md``): instead of
subscribing to each timeframe from the venue, the publisher subscribes to 1m
only and this aggregator rolls finalized 1m candles up into every configured
higher timeframe, emitting a closed higher-TF bar at its canonical UTC
boundary. It is the 1m-to-higher analogue of
:class:`snapper.infrastructure.exchanges._trade_candle_builder.TradeCandleBuilder`
(which is the trades-to-1m analogue) and reuses the same proven shape: a
per-symbol finalization watermark, exactly-once folding, and a late-event
counter.

Boundaries are UTC for every timeframe: fixed intervals floor to
``(unix // interval_s) * interval_s`` and 1d aligns to 00:00 UTC for the UNIX
epoch. This matches both Kraken native OHLC (1d closes 00:00 UTC) and the
Polygon grouped-daily historical corpus (UTC calendar day), so live-synthesized
bars align with the data a strategy was validated and warmed up on.

This aggregator only synthesizes and emits closed bars; it never touches the
DB. Phase 1 shipped emit-only (the caller published to ZMQ and persisted
nothing). As of Phase 3
(``proprietary/plans/plan_2026_06_16_candle_phase3_persistence.md``) the caller
(:meth:`MarketDataPublisherService._publish_synthesized_candle`) additionally
persists each emitted bar as ``source='synthesized'`` carrying its ``complete``
flag, under the same persist policy as the native 1m path; the
``candle_query`` single-source read cutover remains a later slice.
"""

import heapq
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta

from loguru import logger

from snapper.infrastructure.exchanges.contracts import CandleUpdate

_TF_SECONDS: dict[str, int] = {
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}

SUPPORTED_SYNTHESIS_TIMEFRAMES: frozenset[str] = frozenset(_TF_SECONDS)

_WARNED_LATE_CAP: int = 4096

_FORWARD_FILL_MAX_WINDOWS: int = 2000

_EXACT_SEAL_MAX_BUCKETS_PER_FLUSH: int = 2000


@dataclass
class _ExactSourceEvidence:
    """Source-set evidence retained only for an opt-in exact bucket."""

    canonical_slots: set[int]
    wrong_timestamp_count: int
    duplicate_count: int
    incomplete_count: int
    late_or_repeated_count: int
    tainted_source_count: int
    feed_break_tainted: bool = False


@dataclass
class _HtfBucket:
    """Running OHLCV state for one ``(symbol, timeframe, window)`` bucket.

    ``interval_begin`` is the canonical UTC window start; ``open_ts`` /
    ``close_ts`` track the earliest / latest folded 1m by event time so that
    out-of-order same-window 1m candles still yield the correct open and close.
    """

    symbol: str
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    trades: int
    vwap_sum: float
    interval_begin: datetime
    open_ts: datetime
    close_ts: datetime
    complete: bool
    seeded: bool
    expected_minute_count: int
    counted_minutes: set[datetime]
    exact_evidence: _ExactSourceEvidence | None


@dataclass(frozen=True)
class LateCandleDrop:
    """Pure signal that a finalized 1m frame was dropped from live folding.

    Attributes:
        symbol: Native symbol of the dropped 1m frame.
        minute: UTC minute start of the dropped 1m frame.
    """

    symbol: str
    minute: datetime


@dataclass(frozen=True)
class SeededIncompleteWindow:
    """Pure signal that a suppressed seeded window needs settled-plane repair.

    Attributes:
        symbol: Native symbol of the suppressed higher-timeframe window.
        timeframe: Higher timeframe label.
        window_begin: Canonical UTC window start.
        expected_minute_count: Distinct complete 1m minutes folded into the
            suppressed bucket.
        counted_minutes: Distinct complete 1m minute starts folded into the
            suppressed bucket.
    """

    symbol: str
    timeframe: str
    window_begin: datetime
    expected_minute_count: int
    counted_minutes: frozenset[datetime]


class CandleAggregator:
    """Roll finalized 1m candles up into configured higher timeframes.

    The aggregator is single-thread by design — the publisher drives it
    synchronously from the 1m candle loop, mirroring
    :class:`TradeCandleBuilder`. No locks.

    A 1m minute is folded into the higher-timeframe buckets exactly ONCE, with
    its FINAL value. The venue emits many in-progress frames for an open minute
    (snapshots / updates); per symbol the aggregator keeps the latest frame of
    every not-yet-finalized minute and finalizes a minute only once a STRICTLY
    LATER minute is observed (the minute can no longer change). This also
    correctly folds an out-of-order minute that arrives after a later one, as
    long as it has not already been folded. A frame whose minute is at or below
    the highest already-finalized minute for its symbol is a late full-snapshot;
    because :class:`CandleUpdate` carries a full OHLCV value (not a delta),
    re-folding it would double-count, so it is dropped and counted.

    Everything is keyed per symbol: the single 1m stream carries many symbols,
    so the finalization watermark and emission are per symbol — one symbol
    crossing midnight must never emit another symbol's daily bar.

    Only COMPLETE windows are emitted. A higher-TF bucket is published only if
    its opening minute was folded AND the window is trustworthy — either it was
    seeded from the durable plane on restart, or it OPENED at or after the live
    epoch (the aggregator's start), so every one of its minutes was observed
    live. A window that opened before the live epoch and was not seeded (a
    mid-stream join: unseeded/wildcard restart, a symbol appearing partway
    through) can never become complete — a late opening-minute frame cannot fake
    it — so it is suppressed rather than published as a truncated bar; it
    self-heals on the next window, which opens after the epoch.

    Reorder contract: the aggregator tolerates SHALLOW reordering of minutes
    above the per-symbol folded watermark (an out-of-order minute still folds as
    long as the watermark has not already advanced past it). A minute that
    arrives AFTER the watermark moved beyond it cannot be reconstructed (its
    bucket may already be closed); it is dropped and counted in
    :attr:`late_rolls_after_close`. The Kraken spot 1m feed delivers candles in
    event-time order, so this bounds to pathological reordering; a non-zero
    counter is the signal to widen handling.
    """

    def __init__(
        self,
        timeframes: list[str],
        *,
        live_epoch: datetime | None = None,
        grace_seconds: float = 0.0,
        forward_fill: bool = False,
        flush_grace_seconds: float = 0.0,
    ) -> None:
        """Create an aggregator for the given higher timeframes.

        Args:
            timeframes: Timeframe labels to synthesize. Entries not in
                :data:`_TF_SECONDS` (including ``"1m"``) are ignored — the 1m
                stream is the input, not an output of this layer.
            live_epoch: The time live folding began (the publisher start). A
                window is treated as fully observed live only if it OPENED at or
                after this epoch; an earlier window (the one in progress at
                start) is completable only via :meth:`seed_1m`. Defaults to
                ``None`` (epoch 0 — every window is live-completable), which the
                publisher overrides with its start time.
            grace_seconds: Event-time slack subtracted from the per-symbol
                watermark before a bucket is considered closed. Defaults to
                ``0.0`` (a single symbol's finalized 1m stream is monotonic);
                kept as a knob to absorb pathological skew.
            forward_fill: Whether the time-driven :meth:`flush` synthesizes a
                flat carried-close bar for empty windows (Phase 1b). Defaults to
                ``False`` (flush is fully inert and Phase-1 behaviour is
                unchanged). Enable ONLY for instruments whose warmup corpus is
                contiguous at the configured timeframe (24/7 crypto), never for
                session-based equities — forward-filling a non-contiguous corpus
                manufactures bars the strategy was never validated on.
            flush_grace_seconds: Wall-clock slack the :meth:`flush` subtracts from
                ``now`` before sealing a minute or window, so a just-ended minute is
                not finalized before the venue can deliver its FINAL frame for it
                (which would otherwise be dropped as late and seal a stale bar).
                Defaults to ``0.0`` (unit tests drive ``flush`` with explicit
                boundaries); the publisher wires a small nonzero value in
                production. Active when forward-fill or an exact scope drives
                wall-clock sealing.
        """
        self._tf_seconds: dict[str, int] = {
            tf: _TF_SECONDS[tf] for tf in timeframes if tf in _TF_SECONDS
        }
        self._live_epoch_ts = (
            int(self._floor(live_epoch, 60).timestamp()) if live_epoch is not None else 0
        )
        self._grace_s = grace_seconds
        self._forward_fill = forward_fill
        self._flush_grace_s = flush_grace_seconds
        self._exact_scopes: frozenset[tuple[str, str]] = frozenset()
        self._exact_symbols: frozenset[str] = frozenset()
        self._exact_bucket_heaps: dict[tuple[str, str], list[int]] = {}
        self._tainted_exact_open_minutes: set[tuple[str, int]] = set()
        self._exact_taint_through_minute: dict[str, int] = {}
        self._time_flushed_exact_minutes: set[tuple[str, str, int]] = set()
        self._buckets: dict[tuple[str, str, int], _HtfBucket] = {}
        self._open_minutes: dict[str, dict[int, CandleUpdate]] = {}
        self._folded_minute: dict[str, int] = {}
        self._watermark: dict[str, datetime] = {}
        self._closed_window: dict[tuple[str, str], int] = {}
        self._last_close: dict[tuple[str, str], float] = {}
        self._last_real_window: dict[tuple[str, str], int] = {}
        self._late_rolls_after_close: int = 0
        self._warned_late: set[tuple[str, int]] = set()
        self._late_drops: list[LateCandleDrop] = []
        self._seeded_incomplete_windows: list[SeededIncompleteWindow] = []
        self._warned_fill_overflow: set[tuple[str, str]] = set()

    def configure_exact_scopes(self, exact_scopes: frozenset[tuple[str, str]]) -> None:
        """Enable exact sealing before any source state is ingested.

        Args:
            exact_scopes: Native ``(instrument, timeframe)`` pairs whose bars
                require an exact canonical set of complete 1m sources. The
                publisher resolves them from an exchange-keyed setting, producing
                exact ``(exchange, instrument, timeframe)`` rollout scopes.

        Raises:
            RuntimeError: If source or frontier state already exists.
            ValueError: If a scope names a timeframe this aggregator does not own.
        """
        if self._buckets or self._open_minutes or self._closed_window:
            raise RuntimeError("exact candle scopes must be configured before ingestion")
        unknown = sorted(
            {timeframe for _symbol, timeframe in exact_scopes} - self._tf_seconds.keys()
        )
        if unknown:
            raise ValueError(f"exact candle scopes name unconfigured timeframes: {unknown}")
        self._exact_scopes = exact_scopes
        self._exact_symbols = frozenset(symbol for symbol, _timeframe in exact_scopes)

    @staticmethod
    def _floor(ts: datetime, tf_seconds: int) -> datetime:
        """Floor a timestamp to its canonical UTC window start.

        Args:
            ts: Timestamp to floor (converted to UTC).
            tf_seconds: Window width in seconds; ``86400`` aligns 1d to
                00:00 UTC because the UNIX epoch is itself 00:00 UTC.

        Returns:
            The UTC window-start datetime.
        """
        unix = int(ts.astimezone(UTC).timestamp())
        return datetime.fromtimestamp((unix // tf_seconds) * tf_seconds, UTC)

    @staticmethod
    def _ceil(ts: int, tf_seconds: int) -> int:
        """Return the first canonical UTC window-start at or after a timestamp.

        Used to clamp the forward-fill walk to the first FULLY-LIVE window so a
        live epoch landing mid-window never yields a non-boundary
        ``interval_begin``.

        Args:
            ts: A UNIX timestamp in seconds.
            tf_seconds: Window width in seconds.

        Returns:
            The smallest multiple of ``tf_seconds`` that is at or above ``ts``.
        """
        if ts % tf_seconds == 0:
            return ts
        return ((ts // tf_seconds) + 1) * tf_seconds

    @property
    def forward_fill(self) -> bool:
        """Return whether flat forward-fill is enabled.

        Returns:
            ``True`` when :meth:`flush` synthesizes flat carried-close bars for
            empty legacy windows; ``False`` otherwise.
        """
        return self._forward_fill

    @property
    def time_driven_seal(self) -> bool:
        """Return whether wall clock must drive any seal path.

        Returns:
            ``True`` for forward-fill or at least one exact scope. Exact sealing
            remains time-driven without enabling flat-fill for any legacy scope.
        """
        return self._forward_fill or bool(self._exact_scopes)

    def fold(self, candle_1m: CandleUpdate) -> list[tuple[str, CandleUpdate]]:
        """Ingest a 1m frame and return any higher-TF bars that just closed.

        Records the frame as the latest for its minute, finalizes every open
        minute strictly older than the highest minute seen (those can no longer
        change), and drops a frame whose minute was already finalized.

        Args:
            candle_1m: A 1m :class:`CandleUpdate` frame (possibly an in-progress
                update for a still-open minute).

        Returns:
            Closed higher-TF bars as ``(timeframe_label, candle)`` pairs in
            ascending-timeframe order; empty when nothing closed.
        """
        sym = candle_1m.symbol
        minute_ts = int(candle_1m.interval_begin.timestamp())
        folded = self._folded_minute.get(sym)
        if folded is not None and minute_ts <= folded:
            self._record_late(sym, minute_ts)
            return []
        open_minutes = self._open_minutes.setdefault(sym, {})
        if minute_ts in open_minutes and any(
            (sym, tf, minute_ts) in self._time_flushed_exact_minutes
            for tf in self._tf_seconds
            if self.is_exact_scope(sym, tf)
        ):
            self._mark_exact_repeated_source(sym, minute_ts)
        open_minutes[minute_ts] = candle_1m
        max_seen = max(open_minutes)
        to_finalize = sorted(minute for minute in open_minutes if minute < max_seen)
        if not to_finalize:
            return []
        for minute in to_finalize:
            self._finalize_minute(open_minutes.pop(minute))
        return self._emit_closed(sym)

    def seed_1m(self, tf: str, candle_1m: CandleUpdate) -> None:
        """Fold an already-final historical 1m into one timeframe for restart.

        Used to rebuild a timeframe's open (or just-closed) bucket from
        persisted 1m after a publisher restart. Folds DIRECTLY into the ``tf``
        bucket and bypasses the open-minute machinery and the drop-late guard,
        so seeding a later timeframe for minutes already covered by an earlier
        timeframe's seed (same symbol) is not suppressed by the shared per-symbol
        ``_folded_minute``. Never touches ``_open_minutes`` — the live stream
        owns the current minute. The caller must feed only finalized 1m strictly
        before the current minute. ``_folded_minute``/``_watermark[sym]`` track
        the max seeded minute.

        Args:
            tf: Timeframe label to seed (must be a configured higher TF).
            candle_1m: A historical, already-final 1m candle.
        """
        if tf not in self._tf_seconds:
            return
        self._fold_into_bucket(tf, candle_1m, seeded=True, exact_tainted=False)
        sym = candle_1m.symbol
        minute_ts = int(candle_1m.interval_begin.timestamp())
        prev_minute = self._folded_minute.get(sym)
        if prev_minute is None or minute_ts > prev_minute:
            self._folded_minute[sym] = minute_ts
            self._watermark[sym] = candle_1m.interval_begin

    def flush(self, now: datetime) -> list[tuple[str, CandleUpdate]]:
        """Emit wall-clock-closed bars and forward-fill empty windows.

        The time-driven counterpart to :meth:`fold`, for instruments too thin for
        a later 1m to advance the watermark across a boundary. A no-op unless
        forward-fill or an exact scope is enabled, so the default Phase-1 data
        path is left byte-for-byte unchanged. With forward-fill disabled, only
        exact timeframes consume ended source snapshots and seal; legacy
        timeframes retain their event-driven state unchanged. With forward-fill
        enabled, two steps run:

        1. Finalize every held minute that has GENUINELY ended
           (``minute < floor(now - flush_grace, 60s)``) and run the SAME data-path
           :meth:`_emit_closed`, so a trailing real window — or a seeded/pre-epoch
           window whose triggering minute is finalized here rather than by a live
           fold — closes through the normal machinery and is never stranded. The
           current in-progress minute is never finalized; the ``flush_grace`` slack
           also keeps a JUST-ended minute held until the venue has had time to send
           its final frame (otherwise that frame is dropped as late and the bar is
           sealed stale).
        2. For each active ``(symbol, timeframe)`` walk the LIVE region
           chronologically from the frontier (up to the grace-adjusted ``now``),
           sealing any wall-clock-ended real bucket and forward-filling each empty
           window with a flat carried-close bar. The frontier advanced in step 1
           makes the walk start strictly after any window step 1 emitted, so no
           window is emitted twice.

        Args:
            now: Current wall-clock time (UTC).

        Returns:
            Closed and forward-filled bars as ``(timeframe_label, candle)`` pairs.
        """
        if not self.time_driven_seal:
            return []
        out: list[tuple[str, CandleUpdate]] = []
        effective = now - timedelta(seconds=self._flush_grace_s)
        minute_floor_ts = int(self._floor(effective, 60).timestamp())
        if not self._forward_fill:
            return self._flush_exact_only(effective, minute_floor_ts)
        for sym in self._open_minutes:
            open_minutes = self._open_minutes[sym]
            to_finalize = sorted(minute for minute in open_minutes if minute < minute_floor_ts)
            for minute in to_finalize:
                self._finalize_minute(open_minutes.pop(minute))
            if to_finalize:
                out += self._emit_closed(sym, include_exact=False)
        for sym in self._symbols_with_state():
            for tf, tf_seconds in self._tf_seconds.items():
                if self.is_exact_scope(sym, tf):
                    continue
                out += self._flush_timeframe(sym, tf, tf_seconds, effective)
        out += self._flush_exact_scopes(effective)
        return out

    def _flush_exact_only(
        self, effective: datetime, minute_floor_ts: int
    ) -> list[tuple[str, CandleUpdate]]:
        """Finalize ended source snapshots and seal only exact timeframes."""
        for open_minutes in self._open_minutes.values():
            to_finalize = sorted(minute for minute in open_minutes if minute < minute_floor_ts)
            for minute in to_finalize:
                self._finalize_minute_for_exact_flush(open_minutes[minute])
        return self._flush_exact_scopes(effective)

    def _flush_exact_scopes(self, effective: datetime) -> list[tuple[str, CandleUpdate]]:
        """Seal at most the global exact bucket budget across all configured scopes."""
        remaining = _EXACT_SEAL_MAX_BUCKETS_PER_FLUSH
        out: list[tuple[str, CandleUpdate]] = []
        for scope in sorted(self._exact_scopes):
            if remaining == 0:
                break
            if scope not in self._closed_window and not self._exact_bucket_heaps.get(scope):
                continue
            emitted, processed = self._flush_exact_timeframe(scope, effective, remaining)
            out += emitted
            remaining -= processed
        return out

    def window_start(self, timeframe: str, now: datetime) -> datetime | None:
        """Return the canonical UTC window start for a timeframe at ``now``.

        Used by the publisher to bound the restart-seed read range to the
        current open window of a timeframe.

        Args:
            timeframe: Timeframe label.
            now: Reference time.

        Returns:
            The UTC window-start datetime, or ``None`` if this aggregator does
            not synthesize ``timeframe``.
        """
        tf_seconds = self._tf_seconds.get(timeframe)
        if tf_seconds is None:
            return None
        return self._floor(now, tf_seconds)

    def set_live_epoch(self, epoch: datetime) -> None:
        """Set the live epoch to the moment live consumption actually begins.

        The publisher calls this AFTER the restart seed completes and right
        before it starts consuming the 1m stream, so the epoch reflects when the
        aggregator truly went live — not when it was constructed. Any window that
        opened before this instant is then completable only via a seed, so a
        startup/seed delay cannot let a mid-window-join window publish a
        truncated bar.

        The epoch is FLOORED to the minute: a restart landing partway through a
        minute (e.g. 10:00:30) still treats a higher-TF window OPENING at that
        minute (10:00) as fully observed, because the venue's snapshot-on-subscribe
        delivers the whole current minute — without flooring, that window would be
        dropped as pre-epoch (one valid bar lost). A restart landing in a LATER
        minute of a window still correctly suppresses it (earlier minutes missed).

        Args:
            epoch: The live-consumption start time.
        """
        self._live_epoch_ts = int(self._floor(epoch, 60).timestamp())

    def suspend_across_feed_break(self, resumed_at: datetime) -> None:
        """Re-arm the live epoch after a feed break, failing closed.

        Until this existed, :meth:`set_live_epoch` had exactly ONE caller —
        the publisher at startup, before the flush loop starts. Nothing
        re-armed it on reconnect, so after a gap the epoch still pointed at
        process start and every bucket opened during or after the gap was
        unconditionally trustworthy, while the process-scoped flush loop kept
        carrying the pre-gap close forward for up to
        :data:`_FORWARD_FILL_MAX_WINDOWS` windows. Both effects manufacture
        bars for minutes nobody observed, and mark them complete.

        Advancing the epoch alone does not fix it, which is why this is a
        distinct method rather than a second ``set_live_epoch`` call. Three
        pieces of state outlive a gap and each has to be handled:

        - **Buckets that opened before the resume.** A bucket's ``complete``
          is decided once, when it is created, and never recomputed — so a
          bucket opened before the break keeps a trustworthy verdict it no
          longer deserves. Legacy buckets are purged outright. Exact-scope
          buckets retain their accumulated source evidence, are marked tainted,
          and later receive one canonical N/N seal disposition; the exact flush
          path deliberately does not clamp them behind the new epoch.
        - **The carried close.** The epoch stops windows BEFORE the resume
          from being filled, but a close observed before the gap would still
          be carried into windows AFTER it. Dropping it makes the fill wait
          for a fresh real bar.
        - **The last-real-window marker**, which together with the close is
          what authorizes a fill at all.

        An unfinalized minute at or before the resume epoch remains available to
        legacy timeframes, but is sticky-tainted for every exact timeframe.
        :class:`CandleUpdate` has no provenance proving that a post-resume frame is
        an authoritative full-minute replacement, so an ordinary later frame for
        that minute cannot clear the taint. Self-healing by construction: the first
        window opening after the resume is fully observed and completes normally,
        and the first real bar re-seeds the carry. The cost of a break is bounded
        to the windows it actually spans.

        Args:
            resumed_at: When live consumption resumed. Floored to the minute
                by :meth:`set_live_epoch`.
        """
        self.set_live_epoch(resumed_at)
        epoch = self._live_epoch_ts
        for bucket in self._buckets.values():
            if bucket.exact_evidence is not None:
                bucket.exact_evidence.feed_break_tainted = True
        for key in [
            k for k in self._buckets if k[2] < epoch and not self.is_exact_scope(k[0], k[1])
        ]:
            del self._buckets[key]
        for sym in self._exact_symbols:
            self._exact_taint_through_minute[sym] = max(
                epoch,
                self._exact_taint_through_minute.get(sym, epoch),
            )
            open_minutes = self._open_minutes.get(sym)
            if open_minutes is None:
                continue
            for minute_ts in [minute for minute in open_minutes if minute <= epoch]:
                self._tainted_exact_open_minutes.add((sym, minute_ts))
        self._last_close.clear()
        self._last_real_window.clear()

    def timeframe_seconds(self, timeframe: str) -> int:
        """Return the width in seconds of a configured higher timeframe.

        Args:
            timeframe: A timeframe label this aggregator synthesizes.

        Returns:
            The timeframe width in seconds.
        """
        return self._tf_seconds[timeframe]

    @property
    def timeframes(self) -> tuple[str, ...]:
        """Return the higher timeframes this aggregator synthesizes.

        Returns:
            Configured supported timeframe labels in fold order.
        """
        return tuple(self._tf_seconds)

    def has_closed_window(self, symbol: str, timeframe: str, window_begin: datetime) -> bool:
        """Return whether a synthesized window has already been sealed.

        Args:
            symbol: Native symbol key.
            timeframe: Higher timeframe label.
            window_begin: Canonical UTC window start.

        Returns:
            True when the per-symbol/timeframe frontier is at or beyond
            ``window_begin``.
        """
        frontier = self._closed_window.get((symbol, timeframe))
        if frontier is None:
            return False
        return int(window_begin.timestamp()) <= frontier

    def pop_late_drops(self) -> list[LateCandleDrop]:
        """Drain and return late-drop signals accumulated by recent folds.

        Returns:
            Late 1m drop signals in observation order.
        """
        drops = self._late_drops
        self._late_drops = []
        return drops

    def pop_seeded_incomplete_windows(self) -> list[SeededIncompleteWindow]:
        """Drain and return seeded incomplete close signals.

        Returns:
            Suppressed seeded windows in close order.
        """
        windows = self._seeded_incomplete_windows
        self._seeded_incomplete_windows = []
        return windows

    @property
    def late_rolls_after_close(self) -> int:
        """Return how many late 1m frames were dropped to avoid double-counting.

        A late frame is one whose minute is at or below the highest already-
        finalized minute for its symbol. Zero in steady state; growth means the
        feed reordered beyond the finalization model and the corrective value is
        not reflected in the synthesized higher-TF bars (subtract-replace is a
        later-phase hardening).

        Returns:
            Monotonic count of dropped late frames since construction.
        """
        return self._late_rolls_after_close

    def _finalize_minute(self, final_1m: CandleUpdate) -> None:
        """Fold a now-final 1m minute into every higher timeframe.

        Advances the per-symbol folded watermark and folds the final frame into
        each configured timeframe's bucket. Emission is deferred to
        :meth:`_emit_closed` so a batch of finalizations emits once.

        Args:
            final_1m: The 1m candle whose minute can no longer change.
        """
        sym = final_1m.symbol
        minute_ts = int(final_1m.interval_begin.timestamp())
        exact_tainted = (sym, minute_ts) in self._tainted_exact_open_minutes or minute_ts <= (
            self._exact_taint_through_minute.get(sym, -1)
        )
        self._folded_minute[sym] = int(final_1m.interval_begin.timestamp())
        self._watermark[sym] = final_1m.interval_begin
        for tf in self._tf_seconds:
            time_flushed = (sym, tf, minute_ts)
            if time_flushed in self._time_flushed_exact_minutes:
                self._time_flushed_exact_minutes.discard(time_flushed)
                continue
            self._fold_into_bucket(tf, final_1m, seeded=False, exact_tainted=exact_tainted)
        self._tainted_exact_open_minutes.discard((sym, minute_ts))

    def _finalize_minute_for_exact_flush(self, final_1m: CandleUpdate) -> None:
        """Fold one ended held minute into exact timeframes without touching legacy state."""
        sym = final_1m.symbol
        minute_ts = int(final_1m.interval_begin.timestamp())
        exact_tainted = (sym, minute_ts) in self._tainted_exact_open_minutes or minute_ts <= (
            self._exact_taint_through_minute.get(sym, -1)
        )
        for tf in self._tf_seconds:
            if not self.is_exact_scope(sym, tf):
                continue
            marker = (sym, tf, minute_ts)
            if marker in self._time_flushed_exact_minutes:
                continue
            self._fold_into_bucket(tf, final_1m, seeded=False, exact_tainted=exact_tainted)
            self._time_flushed_exact_minutes.add(marker)
        self._tainted_exact_open_minutes.discard((sym, minute_ts))

    def _fold_into_bucket(
        self, tf: str, candle: CandleUpdate, *, seeded: bool, exact_tainted: bool
    ) -> None:
        """Create or extend the ``(symbol, tf, window)`` bucket for a 1m candle.

        A newly-created bucket is ``complete`` only if its first folded minute is
        the window's opening minute AND the window is trustworthy — either it was
        ``seeded`` from the durable plane, or it OPENED at or after the live epoch
        (so the aggregator observed every minute of it). A window that opened
        before the live epoch and was not seeded can never become complete (a
        late opening-minute frame cannot fake it), so a mid-window-join window is
        never published as a truncated bar.

        Live folds also honour the per-timeframe frontier: a 1m mapping into a
        window at or below ``_closed_window[(symbol, tf)]`` (already emitted or
        forward-filled) is dropped and counted, because re-creating that bucket
        would resurrect a window the :meth:`flush` path has already sealed. The
        ``seeded`` path bypasses this (seeds legitimately pre-date the frontier).

        Args:
            tf: Timeframe label.
            candle: A finalized 1m candle to fold into the bucket.
            seeded: Whether this fold comes from the restart seed (durable plane)
                rather than the live stream.
            exact_tainted: Whether this source was held across a feed break.
        """
        tf_seconds = self._tf_seconds[tf]
        begin = self._floor(candle.interval_begin, tf_seconds)
        begin_ts = int(begin.timestamp())
        if not seeded:
            frontier = self._closed_window.get((candle.symbol, tf))
            if frontier is not None and begin_ts <= frontier:
                self._record_late(candle.symbol, int(candle.interval_begin.timestamp()))
                return
        key = (candle.symbol, tf, begin_ts)
        bucket = self._buckets.get(key)
        if bucket is None:
            exact_evidence = self._new_exact_source_evidence(tf, begin, candle, exact_tainted)
            counted_minutes = (
                {candle.interval_begin} if exact_evidence is None and candle.complete else set()
            )
            self._buckets[key] = _HtfBucket(
                symbol=candle.symbol,
                timeframe=tf,
                open=candle.open,
                high=candle.high,
                low=candle.low,
                close=candle.close,
                volume=candle.volume,
                trades=candle.trades,
                vwap_sum=candle.vwap * candle.volume,
                interval_begin=begin,
                open_ts=candle.interval_begin,
                close_ts=candle.interval_begin,
                complete=self._is_complete_on_open(candle.interval_begin, begin_ts, seeded=seeded),
                seeded=seeded,
                expected_minute_count=len(counted_minutes),
                counted_minutes=counted_minutes,
                exact_evidence=exact_evidence,
            )
            if exact_evidence is not None:
                heapq.heappush(
                    self._exact_bucket_heaps.setdefault((candle.symbol, tf), []),
                    begin_ts,
                )
            return
        if seeded:
            bucket.seeded = True
        if self._record_exact_source_evidence(bucket, candle, exact_tainted):
            return
        if (
            bucket.exact_evidence is None
            and candle.complete
            and candle.interval_begin not in bucket.counted_minutes
        ):
            bucket.counted_minutes.add(candle.interval_begin)
            bucket.expected_minute_count += 1
        bucket.high = max(bucket.high, candle.high)
        bucket.low = min(bucket.low, candle.low)
        bucket.volume += candle.volume
        bucket.trades += candle.trades
        bucket.vwap_sum += candle.vwap * candle.volume
        if candle.interval_begin < bucket.open_ts:
            bucket.open = candle.open
            bucket.open_ts = candle.interval_begin
        if candle.interval_begin >= bucket.close_ts:
            bucket.close = candle.close
            bucket.close_ts = candle.interval_begin

    def _is_exact_symbol(self, symbol: str) -> bool:
        """Return whether ``symbol`` owns at least one exact timeframe scope.

        Args:
            symbol: Native instrument symbol.

        Returns:
            Whether exact higher-timeframe sealing is enabled for the symbol.
        """
        return symbol in self._exact_symbols

    def is_exact_scope(self, symbol: str, timeframe: str) -> bool:
        """Return whether one native instrument/timeframe pair is exact.

        Args:
            symbol: Native instrument symbol.
            timeframe: Higher-timeframe label.

        Returns:
            Whether the pair uses canonical exact sealing.
        """
        return (symbol, timeframe) in self._exact_scopes

    def _new_exact_source_evidence(
        self,
        tf: str,
        begin: datetime,
        candle: CandleUpdate,
        exact_tainted: bool,
    ) -> _ExactSourceEvidence | None:
        """Build exact evidence for a first source, or none for legacy scope."""
        if not self.is_exact_scope(candle.symbol, tf):
            return None
        slot = self._canonical_exact_slot(tf, begin, candle.interval_begin)
        return _ExactSourceEvidence(
            canonical_slots=set() if slot is None else {slot},
            wrong_timestamp_count=int(slot is None),
            duplicate_count=0,
            incomplete_count=int(not candle.complete),
            late_or_repeated_count=0,
            tainted_source_count=int(exact_tainted),
        )

    def _record_exact_source_evidence(
        self, bucket: _HtfBucket, candle: CandleUpdate, exact_tainted: bool
    ) -> bool:
        """Record bounded source evidence and return whether math must skip it."""
        evidence = bucket.exact_evidence
        if evidence is None:
            return False
        if not candle.complete:
            evidence.incomplete_count += 1
        if exact_tainted:
            evidence.tainted_source_count += 1
        slot = self._canonical_exact_slot(
            bucket.timeframe,
            bucket.interval_begin,
            candle.interval_begin,
        )
        if slot is None:
            evidence.wrong_timestamp_count += 1
            return True
        if slot in evidence.canonical_slots:
            evidence.duplicate_count += 1
            return True
        evidence.canonical_slots.add(slot)
        return False

    def _canonical_exact_slot(
        self,
        timeframe: str,
        begin: datetime,
        source_begin: datetime,
    ) -> int | None:
        """Return a canonical bounded slot index, or none for an off-grid source."""
        source_utc = source_begin.astimezone(UTC)
        seconds = (source_utc - begin).total_seconds()
        slot = int(seconds // 60)
        minute_count = self._tf_seconds[timeframe] // 60
        if slot < 0 or slot >= minute_count:
            return None
        if source_utc != begin + timedelta(minutes=slot):
            return None
        return slot

    def _exact_rejection_reason(self, bucket: _HtfBucket) -> str | None:
        """Return why an exact bucket is not a canonical complete 1m source set.

        Args:
            bucket: Ended exact-scope higher-timeframe bucket.

        Returns:
            A comma-separated diagnostic reason, or ``None`` for an exact N/N
            canonical set of complete 1m sources.
        """
        minute_count = self._tf_seconds[bucket.timeframe] // 60
        expected = set(range(minute_count))
        evidence = bucket.exact_evidence
        if evidence is None:
            return "source_evidence_unavailable"
        observed = evidence.canonical_slots
        problems: list[str] = []
        if not bucket.seeded and int(bucket.interval_begin.timestamp()) < self._live_epoch_ts:
            problems.append("pre_epoch_unseeded")
        if evidence.feed_break_tainted:
            problems.append("feed_break_tainted")
        if observed != expected:
            problems.append(f"source_set={len(observed)}/{minute_count}")
            missing_count = len(expected - observed)
            if missing_count:
                problems.append(f"missing={missing_count}")
        counters = (
            ("wrong_timestamp", evidence.wrong_timestamp_count),
            ("duplicates", evidence.duplicate_count),
            ("incomplete", evidence.incomplete_count),
            ("late_or_repeated", evidence.late_or_repeated_count),
            ("feed_break_tainted_minutes", evidence.tainted_source_count),
        )
        problems.extend(f"{label}={count}" for label, count in counters if count)
        return ",".join(problems) or None

    def _seal_bucket(self, bucket: _HtfBucket) -> CandleUpdate | None:
        """Apply the shared event/flush seal decision to one ended bucket.

        Args:
            bucket: Ended higher-timeframe bucket.

        Returns:
            A publishable candle, or ``None`` when the bucket is withheld.
        """
        if not self.is_exact_scope(bucket.symbol, bucket.timeframe):
            return self._to_candle_update(bucket) if bucket.complete else None
        rejection = self._exact_rejection_reason(bucket)
        if rejection is not None:
            feed_break_tainted = (
                bucket.exact_evidence.feed_break_tainted
                if bucket.exact_evidence is not None
                else False
            )
            logger.warning(
                f"exact higher-timeframe seal withheld: symbol={bucket.symbol} "
                f"timeframe={bucket.timeframe} window={bucket.interval_begin.isoformat()} "
                f"disposition=incomplete reason={rejection} "
                f"feed_break_tainted={feed_break_tainted}"
            )
            return None
        return self._to_candle_update(bucket, complete=True)

    def _is_complete_on_open(self, first_minute: datetime, begin_ts: int, *, seeded: bool) -> bool:
        """Decide whether a freshly-opened bucket is a trustworthy (complete) bar.

        A window is trustworthy when it was seeded from the durable plane or it
        OPENED at or after the live epoch (so every one of its minutes was
        observed live). In the data path (forward-fill OFF) a window that opened
        STRICTLY AFTER the live epoch was fully observed, so a missing opening
        minute is a genuine no-trade minute and the bucket is trusted; the epoch
        window itself and any seeded window must ALSO have been opened by the
        window's first minute — a conservative guard against a mid-stream join
        (or a seed not reaching the window open) publishing a truncated bar. In
        forward-fill mode
        a missing opening minute of a fully-live window is a genuine no-trade
        minute (forward-fill ASSERTS a continuous corpus per feed), so the
        first-minute requirement is dropped and the partially-filled window is the
        true bar.

        Interaction with the CA-1 epoch floor (forward-fill ONLY): flooring the
        live epoch to the minute makes the restart-EPOCH window (whose start equals
        the floored-epoch minute) trustworthy, so in forward-fill mode it emits
        best-effort even if its first minute is absent. This is intended: the venue
        snapshot-on-subscribe delivers the in-progress minute if it traded (so the
        window is complete in the normal case), and an absent minute is a no-trade
        minute under the continuous-corpus contract — identical to any other
        interior gap forward-fill tolerates. It is strictly better than the
        pre-CA-1 alternative of suppressing the whole window (e.g. a midnight
        restart would otherwise drop the entire restart-day 1d bar). The data path
        (forward-fill OFF) is unaffected — its first-minute requirement still
        suppresses a genuinely truncated epoch window.

        Args:
            first_minute: Interval-begin of the first 1m folded into the bucket.
            begin_ts: The bucket's canonical window-start UNIX timestamp.
            seeded: Whether the opening fold came from the restart seed.

        Returns:
            Whether the bucket may be published once its window closes.
        """
        trustworthy = seeded or begin_ts >= self._live_epoch_ts
        if self._forward_fill:
            return trustworthy
        if not trustworthy:
            return False
        if not seeded and begin_ts > self._live_epoch_ts:
            return True
        return int(first_minute.timestamp()) == begin_ts

    def _emit_closed(
        self, sym: str, *, include_exact: bool = True
    ) -> list[tuple[str, CandleUpdate]]:
        """Emit and remove every closed bucket for one symbol.

        A bucket ``[begin, begin + tf_seconds)`` is closed when its end is at or
        before the symbol's watermark minus grace. Closed buckets are processed
        in ascending window order so the per-timeframe frontier
        (``_closed_window``) only ever ADVANCES — a removed bucket at or below the
        existing frontier (a stranded pre-epoch / already-sealed window) is dropped
        WITHOUT emitting and WITHOUT rewinding the frontier or carried close, so the
        data and :meth:`flush` paths never disagree and never double-emit. A
        complete emit advances the frontier, carried close, and last-real-window
        marks together.

        Args:
            sym: Symbol whose buckets are evaluated.
            include_exact: Whether exact scopes may close through this path.
                Wall-clock flush passes false and drains them through its global
                bounded disposition walk instead.

        Returns:
            Closed bars as ``(label, candle)`` pairs, ascending timeframe.
        """
        cutoff = self._watermark[sym].timestamp() - self._grace_s
        closed: list[_HtfBucket] = []
        to_remove: list[tuple[str, str, int]] = []
        for key, bucket in self._buckets.items():
            if bucket.symbol != sym:
                continue
            if not include_exact and self.is_exact_scope(sym, bucket.timeframe):
                continue
            tf_seconds = self._tf_seconds[bucket.timeframe]
            end_ts = int(bucket.interval_begin.timestamp()) + tf_seconds
            if end_ts > cutoff:
                continue
            to_remove.append(key)
            closed.append(bucket)
        for key in to_remove:
            del self._buckets[key]
        closed.sort(key=lambda bucket: int(bucket.interval_begin.timestamp()))
        emitted: list[tuple[int, str, CandleUpdate]] = []
        for bucket in closed:
            fkey = (sym, bucket.timeframe)
            begin_ts = int(bucket.interval_begin.timestamp())
            frontier = self._closed_window.get(fkey)
            if frontier is not None and begin_ts <= frontier:
                continue
            self._closed_window[fkey] = begin_ts
            candle = self._seal_bucket(bucket)
            if candle is None:
                if not self.is_exact_scope(bucket.symbol, bucket.timeframe) and bucket.seeded:
                    self._seeded_incomplete_windows.append(
                        SeededIncompleteWindow(
                            bucket.symbol,
                            bucket.timeframe,
                            bucket.interval_begin,
                            bucket.expected_minute_count,
                            frozenset(bucket.counted_minutes),
                        )
                    )
                continue
            self._last_close[fkey] = bucket.close
            self._last_real_window[fkey] = begin_ts
            emitted.append(
                (
                    self._tf_seconds[bucket.timeframe],
                    bucket.timeframe,
                    candle,
                )
            )
        emitted.sort(key=lambda item: item[0])
        return [(label, candle) for _seconds, label, candle in emitted]

    def _symbols_with_state(self) -> set[str]:
        """Return symbols with an open bucket or an established forward-fill baseline.

        Bounds the forward-fill walk to symbols the aggregator has actually
        observed; a symbol that never produced a bar is never forward-filled.

        Returns:
            The set of symbols eligible for a forward-fill walk.
        """
        symbols = {bucket.symbol for bucket in self._buckets.values()}
        symbols.update(sym for sym, _tf in self._last_close)
        return symbols

    def _earliest_ended_live_bucket(
        self, sym: str, tf: str, tf_seconds: int, current_begin_ts: int
    ) -> int | None:
        """Return the earliest live-region, fully-ended real bucket window start.

        Seeds the first forward-fill walk when no frontier exists yet. Only
        buckets that opened at or after the live epoch and whose window ended
        before the current open window count; an incomplete pre-epoch bucket is
        excluded — the data path owns that region.

        Args:
            sym: Symbol.
            tf: Timeframe label.
            tf_seconds: Timeframe width in seconds.
            current_begin_ts: Start of the current open window (UNIX seconds).

        Returns:
            The earliest qualifying window-start UNIX timestamp, or ``None``.
        """
        candidates = [
            begin_ts
            for (bucket_sym, bucket_tf, begin_ts) in self._buckets
            if bucket_sym == sym
            and bucket_tf == tf
            and begin_ts >= self._live_epoch_ts
            and begin_ts + tf_seconds <= current_begin_ts
        ]
        return min(candidates, default=None)

    def _flush_timeframe(
        self, sym: str, tf: str, tf_seconds: int, now: datetime
    ) -> list[tuple[str, CandleUpdate]]:
        """Seal ended real buckets and forward-fill empty windows for one timeframe.

        Walks the live region chronologically from the frontier up to the current
        open window, emitting each wall-clock-ended real bucket and filling each
        empty window with a flat carried-close bar. Two independent bounds keep
        synthesis finite: the per-call walk is capped at
        :data:`_FORWARD_FILL_MAX_WINDOWS` (so one flush after a long stall cannot
        emit thousands of bars), and a flat fill is suppressed once an empty window
        is more than :data:`_FORWARD_FILL_MAX_WINDOWS` past the last REAL bar (so a
        permanently-dark / delisted symbol stops manufacturing bars rather than
        forward-filling forever — the frontier still advances, so no rewalk).

        Args:
            sym: Symbol.
            tf: Timeframe label.
            tf_seconds: Timeframe width in seconds.
            now: Current wall-clock time (UTC).

        Returns:
            Sealed and forward-filled bars as ``(timeframe_label, candle)`` pairs.
        """
        current_begin_ts = int(self._floor(now, tf_seconds).timestamp())
        frontier = self._closed_window.get((sym, tf))
        last_close = self._last_close.get((sym, tf))
        last_real = self._last_real_window.get((sym, tf))
        if frontier is not None:
            w = frontier + tf_seconds
        else:
            earliest = self._earliest_ended_live_bucket(sym, tf, tf_seconds, current_begin_ts)
            if earliest is None:
                return []
            w = earliest
        w = max(w, self._ceil(self._live_epoch_ts, tf_seconds))
        horizon = _FORWARD_FILL_MAX_WINDOWS * tf_seconds
        if (current_begin_ts - w) // tf_seconds > _FORWARD_FILL_MAX_WINDOWS:
            w = current_begin_ts - horizon
            self._purge_buckets_below(sym, tf, w)
            self._warn_fill_overflow(sym, tf)
        out: list[tuple[str, CandleUpdate]] = []
        while w < current_begin_ts:
            bucket = self._buckets.pop((sym, tf, w), None)
            if bucket is not None and bucket.complete:
                out.append((tf, self._to_candle_update(bucket)))
                last_close = bucket.close
                last_real = w
                self._last_real_window[(sym, tf)] = w
            elif (
                bucket is None
                and last_close is not None
                and last_real is not None
                and w - last_real <= horizon
            ):
                out.append((tf, self._flat_fill(sym, tf_seconds, w, last_close)))
            self._closed_window[(sym, tf)] = w
            if last_close is not None:
                self._last_close[(sym, tf)] = last_close
            w += tf_seconds
        return out

    def _flush_exact_timeframe(
        self,
        scope: tuple[str, str],
        now: datetime,
        bucket_limit: int,
    ) -> tuple[list[tuple[str, CandleUpdate]], int]:
        """Seal every ended exact bucket without epoch clamping or flat fill.

        Args:
            scope: Exact native instrument and timeframe pair.
            now: Grace-adjusted wall-clock seal time.
            bucket_limit: Remaining global bucket-disposition budget.

        Returns:
            Canonical N/N bars and the number of buckets disposed.
        """
        sym, tf = scope
        tf_seconds = self._tf_seconds[tf]
        current_begin_ts = int(self._floor(now, tf_seconds).timestamp())
        fkey = (sym, tf)
        frontier = self._closed_window.get(fkey)
        heap = self._exact_bucket_heaps.setdefault(fkey, [])
        processed = 0
        out: list[tuple[str, CandleUpdate]] = []
        while heap and heap[0] < current_begin_ts and processed < bucket_limit:
            begin_ts = heapq.heappop(heap)
            processed += 1
            bucket = self._buckets.pop((sym, tf, begin_ts), None)
            if bucket is None:
                continue
            if frontier is not None and begin_ts <= frontier:
                continue
            candle = self._seal_bucket(bucket)
            if candle is not None:
                out.append((tf, candle))
                self._last_close[fkey] = bucket.close
                self._last_real_window[fkey] = begin_ts
            frontier = begin_ts
        truncated = bool(heap and heap[0] < current_begin_ts)
        if not truncated:
            latest_ended = current_begin_ts - tf_seconds
            if frontier is None or frontier < latest_ended:
                frontier = latest_ended
        if frontier is not None:
            self._closed_window[fkey] = frontier
        return out, processed

    def _purge_buckets_below(self, sym: str, tf: str, begin_ts: int) -> None:
        """Drop ``(sym, tf)`` buckets that the overflow frontier jump skipped past.

        Without this an overflow jump would orphan never-emitted buckets below the
        new frontier (the frontier guard then blocks them from re-folding), so
        they would linger forever.

        Args:
            sym: Symbol.
            tf: Timeframe label.
            begin_ts: New frontier window-start; buckets strictly below it are
                removed.
        """
        stale = [
            key for key in self._buckets if key[0] == sym and key[1] == tf and key[2] < begin_ts
        ]
        for key in stale:
            del self._buckets[key]

    def _flat_fill(
        self, sym: str, tf_seconds: int, window_begin_ts: int, last_close: float
    ) -> CandleUpdate:
        """Build a flat synthetic bar carrying the prior close for an empty window.

        Args:
            sym: Symbol.
            tf_seconds: Timeframe width in seconds (carried for provenance).
            window_begin_ts: Canonical UTC window-start UNIX timestamp.
            last_close: Close of the last sealed bar, used for OHLC and VWAP.

        Returns:
            A zero-volume :class:`CandleUpdate` flat at ``last_close``.
        """
        return CandleUpdate(
            symbol=sym,
            open=last_close,
            high=last_close,
            low=last_close,
            close=last_close,
            vwap=last_close,
            trades=0,
            volume=0.0,
            interval_begin=datetime.fromtimestamp(window_begin_ts, UTC),
            interval=tf_seconds,
        )

    def _warn_fill_overflow(self, sym: str, tf: str) -> None:
        """Warn once per ``(symbol, timeframe)`` when a forward-fill is truncated.

        The dedupe set is bounded like :attr:`_warned_late`: at
        :data:`_WARNED_LATE_CAP` it is cleared so warnings may re-fire while
        memory stays bounded.

        Args:
            sym: Symbol whose forward-fill exceeded the per-flush window bound.
            tf: Timeframe label.
        """
        marker = (sym, tf)
        if marker in self._warned_fill_overflow:
            return
        if len(self._warned_fill_overflow) >= _WARNED_LATE_CAP:
            self._warned_fill_overflow.clear()
        self._warned_fill_overflow.add(marker)
        logger.warning(
            f"forward-fill exceeded {_FORWARD_FILL_MAX_WINDOWS} windows for symbol={sym} "
            f"timeframe={tf}; frontier jumped (earlier empty windows are NOT back-filled; "
            f"a long-dark or delisted instrument is the likely cause)"
        )

    def _to_candle_update(
        self, bucket: _HtfBucket, *, complete: bool | None = None
    ) -> CandleUpdate:
        """Project a bucket to a :class:`CandleUpdate`.

        VWAP is the volume-weighted combination of the constituent 1m VWAPs
        (``vwap_sum / volume``). ``interval`` carries the timeframe in seconds
        for provenance only — the caller uses the explicit label, never decodes
        this field.

        A window carrying no volume at all falls back to ``bucket.close``
        rather than to ``0.0``. Zero is not a cheaper answer, it is a false
        statement about price: the bar's own OHLC still names a real level, so
        a reader joining on VWAP would see a valid bar priced at zero. The
        fallback matches what :meth:`_flat_fill` already writes for a window
        with no bucket at all (``vwap=last_close``), so the two paths that can
        produce a tradeless higher-TF bar now agree.

        Two populations reach this branch. Walutomat emits every real 1m bar
        with ``volume=0.0`` and a genuine tick-mean VWAP, so its higher-TF bars
        have always been projected to zero here — this corrects that. Kraken
        reaches it only once minute completion is enabled, where a fully
        tradeless window folds flat bars whose VWAP is the carried close.

        Args:
            bucket: The closed bucket to project.
            complete: Optional seal verdict override. Exact canonical buckets use
                ``True`` even when the legacy epoch heuristic was false.

        Returns:
            The synthesized higher-TF :class:`CandleUpdate`.
        """
        vwap = bucket.vwap_sum / bucket.volume if bucket.volume > 0 else bucket.close
        return CandleUpdate(
            symbol=bucket.symbol,
            open=bucket.open,
            high=bucket.high,
            low=bucket.low,
            close=bucket.close,
            vwap=vwap,
            trades=bucket.trades,
            volume=bucket.volume,
            interval_begin=bucket.interval_begin,
            interval=self._tf_seconds[bucket.timeframe],
            complete=bucket.complete if complete is None else complete,
        )

    def _record_late(self, sym: str, minute_ts: int) -> None:
        """Count a dropped late 1m and warn once per ``(symbol, minute)``.

        The warn-dedupe set is bounded: when it reaches
        :data:`_WARNED_LATE_CAP` it is cleared (warnings may re-fire afterwards),
        keeping memory bounded under sustained late traffic while
        :attr:`late_rolls_after_close` stays the authoritative monotonic count.

        Args:
            sym: Symbol of the late frame.
            minute_ts: Minute-start UNIX timestamp of the late frame.
        """
        self._late_rolls_after_close += 1
        marker = (sym, minute_ts)
        minute = datetime.fromtimestamp(minute_ts, UTC)
        self._mark_exact_repeated_source(sym, minute_ts)
        self._late_drops.append(LateCandleDrop(symbol=sym, minute=minute))
        if marker in self._warned_late:
            return
        if len(self._warned_late) >= _WARNED_LATE_CAP:
            self._warned_late.clear()
        self._warned_late.add(marker)
        logger.warning(
            f"late 1m at/below finalized minute dropped: symbol={sym} "
            f"minute={minute.isoformat()} (its corrective value is NOT "
            f"reflected in synthesized higher-TF bars; widen grace or add "
            f"subtract-replace if this recurs; counter={self._late_rolls_after_close})"
        )

    def _mark_exact_repeated_source(self, sym: str, minute_ts: int) -> None:
        """Taint open exact buckets when one already-consumed source repeats."""
        if not self._is_exact_symbol(sym):
            return
        for bucket in self._buckets.values():
            begin_ts = int(bucket.interval_begin.timestamp())
            end_ts = begin_ts + self._tf_seconds[bucket.timeframe]
            if bucket.symbol == sym and begin_ts <= minute_ts < end_ts:
                evidence = bucket.exact_evidence
                if evidence is not None:
                    evidence.late_or_repeated_count += 1
