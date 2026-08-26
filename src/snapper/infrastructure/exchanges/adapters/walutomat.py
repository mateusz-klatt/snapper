"""Pure consumers for Walutomat's public execution data (``marketBrief``).

Walutomat's public ``marketBrief`` endpoint publishes, per pair, the last ten
executed exchanges (``lastExchanges``: timestamp, price, volume — newest
first) and a daily volume summary (``dayExchanges``). This module consumes
both WITHOUT side effects: it parses raw payload items into typed records,
synthesizes deterministic trade identities, deduplicates across overlapping
polls under a two-phase consume/acknowledge contract, and maintains
diagnostic counters. Nothing here emits to the message bus, persists rows,
or schedules work — the Option A (emit ``TradeUpdate``) versus Option B
(aggregate volume onto candles) decision remains open, and this module keeps
it open by only returning values.

Identity: ``lastExchanges`` items carry no venue trade id, so identity is
synthesized deterministically from the payload as
``wal-pub-{unix_nanos}-{price_basis_units}-{volume_basis_units}``. The basis
units are integers produced with the same ``int(round(value * 1e8))``
discipline as the private-fill id in
``snapper.infrastructure.exchanges.implementations.walutomat``, never an
f-string of the raw floats, so the id is stable across processes and replays.
The id string does NOT embed the pair, so the dedup key is always the
``(pair, id)`` composite: the in-memory windows are per-pair structures and
the injected persistence lookup receives the pair alongside the candidate
ids.

Collision semantics (pinned): the venue timestamps executions with nanosecond
precision but :class:`datetime.datetime` truncates fractional seconds to
microseconds, so two distinct executions inside one microsecond at the same
price and volume map to ONE id. Within a single snapshot the extra occurrence
is treated as one trade and counted by the dedicated ``id_collisions``
counter — the loss stays visible and no exception is ever raised. Across
polls a colliding NEW execution is indistinguishable from a re-observation of
the ring and is absorbed silently by dedup; only the intra-snapshot case is
detectable, and it is the one counted.

Ring discontinuity: ``lastExchanges`` is a ten-deep ring, not a stream. When
a FULL snapshot's oldest execution is unseen and strictly newer than the
newest execution already acknowledged for that pair, the ring turned over at
least once since the last poll. That is all the observation proves: loss is
POSSIBLE, never certain — the provable lower bound on missed executions is
ZERO, and only executions beyond the ring depth (had any occurred) would be
permanently unobservable. Sub-microsecond twins collapsed by microsecond
truncation are additionally invisible to the detector. The consumer
increments a diagnostic ring-discontinuity counter (a saturation signal, not
a loss count) and never interpolates the gap.

Delivery (at-most-once by acknowledgement): consumption is two-phase.
``consume`` returns the poll outcome and stages the dedup-state mutation;
``acknowledge`` commits it after the caller's downstream handling succeeded.
An unacknowledged snapshot is re-delivered by the next overlapping poll, so a
downstream failure never silently drops trades.

Restart blind window: the dedup state is in-memory only, so this module does
NOT provide full loss visibility across process lifetimes. Unless a
previously exported state is restored via ``restore_state``, a restarted
process treats the first poll of every pair as a seeding poll — up to a ring
depth of already-observed executions per pair is re-delivered, and the
discontinuity detector is blind across the restart. ``export_state`` /
``restore_state`` exist so a future wiring slice can persist and restore the
committed state and close that window; this module itself still performs no
I/O, and the ``seeded_pairs`` counter makes every blind seeding observable.
"""

import math
from collections.abc import Callable
from collections.abc import Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Any
from typing import Final

from pydantic import ValidationError

from snapper.core.numeric import is_positive_finite
from snapper.infrastructure.exchanges.schemas.walutomat import WalutomatDayExchange
from snapper.infrastructure.exchanges.schemas.walutomat import WalutomatLastExchange

_ID_BASIS_UNITS: Final = 1e8
"""Basis-unit scale for encoding price and volume floats as integers.

Mirrors ``_EXEC_ID_BASIS_UNITS`` in the Walutomat client: eight decimal
places comfortably exceed the venue's price and volume precision, and the
``int(round(...))`` quantization removes float-repr drift from the id."""

_SEEN_IDS_PER_PAIR: Final = 128
"""Default per-pair capacity of the recently-seen id window.

The venue ring holds ten executions, so any id still observable in a
snapshot was also present in the immediately preceding snapshot; a window an
order of magnitude deeper additionally survives transient venue glitches
(an empty or truncated snapshot) without re-announcing old executions."""

_RING_DEPTH: Final = 10
"""Depth of the venue's ``lastExchanges`` ring.

``marketBrief`` publishes at most the last ten executions per pair. Only a
snapshot at least this deep can testify that the ring wrapped between polls;
a partial snapshot proves the ring never turned over."""

_MAX_PLAUSIBLE_MAGNITUDE: Final = 1e15
"""Upper bound on an acceptable price or volume magnitude.

No real FX price or volume approaches ``1e15``, so anything larger is
treated as malformed evidence rather than data. The bound also keeps the
basis-unit conversion (``value * 1e8``, at most ``1e23``) finite and far
from float infinity, so id synthesis can never raise ``OverflowError`` or
produce an absurd integer for an accepted value; the conversion of any
accepted value is a deterministic IEEE-754 product, stable across processes
and replays."""

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
"""Unix epoch anchor for exact integer nanosecond arithmetic."""

_NANOS_PER_SECOND: Final = 1_000_000_000
_NANOS_PER_MICROSECOND: Final = 1_000
_SECONDS_PER_DAY: Final = 86_400


def _unix_nanos(ts: datetime) -> int:
    """Convert a timestamp to integer Unix nanoseconds without float error.

    ``datetime.timestamp()`` returns a float whose 53-bit mantissa cannot
    carry current epoch nanoseconds exactly, so the conversion uses pure
    integer arithmetic on the timedelta components instead. Python datetimes
    hold at most microsecond precision, so the result is always a multiple
    of 1000 — the sub-microsecond digits of the venue's nanosecond payload
    are already truncated by ``datetime.fromisoformat`` at parse time.

    Args:
        ts: The execution timestamp; a naive value is taken as UTC.

    Returns:
        Nanoseconds since the Unix epoch, microsecond-truncated.
    """
    aware = ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC)
    delta = aware - _EPOCH
    seconds = delta.days * _SECONDS_PER_DAY + delta.seconds
    return seconds * _NANOS_PER_SECOND + delta.microseconds * _NANOS_PER_MICROSECOND


def _basis_units(value: float) -> int:
    """Quantize a payload float to integer basis units.

    Args:
        value: The raw price or volume float.

    Returns:
        ``int(round(value * 1e8))`` — the drift-free integer encoding.
    """
    return int(round(value * _ID_BASIS_UNITS))


def _is_plausible_magnitude(value: float) -> bool:
    """Check that a payload value is positive, finite and sane in size.

    Args:
        value: The raw price or volume float.

    Returns:
        Whether ``value`` is positive, finite and at most
        ``_MAX_PLAUSIBLE_MAGNITUDE`` — anything larger is no real FX figure
        and would push the basis-unit conversion toward float infinity.
    """
    return is_positive_finite(value) and value <= _MAX_PLAUSIBLE_MAGNITUDE


def walutomat_public_trade_id(ts: datetime, price: float, volume: float) -> str:
    """Synthesize the deterministic identity of a public execution.

    The venue publishes no trade id, so identity IS the payload:
    microsecond-truncated timestamp plus basis-unit-encoded price and
    volume. The same execution re-observed on any later poll, by any
    process, at any time maps to the same id.

    Args:
        ts: Execution timestamp; a naive value is taken as UTC.
        price: Execution price.
        volume: Executed base volume.

    Returns:
        ``wal-pub-{unix_nanos}-{price_basis_units}-{volume_basis_units}``.
    """
    return f"wal-pub-{_unix_nanos(ts)}-{_basis_units(price)}-{_basis_units(volume)}"


@dataclass(frozen=True)
class WalutomatPublicTrade:
    """One deduplicated public execution parsed from ``lastExchanges``.

    Attributes:
        pair: Native Walutomat pair label (for example ``EUR_PLN``).
        trade_id: Deterministic synthesized identity of the execution.
        ts: Execution timestamp (microsecond precision).
        price: Execution price.
        volume: Executed base volume. The venue does not state a side.
    """

    pair: str
    trade_id: str
    ts: datetime
    price: float
    volume: float


@dataclass(frozen=True)
class WalutomatPublicTradePollResult:
    """Outcome of consuming one ``lastExchanges`` snapshot for one pair.

    Attributes:
        pair: The pair the snapshot belongs to.
        new_trades: Never-before-seen executions, oldest first.
        ring_duplicates: Items skipped because their id was already observed
            inside the recently-seen window (the normal ring overlap).
        stored_duplicates: Items skipped because the injected lookup reported
            their id as already persisted.
        malformed_items: Items dropped by per-item validation; a bad item
            never discards its siblings.
        id_collisions: Extra intra-snapshot occurrences of an already-built
            id — distinct executions indistinguishable after microsecond
            truncation, treated as one trade and surfaced here.
        ring_discontinuity_detected: Whether this full snapshot shows the
            ring turned over at least once since the last acknowledged poll.
            Loss is possible, never proven — the provable lower bound on
            missed executions is zero — and sub-microsecond twins collapsed
            by truncation are invisible to the detector: a diagnostic
            saturation signal, not a loss count.
        pair_seeded: Whether this poll observed a pair with no committed
            dedup state and non-empty valid content — a seeding poll, which
            can never testify to a discontinuity. Stays ``True`` on an
            unacknowledged re-consume because the state is still
            uncommitted; after a restart without ``restore_state`` every
            pair seeds again.
    """

    pair: str
    new_trades: tuple[WalutomatPublicTrade, ...]
    ring_duplicates: int
    stored_duplicates: int
    malformed_items: int
    id_collisions: int
    ring_discontinuity_detected: bool
    pair_seeded: bool


@dataclass(frozen=True)
class WalutomatPublicTradeCounters:
    """Lifetime counters of a :class:`WalutomatPublicTradeConsumer`.

    Counters record observations, so every ``consume`` call increments them
    — including a repeated, never-acknowledged consume of the same
    snapshot, which is a genuine re-observation. The one exception is
    ``seeded_pairs``, which counts committed seedings and increments on the
    acknowledge that first establishes a pair's state.

    Attributes:
        new_trades: Total never-before-seen executions returned.
        ring_duplicates: Total recently-seen-window dedup skips.
        stored_duplicates: Total injected-lookup dedup skips.
        malformed_items: Total items dropped by per-item validation.
        id_collisions: Total intra-snapshot id collisions absorbed.
        ring_discontinuity_events: Total snapshots whose full ring was
            entirely newer than everything previously acknowledged — the
            ring turned over at least once since the last poll, so loss is
            possible but never proven (the provable lower bound on missed
            executions is zero). A diagnostic saturation signal, not a
            loss count.
        seeded_pairs: Total pairs whose dedup state was first established
            by an acknowledged poll (a restore via ``restore_state`` does
            not count). Each seeding is a blind spot: the seeding poll can
            never testify to a discontinuity, so after a restart without a
            restore this counter growing again is the visible sign of the
            blind window.
    """

    new_trades: int
    ring_duplicates: int
    stored_duplicates: int
    malformed_items: int
    id_collisions: int
    ring_discontinuity_events: int
    seeded_pairs: int


@dataclass(frozen=True)
class WalutomatPairDedupState:
    """Committed dedup state of one pair, exportable for persistence.

    Attributes:
        pair: Native Walutomat pair label.
        seen_ids: The recently-seen id window, oldest-observed first.
        newest_seen_ns: Newest acknowledged execution timestamp for the
            pair, in Unix nanoseconds.
    """

    pair: str
    seen_ids: tuple[str, ...]
    newest_seen_ns: int


@dataclass(frozen=True)
class WalutomatDedupState:
    """Complete committed dedup state of a consumer.

    Produced by :meth:`WalutomatPublicTradeConsumer.export_state` and
    accepted by :meth:`WalutomatPublicTradeConsumer.restore_state` so a
    future wiring slice can persist the state across restarts and close the
    restart blind window. Lifetime counters are process-local observations
    and are deliberately not part of the state.

    Attributes:
        pairs: Per-pair states, sorted by pair label for determinism.
    """

    pairs: tuple[WalutomatPairDedupState, ...]


@dataclass(frozen=True)
class _StagedPollState:
    """Dedup-state mutation staged by ``consume`` until acknowledged.

    Attributes:
        pair: The pair whose dedup state the mutation belongs to.
        entries: Collision-collapsed ``(unix_nanos, trade_id)`` snapshot
            entries, oldest first — exactly what the commit folds into the
            seen-id window and the newest-timestamp watermark.
    """

    pair: str
    entries: tuple[tuple[int, str], ...]


type WalutomatStoredIdLookup = Callable[[str, Sequence[tuple[str, datetime]]], AbstractSet[str]]
"""Injected persistence dedup predicate.

Receives the native pair label and the batch of ``(trade_id, executed_at)``
candidates (oldest first) and returns the subset of trade ids already
persisted for that pair. The composite mirrors the durable identity
``(instrument, trade_id, executed_at)``: the synthesized id embeds the
execution time but deliberately not the pair, so the id alone is not
globally unique and the lookup must scope by the pair it is handed."""


class WalutomatPublicTradeConsumer:
    """Stateful, side-effect-free consumer of ``lastExchanges`` snapshots.

    The consumer keeps per-pair dedup state (a bounded recently-seen id
    window plus the newest observed timestamp) and lifetime counters. It
    performs NO I/O of its own: persistence dedup is delegated to the
    injected lookup and the caller decides — later, under the operator's
    Option A/B call — what to do with the returned trades.

    Dedup keying: the effective dedup key is the ``(pair, id)`` composite.
    The in-memory window and watermark are per-pair structures, so an
    identical synthesized id on two different pairs can never
    cross-deduplicate, and the injected lookup receives the pair plus each
    candidate's execution time so persistence can key by its durable
    ``(instrument, trade_id, executed_at)`` identity as well.

    Delivery contract (two-phase, at-most-once by acknowledgement):
    :meth:`consume` computes and returns the poll outcome but only STAGES
    the dedup-state mutation; :meth:`acknowledge` commits it. The caller
    processes the returned trades and acknowledges only after downstream
    handling succeeded — an unacknowledged snapshot is re-delivered by the
    next overlapping poll instead of being silently dropped. Lifetime
    counters record observations and increment on every ``consume`` call,
    acknowledged or not; only the seen-id window and the newest-timestamp
    watermark are staged.

    Restart blind window: state lives in memory only, so a fresh instance
    seeds every pair silently — it re-delivers up to a ring depth of
    already-observed executions and cannot detect a discontinuity across
    the restart. :meth:`export_state` and :meth:`restore_state` let a
    caller persist and restore the committed state to close that window;
    without a restore, full loss visibility is NOT provided and the
    ``seeded_pairs`` counter is the visible sign of each blind seeding.
    """

    def __init__(
        self,
        stored_id_lookup: WalutomatStoredIdLookup,
        seen_ids_per_pair: int = _SEEN_IDS_PER_PAIR,
    ) -> None:
        """Initialize the consumer.

        Args:
            stored_id_lookup: Injected batch predicate over synthesized
                ids; given the pair and its ``(trade_id, executed_at)``
                candidates it returns the subset of ids already persisted
                for that pair. The consumer only ever reads through it,
                never writes.
            seen_ids_per_pair: Capacity of the per-pair recently-seen id
                window; the default comfortably exceeds the venue's
                ten-deep ring.

        Raises:
            ValueError: If ``seen_ids_per_pair`` is below the ring depth
                (10). The dedup promise covers the venue's full ten-deep
                ring; a smaller window would evict live ring entries and
                re-announce them on the next overlapping poll.
        """
        if seen_ids_per_pair < _RING_DEPTH:
            msg = "seen_ids_per_pair must be at least the ring depth (10)"
            raise ValueError(msg)
        self._stored_id_lookup = stored_id_lookup
        self._seen_ids_per_pair = seen_ids_per_pair
        self._seen_ids: dict[str, dict[str, None]] = {}
        self._newest_seen_ns: dict[str, int] = {}
        self._staged: _StagedPollState | None = None
        self._new_trades = 0
        self._ring_duplicates = 0
        self._stored_duplicates = 0
        self._malformed_items = 0
        self._id_collisions = 0
        self._ring_discontinuity_events = 0
        self._seeded_pairs = 0

    @property
    def counters(self) -> WalutomatPublicTradeCounters:
        """Snapshot the lifetime counters.

        Returns:
            The accumulated counter values across all consumed snapshots.
        """
        return WalutomatPublicTradeCounters(
            new_trades=self._new_trades,
            ring_duplicates=self._ring_duplicates,
            stored_duplicates=self._stored_duplicates,
            malformed_items=self._malformed_items,
            id_collisions=self._id_collisions,
            ring_discontinuity_events=self._ring_discontinuity_events,
            seeded_pairs=self._seeded_pairs,
        )

    def export_state(self) -> WalutomatDedupState:
        """Export the committed dedup state for external persistence.

        Only ACKNOWLEDGED state is exported: a pending, unacknowledged
        consume is deliberately absent, so restoring this state after a
        restart re-delivers that poll — consistent with the two-phase
        contract. Persisting what this returns and restoring it via
        :meth:`restore_state` is how a caller closes the restart blind
        window; lifetime counters are process-local observations and are
        not part of the state.

        Returns:
            The committed per-pair dedup state, sorted by pair label.
        """
        return WalutomatDedupState(
            pairs=tuple(
                WalutomatPairDedupState(
                    pair=pair,
                    seen_ids=tuple(self._seen_ids[pair]),
                    newest_seen_ns=self._newest_seen_ns[pair],
                )
                for pair in sorted(self._newest_seen_ns)
            )
        )

    def restore_state(self, state: WalutomatDedupState) -> None:
        """Replace the committed dedup state with a previously exported one.

        Meant to run once, before the first consume after a process
        restart: restored pairs dedup against their persisted window and
        watermark instead of blindly re-seeding, which closes the restart
        blind window for them. Any staged, unacknowledged mutation is
        discarded (its poll will simply be re-delivered), pre-existing
        state is replaced wholesale, and a window wider than
        ``seen_ids_per_pair`` is trimmed to its newest ids. Restored pairs
        do not count as seeded.

        Args:
            state: A state previously produced by :meth:`export_state`.

        Returns:
            None.
        """
        self._staged = None
        self._seen_ids = {}
        self._newest_seen_ns = {}
        for pair_state in state.pairs:
            window = dict.fromkeys(pair_state.seen_ids[-self._seen_ids_per_pair :])
            self._seen_ids[pair_state.pair] = window
            self._newest_seen_ns[pair_state.pair] = pair_state.newest_seen_ns

    def consume(self, pair: str, items: Sequence[dict[str, Any]]) -> WalutomatPublicTradePollResult:
        """Consume one raw ``lastExchanges`` snapshot for one pair.

        This is the first parse layer for the raw payload items, so each
        item is validated individually and a malformed one never discards
        its siblings. The outcome is computed against the last ACKNOWLEDGED
        dedup state; the state mutation for this snapshot is staged, not
        committed. Repeating ``consume`` over the same snapshot without
        :meth:`acknowledge` therefore re-delivers the same trades, and a
        new ``consume`` replaces the previously staged, never-committed
        mutation. Lifetime counters record observations and are
        incremented here on every call, acknowledged or not.

        Args:
            pair: Native Walutomat pair label the snapshot belongs to.
            items: Raw ``lastExchanges`` payload items, as delivered.

        Returns:
            The typed poll outcome with new trades oldest-first and every
            skip accounted for.
        """
        parsed, malformed = _parse_last_exchange_items(items)
        candidates, collisions = _collapse_collisions(parsed)
        discontinuity = self._detect_ring_discontinuity(pair, candidates, len(parsed))
        seeded = bool(candidates) and pair not in self._newest_seen_ns
        new_trades, ring_duplicates, stored_duplicates = self._deduplicate(pair, candidates)
        self._staged = _StagedPollState(
            pair=pair,
            entries=tuple((ns, trade_id) for ns, trade_id, _record in candidates),
        )
        self._new_trades += len(new_trades)
        self._ring_duplicates += ring_duplicates
        self._stored_duplicates += stored_duplicates
        self._malformed_items += malformed
        self._id_collisions += collisions
        self._ring_discontinuity_events += 1 if discontinuity else 0
        return WalutomatPublicTradePollResult(
            pair=pair,
            new_trades=new_trades,
            ring_duplicates=ring_duplicates,
            stored_duplicates=stored_duplicates,
            malformed_items=malformed,
            id_collisions=collisions,
            ring_discontinuity_detected=discontinuity,
            pair_seeded=seeded,
        )

    def acknowledge(self) -> None:
        """Commit the dedup-state mutation staged by the last consume.

        The caller processes the trades returned by :meth:`consume` first
        and acknowledges only after downstream handling succeeded; an
        unacknowledged snapshot is re-delivered by the next overlapping
        poll. Repeated calls are no-ops until the next ``consume`` stages
        new state, and acknowledging before any consume is equally a
        no-op.

        Returns:
            None.
        """
        staged = self._staged
        if staged is None:
            return
        self._staged = None
        self._remember(staged.pair, staged.entries)

    def _detect_ring_discontinuity(
        self,
        pair: str,
        candidates: Sequence[tuple[int, str, WalutomatLastExchange]],
        snapshot_size: int,
    ) -> bool:
        """Apply the ring-discontinuity invariant to a snapshot.

        Fires only when the snapshot is FULL (at least the venue's ring
        depth of schema-valid records — a partial snapshot proves the ring
        never wrapped) AND its oldest entry is unseen AND strictly newer
        than the newest execution already acknowledged for the pair. The
        observable condition proves exactly this much: the ring turned
        over at least once since the last poll. Loss is possible but never
        proven — the provable lower bound on missed executions is ZERO,
        and only executions beyond the ring depth (had any occurred) would
        be permanently unobservable. Sub-microsecond twins collapsed by
        microsecond truncation are additionally invisible to this
        detector, so it is a diagnostic saturation signal, not a loss
        count. Fullness is judged on schema-valid records before collision
        collapse: truncation twins are distinct executions and count
        toward it, malformed junk does not. The first snapshot of a pair
        seeds state and never fires, so the detector is blind across a
        restart unless the committed state was restored.

        Args:
            pair: The pair under the invariant.
            candidates: Collision-collapsed snapshot entries, oldest first.
            snapshot_size: Number of schema-valid records in the snapshot
                before collision collapse.

        Returns:
            Whether this snapshot shows a full ring turnover since the
            last acknowledged poll.
        """
        if snapshot_size < _RING_DEPTH or pair not in self._newest_seen_ns:
            return False
        oldest_ns, oldest_id, _record = candidates[0]
        seen = self._seen_ids.get(pair, {})
        return oldest_id not in seen and oldest_ns > self._newest_seen_ns[pair]

    def _deduplicate(
        self, pair: str, candidates: Sequence[tuple[int, str, WalutomatLastExchange]]
    ) -> tuple[tuple[WalutomatPublicTrade, ...], int, int]:
        """Split snapshot entries into new trades and accounted skips.

        The dedup key is the ``(pair, id)`` composite throughout: the seen
        window consulted here is the pair's own, and the injected lookup
        receives the pair plus each candidate's execution time so it can
        answer against the durable ``(instrument, trade_id, executed_at)``
        identity.

        Args:
            pair: The pair the snapshot belongs to.
            candidates: Collision-collapsed snapshot entries, oldest first.

        Returns:
            The new trades oldest-first, the recently-seen-window skip
            count, and the injected-lookup skip count.
        """
        seen = self._seen_ids.get(pair, {})
        unseen = [candidate for candidate in candidates if candidate[1] not in seen]
        ring_duplicates = len(candidates) - len(unseen)
        stored: AbstractSet[str] = frozenset()
        if unseen:
            stored = self._stored_id_lookup(
                pair, [(trade_id, record.ts) for _ns, trade_id, record in unseen]
            )
        new_trades = tuple(
            WalutomatPublicTrade(
                pair=pair,
                trade_id=trade_id,
                ts=record.ts,
                price=record.price,
                volume=record.volume,
            )
            for _ns, trade_id, record in unseen
            if trade_id not in stored
        )
        stored_duplicates = len(unseen) - len(new_trades)
        return new_trades, ring_duplicates, stored_duplicates

    def _remember(self, pair: str, entries: Sequence[tuple[int, str]]) -> None:
        """Fold acknowledged snapshot entries into the per-pair dedup state.

        Every id is (re-)inserted most-recent-last so the bounded window
        evicts the longest-unobserved ids first, and the newest observed
        timestamp only ever moves forward. A commit that first establishes
        a pair's state counts it as seeded. Empty entries leave state
        untouched — an acknowledged empty snapshot must not wipe the
        window and re-announce the ring on the next poll.

        Args:
            pair: The pair whose state is updated.
            entries: Staged ``(unix_nanos, trade_id)`` entries, oldest
                first.

        Returns:
            None.
        """
        if not entries:
            return
        if pair not in self._newest_seen_ns:
            self._seeded_pairs += 1
        seen = self._seen_ids.setdefault(pair, {})
        for _ns, trade_id in entries:
            seen.pop(trade_id, None)
            seen[trade_id] = None
        while len(seen) > self._seen_ids_per_pair:
            seen.pop(next(iter(seen)))
        newest_ns = entries[-1][0]
        prior = self._newest_seen_ns.get(pair, newest_ns)
        self._newest_seen_ns[pair] = max(prior, newest_ns)


def _parse_last_exchange_items(
    items: Sequence[dict[str, Any]],
) -> tuple[list[WalutomatLastExchange], int]:
    """Validate raw ``lastExchanges`` items one by one.

    An item is malformed when schema validation rejects it (including the
    ``TypeError`` / ``AttributeError`` / ``ValueError`` a wrong-typed field
    such as a non-string timestamp can raise before pydantic wraps it), or
    when its price or volume is not a positive finite number of plausible
    magnitude — a zero, negative, infinite, NaN or absurdly large print is
    no execution evidence, and the magnitude bound keeps basis-unit id
    synthesis overflow-free. Malformed items are counted and skipped; good
    siblings always survive.

    Args:
        items: Raw payload items, as delivered by the venue.

    Returns:
        The validated records in payload order and the malformed count.
    """
    parsed: list[WalutomatLastExchange] = []
    malformed = 0
    for item in items:
        try:
            record = WalutomatLastExchange.model_validate(item)
        except AttributeError, TypeError, ValidationError, ValueError:
            malformed += 1
            continue
        if not _is_plausible_magnitude(record.price) or not _is_plausible_magnitude(record.volume):
            malformed += 1
            continue
        parsed.append(record)
    return parsed, malformed


def _collapse_collisions(
    parsed: Sequence[WalutomatLastExchange],
) -> tuple[list[tuple[int, str, WalutomatLastExchange]], int]:
    """Build ids and collapse intra-snapshot collisions, oldest first.

    Two records mapping to the same id inside one snapshot are distinct
    executions made indistinguishable by microsecond truncation; the first
    occurrence stands for both and each extra occurrence increments the
    collision count (pinned semantics: one trade, a visible counter, never
    an exception).

    Args:
        parsed: Schema-validated records in payload order.

    Returns:
        Unique ``(unix_nanos, trade_id, record)`` entries sorted oldest
        first (id as tiebreak) and the collision count.
    """
    by_id: dict[str, tuple[int, WalutomatLastExchange]] = {}
    collisions = 0
    for record in parsed:
        trade_id = walutomat_public_trade_id(record.ts, record.price, record.volume)
        if trade_id in by_id:
            collisions += 1
            continue
        by_id[trade_id] = (_unix_nanos(record.ts), record)
    ordered = sorted(
        ((ns, trade_id, record) for trade_id, (ns, record) in by_id.items()),
        key=lambda entry: (entry[0], entry[1]),
    )
    return ordered, collisions


@dataclass(frozen=True)
class WalutomatDailyPairVolume:
    """One day's executed volume for one pair, from ``dayExchanges``.

    Attributes:
        pair: Native Walutomat pair label.
        day: The calendar day the figure covers.
        volume: Total executed base volume the venue reports for that day.
    """

    pair: str
    day: date
    volume: float


@dataclass(frozen=True)
class WalutomatDayVolumeResult:
    """Outcome of reading one ``dayExchanges`` snapshot for one pair.

    Attributes:
        pair: The pair the snapshot belongs to.
        daily: Per-day figures in ascending day order.
        latest: The most recent day's figure, or ``None`` when the snapshot
            held no valid item.
        malformed_items: Items dropped by per-item validation; a bad item
            never discards its siblings.
        duplicate_days: Extra occurrences of an already-listed day; the
            later payload item wins as the fresher venue figure.
    """

    pair: str
    daily: tuple[WalutomatDailyPairVolume, ...]
    latest: WalutomatDailyPairVolume | None
    malformed_items: int
    duplicate_days: int


def parse_walutomat_day_exchanges(
    pair: str, items: Sequence[dict[str, Any]]
) -> WalutomatDayVolumeResult:
    """Read a raw ``dayExchanges`` snapshot into typed daily pair stats.

    This is the daily-volume counterpart of the trade consumer and equally
    pure: no identity or side is needed because the venue already aggregated
    the day, and nothing is emitted or persisted. An item is malformed when
    schema validation rejects it (including the ``TypeError`` /
    ``AttributeError`` / ``ValueError`` a wrong-typed field such as a
    non-string day can raise before pydantic wraps it) or when its volume is
    negative, infinite or NaN; an exact zero is a legitimate no-trades day
    and is kept.

    Args:
        pair: Native Walutomat pair label the snapshot belongs to.
        items: Raw ``dayExchanges`` payload items, as delivered.

    Returns:
        The typed daily figures with every skip accounted for.
    """
    by_day: dict[date, float] = {}
    malformed = 0
    duplicate_days = 0
    for item in items:
        try:
            record = WalutomatDayExchange.model_validate(item)
        except AttributeError, TypeError, ValidationError, ValueError:
            malformed += 1
            continue
        if not math.isfinite(record.volume) or record.volume < 0.0:
            malformed += 1
            continue
        day = record.day.date()
        if day in by_day:
            duplicate_days += 1
        by_day[day] = record.volume
    daily = tuple(
        WalutomatDailyPairVolume(pair=pair, day=day, volume=by_day[day]) for day in sorted(by_day)
    )
    latest = daily[-1] if daily else None
    return WalutomatDayVolumeResult(
        pair=pair,
        daily=daily,
        latest=latest,
        malformed_items=malformed,
        duplicate_days=duplicate_days,
    )
