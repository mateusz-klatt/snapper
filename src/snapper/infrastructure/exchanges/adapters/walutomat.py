"""Pure consumers for Walutomat's public execution data (``marketBrief``).

Walutomat's public ``marketBrief`` endpoint publishes, per pair, the last ten
executed exchanges (``lastExchanges``: timestamp, price, volume — newest
first) and a daily volume summary (``dayExchanges``). This module consumes
both WITHOUT side effects: it parses raw payload items into typed records,
synthesizes deterministic trade identities, deduplicates across overlapping
polls, and maintains loss-visibility counters. Nothing here emits to the
message bus, persists rows, or schedules work — the Option A (emit
``TradeUpdate``) versus Option B (aggregate volume onto candles) decision
remains open, and this module keeps it open by only returning values.

Identity: ``lastExchanges`` items carry no venue trade id, so identity is
synthesized deterministically from the payload as
``wal-pub-{unix_nanos}-{price_basis_units}-{volume_basis_units}``. The basis
units are integers produced with the same ``int(round(value * 1e8))``
discipline as the private-fill id in
``snapper.infrastructure.exchanges.implementations.walutomat``, never an
f-string of the raw floats, so the id is stable across processes and replays.

Collision semantics (pinned): the venue timestamps executions with nanosecond
precision but :class:`datetime.datetime` truncates fractional seconds to
microseconds, so two distinct executions inside one microsecond at the same
price and volume map to ONE id. Within a single snapshot the extra occurrence
is treated as one trade and counted by the dedicated ``id_collisions``
counter — the loss stays visible and no exception is ever raised. Across
polls a colliding NEW execution is indistinguishable from a re-observation of
the ring and is absorbed silently by dedup; only the intra-snapshot case is
detectable, and it is the one counted.

Loss visibility: ``lastExchanges`` is a ten-deep ring, not a stream. When the
oldest execution in a new snapshot is unseen and strictly newer than the
newest execution already observed for that pair, more executions happened
between polls than the ring holds and at least one is gone permanently. The
consumer increments an overflow-loss counter for the event (the exact number
lost is unknowable) and never interpolates the gap.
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
        overflow_loss_detected: Whether this snapshot proves at least one
            execution was permanently missed between polls.
    """

    pair: str
    new_trades: tuple[WalutomatPublicTrade, ...]
    ring_duplicates: int
    stored_duplicates: int
    malformed_items: int
    id_collisions: int
    overflow_loss_detected: bool


@dataclass(frozen=True)
class WalutomatPublicTradeCounters:
    """Lifetime counters of a :class:`WalutomatPublicTradeConsumer`.

    Attributes:
        new_trades: Total never-before-seen executions returned.
        ring_duplicates: Total recently-seen-window dedup skips.
        stored_duplicates: Total injected-lookup dedup skips.
        malformed_items: Total items dropped by per-item validation.
        id_collisions: Total intra-snapshot id collisions absorbed.
        overflow_loss_events: Total snapshots that proved at least one
            execution was permanently missed between polls.
    """

    new_trades: int
    ring_duplicates: int
    stored_duplicates: int
    malformed_items: int
    id_collisions: int
    overflow_loss_events: int


class WalutomatPublicTradeConsumer:
    """Stateful, side-effect-free consumer of ``lastExchanges`` snapshots.

    The consumer keeps per-pair dedup state (a bounded recently-seen id
    window plus the newest observed timestamp) and lifetime counters. It
    performs NO I/O of its own: persistence dedup is delegated to the
    injected lookup and the caller decides — later, under the operator's
    Option A/B call — what to do with the returned trades.
    """

    def __init__(
        self,
        stored_id_lookup: Callable[[Sequence[str]], AbstractSet[str]],
        seen_ids_per_pair: int = _SEEN_IDS_PER_PAIR,
    ) -> None:
        """Initialize the consumer.

        Args:
            stored_id_lookup: Injected batch predicate over synthesized ids;
                given candidate ids it returns the subset already persisted.
                The consumer only ever reads through it, never writes.
            seen_ids_per_pair: Capacity of the per-pair recently-seen id
                window; the default comfortably exceeds the venue's ten-deep
                ring.
        """
        self._stored_id_lookup = stored_id_lookup
        self._seen_ids_per_pair = seen_ids_per_pair
        self._seen_ids: dict[str, dict[str, None]] = {}
        self._newest_seen_ns: dict[str, int] = {}
        self._new_trades = 0
        self._ring_duplicates = 0
        self._stored_duplicates = 0
        self._malformed_items = 0
        self._id_collisions = 0
        self._overflow_loss_events = 0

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
            overflow_loss_events=self._overflow_loss_events,
        )

    def consume(self, pair: str, items: Sequence[dict[str, Any]]) -> WalutomatPublicTradePollResult:
        """Consume one raw ``lastExchanges`` snapshot for one pair.

        This is the first parse layer for the raw payload items, so each
        item is validated individually and a malformed one never discards
        its siblings. The call mutates only the consumer's in-memory dedup
        state and counters.

        Args:
            pair: Native Walutomat pair label the snapshot belongs to.
            items: Raw ``lastExchanges`` payload items, as delivered.

        Returns:
            The typed poll outcome with new trades oldest-first and every
            skip accounted for.
        """
        parsed, malformed = _parse_last_exchange_items(items)
        candidates, collisions = _collapse_collisions(parsed)
        overflow = self._detect_overflow(pair, candidates)
        new_trades, ring_duplicates, stored_duplicates = self._deduplicate(pair, candidates)
        self._remember(pair, candidates)
        self._new_trades += len(new_trades)
        self._ring_duplicates += ring_duplicates
        self._stored_duplicates += stored_duplicates
        self._malformed_items += malformed
        self._id_collisions += collisions
        self._overflow_loss_events += 1 if overflow else 0
        return WalutomatPublicTradePollResult(
            pair=pair,
            new_trades=new_trades,
            ring_duplicates=ring_duplicates,
            stored_duplicates=stored_duplicates,
            malformed_items=malformed,
            id_collisions=collisions,
            overflow_loss_detected=overflow,
        )

    def _detect_overflow(
        self, pair: str, candidates: Sequence[tuple[int, str, WalutomatLastExchange]]
    ) -> bool:
        """Apply the overflow-loss invariant to a snapshot.

        If the oldest execution in the snapshot is unseen and strictly newer
        than the newest execution already observed for the pair, more than a
        ring's worth of executions happened between polls and at least one
        was permanently missed. The first snapshot of a pair seeds state and
        can never testify to loss.

        Args:
            pair: The pair under the invariant.
            candidates: Collision-collapsed snapshot entries, oldest first.

        Returns:
            Whether this snapshot proves at least one missed execution.
        """
        if not candidates or pair not in self._newest_seen_ns:
            return False
        oldest_ns, oldest_id, _record = candidates[0]
        seen = self._seen_ids.get(pair, {})
        return oldest_id not in seen and oldest_ns > self._newest_seen_ns[pair]

    def _deduplicate(
        self, pair: str, candidates: Sequence[tuple[int, str, WalutomatLastExchange]]
    ) -> tuple[tuple[WalutomatPublicTrade, ...], int, int]:
        """Split snapshot entries into new trades and accounted skips.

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
            stored = self._stored_id_lookup([trade_id for _ns, trade_id, _record in unseen])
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

    def _remember(
        self, pair: str, candidates: Sequence[tuple[int, str, WalutomatLastExchange]]
    ) -> None:
        """Fold a snapshot into the per-pair dedup state.

        Every id in the snapshot is (re-)inserted most-recent-last so the
        bounded window evicts the longest-unobserved ids first, and the
        newest observed timestamp only ever moves forward. An empty
        snapshot leaves state untouched — it must not wipe the window and
        re-announce the ring on the next poll.

        Args:
            pair: The pair whose state is updated.
            candidates: Collision-collapsed snapshot entries, oldest first.

        Returns:
            None.
        """
        if not candidates:
            return
        seen = self._seen_ids.setdefault(pair, {})
        for _ns, trade_id, _record in candidates:
            seen.pop(trade_id, None)
            seen[trade_id] = None
        while len(seen) > self._seen_ids_per_pair:
            seen.pop(next(iter(seen)))
        newest_ns = candidates[-1][0]
        prior = self._newest_seen_ns.get(pair, newest_ns)
        self._newest_seen_ns[pair] = max(prior, newest_ns)


def _parse_last_exchange_items(
    items: Sequence[dict[str, Any]],
) -> tuple[list[WalutomatLastExchange], int]:
    """Validate raw ``lastExchanges`` items one by one.

    An item is malformed when schema validation fails or when its price or
    volume is not a positive finite number — a zero, negative, infinite or
    NaN print is no execution evidence. Malformed items are counted and
    skipped; good siblings always survive.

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
        except ValidationError:
            malformed += 1
            continue
        if not is_positive_finite(record.price) or not is_positive_finite(record.volume):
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
    schema validation fails or when its volume is negative, infinite or NaN;
    an exact zero is a legitimate no-trades day and is kept.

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
        except ValidationError:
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
