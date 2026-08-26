"""Tests for the pure Walutomat public execution consumers.

Covers the deterministic id synthesis, ring-overlap and stored-id dedup
under the two-phase consume/acknowledge contract, the ring-discontinuity
invariant (full-ring gating, strict newer-than boundary, seeding blindness),
the pinned microsecond-truncation collision semantics, per-item
malformed-item isolation (wrong-typed fields and absurd magnitudes
included), dedup-state export/restore for the restart blind window, and the
``dayExchanges`` daily volume reader. Everything under test is
side-effect-free: the only mutation is the consumer's own in-memory state
and the injected lookup test double records the calls it receives.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Any

import pytest

from snapper.infrastructure.exchanges.adapters.walutomat import WalutomatPublicTradeConsumer
from snapper.infrastructure.exchanges.adapters.walutomat import WalutomatPublicTradePollResult
from snapper.infrastructure.exchanges.adapters.walutomat import parse_walutomat_day_exchanges
from snapper.infrastructure.exchanges.adapters.walutomat import walutomat_public_trade_id

_PAIR = "EUR_PLN"


class _RecordingLookup:
    """Injected stored-id lookup test double that records every call.

    Attributes:
        stored: Ids the double reports as already persisted.
        calls: The exact ``(pair, [(trade_id, executed_at), ...])`` batches
            the consumer asked about, in order.
    """

    def __init__(self, stored: frozenset[str] = frozenset()) -> None:
        """Initialize the double.

        Args:
            stored: Ids to report as already persisted.
        """
        self.stored = stored
        self.calls: list[tuple[str, list[tuple[str, datetime]]]] = []

    def __call__(self, pair: str, candidates: Sequence[tuple[str, datetime]]) -> frozenset[str]:
        """Answer one batch lookup.

        Args:
            pair: Native pair label the candidates belong to.
            candidates: Candidate ``(trade_id, executed_at)`` entries the
                consumer wants checked, oldest first.

        Returns:
            The subset of candidate ids reported as already persisted.
        """
        self.calls.append((pair, list(candidates)))
        return self.stored & frozenset(trade_id for trade_id, _ts in candidates)


def _item(ts: str, price: float, volume: float) -> dict[str, Any]:
    """Build one raw ``lastExchanges`` payload item.

    Args:
        ts: ISO timestamp string as the venue delivers it.
        price: Execution price.
        volume: Executed base volume.

    Returns:
        The raw payload dictionary.
    """
    return {"ts": ts, "price": price, "volume": volume}


def _ring_items(minute: int, first_second: int = 0, price: float = 4.2170) -> list[dict[str, Any]]:
    """Build a full ten-deep newest-first ``lastExchanges`` snapshot.

    Args:
        minute: Minute-of-hour for the ring's timestamps (hour 11 fixed).
        first_second: Second-of-minute of the ring's oldest execution.
        price: Price shared by all ten executions.

    Returns:
        Ten raw items covering seconds ``first_second`` through
        ``first_second + 9`` of the minute, newest first, each with volume
        ``second + 1``.
    """
    return [
        _item(f"2026-08-05T11:{minute:02d}:{second:02d}.000000Z", price, float(second + 1))
        for second in range(first_second + 9, first_second - 1, -1)
    ]


def _consume_acked(
    consumer: WalutomatPublicTradeConsumer, pair: str, items: Sequence[dict[str, Any]]
) -> WalutomatPublicTradePollResult:
    """Consume one snapshot and immediately acknowledge it.

    Args:
        consumer: The consumer under test.
        pair: Native pair label the snapshot belongs to.
        items: Raw ``lastExchanges`` payload items.

    Returns:
        The poll result of the acknowledged consume.
    """
    result = consumer.consume(pair, items)
    consumer.acknowledge()
    return result


class TestWalutomatPublicTradeId:
    """Tests for the deterministic public trade id."""

    def test_id_is_deterministic_and_pinned(self) -> None:
        """Verify the id format and its exact pinned value.

        Given: The real captured nanosecond timestamp with price 4.2161 and
            volume 700.0,
        When: walutomat_public_trade_id is called twice,
        Then: Both calls return the exact pinned
            wal-pub-{unix_nanos}-{price_basis}-{volume_basis} string.
        """
        ts = datetime.fromisoformat("2026-08-05T11:19:52.982669695+00:00")
        first = walutomat_public_trade_id(ts, 4.2161, 700.0)
        second = walutomat_public_trade_id(ts, 4.2161, 700.0)
        assert first == "wal-pub-1785928792982669000-421610000-70000000000"
        assert first == second

    def test_naive_timestamp_is_taken_as_utc(self) -> None:
        """Verify a naive timestamp produces the same id as its UTC twin.

        Given: The same wall-clock instant once naive and once UTC-aware,
        When: walutomat_public_trade_id is called for both,
        Then: The ids are identical.
        """
        naive = datetime(2026, 8, 5, 11, 19, 52, 982669)
        aware = datetime(2026, 8, 5, 11, 19, 52, 982669, tzinfo=UTC)
        assert walutomat_public_trade_id(naive, 4.2161, 700.0) == walutomat_public_trade_id(
            aware, 4.2161, 700.0
        )

    def test_minor_unit_conversion_beyond_two_decimals(self) -> None:
        """Verify basis-unit encoding of high-precision prices and volumes.

        Given: A five-decimal price, an eight-decimal volume, and a price
            whose float repr drifts,
        When: walutomat_public_trade_id is called,
        Then: Each value quantizes to its exact basis-unit integer with no
            float formatting in the id.
        """
        ts = datetime(2026, 8, 5, 12, 0, 0, tzinfo=UTC)
        precise = walutomat_public_trade_id(ts, 4.21615, 0.00000001)
        assert precise.endswith("-421615000-1")
        drift = walutomat_public_trade_id(ts, 4.2161, 700.0)
        assert drift.endswith("-421610000-70000000000")


class TestWalutomatPublicTradeConsumer:
    """Tests for the stateful pure ``lastExchanges`` consumer."""

    def test_first_poll_returns_all_trades_oldest_first(self) -> None:
        """Verify the seeding poll parses everything in chronological order.

        Given: A newest-first snapshot of three distinct executions,
        When: consume runs for the first time and is acknowledged,
        Then: All three come back oldest first with per-item fields intact,
            the poll reports itself as seeding, and no discontinuity is
            flagged.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [700.0, 20.0, 50.0]
        assert result.new_trades[0].pair == _PAIR
        assert result.new_trades[0].price == 4.2161
        assert result.new_trades[0].ts == datetime(2026, 8, 5, 11, 18, 23, 591000, tzinfo=UTC)
        assert result.new_trades[0].trade_id.startswith("wal-pub-1785928703591000000-")
        assert result.ring_discontinuity_detected is False
        assert result.pair_seeded is True
        assert result.ring_duplicates == 0
        assert result.stored_duplicates == 0
        assert result.malformed_items == 0
        assert result.id_collisions == 0

    def test_overlapping_polls_deduplicate_by_ring_window(self) -> None:
        """Verify ring overlap dedup across consecutive acknowledged polls.

        Given: A second snapshot sharing two executions with the first and
            adding one newer execution,
        When: consume and acknowledge run on both snapshots,
        Then: The second poll returns only the new execution, counts two
            ring duplicates, and consults the stored lookup only for the
            unseen id.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:30.000000Z", 4.2166, 10.0),
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [10.0]
        assert result.ring_duplicates == 2
        assert result.ring_discontinuity_detected is False
        assert len(lookup.calls) == 2
        assert len(lookup.calls[1][1]) == 1

    def test_identical_repeat_poll_skips_stored_lookup(self) -> None:
        """Verify a fully-overlapping acknowledged poll skips the lookup.

        Given: The same snapshot consumed and acknowledged twice,
        When: consume runs the second time,
        Then: Everything is a ring duplicate and the stored lookup receives
            no second call.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        _consume_acked(consumer, _PAIR, snapshot)
        result = _consume_acked(consumer, _PAIR, snapshot)
        assert result.new_trades == ()
        assert result.ring_duplicates == 1
        assert result.stored_duplicates == 0
        assert len(lookup.calls) == 1

    def test_stored_ids_deduplicate_without_returning(self) -> None:
        """Verify persistence dedup through the injected lookup.

        Given: A lookup reporting one of two unseen ids as already stored,
        When: consume runs,
        Then: Only the unstored execution is returned and the stored one is
            counted as a stored duplicate.
        """
        stored_ts = datetime(2026, 8, 5, 11, 18, 23, 591000, tzinfo=UTC)
        stored_id = walutomat_public_trade_id(stored_ts, 4.2161, 700.0)
        lookup = _RecordingLookup(stored=frozenset({stored_id}))
        consumer = WalutomatPublicTradeConsumer(lookup)
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [20.0]
        assert result.stored_duplicates == 1
        assert result.ring_duplicates == 0

    def test_stored_lookup_receives_pair_and_execution_time(self) -> None:
        """Verify the lookup is handed the full durable dedup composite.

        The DB identity is (instrument, trade_id, executed_at), so the
        injected predicate must receive the pair and each candidate's
        execution time alongside the synthesized id.

        Given: One execution consumed for one pair,
        When: consume runs,
        Then: The lookup receives exactly the pair and the
            (trade_id, executed_at) candidate tuple.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        ts = datetime(2026, 8, 5, 11, 18, 23, 593000, tzinfo=UTC)
        expected_id = walutomat_public_trade_id(ts, 4.2163, 20.0)
        assert lookup.calls == [(_PAIR, [(expected_id, ts)])]

    def test_identical_ids_on_two_pairs_do_not_cross_deduplicate(self) -> None:
        """Verify the dedup key is the (pair, id) composite.

        The synthesized id does not embed the pair, so the same timestamp,
        price and volume on two pairs produce the same id string; the
        per-pair windows must keep them from cross-deduplicating.

        Given: The identical payload item consumed for two pairs,
        When: consume and acknowledge run for both,
        Then: Both pairs return the execution as new despite the shared id.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        item = _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)
        first = _consume_acked(consumer, _PAIR, [item])
        second = _consume_acked(consumer, "USD_PLN", [item])
        assert len(first.new_trades) == 1
        assert len(second.new_trades) == 1
        assert first.new_trades[0].trade_id == second.new_trades[0].trade_id
        assert second.ring_duplicates == 0

    def test_partial_snapshot_never_flags_discontinuity(self) -> None:
        """Verify a partial snapshot cannot flag a ring discontinuity.

        Two unseen strictly-newer records used to fire the old loss
        counter; a partial snapshot proves the ring never wrapped, so no
        discontinuity may be flagged no matter how new its content is.

        Given: A seeded pair, then a two-item snapshot that is entirely
            unseen and strictly newer,
        When: consume runs on the second snapshot,
        Then: The trades are returned and no discontinuity is flagged.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:20:01.000000Z", 4.2170, 5.0),
                _item("2026-08-05T11:20:00.000000Z", 4.2169, 6.0),
            ],
        )
        assert result.ring_discontinuity_detected is False
        assert [trade.volume for trade in result.new_trades] == [6.0, 5.0]
        assert consumer.counters.ring_discontinuity_events == 0

    def test_full_ring_of_unseen_newer_trades_flags_discontinuity(self) -> None:
        """Verify the discontinuity invariant fires on a full disjoint ring.

        Given: A seeded pair, then a full ten-deep snapshot whose entries
            are all unseen and strictly newer than everything acknowledged,
        When: consume runs on the full snapshot,
        Then: The discontinuity is flagged and counted while all ten trades
            are still returned.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        result = _consume_acked(consumer, _PAIR, _ring_items(20))
        assert result.ring_discontinuity_detected is True
        assert result.pair_seeded is False
        assert len(result.new_trades) == 10
        assert consumer.counters.ring_discontinuity_events == 1

    def test_discontinuity_not_flagged_on_first_poll(self) -> None:
        """Verify the seeding poll can never flag a discontinuity.

        Given: A fresh consumer,
        When: consume runs for the first time on a full ten-deep snapshot,
        Then: No discontinuity is flagged and the poll reports seeding.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = consumer.consume(_PAIR, _ring_items(18))
        assert result.ring_discontinuity_detected is False
        assert result.pair_seeded is True
        assert consumer.counters.ring_discontinuity_events == 0

    def test_full_ring_unseen_but_not_newer_stays_ambiguous(self) -> None:
        """Verify an unseen-but-older full ring stays undetected.

        The invariant testifies to a turnover only when the full ring's
        oldest execution is strictly newer than the newest already
        acknowledged; an unseen oldest with an older timestamp is
        ambiguous and must not count.

        Given: A pair that acknowledged a newer execution, then a full
            ten-deep snapshot that is entirely unseen but older,
        When: consume runs on the full snapshot,
        Then: No discontinuity is flagged and the trades are returned.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:21:00.000000Z", 4.2165, 50.0)])
        result = _consume_acked(consumer, _PAIR, _ring_items(20))
        assert result.ring_discontinuity_detected is False
        assert len(result.new_trades) == 10
        assert consumer.counters.ring_discontinuity_events == 0

    def test_equal_timestamp_boundary_does_not_flag_discontinuity(self) -> None:
        """Verify the strictly-newer comparison at nanosecond equality.

        Given: A pair whose newest acknowledged execution shares its exact
            timestamp with the unseen oldest entry of a later full ring,
        When: consume runs on the full snapshot,
        Then: No discontinuity is flagged — the comparison is strict.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:20:00.000000Z", 4.2165, 50.0)])
        result = _consume_acked(consumer, _PAIR, _ring_items(20))
        assert result.ring_discontinuity_detected is False
        assert len(result.new_trades) == 10
        assert consumer.counters.ring_discontinuity_events == 0

    def test_intra_snapshot_collision_is_one_trade_and_counted(self) -> None:
        """Verify the pinned microsecond-truncation collision semantics.

        Two venue executions inside one microsecond at the same price and
        volume are indistinguishable after truncation: they collapse into
        one trade, the loss stays visible through the dedicated collision
        counter, and no exception is raised.

        Given: A snapshot with two nanosecond-distinct executions that
            truncate to the same microsecond, price and volume,
        When: consume runs,
        Then: One trade is returned and one collision is counted.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:19:52.982669695Z", 4.2161, 700.0),
                _item("2026-08-05T11:19:52.982669199Z", 4.2161, 700.0),
            ],
        )
        assert len(result.new_trades) == 1
        assert result.new_trades[0].trade_id == (
            "wal-pub-1785928792982669000-421610000-70000000000"
        )
        assert result.id_collisions == 1
        assert consumer.counters.id_collisions == 1

    def test_cross_poll_collision_is_absorbed_as_ring_duplicate(self) -> None:
        """Verify a colliding execution in a later poll is silent dedup.

        Across polls a new execution colliding with an already-seen id is
        indistinguishable from a re-observation of the ring, so it is
        absorbed by dedup and never counted as a collision.

        Given: Two acknowledged polls carrying nanosecond-distinct twins of
            the same truncated identity,
        When: consume runs on the second poll,
        Then: The twin counts as a ring duplicate, not a collision.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:19:52.982669695Z", 4.2161, 700.0)])
        result = _consume_acked(
            consumer, _PAIR, [_item("2026-08-05T11:19:52.982669199Z", 4.2161, 700.0)]
        )
        assert result.new_trades == ()
        assert result.ring_duplicates == 1
        assert result.id_collisions == 0

    def test_same_microsecond_different_price_orders_by_id(self) -> None:
        """Verify equal-timestamp executions keep a deterministic order.

        Given: Two executions in the same microsecond with different
            prices,
        When: consume runs,
        Then: Both are returned, ordered by their id as the tiebreak.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:19:52.982669Z", 4.2170, 700.0),
                _item("2026-08-05T11:19:52.982669Z", 4.2161, 700.0),
            ],
        )
        ids = [trade.trade_id for trade in result.new_trades]
        assert len(ids) == 2
        assert ids == sorted(ids)

    def test_malformed_items_never_drop_good_siblings(self) -> None:
        """Verify per-item validation isolates every malformed item.

        Given: A snapshot mixing a schema-invalid item, a negative price, a
            NaN volume, and two good executions,
        When: consume runs,
        Then: Both good executions are returned and three malformed items
            are counted.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
                {"price": 4.2, "volume": 1.0},
                _item("2026-08-05T11:18:24.000000Z", -4.2164, 30.0),
                _item("2026-08-05T11:18:23.000000Z", 4.2161, float("nan")),
                _item("2026-08-05T11:18:22.000000Z", 4.2160, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [700.0, 50.0]
        assert result.malformed_items == 3

    def test_non_string_ts_sibling_is_isolated(self) -> None:
        """Verify wrong-typed timestamps never abort the batch.

        A ``ts`` of ``None`` or an integer used to escape the validator as
        an ``AttributeError`` and discard the whole snapshot; it must be a
        counted per-item skip instead.

        Given: A good execution plus siblings with ``ts`` of ``None`` and
            an integer,
        When: consume runs,
        Then: The good execution is returned and two malformed items are
            counted.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
                {"ts": None, "price": 4.2164, "volume": 30.0},
                {"ts": 123, "price": 4.2163, "volume": 20.0},
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [50.0]
        assert result.malformed_items == 2

    def test_absurd_magnitude_price_or_volume_is_malformed(self) -> None:
        """Verify the magnitude bound keeps id synthesis overflow-free.

        A positive finite ``1e308`` used to pass the filter and raise
        ``OverflowError`` in the basis-unit conversion; anything above the
        documented ``1e15`` bound must be a counted per-item skip while
        the bound itself stays accepted.

        Given: A good execution, siblings with price and volume of 1e308,
            and a sibling at the exact 1e15 bound,
        When: consume runs,
        Then: The good and boundary executions are returned, the absurd
            siblings are counted as malformed, and nothing raises.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
                _item("2026-08-05T11:18:24.000000Z", 1e308, 30.0),
                _item("2026-08-05T11:18:23.000000Z", 4.2161, 1e308),
                _item("2026-08-05T11:18:22.000000Z", 1e15, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [700.0, 50.0]
        assert result.new_trades[0].price == 1e15
        assert result.malformed_items == 2

    def test_empty_snapshot_is_a_no_op(self) -> None:
        """Verify an empty payload changes nothing.

        Given: A fresh consumer,
        When: consume runs on an empty snapshot,
        Then: Nothing is returned, nothing is counted, nothing seeds, and
            a later first real poll still seeds without flagging a
            discontinuity.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        empty = _consume_acked(consumer, _PAIR, [])
        assert empty.new_trades == ()
        assert empty.ring_discontinuity_detected is False
        assert empty.pair_seeded is False
        assert lookup.calls == []
        seeded = _consume_acked(
            consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        )
        assert seeded.ring_discontinuity_detected is False
        assert seeded.pair_seeded is True
        assert len(seeded.new_trades) == 1

    def test_empty_snapshot_keeps_existing_state(self) -> None:
        """Verify a transient empty snapshot does not wipe dedup state.

        Given: A seeded pair, an acknowledged empty snapshot, and then the
            original snapshot again,
        When: consume runs on all three,
        Then: The final poll deduplicates against the preserved window
            instead of re-announcing the ring.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        _consume_acked(consumer, _PAIR, snapshot)
        _consume_acked(consumer, _PAIR, [])
        result = _consume_acked(consumer, _PAIR, snapshot)
        assert result.new_trades == ()
        assert result.ring_duplicates == 1
        assert result.ring_discontinuity_detected is False

    def test_seen_window_evicts_longest_unobserved_ids(self) -> None:
        """Verify the bounded window drops the oldest ids beyond capacity.

        Given: A consumer whose per-pair window holds exactly the ring
            depth and two acknowledged overlapping full rings that leave
            twelve distinct ids behind,
        When: The first ring is consumed again,
        Then: The two evicted oldest ids reach the stored lookup and come
            back as new while the retained eight are ring duplicates.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup, seen_ids_per_pair=10)
        _consume_acked(consumer, _PAIR, _ring_items(20))
        _consume_acked(consumer, _PAIR, _ring_items(20, first_second=2))
        result = _consume_acked(consumer, _PAIR, _ring_items(20))
        assert result.ring_duplicates == 8
        assert [trade.volume for trade in result.new_trades] == [1.0, 2.0]
        assert len(lookup.calls[2][1]) == 2

    def test_pairs_are_tracked_independently(self) -> None:
        """Verify per-pair isolation of dedup state and the invariant.

        Given: Two pairs polled through one consumer,
        When: The second pair sees executions newer than the first pair's,
        Then: Neither pair's state affects the other, both polls seed
            their own pair, and no discontinuity is flagged.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        first = _consume_acked(
            consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        )
        second = _consume_acked(
            consumer, "USD_PLN", [_item("2026-08-05T11:25:00.000000Z", 3.6401, 40.0)]
        )
        assert len(first.new_trades) == 1
        assert len(second.new_trades) == 1
        assert second.ring_discontinuity_detected is False
        assert second.pair_seeded is True
        assert second.new_trades[0].pair == "USD_PLN"

    def test_counters_accumulate_across_polls(self) -> None:
        """Verify the lifetime counters sum every accounted outcome.

        Given: An acknowledged poll producing a new trade, a stored
            duplicate and a malformed item, then an acknowledged full ring
            containing a truncation-twin collision and flagging a
            discontinuity,
        When: The counters property is read,
        Then: Every lifetime counter matches the accumulated outcomes.
        """
        stored_ts = datetime(2026, 8, 5, 11, 18, 21, tzinfo=UTC)
        stored_id = walutomat_public_trade_id(stored_ts, 4.2159, 15.0)
        lookup = _RecordingLookup(stored=frozenset({stored_id}))
        consumer = WalutomatPublicTradeConsumer(lookup)
        _consume_acked(
            consumer,
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:21.000000Z", 4.2159, 15.0),
                {"volume": 1.0},
            ],
        )
        newer = [
            _item(f"2026-08-05T11:20:{second:02d}.000000Z", 4.2170, float(second))
            for second in range(9, 1, -1)
        ]
        twins = [
            _item("2026-08-05T11:20:01.982669695Z", 4.2170, 5.0),
            _item("2026-08-05T11:20:01.982669199Z", 4.2170, 5.0),
        ]
        _consume_acked(consumer, _PAIR, [*newer, *twins])
        counters = consumer.counters
        assert counters.new_trades == 10
        assert counters.ring_duplicates == 0
        assert counters.stored_duplicates == 1
        assert counters.malformed_items == 1
        assert counters.id_collisions == 1
        assert counters.ring_discontinuity_events == 1
        assert counters.seeded_pairs == 1

    def test_constructor_rejects_sub_ring_seen_window(self) -> None:
        """Verify the seen-window capacity guard against the ring depth.

        The dedup promise covers the venue's full ten-deep ring, so a
        window smaller than the ring depth is refused outright.

        Given: Capacities below the ring depth and one exactly at it,
        When: The consumer is constructed,
        Then: Nine and zero raise ValueError while ten is accepted.
        """
        with pytest.raises(ValueError, match="ring depth"):
            WalutomatPublicTradeConsumer(_RecordingLookup(), seen_ids_per_pair=9)
        with pytest.raises(ValueError, match="ring depth"):
            WalutomatPublicTradeConsumer(_RecordingLookup(), seen_ids_per_pair=0)
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup(), seen_ids_per_pair=10)
        assert consumer.counters.new_trades == 0

    def test_unacknowledged_consume_redelivers_identically(self) -> None:
        """Verify repeated consume without acknowledge is idempotent.

        Given: A snapshot consumed twice with no acknowledge in between,
        When: The second consume runs over the same snapshot,
        Then: The identical trades are re-delivered, the lookup is asked
            the identical batch again, and only an acknowledge turns the
            entries into ring duplicates.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        snapshot = [
            _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
            _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
        ]
        first = consumer.consume(_PAIR, snapshot)
        second = consumer.consume(_PAIR, snapshot)
        assert first.new_trades == second.new_trades
        assert second.ring_duplicates == 0
        assert lookup.calls[0] == lookup.calls[1]
        consumer.acknowledge()
        third = consumer.consume(_PAIR, snapshot)
        assert third.new_trades == ()
        assert third.ring_duplicates == 2

    def test_unacknowledged_trades_survive_downstream_failure(self) -> None:
        """Verify at-most-once delivery never becomes silent loss.

        A downstream failure after consume is simulated by simply not
        acknowledging; the next overlapping poll must return the same
        trades again instead of treating them as already seen.

        Given: A seeded pair and an overlapping poll whose result is never
            acknowledged,
        When: A wider overlapping ring is consumed next,
        Then: Every previously returned trade is returned again alongside
            the newer one.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(consumer, _PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        overlapping = [
            _item("2026-08-05T11:18:30.000000Z", 4.2166, 10.0),
            _item("2026-08-05T11:18:27.000000Z", 4.2164, 15.0),
            _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
        ]
        delivered = consumer.consume(_PAIR, overlapping)
        assert [trade.volume for trade in delivered.new_trades] == [15.0, 10.0]
        wider = [_item("2026-08-05T11:18:31.000000Z", 4.2167, 5.0), *overlapping]
        redelivered = consumer.consume(_PAIR, wider)
        delivered_ids = {trade.trade_id for trade in delivered.new_trades}
        redelivered_ids = {trade.trade_id for trade in redelivered.new_trades}
        assert delivered_ids <= redelivered_ids
        assert [trade.volume for trade in redelivered.new_trades] == [15.0, 10.0, 5.0]

    def test_acknowledge_is_idempotent_and_safe_without_consume(self) -> None:
        """Verify acknowledge is a no-op without freshly staged state.

        Given: An acknowledge before any consume, then a consumed snapshot
            acknowledged twice,
        When: The same snapshot is consumed again,
        Then: Nothing raised, the double acknowledge committed exactly
            once, and the re-poll is pure ring duplicates.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        consumer.acknowledge()
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        consumer.consume(_PAIR, snapshot)
        consumer.acknowledge()
        consumer.acknowledge()
        result = consumer.consume(_PAIR, snapshot)
        assert result.new_trades == ()
        assert result.ring_duplicates == 1
        assert consumer.counters.seeded_pairs == 1

    def test_new_consume_before_acknowledge_replaces_staged_state(self) -> None:
        """Verify only the last consume's staging is committed.

        Given: Two different snapshots consumed back to back with a single
            acknowledge afterwards,
        When: Both snapshots are consumed again,
        Then: The first snapshot's never-committed trades come back as new
            while the second snapshot's are ring duplicates.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        first_snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        second_snapshot = [_item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0)]
        consumer.consume(_PAIR, first_snapshot)
        consumer.consume(_PAIR, second_snapshot)
        consumer.acknowledge()
        replayed_first = consumer.consume(_PAIR, first_snapshot)
        assert [trade.volume for trade in replayed_first.new_trades] == [20.0]
        replayed_second = consumer.consume(_PAIR, second_snapshot)
        assert replayed_second.new_trades == ()
        assert replayed_second.ring_duplicates == 1

    def test_seeding_polls_are_observable(self) -> None:
        """Verify the restart blind window is visible per poll and lifetime.

        Given: A fresh consumer polled with and without acknowledgement on
            two pairs,
        When: pair_seeded and the seeded_pairs counter are inspected,
        Then: Every uncommitted poll of a stateless pair reports seeding,
            the counter increments only on the committing acknowledge, and
            a committed pair never seeds again.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        first = consumer.consume(_PAIR, snapshot)
        assert first.pair_seeded is True
        assert consumer.counters.seeded_pairs == 0
        repeat = consumer.consume(_PAIR, snapshot)
        assert repeat.pair_seeded is True
        consumer.acknowledge()
        assert consumer.counters.seeded_pairs == 1
        after = _consume_acked(consumer, _PAIR, snapshot)
        assert after.pair_seeded is False
        assert consumer.counters.seeded_pairs == 1
        other = _consume_acked(
            consumer, "USD_PLN", [_item("2026-08-05T11:25:00.000000Z", 3.6401, 40.0)]
        )
        assert other.pair_seeded is True
        assert consumer.counters.seeded_pairs == 2

    def test_exported_state_restores_dedup_across_instances(self) -> None:
        """Verify the export/restore round trip closes the restart window.

        Given: A consumer with acknowledged state on two pairs, exported
            and restored into a fresh consumer,
        When: The fresh consumer re-consumes the original snapshot,
        Then: Everything deduplicates against the restored window, nothing
            seeds or misfires the discontinuity detector, restored pairs
            do not count as seeded, and re-exporting yields equal state.
        """
        snapshot = [
            _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
            _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
        ]
        original = WalutomatPublicTradeConsumer(_RecordingLookup())
        _consume_acked(original, _PAIR, snapshot)
        _consume_acked(original, "USD_PLN", [_item("2026-08-05T11:25:00.000000Z", 3.6401, 40.0)])
        state = original.export_state()
        restored = WalutomatPublicTradeConsumer(_RecordingLookup())
        restored.restore_state(state)
        result = _consume_acked(restored, _PAIR, snapshot)
        assert result.new_trades == ()
        assert result.ring_duplicates == 2
        assert result.pair_seeded is False
        assert result.ring_discontinuity_detected is False
        assert restored.counters.seeded_pairs == 0
        assert restored.export_state() == state

    def test_restore_discards_staged_unacknowledged_mutation(self) -> None:
        """Verify a restore drops the staged state of a pending consume.

        Given: A consume left unacknowledged, then a restore of the empty
            baseline state and an acknowledge,
        When: The snapshot is consumed again,
        Then: The trades are re-delivered as a fresh seeding poll — the
            stale staged mutation was not committed by the acknowledge.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        baseline = consumer.export_state()
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        consumer.consume(_PAIR, snapshot)
        consumer.restore_state(baseline)
        consumer.acknowledge()
        redelivered = consumer.consume(_PAIR, snapshot)
        assert [trade.volume for trade in redelivered.new_trades] == [20.0]
        assert redelivered.pair_seeded is True

    def test_restore_trims_window_to_capacity(self) -> None:
        """Verify a restored window never exceeds the configured capacity.

        Given: State exported from a wide-window consumer holding twelve
            ids, restored into a consumer capped at the ring depth,
        When: The oldest full ring is consumed again,
        Then: The two ids trimmed on restore come back as new while the
            retained newest eight are ring duplicates.
        """
        wide = WalutomatPublicTradeConsumer(_RecordingLookup(), seen_ids_per_pair=32)
        _consume_acked(wide, _PAIR, _ring_items(20))
        _consume_acked(wide, _PAIR, _ring_items(20, first_second=2))
        state = wide.export_state()
        assert len(state.pairs[0].seen_ids) == 12
        narrow = WalutomatPublicTradeConsumer(_RecordingLookup(), seen_ids_per_pair=10)
        narrow.restore_state(state)
        result = _consume_acked(narrow, _PAIR, _ring_items(20))
        assert [trade.volume for trade in result.new_trades] == [1.0, 2.0]
        assert result.ring_duplicates == 8


class TestParseWalutomatDayExchanges:
    """Tests for the pure ``dayExchanges`` daily volume reader."""

    def test_reads_daily_figures_ascending_with_latest(self) -> None:
        """Verify typed daily figures come back in day order.

        Given: A newest-first ``dayExchanges`` snapshot of three days,
        When: parse_walutomat_day_exchanges runs,
        Then: The figures are ascending by day, the latest figure is the
            most recent day, and nothing is counted as malformed.
        """
        result = parse_walutomat_day_exchanges(
            _PAIR,
            [
                {"day": "2026-08-05T00:00:00Z", "volume": 5772895.4},
                {"day": "2026-08-04T00:00:00Z", "volume": 4100000.0},
                {"day": "2026-08-03T00:00:00Z", "volume": 0.0},
            ],
        )
        assert [figure.day for figure in result.daily] == [
            date(2026, 8, 3),
            date(2026, 8, 4),
            date(2026, 8, 5),
        ]
        assert [figure.volume for figure in result.daily] == [0.0, 4100000.0, 5772895.4]
        assert result.latest is not None
        assert result.latest.day == date(2026, 8, 5)
        assert result.latest.volume == 5772895.4
        assert result.latest.pair == _PAIR
        assert result.malformed_items == 0
        assert result.duplicate_days == 0

    def test_malformed_days_never_drop_good_siblings(self) -> None:
        """Verify per-item validation isolates malformed daily items.

        Given: A snapshot mixing a schema-invalid item, a NaN volume, a
            negative volume, and one good day,
        When: parse_walutomat_day_exchanges runs,
        Then: The good day survives and three malformed items are counted.
        """
        result = parse_walutomat_day_exchanges(
            _PAIR,
            [
                {"volume": 100.0},
                {"day": "2026-08-04T00:00:00Z", "volume": float("nan")},
                {"day": "2026-08-03T00:00:00Z", "volume": -5.0},
                {"day": "2026-08-05T00:00:00Z", "volume": 123.45},
            ],
        )
        assert [figure.volume for figure in result.daily] == [123.45]
        assert result.malformed_items == 3

    def test_non_string_day_sibling_is_isolated(self) -> None:
        """Verify wrong-typed days never abort the daily batch.

        A ``day`` of ``123`` or ``None`` used to escape the validator as
        an ``AttributeError`` and discard the whole snapshot; it must be a
        counted per-item skip instead.

        Given: Siblings with ``day`` of an integer and ``None`` plus one
            good day,
        When: parse_walutomat_day_exchanges runs,
        Then: The good day survives and two malformed items are counted.
        """
        result = parse_walutomat_day_exchanges(
            _PAIR,
            [
                {"day": 123, "volume": 100.0},
                {"day": None, "volume": 50.0},
                {"day": "2026-08-05T00:00:00Z", "volume": 123.45},
            ],
        )
        assert [figure.volume for figure in result.daily] == [123.45]
        assert result.malformed_items == 2

    def test_duplicate_day_keeps_later_figure_and_counts(self) -> None:
        """Verify the pinned duplicate-day semantics.

        A day listed twice keeps the later payload item as the fresher
        venue figure and the duplication stays visible in the counter.

        Given: A snapshot listing the same day twice with different
            volumes,
        When: parse_walutomat_day_exchanges runs,
        Then: The later volume wins and one duplicate day is counted.
        """
        result = parse_walutomat_day_exchanges(
            _PAIR,
            [
                {"day": "2026-08-05T00:00:00Z", "volume": 100.0},
                {"day": "2026-08-05T00:00:00Z", "volume": 250.0},
            ],
        )
        assert [figure.volume for figure in result.daily] == [250.0]
        assert result.duplicate_days == 1

    def test_empty_snapshot_has_no_latest(self) -> None:
        """Verify the empty payload shape.

        Given: An empty ``dayExchanges`` snapshot,
        When: parse_walutomat_day_exchanges runs,
        Then: No figures, no latest, and zero counters come back.
        """
        result = parse_walutomat_day_exchanges(_PAIR, [])
        assert result.daily == ()
        assert result.latest is None
        assert result.malformed_items == 0
        assert result.duplicate_days == 0
