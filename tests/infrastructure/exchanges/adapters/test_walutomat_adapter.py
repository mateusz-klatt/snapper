"""Tests for the pure Walutomat public execution consumers.

Covers the deterministic id synthesis, ring-overlap and stored-id dedup,
the overflow-loss invariant, the pinned microsecond-truncation collision
semantics, malformed-item isolation, and the ``dayExchanges`` daily volume
reader. Everything under test is side-effect-free: the only mutation is the
consumer's own in-memory state and the injected lookup test double records
the calls it receives.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Any

from snapper.infrastructure.exchanges.adapters.walutomat import WalutomatPublicTradeConsumer
from snapper.infrastructure.exchanges.adapters.walutomat import parse_walutomat_day_exchanges
from snapper.infrastructure.exchanges.adapters.walutomat import walutomat_public_trade_id

_PAIR = "EUR_PLN"


class _RecordingLookup:
    """Injected stored-id lookup test double that records every call.

    Attributes:
        stored: Ids the double reports as already persisted.
        calls: The exact id batches the consumer asked about, in order.
    """

    def __init__(self, stored: frozenset[str] = frozenset()) -> None:
        """Initialize the double.

        Args:
            stored: Ids to report as already persisted.
        """
        self.stored = stored
        self.calls: list[list[str]] = []

    def __call__(self, ids: Sequence[str]) -> frozenset[str]:
        """Answer one batch lookup.

        Args:
            ids: Candidate ids the consumer wants checked.

        Returns:
            The subset of ``ids`` reported as already persisted.
        """
        self.calls.append(list(ids))
        return self.stored & frozenset(ids)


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
        When: consume runs for the first time,
        Then: All three come back oldest first with per-item fields intact
            and no overflow is reported.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        result = consumer.consume(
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
        assert result.overflow_loss_detected is False
        assert result.ring_duplicates == 0
        assert result.stored_duplicates == 0
        assert result.malformed_items == 0
        assert result.id_collisions == 0

    def test_overlapping_polls_deduplicate_by_ring_window(self) -> None:
        """Verify ring overlap dedup across consecutive polls.

        Given: A second snapshot sharing two executions with the first and
            adding one newer execution,
        When: consume runs on both snapshots,
        Then: The second poll returns only the new execution, counts two
            ring duplicates, and consults the stored lookup only for the
            unseen id.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        result = consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:18:30.000000Z", 4.2166, 10.0),
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [10.0]
        assert result.ring_duplicates == 2
        assert result.overflow_loss_detected is False
        assert len(lookup.calls) == 2
        assert len(lookup.calls[1]) == 1

    def test_identical_repeat_poll_skips_stored_lookup(self) -> None:
        """Verify a fully-overlapping poll never consults the lookup.

        Given: The same snapshot consumed twice,
        When: consume runs the second time,
        Then: Everything is a ring duplicate and the stored lookup receives
            no second call.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        consumer.consume(_PAIR, snapshot)
        result = consumer.consume(_PAIR, snapshot)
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
        result = consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:23.591000Z", 4.2161, 700.0),
            ],
        )
        assert [trade.volume for trade in result.new_trades] == [20.0]
        assert result.stored_duplicates == 1
        assert result.ring_duplicates == 0

    def test_overflow_detected_when_oldest_returned_trade_is_unseen(self) -> None:
        """Verify the overflow-loss invariant fires on a disjoint snapshot.

        Given: A first poll, then a snapshot whose oldest execution is
            unseen and strictly newer than everything already observed,
        When: consume runs on the second snapshot,
        Then: The overflow loss is detected and counted while the trades
            are still returned.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        consumer.consume(_PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        result = consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:20:01.000000Z", 4.2170, 5.0),
                _item("2026-08-05T11:20:00.000000Z", 4.2169, 6.0),
            ],
        )
        assert result.overflow_loss_detected is True
        assert [trade.volume for trade in result.new_trades] == [6.0, 5.0]
        assert consumer.counters.overflow_loss_events == 1

    def test_overflow_not_detected_on_first_poll(self) -> None:
        """Verify the seeding poll can never testify to loss.

        Given: A fresh consumer,
        When: consume runs for the first time on a pair,
        Then: No overflow loss is reported.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        result = consumer.consume(_PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        assert result.overflow_loss_detected is False
        assert consumer.counters.overflow_loss_events == 0

    def test_overflow_not_detected_when_unseen_oldest_is_not_newer(self) -> None:
        """Verify an unseen-but-older oldest execution stays undetected.

        The invariant testifies to loss only when the oldest returned
        execution is strictly newer than the newest already observed; an
        unseen id with an older timestamp is ambiguous and must not count.

        Given: A poll that observed a newer execution, then a snapshot
            whose oldest item is unseen but older than that observation,
        When: consume runs on the second snapshot,
        Then: No overflow loss is reported.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        consumer.consume(_PAIR, [_item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0)])
        result = consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
                _item("2026-08-05T11:18:24.000000Z", 4.2164, 30.0),
            ],
        )
        assert result.overflow_loss_detected is False
        assert [trade.volume for trade in result.new_trades] == [30.0]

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
        result = consumer.consume(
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

        Given: Two polls carrying nanosecond-distinct twins of the same
            truncated identity,
        When: consume runs on the second poll,
        Then: The twin counts as a ring duplicate, not a collision.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        consumer.consume(_PAIR, [_item("2026-08-05T11:19:52.982669695Z", 4.2161, 700.0)])
        result = consumer.consume(_PAIR, [_item("2026-08-05T11:19:52.982669199Z", 4.2161, 700.0)])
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
        result = consumer.consume(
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
        result = consumer.consume(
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

    def test_empty_snapshot_is_a_no_op(self) -> None:
        """Verify an empty payload changes nothing.

        Given: A fresh consumer,
        When: consume runs on an empty snapshot,
        Then: Nothing is returned, nothing is counted, and a later first
            real poll still seeds without reporting overflow.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup)
        empty = consumer.consume(_PAIR, [])
        assert empty.new_trades == ()
        assert empty.overflow_loss_detected is False
        assert lookup.calls == []
        seeded = consumer.consume(_PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        assert seeded.overflow_loss_detected is False
        assert len(seeded.new_trades) == 1

    def test_empty_snapshot_keeps_existing_state(self) -> None:
        """Verify a transient empty snapshot does not wipe dedup state.

        Given: A seeded pair, an empty snapshot, and then the original
            snapshot again,
        When: consume runs on all three,
        Then: The final poll deduplicates against the preserved window
            instead of re-announcing the ring.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        snapshot = [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)]
        consumer.consume(_PAIR, snapshot)
        consumer.consume(_PAIR, [])
        result = consumer.consume(_PAIR, snapshot)
        assert result.new_trades == ()
        assert result.ring_duplicates == 1
        assert result.overflow_loss_detected is False

    def test_seen_window_evicts_longest_unobserved_ids(self) -> None:
        """Verify the bounded window drops the oldest ids beyond capacity.

        Given: A consumer whose per-pair window holds two ids and a
            three-execution snapshot,
        When: The same snapshot is consumed twice,
        Then: The evicted oldest id reaches the stored lookup again while
            the two retained ids are ring duplicates.
        """
        lookup = _RecordingLookup()
        consumer = WalutomatPublicTradeConsumer(lookup, seen_ids_per_pair=2)
        snapshot = [
            _item("2026-08-05T11:18:25.000000Z", 4.2165, 50.0),
            _item("2026-08-05T11:18:24.000000Z", 4.2164, 30.0),
            _item("2026-08-05T11:18:23.000000Z", 4.2163, 20.0),
        ]
        consumer.consume(_PAIR, snapshot)
        result = consumer.consume(_PAIR, snapshot)
        assert result.ring_duplicates == 2
        assert [trade.volume for trade in result.new_trades] == [20.0]
        assert len(lookup.calls[1]) == 1

    def test_pairs_are_tracked_independently(self) -> None:
        """Verify per-pair isolation of dedup state and the invariant.

        Given: Two pairs polled through one consumer,
        When: The second pair sees executions newer than the first pair's,
        Then: Neither pair's state affects the other and no overflow is
            reported.
        """
        consumer = WalutomatPublicTradeConsumer(_RecordingLookup())
        first = consumer.consume(_PAIR, [_item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0)])
        second = consumer.consume("USD_PLN", [_item("2026-08-05T11:25:00.000000Z", 3.6401, 40.0)])
        assert len(first.new_trades) == 1
        assert len(second.new_trades) == 1
        assert second.overflow_loss_detected is False
        assert second.new_trades[0].pair == "USD_PLN"

    def test_counters_accumulate_across_polls(self) -> None:
        """Verify the lifetime counters sum every accounted outcome.

        Given: A sequence of polls producing new trades, ring duplicates,
            stored duplicates, malformed items, collisions, and an
            overflow event,
        When: The counters property is read,
        Then: Every lifetime counter matches the accumulated outcomes.
        """
        stored_ts = datetime(2026, 8, 5, 11, 18, 21, tzinfo=UTC)
        stored_id = walutomat_public_trade_id(stored_ts, 4.2159, 15.0)
        lookup = _RecordingLookup(stored=frozenset({stored_id}))
        consumer = WalutomatPublicTradeConsumer(lookup)
        consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:18:23.593000Z", 4.2163, 20.0),
                _item("2026-08-05T11:18:21.000000Z", 4.2159, 15.0),
                {"volume": 1.0},
            ],
        )
        consumer.consume(
            _PAIR,
            [
                _item("2026-08-05T11:20:01.982669695Z", 4.2170, 5.0),
                _item("2026-08-05T11:20:01.982669199Z", 4.2170, 5.0),
            ],
        )
        counters = consumer.counters
        assert counters.new_trades == 2
        assert counters.ring_duplicates == 0
        assert counters.stored_duplicates == 1
        assert counters.malformed_items == 1
        assert counters.id_collisions == 1
        assert counters.overflow_loss_events == 1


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
