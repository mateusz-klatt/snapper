"""Tests for :meth:`SQLAlchemyRepository.get_latest_candle_open_at_by_exchange`.

Pins the per-exchange newest-candle contract consumed by the
market-data watchdog:

* one row per requested exchange with >=1 ACTIVE instrument, ordered
  by exchange;
* ``latest_open_at`` = maximum ``open_at`` across the exchange's
  active instruments, any timeframe, returned timezone-aware (the
  SQLite fixture round-trips through :class:`TZDateTime`, which is
  exactly the dialect the watchdog's silence arithmetic must survive);
* exchanges outside the requested set and instruments that are
  bitemporally closed at the reference instant are excluded;
* an exchange whose active instruments have no candle rows reports
  ``latest_open_at is None``.

A fixed reference ``now`` is injected into every call so the
active-instrument boundary assertions are deterministic.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Trade
from snapper.data.repository import SQLAlchemyRepository

_NOW = datetime(2026, 7, 2, 12, 0, tzinfo=UTC)
_PAST = _NOW - timedelta(hours=1)


@pytest.fixture
async def _repo() -> SQLAlchemyRepository:
    """Async fixture yielding a fresh in-memory aiosqlite repository."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()
    return repo


async def _add_instrument(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    exchange: str,
    known_to: datetime = KNOWN_TO_MAX,
    timestamp: datetime = _PAST,
) -> None:
    """Insert one instrument row (active unless ``known_to`` is closed)."""
    async with repo.session() as s:
        s.add(
            Instrument(
                public_id=public_id,
                symbol_public_id=f"sym-{public_id}",
                exchange=exchange,
                session_id="s-1",
                sequence_id=1,
                timestamp=timestamp,
                known_to=known_to,
            )
        )
        await s.commit()


async def _add_candle(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    instrument_public_id: str,
    open_at: datetime,
    timeframe: str = "1m",
) -> None:
    """Insert one candle row opening at ``open_at`` for the instrument."""
    async with repo.session() as s:
        s.add(
            Candle(
                public_id=public_id,
                instrument_public_id=instrument_public_id,
                open_at=open_at,
                timeframe=timeframe,
                open=1.0,
                high=1.2,
                low=0.9,
                close=1.1,
                volume=5.0,
                vwap=None,
                trades=None,
                session_id="s-1",
                sequence_id=1,
                timestamp=_PAST,
            )
        )
        await s.commit()


class TestLatestCandleOpenAtByExchange:
    """Contract of the per-exchange newest-candle freshness query."""

    @pytest.mark.asyncio
    async def test_returns_max_open_at_per_exchange_tz_aware(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """Newest candle wins per exchange and comes back timezone-aware.

        Given: Two kraken instruments with candles at different ages and
            a walutomat instrument with one candle,
        When: The freshness query runs over both exchanges,
        Then: Each exchange reports its maximum ``open_at`` as an aware
            UTC datetime, ordered by exchange name.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        await _add_instrument(_repo, public_id="i-k2", exchange="kraken")
        await _add_instrument(_repo, public_id="i-w1", exchange="walutomat")
        newest = _NOW - timedelta(minutes=2)
        await _add_candle(
            _repo, public_id="c-1", instrument_public_id="i-k1", open_at=_NOW - timedelta(hours=3)
        )
        await _add_candle(_repo, public_id="c-2", instrument_public_id="i-k2", open_at=newest)
        await _add_candle(
            _repo,
            public_id="c-3",
            instrument_public_id="i-w1",
            open_at=_NOW - timedelta(minutes=30),
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(
            exchanges=("kraken", "walutomat"), now=_NOW
        )
        assert [row["exchange"] for row in rows] == ["kraken", "walutomat"]
        kraken_latest = rows[0]["latest_open_at"]
        assert kraken_latest == newest
        assert kraken_latest is not None
        assert kraken_latest.tzinfo is not None
        walutomat_latest = rows[1]["latest_open_at"]
        assert walutomat_latest == _NOW - timedelta(minutes=30)

    @pytest.mark.asyncio
    async def test_any_timeframe_counts_toward_the_maximum(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """The maximum spans all timeframes, not only 1m.

        Given: One instrument whose newest candle row is a 5m candle,
        When: The freshness query runs,
        Then: The 5m candle's ``open_at`` is reported.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        await _add_candle(
            _repo,
            public_id="c-1m",
            instrument_public_id="i-k1",
            open_at=_NOW - timedelta(minutes=10),
        )
        await _add_candle(
            _repo,
            public_id="c-5m",
            instrument_public_id="i-k1",
            open_at=_NOW - timedelta(minutes=5),
            timeframe="5m",
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(exchanges=("kraken",), now=_NOW)
        assert rows[0]["latest_open_at"] == _NOW - timedelta(minutes=5)

    @pytest.mark.asyncio
    async def test_excludes_unrequested_exchanges_and_closed_instruments(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """Only requested exchanges and active instruments participate.

        Given: A polygon instrument with the newest candle overall, and
            a kraken exchange whose ONLY fresh candle hangs off a
            bitemporally closed instrument row,
        When: The freshness query runs for kraken alone,
        Then: Polygon produces no row and the closed instrument's fresh
            candle does not advance kraken's maximum.
        """
        await _add_instrument(_repo, public_id="i-p1", exchange="polygon")
        await _add_candle(
            _repo,
            public_id="c-p",
            instrument_public_id="i-p1",
            open_at=_NOW - timedelta(seconds=30),
        )
        await _add_instrument(_repo, public_id="i-k-live", exchange="kraken")
        await _add_instrument(
            _repo, public_id="i-k-closed", exchange="kraken", known_to=_NOW - timedelta(days=1)
        )
        await _add_candle(
            _repo,
            public_id="c-old",
            instrument_public_id="i-k-live",
            open_at=_NOW - timedelta(hours=2),
        )
        await _add_candle(
            _repo,
            public_id="c-fresh-on-closed",
            instrument_public_id="i-k-closed",
            open_at=_NOW - timedelta(minutes=1),
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(exchanges=("kraken",), now=_NOW)
        assert [row["exchange"] for row in rows] == ["kraken"]
        assert rows[0]["latest_open_at"] == _NOW - timedelta(hours=2)
        no_instruments = await _repo.get_latest_candle_open_at_by_exchange(
            exchanges=("kraken_futures",), now=_NOW
        )
        assert no_instruments == []

    @pytest.mark.asyncio
    async def test_exchange_without_candles_reports_none(self, _repo: SQLAlchemyRepository) -> None:
        """An active-but-candleless exchange reports ``None``.

        Given: A kraken_futures instrument with zero candle rows,
        When: The freshness query runs,
        Then: The exchange row is present with ``latest_open_at`` None.
        """
        await _add_instrument(_repo, public_id="i-f1", exchange="kraken_futures")
        rows = await _repo.get_latest_candle_open_at_by_exchange(
            exchanges=("kraken_futures",), now=_NOW
        )
        assert rows == [{"exchange": "kraken_futures", "latest_open_at": None}]

    @pytest.mark.asyncio
    async def test_defaults_reference_to_wall_clock_now(self, _repo: SQLAlchemyRepository) -> None:
        """Omitting ``now`` evaluates the active predicate at wall clock.

        Given: One currently-active instrument with one candle, its
            ``timestamp`` far in the past so ``timestamp <= now`` holds
            at any real wall-clock instant,
        When: The freshness query runs without an injected ``now``,
        Then: The exchange row is returned (the sentinel ``known_to``
            is active at any real wall-clock instant).
        """
        await _add_instrument(
            _repo,
            public_id="i-k1",
            exchange="kraken",
            timestamp=datetime(2020, 1, 1, tzinfo=UTC),
        )
        await _add_candle(
            _repo,
            public_id="c-1",
            instrument_public_id="i-k1",
            open_at=_NOW - timedelta(minutes=1),
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(exchanges=("kraken",))
        assert [row["exchange"] for row in rows] == ["kraken"]


class TestBoundedFreshnessFallback:
    """The three-day first pass must not hide an older newest candle."""

    @pytest.mark.asyncio
    async def test_silent_exchange_falls_back_to_full_history(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """An exchange silent for longer than the window keeps its true maximum.

        Given: A kraken instrument with a candle two minutes old and a
            walutomat instrument whose newest candle is ten days old,
        When: The freshness query runs over both exchanges,
        Then: Each exchange reports its own newest candle, in order.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        await _add_instrument(_repo, public_id="i-w1", exchange="walutomat")
        await _add_candle(
            _repo, public_id="c-k", instrument_public_id="i-k1", open_at=_NOW - timedelta(minutes=2)
        )
        await _add_candle(
            _repo, public_id="c-w", instrument_public_id="i-w1", open_at=_NOW - timedelta(days=10)
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(
            exchanges=("kraken", "walutomat"), now=_NOW
        )
        assert rows == [
            {"exchange": "kraken", "latest_open_at": _NOW - timedelta(minutes=2)},
            {"exchange": "walutomat", "latest_open_at": _NOW - timedelta(days=10)},
        ]

    @pytest.mark.asyncio
    async def test_window_prefers_recent_candle_over_older_history(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """A recent candle wins without consulting the older history.

        Given: One kraken instrument with candles ten days and one hour old,
        When: The freshness query runs,
        Then: The one-hour-old candle is reported.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        await _add_candle(
            _repo, public_id="c-old", instrument_public_id="i-k1", open_at=_NOW - timedelta(days=10)
        )
        await _add_candle(
            _repo, public_id="c-new", instrument_public_id="i-k1", open_at=_NOW - timedelta(hours=1)
        )
        rows = await _repo.get_latest_candle_open_at_by_exchange(exchanges=("kraken",), now=_NOW)
        assert rows == [{"exchange": "kraken", "latest_open_at": _NOW - timedelta(hours=1)}]


def _minute(
    public_id: str, instrument_public_id: str, age_minutes: int, timeframe: str, source: str
) -> Candle:
    """Build one candle row of the given origin, opened ``age_minutes`` ago."""
    return Candle(
        public_id=public_id,
        instrument_public_id=instrument_public_id,
        open_at=_NOW - timedelta(minutes=age_minutes),
        timeframe=timeframe,
        open=1.0,
        high=1.2,
        low=0.9,
        close=1.1,
        volume=5.0,
        source=source,
        session_id="s-1",
        sequence_id=1,
        timestamp=_PAST,
    )


class TestLiveCandleEvidence:
    """Contract of the query behind the live-candle alert."""

    @pytest.mark.asyncio
    async def test_only_recent_minutes_built_from_trades_count(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """Refilled and repaired candles do not prove that the live stream works.

        Given: A live-built candle, newer refilled, repaired and flat ones, and a
            newer live-built candle of another exchange.
        When: The evidence is read with the live-built candle inside the window.
        Then: That candle is reported, and no trade is looked up.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        await _add_instrument(_repo, public_id="i-f1", exchange="kraken_futures")
        live = _NOW - timedelta(minutes=8)
        async with _repo.session() as s:
            s.add_all(
                [
                    _minute("c-live", "i-k1", 8, "1m", "calculated"),
                    _minute("c-refilled", "i-k1", 2, "1m", "native"),
                    _minute("c-flat", "i-k1", 3, "1m", "synthesized"),
                    _minute("c-higher", "i-k1", 5, "5m", "calculated"),
                    _minute("c-futures", "i-f1", 1, "1m", "calculated"),
                ]
            )
            await s.commit()
        evidence = await _repo.get_live_candle_evidence(
            exchange="kraken", since=_NOW - timedelta(minutes=11), now=_NOW
        )
        assert evidence == {
            "latest_open_at": live,
            "trade_received_at": None,
            "trade_executed_at": None,
        }

    @pytest.mark.asyncio
    async def test_without_a_live_candle_the_newest_received_trade_is_reported(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """The trade tells a stopped stream from late trades.

        Given: A live-built candle before the window, and two stored trades.
        When: The evidence is read, also for an exchange without any data.
        Then: The trade received last is reported with its venue time, or nothing.
        """
        await _add_instrument(_repo, public_id="i-k1", exchange="kraken")
        received = _NOW - timedelta(seconds=5)
        executed = _NOW - timedelta(seconds=174)
        async with _repo.session() as s:
            s.add(_minute("c-old", "i-k1", 12, "1m", "calculated"))
            for index, (received_at, executed_at) in enumerate(
                ((_NOW - timedelta(minutes=3), _NOW - timedelta(minutes=3)), (received, executed))
            ):
                s.add(
                    Trade(
                        public_id=f"t-{index}",
                        instrument_public_id="i-k1",
                        price=1.0,
                        size=1.0,
                        side="buy",
                        trade_id=str(index),
                        executed_at=executed_at,
                        session_id="s-1",
                        sequence_id=index + 1,
                        timestamp=received_at,
                    )
                )
            await s.commit()
        since = _NOW - timedelta(minutes=11)
        evidence = await _repo.get_live_candle_evidence(exchange="kraken", since=since, now=_NOW)
        assert evidence == {
            "latest_open_at": None,
            "trade_received_at": received,
            "trade_executed_at": executed,
        }
        empty = await _repo.get_live_candle_evidence(exchange="walutomat", since=since, now=_NOW)
        assert list(empty.values()) == [None, None, None]
