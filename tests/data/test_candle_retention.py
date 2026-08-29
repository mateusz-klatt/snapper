"""Contracts for the plane-scoped candle retention engine.

The row tier runs against a real SQLite database, because the whole point
of the flat-bar signature and the forex-evidence join is that they must
be right in SQL, not in Python. The leaf tier is exercised against a
mocked catalog: it delegates every mutation to
:mod:`snapper.data.daily_partitions`, so what is worth pinning here is
WHICH leaves it selects and that it never invents its own DDL.
"""

from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy import event
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Engine

from snapper.application.retention.candle_policies import MAX_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import CandlePlane
from snapper.application.retention.candle_policies import CandlePlanePolicy
from snapper.application.retention.candle_policies import CandleRetentionMechanism
from snapper.application.retention.candle_policies import build_candle_policies
from snapper.data import candle_retention
from snapper.data.candle_retention import CandleLeafDetachError
from snapper.data.candle_retention import CandleRetentionError
from snapper.data.candle_retention import CandleSweepBounds
from snapper.data.candle_retention import count_eligible_rows
from snapper.data.candle_retention import plan_expired_leaves
from snapper.data.candle_retention import plane_predicate
from snapper.data.candle_retention import sweep_flat_candles
from snapper.data.daily_partitions import DailyPartitionError
from snapper.data.daily_partitions import LifecycleAction
from snapper.data.daily_partitions import LifecycleResult
from snapper.data.daily_partitions import PartitionInspection
from snapper.data.daily_partitions import PartitionRef
from snapper.data.daily_partitions import RelationState
from snapper.data.daily_partitions import current_utc_anchor
from snapper.data.daily_partitions import daily_leaf_day
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol

_WRITE_TS = datetime(2026, 8, 27, tzinfo=UTC)
_ANCHOR_DAY = date(2026, 8, 27)
_FOREX_INSTRUMENT = "inst-fx"
_CRYPTO_INSTRUMENT = "inst-btc"
_ORPHAN_INSTRUMENT = "inst-orphan"


def _policies(
    flat_forex_days: int = 120,
    flat_other_days: int = 7,
    real_days: int = 730,
) -> tuple[CandlePlanePolicy, ...]:
    """Build the validated plane policies for a test."""
    return build_candle_policies(
        flat_forex_days=flat_forex_days,
        flat_other_days=flat_other_days,
        real_days=real_days,
    )


def _seed_catalog(engine: Engine) -> None:
    """Insert one forex symbol, one crypto symbol and their instruments.

    The crypto symbol carries a CLOSED earlier version so the "ever
    forex" rule has something to be wrong about if it ever narrowed to
    active rows.
    """
    with engine.begin() as connection:
        connection.execute(
            Symbol.__table__.insert(),
            [
                dict(
                    public_id="sym-fx",
                    native_symbol="EUR-PLN",
                    base="EUR",
                    quote="PLN",
                    asset_type="forex",
                    session_id="test",
                    sequence_id=1,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                    created_at=_WRITE_TS,
                ),
                dict(
                    public_id="sym-btc",
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    session_id="test",
                    sequence_id=2,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                    created_at=_WRITE_TS,
                ),
            ],
        )
        connection.execute(
            Instrument.__table__.insert(),
            [
                dict(
                    public_id=_FOREX_INSTRUMENT,
                    symbol_public_id="sym-fx",
                    exchange="walutomat",
                    session_id="test",
                    sequence_id=3,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                ),
                dict(
                    public_id=_CRYPTO_INSTRUMENT,
                    symbol_public_id="sym-btc",
                    exchange="kraken",
                    session_id="test",
                    sequence_id=4,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                ),
                dict(
                    public_id=_ORPHAN_INSTRUMENT,
                    symbol_public_id="sym-missing",
                    exchange="kraken",
                    session_id="test",
                    sequence_id=5,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                ),
            ],
        )


def _candle_row(
    public_id: str,
    instrument_public_id: str,
    open_at: datetime,
    **overrides: object,
) -> dict[str, object]:
    """Build one candle insert mapping with flat-bar defaults.

    Every column that makes a bar FLAT carries its flat value here, so a
    test names only the conjunct it is deliberately breaking.
    """
    row: dict[str, object] = dict(
        public_id=public_id,
        instrument_public_id=instrument_public_id,
        open_at=open_at,
        timeframe="1m",
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        volume=0.0,
        vwap=1.0,
        trades=0,
        source="synthesized",
        complete=True,
        session_id="test",
        sequence_id=abs(hash(public_id)) % 1_000_000,
        timestamp=_WRITE_TS,
        known_to=KNOWN_TO_MAX,
    )
    row.update(overrides)
    return row


def _insert_candles(engine: Engine, rows: list[dict[str, object]]) -> None:
    """Insert prepared candle rows."""
    with engine.begin() as connection:
        connection.execute(Candle.__table__.insert(), rows)


def _live_public_ids(engine: Engine) -> list[str]:
    """Return every surviving candle public id, sorted."""
    with engine.connect() as connection:
        return sorted(connection.execute(select(Candle.public_id)).scalars().all())


def _row_count(engine: Engine) -> int:
    """Return the surviving candle row count."""
    with engine.connect() as connection:
        return int(connection.execute(select(func.count()).select_from(Candle)).scalar_one())


def _surviving_rows(engine: Engine) -> list[tuple[str, str, int]]:
    """Return ``(public_id, source, trades)`` for every surviving candle.

    A bare row COUNT cannot tell "the flat version went and the real one
    stayed" apart from its exact inverse, so every SCD2 assertion names
    the columns that make a bar real.
    """
    with engine.connect() as connection:
        rows = connection.execute(select(Candle.public_id, Candle.source, Candle.trades)).all()
    return sorted((str(row[0]), str(row[1]), int(row[2])) for row in rows)


def _future_anchor() -> date:
    """Return a UTC date the real clock has not reached yet."""
    return datetime.now(UTC).date() + timedelta(days=1)


@pytest.fixture
def seeded_engine(tmp_path: Path) -> Engine:
    """Build a SQLite database with the symbol and instrument catalog."""
    engine = create_engine(f"sqlite:///{tmp_path / 'candle-retention.db'}", future=True)
    Base.metadata.create_all(engine)
    _seed_catalog(engine)
    return engine


class TestDailyLeafDay:
    """Recovering the event day from a canonical leaf relation name."""

    def test_parses_a_canonical_leaf(self) -> None:
        """A ``candles_dYYYYMMDD`` name yields its UTC day."""
        assert daily_leaf_day("candles", "candles_d20260801") == date(2026, 8, 1)

    def test_refuses_a_foreign_prefix(self) -> None:
        """The DEFAULT child and other tables' leaves yield no day."""
        assert daily_leaf_day("candles", "candles_default") is None
        assert daily_leaf_day("candles", "trades_d20260801") is None

    def test_refuses_an_unparseable_suffix(self) -> None:
        """A hand-created leaf with a bad date yields no day, not a guess."""
        assert daily_leaf_day("candles", "candles_d99999999") is None


class TestPlanePredicate:
    """Which rows each plane claims."""

    def test_real_plane_has_no_row_predicate(self) -> None:
        """Asking the real plane for a row predicate is a refusal."""
        with pytest.raises(CandleRetentionError, match="daily leaf detach"):
            plane_predicate(CandlePlane.REAL, _ANCHOR_DAY)


class TestFlatSignature:
    """The four-conjunct flat-bar signature, proven in SQL."""

    def test_only_flat_1m_synthesized_zero_bars_are_eligible(self, seeded_engine: Engine) -> None:
        """Each of the four conjuncts alone protects a real observation."""
        old = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
        _insert_candles(
            seeded_engine,
            [
                _candle_row("flat", _CRYPTO_INSTRUMENT, old),
                _candle_row("native", _CRYPTO_INSTRUMENT, old.replace(minute=1), source="native"),
                _candle_row("rollup", _CRYPTO_INSTRUMENT, old.replace(minute=2), timeframe="5m"),
                _candle_row("traded", _CRYPTO_INSTRUMENT, old.replace(minute=3), trades=4),
                _candle_row("volumed", _CRYPTO_INSTRUMENT, old.replace(minute=4), volume=2.5),
            ],
        )
        with seeded_engine.connect() as connection:
            eligible = count_eligible_rows(connection, CandlePlane.FLAT_OTHER, _ANCHOR_DAY)
        assert eligible == 1

    def test_walutomat_shaped_real_bars_are_never_swept(self, seeded_engine: Engine) -> None:
        """A real bar with volume 0 and trades 0 survives on ``source``."""
        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    "walutomat-real",
                    _FOREX_INSTRUMENT,
                    datetime(2020, 1, 1, tzinfo=UTC),
                    source="native",
                )
            ],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_FOREX, _ANCHOR_DAY) == 0


class TestAgeBoundaries:
    """Behaviour exactly at, just before and just after the cutoff."""

    def test_cutoff_day_itself_is_retained(self, seeded_engine: Engine) -> None:
        """Midnight of the cutoff day is inside the retained window."""
        cutoff = _ANCHOR_DAY - timedelta(days=7)
        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    "on-cutoff",
                    _CRYPTO_INSTRUMENT,
                    datetime(cutoff.year, cutoff.month, cutoff.day, tzinfo=UTC),
                )
            ],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, cutoff) == 0

    def test_one_minute_before_the_cutoff_is_eligible(self, seeded_engine: Engine) -> None:
        """The last minute of the previous day falls out."""
        cutoff = date(2026, 8, 20)
        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    "just-before",
                    _CRYPTO_INSTRUMENT,
                    datetime(2026, 8, 19, 23, 59, tzinfo=UTC),
                )
            ],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, cutoff) == 1

    def test_one_minute_after_the_cutoff_is_retained(self, seeded_engine: Engine) -> None:
        """The first minute of the cutoff day is kept."""
        cutoff = date(2026, 8, 20)
        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    "just-after",
                    _CRYPTO_INSTRUMENT,
                    datetime(2026, 8, 20, 0, 1, tzinfo=UTC),
                )
            ],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, cutoff) == 0

    def test_empty_table_reports_zero(self, seeded_engine: Engine) -> None:
        """An empty plane is a zero, not a failure."""
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, _ANCHOR_DAY) == 0


class TestForexClassification:
    """Which instruments earn the long flat horizon."""

    def test_forex_and_non_forex_land_in_different_planes(self, seeded_engine: Engine) -> None:
        """The join separates the two flat planes without overlap.

        The two plane counts are deliberately UNEQUAL. A symmetric
        fixture would report the same pair of numbers whether the planes
        were assigned correctly or swapped, so it could not detect the
        very confusion it is named for.
        """
        old = datetime(2026, 1, 1, tzinfo=UTC)
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fx", _FOREX_INSTRUMENT, old),
                _candle_row("crypto-a", _CRYPTO_INSTRUMENT, old),
                _candle_row("crypto-b", _CRYPTO_INSTRUMENT, old.replace(minute=1)),
                _candle_row("crypto-c", _CRYPTO_INSTRUMENT, old.replace(minute=2)),
            ],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_FOREX, _ANCHOR_DAY) == 1
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, _ANCHOR_DAY) == 3

    def test_a_symbol_that_was_ever_forex_keeps_the_long_horizon(
        self, seeded_engine: Engine
    ) -> None:
        """A flip-flop to crypto must not retro-shorten the horizon."""
        with seeded_engine.begin() as connection:
            connection.execute(
                Symbol.__table__.insert(),
                [
                    dict(
                        public_id="sym-flip",
                        native_symbol="XAU-USD",
                        base="XAU",
                        quote="USD",
                        asset_type="forex",
                        session_id="test",
                        sequence_id=90,
                        timestamp=_WRITE_TS,
                        known_to=_WRITE_TS,
                        created_at=_WRITE_TS,
                    ),
                    dict(
                        public_id="sym-flip",
                        native_symbol="XAU-USD",
                        base="XAU",
                        quote="USD",
                        asset_type="commodity",
                        session_id="test",
                        sequence_id=91,
                        timestamp=_WRITE_TS,
                        known_to=KNOWN_TO_MAX,
                        created_at=_WRITE_TS,
                    ),
                ],
            )
            connection.execute(
                Instrument.__table__.insert(),
                [
                    dict(
                        public_id="inst-flip",
                        symbol_public_id="sym-flip",
                        exchange="kraken",
                        session_id="test",
                        sequence_id=92,
                        timestamp=_WRITE_TS,
                        known_to=KNOWN_TO_MAX,
                    )
                ],
            )
        _insert_candles(
            seeded_engine,
            [_candle_row("flip", "inst-flip", datetime(2026, 1, 1, tzinfo=UTC))],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_FOREX, _ANCHOR_DAY) == 1
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, _ANCHOR_DAY) == 0

    def test_an_instrument_without_a_symbol_row_is_not_forex(self, seeded_engine: Engine) -> None:
        """An orphan instrument cannot be elected as a conversion plane."""
        _insert_candles(
            seeded_engine,
            [_candle_row("orphan", _ORPHAN_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC))],
        )
        with seeded_engine.connect() as connection:
            assert count_eligible_rows(connection, CandlePlane.FLAT_FOREX, _ANCHOR_DAY) == 0
            assert count_eligible_rows(connection, CandlePlane.FLAT_OTHER, _ANCHOR_DAY) == 1


class TestSweepFlatCandles:
    """The bounded, batched row tier."""

    def test_dry_run_counts_without_deleting(self, seeded_engine: Engine) -> None:
        """A dry run reports the plan and leaves every row in place."""
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fx", _FOREX_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
                _candle_row("crypto", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
            ],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=10, max_rows=100),
            )
        assert result.dry_run is True
        assert [report.eligible_rows for report in result.reports] == [1, 1]
        assert [report.deleted_rows for report in result.reports] == [0, 0]
        assert result.budget_exhausted is False
        assert _row_count(seeded_engine) == 2

    def test_apply_deletes_only_the_eligible_flat_rows(self, seeded_engine: Engine) -> None:
        """Real bars and in-horizon flats survive an applied sweep."""
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fx-old", _FOREX_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
                _candle_row("crypto-old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
                _candle_row("crypto-new", _CRYPTO_INSTRUMENT, datetime(2026, 8, 26, tzinfo=UTC)),
                _candle_row(
                    "crypto-real",
                    _CRYPTO_INSTRUMENT,
                    datetime(2026, 1, 2, tzinfo=UTC),
                    source="native",
                    trades=9,
                    volume=3.0,
                ),
            ],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=10, max_rows=100),
                dry_run=False,
            )
        assert result.dry_run is False
        assert [report.deleted_rows for report in result.reports] == [1, 1]
        assert _live_public_ids(seeded_engine) == ["crypto-new", "crypto-real"]

    def test_the_real_plane_is_skipped_by_the_row_tier(self, seeded_engine: Engine) -> None:
        """Only row-delete planes appear in a sweep result."""
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=10, max_rows=100),
            )
        assert [report.plane for report in result.reports] == [
            CandlePlane.FLAT_FOREX,
            CandlePlane.FLAT_OTHER,
        ]

    def test_deletes_across_several_committed_batches(self, seeded_engine: Engine) -> None:
        """A batch smaller than the backlog still clears the backlog."""
        rows = [
            _candle_row(
                f"crypto-{index}",
                _CRYPTO_INSTRUMENT,
                datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=index),
            )
            for index in range(7)
        ]
        _insert_candles(seeded_engine, rows)
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=2, max_rows=100),
                dry_run=False,
            )
        assert result.reports[1].deleted_rows == 7
        assert _row_count(seeded_engine) == 0

    def test_the_per_run_ceiling_stops_the_sweep_and_is_reported(
        self, seeded_engine: Engine
    ) -> None:
        """A ceiling below the backlog leaves the rest for the next run."""
        rows = [
            _candle_row(
                f"crypto-{index}",
                _CRYPTO_INSTRUMENT,
                datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=index),
            )
            for index in range(6)
        ]
        _insert_candles(seeded_engine, rows)
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=2, max_rows=3),
                dry_run=False,
            )
        assert result.reports[1].deleted_rows == 3
        assert result.budget_exhausted is True
        assert _row_count(seeded_engine) == 3

    def test_the_forex_plane_spends_the_budget_first(self, seeded_engine: Engine) -> None:
        """FX flats are never starved by the bulk plane."""
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fx-old", _FOREX_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
                _candle_row("crypto-old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
            ],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=5, max_rows=1),
                dry_run=False,
            )
        assert result.reports[0].deleted_rows == 1
        assert result.reports[1].deleted_rows == 0
        assert _live_public_ids(seeded_engine) == ["crypto-old"]

    def test_dry_run_reports_a_ceiling_breach(self, seeded_engine: Engine) -> None:
        """A dry run that exceeds the ceiling says so without deleting."""
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fx-old", _FOREX_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
                _candle_row("crypto-old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
            ],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=5, max_rows=1),
            )
        assert result.budget_exhausted is True
        assert _row_count(seeded_engine) == 2

    def test_a_superseded_flat_version_goes_while_its_real_successor_stays(
        self, seeded_engine: Engine
    ) -> None:
        """SCD2 versions are judged row by row, not by identity."""
        open_at = datetime(2026, 1, 1, tzinfo=UTC)
        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    "scd2",
                    _CRYPTO_INSTRUMENT,
                    open_at,
                    known_to=datetime(2026, 1, 1, 0, 5, tzinfo=UTC),
                ),
                _candle_row(
                    "scd2",
                    _CRYPTO_INSTRUMENT,
                    open_at,
                    source="native",
                    trades=3,
                    volume=1.5,
                ),
            ],
        )
        with seeded_engine.connect() as connection:
            sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=5, max_rows=100),
                dry_run=False,
            )
        assert _surviving_rows(seeded_engine) == [("scd2", "native", 3)]

    @pytest.mark.parametrize(
        ("batch_rows", "max_rows", "expected"),
        [(0, 100, "batch_rows"), (5, 0, "max_rows")],
    )
    def test_non_positive_bounds_refuse_before_any_read(
        self,
        seeded_engine: Engine,
        batch_rows: int,
        max_rows: int,
        expected: str,
    ) -> None:
        """A zero bound is a configuration error, not an empty sweep."""
        with (
            seeded_engine.connect() as connection,
            pytest.raises(CandleRetentionError, match=expected),
        ):
            sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=batch_rows, max_rows=max_rows),
            )

    def test_refuses_a_connection_that_already_owns_a_transaction(
        self, seeded_engine: Engine
    ) -> None:
        """The sweep commits per batch and must not steal a caller's work."""
        with seeded_engine.connect() as connection:
            connection.begin()
            with pytest.raises(CandleRetentionError, match="no active transaction"):
                sweep_flat_candles(
                    connection,
                    _policies(),
                    _ANCHOR_DAY,
                    CandleSweepBounds(batch_rows=5, max_rows=100),
                )

    def test_a_batch_above_the_parameter_ceiling_refuses_before_any_delete(
        self, seeded_engine: Engine
    ) -> None:
        """An oversized batch is a refusal, not a mid-run OperationalError.

        The delete binds one parameter per row, so a batch larger than
        the backend's variable limit fails only once a batch that big is
        actually assembled — after earlier batches have committed.
        """
        _insert_candles(
            seeded_engine,
            [_candle_row("crypto-old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC))],
        )
        with (
            seeded_engine.connect() as connection,
            pytest.raises(CandleRetentionError, match=f"must not exceed {MAX_SWEEP_BATCH_ROWS}"),
        ):
            sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=MAX_SWEEP_BATCH_ROWS + 1, max_rows=100),
                dry_run=False,
            )
        assert _row_count(seeded_engine) == 1

    def test_the_ceiling_value_itself_is_accepted(self, seeded_engine: Engine) -> None:
        """The bound is inclusive: the documented maximum still runs."""
        _insert_candles(
            seeded_engine,
            [_candle_row("crypto-old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC))],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                _ANCHOR_DAY,
                CandleSweepBounds(batch_rows=MAX_SWEEP_BATCH_ROWS, max_rows=100),
                dry_run=False,
            )
        assert result.reports[1].deleted_rows == 1

    def test_a_future_anchor_is_refused_before_any_row_is_deleted(
        self, seeded_engine: Engine
    ) -> None:
        """An anchor ahead of the clock would sweep bars written minutes ago.

        The row tier has no second barrier behind this one: unlike the
        leaf tier, nothing downstream re-checks the operator's date, so
        a future anchor with ``--apply`` empties the whole flat corpus.
        """
        _insert_candles(
            seeded_engine,
            [
                _candle_row("fresh", _CRYPTO_INSTRUMENT, datetime.now(UTC) - timedelta(minutes=5)),
                _candle_row("old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC)),
            ],
        )
        with (
            seeded_engine.connect() as connection,
            pytest.raises(ValueError, match="future anchor"),
        ):
            sweep_flat_candles(
                connection,
                _policies(),
                _future_anchor(),
                CandleSweepBounds(batch_rows=5, max_rows=100),
                dry_run=False,
            )
        assert _row_count(seeded_engine) == 2

    def test_a_past_anchor_stays_legal(self, seeded_engine: Engine) -> None:
        """Replaying an interrupted run against an earlier date is allowed."""
        _insert_candles(
            seeded_engine,
            [_candle_row("old", _CRYPTO_INSTRUMENT, datetime(2026, 1, 1, tzinfo=UTC))],
        )
        with seeded_engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                _policies(),
                datetime.now(UTC).date() - timedelta(days=1),
                CandleSweepBounds(batch_rows=5, max_rows=100),
            )
        assert result.reports[1].eligible_rows == 1

    def test_the_delete_names_the_partition_key_and_never_orders(
        self, seeded_engine: Engine
    ) -> None:
        """The emitted SQL must let PostgreSQL prune leaves.

        ``candles`` is ``PARTITION BY RANGE (open_at)`` with only LOCAL
        primary keys, so a DELETE carrying just ``id IN (...)`` touches
        every attached child and an ``ORDER BY id`` forces a sort across
        all of them. Neither is visible on SQLite, which is exactly why
        the emitted text is asserted rather than the outcome.
        """
        statements: list[str] = []

        def record(**event: object) -> None:
            """Capture every statement the sweep sends to the driver."""
            statements.append(str(event["statement"]))

        _insert_candles(
            seeded_engine,
            [
                _candle_row(
                    f"crypto-{index}",
                    _CRYPTO_INSTRUMENT,
                    datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=index),
                )
                for index in range(3)
            ],
        )
        event.listen(seeded_engine, "before_cursor_execute", record, named=True)
        try:
            with seeded_engine.connect() as connection:
                sweep_flat_candles(
                    connection,
                    _policies(),
                    _ANCHOR_DAY,
                    CandleSweepBounds(batch_rows=2, max_rows=100),
                    dry_run=False,
                )
        finally:
            event.remove(seeded_engine, "before_cursor_execute", record)
        deletes = [text for text in statements if text.lstrip().upper().startswith("DELETE")]
        selections = [text for text in statements if "SELECT candles.id" in text]
        assert deletes
        assert all("open_at" in text for text in deletes)
        assert selections
        assert all("ORDER BY" not in text for text in selections)


def _inspection(partitions: tuple[PartitionRef, ...]) -> PartitionInspection:
    """Build a partitioned topology report for the leaf-tier tests."""
    return PartitionInspection(
        table="candles",
        state=RelationState.PARTITIONED,
        partition_key="RANGE (open_at)",
        partitions=partitions,
        default_attached=True,
        default_has_rows=False,
        future_leaf_count=14,
        future_leaf_alarm=False,
    )


def _detach_result(statement: str) -> LifecycleResult:
    """Build one planned DETACH lifecycle result."""
    return LifecycleResult(
        table="candles",
        action=LifecycleAction.PLANNED,
        statements=(statement,),
        future_leaf_count=14,
        future_leaf_alarm=False,
    )


def _leaf(day: date) -> PartitionRef:
    """Build the canonical daily leaf reference for one UTC event day."""
    return PartitionRef(
        name=f"candles_d{day.strftime('%Y%m%d')}",
        bound="FOR VALUES FROM (..) TO (..)",
    )


def _mock_connection() -> MagicMock:
    """Build a connection double that owns no caller transaction."""
    connection = MagicMock(spec=Connection)
    connection.in_transaction.return_value = False
    return connection


class TestPlanExpiredLeaves:
    """The real-bar tier, which selects leaves and delegates the DDL."""

    def test_refuses_a_row_delete_plane(self) -> None:
        """A flat plane cannot be expired by detaching a leaf."""
        policy = CandlePlanePolicy(
            plane=CandlePlane.FLAT_OTHER,
            retain_days=7,
            mechanism=CandleRetentionMechanism.ROW_DELETE,
        )
        with pytest.raises(CandleRetentionError, match="row delete"):
            plan_expired_leaves(MagicMock(spec=Connection), policy, _ANCHOR_DAY, 32)

    def test_selects_only_leaves_beyond_the_real_horizon(self) -> None:
        """Retained leaves, the DEFAULT child and foreign names are skipped."""
        policy = _policies(real_days=365)[2]
        partitions = (
            PartitionRef(name="candles_d20240101", bound="FOR VALUES FROM (..) TO (..)"),
            PartitionRef(name="candles_d20260801", bound="FOR VALUES FROM (..) TO (..)"),
            PartitionRef(name="candles_default", bound="DEFAULT"),
        )
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION x"),
            ) as detach_mock,
        ):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
        assert plan.days == (date(2024, 1, 1),)
        assert plan.statements == ("ALTER TABLE candles DETACH PARTITION x",)
        assert plan.applied is False
        assert plan.truncated is False
        assert detach_mock.call_args.kwargs["dry_run"] is True

    def test_the_cutoff_day_leaf_is_retained_and_the_day_before_is_detached(self) -> None:
        """The leaf tier's boundary is exclusive, exactly like the row tier.

        This is the irreversible tier: a leaf holds a whole day of real
        observations and DETACH is not undone by re-running. An
        off-by-one here is worth more than an off-by-one on the flats,
        so the boundary is pinned on both sides.
        """
        policy = _policies(real_days=365)[2]
        cutoff = _ANCHOR_DAY - timedelta(days=365)
        partitions = (_leaf(cutoff), _leaf(cutoff - timedelta(days=1)))
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION x"),
            ),
        ):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
        assert plan.cutoff_day == cutoff
        assert plan.days == (cutoff - timedelta(days=1),)

    def test_the_lifecycle_anchor_is_the_real_clock_not_the_operator_date(self) -> None:
        """``--today`` moves this module's cutoff only, never the DDL anchor.

        The lifecycle module re-checks its own thirty-day ``candles``
        horizon against whatever anchor it is handed. Handing it the
        operator's date instead of the wall clock would let a shifted
        anchor move that second barrier too, collapsing two independent
        guards into one.
        """
        policy = _policies(real_days=365)[2]
        operator_anchor = datetime.now(UTC).date() - timedelta(days=7)
        connection = _mock_connection()
        with (
            patch.object(
                candle_retention, "inspect", return_value=_inspection((_leaf(date(2024, 1, 1)),))
            ) as inspect_mock,
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION x"),
            ) as detach_mock,
        ):
            plan_expired_leaves(connection, policy, operator_anchor, 32)
        expected = current_utc_anchor()
        assert expected.date() != operator_anchor
        assert detach_mock.call_args.args[3] == expected
        assert inspect_mock.call_args.args[2] == expected

    def test_a_future_anchor_is_refused_before_any_ddl(self) -> None:
        """The leaf tier refuses a future date rather than capping the damage."""
        policy = _policies(real_days=365)[2]
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect") as inspect_mock,
            pytest.raises(ValueError, match="future anchor"),
        ):
            plan_expired_leaves(connection, policy, _future_anchor(), 32)
        assert inspect_mock.call_count == 0

    def test_the_leaf_ceiling_truncates_the_pass_and_reports_it(self) -> None:
        """A cold start detaches a bounded slice and says more remain.

        Every DETACH takes ``ACCESS EXCLUSIVE`` on its leaf. Without a
        ceiling the first production run would walk every expired leaf in
        one unbroken sequence with no maintenance window.
        """
        policy = _policies(real_days=365)[2]
        partitions = tuple(_leaf(date(2024, 1, 1) + timedelta(days=index)) for index in range(4))
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION x"),
            ) as detach_mock,
        ):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 2)
        assert plan.days == (date(2024, 1, 1), date(2024, 1, 2))
        assert plan.truncated is True
        assert detach_mock.call_count == 2

    def test_a_refusal_part_way_through_reports_what_already_moved(self) -> None:
        """Partial DDL progress must survive the exception that stopped it."""
        policy = _policies(real_days=365)[2]
        partitions = tuple(_leaf(date(2024, 1, 1) + timedelta(days=index)) for index in range(3))
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                side_effect=[
                    _detach_result("ALTER TABLE candles DETACH PARTITION candles_d20240101"),
                    DailyPartitionError("refused: candles_default holds rows"),
                ],
            ),
            pytest.raises(CandleLeafDetachError) as excinfo,
        ):
            plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
        assert excinfo.value.detached_days == (date(2024, 1, 1),)
        assert excinfo.value.failed_day == date(2024, 1, 2)
        assert excinfo.value.statements == (
            "ALTER TABLE candles DETACH PARTITION candles_d20240101",
        )
        assert "already detached this run: 2024-01-01" in str(excinfo.value)

    def test_a_refusal_on_the_very_first_leaf_reports_no_progress(self) -> None:
        """Nothing moved is stated as such, not left to inference."""
        policy = _policies(real_days=365)[2]
        connection = _mock_connection()
        with (
            patch.object(
                candle_retention, "inspect", return_value=_inspection((_leaf(date(2024, 1, 1)),))
            ),
            patch.object(
                candle_retention,
                "detach",
                side_effect=DailyPartitionError("refused: candles_default holds rows"),
            ),
            pytest.raises(CandleLeafDetachError, match="already detached this run: none"),
        ):
            plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)

    def test_children_without_a_daily_date_are_reported_as_never_expiring(self) -> None:
        """``candles_legacy`` can never leave by this command, so it is named.

        Migration 0043 attached the entire pre-adoption history as one
        ``FROM (MINVALUE)`` leaf. It carries no daily date, so no cutoff
        can ever select it, and an operator reading only the configured
        horizon would conclude that history eventually frees space.
        """
        policy = _policies(real_days=365)[2]
        partitions = (
            _leaf(date(2024, 1, 1)),
            PartitionRef(name="candles_legacy", bound="FOR VALUES FROM (MINVALUE) TO (..)"),
            PartitionRef(name="candles_default", bound="DEFAULT"),
        )
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION x"),
            ),
        ):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
        assert plan.days == (date(2024, 1, 1),)
        assert plan.undated_partitions == ("candles_default", "candles_legacy")

    def test_a_non_positive_leaf_ceiling_refuses(self) -> None:
        """A zero ceiling is a configuration error, not an empty pass."""
        policy = _policies(real_days=365)[2]
        with pytest.raises(CandleRetentionError, match="max_leaves"):
            plan_expired_leaves(_mock_connection(), policy, _ANCHOR_DAY, 0)

    def test_apply_forwards_the_mutation_flag(self) -> None:
        """``--apply`` reaches the lifecycle module unchanged."""
        policy = _policies(real_days=365)[2]
        partitions = (PartitionRef(name="candles_d20240101", bound="FOR VALUES FROM (..) TO (..)"),)
        connection = _mock_connection()
        with (
            patch.object(candle_retention, "inspect", return_value=_inspection(partitions)),
            patch.object(
                candle_retention,
                "detach",
                return_value=_detach_result("ALTER TABLE candles DETACH PARTITION y"),
            ) as detach_mock,
        ):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32, dry_run=False)
        assert plan.applied is True
        assert detach_mock.call_args.kwargs["dry_run"] is False

    def test_reports_nothing_when_every_leaf_is_retained(self) -> None:
        """A young table plans no DDL at all."""
        policy = _policies()[2]
        partitions = (PartitionRef(name="candles_d20260801", bound="FOR VALUES FROM (..) TO (..)"),)
        connection = _mock_connection()
        with patch.object(candle_retention, "inspect", return_value=_inspection(partitions)):
            plan = plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
        assert plan.days == ()
        assert plan.statements == ()
        assert plan.undated_partitions == ()

    def test_refuses_a_connection_that_already_owns_a_transaction(
        self, seeded_engine: Engine
    ) -> None:
        """The leaf tier rolls back, so it must own its transaction too.

        It is a public module function, and the unconditional rollback
        after catalog inspection would otherwise discard a caller's
        in-flight work before the lifecycle module ever spoke.
        """
        policy = _policies()[2]
        with seeded_engine.connect() as connection:
            connection.begin()
            with pytest.raises(CandleRetentionError, match="no active transaction"):
                plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)

    def test_sqlite_is_refused_by_the_lifecycle_module(self, seeded_engine: Engine) -> None:
        """There are no partitions to detach without PostgreSQL."""
        policy = _policies()[2]
        with (
            seeded_engine.connect() as connection,
            pytest.raises(DailyPartitionError, match="require PostgreSQL"),
        ):
            plan_expired_leaves(connection, policy, _ANCHOR_DAY, 32)
