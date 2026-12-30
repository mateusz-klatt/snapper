"""Verify migration 0093, ORM active-peak index declarations, and SQLite peak equivalence."""

import random
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from io import StringIO
from pathlib import Path
from typing import Protocol
from typing import cast
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioPnlCorrectionFrontier
from snapper.data.models import PortfolioPnlPoint
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import normalize_portfolio_pnl_valuation_ccy
from snapper.data.repository import normalize_portfolio_pnl_wallet_public_id
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_TABLE = "portfolio_pnl_points"
_INDEX = "ix_portfolio_pnl_points_active_peak"
_EXPECTED_PREDICATE = (
    "known_to = '9999-12-31T23:59:59+00:00' "
    "AND point_kind = 'sample' "
    "AND valuation_status = 'complete' "
    "AND cash_usd IS NOT NULL "
    "AND position_value_usd IS NOT NULL"
)
_EXPECTED_CREATE_SQL = (
    "CREATE INDEX ix_portfolio_pnl_points_active_peak ON portfolio_pnl_points "
    "(wallet_public_id, mode, valuation_ccy, epoch_public_id, calc_version, "
    "(cash_usd + position_value_usd) DESC NULLS LAST, point_time DESC) "
    f"WHERE {_EXPECTED_PREDICATE}"
)

WALLET_MAIN = "019d0000-0000-7000-8000-000000001256"
WALLET_NEG = "019d0000-0000-7000-8000-000000001257"
WALLET_EMPTY = "019d0000-0000-7000-8000-000000001258"
EPOCH_CUR = "019d0000-0000-7000-8000-00000000e101"
EPOCH_OLD = "019d0000-0000-7000-8000-00000000e102"
SESSION_ID = "019d0000-0000-7000-8000-000000005101"
T0 = datetime(2026, 7, 1, 0, 0, tzinfo=UTC)
_MINUTE = timedelta(minutes=1)


class _ActivePeakMigration(Protocol):
    """Typed surface of migration 0093."""

    revision: str
    down_revision: str | None

    def upgrade(self) -> None:
        """Apply migration 0093."""

    def downgrade(self) -> None:
        """Reverse migration 0093."""


_MIGRATION = cast(
    _ActivePeakMigration,
    import_module("snapper.data.migrations.versions.0093_portfolio_pnl_active_peak_index"),
)


@dataclass(frozen=True)
class PointRowSpec:
    """Compact specification for one synthetic PortfolioPnlPoint ORM row."""

    wallet_public_id: str
    mode: str
    valuation_ccy: str
    point_time: datetime
    point_kind: str
    epoch_public_id: str
    calc_version: str
    valuation_status: str
    cash_usd: float | None
    position_value_usd: float | None
    public_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime


def build_point_row(spec: PointRowSpec) -> PortfolioPnlPoint:
    """Construct a valid PortfolioPnlPoint ORM instance satisfying all table CHECKs.

    Args:
        spec: Synthetic point attributes and temporal version bounds.

    Returns:
        ORM row suitable for both SQLite and PostgreSQL insertion.
    """
    is_anchor = spec.point_kind == "anchor"
    is_complete = spec.valuation_status == "complete"
    return PortfolioPnlPoint(
        wallet_public_id=spec.wallet_public_id,
        mode=spec.mode,
        valuation_ccy=spec.valuation_ccy,
        point_time=spec.point_time,
        point_kind=spec.point_kind,
        epoch_public_id=spec.epoch_public_id,
        calc_version=spec.calc_version,
        valuation_status=spec.valuation_status,
        realized_pnl=0.0 if is_anchor else 1.25,
        fee_pnl=0.0,
        accrual_pnl=0.0,
        unrealized_pnl=0.0 if is_complete else None,
        external_flow_adjustment=0.0,
        cash_usd=spec.cash_usd,
        position_value_usd=spec.position_value_usd,
        drawdown=0.0 if is_complete and not is_anchor else None,
        mark_source="candle_1m" if is_complete else None,
        mark_time=spec.point_time if is_complete else None,
        watermarks_json='{"kraken": 1}',
        opening_basket_json='{"USD": 1000.0}' if is_anchor else None,
        contributions_json='{"USD": 0.0}' if is_anchor else None,
        public_id=spec.public_id,
        session_id=SESSION_ID,
        sequence_id=spec.sequence_id,
        timestamp=spec.timestamp,
        known_to=spec.known_to,
    )


def _uuid_for(seed: int, seq: int) -> str:
    """Build a deterministic UUIDv7-shaped string from seed and sequence counters."""
    return f"019d{seed:04x}-0000-7000-8000-{seq:012x}"


def _append_minute_variants(
    rng: random.Random,
    seed: int,
    minute_idx: int,
    rows: list[PortfolioPnlPoint],
    seq_start: int,
) -> int:
    """Append randomized SCD2 history and edge cases for one post-anchor minute.

    Includes peak-lowering SCD2 supersessions, complete retractions, Phase-5A
    nullable equity rows, incomplete rows, foreign epochs, and legacy versions.

    Args:
        rng: Deterministic random generator.
        seed: Integer seed namespace for deterministic UUIDs.
        minute_idx: Positive minute offset from ``T0``.
        rows: Output list receiving generated ORM rows.
        seq_start: Monotonic sequence counter start.

    Returns:
        Updated monotonic sequence counter.
    """
    seq = seq_start
    pt = T0 + minute_idx * _MINUTE
    t_write = pt + timedelta(minutes=2)
    t_close = pt + timedelta(minutes=3)
    pub_id = _uuid_for(seed, seq)
    seq += 1
    case = rng.choice(
        (
            "active_complete",
            "lowered_scd2_peak",
            "lowered_to_incomplete",
            "retracted_peak",
            "null_cash",
            "null_position",
            "foreign_epoch",
            "foreign_version",
            "absent",
        )
    )
    if case in ("lowered_scd2_peak", "lowered_to_incomplete", "retracted_peak"):
        old_cash = rng.uniform(5_000.0, 50_000.0)
        old_pos = rng.uniform(1_000.0, 20_000.0)
        rows.append(
            build_point_row(
                PointRowSpec(
                    WALLET_MAIN,
                    "live",
                    "USD",
                    pt,
                    "sample",
                    EPOCH_CUR,
                    PNL_SAMPLE_CALC_VERSION,
                    "complete",
                    old_cash,
                    old_pos,
                    pub_id,
                    seq,
                    t_write,
                    t_close,
                )
            )
        )
        seq += 1
    if case in ("active_complete", "lowered_scd2_peak"):
        rows.append(
            build_point_row(
                PointRowSpec(
                    WALLET_MAIN,
                    "live",
                    "USD",
                    pt,
                    "sample",
                    EPOCH_CUR,
                    PNL_SAMPLE_CALC_VERSION,
                    "complete",
                    rng.uniform(-400.0, 1_500.0),
                    rng.uniform(-200.0, 900.0),
                    pub_id,
                    seq,
                    t_close,
                    KNOWN_TO_MAX,
                )
            )
        )
        seq += 1
    elif case == "lowered_to_incomplete":
        rows.append(
            build_point_row(
                PointRowSpec(
                    WALLET_MAIN,
                    "live",
                    "USD",
                    pt,
                    "sample",
                    EPOCH_CUR,
                    PNL_SAMPLE_CALC_VERSION,
                    "incomplete",
                    None,
                    None,
                    pub_id,
                    seq,
                    t_close,
                    KNOWN_TO_MAX,
                )
            )
        )
        seq += 1
    elif case in ("null_cash", "null_position"):
        cash = None if case == "null_cash" else rng.uniform(100.0, 900.0)
        pos = rng.uniform(100.0, 900.0) if case == "null_cash" else None
        rows.append(
            build_point_row(
                PointRowSpec(
                    WALLET_MAIN,
                    "live",
                    "USD",
                    pt,
                    "sample",
                    EPOCH_CUR,
                    PNL_SAMPLE_CALC_VERSION,
                    "complete",
                    cash,
                    pos,
                    pub_id,
                    seq,
                    t_write,
                    KNOWN_TO_MAX,
                )
            )
        )
        seq += 1
    elif case in ("foreign_epoch", "foreign_version"):
        epoch = EPOCH_OLD if case == "foreign_epoch" else EPOCH_CUR
        ver = PNL_SAMPLE_CALC_VERSION if case == "foreign_epoch" else "5C.5"
        rows.append(
            build_point_row(
                PointRowSpec(
                    WALLET_MAIN,
                    "live",
                    "USD",
                    pt,
                    "sample",
                    epoch,
                    ver,
                    "complete",
                    99_999.0,
                    99_999.0,
                    pub_id,
                    seq,
                    t_write,
                    KNOWN_TO_MAX,
                )
            )
        )
        seq += 1
    return seq


def build_randomized_equivalence_dataset(
    seed: int,
) -> tuple[list[PortfolioPnlPoint], list[PortfolioPnlCorrectionFrontier]]:
    """Build a multi-scope randomized P&L dataset covering anchors, SCD2, negatives, and frontiers.

    Args:
        seed: Deterministic integer seed.

    Returns:
        Tuple of ``(points, frontiers)`` ready to insert into an empty schema.
    """
    rng = random.Random(seed)
    rows: list[PortfolioPnlPoint] = []
    seq = 1
    for wallet_idx, wallet in enumerate((WALLET_MAIN, WALLET_NEG, WALLET_EMPTY), start=1):
        rows.append(
            build_point_row(
                PointRowSpec(
                    wallet,
                    "live",
                    "USD",
                    T0,
                    "anchor",
                    EPOCH_CUR,
                    "5A.13",
                    "complete",
                    500_000.0 * wallet_idx,
                    250_000.0,
                    _uuid_for(seed, seq),
                    seq,
                    T0,
                    KNOWN_TO_MAX,
                )
            )
        )
        seq += 1
    for minute_idx in range(1, 65):
        seq = _append_minute_variants(rng, seed, minute_idx, rows, seq)
        if rng.random() < 0.65:
            pt = T0 + minute_idx * _MINUTE
            rows.append(
                build_point_row(
                    PointRowSpec(
                        WALLET_NEG,
                        "live",
                        "USD",
                        pt,
                        "sample",
                        EPOCH_CUR,
                        PNL_SAMPLE_CALC_VERSION,
                        "complete",
                        rng.uniform(-900.0, -50.0),
                        rng.uniform(-400.0, -10.0),
                        _uuid_for(seed, seq),
                        seq,
                        pt + _MINUTE,
                        KNOWN_TO_MAX,
                    )
                )
            )
            seq += 1
        if minute_idx % 7 == 0:
            pt = T0 + minute_idx * _MINUTE
            rows.append(
                build_point_row(
                    PointRowSpec(
                        WALLET_MAIN,
                        "paper",
                        "USD",
                        pt,
                        "sample",
                        EPOCH_CUR,
                        PNL_SAMPLE_CALC_VERSION,
                        "complete",
                        888_888.0,
                        111_111.0,
                        _uuid_for(seed, seq),
                        seq,
                        pt + _MINUTE,
                        KNOWN_TO_MAX,
                    )
                )
            )
            seq += 1
    frontier = PortfolioPnlCorrectionFrontier(
        wallet_public_id=WALLET_MAIN,
        mode="live",
        valuation_ccy="USD",
        epoch_public_id=EPOCH_CUR,
        calc_version=PNL_SAMPLE_CALC_VERSION,
        generation=2,
        revision=4,
        window_start=T0 + _MINUTE,
        next_minute=T0 + 42 * _MINUTE,
        tip=T0 + 64 * _MINUTE,
        as_of=T0 + 70 * _MINUTE,
        baseline_watermarks_json='{"kraken":1}',
        pending_watermarks_json='{"kraken":2}',
        repair_from=T0 + 28 * _MINUTE,
        prior_peak=None,
    )
    return rows, [frontier]


async def legacy_max_sample_peak(
    session: AsyncSession,
    query: PortfolioPnlSampleQuery,
    *,
    before: datetime,
    after: datetime | None = None,
) -> float | None:
    """Execute the pre-#1256 ``SELECT MAX(cash_usd + position_value_usd)`` reference query.

    Args:
        session: Open async SQLAlchemy session.
        query: Sample scope, epoch, calc version, and reconciliation flag.
        before: Strict upper bound on ``point_time``.
        after: Optional strict lower bound on ``point_time``.

    Returns:
        Scalar ``MAX(cash_usd + position_value_usd)`` or ``None``.
    """
    filters: list[sa.ColumnElement[bool]] = [
        PortfolioPnlPoint.known_to == KNOWN_TO_MAX,
        PortfolioPnlPoint.point_kind == "sample",
        PortfolioPnlPoint.wallet_public_id
        == normalize_portfolio_pnl_wallet_public_id(query.wallet_public_id),
        PortfolioPnlPoint.mode == query.mode,
        PortfolioPnlPoint.valuation_ccy
        == normalize_portfolio_pnl_valuation_ccy(query.valuation_ccy),
        PortfolioPnlPoint.epoch_public_id == query.epoch_public_id,
        PortfolioPnlPoint.calc_version == query.calc_version,
        PortfolioPnlPoint.valuation_status == "complete",
        PortfolioPnlPoint.point_time < before,
    ]
    if after is not None:
        filters.append(PortfolioPnlPoint.point_time > after)
    if query.require_reconciled:
        point = PortfolioPnlPoint
        frontier = PortfolioPnlCorrectionFrontier
        filters.append(
            ~sa.exists()
            .where(
                frontier.wallet_public_id == point.wallet_public_id,
                frontier.mode == point.mode,
                frontier.valuation_ccy == point.valuation_ccy,
                frontier.epoch_public_id == point.epoch_public_id,
                frontier.calc_version == point.calc_version,
                sa.or_(
                    frontier.next_minute <= point.point_time,
                    frontier.repair_from <= point.point_time,
                ),
            )
            .correlate(point)
        )
    stmt = sa.select(
        sa.func.max(PortfolioPnlPoint.cash_usd + PortfolioPnlPoint.position_value_usd)
    ).where(*filters)
    return (await session.execute(stmt)).scalar()


async def assert_peak_queries_match_legacy_max(repo: SQLAlchemyRepository) -> None:
    """Verify top-1 repository peak queries match ``func.max`` across all scopes and cutoffs.

    Args:
        repo: Seeded SQLite or PostgreSQL repository under test.
    """
    cutoffs = [T0 - _MINUTE, T0] + [T0 + step * _MINUTE for step in range(1, 67, 3)]
    for wallet in (WALLET_MAIN, WALLET_NEG, WALLET_EMPTY):
        scope = PortfolioPnlSampleScope(wallet, "live", "USD", EPOCH_CUR, T0)
        unreconciled_query = PortfolioPnlSampleQuery(
            wallet,
            "live",
            "USD",
            EPOCH_CUR,
            PNL_SAMPLE_CALC_VERSION,
            require_reconciled=False,
        )
        reconciled_query = PortfolioPnlSampleQuery(
            wallet,
            "live",
            "USD",
            EPOCH_CUR,
            PNL_SAMPLE_CALC_VERSION,
            require_reconciled=True,
        )
        for before in cutoffs:
            async with repo.session() as session:
                actual_corr = await repo._read_pnl_correction_peak(session, scope, before)
                expected_corr = await legacy_max_sample_peak(
                    session, unreconciled_query, before=before, after=scope.anchor_point_time
                )
                expected_unrec = await legacy_max_sample_peak(
                    session, unreconciled_query, before=before
                )
                expected_rec = await legacy_max_sample_peak(
                    session, reconciled_query, before=before
                )
            actual_unrec = await repo.get_portfolio_pnl_sample_peak(unreconciled_query, before)
            actual_rec = await repo.get_portfolio_pnl_sample_peak(reconciled_query, before)
            assert actual_corr == expected_corr
            assert actual_unrec == expected_unrec
            assert actual_rec == expected_rec


def test_model_and_offline_postgresql_0093_ddl_match_exact_contract() -> None:
    """Ensure PortfolioPnlPoint and migration 0093 emit identical PostgreSQL DDL and skip SQLite.

    Given: PortfolioPnlPoint.__table__.indexes and migration 0093.
    When: Compiled for PostgreSQL and executed on an in-memory SQLite table.
    Then: PostgreSQL DDL matches the partial active-peak expression index and SQLite skips it.
    """
    assert _MIGRATION.revision == "0093"
    assert _MIGRATION.down_revision == "0092"
    matching = [idx for idx in PortfolioPnlPoint.__table__.indexes if idx.name == _INDEX]
    assert len(matching) == 1
    model_sql = str(sa.schema.CreateIndex(matching[0]).compile(dialect=postgresql.dialect()))
    assert model_sql.strip() == _EXPECTED_CREATE_SQL

    output = StringIO()
    pg_ctx = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "output_buffer": output},
    )
    with patch.object(_MIGRATION, "op", Operations(pg_ctx)):
        _MIGRATION.upgrade()
        _MIGRATION.downgrade()
    emitted = output.getvalue()
    assert (
        "CREATE INDEX IF NOT EXISTS ix_portfolio_pnl_points_active_peak ON portfolio_pnl_points "
        "(wallet_public_id, mode, valuation_ccy, epoch_public_id, calc_version, "
        "(cash_usd + position_value_usd) DESC NULLS LAST, point_time DESC) "
        f"WHERE {_EXPECTED_PREDICATE};"
    ) in emitted
    assert "DROP INDEX IF EXISTS ix_portfolio_pnl_points_active_peak;" in emitted

    sqlite_engine = sa.create_engine("sqlite://")
    try:
        PortfolioPnlPoint.__table__.create(sqlite_engine)
        sqlite_indexes = {idx["name"] for idx in sa.inspect(sqlite_engine).get_indexes(_TABLE)}
        assert _INDEX not in sqlite_indexes
        assert "ix_portfolio_pnl_points_anchor" in sqlite_indexes
    finally:
        sqlite_engine.dispose()


def test_0093_sqlite_alembic_upgrade_and_downgrade_are_clean_noops(tmp_path: Path) -> None:
    """Verify Alembic 0092 -> 0093 -> 0092 -> 0093 succeeds on SQLite without creating 0093 index.

    Given: A SQLite database migrated to revision 0092.
    When: Upgraded to 0093, downgraded to 0092, and re-upgraded to 0093.
    Then: Revision transitions cleanly and SQLite index inventory remains unchanged.
    """
    db_path = tmp_path / "active_peak_0093.db"
    cfg = Config(str(_ALEMBIC_INI))
    cfg.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    command.upgrade(cfg, "0092")
    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        before_indexes = {idx["name"] for idx in sa.inspect(engine).get_indexes(_TABLE)}
        command.upgrade(cfg, "0093")
        after_upgrade = {idx["name"] for idx in sa.inspect(engine).get_indexes(_TABLE)}
        assert after_upgrade == before_indexes
        assert _INDEX not in after_upgrade
        command.downgrade(cfg, "0092")
        assert {idx["name"] for idx in sa.inspect(engine).get_indexes(_TABLE)} == before_indexes
        command.upgrade(cfg, "0093")
        assert {idx["name"] for idx in sa.inspect(engine).get_indexes(_TABLE)} == before_indexes
    finally:
        engine.dispose()


@pytest.mark.parametrize("seed", [11, 29, 73, 104, 2026])
@pytest.mark.asyncio
async def test_randomized_sqlite_peak_queries_match_legacy_func_max(
    tmp_path: Path, seed: int
) -> None:
    """Prove top-1 peak lookups match ``func.max`` on randomized SQLite SCD2 histories.

    Given: Multi-scope randomized histories with SCD2 lowered peaks, retractions,
        negative-only equities, nullable complete rows, anchors, and repair frontiers.
    When: Both ``_read_pnl_correction_peak`` and ``get_portfolio_pnl_sample_peak`` run
        across open-interval boundary timestamps.
    Then: Every result equals the legacy ``SELECT MAX(cash_usd + position_value_usd)`` query.
    """
    db_path = tmp_path / f"peak_equiv_{seed}.db"
    sync_engine = sa.create_engine(f"sqlite:///{db_path}")
    PortfolioPnlPoint.__table__.create(sync_engine)
    PortfolioPnlCorrectionFrontier.__table__.create(sync_engine)
    sync_engine.dispose()

    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        points, frontiers = build_randomized_equivalence_dataset(seed)
        async with repo.session() as session:
            session.add_all(points)
            session.add_all(frontiers)
            await session.commit()
        await assert_peak_queries_match_legacy_max(repo)
    finally:
        await repo.engine.dispose()
