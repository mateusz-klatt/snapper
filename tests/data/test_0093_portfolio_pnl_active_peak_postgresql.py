"""Opt-in PostgreSQL witness for migration 0093, peak equivalence, 200k EXPLAIN, and 500k build.

Select PostgreSQL with ``PNL_TEST_POSTGRES_URL`` pointing to a migrated scratch
database. Each test builds the exact revision-0092 table and competing index
layout inside an isolated temporary schema with an isolated sequence (never
sharing ``public.portfolio_pnl_points_id_seq``) before running migration 0093.
"""

import os
import time
from collections.abc import AsyncIterator
from collections.abc import Sequence
from datetime import timedelta
from importlib import import_module
from typing import Protocol
from typing import cast
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncConnection

from snapper.data.models import PortfolioPnlCorrectionFrontier
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from tests.data import test_0093_portfolio_pnl_active_peak_index as peak_equiv

_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
_INDEX = "ix_portfolio_pnl_points_active_peak"
_EXPECTED_0092_INDEXES = frozenset(
    {
        "portfolio_pnl_points_pkey",
        "uq_portfolio_pnl_points_identity",
        "ix_portfolio_pnl_points_public_id",
        "ix_portfolio_pnl_points_series",
        "ix_portfolio_pnl_points_anchor",
    }
)
_EXPECTED_0093_INDEXES = _EXPECTED_0092_INDEXES | {_INDEX}


class _ActivePeakMigration(Protocol):
    """Typed surface of migration 0093."""

    def upgrade(self) -> None:
        """Apply migration 0093."""

    def downgrade(self) -> None:
        """Reverse migration 0093."""


_MIGRATION = cast(
    _ActivePeakMigration,
    import_module("snapper.data.migrations.versions.0093_portfolio_pnl_active_peak_index"),
)


def _configured_backend_name() -> str:
    """Return the configured backend name if ``PNL_TEST_POSTGRES_URL`` is valid."""
    try:
        return make_url(_POSTGRES_URL).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a migrated scratch database",
)


def _sync_postgres_url() -> str:
    """Build a synchronous psycopg2 URL from ``PNL_TEST_POSTGRES_URL``."""
    parsed = make_url(_POSTGRES_URL)
    return parsed.set(drivername="postgresql+psycopg2").render_as_string(hide_password=False)


def _pg_literal(value: object) -> str:
    """Format one bound parameter as a PostgreSQL literal for ``EXPLAIN EXECUTE``."""
    if hasattr(value, "isoformat"):
        iso = cast(str, getattr(value, "isoformat")())
        return f"'{iso}'::timestamptz"
    if isinstance(value, str):
        escaped = value.replace("'", "''")
        return f"'{escaped}'"
    return str(value)


async def _explain_generic_plan(
    connection: AsyncConnection,
    name: str,
    statement: str,
    parameters: Sequence[object],
) -> str:
    """Prepare ``statement`` and return its ``EXPLAIN (ANALYZE, BUFFERS) EXECUTE`` plan text."""
    await connection.exec_driver_sql(f"PREPARE {name} AS {statement}")
    values = ", ".join(_pg_literal(value) for value in parameters)
    rows = await connection.exec_driver_sql(f"EXPLAIN (ANALYZE, BUFFERS) EXECUTE {name}({values})")
    return "\n".join(str(row[0]) for row in rows)


def _schema_index_names(connection: sa.Connection, schema: str) -> set[str]:
    """Return all index names currently attached to ``{schema}.portfolio_pnl_points``."""
    rows = connection.execute(
        text(
            "SELECT c.relname "
            "FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_class t ON t.oid = i.indrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = :schema AND t.relname = 'portfolio_pnl_points' "
            "AND c.relnamespace = t.relnamespace"
        ),
        {"schema": schema},
    ).fetchall()
    return {str(row[0]) for row in rows}


def _index_state_in_schema(connection: sa.Connection, schema: str) -> tuple[str, str] | None:
    """Return ``(validity, indexdef)`` for ``ix_portfolio_pnl_points_active_peak`` in ``schema``."""
    row = connection.execute(
        text(
            "SELECT CASE WHEN i.indisvalid AND i.indisready AND i.indislive "
            "THEN 'valid' ELSE 'invalid' END, "
            "pg_get_indexdef(i.indexrelid) "
            "FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_class t ON t.oid = i.indrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = :schema AND t.relname = 'portfolio_pnl_points' "
            "AND c.relname = :index AND c.relnamespace = t.relnamespace"
        ),
        {"schema": schema, "index": _INDEX},
    ).first()
    if row is None:
        return None
    return str(row[0]), str(row[1])


def _install_0092_layout_in_schema(connection: sa.Connection, schema: str) -> None:
    """Create ``portfolio_pnl_points`` and ``portfolio_pnl_correction_frontiers`` at 0092 layout.

    Omits ``INCLUDING DEFAULTS`` so ``public.portfolio_pnl_points_id_seq`` is never
    shared or advanced, binds a schema-private sequence for ORM inserts, and installs
    all five revision-0092 indexes with their exact production names.

    Args:
        connection: Open synchronous PostgreSQL connection.
        schema: Isolated target schema name.
    """
    connection.execute(text(f"CREATE SCHEMA {schema}"))
    connection.execute(
        text(
            f"CREATE TABLE {schema}.portfolio_pnl_points "
            "(LIKE public.portfolio_pnl_points INCLUDING CONSTRAINTS)"
        )
    )
    connection.execute(text(f"CREATE SEQUENCE {schema}.portfolio_pnl_points_id_seq"))
    connection.execute(
        text(
            f"ALTER TABLE {schema}.portfolio_pnl_points "
            f"ALTER COLUMN id SET DEFAULT nextval('{schema}.portfolio_pnl_points_id_seq')"
        )
    )
    connection.execute(
        text(
            f"ALTER TABLE {schema}.portfolio_pnl_points "
            "ADD CONSTRAINT portfolio_pnl_points_pkey PRIMARY KEY (id)"
        )
    )
    connection.execute(
        text(
            f"CREATE UNIQUE INDEX uq_portfolio_pnl_points_identity "
            f"ON {schema}.portfolio_pnl_points "
            "(wallet_public_id, mode, valuation_ccy, point_time) "
            "WHERE known_to = '9999-12-31T23:59:59+00:00'"
        )
    )
    connection.execute(
        text(
            f"CREATE UNIQUE INDEX ix_portfolio_pnl_points_public_id "
            f"ON {schema}.portfolio_pnl_points (public_id) "
            "WHERE known_to = '9999-12-31T23:59:59+00:00'"
        )
    )
    connection.execute(
        text(
            f"CREATE INDEX ix_portfolio_pnl_points_series "
            f"ON {schema}.portfolio_pnl_points "
            "(wallet_public_id, mode, epoch_public_id, point_time)"
        )
    )
    connection.execute(
        text(
            f"CREATE INDEX ix_portfolio_pnl_points_anchor "
            f"ON {schema}.portfolio_pnl_points "
            "(wallet_public_id, mode, valuation_ccy) "
            "WHERE point_kind = 'anchor'"
        )
    )
    connection.execute(
        text(
            f"CREATE TABLE {schema}.portfolio_pnl_correction_frontiers "
            "(LIKE public.portfolio_pnl_correction_frontiers INCLUDING CONSTRAINTS INCLUDING INDEXES)"
        )
    )
    assert _schema_index_names(connection, schema) == _EXPECTED_0092_INDEXES


def _run_real_0093_upgrade(
    monkeypatch: pytest.MonkeyPatch,
    connection: sa.Connection,
    schema: str,
) -> None:
    """Execute migration 0093 ``upgrade()`` against ``schema`` and verify catalog state."""
    connection.execute(text(f"SET search_path TO {schema}"))
    connection.commit()
    ctx = MigrationContext.configure(connection)
    monkeypatch.setattr(_MIGRATION, "op", Operations(ctx))
    with ctx.begin_transaction():
        _MIGRATION.upgrade()
    assert _schema_index_names(connection, schema) == _EXPECTED_0093_INDEXES
    state = _index_state_in_schema(connection, schema)
    assert state is not None and state[0] == "valid"
    connection.rollback()


@pytest.fixture
async def postgres_peak_repo(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[SQLAlchemyRepository, str]]:
    """Create an isolated 0092 PostgreSQL schema and upgrade it through real migration 0093."""
    schema = f"pnl_peak_{uuid4().hex}"
    sync_engine = sa.create_engine(_sync_postgres_url())
    try:
        with sync_engine.connect() as sync_conn:
            _install_0092_layout_in_schema(sync_conn, schema)
            sync_conn.commit()
            _run_real_0093_upgrade(monkeypatch, sync_conn, schema)
    finally:
        sync_engine.dispose()

    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        yield repository, schema
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


def test_postgres_0093_upgrade_idempotency_and_downgrade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify migration 0093 upgrade, repeated upgrade, downgrade, and re-upgrade on 0092 schema.

    Given: An isolated PostgreSQL schema carrying the full 0092 table and competing indexes.
    When: Migration 0093 runs upgrade twice, downgrade twice, and upgrade again.
    Then: Only ``ix_portfolio_pnl_points_active_peak`` is added and removed while all five
        0092 indexes remain intact.
    """
    schema = f"pnl_mig0093_{uuid4().hex}"
    engine = sa.create_engine(_sync_postgres_url())
    try:
        with engine.connect() as connection:
            _install_0092_layout_in_schema(connection, schema)
            connection.execute(text(f"SET search_path TO {schema}"))
            connection.commit()
            assert _index_state_in_schema(connection, schema) is None
            connection.rollback()

            ctx = MigrationContext.configure(connection)
            monkeypatch.setattr(_MIGRATION, "op", Operations(ctx))
            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            first_state = _index_state_in_schema(connection, schema)
            assert first_state is not None and first_state[0] == "valid"
            indexdef = first_state[1]
            assert "cash_usd + position_value_usd" in indexdef and "DESC NULLS LAST" in indexdef
            assert "point_time DESC" in indexdef
            assert "'sample'" in indexdef and "'complete'" in indexdef
            assert "cash_usd IS NOT NULL" in indexdef
            assert "position_value_usd IS NOT NULL" in indexdef
            assert _schema_index_names(connection, schema) == _EXPECTED_0093_INDEXES
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            assert _schema_index_names(connection, schema) == _EXPECTED_0093_INDEXES
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _index_state_in_schema(connection, schema) is None
            assert _schema_index_names(connection, schema) == _EXPECTED_0092_INDEXES
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _schema_index_names(connection, schema) == _EXPECTED_0092_INDEXES
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            restored = _index_state_in_schema(connection, schema)
            assert restored is not None and restored[0] == "valid"
            assert _schema_index_names(connection, schema) == _EXPECTED_0093_INDEXES
            connection.rollback()
    finally:
        with engine.begin() as connection:
            connection.execute(text("SET search_path TO public"))
            connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        engine.dispose()


@pytest.mark.parametrize("seed", [11, 29, 73, 104, 2026])
@pytest.mark.asyncio
async def test_randomized_postgres_peak_queries_match_legacy_func_max(
    postgres_peak_repo: tuple[SQLAlchemyRepository, str],
    seed: int,
) -> None:
    """Prove top-1 peak lookups match ``func.max`` on randomized PostgreSQL SCD2 histories.

    Given: Isolated PostgreSQL schema with all 0092 indexes plus 0093 and randomized
        multi-scope SCD2 histories including peak-lowering supersessions, retractions,
        negative-only equities, nullable complete rows, and frontiers.
    When: ``_read_pnl_correction_peak`` and ``get_portfolio_pnl_sample_peak`` execute.
    Then: Every returned value equals the legacy ``func.max(cash_usd + position_value_usd)`` query.
    """
    repo, schema = postgres_peak_repo
    points, frontiers = peak_equiv.build_randomized_equivalence_dataset(seed)
    async with repo.session() as session:
        session.add_all(points)
        session.add_all(frontiers)
        await session.commit()
        conn = await session.connection()
        await conn.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_points")
    await peak_equiv.assert_peak_queries_match_legacy_max(repo)


async def _seed_realistic_points(
    connection: AsyncConnection,
    schema: str,
    total_rows: int,
) -> None:
    """Insert ``total_rows`` SCD2 P&L rows with explicit ``id`` satisfying all 0092 indexes.

    Every active row (``g > closed_cutoff``) receives its own unique ``point_time``
    and ``public_id`` so ``uq_portfolio_pnl_points_identity`` and
    ``ix_portfolio_pnl_points_public_id`` hold at 200k and 500k rows. Closed SCD2
    versions (``g <= closed_cutoff``) repeat active minutes and reuse ``public_id``
    values with higher superseded peaks (50,000+) to verify closed versions never
    leak. ``WALLET_MAIN`` grows in equity with ``point_time`` (testing ``early``
    rewinds below later peaks), while ``WALLET_NEG`` decreases in equity with
    ``point_time`` (testing ``recent`` anchors above old peaks).

    Args:
        connection: Open async PostgreSQL connection.
        schema: Target isolated test schema name.
        total_rows: Total physical row count to synthesize.
    """
    basket_pad = '{"USD":1000.0,"pad":"' + ("x" * 920) + '"}'
    closed_cutoff = int(total_rows * 0.52)
    active_rows = total_rows - closed_cutoff
    await connection.execute(
        text(f"""
            INSERT INTO {schema}.portfolio_pnl_points (
                id, wallet_public_id, mode, valuation_ccy, point_time, point_kind,
                epoch_public_id, calc_version, valuation_status,
                realized_pnl, fee_pnl, accrual_pnl, unrealized_pnl,
                external_flow_adjustment, cash_usd, position_value_usd, drawdown,
                mark_source, mark_time, watermarks_json, opening_basket_json,
                contributions_json, public_id, session_id, sequence_id,
                timestamp, known_to
            )
            SELECT
                g,
                CASE WHEN slot % 4 = 0 THEN CAST(:other_wallet AS uuid)
                     ELSE CAST(:main_wallet AS uuid) END,
                'live',
                'USD',
                CAST(:t0 AS timestamptz) + (
                    CASE WHEN slot % 4 = 0 THEN (slot / 4) ELSE slot END
                ) * INTERVAL '1 minute',
                'sample',
                CAST(:epoch AS uuid),
                :calc_version,
                CASE WHEN is_active AND slot % 8 = 1 THEN 'incomplete' ELSE 'complete' END,
                (g % 200) * 0.25,
                0.0,
                0.0,
                CASE WHEN is_active AND slot % 8 = 1 THEN NULL ELSE 1.5 END,
                0.0,
                CASE
                    WHEN is_active AND slot % 8 = 1 THEN NULL
                    WHEN NOT is_active THEN 50000.0 + (g % 1000)
                    WHEN slot % 4 = 0 THEN 15000.0 - ((slot / 4) * 0.05)
                    ELSE 1000.0 + (slot * 0.05)
                END,
                CASE
                    WHEN is_active AND slot % 8 = 1 THEN NULL
                    ELSE 250.0 + (slot % 97) * 0.25
                END,
                CASE WHEN is_active AND slot % 8 = 1 THEN NULL ELSE 0.0 END,
                CASE WHEN is_active AND slot % 8 = 1 THEN NULL ELSE 'candle_1m' END,
                CASE
                    WHEN is_active AND slot % 8 = 1 THEN NULL
                    ELSE CAST(:t0 AS timestamptz) + (
                        CASE WHEN slot % 4 = 0 THEN (slot / 4) ELSE slot END
                    ) * INTERVAL '1 minute'
                END,
                :watermarks_json,
                :basket_pad,
                :contributions_json,
                CAST(
                    '019d0000-0000-7000-8000-'
                    || lpad(to_hex(:closed_cutoff + slot), 12, '0')
                    AS uuid
                ),
                CAST(:session_id AS uuid),
                g,
                CAST(:t0 AS timestamptz) + (
                    CASE WHEN slot % 4 = 0 THEN (slot / 4) ELSE slot END
                ) * INTERVAL '1 minute',
                CASE
                    WHEN NOT is_active THEN CAST(:t0 AS timestamptz) + INTERVAL '90 days'
                    ELSE TIMESTAMPTZ '9999-12-31T23:59:59+00:00'
                END
            FROM (
                SELECT
                    g,
                    (g > :closed_cutoff) AS is_active,
                    CASE
                        WHEN g > :closed_cutoff THEN g - :closed_cutoff
                        ELSE ((g - 1) % :active_rows) + 1
                    END AS slot
                FROM generate_series(1, :total_rows) AS g
            ) AS s
            """),
        {
            "main_wallet": peak_equiv.WALLET_MAIN,
            "other_wallet": peak_equiv.WALLET_NEG,
            "t0": peak_equiv.T0,
            "epoch": peak_equiv.EPOCH_CUR,
            "calc_version": PNL_SAMPLE_CALC_VERSION,
            "watermarks_json": '{"kraken":1}',
            "basket_pad": basket_pad,
            "contributions_json": '{"USD":0.0}',
            "session_id": peak_equiv.SESSION_ID,
            "closed_cutoff": closed_cutoff,
            "active_rows": active_rows,
            "total_rows": total_rows,
        },
    )


def _assert_emitted_peak_sql_literals(statement: str) -> None:
    """Assert the SQLAlchemy-emitted SQL inlines every partial-index literal predicate."""
    assert "9999-12-31" in statement
    assert "point_kind = 'sample'" in statement
    assert "valuation_status = 'complete'" in statement
    assert "cash_usd IS NOT NULL" in statement
    assert "position_value_usd IS NOT NULL" in statement
    assert "LIMIT 1" in statement


def _assert_ordered_active_peak_scan(label: str, plan: str) -> None:
    """Require a direct ordered index scan on 0093 without sort, bitmap scan, or seqscan."""
    has_ordered_scan = (
        f"Index Scan using {_INDEX}" in plan or f"Index Only Scan using {_INDEX}" in plan
    )
    assert has_ordered_scan, f"{label}: {plan}"
    assert "Bitmap Heap Scan" not in plan, f"{label}: {plan}"
    assert "Bitmap Index Scan" not in plan, f"{label}: {plan}"
    assert "Sort" not in plan, f"{label}: {plan}"
    assert "Seq Scan on portfolio_pnl_points" not in plan, f"{label}: {plan}"


def _cutoffs_200k() -> dict[str, timedelta]:
    """Return representative late, early, recent-anchor, and empty/bad 200k offsets."""
    return {
        "late": timedelta(minutes=90_000),
        "early": timedelta(minutes=500),
        "recent_anchor": timedelta(minutes=23_500),
        "recent_end": timedelta(minutes=24_001),
        "bad_empty": timedelta(minutes=2),
    }


async def _seed_200k_frontier(repo: SQLAlchemyRepository) -> None:
    """Seed an active correction frontier withholding the suffix from minute 60,000 onward."""
    async with repo.session() as session:
        session.add(
            PortfolioPnlCorrectionFrontier(
                wallet_public_id=peak_equiv.WALLET_MAIN,
                mode="live",
                valuation_ccy="USD",
                epoch_public_id=peak_equiv.EPOCH_CUR,
                calc_version=PNL_SAMPLE_CALC_VERSION,
                generation=3,
                revision=7,
                window_start=peak_equiv.T0 + timedelta(minutes=1),
                next_minute=peak_equiv.T0 + timedelta(minutes=75_000),
                tip=peak_equiv.T0 + timedelta(minutes=95_000),
                as_of=peak_equiv.T0 + timedelta(minutes=96_000),
                baseline_watermarks_json='{"kraken":1}',
                pending_watermarks_json='{"kraken":2}',
                repair_from=peak_equiv.T0 + timedelta(minutes=60_000),
                prior_peak=4000.0,
            )
        )
        await session.commit()


async def _capture_200k_peak_calls(
    repo: SQLAlchemyRepository,
) -> tuple[dict[str, float | None], dict[str, tuple[str, Sequence[object]]]]:
    """Execute six 200k peak queries (including bad/empty cutoff) and capture emitted SQL."""
    offsets = _cutoffs_200k()
    main_scope = PortfolioPnlSampleScope(
        peak_equiv.WALLET_MAIN, "live", "USD", peak_equiv.EPOCH_CUR, peak_equiv.T0
    )
    recent_anchor_scope = PortfolioPnlSampleScope(
        peak_equiv.WALLET_NEG,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        peak_equiv.T0 + offsets["recent_anchor"],
    )
    query_unrec = PortfolioPnlSampleQuery(
        peak_equiv.WALLET_MAIN,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        PNL_SAMPLE_CALC_VERSION,
        require_reconciled=False,
    )
    query_rec = PortfolioPnlSampleQuery(
        peak_equiv.WALLET_MAIN,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        PNL_SAMPLE_CALC_VERSION,
        require_reconciled=True,
    )
    late_cutoff = peak_equiv.T0 + offsets["late"]
    early_cutoff = peak_equiv.T0 + offsets["early"]
    recent_end = peak_equiv.T0 + offsets["recent_end"]
    bad_empty_cutoff = peak_equiv.T0 + offsets["bad_empty"]

    captured: list[tuple[str, Sequence[object]]] = []

    def capture(
        _conn: Connection,
        _cursor: object,
        statement: str,
        parameters: Sequence[object],
        _context: object,
        _executemany: bool,
    ) -> None:
        """Record SELECT queries targeting portfolio_pnl_points."""
        if "SELECT" in statement and "portfolio_pnl_points" in statement:
            captured.append((statement, parameters))

    results: dict[str, float | None] = {}
    statements: dict[str, tuple[str, Sequence[object]]] = {}
    event.listen(repo.engine.sync_engine, "before_cursor_execute", capture)
    try:
        async with repo.session() as session:
            results["late"] = await repo._read_pnl_correction_peak(session, main_scope, late_cutoff)
            statements["late"] = captured[-1]
            results["early"] = await repo._read_pnl_correction_peak(
                session, main_scope, early_cutoff
            )
            statements["early"] = captured[-1]
            results["recent"] = await repo._read_pnl_correction_peak(
                session, recent_anchor_scope, recent_end
            )
            statements["recent"] = captured[-1]
            results["bad_empty"] = await repo._read_pnl_correction_peak(
                session, main_scope, bad_empty_cutoff
            )
            statements["bad_empty"] = captured[-1]
        results["unrec"] = await repo.get_portfolio_pnl_sample_peak(query_unrec, late_cutoff)
        statements["unrec"] = captured[-1]
        results["rec"] = await repo.get_portfolio_pnl_sample_peak(query_rec, late_cutoff)
        statements["rec"] = captured[-1]
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", capture)
    return results, statements


async def _expected_200k_peaks(repo: SQLAlchemyRepository) -> dict[str, float | None]:
    """Compute legacy ``func.max`` reference values for all six 200k query cases."""
    offsets = _cutoffs_200k()
    query_unrec = PortfolioPnlSampleQuery(
        peak_equiv.WALLET_MAIN,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        PNL_SAMPLE_CALC_VERSION,
        require_reconciled=False,
    )
    query_rec = PortfolioPnlSampleQuery(
        peak_equiv.WALLET_MAIN,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        PNL_SAMPLE_CALC_VERSION,
        require_reconciled=True,
    )
    neg_query = PortfolioPnlSampleQuery(
        peak_equiv.WALLET_NEG,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        PNL_SAMPLE_CALC_VERSION,
        require_reconciled=False,
    )
    async with repo.session() as session:
        return {
            "late": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=peak_equiv.T0 + offsets["late"], after=peak_equiv.T0
            ),
            "early": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=peak_equiv.T0 + offsets["early"], after=peak_equiv.T0
            ),
            "recent": await peak_equiv.legacy_max_sample_peak(
                session,
                neg_query,
                before=peak_equiv.T0 + offsets["recent_end"],
                after=peak_equiv.T0 + offsets["recent_anchor"],
            ),
            "bad_empty": await peak_equiv.legacy_max_sample_peak(
                session,
                query_unrec,
                before=peak_equiv.T0 + offsets["bad_empty"],
                after=peak_equiv.T0,
            ),
            "unrec": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=peak_equiv.T0 + offsets["late"]
            ),
            "rec": await peak_equiv.legacy_max_sample_peak(
                session, query_rec, before=peak_equiv.T0 + offsets["late"]
            ),
        }


@pytest.mark.timeout(120)
@pytest.mark.asyncio
async def test_postgres_200k_rows_generic_prepared_plans_use_active_peak_index(
    postgres_peak_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """Prove PostgreSQL chooses ordered 0093 scans over all 0092 indexes on 200k rows.

    Given: 200,000 P&L rows (~52% closed SCD2 versions with 50k+ superseded peaks,
        ~12% incomplete active rows, ~36% complete active samples, unique active
        minutes, ~950-byte inline JSON) plus a real ``PortfolioPnlCorrectionFrontier``
        row in a 0092->0093 migrated schema carrying ``uq_portfolio_pnl_points_identity``
        and ``ix_portfolio_pnl_points_series``.
    When: ``_read_pnl_correction_peak`` (late tip, early rewind, recent anchor above
        old peak, and empty/bad cutoff) and ``get_portfolio_pnl_sample_peak``
        (unreconciled and ``require_reconciled=True``) execute and their captured
        SQLAlchemy statements run under ``SET LOCAL plan_cache_mode = force_generic_plan``
        with ``enable_seqscan = on``.
    Then: Every generic plan uses an ordered ``Index [Only] Scan using
        ix_portfolio_pnl_points_active_peak`` (never ``Bitmap``, ``Sort``, or ``Seq Scan``),
        ``rec`` suppresses the unreconciled suffix via the active frontier row, and
        every result equals ``func.max`` (including ``None`` on ``bad_empty``).
    """
    repo, schema = postgres_peak_repo
    async with repo.engine.begin() as connection:
        await _seed_realistic_points(connection, schema, 200_000)
    await _seed_200k_frontier(repo)
    async with repo.engine.begin() as connection:
        await connection.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_points")
        await connection.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_correction_frontiers")

    results, statements = await _capture_200k_peak_calls(repo)
    for stmt, _params in statements.values():
        _assert_emitted_peak_sql_literals(stmt)
    expected = await _expected_200k_peaks(repo)

    keys = ("late", "early", "recent", "bad_empty", "unrec", "rec")
    async with repo.session() as session:
        connection = await session.connection()
        seqscan_setting = (await connection.exec_driver_sql("SHOW enable_seqscan")).scalar_one()
        assert str(seqscan_setting) == "on"
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        plans = {
            key: await _explain_generic_plan(
                connection, f"peak_{key}_200k", statements[key][0], statements[key][1]
            )
            for key in keys
        }

    assert results == expected
    assert results["late"] is not None and results["late"] < 20_000.0
    assert results["bad_empty"] is None
    assert results["rec"] is not None and results["unrec"] is not None
    assert results["rec"] < results["unrec"]
    for label, plan in plans.items():
        print(f"=== {label} ===\n{plan}")
        _assert_ordered_active_peak_scan(label, plan)


@pytest.mark.timeout(180)
@pytest.mark.asyncio
async def test_postgres_500k_rows_active_peak_index_build_timing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Measure real migration 0093 ``upgrade()`` wall-clock time on 500,000 rows in 0092 layout.

    Given: An isolated 0092 PostgreSQL schema with all five 0092 indexes and 500,000 P&L
        rows (~950-byte inline JSON payloads, explicit ``id``, unique active minutes,
        ~52% closed SCD2 versions, ~12% incomplete active rows, ~36% complete active samples).
    When: Real migration 0093 ``upgrade()`` runs inside a normal migration transaction.
    Then: ``ix_portfolio_pnl_points_active_peak`` builds cleanly alongside the 0092 indexes.
    """
    schema = f"pnl_bench500k_{uuid4().hex}"
    sync_engine = sa.create_engine(_sync_postgres_url())
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    try:
        with sync_engine.connect() as sync_conn:
            _install_0092_layout_in_schema(sync_conn, schema)
            sync_conn.commit()
        async with repository.engine.begin() as connection:
            await _seed_realistic_points(connection, schema, 500_000)

        t_start = time.perf_counter()
        with sync_engine.connect() as sync_conn:
            _run_real_0093_upgrade(monkeypatch, sync_conn, schema)
        elapsed_s = time.perf_counter() - t_start

        async with repository.engine.begin() as connection:
            size_pretty = (
                await connection.execute(
                    text(f"SELECT pg_size_pretty(pg_relation_size('{schema}.{_INDEX}'))")
                )
            ).scalar_one()
        print(
            f"=== 500k 0093 upgrade CREATE INDEX {_INDEX}: "
            f"{elapsed_s:.3f}s (index size: {size_pretty}) ==="
        )
        assert elapsed_s >= 0.0
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()
        sync_engine.dispose()
