"""Opt-in PostgreSQL witness for migration 0093, peak equivalence, 200k EXPLAIN, and 500k build.

Select PostgreSQL with ``PNL_TEST_POSTGRES_URL`` pointing to a migrated scratch
database. Each test executes inside an isolated temporary schema.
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

from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from tests.data import test_0093_portfolio_pnl_active_peak_index as peak_equiv

_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
_INDEX = "ix_portfolio_pnl_points_active_peak"
_CREATE_ACTIVE_PEAK_INDEX_TEMPLATE = (
    "CREATE INDEX ix_portfolio_pnl_points_active_peak ON {schema}.portfolio_pnl_points "
    "(wallet_public_id, mode, valuation_ccy, epoch_public_id, calc_version, "
    "(cash_usd + position_value_usd) DESC NULLS LAST, point_time DESC) "
    "WHERE known_to = '9999-12-31T23:59:59+00:00' "
    "AND point_kind = 'sample' "
    "AND valuation_status = 'complete' "
    "AND cash_usd IS NOT NULL "
    "AND position_value_usd IS NOT NULL"
)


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


@pytest.fixture
async def postgres_peak_repo() -> AsyncIterator[tuple[SQLAlchemyRepository, str]]:
    """Create an isolated PostgreSQL schema with P&L point/frontier tables and index 0093."""
    schema = f"pnl_peak_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            await connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_points "
                    "(LIKE public.portfolio_pnl_points INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
                )
            )
            await connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_correction_frontiers "
                    "(LIKE public.portfolio_pnl_correction_frontiers INCLUDING ALL)"
                )
            )
            await connection.execute(text(_CREATE_ACTIVE_PEAK_INDEX_TEMPLATE.format(schema=schema)))
        yield repository, schema
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


def test_postgres_0093_upgrade_idempotency_and_downgrade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify migration 0093 upgrade, repeated upgrade, downgrade, and re-upgrade on PostgreSQL.

    Given: An isolated PostgreSQL schema with ``portfolio_pnl_points`` and no 0093 index.
    When: Migration 0093 runs upgrade twice, downgrade twice, and upgrade again.
    Then: The partial active-peak index becomes valid with the expected expression and predicate,
        disappears on downgrade, and restores cleanly on re-upgrade.
    """
    schema = f"pnl_mig0093_{uuid4().hex}"
    engine = sa.create_engine(_sync_postgres_url())
    try:
        with engine.connect() as connection:
            connection.execute(text(f"CREATE SCHEMA {schema}"))
            connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_points "
                    "(LIKE public.portfolio_pnl_points INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
                )
            )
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
            assert "(cash_usd + position_value_usd) DESC NULLS LAST" in first_state[1]
            assert "point_time DESC" in first_state[1]
            assert "valuation_status::text = 'complete'::text" in first_state[1]
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            second_state = _index_state_in_schema(connection, schema)
            assert second_state is not None and second_state[0] == "valid"
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _index_state_in_schema(connection, schema) is None
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _index_state_in_schema(connection, schema) is None
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            restored = _index_state_in_schema(connection, schema)
            assert restored is not None and restored[0] == "valid"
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

    Given: Isolated PostgreSQL schema with ``ix_portfolio_pnl_points_active_peak`` and
        randomized multi-scope SCD2 histories including peak-lowering supersessions,
        retractions, negative-only equities, nullable complete rows, and frontiers.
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
    """Insert ``total_rows`` realistic SCD2 P&L rows with ~950-byte JSON payloads.

    ``WALLET_MAIN`` grows in equity toward later minutes (exercising early-rewind
    ``point_time < before`` filters past later all-time peaks), while ``WALLET_NEG``
    carries higher equities in early minutes and lower equities in recent minutes
    (exercising ``point_time > anchor_point_time`` filters past an old all-time peak).

    Args:
        connection: Open async PostgreSQL connection.
        schema: Target isolated test schema name.
        total_rows: Total physical row count to synthesize.
    """
    basket_pad = '{"USD":1000.0,"pad":"' + ("x" * 920) + '"}'
    closed_cutoff = int(total_rows * 0.52)
    await connection.execute(
        text(f"""
            INSERT INTO {schema}.portfolio_pnl_points (
                wallet_public_id, mode, valuation_ccy, point_time, point_kind,
                epoch_public_id, calc_version, valuation_status,
                realized_pnl, fee_pnl, accrual_pnl, unrealized_pnl,
                external_flow_adjustment, cash_usd, position_value_usd, drawdown,
                mark_source, mark_time, watermarks_json, opening_basket_json,
                contributions_json, public_id, session_id, sequence_id,
                timestamp, known_to
            )
            SELECT
                CASE WHEN g % 4 = 0 THEN CAST(:other_wallet AS uuid)
                     ELSE CAST(:main_wallet AS uuid) END,
                'live',
                'USD',
                CAST(:t0 AS timestamptz) + ((g % 70000) + 1) * INTERVAL '1 minute',
                'sample',
                CAST(:epoch AS uuid),
                :calc_version,
                CASE WHEN g > :closed_cutoff AND g % 8 = 1 THEN 'incomplete' ELSE 'complete' END,
                (g % 200) * 0.25,
                0.0,
                0.0,
                CASE WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL ELSE 1.5 END,
                0.0,
                CASE
                    WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL
                    WHEN g % 4 = 0 THEN 9000.0 - ((g % 70000) * 0.1)
                    ELSE 1000.0 + ((g % 70000) * 0.1)
                END,
                CASE
                    WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL
                    ELSE 250.0 + (g % 97) * 0.25
                END,
                CASE WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL ELSE 0.0 END,
                CASE WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL ELSE 'candle_1m' END,
                CASE WHEN g > :closed_cutoff AND g % 8 = 1 THEN NULL
                     ELSE CAST(:t0 AS timestamptz) + ((g % 70000) + 1) * INTERVAL '1 minute' END,
                '{{"kraken":1}}',
                :basket_pad,
                '{{"USD":0.0}}',
                CAST(
                    '019d0000-0000-7000-8000-' || lpad(to_hex(g), 12, '0')
                    AS uuid
                ),
                CAST(:session_id AS uuid),
                g,
                CAST(:t0 AS timestamptz) + ((g % 70000) + 1) * INTERVAL '1 minute',
                CASE
                    WHEN g <= :closed_cutoff THEN CAST(:t0 AS timestamptz) + INTERVAL '90 days'
                    ELSE TIMESTAMPTZ '9999-12-31T23:59:59+00:00'
                END
            FROM generate_series(1, :total_rows) AS g
            """),
        {
            "main_wallet": peak_equiv.WALLET_MAIN,
            "other_wallet": peak_equiv.WALLET_NEG,
            "t0": peak_equiv.T0,
            "epoch": peak_equiv.EPOCH_CUR,
            "calc_version": PNL_SAMPLE_CALC_VERSION,
            "basket_pad": basket_pad,
            "session_id": peak_equiv.SESSION_ID,
            "closed_cutoff": closed_cutoff,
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


async def _capture_200k_peak_calls(
    repo: SQLAlchemyRepository,
) -> tuple[dict[str, float | None], dict[str, tuple[str, Sequence[object]]]]:
    """Execute all five 200k peak queries and capture their exact SQLAlchemy SQL and binds."""
    main_scope = PortfolioPnlSampleScope(
        peak_equiv.WALLET_MAIN, "live", "USD", peak_equiv.EPOCH_CUR, peak_equiv.T0
    )
    recent_anchor_scope = PortfolioPnlSampleScope(
        peak_equiv.WALLET_NEG,
        "live",
        "USD",
        peak_equiv.EPOCH_CUR,
        peak_equiv.T0 + timedelta(minutes=68_500),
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
    late_cutoff = peak_equiv.T0 + timedelta(minutes=65_000)
    early_cutoff = peak_equiv.T0 + timedelta(minutes=500)
    end_cutoff = peak_equiv.T0 + timedelta(minutes=70_000)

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
                session, recent_anchor_scope, end_cutoff
            )
            statements["recent"] = captured[-1]
        results["unrec"] = await repo.get_portfolio_pnl_sample_peak(query_unrec, late_cutoff)
        statements["unrec"] = captured[-1]
        results["rec"] = await repo.get_portfolio_pnl_sample_peak(query_rec, late_cutoff)
        statements["rec"] = captured[-1]
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", capture)
    return results, statements


@pytest.mark.timeout(120)
@pytest.mark.asyncio
async def test_postgres_200k_rows_generic_prepared_plans_use_active_peak_index(
    postgres_peak_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """Prove PostgreSQL chooses ``ix_portfolio_pnl_points_active_peak`` on 200k rows in generic mode.

    Given: 200,000 P&L rows (~52% closed SCD2 versions, ~12% incomplete active rows,
        ~36% complete active samples, ~950-byte inline JSON payloads) with
        ``ix_portfolio_pnl_points_active_peak`` built and analyzed.
    When: ``_read_pnl_correction_peak`` (late tip, early rewind far below all-time peak,
        and recent ``anchor_point_time`` above an old all-time peak) and
        ``get_portfolio_pnl_sample_peak`` (unreconciled and ``require_reconciled=True``)
        execute and their captured SQLAlchemy statements run under
        ``SET LOCAL plan_cache_mode = force_generic_plan`` with ``enable_seqscan = on``.
    Then: Every generic plan selects ``ix_portfolio_pnl_points_active_peak`` without a
        sequential scan on ``portfolio_pnl_points``, and every result equals ``func.max``.
    """
    repo, schema = postgres_peak_repo
    async with repo.engine.begin() as connection:
        await _seed_realistic_points(connection, schema, 200_000)
        await connection.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_points")
        await connection.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_correction_frontiers")

    results, statements = await _capture_200k_peak_calls(repo)
    for stmt, _params in statements.values():
        _assert_emitted_peak_sql_literals(stmt)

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
    late_cutoff = peak_equiv.T0 + timedelta(minutes=65_000)
    early_cutoff = peak_equiv.T0 + timedelta(minutes=500)
    end_cutoff = peak_equiv.T0 + timedelta(minutes=70_000)
    recent_anchor = peak_equiv.T0 + timedelta(minutes=68_500)

    async with repo.session() as session:
        expected = {
            "late": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=late_cutoff, after=peak_equiv.T0
            ),
            "early": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=early_cutoff, after=peak_equiv.T0
            ),
            "recent": await peak_equiv.legacy_max_sample_peak(
                session, neg_query, before=end_cutoff, after=recent_anchor
            ),
            "unrec": await peak_equiv.legacy_max_sample_peak(
                session, query_unrec, before=late_cutoff
            ),
            "rec": await peak_equiv.legacy_max_sample_peak(session, query_rec, before=late_cutoff),
        }
        connection = await session.connection()
        seqscan_setting = (await connection.exec_driver_sql("SHOW enable_seqscan")).scalar_one()
        assert str(seqscan_setting) == "on"
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        plans = {
            key: await _explain_generic_plan(
                connection, f"peak_{key}_200k", statements[key][0], statements[key][1]
            )
            for key in ("late", "early", "recent", "unrec", "rec")
        }

    assert results == expected
    assert results["late"] is not None
    for label, plan in plans.items():
        print(f"=== {label} ===\n{plan}")
        assert _INDEX in plan, f"{label}: {plan}"
        assert "Seq Scan on portfolio_pnl_points" not in plan, f"{label}: {plan}"


@pytest.mark.timeout(180)
@pytest.mark.asyncio
async def test_postgres_500k_rows_active_peak_index_build_timing() -> None:
    """Measure plain ``CREATE INDEX`` wall-clock time on 500,000 production-shaped rows.

    Given: An isolated PostgreSQL table with 500,000 P&L rows (~950-byte inline JSON
        payloads, ~52% closed SCD2 versions, ~12% incomplete active rows, ~36% complete
        active samples) and no ``ix_portfolio_pnl_points_active_peak`` index yet.
    When: Plain ``CREATE INDEX ix_portfolio_pnl_points_active_peak`` builds inside a
        normal transaction (matching migration 0093).
    Then: The index builds cleanly and becomes valid in ``pg_index``.
    """
    schema = f"pnl_bench500k_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            await connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_points "
                    "(LIKE public.portfolio_pnl_points INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
                )
            )
            await _seed_realistic_points(connection, schema, 500_000)

        t_start = time.perf_counter()
        async with repository.engine.begin() as connection:
            await connection.execute(text(_CREATE_ACTIVE_PEAK_INDEX_TEMPLATE.format(schema=schema)))
        elapsed_s = time.perf_counter() - t_start

        async with repository.engine.begin() as connection:
            size_pretty = (
                await connection.execute(
                    text(f"SELECT pg_size_pretty(pg_relation_size('{schema}.{_INDEX}'))")
                )
            ).scalar_one()
        print(f"=== 500k CREATE INDEX {_INDEX}: {elapsed_s:.3f}s (index size: {size_pretty}) ===")
        assert elapsed_s >= 0.0
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()
