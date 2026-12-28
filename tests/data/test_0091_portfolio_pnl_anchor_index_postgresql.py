"""Opt-in PostgreSQL witness for migration 0091 and generic prepared anchor plans (#1222).

Select PostgreSQL with ``PNL_TEST_POSTGRES_URL`` pointing to a migrated scratch
database. Each test runs inside an isolated temporary schema.
"""

import os
from collections.abc import AsyncIterator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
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
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncConnection

from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioPnlPoint
from snapper.data.repository import SQLAlchemyRepository

_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
_MIGRATION = import_module("snapper.data.migrations.versions.0091_portfolio_pnl_anchor_index")
_INDEX = "ix_portfolio_pnl_points_anchor"
_WALLET = "019d0000-0000-7000-8000-000000001222"
_OTHER_WALLET = "019d0000-0000-7000-8000-000000001223"
_DUP_WALLET = "019d0000-0000-7000-8000-000000001224"
_EPOCH_1 = "019d0000-0000-7000-8000-00000000e001"
_EPOCH_2 = "019d0000-0000-7000-8000-00000000e002"
_SESSION = "019d0000-0000-7000-8000-000000005001"
_T0 = datetime(2026, 7, 1, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _PgPointSpec:
    """Typed parameters for one synthetic PostgreSQL PortfolioPnlPoint row."""

    wallet: str
    mode: str
    valuation_ccy: str
    point_kind: str
    point_time: datetime
    epoch_public_id: str
    public_id: str
    timestamp: datetime
    known_to: datetime
    sequence_id: int


def _configured_backend_name() -> str:
    """Return the configured backend, if the test database URL is valid."""
    try:
        return make_url(_POSTGRES_URL).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a migrated scratch database",
)


def _pg_literal(value: object) -> str:
    """Format one bound parameter as a PostgreSQL SQL literal for EXECUTE."""
    if isinstance(value, datetime):
        return f"'{value.isoformat()}'::timestamptz"
    if isinstance(value, str):
        escaped = value.replace("'", "''")
        return f"'{escaped}'"
    return str(value)


def _pnl_point(spec: _PgPointSpec) -> PortfolioPnlPoint:
    """Build one valid PortfolioPnlPoint ORM row for PostgreSQL witness tests."""
    is_anchor = spec.point_kind == "anchor"
    return PortfolioPnlPoint(
        wallet_public_id=spec.wallet,
        mode=spec.mode,
        valuation_ccy=spec.valuation_ccy,
        point_time=spec.point_time,
        point_kind=spec.point_kind,
        epoch_public_id=spec.epoch_public_id,
        calc_version="v1",
        valuation_status="complete",
        realized_pnl=0.0 if is_anchor else 2.25,
        fee_pnl=0.0,
        accrual_pnl=0.0,
        unrealized_pnl=0.0,
        external_flow_adjustment=0.0,
        mark_source="candle_1m",
        mark_time=spec.point_time,
        watermarks_json='{"kraken": 1}' if is_anchor else None,
        opening_basket_json='{"USD": 100.0}' if is_anchor else None,
        contributions_json='{"USD": 0.0}' if is_anchor else None,
        public_id=spec.public_id,
        session_id=_SESSION,
        sequence_id=spec.sequence_id,
        timestamp=spec.timestamp,
        known_to=spec.known_to,
    )


def _seed_sample_dominated_rows(t_hist_end: datetime) -> list[PortfolioPnlPoint]:
    """Build anchors plus 800 sample rows so sequential scans are unattractive."""
    live_anchor_id = portfolio_pnl_anchor_public_id(_WALLET, "live", "USD")
    paper_anchor_id = portfolio_pnl_anchor_public_id(_OTHER_WALLET, "paper", "EUR")
    rows: list[PortfolioPnlPoint] = [
        _pnl_point(
            _PgPointSpec(
                _WALLET,
                "live",
                "USD",
                "anchor",
                _T0,
                _EPOCH_1,
                live_anchor_id,
                _T0,
                t_hist_end,
                1,
            )
        ),
        _pnl_point(
            _PgPointSpec(
                _WALLET,
                "live",
                "USD",
                "anchor",
                t_hist_end,
                _EPOCH_2,
                live_anchor_id,
                t_hist_end,
                KNOWN_TO_MAX,
                2,
            )
        ),
        _pnl_point(
            _PgPointSpec(
                _OTHER_WALLET,
                "paper",
                "EUR",
                "anchor",
                _T0,
                _EPOCH_1,
                paper_anchor_id,
                _T0,
                KNOWN_TO_MAX,
                3,
            )
        ),
    ]
    for idx in range(1, 801):
        rows.append(
            _pnl_point(
                _PgPointSpec(
                    _WALLET if idx % 2 == 0 else _OTHER_WALLET,
                    "live",
                    "USD",
                    "sample",
                    t_hist_end + timedelta(minutes=idx),
                    _EPOCH_2,
                    f"019d0000-0000-7000-8000-00000001{idx:04d}",
                    t_hist_end + timedelta(minutes=idx),
                    KNOWN_TO_MAX,
                    100 + idx,
                )
            )
        )
    return rows


async def _explain_generic_plan(
    connection: AsyncConnection,
    name: str,
    statement: str,
    parameters: Sequence[object],
) -> str:
    """Prepare one statement and return its PostgreSQL generic-plan EXPLAIN text."""
    await connection.exec_driver_sql(f"PREPARE {name} AS {statement}")
    values = ", ".join(_pg_literal(value) for value in parameters)
    rows = await connection.exec_driver_sql(f"EXPLAIN EXECUTE {name}({values})")
    return " ".join(str(row[0]) for row in rows)


@pytest.fixture
async def postgres_anchor_repo() -> AsyncIterator[tuple[SQLAlchemyRepository, str]]:
    """Clone portfolio_pnl_points into an isolated schema with real index 0091 name."""
    schema = f"pnl_anchor_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            await connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_points "
                    "(LIKE public.portfolio_pnl_points INCLUDING ALL)"
                )
            )
            cloned_anchor_index = await connection.scalar(
                text(
                    "SELECT c.relname FROM pg_index i "
                    "JOIN pg_class c ON c.oid = i.indexrelid "
                    "JOIN pg_class t ON t.oid = i.indrelid "
                    "JOIN pg_namespace n ON n.oid = t.relnamespace "
                    "WHERE n.nspname = :schema AND t.relname = 'portfolio_pnl_points' "
                    "AND NOT i.indisunique "
                    "AND pg_get_expr(i.indpred, i.indrelid) LIKE '%point_kind%anchor%'"
                ),
                {"schema": schema},
            )
            assert cloned_anchor_index is not None
            await connection.execute(
                text(f"ALTER INDEX {schema}.{cloned_anchor_index} RENAME TO {_INDEX}")
            )
        yield repository, schema
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


def _sync_postgres_url() -> str:
    """Build a synchronous PostgreSQL URL from PNL_TEST_POSTGRES_URL."""
    parsed = make_url(_POSTGRES_URL)
    return parsed.set(drivername="postgresql+psycopg2").render_as_string(hide_password=False)


def _index_valid_in_schema(connection: sa.Connection, schema: str) -> str | None:
    """Read validity state of ix_portfolio_pnl_points_anchor inside one schema."""
    state = connection.scalar(
        text(
            "SELECT CASE WHEN i.indisvalid AND i.indisready AND i.indislive "
            "THEN 'valid' ELSE 'invalid' END "
            "FROM pg_index i "
            "JOIN pg_class c ON c.oid = i.indexrelid "
            "JOIN pg_class t ON t.oid = i.indrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = :schema AND t.relname = 'portfolio_pnl_points' "
            "AND c.relname = :index AND c.relnamespace = t.relnamespace"
        ),
        {"schema": schema, "index": _INDEX},
    )
    return None if state is None else str(state)


def test_postgres_0091_upgrade_retry_and_downgrade(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify real concurrent PostgreSQL upgrade, idempotent retry, and downgrade.

    Given: An isolated PostgreSQL schema containing portfolio_pnl_points cloned
        from the migrated scratch database with ix_portfolio_pnl_points_anchor dropped.
    When: Migration 0091 runs upgrade, upgrade again, downgrade, downgrade again,
        and upgrade once more against live PostgreSQL.
    Then: The partial index becomes valid on upgrade, disappears on downgrade,
        and stays valid after re-upgrade with all timeouts restored.
    """
    schema = f"pnl_mig_{uuid4().hex}"
    engine = sa.create_engine(_sync_postgres_url())
    try:
        with engine.connect() as connection:
            assert _index_valid_in_schema(connection, "public") == "valid"
            default_lock_timeout = connection.scalar(text("SHOW lock_timeout"))
            default_statement_timeout = connection.scalar(text("SHOW statement_timeout"))
            connection.execute(text(f"CREATE SCHEMA {schema}"))
            connection.execute(
                text(
                    f"CREATE TABLE {schema}.portfolio_pnl_points "
                    "(LIKE public.portfolio_pnl_points INCLUDING ALL EXCLUDING INDEXES)"
                )
            )
            connection.execute(text(f"SET search_path TO {schema}"))
            connection.commit()
            assert _index_valid_in_schema(connection, schema) is None
            connection.rollback()

            ctx = MigrationContext.configure(connection)
            monkeypatch.setattr(_MIGRATION, "op", Operations(ctx))
            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            assert _index_valid_in_schema(connection, schema) == "valid"
            connection.rollback()
            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            assert _index_valid_in_schema(connection, schema) == "valid"
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _index_valid_in_schema(connection, schema) is None
            connection.rollback()
            with ctx.begin_transaction():
                _MIGRATION.downgrade()
            assert _index_valid_in_schema(connection, schema) is None
            connection.rollback()

            with ctx.begin_transaction():
                _MIGRATION.upgrade()
            assert _index_valid_in_schema(connection, schema) == "valid"
            assert connection.scalar(text("SHOW lock_timeout")) == default_lock_timeout
            assert connection.scalar(text("SHOW statement_timeout")) == default_statement_timeout
            connection.rollback()
    finally:
        with engine.begin() as connection:
            connection.execute(text("SET search_path TO public"))
            connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        engine.dispose()


async def test_postgres_generic_prepared_plans_use_partial_anchor_index(
    postgres_anchor_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """Prove both current and historical anchor lookups use index 0091 in generic plans.

    Given: A PostgreSQL portfolio_pnl_points table dominated by 800 sample rows,
        with historical and current anchors across multiple wallets.
    When: Both current (as_of=None) and historical (as_of=...) repository anchor
        queries execute and their captured statements are explained with
        plan_cache_mode = force_generic_plan without disabling seqscan.
    Then: Both generic plans use ix_portfolio_pnl_points_anchor, point_kind = 'anchor'
        is literal SQL while wallet/mode/currency/time stay bound, current and
        historical results match, legacy 0090 bound queries still work, and
        duplicate visible anchors still raise MultipleResultsFound.
    """
    repo, schema = postgres_anchor_repo
    t_hist_end = _T0 + timedelta(hours=2)
    async with repo.session() as session:
        session.add_all(_seed_sample_dominated_rows(t_hist_end))
        await session.commit()
        connection = await session.connection()
        await connection.exec_driver_sql(f"ANALYZE {schema}.portfolio_pnl_points")

    captured: list[tuple[str, Sequence[object]]] = []

    def capture(
        _conn: Connection,
        _cursor: object,
        statement: str,
        parameters: Sequence[object],
        _context: object,
        _executemany: bool,
    ) -> None:
        """Record SELECT statements hitting portfolio_pnl_points."""
        if "FROM" in statement and "portfolio_pnl_points" in statement:
            captured.append((statement, parameters))

    event.listen(repo.engine.sync_engine, "before_cursor_execute", capture)
    try:
        current = await repo.get_portfolio_pnl_anchor(_WALLET, "live", "USD", None)
        current_stmt, current_params = captured[-1]
        historical = await repo.get_portfolio_pnl_anchor(
            _WALLET, "live", "USD", _T0 + timedelta(hours=1)
        )
        hist_stmt, hist_params = captured[-1]
    finally:
        event.remove(repo.engine.sync_engine, "before_cursor_execute", capture)

    assert current is not None and current["epoch_public_id"] == _EPOCH_2
    assert historical is not None and historical["epoch_public_id"] == _EPOCH_1
    assert "point_kind = 'anchor'" in current_stmt
    assert "point_kind = 'anchor'" in hist_stmt
    assert _WALLET not in current_stmt and _WALLET not in hist_stmt
    assert len(current_params) == 4 and len(hist_params) == 5

    async with repo.session() as session:
        connection = await session.connection()
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        current_plan = await _explain_generic_plan(
            connection, "anchor_current", current_stmt, current_params
        )
        hist_plan = await _explain_generic_plan(connection, "anchor_hist", hist_stmt, hist_params)
        legacy_epoch = (
            await session.execute(
                text(
                    f"SELECT epoch_public_id FROM {schema}.portfolio_pnl_points "
                    "WHERE wallet_public_id = :w AND mode = :m AND valuation_ccy = :c "
                    "AND point_kind = :kind AND known_to = :k"
                ),
                {"w": _WALLET, "m": "live", "c": "USD", "kind": "anchor", "k": KNOWN_TO_MAX},
            )
        ).scalar_one()

    assert _INDEX in current_plan, current_plan
    assert _INDEX in hist_plan, hist_plan
    assert str(legacy_epoch) == _EPOCH_2

    async with repo.session() as session:
        session.add_all(
            [
                _pnl_point(
                    _PgPointSpec(
                        _DUP_WALLET,
                        "live",
                        "USD",
                        "anchor",
                        _T0,
                        _EPOCH_1,
                        "019d0000-0000-7000-8000-00000000d001",
                        _T0,
                        KNOWN_TO_MAX,
                        901,
                    )
                ),
                _pnl_point(
                    _PgPointSpec(
                        _DUP_WALLET,
                        "live",
                        "USD",
                        "anchor",
                        _T0 + timedelta(minutes=1),
                        _EPOCH_2,
                        "019d0000-0000-7000-8000-00000000d002",
                        _T0,
                        KNOWN_TO_MAX,
                        902,
                    )
                ),
            ]
        )
        await session.commit()

    with pytest.raises(MultipleResultsFound):
        await repo.get_portfolio_pnl_anchor(_DUP_WALLET, "live", "USD", None)
    with pytest.raises(MultipleResultsFound):
        await repo.get_portfolio_pnl_anchor(_DUP_WALLET, "live", "USD", _T0 + timedelta(minutes=5))
