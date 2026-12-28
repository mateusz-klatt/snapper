"""Verify portfolio P&L anchor partial index declarations, migration 0091, and SQLite lookups."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import call

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects.postgresql import dialect as postgres_dialect
from sqlalchemy.exc import MultipleResultsFound

from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioPnlPoint
from snapper.data.repository import SQLAlchemyRepository

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_MIGRATION = import_module("snapper.data.migrations.versions.0091_portfolio_pnl_anchor_index")
_TABLE = "portfolio_pnl_points"
_SCHEMA = "portfolio_data"
_INDEX = "ix_portfolio_pnl_points_anchor"
_COLUMNS = ("wallet_public_id", "mode", "valuation_ccy")
_PREDICATE = "point_kind = 'anchor'"
_WALLET = "019d0000-0000-7000-8000-000000001222"
_OTHER_WALLET = "019d0000-0000-7000-8000-000000001223"
_EPOCH_1 = "019d0000-0000-7000-8000-00000000e001"
_EPOCH_2 = "019d0000-0000-7000-8000-00000000e002"
_SESSION = "019d0000-0000-7000-8000-000000005001"
_T0 = datetime(2026, 7, 1, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _PointSpec:
    """Typed parameters for one synthetic PortfolioPnlPoint ORM row."""

    wallet: str
    point_kind: str
    point_time: datetime
    epoch_public_id: str
    public_id: str
    timestamp: datetime
    known_to: datetime
    sequence_id: int


def _postgres_operations(
    monkeypatch: pytest.MonkeyPatch, scalar_results: tuple[str | None, ...]
) -> MagicMock:
    """Record PostgreSQL Alembic operations with the supplied catalog results."""
    operations = MagicMock()
    connection = operations.get_bind.return_value
    connection.dialect = postgres_dialect()
    connection.scalar.side_effect = scalar_results
    monkeypatch.setattr(_MIGRATION, "op", operations)
    return operations


def _assert_bounded_autocommit(operations: MagicMock) -> None:
    """Verify the concurrent DDL transaction boundary and restored timeouts."""
    block = operations.get_context.return_value.autocommit_block
    block.assert_called_once_with()
    block.return_value.__enter__.assert_called_once_with()
    block.return_value.__exit__.assert_called_once()
    assert operations.execute.call_args_list == [
        call("SET lock_timeout = '5s'"),
        call("SET statement_timeout = '15min'"),
        call("RESET statement_timeout"),
        call("RESET lock_timeout"),
    ]


@pytest.mark.parametrize(
    ("initial_state", "expect_drop"),
    [
        pytest.param(None, False, id="missing"),
        pytest.param("valid", False, id="valid"),
        pytest.param("invalid", True, id="invalid-remnant"),
    ],
)
def test_postgresql_upgrade_builds_reuses_or_repairs_invalid_remnant(
    monkeypatch: pytest.MonkeyPatch,
    initial_state: str | None,
    expect_drop: bool,
) -> None:
    """Build or reuse the partial anchor index and repair an invalid remnant.

    Given: PostgreSQL catalog state where the partial anchor index is missing,
        already valid, or left invalid by an interrupted concurrent build.
    When: Migration 0091 upgrade runs.
    Then: An invalid remnant is dropped concurrently first, creation runs
        concurrently with the fixed predicate, validity is checked, and timeouts
        are bounded and restored.
    """
    operations = _postgres_operations(monkeypatch, (_SCHEMA, initial_state, "valid"))

    _MIGRATION.upgrade()

    _assert_bounded_autocommit(operations)
    expected_drops = (
        [
            call(
                _INDEX,
                table_name=_TABLE,
                schema=_SCHEMA,
                postgresql_concurrently=True,
                if_exists=True,
            )
        ]
        if expect_drop
        else []
    )
    assert operations.drop_index.call_args_list == expected_drops
    ddl = [entry for entry in operations.method_calls if entry[0] in ("create_index", "drop_index")]
    expected_ddl = (
        [("drop_index", _INDEX), ("create_index", _INDEX)]
        if expect_drop
        else [("create_index", _INDEX)]
    )
    assert [(entry[0], entry.args[0]) for entry in ddl] == expected_ddl
    create_call = operations.create_index.call_args
    assert create_call.args == (_INDEX, _TABLE, list(_COLUMNS))
    assert create_call.kwargs["schema"] == _SCHEMA
    assert create_call.kwargs["postgresql_concurrently"] is True
    assert create_call.kwargs["if_not_exists"] is True
    assert str(create_call.kwargs["postgresql_where"]) == _PREDICATE
    schema_lookup, *index_lookups = operations.get_bind.return_value.scalar.call_args_list
    assert schema_lookup.args[1] == {"table": _TABLE}
    assert "to_regclass(:table)" in str(schema_lookup.args[0])
    assert [entry.args[1] for entry in index_lookups] == [
        {"table": _TABLE, "name": _INDEX},
        {"table": _TABLE, "name": _INDEX},
    ]
    assert "c.relnamespace = t.relnamespace" in str(index_lookups[0].args[0])


@pytest.mark.parametrize("final_state", [None, "invalid"], ids=["missing", "invalid"])
def test_postgresql_upgrade_fails_if_index_is_unusable_after_build(
    monkeypatch: pytest.MonkeyPatch, final_state: str | None
) -> None:
    """Keep migration 0091 pending when the rebuilt anchor index is unusable.

    Given: PostgreSQL catalog still reports the index as missing or invalid
        after concurrent creation.
    When: Migration 0091 upgrade verifies the index state.
    Then: RuntimeError is raised and both DDL timeouts are restored.
    """
    operations = _postgres_operations(monkeypatch, (_SCHEMA, "invalid", final_state))

    with pytest.raises(RuntimeError, match=f"Index {_INDEX} is not valid"):
        _MIGRATION.upgrade()

    _assert_bounded_autocommit(operations)
    operations.create_index.assert_called_once()


@pytest.mark.parametrize("direction", ["upgrade", "downgrade"])
def test_postgresql_refuses_ddl_when_table_schema_cannot_be_resolved(
    monkeypatch: pytest.MonkeyPatch, direction: str
) -> None:
    """Avoid touching an index when the table schema cannot be resolved.

    Given: PostgreSQL cannot resolve a schema for portfolio_pnl_points.
    When: Either upgrade or downgrade runs.
    Then: RuntimeError is raised before any index DDL and timeouts are restored.
    """
    operations = _postgres_operations(monkeypatch, (None,))

    with pytest.raises(RuntimeError, match=f"Cannot resolve schema of {_TABLE}"):
        getattr(_MIGRATION, direction)()

    _assert_bounded_autocommit(operations)
    operations.create_index.assert_not_called()
    operations.drop_index.assert_not_called()


def test_postgresql_downgrade_drops_only_anchor_index_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drop only the partial anchor index concurrently on PostgreSQL downgrade.

    Given: A resolvable portfolio_pnl_points table schema.
    When: Migration 0091 downgrade runs.
    Then: Only ix_portfolio_pnl_points_anchor is dropped concurrently with
        if_exists=True and bounded timeouts.
    """
    operations = _postgres_operations(monkeypatch, (_SCHEMA,))

    _MIGRATION.downgrade()

    _assert_bounded_autocommit(operations)
    assert operations.drop_index.call_args_list == [
        call(
            _INDEX,
            table_name=_TABLE,
            schema=_SCHEMA,
            postgresql_concurrently=True,
            if_exists=True,
        )
    ]
    operations.create_index.assert_not_called()


def _sqlite_anchor_index(connection: sa.Connection) -> dict[str, tuple[tuple[str, ...], str, bool]]:
    """Read the physical columns, predicate, and uniqueness of the anchor index."""
    return {
        str(index["name"]): (
            tuple(str(col) for col in index["column_names"]),
            str(index["dialect_options"]["sqlite_where"]),
            bool(index["unique"]),
        )
        for index in sa.inspect(connection).get_indexes(_TABLE)
        if index["name"] == _INDEX
    }


def test_sqlite_anchor_index_matches_model_and_round_trips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Create and remove only the declared non-unique partial anchor index on SQLite.

    Given: A portfolio_pnl_points table with data and an unrelated series index.
    When: Upgrade and downgrade each run twice, followed by a fresh upgrade.
    Then: The physical SQLite index matches PortfolioPnlPoint.__table__.indexes
        and neither rows nor unrelated indexes are disturbed.
    """
    model_indexes = {
        str(index.name): (
            tuple(column.name for column in index.columns),
            str(index.dialect_options["sqlite"]["where"]),
            bool(index.unique),
        )
        for index in PortfolioPnlPoint.__table__.indexes
        if index.name == _INDEX
    }
    assert model_indexes == {_INDEX: (_COLUMNS, _PREDICATE, False)}
    pg_indexes = {
        str(index.name): (
            tuple(column.name for column in index.columns),
            str(index.dialect_options["postgresql"]["where"]),
            bool(index.unique),
        )
        for index in PortfolioPnlPoint.__table__.indexes
        if index.name == _INDEX
    }
    assert pg_indexes == {_INDEX: (_COLUMNS, _PREDICATE, False)}
    assert _MIGRATION.revision == "0091"
    assert _MIGRATION.down_revision == "0090"

    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE portfolio_pnl_points ("
                "wallet_public_id TEXT, mode TEXT, valuation_ccy TEXT, point_kind TEXT)"
            )
            connection.exec_driver_sql(
                "CREATE INDEX series_lookup ON portfolio_pnl_points (wallet_public_id, mode)"
            )
            connection.exec_driver_sql(
                "INSERT INTO portfolio_pnl_points VALUES ('w1', 'live', 'USD', 'anchor')"
            )
            monkeypatch.setattr(
                _MIGRATION, "op", Operations(MigrationContext.configure(connection))
            )
            _MIGRATION.upgrade()
            _MIGRATION.upgrade()
            assert _sqlite_anchor_index(connection) == model_indexes
            _MIGRATION.downgrade()
            _MIGRATION.downgrade()
            assert {index["name"] for index in sa.inspect(connection).get_indexes(_TABLE)} == {
                "series_lookup"
            }
            _MIGRATION.upgrade()
            assert _sqlite_anchor_index(connection) == model_indexes
            assert (
                connection.exec_driver_sql(
                    "SELECT wallet_public_id FROM portfolio_pnl_points"
                ).scalar()
                == "w1"
            )
    finally:
        engine.dispose()


def _pnl_point(spec: _PointSpec) -> PortfolioPnlPoint:
    """Build one valid PortfolioPnlPoint ORM row for repository anchor tests."""
    is_anchor = spec.point_kind == "anchor"
    return PortfolioPnlPoint(
        wallet_public_id=spec.wallet,
        mode="live",
        valuation_ccy="USD",
        point_time=spec.point_time,
        point_kind=spec.point_kind,
        epoch_public_id=spec.epoch_public_id,
        calc_version="v1",
        valuation_status="complete",
        realized_pnl=0.0 if is_anchor else 1.5,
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


def _seed_sqlite_rows(t_hist_end: datetime) -> list[PortfolioPnlPoint]:
    """Create historical/current anchors plus sample points for SQLite plan checks."""
    anchor_public_id = portfolio_pnl_anchor_public_id(_WALLET, "live", "USD")
    rows: list[PortfolioPnlPoint] = [
        _pnl_point(
            _PointSpec(
                _WALLET,
                "anchor",
                _T0,
                _EPOCH_1,
                anchor_public_id,
                _T0,
                t_hist_end,
                1,
            )
        ),
        _pnl_point(
            _PointSpec(
                _WALLET,
                "anchor",
                t_hist_end,
                _EPOCH_2,
                anchor_public_id,
                t_hist_end,
                KNOWN_TO_MAX,
                2,
            )
        ),
    ]
    for idx in range(1, 40):
        rows.append(
            _pnl_point(
                _PointSpec(
                    _WALLET,
                    "sample",
                    _T0 + timedelta(minutes=idx),
                    _EPOCH_2,
                    f"019d0000-0000-7000-8000-00000000b{idx:03d}",
                    t_hist_end + timedelta(minutes=idx),
                    KNOWN_TO_MAX,
                    10 + idx,
                )
            )
        )
    return rows


@pytest.mark.asyncio
async def test_0091_sqlite_alembic_round_trip_and_anchor_queries(tmp_path: Path) -> None:
    """Verify full Alembic 0090->0091->0090->0091 chain, SQLite plan, and anchor lookups.

    Given: A SQLite database migrated to 0090, upgraded to 0091, downgraded, and
        re-upgraded with historical and current anchors plus sample rows.
    When: Current and historical get_portfolio_pnl_anchor lookups run, and when a
        corrupt duplicate visible anchor is present.
    Then: Both lookups use the fixed anchor predicate and partial index, return exact
        temporal results, keep 0090-style bound queries working, and still raise
        MultipleResultsFound on duplicate visible anchors.
    """
    db_path = tmp_path / "anchor_0091.db"
    alembic_cfg = Config(str(_ALEMBIC_INI))
    alembic_cfg.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    command.upgrade(alembic_cfg, "0090")
    command.upgrade(alembic_cfg, "0091")
    command.downgrade(alembic_cfg, "0090")
    command.upgrade(alembic_cfg, "0091")

    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        t_hist_end = _T0 + timedelta(hours=2)
        async with repo.session() as session:
            session.add_all(_seed_sqlite_rows(t_hist_end))
            await session.commit()

        current = await repo.get_portfolio_pnl_anchor(_WALLET, "live", "USD", None)
        assert current is not None and current["epoch_public_id"] == _EPOCH_2
        historical = await repo.get_portfolio_pnl_anchor(
            _WALLET, "live", "USD", _T0 + timedelta(hours=1)
        )
        assert historical is not None and historical["epoch_public_id"] == _EPOCH_1
        assert (
            await repo.get_portfolio_pnl_anchor(_WALLET, "live", "USD", _T0 - timedelta(minutes=1))
            is None
        )

        async with repo.session() as session:
            plan_current = (
                await session.execute(
                    sa.text(
                        "EXPLAIN QUERY PLAN SELECT id FROM portfolio_pnl_points "
                        "WHERE wallet_public_id = :w AND mode = :m AND valuation_ccy = :c "
                        "AND point_kind = 'anchor' AND known_to = :k"
                    ),
                    {
                        "w": _WALLET,
                        "m": "live",
                        "c": "USD",
                        "k": KNOWN_TO_MAX.strftime("%Y-%m-%d %H:%M:%S.%f"),
                    },
                )
            ).fetchall()
            plan_hist = (
                await session.execute(
                    sa.text(
                        "EXPLAIN QUERY PLAN SELECT id FROM portfolio_pnl_points "
                        "WHERE wallet_public_id = :w AND mode = :m AND valuation_ccy = :c "
                        "AND point_kind = 'anchor' AND timestamp <= :t AND known_to > :t"
                    ),
                    {
                        "w": _WALLET,
                        "m": "live",
                        "c": "USD",
                        "t": (_T0 + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S.%f"),
                    },
                )
            ).fetchall()
            legacy_row = (
                await session.execute(
                    sa.select(PortfolioPnlPoint.epoch_public_id).where(
                        PortfolioPnlPoint.wallet_public_id == _WALLET,
                        PortfolioPnlPoint.mode == "live",
                        PortfolioPnlPoint.valuation_ccy == "USD",
                        PortfolioPnlPoint.point_kind == "anchor",
                        PortfolioPnlPoint.known_to == KNOWN_TO_MAX,
                    )
                )
            ).scalar_one()
        assert _INDEX in " ".join(str(row) for row in plan_current)
        assert _INDEX in " ".join(str(row) for row in plan_hist)
        assert legacy_row == _EPOCH_2

        async with repo.session() as session:
            session.add_all(
                [
                    _pnl_point(
                        _PointSpec(
                            _OTHER_WALLET,
                            "anchor",
                            _T0,
                            _EPOCH_1,
                            "019d0000-0000-7000-8000-00000000c001",
                            _T0,
                            KNOWN_TO_MAX,
                            101,
                        )
                    ),
                    _pnl_point(
                        _PointSpec(
                            _OTHER_WALLET,
                            "anchor",
                            _T0 + timedelta(minutes=1),
                            _EPOCH_2,
                            "019d0000-0000-7000-8000-00000000c002",
                            _T0,
                            KNOWN_TO_MAX,
                            102,
                        )
                    ),
                ]
            )
            await session.commit()

        with pytest.raises(MultipleResultsFound):
            await repo.get_portfolio_pnl_anchor(_OTHER_WALLET, "live", "USD", None)
        with pytest.raises(MultipleResultsFound):
            await repo.get_portfolio_pnl_anchor(
                _OTHER_WALLET, "live", "USD", _T0 + timedelta(minutes=5)
            )
    finally:
        await repo.engine.dispose()
