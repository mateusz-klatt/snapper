"""Verify venue_account_states attempt index declarations, migration 0096, and query plans."""

import os
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import call
from uuid import uuid4
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import dialect as postgres_dialect
from sqlalchemy.engine import Dialect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_MIGRATION = import_module(
    "snapper.data.migrations.versions.0096_venue_account_states_attempt_index"
)
_TABLE = "venue_account_states"
_SCHEMA = "venue_data"
_INDEX = "ix_venue_account_states_public_id_attempt"
_COLUMNS = ("public_id", "current_attempt_observation_id")
_WALLET = "019d0000-0000-7000-8000-000000001315"
_STATE_ID = "019d0000-0000-7000-8000-00000000a315"
_SESSION = "019d0000-0000-7000-8000-000000005315"
_T0 = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)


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
    """Build or reuse the attempt lookup index and repair an invalid remnant.

    Given:
        PostgreSQL catalog state where the index is missing, valid, or invalid.
    When:
        Migration 0096 upgrade runs.
    Then:
        An invalid remnant is dropped concurrently first, creation runs concurrently
        on ``(public_id, current_attempt_observation_id)``, validity is checked, and
        DDL timeouts are bounded and restored.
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
    assert create_call.kwargs == {
        "schema": _SCHEMA,
        "postgresql_concurrently": True,
        "if_not_exists": True,
    }


@pytest.mark.parametrize("final_state", [None, "invalid"], ids=["missing", "invalid"])
def test_postgresql_upgrade_fails_if_index_is_unusable_after_build(
    monkeypatch: pytest.MonkeyPatch, final_state: str | None
) -> None:
    """Keep migration 0096 pending when the rebuilt index is unusable.

    Given:
        PostgreSQL catalog still reports the index as missing or invalid after creation.
    When:
        Migration 0096 upgrade verifies the index state.
    Then:
        RuntimeError is raised and both DDL timeouts are restored.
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

    Given:
        PostgreSQL cannot resolve a schema for ``venue_account_states``.
    When:
        Either upgrade or downgrade runs.
    Then:
        RuntimeError is raised before any index DDL and timeouts are restored.
    """
    operations = _postgres_operations(monkeypatch, (None,))

    with pytest.raises(RuntimeError, match=f"Cannot resolve schema of {_TABLE}"):
        getattr(_MIGRATION, direction)()

    _assert_bounded_autocommit(operations)
    operations.create_index.assert_not_called()
    operations.drop_index.assert_not_called()


def test_postgresql_downgrade_drops_only_attempt_index_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drop only the attempt lookup index concurrently on PostgreSQL downgrade.

    Given:
        A resolvable ``venue_account_states`` table schema.
    When:
        Migration 0096 downgrade runs.
    Then:
        Only ``ix_venue_account_states_public_id_attempt`` is dropped concurrently
        with ``if_exists=True`` and bounded timeouts.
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


def test_model_and_sqlite_index_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    """Match ORM index declaration with physical SQLite upgrade and downgrade.

    Given:
        The ``VenueAccountState`` ORM metadata and a minimal SQLite table.
    When:
        Upgrade and downgrade each run twice, followed by a fresh upgrade.
    Then:
        The declared non-unique full-table index matches the physical SQLite index
        without altering unrelated indexes or stored rows.
    """
    model_indexes = {
        str(index.name): (
            tuple(column.name for column in index.columns),
            bool(index.unique),
            index.dialect_options["sqlite"].get("where"),
            index.dialect_options["postgresql"].get("where"),
        )
        for index in VenueAccountState.__table__.indexes
        if index.name == _INDEX
    }
    assert model_indexes == {_INDEX: (_COLUMNS, False, None, None)}

    engine = sa.create_engine("sqlite:///:memory:")
    try:
        with engine.begin() as connection:
            connection.execute(
                sa.text(
                    "CREATE TABLE venue_account_states ("
                    "id INTEGER PRIMARY KEY, public_id TEXT NOT NULL, "
                    "current_attempt_observation_id INTEGER NOT NULL)"
                )
            )
            connection.execute(
                sa.text(
                    "INSERT INTO venue_account_states "
                    "(id, public_id, current_attempt_observation_id) VALUES (1, :pid, 7)"
                ),
                {"pid": _STATE_ID},
            )
            monkeypatch.setattr(
                _MIGRATION,
                "op",
                Operations(MigrationContext.configure(connection)),
            )
            _MIGRATION.upgrade()
            _MIGRATION.upgrade()
            indexes = {
                str(idx["name"]): (
                    tuple(str(col) for col in idx["column_names"]),
                    bool(idx["unique"]),
                )
                for idx in sa.inspect(connection).get_indexes(_TABLE)
            }
            assert indexes == {_INDEX: (_COLUMNS, False)}
            _MIGRATION.downgrade()
            _MIGRATION.downgrade()
            assert sa.inspect(connection).get_indexes(_TABLE) == []
            _MIGRATION.upgrade()
            assert [idx["name"] for idx in sa.inspect(connection).get_indexes(_TABLE)] == [_INDEX]
            assert connection.scalar(sa.text("SELECT COUNT(*) FROM venue_account_states")) == 1
    finally:
        engine.dispose()


def _seed_state_versions(
    wallet_id: str, state_public_id: str, count: int
) -> tuple[Wallet, list[VenueAccountObservation], list[VenueAccountState]]:
    """Create a wallet with historical and active SCD2 account-state revisions."""
    wallet = Wallet(
        public_id=wallet_id,
        label="index-1315",
        is_paper=False,
        session_id=_SESSION,
        sequence_id=1,
        timestamp=_T0,
        known_to=KNOWN_TO_MAX,
    )
    observations: list[VenueAccountObservation] = []
    states: list[VenueAccountState] = []
    for attempt in range(1, count + 1):
        read_at = _T0 + timedelta(seconds=attempt)
        known_to = KNOWN_TO_MAX if attempt == count else _T0 + timedelta(seconds=attempt + 1)
        observations.append(
            VenueAccountObservation(
                id=attempt,
                public_id=str(uuid7()),
                wallet_public_id=wallet_id,
                exchange="kraken",
                mode="live",
                attempt_status="observed",
                balance_status="observed",
                position_status="observed",
                balances_json="[]",
                open_positions_json="[]",
                balance_observed_at=read_at,
                position_observed_at=read_at,
                session_id=_SESSION,
                sequence_id=attempt,
                timestamp=read_at,
            )
        )
        states.append(
            VenueAccountState(
                public_id=state_public_id,
                wallet_public_id=wallet_id,
                exchange="kraken",
                mode="live",
                sync_status="observed",
                balance_status="observed",
                position_status="observed",
                balances_json="[]",
                open_positions_json="[]",
                balance_observed_at=read_at,
                position_observed_at=read_at,
                current_attempt_observation_id=attempt,
                balance_payload_source_observation_id=attempt,
                position_payload_source_observation_id=attempt,
                authoritative_until=read_at + timedelta(minutes=5),
                session_id=_SESSION,
                sequence_id=attempt,
                timestamp=read_at,
                known_to=known_to,
            )
        )
    return wallet, observations, states


@pytest.mark.asyncio
async def test_0096_sqlite_alembic_round_trip_and_query_plan(tmp_path: Path) -> None:
    """Verify full Alembic 0095->0096->0095->0096 chain and SQLite index plan.

    Given:
        A SQLite database upgraded from 0095 to 0096, downgraded, re-upgraded,
        and populated with historical and active ``venue_account_states`` rows.
    When:
        The margin-verdict lookup by ``(wallet, exchange, mode, public_id,
        current_attempt_observation_id)`` without ``known_to`` is explained and run.
    Then:
        SQLite selects ``ix_venue_account_states_public_id_attempt`` and returns
        the exact historical SCD2 row while active 0095-style reads remain intact.
    """
    db_path = tmp_path / "attempt_0096.db"
    alembic_cfg = Config(str(_ALEMBIC_INI))
    alembic_cfg.set_main_option("sqlalchemy.url", f"sqlite:///{db_path}")
    command.upgrade(alembic_cfg, "0095")
    command.upgrade(alembic_cfg, "0096")
    command.downgrade(alembic_cfg, "0095")
    command.upgrade(alembic_cfg, "0096")

    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        wallet, observations, states = _seed_state_versions(_WALLET, _STATE_ID, 25)
        async with repo.session() as session:
            session.add(wallet)
            session.add_all(observations)
            session.add_all(states)
            await session.commit()

        async with repo.session() as session:
            plan = (
                await session.execute(
                    text(
                        "EXPLAIN QUERY PLAN SELECT id FROM venue_account_states "
                        "WHERE wallet_public_id = :w AND exchange = 'kraken' AND mode = 'live' "
                        "AND public_id = :p AND current_attempt_observation_id = :a"
                    ),
                    {"w": _WALLET, "p": _STATE_ID, "a": 5},
                )
            ).fetchall()
            found = (
                await session.scalars(
                    select(VenueAccountState).where(
                        VenueAccountState.wallet_public_id == _WALLET,
                        VenueAccountState.exchange == "kraken",
                        VenueAccountState.mode == "live",
                        VenueAccountState.public_id == _STATE_ID,
                        VenueAccountState.current_attempt_observation_id == 5,
                    )
                )
            ).one_or_none()
            active = (
                await session.scalars(
                    select(VenueAccountState).where(
                        VenueAccountState.wallet_public_id == _WALLET,
                        VenueAccountState.exchange == "kraken",
                        VenueAccountState.mode == "live",
                        VenueAccountState.known_to == KNOWN_TO_MAX,
                    )
                )
            ).one_or_none()
        assert _INDEX in " ".join(str(row) for row in plan)
        assert found is not None and found.current_attempt_observation_id == 5
        assert active is not None and active.current_attempt_observation_id == 25
    finally:
        await repo.engine.dispose()


def _collect_plan_nodes(node: dict[str, object]) -> list[tuple[str, str | None]]:
    """Flatten PostgreSQL JSON EXPLAIN plan nodes into ``(node_type, index_name)`` pairs."""
    result: list[tuple[str, str | None]] = [
        (
            str(node.get("Node Type", "")),
            None if node.get("Index Name") is None else str(node.get("Index Name")),
        )
    ]
    nested = node.get("Plans")
    if isinstance(nested, list):
        for child in nested:
            if isinstance(child, dict):
                result.extend(_collect_plan_nodes(child))
    return result


@pytest.mark.asyncio
async def test_0096_postgresql_query_plan_uses_attempt_index() -> None:
    """Confirm PostgreSQL picks ``ix_venue_account_states_public_id_attempt`` on historical rows.

    Given:
        An opt-in scratch PostgreSQL schema with migration 0096 applied and hundreds
        of historical SCD2 ``venue_account_states`` revisions analyzed.
    When:
        ``EXPLAIN (FORMAT JSON)`` runs on the margin-verdict lookup by
        ``(wallet_public_id, exchange, mode, public_id, current_attempt_observation_id)``
        without a ``known_to`` filter.
    Then:
        PostgreSQL plans an index scan using ``ix_venue_account_states_public_id_attempt``
        with no sequential scan, and returns the exact historical row.
    """
    try:
        url = make_url(os.environ.get("PNL_TEST_POSTGRES_URL", "").strip())
    except (ArgumentError, ValueError):
        pytest.skip("Set PNL_TEST_POSTGRES_URL to a scratch PostgreSQL database")
    if url.get_backend_name() != "postgresql":
        pytest.skip("PNL_TEST_POSTGRES_URL requires a PostgreSQL backend")
    schema = f"idx_1315_{uuid4().hex}"
    url = url.set(drivername="postgresql+asyncpg")
    repo = SQLAlchemyRepository(
        url.render_as_string(hide_password=False), application_name=schema, caller_disposes=True
    )
    repo.engine.update_execution_options(schema_translate_map={None: schema})

    @event.listens_for(repo.engine.sync_engine, "do_connect")
    def _set_search_path(
        dialect: Dialect,
        connection: ConnectionPoolEntry,
        args: list[object],
        parameters: dict[str, object],
    ) -> None:
        """Bind unqualified schema lookups to the private scratch schema."""
        _ = (dialect, connection, args)
        parameters["server_settings"] = {
            "application_name": schema,
            "search_path": schema,
            "timezone": "UTC",
        }

    try:
        async with repo.engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
        try:
            await repo.create_all()
            wallet, observations, states = _seed_state_versions(_WALLET, _STATE_ID, 400)
            async with repo.session() as session:
                session.add(wallet)
                session.add_all(observations)
                session.add_all(states)
                await session.commit()
            async with repo.engine.connect() as conn:
                await conn.execution_options(isolation_level="AUTOCOMMIT")
                await conn.execute(text("ANALYZE venue_account_states"))
            async with repo.session() as session:
                raw_plan = (
                    await session.execute(
                        text(
                            "EXPLAIN (FORMAT JSON) SELECT id FROM venue_account_states "
                            "WHERE wallet_public_id = CAST(:w AS uuid) "
                            "AND exchange = 'kraken' AND mode = 'live' "
                            "AND public_id = CAST(:p AS uuid) "
                            "AND current_attempt_observation_id = :a"
                        ),
                        {"w": _WALLET, "p": _STATE_ID, "a": 42},
                    )
                ).scalar_one()
                found = (
                    await session.scalars(
                        select(VenueAccountState).where(
                            VenueAccountState.wallet_public_id == _WALLET,
                            VenueAccountState.exchange == "kraken",
                            VenueAccountState.mode == "live",
                            VenueAccountState.public_id == _STATE_ID,
                            VenueAccountState.current_attempt_observation_id == 42,
                        )
                    )
                ).one_or_none()
            assert isinstance(raw_plan, list) and raw_plan
            plan_root = raw_plan[0]["Plan"]
            assert isinstance(plan_root, dict)
            nodes = _collect_plan_nodes(plan_root)
            assert any(index_name == _INDEX for _, index_name in nodes), nodes
            assert not any(node_type == "Seq Scan" for node_type, _ in nodes), nodes
            assert found is not None and found.current_attempt_observation_id == 42
        finally:
            async with repo.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True))
    finally:
        await repo.engine.dispose()
