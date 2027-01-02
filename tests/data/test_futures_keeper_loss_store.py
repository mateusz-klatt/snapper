"""Verify loss-store validation and migration behavior without a venue."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from importlib import import_module
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.data import futures_keeper_loss_store
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_loss_store import insert_keeper_loss_trip
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.data.futures_keeper_loss_store import lock_keeper_loss_scope
from snapper.data.models import FuturesKeeperLossTrip
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST

_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
_AT = datetime(2026, 12, 30, 2, 45, tzinfo=UTC)
_LIMIT = Decimal("10.00000000000000000000000000001")
_RESULT = Decimal("-10.00000000000000000000000000001")
_TRIP = KeeperLossTrip(_WALLET, "live", _AT, _RESULT, _LIMIT, ACCOUNT_DIGEST)
_TABLE = cast(sa.Table, FuturesKeeperLossTrip.__table__)
_MIGRATION = import_module("snapper.data.migrations.versions.0098_futures_keeper_loss_trips")


def test_trip_normalizes_wallet_and_preserves_exact_threshold() -> None:
    """Canonicalize identity and clock without rounding the loss evidence.

    Given an uppercase wallet UUID and a timezone other than UTC,
    When constructing an exact-threshold loss trip,
    Then the trip matches the UTC spelling and retains both Decimal amounts.
    """
    as_local = _AT.astimezone(timezone(timedelta(hours=1)))
    trip = replace(_TRIP, wallet_public_id=_WALLET.upper(), tripped_at=as_local)
    assert trip == _TRIP
    assert trip.tripped_at.tzinfo == UTC
    assert trip.result_usd == _RESULT
    assert trip.limit_usd == _LIMIT


@pytest.mark.parametrize(
    ("state", "blocks"),
    [
        (KeeperLossState(None, last_trip_at=_AT, reset_at=_AT, baseline_usd=_RESULT), False),
        (KeeperLossState(_TRIP), True),
        (KeeperLossState(None, unknown_since=_AT), True),
        (KeeperLossState(None, account_mismatch=True), True),
        (KeeperLossState(None, foreign_position_since=_AT), True),
    ],
    ids=["reset", "trip", "unknown", "account", "foreign"],
)
def test_each_stored_fact_blocks_openings_on_its_own(state: KeeperLossState, blocks: bool) -> None:
    """Refuse openings for every single reason that the loss guard can store.

    Given: A stored state with one fact, or with nothing but an earlier reset.
    When: An opening asks whether that state allows it.
    Then: Each fact is enough for a refusal, and a finished episode isn't one.
    """
    assert state.blocks_openings is blocks


def test_trip_rejects_a_naive_timestamp() -> None:
    """Reject an ambiguous trip clock.

    Given an otherwise valid trip without a timezone,
    When projecting it as durable evidence,
    Then validation refuses to invent a time zone.
    """
    with pytest.raises(ValueError, match="timezone-aware"):
        replace(_TRIP, tripped_at=_AT.replace(tzinfo=None))


@pytest.mark.parametrize(
    ("result", "limit", "message"),
    [
        ("NaN", "10", "finite amounts"),
        ("-10", "Infinity", "finite amounts"),
        ("-10", "0", "at or below"),
        ("-9.99", "10", "at or below"),
    ],
)
def test_trip_rejects_invalid_result_or_limit(result: str, limit: str, message: str) -> None:
    """Reject invalid or unbreached loss evidence.

    Given a non-finite result, non-positive limit, or result above a valid limit,
    When a caller attempts to construct a trip,
    Then validation refuses it.
    """
    with pytest.raises(ValueError, match=message):
        replace(_TRIP, result_usd=Decimal(result), limit_usd=Decimal(limit))


async def test_postgresql_lock_and_upsert_share_the_canonical_scope() -> None:
    """Build the PostgreSQL advisory lock and insert-once statement.

    Given an aliased wallet UUID and already persisted trip,
    When locking the scope and attempting to insert again,
    Then the lock is canonical, the insert keeps existing evidence and the stored trip returns.
    """
    session = AsyncMock(spec=AsyncSession)
    session.get_bind.return_value.dialect = postgresql.dialect()
    session.scalar.return_value = None
    session.get_one.return_value = FuturesKeeperLossTrip(
        wallet_public_id=_WALLET,
        mode="live",
        tripped_at=_AT,
        result_usd=str(_RESULT),
        limit_usd=str(_LIMIT),
        account_digest=ACCOUNT_DIGEST,
    )
    await lock_keeper_loss_scope(session, _WALLET.upper(), "live")
    assert await insert_keeper_loss_trip(session, _TRIP) == _TRIP
    lock, insert = session.execute.await_args_list
    assert "pg_advisory_xact_lock" in str(lock.args[0])
    assert lock.args[1] == {"scope": f"{_WALLET}:live"}
    sql = str(insert.args[0].compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT DO NOTHING" in sql
    session.get_one.assert_awaited_once_with(FuturesKeeperLossTrip, (_WALLET, "live", _AT))


def test_sqlite_migration_is_reversible_until_the_first_trip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify schema parity and prevent destructive downgrade after a loss trip.

    Given a disposable SQLite database migrated to the loss trip schema,
    When downgrading with and without a persisted trip,
    Then actual trip evidence blocks downgrade and the empty table is removable.
    """
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            monkeypatch.setattr(_MIGRATION, "op", Operations(MigrationContext.configure(conn)))
            _MIGRATION.upgrade()
            inspection = sa.inspect(conn)
            columns = inspection.get_columns(_TABLE.name)
            assert [(col["name"], col["nullable"], str(col["type"])) for col in columns] == [
                (col.name, col.nullable, col.type.compile(dialect=conn.dialect))
                for col in _TABLE.columns
            ]
            assert inspection.get_pk_constraint(_TABLE.name)["constrained_columns"] == [
                "wallet_public_id",
                "mode",
                "tripped_at",
            ]
            assert {col["name"] for col in inspection.get_check_constraints(_TABLE.name)} == {
                "ck_futures_keeper_loss_trips_mode",
                "ck_futures_keeper_loss_trips_reset",
            }
            assert inspection.has_table("futures_keeper_loss_unknown")
            assert inspection.has_table("futures_keeper_foreign_positions")
            conn.execute(
                sa.insert(_TABLE).values(
                    mode="live",
                    wallet_public_id=_WALLET,
                    tripped_at=_AT,
                    result_usd=str(_RESULT),
                    limit_usd=str(_LIMIT),
                    account_digest=ACCOUNT_DIGEST,
                )
            )
            with pytest.raises(RuntimeError, match="has rows"):
                _MIGRATION.downgrade()
            conn.execute(sa.delete(_TABLE))
            _MIGRATION.downgrade()
            assert not sa.inspect(conn).has_table(_TABLE.name)
    finally:
        engine.dispose()


def test_postgresql_downgrade_blocks_concurrent_trip_insert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Take the production table lock before checking for trip evidence.

    Given an empty trip ledger on PostgreSQL,
    When the downgrade checks whether it may remove the table,
    Then an exclusive table lock is held for the check and DDL.
    """
    operations = Mock()
    connection = operations.get_bind.return_value
    connection.dialect = postgresql.dialect()
    connection.scalar.return_value = None
    monkeypatch.setattr(_MIGRATION, "op", operations)
    _MIGRATION.downgrade()
    assert [entry[0] for entry in connection.method_calls] == [
        "execute",
        "scalar",
        "scalar",
        "scalar",
        "scalar",
    ]
    assert str(connection.execute.call_args.args[0]) == (
        "LOCK TABLE futures_keeper_loss_trips, futures_keeper_loss_unknown, futures_keeper_loss_rounds, futures_keeper_foreign_positions IN ACCESS EXCLUSIVE MODE"
    )
    assert [entry.args[0] for entry in operations.drop_table.call_args_list] == [
        "futures_keeper_foreign_positions",
        "futures_keeper_loss_rounds",
        "futures_keeper_loss_unknown",
        _TABLE.name,
    ]


def test_account_digest_separates_kraken_environments_and_accounts() -> None:
    """Keep the same opaque binding within the original Kraken account and environment.

    Given: Two account UUIDs and the production and demo environments.
    When: The keeper derives its storage binding.
    Then: Each combination is distinct and contains no raw account UUID.
    """
    other = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
    original = keeper_account_digest(_WALLET, "production")
    assert (
        len(
            {
                original,
                keeper_account_digest(_WALLET, "demo"),
                keeper_account_digest(other, "production"),
            }
        )
        == 3
    )
    assert _WALLET not in original


async def test_history_digest_matches_the_existing_executor_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use a single account digest for the keeper startup and fee history.

    Given: An executor selection with a matching persisted demo startup proof.
    When: The keeper reads its account binding.
    Then: The stored digest matches the one derived for the history response.

    Args:
        monkeypatch: Supplies the invented native account proof.
    """
    account = "12345678-1000-4000-8000-000000000008"
    selection = ExecutionClientSelection(
        wallet_public_id=_WALLET,
        exchange="kraken_futures",
        mode="live",
        environment="demo",
        credential_public_id="12345678-1000-4000-8000-000000000009",
        credential_timestamp=_AT,
        public_api_origin="https://demo-futures.kraken.com",
    )
    session = AsyncMock(spec=AsyncSession)
    session.scalar.return_value = "12345678-1000-4000-8000-000000000010"
    observation = Mock(client_selection=selection, account_uid=account)
    proof = Mock(payload=Mock(observation=observation))
    monkeypatch.setattr(
        futures_keeper_loss_store,
        "get_bound_native_account_identity",
        AsyncMock(return_value=proof),
    )
    assert await futures_keeper_loss_store.read_keeper_account_digest(
        session, selection
    ) == keeper_account_digest(account, "demo")


def test_migration_leaves_the_previous_keeper_journal_writable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Write the pre-0098 opening and close records across the additive migration.

    Given: The original keeper journal and one existing order.
    When: Migration 0098 is applied and the old journal shape writes a closing order.
    Then: Both records remain readable using the pre-migration table definition.
    """
    old = import_module("snapper.data.migrations.versions.0088_futures_keeper_records")
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            operations = Operations(MigrationContext.configure(conn))
            monkeypatch.setattr(old, "op", operations)
            monkeypatch.setattr(_MIGRATION, "op", operations)
            old.upgrade()
            journal = sa.Table("futures_keeper_records", sa.MetaData(), autoload_with=conn)
            opening = {
                "client_order_id": _WALLET,
                "event": "sent",
                "wallet_public_id": _WALLET,
                "mode": "live",
                "instrument": "ETH-USD-PERP",
                "trading_day": _AT.date(),
                "round_number": 0,
                "purpose": "open",
                "attempt": 1,
                "side": "buy",
                "size": "0.015",
                "reason": "old journal",
                "ends_at": _AT,
                "happened_at": _AT,
                "recorded_at": _AT,
            }
            conn.execute(journal.insert().values(**opening))
            _MIGRATION.upgrade()
            closing = {
                **opening,
                "event": "accepted",
                "purpose": "close",
                "side": "sell",
                "ends_at": None,
            }
            conn.execute(journal.insert().values(**closing))
            assert conn.execute(sa.select(journal.c.purpose)).scalars().all() == ["open", "close"]
    finally:
        engine.dispose()


def test_trip_rejects_a_raw_account_identifier() -> None:
    """Require the privacy-preserving account digest on a trip.

    Given: A UUID in place of the verified account digest.
    When: The store constructs the trip evidence.
    Then: The unsupported account identifier is refused before persistence.
    """
    with pytest.raises(ValueError, match="verified account digest"):
        replace(_TRIP, account_digest=_WALLET)
