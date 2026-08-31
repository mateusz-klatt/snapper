"""Real-mutation sweep over EVERY registered P&L evidence journal spec.

The reviewer's counterexample for the previous evidence battery was exact:
those tests still passed after a spec's projection was repointed at a
column that does not exist, because no test ever mutated most of the
registered tables — the registry was asserted against itself.

Reading the registry to build the expectation reproduces that flaw even
when the mutation IS real, and this module was measured doing exactly
that before it was rewritten: repointing ``positions`` at ``public_id``
left the whole sweep green, because the sweep obligingly wrote its
distinctive token into whatever column the spec now named. So the
expectation here is :data:`_FROZEN_REGISTRY` — an independent, hand-held
copy of all 18 projections that :data:`EVIDENCE_JOURNAL_SPECS` must equal
and that alone drives every write. Changing a projection in the trigger
module is therefore a two-sided edit or a failure, never a silent one.

For each frozen entry the sweep builds a minimal schema-valid row from the
LIVE ``PRAGMA table_info`` of a real created database, writes it, and
asserts the journal row the physical trigger actually produced — source,
wallet scope, dependency key and data time. A projection pointing at a
wrong or absent column cannot survive that: SQLite raises on the trigger
body, or the journal carries a value this sweep deliberately never wrote
into the column the frozen table projects.

The distinctness of the written values is the load-bearing part. Every
synthesized placeholder is derived from its own column name, the wallet
scope is the only column carrying :data:`_WALLET`, the dependency key is
the only column carrying its ``dep-<table>`` token, and the data-time
column is the only ``DATETIME`` carrying :data:`_DATA_TIME` while every
other author-time column carries a visibly different instant. So swapping
``open_at`` for ``timestamp``, or ``instrument_public_id`` for
``public_id``, changes the asserted tuple rather than passing vacuously.

Rows are built by introspection rather than by hand because a hand-written
INSERT drifts the moment a column is added, and a drifted INSERT that fails
to run is exactly the silent no-op the reviewer found. None of the 18
tables declares a foreign key (verified against the created schema), so a
single self-contained row per table is enough; the only per-table
constants below are the literal values the tables' own CHECK constraints
demand, and each is the cheapest value that satisfies them.

The three immutable ledgers are registered ``insert_only``. That is only
safe if their UPDATE and DELETE are physically unreachable, so this module
proves that too rather than assuming it — an ``insert_only`` spec whose
ledger ever accepted an in-place revision would lose that revision from
the evidence journal entirely.
"""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection

from snapper.application.process_manager.executor_topology import MINT_WALLET_PIN_SETTING_KEY
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.pnl_evidence_journal_triggers import EVIDENCE_JOURNAL_SPECS
from snapper.data.pnl_evidence_journal_triggers import JournalSpec
from snapper.data.repository import SQLAlchemyRepository

_WALLET = "0000face-0000-7000-8000-0000000000a1"
_DATA_TIME = datetime(2026, 7, 20, 12, 1, tzinfo=UTC)
_AUTHOR_TIME = datetime(2027, 3, 1, 9, 0, tzinfo=UTC)
_DATA_TIME_TEXT = _DATA_TIME.replace(tzinfo=None).isoformat(sep=" ")
_AUTHOR_TIME_TEXT = _AUTHOR_TIME.replace(tzinfo=None).isoformat(sep=" ")
_KNOWN_TO_TEXT = KNOWN_TO_MAX.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")

_JOURNAL_PROJECTION = "SELECT source, wallet_scope, dependency_key, data_time"

_CONSTRAINT_VALUES: dict[str, dict[str, object]] = {
    "candles": {"timeframe": "1m"},
    "symbols": {"quote": "USD"},
    "venue_account_observations": {
        "attempt_status": "error",
        "balance_status": "error",
        "position_status": "error",
    },
    "executions": {"mode": "live", "side": "buy", "status": "filled"},
    "execution_annulments": {
        "mode": "live",
        "reason": "unwitnessed_phantom",
        "target_execution_digest": "a" * 64,
        "evidence_json": "{}",
    },
    "execution_annulment_visibility": {"mode": "live"},
    "orders": {"side": "buy", "order_type": "market", "status": "open"},
    "accrual_ledger": {"mode": "live", "accrual_type": "funding"},
    "trade_commands": {
        "command_type": "create",
        "mode": "live",
        "side": "buy",
        "order_type": "market",
        "status": "created",
    },
    "wallet_credentials": {"credential_type": "paper"},
    "wallet_operator_scope_grants": {
        "scope_kind": "instrument",
        "instrument_public_id": "grant-instrument",
    },
}

_NEUTRAL_UPDATE_COLUMN: dict[str, str] = {"settings": "value"}

_FROZEN_REGISTRY: tuple[JournalSpec, ...] = (
    JournalSpec("candles", None, "instrument_public_id", "open_at"),
    JournalSpec("instruments", None, "public_id", None),
    JournalSpec("symbols", None, "public_id", None),
    JournalSpec("instrument_specs", None, "instrument_public_id", None),
    JournalSpec("positions", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("venue_account_observations", "wallet_public_id", "exchange", "timestamp"),
    JournalSpec("executions", "wallet_public_id", "exchange", "executed_at", insert_only=True),
    JournalSpec("execution_annulments", "wallet_public_id", "exchange", None, insert_only=True),
    JournalSpec(
        "execution_annulment_visibility",
        "wallet_public_id",
        "exchange",
        None,
        insert_only=True,
    ),
    JournalSpec("orders", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("venue_events", "wallet_public_id", "shard_key", None),
    JournalSpec("accrual_ledger", "wallet_public_id", "instrument_public_id", "accrued_at"),
    JournalSpec("trade_commands", "wallet_public_id", "exchange", None),
    JournalSpec("signals", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("wallet_credentials", None, "exchange", None),
    JournalSpec("wallets", None, "public_id", None),
    JournalSpec("wallet_operator_scope_grants", "wallet_public_id", "operator_public_id", None),
    JournalSpec("settings", None, "key", None, key_filter=MINT_WALLET_PIN_SETTING_KEY),
)

_SPEC_PARAMS = tuple(pytest.param(spec, id=spec.table) for spec in _FROZEN_REGISTRY)
_MUTABLE_PARAMS = tuple(
    pytest.param(spec, id=spec.table) for spec in _FROZEN_REGISTRY if not spec.insert_only
)
_LEDGER_PARAMS = tuple(
    pytest.param(spec, id=spec.table) for spec in _FROZEN_REGISTRY if spec.insert_only
)


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Yield a repository over a freshly created database carrying the triggers."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'sweep.db'}")
    async with repository.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _synthesize(name: str, declared_type: str) -> object:
    """Return a schema-valid placeholder derived from one column's own name.

    Deriving text values from the column name is what makes the sweep
    mutation-sensitive: no two columns share a value, so a projection
    reading the wrong column reports a value this sweep can name.
    ``known_to`` is pinned to the open-interval sentinel so the row is
    ACTIVE and therefore visible to the partial unique indexes and to
    every SCD2 read path; every other author-time column is deliberately
    given an instant distinct from the projected data time.
    """
    if name == "known_to":
        return _KNOWN_TO_TEXT
    upper = declared_type.upper()
    if "DATETIME" in upper:
        return _AUTHOR_TIME_TEXT
    if "BOOLEAN" in upper:
        return 0
    if "INT" in upper:
        return 1
    if "FLOAT" in upper or "NUMERIC" in upper or "REAL" in upper:
        return 1.0
    return name


def _dependency_token(spec: JournalSpec) -> str:
    """Return the distinctive value this sweep writes into the dependency column.

    A conditional spec must write its own filter literal, because the
    trigger-level ``WHEN`` only fires for that exact key.
    """
    key_filter: str | None = spec.key_filter
    if key_filter is not None:
        return key_filter
    return f"dep-{spec.table}"


def _expected(spec: JournalSpec, dependency: str) -> tuple[object, ...]:
    """Render the journal tuple the spec's projection promises for one row."""
    return (
        spec.table,
        _WALLET if spec.wallet_scope is not None else None,
        dependency,
        _DATA_TIME_TEXT if spec.data_time is not None else None,
    )


async def _column_names(conn: AsyncConnection, table: str) -> set[str]:
    """Return every physical column name of one table."""
    rows = (await conn.execute(text(f"PRAGMA table_info({table})"))).fetchall()
    return {str(row[1]) for row in rows}


async def _required_columns(conn: AsyncConnection, table: str) -> list[tuple[str, str]]:
    """List the NOT NULL, non-primary-key columns carrying no server default."""
    rows = (await conn.execute(text(f"PRAGMA table_info({table})"))).fetchall()
    return [
        (str(row[1]), str(row[2]))
        for row in rows
        if int(row[5]) == 0 and int(row[3]) == 1 and row[4] is None
    ]


async def _minimal_row(conn: AsyncConnection, spec: JournalSpec) -> dict[str, object]:
    """Build the minimal schema-valid row carrying this spec's projection."""
    values: dict[str, object] = {
        name: _synthesize(name, declared)
        for name, declared in await _required_columns(conn, spec.table)
    }
    values.update(_CONSTRAINT_VALUES.get(spec.table, {}))
    if spec.wallet_scope is not None:
        values[spec.wallet_scope] = _WALLET
    values[spec.dependency_key] = _dependency_token(spec)
    if spec.data_time is not None:
        values[spec.data_time] = _DATA_TIME_TEXT
    return values


async def _insert_minimal_row(repository: SQLAlchemyRepository, spec: JournalSpec) -> None:
    """Really insert one minimal row into the spec's physical table."""
    async with repository.engine.begin() as conn:
        values = await _minimal_row(conn, spec)
        names = ", ".join(f'"{name}"' for name in values)
        binds = ", ".join(f":{name}" for name in values)
        await conn.execute(
            text(f"INSERT INTO {spec.table} ({names}) VALUES ({binds})"),
            values,
        )


async def _journal_rows(repository: SQLAlchemyRepository) -> list[tuple[object, ...]]:
    """Read the whole evidence journal in physical append order."""
    async with repository.engine.begin() as conn:
        rows = (
            await conn.execute(text(f"{_JOURNAL_PROJECTION} FROM pnl_evidence_journal ORDER BY id"))
        ).fetchall()
    return [tuple(row) for row in rows]


async def _journal_epochs(repository: SQLAlchemyRepository) -> list[int]:
    """Read the epoch stamped on each journal row, in physical append order."""
    async with repository.engine.begin() as conn:
        rows = (
            await conn.execute(text("SELECT epoch FROM pnl_evidence_journal ORDER BY id"))
        ).fetchall()
    return [int(row[0]) for row in rows]


def test_the_registry_equals_the_frozen_projection_table() -> None:
    """The live registry must equal the sweep's independent frozen copy.

    Given: :data:`_FROZEN_REGISTRY`, a hand-held copy of all 18 projections
        that no production code reads.
    When: It is compared, in order, with the live registry.
    Then: They are equal. This is what stops the sweep from asserting the
        registry against itself: repointing a projection in the trigger
        module fails HERE with the drifted entry named, and separately
        fails the physical sweep below, which keeps writing into the
        column the frozen table names.
    """
    assert EVIDENCE_JOURNAL_SPECS == _FROZEN_REGISTRY


def test_the_registry_covers_eighteen_distinct_tables() -> None:
    """The sweep's coverage claim is pinned to the registry's actual size.

    Given: The canonical evidence-journal registry.
    When: Its entries are counted and its table names de-duplicated.
    Then: Both are 18 — a nineteenth source added without a sweep entry,
        or a duplicated table silently shadowing another spec, fails here
        rather than passing unnoticed.
    """
    assert len(EVIDENCE_JOURNAL_SPECS) == 18
    assert len({spec.table for spec in EVIDENCE_JOURNAL_SPECS}) == 18


def test_settings_is_the_only_conditional_spec_and_pins_the_mint_key() -> None:
    """The one conditional spec filters on the resolver's own pin key.

    Given: The registry, in which ``settings`` alone carries a key filter.
    When: The conditional specs are collected and their literal read.
    Then: Only ``settings`` is conditional and its literal equals
        :data:`MINT_WALLET_PIN_SETTING_KEY` — the data layer must not
        import the application layer, so this test IS the coupling that
        keeps the duplicated literal honest.
    """
    conditional = [spec for spec in EVIDENCE_JOURNAL_SPECS if spec.key_filter is not None]
    assert [spec.table for spec in conditional] == ["settings"]
    assert conditional[0].key_filter == MINT_WALLET_PIN_SETTING_KEY


async def test_every_registered_projection_column_physically_exists(
    repo: SQLAlchemyRepository,
) -> None:
    """Each spec's projected columns exist on its own physical table.

    Given: A real created database carrying every journaled table.
    When: Every spec's wallet-scope, dependency-key and data-time columns
        are checked against the live ``PRAGMA table_info``.
    Then: All of them exist — the reviewer's exact counterexample, a
        projection repointed at a column that is not there, is a failure
        here even before any row is written.
    """
    async with repo.engine.begin() as conn:
        for spec in EVIDENCE_JOURNAL_SPECS:
            columns = await _column_names(conn, spec.table)
            projected = {spec.dependency_key, spec.wallet_scope, spec.data_time} - {None}
            assert projected <= columns, f"{spec.table} projects columns it does not have"


@pytest.mark.parametrize("spec", _SPEC_PARAMS)
async def test_a_real_insert_journals_exactly_the_registered_projection(
    repo: SQLAlchemyRepository, spec: JournalSpec
) -> None:
    """A real INSERT into every registered table journals its own projection.

    Given: A real database and a minimal schema-valid row whose wallet
        scope, dependency key and data time each carry a value written
        into no other column.
    When: The row is really inserted through the physical table.
    Then: Exactly one journal row appears, carrying this table's name and
        the spec's promised projection, and the epoch advanced by exactly
        one — so a mis-projected, missing, or duplicated journal write is
        visible in the asserted tuple.
    """
    await _insert_minimal_row(repo, spec)
    assert await _journal_rows(repo) == [_expected(spec, _dependency_token(spec))]
    assert await _journal_epochs(repo) == [1]
    assert await repo.read_pnl_evidence_epoch() == 1


@pytest.mark.parametrize("spec", _MUTABLE_PARAMS)
async def test_a_real_update_journals_old_then_new_and_delete_journals_old(
    repo: SQLAlchemyRepository, spec: JournalSpec
) -> None:
    """UPDATE journals OLD then NEW, DELETE journals OLD, on every mutable table.

    Given: One really inserted row per mutable registered table.
    When: The dependency-key column is really moved to a fresh token and
        the row is then really deleted — except for the conditional
        ``settings`` spec, whose key must stay on the filter literal for
        the trigger's ``WHEN`` to remain the subject, so a neutral column
        is moved instead.
    Then: Four journal rows in physical order — INSERT NEW, UPDATE OLD,
        UPDATE NEW, DELETE OLD — proving the OLD projection is journaled
        BEFORE the new one, so a row moved out of a sealed window cannot
        hide the invalidation of the range it left. Their epochs are
        ``[1, 2, 2, 3]``: one bump per mutating STATEMENT, with the
        UPDATE's two projections sharing the single epoch of the one
        atomic write that produced them, so a seal reading at epoch 1 can
        never observe half of an update.
    """
    await _insert_minimal_row(repo, spec)
    dependency = _dependency_token(spec)
    column = _NEUTRAL_UPDATE_COLUMN.get(spec.table, spec.dependency_key)
    neutral = column != spec.dependency_key
    written = "moved-value" if neutral else f"moved-{spec.table}"
    moved = dependency if neutral else written
    async with repo.engine.begin() as conn:
        await conn.execute(text(f'UPDATE {spec.table} SET "{column}" = :v'), {"v": written})
        await conn.execute(text(f"DELETE FROM {spec.table}"))
    assert await _journal_rows(repo) == [
        _expected(spec, dependency),
        _expected(spec, dependency),
        _expected(spec, moved),
        _expected(spec, moved),
    ]
    assert await _journal_epochs(repo) == [1, 2, 2, 3]
    assert await repo.read_pnl_evidence_epoch() == 3


@pytest.mark.parametrize("spec", _LEDGER_PARAMS)
async def test_an_insert_only_ledger_physically_refuses_update_and_delete(
    repo: SQLAlchemyRepository, spec: JournalSpec
) -> None:
    """``insert_only`` is safe only because the ledger itself rejects revisions.

    Given: One really inserted row in an immutable ledger registered as
        ``insert_only``, so the registry installs no UPDATE or DELETE
        journal trigger for it.
    When: A raw UPDATE and a raw DELETE are really issued against it.
    Then: Both are physically refused as append-only and the journal is
        byte-identical afterwards — an in-place revision that slipped
        through would be lost from the evidence journal entirely, which is
        exactly what the missing triggers would fail to record.
    """
    await _insert_minimal_row(repo, spec)
    baseline = await _journal_rows(repo)
    assert baseline == [_expected(spec, _dependency_token(spec))]
    statements = (
        f"UPDATE {spec.table} SET \"{spec.dependency_key}\" = 'revised'",
        f"DELETE FROM {spec.table}",
    )
    for statement in statements:
        with pytest.raises(DBAPIError, match="append-only"):
            async with repo.engine.begin() as conn:
                await conn.execute(text(statement))
    assert await _journal_rows(repo) == baseline
