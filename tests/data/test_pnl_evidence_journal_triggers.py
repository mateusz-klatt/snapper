"""Tests for the evidence-journal trigger DDL generators and installers.

Three layers of proof, deliberately separated:

* the REGISTRY invariants — which tables journal, with which projection —
  are asserted directly against :data:`EVIDENCE_JOURNAL_SPECS`;
* the POSTGRESQL statement protocol is pinned through a recording
  connection (only ``dialect.name`` and ``execute`` are consulted), because
  no server is available in the unit suite and the emitted text is the
  whole contract migration 0053 ships;
* the SQLITE branch is additionally driven against a REAL in-memory
  database, because rendered text that never parses would satisfy a
  recording double forever. ``Base.metadata.create_all`` installs
  byte-identical DDL to migration 0053, so the trigger set read back out of
  ``sqlite_master`` is the shipped one.

Row-level journal projections (INSERT/UPDATE/DELETE contents, horizon
intersection, the seal itself) live in
``tests/data/test_pnl_evidence_journal.py``; this module pins the DDL
protocol, the reject walls, and the conditional mint-pin filter.
"""

from collections.abc import Iterator
from types import SimpleNamespace
from typing import Final
from typing import cast

import pytest
from sqlalchemy import create_engine
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from snapper.application.process_manager.executor_topology import MINT_WALLET_PIN_SETTING_KEY
from snapper.data.models import Base
from snapper.data.pnl_evidence_journal_triggers import EPOCH_TABLE
from snapper.data.pnl_evidence_journal_triggers import EVIDENCE_JOURNAL_SPECS
from snapper.data.pnl_evidence_journal_triggers import JOURNAL_TABLE
from snapper.data.pnl_evidence_journal_triggers import MINT_PIN_SETTING_KEY
from snapper.data.pnl_evidence_journal_triggers import SEAL_TABLE
from snapper.data.pnl_evidence_journal_triggers import JournalSpec
from snapper.data.pnl_evidence_journal_triggers import drop_pnl_evidence_journal_triggers
from snapper.data.pnl_evidence_journal_triggers import install_pnl_evidence_journal_triggers

_MINT_KEY_LITERAL: Final[str] = "kraken_equities_realtime_wallet_public_id"
_OUTPUT_TABLE: Final[str] = "portfolio_pnl_points"

_INSERT_ONLY_TABLES: Final[frozenset[str]] = frozenset(
    {"executions", "execution_annulments", "execution_annulment_visibility"}
)

_EPOCH_BUMP: Final[str] = "UPDATE pnl_evidence_epoch SET epoch = epoch + 1 WHERE id = 1"
_FAIL_CLOSED_PG: Final[str] = (
    "IF v_epoch IS NULL THEN RAISE EXCEPTION 'pnl_evidence_epoch singleton missing'; END IF;"
)
_SINGLETON_PROBE: Final[str] = (
    "SELECT RAISE(ABORT, 'pnl_evidence_epoch singleton missing') "
    "WHERE NOT EXISTS (SELECT 1 FROM pnl_evidence_epoch WHERE id = 1);"
)

_POSTGRES_GUARD_TRIGGERS: Final[tuple[tuple[str, str], ...]] = (
    ("pnl_evidence_journal_guard", JOURNAL_TABLE),
    ("pnl_evidence_epoch_guard_delete", EPOCH_TABLE),
    ("pnl_evidence_epoch_guard_rewind", EPOCH_TABLE),
)

_POSTGRES_TRUNCATE_GUARD_TRIGGERS: Final[tuple[tuple[str, str], ...]] = (
    ("pnl_evidence_journal_guard_truncate", JOURNAL_TABLE),
    ("pnl_evidence_epoch_guard_truncate", EPOCH_TABLE),
)
"""Statement-level TRUNCATE walls, PostgreSQL only.

``TRUNCATE`` is neither an ``UPDATE`` nor a row ``DELETE``, so the row-level
guards are structurally blind to it — and it was measured to rewind the epoch
counter on PostgreSQL 18.6, which would leave every seal cursor pointing into
the future with no error anywhere. SQLite has no such statement, hence no
sibling entry: the asymmetry is real and stated rather than papered over.
"""

_SQLITE_GUARD_NAMES: Final[tuple[str, ...]] = (
    "pnl_evidence_journal_guard_update",
    "pnl_evidence_journal_guard_delete",
    "pnl_evidence_epoch_guard_delete",
    "pnl_evidence_epoch_guard_rewind",
)

_INSERT_SETTING: Final[str] = (
    "INSERT INTO settings (public_id, session_id, sequence_id, timestamp, known_to, key, "
    "value, category, description, is_encrypted, updated_by) VALUES (:public_id, "
    "'00000000-0000-7000-8000-000000000001', 1, '2026-07-20 12:00:00', "
    "'9999-12-31 00:00:00', :key, 'v', 'general', NULL, 0, NULL)"
)


class _RecordingConnection:
    """A stand-in connection recording executed statement text."""

    def __init__(self, dialect_name: str) -> None:
        """Record the reported dialect and start an empty statement log."""
        self.dialect = SimpleNamespace(name=dialect_name)
        self.statements: list[str] = []

    def execute(self, clause: object) -> None:
        """Append the rendered statement text to the log."""
        self.statements.append(" ".join(str(clause).split()))


def _as_connection(recording: _RecordingConnection) -> Connection:
    """Present the recording double under the installer's declared type."""
    return cast(Connection, recording)


def _install_statements(dialect_name: str) -> list[str]:
    """Return the statements the installer emits for one dialect."""
    connection = _RecordingConnection(dialect_name)
    install_pnl_evidence_journal_triggers(_as_connection(connection))
    return connection.statements


def _drop_statements(dialect_name: str) -> list[str]:
    """Return the statements the dropper emits for one dialect."""
    connection = _RecordingConnection(dialect_name)
    drop_pnl_evidence_journal_triggers(_as_connection(connection))
    return connection.statements


def _spec(table: str) -> JournalSpec:
    """Return the registry entry for one journaled table."""
    return next(spec for spec in EVIDENCE_JOURNAL_SPECS if spec.table == table)


def _operations(spec: JournalSpec) -> tuple[str, ...]:
    """Return the operations one spec is expected to journal."""
    if spec.insert_only:
        return ("insert",)
    return ("insert", "update", "delete")


def _expected_trigger_names() -> dict[str, str]:
    """Map every expected SQLite journal trigger name to its table."""
    return {
        f"{spec.table}_pnl_journal_{operation}": spec.table
        for spec in EVIDENCE_JOURNAL_SPECS
        for operation in _operations(spec)
    }


def _insert_setting(engine: Engine, public_id: str, key: str) -> None:
    """Insert one active settings row through the raw text layer.

    String-bound datetimes keep the deprecated implicit sqlite3 datetime
    adapter from running, so the suite stays warning-clean.
    """
    with engine.begin() as connection:
        connection.execute(text(_INSERT_SETTING), {"public_id": public_id, "key": key})


@pytest.fixture
def sqlite_engine() -> Iterator[Engine]:
    """Yield an in-memory database whose ``create_all`` installed the triggers."""
    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        Base.metadata.create_all(connection)
    try:
        yield engine
    finally:
        engine.dispose()


def test_the_registry_journals_eighteen_sources_and_never_the_seal_plane() -> None:
    """Pin eighteen distinct evidence sources and the structural exclusions.

    ``portfolio_pnl_points`` is the snapshotter's own output: journaling it
    would flip every scope's seal on its own sample writes (livelock). The
    journal, epoch, and seal tables are excluded because a journal trigger
    on them would recurse into the very rows it writes.
    """
    tables = [spec.table for spec in EVIDENCE_JOURNAL_SPECS]
    assert len(tables) == 18
    assert len(set(tables)) == 18
    assert {_OUTPUT_TABLE, JOURNAL_TABLE, EPOCH_TABLE, SEAL_TABLE}.isdisjoint(tables)
    insert_only = {spec.table for spec in EVIDENCE_JOURNAL_SPECS if spec.insert_only}
    assert insert_only == _INSERT_ONLY_TABLES


def test_the_correction_ledgers_project_a_null_data_time() -> None:
    """Both annulment ledgers journal with NO data time.

    ``correction_time`` and ``observed_at`` are AUTHOR-time, while an
    annulment invalidates the valuation at its TARGET execution's economic
    time, which the correction row does not carry. A NULL data time always
    intersects, so an annulment of an arbitrarily old execution can never
    be hidden by the horizon filter. The sibling ``executions`` ledger
    keeps a real economic column, which proves the NULL is a decision and
    not a blanket default for insert-only tables.

    That column is the temporal ``timestamp``, NOT ``executed_at``: no
    writer in this codebase ever populates ``executed_at`` — it is absent
    from the insert row type and from the only insert path — so projecting
    it would have produced a silently NULL data time on the hottest ledger
    of all, which is exactly the failure this test exists to exclude.
    """
    assert _spec("execution_annulments").data_time is None
    assert _spec("execution_annulment_visibility").data_time is None
    assert _spec("executions").data_time == "timestamp"


def test_the_topology_sources_scope_credentials_and_wallets_globally() -> None:
    """Credentials and wallets journal GLOBAL; grants stay wallet-scoped.

    A credential of wallet B changes the shared-exchange executor
    disposition of a different, pinned wallet W, and a ``wallets`` row
    carries the label uniqueness and ``is_paper`` bits the mint-pin match
    depends on: neither mutation can be attributed to one wallet, so a
    wallet-scoped projection would let the horizon filter drop it. A grant
    row names exactly one wallet and therefore stays scoped.
    """
    credentials = _spec("wallet_credentials")
    assert credentials.wallet_scope is None
    assert credentials.dependency_key == "exchange"
    wallets = _spec("wallets")
    assert wallets.wallet_scope is None
    assert wallets.dependency_key == "public_id"
    grants = _spec("wallet_operator_scope_grants")
    assert grants.wallet_scope == "wallet_public_id"
    assert grants.dependency_key == "operator_public_id"


def test_the_settings_spec_pins_the_cross_layer_mint_key_literal() -> None:
    """The settings filter equals the application layer's pin key.

    The data layer must not import the application layer, so the literal is
    duplicated; this assertion is the only thing holding the two copies
    together, and the spelled-out literal pins the DDL the other tests
    assert verbatim. ``settings`` is the SOLE conditional spec — every
    other journaled table takes the epoch lock unconditionally.
    """
    settings = _spec("settings")
    assert settings.key_filter == MINT_WALLET_PIN_SETTING_KEY
    assert MINT_PIN_SETTING_KEY == MINT_WALLET_PIN_SETTING_KEY
    assert MINT_WALLET_PIN_SETTING_KEY == _MINT_KEY_LITERAL
    assert settings.wallet_scope is None
    assert settings.dependency_key == "key"
    conditional = [spec.table for spec in EVIDENCE_JOURNAL_SPECS if spec.key_filter is not None]
    assert conditional == ["settings"]


def test_postgres_install_emits_the_whole_protocol_and_nothing_else() -> None:
    """The install budget is exactly what the registry implies.

    An unconditional spec costs four statements (function, drop, create,
    enable); the conditional spec costs one function plus a drop/create/
    enable triple per operation; the three reject walls cost four each. A
    stray statement outside that budget — or any statement naming the
    snapshotter's own output table — fails here.
    """
    statements = _install_statements("postgresql")
    expected = sum(10 if spec.key_filter is not None else 4 for spec in EVIDENCE_JOURNAL_SPECS)
    assert len(statements) == (
        expected + 4 * len(_POSTGRES_GUARD_TRIGGERS) + 4 * len(_POSTGRES_TRUNCATE_GUARD_TRIGGERS)
    )
    assert not any(_OUTPUT_TABLE in statement for statement in statements)


def test_postgres_functions_bump_then_fail_closed_before_journaling() -> None:
    """Every table's function locks the epoch, ABORTS if absent, then journals.

    Order is load-bearing: the locking ``UPDATE ... RETURNING`` is the
    serialization point against the seal's clear transaction, the
    fail-closed check comes second, and the journal ``INSERT`` only after
    it — a missing singleton must abort the evidence write outright, never
    silently skip its journal entry.
    """
    statements = _install_statements("postgresql")
    bodies = [
        statement
        for statement in statements
        if statement.startswith("CREATE OR REPLACE FUNCTION") and "_pnl_journal()" in statement
    ]
    assert len(bodies) == len(EVIDENCE_JOURNAL_SPECS)
    for body in bodies:
        bump = body.index(f"{_EPOCH_BUMP} RETURNING epoch INTO v_epoch;")
        fail_closed = body.index(_FAIL_CLOSED_PG)
        first_insert = body.index(f"INSERT INTO {JOURNAL_TABLE}")
        assert bump < fail_closed < first_insert


def test_postgres_journal_triggers_are_after_row_and_enable_always() -> None:
    """Journal triggers never block the write and never yield to replication.

    ``AFTER ... FOR EACH ROW`` keeps the journal from blocking or
    reordering the write it records; ``ENABLE ALWAYS`` keeps
    ``session_replication_role = replica`` from skipping it.
    """
    statements = _install_statements("postgresql")
    created = [
        statement
        for statement in statements
        if statement.startswith("CREATE TRIGGER") and "_pnl_journal_" in statement
    ]
    expected = sum(
        len(_operations(spec)) if spec.key_filter is not None else 1
        for spec in EVIDENCE_JOURNAL_SPECS
    )
    assert len(created) == expected
    enabled = {
        statement.split("ENABLE ALWAYS TRIGGER ")[1]
        for statement in statements
        if "ENABLE ALWAYS TRIGGER" in statement
    }
    for statement in created:
        assert " AFTER " in statement
        assert "FOR EACH ROW" in statement
        assert statement.split()[2] in enabled


def test_postgres_insert_only_ledgers_get_insert_triggers_alone() -> None:
    """The immutable ledgers journal INSERT and nothing else.

    Their own BEFORE reject walls make UPDATE and DELETE physically
    unreachable, so an AFTER journal trigger for those operations would be
    dead DDL that can only rot.
    """
    statements = _install_statements("postgresql")
    for table in sorted(_INSERT_ONLY_TABLES):
        triggers = [
            statement
            for statement in statements
            if statement.startswith(f"CREATE TRIGGER {table}_pnl_journal_")
        ]
        assert len(triggers) == 1
        assert (
            f"CREATE TRIGGER {table}_pnl_journal_row AFTER INSERT ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION {table}_pnl_journal()"
        ) == triggers[0]


def test_postgres_conditional_settings_triggers_carry_exact_when_clauses() -> None:
    """The mint-pin filter lives in the trigger's WHEN, one trigger per operation.

    PostgreSQL exposes only ``NEW`` on INSERT and only ``OLD`` on DELETE,
    so a single combined trigger cannot express the filter. Keeping the
    filter at TRIGGER level (not inside the function body) is what stops
    every other settings write — the snapshotter's own durable recompute
    intent above all — from taking the epoch lock and journaling an entry
    that would flip the writer's own seal.
    """
    statements = _install_statements("postgresql")
    prefix = "CREATE TRIGGER settings_pnl_journal_"
    suffix = "FOR EACH ROW WHEN"
    assert (
        f"{prefix}insert AFTER INSERT ON settings {suffix} "
        f"(NEW.key = '{_MINT_KEY_LITERAL}') EXECUTE FUNCTION settings_pnl_journal()"
    ) in statements
    assert (
        f"{prefix}update AFTER UPDATE ON settings {suffix} "
        f"(OLD.key = '{_MINT_KEY_LITERAL}' OR NEW.key = '{_MINT_KEY_LITERAL}') "
        "EXECUTE FUNCTION settings_pnl_journal()"
    ) in statements
    assert (
        f"{prefix}delete AFTER DELETE ON settings {suffix} "
        f"(OLD.key = '{_MINT_KEY_LITERAL}') EXECUTE FUNCTION settings_pnl_journal()"
    ) in statements


def test_postgres_installs_statement_level_truncate_walls() -> None:
    """TRUNCATE gets its own STATEMENT-level wall on both evidence tables.

    Given: the PostgreSQL install protocol,
    When: the emitted statements are inspected,
    Then: both the journal and the epoch table carry a BEFORE TRUNCATE
        trigger promoted with ENABLE ALWAYS. The row-level guards cannot
        see TRUNCATE at all — it is neither an UPDATE nor a row DELETE —
        and it was measured to rewind the epoch counter, which would leave
        every seal cursor pointing into the future with no error anywhere.
    """
    statements = _install_statements("postgresql")
    for name, table in _POSTGRES_TRUNCATE_GUARD_TRIGGERS:
        assert (
            f"CREATE TRIGGER {name}_stmt BEFORE TRUNCATE ON {table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {name}()"
        ) in statements
        assert f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {name}_stmt" in statements
        assert f"DROP TRIGGER IF EXISTS {name}_stmt ON {table}" in statements


def test_sqlite_installs_no_truncate_wall_because_the_statement_does_not_exist() -> None:
    """SQLite gets no TRUNCATE wall, and that asymmetry is deliberate.

    Given: the SQLite install protocol,
    When: it is searched for any TRUNCATE guard,
    Then: none is emitted. SQLite has no TRUNCATE statement, so a wall
        against it would be dead DDL; pinning the absence keeps a future
        reader from assuming dialect parity that does not exist.
    """
    statements = _install_statements("sqlite")
    assert not any("TRUNCATE" in statement.upper() for statement in statements)


def test_postgres_reject_walls_raise_on_rewrite_delete_and_rewind() -> None:
    """Three BEFORE guards: append-only journal, undeletable, unrewindable epoch.

    The rewind guard is conditional so the journal triggers' own forward
    bump still commits; only a lowering UPDATE aborts.
    """
    statements = _install_statements("postgresql")
    for name, table in _POSTGRES_GUARD_TRIGGERS:
        assert any(
            statement.startswith(f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger")
            and "RAISE EXCEPTION" in statement
            for statement in statements
        )
        assert f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {name}_row" in statements
    assert (
        "CREATE TRIGGER pnl_evidence_journal_guard_row BEFORE UPDATE OR DELETE ON "
        "pnl_evidence_journal FOR EACH ROW EXECUTE FUNCTION pnl_evidence_journal_guard()"
    ) in statements
    assert (
        "CREATE TRIGGER pnl_evidence_epoch_guard_delete_row BEFORE DELETE ON "
        "pnl_evidence_epoch FOR EACH ROW EXECUTE FUNCTION pnl_evidence_epoch_guard_delete()"
    ) in statements
    assert (
        "CREATE TRIGGER pnl_evidence_epoch_guard_rewind_row BEFORE UPDATE ON "
        "pnl_evidence_epoch FOR EACH ROW WHEN (NEW.epoch < OLD.epoch) "
        "EXECUTE FUNCTION pnl_evidence_epoch_guard_rewind()"
    ) in statements


def test_postgres_guard_functions_carry_the_exact_abort_messages() -> None:
    """Each reject wall raises its own diagnosable message, not a generic one."""
    statements = _install_statements("postgresql")
    messages = {
        "pnl_evidence_journal_guard": "pnl_evidence_journal is append-only",
        "pnl_evidence_epoch_guard_delete": "pnl_evidence_epoch singleton must not be deleted",
        "pnl_evidence_epoch_guard_rewind": "pnl_evidence_epoch must not rewind",
    }
    for name, message in messages.items():
        assert (
            f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql "
            f"AS $$ BEGIN RAISE EXCEPTION '{message}'; END; $$"
        ) in statements


def test_postgres_drop_removes_every_trigger_variant_and_function() -> None:
    """The drop covers the row trigger, all three per-operation variants, and the function.

    A database installed before the conditional-spec split carries a
    ``_row`` trigger where the current install emits per-operation ones,
    and vice versa; dropping only the shape this build emits would leave
    migration 0053's downgrade with a live trigger pointing at a dropped
    function.
    """
    statements = _drop_statements("postgresql")
    assert len(statements) == (
        5 * len(EVIDENCE_JOURNAL_SPECS)
        + 2 * len(_POSTGRES_GUARD_TRIGGERS)
        + 2 * len(_POSTGRES_TRUNCATE_GUARD_TRIGGERS)
    )
    for spec in EVIDENCE_JOURNAL_SPECS:
        table = spec.table
        assert f"DROP TRIGGER IF EXISTS {table}_pnl_journal_row ON {table}" in statements
        for operation in ("insert", "update", "delete"):
            assert (
                f"DROP TRIGGER IF EXISTS {table}_pnl_journal_{operation} ON {table}" in statements
            )
        assert f"DROP FUNCTION IF EXISTS {table}_pnl_journal()" in statements
    for name, table in _POSTGRES_GUARD_TRIGGERS:
        assert f"DROP TRIGGER IF EXISTS {name}_row ON {table}" in statements
        assert f"DROP FUNCTION IF EXISTS {name}()" in statements
    for name, table in _POSTGRES_TRUNCATE_GUARD_TRIGGERS:
        assert f"DROP TRIGGER IF EXISTS {name}_stmt ON {table}" in statements
        assert f"DROP FUNCTION IF EXISTS {name}()" in statements


def test_sqlite_install_probes_the_singleton_before_bumping_the_epoch() -> None:
    """The fail-closed probe is the FIRST statement of every SQLite body.

    SQLite has no ``UPDATE ... RETURNING ... INTO``, so the singleton's
    existence is proven by an explicit probe. Placing it after the bump
    would let an UPDATE matching zero rows succeed silently and the journal
    INSERT — a ``SELECT ... FROM pnl_evidence_epoch`` — write nothing at
    all, which is exactly the silent skip the fail-closed rule forbids.
    """
    statements = _install_statements("sqlite")
    triggers = [
        statement
        for statement in statements
        if statement.startswith("CREATE TRIGGER IF NOT EXISTS") and "_pnl_journal_" in statement
    ]
    assert len(triggers) == len(_expected_trigger_names())
    for statement in triggers:
        body = statement.split(" BEGIN ", 1)[1]
        assert body.startswith(_SINGLETON_PROBE)
        assert body.index(_SINGLETON_PROBE) < body.index(_EPOCH_BUMP)
        assert body.index(_EPOCH_BUMP) < body.index(f"INSERT INTO {JOURNAL_TABLE}")


def test_sqlite_install_emits_the_whole_protocol_and_nothing_else() -> None:
    """The SQLite budget is one trigger per journaled operation plus four walls."""
    statements = _install_statements("sqlite")
    assert len(statements) == len(_expected_trigger_names()) + len(_SQLITE_GUARD_NAMES)
    assert not any(_OUTPUT_TABLE in statement for statement in statements)


def test_sqlite_install_adds_the_four_reject_walls() -> None:
    """SQLite splits the journal wall per operation and guards the epoch twice."""
    statements = _install_statements("sqlite")
    append_only = "pnl_evidence_journal is append-only"
    assert (
        "CREATE TRIGGER IF NOT EXISTS pnl_evidence_journal_guard_update BEFORE UPDATE ON "
        f"pnl_evidence_journal BEGIN SELECT RAISE(ABORT, '{append_only}'); END"
    ) in statements
    assert (
        "CREATE TRIGGER IF NOT EXISTS pnl_evidence_journal_guard_delete BEFORE DELETE ON "
        f"pnl_evidence_journal BEGIN SELECT RAISE(ABORT, '{append_only}'); END"
    ) in statements
    assert (
        "CREATE TRIGGER IF NOT EXISTS pnl_evidence_epoch_guard_delete BEFORE DELETE ON "
        "pnl_evidence_epoch BEGIN SELECT RAISE(ABORT, "
        "'pnl_evidence_epoch singleton must not be deleted'); END"
    ) in statements
    assert (
        "CREATE TRIGGER IF NOT EXISTS pnl_evidence_epoch_guard_rewind BEFORE UPDATE ON "
        "pnl_evidence_epoch WHEN NEW.epoch < OLD.epoch BEGIN SELECT RAISE(ABORT, "
        "'pnl_evidence_epoch must not rewind'); END"
    ) in statements


def test_sqlite_conditional_settings_triggers_carry_when_on_every_operation() -> None:
    """Every settings trigger is WHEN-filtered on the exact mint-pin key."""
    statements = _install_statements("sqlite")
    headers = [
        statement.split(" BEGIN ", 1)[0]
        for statement in statements
        if "settings_pnl_journal_" in statement
    ]
    prefix = "CREATE TRIGGER IF NOT EXISTS settings_pnl_journal_"
    assert headers == [
        f"{prefix}insert AFTER INSERT ON settings WHEN NEW.key = '{_MINT_KEY_LITERAL}'",
        (
            f"{prefix}update AFTER UPDATE ON settings "
            f"WHEN OLD.key = '{_MINT_KEY_LITERAL}' OR NEW.key = '{_MINT_KEY_LITERAL}'"
        ),
        f"{prefix}delete AFTER DELETE ON settings WHEN OLD.key = '{_MINT_KEY_LITERAL}'",
    ]


def test_sqlite_drop_covers_every_operation_and_reject_wall() -> None:
    """The SQLite drop names all three operations per table plus the four walls.

    Insert-only tables are dropped for all three operations too: the drop
    must clear a database installed by an older, wider registry.
    """
    statements = _drop_statements("sqlite")
    assert len(statements) == 3 * len(EVIDENCE_JOURNAL_SPECS) + len(_SQLITE_GUARD_NAMES)
    for spec in EVIDENCE_JOURNAL_SPECS:
        for operation in ("insert", "update", "delete"):
            assert f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_{operation}" in statements
    for name in _SQLITE_GUARD_NAMES:
        assert f"DROP TRIGGER IF EXISTS {name}" in statements


def test_the_emitted_sqlite_ddl_installs_on_a_real_database(sqlite_engine: Engine) -> None:
    """A real database accepts exactly the registry's trigger set, and no more.

    The recording connection proves the rendered TEXT; only a real engine
    proves that text parses, attaches to the intended tables, and leaves
    the snapshotter's own output table untriggered.
    """
    with sqlite_engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger' "
                "AND name LIKE '%\\_pnl\\_journal\\_%' ESCAPE '\\'"
            )
        ).all()
    installed: dict[str, str] = dict(rows)
    assert installed == _expected_trigger_names()
    assert _OUTPUT_TABLE not in set(installed.values())


def test_the_real_sqlite_reject_walls_are_installed_and_enforced(sqlite_engine: Engine) -> None:
    """Journal rows cannot be rewritten and the epoch cannot be deleted or rewound.

    Present DDL is not enforcement: each forbidden statement is driven
    against a real database and its abort message pinned, while a forward
    bump — the journal triggers' own write — still commits.
    """
    with sqlite_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO pnl_evidence_journal (epoch, source, wallet_scope, "
                "dependency_key, data_time) VALUES (7, 'probe', NULL, 'k', NULL)"
            )
        )
    forbidden = (
        ("UPDATE pnl_evidence_journal SET source = 'x'", "pnl_evidence_journal is append-only"),
        ("DELETE FROM pnl_evidence_journal", "pnl_evidence_journal is append-only"),
        (
            "DELETE FROM pnl_evidence_epoch WHERE id = 1",
            "pnl_evidence_epoch singleton must not be deleted",
        ),
        (
            "UPDATE pnl_evidence_epoch SET epoch = epoch - 1 WHERE id = 1",
            "pnl_evidence_epoch must not rewind",
        ),
    )
    for statement, message in forbidden:
        with pytest.raises(IntegrityError, match=message), sqlite_engine.begin() as connection:
            connection.execute(text(statement))
    with sqlite_engine.begin() as connection:
        connection.execute(text(_EPOCH_BUMP))
        assert connection.execute(text("SELECT epoch FROM pnl_evidence_epoch")).scalar() == 1


def test_the_real_settings_filter_ignores_every_other_key(sqlite_engine: Engine) -> None:
    """Only the mint-pin key journals; every other settings write is invisible.

    This is what lets the snapshotter store its own durable recompute
    intent under a different settings key without taking the epoch lock,
    self-flipping its own seal, or serializing every settings writer
    against the seal transaction. The unchanged epoch is the proof that the
    filter sits on the TRIGGER, not inside its body.
    """
    _insert_setting(sqlite_engine, "00000000-0000-7000-8000-0000000000c1", "pnl.recompute_intent")
    with sqlite_engine.connect() as connection:
        assert connection.execute(text(f"SELECT COUNT(*) FROM {JOURNAL_TABLE}")).scalar() == 0
        assert connection.execute(text(f"SELECT epoch FROM {EPOCH_TABLE}")).scalar() == 0
    _insert_setting(
        sqlite_engine, "00000000-0000-7000-8000-0000000000c2", MINT_WALLET_PIN_SETTING_KEY
    )
    with sqlite_engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT epoch, source, wallet_scope, dependency_key, data_time "
                f"FROM {JOURNAL_TABLE}"
            )
        ).all()
        assert connection.execute(text(f"SELECT epoch FROM {EPOCH_TABLE}")).scalar() == 1
    assert rows == [(1, "settings", None, MINT_WALLET_PIN_SETTING_KEY, None)]


def test_a_missing_epoch_singleton_aborts_the_real_evidence_write(sqlite_engine: Engine) -> None:
    """Fail-closed: with the singleton gone the journaled write itself aborts.

    The delete guard makes the singleton unremovable in a healthy database,
    so it is dropped first to reach the state a botched migration would
    leave behind. The point is that the EVIDENCE write aborts rather than
    committing without its journal entry, which would let a later seal
    certify a window whose input it never saw.
    """
    with sqlite_engine.begin() as connection:
        connection.execute(text("DROP TRIGGER pnl_evidence_epoch_guard_delete"))
        connection.execute(text(f"DELETE FROM {EPOCH_TABLE}"))
    with pytest.raises(IntegrityError, match="pnl_evidence_epoch singleton missing"):
        _insert_setting(
            sqlite_engine, "00000000-0000-7000-8000-0000000000c3", MINT_WALLET_PIN_SETTING_KEY
        )
    with sqlite_engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM settings")).scalar() == 0
