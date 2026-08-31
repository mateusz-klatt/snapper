"""Canonical evidence-journal trigger DDL for the P&L generation seal.

Every mutation of every table the snapshotter's valuation OR topology depends
on is journaled IN THE WRITER'S OWN TRANSACTION, after first locking and
bumping the single ``pnl_evidence_epoch`` row (reviewer-required): the row
lock serializes every evidence writer against the seal's clear transaction,
and the transactional epoch each writer stamps into its journal rows removes
the serial-commit-order hole — a plain ``max(id)`` cursor would miss a lower
id that commits after a higher one was read. A missing epoch singleton is
FAIL-CLOSED (candidate-8 blocker): the trigger ABORTS the evidence write
outright instead of silently skipping the journal entry, in both dialects.

The registry below is the single source of truth for WHICH tables journal
and what each row projects: the wallet-scope column (``NULL`` scope means
the mutation may affect EVERY dependent scope and is never filtered out by
wallet), one dependency-key column for diagnostics, and the data-time
column (``NULL`` data-time likewise always intersects). ``UPDATE``
journals BOTH the OLD and the NEW projection unconditionally — a strict
superset of the reviewer's requirement that both be journaled whenever the
scope, data-time, or dependency key changes — so a row moved out of a
sealed window can never hide the invalidation of its old range. ``INSERT``
projects NEW, ``DELETE`` projects OLD.

Both execution-correction ledgers journal with ``data_time = NULL``
(candidate-8 blocker): ``correction_time`` and ``observed_at`` are
AUTHOR-time, while an annulment invalidates the valuation at its TARGET
execution's economic time, which the correction row does not carry. A
maximal projection means an annulment of an arbitrarily old execution
always intersects every sealed window and can never be hidden by the
horizon filter, at the disclosed price of one maximal re-arm per
correction — corrections are rare by construction.

``venue_events`` journals with GLOBAL scope for a different reason
(candidate-8 HIGH): annulment witnesses are read ACROSS scopes on purpose —
the repository's own docstring says the scope is not re-filtered, because a
scope-crossed witness is still evidence. A row written under wallet B can
therefore carry the lineage of an order belonging to wallet W and change W's
valuation, while a wallet-scoped journal entry would attribute it to B and
the intersection filter would discard it. Wallet-scoping the journal for
this table would mean no re-arm for that class of change, ever. Its
``data_time`` is the VENUE timestamp, not the receive time: the event is
about the instant it happened at the exchange, and a late-arriving event
about an old instant must intersect the window that instant falls in.

The four TOPOLOGY sources (candidate-8 blocker, closed by the mechanical
read-trace agreed in review): ``wallet_credentials`` and ``wallets``
journal fully with GLOBAL (``NULL``) scope — a credential of wallet B
changes the shared-exchange executor disposition of a pinned wallet W,
and a wallet row carries the label uniqueness and ``is_paper`` bits the
mint-pin match depends on, so neither mutation can be attributed to one
wallet scope; ``wallet_operator_scope_grants`` journals wallet-scoped;
``settings`` journals
CONDITIONALLY — a trigger-level ``WHEN`` on the exact mint-pin key — so
the snapshotter's own durable-intent writes (a different settings key)
take no epoch lock, journal nothing, and can neither self-flip a seal nor
serialize every settings writer against it. The key literal is pinned by
test against :data:`MINT_WALLET_PIN_SETTING_KEY` in the process-manager
module; the data layer must not import the application layer.

The ``data_time`` of a spec must be the instant the row is ABOUT, never the
instant it was written (candidate-8 CRITICAL). Author time fails in exactly
one direction, and it is the dangerous one: a correction written now about a
minute an hour ago would carry a data time above the sealed horizon, be
filtered out, and never re-arm that minute. Hence ``executions`` journals the
temporal ``timestamp`` its execution prefix clamps monotonically rather than
``executed_at`` — which no writer in this codebase ever populates, making that
column a silently NULL projection — ``positions`` journals ``marked_at``,
``signals`` journals ``fired_at``, and ``venue_events`` journals the venue's
own timestamp. Where a table genuinely has no economic instant, ``None`` is
correct and maximal, but it is expensive: a NULL always intersects, so a hot
table projecting NULL can prevent the scope from ever sealing. ``orders`` and
``trade_commands`` are deliberately left at ``None`` pending a per-table
analysis of which of their several timestamps is the one a mutation is about;
guessing here would trade a known cost for an unknown loss.

``portfolio_pnl_points`` is DELIBERATELY absent: it is the snapshotter's
own output. Journaling it would flip every scope's own seal on its own
sample writes by construction (livelock); its integrity is carried by the
whole-pass fence (single writer per scope), the CAS supersede, the anchor
fresh-pair revalidation, and — candidate-8 — by routing every output write
and the seal itself through the fence-owning connection on PostgreSQL.
The three immutable ledgers (``executions``, ``execution_annulments``,
``execution_annulment_visibility``) journal ``INSERT`` only — their
``BEFORE``-trigger reject walls make ``UPDATE``/``DELETE`` physically
unreachable, so an ``AFTER`` journal trigger for those ops would be dead
DDL.

The journal and the epoch singleton carry their own PHYSICAL reject walls
(candidate-8 blocker): ``UPDATE``/``DELETE`` on the journal abort, and the
epoch row can be neither deleted nor rewound (an ``UPDATE`` lowering
``epoch`` aborts) — in both dialects, so no code path, migration mishap,
or ad-hoc statement can silently rewrite sealed evidence history. On
PostgreSQL a THIRD wall covers ``TRUNCATE``, which the row-level guards
cannot see and which was measured to rewind the counter.

PostgreSQL specifics: journal triggers are ``AFTER … FOR EACH ROW`` (the
journal must never block or reorder the write itself), promoted with
``ENABLE ALWAYS`` so ``session_replication_role = replica`` cannot skip
them; the reject walls are ``BEFORE`` triggers, likewise ``ENABLE
ALWAYS``. On the daily-partitioned ``candles`` parent the trigger is
created on the PARENT: PostgreSQL 11+ clones a partitioned table's row
triggers onto every existing and future partition, so the leaf-creation
lifecycle needs no extra step. A conditional spec (``key_filter``) emits
one trigger per operation because ``WHEN`` may reference only ``NEW`` on
``INSERT`` and only ``OLD`` on ``DELETE``. Bulk physical deletes (the
archiver) journal one row per deleted row by design — no age or volume
heuristic is allowed; a future candle-retention slice that needs
statement-level compression must extend this module rather than bypass it.

SQLite specifics: one trigger per operation with the fail-closed singleton
probe as the body's first statement, the epoch bump second (SQLite runs
trigger bodies inside the statement's transaction; ``BEGIN IMMEDIATE``
writers therefore serialize exactly like the PostgreSQL row lock). The
documented ``batch_alter_table`` rebuild hazard applies: any migration
that recreates a journaled table must re-install these triggers as its
final step.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

from sqlalchemy import text
from sqlalchemy.engine import Connection

JOURNAL_TABLE = "pnl_evidence_journal"
EPOCH_TABLE = "pnl_evidence_epoch"
SEAL_TABLE = "pnl_scope_seals"

MINT_PIN_SETTING_KEY: Final[str] = "kraken_equities_realtime_wallet_public_id"

_EPOCH_MISSING_MESSAGE: Final[str] = "pnl_evidence_epoch singleton missing"
_JOURNAL_APPEND_ONLY_MESSAGE: Final[str] = "pnl_evidence_journal is append-only"
_EPOCH_DELETE_MESSAGE: Final[str] = "pnl_evidence_epoch singleton must not be deleted"
_EPOCH_REWIND_MESSAGE: Final[str] = "pnl_evidence_epoch must not rewind"


@dataclass(frozen=True, slots=True)
class JournalSpec:
    """One evidence table's journaling projection.

    Attributes:
        table: Physical table name the triggers attach to.
        wallet_scope: Wallet-scope column, or ``None`` for a global table
            whose mutations affect every dependent scope.
        dependency_key: Diagnostic identity column recorded verbatim.
        data_time: Column carrying the instant the row is ABOUT, or
            ``None`` when only author-time exists (always intersects).
        insert_only: Journal only ``INSERT`` (immutable-ledger tables).
        key_filter: When set, journal only rows whose ``key`` column
            equals this literal (trigger-level ``WHEN``, so filtered-out
            writes take no epoch lock and journal nothing).
    """

    table: str
    wallet_scope: str | None
    dependency_key: str
    data_time: str | None
    insert_only: bool = False
    key_filter: str | None = None


EVIDENCE_JOURNAL_SPECS: tuple[JournalSpec, ...] = (
    JournalSpec("candles", None, "instrument_public_id", "open_at"),
    JournalSpec("instruments", None, "public_id", None),
    JournalSpec("symbols", None, "public_id", None),
    JournalSpec("instrument_specs", None, "instrument_public_id", None),
    JournalSpec("positions", "wallet_public_id", "instrument_public_id", "marked_at"),
    JournalSpec("venue_account_observations", "wallet_public_id", "exchange", "timestamp"),
    JournalSpec("executions", "wallet_public_id", "exchange", "timestamp", insert_only=True),
    JournalSpec("execution_annulments", "wallet_public_id", "exchange", None, insert_only=True),
    JournalSpec(
        "execution_annulment_visibility",
        "wallet_public_id",
        "exchange",
        None,
        insert_only=True,
    ),
    JournalSpec("orders", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("venue_events", None, "shard_key", "venue_timestamp"),
    JournalSpec("accrual_ledger", "wallet_public_id", "instrument_public_id", "accrued_at"),
    JournalSpec("trade_commands", "wallet_public_id", "exchange", None),
    JournalSpec("signals", "wallet_public_id", "instrument_public_id", "fired_at"),
    JournalSpec("wallet_credentials", None, "exchange", None),
    JournalSpec("wallets", None, "public_id", None),
    JournalSpec("wallet_operator_scope_grants", "wallet_public_id", "operator_public_id", None),
    JournalSpec("settings", None, "key", None, key_filter=MINT_PIN_SETTING_KEY),
)

_OPERATION_ROWS: Final[tuple[tuple[str, tuple[str, ...]], ...]] = (
    ("insert", ("NEW",)),
    ("update", ("OLD", "NEW")),
    ("delete", ("OLD",)),
)


def _spec_operations(spec: JournalSpec) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Return the per-operation projection plan for one spec."""
    if spec.insert_only:
        return (_OPERATION_ROWS[0],)
    return _OPERATION_ROWS


def _key_filter_condition(spec: JournalSpec, operation: str) -> str | None:
    """Render the trigger-level ``WHEN`` condition for a conditional spec."""
    if spec.key_filter is None:
        return None
    literal = spec.key_filter.replace("'", "''")
    if operation == "insert":
        return f"NEW.key = '{literal}'"
    if operation == "delete":
        return f"OLD.key = '{literal}'"
    return f"OLD.key = '{literal}' OR NEW.key = '{literal}'"


def _projection(spec: JournalSpec, row: str) -> str:
    """Render one journal VALUES projection off the ``NEW``/``OLD`` record."""
    scope = f"{row}.{spec.wallet_scope}" if spec.wallet_scope is not None else "NULL"
    data_time = f"{row}.{spec.data_time}" if spec.data_time is not None else "NULL"
    return f"'{spec.table}', {scope}, CAST({row}.{spec.dependency_key} AS TEXT), {data_time}"


def _postgres_function_body(spec: JournalSpec) -> str:
    """Render the shared plpgsql journal function body for one spec."""
    insert_row = (
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"VALUES (v_epoch, {_projection(spec, 'NEW')});"
    )
    delete_row = (
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"VALUES (v_epoch, {_projection(spec, 'OLD')});"
    )
    return (
        "DECLARE v_epoch BIGINT; BEGIN "
        f"UPDATE {EPOCH_TABLE} SET epoch = epoch + 1 WHERE id = 1 "
        "RETURNING epoch INTO v_epoch; "
        f"IF v_epoch IS NULL THEN RAISE EXCEPTION '{_EPOCH_MISSING_MESSAGE}'; END IF; "
        f"IF TG_OP = 'INSERT' THEN {insert_row} "
        f"ELSIF TG_OP = 'DELETE' THEN {delete_row} "
        f"ELSE {delete_row} {insert_row} END IF; "
        "RETURN NULL; END;"
    )


def _postgres_install(connection: Connection, spec: JournalSpec) -> None:
    """Install one table's journal function and trigger(s) on PostgreSQL."""
    function_name = f"{spec.table}_pnl_journal"
    connection.execute(
        text(
            f"CREATE OR REPLACE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql "
            f"AS $$ {_postgres_function_body(spec)} $$"
        )
    )
    if spec.key_filter is None:
        operations = "INSERT" if spec.insert_only else "INSERT OR UPDATE OR DELETE"
        trigger_name = f"{spec.table}_pnl_journal_row"
        connection.execute(text(f"DROP TRIGGER IF EXISTS {trigger_name} ON {spec.table}"))
        connection.execute(
            text(
                f"CREATE TRIGGER {trigger_name} AFTER {operations} ON {spec.table} "
                f"FOR EACH ROW EXECUTE FUNCTION {function_name}()"
            )
        )
        connection.execute(text(f"ALTER TABLE {spec.table} ENABLE ALWAYS TRIGGER {trigger_name}"))
        return
    for operation, _rows in _spec_operations(spec):
        trigger_name = f"{spec.table}_pnl_journal_{operation}"
        condition = _key_filter_condition(spec, operation)
        connection.execute(text(f"DROP TRIGGER IF EXISTS {trigger_name} ON {spec.table}"))
        connection.execute(
            text(
                f"CREATE TRIGGER {trigger_name} AFTER {operation.upper()} ON {spec.table} "
                f"FOR EACH ROW WHEN ({condition}) EXECUTE FUNCTION {function_name}()"
            )
        )
        connection.execute(text(f"ALTER TABLE {spec.table} ENABLE ALWAYS TRIGGER {trigger_name}"))


def _sqlite_body(spec: JournalSpec, rows: Sequence[str]) -> str:
    """Render the SQLite trigger body: fail-closed probe, bump, inserts."""
    probe = (
        f"SELECT RAISE(ABORT, '{_EPOCH_MISSING_MESSAGE}') "
        f"WHERE NOT EXISTS (SELECT 1 FROM {EPOCH_TABLE} WHERE id = 1);"
    )
    inserts = " ".join(
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"SELECT epoch, {_projection(spec, row)} FROM {EPOCH_TABLE} WHERE id = 1;"
        for row in rows
    )
    return f"{probe} UPDATE {EPOCH_TABLE} SET epoch = epoch + 1 WHERE id = 1; {inserts}"


def _sqlite_install(connection: Connection, spec: JournalSpec) -> None:
    """Install one table's journal triggers on SQLite."""
    for operation, rows in _spec_operations(spec):
        condition = _key_filter_condition(spec, operation)
        when_clause = f"WHEN {condition} " if condition is not None else ""
        connection.execute(
            text(
                f"CREATE TRIGGER IF NOT EXISTS {spec.table}_pnl_journal_{operation} "
                f"AFTER {operation.upper()} ON {spec.table} {when_clause}BEGIN "
                f"{_sqlite_body(spec, rows)} END"
            )
        )


_POSTGRES_TRUNCATE_GUARDS: Final[tuple[tuple[str, str, str], ...]] = (
    ("pnl_evidence_journal_guard_truncate", JOURNAL_TABLE, _JOURNAL_APPEND_ONLY_MESSAGE),
    ("pnl_evidence_epoch_guard_truncate", EPOCH_TABLE, _EPOCH_DELETE_MESSAGE),
)
"""``TRUNCATE`` reject walls, PostgreSQL only and STATEMENT-level by necessity.

Measured on PostgreSQL 18.6 (candidate-8): ``TRUNCATE`` rewinds the epoch
counter, and the row-level rewind guard cannot see it — ``TRUNCATE`` is
neither an ``UPDATE`` nor a row ``DELETE``, so a truncated epoch table
silently returns to zero. Every existing seal cursor would then point into
the future and history would stop being re-armable, with no error anywhere.
SQLite has no ``TRUNCATE`` statement, so this class does not exist there;
that asymmetry is stated rather than papered over.
"""


_POSTGRES_GUARDS: Final[tuple[tuple[str, str, str, str, str | None], ...]] = (
    (
        "pnl_evidence_journal_guard",
        JOURNAL_TABLE,
        "BEFORE UPDATE OR DELETE",
        _JOURNAL_APPEND_ONLY_MESSAGE,
        None,
    ),
    (
        "pnl_evidence_epoch_guard_delete",
        EPOCH_TABLE,
        "BEFORE DELETE",
        _EPOCH_DELETE_MESSAGE,
        None,
    ),
    (
        "pnl_evidence_epoch_guard_rewind",
        EPOCH_TABLE,
        "BEFORE UPDATE",
        _EPOCH_REWIND_MESSAGE,
        "NEW.epoch < OLD.epoch",
    ),
)

_SQLITE_GUARDS: Final[tuple[tuple[str, str, str, str, str | None], ...]] = (
    (
        "pnl_evidence_journal_guard_update",
        JOURNAL_TABLE,
        "BEFORE UPDATE",
        _JOURNAL_APPEND_ONLY_MESSAGE,
        None,
    ),
    (
        "pnl_evidence_journal_guard_delete",
        JOURNAL_TABLE,
        "BEFORE DELETE",
        _JOURNAL_APPEND_ONLY_MESSAGE,
        None,
    ),
    (
        "pnl_evidence_epoch_guard_delete",
        EPOCH_TABLE,
        "BEFORE DELETE",
        _EPOCH_DELETE_MESSAGE,
        None,
    ),
    (
        "pnl_evidence_epoch_guard_rewind",
        EPOCH_TABLE,
        "BEFORE UPDATE",
        _EPOCH_REWIND_MESSAGE,
        "NEW.epoch < OLD.epoch",
    ),
)


def _postgres_install_guards(connection: Connection) -> None:
    """Install the append-only and singleton reject walls on PostgreSQL."""
    for name, table, timing, message, condition in _POSTGRES_GUARDS:
        connection.execute(
            text(
                f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql "
                f"AS $$ BEGIN RAISE EXCEPTION '{message}'; END; $$"
            )
        )
        when_clause = f" WHEN ({condition})" if condition is not None else ""
        connection.execute(text(f"DROP TRIGGER IF EXISTS {name}_row ON {table}"))
        connection.execute(
            text(
                f"CREATE TRIGGER {name}_row {timing} ON {table} "
                f"FOR EACH ROW{when_clause} EXECUTE FUNCTION {name}()"
            )
        )
        connection.execute(text(f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {name}_row"))


def _postgres_install_truncate_guards(connection: Connection) -> None:
    """Install the statement-level TRUNCATE reject walls on PostgreSQL."""
    for name, table, message in _POSTGRES_TRUNCATE_GUARDS:
        connection.execute(
            text(
                f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql "
                f"AS $$ BEGIN RAISE EXCEPTION '{message}'; END; $$"
            )
        )
        connection.execute(text(f"DROP TRIGGER IF EXISTS {name}_stmt ON {table}"))
        connection.execute(
            text(
                f"CREATE TRIGGER {name}_stmt BEFORE TRUNCATE ON {table} "
                f"FOR EACH STATEMENT EXECUTE FUNCTION {name}()"
            )
        )
        connection.execute(text(f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {name}_stmt"))


def _sqlite_install_guards(connection: Connection) -> None:
    """Install the append-only and singleton reject walls on SQLite."""
    for name, table, timing, message, condition in _SQLITE_GUARDS:
        when_clause = f"WHEN {condition} " if condition is not None else ""
        connection.execute(
            text(
                f"CREATE TRIGGER IF NOT EXISTS {name} {timing} ON {table} {when_clause}"
                f"BEGIN SELECT RAISE(ABORT, '{message}'); END"
            )
        )


def install_pnl_evidence_journal_triggers(connection: Connection) -> None:
    """Install the idempotent journal triggers and reject walls."""
    is_sqlite = connection.dialect.name == "sqlite"
    for spec in EVIDENCE_JOURNAL_SPECS:
        if is_sqlite:
            _sqlite_install(connection, spec)
        else:
            _postgres_install(connection, spec)
    if is_sqlite:
        _sqlite_install_guards(connection)
    else:
        _postgres_install_guards(connection)
        _postgres_install_truncate_guards(connection)


def drop_pnl_evidence_journal_triggers(connection: Connection) -> None:
    """Drop every journal trigger family and guard before dropping the tables."""
    is_sqlite = connection.dialect.name == "sqlite"
    for spec in EVIDENCE_JOURNAL_SPECS:
        if is_sqlite:
            for operation in ("insert", "update", "delete"):
                connection.execute(
                    text(f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_{operation}")
                )
            continue
        connection.execute(
            text(f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_row ON {spec.table}")
        )
        for operation in ("insert", "update", "delete"):
            connection.execute(
                text(
                    f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_{operation} "
                    f"ON {spec.table}"
                )
            )
        connection.execute(text(f"DROP FUNCTION IF EXISTS {spec.table}_pnl_journal()"))
    if is_sqlite:
        for name, _table, _timing, _message, _condition in _SQLITE_GUARDS:
            connection.execute(text(f"DROP TRIGGER IF EXISTS {name}"))
        return
    for name, table, _timing, _message, _condition in _POSTGRES_GUARDS:
        connection.execute(text(f"DROP TRIGGER IF EXISTS {name}_row ON {table}"))
        connection.execute(text(f"DROP FUNCTION IF EXISTS {name}()"))
    for name, table, _message in _POSTGRES_TRUNCATE_GUARDS:
        connection.execute(text(f"DROP TRIGGER IF EXISTS {name}_stmt ON {table}"))
        connection.execute(text(f"DROP FUNCTION IF EXISTS {name}()"))
