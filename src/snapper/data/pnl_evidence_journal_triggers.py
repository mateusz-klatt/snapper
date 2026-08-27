"""Canonical evidence-journal trigger DDL for the P&L generation seal.

Every mutation of every table the snapshotter's valuation depends on is
journaled IN THE WRITER'S OWN TRANSACTION, after first locking and bumping
the single ``pnl_evidence_epoch`` row (reviewer-required): the row lock
serializes every evidence writer against the seal's clear transaction, and
the transactional epoch each writer stamps into its journal rows removes
the serial-commit-order hole — a plain ``max(id)`` cursor would miss a
lower id that commits after a higher one was read.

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

``portfolio_pnl_points`` is DELIBERATELY absent: it is the snapshotter's
own output. Journaling it would flip every scope's own seal on its own
sample writes by construction (livelock); its integrity is carried by the
whole-pass fence (single writer per scope), the CAS supersede, and the
anchor fresh-pair revalidation instead. The three immutable ledgers
(``executions``, ``execution_annulments``,
``execution_annulment_visibility``) journal ``INSERT`` only — their
``BEFORE``-trigger reject walls make ``UPDATE``/``DELETE`` physically
unreachable, so an ``AFTER`` journal trigger for those ops would be dead
DDL.

PostgreSQL specifics: triggers are ``AFTER … FOR EACH ROW`` (the journal
must never block or reorder the write itself), promoted with
``ENABLE ALWAYS`` so ``session_replication_role = replica`` cannot skip
them. On the daily-partitioned ``candles`` parent the trigger is created
on the PARENT: PostgreSQL 11+ clones a partitioned table's row triggers
onto every existing and future partition, so the leaf-creation lifecycle
needs no extra step. Bulk physical deletes (the archiver) journal one row
per deleted row by design — no age or volume heuristic is allowed; a
future candle-retention slice that needs statement-level compression must
extend this module rather than bypass it.

SQLite specifics: one trigger per operation with the epoch bump as the
trigger body's first statement (SQLite runs trigger bodies inside the
statement's transaction; ``BEGIN IMMEDIATE`` writers therefore serialize
exactly like the PostgreSQL row lock). The documented ``batch_alter_table``
rebuild hazard applies: any migration that recreates a journaled table
must re-install these triggers as its final step.
"""

from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.engine import Connection

JOURNAL_TABLE = "pnl_evidence_journal"
EPOCH_TABLE = "pnl_evidence_epoch"
SEAL_TABLE = "pnl_scope_seals"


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
    """

    table: str
    wallet_scope: str | None
    dependency_key: str
    data_time: str | None
    insert_only: bool = False


EVIDENCE_JOURNAL_SPECS: tuple[JournalSpec, ...] = (
    JournalSpec("candles", None, "instrument_public_id", "open_at"),
    JournalSpec("instruments", None, "public_id", None),
    JournalSpec("symbols", None, "public_id", None),
    JournalSpec("instrument_specs", None, "instrument_public_id", None),
    JournalSpec("positions", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("venue_account_observations", "wallet_public_id", "exchange", "timestamp"),
    JournalSpec("executions", "wallet_public_id", "exchange", "executed_at", insert_only=True),
    JournalSpec(
        "execution_annulments", "wallet_public_id", "exchange", "correction_time", insert_only=True
    ),
    JournalSpec(
        "execution_annulment_visibility",
        "wallet_public_id",
        "exchange",
        "observed_at",
        insert_only=True,
    ),
    JournalSpec("orders", "wallet_public_id", "instrument_public_id", None),
    JournalSpec("venue_events", "wallet_public_id", "shard_key", None),
    JournalSpec("accrual_ledger", "wallet_public_id", "instrument_public_id", "accrued_at"),
    JournalSpec("trade_commands", "wallet_public_id", "exchange", None),
    JournalSpec("signals", "wallet_public_id", "instrument_public_id", None),
)


def _projection(spec: JournalSpec, row: str) -> str:
    """Render one journal VALUES projection off the ``NEW``/``OLD`` record."""
    scope = f"{row}.{spec.wallet_scope}" if spec.wallet_scope is not None else "NULL"
    data_time = f"{row}.{spec.data_time}" if spec.data_time is not None else "NULL"
    return f"'{spec.table}', {scope}, CAST({row}.{spec.dependency_key} AS TEXT), {data_time}"


def _postgres_install(connection: Connection, spec: JournalSpec) -> None:
    """Install one table's journal function and trigger on PostgreSQL."""
    function_name = f"{spec.table}_pnl_journal"
    insert_row = (
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"VALUES (v_epoch, {_projection(spec, 'NEW')});"
    )
    delete_row = (
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"VALUES (v_epoch, {_projection(spec, 'OLD')});"
    )
    connection.execute(
        text(
            f"CREATE OR REPLACE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ DECLARE v_epoch BIGINT; BEGIN "
            f"UPDATE {EPOCH_TABLE} SET epoch = epoch + 1 WHERE id = 1 "
            "RETURNING epoch INTO v_epoch; "
            f"IF TG_OP = 'INSERT' THEN {insert_row} "
            f"ELSIF TG_OP = 'DELETE' THEN {delete_row} "
            f"ELSE {delete_row} {insert_row} END IF; "
            "RETURN NULL; END; $$"
        )
    )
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


def _sqlite_body(spec: JournalSpec, rows: Sequence[str]) -> str:
    """Render the SQLite trigger body: epoch bump plus one insert per row."""
    inserts = " ".join(
        f"INSERT INTO {JOURNAL_TABLE}(epoch, source, wallet_scope, dependency_key, data_time) "
        f"SELECT epoch, {_projection(spec, row)} FROM {EPOCH_TABLE} WHERE id = 1;"
        for row in rows
    )
    return f"UPDATE {EPOCH_TABLE} SET epoch = epoch + 1 WHERE id = 1; {inserts}"


def _sqlite_install(connection: Connection, spec: JournalSpec) -> None:
    """Install one table's journal triggers on SQLite."""
    plans: tuple[tuple[str, tuple[str, ...]], ...] = (("insert", ("NEW",)),)
    if not spec.insert_only:
        plans = plans + (("update", ("OLD", "NEW")), ("delete", ("OLD",)))
    for operation, rows in plans:
        connection.execute(
            text(
                f"CREATE TRIGGER IF NOT EXISTS {spec.table}_pnl_journal_{operation} "
                f"AFTER {operation.upper()} ON {spec.table} BEGIN "
                f"{_sqlite_body(spec, rows)} END"
            )
        )


def install_pnl_evidence_journal_triggers(connection: Connection) -> None:
    """Install the idempotent journal triggers for every evidence table."""
    for spec in EVIDENCE_JOURNAL_SPECS:
        if connection.dialect.name == "sqlite":
            _sqlite_install(connection, spec)
        else:
            _postgres_install(connection, spec)


def drop_pnl_evidence_journal_triggers(connection: Connection) -> None:
    """Drop every journal trigger family before dropping the journal tables."""
    for spec in EVIDENCE_JOURNAL_SPECS:
        if connection.dialect.name == "sqlite":
            for operation in ("insert", "update", "delete"):
                connection.execute(
                    text(f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_{operation}")
                )
            continue
        connection.execute(
            text(f"DROP TRIGGER IF EXISTS {spec.table}_pnl_journal_row ON {spec.table}")
        )
        connection.execute(text(f"DROP FUNCTION IF EXISTS {spec.table}_pnl_journal()"))
