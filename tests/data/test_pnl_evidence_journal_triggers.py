"""Tests for the evidence-journal trigger DDL generators and installers.

The SQLite branch is proven against real databases by
``tests/data/test_pnl_evidence_journal.py``; here the PostgreSQL branch is
pinned through a recording connection (only ``dialect.name`` and
``execute`` are consulted), the statement protocol is asserted exactly,
and the registry's structural invariants are pinned so a drifted spec
fails loudly.
"""

from types import SimpleNamespace
from typing import cast

from sqlalchemy.engine import Connection

from snapper.data.pnl_evidence_journal_triggers import EVIDENCE_JOURNAL_SPECS
from snapper.data.pnl_evidence_journal_triggers import drop_pnl_evidence_journal_triggers
from snapper.data.pnl_evidence_journal_triggers import install_pnl_evidence_journal_triggers


class _RecordingConnection:
    """A stand-in connection recording executed statement text."""

    def __init__(self, dialect_name: str) -> None:
        """Record the reported dialect and start an empty statement log."""
        self.dialect = SimpleNamespace(name=dialect_name)
        self.statements: list[str] = []

    def execute(self, clause: object) -> None:
        """Append the rendered statement text to the log."""
        self.statements.append(" ".join(str(clause).split()))


def test_the_registry_journals_fourteen_tables_and_never_the_output() -> None:
    """Pin the registry shape: 14 sources, no snapshotter output table.

    ``portfolio_pnl_points`` is structurally excluded (journaling the
    writer's own output would flip its own seal by construction); the
    three immutable ledgers are insert-only.
    """
    tables = [spec.table for spec in EVIDENCE_JOURNAL_SPECS]
    assert len(tables) == 14
    assert "portfolio_pnl_points" not in tables
    insert_only = {spec.table for spec in EVIDENCE_JOURNAL_SPECS if spec.insert_only}
    assert insert_only == {
        "executions",
        "execution_annulments",
        "execution_annulment_visibility",
    }


def test_postgres_install_emits_the_locked_epoch_protocol() -> None:
    """Each table gets a function whose FIRST action locks the epoch row.

    The ``UPDATE pnl_evidence_epoch`` inside the trigger function is the
    reviewer-required serialization point; the trigger itself is ``AFTER
    ... FOR EACH ROW`` and promoted with ``ENABLE ALWAYS``.
    """
    connection = _RecordingConnection("postgresql")
    install_pnl_evidence_journal_triggers(_as_connection(connection))
    statements = connection.statements
    assert len(statements) == 4 * len(EVIDENCE_JOURNAL_SPECS)
    first_function = statements[0]
    assert first_function.startswith("CREATE OR REPLACE FUNCTION candles_pnl_journal()")
    assert "UPDATE pnl_evidence_epoch SET epoch = epoch + 1 WHERE id = 1" in first_function
    assert "RETURNING epoch INTO v_epoch" in first_function
    assert statements[2].startswith("CREATE TRIGGER candles_pnl_journal_row AFTER INSERT OR")
    assert "FOR EACH ROW" in statements[2]
    assert statements[3].endswith("ENABLE ALWAYS TRIGGER candles_pnl_journal_row")


def test_postgres_insert_only_tables_get_insert_triggers_alone() -> None:
    """The immutable ledgers journal INSERT only on PostgreSQL."""
    connection = _RecordingConnection("postgresql")
    install_pnl_evidence_journal_triggers(_as_connection(connection))
    execution_trigger = next(
        statement
        for statement in connection.statements
        if statement.startswith("CREATE TRIGGER executions_pnl_journal_row")
    )
    assert "AFTER INSERT ON executions" in execution_trigger
    assert "UPDATE" not in execution_trigger.split("EXECUTE")[0].replace("AFTER INSERT", "")


def test_postgres_drop_removes_trigger_and_function_per_table() -> None:
    """The PostgreSQL drop emits a trigger drop and a function drop each."""
    connection = _RecordingConnection("postgresql")
    drop_pnl_evidence_journal_triggers(_as_connection(connection))
    statements = connection.statements
    assert len(statements) == 2 * len(EVIDENCE_JOURNAL_SPECS)
    assert statements[0] == "DROP TRIGGER IF EXISTS candles_pnl_journal_row ON candles"
    assert statements[1] == "DROP FUNCTION IF EXISTS candles_pnl_journal()"


def test_sqlite_drop_emits_if_exists_per_operation() -> None:
    """The SQLite drop covers all three operation triggers per table."""
    connection = _RecordingConnection("sqlite")
    drop_pnl_evidence_journal_triggers(_as_connection(connection))
    statements = connection.statements
    assert len(statements) == 3 * len(EVIDENCE_JOURNAL_SPECS)
    assert statements[0] == "DROP TRIGGER IF EXISTS candles_pnl_journal_insert"


def _as_connection(recording: _RecordingConnection) -> Connection:
    """Present the recording double under the installer's declared type."""
    return cast(Connection, recording)
