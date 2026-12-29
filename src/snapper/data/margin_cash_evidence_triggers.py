"""Physical append-only guards for certified cash cuts and comparisons."""

from sqlalchemy import text
from sqlalchemy.engine import Connection

MARGIN_CASH_EVIDENCE_TABLES = (
    "portfolio_margin_cash_cuts",
    "portfolio_margin_cash_certificates",
)
MARGIN_CASH_REJECT_MUTATION_FUNCTION = "margin_cash_reject_evidence_mutation"


def install_margin_cash_reject_mutation_function(connection: Connection) -> None:
    """Install the shared PostgreSQL function before creating its first trigger.

    Args:
        connection: Active PostgreSQL DDL connection in the evidence table's schema.
    """
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    connection.execute(
        text(
            f"CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN RAISE EXCEPTION USING "
            "MESSAGE = 'margin cash evidence is append-only: ' || TG_OP || ' forbidden', "
            "ERRCODE = 'raise_exception', TABLE = TG_TABLE_NAME; RETURN NULL; END; $$"
        )
    )


def _sqlite_guards(table_name: str) -> tuple[str, ...]:
    """Reject evidence rewrites even when SQLite REPLACE skips delete triggers."""
    row_guards = tuple(
        f"CREATE TRIGGER {table_name}_reject_{operation.lower()} "
        f"BEFORE {operation} ON {table_name} BEGIN "
        f"SELECT RAISE(ABORT, '{table_name} is append-only: {operation} forbidden'); END"
        for operation in ("UPDATE", "DELETE")
    )
    conflict = "public_id = NEW.public_id"
    if table_name == "portfolio_margin_cash_cuts":
        conflict += (
            " OR (is_opening = true AND NEW.is_opening = true "
            "AND opening_generation_public_id = NEW.opening_generation_public_id)"
        )
    else:
        conflict += (
            " OR (opening_cut_public_id = NEW.opening_cut_public_id "
            "AND closing_cut_public_id = NEW.closing_cut_public_id)"
        )
    return (
        *row_guards,
        (
            f"CREATE TRIGGER {table_name}_reject_replacement BEFORE INSERT ON {table_name} "
            f"WHEN EXISTS (SELECT 1 FROM {table_name} WHERE {conflict}) BEGIN "
            f"SELECT RAISE(ABORT, '{table_name} is append-only: replacement forbidden'); END"
        ),
    )


def _postgresql_guards(table_name: str) -> tuple[str, ...]:
    """Protect rows and truncation in PostgreSQL, including replica-mode sessions."""
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    return (
        (
            f"CREATE TRIGGER {table_name}_reject_row_mutation BEFORE UPDATE OR DELETE "
            f"ON {table_name} FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table_name} ENABLE ALWAYS TRIGGER {table_name}_reject_row_mutation",
        (
            f"CREATE TRIGGER {table_name}_reject_truncate BEFORE TRUNCATE "
            f"ON {table_name} FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table_name} ENABLE ALWAYS TRIGGER {table_name}_reject_truncate",
    )


def install_margin_cash_evidence_triggers(connection: Connection, table_name: str) -> None:
    """Install the same append-only guards from both the migration and model metadata.

    Args:
        connection: Active DDL connection to SQLite or PostgreSQL.
        table_name: The new cut or certificate table.
    """
    if table_name not in MARGIN_CASH_EVIDENCE_TABLES:
        raise ValueError("Unknown margin cash evidence table")
    dialect = connection.dialect.name
    if dialect == "sqlite":
        guards = _sqlite_guards(table_name)
    elif dialect == "postgresql":
        install_margin_cash_reject_mutation_function(connection)
        guards = _postgresql_guards(table_name)
    else:
        raise NotImplementedError(f"Margin cash evidence guards unsupported for {dialect}")
    for statement in guards:
        connection.execute(text(statement))
