"""Physical append-only guards for Kraken Spot trade group evidence."""

from sqlalchemy import text
from sqlalchemy.engine import Connection

from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.margin_cash_evidence_triggers import install_margin_cash_reject_mutation_function

KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE = "kraken_spot_trade_group_evidence"
_REPLACEMENT_KEY = (
    "wallet_public_id",
    "account_scope",
    "credential_public_id",
    "credential_timestamp",
    "aggregate_refid",
)


def _sqlite_guards() -> tuple[str, ...]:
    """Block row mutation and SQLite replacement independently of recursive triggers."""
    table = KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE
    identity = " AND ".join(f"{key} = NEW.{key}" for key in _REPLACEMENT_KEY)
    return (
        *(
            f"CREATE TRIGGER {table}_reject_{operation.lower()} "
            f"BEFORE {operation} ON {table} BEGIN "
            "SELECT RAISE(ABORT, 'Kraken Spot trade group evidence is append-only'); END"
            for operation in ("UPDATE", "DELETE")
        ),
        (
            f"CREATE TRIGGER {table}_reject_replacement BEFORE INSERT ON {table} "
            f"WHEN EXISTS (SELECT 1 FROM {table} WHERE {identity}) BEGIN "
            "SELECT RAISE(ABORT, 'Kraken Spot trade group evidence is append-only'); END"
        ),
    )


def _postgresql_guards() -> tuple[str, ...]:
    """Block row mutation and truncation in regular and replica-mode sessions."""
    table = KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    return (
        (
            f"CREATE TRIGGER {table}_reject_mutation BEFORE UPDATE OR DELETE ON {table} "
            f"FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {table}_reject_mutation",
        (
            f"CREATE TRIGGER {table}_reject_truncate BEFORE TRUNCATE ON {table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {table} ENABLE ALWAYS TRIGGER {table}_reject_truncate",
    )


def install_kraken_spot_trade_group_triggers(connection: Connection) -> None:
    """Apply identical physical guards from model metadata and the migration.

    Args:
        connection: Active DDL connection in the proof table's schema.

    Raises:
        NotImplementedError: When the current dialect has no proof mutation guards.
    """
    dialect = connection.dialect.name
    if dialect == "sqlite":
        guards = _sqlite_guards()
    elif dialect == "postgresql":
        install_margin_cash_reject_mutation_function(connection)
        guards = _postgresql_guards()
    else:
        raise NotImplementedError("Kraken Spot trade group evidence requires SQLite or PostgreSQL")
    for statement in guards:
        connection.execute(text(statement))
