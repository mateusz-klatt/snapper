"""Metadata parity between journaled source columns and the journal's own.

The evidence-journal triggers run AFTER the write INSIDE the writer's
transaction, so a value too wide for a journal column does not merely lose a
diagnostic — on PostgreSQL it raises ``StringDataRightTruncation`` and aborts
THE WRITER. That is fail-closed in the wrong place: it would disable the
venue-event channel instead of protecting P&L (candidate-8 HIGH, found when
``venue_events.shard_key`` at 256 characters met a 128-character
``dependency_key``).

These checks are pure metadata comparisons, so they behave identically on
both dialects. That matters here more than usual: SQLite does not enforce
``VARCHAR`` width at all, so a real-database SQLite test can never catch this
class of defect, and the PostgreSQL suite this repository does not run is
exactly where it would have surfaced in production.
"""

from sqlalchemy import String

from snapper.data.models import Base
from snapper.data.models import PnlEvidenceJournal
from snapper.data.pnl_evidence_journal_triggers import EVIDENCE_JOURNAL_SPECS
from snapper.data.pnl_evidence_journal_triggers import JournalSpec


def _declared_length(table_name: str, column_name: str) -> int | None:
    """Return a source column's declared string length, or ``None``.

    Args:
        table_name: Physical table the journal spec attaches to.
        column_name: Column the spec projects into the journal.

    Returns:
        The declared ``VARCHAR`` length, or ``None`` for a column whose type
        carries no length (a timestamp, an integer, an unbounded text).
    """
    column = Base.metadata.tables[table_name].columns[column_name]
    column_type = column.type
    if not isinstance(column_type, String):
        return None
    return column_type.length


def _journal_length(column_name: str) -> int:
    """Return the journal's own declared length for one target column."""
    length = PnlEvidenceJournal.__table__.columns[column_name].type.length
    assert length is not None
    return int(length)


def test_every_journaled_source_table_exists_in_the_metadata() -> None:
    """Every registry entry names a real table.

    Given: the evidence-journal registry,
    When: each spec's table is looked up in the ORM metadata,
    Then: it resolves — a spec naming a table that no longer exists would
        otherwise fail at DDL install time, in a migration, in production.
    """
    for spec in EVIDENCE_JOURNAL_SPECS:
        assert spec.table in Base.metadata.tables, spec.table


def test_dependency_key_column_fits_the_journal_column() -> None:
    """No projected dependency key can overflow the journal's column.

    Given: every registry spec and its ``dependency_key`` source column,
    When: the declared widths are compared,
    Then: the source is never wider than the journal target — because the
        AFTER trigger runs inside the writer's transaction, so an overflow
        aborts the WRITE ITSELF rather than just dropping a diagnostic.
    """
    target = _journal_length("dependency_key")
    for spec in EVIDENCE_JOURNAL_SPECS:
        source = _declared_length(spec.table, spec.dependency_key)
        if source is None:
            continue
        assert source <= target, f"{spec.table}.{spec.dependency_key} ({source}) > {target}"


def test_wallet_scope_column_fits_the_journal_column() -> None:
    """No projected wallet scope can overflow the journal's column.

    Given: every registry spec that projects a wallet scope,
    When: the declared widths are compared,
    Then: the source is never wider than the journal target, for the same
        writer-aborting reason as the dependency key.
    """
    target = _journal_length("wallet_scope")
    for spec in EVIDENCE_JOURNAL_SPECS:
        if spec.wallet_scope is None:
            continue
        source = _declared_length(spec.table, spec.wallet_scope)
        if source is None:
            continue
        assert source <= target, f"{spec.table}.{spec.wallet_scope} ({source}) > {target}"


def test_every_projected_column_exists_on_its_source_table() -> None:
    """Every projected column name resolves on its own table.

    Given: the registry's scope, dependency-key and data-time projections,
    When: each is looked up on its source table,
    Then: it exists. The reviewer's counterexample for the previous
        candidate was a suite that stayed green after a projection was
        pointed at a column that does not exist; this check kills that
        mutant without touching a database.
    """
    for spec in EVIDENCE_JOURNAL_SPECS:
        columns = Base.metadata.tables[spec.table].columns
        assert spec.dependency_key in columns, f"{spec.table}.{spec.dependency_key}"
        for optional in (spec.wallet_scope, spec.data_time):
            if optional is not None:
                assert optional in columns, f"{spec.table}.{optional}"


def test_the_output_table_is_never_journaled() -> None:
    """The snapshotter's own output stays out of the registry.

    Given: the registry,
    When: it is searched for ``portfolio_pnl_points``,
    Then: it is absent — journaling the writer's own output would flip
        every scope's seal on its own sample writes by construction.
    """
    assert all(spec.table != "portfolio_pnl_points" for spec in EVIDENCE_JOURNAL_SPECS)


def test_specs_are_unique_per_table() -> None:
    """No table is registered twice.

    Given: the registry,
    When: table names are counted,
    Then: each appears once — a duplicate would install two trigger
        families on one table and double every journal row, inflating the
        epoch and the seal's scan for no evidence gained.
    """
    tables = [spec.table for spec in EVIDENCE_JOURNAL_SPECS]
    assert len(tables) == len(set(tables))


def test_insert_only_specs_are_the_immutable_ledgers() -> None:
    """Only the append-only ledgers skip UPDATE and DELETE journaling.

    Given: the registry,
    When: the insert-only specs are collected,
    Then: they are exactly the three immutable ledgers — anything else
        skipping UPDATE journaling would hide a mutation that changes a
        sealed minute's value.
    """
    insert_only = {spec.table for spec in EVIDENCE_JOURNAL_SPECS if spec.insert_only}
    assert insert_only == {
        "executions",
        "execution_annulments",
        "execution_annulment_visibility",
    }


def test_conditional_spec_filters_on_a_real_key_column() -> None:
    """A key-filtered spec filters on a column that exists and is a key.

    Given: every spec carrying a ``key_filter``,
    When: its filter column is inspected,
    Then: the spec projects the ``key`` column, so the trigger-level
        ``WHEN`` and the journal's dependency key agree on what identifies
        the filtered row.
    """
    filtered: list[JournalSpec] = [
        spec for spec in EVIDENCE_JOURNAL_SPECS if spec.key_filter is not None
    ]
    assert filtered
    for spec in filtered:
        assert spec.dependency_key == "key"
        assert "key" in Base.metadata.tables[spec.table].columns
