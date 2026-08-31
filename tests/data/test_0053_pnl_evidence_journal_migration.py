"""Tests for the evidence-journal infrastructure migration 0053.

Runs the real Alembic chain in-process against throwaway SQLite files (the
0030 precedent). Migrations are excluded from the coverage gate, so this
module pins the migration's contract behaviourally instead: the upgrade
creates the three tables with the two journal indexes, seeds the singleton
epoch row, and installs the COMPLETE trigger registry — every operation of
every :data:`EVIDENCE_JOURNAL_SPECS` entry plus the four reject walls —
whose write path is then proven with live mutations; the guards physically
refuse an epoch delete, an epoch rewind, and any journal rewrite; the
downgrade leaves no journal-plane object behind and frees the evidence
writers again; a re-upgrade restores the whole state. Offline ``--sql``
rendering is refused before a single DDL statement is rendered because the
installer needs a live, dialect-aware bind. The PostgreSQL branch is
exercised by ``db-init`` against the live scratch database.

The expected trigger set is DERIVED from the registry rather than listed:
a nineteenth evidence table must widen the installed set automatically, so
this test cannot rot into a stale name list. The four guard names are
pinned literally on purpose — they are a fixed, deliberate set that no
registry entry implies, so a rename or a silent removal must fail here.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from snapper.data.pnl_evidence_journal_triggers import EVIDENCE_JOURNAL_SPECS
from snapper.data.pnl_evidence_journal_triggers import MINT_PIN_SETTING_KEY

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_ACTIVE = "9999-12-31 00:00:00"
_ACCRUED_AT = "2026-07-20 12:01:00"
_GUARD_TRIGGERS = frozenset(
    {
        "pnl_evidence_journal_guard_update",
        "pnl_evidence_journal_guard_delete",
        "pnl_evidence_epoch_guard_delete",
        "pnl_evidence_epoch_guard_rewind",
    }
)
_JOURNAL_INDEXES = frozenset(
    {"ix_pnl_evidence_journal_epoch", "ix_pnl_evidence_journal_scope_time"}
)
_MASTER_QUERY = "SELECT type, name FROM sqlite_master"
_EPOCH_QUERY = "SELECT epoch FROM pnl_evidence_epoch WHERE id = 1"
_JOURNAL_ROW_QUERY = (
    "SELECT epoch, source, wallet_scope, dependency_key, data_time "
    "FROM pnl_evidence_journal ORDER BY id"
)
_INSERT_ACCRUAL_SQL = (
    "INSERT INTO accrual_ledger (instrument_public_id, wallet_public_id, mode, accrual_type, "
    "accrued_at, amount, amount_asset, rate, notional, position_quantity_at_accrual, exchange, "
    "public_id, session_id, sequence_id, timestamp, known_to) VALUES ('i1', 'w1', 'live', "
    f"'funding', '{_ACCRUED_AT}', 1.0, 'USD', 0.1, 10.0, 1.0, 'kraken', :public_id, 's', 1, "
    f"'{_ACCRUED_AT}', '{_ACTIVE}')"
)
_INSERT_SETTING_SQL = (
    "INSERT INTO settings (public_id, key, value, category, is_encrypted, session_id, "
    "sequence_id, timestamp, known_to) VALUES (:public_id, :key, 'v', 'system', 0, 's', 1, "
    f"'2026-07-20 12:02:00', '{_ACTIVE}')"
)
_INSERT_SYMBOL_SQL = (
    "INSERT INTO symbols (public_id, native_symbol, base, quote, asset_type, created_at, "
    "session_id, sequence_id, timestamp, known_to) VALUES (:public_id, 'XBTUSD', 'BTC', 'USD', "
    f"'crypto', '2026-07-20 12:00:00', 's', 1, '2026-07-20 12:00:00', '{_ACTIVE}')"
)


def _config(db_url: str) -> Config:
    """Build Alembic configuration for one throwaway database."""
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", db_url)
    return config


@pytest.fixture
def upgraded(tmp_path: Path) -> Iterator[tuple[Config, sa.Engine]]:
    """Yield the config and engine of a throwaway database migrated to 0053."""
    db_url = f"sqlite:///{tmp_path / 'evidence.db'}"
    config = _config(db_url)
    command.upgrade(config, "0053")
    engine = sa.create_engine(db_url)
    try:
        yield config, engine
    finally:
        engine.dispose()


def _scalar(engine: sa.Engine, query: str) -> object:
    """Return one scalar from a raw query."""
    with engine.connect() as connection:
        return connection.execute(sa.text(query)).scalar_one()


def _execute(engine: sa.Engine, statement: str, **parameters: str) -> None:
    """Run one raw statement in its own transaction."""
    with engine.begin() as connection:
        connection.execute(sa.text(statement), parameters)


def _master_objects(engine: sa.Engine) -> set[tuple[str, str]]:
    """Return every ``(type, name)`` pair recorded in ``sqlite_master``."""
    with engine.connect() as connection:
        return {(str(row[0]), str(row[1])) for row in connection.execute(sa.text(_MASTER_QUERY))}


def _installed_triggers(engine: sa.Engine) -> set[str]:
    """Return every installed trigger name owned by the evidence-journal plane."""
    return {
        name
        for kind, name in _master_objects(engine)
        if kind == "trigger" and ("_pnl_journal_" in name or name.startswith("pnl_evidence_"))
    }


def _expected_triggers() -> set[str]:
    """Derive the trigger names the registry plus the reject walls imply."""
    names = set(_GUARD_TRIGGERS)
    for spec in EVIDENCE_JOURNAL_SPECS:
        operations = ("insert",) if spec.insert_only else ("insert", "update", "delete")
        names.update(f"{spec.table}_pnl_journal_{operation}" for operation in operations)
    return names


def _journal_plane_residue(engine: sa.Engine) -> set[tuple[str, str]]:
    """Return every ``sqlite_master`` object still belonging to the journal plane."""
    return {
        (kind, name)
        for kind, name in _master_objects(engine)
        if "pnl_evidence" in name or "pnl_scope" in name or "_pnl_journal_" in name
    }


def _journal_rows(engine: sa.Engine) -> list[tuple[object, ...]]:
    """Return every journal row in insertion order."""
    with engine.connect() as connection:
        return [tuple(row) for row in connection.execute(sa.text(_JOURNAL_ROW_QUERY))]


def _refusal(engine: sa.Engine, statement: str) -> str:
    """Return the message raised when a raw statement is physically refused."""
    with pytest.raises(sa.exc.DBAPIError) as refused, engine.begin() as connection:
        connection.execute(sa.text(statement))
    return str(refused.value)


def test_upgrade_installs_the_whole_registry_and_seeds_the_epoch(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """The upgraded schema carries the three tables and every registry trigger.

    Given: A throwaway SQLite database migrated through the real chain to 0053.
    When: ``sqlite_master`` and the seeded singleton are read back.
    Then: The epoch row exists at zero, the seal cursor table is empty, both
        journal indexes exist, and the installed trigger set equals exactly
        the set derived from ``EVIDENCE_JOURNAL_SPECS`` plus the four reject
        walls — no registry entry unarmed, no stray trigger.
    """
    _, engine = upgraded
    assert _scalar(engine, _EPOCH_QUERY) == 0
    assert _scalar(engine, "SELECT count(*) FROM pnl_scope_seals") == 0
    assert _scalar(engine, "SELECT count(*) FROM pnl_evidence_journal") == 0
    indexes = {name for kind, name in _master_objects(engine) if kind == "index"}
    assert indexes >= _JOURNAL_INDEXES
    assert _installed_triggers(engine) == _expected_triggers()


def test_upgrade_journals_a_live_wallet_scoped_mutation(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """A real evidence write is journaled by the migration-installed triggers.

    Given: A database migrated to 0053 with an empty journal at epoch zero.
    When: One ``accrual_ledger`` row is inserted through a raw statement.
    Then: The epoch is bumped to one and a single journal row projects the
        wallet scope, the dependency key, and the economic data-time of the
        inserted row — the migration ships working triggers, not only DDL.
    """
    _, engine = upgraded
    _execute(engine, _INSERT_ACCRUAL_SQL, public_id="a1")
    assert _scalar(engine, _EPOCH_QUERY) == 1
    assert _journal_rows(engine) == [(1, "accrual_ledger", "w1", "i1", _ACCRUED_AT)]


def test_upgrade_journals_only_the_mint_pin_settings_key(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """The conditional settings trigger survives the migration's DDL round-trip.

    Given: A database migrated to 0053 with an empty journal at epoch zero.
    When: One unrelated settings key is written, then the mint-pin key.
    Then: The unrelated write journals nothing and leaves the epoch at zero
        (it takes no epoch lock at all), while the mint-pin write journals a
        globally scoped row keyed by the pinned setting — the trigger-level
        ``WHEN`` filter is installed, not merely intended.
    """
    _, engine = upgraded
    _execute(engine, _INSERT_SETTING_SQL, public_id="s1", key="unrelated_setting_key")
    assert _journal_rows(engine) == []
    assert _scalar(engine, _EPOCH_QUERY) == 0
    _execute(engine, _INSERT_SETTING_SQL, public_id="s2", key=MINT_PIN_SETTING_KEY)
    assert _scalar(engine, _EPOCH_QUERY) == 1
    assert _journal_rows(engine) == [(1, "settings", None, MINT_PIN_SETTING_KEY, None)]


def test_upgrade_guards_refuse_epoch_and_journal_rewrites(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """The migration arms the reject walls that protect sealed evidence history.

    Given: A database migrated to 0053 holding one journaled mutation.
    When: The epoch row is deleted, rewound, and the journal row updated and
        deleted through raw statements, and the epoch is bumped forward.
    Then: All four rewrites abort with their own message, while the forward
        bump — the write every journal trigger itself performs — is allowed,
        so the rewind wall is conditional rather than a blanket update ban.
    """
    _, engine = upgraded
    _execute(engine, _INSERT_ACCRUAL_SQL, public_id="a1")
    assert "pnl_evidence_epoch singleton must not be deleted" in _refusal(
        engine, "DELETE FROM pnl_evidence_epoch WHERE id = 1"
    )
    assert "pnl_evidence_epoch must not rewind" in _refusal(
        engine, "UPDATE pnl_evidence_epoch SET epoch = epoch - 1 WHERE id = 1"
    )
    assert "pnl_evidence_journal is append-only" in _refusal(
        engine, "UPDATE pnl_evidence_journal SET source = 'forged'"
    )
    assert "pnl_evidence_journal is append-only" in _refusal(
        engine, "DELETE FROM pnl_evidence_journal"
    )
    _execute(engine, "UPDATE pnl_evidence_epoch SET epoch = epoch + 1 WHERE id = 1")
    assert _scalar(engine, _EPOCH_QUERY) == 2


def test_downgrade_leaves_no_journal_object_and_frees_the_writers(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """The downgrade removes the whole plane, including every per-table trigger.

    Given: A database migrated to 0053 whose triggers journaled one write.
    When: The chain is downgraded to 0052.
    Then: No ``sqlite_master`` object of the journal plane survives — tables,
        indexes, journal triggers, and reject walls alike — and a second write
        to a formerly journaled table succeeds, which a leaked trigger could
        not permit because its fail-closed epoch probe would abort it.

    The load-bearing half is the per-table triggers: SQLite drops a table's
    own triggers with the table, so the four reject walls would disappear
    even if the drop helper forgot them, while a leaked ``symbols`` trigger
    would outlive the plane and brick every later write to that table.
    """
    config, engine = upgraded
    _execute(engine, _INSERT_SYMBOL_SQL, public_id="sym-1")
    assert _scalar(engine, "SELECT count(*) FROM pnl_evidence_journal") == 1
    command.downgrade(config, "0052")
    assert _journal_plane_residue(engine) == set()
    _execute(engine, _INSERT_SYMBOL_SQL, public_id="sym-2")
    assert _scalar(engine, "SELECT count(*) FROM symbols WHERE public_id LIKE 'sym-%'") == 2


def test_reupgrade_after_downgrade_restores_the_whole_state(
    upgraded: tuple[Config, sa.Engine],
) -> None:
    """A downgrade/re-upgrade round-trip is idempotent, not merely survivable.

    Given: A database migrated to 0053 and then downgraded to 0052.
    When: 0053 is applied a second time and one evidence row is written.
    Then: The full trigger set is armed again, the epoch is reseeded to zero
        with an empty journal, and the fresh write journals exactly as it did
        on the first upgrade.
    """
    config, engine = upgraded
    command.downgrade(config, "0052")
    command.upgrade(config, "0053")
    assert _installed_triggers(engine) == _expected_triggers()
    assert _scalar(engine, _EPOCH_QUERY) == 0
    assert _journal_rows(engine) == []
    _execute(engine, _INSERT_ACCRUAL_SQL, public_id="a1")
    assert _journal_rows(engine) == [(1, "accrual_ledger", "w1", "i1", _ACCRUED_AT)]


def test_offline_sql_rendering_is_refused_before_any_ddl(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--sql`` mode refuses before rendering a single statement.

    Given: An Alembic configuration for a database that was never created.
    When: The 0052 -> 0053 upgrade is rendered offline, where the install
        helper has neither a live bind nor a true dialect.
    Then: A ``RuntimeError`` names the online requirement and the rendered
        output contains no journal-plane DDL, so a half-rendered script can
        never be handed to a DBA.
    """
    config = _config(f"sqlite:///{tmp_path / 'offline.db'}")
    with pytest.raises(RuntimeError, match="requires an online connection"):
        command.upgrade(config, "0052:0053", sql=True)
    rendered = capsys.readouterr().out
    assert "pnl_evidence" not in rendered
    assert "pnl_scope_seals" not in rendered
