"""Tests for the shared worker-local SQLite migration template cache."""

from pathlib import Path
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from alembic import command

from tests.helpers.sqlite_migration_template import SqliteRevisionTemplateCache
from tests.helpers.sqlite_migration_template import checkpoint_and_verify_closed


def test_cache_builds_each_revision_once_and_isolates_clones(tmp_path: Path) -> None:
    """Templates are built once per revision and cloned into isolated DB files.

    Given: An empty worker-local ``SqliteRevisionTemplateCache``.
    When: Revision ``0001`` is cloned twice, revision ``0002`` is cloned using
        ``base_revision="0001"``, and the first clone is mutated.
    Then: Alembic upgrades run once per distinct revision, each clone carries
        its requested revision, and mutations in one clone never leak to
        siblings or later clones.
    """
    cache = SqliteRevisionTemplateCache(tmp_path / "templates")
    with patch.object(command, "upgrade", wraps=command.upgrade) as upgrade_spy:
        clone_a = cache.clone("0001", tmp_path / "clone-a.db")
        clone_b = cache.clone("0001", tmp_path / "clone-b.db")
        clone_next = cache.clone("0002", tmp_path / "clone-0002.db", base_revision="0001")
        clone_next_again = cache.clone(
            "0002",
            tmp_path / "clone-0002-b.db",
            base_revision="0001",
        )

    assert [call.args[1] for call in upgrade_spy.call_args_list] == ["0001", "0002"]

    engine_a = sa.create_engine(f"sqlite:///{clone_a}")
    engine_b = sa.create_engine(f"sqlite:///{clone_b}")
    engine_next = sa.create_engine(f"sqlite:///{clone_next}")
    engine_next_again = sa.create_engine(f"sqlite:///{clone_next_again}")
    try:
        with engine_a.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE isolation_probe (id INTEGER PRIMARY KEY)")
            conn.exec_driver_sql("INSERT INTO isolation_probe (id) VALUES (1)")
            version_a = conn.exec_driver_sql("SELECT version_num FROM alembic_version").scalar()

        with engine_b.connect() as conn:
            version_b = conn.exec_driver_sql("SELECT version_num FROM alembic_version").scalar()
            probe_b = conn.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='isolation_probe'"
            ).scalar()

        with engine_next.connect() as conn:
            version_next = conn.exec_driver_sql("SELECT version_num FROM alembic_version").scalar()

        with engine_next_again.connect() as conn:
            version_next_again = conn.exec_driver_sql(
                "SELECT version_num FROM alembic_version"
            ).scalar()
    finally:
        engine_a.dispose()
        engine_b.dispose()
        engine_next.dispose()
        engine_next_again.dispose()

    clone_c = cache.clone("0001", tmp_path / "clone-c.db")
    engine_c = sa.create_engine(f"sqlite:///{clone_c}")
    try:
        with engine_c.connect() as conn:
            probe_c = conn.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='isolation_probe'"
            ).scalar()
    finally:
        engine_c.dispose()

    assert version_a == "0001"
    assert version_b == "0001"
    assert version_next == "0002"
    assert version_next_again == "0002"
    assert probe_b is None
    assert probe_c is None


def test_checkpoint_and_verify_closed_checkpoints_wal_and_refuses_dirty_state(
    tmp_path: Path,
) -> None:
    """WAL verification flushes clean WAL databases and fails closed on busy WALs.

    Given: A SQLite database written in WAL mode and a second DELETE-mode
        database carrying a non-empty stray ``-wal`` sidecar.
    When: ``checkpoint_and_verify_closed`` runs with an active reader blocking
        truncation, after releasing the reader, and against the stray sidecar.
    Then: Blocked checkpoints and non-empty sidecars raise ``RuntimeError``,
        while a quiescent WAL database checkpoints cleanly and copies intact.
    """
    wal_db = tmp_path / "wal-mode.db"
    writer = sa.create_engine(f"sqlite:///{wal_db}")
    reader = sa.create_engine(f"sqlite:///{wal_db}")
    try:
        with writer.begin() as conn:
            conn.exec_driver_sql("PRAGMA journal_mode=WAL")
            conn.exec_driver_sql("CREATE TABLE items (value TEXT NOT NULL)")
            conn.exec_driver_sql("INSERT INTO items (value) VALUES ('initial')")

        with reader.connect() as reader_conn:
            reader_conn.exec_driver_sql("BEGIN")
            reader_conn.exec_driver_sql("SELECT COUNT(*) FROM items").scalar()
            with writer.begin() as writer_conn:
                writer_conn.exec_driver_sql("INSERT INTO items (value) VALUES ('wal-only')")

            with pytest.raises(RuntimeError, match="uncheckpointed WAL writes"):
                checkpoint_and_verify_closed(wal_db)
            reader_conn.rollback()
    finally:
        reader.dispose()
        writer.dispose()

    checkpoint_and_verify_closed(wal_db)
    wal_sidecar = Path(f"{wal_db}-wal")
    assert not wal_sidecar.exists() or wal_sidecar.stat().st_size == 0

    stray_db = tmp_path / "stray-wal.db"
    stray_db.write_bytes(b"")
    Path(f"{stray_db}-wal").write_bytes(b"unflushed")
    noop_engine = MagicMock()
    noop_conn = noop_engine.connect.return_value.__enter__.return_value
    noop_conn.exec_driver_sql.return_value.one.return_value = (0, 0, 0)

    with (
        patch(
            "tests.helpers.sqlite_migration_template.sa.create_engine",
            return_value=noop_engine,
        ),
        pytest.raises(RuntimeError, match="non-empty WAL"),
    ):
        checkpoint_and_verify_closed(stray_db)
