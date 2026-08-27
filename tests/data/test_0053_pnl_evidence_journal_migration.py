"""Tests for the evidence-journal infrastructure migration 0053.

Runs the real Alembic chain in-process against throwaway SQLite files (the
0030 precedent): the upgrade creates the three tables, seeds the singleton
epoch row, and installs the journal triggers whose write path is then
proven with a live mutation; the downgrade removes all of it and a
re-upgrade restores it; offline ``--sql`` rendering is refused before any
DDL because the installer needs a live, dialect-aware bind. The PostgreSQL
branch is exercised by ``db-init`` against the live scratch database.
"""

from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError

_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"
_TRIGGER_COUNT_QUERY = (
    "SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name LIKE '%_pnl_journal_%'"
)
_INSERT_ACCRUAL_SQL = (
    "INSERT INTO accrual_ledger (instrument_public_id, wallet_public_id, mode, accrual_type, "
    "accrued_at, amount, amount_asset, rate, notional, position_quantity_at_accrual, exchange, "
    "public_id, session_id, sequence_id, timestamp, known_to) VALUES ('i1', 'w1', 'live', "
    "'funding', '2026-07-20 12:01:00', 1.0, 'USD', 0.1, 10.0, 1.0, 'kraken', 'a1', 's', 1, "
    "'2026-07-20 12:01:00', '9999-12-31 00:00:00')"
)


def _config(db_url: str) -> Config:
    """Build Alembic configuration for one throwaway database."""
    config = Config(str(_ALEMBIC_INI))
    config.set_main_option("sqlalchemy.url", db_url)
    return config


def _scalar(engine: sa.Engine, query: str) -> object:
    """Return one scalar from a raw query."""
    with engine.connect() as connection:
        return connection.execute(sa.text(query)).scalar_one()


def test_upgrade_creates_seeds_and_journals(tmp_path: Path) -> None:
    """The upgraded schema seeds the epoch and journals a live mutation."""
    db_url = f"sqlite:///{tmp_path / 'up.db'}"
    command.upgrade(_config(db_url), "0053")
    engine = sa.create_engine(db_url)
    try:
        assert _scalar(engine, "SELECT epoch FROM pnl_evidence_epoch WHERE id = 1") == 0
        assert _scalar(engine, _TRIGGER_COUNT_QUERY) == 36
        assert _scalar(engine, "SELECT count(*) FROM pnl_scope_seals") == 0
        with engine.begin() as connection:
            connection.execute(sa.text(_INSERT_ACCRUAL_SQL))
        assert _scalar(engine, "SELECT count(*) FROM pnl_evidence_journal") == 1
        assert _scalar(engine, "SELECT epoch FROM pnl_evidence_epoch WHERE id = 1") == 1
        assert _scalar(engine, "SELECT wallet_scope FROM pnl_evidence_journal") == "w1"
    finally:
        engine.dispose()


def test_downgrade_removes_everything_and_reupgrade_restores(tmp_path: Path) -> None:
    """The downgrade drops triggers and tables; a re-upgrade restores them."""
    db_url = f"sqlite:///{tmp_path / 'down.db'}"
    config = _config(db_url)
    command.upgrade(config, "0053")
    command.downgrade(config, "0052")
    engine = sa.create_engine(db_url)
    try:
        assert _scalar(engine, _TRIGGER_COUNT_QUERY) == 0
        tables = {
            str(row[0])
            for row in engine.connect()
            .execute(sa.text("SELECT name FROM sqlite_master WHERE type='table'"))
            .fetchall()
        }
        assert "pnl_evidence_journal" not in tables
        assert "pnl_evidence_epoch" not in tables
        assert "pnl_scope_seals" not in tables
    finally:
        engine.dispose()
    command.upgrade(config, "0053")
    engine = sa.create_engine(db_url)
    try:
        assert _scalar(engine, _TRIGGER_COUNT_QUERY) == 36
        assert _scalar(engine, "SELECT epoch FROM pnl_evidence_epoch WHERE id = 1") == 0
    finally:
        engine.dispose()


def test_offline_sql_rendering_is_refused(tmp_path: Path) -> None:
    """``--sql`` mode refuses before rendering any DDL."""
    db_url = f"sqlite:///{tmp_path / 'offline.db'}"
    config = _config(db_url)
    command.upgrade(config, "0052")
    with pytest.raises((RuntimeError, CommandError), match="online connection"):
        command.upgrade(config, "0052:0053", sql=True)
