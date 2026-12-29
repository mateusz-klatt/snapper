"""Verify that migration 0097 adds empty id progress and removes it again."""

from importlib import import_module
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

from snapper.data.models import TradeIntegrityMonitorCursor

_MIGRATION = import_module("snapper.data.migrations.versions.0097_trade_integrity_id_cursor")
_TABLE = "trade_integrity_monitor_cursors"
_COLUMNS = ["scanned_id", "ceiling_id", "ceiling_xid", "recheck_id", "recheck_xid"]
_OLD_INSERT = (
    f"INSERT INTO {_TABLE} (monitor, covered_through, scan_cursor_timestamp, scan_cursor_id, "
    "scan_end, updated_at) VALUES (:monitor, '2026-12-29', '2026-12-29', 5, "
    "'2026-12-29', '2026-12-29')"
)


def test_id_progress_is_additive_and_removable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep rows and writes of the previous version valid in both directions.

    Given: The table without id progress and one saved cursor.
    When: The migration is applied, the previous version writes, and it is reverted.
    Then: The new columns are empty for both rows, match the model, and disappear again.
    """
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'cursor.db'}")
    with engine.begin() as connection:
        TradeIntegrityMonitorCursor.metadata.tables[_TABLE].create(connection)
        monkeypatch.setattr(_MIGRATION, "op", Operations(MigrationContext.configure(connection)))
        _MIGRATION.downgrade()
        connection.execute(sa.text(_OLD_INSERT), {"monitor": "m1"})

        _MIGRATION.upgrade()
        connection.execute(sa.text(_OLD_INSERT), {"monitor": "m2"})
        rows = connection.execute(sa.text(f"SELECT {', '.join(_COLUMNS)} FROM {_TABLE}")).all()
        assert [tuple(row) for row in rows] == [(None,) * 5] * 2
        columns = [column["name"] for column in sa.inspect(connection).get_columns(_TABLE)]
        assert columns == [column.name for column in TradeIntegrityMonitorCursor.__table__.columns]

        _MIGRATION.downgrade()
        columns = [column["name"] for column in sa.inspect(connection).get_columns(_TABLE)]
        assert not set(columns) & set(_COLUMNS)
        assert connection.scalar(sa.text(f"SELECT count(*) FROM {_TABLE}")) == 2
    engine.dispose()
