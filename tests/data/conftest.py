"""Shared fixtures for data-layer tests.

Provides a worker-local, session-scoped SQLite template cache already upgraded
to pinned Alembic revisions and head so migration tests copy a closed,
WAL-checkpointed file instead of re-running the full 0001->head chain for
every test. Real blank-database migrations still execute once per xdist worker
(preserving the chain guarantee), while each test receives a private copy under
its own ``tmp_path`` — downgrade, write-fence, and constraint probes therefore
cannot leak across tests or workers.
"""

from pathlib import Path

import pytest

from tests.helpers.sqlite_migration_template import ALEMBIC_INI
from tests.helpers.sqlite_migration_template import SqliteRevisionTemplateCache
from tests.helpers.sqlite_migration_template import clone_sqlite_template
from tests.helpers.sqlite_migration_template import make_alembic_config

__all__ = [
    "ALEMBIC_INI",
    "SqliteRevisionTemplateCache",
    "alembic_template_db",
    "make_alembic_config",
    "migrated_db_path",
    "sqlite_revision_templates",
]


@pytest.fixture(scope="session")
def sqlite_revision_templates(
    tmp_path_factory: pytest.TempPathFactory,
) -> SqliteRevisionTemplateCache:
    """Return a worker-local cache of revision-pinned SQLite Alembic templates.

    Args:
        tmp_path_factory: Pytest factory producing a worker-unique directory.

    Returns:
        Cache that builds each requested revision at most once per xdist worker.
    """
    return SqliteRevisionTemplateCache(tmp_path_factory.mktemp("alembic-template"))


@pytest.fixture(scope="session")
def alembic_template_db(sqlite_revision_templates: SqliteRevisionTemplateCache) -> Path:
    """Return a worker-local SQLite file migrated once to the Alembic head.

    Built from a blank database with the real ``upgrade head`` chain and
    WAL-checkpointed before any test copies it, so copies of this file prove
    the migrated schema exactly as a per-test upgrade would.
    """
    return sqlite_revision_templates.get("head")


@pytest.fixture
def migrated_db_path(alembic_template_db: Path, tmp_path: Path) -> Path:
    """Copy the migrated template into the test's private tmp directory.

    Returns:
        Path to a fresh head-migrated SQLite file owned by this test only.
    """
    return clone_sqlite_template(alembic_template_db, tmp_path / "migrated.db")
