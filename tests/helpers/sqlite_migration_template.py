"""Shared worker-local SQLite Alembic template builder for fast isolated tests.

Running full Alembic upgrade chains from an empty SQLite file inside every test
or function-scoped fixture dominates suite wall time and trips the 15 s CI
timeout under parallel xdist load. This helper builds each requested revision
template at most once per xdist worker, flushes and verifies an empty WAL, and
gives every test its own private file copy under ``tmp_path`` so mutations,
downgrades, constraints, and write-fence probes remain strictly isolated.
"""

import shutil
from pathlib import Path
from typing import Final

import sqlalchemy as sa
from alembic import command
from alembic.config import Config

ALEMBIC_INI: Final[Path] = Path(__file__).resolve().parents[2] / "alembic.ini"


def make_alembic_config(db_url: str) -> Config:
    """Build an Alembic config pointed at the supplied database URL.

    Args:
        db_url: SQLAlchemy URL the migration commands should run against.

    Returns:
        A Config bound to the repository ``alembic.ini`` with the URL set.
    """
    cfg = Config(str(ALEMBIC_INI))
    cfg.set_main_option("sqlalchemy.url", db_url)
    return cfg


def checkpoint_and_verify_closed(db_path: Path) -> None:
    """Flush SQLite WAL frames and confirm no uncheckpointed sidecar remains.

    Args:
        db_path: Path to the SQLite template file to finalize before copying.

    Raises:
        RuntimeError: When SQLite reports uncheckpointed frames or a non-empty WAL.
    """
    engine = sa.create_engine(
        f"sqlite:///{db_path}",
        future=True,
        connect_args={"timeout": 0},
    )
    try:
        with engine.connect() as connection:
            busy, frames, checkpointed = connection.exec_driver_sql(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).one()
            if busy or frames != checkpointed:
                raise RuntimeError(f"SQLite template {db_path.name} has uncheckpointed WAL writes")
    finally:
        engine.dispose()
    wal_path = Path(f"{db_path}-wal")
    if wal_path.exists() and wal_path.stat().st_size:
        raise RuntimeError(f"SQLite template {db_path.name} retains a non-empty WAL")


def build_revision_template(
    template_dir: Path,
    revision: str,
    *,
    base_template: Path | None = None,
) -> Path:
    """Create one closed, WAL-checkpointed SQLite template at ``revision``.

    Args:
        template_dir: Worker-local directory storing cached template files.
        revision: Alembic target revision identifier (for example ``0028`` or ``head``).
        base_template: Optional closed template at an ancestor revision to seed from.

    Returns:
        Path to the finalized SQLite template file.
    """
    template_dir.mkdir(parents=True, exist_ok=True)
    db_path = template_dir / f"template-{revision}.db"
    if base_template is not None:
        shutil.copyfile(base_template, db_path)
    command.upgrade(make_alembic_config(f"sqlite:///{db_path}"), revision)
    checkpoint_and_verify_closed(db_path)
    return db_path


def clone_sqlite_template(template_path: Path, destination: Path) -> Path:
    """Copy a closed SQLite template into a test-owned destination path.

    Args:
        template_path: Closed worker-local SQLite template file.
        destination: Private per-test file path under ``tmp_path``.

    Returns:
        The ``destination`` path containing the isolated copy.
    """
    shutil.copyfile(template_path, destination)
    return destination


class SqliteRevisionTemplateCache:
    """Worker-local cache of closed SQLite templates keyed by Alembic revision.

    Each xdist worker gets its own ``root`` directory from ``tmp_path_factory``
    and builds each revision at most once, optionally seeding from an already
    cached ancestor revision before calling ``alembic.command.upgrade``.
    """

    def __init__(self, root: Path) -> None:
        """Initialize the cache anchored in one worker-local directory.

        Args:
            root: Worker-local directory created by ``tmp_path_factory``.
        """
        self._root = root
        self._templates: dict[str, Path] = {}

    def get(self, revision: str, *, base_revision: str | None = None) -> Path:
        """Return the closed template path for ``revision``, building it once.

        Args:
            revision: Target Alembic revision (for example ``0028``, ``0039``, or ``head``).
            base_revision: Optional ancestor revision to seed from before upgrading.

        Returns:
            Path to the closed worker-local SQLite template.
        """
        cached = self._templates.get(revision)
        if cached is not None:
            return cached
        base_template = self.get(base_revision) if base_revision is not None else None
        template = build_revision_template(
            self._root,
            revision,
            base_template=base_template,
        )
        self._templates[revision] = template
        return template

    def clone(
        self,
        revision: str,
        destination: Path,
        *,
        base_revision: str | None = None,
    ) -> Path:
        """Clone the cached ``revision`` template into a private per-test file.

        Args:
            revision: Target Alembic revision for the cloned database.
            destination: Private per-test destination file path under ``tmp_path``.
            base_revision: Optional ancestor revision to seed from if uncached.

        Returns:
            The ``destination`` path containing the isolated copy.
        """
        return clone_sqlite_template(
            self.get(revision, base_revision=base_revision),
            destination,
        )
