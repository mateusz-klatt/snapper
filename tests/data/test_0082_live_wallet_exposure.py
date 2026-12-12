"""Verify migration 0082 protects wallet reservations and the operator-set cap."""

from datetime import UTC
from datetime import datetime
from importlib import import_module
from pathlib import Path
from shutil import copytree
from shutil import ignore_patterns
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Setting


@pytest.mark.parametrize("insert_parent", [False, True])
def test_wallet_exposure_migration_preserves_policy(
    migrated_db_path: Path, tmp_path: Path, insert_parent: bool
) -> None:
    """Keep the operator's policy when cycling an unused reservation schema.

    Given: A migrated database with the 100 EUR default and an optional inserted parent revision.
    When: The cap is changed, the delay is removed and the migration is reverted and reapplied.
    Then: The empty schema drops cleanly, the cap survives and the delay default returns.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    revision = ScriptDirectory.from_config(config).get_revision("0082")
    assert revision is not None and isinstance(revision.down_revision, str)
    parent = revision.down_revision
    if insert_parent:
        parent = _insert_migration_parent(config, Path(revision.path), parent, tmp_path)
    engine = create_engine(url)
    try:
        with engine.begin() as connection:
            key = Setting.key == LIVE_WALLET_MAX_EXPOSURE_EUR
            assert connection.execute(select(Setting.value, Setting.category).where(key)).one() == (
                "100",
                "risk",
            )
            connection.execute(update(Setting).where(key).values(value="80"))
            delay = Setting.key == LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
            assert connection.scalar(select(Setting.value).where(delay)) == "60"
            connection.execute(delete(Setting).where(delay))
        command.downgrade(config, parent)
        assert not inspect(engine).has_table("live_wallet_reservations")
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT version_num FROM alembic_version")) == parent
        command.upgrade(config, "0082")
        with engine.connect() as connection:
            assert connection.scalar(select(Setting.value).where(key)) == "80"
            assert connection.scalar(select(Setting.value).where(delay)) == "60"
            assert connection.scalar(select(LiveWalletReservation.wallet_id)) is None
    finally:
        engine.dispose()


def _insert_migration_parent(config: Config, wallet_revision: Path, parent: str, root: Path) -> str:
    """Exercise the revision cycle with a different immediate parent in an isolated graph."""
    command.downgrade(config, parent)
    target = root / "reparented_migrations"
    copytree(wallet_revision.parents[1], target, ignore=ignore_patterns("__pycache__"))
    version_dir = target / "versions"
    injected = "wallet_review_parent"
    (version_dir / f"{injected}.py").write_text(
        f"revision = {injected!r}\ndown_revision = {parent!r}\n"
        "def upgrade():\n    pass\ndef downgrade():\n    pass\n",
        encoding="utf-8",
    )
    cloned = version_dir / wallet_revision.name
    cloned.write_text(
        cloned.read_text(encoding="utf-8").replace(
            f'down_revision: str | None = "{parent}"', f"down_revision: str | None = {injected!r}"
        ),
        encoding="utf-8",
    )
    config.set_main_option("script_location", str(target))
    config.set_main_option("version_locations", str(version_dir))
    command.upgrade(config, "0082")
    return injected


@pytest.mark.parametrize("kept", [LiveWalletReservation, LiveWalletObservation])
def test_wallet_exposure_downgrade_refuses_retained_evidence(
    migrated_db_path: Path, kept: type[LiveWalletReservation | LiveWalletObservation]
) -> None:
    """Prevent a schema rollback from discarding live wallet evidence.

    Given: A migrated database that holds only a reservation, or only an observation that proves
        which wallet owns a Kraken account.
    When: An operator tries to downgrade.
    Then: The downgrade is refused and the row remains.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    revision = ScriptDirectory.from_config(config).get_revision("0082")
    assert revision is not None and isinstance(revision.down_revision, str)
    engine = create_engine(url)
    wallet_id = str(uuid7())
    row = (
        insert(LiveWalletReservation).values(
            wallet_id=wallet_id, client_id=str(uuid7()), intent={}, upper_eur="25"
        )
        if kept is LiveWalletReservation
        else insert(LiveWalletObservation).values(
            wallet_id=wallet_id, observed_at=datetime.now(UTC), account_id="A", spent=False
        )
    )
    try:
        with engine.begin() as connection:
            connection.execute(row)
        with pytest.raises(RuntimeError, match=f"Cannot downgrade while {kept.__tablename__}"):
            command.downgrade(config, revision.down_revision)
        with engine.connect() as connection:
            assert connection.scalar(select(kept.wallet_id)) == wallet_id
    finally:
        engine.dispose()


def test_postgresql_downgrade_locks_reservations_before_checking() -> None:
    """Keep the PostgreSQL downgrade's emptiness check under its exclusive lock.

    Given: A PostgreSQL migration connection with a retained reservation.
    When: An operator tries to downgrade.
    Then: All tables are locked, reservations first, before the check, and none is dropped.
    """
    migration = import_module("snapper.data.migrations.versions.0082_live_wallet_exposure")
    bind = MagicMock()
    bind.dialect.name = "postgresql"
    bind.scalar.return_value = str(uuid7())
    operations = MagicMock()
    operations.get_bind.return_value = bind
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(migration, "op", operations)
        with pytest.raises(RuntimeError, match="Cannot downgrade while live_wallet_reservations"):
            migration.downgrade()
    assert [entry[0] for entry in bind.mock_calls] == ["execute"] * 3 + ["scalar"]
    assert [str(entry.args[0]) for entry in bind.execute.call_args_list] == [
        f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
        for table in (
            "live_wallet_reservations",
            "live_wallet_reservation_facts",
            "live_wallet_observations",
        )
    ]
    operations.drop_table.assert_not_called()
