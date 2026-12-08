"""Verify migration 0080 protects wallet reservations and the operator-set cap."""

from datetime import UTC
from datetime import datetime
from pathlib import Path
from uuid import uuid7

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine
from sqlalchemy import insert
from sqlalchemy import inspect
from sqlalchemy import select
from sqlalchemy import update

from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Setting


def test_wallet_exposure_migration_preserves_policy(
    migrated_db_path: Path,
) -> None:
    """Keep the operator's policy when cycling an unused reservation schema.

    Given: A migrated database with the 100 EUR default.
    When: An operator changes the cap and the migration is reverted and reapplied.
    Then: The empty schema drops cleanly and the cap survives.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    revision = ScriptDirectory.from_config(config).get_revision("0080")
    assert revision is not None and isinstance(revision.down_revision, str)
    engine = create_engine(url)
    try:
        with engine.begin() as connection:
            key = Setting.key == LIVE_WALLET_MAX_EXPOSURE_EUR
            assert connection.execute(select(Setting.value, Setting.category).where(key)).one() == (
                "100",
                "risk",
            )
            connection.execute(update(Setting).where(key).values(value="80"))
        command.downgrade(config, revision.down_revision)
        assert not inspect(engine).has_table("live_wallet_reservations")
        command.upgrade(config, "0080")
        with engine.connect() as connection:
            assert connection.scalar(select(Setting.value).where(key)) == "80"
            assert connection.scalar(select(LiveWalletReservation.wallet_id)) is None
    finally:
        engine.dispose()


def test_wallet_exposure_downgrade_refuses_retained_reservations(migrated_db_path: Path) -> None:
    """Prevent a schema rollback from discarding live wallet exposure evidence.

    Given: A migrated database that already contains a reservation.
    When: An operator tries to downgrade.
    Then: The downgrade is refused and its original reservation remains.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    revision = ScriptDirectory.from_config(config).get_revision("0080")
    assert revision is not None and isinstance(revision.down_revision, str)
    engine = create_engine(url)
    wallet_id = str(uuid7())
    try:
        with engine.begin() as connection:
            connection.execute(
                insert(LiveWalletReservation).values(
                    wallet_id=wallet_id,
                    client_id=str(uuid7()),
                    credential_id=str(uuid7()),
                    credential_at=datetime.now(UTC),
                    intent={},
                    upper_eur="25",
                )
            )
        with pytest.raises(
            RuntimeError, match="Cannot downgrade with durable live wallet reservations"
        ):
            command.downgrade(config, revision.down_revision)
        with engine.connect() as connection:
            assert connection.scalar(select(LiveWalletReservation.wallet_id)) == wallet_id
    finally:
        engine.dispose()
