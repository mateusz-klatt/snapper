"""Verify defaults and operator settings across policy migration."""

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine
from sqlalchemy import select
from sqlalchemy import update

from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.data.models import Setting


def test_0078_installs_defaults_and_retains_operator_policy(migrated_db_path: Path) -> None:
    """Keep live settings durable across migrations.

    Given: A scratch database upgraded to head.
    When: An operator lowers the cap and the revision is cycled.
    Then: Defaults exist under risk and the lowered cap survives the cycle.
    """
    config = Config(str(Path(__file__).resolve().parents[2] / "alembic.ini"))
    url = f"sqlite:///{migrated_db_path}"
    config.set_main_option("sqlalchemy.url", url)
    engine = create_engine(url)
    try:
        with engine.begin() as connection:
            defaults = connection.execute(
                select(Setting.key, Setting.value).where(Setting.key.in_(LIVE_NOTIONAL_DEFAULTS))
            )
            assert dict(defaults.all()) == LIVE_NOTIONAL_DEFAULTS
            connection.execute(
                update(Setting).where(Setting.key == LIVE_MAX_ORDER_NOTIONAL_EUR).values(value="10")
            )
        command.downgrade(config, "0077")
        command.upgrade(config, "0078")
        with engine.connect() as connection:
            stored, category = connection.execute(
                select(Setting.value, Setting.category).where(
                    Setting.key == LIVE_MAX_ORDER_NOTIONAL_EUR
                )
            ).one()
        assert (stored, category) == ("10", "risk")
    finally:
        engine.dispose()
