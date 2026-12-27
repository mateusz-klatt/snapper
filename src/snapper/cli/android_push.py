"""Inspect Android push revisions and replace one encrypted sender setting."""

import asyncio
import json
from datetime import UTC
from datetime import datetime

import typer
from sqlalchemy import select

from snapper.application.notify.android_credentials import validate_android_push_credentials
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.config.settings import get_bootstrap_settings
from snapper.data.models import Setting
from snapper.data.repository import AndroidConfigurationStore
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import get_repository
from snapper.data.repository import upsert_scd2
from snapper.data.repository import where_open_setting
from snapper.data.seed.loader import load_seed_profile
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.messaging.infrastructure.publisher import SequenceTracker


def android_push_state() -> None:
    """Print the configuration revision and open setting ID without reading credentials."""

    async def read_state() -> None:
        """Read the active or disabled head and the operator's setting version together."""
        repo = get_repository(get_bootstrap_settings().db_url)
        async with repo.session() as session:
            state = await AndroidConfigurationStore(repo.within(session)).revision()
            setting_id = await session.scalar(
                select(Setting.id).where(*where_open_setting(CREDENTIALS_KEY))
            )
        typer.echo(
            json.dumps(
                {
                    "revision": state.revision,
                    "active_configuration_id": state.active_configuration_id,
                    "setting_id": setting_id,
                },
                sort_keys=True,
            )
        )

    try:
        asyncio.run(read_state())
    except Exception:
        typer.echo("Android push state read failed.", err=True)
        raise typer.Exit(1) from None


async def _apply(profile: str, expected_setting_id: int) -> None:
    """Validate one seed entry, then check both revisions in the write transaction."""
    if profile not in ("prod", "dev"):
        raise ValueError("Unsupported Android push seed profile")
    seed = load_seed_profile(profile)
    (value,) = (setting.value for setting in seed.settings if setting.key == CREDENTIALS_KEY)
    decision = validate_android_push_credentials(value)
    encrypted = get_encryption_service().encrypt(value)
    tracker = SequenceTracker()

    def replace(existing: Setting | None) -> dict[str, object]:
        """Check the locked row identity even after a concurrent writer wins a retry."""
        if existing is None or existing.id != expected_setting_id:
            raise ValueError("Android push setting changed")
        return {
            "key": CREDENTIALS_KEY,
            "value": encrypted,
            "category": existing.category,
            "description": existing.description,
            "is_encrypted": True,
            "updated_by": "android-push-apply",
            "session_id": tracker.session_id,
            "sequence_id": tracker.next_sequence("settings"),
        }

    repo = get_repository(get_bootstrap_settings().db_url)
    async with repo.session() as session:
        await begin_scd2_write(session)
        await AndroidConfigurationStore(repo.within(session)).check_replacement(
            decision.sender[0] if decision.sender is not None else None,
            decision.expected_configuration_revision,
        )
        await upsert_scd2(
            session,
            Scd2UpsertSpec(
                model=Setting,
                match_filters=[Setting.key == CREDENTIALS_KEY],
                bus_time=datetime.now(UTC),
                decide=replace,
                allow_insert=False,
                active_only=True,
            ),
        )
        await session.commit()


def android_push_apply(
    profile: str = typer.Option(..., help="Seed profile (prod or dev)."),
    expected_setting_id: int = typer.Option(..., min=1, help="Setting ID from android-push-state."),
) -> None:
    """Replace existing Android credentials from a seed profile for the next restart.

    Args:
        profile: Name of the validated seed profile containing one Android decision.
        expected_setting_id: Open setting row observed by the operator.
    """
    try:
        asyncio.run(_apply(profile, expected_setting_id))
    except Exception:
        typer.echo("Android push setting update failed.", err=True)
        raise typer.Exit(1) from None
    typer.echo("Android push setting updated. Restart the API and notification sidecar.")
