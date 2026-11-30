"""Record operator verification of a Kraken cash-only credential."""

import asyncio
from datetime import UTC
from datetime import datetime
from typing import Annotated
from uuid import UUID

import typer
from sqlalchemy.exc import SQLAlchemyError

from snapper.application.oneshot_roundtrip.cash_attestation import CashAttestationRefusedError
from snapper.application.oneshot_roundtrip.cash_attestation import attest_cash_credential
from snapper.cli.operator_support import configured_repository
from snapper.cli.operator_support import database_identity
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings


def _credential_timestamp(value: str) -> datetime:
    """Parse an expected revision timestamp with an explicit UTC offset."""
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        refuse("--credential-timestamp must be an ISO 8601 timestamp with an explicit offset.")
    if stamp.tzinfo is None:
        refuse("--credential-timestamp must be an ISO 8601 timestamp with an explicit offset.")
    return stamp


async def _write_cash_attestation(
    db_url: str, wallet_public_id: str, revision: tuple[str, datetime]
) -> None:
    """Write the attestation in the configured database and close its connection pool."""
    repository = configured_repository(db_url, application_name="oneshot-attest-cash")
    try:
        await attest_cash_credential(repository, wallet_public_id, revision, datetime.now(UTC))
    finally:
        await repository.engine.dispose()


def oneshot_attest_cash(
    wallet: Annotated[UUID, typer.Option(help="Full wallet public ID.")],
    credential: Annotated[UUID, typer.Option(help="Expected loaded credential public ID.")],
    credential_timestamp: Annotated[
        str, typer.Option(help="Expected loaded credential timestamp, including its UTC offset.")
    ],
    confirm_margin_and_borrow_disabled: Annotated[
        bool, typer.Option(help="Confirm you verified both restrictions in Kraken for that key.")
    ] = False,
) -> None:
    """Attest that margin and borrow are disabled for the loaded Kraken credential.

    Args:
        wallet: Full wallet public ID.
        credential: Public ID of the credential the operator verified in Kraken.
        credential_timestamp: Expected loaded revision timestamp with an explicit offset.
        confirm_margin_and_borrow_disabled: Operator's confirmation of both restrictions.
    """
    if not confirm_margin_and_borrow_disabled:
        refuse("Verify the key in Kraken and pass --confirm-margin-and-borrow-disabled.")
    stamp = _credential_timestamp(credential_timestamp)
    revision = (str(credential), stamp)
    db_url = get_bootstrap_settings().db_url
    typer.echo(f"Target database {database_identity(db_url)}")
    try:
        asyncio.run(_write_cash_attestation(db_url, str(wallet), revision))
    except CashAttestationRefusedError as exc:
        refuse(str(exc))
    except SQLAlchemyError:
        refuse("The Kraken cash attestation could not be written to the configured database.")
    typer.echo(f"Kraken cash attestation recorded for wallet {wallet}, credential {credential}.")
