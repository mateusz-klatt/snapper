"""Record one operator attestation for the loaded Kraken credential."""

import asyncio
from datetime import UTC
from datetime import datetime
from typing import Annotated
from uuid import UUID

import typer
from sqlalchemy.exc import SQLAlchemyError

from snapper.application.oneshot_roundtrip.cash_attestation import OWNER_ALLOWED_LEVERAGE_ON
from snapper.application.oneshot_roundtrip.cash_attestation import OWNER_LEVERAGE_STATEMENT
from snapper.application.oneshot_roundtrip.cash_attestation import CashAttestationKind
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


def _selected_kind(confirm_disabled: bool, owner_waiver: bool) -> CashAttestationKind:
    """Require exactly one of the two attestation confirmations.

    Args:
        confirm_disabled: Operator confirmed margin and borrow are disabled.
        owner_waiver: Operator records the owner waiver for a margin-capable key.

    Returns:
        The single selected attestation kind.
    """
    if confirm_disabled == owner_waiver:
        refuse(
            "Pass exactly one of --confirm-margin-and-borrow-disabled "
            "or --owner-waiver-margin-capable-key."
        )
    if confirm_disabled:
        return CashAttestationKind.MARGIN_AND_BORROW_DISABLED
    return CashAttestationKind.OWNER_WAIVER_MARGIN_CAPABLE_KEY


def _receipt(kind: CashAttestationKind, wallet: UUID, credential: UUID) -> str:
    """Build the operator receipt for the attestation that was recorded.

    Args:
        kind: Confirmation or owner waiver that was written.
        wallet: Full wallet public ID.
        credential: Public ID of the attested credential.

    Returns:
        A receipt that names the wallet, credential, and waiver facts when
        the owner waiver was recorded.
    """
    if kind == CashAttestationKind.OWNER_WAIVER_MARGIN_CAPABLE_KEY:
        return (
            "Kraken owner-waiver attestation recorded for wallet "
            f"{wallet}, credential {credential}. "
            "The key permits margin or borrow. "
            f"Owner allowed leverage on {OWNER_ALLOWED_LEVERAGE_ON}. "
            f'Owner statement: "{OWNER_LEVERAGE_STATEMENT}".'
        )
    return f"Kraken cash attestation recorded for wallet {wallet}, credential {credential}."


async def _write_cash_attestation(
    db_url: str,
    wallet_public_id: str,
    revision: tuple[str, datetime],
    kind: CashAttestationKind,
) -> None:
    """Write the attestation in the configured database and close its connection pool.

    Args:
        db_url: Database URL from bootstrap settings.
        wallet_public_id: Full wallet public ID.
        revision: Public ID and timestamp the operator expects to be loaded.
        kind: Confirmation or owner waiver to record.
    """
    repository = configured_repository(db_url, application_name="oneshot-attest-cash")
    try:
        await attest_cash_credential(
            repository, wallet_public_id, revision, datetime.now(UTC), kind=kind
        )
    finally:
        await repository.engine.dispose()


def oneshot_attest_cash(
    wallet: Annotated[UUID, typer.Option(help="Full wallet public ID.")],
    credential: Annotated[UUID, typer.Option(help="Expected loaded credential public ID.")],
    credential_timestamp: Annotated[
        str, typer.Option(help="Expected loaded credential timestamp, including its UTC offset.")
    ],
    confirm_margin_and_borrow_disabled: Annotated[
        bool,
        typer.Option(
            "--confirm-margin-and-borrow-disabled",
            help="Confirm you verified in Kraken that this key cannot use margin or borrow.",
        ),
    ] = False,
    owner_waiver_margin_capable_key: Annotated[
        bool,
        typer.Option(
            "--owner-waiver-margin-capable-key",
            help=(
                "Record the owner waiver for a margin-capable key. "
                f"The owner allowed leverage on {OWNER_ALLOWED_LEVERAGE_ON}."
            ),
        ),
    ] = False,
) -> None:
    """Attest the loaded Kraken credential with exactly one confirmation.

    ``--confirm-margin-and-borrow-disabled`` records that margin and borrow
    are disabled. ``--owner-waiver-margin-capable-key`` records that the key
    permits margin or borrow and that the owner allowed leverage.

    Args:
        wallet: Full wallet public ID.
        credential: Public ID of the credential the operator verified in Kraken.
        credential_timestamp: Expected loaded revision timestamp with an explicit offset.
        confirm_margin_and_borrow_disabled: Operator's confirmation of both restrictions.
        owner_waiver_margin_capable_key: Operator records the owner waiver instead.
    """
    kind = _selected_kind(confirm_margin_and_borrow_disabled, owner_waiver_margin_capable_key)
    stamp = _credential_timestamp(credential_timestamp)
    revision = (str(credential), stamp)
    db_url = get_bootstrap_settings().db_url
    typer.echo(f"Target database {database_identity(db_url)}")
    try:
        asyncio.run(_write_cash_attestation(db_url, str(wallet), revision, kind))
    except CashAttestationRefusedError as exc:
        refuse(str(exc))
    except SQLAlchemyError:
        refuse("The Kraken cash attestation could not be written to the configured database.")
    typer.echo(_receipt(kind, wallet, credential))
