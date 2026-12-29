"""Inspect a Kraken Spot account digest and record independent operator witnesses."""

import asyncio
import json
import re
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Annotated
from typing import Final
from uuid import UUID

import typer
from sqlalchemy.exc import SQLAlchemyError

from snapper.cli.operator_support import configured_repository
from snapper.cli.operator_support import refuse
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness

_MAX_RECEIPT_BYTES: Final[int] = 8192
_DIGEST = re.compile(r"[0-9a-f]{64}")
_UTC_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)"
)
_PRIVATE_REF = re.compile(r"[A-Za-z0-9._:/-]{1,160}")
_KRAKEN_ACCOUNT_ID = re.compile(
    r"(?<![A-Z0-9])AA[A-Z0-9]{2}(?:[ -]?[A-Z0-9]{4}){3}(?![A-Z0-9])", re.IGNORECASE
)
_ROOT_FIELDS = frozenset({"account_hash", "witnesses"})
_WITNESS_FIELDS = frozenset(
    {
        "witness_name",
        "witness_ref",
        "observed_at",
        "flexline_loans_absent",
        "onchain_loans_absent",
        "snapshot_digest",
    }
)
_WRITE_COMMAND = "record-kraken-spot-loan-witness"
_INSPECT_COMMAND = "inspect-kraken-spot-loan-account"

type _WitnessPair = tuple[MarginCashLoanWitness, MarginCashLoanWitness]


def _utc_timestamp(value: object) -> datetime:
    """Require an explicit UTC timestamp that preserves the observation instant."""
    if not isinstance(value, str) or _UTC_TIMESTAMP.fullmatch(value) is None:
        raise ValueError("Invalid UTC timestamp")
    return datetime.fromisoformat(value).astimezone(UTC)


def _expected_revision(credential: UUID, timestamp: str) -> tuple[str, datetime]:
    """Parse operator-supplied credential coordinates without echoing malformed input."""
    try:
        return str(credential), _utc_timestamp(timestamp)
    except ValueError:
        refuse("--credential-timestamp must be an ISO 8601 timestamp in UTC.")


def _unique_json_object(pairs: list[tuple[str, JsonValue]]) -> JsonObject:
    """Reject duplicate fields instead of letting one observation replace another."""
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("Duplicate receipt field")
    return value


def _text_field(row: JsonObject, key: str) -> str:
    """Read a receipt string without echoing its contents in exceptions."""
    value = row[key]
    if not isinstance(value, str):
        raise ValueError("Invalid witness field type")
    return value


def _witness(value: JsonValue, account_hash: str) -> MarginCashLoanWitness:
    """Validate one named witness with both explicit confirmations and a digest."""
    if not isinstance(value, dict) or value.keys() != _WITNESS_FIELDS:
        raise ValueError("Invalid witness object")
    name = _text_field(value, "witness_name")
    reference = _text_field(value, "witness_ref")
    digest = _text_field(value, "snapshot_digest")
    if _PRIVATE_REF.fullmatch(reference) is None or any(
        _KRAKEN_ACCOUNT_ID.search(text) for text in (name, reference)
    ):
        raise ValueError("Invalid private evidence reference")
    if _DIGEST.fullmatch(digest) is None:
        raise ValueError("Invalid image digest")
    if value["flexline_loans_absent"] is not True or value["onchain_loans_absent"] is not True:
        raise ValueError("Missing affirmative loan observations")
    return MarginCashLoanWitness(
        witness_name=name,
        witness_ref=reference,
        account_hash=account_hash,
        observed_at=_utc_timestamp(value["observed_at"]),
        flexline_loans_absent=True,
        onchain_loans_absent=True,
        snapshot_digest=digest,
    )


def _load_witnesses(path: Path) -> _WitnessPair:
    """Read only a bounded local JSON receipt, without opening any evidence reference."""
    with path.open("rb") as source:
        raw = source.read(_MAX_RECEIPT_BYTES + 1)
    if len(raw) > _MAX_RECEIPT_BYTES:
        raise ValueError("Oversized witness receipt")
    payload: JsonValue = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
    if not isinstance(payload, dict) or payload.keys() != _ROOT_FIELDS:
        raise ValueError("Invalid witness receipt")
    account_hash, witnesses = payload["account_hash"], payload["witnesses"]
    if not isinstance(account_hash, str) or _DIGEST.fullmatch(account_hash) is None:
        raise ValueError("Invalid account digest")
    if not isinstance(witnesses, list) or len(witnesses) != 2:
        raise ValueError("Two witness rows are required")
    first, second = (_witness(row, account_hash) for row in witnesses)
    if (
        first.witness_name.casefold() == second.witness_name.casefold()
        or first.witness_ref.casefold() == second.witness_ref.casefold()
        or second.snapshot_digest == first.snapshot_digest
    ):
        raise ValueError("Witness identities and evidence must be distinct")
    return first, second


async def _write_witnesses(
    db_url: str,
    wallet_public_id: str,
    expected_revision: tuple[str, datetime],
    witnesses: _WitnessPair,
) -> str:
    """Delegate the fenced current-wallet and ledger-scope checks to the configured repository."""
    repository = configured_repository(db_url, application_name=_WRITE_COMMAND)
    try:
        public_id = await repository.record_kraken_spot_loan_witnesses(
            wallet_public_id, expected_revision, witnesses, now=datetime.now(UTC)
        )
        return str(UUID(public_id))
    finally:
        await repository.engine.dispose()


async def _inspect_account(
    db_url: str, wallet_public_id: str, expected_revision: tuple[str, datetime]
) -> dict[str, str]:
    """Use only the repository's digest and stored receipt clock as the public output."""
    repository = configured_repository(db_url, application_name=_INSPECT_COMMAND)
    try:
        account_hash, receipt_at = await repository.inspect_kraken_spot_loan_scope(
            wallet_public_id, expected_revision, now=datetime.now(UTC)
        )
        if (
            not isinstance(account_hash, str)
            or _DIGEST.fullmatch(account_hash) is None
            or not isinstance(receipt_at, datetime)
            or receipt_at.utcoffset() is None
        ):
            raise ValueError("Invalid Kraken Spot loan account inspection result")
        return {"account_hash": account_hash, "receipt_at": receipt_at.astimezone(UTC).isoformat()}
    finally:
        await repository.engine.dispose()


def inspect_kraken_spot_loan_account(
    wallet: Annotated[UUID, typer.Option(help="Full Kraken Spot wallet public ID.")],
    credential: Annotated[UUID, typer.Option(help="Expected current credential public ID.")],
    credential_timestamp: Annotated[
        str, typer.Option(help="Expected current credential timestamp in UTC.")
    ],
) -> None:
    """Print the account digest and UTC clock of the current credential's native receipt.

    The command reads the configured database. This digest identifies the
    witness scope and says nothing about current borrowing.

    Args:
        wallet: Public ID of the live Kraken Spot wallet.
        credential: Expected current Kraken API credential public ID.
        credential_timestamp: Exact credential revision timestamp in UTC.
    """
    revision = _expected_revision(credential, credential_timestamp)
    try:
        db_url = get_bootstrap_settings().db_url
        result = asyncio.run(_inspect_account(db_url, str(wallet), revision))
    except ValueError, TypeError, RuntimeError, SQLAlchemyError:
        refuse("The Kraken Spot loan account could not be inspected for the configured credential.")
    typer.echo(json.dumps(result))


def record_kraken_spot_loan_witness(
    wallet: Annotated[UUID, typer.Option(help="Full Kraken Spot wallet public ID.")],
    credential: Annotated[UUID, typer.Option(help="Expected current credential public ID.")],
    credential_timestamp: Annotated[
        str, typer.Option(help="Expected current credential timestamp in UTC.")
    ],
    evidence: Annotated[
        Path,
        typer.Option(exists=True, dir_okay=False, readable=True, help="Local JSON receipt."),
    ],
    confirm_record_observation: Annotated[
        bool,
        typer.Option(
            "--confirm-record-observation",
            help="Confirm the two independent observations and write their receipt.",
        ),
    ] = False,
) -> None:
    """Record two corroborating observations for the exact current Kraken Spot account.

    The configured database owns credential and native ledger authority. The
    receipt only stores witness names, opaque private references, observation
    times, both absence confirmations and SHA-256 digests.

    Args:
        wallet: Public ID of the live Kraken Spot wallet.
        credential: Expected current Kraken API credential public ID.
        credential_timestamp: Exact credential revision timestamp in UTC.
        evidence: Local JSON file containing two independent observations.
        confirm_record_observation: Explicit confirmation to persist the observations.
    """
    if not confirm_record_observation:
        refuse("Pass --confirm-record-observation to write the Kraken Spot loan witness receipt.")
    revision = _expected_revision(credential, credential_timestamp)
    try:
        witnesses = _load_witnesses(evidence)
    except OSError, ValueError, RecursionError:
        refuse("Invalid Kraken Spot loan witness receipt.")
    try:
        db_url = get_bootstrap_settings().db_url
        public_id = asyncio.run(_write_witnesses(db_url, str(wallet), revision, witnesses))
    except ValueError, RuntimeError, SQLAlchemyError:
        refuse(
            "The Kraken Spot loan witness receipt could not be recorded for the configured account."
        )
    typer.echo(public_id)
