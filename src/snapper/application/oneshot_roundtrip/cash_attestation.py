"""Operator attestation for the exact credential used by a Kraken executor."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from enum import StrEnum
from getpass import getuser
from typing import cast
from uuid import uuid7

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import ExchangeEnum
from snapper.data.models import Setting
from snapper.data.models import is_open_ended_version
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import oneshot_cash_attested_at
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository import upsert_scd2
from snapper.data.repository import where_active_now
from snapper.data.temporal_selection import one_or_none

CASH_ATTESTATION_KEY_PREFIX = "oneshot-cash-"
OWNER_ALLOWED_LEVERAGE_ON = "2026-12-08"
OWNER_LEVERAGE_STATEMENT = "zezwalam na dźwignię"


class CashAttestationKind(StrEnum):
    """The mutually exclusive attestations that can bind one credential revision."""

    MARGIN_AND_BORROW_DISABLED = "margin-and-borrow-disabled"
    OWNER_WAIVER_MARGIN_CAPABLE_KEY = "owner-waiver-margin-capable-key"


@dataclass(frozen=True, slots=True)
class AcceptedCashAttestation:
    """An attestation the gate can accept for the queried credential revision.

    Attributes:
        attested_at: When the operator recorded the matching revision.
        kind: Which stored variant matched that revision.
    """

    attested_at: datetime
    kind: CashAttestationKind


class CashAttestationRefusedError(ValueError):
    """The operator's expected credential is not the executor's loaded revision."""


def _disabled_value(revision: tuple[str, datetime]) -> str:
    """Encode the confirmation that margin and borrow are disabled.

    Args:
        revision: Public ID and timestamp of the loaded credential.

    Returns:
        The confirmation value bound to that public revision.
    """
    public_id, stamp = revision
    token = CashAttestationKind.MARGIN_AND_BORROW_DISABLED.value
    return f"{token}:{public_id}:{stamp.astimezone(UTC).isoformat()}"


def _owner_waiver_payload(revision: tuple[str, datetime], operator: str) -> dict[str, object]:
    """Build the owner waiver for one revision and operating system account."""
    public_id, stamp = revision
    return {
        "kind": CashAttestationKind.OWNER_WAIVER_MARGIN_CAPABLE_KEY.value,
        "credential_public_id": public_id,
        "credential_timestamp": stamp.astimezone(UTC).isoformat(),
        "key_permits_margin_or_borrow": True,
        "owner_allowed_leverage_on": OWNER_ALLOWED_LEVERAGE_ON,
        "owner_statement": OWNER_LEVERAGE_STATEMENT,
        "operator": operator,
    }


def _encoded_attestation(kind: CashAttestationKind, revision: tuple[str, datetime]) -> str:
    """Encode the selected attestation for one credential revision.

    Args:
        kind: Confirmation or owner waiver.
        revision: Public ID and timestamp of the loaded credential.

    Returns:
        The durable value for that kind and revision.
    """
    if kind == CashAttestationKind.OWNER_WAIVER_MARGIN_CAPABLE_KEY:
        return json.dumps(
            _owner_waiver_payload(revision, getuser()), ensure_ascii=False, sort_keys=True
        )
    return _disabled_value(revision)


def _json_object(value: str) -> dict[str, object] | None:
    """Return a JSON object, or None when the text is not one.

    Args:
        value: Stored attestation text.

    Returns:
        The object, or None when parsing does not produce one.
    """
    try:
        parsed: object = json.loads(value)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    return cast(dict[str, object], parsed)


def _waiver_binds(value: str, revision: tuple[str, datetime]) -> bool:
    """Return whether the stored JSON is the owner waiver for this revision.

    Args:
        value: Stored attestation text.
        revision: Public ID and timestamp the gate is checking.

    Returns:
        True when every waiver field matches this revision and the key is
        recorded as permitting margin or borrow.
    """
    parsed = _json_object(value)
    if parsed is None:
        return False
    operator = parsed.get("operator")
    return (
        isinstance(operator, str)
        and bool(operator)
        and parsed.get("key_permits_margin_or_borrow") is True
        and parsed == _owner_waiver_payload(revision, operator)
    )


async def _current_attestation(session: AsyncSession, key: str) -> tuple[str, datetime] | None:
    """Lock the current attestation row and return its value and timestamp.

    Args:
        session: Caller-owned transaction.
        key: Attestation setting key for one wallet.

    Returns:
        The active value and the time it was recorded, or None when absent.
    """
    rows = await session.scalars(
        select(Setting)
        .where(
            Setting.key == key,
            Setting.is_encrypted.is_(False),
            *where_active_now(Setting),
        )
        .with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    return one_or_none(
        [(row.value, row.timestamp) for row in rows if is_open_ended_version(row.known_to)]
    )


async def cash_attested_at(
    session: AsyncSession, wallet_public_id: str, revision: tuple[str, datetime]
) -> AcceptedCashAttestation | None:
    """Return the attestation that binds this exact loaded revision, if recorded.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full Kraken wallet ID.
        revision: Public ID and timestamp of the loaded credential.

    Returns:
        The matching attestation time and kind, or None when the revision
        lacks either an accepted confirmation or an accepted owner waiver.
    """
    key = f"{CASH_ATTESTATION_KEY_PREFIX}{wallet_public_id}"
    disabled_at = await oneshot_cash_attested_at(session, key, _disabled_value(revision))
    if disabled_at is not None:
        return AcceptedCashAttestation(disabled_at, CashAttestationKind.MARGIN_AND_BORROW_DISABLED)
    current = await _current_attestation(session, key)
    if current is None:
        return None
    value, attested_at = current
    if not _waiver_binds(value, revision):
        return None
    return AcceptedCashAttestation(attested_at, CashAttestationKind.OWNER_WAIVER_MARGIN_CAPABLE_KEY)


async def attest_cash_credential(
    repository: SQLAlchemyRepository,
    wallet_public_id: str,
    revision: tuple[str, datetime],
    now: datetime,
    *,
    kind: CashAttestationKind = CashAttestationKind.MARGIN_AND_BORROW_DISABLED,
) -> None:
    """Record one attestation after checking that the revision is loaded.

    Args:
        repository: Configured database with the executor's startup witness.
        wallet_public_id: Full Kraken wallet ID.
        revision: Credential revision the operator verified in Kraken.
        now: UTC attestation time.
        kind: Disabled-margin confirmation or owner waiver. The default keeps
            the confirmation used by existing callers.

    Raises:
        CashAttestationRefusedError: The expected revision is not loaded.
    """
    key = f"{CASH_ATTESTATION_KEY_PREFIX}{wallet_public_id}"
    value = _encoded_attestation(kind, revision)

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Preserve the original attestation time for the same stored record."""
        if existing is not None and existing.value == value:
            return None
        return {
            "key": key,
            "value": value,
            "category": "execution",
            "session_id": str(uuid7()),
            "sequence_id": 1,
        }

    async with repository.session() as session:
        await begin_scd2_write(session)
        loaded = await read_loaded_credential_witness(
            session, wallet_public_id, ExchangeEnum.KRAKEN.value
        )
        if loaded != revision:
            raise CashAttestationRefusedError(
                "The specified Kraken credential revision is not loaded."
            )
        await upsert_scd2(
            session,
            Scd2UpsertSpec(
                model=Setting,
                match_filters=[Setting.key == key],
                bus_time=now,
                decide=decide,
                active_only=True,
            ),
        )
        await session.commit()
