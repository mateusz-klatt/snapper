"""Operator attestation for the exact credential used by a Kraken executor."""

from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from uuid import uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.types import ExchangeEnum
from snapper.data.models import Setting
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import oneshot_cash_attested_at
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository import upsert_scd2

CASH_ATTESTATION_KEY_PREFIX = "oneshot-cash-"


class CashAttestationRefusedError(ValueError):
    """The operator's expected credential is not the executor's loaded revision."""


def _attestation_value(revision: tuple[str, datetime]) -> str:
    """Encode the attested permissions and exact public revision."""
    public_id, stamp = revision
    return f"margin-and-borrow-disabled:{public_id}:{stamp.astimezone(UTC).isoformat()}"


async def cash_attested_at(
    session: AsyncSession, wallet_public_id: str, revision: tuple[str, datetime]
) -> datetime | None:
    """Return when the operator attested the exact loaded revision, if recorded.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full Kraken wallet ID.
        revision: Public ID and timestamp of the loaded credential.

    Returns:
        The matching attestation time, or None when the revision lacks proof.
    """
    return await oneshot_cash_attested_at(
        session, f"{CASH_ATTESTATION_KEY_PREFIX}{wallet_public_id}", _attestation_value(revision)
    )


async def attest_cash_credential(
    repository: SQLAlchemyRepository,
    wallet_public_id: str,
    revision: tuple[str, datetime],
    now: datetime,
) -> None:
    """Record the operator's confirmed attestation after checking the loaded witness.

    Args:
        repository: Configured database with the executor's startup witness.
        wallet_public_id: Full Kraken wallet ID.
        revision: Credential revision the operator verified in Kraken.
        now: UTC attestation time.

    Raises:
        CashAttestationRefusedError: The expected revision is not loaded.
    """
    key = f"{CASH_ATTESTATION_KEY_PREFIX}{wallet_public_id}"
    value = _attestation_value(revision)

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Preserve the original attestation time for the same revision."""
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
