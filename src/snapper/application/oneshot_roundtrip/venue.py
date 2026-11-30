"""Collect recent open-order and ledger evidence on the loaded private client."""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Literal
from typing import Protocol
from uuid import uuid7

from loguru import logger
from pydantic import AwareDatetime
from pydantic import BaseModel
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.constants import PHASE_BUY_FILLED
from snapper.application.oneshot_roundtrip.constants import PHASE_SELL_SENT
from snapper.application.oneshot_roundtrip.constants import stored_decimal
from snapper.application.oneshot_roundtrip.evidence import command_by_public_id
from snapper.config.credentials import CredentialVersion
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Setting
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import oneshot_client_is_journaled
from snapper.data.repository import oneshot_current_setting
from snapper.data.repository import oneshot_open_orders
from snapper.data.repository import upsert_scd2

_MAX_AGE = timedelta(seconds=10)
_REFRESH_AGE = timedelta(seconds=5)
_READ_TIMEOUT = 15.0
_INCIDENTS = frozenset({"open-order", "fee-asset"})
VenueVerdict = Literal["ready", "waiting", "open-order", "fee-asset"]


class OneShotVenue(Protocol):
    """Private account reads supported by the Kraken spot executor."""

    async def has_oneshot_open_orders(self, instrument: str) -> bool:
        """Read the full account order set and report any open order in scope.

        Args:
            instrument: Native symbol for the journaled scope.

        Returns:
            True when the private account has an open order for the instrument.
        """
        ...

    async def verify_oneshot_quote_fees(
        self, exchange_order_id: str, instrument: str, quantity: Decimal
    ) -> bool | None:
        """Verify ledger fee debits for the complete filled order.

        Args:
            exchange_order_id: Venue identifier of the completed order.
            instrument: Native symbol identifying the quote currency.
            quantity: Exact filled base quantity the ledger evidence must cover.

        Returns:
            True for complete quote-only fees, False for a proven nonquote fee,
            or None when the venue evidence remains incomplete.
        """
        ...


class VenueObservation(BaseModel):
    """The latest private observation for one journaled command."""

    command_id: str
    checked_at: AwareDatetime
    verdict: VenueVerdict


@dataclass(frozen=True)
class _VenueTarget:
    """One filled command and its venue order to verify."""

    journal_id: int
    command_id: str
    exchange_order_id: str
    instrument: str
    quantity: Decimal


async def is_oneshot_client(
    repository: SQLAlchemyRepository, client_order_id: str, wallet_public_id: str
) -> bool:
    """Return whether the durable journal owns this client order.

    Args:
        repository: Execution repository.
        client_order_id: Client id of the venue order.
        wallet_public_id: Full executor wallet id.

    Returns:
        True when either journal leg owns the command.
    """
    async with repository.session() as session:
        return await oneshot_client_is_journaled(session, client_order_id, wallet_public_id)


def _key(journal_id: int) -> str:
    """Return the durable observation slot for one journal."""
    return f"oneshot-venue-{journal_id}"


async def _observation_row(session: AsyncSession, journal_id: int) -> Setting | None:
    """Read the current observation slot."""
    return await oneshot_current_setting(session, _key(journal_id))


def _observation(row: Setting | None, command_id: str) -> VenueObservation | None:
    """Decode an observation if it belongs to the expected command."""
    if row is None:
        return None
    try:
        proof = VenueObservation.model_validate_json(row.value)
    except ValidationError:
        return None
    return proof if proof.command_id == command_id else None


async def venue_evidence(
    session: AsyncSession, journal_id: int, command_id: str | None, now: datetime
) -> VenueVerdict:
    """Require a fresh zero-open-order read and verified fees for the exact leg.

    Args:
        session: Caller-owned transaction.
        journal_id: Journal whose executor supplied the evidence.
        command_id: Expected filled command ID, if admitted.
        now: Time at which the workflow is evaluating the evidence.

    Returns:
        The current readiness verdict, a recorded incident, or waiting.
    """
    if command_id is None:
        return "waiting"
    proof = _observation(await _observation_row(session, journal_id), command_id)
    if proof is None or now < proof.checked_at:
        return "waiting"
    if proof.verdict == "ready" and now - proof.checked_at > _MAX_AGE:
        return "waiting"
    return proof.verdict


def _leg_command(journal: OneshotRoundtripJournal) -> str | None:
    """Select the leg that needs private evidence in this journal phase."""
    if journal.phase == PHASE_BUY_FILLED:
        return journal.buy_command_public_id
    if journal.phase == PHASE_SELL_SENT:
        return journal.sell_command_public_id or journal.buy_command_public_id
    return None


async def _target(session: AsyncSession, journal: OneshotRoundtripJournal) -> _VenueTarget | None:
    """Resolve one filled command to its uniquely attributed venue order."""
    command = await command_by_public_id(session, _leg_command(journal))
    if command is None or command.status != "filled":
        return None
    orders = await oneshot_open_orders(session, command.client_order_id, journal.wallet_public_id)
    if len(orders) != 1 or not orders[0].exchange_order_id:
        return None
    return _VenueTarget(
        journal.id,
        command.public_id,
        orders[0].exchange_order_id,
        journal.instrument,
        stored_decimal(journal.quantity_text),
    )


async def _venue_work(
    repository: SQLAlchemyRepository, revision: CredentialVersion, now: datetime
) -> list[tuple[_VenueTarget, VenueObservation | None]]:
    """Select exit work only for this executor's pinned credential revision."""
    async with repository.session() as session:
        journals = await session.scalars(
            select(OneshotRoundtripJournal).where(
                OneshotRoundtripJournal.wallet_public_id == revision.wallet_public_id,
                OneshotRoundtripJournal.exchange == revision.exchange,
                OneshotRoundtripJournal.credential_public_id == revision.public_id,
                OneshotRoundtripJournal.credential_timestamp == revision.timestamp,
                OneshotRoundtripJournal.phase.in_((PHASE_BUY_FILLED, PHASE_SELL_SENT)),
                OneshotRoundtripJournal.exit_deadline > now,
            )
        )
        work = []
        for journal in journals:
            target = await _target(session, journal)
            if target is not None:
                proof = _observation(await _observation_row(session, journal.id), target.command_id)
                work.append((target, proof))
        return work


async def _record_observation(
    repository: SQLAlchemyRepository, journal_id: int, proof: VenueObservation
) -> None:
    """Store the observation only while the same leg is still active."""
    key = _key(journal_id)

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Latch an incident and reject an out-of-order nonincident observation."""
        previous = _observation(existing, proof.command_id)
        if previous is not None and previous.verdict in _INCIDENTS:
            return None
        if (
            previous is not None
            and proof.verdict not in _INCIDENTS
            and previous.checked_at >= proof.checked_at
        ):
            return None
        return {
            "key": key,
            "value": proof.model_dump_json(),
            "category": "execution",
            "session_id": str(uuid7()),
            "sequence_id": 1,
        }

    async with repository.session() as session:
        await begin_scd2_write(session)
        journal = await session.get(OneshotRoundtripJournal, journal_id, with_for_update=True)
        if journal is None or _leg_command(journal) != proof.command_id:
            return
        await upsert_scd2(
            session,
            Scd2UpsertSpec(
                model=Setting,
                match_filters=[Setting.key == key],
                bus_time=datetime.now(UTC),
                decide=decide,
                active_only=True,
            ),
        )
        await session.commit()


async def _read_venue(
    client: OneShotVenue, target: _VenueTarget, previous: VenueObservation | None
) -> VenueVerdict:
    """Verify fee debits and read all open orders using the executor's private client."""
    if await client.has_oneshot_open_orders(target.instrument):
        return "open-order"
    if previous is not None and previous.verdict == "ready":
        return "ready"
    fees = await client.verify_oneshot_quote_fees(
        target.exchange_order_id, target.instrument, target.quantity
    )
    if fees is None:
        return "waiting"
    return "ready" if fees else "fee-asset"


async def refresh_venue_evidence(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    revision: CredentialVersion,
    now: datetime,
) -> None:
    """Refresh active legs before acquiring the journal lock to write evidence.

    Args:
        repository: Repository for journals, commands, and venue evidence.
        client: Executor's authenticated private venue client.
        revision: Credential revision loaded by this client.
        now: Time captured before the private observation cycle.
    """
    for target, previous in await _venue_work(repository, revision, now):
        if previous is not None and (
            previous.verdict in _INCIDENTS or now - previous.checked_at < _REFRESH_AGE
        ):
            continue
        try:
            async with asyncio.timeout(_READ_TIMEOUT):
                verdict = await _read_venue(client, target, previous)
        except Exception as exc:
            logger.warning("One-shot private evidence unavailable: {}", type(exc).__name__)
            verdict = "waiting"
        await _record_observation(
            repository,
            target.journal_id,
            VenueObservation(command_id=target.command_id, checked_at=now, verdict=verdict),
        )
