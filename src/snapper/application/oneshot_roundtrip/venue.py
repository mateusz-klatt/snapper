"""Collect recent open-order and ledger evidence on the loaded private client."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from typing import Final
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
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.config.credentials import CredentialVersion
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Setting
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import oneshot_client_is_journaled
from snapper.data.repository import oneshot_current_setting
from snapper.data.repository import oneshot_open_orders
from snapper.data.repository import oneshot_recent_buy_probes
from snapper.data.repository import upsert_scd2
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError

_MAX_AGE = timedelta(seconds=10)
_REFRESH_AGE = timedelta(seconds=5)
_READ_TIMEOUT = 4.0
VENUE_INCIDENTS = frozenset({"open-order", "fee-asset", "margin"})
_INCIDENTS = VENUE_INCIDENTS
_ACCOUNT_SCOPE: Final = "account-v1"
VenueVerdict = Literal["ready", "waiting", "open-order", "fee-asset", "margin"]
StoredVerdict = VenueVerdict | Literal["unproven"]


class OneShotVenue(Protocol):
    """Private account reads supported by the Kraken spot executor."""

    async def has_oneshot_open_orders(
        self, instrument: str, filled_order_id: str | None = None
    ) -> bool:
        """Report open orders in scope other than the verified filled leg.

        Args:
            instrument: Native symbol for the journaled scope.
            filled_order_id: Completed order the venue may still list as open.

        Returns:
            True when the private account has another open order in scope
            or returns an order that cannot be classified.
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

    async def read_wallet_open_orders(self) -> tuple[WalletVenueOrder, ...]:
        """Read every open order of the account, including orders placed elsewhere.

        Returns:
            The complete working set, each with its order terms.
        """
        ...

    async def read_wallet_margin_sizes(self) -> dict[str, WalletMarginSize]:
        """Read the gross long and short size of every open margin pair.

        Returns:
            Remaining base units on each side, never netted.
        """
        ...


class VenueObservation(BaseModel):
    """The latest private observation for one journaled command."""

    command_id: str
    checked_at: AwareDatetime
    verdict: StoredVerdict
    scope: Literal["account-v1"] | None = None


class BuyVenueProbe(BaseModel):
    """Pending or completed pre-claim read in a credential-bound setting."""

    instrument: str
    checked_at: AwareDatetime
    verdict: Literal["requested", "ready", "open-order", "margin"]
    scope: Literal["account-v1"] | None = None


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


def _buy_prefix(wallet: str, exchange: str, revision: tuple[str, datetime]) -> str:
    """Scope pending work to the exact credential and keep setting keys under 64 bytes."""
    stamp = revision[1].astimezone(UTC).isoformat()
    scope = f"{wallet}:{exchange}:{revision[0]}:{stamp}"
    return f"oneshot-buy-{sha256(scope.encode()).hexdigest()[:24]}-"


def _buy_key(prefix: str, instrument: str) -> str:
    """Identify the per-instrument slot under one credential revision."""
    return prefix + sha256(instrument.encode()).hexdigest()[:24]


def _setting_values(key: str, value: str) -> Mapping[str, object]:
    """Build the payload shared by the private evidence settings."""
    return {
        "key": key,
        "value": value,
        "category": "execution",
        "session_id": str(uuid7()),
        "sequence_id": 1,
    }


async def _write_observation(
    session: AsyncSession,
    key: str,
    now: datetime,
    decide: Callable[[Setting | None], Mapping[str, object] | None],
) -> None:
    """Commit a conditional observation write in a reserved transaction."""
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


def _buy_probe(row: Setting | None) -> BuyVenueProbe | None:
    """Reject missing, encrypted, or unparseable pre-claim work."""
    if row is None or row.is_encrypted:
        return None
    try:
        return BuyVenueProbe.model_validate_json(row.value)
    except ValidationError:
        return None


def _live_buy_probe(row: Setting | None, instrument: str, now: datetime) -> BuyVenueProbe | None:
    """Return a current request or result for the specified instrument."""
    probe = _buy_probe(row)
    if probe is None or probe.instrument != instrument:
        return None
    max_age = _REFRESH_AGE if probe.verdict in {"open-order", "margin"} else _MAX_AGE
    return probe if timedelta(0) <= now - probe.checked_at <= max_age else None


async def require_buy_venue_read(
    session: AsyncSession, request: RoundtripRequest, revision: tuple[str, datetime], now: datetime
) -> bool:
    """Return whether a current pre-buy proof is clear, or enqueue a private read.

    Args:
        session: Reserved claim transaction; commits only the probe when it enqueues one.
        request: Locally admissible scope awaiting a BUY claim.
        revision: The loaded and attested credential revision.
        now: Time after the claim acquired the write lock.

    Returns:
        True only for a recent positive result of the whole account read. A
        result written before the account-wide read existed has no scope and
        never permits a buy.
    """
    prefix = _buy_prefix(request.wallet_public_id, request.exchange, revision)
    key = _buy_key(prefix, request.instrument)
    row = await oneshot_current_setting(session, key)
    current = _live_buy_probe(row, request.instrument, now)
    if current is not None:
        return current.verdict == "ready" and current.scope == _ACCOUNT_SCOPE

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Do not replace an executor result that arrived during the claim."""
        if (
            existing is not None
            and not existing.is_encrypted
            and (row is None or existing.id != row.id)
        ):
            return None
        probe = BuyVenueProbe(instrument=request.instrument, checked_at=now, verdict="requested")
        return _setting_values(key, probe.model_dump_json())

    await _write_observation(session, key, now, decide)
    return False


async def _refresh_buy_probes(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    revision: CredentialVersion,
    now: datetime,
) -> None:
    """Service recent BUY probes outside the strategy's write transaction."""
    prefix = _buy_prefix(
        revision.wallet_public_id, revision.exchange, (revision.public_id, revision.timestamp)
    )
    async with repository.session() as session:
        rows = await oneshot_recent_buy_probes(session, prefix, now - _MAX_AGE)
    for row in rows:
        probe = _buy_probe(row)
        if (
            probe is not None
            and probe.verdict == "requested"
            and timedelta(0) <= now - probe.checked_at <= _MAX_AGE
        ):
            await _observe_buy_probe(repository, client, row, probe, now)
            break


async def _observe_buy_probe(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    row: Setting,
    probe: BuyVenueProbe,
    now: datetime,
) -> None:
    """Record the venue response only if the probe has not already been replaced."""
    try:
        async with asyncio.timeout(_READ_TIMEOUT):
            working = await client.read_wallet_open_orders()
            margin = await client.read_wallet_margin_sizes()
    except Exception as exc:
        logger.warning("One-shot private BUY evidence unavailable: {}", type(exc).__name__)
        return
    verdict: Literal["ready", "open-order", "margin"] = "ready"
    if any(order.terms.instrument == probe.instrument for order in working):
        verdict = "open-order"
    elif _holds_margin(working, margin):
        logger.warning("One-shot BUY refused: the venue lists open margin or a leveraged order")
        verdict = "margin"
    result = BuyVenueProbe(
        instrument=probe.instrument, checked_at=now, verdict=verdict, scope=_ACCOUNT_SCOPE
    )

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Compare against the outstanding request rather than overwriting a newer proof."""
        if existing is None or existing.id != row.id:
            return None
        return _setting_values(row.key, result.model_dump_json())

    async with repository.session() as session:
        await begin_scd2_write(session)
        await _write_observation(session, row.key, now, decide)


async def _account_holds_margin(client: OneShotVenue) -> bool:
    """Read the whole account once and report open margin or a leveraged order.

    A payload the connector rejects, such as an order with an attached close
    or an unidentified pair, cannot prove cash after a paid buy, so it counts
    as margin. A leveraged working order counts before ``OpenPositions`` is
    read, so a later failed read cannot hide it. A busy lock or timeout raises
    instead and leaves the leg waiting.
    """
    try:
        working = await client.read_wallet_open_orders()
        if any(order.terms.leverage for order in working):
            return True
        margin = await client.read_wallet_margin_sizes()
    except ValueError as exc:
        logger.warning("One-shot exit evidence: unclassifiable account read: {}", exc)
        return True
    return _holds_margin(working, margin)


def _holds_margin(
    working: tuple[WalletVenueOrder, ...], margin: Mapping[str, WalletMarginSize]
) -> bool:
    """Return whether the account has a working leveraged order or an open margin pair.

    Kraken lists margin positions, and the borrowing behind them, in
    ``OpenPositions``. The owner's decision for the #606 round trip lets
    finished leverage history pass, so this fresh account-wide read through
    Snapper's own connector is what proves that no margin is open now, on
    any pair and including orders placed outside Snapper.
    """
    return any(order.terms.leverage for order in working) or any(
        size.long or size.short for size in margin.values()
    )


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
    if proof.verdict == "unproven":
        return "waiting"
    if proof.verdict == "ready" and (
        now - proof.checked_at > _MAX_AGE or proof.scope != _ACCOUNT_SCOPE
    ):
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
        if previous is not None and previous.verdict == "ready" and proof.verdict == "waiting":
            return None
        if (
            previous is not None
            and proof.verdict not in _INCIDENTS
            and previous.checked_at >= proof.checked_at
        ):
            return None
        return _setting_values(key, proof.model_dump_json())

    async with repository.session() as session:
        await begin_scd2_write(session)
        journal = await session.get(OneshotRoundtripJournal, journal_id, with_for_update=True)
        if journal is None or _leg_command(journal) != proof.command_id:
            return
        await _write_observation(session, key, datetime.now(UTC), decide)


@dataclass
class _ReadState:
    """Whether this cycle has already seen a read that contradicts cash proof.

    ``revoke`` stores ``unproven`` as soon as the first adverse read returns,
    before its confirming read starts, so a concurrent admission cannot rely
    on an earlier READY while the confirmation is pending.
    """

    revoke: Callable[[], Awaitable[None]]
    adverse: bool = False


async def _read_venue(
    client: OneShotVenue,
    target: _VenueTarget,
    previous: VenueObservation | None,
    state: _ReadState,
) -> StoredVerdict:
    """Verify fee debits and read all open orders using the executor's private client.

    A first adverse read marks the cycle before the confirming read runs, so a
    confirming read that fails or times out still revokes an earlier READY.
    """
    if await _adverse(
        state, client.has_oneshot_open_orders(target.instrument, target.exchange_order_id)
    ):
        if await client.has_oneshot_open_orders(target.instrument, target.exchange_order_id):
            return "open-order"
    if await _adverse(state, _account_holds_margin(client)):
        if await _account_holds_margin(client):
            logger.warning(
                "One-shot exit evidence: the venue lists open margin or a leveraged order"
            )
            return "margin"
    if state.adverse:
        return "unproven"
    if previous is not None and previous.verdict == "ready" and previous.scope == _ACCOUNT_SCOPE:
        return "ready"
    fees = await client.verify_oneshot_quote_fees(
        target.exchange_order_id, target.instrument, target.quantity
    )
    if fees is None:
        return "waiting"
    return "ready" if fees else "fee-asset"


async def _adverse(state: _ReadState, read: Awaitable[bool]) -> bool:
    """Await one read and record in ``state`` when it contradicts cash proof."""
    found = await read
    if found and not state.adverse:
        state.adverse = True
        await state.revoke()
    return found


_TRANSIENT_READ_ERRORS = (TimeoutError, OSError, PrivateRestBusyError)


def _failed_read_verdict(state: _ReadState, exc: Exception) -> StoredVerdict:
    """Revoke READY unless the read failed cleanly on a transient error.

    A timeout, a connection error or a busy private lock with no adverse data
    in the cycle leaves the leg waiting. Anything else, such as a malformed
    native order set, cannot keep an earlier READY.
    """
    if not state.adverse and isinstance(exc, _TRANSIENT_READ_ERRORS):
        return "waiting"
    return "unproven"


def _revoker(
    repository: SQLAlchemyRepository, target: _VenueTarget, now: datetime
) -> Callable[[], Awaitable[None]]:
    """Build the callback that stores ``unproven`` for one exit leg."""

    async def revoke() -> None:
        """Store the revocation before the confirming read runs."""
        await _record_observation(
            repository,
            target.journal_id,
            VenueObservation(
                command_id=target.command_id,
                checked_at=now,
                verdict="unproven",
                scope=_ACCOUNT_SCOPE,
            ),
        )

    return revoke


async def refresh_venue_evidence(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    revision: CredentialVersion,
    now: datetime,
) -> None:
    """Refresh active exits first, then service pending BUY probes.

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
        state = _ReadState(revoke=_revoker(repository, target, now))
        verdict: StoredVerdict
        try:
            async with asyncio.timeout(_READ_TIMEOUT):
                verdict = await _read_venue(client, target, previous, state)
        except Exception as exc:
            logger.warning("One-shot private evidence unavailable: {}", type(exc).__name__)
            verdict = _failed_read_verdict(state, exc)
        await _record_observation(
            repository,
            target.journal_id,
            VenueObservation(
                command_id=target.command_id, checked_at=now, verdict=verdict, scope=_ACCOUNT_SCOPE
            ),
        )
    await _refresh_buy_probes(repository, client, revision, now)
