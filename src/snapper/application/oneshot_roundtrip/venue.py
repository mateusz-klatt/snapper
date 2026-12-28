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

import ccxt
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

_MAX_AGE = timedelta(seconds=30)
"""Longest age of a clean account read, counted from before its first request.

It outlasts the slowest read, ``_ACCOUNT_READ_LIMIT``, by a few polls of the
strategy. Another order or a margin position that appears on the account in
this time does not stop the leg, because the wallet check before the send only
covers the caps, the holding and the financing of the pair. The read that
completes the run finds whatever is still open.
"""
_RETRY_AGE = timedelta(seconds=5)
"""Shortest time between the starts of two reads when the first proved nothing."""
_LOOP_PAUSE = 1.0
"""Seconds between two looks for evidence that is due."""
_GUARD_TURN_LIMIT = 60.0
"""Longest wait for a loss sample after a round of private reads, in seconds.

The loss guard tries every 20 seconds for up to 15, so a failed attempt or two
still fit. A guard that can't read the account at all must not hold the exit.
"""
_ACCOUNT_READ_LIMIT = 25.0
_FEE_READ_LIMIT = 35.0
"""Seconds for two account or three fee requests.

One Kraken client sends these requests three seconds apart, and six before a
ledger page. They wait longer when Kraken's call counter has no room for them.
Other readers of the executor may hold the connection first and take turns with
this one.
"""
VENUE_INCIDENTS = frozenset({"open-order", "fee-asset", "margin"})
_INCIDENTS = VENUE_INCIDENTS
_NEVER: Final = datetime.min.replace(tzinfo=UTC)
_ACCOUNT_SCOPE: Final = "account-v1"
AccountVerdict = Literal["ready", "open-order", "margin"]
VenueVerdict = Literal["ready", "waiting", "open-order", "fee-asset", "margin"]
StoredVerdict = VenueVerdict | Literal["unproven"]


class OneShotVenue(Protocol):
    """Private account reads supported by the Kraken spot executor."""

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
    """The latest private observation for one journaled command.

    The fees of a filled order never change, so ``fees_verified`` survives
    every later verdict. The account read behind the verdict does expire.
    """

    command_id: str
    checked_at: AwareDatetime
    verdict: StoredVerdict
    scope: Literal["account-v1"] | None = None
    fees_verified: bool = False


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
    max_age = _RETRY_AGE if probe.verdict in {"open-order", "margin"} else _MAX_AGE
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


async def _refresh_buy_probe(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    revision: CredentialVersion,
    now: datetime,
) -> bool:
    """Service one recent BUY probe outside the strategy's write transaction, if any waits."""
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
            await _answer_buy_probe(repository, client, row.key, probe.instrument, now)
            return True
    return False


async def _answer_buy_probe(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    key: str,
    instrument: str,
    now: datetime,
) -> None:
    """Read the account and store the result, as long as the strategy still asks for one.

    The strategy renews a request that has waited too long, often while its
    read is under way. That read answers the renewed request too, because its
    age counts from its own start.
    """
    try:
        async with asyncio.timeout(_ACCOUNT_READ_LIMIT):
            verdict = await _read_account(client, instrument)
    except Exception as exc:
        logger.warning("One-shot private BUY evidence unavailable: {}", type(exc).__name__)
        return
    if verdict != "ready":
        logger.warning("One-shot BUY refused by the account read: {}", verdict)
    result = BuyVenueProbe(
        instrument=instrument, checked_at=now, verdict=verdict, scope=_ACCOUNT_SCOPE
    )

    def decide(existing: Setting | None) -> Mapping[str, object] | None:
        """Answer an open request, but never replace another result."""
        current = _buy_probe(existing)
        if current is None or current.verdict != "requested":
            return None
        return _setting_values(key, result.model_dump_json())

    async with repository.session() as session:
        await begin_scd2_write(session)
        await _write_observation(session, key, now, decide)


async def _read_account(
    client: OneShotVenue, instrument: str, own_order_id: str | None = None
) -> AccountVerdict:
    """Read every open order and then every margin position of the account once.

    Another order on the pair blocks the leg. A leveraged order counts before
    the positions are read, so a later failed read cannot hide it. Orders come
    first, so an order that opens a position between the two requests shows up
    in one of them. The connector raises ``ValueError`` when it cannot classify
    an order, for example one on a pair it does not know.

    Kraken lists margin positions, and the borrowing behind them, in
    ``OpenPositions``. The owner's decision for the #606 round trip lets
    finished leverage history pass, so this fresh account-wide read through
    Snapper's own connector is what proves that no margin is open now, on
    any pair and including orders placed outside Snapper.
    """
    working = await client.read_wallet_open_orders()
    if any(
        order.terms.instrument == instrument and order.exchange_id != own_order_id
        for order in working
    ):
        return "open-order"
    if any(order.terms.leverage for order in working):
        return "margin"
    margin = await client.read_wallet_margin_sizes()
    return "margin" if any(size.long or size.short for size in margin.values()) else "ready"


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


def _is_proven(proof: VenueObservation) -> bool:
    """Return whether an observation is a clear read of the whole account.

    A READY from before the account-wide read existed has no scope. It proved
    only the pair, so it never counts.
    """
    return proof.verdict == "ready" and proof.scope == _ACCOUNT_SCOPE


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
    if proof.verdict == "ready" and (now - proof.checked_at > _MAX_AGE or not _is_proven(proof)):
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
        if previous is not None and _is_proven(previous) and proof.verdict == "waiting":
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


_TRANSIENT_READ_ERRORS = (OSError, ccxt.NetworkError)
"""A timeout or a connection error, which says nothing about the account."""


async def _fee_evidence(client: OneShotVenue, target: _VenueTarget) -> bool | None:
    """Verify the fee debits of one filled leg, or return None to try again later."""
    try:
        async with asyncio.timeout(_FEE_READ_LIMIT):
            return await client.verify_oneshot_quote_fees(
                target.exchange_order_id, target.instrument, target.quantity
            )
    except Exception as exc:
        logger.warning("One-shot fee evidence unavailable: {}", type(exc).__name__)
        return None


async def _exit_account(client: OneShotVenue, target: _VenueTarget) -> AccountVerdict:
    """Read the account after a paid buy, when an unclassifiable one counts as margin.

    A payload the connector rejects, such as an order with an attached close
    or an unidentified pair, cannot prove cash.
    """
    try:
        async with asyncio.timeout(_ACCOUNT_READ_LIMIT):
            return await _read_account(client, target.instrument, target.exchange_order_id)
    except ValueError as exc:
        logger.warning("One-shot exit evidence: unclassifiable account read: {}", exc)
        return "margin"


async def _account_evidence(
    client: OneShotVenue, target: _VenueTarget, revoke: Callable[[], Awaitable[None]]
) -> StoredVerdict:
    """Read the account, and let a second read confirm whatever contradicts cash.

    The first contradiction revokes an earlier READY before the second read
    starts, so neither a concurrent admission nor a failure of that read can
    rely on it. Only two reads that agree are an incident.

    A transient failure of the first read says nothing about the account and
    leaves the leg waiting. Any other failure, such as a malformed native
    order set, cannot keep an earlier READY.
    """
    try:
        found = await _exit_account(client, target)
    except Exception as exc:
        logger.warning("One-shot private evidence unavailable: {}", type(exc).__name__)
        return "waiting" if isinstance(exc, _TRANSIENT_READ_ERRORS) else "unproven"
    if found == "ready":
        return "ready"
    await revoke()
    try:
        confirmed = await _exit_account(client, target)
    except Exception as exc:
        logger.warning("One-shot private evidence unconfirmed: {}", type(exc).__name__)
        return "unproven"
    if confirmed != found:
        return "unproven"
    logger.warning("One-shot exit evidence: two account reads found {}", found)
    return found


async def _prove_leg(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    target: _VenueTarget,
    previous: VenueObservation | None,
    now: datetime,
) -> None:
    """Take the next step to a ready leg: verify its fees once, then read the account.

    The verified fees are stored before the first account read, so no later
    pass requests them again and the account read starts with a new clock.
    """

    async def record(verdict: StoredVerdict, fees_verified: bool = True) -> None:
        """Store what this pass has established so far."""
        proof = VenueObservation(
            command_id=target.command_id,
            checked_at=now,
            verdict=verdict,
            scope=_ACCOUNT_SCOPE,
            fees_verified=fees_verified,
        )
        await _record_observation(repository, target.journal_id, proof)

    if previous is not None and (previous.fees_verified or _is_proven(previous)):
        await record(await _account_evidence(client, target, lambda: record("unproven")))
        return
    fees = await _fee_evidence(client, target)
    await record("fee-asset" if fees is False else "waiting", fees_verified=fees is True)


def _read_is_due(previous: VenueObservation | None, now: datetime) -> bool:
    """Return whether a leg needs another read. A recorded incident is final."""
    if previous is None:
        return True
    if previous.verdict in _INCIDENTS:
        return False
    return now - previous.checked_at >= (_MAX_AGE if _is_proven(previous) else _RETRY_AGE)


async def refresh_venue_evidence(
    repository: SQLAlchemyRepository,
    client: OneShotVenue,
    revision: CredentialVersion,
    now: datetime,
) -> bool:
    """Make at most one round of private reads, for an active exit before a BUY probe.

    Args:
        repository: Repository for journals, commands, and venue evidence.
        client: Executor's authenticated private venue client.
        revision: Credential revision loaded by this client.
        now: Time captured before the private observation cycle.

    Returns:
        Whether something was due, so that Kraken was asked.
    """
    due = [
        (target, previous)
        for target, previous in await _venue_work(repository, revision, now)
        if _read_is_due(previous, now)
    ]
    if not due:
        return await _refresh_buy_probe(repository, client, revision, now)
    longest_unread = min(due, key=lambda leg: leg[1].checked_at if leg[1] else _NEVER)
    await _prove_leg(repository, client, *longest_unread, now)
    return True


async def keep_venue_evidence(
    refresh: Callable[[], Awaitable[bool]],
    valid_samples: Callable[[], int],
    running: Callable[[], bool],
) -> None:
    """Refresh the evidence until the executor stops, and let the loss guard read in between.

    Both need the only private connection, and the guard stands back while any
    other read waits. Rounds in a row would cost it every sample, and without
    one for two minutes the wallet takes no new exposure. So the next round
    starts after the guard has stored a valid sample, or after
    ``_GUARD_TURN_LIMIT`` seconds.

    Args:
        refresh: One look for due evidence that says whether it asked Kraken.
        valid_samples: How many valid samples the loss guard has stored so far.
        running: Whether the executor still runs.
    """
    clock = asyncio.get_running_loop().time
    seen, latest = valid_samples(), clock()
    while running():
        if (valid_samples() != seen or clock() >= latest) and await refresh():
            seen, latest = valid_samples(), clock() + _GUARD_TURN_LIMIT
        await asyncio.sleep(_LOOP_PAUSE)
