"""Claim, admit, and observe one one-shot round trip."""

import math
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import cast

from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.constants import BAD_COMMAND_STATUSES
from snapper.application.oneshot_roundtrip.constants import BUY_DEADLINE
from snapper.application.oneshot_roundtrip.constants import BUY_REASON
from snapper.application.oneshot_roundtrip.constants import EXIT_DEADLINE
from snapper.application.oneshot_roundtrip.constants import FLAT_REASON
from snapper.application.oneshot_roundtrip.constants import OUTCOME_INCIDENT
from snapper.application.oneshot_roundtrip.constants import OUTCOME_SUCCESS
from snapper.application.oneshot_roundtrip.constants import PHASE_BUY_FILLED
from snapper.application.oneshot_roundtrip.constants import PHASE_BUY_SENT
from snapper.application.oneshot_roundtrip.constants import PHASE_DONE
from snapper.application.oneshot_roundtrip.constants import PHASE_SELL_SENT
from snapper.application.oneshot_roundtrip.constants import fresh_venue_time
from snapper.application.oneshot_roundtrip.constants import projection_matches
from snapper.application.oneshot_roundtrip.constants import stored_decimal
from snapper.application.oneshot_roundtrip.evidence import active_spec
from snapper.application.oneshot_roundtrip.evidence import cash_close_allowed
from snapper.application.oneshot_roundtrip.evidence import checkpoint_reports_open_commands
from snapper.application.oneshot_roundtrip.evidence import command_by_public_id
from snapper.application.oneshot_roundtrip.evidence import command_executions
from snapper.application.oneshot_roundtrip.evidence import command_in_scope
from snapper.application.oneshot_roundtrip.evidence import consumed_watermark
from snapper.application.oneshot_roundtrip.evidence import execution_identity
from snapper.application.oneshot_roundtrip.evidence import fill_event_total
from snapper.application.oneshot_roundtrip.evidence import fills_are_exact
from snapper.application.oneshot_roundtrip.evidence import halt_active
from snapper.application.oneshot_roundtrip.evidence import instrument_public_id
from snapper.application.oneshot_roundtrip.evidence import loaded_revision
from snapper.application.oneshot_roundtrip.evidence import marketable_buy_limit
from snapper.application.oneshot_roundtrip.evidence import native_fees_are_quote
from snapper.application.oneshot_roundtrip.evidence import open_checkpoints
from snapper.application.oneshot_roundtrip.evidence import order_progress
from snapper.application.oneshot_roundtrip.evidence import persisted_buy_proof
from snapper.application.oneshot_roundtrip.evidence import position_decimal
from snapper.application.oneshot_roundtrip.evidence import positive_cash_proof
from snapper.application.oneshot_roundtrip.evidence import quote_asset
from snapper.application.oneshot_roundtrip.evidence import scope_block
from snapper.application.oneshot_roundtrip.evidence import scope_evidence_current
from snapper.application.oneshot_roundtrip.evidence import scope_has_foreign_live
from snapper.application.oneshot_roundtrip.evidence import signed_execution_total
from snapper.application.oneshot_roundtrip.evidence import trading_enabled
from snapper.application.oneshot_roundtrip.records import AdmissionRequest
from snapper.application.oneshot_roundtrip.records import AdmissionResult
from snapper.application.oneshot_roundtrip.records import AdvanceResult
from snapper.application.oneshot_roundtrip.records import PublishedSignal
from snapper.application.oneshot_roundtrip.records import RoundtripClaimLostError
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.records import SignalIds
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.venue import VENUE_INCIDENTS
from snapper.application.oneshot_roundtrip.venue import require_buy_venue_read
from snapper.application.oneshot_roundtrip.venue import venue_evidence
from snapper.application.process_manager.config_resolver import load_current_process_configs
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.strategy_admission import classify_process_config
from snapper.application.process_manager.strategy_admission import live_strategy_parameters
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import resolve_classified_strategy_scope
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_cap_exemption import require_live_notional_or_reduction
from snapper.application.trade.live_cap_exemption import verify_reduction_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.core.engine_orders import ENGINE_BUY_ID
from snapper.core.engine_orders import ENGINE_SELL_ID
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_SUBMIT_REFUSAL_CODES
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.partitioning import ShardOwnershipError
from snapper.core.partitioning import compute_shard_key
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderCommandEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Signal
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import oneshot_journal_amounts
from snapper.data.order_locks import canonical_wallet
from snapper.data.order_resolution_admission import EXIT_RETRYABLE_CODES
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_admission import admit_live_create
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_process_config_write
from snapper.data.repository import oneshot_leg_fill_events
from snapper.data.repository import oneshot_scope_venue_max_id
from snapper.data.repository_types import TradeCommandInsertRow

_NOT_HANDLED = AdmissionResult(False, None)
_HANDLED = AdmissionResult(True, None)
_IDLE = AdvanceResult(None, None, None)
_INCIDENT_REPORT_WINDOW = timedelta(hours=1)
"""Age up to which a finished incident is reported, so later restarts stay silent."""
_ENGINE_BUSY = "engine-pending"
_ACCOUNT_UNREAD = "venue-evidence"
"""The executor has no current private read of the account."""
_WALLET_UNREAD = "wallet-snapshot"
"""The newest wallet snapshot failed or is too old, so the trader would refuse the order."""
_CHECKPOINT_BEHIND = "checkpoint-behind"
"""The position checkpoint has not consumed the newest venue event of the scope."""
_EXIT_WAIT_REASONS = EXIT_RETRYABLE_CODES | {
    _ACCOUNT_UNREAD,
    _CHECKPOINT_BEHIND,
    _ENGINE_BUSY,
    "order-in-flight",
}
"""Refusals after which the next poll claims the exit again.

The engine keeps its guard until it hears that its previous order ended, or for a
minute when that message is lost. The account read and the checkpoint can each
fall behind between the claim and its admission. No order is stored while the
exit waits for any of them.
"""
_UNSENT_RETRY_STATUSES = frozenset({"failed", "rejected", "expired"})
"""Ends of an unsent exit that another exit may follow. A cancel is a decision and stays final."""
_FINAL_REFUSALS = LIVE_SUBMIT_REFUSAL_CODES - EXIT_RETRYABLE_CODES
"""Refusals of a sent-out command that later evidence can't change."""
_CLAIM_RACE = "uq_oneshot_roundtrip_strategy_name"
_CLAIM_COLUMN = "oneshot_roundtrip_journal.strategy_name"


def utc_now() -> datetime:
    """Return the current UTC time.

    Admission reads this after the write lock is held, and again
    immediately before the trade command is inserted.

    Returns:
        The current timezone-aware UTC time.
    """
    return datetime.now(UTC)


async def advance_oneshot(
    repository: SQLAlchemyRepository, request: RoundtripRequest
) -> AdvanceResult:
    """Advance one journal under a reserved write transaction.

    Args:
        repository: Repository that owns the journal.
        request: Poll scope, clock, and optional fresh price.

    Returns:
        A committed envelope when this call won a new claim.
    """
    async with repository.session() as session:
        await begin_process_config_write(session)
        row = await _lock_journal(session, repository.dialect_name, request.strategy_name)
        if row is None:
            return await _claim_buy(repository, session, request)
        return await _advance_row(repository, session, row, request)


async def admit_oneshot(
    repository: SQLAlchemyRepository, request: AdmissionRequest
) -> AdmissionResult:
    """Admit one command for a committed claim, or leave other strategies alone.

    Args:
        repository: Repository that owns the journal and trade commands.
        request: Signal and engine state after the live quantity cap.

    Returns:
        ``handled`` when a journal row owns the signal.

    Raises:
        ShardOwnershipError: The engine shard is not owned by this coordinator.
    """
    if not await _journal_exists(repository, request.strategy_name):
        return _NOT_HANDLED
    async with repository.session() as session:
        await begin_process_config_write(session)
        row = await _lock_journal(session, repository.dialect_name, request.strategy_name)
        if row is None:
            return _NOT_HANDLED
        _require_owned(request, row)
        locked_now = utc_now()
        decision = _admission_decision(row, request, locked_now)
        if decision == "ignore":
            return _HANDLED
        if decision in {"deadline", "cap-drift"}:
            await _commit_incident(session, row, locked_now, decision)
            return _HANDLED
        if decision == "refuse_buy":
            reason = (
                "engine-position"
                if Decimal(str(request.engine_position_qty)) != 0
                else "quantity-mismatch"
            )
            await _commit_incident(session, row, locked_now, reason)
            return _HANDLED
        if decision == "refuse_sell":
            await _commit_incident(session, row, locked_now, "engine-position")
            return _HANDLED
        if decision == "buy":
            return await _admit_buy(repository, session, row, request, locked_now)
        return await _admit_sell(repository, session, row, request, locked_now)


async def refuse_oneshot_signal(repository: SQLAlchemyRepository, refusal: SignalRefusal) -> bool:
    """Record a terminal incident or release a retryable sell claim on refusal.

    Ensures no claimed BUY or SELL vanishes silently in routing, drawdown, or
    target-already-reached sizing guards without updating the journal. A sell
    refused for a reason in ``_EXIT_WAIT_REASONS`` before its deadline returns
    to ``buy_filled`` so the next poll retries the exit.

    Args:
        repository: Repository that owns the journal.
        refusal: Claimed signal identity and short refusal reason.

    Returns:
        True when an unclaimed active leg was updated (incident or released sell).

    Raises:
        ShardOwnershipError: The engine shard is not owned by this coordinator.
    """
    if not refusal.signal_public_id or not await _journal_exists(repository, refusal.strategy_name):
        return False
    async with repository.session() as session:
        await begin_process_config_write(session)
        row = await _lock_journal(session, repository.dialect_name, refusal.strategy_name)
        if row is None:
            return False
        if refusal.ownership is not None and not refusal.ownership.owns(_shard_key(row)):
            raise ShardOwnershipError(
                shard_key=_shard_key(row),
                instance_id=refusal.ownership.instance_id,
                instance_count=refusal.ownership.instance_count,
            )
        if not _refusal_matches_unclaimed_leg(row, refusal):
            return False
        locked_now = utc_now()
        side = "buy" if row.phase == PHASE_BUY_SENT else "sell"
        reason = "deadline" if _deadline_passed(row, locked_now, side) else refusal.reason
        await _refuse_admitted_leg(session, row, side, reason, locked_now)
        return True


def _refusal_matches_unclaimed_leg(row: OneshotRoundtripJournal, refusal: SignalRefusal) -> bool:
    """Return whether a refusal targets the row's active unclaimed leg in scope."""
    if (
        row.wallet_public_id != refusal.wallet_public_id
        or row.exchange != refusal.exchange
        or row.instrument != refusal.instrument
        or _shard_key(row) != refusal.shard_key
    ):
        return False
    if (
        row.phase == PHASE_BUY_SENT
        and row.buy_command_public_id is None
        and row.buy_signal_public_id == refusal.signal_public_id
    ):
        return True
    return (
        row.phase == PHASE_SELL_SENT
        and row.sell_command_public_id is None
        and row.sell_signal_public_id == refusal.signal_public_id
    )


async def _journal_exists(repository: SQLAlchemyRepository, strategy_name: str) -> bool:
    """Return whether a strategy already has a journal row.

    Args:
        repository: Repository to read.
        strategy_name: Configured strategy name.

    Returns:
        True when the unique row exists.
    """
    async with repository.session() as session:
        found = await session.scalar(
            select(OneshotRoundtripJournal.id).where(
                OneshotRoundtripJournal.strategy_name == strategy_name
            )
        )
    return found is not None


async def _lock_journal(
    session: AsyncSession, dialect: str, strategy_name: str
) -> OneshotRoundtripJournal | None:
    """Read the journal row after the write lock is held.

    Args:
        session: Reserved write transaction.
        dialect: Database dialect name.
        strategy_name: Configured strategy name.

    Returns:
        The locked row, or None when the round trip has not started.
    """
    statement = select(OneshotRoundtripJournal).where(
        OneshotRoundtripJournal.strategy_name == strategy_name
    )
    if dialect == "postgresql":
        statement = statement.with_for_update()
    return (await session.execute(statement)).scalar_one_or_none()


async def _advance_row(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: RoundtripRequest,
) -> AdvanceResult:
    """Dispatch one existing journal row.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked journal row.
        request: Current poll.

    Returns:
        The committed transition, or an idle result when the row waits.
    """
    oneshot_journal_amounts(
        stored_decimal(row.quantity_text), stored_decimal(row.max_order_base_qty_text)
    )
    if row.phase == PHASE_DONE:
        return _finished(row, request.now)
    if row.phase == PHASE_BUY_SENT:
        return await _advance_buy_sent(session, row, request)
    if row.phase == PHASE_BUY_FILLED:
        return await _advance_buy_filled(repository, session, row, request)
    if row.phase == PHASE_SELL_SENT:
        return await _advance_sell_sent(repository, session, row, request)
    return await _commit_incident(session, row, request.now, "unknown-phase")


@dataclass(frozen=True)
class _BuyTerms:
    """What a buy claim pins once its scope is ready."""

    instrument_public_id: str
    revision: tuple[str, datetime]
    limit_price: float


async def _claim_buy(
    repository: SQLAlchemyRepository, session: AsyncSession, request: RoundtripRequest
) -> AdvanceResult:
    """Insert the buy claim and its signal when the scope is ready.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        request: Current poll.

    Returns:
        The committed buy envelope, or the reason why the claim has to wait.
    """
    waiting = await _buy_gate(session, request)
    if waiting is not None:
        return _waits(None, waiting)
    terms = await _buy_terms(repository, session, request)
    if isinstance(terms, str):
        return _waits(None, terms)
    ids = request.signal_ids()
    session.add(_new_journal(request, ids.public_id, terms.revision, terms.limit_price))
    session.add(
        _new_signal(request, ids, terms.instrument_public_id, float(request.quantity), BUY_REASON)
    )
    try:
        await _commit_session(session)
    except RoundtripClaimLostError:
        return _IDLE
    return AdvanceResult(
        _envelope(request, ids, float(request.quantity), BUY_REASON), PHASE_BUY_SENT, None
    )


def _waits(phase: str | None, reason: str) -> AdvanceResult:
    """Return an unchanged phase with the reason why its next leg is not claimed yet."""
    return AdvanceResult(None, phase, None, waiting=reason)


def _signal_gap(request: RoundtripRequest) -> str | None:
    """Return what this poll lacks to publish a signal, or None when it has everything."""
    if request.price is None:
        return "price"
    return None if request.allow_publish else "publisher"


async def _buy_gate(session: AsyncSession, request: RoundtripRequest) -> str | None:
    """Return why no buy may be considered now, whatever the account holds.

    Args:
        session: Reserved write transaction.
        request: Current poll.

    Returns:
        A short reason, or None when the account decides.
    """
    gap = _signal_gap(request)
    if gap is not None:
        return gap
    if not _buy_preconditions(request):
        return "config"
    if not await trading_enabled(session):
        return "trading-mode"
    if await halt_active(session, request.wallet_public_id, request.strategy_name):
        return "halt"
    return None


async def _buy_terms(
    repository: SQLAlchemyRepository, session: AsyncSession, request: RoundtripRequest
) -> _BuyTerms | str:
    """Return what the claim pins, or a short reason why the scope is not ready.

    The private read of the account comes last, so it is requested only when
    everything that Snapper knows itself already allows the buy.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        request: Current poll that passed the buy gate.

    Returns:
        The terms, or the reason to wait for a later poll.
    """
    spec = await active_spec(session, request)
    if spec is None:
        return "spec"
    limit_price = marketable_buy_limit(request, spec.tick_size)
    if limit_price is None:
        return "ask-price"
    revision = await loaded_revision(session, request.wallet_public_id, request.exchange)
    if revision is None:
        return "credential"
    if not await positive_cash_proof(session, request, revision, limit_price=limit_price):
        return "cash-proof"
    if not await _config_matches_request(repository, session, request):
        return "config"
    if not await _wallet_snapshot_usable(session, request.wallet_public_id):
        return _WALLET_UNREAD
    if not await require_buy_venue_read(session, request, revision, utc_now()):
        return _ACCOUNT_UNREAD
    blocked = await scope_block(session, request)
    if blocked is not None:
        return blocked
    if not fresh_venue_time(request.ask_source_at, utc_now()):
        return "price-stale"
    return _BuyTerms(spec.instrument_public_id, revision, limit_price)


async def _wallet_snapshot_usable(session: AsyncSession, wallet_public_id: str) -> bool:
    """Return whether the trader could reserve an order on the newest wallet snapshot.

    The admission of the buy checks this again, and its refusal is final. A failed
    or old snapshot is replaced within minutes, so the buy is not claimed before.

    Args:
        session: Reserved write transaction.
        wallet_public_id: Wallet that places the order.

    Returns:
        False while the last attempt to observe the wallet failed, is too old or
        can't be read.
    """
    try:
        await LiveWalletStore(session, canonical_wallet(wallet_public_id)).fresh_snapshot()
    except (KeyError, TypeError, ValueError):
        return False
    return True


def _buy_preconditions(request: RoundtripRequest) -> bool:
    """Return whether the configured scope may ever buy.

    Args:
        request: Current poll.

    Returns:
        True when the venue, quantity and cap are admissible.
    """
    if request.exchange != "kraken":
        return False
    try:
        oneshot_journal_amounts(request.quantity, request.cap)
    except ValueError:
        return False
    return Decimal(str(float(request.quantity))) == request.quantity


def _new_journal(
    request: RoundtripRequest,
    signal_public_id: str,
    revision: tuple[str, datetime],
    limit_price: float,
) -> OneshotRoundtripJournal:
    """Build an uncommitted buy claim.

    Args:
        request: Current poll.
        signal_public_id: Signal id committed with the claim.
        revision: Active credential public id and timestamp.
        limit_price: Venue-aligned ceiling for the BUY.

    Returns:
        The journal row to insert.

    Raises:
        ValueError: The quantity or cap cannot be stored in the journal.
    """
    quantity_text, cap_text = oneshot_journal_amounts(request.quantity, request.cap)
    return OneshotRoundtripJournal(
        strategy_name=request.strategy_name,
        phase=PHASE_BUY_SENT,
        exchange=request.exchange,
        instrument=request.instrument,
        wallet_public_id=request.wallet_public_id,
        operator_public_id=request.operator_public_id,
        quantity_text=quantity_text,
        max_order_base_qty_text=cap_text,
        buy_signal_public_id=signal_public_id,
        buy_deadline=request.now + BUY_DEADLINE,
        buy_limit_price=limit_price,
        buy_price_source_at=request.ask_source_at,
        credential_public_id=revision[0],
        credential_timestamp=revision[1],
        created_at=request.now,
        updated_at=request.now,
    )


def _new_signal(
    request: RoundtripRequest,
    identity: SignalIds,
    instrument_id: str,
    strength: float,
    reason: str,
) -> Signal:
    """Build the signal row committed with a claim.

    Args:
        request: Current poll.
        identity: Allocated signal identity.
        instrument_id: Resolved instrument public id.
        strength: Signal strength.
        reason: Signal reason.

    Returns:
        The signal row to insert.
    """
    return Signal(
        public_id=identity.public_id,
        instrument_public_id=instrument_id,
        wallet_public_id=request.wallet_public_id,
        operator_public_id=request.operator_public_id,
        fired_at=request.now,
        side="buy",
        strength=strength,
        reason=reason,
        strategy_name=request.strategy_name,
        price=request.price,
        session_id=identity.session_id,
        sequence_id=identity.sequence_id,
        timestamp=request.now,
    )


def _envelope(
    request: RoundtripRequest, identity: SignalIds, strength: float, reason: str
) -> PublishedSignal:
    """Build the envelope for a committed signal.

    Args:
        request: Current poll.
        identity: Allocated signal identity.
        strength: Signal strength.
        reason: Signal reason.

    Returns:
        The envelope to publish after commit.
    """
    return PublishedSignal(
        public_id=identity.public_id,
        session_id=identity.session_id,
        sequence_id=identity.sequence_id,
        side="buy",
        strength=strength,
        reason=reason,
        price=cast(float, request.price),
        fired_at=request.now,
        exchange=request.exchange,
        instrument=request.instrument,
        wallet_public_id=request.wallet_public_id,
        operator_public_id=request.operator_public_id,
        source_at=request.price_source_at or request.now,
        ask_source_at=request.ask_source_at if reason == BUY_REASON else None,
    )


async def _advance_buy_sent(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> AdvanceResult:
    """Observe the original buy until it fills or the deadline wins.

    Args:
        session: Reserved write transaction.
        row: Locked buy claim.
        request: Current poll.

    Returns:
        The next committed phase.
    """
    progress = await _fill_progress(session, row, row.buy_command_public_id, "buy")
    if progress == "ready" and request.now < row.buy_deadline:
        return await _commit_buy_filled(session, row, request)
    if progress == "ready":
        return await _commit_incident(session, row, request.now, "deadline")
    halted = not await trading_enabled(session) or await halt_active(
        session, row.wallet_public_id, row.strategy_name
    )
    if request.now >= row.buy_deadline or halted:
        reason = "deadline" if request.now >= row.buy_deadline else "halt"
        return await _commit_incident(session, row, request.now, reason)
    if progress != "waiting":
        return await _commit_incident(session, row, request.now, progress)
    return AdvanceResult(None, PHASE_BUY_SENT, None)


async def _commit_buy_filled(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> AdvanceResult:
    """Persist buy proof and the exit deadline.

    Args:
        session: Reserved write transaction.
        row: Locked buy claim.
        request: Current poll.

    Returns:
        The buy-filled phase after commit.
    """
    proof = await _buy_proof(session, row)
    if proof is None:
        return await _commit_incident(session, row, request.now, "partial-fill")
    identity, watermark = proof
    row.phase = PHASE_BUY_FILLED
    row.exit_deadline = request.now + EXIT_DEADLINE
    row.proven_long_text = row.quantity_text
    row.buy_execution_public_id = identity
    row.buy_checkpoint_watermark = watermark
    row.updated_at = request.now
    await _commit_session(session)
    return AdvanceResult(None, PHASE_BUY_FILLED, None)


async def _buy_proof(session: AsyncSession, row: OneshotRoundtripJournal) -> tuple[str, int] | None:
    """Read the execution identity and checkpoint watermark for a filled buy.

    Args:
        session: Reserved write transaction.
        row: Locked buy claim.

    Returns:
        The identity and watermark, or None when either part is missing.
    """
    command = await command_by_public_id(session, row.buy_command_public_id)
    if command is None:
        return None
    events = await _leg_events(session, row, command)
    identity = execution_identity([str(event.exec_id) for event in events if event.exec_id])
    checkpoint = await _one_checkpoint(session, row)
    if checkpoint is None or not consumed_watermark(
        checkpoint, [int(event.id) for event in events]
    ):
        return None
    return persisted_buy_proof(identity, checkpoint.last_venue_event_id)


async def _advance_buy_filled(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: RoundtripRequest,
) -> AdvanceResult:
    """Claim the flat exit while the original window and close proof hold.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked buy proof.
        request: Current poll.

    Returns:
        The committed flat envelope, an incident, or the reason to wait.
    """
    if row.exit_deadline is None or request.now >= row.exit_deadline:
        return await _commit_incident(session, row, request.now, "deadline")
    pinned = await _pin_status(repository, session, row)
    if pinned is not None:
        return await _commit_incident(session, row, request.now, pinned)
    instrument_id = await instrument_public_id(session, row.instrument, row.exchange)
    if instrument_id is None:
        return await _commit_incident(session, row, request.now, "spec")
    if not await _scope_is_current(session, row):
        return _waits(PHASE_BUY_FILLED, _CHECKPOINT_BEHIND)
    blocked = await _sell_block(session, row, request)
    if blocked is not None:
        return await _commit_incident(session, row, request.now, blocked)
    account = await _account_block(session, row)
    if account in VENUE_INCIDENTS:
        return await _commit_incident(session, row, request.now, account)
    waiting = account or _signal_gap(request)
    if waiting is not None:
        return _waits(PHASE_BUY_FILLED, waiting)
    if not _request_matches_row(request, row):
        return await _commit_incident(session, row, request.now, "retarget")
    ids = request.signal_ids()
    scoped = _scope_request(row, request)
    row.phase = PHASE_SELL_SENT
    row.sell_signal_public_id = ids.public_id
    row.updated_at = request.now
    session.add(_new_signal(scoped, ids, instrument_id, 0.0, FLAT_REASON))
    try:
        await _commit_session(session)
    except RoundtripClaimLostError:
        return _IDLE
    return AdvanceResult(_envelope(scoped, ids, 0.0, FLAT_REASON), PHASE_SELL_SENT, None)


async def _account_block(session: AsyncSession, row: OneshotRoundtripJournal) -> str | None:
    """Return why the account does not prove the exit, or None when it does.

    Args:
        session: Reserved write transaction.
        row: Locked buy proof or sell claim.

    Returns:
        A recorded venue incident, or the reason to wait for a current read.
    """
    venue = await venue_evidence(session, row.id, row.buy_command_public_id, utc_now())
    if venue == "ready":
        return None
    return _ACCOUNT_UNREAD if venue == "waiting" else venue


async def _sell_block(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> str | None:
    """Return why a flat exit cannot be claimed.

    Args:
        session: Reserved write transaction.
        row: Locked buy proof.
        request: Current poll.

    Returns:
        An incident reason, or None when the exit can be claimed or can wait.
    """
    if not await trading_enabled(session) or await halt_active(
        session, row.wallet_public_id, row.strategy_name
    ):
        return "halt"
    if not await cash_close_allowed(session, row):
        return "cash-proof"
    if await _fill_progress(session, row, row.buy_command_public_id, "buy") != "ready":
        return "position"
    scoped = _scope_request(row, request)
    if await scope_has_foreign_live(session, scoped, row.buy_command_public_id):
        return "open-order"
    return None


async def _advance_sell_sent(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: RoundtripRequest,
) -> AdvanceResult:
    """Observe the current sell through the exit deadline.

    A sell that ended before Snapper sent it returns to the poll, which claims
    a new exit within the same deadline.

    Args:
        repository: Repository that owns the wallet fence.
        session: Reserved write transaction.
        row: Locked sell claim.
        request: Current poll.

    Returns:
        Success, an incident, or idle while the sell is still working or waits
        for another exit.
    """
    blocked = await _sell_observation_block(session, row, request)
    if blocked is not None:
        return await _commit_incident(session, row, request.now, blocked)
    if row.exit_deadline is None or request.now >= row.exit_deadline:
        return await _commit_incident(session, row, request.now, "deadline")
    if await _sell_succeeded(session, row):
        return await _finish_sell(session, row, request)
    progress = await _fill_progress(session, row, row.sell_command_public_id, "sell")
    buy_progress = await _fill_progress(session, row, row.buy_command_public_id, "buy", False)
    if progress in _UNSENT_RETRY_STATUSES and await _release_unsent_exit(
        repository, session, row, request.now
    ):
        return AdvanceResult(None, PHASE_BUY_FILLED, None)
    if progress not in {"waiting", "ready"}:
        return await _commit_incident(session, row, request.now, progress)
    if buy_progress not in {"waiting", "ready"}:
        return await _commit_incident(session, row, request.now, buy_progress)
    return AdvanceResult(None, PHASE_SELL_SENT, None)


async def _release_unsent_exit(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    now: datetime,
) -> bool:
    """Let another exit follow a sell that provably never left Snapper.

    The executor claims a send under the same wallet fence and never claims a
    command that has ended. So if there is no claim once this transaction holds
    the fence, nothing reached the venue and nothing will. Closing the
    reservation records that for good, and the refusal stops counting as an
    open order. A sell that was claimed for sending, that somebody cancelled,
    or whose refusal is final keeps its journal reference and ends as an
    incident.

    Args:
        repository: Repository that owns the wallet fence.
        session: Reserved write transaction.
        row: Locked sell claim whose command has ended.
        now: Transition time.

    Returns:
        Whether the exit went back to the poll.
    """
    command = await command_by_public_id(session, row.sell_command_public_id)
    if command is None or command.last_error in _FINAL_REFUSALS:
        return False
    await repository._acquire_execution_fence_lock(session, row.wallet_public_id)
    store = LiveWalletStore(session, canonical_wallet(row.wallet_public_id))
    client_id = command.client_order_id
    if await store.has_send_claim(client_id) or not await store.command_failed_before_send(
        client_id
    ):
        return False
    if await store.has_claimable_reservation(client_id):
        store.record_fact(client_id, "closed", {"basis": "never_sent"})
    logger.warning(
        "One-shot exit {} for {} was never sent and will be tried again: {}",
        client_id,
        row.strategy_name,
        command.last_error or command.status,
    )
    await _return_exit_to_poll(session, row, now)
    return True


async def _return_exit_to_poll(
    session: AsyncSession, row: OneshotRoundtripJournal, now: datetime
) -> None:
    """Commit the proven long as waiting for a new exit within the same deadline."""
    row.phase = PHASE_BUY_FILLED
    row.sell_signal_public_id = None
    row.sell_command_public_id = None
    row.updated_at = now
    await _commit_session(session)


async def _finish_sell(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> AdvanceResult:
    """Finish a flat exit only with its current private venue evidence."""
    venue = await venue_evidence(session, row.id, row.sell_command_public_id, utc_now())
    if venue in VENUE_INCIDENTS:
        return await _commit_incident(session, row, request.now, venue)
    if venue == "ready":
        return await _commit_success(session, row, request)
    return AdvanceResult(None, PHASE_SELL_SENT, None)


async def _sell_observation_block(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> str | None:
    """Return why a working sell must stop before its deadline.

    Args:
        session: Reserved write transaction.
        row: Locked sell claim.
        request: Current poll.

    Returns:
        An incident reason, or None while the original sell may keep working.
    """
    if not await trading_enabled(session) or await halt_active(
        session, row.wallet_public_id, row.strategy_name
    ):
        return "halt"
    if not await cash_close_allowed(session, row):
        return "cash-proof"
    scoped = _scope_request(row, request)
    if await scope_has_foreign_live(session, scoped, row.sell_command_public_id):
        return "open-order"
    return None


async def _sell_succeeded(session: AsyncSession, row: OneshotRoundtripJournal) -> bool:
    """Return whether the sell is complete, flat, and free of residual size.

    Args:
        session: Reserved write transaction.
        row: Locked sell claim.

    Returns:
        True when success evidence is complete.
    """
    if not await _scope_is_current(session, row):
        return False
    if await _fill_progress(session, row, row.sell_command_public_id, "sell") != "ready":
        return False
    if await _fill_progress(session, row, row.buy_command_public_id, "buy", False) != "ready":
        return False
    signed = await signed_execution_total(session, row)
    return signed == 0


async def _fill_progress(
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    command_public_id: str | None,
    side: str,
    check_position: bool = True,
) -> str:
    """Classify one leg's command, fills, position, and watermark.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.
        command_public_id: Command stored for the leg.
        side: Expected command side.
        check_position: When false, a filled buy stays ready after the exit
            flattens the checkpoint.

    Returns:
        ``ready``, ``waiting``, or an incident reason.
    """
    command = await command_by_public_id(session, command_public_id)
    if command_public_id is None or command is None:
        return "waiting"
    if not command_in_scope(command, row, side):
        return "quantity-mismatch"
    if command.status in BAD_COMMAND_STATUSES:
        return "cancelled" if command.status == "cancelled" else str(command.status)
    orders = await order_progress(session, command, stored_decimal(row.quantity_text))
    if orders not in {"waiting", "ready"}:
        return orders
    if command.status != "filled":
        return "waiting"
    if orders != "ready":
        return "waiting"
    return await _filled_progress(session, row, command, side, check_position)


async def _filled_progress(
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    command: TradeCommand,
    side: str,
    check_position: bool,
) -> str:
    """Classify a filled command against exact size and the checkpoint.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.
        command: Open filled command.
        side: Expected command side.
        check_position: Whether the checkpoint must still show this leg.

    Returns:
        ``ready``, ``waiting``, or an incident reason.
    """
    quote = quote_asset(row.instrument)
    if quote is None:
        return "spec"
    quantity = stored_decimal(row.quantity_text)
    events = await _leg_events(session, row, command)
    if not events:
        return "waiting"
    fees = native_fees_are_quote(events, row.instrument)
    if fees != "ready":
        return fees
    exact = fills_are_exact(
        await command_executions(session, command), quantity, quote, side, events
    )
    if exact != "ready":
        return exact
    deltas = fill_event_total(events, quantity)
    if deltas != "ready":
        return deltas
    checkpoint = await _one_checkpoint(session, row)
    if not consumed_watermark(checkpoint, [int(event.id) for event in events]):
        return "waiting"
    expected = Decimal(0) if side == "sell" else quantity
    if check_position and not _position_on(checkpoint, expected):
        if checkpoint is None:
            return "waiting"
        return "dust" if side == "sell" else "position"
    return "ready"


def _position_on(checkpoint: TradeProjectionCheckpoint | None, expected: Decimal) -> bool:
    """Return whether one checkpoint row has an exact flat or long position.

    Args:
        checkpoint: The checkpoint row already used for the fill watermark.
        expected: Required position.

    Returns:
        True when that row has the position and no open commands.
    """
    if checkpoint is None or checkpoint_reports_open(checkpoint):
        return False
    return projection_matches(position_decimal(checkpoint), expected)


async def _leg_events(
    session: AsyncSession, row: OneshotRoundtripJournal, command: TradeCommand
) -> list[VenueEvent]:
    """Return fill events matched to one leg the way the executor records them.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.
        command: Open command for the leg.

    Returns:
        Fill events for the wallet, shard, and client or command identity.
    """
    return await oneshot_leg_fill_events(
        session,
        row.wallet_public_id,
        _shard_key(row),
        command.client_order_id,
        command.public_id,
    )


async def _scope_is_current(session: AsyncSession, row: OneshotRoundtripJournal) -> bool:
    """Return whether the position checkpoint has consumed the whole scope.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.

    Returns:
        True when the same checkpoint row covers every venue event in scope.
    """
    checkpoint = await _one_checkpoint(session, row)
    newest = await oneshot_scope_venue_max_id(
        session, row.wallet_public_id, row.exchange, row.instrument
    )
    return scope_evidence_current(checkpoint, newest)


def _deadline_passed(row: OneshotRoundtripJournal, now: datetime, side: str) -> bool:
    """Return whether the leg deadline has passed.

    Args:
        row: Locked journal row.
        now: Time read immediately before the command insert.
        side: Command side.

    Returns:
        True when the buy or exit deadline is due.
    """
    if side == "buy":
        return now >= row.buy_deadline
    return row.exit_deadline is None or now >= row.exit_deadline


def _request_matches_row(request: RoundtripRequest, row: OneshotRoundtripJournal) -> bool:
    """Return whether a poll still names the journal's pinned scope.

    Args:
        request: Current poll.
        row: Locked journal row.

    Returns:
        True when every pinned scope field matches.
    """
    return (
        request.strategy_name == row.strategy_name
        and request.exchange == row.exchange
        and request.instrument == row.instrument
        and request.wallet_public_id == row.wallet_public_id
        and request.operator_public_id == row.operator_public_id
        and request.quantity == stored_decimal(row.quantity_text)
        and request.cap == stored_decimal(row.max_order_base_qty_text)
        and request.shard_key == _shard_key(row)
    )


def checkpoint_reports_open(checkpoint: TradeProjectionCheckpoint) -> bool:
    """Return whether a checkpoint still lists open commands.

    Args:
        checkpoint: Open projection row.

    Returns:
        True when the open-command list is not an empty list.
    """
    return checkpoint_reports_open_commands(checkpoint.open_command_ids)


async def _one_checkpoint(
    session: AsyncSession, row: OneshotRoundtripJournal
) -> TradeProjectionCheckpoint | None:
    """Return the single open checkpoint for the journal scope.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.

    Returns:
        The checkpoint, or None when it is absent or duplicated.
    """
    rows = await open_checkpoints(session, _shard_key(row), row.wallet_public_id)
    if len(rows) != 1:
        return None
    return rows[0]


def _shard_key(row: OneshotRoundtripJournal) -> str:
    """Return the canonical live shard key pinned by a journal row.

    Args:
        row: Journal row.

    Returns:
        The shard key.
    """
    return compute_shard_key(
        instrument=row.instrument,
        exchange=cast(OrderExchange, row.exchange),
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=row.wallet_public_id,
        strategy_tag=None,
    )


def _scope_request(row: OneshotRoundtripJournal, request: RoundtripRequest) -> RoundtripRequest:
    """Return a scope request pinned to the journal shard.

    Args:
        row: Locked journal row.
        request: Current poll.

    Returns:
        A request whose shard key is the journal shard.
    """
    return RoundtripRequest(
        strategy_name=row.strategy_name,
        exchange=row.exchange,
        instrument=row.instrument,
        wallet_public_id=row.wallet_public_id,
        operator_public_id=row.operator_public_id,
        quantity=stored_decimal(row.quantity_text),
        cap=stored_decimal(row.max_order_base_qty_text),
        price=request.price,
        now=request.now,
        allow_publish=request.allow_publish,
        signal_ids=request.signal_ids,
        shard_key=_shard_key(row),
        price_source_at=request.price_source_at,
        ask_price=request.ask_price,
        ask_source_at=request.ask_source_at,
    )


def _buy_claim_decision(
    row: OneshotRoundtripJournal, request: AdmissionRequest, locked_now: datetime
) -> str | None:
    """Return the buy decision when ``row`` is awaiting its buy command."""
    if row.phase != PHASE_BUY_SENT or not _same_scope(
        row, request, row.buy_signal_public_id, "buy"
    ):
        return None
    if row.buy_command_public_id is not None:
        return "ignore"
    if locked_now >= row.buy_deadline:
        return "deadline"
    return "buy" if _buy_signal(row, request) else "refuse_buy"


def _sell_claim_decision(
    row: OneshotRoundtripJournal, request: AdmissionRequest, locked_now: datetime
) -> str | None:
    """Return the sell decision when ``row`` is awaiting its flat exit command."""
    if row.phase != PHASE_SELL_SENT or not _same_scope(
        row, request, row.sell_signal_public_id, "buy"
    ):
        return None
    if row.sell_command_public_id is not None:
        return "ignore"
    if row.exit_deadline is None or locked_now >= row.exit_deadline:
        return "deadline"
    return "sell" if _sell_signal(row, request) else "refuse_sell"


def _admission_decision(
    row: OneshotRoundtripJournal, request: AdmissionRequest, locked_now: datetime
) -> str:
    """Classify a locked journal row against one signal.

    Args:
        row: Locked journal row.
        request: Routed signal.
        locked_now: UTC time read after the write lock was acquired.

    Returns:
        An admission action, an incident reason, or ``ignore``.
    """
    decision = _buy_claim_decision(row, request, locked_now) or _sell_claim_decision(
        row, request, locked_now
    )
    if decision in {"buy", "sell", "refuse_buy", "refuse_sell"} and request.cap != stored_decimal(
        row.max_order_base_qty_text
    ):
        return "cap-drift"
    return decision or "ignore"


def _buy_signal(row: OneshotRoundtripJournal, request: AdmissionRequest) -> bool:
    """Return whether the signal is the unmatched buy claim.

    Args:
        row: Locked journal row.
        request: Routed signal.

    Returns:
        True when phase, id, scope, and quantity match the buy.
    """
    return (
        row.phase == PHASE_BUY_SENT
        and request.command_side == "buy"
        and request.quantity == stored_decimal(row.quantity_text)
        and Decimal(str(request.strength)) == stored_decimal(row.quantity_text)
        and _same_scope(row, request, row.buy_signal_public_id, "buy")
    )


def _sell_signal(row: OneshotRoundtripJournal, request: AdmissionRequest) -> bool:
    """Return whether the signal is the unmatched flat exit.

    Args:
        row: Locked journal row.
        request: Routed signal.

    Returns:
        True when phase, id, scope, and quantity match the exit.
    """
    return (
        row.phase == PHASE_SELL_SENT
        and request.command_side == "sell"
        and request.quantity == stored_decimal(row.quantity_text)
        and Decimal.from_float(request.strength).is_zero()
        and request.leverage is None
        and request.reduce_only is False
        and _same_scope(row, request, row.sell_signal_public_id, "buy")
    )


def _same_scope(
    row: OneshotRoundtripJournal, request: AdmissionRequest, signal_public_id: str | None, side: str
) -> bool:
    """Return whether a signal matches the pinned claim identity and scope.

    Args:
        row: Locked journal row.
        request: Routed signal.
        signal_public_id: Signal id stored for the leg.
        side: Signal side stored for the leg.

    Returns:
        True when every pinned scope field and claim signal id matches.
    """
    return (
        request.signal_public_id == signal_public_id
        and request.side == side
        and request.origin == "live"
        and request.strategy_name == row.strategy_name
        and request.exchange == row.exchange
        and request.instrument == row.instrument
        and request.wallet_public_id == row.wallet_public_id
        and request.operator_public_id == row.operator_public_id
        and request.shard_key == _shard_key(row)
    )


def _require_owned(request: AdmissionRequest, row: OneshotRoundtripJournal) -> None:
    """Refuse a journal write for a shard this coordinator does not own.

    Args:
        request: Routed signal.
        row: Locked journal row.

    Raises:
        ShardOwnershipError: ``request.ownership`` does not own the shard.
    """
    if request.ownership is not None and not request.ownership.owns(_shard_key(row)):
        raise ShardOwnershipError(
            shard_key=_shard_key(row),
            instance_id=request.ownership.instance_id,
            instance_count=request.ownership.instance_count,
        )


async def _admit_buy(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: AdmissionRequest,
    locked_now: datetime,
) -> AdmissionResult:
    """Insert the buy command when the engine and scope are still flat.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked buy claim.
        request: Routed signal.
        locked_now: UTC time read after the write lock was acquired.

    Returns:
        The handled result, with a command id when the insert commits.
    """
    reason = await _buy_block(repository, session, row, replace(request, now=locked_now))
    if reason is not None:
        await _commit_incident(session, row, locked_now, reason)
        return _HANDLED
    return await _insert_admitted_command(repository, session, row, request, "buy")


async def _buy_block(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: AdmissionRequest,
) -> str | None:
    """Return why a matching buy cannot be admitted.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked buy claim.
        request: Routed signal.

    Returns:
        An incident reason, or None when the buy can be inserted.
    """
    halted = not await trading_enabled(session) or await halt_active(
        session, row.wallet_public_id, row.strategy_name
    )
    if halted:
        return "halt"
    pinned = await _pin_status(repository, session, row)
    if pinned is not None:
        return pinned
    if request.engine_in_flight or request.engine_pending is not None:
        return _ENGINE_BUSY
    if Decimal(str(request.engine_position_qty)) != 0:
        return "engine-position"
    if not fresh_venue_time(row.buy_price_source_at, request.now):
        return "price-stale"
    scope = replace(_admission_scope(row, request), ask_source_at=row.buy_price_source_at)
    revision = (row.credential_public_id, row.credential_timestamp)
    if not await positive_cash_proof(session, scope, revision, limit_price=row.buy_limit_price):
        return "cash-proof"
    return await scope_block(session, scope)


async def _admit_sell(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: AdmissionRequest,
    locked_now: datetime,
) -> AdmissionResult:
    """Insert the cash sell when close proof still matches the pinned long.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked sell claim.
        request: Routed signal.
        locked_now: UTC time read after the write lock was acquired.

    Returns:
        The handled result, with a command id when the insert commits.
    """
    if request.engine_in_flight or request.engine_pending is not None:
        return await _refuse_admitted_leg(session, row, "sell", _ENGINE_BUSY, locked_now)
    if not projection_matches(
        Decimal(str(request.engine_position_qty)), stored_decimal(row.quantity_text)
    ):
        await _commit_incident(session, row, locked_now, "engine-position")
        return _HANDLED
    pinned = await _pin_status(repository, session, row)
    if pinned is not None:
        await _commit_incident(session, row, locked_now, pinned)
        return _HANDLED
    if not await _scope_is_current(session, row):
        return await _refuse_admitted_leg(session, row, "sell", _CHECKPOINT_BEHIND, locked_now)
    blocked = await _sell_block(session, row, _roundtrip_from_admission(request))
    if blocked is not None:
        await _commit_incident(session, row, locked_now, blocked)
        return _HANDLED
    account = await _account_block(session, row)
    if account is not None:
        return await _refuse_admitted_leg(session, row, "sell", account, locked_now)
    return await _insert_admitted_command(repository, session, row, request, "sell")


def _roundtrip_from_admission(request: AdmissionRequest) -> RoundtripRequest:
    """Adapt an admission request to the close-proof scope.

    Args:
        request: Routed signal.

    Returns:
        A poll request carrying the same scope and clock.
    """
    return RoundtripRequest(
        strategy_name=request.strategy_name,
        exchange=request.exchange,
        instrument=request.instrument,
        wallet_public_id=request.wallet_public_id,
        operator_public_id=request.operator_public_id,
        quantity=request.quantity,
        cap=request.cap,
        price=request.reference_price,
        now=request.now,
        allow_publish=False,
        signal_ids=_unused_ids,
        shard_key=request.shard_key,
    )


def _unused_ids() -> SignalIds:
    """Fail closed if a proof check tries to allocate a signal.

    Returns:
        Nothing. This function always raises.

    Raises:
        RuntimeError: Signal allocation is not part of admission proof.
    """
    raise RuntimeError("admission proof must not allocate a signal")


def _admission_scope(row: OneshotRoundtripJournal, request: AdmissionRequest) -> RoundtripRequest:
    """Return the journal scope for an admission flatness check.

    Args:
        row: Locked journal row.
        request: Routed signal.

    Returns:
        A scope request pinned to the journal shard.
    """
    scoped = _roundtrip_from_admission(request)
    return _scope_request(row, scoped)


async def _verify_requested_exemptions(
    session: AsyncSession, order: LiveHaltOrder, exempted_caps: tuple[str, ...]
) -> None:
    """Re-verify every deferred strategy cap exemption under the journal write lock."""
    for cap in exempted_caps:
        await verify_reduction_exemption(session, order, LiveSubmitRefusalError(cap))


def _oneshot_cap_exemption(
    order: LiveHaltOrder, exempted_caps: tuple[str, ...], notional_exempt: object
) -> PendingCapExemption | None:
    """Build one combined pending cap exemption from strategy and notional caps."""
    caps = list(exempted_caps)
    if isinstance(notional_exempt, str):
        caps.append(notional_exempt)
    if not caps:
        return None
    return PendingCapExemption(order=order, caps=tuple(dict.fromkeys(caps)))


async def _insert_admitted_command(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    request: AdmissionRequest,
    side: str,
) -> AdmissionResult:
    """Insert a bounded BUY or market exit and store its id on the matching leg.

    Args:
        repository: Live notional settings and price evidence.
        session: Reserved write transaction.
        row: Locked journal row.
        request: Routed signal.
        side: Command side.

    Returns:
        The handled result with the client order id after commit.
    """
    locked_now = utc_now()
    reason = _admitted_leg_incident(row, side, locked_now)
    if reason is not None:
        await _commit_incident(session, row, locked_now, reason)
        return _HANDLED
    order_type = "limit" if side == "buy" else "market"
    price = row.buy_limit_price if side == "buy" else None
    quantity = float(request.quantity)
    instrument_id = await instrument_public_id(session, row.instrument, row.exchange)
    order = LiveHaltOrder(
        exchange=row.exchange,
        wallet_public_id=row.wallet_public_id,
        side=side,
        quantity=quantity,
        instrument_public_id=instrument_id,
        leverage=None,
        reduce_only=False,
    )
    reads = repository.within(session)
    try:
        await require_live_halt_admission(reads, order)
        await _verify_requested_exemptions(session, order, request.exempted_caps)
        notional_exempt = await require_live_notional_or_reduction(
            reads,
            LiveOrderTerms(row.exchange, instrument_id, order_type, quantity, price, side),
            order,
            session,
            defer_audit=True,
        )
    except LiveSubmitRefusalError as exc:
        if _interrupted_the_transaction(exc):
            return await _recover_interrupted_refusal(
                repository, session, request, exc.refusal_reason
            )
        return await _refuse_admitted_leg(session, row, side, exc.refusal_reason, utc_now())
    identity = request.identity_factory()
    reason = _admitted_leg_incident(row, side, utc_now())
    if reason is not None:
        await _commit_incident(session, row, locked_now, reason)
        return _HANDLED
    command: TradeCommandInsertRow = {
        "command_type": OrderCommandEnum.SUBMIT,
        "shard_key": _shard_key(row),
        "wallet_public_id": row.wallet_public_id,
        "operator_public_id": row.operator_public_id,
        "exchange": row.exchange,
        "instrument": row.instrument,
        "mode": "live",
        "strategy_id": ENGINE_BUY_ID if side == "buy" else ENGINE_SELL_ID,
        "client_order_id": identity.client_order_id,
        "venue_client_id": identity.client_order_id,
        "side": side,
        "order_type": order_type,
        "quantity": quantity,
        "price": price,
        "leverage": None,
        "reduce_only": False,
        "status": TradeCommandStatusEnum.CREATED,
        "created_at": identity.created_at,
        "correlation_id": identity.client_order_id,
        "session_id": identity.session_id,
        "sequence_id": identity.sequence_id,
        "timestamp": identity.created_at,
        "source_surface": "strategy",
        "signal_public_id": request.signal_public_id,
        "origin": "live",
        "submitted_notional_usd": request.submitted_notional_usd,
    }
    exemption = _oneshot_cap_exemption(order, request.exempted_caps, notional_exempt)
    admission = (
        wallet_command_admission(repository, command)
        if exemption is None
        else wallet_command_admission(repository, command, cap_exemption=exemption)
    )
    try:
        if admission is None:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        await repository._acquire_execution_fence_lock(session, row.wallet_public_id)
        async with session.begin_nested():
            await admission(session)
            await admit_live_create(session, command)
    except (LiveSubmitRefusalError, OrderResolutionRefusalError) as exc:
        if _interrupted_the_transaction(exc):
            return await _recover_interrupted_refusal(
                repository, session, request, exc.refusal_reason
            )
        return await _refuse_admitted_leg(session, row, side, exc.refusal_reason, utc_now())
    except IntegrityError as exc:
        await session.rollback()
        logger.error("One-shot round trip store failed: {}", type(exc).__name__)
        raise RoundtripStoreError(type(exc).__name__) from exc
    session.add(TradeCommand(**command, public_id=identity.command_public_id))
    if side == "buy":
        row.buy_command_public_id = identity.command_public_id
    else:
        row.sell_command_public_id = identity.command_public_id
    row.updated_at = request.now
    await _commit_session(session)
    return AdmissionResult(True, identity.client_order_id, identity.command_public_id)


def _interrupted_the_transaction(
    refusal: LiveSubmitRefusalError | OrderResolutionRefusalError,
) -> bool:
    """Return whether a timeout or a database error caused the refusal."""
    return isinstance(refusal.__cause__, (OSError, SQLAlchemyError))


async def _recover_interrupted_refusal(
    repository: SQLAlchemyRepository,
    session: AsyncSession,
    request: AdmissionRequest,
    reason: str,
) -> AdmissionResult:
    """Release the interrupted transaction before refusing the exact signal.

    A cancelled or failed database read can invalidate the connection while
    the session still holds its transaction. The new transaction only updates
    the journal if the original signal still owns an unclaimed leg.

    Args:
        repository: Repository that owns the journal.
        session: Admission transaction that was interrupted.
        request: Original routed signal and shard scope.
        reason: Stable refusal code of the interrupted check.

    Returns:
        The handled result without a command.
    """
    await session.rollback()
    await refuse_oneshot_signal(
        repository,
        SignalRefusal(
            strategy_name=request.strategy_name,
            signal_public_id=request.signal_public_id,
            wallet_public_id=request.wallet_public_id,
            exchange=request.exchange,
            instrument=request.instrument,
            shard_key=request.shard_key,
            reason=reason,
            ownership=request.ownership,
        ),
    )
    return _HANDLED


async def _refuse_admitted_leg(
    session: AsyncSession,
    row: OneshotRoundtripJournal,
    side: str,
    reason: str,
    now: datetime,
) -> AdmissionResult:
    """End the round trip on a refusal, or release the exit claim for another poll.

    The sell only closes the proven long. An unreadable halt latch, a
    reduction that is not provable yet, an unresolved order on the scope,
    wallet or account evidence that is stale or unreadable, a checkpoint that
    is behind, or an engine that still holds its previous order returns the
    journal to ``buy_filled``, so the next poll claims the exit again with
    fresh evidence until the exit deadline. Every other refusal, and any
    refusal of the buy, is an incident.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.
        side: Command side.
        reason: Stable refusal code.
        now: Current UTC timestamp for the journal write.

    Returns:
        The handled result after commit.
    """
    if side == "buy" or reason not in _EXIT_WAIT_REASONS:
        await _commit_incident(session, row, now, reason)
        return _HANDLED
    logger.warning("One-shot exit for {} waits for the next poll: {}", row.strategy_name, reason)
    await _return_exit_to_poll(session, row, now)
    return _HANDLED


def _admitted_leg_incident(row: OneshotRoundtripJournal, side: str, now: datetime) -> str | None:
    """Return a refusal when a reserved leg has aged past its deadline or quote."""
    if _deadline_passed(row, now, side):
        return "deadline"
    if side == "buy" and not fresh_venue_time(row.buy_price_source_at, now):
        return "price-stale"
    return None


def _quantity_value(value: object) -> Decimal | None:
    """Return a configured base quantity, or None when it is not admissible.

    Args:
        value: Raw ``params.quantity`` value.

    Returns:
        The decimal quantity when it is finite and in ``(0, 1]``.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    try:
        quantity = Decimal(str(value))
    except ArithmeticError:
        return None
    if not quantity.is_finite() or quantity <= 0 or quantity > 1:
        return None
    return quantity


def _pinned_fields(
    row: OneshotRoundtripJournal,
) -> tuple[str, str, str, str, str, Decimal, Decimal]:
    """Return the journal fields one enabled configuration must repeat.

    Args:
        row: Locked journal row.

    Returns:
        Name, wallet, operator, exchange, instrument, quantity, and cap.
    """
    return (
        row.strategy_name,
        row.wallet_public_id,
        row.operator_public_id,
        row.exchange,
        row.instrument,
        stored_decimal(row.quantity_text),
        stored_decimal(row.max_order_base_qty_text),
    )


def _request_fields(
    request: RoundtripRequest,
) -> tuple[str, str, str, str, str, Decimal, Decimal]:
    """Return the poll fields one enabled configuration must repeat.

    Args:
        request: Current poll.

    Returns:
        Name, wallet, operator, exchange, instrument, quantity, and cap.
    """
    return (
        request.strategy_name,
        request.wallet_public_id,
        request.operator_public_id,
        request.exchange,
        request.instrument,
        request.quantity,
        request.cap,
    )


def _parameters_match(
    parameters: StrategyProcessParameters,
    expected: tuple[str, str, str, str, str, Decimal, Decimal],
) -> bool:
    """Return whether live parameters repeat one pinned scope.

    Args:
        parameters: Validated live strategy parameters.
        expected: Name, wallet, operator, exchange, instrument, quantity, and cap.

    Returns:
        True when every pinned field matches, including the base quantity.
    """
    name, wallet, operator, exchange, instrument, quantity, cap = expected
    raw = None if parameters.params is None else parameters.params.get("quantity")
    parsed = _quantity_value(raw)
    if parsed is None or parameters.max_order_base_qty is None:
        return False
    return (
        parameters.name == name
        and parameters.wallet_public_id == wallet
        and parameters.operator_public_id == operator
        and str(parameters.exchange) == exchange
        and instrument in parameters.outputs
        and parsed == quantity
        and Decimal(str(parameters.max_order_base_qty)) == cap
    )


def _live_parameters(name: str, config: JsonObject) -> StrategyProcessParameters | None:
    """Return enabled live parameters, or None when the row cannot own a leg.

    Args:
        name: Persisted process name.
        config: Persisted process configuration.

    Returns:
        Validated parameters, or None when the row is disabled or not live.
    """
    if config.get("enabled") is not True or not isinstance(config.get("class"), str):
        return None
    try:
        return live_strategy_parameters(classify_process_config(name, config))
    except (StrategyScopeError, KeyError, TypeError, ValueError):
        return None


async def _resolve_pin_scope(
    repository: SQLAlchemyRepository,
    name: str,
    config: JsonObject,
    parameters: StrategyProcessParameters,
) -> StrategyProcessParameters:
    """Resolve label and default wallet references as at process launch."""
    if (
        parameters.wallet_public_id
        and not parameters.wallet_public_id.startswith("label:")
        and not parameters.operator_public_id.startswith("label:")
    ):
        return parameters
    scope = await resolve_classified_strategy_scope(
        repository,
        classification=classify_process_config(name, config),
        principal_operator_public_ids=None,
        allow_admin_lookup_without_operator=False,
        allow_unscoped_paper=False,
        require_operator_for_explicit_wallet=True,
    )
    return parameters.model_copy(
        update={
            "wallet_public_id": scope.wallet_public_id,
            "operator_public_id": scope.operator_public_id,
        }
    )


async def _enabled_named(
    repository: SQLAlchemyRepository, session: AsyncSession, strategy_name: str
) -> list[StrategyProcessParameters] | None:
    """Return enabled live parameters that use one strategy name.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        strategy_name: Strategy name pinned by the journal.

    Returns:
        The matching parameters, or None when the process rows cannot be read.
    """
    try:
        current = await load_current_process_configs(session)
    except ValueError:
        return None
    found: list[StrategyProcessParameters] = []
    for name, config in current.items():
        parameters = _live_parameters(name, config)
        if parameters is not None and parameters.name == strategy_name:
            try:
                found.append(await _resolve_pin_scope(repository, name, config, parameters))
            except ValueError:
                return None
    return found


async def _config_matches_request(
    repository: SQLAlchemyRepository, session: AsyncSession, request: RoundtripRequest
) -> bool:
    """Return whether exactly one enabled process matches the poll.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        request: Current poll.

    Returns:
        True when one enabled configuration repeats every pinned field.
    """
    named = await _enabled_named(repository, session, request.strategy_name)
    if named is None or len(named) != 1:
        return False
    return _parameters_match(named[0], _request_fields(request))


async def _pin_status(
    repository: SQLAlchemyRepository, session: AsyncSession, row: OneshotRoundtripJournal
) -> str | None:
    """Return why the pinned credential, cash proof, or configuration no longer holds.

    Args:
        repository: Repository for strategy scope resolution.
        session: Reserved write transaction.
        row: Locked journal row.

    Returns:
        ``credential``, ``cash-proof``, ``retarget``, ``halt``, or None when
        the committed scope is still the enabled scope.
    """
    witness = await loaded_revision(session, row.wallet_public_id, row.exchange)
    if witness != (row.credential_public_id, row.credential_timestamp):
        return "credential"
    if not await cash_close_allowed(session, row):
        return "cash-proof"
    named = await _enabled_named(repository, session, row.strategy_name)
    if named is None:
        return "halt"
    matches = [item for item in named if _parameters_match(item, _pinned_fields(row))]
    if len(matches) == 1 and len(named) == 1:
        return None
    if named:
        return "retarget"
    return "halt"


def _config_matches(config: JsonObject, row: OneshotRoundtripJournal) -> bool:
    """Return whether one persisted process config matches the journal pin.

    Args:
        config: Persisted process configuration.
        row: Locked journal row.

    Returns:
        True when the enabled live parameters match the pin.
    """
    parameters = _live_parameters(row.strategy_name, config)
    if parameters is None:
        return False
    return _parameters_match(parameters, _pinned_fields(row))


async def _commit_incident(
    session: AsyncSession, row: OneshotRoundtripJournal, now: datetime, reason: str
) -> AdvanceResult:
    """Commit a terminal incident without inserting a command.

    Args:
        session: Reserved write transaction.
        row: Locked journal row.
        now: Transition time.
        reason: Short incident reason.

    Returns:
        The done incident result when the commit succeeds.
    """
    row.phase = PHASE_DONE
    row.outcome = OUTCOME_INCIDENT
    row.incident_reason = reason[:256]
    row.updated_at = now
    result = _finished(row, now)
    await _commit_session(session)
    return result


def _finished(row: OneshotRoundtripJournal, now: datetime) -> AdvanceResult:
    """Describe a finished round trip and name an incident that may leave a position open.

    Args:
        row: Journal row in its terminal phase.
        now: Time of the poll.

    Returns:
        The outcome, with the incident's reason when the buy was admitted and
        the incident is recent.
    """
    exposed = (
        row.outcome == OUTCOME_INCIDENT
        and row.buy_command_public_id is not None
        and now - row.updated_at <= _INCIDENT_REPORT_WINDOW
    )
    return AdvanceResult(None, row.phase, row.outcome, row.incident_reason if exposed else None)


async def _commit_success(
    session: AsyncSession, row: OneshotRoundtripJournal, request: RoundtripRequest
) -> AdvanceResult:
    """Commit a successful flat round trip.

    Args:
        session: Reserved write transaction.
        row: Locked sell claim.
        request: Current poll.

    Returns:
        The done success result when the commit succeeds.
    """
    row.phase = PHASE_DONE
    row.outcome = OUTCOME_SUCCESS
    row.incident_reason = None
    row.updated_at = request.now
    await _commit_session(session)
    return AdvanceResult(None, PHASE_DONE, OUTCOME_SUCCESS)


def _claim_race(exc: IntegrityError) -> bool:
    """Return whether an integrity error is the strategy-name claim race.

    Args:
        exc: Integrity error from the claim commit.

    Returns:
        True when the unique strategy name lost the race.
    """
    message = str(getattr(exc, "orig", exc))
    return _CLAIM_RACE in message or _CLAIM_COLUMN in message


async def _commit_session(session: AsyncSession) -> None:
    """Commit the reserved transaction and fail closed on store errors.

    Args:
        session: Reserved write transaction.

    Raises:
        RoundtripClaimLostError: The unique strategy name was already claimed.
        RoundtripStoreError: Any other store error, after rollback.
    """
    try:
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if _claim_race(exc):
            raise RoundtripClaimLostError(type(exc).__name__) from exc
        logger.error("One-shot round trip store failed: {}", type(exc).__name__)
        raise RoundtripStoreError(type(exc).__name__) from exc
    except SQLAlchemyError as exc:
        await session.rollback()
        logger.error("One-shot round trip store failed: {}", type(exc).__name__)
        raise RoundtripStoreError(type(exc).__name__) from exc
