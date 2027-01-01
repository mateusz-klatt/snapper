"""Observe Kraken ledger postings for ``margin_ledger_replay`` accounts.

The pass reads TradeBalance and Ledgers through the caller-supplied client,
which must be the executor's existing Kraken client. It does not change
reconciliation verdicts. Evidence statuses are stored on the cursor row.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from contextlib import AbstractContextManager
from contextlib import nullcontext
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Protocol
from uuid import uuid7

import ccxt
from loguru import logger

from snapper.application.portfolio.margin_native_window import covers_quiet_band_start
from snapper.config.credentials import CredentialVersion
from snapper.data.repository_types import PortfolioReconciliationMethodConfigRow
from snapper.data.venue_ledger_store import VenueLedgerCursorRecord
from snapper.data.venue_ledger_store import VenueLedgerCursorWrite
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.data.venue_ledger_store import VenueLedgerPostingChangedError
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_CALL_COST
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PASS_BUDGET_POINTS
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_TRADE_BALANCE_CALL_COST
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerReadPausedError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerRequestTimeoutError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerCollectRequest
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerPageQuery
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerWindowOutcome
from snapper.infrastructure.exchanges.kraken_ledger import collect_native_ledger_window
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second
from snapper.infrastructure.exchanges.kraken_ledger import trade_balance_text

_KRAKEN_ACCOUNT_ID_CALL_COST = 1
_LEDGER_SETTLEMENT_DELAY_SECONDS = 60


def _now() -> datetime:
    """Sample the ledger observer's UTC clock."""
    return datetime.now(UTC)


class MarginLedgerRepository(Protocol):
    """Repository surface used by one margin-ledger observation pass."""

    async def get_active_portfolio_reconciliation_method_config(
        self,
        wallet_public_id: str,
        exchange: str,
        mode: str,
    ) -> PortfolioReconciliationMethodConfigRow | None:
        """Return the active reconciliation method, when one is configured.

        Args:
            wallet_public_id: Account wallet.
            exchange: Lowercase exchange name.
            mode: Account mode.

        Returns:
            The active method row, or ``None`` when the account has none.
        """
        ...

    async def get_venue_ledger_cursor(
        self,
        wallet_public_id: str,
        exchange: str,
        mode: str,
    ) -> VenueLedgerCursorRecord | None:
        """Return the stored ledger cursor for the account.

        Args:
            wallet_public_id: Account wallet.
            exchange: Lowercase exchange name.
            mode: Account mode.

        Returns:
            The cursor, or ``None`` before the first pass.
        """
        ...

    async def commit_venue_ledger_pass(
        self,
        entries: Sequence[VenueLedgerInsertRow],
        cursor: VenueLedgerCursorWrite,
    ) -> int:
        """Insert postings and save the cursor.

        Args:
            entries: Append-only postings from one pass.
            cursor: Cursor and evidence for that pass.

        Returns:
            How many postings were newly inserted.
        """
        ...


class KrakenLedgerReader(Protocol):
    """Private Kraken reads. Implementations must reuse the executor's client."""

    async def read_trade_balance(self) -> KrakenTradeBalance:
        """Read TradeBalance on the executor's Kraken client.

        Returns:
            Evidence fields from the private TradeBalance call.
        """
        ...

    async def read_wallet_account_id(self, *, queue: bool = True) -> str:
        """Return the account bound to the client's loaded key.

        Args:
            queue: Whether a cache miss may wait for the private REST lock.

        Returns:
            Kraken's internal account identifier.
        """
        ...

    async def read_venue_ledger_cursor_page(
        self, start: int, end: int, cursor: str | None = None
    ) -> KrakenLedgerCursorPage:
        """Read a page within the original exclusive start and inclusive end.

        Args:
            start: Exclusive Unix second at the start of the fixed window.
            end: Inclusive Unix second at the end of the fixed window.
            cursor: Prior continuation token, or None for the first page.

        Returns:
            Parsed ledger postings and the next token, if present.
        """
        ...


@dataclass(frozen=True)
class LedgerBoundaryMark:
    """Reconciliation boundary that floors the ledger backfill."""

    as_of: datetime
    source_watermark: int
    session_id: str
    sequence_id: int


@dataclass(frozen=True)
class MarginLedgerObservationRequest:
    """One account-observer pass for Kraken margin ledger evidence."""

    repository: MarginLedgerRepository
    client: KrakenLedgerReader
    wallet_public_id: str
    exchange: str
    mode: str
    boundary: LedgerBoundaryMark | None
    pass_started_at: datetime
    paused: bool
    pause_check: Callable[[], bool] | None = None
    credential_revision: CredentialVersion | None = None
    retry_timeout: Callable[[], Awaitable[bool]] | None = None
    retry_scope: Callable[[], AbstractContextManager[None]] = nullcontext
    clock: Callable[[], datetime] | None = None


@dataclass(frozen=True)
class MarginLedgerPass:
    """Reference to the committed receipt for one ledger observation.

    The window can be a continuation of an earlier pass. Its end describes
    the requested interval, even when a gap or backlog prevented coverage.
    """

    observation_id: str
    scope: VenueLedgerNativeScope
    window_end_second: int
    evidence_status: str | None
    pass_started_at: datetime
    observed_at: datetime


@dataclass(frozen=True)
class MarginLedgerContinuation:
    """The bound capture's quiet clocks, dispatch guard, and proof-gated write."""

    capture_completed_at: datetime
    quiet_since: datetime
    can_start: Callable[[], bool]
    commit: Callable[
        [Sequence[VenueLedgerInsertRow], VenueLedgerCursorWrite, MarginLedgerPass], Awaitable[bool]
    ]


@dataclass(frozen=True)
class _TradeRead:
    """TradeBalance evidence and the counter points it consumed."""

    points: int
    text: str | None
    observed_at: datetime | None


@dataclass(frozen=True)
class _WindowState:
    """A frozen window and its durable progress across observer passes."""

    start: int
    end: int
    logical_start: int
    resume_token: str | None = None
    seen_tokens: frozenset[str] = frozenset()


@dataclass(frozen=True)
class _ReadyPass:
    """A pass that may call Kraken."""

    cursor: VenueLedgerCursorRecord | None
    boundary: LedgerBoundaryMark
    scope: VenueLedgerNativeScope
    window: _WindowState


def earliest_margin_ledger_pass(completed_at: datetime) -> datetime:
    """Allow a new settled window to reach past the last account read.

    Args:
        completed_at: UTC completion time of the account capture.

    Returns:
        The capture time plus the settlement delay and one second to allow
        for the wire boundary being rounded down to a whole second.
    """
    return completed_at + timedelta(seconds=_LEDGER_SETTLEMENT_DELAY_SECONDS + 1)


async def run_kraken_margin_ledger_observation(
    request: MarginLedgerObservationRequest,
) -> MarginLedgerPass | None:
    """Ingest one budget-limited Kraken ledger window for a margin-ledger account.

    Args:
        request: Account scope, the executor's Kraken client, and pass clocks.

    Returns:
        The committed receipt reference, including any evidence failure, or
        ``None`` when the observer skipped the pass.
    """
    ready = await _ready_pass(request)
    if ready is None or _paused(request):
        return None
    try:
        trade = await _read_trade_balance(request)
    except PrivateRestBusyError, CircuitBreakerOpenError:
        return None
    spent = _KRAKEN_ACCOUNT_ID_CALL_COST + trade.points
    outcome = await _collect(request, ready.window, spent)
    try:
        receipt = await _persist(request, ready, trade, outcome, spent)
    except VenueLedgerPostingChangedError:
        outcome = replace(outcome, status="ledger_cursor_gap", entries=(), next_cursor=None)
        receipt = await _persist(request, ready, trade, outcome, spent)
    _log_outcome(request.exchange, outcome)
    return receipt


async def continue_kraken_margin_ledger_observation(
    request: MarginLedgerObservationRequest,
    first: MarginLedgerPass,
    capture: MarginLedgerContinuation,
) -> MarginLedgerPass | None:
    """Spend only the original pass's remaining points on a new settled window.

    Args:
        request: Original reader, deadline guard and pass clock.
        first: Terminal receipt just committed by the original observer.
        capture: Quiet-band bounds and guarded continuation writer.

    Returns:
        The independently proved closing receipt, or None if the first remains final.
    """
    ready = await _continuation_window(request, first, capture)
    if ready is None or not capture.can_start():
        return None
    started_at = (request.clock or _now)()
    if started_at <= first.pass_started_at or started_at < first.observed_at:
        return None
    assert ready.cursor is not None
    pass_request = replace(request, pass_started_at=started_at, retry_timeout=None)
    spent = ready.cursor.api_points_used
    with request.retry_scope():
        outcome = await _collect(pass_request, ready.window, spent)
    _log_outcome(request.exchange, outcome)
    if outcome.status != "ok" or not capture.can_start():
        return None
    trade = _TradeRead(0, ready.cursor.trade_balance_json, ready.cursor.trade_balance_observed_at)
    entries, write, receipt = _prepare_write(pass_request, ready, trade, outcome, spent)
    return receipt if await capture.commit(entries, write, receipt) else None


async def _continuation_window(
    request: MarginLedgerObservationRequest,
    first: MarginLedgerPass,
    capture: MarginLedgerContinuation,
) -> _ReadyPass | None:
    """Reload the exact committed predecessor and keep its last wire second."""
    cursor = await request.repository.get_venue_ledger_cursor(
        request.wallet_public_id, request.exchange, request.mode
    )
    if cursor is None or (
        cursor.observation_id,
        cursor.cursor_second,
        cursor.native_scope,
        cursor.evidence_status,
    ) != (first.observation_id, first.window_end_second, first.scope, None):
        return None
    if cursor.api_points_used + KRAKEN_LEDGER_CALL_COST > KRAKEN_LEDGER_PASS_BUDGET_POINTS:
        return None
    settled_end = ledger_unix_second(request.pass_started_at) - _LEDGER_SETTLEMENT_DELAY_SECONDS
    boundary = _resolved_boundary(cursor, request.boundary)
    assert boundary is not None
    window = _window_state(cursor, first.scope, ledger_unix_second(boundary.as_of), settled_end)
    window_end_at = datetime.fromtimestamp(window.end, UTC)
    if window_end_at < capture.capture_completed_at or not covers_quiet_band_start(
        window.start, capture.quiet_since, Decimal(_LEDGER_SETTLEMENT_DELAY_SECONDS)
    ):
        return None
    return _ReadyPass(cursor, boundary, first.scope, window)


async def _ready_pass(request: MarginLedgerObservationRequest) -> _ReadyPass | None:
    """Resolve identity and the frozen window before reading account evidence."""
    revision = _matching_revision(request)
    if revision is None:
        return None
    config = await request.repository.get_active_portfolio_reconciliation_method_config(
        request.wallet_public_id,
        request.exchange,
        request.mode,
    )
    if config is None or config["method"] != "margin_ledger_replay" or _paused(request):
        return None
    cursor = await request.repository.get_venue_ledger_cursor(
        request.wallet_public_id,
        request.exchange,
        request.mode,
    )
    if _permission_blocked(cursor, revision):
        logger.info("[{}] kraken margin ledger permission missing", request.exchange)
        return None
    boundary = _resolved_boundary(cursor, request.boundary)
    if boundary is None:
        logger.info(
            "[{}] kraken margin ledger skipped: no reconciliation boundary", request.exchange
        )
        return None
    boundary_second = ledger_unix_second(boundary.as_of)
    settled_end = ledger_unix_second(request.pass_started_at) - _LEDGER_SETTLEMENT_DELAY_SECONDS
    if settled_end < boundary_second or _waiting_for_frozen_window(cursor, revision, settled_end):
        return None
    scope = await _read_scope(request, revision)
    if scope is None:
        return None
    window = _window_state(cursor, scope, boundary_second, settled_end)
    if not window.logical_start <= window.end <= settled_end:
        logger.info(
            "[{}] kraken margin ledger skipped: window reaches the settlement delay",
            request.exchange,
        )
        return None
    return _ReadyPass(cursor, boundary, scope, window)


def _matching_revision(request: MarginLedgerObservationRequest) -> CredentialVersion | None:
    """Require the loaded credential to identify the requested live wallet."""
    revision = request.credential_revision
    if (
        revision is None
        or revision.wallet_public_id != request.wallet_public_id
        or revision.exchange != request.exchange
        or not revision.public_id
        or revision.timestamp.utcoffset() is None
        or request.mode != "live"
    ):
        return None
    return revision


def _paused(request: MarginLedgerObservationRequest) -> bool:
    """Give trading and other in-flight private REST work priority."""
    return request.paused or (request.pause_check is not None and request.pause_check())


async def _read_scope(
    request: MarginLedgerObservationRequest,
    revision: CredentialVersion,
) -> VenueLedgerNativeScope | None:
    """Resolve the account behind the exact client used for subsequent pages."""
    if _paused(request):
        return None
    try:
        account_id = await request.client.read_wallet_account_id(queue=False)
    except PrivateRestBusyError, CircuitBreakerOpenError:
        return None
    except Exception as exc:
        logger.warning(
            "[{}] kraken ledger account identity unavailable ({})",
            request.exchange,
            type(exc).__name__,
        )
        return None
    if not account_id.strip():
        return None
    return VenueLedgerNativeScope(account_id, revision.public_id, revision.timestamp)


def _window_state(
    cursor: VenueLedgerCursorRecord | None,
    scope: VenueLedgerNativeScope,
    boundary_second: int,
    settled_end: int,
) -> _WindowState:
    """Resume the same scope or restart coverage from the original anchor.

    Kraken excludes the lower bound. Read one extra second to include the
    entire last logical second, then exclude the overfetch from postings.
    """
    logical_start = boundary_second
    end = settled_end
    if cursor is not None:
        if cursor.native_scope == scope:
            resume = cursor.native_resume
            if resume is not None and resume.scope == scope:
                return _WindowState(
                    resume.start_second,
                    resume.end_second,
                    resume.logical_start_second,
                    resume.next_token,
                    frozenset(resume.seen_tokens),
                )
            if cursor.cursor_second is not None:
                logical_start = cursor.cursor_second
        elif cursor.native_scope is None and cursor.window_end is not None:
            end = cursor.window_end
    return _WindowState(max(0, logical_start - 1), end, logical_start)


def _permission_blocked(
    cursor: VenueLedgerCursorRecord | None, revision: CredentialVersion
) -> bool:
    """Keep the denial latched for the denied revision or a legacy unscoped cursor."""
    if cursor is None or cursor.evidence_status != "ledger_permission_missing":
        return False
    scope = cursor.native_scope
    return scope is None or _scope_matches_revision(scope, revision)


def _scope_matches_revision(scope: VenueLedgerNativeScope, revision: CredentialVersion) -> bool:
    """Check the stored scope against the loaded credential metadata."""
    return (
        scope.credential_public_id == revision.public_id
        and scope.credential_timestamp == revision.timestamp
    )


def _waiting_for_frozen_window(
    cursor: VenueLedgerCursorRecord | None,
    revision: CredentialVersion,
    settled_end: int,
) -> bool:
    """Defer a known continuation that extends into the settlement delay."""
    if cursor is None:
        return False
    resume = cursor.native_resume
    if resume is not None and _scope_matches_revision(resume.scope, revision):
        return settled_end < resume.end_second
    return (
        cursor.native_scope is None
        and cursor.window_end is not None
        and settled_end < cursor.window_end
    )


def _resolved_boundary(
    cursor: VenueLedgerCursorRecord | None,
    boundary: LedgerBoundaryMark | None,
) -> LedgerBoundaryMark | None:
    """Prefer the original recorded reconciliation boundary."""
    if cursor is None:
        return boundary
    return LedgerBoundaryMark(
        cursor.boundary_as_of,
        cursor.boundary_watermark,
        cursor.boundary_session_id,
        cursor.boundary_sequence_id,
    )


async def _read_trade_balance(request: MarginLedgerObservationRequest) -> _TradeRead:
    """Read TradeBalance evidence; only venue-attempted failures spend a point."""
    try:
        balance = await request.client.read_trade_balance()
    except PrivateRestBusyError, CircuitBreakerOpenError:
        raise
    except KrakenLedgerPermissionMissingError:
        logger.warning("[{}] kraken trade balance permission missing", request.exchange)
        return _TradeRead(KRAKEN_TRADE_BALANCE_CALL_COST, None, None)
    except Exception as exc:
        logger.warning("[{}] kraken trade balance read failed: {}", request.exchange, exc)
        return _TradeRead(KRAKEN_TRADE_BALANCE_CALL_COST, None, None)
    return _TradeRead(
        KRAKEN_TRADE_BALANCE_CALL_COST,
        trade_balance_text(balance),
        (request.clock or _now)(),
    )


async def _collect(
    request: MarginLedgerObservationRequest,
    window: _WindowState,
    spent: int,
) -> NativeLedgerWindowOutcome:
    """Page Ledgers with the counter points left after account and balance reads."""

    async def fetch_page(query: NativeLedgerPageQuery) -> KrakenLedgerCursorPage:
        if _paused(request):
            raise KrakenLedgerReadPausedError
        try:
            return await request.client.read_venue_ledger_cursor_page(
                query.start,
                query.end,
                query.cursor,
            )
        except (PrivateRestBusyError, CircuitBreakerOpenError) as exc:
            raise KrakenLedgerReadPausedError from exc
        except ccxt.BadRequest as exc:
            raise ValueError("Kraken rejected the ledger page request") from exc
        except ccxt.RequestTimeout as exc:
            raise KrakenLedgerRequestTimeoutError("Kraken ledger page timed out") from exc
        except ccxt.NetworkError as exc:
            raise TimeoutError("Kraken ledger page did not return") from exc

    return await collect_native_ledger_window(
        NativeLedgerCollectRequest(
            start=window.start,
            end=window.end,
            budget_points=KRAKEN_LEDGER_PASS_BUDGET_POINTS - spent,
            call_cost=KRAKEN_LEDGER_CALL_COST,
            cursor=window.resume_token,
            seen_cursors=window.seen_tokens,
            retry_timeout=request.retry_timeout,
            retry_scope=request.retry_scope,
            clock=request.clock,
        ),
        fetch_page,
    )


async def _persist(
    request: MarginLedgerObservationRequest,
    ready: _ReadyPass,
    trade: _TradeRead,
    outcome: NativeLedgerWindowOutcome,
    spent: int,
) -> MarginLedgerPass:
    """Store the validated postings and receipt atomically with the checkpoint."""
    entries, write, receipt = _prepare_write(request, ready, trade, outcome, spent)
    await request.repository.commit_venue_ledger_pass(entries, write)
    return receipt


def _prepare_write(
    request: MarginLedgerObservationRequest,
    ready: _ReadyPass,
    trade: _TradeRead,
    outcome: NativeLedgerWindowOutcome,
    spent: int,
) -> tuple[list[VenueLedgerInsertRow], VenueLedgerCursorWrite, MarginLedgerPass]:
    """Project collector evidence and the expected predecessor into one atomic write."""
    observation_id = str(uuid7())
    observed_at = (request.clock or _now)()
    window = ready.window
    entries = tuple(
        entry for entry in outcome.entries if entry.ledger_second >= window.logical_start
    )
    cursor_second, cursor_ids = _progress_cursor(ready, outcome, entries)
    status = None if outcome.status == "ok" else outcome.status
    previous_id = ready.cursor.observation_id if ready.cursor is not None else None
    return (
        _entry_rows(request, entries, observed_at, observation_id),
        VenueLedgerCursorWrite(
            wallet_public_id=request.wallet_public_id,
            exchange=request.exchange,
            mode=request.mode,
            cursor_second=cursor_second,
            cursor_ids=cursor_ids,
            window_start=None,
            window_end=None,
            next_ofs=None,
            expected_count=None,
            window_cursor_second=None,
            window_cursor_ids=None,
            boundary_as_of=ready.boundary.as_of,
            boundary_watermark=ready.boundary.source_watermark,
            boundary_session_id=ready.boundary.session_id,
            boundary_sequence_id=ready.boundary.sequence_id,
            evidence_status=status,
            reported_count=None,
            ingested_count=len(entries) if status is None else 0,
            pass_started_at=request.pass_started_at,
            observed_at=observed_at,
            observation_id=observation_id,
            trade_balance_json=trade.text,
            trade_balance_observed_at=trade.observed_at,
            api_points_used=spent + outcome.points_used,
            window_read=VenueLedgerNativeWindowRead(
                start_second=window.start,
                end_second=window.end,
                logical_start_second=window.logical_start,
                completed_at=observed_at,
                scope=ready.scope,
                resume_token=window.resume_token,
                next_token=outcome.next_cursor,
                previous_observation_id=previous_id if window.resume_token is not None else None,
                expected_previous_observation_id=previous_id,
                seen_tokens=_seen_tokens(window, outcome),
                pages=tuple(
                    VenueLedgerNativePageRead(
                        requested_cursor=read.query.cursor,
                        next_cursor=read.page.next_cursor,
                        requested_at=read.requested_at,
                        completed_at=read.completed_at,
                        entries=_entry_rows(
                            request, read.page.entries, observed_at, observation_id
                        ),
                    )
                    for read in outcome.pages
                ),
            ),
        ),
        MarginLedgerPass(
            observation_id=observation_id,
            scope=ready.scope,
            window_end_second=window.end,
            evidence_status=status,
            pass_started_at=request.pass_started_at,
            observed_at=observed_at,
        ),
    )


def _progress_cursor(
    ready: _ReadyPass,
    outcome: NativeLedgerWindowOutcome,
    entries: tuple[KrakenLedgerEntry, ...],
) -> tuple[int | None, tuple[str, ...]]:
    """Advance coverage only after a terminal page, and only for this scope."""
    if outcome.status == "ok":
        end = ready.window.end
        return end, tuple(
            sorted(entry.venue_ledger_id for entry in entries if entry.ledger_second == end)
        )
    if ready.cursor is not None and ready.cursor.native_scope == ready.scope:
        return ready.cursor.cursor_second, ready.cursor.cursor_ids
    return None, ()


def _seen_tokens(window: _WindowState, outcome: NativeLedgerWindowOutcome) -> tuple[str, ...]:
    """Retain the tokens needed to detect loops across pass and process restarts."""
    if outcome.status == "ledger_cursor_gap":
        return ()
    received = {
        read.page.next_cursor for read in outcome.pages if read.page.next_cursor is not None
    }
    return tuple(sorted(window.seen_tokens | received))


def _entry_rows(
    request: MarginLedgerObservationRequest,
    entries: tuple[KrakenLedgerEntry, ...],
    observed_at: datetime,
    observation_id: str,
) -> list[VenueLedgerInsertRow]:
    """Project parsed entries into append-only insert rows."""
    return [
        {
            "wallet_public_id": request.wallet_public_id,
            "exchange": request.exchange,
            "mode": request.mode,
            "venue_ledger_id": entry.venue_ledger_id,
            "refid": entry.refid,
            "ledger_time_text": entry.ledger_time,
            "ledger_type": entry.ledger_type,
            "subtype": entry.subtype,
            "aclass": entry.aclass,
            "asset": entry.asset,
            "amount_text": entry.amount,
            "fee_text": entry.fee,
            "balance_text": entry.balance,
            "observed_at": observed_at,
            "observation_id": observation_id,
        }
        for entry in entries
    ]


def _log_outcome(exchange: str, outcome: NativeLedgerWindowOutcome) -> None:
    """Log the result without exposing venue IDs or pagination tokens."""
    if outcome.status == "ok":
        logger.info(
            "[{}] kraken margin ledger window drained in {} pages over {} calls",
            exchange,
            len(outcome.pages),
            outcome.calls,
        )
        return
    logger.warning(
        "[{}] kraken margin ledger status {} entries={}",
        exchange,
        outcome.status,
        len(outcome.entries),
    )
