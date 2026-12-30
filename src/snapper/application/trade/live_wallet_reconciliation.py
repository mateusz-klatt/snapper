"""Observe a Kraken account, settle wallet reservations and place claimed orders."""

import asyncio
import json
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from contextlib import suppress
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from operator import itemgetter
from time import monotonic_ns
from typing import Literal
from uuid import UUID

import ccxt
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import WalletSendClaim
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import _require_current_protective_replacement
from snapper.application.trade.live_wallet_admission import claim_wallet_send_with_plan
from snapper.application.trade.live_wallet_admission import reserve_wallet_order
from snapper.application.trade.margin_residual_close import MarginResidualIncident
from snapper.application.trade.margin_residual_close import persist_margin_residual_incident
from snapper.application.trade.margin_residual_close import record_margin_residual_incident
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import OrderExecution
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_REFUSAL_CODES
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_VENUE_REJECTED
from snapper.core.live_margin_residual import MarginOpenPosition
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import SNAPSHOT_PAIR_GAP
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderReport
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.core.live_wallet_risk import ended_evidence
from snapper.data.live_halt_store import ended_executions
from snapper.data.live_wallet_inventory import OPERATOR_RELEASE_FACT
from snapper.data.live_wallet_inventory import wallet_limit_price
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_dispatch import DispatchRejectedError
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import is_usable_venue_order_id
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import KrakenOrderNotSentError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient

_VENUE_READ_TIMEOUT_S = 25
"""Bound on reading the account, or on looking up one order.

An account reading normally takes about a second. It takes longer when Kraken's
call counter is nearly full. If Kraken refuses one of its reads, it needs up to
about 20 seconds at the lowest level. A lookup of one order keeps the pause of
about three seconds between its two requests. Both can queue behind another
request.
"""

_REMEMBER_TIMEOUT_S = 5
"""Bound on storing a Kraken order ID right after the placement.

The answer of the placement waits for it, so it stays short. An account reading
that holds the wallet fence often outlasts it. That is harmless: the ID is kept
in memory and :meth:`KrakenWalletAdmission.refresh` stores it.
"""

_REMEMBER_RETRY_TIMEOUT_S = 2 * _VENUE_READ_TIMEOUT_S + 10
"""Bound on storing all kept Kraken order IDs at the start of a refresh.

It covers two fence holders in a row that each read the account for as long as
they may, so a busy fence alone can't fail it. All kept IDs share this one bound,
however many there are. The reconciliation cycle around a refresh allows 300
seconds, and the refresh waits for the same fence right afterwards anyway.
"""

_PROBE_SETTLEMENT_WAIT_S = 90

_LATE_ORDER_WINDOW = timedelta(minutes=10)
"""How long an order that Kraken didn't have is looked up again after its close, at least.

Every account reading in this time asks once more. A lost answer is rare, so the
extra reads don't matter for Kraken's limits.
"""

_LATE_ORDER_READINGS = 10
"""How many good account readings have to follow the close before the lookups end.

An answer often gets lost because Kraken is away. Time alone would then run out
before anybody could ask.
"""

_LATE_ORDER_LIMIT = timedelta(hours=24)
"""When the lookups of such an order end in any case."""


class WalletReleaseRefusedError(Exception):
    """An operator release cannot proceed on the current evidence."""


@dataclass(frozen=True)
class WalletSafetyIssue:
    """A credential mismatch, or one order that needs its owner.

    Without an order it is the credential mismatch. With an order, the venue ID
    of that order could not be stored, unless ``unsent`` is set. Then the order
    never left Snapper and its reservation could not be closed.
    """

    client_id: str | None = None
    unsent: bool = False


type _SubmitPhase = Literal[
    "wallet_fence_started",
    "wallet_fence_acquired",
    "account_read_started",
    "account_read_finished",
    "account_fence_acquired",
    "observation_finished",
    "claim_started",
    "claim_staged",
    "commit_started",
    "claim_committed",
    "client_order_call_started",
    "client_order_call_finished",
    "response_recording_started",
    "response_recording_finished",
]


@dataclass(slots=True)
class _SubmitTiming:
    """Monotonic checkpoints for one Spot wallet submission.

    The wallet fence interval includes opening its session and transaction.
    The account read includes recording venue order IDs, and the client call
    includes the client's local work around its Kraken request.
    """

    started_ns: int
    offsets_ms: dict[_SubmitPhase, int] = field(default_factory=dict)
    outcome: Literal["returned", "refused", "unclear", "cancelled", "raised"] = "raised"

    def mark(self, phase: _SubmitPhase) -> None:
        """Record the elapsed milliseconds at one submission checkpoint.

        Args:
            phase: Checkpoint reached by this attempt.
        """
        self.offsets_ms[phase] = (monotonic_ns() - self.started_ns) // 1_000_000

    @contextmanager
    def report(self, *, margin: bool, probe: bool) -> Iterator[None]:
        """Report the timing once the submission returns or propagates an error.

        Args:
            margin: Whether the request specified leverage.
            probe: Whether the caller submitted an operator probe.

        Yields:
            Control to the submission attempt.
        """
        try:
            yield
        except asyncio.CancelledError:
            self.outcome = "cancelled"
            raise
        except (LiveSubmitRefusalError, DispatchRejectedError, OrderNotionalWireBoundError):
            self.outcome = "refused"
            raise
        except LiveWalletSubmitAlreadyStartedError:
            self.outcome = "unclear"
            raise
        finally:
            with suppress(Exception):
                self._log(margin=margin, probe=probe)

    def _log(self, *, margin: bool, probe: bool) -> None:
        """Log one attempt with only checkpoint offsets and outcome labels."""
        logger.info(
            "Kraken Spot submit timing {}",
            json.dumps(
                {
                    "outcome": self.outcome,
                    "margin": margin,
                    "probe": probe,
                    "total_ms": (monotonic_ns() - self.started_ns) // 1_000_000,
                    "offsets_ms": self.offsets_ms,
                },
                separators=(",", ":"),
            ),
        )


@dataclass(frozen=True)
class KrakenWalletAdmission:
    """Guard one live wallet through the Kraken client that trades for it."""

    repository: SQLAlchemyRepository
    client: KrakenExchangeClient
    credential: CredentialVersion
    on_safety_issue: Callable[[WalletSafetyIssue], None] | None = None
    on_margin_residual_incident: Callable[[MarginResidualIncident], None] | None = None
    pending_order_ids: dict[str, str] = field(
        default_factory=dict, kw_only=True, repr=False, compare=False
    )
    """Venue IDs awaiting a successful ledger write, shared across executor refreshes."""
    dispatch_ttl_s: float = field(default=0.0, kw_only=True)
    """Highest age of a signaled order at its send claim. Zero sets no limit."""

    @property
    def _wallet_id(self) -> str:
        """Return the canonical wallet identity that names the fence."""
        return str(UUID(self.credential.wallet_public_id))

    async def submit(
        self, request: ExchangeOrderRequest, *, probe: bool = False
    ) -> ExchangeOrderSnapshot:
        """Claim and place one order, keeping its reservation on any unknown outcome.

        The request goes out with the claimed wire quantity and deadline. Only a
        definitive refusal, or a failure before the transport, closes the
        reservation here.

        Args:
            request: Prepared venue order, including its wallet and client identities.
            probe: Stage a probe reservation in the same transaction. A probe
                still needs an independently admitted live command and guard.

        Returns:
            The authenticated venue answer for the claimed order.
        """
        timing = _SubmitTiming(monotonic_ns())
        with timing.report(margin=request.leverage is not None, probe=probe):
            quantity = self.client.wallet_wire_quantity(request)
            try:
                if str(UUID(request.wallet_public_id)) != self._wallet_id:
                    raise ValueError("Live order wallet differs from the selected account")
                terms = WalletOrderTerms(
                    request.symbol,
                    request.side.value,
                    request.type.value,
                    quantity,
                    wallet_limit_price(request.type.value, request.price),
                    request.leverage,
                    request.reduce_only,
                    request.post_only,
                )
            except ValueError as exc:
                raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc
            send = WalletSendRequest(request.client_order_id, terms)
            claim = await self._claim(send, request.signaled_at, probe=probe, timing=timing)
            try:
                timing.outcome = "unclear"
                timing.mark("client_order_call_started")
                try:
                    placed = await self.client.create_order(
                        replace(
                            request,
                            amount=float(quantity),
                            venue_deadline=claim.deadline,
                            close_remaining_margin=claim.close_remaining_margin,
                        )
                    )
                finally:
                    timing.mark("client_order_call_finished")
            except (
                ccxt.BadRequest,
                ccxt.InvalidOrder,
                ccxt.InsufficientFunds,
                ccxt.PermissionDenied,
                ccxt.RateLimitExceeded,
                CircuitBreakerOpenError,
                KrakenOrderNotSentError,
                OrderLimitPriceUnconfirmedError,
                OrderNotionalWireBoundError,
            ) as exc:
                timing.outcome = "refused"
                await self._close_rejected(request.client_order_id)
                if self._is_below_min_venue_rejection(request, claim, exc):
                    incident = MarginResidualIncident(
                        wallet_public_id=self._wallet_id,
                        exchange="kraken",
                        instrument=request.symbol,
                        side="buy" if request.side.value == "buy" else "sell",
                        requested_quantity=str(quantity),
                        reason=LIVE_MARGIN_RESIDUAL_VENUE_REJECTED,
                        detail=str(exc)[:256] or LIVE_MARGIN_RESIDUAL_VENUE_REJECTED,
                        outcome="venue_rejected",
                        client_order_id=request.client_order_id,
                    )
                    control_id = await persist_margin_residual_incident(self.repository, incident)
                    self._signal_margin_residual_incident(
                        replace(incident, control_public_id=control_id)
                    )
                raise
            if placed.id:
                timing.mark("response_recording_started")
                try:
                    await self._remember_order(request.client_order_id, placed.id)
                finally:
                    timing.mark("response_recording_finished")
            if is_usable_venue_order_id(placed.id):
                timing.outcome = "returned"
            return placed

    async def refresh(self) -> None:
        """Snapshot the account, then ask Kraken about every order still in doubt.

        The questions run after the snapshot committed and without the fence, so
        a slow or failing lookup can neither block nor invalidate it. Order IDs
        that could not be stored at their placement are stored first. An order
        that closed as never accepted is asked for again for a while, because
        Kraken may show it only after it has filled or ended.

        The snapshot holds the wallet fence, and an order waits behind it. So
        the wait for room in Kraken's call counter comes before the fence.
        Orders ahead of this read in the queue for the fence may use that room.
        Then the fence is given back and the wait starts over.
        """
        await self._store_pending_order_ids()
        doubtful: dict[str, WalletSend] | None = None
        try:
            while doubtful is None:
                await self.client.wait_for_account_reading()
                doubtful = await self._observe_with_room()
        except Exception as exc:
            logger.warning("Kraken wallet snapshot unavailable: {}", exc)
            return
        for client_id, send in doubtful.items():
            try:
                await self._resolve_send(client_id, send)
            except Exception as exc:
                logger.warning("Kraken order {} stays reserved: {}", client_id, exc)

    async def _observe_with_room(self) -> dict[str, WalletSend] | None:
        """Snapshot the account unless an order needs the room in Kraken's call counter.

        Returns:
            The sends that are still in doubt, or None without a snapshot when
            the counter has no room for this one and for the reading of an order.
        """
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            if not self.client.has_room_for_account_reading():
                return None
            store = await self._open_current(session)
            snapshot = await self._observe(store)
            late = await store.never_accepted_since(await self._late_orders_since(store))
            doubtful = _doubtful_sends(late | await store.reservations(), snapshot)
            await session.commit()
            return doubtful

    @staticmethod
    async def _late_orders_since(store: LiveWalletStore) -> datetime:
        """Return since when an order must have closed to be looked up again."""
        now = datetime.now(UTC)
        reading = await store.nth_last_reading_at(_LATE_ORDER_READINGS)
        if reading is None:
            return now - _LATE_ORDER_LIMIT
        return max(min(reading, now - _LATE_ORDER_WINDOW), now - _LATE_ORDER_LIMIT)

    async def close_unsent(self, client_id: str) -> bool:
        """Release an order that was never claimed for sending, without asking Kraken.

        Args:
            client_id: Client order ID of an order that nobody is about to send.

        Returns:
            Whether the order provably never left and never can.
        """
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            store = await self._open_current(session)
            unsent = await store.close_unsent(client_id)
            await session.commit()
            return unsent

    async def reconcile_probe(self, client_id: str) -> bool:
        """Try to settle a probe order and report whether it still uses capacity.

        Args:
            client_id: Client order ID assigned by this probe.

        Returns:
            Whether the reservation has closed.
        """
        await self.refresh()
        async with self.repository.session() as session:
            store = LiveWalletStore(session, self._wallet_id)
            reservation = (await store.reservations()).get(client_id)
            if reservation is None or reservation.terminal is None:
                return reservation is None
            earliest = reservation.terminal.received_at + await store.settlement_delay()
        remaining = (earliest - datetime.now(UTC)).total_seconds()
        if remaining > _PROBE_SETTLEMENT_WAIT_S:
            return False
        await asyncio.sleep(max(0, remaining))
        await self.refresh()
        await asyncio.sleep(SNAPSHOT_PAIR_GAP.total_seconds())
        await self.refresh()
        async with self.repository.session() as session:
            return client_id not in await LiveWalletStore(session, self._wallet_id).reservations()

    async def release(
        self,
        session: AsyncSession,
        client_id: str,
        *,
        account_lost: bool = False,
        dry_run: bool = False,
    ) -> JsonObject:
        """Stage the operator's release of one reservation that cannot settle by itself.

        The caller holds the wallet fence, authorizes the operator and commits
        the audit row in the same transaction. Kraken is read here, and any
        failed read refuses the release.

        Args:
            session: Fenced wallet transaction.
            client_id: Client order ID of the stuck reservation.
            account_lost: The operator's explicit statement that the Kraken
                account of this order is unreachable. It is required for an
                order of another account and refused for any other order,
                because nothing can be verified there.
            dry_run: Leave newly observed terminal evidence uncommitted.

        Returns:
            What Kraken reported about the order at the moment of release.

        Raises:
            WalletReleaseRefusedError: If the reservation is not releasable yet.
        """
        try:
            store = await self._open_current(session)
        except WalletCredentialChangedError as exc:
            raise WalletReleaseRefusedError(str(exc)) from exc
        fact_name = "closed"
        reservation = (await store.reservations()).get(client_id)
        if reservation is None:
            reservation = await store.releasable_late_unusable(client_id)
            if reservation is None:
                raise WalletReleaseRefusedError("no such unreleased reservation in this wallet")
            fact_name = OPERATOR_RELEASE_FACT
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            account_id = await self.client.read_wallet_account_id()
            elsewhere = reservation.send is not None and reservation.send.account_id != account_id
            report = None if elsewhere else await self.client.read_wallet_order_report(client_id)
        if elsewhere and not account_lost:
            raise WalletReleaseRefusedError("the order was sent to another Kraken account")
        if account_lost and not elsewhere:
            raise WalletReleaseRefusedError("the order does not belong to another Kraken account")
        if report is not None and report.working:
            raise WalletReleaseRefusedError("Kraken still shows the order open")
        if report is not None and self._record_terminal(store, reservation, report):
            await store.record_venue_order(client_id, report.exchange_id)
            if not dry_run:
                await session.commit()
            raise WalletReleaseRefusedError("the settlement delay of this order has not passed")
        return await self._release_after_delay(
            store, reservation, report, elsewhere, fact_name=fact_name
        )

    @staticmethod
    async def _release_after_delay(
        store: LiveWalletStore,
        reservation: WalletReservation,
        report: WalletOrderReport | None,
        elsewhere: bool,
        *,
        fact_name: str = "closed",
    ) -> JsonObject:
        """Close the reservation once its deadline and last report are old enough."""
        cutoff = datetime.now(UTC) - await store.settlement_delay()
        boundaries = (
            reservation.send.deadline if reservation.send is not None else None,
            reservation.terminal.received_at if reservation.terminal is not None else None,
            reservation.unusable_report_at,
        )
        if any(boundary is not None and boundary > cutoff for boundary in boundaries):
            raise WalletReleaseRefusedError("the settlement delay of this order has not passed")
        evidence: JsonObject = {
            "basis": "operator",
            "venue": "account_unreachable" if elsewhere else "absent",
        }
        if report is not None:
            filled = None if report.filled is None else str(report.filled)
            evidence |= {"venue": "terminal", "exchange_id": report.exchange_id, "filled": filled}
        store.record_fact(reservation.client_id, fact_name, evidence)
        return evidence

    async def _open_current(self, session: AsyncSession) -> LiveWalletStore:
        """Bind venue writes to the still-current client revision under the wallet fence."""
        try:
            return await LiveWalletStore.open(session, self._wallet_id, credential=self.credential)
        except WalletCredentialChangedError:
            self._signal(WalletSafetyIssue())
            raise

    def _signal(self, issue: WalletSafetyIssue) -> None:
        """Hand off an alert without ever changing the trading outcome."""
        if self.on_safety_issue is not None:
            try:
                self.on_safety_issue(issue)
            except Exception:
                logger.exception("Could not schedule live wallet safety alert")

    def _signal_margin_residual_incident(self, incident: MarginResidualIncident) -> None:
        """Hand off a below-minimum margin close incident page without altering execution."""
        if self.on_margin_residual_incident is not None:
            try:
                self.on_margin_residual_incident(incident)
            except Exception:
                logger.exception("Could not schedule below-minimum margin close incident alert")

    @staticmethod
    def _is_below_min_venue_rejection(
        request: ExchangeOrderRequest,
        claim: WalletSendClaim,
        error: Exception,
    ) -> bool:
        """Identify venue rejections that leave a below-minimum margin position unclosed."""
        if claim.close_remaining_margin:
            return True
        return (
            request.reduce_only
            and request.leverage is not None
            and "order minimum not met" in str(error).lower()
        )

    async def _claim(
        self,
        send: WalletSendRequest,
        signaled_at: datetime | None,
        *,
        probe: bool,
        timing: _SubmitTiming,
    ) -> WalletSendClaim:
        """Commit a fresh snapshot and, when the order fits, its once-only send claim."""
        incident_to_signal: MarginResidualIncident | None = None
        try:
            timing.mark("wallet_fence_started")
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                timing.mark("wallet_fence_acquired")
                store = await self._open_current(session)
                if await store.has_send_claim(send.client_id):
                    raise LiveWalletSubmitAlreadyStartedError(send.client_id)
                await self._require_open_for_claim(store, send, probe=probe)
                snapshot = await self._observe(store, timing=timing)
                try:
                    timing.mark("claim_started")
                    self._require_in_time(send.client_id, signaled_at)
                    try:
                        async with session.begin_nested():
                            if probe:
                                await reserve_wallet_order(self.repository, store, send, snapshot)
                                await session.flush()
                            claim = await self._claim_observed(store, send, snapshot)
                        timing.mark("claim_staged")
                    except LiveSubmitRefusalError as exc:
                        if exc.refusal_reason in LIVE_MARGIN_RESIDUAL_REFUSAL_CODES:
                            raw_incident = MarginResidualIncident(
                                wallet_public_id=self._wallet_id,
                                exchange="kraken",
                                instrument=send.terms.instrument,
                                side="buy" if send.terms.side == "buy" else "sell",
                                requested_quantity=str(send.terms.quantity),
                                reason=exc.refusal_reason,
                                detail=exc.detail or exc.refusal_reason,
                                outcome="refused",
                                client_order_id=send.client_id,
                            )
                            control_row = record_margin_residual_incident(session, raw_incident)
                            incident_to_signal = replace(
                                raw_incident, control_public_id=control_row.public_id
                            )
                        raise
                finally:
                    timing.mark("commit_started")
                    await session.commit()
                timing.mark("claim_committed")
                return claim
        except (
            DispatchGuardUnavailableError,
            DispatchRejectedError,
            LiveSubmitRefusalError,
            LiveWalletSubmitAlreadyStartedError,
        ):
            if incident_to_signal is not None:
                self._signal_margin_residual_incident(incident_to_signal)
            raise
        except WalletCredentialChangedError as exc:
            raise LiveSubmitRefusalError(str(exc)) from exc
        except Exception as exc:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE) from exc

    def _require_in_time(self, client_id: str, signaled_at: datetime | None) -> None:
        """Refuse an order whose dispatch TTL ended while it waited for the account read.

        The executor checks the age before it asks for the claim. The wait for
        the wallet fence and the read itself can outlast what is left of it.
        """
        if self.dispatch_ttl_s <= 0 or signaled_at is None:
            return
        age_s = (datetime.now(UTC) - signaled_at).total_seconds()
        if age_s > self.dispatch_ttl_s:
            logger.warning(
                "Order {} is not sent: {:.1f}s old after the account read, its limit is {:.1f}s",
                client_id,
                age_s,
                self.dispatch_ttl_s,
            )
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)

    @staticmethod
    async def _require_open_for_claim(
        store: LiveWalletStore, send: WalletSendRequest, *, probe: bool
    ) -> None:
        """Deny closed, unreserved or locally failed unsent orders before venue reads."""
        client_id = send.client_id
        if probe:
            if await store.has_closed_fact(client_id):
                raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
            return
        if not await store.has_claimable_reservation(client_id):
            if send.terms.reduce_only:
                await _require_current_protective_replacement(store, client_id)
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        if await store.command_failed_before_send(client_id):
            store.record_fact(client_id, "closed", {"basis": "never_sent"})
            await store.session.commit()
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)

    def _supports_below_min_margin_close(self) -> bool:
        """Require inseparable OpenPositions reader and volume=0 wire capability before claim."""
        return (
            callable(getattr(self.client, "read_wallet_margin_positions", None))
            and getattr(self.client, "supports_below_min_margin_volume_zero", False) is True
        )

    async def _claim_observed(
        self, store: LiveWalletStore, send: WalletSendRequest, snapshot: WalletSnapshot
    ) -> WalletSendClaim:
        """Stage the claim under a live trading mode read in the same transaction."""
        claim = await claim_wallet_send_with_plan(
            self.repository,
            store,
            send,
            snapshot,
            venue_volume_zero_supported=self._supports_below_min_margin_close(),
        )
        mode = await store.setting("live_trading_mode")
        if mode not in {"enabled", "halted", "reduce_only"}:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        if mode != "enabled":
            raise LiveSubmitRefusalError("live_trading_mode_blocks_submit")
        return claim

    async def _observe(
        self, store: LiveWalletStore, *, timing: _SubmitTiming | None = None
    ) -> WalletSnapshot:
        """Record one attempt to read the account and move reservations it confirms.

        A failed or partial read is recorded as a failed attempt, which also
        breaks the sequence of consecutive snapshots. An attempt interrupted by
        a crash leaves no record. That is safe, because both snapshots of a pair
        were still complete and requested late enough.
        """
        requested_at = datetime.now(UTC)
        try:
            if timing is not None:
                timing.mark("account_read_started")
            try:
                async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
                    snapshot = await self._read_account(store, requested_at)
            finally:
                if timing is not None:
                    timing.mark("account_read_finished")
            await self.repository._acquire_execution_fence_lock(store.session, snapshot.account_id)
            if timing is not None:
                timing.mark("account_fence_acquired")
            await store.require_sole_account(snapshot.account_id)
            await store.require_resolved_account(snapshot.account_id)
        except Exception:
            store.record_snapshot(requested_at, None)
            await store.session.commit()
            raise
        previous = await self._previous_unspent_snapshot(store)
        if not snapshot.can_confirm(previous):
            previous = None
        snapshot = replace(snapshot, spent=await self._settle(store, snapshot, previous))
        store.record_snapshot(requested_at, snapshot)
        await store.session.flush()
        if timing is not None:
            timing.mark("observation_finished")
        return snapshot

    async def _read_account(self, store: LiveWalletStore, requested_at: datetime) -> WalletSnapshot:
        """Read open orders before positions, so a fill in between counts twice, not never.

        The order IDs are stored at once, so they survive a later failed read.
        They are stored in ascending client order ID, because an ID that shows
        up late takes the lock of its order. The reads follow each other without
        a pause, because an order waits for them.
        """
        with self.client.account_reading():
            account_id = await self.client.read_wallet_account_id()
            orders = await self.client.read_wallet_working_orders()
            await self._store_venue_orders(store, orders)
            spot = await self.client.read_wallet_spot_totals()
            margin, margin_positions = await self._read_margin_exposure()
        evidence = WalletEvidence(
            spot.held,
            margin,
            orders.readable,
            spot.unresolved,
            orders.unreadable,
            margin_positions,
        )
        answered_at = max(requested_at, datetime.now(UTC))
        return WalletSnapshot(requested_at, account_id, evidence, answered_at=answered_at)

    async def _read_margin_exposure(
        self,
    ) -> tuple[dict[str, WalletMarginSize], tuple[MarginOpenPosition, ...] | None]:
        """Read gross margin sizes and per-position provenance when supported by the client."""
        read_positions = getattr(self.client, "read_wallet_margin_positions", None)
        if callable(read_positions):
            positions: tuple[MarginOpenPosition, ...] = await read_positions()
            return _aggregate_margin_sizes(positions), positions
        return await self.client.read_wallet_margin_sizes(), None

    @staticmethod
    async def _store_venue_orders(store: LiveWalletStore, orders: WalletWorkingOrders) -> None:
        """Store the venue IDs of Snapper's open orders and name the unreadable ones."""
        named = [
            (item.client_id, item.exchange_id)
            for item in orders.readable
            if item.client_id is not None
        ]
        for client_id, exchange_id in sorted(named, key=itemgetter(0)):
            await store.record_venue_order(client_id, exchange_id)
        for foreign in orders.unreadable:
            logger.warning(
                "Kraken order {} on {} can't be read and blocks new exposure: {}",
                foreign.exchange_id,
                foreign.instrument or "an unknown pair",
                foreign.reason,
            )

    @staticmethod
    async def _previous_unspent_snapshot(store: LiveWalletStore) -> WalletSnapshot | None:
        """Read the previous observation, breaking the pair fail-closed if undecodable or spent."""
        try:
            previous = await store.last_snapshot()
        except (KeyError, TypeError, ValueError) as exc:
            logger.warning(
                "Ignoring undecodable prior wallet snapshot for {}: {}", store.wallet_id, exc
            )
            return None
        return None if previous is None or previous.spent else previous

    @staticmethod
    async def _settle(
        store: LiveWalletStore, snapshot: WalletSnapshot, previous: WalletSnapshot | None
    ) -> bool:
        """Advance every reservation that this snapshot, or its command, resolves.

        At most one filled reservation closes, the one Kraken reported first
        among those whose positions agree. The others need further pairs. An
        order without a fill also needs an agreeing pair and does not spend
        it. A reservation settles or closes only when its durable fill
        events account for Kraken's report, see :func:`_close_withheld`.

        Args:
            store: Open wallet ledger.
            snapshot: The complete snapshot to apply.
            previous: The snapshot it can confirm, if there is one.

        Returns:
            Whether the snapshot closed a filled reservation and is spent.
        """
        delay = await store.settlement_delay()
        spent = False
        open_orders = {
            order.client_id for order in snapshot.evidence.orders if order.client_id is not None
        }
        for client_id, reservation in _oldest_report_first(await store.reservations()):
            if reservation.send is None:
                if client_id not in open_orders:
                    await store.retire_failed_command(reservation)
                continue
            fact = reservation.next_fact(previous, snapshot, delay)
            closes_fill = fact == "closed" and reservation.settled
            if fact is None or (closes_fill and spent):
                continue
            if await _close_withheld(store, client_id, reservation):
                continue
            spent = spent or closes_fill
            store.record_fact(client_id, fact, {"basis": "snapshot"})
        return spent

    async def _resolve_send(self, client_id: str, send: WalletSend) -> None:
        """Record Kraken's terminal report, or the proven absence of an expired send.

        An order whose absence was recorded before stays as it is while Kraken
        still doesn't have it. If Kraken reports it now, its ID closes a released
        order guard again, and the report is kept as evidence.
        """
        requested_at = datetime.now(UTC)
        async with asyncio.timeout(_VENUE_READ_TIMEOUT_S):
            report = await self.client.read_wallet_order_report(client_id)
        received_at = datetime.now(UTC)
        async with self.repository.live_wallet_writer(self._wallet_id) as session:
            store = await self._open_current(session)
            late = await store.never_accepted_since(requested_at - _LATE_ORDER_LIMIT)
            reservation = (late | await store.reservations()).get(client_id)
            if reservation is None or reservation.terminal is not None:
                return
            if report is None:
                if (
                    client_id in late
                    or requested_at < send.deadline + await store.settlement_delay()
                ):
                    return
                if reservation.accepted or await store.has_venue_order(client_id):
                    raise ValueError("Kraken accepted this order and no longer lists it")
                store.record_fact(client_id, "closed", {"basis": "never_accepted"})
                await session.commit()
                return
            await store.record_venue_order(client_id, report.exchange_id)
            self._record_terminal(store, reservation, report, received_at)
            await session.commit()
            if report.filled is None or report.filled > reservation.counted:
                raise ValueError("Kraken did not state a usable executed quantity")

    @staticmethod
    def _record_terminal(
        store: LiveWalletStore,
        reservation: WalletReservation,
        report: WalletOrderReport,
        received_at: datetime | None = None,
    ) -> bool:
        """Append the first report of each terminal evidence kind."""
        if reservation.terminal is not None or report.working:
            return False
        if report.filled is None or report.filled > reservation.counted:
            if reservation.unusable_report_at is not None:
                return False
            detail: JsonObject | None = (
                None if report.filled is None else {"filled": str(report.filled)}
            )
            store.record_fact(
                reservation.client_id, "unusable_report", detail, recorded_at=received_at
            )
            return True
        store.record_fact(
            reservation.client_id,
            "terminal",
            {"exchange_id": report.exchange_id, "filled": str(report.filled)},
            recorded_at=received_at,
        )
        return True

    async def _remember_order(self, client_id: str, exchange_id: str) -> None:
        """Store the order ID of a placed order without failing the placement.

        The next snapshot and the executor's own order row see the same ID. A
        failure here is no alert yet, because a running account reading often
        holds the fence for longer than this may wait. The ID is kept for the
        next refresh.
        """
        try:
            await self._store_order_ids({client_id: exchange_id}, _REMEMBER_TIMEOUT_S)
        except Exception as exc:
            logger.warning(
                "Kraken ID of order {} is not stored yet, the next refresh retries: {!r}",
                client_id,
                exc,
            )
            self.pending_order_ids[client_id] = exchange_id

    async def _store_order_ids(self, order_ids: dict[str, str], timeout_s: float) -> None:
        """Store Kraken order IDs in one fenced transaction, or none of them.

        The store opens without the credential on purpose. An ID has to be
        stored even after the credential changed.
        """
        async with (
            asyncio.timeout(timeout_s),
            self.repository.live_wallet_writer(self._wallet_id) as session,
        ):
            store = await LiveWalletStore.open(session, self._wallet_id)
            for client_id, exchange_id in sorted(order_ids.items()):
                await store.record_venue_order(client_id, exchange_id)
            await session.commit()

    async def _store_pending_order_ids(self) -> None:
        """Store the kept order IDs again, and alert about each one that still fails.

        This second attempt may wait longer than an account reading takes. If it
        fails too, an ID that another path stored in the meantime is forgotten
        without an alert. Every other ID stays kept and raises the alert, in
        every refresh until it is stored.
        """
        kept = dict(self.pending_order_ids)
        if not kept:
            return
        try:
            await self._store_order_ids(kept, _REMEMBER_RETRY_TIMEOUT_S)
        except Exception as exc:
            logger.warning("Cannot store the Kraken IDs of orders {}: {!r}", sorted(kept), exc)
            stored = await self._store_order_ids_individually(kept) if len(kept) > 1 else set()
            remaining = {cid: eid for cid, eid in kept.items() if cid not in stored}
            if remaining:
                stored |= await self._stored_order_ids(remaining)
        else:
            stored = set(kept)
        for client_id in kept:
            if client_id in stored:
                self.pending_order_ids.pop(client_id, None)
            else:
                self._signal(WalletSafetyIssue(client_id))

    async def _store_order_ids_individually(self, order_ids: dict[str, str]) -> set[str]:
        """Persist healthy entries one by one when a batch write hits a poison entry."""
        stored: set[str] = set()
        for client_id, exchange_id in sorted(order_ids.items()):
            try:
                await self._store_order_ids({client_id: exchange_id}, _REMEMBER_TIMEOUT_S)
            except Exception as exc:
                logger.warning(
                    "Cannot store the Kraken ID of order {} during fallback: {!r}",
                    client_id,
                    exc,
                )
            else:
                stored.add(client_id)
        return stored

    async def _stored_order_ids(self, order_ids: dict[str, str]) -> set[str]:
        """Read without the fence which orders have nothing left to store.

        The facts are append-only, so a committed ID stays. If this read fails,
        no order counts as stored.
        """
        try:
            async with (
                asyncio.timeout(_REMEMBER_TIMEOUT_S),
                self.repository.session() as session,
            ):
                store = LiveWalletStore(session, self._wallet_id)
                return {
                    client_id
                    for client_id in order_ids
                    if await store.venue_order_recorded(client_id)
                }
        except Exception as exc:
            logger.warning("Cannot read which Kraken order IDs are stored: {!r}", exc)
            return set()

    async def _close_rejected(self, client_id: str) -> None:
        """Close a claimed send after a definitive refusal. Failure leaves it reserved."""
        try:
            async with self.repository.live_wallet_writer(self._wallet_id) as session:
                store = await self._open_current(session)
                store.record_fact(client_id, "closed", {"basis": "rejected"})
                await session.commit()
        except Exception as exc:
            logger.warning("Cannot close rejected live wallet order: {}", exc)


async def _close_withheld(
    store: LiveWalletStore, client_id: str, reservation: WalletReservation
) -> bool:
    """Keep a reservation unsettled while its durable executions do not match Kraken's report.

    Agreeing balances only show that the account stopped moving. A settled
    reservation counts only Kraken's reported execution towards exposure, and
    a closed one claims nothing, so it may settle and close only once its
    identified fills and any stated cumulative account for the executed
    quantity Kraken reported. A contradiction keeps the full claim, and the
    live halt pager reports it at once under the latch.
    """
    terminal = reservation.terminal
    assert terminal is not None, "only a reported reservation reaches its close"
    ended = await ended_executions(store.session, store.wallet_id, [client_id])
    execution = ended.get(client_id, OrderExecution(Decimal(0), None))
    verdict = ended_evidence(terminal, execution)
    if verdict == "accounted":
        return False
    logger.error(
        "Live order {} stays fully reserved: Kraken reported {} executed, its events state {} "
        "and its identified fills show {} ({})",
        client_id,
        terminal.filled,
        execution.cumulative,
        execution.executed,
        verdict,
    )
    return True


def _oldest_report_first(
    reservations: dict[str, WalletReservation],
) -> list[tuple[str, WalletReservation]]:
    """Order reservations by when Kraken reported them, so no fill waits forever."""
    latest = datetime.max.replace(tzinfo=UTC)
    return sorted(
        reservations.items(),
        key=lambda item: latest if item[1].terminal is None else item[1].terminal.received_at,
    )


def _aggregate_margin_sizes(
    positions: tuple[MarginOpenPosition, ...],
) -> dict[str, WalletMarginSize]:
    """Sum remaining long and short base units per pair from per-position records."""
    sizes: dict[str, WalletMarginSize] = {}
    for pos in positions:
        size = sizes.get(pos.instrument, WalletMarginSize())
        sizes[pos.instrument] = (
            replace(size, long=size.long + pos.remaining)
            if pos.side == "buy"
            else replace(size, short=size.short + pos.remaining)
        )
    return sizes


def _doubtful_sends(
    reservations: dict[str, WalletReservation], snapshot: WalletSnapshot
) -> dict[str, WalletSend]:
    """Select sent orders of this account that are neither open nor reported terminal."""
    working = {order.client_id for order in snapshot.evidence.orders}
    return {
        client_id: item.send
        for client_id, item in reservations.items()
        if item.send is not None
        and item.terminal is None
        and item.send.account_id == snapshot.account_id
        and client_id not in working
    }
