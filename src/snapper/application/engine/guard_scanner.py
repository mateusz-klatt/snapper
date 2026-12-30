"""Periodic guard scanner for the paired-execution arming barrier.

DB-only liveness loop that self-heals paired-execution groups the live
``_on_signal`` arming path could not finish:

- breaks ``assembling`` groups whose ``assembly_deadline`` has passed (a sibling
  leg never registered) — such a group never armed, so its leg commands were
  held by the outbox gate and never dispatched: no fills, nothing to flatten;
- retries arming ``assembling`` groups that are already complete but did not arm
  live (e.g. the coordinator that registered the last leg crashed before its CAS);
- breaks ``armed`` groups whose ``fill_deadline`` passed without every leg fully
  filling, or that have a leg in a terminal-without-fill state (a venue reject /
  cancel / expire projected onto the leg by the live terminal hook) — so a group
  whose sibling can never complete stops holding the filled sibling exposed
  (the guard breaks and halts the group, then flattens the exposure);
- cancels this coordinator's owned held ``created`` commands and terminalizes its
  owned legs for any ``broken`` group, so a sibling-broken group's held commands
  never linger and never dispatch;
- projects a durable halt for every active ``broken`` / ``compensating``
  group that carries REAL EXPOSURE (a leg with a non-zero ``filled_signed_qty`` or
  ``compensating`` status), and mirrors it into this coordinator's owned in-memory
  shard halts so ``_on_signal`` fast-rejects a NEW group on the same pair scope.
  Assembly-timeout breaks carry no exposure (no fills) and are NOT halted, so the
  pair stays free to re-assemble on the next tick rather than wedging forever.

Cross-coordinator: the group-break / arm CAS and the durable halt insert are global
and dedup-safe (any coordinator may win — the halt's active-unique
``(wallet, strategy, group_key)`` scope admits one); shard-local side effects
(command cancel, leg terminalize, ``halt_shard`` mirror) run ONLY for legs this
coordinator owns, and run for EVERY active ``broken`` group (not only groups this
scanner just broke), so a CAS-loser still cleans up its own legs on a later scan.
Scoped to ``simultaneous`` policy; ``sequential_handoff`` (ParlayCascade) is out of
scope here. FILLED legs in a broken ARMED group are compensated by the live
fill and flatten paths, and the exposure halt is active when a leg carries
``filled_signed_qty``.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Literal
from uuid import uuid7

import zmq
from loguru import logger

from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.risk.models import RiskEvaluator
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.application.trade.live_cap_exemption import pending_exemption_for
from snapper.application.trade.live_cap_exemption import require_live_notional_or_reduction
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.margin_residual_close import (
    persist_margin_residual_refusal_if_applicable,
)
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.trade_service import TradeService
from snapper.core.live_halt_risk import LIVE_HALT_RETRYABLE_CODES
from snapper.core.live_halt_risk import LIVE_REDUCTION_UNPROVEN_CODES
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.paired_execution import PAIRED_HALT_REASON_PREFIX
from snapper.core.paired_execution import paired_halt_reason
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import PairedExecutionGroupStatusEnum
from snapper.core.types import PairedExecutionLegStatusEnum
from snapper.core.types import PairedExecutionPolicyEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.live_halt_store import stopped_by_live_halt
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.paired_leg_history import paired_leg_open_since
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PairedExecutionGroupRow
from snapper.data.repository_types import PairedExecutionHaltInsertRow
from snapper.data.repository_types import PairedExecutionLegRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker

_GROUP_BROKEN_REASON = "paired-execution group broken"
_LEG_TERMINAL_NO_FILL_STATUSES = frozenset(
    {
        PairedExecutionLegStatusEnum.REJECTED.value,
        PairedExecutionLegStatusEnum.CANCELLED.value,
        PairedExecutionLegStatusEnum.EXPIRED.value,
    }
)
_ARMED_FILL_TIMEOUT_REASON = "fill timeout"
_ARMED_LEG_TERMINAL_REASON = "leg terminal before fill"
_QTY_EPSILON = 1e-12
_GROUP_ALWAYS_HALTED_STATUSES = frozenset(
    {
        PairedExecutionGroupStatusEnum.COMPENSATING.value,
        PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
    }
)
_LIVE_COMMAND_STATUSES = frozenset(
    {
        TradeCommandStatusEnum.DISPATCHED.value,
        TradeCommandStatusEnum.DIRECT_DISPATCHED.value,
        TradeCommandStatusEnum.ACCEPTED.value,
        TradeCommandStatusEnum.PARTIALLY_FILLED.value,
    }
)
_LEG_CANCEL_ELIGIBLE_STATUSES = frozenset(
    {
        PairedExecutionLegStatusEnum.PENDING.value,
        PairedExecutionLegStatusEnum.ARMED.value,
        PairedExecutionLegStatusEnum.WORKING.value,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
    }
)
_LEG_FLATTEN_ELIGIBLE_STATUSES = frozenset(
    {
        PairedExecutionLegStatusEnum.FILLED.value,
        PairedExecutionLegStatusEnum.CANCELLED.value,
        PairedExecutionLegStatusEnum.EXPIRED.value,
        PairedExecutionLegStatusEnum.REJECTED.value,
    }
)
_COMMAND_TERMINAL_TO_LEG_STATUS: dict[str, str] = {
    TradeCommandStatusEnum.CANCELLED.value: PairedExecutionLegStatusEnum.CANCELLED.value,
    TradeCommandStatusEnum.EXPIRED.value: PairedExecutionLegStatusEnum.EXPIRED.value,
    TradeCommandStatusEnum.REJECTED.value: PairedExecutionLegStatusEnum.REJECTED.value,
    TradeCommandStatusEnum.FAILED.value: PairedExecutionLegStatusEnum.REJECTED.value,
}
"""No-more-fills command terminals projected onto a stuck cancel-eligible leg.

``filled`` is deliberately absent: fill reprojection owns fills, and
flipping a leg terminal without its fill accounting would corrupt
exposure math. ``created`` (held rows) belongs to the broken sweep.
"""


_UNPROVEN_FLATTEN_PATIENCE: Final[timedelta] = timedelta(minutes=20)
"""Wait for a flatten's reduction evidence, longer than the halt's settlement window."""

_LIMITED_WAIT_CODES: Final[frozenset[str]] = LIVE_REDUCTION_UNPROVEN_CODES | {
    LIVE_WALLET_EXPOSURE_UNVERIFIABLE
}
"""Refusals for missing evidence that may arrive with the next account read."""

_WAITING_REPORT_DELAY: Final[timedelta] = timedelta(seconds=60)
"""Wait after which the owners hear that one leg of a pair is still open."""

_HANDOVER_REPORT_WINDOW: Final[timedelta] = timedelta(minutes=10)
"""Time during which each scan reports a leg handed to an operator.

The alert rule keeps one alert for 15 minutes, so the repeats only replace a
report that was lost, for example in a restart.
"""

_HANDED_OVER_REASON: Final[str] = "paired-compensation-handed-over"
_IN_FLIGHT_REASON: Final[str] = "paired-compensation-in-flight"


class PairedExecutionGuardScanner:
    """Periodic DB scanner that breaks stalled groups and retries arming.

    Attributes:
        repository: The SQL repository owning the paired-execution tables.
        ownership: Shard ownership used to scope shard-local side effects.
        trade_service: The in-memory trade service whose shard halts mirror
            durable paired-execution halts for the cheap ``_on_signal`` gate.
        interval_seconds: Seconds between scan cycles.
        publisher: Bus publisher for notices to the wallet's owners, or None
            when nobody can be told.
    """

    def __init__(
        self,
        repository: SQLAlchemyRepository,
        ownership: ShardOwnership,
        trade_service: TradeService,
        interval_seconds: float,
        outbox: OutboxDispatcher | None = None,
    ) -> None:
        """Initialize the scanner.

        Args:
            repository: The SQL repository owning the paired-execution tables.
            ownership: Shard ownership used to scope shard-local side effects.
            trade_service: The in-memory trade service whose owned shard halts
                mirror durable paired-execution halts.
            interval_seconds: Seconds between scan cycles.
            outbox: The durable-command outbox dispatcher, notified after a
                compensation command is emitted so it dispatches promptly
                (None in tests / no-SQL setups; the outbox poll loop still
                picks the command up on its next tick).
        """
        self._repo = repository
        self._ownership = ownership
        self._trade_service = trade_service
        self._interval = interval_seconds
        self._outbox = outbox
        self._tracker = SequenceTracker()
        self._running = False
        self.publisher: MessagePublisher | None = None

    async def run(self) -> None:
        """Run the guard scan loop until cancelled."""
        self._running = True
        logger.info(f"PairedExecutionGuardScanner started (interval={self._interval}s)")
        try:
            while True:
                await asyncio.sleep(self._interval)
                if not self._running:
                    break
                try:
                    await self._scan_cycle()
                except Exception as exc:
                    logger.warning(f"PairedExecutionGuardScanner cycle failed, will retry: {exc}")
        except asyncio.CancelledError:
            logger.info("PairedExecutionGuardScanner cancelled")
            raise
        finally:
            self._running = False

    def stop(self) -> None:
        """Signal the scan loop to stop after its current cycle."""
        self._running = False

    async def _scan_cycle(self, now: datetime | None = None) -> None:
        """Run one scan: assembling, armed, broken, compensating, halts, halt clears.

        The ``armed`` sweep runs AFTER ``assembling`` and BEFORE ``broken`` so a
        group broken this tick for a fill timeout or a terminal leg is cleaned up
        within the SAME cycle. ``compensating`` runs AFTER ``broken`` (so the held
        original commands are already cancelled) and BEFORE ``halts`` (so a group
        moved to ``compensating`` is halted the same cycle). ``halt clears`` runs
        LAST: a group completed this cycle by the armed / compensating sweeps is
        no longer listed by the halts sweep, so its scope's durable halt (if any)
        is cleared and the in-memory mirror released within the SAME cycle —
        while a scope still carrying an exposed group keeps its halt.

        Args:
            now: Scan wall-clock; defaults to ``datetime.now(UTC)`` in the
                run loop and is injectable for deterministic tests.
        """
        scan_at = now if now is not None else datetime.now(UTC)
        await self._sweep_assembling(scan_at)
        await self._sweep_armed(scan_at)
        await self._sweep_broken(scan_at)
        await self._sweep_compensating(scan_at)
        await self._sweep_halts(scan_at)
        await self._sweep_halt_clears(scan_at)

    async def _sweep_assembling(self, now: datetime) -> None:
        """Break expired assembling groups and retry arming complete ones."""
        assembling = await self._repo.list_current_paired_execution_groups(
            [PairedExecutionGroupStatusEnum.ASSEMBLING.value]
        )
        for group in assembling:
            if group["policy"] != PairedExecutionPolicyEnum.SIMULTANEOUS.value:
                continue
            if now > group["assembly_deadline"]:
                await self._break_group(group, now)
            else:
                await self._repo.try_arm_paired_execution_group_if_complete(
                    group["public_id"],
                    now,
                    self._tracker.session_id,
                    self._tracker.next_sequence("guard.arm"),
                )

    async def _break_group(self, group: PairedExecutionGroupRow, now: datetime) -> None:
        """CAS an expired assembling group to broken (dedup-safe across instances)."""
        await self._repo.cas_paired_execution_group_status(
            group["public_id"],
            PairedExecutionGroupStatusEnum.ASSEMBLING.value,
            PairedExecutionGroupStatusEnum.BROKEN.value,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.break"),
            updates={"failure_reason": "assembly timeout", "halted_at": now},
        )

    async def _sweep_armed(self, now: datetime) -> None:
        """Break armed groups that timed out filling or have a terminal leg.

        For each active ``armed`` ``simultaneous`` group, breaks it (``armed`` →
        ``broken``, dedup-safe CAS) when EITHER a leg went terminal without a
        full fill (a venue reject / cancel / expire projected onto the leg by the
        live terminal hook) OR the group's ``fill_deadline`` passed with at least
        one leg not fully ``filled``. A terminal leg is broken immediately (before
        the deadline) because one sibling can never complete, so holding the
        already-filled sibling exposed until the deadline is avoidable risk.
        Owned cancel-eligible legs are first checked against their command's
        durable status — a P2-4-folded venue terminal is projected onto the
        leg (:meth:`_project_durable_terminals_onto_legs`) so such a group
        breaks THIS cycle instead of sitting exposed until the deadline. The
        break only flips the group status + records the reason; cancelling
        live orders and flattening filled legs is handled by the compensation
        sweep (:meth:`_sweep_compensating`) — the same cycle's later
        ``broken`` / ``halt`` sweeps cancel owned held commands and (for an
        exposed break) project the durable halt.

        A HEALTHY armed group whose every leg is fully ``filled`` is the happy
        path: it is COMPLETED via the locked settled check, so a succeeded
        pair leaves every scanner listing instead of staying armed
        forever. The completion DAL re-reads the current leg set under the
        group lock and re-validates before marking it settled.
        """
        armed = await self._repo.list_current_paired_execution_groups(
            [PairedExecutionGroupStatusEnum.ARMED.value]
        )
        for group in armed:
            if group["policy"] != PairedExecutionPolicyEnum.SIMULTANEOUS.value:
                continue
            legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
            if await self._project_durable_terminals_onto_legs(legs, now):
                legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
            reason = self._armed_break_reason(group, legs, now)
            if reason is not None:
                await self._break_armed_group(group, now, reason)
            elif legs and all(
                leg["status"] == PairedExecutionLegStatusEnum.FILLED.value for leg in legs
            ):
                await self._try_complete_group(group, now)

    async def _project_durable_terminals_onto_legs(
        self, legs: list[PairedExecutionLegRow], now: datetime
    ) -> bool:
        """Terminalize owned non-terminal legs whose commands folded terminal.

        Armed-stage twin of the compensation sweep's durable-terminal
        backstop: since the P2-4 lifecycle fold, an original order's venue
        terminal can land on the COMMAND row while the live leg projection
        was missed (executor cancel/expire paths record durably without a
        terminal leg publish). Without this, an ARMED group with such a leg
        would sit exposed until ``fill_deadline`` — the armed break reason
        only reads LEG statuses. Projects each owned, cancel-eligible leg's
        durably-terminal command onto the leg so the same cycle's
        ``_armed_break_reason`` breaks the group immediately.

        Args:
            legs: The group's current leg rows.
            now: Scan-cycle bus time.

        Returns:
            True when at least one leg was terminalized (caller re-reads).
        """
        moved_any = False
        for leg in legs:
            if not self._ownership.owns(leg["shard_key"]):
                continue
            if leg["status"] not in _LEG_CANCEL_ELIGIBLE_STATUSES:
                continue
            command_public_id = leg["command_public_id"]
            if command_public_id is None:
                continue
            command_status = await self._repo.get_current_trade_command_status(command_public_id)
            if command_status in _LIVE_COMMAND_STATUSES:
                continue
            if await self._terminalize_leg_from_durable_command(leg, command_status, now):
                moved_any = True
        return moved_any

    def _armed_break_reason(
        self,
        group: PairedExecutionGroupRow,
        legs: list[PairedExecutionLegRow],
        now: datetime,
    ) -> str | None:
        """Return why an armed group must break, or ``None`` to leave it armed.

        A leg in a terminal-without-fill state (rejected / cancelled / expired)
        breaks the group at once. Otherwise the group breaks only once its
        ``fill_deadline`` has passed while at least one leg is not fully
        ``filled``. A complete set of fully filled legs (the success path) and a
        not-yet-expired group with all legs still working both stay armed. An
        empty leg set (corruption) carries no exposure and is left for the
        assembling-stage validation rather than broken here.
        """
        if not legs:
            return None
        if any(leg["status"] in _LEG_TERMINAL_NO_FILL_STATUSES for leg in legs):
            return _ARMED_LEG_TERMINAL_REASON
        if now > group["fill_deadline"] and not all(
            leg["status"] == PairedExecutionLegStatusEnum.FILLED.value for leg in legs
        ):
            return _ARMED_FILL_TIMEOUT_REASON
        return None

    async def _break_armed_group(
        self, group: PairedExecutionGroupRow, now: datetime, reason: str
    ) -> None:
        """CAS an armed group to broken with a failure reason (dedup-safe)."""
        await self._repo.cas_paired_execution_group_status(
            group["public_id"],
            PairedExecutionGroupStatusEnum.ARMED.value,
            PairedExecutionGroupStatusEnum.BROKEN.value,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.armed.break"),
            updates={"failure_reason": reason, "halted_at": now},
        )

    async def _sweep_broken(self, now: datetime) -> None:
        """Cancel owned held commands and terminalize owned never-dispatched legs.

        A PENDING leg is force-terminalized to ``cancelled`` ONLY when its
        original command was a HELD ``created`` row (the cancel CAS returned
        True) or it has no command — i.e. the order NEVER reached the venue.
        A PENDING leg whose command already dispatched is left PENDING: its
        venue order may still be live, so the compensation sweep cancels it at
        the venue and lets the venue terminal (or a fill) drive the leg status,
        rather than prematurely marking it ``cancelled`` (which would make a
        late fill invisible to the fill projection).

        Covers BOTH ``broken`` and ``compensating`` groups: once one coordinator
        moves a group to ``compensating`` for a live original on its shard, the
        held-command / never-dispatched-leg cleanup for a SIBLING coordinator's
        owned legs must still run, or a held-``created`` / no-command leg owned
        by that sibling would linger ``pending`` forever.
        """
        broken = await self._repo.list_current_paired_execution_groups(
            [
                PairedExecutionGroupStatusEnum.BROKEN.value,
                PairedExecutionGroupStatusEnum.COMPENSATING.value,
            ]
        )
        for group in broken:
            legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
            for leg in legs:
                if not self._ownership.owns(leg["shard_key"]):
                    continue
                command_public_id = leg["command_public_id"]
                cancelled_held = False
                if command_public_id is not None:
                    cancelled_held = await self._repo.cas_trade_command_status(
                        command_public_id,
                        TradeCommandStatusEnum.CREATED.value,
                        TradeCommandStatusEnum.CANCELLED.value,
                        now,
                        self._tracker.session_id,
                        self._tracker.next_sequence("guard.cancel"),
                        terminal_at=now,
                        last_error=_GROUP_BROKEN_REASON,
                    )
                never_dispatched = command_public_id is None or cancelled_held
                if leg["status"] == PairedExecutionLegStatusEnum.PENDING.value and never_dispatched:
                    await self._repo.cas_paired_execution_leg_status(
                        leg["public_id"],
                        PairedExecutionLegStatusEnum.PENDING.value,
                        PairedExecutionLegStatusEnum.CANCELLED.value,
                        now,
                        self._tracker.session_id,
                        self._tracker.next_sequence("guard.leg"),
                    )

    async def _sweep_compensating(self, now: datetime) -> None:
        """Cancel live originals and flatten terminal exposure.

        Each OWNED leg is routed by status: a non-terminal leg
        (:data:`_LEG_CANCEL_ELIGIBLE_STATUSES`) with a live original is cancelled
        at the venue (:meth:`_cancel_live_original`); a venue-terminal leg
        (:data:`_LEG_FLATTEN_ELIGIBLE_STATUSES` — filled / cancelled / expired /
        rejected, where the original can no longer fill) with residual
        ``open_group_qty`` is flattened with a reduce-only MARKET order
        (:meth:`_flatten_leg`). Already-handled legs (compensating / flattened /
        manual_intervention) fall through untouched.

        For each active ``broken`` / ``compensating`` ``simultaneous`` group,
        for each OWNED leg still in a non-terminal status
        (:data:`_LEG_CANCEL_ELIGIBLE_STATUSES`) whose ORIGINAL command is still
        LIVE at the venue (command status in :data:`_LIVE_COMMAND_STATUSES`),
        the group is moved ``broken`` → ``compensating`` (dedup-safe CAS) and
        an idempotent venue cancel command is emitted for the original order.
        BOTH guards are required: leg status alone is not a venue-liveness
        signal (a dispatched leg stays ``pending`` until a fill / venue terminal
        is projected), and a still-live command status does not mean the leg is
        current either. Since the P2-4 lifecycle fold, venue terminals ARE
        folded back onto the command row — a cancel-eligible leg whose command
        is durably terminal can no longer fill, so instead of emitting a futile
        venue cancel the sweep projects the command terminal onto the leg
        (:meth:`_terminalize_leg_from_durable_command`). The leg is
        NOT claimed or flattened here — it stays fill-projectable until the
        venue cancel / expire / reject (or a fill) terminalizes it; residual
        exposure is then flattened. Lists ``broken`` AND ``compensating`` so a
        CAS loser, a re-scan, or a leg that turns live after the group flipped
        is still handled. Scoped to ``simultaneous`` policy.
        """
        groups = await self._repo.list_current_paired_execution_groups(
            [
                PairedExecutionGroupStatusEnum.BROKEN.value,
                PairedExecutionGroupStatusEnum.COMPENSATING.value,
            ]
        )
        for group in groups:
            if group["policy"] != PairedExecutionPolicyEnum.SIMULTANEOUS.value:
                continue
            legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
            for leg in legs:
                if not self._ownership.owns(leg["shard_key"]):
                    continue
                status = leg["status"]
                if status in _LEG_CANCEL_ELIGIBLE_STATUSES:
                    await self._cancel_live_original(group, leg, now)
                elif status in _LEG_FLATTEN_ELIGIBLE_STATUSES:
                    await self._flatten_leg(group, leg, now)
                elif status == PairedExecutionLegStatusEnum.COMPENSATING.value:
                    await self._settle_compensating_leg(leg, now)
                    await self._report_unfinished_round(group, leg, now)
            await self._try_complete_group(group, now)

    async def _try_complete_group(self, group: PairedExecutionGroupRow, now: datetime) -> None:
        """Attempt the locked settled-completion of one group.

        Called for healthy all-filled ``armed`` groups and for every
        ``broken`` / ``compensating`` group after its compensation routing. The
        DAL re-reads the group and its legs under a group-then-legs lock and
        validates the status-specific settled predicate, so calling it
        unconditionally per cycle is safe — it returns ``False`` fast on the
        first unsettled leg. On success the group leaves every scanner listing;
        the same cycle's trailing quiet-halt sweep then clears the scope's
        durable halt and releases the in-memory mirror if no sibling group
        still needs it.
        """
        completed = await self._repo.complete_paired_execution_group_if_settled(
            group["public_id"],
            group["status"],
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.complete"),
        )
        if completed:
            logger.info(
                f"PairedExecutionGuardScanner: group {group['public_id']} COMPLETED "
                f"from {group['status']}"
            )

    async def _settle_compensating_leg(self, leg: PairedExecutionLegRow, now: datetime) -> None:
        """Backstop: re-derive an owned compensating leg's settlement from venue_events.

        The live terminal hook settles a flatten order's cancel / expire /
        reject the instant the message arrives, but two cases never reach it: a
        venue cancel / expire recorded durably with NO trader terminal message, and
        a not-tradeable reject that publishes without recording a row (so the live
        recompute could miss terminality). Each scan this reprojects the leg's
        compensation from the AUTHORITATIVE ``venue_events`` — idempotent (a
        ``COMPENSATION_NOOP`` while the flatten is still in flight), and on a
        durable terminal it FLATTENS the leg (residual gone) or reopens it to
        ``filled`` (residual remains) so the next sweep re-flattens. A reopened leg
        is dispatched by the next cycle's flatten claim, so no outbox notify is
        needed here.
        """
        await self._repo.reproject_paired_execution_leg_compensation(
            leg["public_id"],
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.comp.settle"),
        )

    async def _cancel_live_original(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        now: datetime,
    ) -> None:
        """Emit an idempotent venue cancel for one owned leg with a live original.

        No-op unless the leg binds a command whose status is venue-live. On a live
        original the group is moved to ``compensating`` (so :meth:`_sweep_halts`
        halts the pair this cycle even at zero exposure) and a
        ``command_type='cancel'`` command is inserted with an
        ``idempotency_key`` that dedups re-emission across cycles and instances;
        the ``supersedes_command_id`` lets the broken-group outbox gate release
        it. The outbox is notified only when a command was actually inserted.
        """
        command_public_id = leg["command_public_id"]
        client_order_id = leg["client_order_id"]
        if command_public_id is None or client_order_id is None:
            return
        command_status = await self._repo.get_current_trade_command_status(command_public_id)
        if command_status not in _LIVE_COMMAND_STATUSES:
            await self._terminalize_leg_from_durable_command(leg, command_status, now)
            return
        await self._ensure_group_compensating(group, now)
        inserted = await self._repo.insert_paired_compensation_command(
            self._paired_cancel_row(group, leg, client_order_id, command_public_id, now)
        )
        if inserted is not None and self._outbox is not None:
            self._outbox.notify()

    async def _terminalize_leg_from_durable_command(
        self,
        leg: PairedExecutionLegRow,
        command_status: str | None,
        now: datetime,
    ) -> bool:
        """Project a durably-terminal original command onto its stuck leg.

        The P2-4 lifecycle fold advances original-order commands to venue
        terminals from durable evidence. That removed the pre-fold healing
        path where a cancel-eligible leg's eternally-``dispatched`` command
        kept the sweep emitting venue cancels until the cancel flow
        discovered terminality. A leg still cancel-eligible while its
        command is durably CANCELLED / EXPIRED / REJECTED / FAILED can no
        longer fill — CAS it to the matching leg terminal (fill accounting
        is preserved by the SCD2 close-insert) so the next sweep routes it
        through ``_flatten_leg`` for any residual exposure. ``filled``
        commands are deliberately NOT projected here (fill reprojection
        owns fills); ``created`` belongs to the broken sweep; a lost CAS
        (concurrent fill / terminal projection moved the leg) is a clean
        skip — the next cycle re-routes the leg by its new status.

        Args:
            leg: The cancel-eligible leg bound to the terminal command.
            command_status: The command's current durable status.
            now: Scan-cycle bus time.

        Returns:
            True when the leg was terminalized.
        """
        target = _COMMAND_TERMINAL_TO_LEG_STATUS.get(command_status or "")
        if target is None:
            return False
        moved = await self._repo.cas_paired_execution_leg_status(
            leg["public_id"],
            leg["status"],
            target,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.leg.terminal"),
        )
        if moved:
            logger.info(
                f"PairedExecutionGuardScanner: leg {leg['public_id']} "
                f"{leg['status']} -> {target} projected from durably-terminal "
                f"command status {command_status} (residual exposure flattens "
                f"next sweep)"
            )
        return moved

    async def _ensure_group_compensating(
        self, group: PairedExecutionGroupRow, now: datetime
    ) -> None:
        """CAS a broken group to compensating (dedup-safe; no-op if already so)."""
        if group["status"] != PairedExecutionGroupStatusEnum.BROKEN.value:
            return
        await self._repo.cas_paired_execution_group_status(
            group["public_id"],
            PairedExecutionGroupStatusEnum.BROKEN.value,
            PairedExecutionGroupStatusEnum.COMPENSATING.value,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.compensate"),
        )

    def _paired_cancel_row(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        client_order_id: str,
        command_public_id: str,
        now: datetime,
    ) -> TradeCommandInsertRow:
        """Build the venue cancel command row for a leg's live original order.

        ``client_order_id`` / ``venue_client_id`` target the ORIGINAL order so the
        executor cancels it at the venue; ``supersedes_command_id`` is the
        original command id (releasing the broken-group outbox gate); the
        ``idempotency_key`` is unique per ``(group, leg)`` cancel so re-emission
        across scan cycles is deduped by the active-unique index. The leg's
        ``exchange_order_id`` is carried when known (a partially-filled leg has
        one) so the cancel dispatch does not depend on the orders projection to
        hydrate the venue id.
        """
        return {
            "command_type": "cancel",
            "shard_key": leg["shard_key"],
            "exchange": leg["exchange"],
            "instrument": leg["instrument"],
            "mode": leg["mode"],
            "strategy_id": group["strategy_id"],
            "client_order_id": client_order_id,
            "venue_client_id": client_order_id,
            "side": leg["side"],
            "order_type": "market",
            "quantity": leg["target_qty"],
            "price": None,
            "reduce_only": False,
            "status": TradeCommandStatusEnum.CREATED.value,
            "created_at": now,
            "correlation_id": group["public_id"],
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("guard.cancel.cmd"),
            "timestamp": now,
            "idempotency_key": f"paired:{group['public_id']}:{leg['public_id']}:cancel",
            "supersedes_command_id": command_public_id,
            "exchange_order_id": leg["exchange_order_id"],
            "wallet_public_id": leg["wallet_public_id"],
            "operator_public_id": leg["operator_public_id"],
            "source_surface": "strategy",
        }

    async def _flatten_leg(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        now: datetime,
    ) -> None:
        """Flatten one owned venue-terminal leg's residual exposure.

        ``open_group_qty = filled_signed_qty − compensated_signed_qty``. A zero
        residual is a no-op (nothing filled, or already compensated —
        :meth:`_try_complete_group` then completes the settled group).
        Otherwise the flatten quantity is resolved (capability +
        spec + lot rounding); an unresolvable leg (no instrument id, no
        reduce-only support, missing spec, sub-lot dust, or below the venue lot
        minimum) escalates the leg AND group to ``manual_intervention`` rather
        than emit an order that could under- or over-flatten. A leg of a group
        that the live halt stopped is escalated the same way. A resolvable leg is
        flattened with a SIGN-based reduce-only MARKET order (net long → sell,
        net short → buy) via the atomic claim-leg-and-insert DAL, keeping the leg
        bound to its ORIGINAL command. The outbox is notified on a successful
        claim. The group is moved to ``compensating`` first so the pair stays
        halted while compensation runs. An order resolution refusal escalates
        to manual intervention and leaves the unresolved order guarded. A
        transient halt refusal can wait for the next scan. In either case
        the scanner continues with the other legs and projects the pair's halt.
        """
        open_qty = leg["filled_signed_qty"] - leg["compensated_signed_qty"]
        if abs(open_qty) < _QTY_EPSILON:
            return
        instrument_public_id = await self._repo.get_instrument_public_id_by_symbol(
            leg["instrument"], leg["exchange"], now
        )
        flatten_qty = await self._resolve_flatten_qty(leg, instrument_public_id, open_qty)
        if (
            flatten_qty is None
            or await self._stopped_by_live_halt(group)
            or await self._rounds_exhausted(group, leg, now)
        ):
            await self._escalate_to_manual(group, leg, now)
            return
        side = TradeSideEnum.SELL.value if open_qty > 0 else TradeSideEnum.BUY.value
        order = LiveHaltOrder(
            exchange=leg["exchange"],
            wallet_public_id=leg["wallet_public_id"],
            side=side,
            quantity=flatten_qty,
            instrument_public_id=instrument_public_id,
            reduce_only=True,
        )
        try:
            await require_live_halt_admission(self._repo, order)
            notional_exempt = await require_live_notional_or_reduction(
                self._repo,
                LiveOrderTerms(leg["exchange"], instrument_public_id, "market", flatten_qty, None),
                order,
                defer_audit=True,
            )
        except LiveSubmitRefusalError as exc:
            await self._refuse_flatten(group, leg, now, exc.refusal_reason)
            return
        await self._ensure_group_compensating(group, now)
        new_seq = leg["compensation_seq"] + 1
        command = self._flatten_command_row(group, leg, side, flatten_qty, new_seq, now)
        exemption = pending_exemption_for(order, notional_exempt)
        admission = (
            wallet_command_admission(self._repo, command)
            if exemption is None
            else wallet_command_admission(self._repo, command, cap_exemption=exemption)
        )
        try:
            inserted = await self._repo.claim_leg_and_insert_flatten_command(
                leg_public_id=leg["public_id"],
                expected_status=leg["status"],
                new_compensation_seq=new_seq,
                command_row=command,
                bus_time=now,
                leg_event=(self._tracker.session_id, self._tracker.next_sequence("guard.flatten")),
                wallet_admission=admission,
            )
        except (LiveSubmitRefusalError, OrderResolutionRefusalError) as exc:
            if isinstance(exc, LiveSubmitRefusalError):
                await persist_margin_residual_refusal_if_applicable(self._repo, command, exc)
            await self._refuse_flatten(group, leg, now, exc.refusal_reason)
            return
        if inserted is not None and self._outbox is not None:
            self._outbox.notify()

    async def _stopped_by_live_halt(self, group: PairedExecutionGroupRow) -> bool:
        """Return whether the live halt cancelled or refused an order of this group.

        The stop promises that it never flattens anything. An exposure it left
        behind by stopping one leg therefore waits for an operator, also after
        the owner resets the halt. A failed read raises, so the leg is left as
        it is and the next scan decides.
        """
        legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
        command_ids = [leg["command_public_id"] for leg in legs if leg["command_public_id"]]
        async with self._repo.session() as session:
            return await stopped_by_live_halt(session, command_ids)

    async def _refuse_flatten(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        now: datetime,
        reason: str,
    ) -> None:
        """Hand a refused flatten to an operator, unless the refusal can clear by itself.

        An unreadable halt latch, a reduction that is not provable yet, or
        stale wallet evidence leaves the leg untouched so the next scan tries
        again. Missing evidence that stays away for
        ``_UNPROVEN_FLATTEN_PATIENCE`` sends the leg to an operator.

        The owners hear of a wait longer than ``_WAITING_REPORT_DELAY``.
        """
        waiting = await self._waiting(group, leg, now)
        expired = reason in _LIMITED_WAIT_CODES and waiting > _UNPROVEN_FLATTEN_PATIENCE
        if reason in LIVE_HALT_RETRYABLE_CODES | _LIMITED_WAIT_CODES and not expired:
            logger.warning(
                "Paired compensation for leg {} waits for the next scan: {}",
                leg["public_id"],
                reason,
            )
            if waiting > _WAITING_REPORT_DELAY:
                await self._report_open_leg(group, leg, reason, "waiting")
            return
        logger.error("Paired compensation refused for leg {}: {}", leg["public_id"], reason)
        await self._escalate_to_manual(group, leg, now)

    async def _waiting(
        self, group: PairedExecutionGroupRow, leg: PairedExecutionLegRow, now: datetime
    ) -> timedelta:
        """Return how long this leg has been due for compensation.

        The wait starts when the pair was broken and this leg had ended with an
        open quantity. Both times are stored, so no scan, restart or failed
        round starts it again. A leg that is flat by now does not wait.
        """
        async with self._repo.session() as session:
            since = await paired_leg_open_since(session, leg["group_public_id"], leg["public_id"])
        if since is None:
            return timedelta(0)
        return now - max(since, group["halted_at"] or group["timestamp"])

    async def _rounds_exhausted(
        self, group: PairedExecutionGroupRow, leg: PairedExecutionLegRow, now: datetime
    ) -> bool:
        """Return whether earlier closing orders failed for the whole patience.

        The executor can refuse an order after the scanner stored it. The leg
        then reopens, and without this limit a new order would follow forever.
        """
        return (
            leg["compensation_seq"] > 0
            and await self._waiting(group, leg, now) > _UNPROVEN_FLATTEN_PATIENCE
        )

    async def _report_unfinished_round(
        self, group: PairedExecutionGroupRow, leg: PairedExecutionLegRow, now: datetime
    ) -> None:
        """Report a leg whose closing order has not closed it in time."""
        if await self._waiting(group, leg, now) > _WAITING_REPORT_DELAY:
            await self._report_open_leg(group, leg, _IN_FLIGHT_REASON, "waiting")

    async def _report_abandoned_legs(
        self, group: PairedExecutionGroupRow, legs: list[PairedExecutionLegRow], now: datetime
    ) -> None:
        """Report every owned open leg of a group that an operator must finish.

        One leg's handover stops the compensation of the whole group, so its
        siblings count too. A leg with a closing order in flight is settled
        first and stays a waiting one, because closing it by hand as well could
        open a new position. The stored state is read and not the handover
        itself, so a crash right after it does not lose the alert.
        """
        if group["status"] != PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value:
            return
        for leg in legs:
            open_qty = leg["filled_signed_qty"] - leg["compensated_signed_qty"]
            if not self._ownership.owns(leg["shard_key"]) or abs(open_qty) < _QTY_EPSILON:
                continue
            if leg["status"] == PairedExecutionLegStatusEnum.COMPENSATING.value:
                await self._settle_compensating_leg(leg, now)
                await self._report_unfinished_round(group, leg, now)
            elif now - max(leg["timestamp"], group["timestamp"]) <= _HANDOVER_REPORT_WINDOW:
                await self._report_open_leg(group, leg, _HANDED_OVER_REASON, "manual")

    async def _report_open_leg(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        reason: str,
        state: Literal["waiting", "manual"],
    ) -> None:
        """Ask the notify service to tell the owners that one live leg is open.

        The send never waits, and a failed report never stops the scan.
        """
        if self.publisher is None or leg["mode"] != ExecutionModeEnum.LIVE.value:
            return
        tracker = self.publisher.tracker
        try:
            page = StrategyCloseRefusedPage(
                sequence_id=tracker.next_sequence(STRATEGY_CLOSE_REFUSED_TOPIC),
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
                session_id=tracker.session_id,
                strategy_name=group["strategy_id"],
                wallet_public_id=leg["wallet_public_id"],
                exchange=leg["exchange"],
                instrument=leg["instrument"],
                reason=reason,
                paired_leg=state,
            )
            await self.publisher.send(STRATEGY_CLOSE_REFUSED_TOPIC, page, flags=zmq.NOBLOCK)
        except Exception as exc:
            logger.warning("Could not report an open paired leg: {}", type(exc).__name__)

    async def _resolve_flatten_qty(
        self,
        leg: PairedExecutionLegRow,
        instrument_public_id: str | None,
        open_qty: float,
    ) -> float | None:
        """Return the lot-rounded reduce-only flatten qty, or None to escalate.

        Returns None (→ manual_intervention) when the instrument cannot be
        resolved, the venue does not support reduce-only orders (sending a plain
        order could OPEN fresh opposite exposure), the instrument spec / lot size
        is missing, or the residual rounds below one lot / the venue minimum
        order size (over-flattening past the open qty would open opposite
        exposure, so dust is left for an operator).
        """
        if instrument_public_id is None:
            return None
        if not venue_supports_reduce_only(leg["exchange"], leverage=None):
            return None
        caps = await self._repo.get_instrument_capabilities(
            None, exchange=leg["exchange"], instrument_public_id=instrument_public_id
        )
        if not caps or not caps[0]["supports_reduce_only"]:
            return None
        spec = await self._repo.get_instrument_spec(instrument_public_id, as_of=None)
        if spec is None:
            return None
        lot_size = spec["lot_size"]
        if lot_size is None or lot_size <= 0.0:
            return None
        flatten_qty = RiskEvaluator.round_down_to_step(abs(open_qty), lot_size)
        min_order_size = spec["min_order_size"]
        if flatten_qty <= 0.0 or (min_order_size is not None and flatten_qty < min_order_size):
            return None
        return flatten_qty

    async def _escalate_to_manual(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        now: datetime,
    ) -> None:
        """Escalate one leg and its group to ``manual_intervention``.

        The leg cannot be auto-flattened safely (no reduce-only support, no
        spec, or sub-lot dust), so an operator must intervene. The group is
        escalated ONLY IF this coordinator actually transitioned the leg: a
        failed leg CAS means another instance already claimed the leg for a real
        flatten (moved it to ``compensating``) between this scanner's read and
        its escalate, so forcing the group to ``manual_intervention`` would
        falsely flag a pair whose reduce-only flatten is already in flight. When
        the leg CAS wins, the group CAS is attempted from both ``broken`` and
        ``compensating`` (a sibling leg may already have moved it to
        ``compensating`` this cycle); one transition wins.
        """
        leg_escalated = await self._repo.cas_paired_execution_leg_status(
            leg["public_id"],
            leg["status"],
            PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("guard.manual.leg"),
        )
        if not leg_escalated:
            return
        for expected in (
            PairedExecutionGroupStatusEnum.BROKEN.value,
            PairedExecutionGroupStatusEnum.COMPENSATING.value,
        ):
            escalated = await self._repo.cas_paired_execution_group_status(
                group["public_id"],
                expected,
                PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
                now,
                self._tracker.session_id,
                self._tracker.next_sequence("guard.manual.grp"),
            )
            if escalated:
                break

    def _flatten_command_row(
        self,
        group: PairedExecutionGroupRow,
        leg: PairedExecutionLegRow,
        side: str,
        quantity: float,
        compensation_seq: int,
        now: datetime,
    ) -> TradeCommandInsertRow:
        """Build the reduce-only MARKET flatten command for one leg.

        A FRESH ``client_order_id`` / ``venue_client_id`` (this is a NEW venue
        order, not the original); ``reduce_only=True`` so it can only reduce
        exposure; ``supersedes_command_id`` is the leg's ORIGINAL command (its
        flatten fills route back to the leg by supersedes, and the
        broken-group outbox gate releases it); the ``idempotency_key`` carries
        the ``compensation_seq`` so each compensation round is a distinct,
        re-run-safe command.
        """
        order_id = str(uuid7())
        return {
            "command_type": "submit",
            "shard_key": leg["shard_key"],
            "exchange": leg["exchange"],
            "instrument": leg["instrument"],
            "mode": leg["mode"],
            "strategy_id": group["strategy_id"],
            "client_order_id": order_id,
            "venue_client_id": order_id,
            "side": side,
            "order_type": "market",
            "quantity": quantity,
            "price": None,
            "reduce_only": True,
            "status": TradeCommandStatusEnum.CREATED.value,
            "created_at": now,
            "correlation_id": group["public_id"],
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("guard.flatten.cmd"),
            "timestamp": now,
            "idempotency_key": (
                f"paired:{group['public_id']}:{leg['public_id']}:flatten:{compensation_seq}"
            ),
            "supersedes_command_id": leg["command_public_id"],
            "wallet_public_id": leg["wallet_public_id"],
            "operator_public_id": leg["operator_public_id"],
            "source_surface": "strategy",
        }

    async def _sweep_halts(self, now: datetime) -> None:
        """Project durable halts and shard mirrors for EXPOSED broken groups.

        Lists active ``broken`` / ``compensating`` / ``manual_intervention``
        groups and halts only those carrying real exposure (see
        :meth:`_group_has_exposure`): a non-zero filled leg, or a
        ``compensating`` / ``manual_intervention`` status. An assembly-timeout
        break has no fills and is skipped, so the pair stays free to re-assemble
        next tick. ``manual_intervention`` is included because a leg that cannot
        be auto-flattened leaves real exposure that MUST stay halted
        until an operator resolves it. For a haltable group the durable halt row
        is inserted GLOBALLY (any coordinator may win the idempotent active-unique
        scope) and ``halt_shard`` is mirrored in memory ONLY for owned leg shards,
        matching the scanner's global-CAS / owned-side-effect split. A group
        with no legs is corruption (``mode`` is derived from a leg) — it is
        skipped and logged loudly rather than guessed.
        """
        groups = await self._repo.list_current_paired_execution_groups(
            [
                PairedExecutionGroupStatusEnum.BROKEN.value,
                PairedExecutionGroupStatusEnum.COMPENSATING.value,
                PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
            ]
        )
        for group in groups:
            legs = await self._repo.get_current_paired_execution_legs(group["public_id"])
            if not self._group_has_exposure(group, legs):
                continue
            if not legs:
                logger.warning(
                    "PairedExecutionGuardScanner: exposed group "
                    f"{group['public_id']} has no legs, skipping halt projection"
                )
                continue
            await self._repo.ensure_paired_execution_halt(self._halt_row(group, legs, now))
            mirror_reason = paired_halt_reason(
                group["wallet_public_id"], group["strategy_id"], group["group_key"]
            )
            for leg in legs:
                if self._ownership.owns(leg["shard_key"]):
                    self._trade_service.halt_shard(leg["shard_key"], mirror_reason)
            await self._report_abandoned_legs(group, legs, now)

    async def _sweep_halt_clears(self, now: datetime) -> None:
        """Clear durable halts whose scope is quiet and release stale mirrors.

        Two halves, both idempotent and crash-retryable because they run every
        cycle rather than once at completion:

        DURABLE: for every CURRENT active halt, attempt the one-transaction
        scope-quiet clear — the halt closes only when NO group on its
        ``(wallet, strategy, group_key)`` scope is still ``broken`` /
        ``compensating`` / ``manual_intervention``. A coordinator dying after
        completing a group just leaves the clear for the next cycle on ANY
        coordinator.

        IN-MEMORY: release every LOCAL paired halt reason whose scope key no
        longer matches an active durable halt. Diffing the in-memory reasons
        against a FRESH post-clear halt listing (exact key match, no parsing)
        is what makes the mirror release correct across coordinators: a halt
        cleared by ANOTHER coordinator — or by an operator via
        ``clear_paired_execution_halt`` — stops being listed, so an
        "unhalt-what-I-cleared" design would strand every other coordinator's
        mirror until restart; the diff releases them on the very next cycle.
        The surviving set MUST come from a re-list taken AFTER the clear
        attempts, not from the first listing: a halt re-created by a sibling
        coordinator between this coordinator's first read and its release
        would otherwise be missing from the set and its mirror released while
        the scope still needs it. Reason-scoped: a reconciliation / operator
        halt on the same shard, or a paired halt for a scope that still has
        its durable row, stays in force.
        """
        halts = await self._repo.list_active_paired_execution_halts()
        for halt in halts:
            cleared = await self._repo.clear_paired_execution_halt_if_scope_quiet(
                halt["wallet_public_id"],
                halt["strategy_id"],
                halt["group_key"],
                now,
            )
            if cleared:
                logger.info(
                    "PairedExecutionGuardScanner: cleared quiet halt for scope "
                    f"{halt['group_key']} (group {halt['group_public_id']})"
                )
        surviving_scope_keys = {
            paired_halt_reason(halt["wallet_public_id"], halt["strategy_id"], halt["group_key"])
            for halt in await self._repo.list_active_paired_execution_halts()
        }
        for shard_key, reason in self._trade_service.shard_halt_reasons_with_prefix(
            PAIRED_HALT_REASON_PREFIX
        ):
            if reason not in surviving_scope_keys:
                self._trade_service.unhalt_shard(shard_key, reason)

    def _group_has_exposure(
        self, group: PairedExecutionGroupRow, legs: list[PairedExecutionLegRow]
    ) -> bool:
        """Return whether a group carries exposure warranting a durable halt."""
        if group["status"] in _GROUP_ALWAYS_HALTED_STATUSES:
            return True
        return any(abs(leg["filled_signed_qty"]) > 0.0 for leg in legs)

    def _halt_row(
        self,
        group: PairedExecutionGroupRow,
        legs: list[PairedExecutionLegRow],
        now: datetime,
    ) -> PairedExecutionHaltInsertRow:
        """Build the durable halt insert row from a group and its legs.

        ``mode`` is taken from the first leg because the group row carries no
        ``mode`` column; all legs of one group share a single mode. ``public_id``
        is omitted so the model default mints a fresh id — the active-unique
        scope, not the id, dedupes racing inserts.
        """
        return {
            "wallet_public_id": group["wallet_public_id"],
            "operator_public_id": group["operator_public_id"],
            "strategy_id": group["strategy_id"],
            "mode": legs[0]["mode"],
            "group_key": group["group_key"],
            "group_public_id": group["public_id"],
            "reason": group["failure_reason"] or _GROUP_BROKEN_REASON,
            "created_at": now,
            "session_id": self._tracker.session_id,
            "sequence_id": self._tracker.next_sequence("guard.halt"),
            "timestamp": now,
        }
