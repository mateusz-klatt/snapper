"""Stop live trading when nobody can see the account, or funding stays unexplained.

The trader runs this check every 5 seconds from stored rows, so it works while
the executor is dead, and a restart does not reset its clock: the outage is
measured from the last valid sample in the database.

Each outage is recorded once as ``blind``, which pages the admins, and latches
at most once. ``latched`` is recorded only by the pass that latches, so a halt
that is already set leaves no mark. A reset waits for a valid sample below the
limit, so the next deadline or outage can still latch.
"""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime

from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.core.live_loss_risk import BLOCK_AFTER
from snapper.core.live_loss_risk import CLOCK_SKEW
from snapper.core.live_loss_risk import LATCH_AFTER
from snapper.core.live_loss_risk import outage_stage
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import LossPosition
from snapper.data.live_loss_store import current_anchors
from snapper.data.models import LiveLossOutage
from snapper.data.repository import Repository

_WATCH_ACTOR = LiveHaltActor("system", "live loss watch", "system")


@dataclass(frozen=True, slots=True)
class _Finding:
    """What one anchored account needs now.

    Attributes:
        position: Where the account stands.
        steps: Outage steps to record.
        reason: Why the halt must latch, if it must.
    """

    position: LossPosition
    steps: tuple[str, ...]
    reason: str | None


async def watch_live_loss(repository: Repository) -> None:
    """Run one watch pass and contain every failure, so the sweep keeps running.

    Args:
        repository: Repository for the configured database.
    """
    try:
        async with repository.session() as session:
            if not await _findings(session, datetime.now(UTC)):
                return
        async with repository.session() as session:
            await reserve_live_halt_write(session)
            for finding in await _findings(session, datetime.now(UTC)):
                await _record(session, finding)
            await session.commit()
    except Exception as exc:
        logger.error("Live loss watch failed, will retry: {}", type(exc).__name__)


async def _findings(session: AsyncSession, now: datetime) -> list[_Finding]:
    """Judge every current anchor."""
    latched: bool | None = None
    findings: list[_Finding] = []
    for anchor in await current_anchors(session):
        if latched is None:
            latched = await _is_latched(session)
        store = LiveLossStore(session, anchor.wallet_id)
        finding = await _judge(store, await store.position(anchor), now, latched=latched)
        if finding.steps or finding.reason:
            findings.append(finding)
            latched = latched or finding.reason is not None
    return findings


async def _judge(
    store: LiveLossStore, position: LossPosition, now: datetime, *, latched: bool
) -> _Finding:
    """Find the missing outage steps and any reason to latch."""
    stage = outage_stage(position.seen_at, now)
    overdue = (
        stage != "latch"
        and bool(position.pending)
        and now - position.pending[0].detected_at >= LATCH_AFTER
    )
    since = position.unresolved_since
    unresolved = since is not None and now - since >= BLOCK_AFTER
    if stage == "none" and not overdue and not unresolved:
        return _Finding(position, (), None)
    done = await store.outage_steps(position)
    exposed = (stage == "latch" or overdue) and await _may_be_exposed(store, position)
    steps: tuple[str, ...] = () if stage == "none" or "blind" in done else ("blind",)
    reason, latches = None, "latched" not in done and not latched
    if unresolved and latches:
        steps += ("latched",)
        reason = "No valid equity sample for 2 minutes after a possible loss at the limit"
    elif stage == "latch" and exposed and latches:
        steps += ("latched",)
        reason = (
            f"No valid equity sample since {position.seen_at.isoformat(timespec='seconds')} "
            "while the account may hold exposure"
        )
    elif overdue and exposed and not latched:
        reason = (
            f"{len(position.pending)} account funding entries unconfirmed for 15 minutes "
            "while the account may hold exposure"
        )
    return _Finding(position, steps, reason)


async def _may_be_exposed(store: LiveLossStore, position: LossPosition) -> bool:
    """Check the last valid sample and every send claimed after it. Doubt means yes."""
    if position.sample is None or position.sample.exposure:
        return True
    try:
        async with store.session.begin_nested():
            return await store.claimed_since(
                position.anchor.account_id, position.seen_at - CLOCK_SKEW
            )
    except Exception as exc:
        logger.error("Cannot rule out a live send since the last sample: {}", type(exc).__name__)
        return True


async def _is_latched(session: AsyncSession) -> bool:
    """Read the halt. A corrupt one counts as released, because latching repairs it."""
    try:
        return (await read_live_halt(session)).latched
    except LiveHaltStateError:
        return False


async def _record(session: AsyncSession, finding: _Finding) -> None:
    """Store the outage steps and latch when the finding asks for it."""
    for step in finding.steps:
        session.add(
            LiveLossOutage(
                sample_id=finding.position.outage_id,
                budget_id=finding.position.anchor.sample_id,
                step=step,
                wallet_id=finding.position.anchor.wallet_id,
                recorded_at=datetime.now(UTC),
            )
        )
    if finding.reason is not None:
        await latch_live_halt(session, finding.reason, _WATCH_ACTOR)
