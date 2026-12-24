"""AI-delegate liveness and response watchdog.

The API lifespan polls durable delegate and review state, then publishes
synthetic heartbeats on ``system.heartbeats.ai_delegate.global``. A
WARNING burst reuses the existing ``CriticalSystemErrorRule`` gate,
deduplication, permission-based fan-out, localization, and APNs
delivery path. No alert type or wire-payload variant is needed.

Two independent signals about the reviewers close the incident blind spots:

* no active AI-delegate user with an active operator membership and
  scope grant has a heartbeat inside the same strict liveness window
  used by ``AiReviewService.create_review``;
* at least one review reached ``timeout_no_response`` inside the recent
  timeout window, which catches a connected transport whose delegate is
  occupied or otherwise fails to answer.

Each of the two has a ``degraded_code`` of its own. A reviewer that has no
quota left and later dies is therefore paged twice, not once.

A third signal looks after the research agent, on
``system.heartbeats.ai_research.global``. That agent skips requests on purpose,
so an open research round says nothing. But it renews its market view long
before the old one expires, so an expired one means that it stands still.

The scope is deliberately ``global`` because Snapper is a
single-operator self-hosted system and there is no durable registry of
strategy review tuples to monitor before a review row exists. The check
starts after one poll interval so a healthy delegate can reconnect after
an API restart. It is then level-triggered: WARNING ticks publish three
frames so the existing critical rule opens immediately, while HEALTHY
ticks publish one frame that clears its rolling warning state.
"""

import asyncio
import contextlib
import logging
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Protocol
from uuid import uuid7

from snapper.application.ai_review.service import DEFAULT_HEARTBEAT_WINDOW_SECONDS
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_NO_MARKET_VIEW
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_REVIEWER_OFFLINE
from snapper.core.degraded_codes import DEGRADED_REVIEWS_UNANSWERED
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatusEnum
from snapper.data.repository import Repository
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL_SECONDS: Final = 60.0
"""One DB check per minute keeps the idle cost negligible while still
paging within one operational minute of a detectable failure."""

DEFAULT_STARTUP_GRACE_SECONDS: Final = DEFAULT_INTERVAL_SECONDS
"""One poll interval lets a healthy delegate reconnect after API startup
before the first strict liveness evaluation can page the operator."""

LIVENESS_WINDOW_SECONDS: Final = DEFAULT_HEARTBEAT_WINDOW_SECONDS
"""The 15-second admission-control window imported from the service so
watchdog liveness cannot drift from ``create_review`` liveness."""

DEFAULT_TIMEOUT_WINDOW_SECONDS: Final = 3600
"""Keep a missed review visible for one hour so restarts cannot erase
the signal before the existing rule's rolling hourly page gate sees it."""

DEFAULT_TIMEOUT_COUNT_THRESHOLD: Final = 1
"""One unanswered review is alert-worthy because a LIVE timeout vetoes
an entire trading window; the existing hourly cooldown controls noise."""

WATCHDOG_HEARTBEAT_COMPONENT: Final = "ai_delegate"
RESEARCH_HEARTBEAT_COMPONENT: Final = "ai_research"
WATCHDOG_SCOPE: Final = "global"

_BURST_FRAME_COUNT: Final = 3
"""The existing critical-system-error rule opens after three warnings."""

_BURST_FRAME_SPACING_SECONDS: Final = 2.0
"""Spacing preserves each warning frame for WebSocket observers while
the notify sidecar receives all three directly from ZMQ."""


@dataclass(frozen=True, slots=True)
class _Verdict:
    """What one check found out about an agent.

    Attributes:
        component: Heartbeat component of the agent.
        code: Stable code of the problem, or None when all is well.
        reason: The problem in words, for the alert.
        meta: Everything else that the heartbeat should carry.
    """

    component: str
    code: str | None
    reason: str | None
    meta: JsonObject


class _HeartbeatSequenceTracker(Protocol):
    """Subset of ``SequenceTracker`` needed for heartbeat provenance."""

    @property
    def session_id(self) -> str:
        """Return the publisher session identifier."""

    def next_sequence(self, stream: str) -> int:
        """Return the next transport sequence for a topic.

        Args:
            stream: Topic whose transport sequence advances.

        Returns:
            Next monotonically increasing sequence.
        """


class _HeartbeatPublisher(Protocol):
    """Subset of ``MessagePublisher`` needed by the watchdog."""

    @property
    def tracker(self) -> _HeartbeatSequenceTracker:
        """Return the publisher's shared sequence tracker."""

    async def send(self, stream_key: str, data: HeartbeatData) -> None:
        """Send one complete heartbeat frame.

        Args:
            stream_key: ZMQ heartbeat topic.
            data: Complete heartbeat envelope.
        """


class AiDelegateWatchdog:
    """Publish the health of the AI reviewers and of the research agent.

    ``start`` spawns one owned task that waits through a reconnect grace,
    performs a guarded initial tick, and enters the periodic loop. API
    readiness therefore never waits for either the grace or warning-burst
    spacing. Every tick is defensive so a transient DB or publisher error
    is logged and retried rather than silently killing the monitor.
    """

    def __init__(
        self,
        *,
        repo: Repository,
        msg_publisher: _HeartbeatPublisher | None = None,
        interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
        startup_grace_seconds: float = DEFAULT_STARTUP_GRACE_SECONDS,
        timeout_window_seconds: int = DEFAULT_TIMEOUT_WINDOW_SECONDS,
        timeout_count_threshold: int = DEFAULT_TIMEOUT_COUNT_THRESHOLD,
    ) -> None:
        """Wire dependencies and thresholds.

        Args:
            repo: Repository used for delegate-liveness and timeout reads.
            msg_publisher: Shared ZMQ publisher for synthetic heartbeats;
                ``None`` retains detection and logging without transport.
            interval_seconds: Poll cadence override for tests.
            startup_grace_seconds: Delay before the initial liveness read.
            timeout_window_seconds: Recent timeout lookback in seconds.
            timeout_count_threshold: Count that changes status to WARNING.
        """
        self._repo = repo
        self._msg_publisher = msg_publisher
        self._interval_seconds = interval_seconds
        self._startup_grace_seconds = startup_grace_seconds
        self._timeout_window_seconds = timeout_window_seconds
        self._timeout_count_threshold = timeout_count_threshold
        self._sequence = 0
        self._stopping = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def interval_seconds(self) -> float:
        """Return the configured poll cadence.

        Returns:
            Seconds between completed loop ticks.
        """
        return self._interval_seconds

    def start(self) -> None:
        """Spawn the owned task that performs the delayed initial tick."""
        self._stopping.clear()
        self._loop_task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        """Signal, cancel, and await the poll loop when it exists."""
        self._stopping.set()
        task = self._loop_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._loop_task = None

    async def _run(self) -> None:
        """Allow startup reconnection, evaluate, then enter the poll loop."""
        await asyncio.sleep(self._startup_grace_seconds)
        await self._guarded_tick()
        await self._loop()

    async def _loop(self) -> None:
        """Sleep, tick, and repeat until shutdown is signalled."""
        while not self._stopping.is_set():
            await asyncio.sleep(self._interval_seconds)
            if self._stopping.is_set():
                return
            await self._guarded_tick()

    async def _guarded_tick(self) -> None:
        """Run both checks and keep the watchdog alive after failures.

        A check that fails doesn't keep the other one from running.
        """
        checks: tuple[Callable[[], Awaitable[None]], ...] = (self._tick, self._research_tick)
        for check in checks:
            try:
                await check()
            except Exception:
                logger.exception("AiDelegateWatchdog tick failed; continuing on next tick")

    async def _tick(self, now: datetime | None = None) -> None:
        """Evaluate both signals about the reviewers and publish one scope status.

        Args:
            now: Reference instant override for deterministic tests;
                ``None`` uses ``datetime.now(UTC)``.
        """
        reference_now = now if now is not None else datetime.now(UTC)
        has_live_delegate = await self._repo.has_live_ai_delegate(
            heartbeat_window_seconds=LIVENESS_WINDOW_SECONDS,
            as_of=reference_now,
        )
        timeout_since = reference_now - timedelta(seconds=self._timeout_window_seconds)
        timeout_count = await self._repo.count_ai_review_timeouts_since(
            since=timeout_since,
            as_of=reference_now,
        )
        no_live_delegate = not has_live_delegate
        timeout_threshold_reached = timeout_count >= self._timeout_count_threshold
        if no_live_delegate and timeout_threshold_reached:
            reason = "no_live_delegate_and_timeout_no_response"
        elif no_live_delegate:
            reason = "no_live_delegate"
        elif timeout_threshold_reached:
            reason = "timeout_no_response"
        else:
            reason = "healthy"
        code, words = None, None
        if no_live_delegate:
            code, words = DEGRADED_REVIEWER_OFFLINE, "no AI reviewer is connected"
        elif timeout_threshold_reached:
            code = DEGRADED_REVIEWS_UNANSWERED
            minutes = self._timeout_window_seconds // 60
            words = f"{timeout_count} without an answer in {minutes} minutes"
        if code is not None:
            logger.warning(
                "AiDelegateWatchdog: %s (recent timeouts %d, threshold %d)",
                reason,
                timeout_count,
                self._timeout_count_threshold,
            )
        meta: JsonObject = {
            "reason": reason,
            "has_live_delegate": has_live_delegate,
            "heartbeat_window_seconds": LIVENESS_WINDOW_SECONDS,
            "timeout_count": timeout_count,
            "timeout_count_threshold": self._timeout_count_threshold,
            "timeout_window_seconds": self._timeout_window_seconds,
        }
        verdict = _Verdict(WATCHDOG_HEARTBEAT_COMPONENT, code, words, meta)
        await self._publish_status(verdict, reference_now)

    async def _research_tick(self, now: datetime | None = None) -> None:
        """Report a problem while the last market view has expired without a new one.

        Args:
            now: Reference instant override for deterministic tests;
                ``None`` uses ``datetime.now(UTC)``.
        """
        reference_now = now if now is not None else datetime.now(UTC)
        covered_until = await self._repo.get_last_market_view_expiry()
        code, words = None, None
        if covered_until is not None and covered_until <= reference_now:
            code = DEGRADED_NO_MARKET_VIEW
            words = f"none is valid since {covered_until.astimezone(UTC):%Y-%m-%d %H:%M} UTC"
            logger.warning("AiDelegateWatchdog: no market view, %s", words)
        meta: JsonObject = {
            "covered_until": None if covered_until is None else covered_until.isoformat()
        }
        verdict = _Verdict(RESEARCH_HEARTBEAT_COMPONENT, code, words, meta)
        await self._publish_status(verdict, reference_now)

    async def _publish_status(self, verdict: _Verdict, evaluated_at: datetime) -> None:
        """Publish one HEALTHY frame or a three-frame WARNING burst.

        Per-frame failures are logged and swallowed. A later frame or
        tick can therefore still reach the existing critical alert rule.

        Args:
            verdict: What the check found out.
            evaluated_at: Reference instant used for the DB reads.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = heartbeat_topic(verdict.component, WATCHDOG_SCOPE)
        status, frame_count = HealthStatusEnum.HEALTHY, 1
        meta: JsonObject = {
            "synthetic": True,
            "origin": "ai_delegate_watchdog",
            "scope": WATCHDOG_SCOPE,
            "evaluated_at": evaluated_at.isoformat(),
            **verdict.meta,
        }
        if verdict.code is not None:
            status, frame_count = HealthStatusEnum.WARNING, _BURST_FRAME_COUNT
            meta[DEGRADED_CODE_META_KEY] = verdict.code
            meta[DEGRADED_REASON_META_KEY] = verdict.reason
        for frame_index in range(frame_count):
            if frame_index:
                await asyncio.sleep(_BURST_FRAME_SPACING_SECONDS)
            try:
                tracker = publisher.tracker
                self._sequence += 1
                frame = HeartbeatData(
                    public_id=str(uuid7()),
                    timestamp=datetime.now(UTC),
                    session_id=tracker.session_id,
                    sequence_id=tracker.next_sequence(topic),
                    component=f"{verdict.component}.{WATCHDOG_SCOPE}",
                    sequence=self._sequence,
                    status=status,
                    lag_ms=0,
                    meta=meta,
                )
                await publisher.send(topic, frame)
            except Exception:
                logger.exception("AiDelegateWatchdog heartbeat publish failed")
