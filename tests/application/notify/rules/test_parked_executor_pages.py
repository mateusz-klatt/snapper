"""The park burst exists to page. These tests prove it reaches the alert rule.

Every other test in this area exercises one side of the burst contract: the
producer emits frames carrying one identity, or the consumer counts distinct
identities inside a window. Both sides passed while the feature did not work,
because nothing measured the two REAL constants against each other.

The park loop re-bursts on a period; each burst carries exactly one evaluation
identity; the rule keeps observations for a window and needs three distinct ones
inside it. If the period exceeds the window divided by two, the earliest
evaluation is pruned before the latest arrives, the count never reaches the
threshold, and a parked executor never pages no matter how long it stays parked.

So these tests drive the production constants, unpatched, through the real
producer into the real consumer.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.health.burst import BURST_FRAME_SPACING_SECONDS
from snapper.application.health.burst import BURST_SPAN_SECONDS
from snapper.application.health.burst import EVALUATION_WINDOW_SECONDS
from snapper.application.health.burst import INDEPENDENT_EVALUATIONS_REQUIRED
from snapper.application.health.burst import MAX_REBURST_PERIOD_SECONDS
from snapper.application.health.burst import burst_frames
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.process_manager.launcher import _PARK_REBURST_PERIOD_S
from snapper.messaging.schemas.data import HeartbeatData

_TOPIC = "system.heartbeats.executor.m1"


def _park_frame(evaluation_id: str, now: datetime) -> bytes:
    """Build the heartbeat the park loop publishes for one burst frame.

    Args:
        evaluation_id: The identity shared by every frame of this burst.
        now: The frame's timestamp.

    Returns:
        The encoded ``system.heartbeats.*`` payload.
    """
    frame = HeartbeatData(
        session_id="s1",
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=now,
        component="executor",
        sequence=1,
        status="warning",
        lag_ms=0,
        market_closed=False,
        meta={"evaluation_id": evaluation_id, "reason": "restart_budget_exhausted"},
    )
    return frame.to_json().encode("utf-8")


class TestAParkedExecutorPages:
    """The whole point of re-bursting is that somebody eventually gets told."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "period",
        [_PARK_REBURST_PERIOD_S, MAX_REBURST_PERIOD_SECONDS],
        ids=["shipped-period", "at-the-ceiling"],
    )
    async def test_a_parked_executor_actually_pages(
        self, monkeypatch: pytest.MonkeyPatch, period: float
    ) -> None:
        """A parked name must reach the operator, not merely be published.

        The ceiling case is the one that matters, because a ceiling is only
        ever tested at its own boundary. It was wrong there twice. First the
        period was an hour against a ten-minute window. Then it was bounded as
        if it were a cadence while the loop slept it AFTER each burst, which
        made the real interval ``period + burst duration`` — frame spacing plus
        three awaited sends, and a send may stall. No fixed subtraction fixes
        that, so the launcher now schedules to a deadline set when the burst
        begins, and this test models the start-to-start cadence that produces.

        Given: a park period — the shipped one AND the ceiling itself — the real
            burst helper and the real alert rule,
        When: the park loop's bursts are replayed at the offsets those
            constants produce,
        Then: the rule fires.

        The producer's period and the consumer's window are two numbers in two
        modules. Each side was tested against itself and both passed while the
        feature was dead: at the previous hourly period the rule's ten-minute
        window had already dropped the previous evaluation before the next
        burst arrived, so the count never left one.

        Only the wall clock is simulated. ``asyncio.sleep`` is neutralised so
        the test does not actually wait, but the SPACING it would have waited
        is still what drives every timestamp — the arithmetic under test is
        untouched.
        """

        async def _no_wait(_seconds: float) -> None:
            """Advance instantly while the caller's spacing still drives time.

            Args:
                _seconds: Ignored; the offsets are computed explicitly below.
            """
            return None

        monkeypatch.setattr(asyncio, "sleep", _no_wait)
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        start = datetime(2026, 8, 31, 3, 0, 0, tzinfo=UTC)

        fired: list[object] = []
        for burst_index in range(INDEPENDENT_EVALUATIONS_REQUIRED):
            frame_index = 0
            async for evaluation_id in burst_frames(degraded=True):
                offset = burst_index * period + frame_index * BURST_FRAME_SPACING_SECONDS
                now = start + timedelta(seconds=offset)
                fired.extend(
                    await rule.evaluate(_TOPIC, _park_frame(evaluation_id, now), repo, now)
                )
                frame_index += 1

        assert len(fired) == 1

    @pytest.mark.asyncio
    async def test_one_burst_alone_still_does_not_page(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The gate must still demand independent evidence.

        Given: a single park burst and nothing else,
        When: every one of its frames is evaluated,
        Then: nothing fires.

        The negative control for the test above. Without it, a fix that simply
        counted frames again would pass — which is the exact defect the
        evaluation identity was introduced to remove.
        """

        async def _no_wait(_seconds: float) -> None:
            """Advance instantly.

            Args:
                _seconds: Ignored.
            """
            return None

        monkeypatch.setattr(asyncio, "sleep", _no_wait)
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        start = datetime(2026, 8, 31, 3, 0, 0, tzinfo=UTC)

        fired: list[object] = []
        frame_index = 0
        async for evaluation_id in burst_frames(degraded=True):
            now = start + timedelta(seconds=frame_index * BURST_FRAME_SPACING_SECONDS)
            fired.extend(await rule.evaluate(_TOPIC, _park_frame(evaluation_id, now), repo, now))
            frame_index += 1

        assert fired == []

    @pytest.mark.asyncio
    async def test_the_declared_burst_span_is_the_burst_that_actually_runs(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The constant must describe the loop, not a plausible guess at it.

        Given: a real degraded burst with every sleep recorded,
        When: the total time it would have waited is summed,
        Then: it equals BURST_SPAN_SECONDS exactly.

        BURST_SPAN_SECONDS is subtracted from the ceiling, so an over-estimate
        silently wastes margin and an under-estimate silently restores the
        defect the ceiling exists to prevent. Deriving it as
        ``frames * spacing`` rather than ``(frames - 1) * spacing`` is the
        obvious off-by-one — the first frame is published immediately, so only
        the gaps cost time — and nothing else in this file would notice, because
        an over-estimate keeps every other assertion passing.
        """
        slept: list[float] = []

        async def _record(seconds: float) -> None:
            """Record the wait instead of performing it.

            Args:
                seconds: What the burst asked to wait.
            """
            slept.append(seconds)

        monkeypatch.setattr(asyncio, "sleep", _record)

        frames = 0
        async for _evaluation_id in burst_frames(degraded=True):
            frames += 1

        assert frames == INDEPENDENT_EVALUATIONS_REQUIRED
        assert sum(slept) == BURST_SPAN_SECONDS

    def test_the_park_period_stays_inside_the_evaluation_window(self) -> None:
        """The coupling must survive the next person who tunes one side.

        Given: the shipped park re-burst period,
        When: it is compared with the ceiling the consumer's window implies,
        Then: it is at or below that ceiling.

        This is the assertion that would have caught the original defect the
        moment the hourly period was written, and it is the one that keeps the
        two constants from drifting apart again. It is deliberately stated
        against the derived ceiling rather than against a literal, so raising
        the window raises the ceiling with it.

        The floor matters too, and it is the other half of what makes a
        deadline schedule honest: a period shorter than one burst cannot be
        met, because the next start is already past before the current burst
        ends. Between the two assertions the period is pinned from both sides.
        """
        assert _PARK_REBURST_PERIOD_S <= MAX_REBURST_PERIOD_SECONDS
        assert (
            INDEPENDENT_EVALUATIONS_REQUIRED - 1
        ) * MAX_REBURST_PERIOD_SECONDS <= EVALUATION_WINDOW_SECONDS
        assert _PARK_REBURST_PERIOD_S > BURST_SPAN_SECONDS
