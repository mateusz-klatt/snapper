"""Tests for ``CriticalSystemErrorRule``."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.core.json_types import JsonObject
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import TickData


def _base_now() -> datetime:
    """Anchor timestamp — per-test offsets derive from this."""
    return datetime(2026, 4, 24, 12, 0, 0, tzinfo=UTC)


def _meta(reason: str | None, evaluation_id: str | None) -> JsonObject:
    """Build the heartbeat meta block from the fields a caller stated.

    Args:
        reason: The measured cause, or ``None`` when the emitter states none.
        evaluation_id: Identifier shared by every frame of one evaluation, or
            ``None`` for an emitter that publishes one frame per evaluation.

    Returns:
        Only the keys the caller actually supplied, because an emitter that
        states nothing must not be simulated as stating an empty string.
    """
    meta: JsonObject = {}
    if reason is not None:
        meta["reason"] = reason
    if evaluation_id is not None:
        meta["evaluation_id"] = evaluation_id
    return meta


def _heartbeat(
    status: str = "warning",
    component: str = "executor",
    *,
    market_closed: bool = False,
    reason: str | None = None,
    evaluation_id: str | None = None,
) -> bytes:
    """Build a HeartbeatData payload matching ``system.heartbeats.*`` frames.

    ``public_id`` is fresh per call on purpose. It used to be a fixed constant,
    which made three successive calls indistinguishable — a shape no publisher
    produces, since every frame is stamped with its own uuid7. That mattered
    once the rule began counting distinct EVALUATIONS rather than frames: the
    fallback for an emitter that states no evaluation id is the frame's own id,
    and a constant one collapsed three independent readings into one.
    """
    hb = HeartbeatData(
        session_id="s1",
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=_base_now(),
        component=component,
        sequence=1,
        status=status,
        lag_ms=0,
        market_closed=market_closed,
        meta=_meta(reason, evaluation_id),
    )
    return hb.to_json().encode("utf-8")


class TestCriticalSystemErrorRule:
    """3-consecutive-WARNING gate + healthy-reset + admin fan-out + hour-dedup."""

    @pytest.mark.asyncio
    async def test_first_warning_silent(self) -> None:
        """Single WARNING never alerts (gate opens at 3 consecutive)."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat("warning"),
            repo,
            _base_now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_three_consecutive_warnings_fire_fan_out(self) -> None:
        """3rd WARNING in a row fans out to every admin with READ_SYSTEM_STATUS."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1", "admin-2"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()

        await rule.evaluate("system.heartbeats.executor.kraken", _heartbeat(), repo, now)
        await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat(),
            repo,
            now + timedelta(seconds=30),
        )
        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat(),
            repo,
            now + timedelta(seconds=60),
        )

        assert len(rows) == 2
        assert {r["user_public_id"] for r in rows} == {"admin-1", "admin-2"}
        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["title_loc_key"] == "alerts.title.critical_system_error"
        assert payload["title_loc_args"] == ["executor"]
        assert payload["body_loc_key"] == "alerts.body.critical_system_error"
        assert payload["body_loc_args"] == ["executor", "kraken", "warning", 3]

    @pytest.mark.asyncio
    async def test_one_evaluations_burst_does_not_satisfy_the_gate(self) -> None:
        """A burst is one event, however many frames carry it.

        Given: three frames stating the SAME ``evaluation_id``,
        When: the rule evaluates each,
        Then: nothing fires.

        Both watchdogs emit three identical frames so a dropped frame does not
        lose the warning, and the gate asks for three consecutive heartbeats.
        The burst size and the threshold are both three, so counting FRAMES let
        one reading manufacture exactly the evidence the gate demanded — and
        the sentence the operator read was one event repeated, not three
        independent readings.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        rows = []

        for frame in range(3):
            rows = await rule.evaluate(
                "system.heartbeats.executor.kraken",
                _heartbeat(evaluation_id="one-evaluation"),
                repo,
                now + timedelta(seconds=frame),
            )

        assert rows == []

    @pytest.mark.asyncio
    async def test_three_distinct_evaluations_fire(self) -> None:
        """Three independent readings are what the gate was always asking for.

        Given: three frames each stating a DIFFERENT ``evaluation_id``,
        When: the rule evaluates each,
        Then: the third fans out.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        rows = []

        for index in range(3):
            rows = await rule.evaluate(
                "system.heartbeats.executor.kraken",
                _heartbeat(evaluation_id=f"evaluation-{index}"),
                repo,
                now + timedelta(seconds=index * 30),
            )

        assert len(rows) == 1
        assert rows[0]["user_public_id"] == "admin-1"

    @pytest.mark.asyncio
    async def test_host_disk_nonhealthy_heartbeat_fires_fan_out(self) -> None:
        """The existing rule accepts host/disk without a component allowlist."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.host.disk"

        for offset in (0, 30):
            await rule.evaluate(
                topic,
                _heartbeat(status="error", component="host.disk"),
                repo,
                now + timedelta(seconds=offset),
            )
        rows = await rule.evaluate(
            topic,
            _heartbeat(status="error", component="host.disk"),
            repo,
            now + timedelta(seconds=60),
        )

        assert len(rows) == 1
        assert rows[0]["payload"] is not None
        assert rows[0]["payload"]["body_loc_args"] == ["host", "disk", "error", 3]
        dedup_key = rows[0]["dedup_key"]
        assert dedup_key is not None
        assert dedup_key.startswith("sys_error.host.disk.")

    @pytest.mark.asyncio
    async def test_ai_delegate_warning_burst_uses_existing_alert_path(self) -> None:
        """AI-delegate heartbeats need no dedicated alert rule or type.

        Given: Three DISTINCT AI-delegate WARNING frames and one permitted user,
        When: The existing critical-system-error rule evaluates them,
        Then: It emits the existing localized alert keyed to the global scope.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.ai_delegate.global"

        for offset in (0, 2):
            await rule.evaluate(
                topic,
                _heartbeat(component="ai_delegate.global"),
                repo,
                now + timedelta(seconds=offset),
            )
        rows = await rule.evaluate(
            topic,
            _heartbeat(component="ai_delegate.global"),
            repo,
            now + timedelta(seconds=4),
        )

        assert len(rows) == 1
        assert rows[0]["alert_type"] == "critical_system_error"
        assert rows[0]["payload"] is not None
        assert rows[0]["payload"]["body_loc_args"] == [
            "ai_delegate",
            "global",
            "warning",
            3,
        ]
        assert rows[0]["dedup_key"] is not None
        assert rows[0]["dedup_key"].startswith("sys_error.ai_delegate.global.")

    @pytest.mark.asyncio
    async def test_healthy_heartbeat_resets_window(self) -> None:
        """Any HEALTHY clears the rolling window — next WARNING returns to ``1``."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()

        await rule.evaluate("system.heartbeats.executor.kraken", _heartbeat(), repo, now)
        await rule.evaluate(
            "system.heartbeats.executor.kraken", _heartbeat(), repo, now + timedelta(seconds=10)
        )
        await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat(status="healthy"),
            repo,
            now + timedelta(seconds=20),
        )
        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat(),
            repo,
            now + timedelta(seconds=30),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_no_admin_users_drops_alert(self) -> None:
        """Empty admin list → no alert fires."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=[])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()

        await rule.evaluate("system.heartbeats.executor.kraken", _heartbeat(), repo, now)
        await rule.evaluate(
            "system.heartbeats.executor.kraken", _heartbeat(), repo, now + timedelta(seconds=10)
        )
        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken", _heartbeat(), repo, now + timedelta(seconds=20)
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_hour_dedup_suppresses_second_trigger_in_same_hour(self) -> None:
        """Rule skips admins whose dedup window already holds a hit this hour."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[{"public_id": "old"}])
        now = _base_now()

        await rule.evaluate("system.heartbeats.executor.kraken", _heartbeat(), repo, now)
        await rule.evaluate(
            "system.heartbeats.executor.kraken", _heartbeat(), repo, now + timedelta(seconds=10)
        )
        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken", _heartbeat(), repo, now + timedelta(seconds=20)
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_malformed_topic_dropped(self) -> None:
        """Non-4-segment heartbeat topic yields [] silently."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "system.heartbeats.executor",
            _heartbeat(),
            repo,
            _base_now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_non_heartbeat_payload_dropped(self) -> None:
        """Broken JSON body yields [] without raising."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            b"not-json",
            repo,
            _base_now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_healthy_entry_in_rolling_window_aborts_fire(self) -> None:
        """Defensive: a HEALTHY entry in the window short-circuits the fire.

        In normal operation HEALTHY triggers the window reset at the
        top of ``evaluate`` so this branch is defence-in-depth against
        a producer that ever injected a HEALTHY mid-window. The test
        manipulates ``_rolling_window`` directly to exercise the
        guard.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        rule._rolling_window[("executor", "kraken")] = [
            (_base_now(), "warning", "eval-1"),
            (_base_now(), "warning", "eval-2"),
            (_base_now(), "healthy", "eval-3"),
        ]

        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            _heartbeat("warning"),
            repo,
            _base_now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_non_heartbeat_schema_dropped(self) -> None:
        """Well-formed non-HeartbeatData (e.g. TickData) yields []."""
        tick = TickData(
            session_id="s",
            sequence_id=1,
            public_id="pid",
            timestamp=_base_now(),
            instrument="BTC-USD",
            volume=0.0,
            exchange="kraken",
        )
        rule = CriticalSystemErrorRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken",
            tick.to_json().encode("utf-8"),
            repo,
            _base_now(),
        )

        assert rows == []


class TestPerWalletExecutorTopics:
    """5-segment per-wallet executor heartbeat topics reach the rule."""

    @pytest.mark.asyncio
    async def test_five_segment_topic_fires_after_three_warnings(self) -> None:
        """Per-wallet executor frames alert exactly like 4-segment ones.

        Given: three consecutive WARNING frames on a 5-segment per-wallet
            executor topic (previously rejected at parse — executor
            heartbeats could NEVER alert),
        When: evaluated,
        Then: one row per admin fires, with the joined instance name in
            both the dedup key and the localized args.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        topic = "system.heartbeats.executor.kraken.abc123def456"
        rows: list[Any] = []
        for i in range(3):
            rows = await rule.evaluate(
                topic,
                _heartbeat("warning"),
                repo,
                _base_now() + timedelta(seconds=i),
            )
        assert len(rows) == 1
        assert "executor" in rows[0]["dedup_key"]
        assert "kraken.abc123def456" in rows[0]["dedup_key"]
        payload = rows[0]["payload"]
        assert payload is not None
        assert "kraken.abc123def456" in payload["body_loc_args"]

    @pytest.mark.asyncio
    async def test_per_wallet_windows_are_independent(self) -> None:
        """Two wallet instances never cross-count toward the gate."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        for i in range(2):
            await rule.evaluate(
                "system.heartbeats.executor.kraken.aaaa",
                _heartbeat("warning"),
                repo,
                _base_now() + timedelta(seconds=i),
            )
        rows = await rule.evaluate(
            "system.heartbeats.executor.kraken.bbbb",
            _heartbeat("warning"),
            repo,
            _base_now() + timedelta(seconds=2),
        )
        assert rows == []

    @pytest.mark.asyncio
    async def test_error_status_counts_toward_gate(self) -> None:
        """Synthetic park frames (status=error) trip the same gate."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        topic = "system.heartbeats.executor.kraken.abc123def456"
        rows: list[Any] = []
        for i in range(3):
            rows = await rule.evaluate(
                topic, _heartbeat("error"), repo, _base_now() + timedelta(seconds=i)
            )
        assert len(rows) == 1

    @pytest.mark.asyncio
    async def test_rolling_cooldown_spans_hour_bucket_boundary(self) -> None:
        """A fire at 12:59 cannot re-page seconds later at 13:00.

        Given: A fire just before the hour flip and continued WARNING
            frames just after it (new hour bucket = new DB dedup key),
        When: The window re-fills,
        Then: The in-memory rolling cooldown suppresses the second fire —
            clock buckets alone allowed double pages across boundaries.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        topic = "system.heartbeats.executor.kraken.abc123def456"
        boundary = datetime(2026, 4, 24, 12, 59, 57, tzinfo=UTC)
        rows: list[Any] = []
        for i in range(3):
            rows = await rule.evaluate(
                topic, _heartbeat("warning"), repo, boundary + timedelta(seconds=i)
            )
        assert len(rows) == 1
        after = await rule.evaluate(
            topic,
            _heartbeat("warning"),
            repo,
            datetime(2026, 4, 24, 13, 0, 1, tzinfo=UTC),
        )
        assert after == []

    @pytest.mark.asyncio
    async def test_boundary_suppression_survives_sidecar_restart(self) -> None:
        """The rolling guard holds even when in-memory state is wiped.

        Given: A fire persisted at 12:59 (DB row under the 12:00 bucket)
            and a FRESH rule instance (sidecar restarted — _last_fired
            gone) evaluating frames at 13:00,
        When: The window re-fills seconds after the boundary,
        Then: The previous-bucket DB probe suppresses the second page.
        """
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])

        async def windowed_rows(user_public_id: str, dedup_key: str, since: datetime) -> list[Any]:
            if "2026-04-24T12:00:00" in dedup_key:
                return [{"created_at": datetime(2026, 4, 24, 12, 59, 59, tzinfo=UTC)}]
            return []

        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=windowed_rows)
        fresh_rule = CriticalSystemErrorRule()
        topic = "system.heartbeats.executor.kraken.abc123def456"
        rows: list[Any] = []
        for i in range(3):
            rows = await fresh_rule.evaluate(
                topic,
                _heartbeat("warning"),
                repo,
                datetime(2026, 4, 24, 13, 0, 0, tzinfo=UTC) + timedelta(seconds=i),
            )
        assert rows == []

    @pytest.mark.asyncio
    async def test_six_and_three_segment_topics_rejected(self) -> None:
        """Out-of-shape topics still drop at parse."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        for topic in (
            "system.heartbeats.executor",
            "system.heartbeats.executor.kraken.aaaa.extra",
        ):
            rows = await rule.evaluate(topic, _heartbeat("warning"), repo, _base_now())
            assert rows == []

    @pytest.mark.asyncio
    async def test_healthy_five_segment_resets_window(self) -> None:
        """A real executor recovering pops the per-instance window."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        topic = "system.heartbeats.executor.kraken.abc123def456"
        for i in range(2):
            await rule.evaluate(
                topic, _heartbeat("warning"), repo, _base_now() + timedelta(seconds=i)
            )
        await rule.evaluate(topic, _heartbeat("healthy"), repo, _base_now() + timedelta(seconds=2))
        rows = await rule.evaluate(
            topic, _heartbeat("warning"), repo, _base_now() + timedelta(seconds=3)
        )
        assert rows == []


class TestAClosedVenueStillReportsItsOwnFailures:
    """A shut market stops the feed, not the writer."""

    @pytest.mark.asyncio
    async def test_a_write_failure_during_a_scheduled_closure_still_pages(self) -> None:
        """Silence outside a session is expected; a failed write never is.

        Given: three non-healthy heartbeats from a session venue, each carrying
            ``market_closed=True`` because the exchange is shut,
        When: the rule evaluates them,
        Then: the alert fires.

        MEASURED, and this is why the earlier suppression had to go. The
        publisher raises WARNING for exactly two causes — ``publishers/base.py``
        sets it when any ``_flush_errors`` counter is non-zero or when
        ``venue_health.degraded`` — and neither is caused by the calendar.
        ``market_closed`` is computed independently, on the same frame. So the
        only heartbeats that could ever reach a market-closed suppression were
        ones reporting a genuine write failure or a degraded venue during a
        closure, and suppressing those is the one thing it must not do.

        The nightly page it was written to stop came from expected SILENCE, and
        silence never sets WARNING on this path in the first place — that gap is
        closed at the emitter, not by making the alert rule deaf.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.feed.kraken_equities"

        rows: list[object] = []
        for offset in (0, 30, 60):
            rows = await rule.evaluate(
                topic,
                _heartbeat(market_closed=True, component="feed"),
                repo,
                now + timedelta(seconds=offset),
            )

        assert len(rows) == 1

    @pytest.mark.asyncio
    async def test_a_closure_frame_no_longer_resets_a_window(self) -> None:
        """A closure in the middle of a fault must not restart the count.

        Given: two non-healthy heartbeats while the market is open, then one
            carrying ``market_closed=True``, then a fourth,
        When: the rule evaluates them in order,
        Then: the gate opens on the third distinct evaluation, closure included.

        The removed branch treated a closure as proof that nothing is wrong,
        which meant a fault spanning a session boundary had its evidence thrown
        away at exactly the moment it was about to be reported.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.feed.kraken_equities"

        await rule.evaluate(topic, _heartbeat(component="feed"), repo, now)
        await rule.evaluate(topic, _heartbeat(component="feed"), repo, now + timedelta(seconds=10))
        rows = await rule.evaluate(
            topic,
            _heartbeat(market_closed=True, component="feed"),
            repo,
            now + timedelta(seconds=20),
        )

        assert len(rows) == 1

    @pytest.mark.asyncio
    async def test_a_healthy_heartbeat_still_resets_the_window(self) -> None:
        """The one reset that survives is the one that means nothing is wrong.

        Given: two non-healthy heartbeats, then a healthy one, then two more,
        When: the rule evaluates them in order,
        Then: nothing fires, because the healthy frame cleared the window.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.feed.kraken_equities"

        await rule.evaluate(topic, _heartbeat(component="feed"), repo, now)
        await rule.evaluate(topic, _heartbeat(component="feed"), repo, now + timedelta(seconds=10))
        await rule.evaluate(
            topic, _heartbeat("healthy", component="feed"), repo, now + timedelta(seconds=20)
        )
        await rule.evaluate(topic, _heartbeat(component="feed"), repo, now + timedelta(seconds=30))
        rows = await rule.evaluate(
            topic, _heartbeat(component="feed"), repo, now + timedelta(seconds=40)
        )

        assert rows == []


class TestReasonReachesTheRecipient:
    """The one field that separates a real finding from a lagging monitor."""

    @pytest.mark.asyncio
    async def test_the_emitters_reason_is_carried_into_the_payload_and_body(self) -> None:
        """An alert must not name a cause the emitter did not state.

        Given: three non-healthy heartbeats whose meta carries
            ``reason="monitor_lagged"``,
        When: the gate opens,
        Then: the payload carries that reason and the body says it.

        MEASURED. `trade_integrity` produced 140 of one day's 340 alerts with
        ZERO integrity findings — every one was the lag branch. `_reason()`
        already computed exactly that distinction and put it in `meta`, and it
        was dropped before delivery, so the alert said "trade_integrity
        degraded" while the truth was "the integrity monitor is hours behind".
        The consequence that matters is not the wording: with the reason absent,
        a genuine `integrity_findings` arriving tomorrow is indistinguishable
        from this noise.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.trade_integrity.m2"

        rows = []
        for offset in (0, 30, 60):
            rows = await rule.evaluate(
                topic,
                _heartbeat(reason="monitor_lagged"),
                repo,
                now + timedelta(seconds=offset),
            )

        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["reason"] == "monitor_lagged"
        assert "monitor_lagged" in rows[0]["body"]

    @pytest.mark.asyncio
    async def test_an_emitter_that_states_nothing_is_reported_as_unstated(self) -> None:
        """A missing reason is admitted, never invented.

        Given: three non-healthy heartbeats whose meta carries no reason,
        When: the gate opens,
        Then: the payload reports ``unstated``.

        Inventing a plausible cause is the defect this whole change replaces; an
        admitted absence is strictly better than a fabricated diagnosis.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()

        rows = []
        for offset in (0, 30, 60):
            rows = await rule.evaluate(
                "system.heartbeats.executor.kraken",
                _heartbeat(),
                repo,
                now + timedelta(seconds=offset),
            )

        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["reason"] == "unstated"
