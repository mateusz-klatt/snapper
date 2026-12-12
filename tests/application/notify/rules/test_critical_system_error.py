"""Tests for ``CriticalSystemErrorRule``."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.routing import allows_device_alert
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.notify.rules.critical_system_error import _resolve_reminder
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.data.repository_types import DeviceAlertPrefRow
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import TickData


def _base_now() -> datetime:
    """Anchor timestamp — per-test offsets derive from this."""
    return datetime(2026, 4, 24, 12, 0, 0, tzinfo=UTC)


def _heartbeat(status: str = "warning", component: str = "executor") -> bytes:
    """Build a HeartbeatData payload matching ``system.heartbeats.*`` frames."""
    hb = HeartbeatData(
        session_id="s1",
        sequence_id=1,
        public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
        timestamp=_base_now(),
        component=component,
        sequence=1,
        status=status,
        lag_ms=0,
        meta={},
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
    async def test_host_disk_nonhealthy_heartbeat_fires_fan_out(self) -> None:
        """The existing rule accepts host/disk without a component allowlist."""
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.host.disk"
        payload = _heartbeat(status="error", component="host.disk")

        await rule.evaluate(topic, payload, repo, now)
        await rule.evaluate(topic, payload, repo, now + timedelta(seconds=30))
        rows = await rule.evaluate(topic, payload, repo, now + timedelta(seconds=60))

        assert len(rows) == 1
        assert rows[0]["payload"] is not None
        assert rows[0]["payload"]["body_loc_args"] == ["host", "disk", "error", 3]
        dedup_key = rows[0]["dedup_key"]
        assert dedup_key is not None
        assert dedup_key == "sys_error.host.disk"

    @pytest.mark.asyncio
    async def test_ai_delegate_warning_burst_uses_existing_alert_path(self) -> None:
        """AI-delegate heartbeats need no dedicated alert rule or type.

        Given: Three AI-delegate WARNING frames and one permitted user,
        When: The existing critical-system-error rule evaluates them,
        Then: It emits the existing localized alert keyed to the global scope.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        now = _base_now()
        topic = "system.heartbeats.ai_delegate.global"
        payload = _heartbeat(component="ai_delegate.global")

        await rule.evaluate(topic, payload, repo, now)
        await rule.evaluate(topic, payload, repo, now + timedelta(seconds=2))
        rows = await rule.evaluate(topic, payload, repo, now + timedelta(seconds=4))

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
        assert rows[0]["dedup_key"] == "sys_error.ai_delegate.global"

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
            (_base_now(), "warning"),
            (_base_now(), "warning"),
            (_base_now(), "healthy"),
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
    async def test_chronic_warning_pages_once_per_reminder_interval(self) -> None:
        """A component stuck in WARNING pages once, then at most every 24 h.

        Given: A fired episode and continued WARNING frames afterwards,
        When: The window re-fills one hour and 23 hours later, and again
            after 24 hours,
        Then: Only the 24 h reminder pages again; hourly re-pages are gone.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        topic = "system.heartbeats.executor.kraken.abc123def456"
        start = datetime(2026, 4, 24, 12, 59, 57, tzinfo=UTC)

        async def fill(at: datetime) -> list[Any]:
            """Feed three WARNING frames starting at ``at``.

            Args:
                at: Timestamp of the first frame.

            Returns:
                Rows from the third frame.
            """
            result: list[Any] = []
            for i in range(3):
                result = await rule.evaluate(
                    topic, _heartbeat("warning"), repo, at + timedelta(seconds=i)
                )
            return result

        assert len(await fill(start)) == 1
        assert await fill(start + timedelta(hours=1)) == []
        assert await fill(start + timedelta(hours=23)) == []
        reminder = await fill(start + timedelta(hours=24, seconds=5))
        assert len(reminder) == 1
        assert reminder[0]["dedup_key"] == "sys_error.executor.kraken.abc123def456"

    @pytest.mark.asyncio
    async def test_episode_suppression_survives_sidecar_restart(self) -> None:
        """A persisted page inside the last 24 h suppresses a restarted rule.

        Given: A page persisted three hours ago under the stable episode key
            and a FRESH rule instance (sidecar restarted, memory gone),
        When: The window re-fills,
        Then: The ``alert_events`` lookup since ``now - 24 h`` suppresses it.
        """
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        now = datetime(2026, 4, 24, 13, 0, 0, tzinfo=UTC)
        seen_since: list[datetime] = []

        async def episode_rows(user_public_id: str, dedup_key: str, since: datetime) -> list[Any]:
            """Return the earlier page for the episode key.

            Args:
                user_public_id: Recipient being checked.
                dedup_key: Episode key under test.
                since: Lower bound requested by the rule.

            Returns:
                One prior row when the key matches.
            """
            seen_since.append(since)
            if dedup_key == "sys_error.executor.kraken.abc123def456":
                return [{"created_at": now - timedelta(hours=3)}]
            return []

        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=episode_rows)
        fresh_rule = CriticalSystemErrorRule()
        topic = "system.heartbeats.executor.kraken.abc123def456"
        rows: list[Any] = []
        for i in range(3):
            rows = await fresh_rule.evaluate(
                topic, _heartbeat("warning"), repo, now + timedelta(seconds=i)
            )
        assert rows == []
        assert seen_since == [now + timedelta(seconds=2) - timedelta(hours=24)]

    @pytest.mark.asyncio
    async def test_flapping_component_pages_at_most_hourly(self) -> None:
        """A single HEALTHY blip neither closes the episode nor re-pages.

        Given: A paged episode followed by one HEALTHY frame,
        When: The component degrades again 5 and 61 minutes later,
        Then: Neither degradation pages, because the episode stayed open.
        """
        rule = CriticalSystemErrorRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        topic = "system.heartbeats.feed.kraken"
        start = datetime(2026, 4, 24, 12, 0, 0, tzinfo=UTC)

        async def warn(at: datetime) -> list[Any]:
            """Feed three WARNING frames starting at ``at``.

            Args:
                at: Timestamp of the first frame.

            Returns:
                Rows from the third frame.
            """
            result: list[Any] = []
            for i in range(3):
                result = await rule.evaluate(
                    topic, _heartbeat("warning"), repo, at + timedelta(seconds=i)
                )
            return result

        assert len(await warn(start)) == 1
        await rule.evaluate(topic, _heartbeat("healthy"), repo, start + timedelta(minutes=3))
        assert await warn(start + timedelta(minutes=5)) == []
        await rule.evaluate(topic, _heartbeat("healthy"), repo, start + timedelta(minutes=30))
        assert await warn(start + timedelta(minutes=61)) == []

    @pytest.mark.asyncio
    async def test_sustained_recovery_reopens_after_hourly_floor(self) -> None:
        """Three HEALTHY frames close the episode; re-paging waits for 1 h.

        Given: A paged episode, a sustained HEALTHY recovery, and the earlier
            page still present in ``alert_events``,
        When: The component degrades 30 minutes and then 61 minutes after
            the first page,
        Then: The first degradation is held by the hourly floor and the
            second pages.
        """
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        start = datetime(2026, 4, 24, 12, 0, 0, tzinfo=UTC)
        paged_at = start + timedelta(seconds=2)

        async def prior_page(user_public_id: str, dedup_key: str, since: datetime) -> list[Any]:
            """Return the earlier page only when the window reaches back to it.

            Args:
                user_public_id: Recipient being checked.
                dedup_key: Episode key under test.
                since: Lower bound requested by the rule.

            Returns:
                The earlier page when ``since`` precedes it.
            """
            if since <= paged_at:
                return [{"created_at": paged_at}]
            return []

        rule = CriticalSystemErrorRule()
        topic = "system.heartbeats.host.disk"

        async def warn(at: datetime) -> list[Any]:
            """Feed three WARNING frames starting at ``at``.

            Args:
                at: Timestamp of the first frame.

            Returns:
                Rows from the third frame.
            """
            result: list[Any] = []
            for i in range(3):
                result = await rule.evaluate(
                    topic, _heartbeat("warning"), repo, at + timedelta(seconds=i)
                )
            return result

        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        assert len(await warn(start)) == 1
        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=prior_page)
        for i in range(4):
            await rule.evaluate(
                topic, _heartbeat("healthy"), repo, start + timedelta(minutes=5, seconds=i)
            )
        assert await warn(start + timedelta(minutes=30)) == []
        again = await warn(start + timedelta(minutes=61))
        assert len(again) == 1

    @pytest.mark.asyncio
    async def test_reopen_floor_holds_against_persisted_page(self) -> None:
        """After a close, the DB lookup still reaches back one hour.

        Given: A closed episode whose in-memory last page is older than 1 h,
            but a persisted page for this user 30 minutes ago,
        When: The component degrades,
        Then: The lookup lower bound is ``now - 1 h`` and the page is held.
        """
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        rule = CriticalSystemErrorRule()
        topic = "system.heartbeats.host.disk"
        start = datetime(2026, 4, 24, 12, 0, 0, tzinfo=UTC)
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        for i in range(3):
            await rule.evaluate(topic, _heartbeat("warning"), repo, start + timedelta(seconds=i))
        for i in range(3):
            await rule.evaluate(
                topic, _heartbeat("healthy"), repo, start + timedelta(minutes=90, seconds=i)
            )
        now = start + timedelta(hours=2)
        seen_since: list[datetime] = []

        async def recent_page(user_public_id: str, dedup_key: str, since: datetime) -> list[Any]:
            """Record the bound and report a page 30 minutes old.

            Args:
                user_public_id: Recipient being checked.
                dedup_key: Episode key under test.
                since: Lower bound requested by the rule.

            Returns:
                One persisted page.
            """
            seen_since.append(since)
            return [{"created_at": now - timedelta(minutes=30)}]

        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=recent_page)
        rows: list[Any] = []
        for i in range(3):
            rows = await rule.evaluate(
                topic, _heartbeat("warning"), repo, now + timedelta(seconds=i)
            )
        assert rows == []
        assert seen_since == [now + timedelta(seconds=2) - timedelta(hours=1)]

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


class _CodedHarness:
    """A rule fed by one strategy, with pages remembered like ``alert_events``."""

    TOPIC = "system.heartbeats.strategy.live_btc"

    def __init__(self) -> None:
        """Start with no persisted page."""
        self.rule = CriticalSystemErrorRule()
        self.pages: list[tuple[str, datetime]] = []
        self.repo = MagicMock()
        self.repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        self.repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=self._matching)

    async def _matching(
        self, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[tuple[str, datetime]]:
        """Return persisted pages for the key at or after ``since``."""
        return [page for page in self.pages if page[0] == dedup_key and page[1] >= since]

    async def beat(
        self, at: datetime, code: JsonValue = None, status: str = "warning", count: int = 3
    ) -> list[AlertEventInsertRow]:
        """Feed consecutive heartbeats, then persist and return every page."""
        meta: JsonObject = {"degraded_reason": "why"}
        if code is not None:
            meta["degraded_code"] = code
        payload = HeartbeatData.model_validate_json(_heartbeat(status, "strategy.live_btc"))
        frame = payload.model_copy(update={"meta": meta}).to_json().encode()
        rows: list[AlertEventInsertRow] = []
        for second in range(count):
            now = at + timedelta(seconds=second)
            paged = await self.rule.evaluate(self.TOPIC, frame, self.repo, now)
            self.pages.extend((str(row["dedup_key"]), now) for row in paged)
            rows.extend(paged)
        return rows


class TestDegradedCodes:
    """Separate episodes per reported code and the unsettled-exit reminder."""

    @pytest.mark.asyncio
    async def test_second_code_pages_while_first_is_suppressed(self) -> None:
        """One problem never hides a different one on the same strategy.

        Given: A paged episode for one code,
        When: Another code, then the first again, then no code is reported,
        Then: Only the repeated code stays quiet and each page names its code.
        """
        harness = _CodedHarness()
        start = _base_now()
        assert len(await harness.beat(start, "no_fresh_price")) == 1
        rows = await harness.beat(start + timedelta(minutes=1), "exit_unsettled")
        assert len(rows) == 1
        assert rows[0]["dedup_key"] == "sys_error#strategy.live_btc.exit_unsettled"
        assert "live_btc (exit_unsettled)" in rows[0]["body"]
        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["name"] == "live_btc"
        assert payload["degraded_code"] == "exit_unsettled"
        assert payload["degraded_reason"] == "why"
        assert await harness.beat(start + timedelta(minutes=2), "no_fresh_price") == []
        plain = await harness.beat(start + timedelta(minutes=3))
        assert plain[0]["dedup_key"] == "sys_error.strategy.live_btc"

    @pytest.mark.asyncio
    async def test_unsettled_exit_pages_every_fifteen_minutes(self) -> None:
        """A stuck exit repeats while other codes keep the 24 h limit.

        Given: Both an unsettled exit and another code already paged,
        When: They persist for 14 and then 16 minutes, also across a restart,
        Then: Only the unsettled exit pages again, and not before 15 minutes.
        """
        harness = _CodedHarness()
        start = _base_now()
        await harness.beat(start, "exit_unsettled")
        await harness.beat(start, "no_fresh_price")
        harness.rule = CriticalSystemErrorRule()
        assert await harness.beat(start + timedelta(minutes=14), "exit_unsettled") == []
        later = start + timedelta(minutes=16)
        assert len(await harness.beat(later, "exit_unsettled")) == 1
        assert await harness.beat(later, "no_fresh_price") == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("separator", [".", "#"])
    async def test_coded_key_never_collides_with_another_instance_name(
        self, separator: str
    ) -> None:
        """A code and a name with the same text stay separate.

        Given: A page for ``live_btc`` with the code ``exit_unsettled``,
        When: An instance whose own name ends in ``exit_unsettled`` degrades
            without any code,
        Then: It still pages.
        """
        harness = _CodedHarness()
        await harness.beat(_base_now(), "exit_unsettled")
        harness.TOPIC = f"system.heartbeats.strategy.live_btc{separator}exit_unsettled"
        rows = await harness.beat(_base_now())
        assert [row["dedup_key"] for row in rows] == [
            f"sys_error.strategy.live_btc{separator}exit_unsettled"
        ]

    @pytest.mark.asyncio
    async def test_streaks_count_the_instance_across_codes(self) -> None:
        """Changing codes neither delays a page nor fakes a recovery.

        Given: Single warnings that alternate between two codes,
        When: Single healthy heartbeats are mixed in after both paged,
        Then: Each code pages once and neither reopens after the hourly floor
            until three healthy heartbeats arrive in a row.
        """
        harness = _CodedHarness()
        start = _base_now()
        paged: list[int] = []
        for step, code in enumerate(("a", "b", "a", "b", "a")):
            paged.append(len(await harness.beat(start + timedelta(seconds=step), code, count=1)))
        assert paged == [0, 0, 1, 1, 0]
        for step in range(3):
            minute = start + timedelta(minutes=step + 1)
            await harness.beat(minute, status="healthy", count=1)
            await harness.beat(minute + timedelta(seconds=5), "b", count=1)
        assert await harness.beat(start + timedelta(hours=2), "a") == []
        await harness.beat(start + timedelta(hours=3), status="healthy")
        assert len(await harness.beat(start + timedelta(hours=4), "a")) == 1

    @pytest.mark.asyncio
    async def test_recovery_closes_every_code_and_keeps_the_short_floor(self) -> None:
        """A recovery never makes an unsettled exit page later than its reminder.

        Given: An unsettled exit and another code paged, then a recovery,
        When: Both return 16 minutes after their page, and again after an hour,
        Then: The exit pages at once and the other code waits for the hourly floor.
        """
        harness = _CodedHarness()
        start = _base_now()
        await harness.beat(start, "exit_unsettled")
        await harness.beat(start, "no_fresh_price")
        other = "system.heartbeats.strategy.other"
        for second in range(3):
            now = start + timedelta(seconds=second)
            await harness.rule.evaluate(other, _heartbeat(), harness.repo, now)
        assert await harness.beat(start + timedelta(minutes=1), status="healthy") == []
        assert ("strategy", "other") in harness.rule._rolling_window
        later = start + timedelta(minutes=16)
        assert len(await harness.beat(later, "exit_unsettled")) == 1
        assert await harness.beat(later, "no_fresh_price") == []
        assert len(await harness.beat(start + timedelta(minutes=61), "no_fresh_price")) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("code", "delivered"),
        [
            ("exit_unsettled", True),
            ("no_fresh_price", True),
            ("position_unguarded", True),
            ("unowned_position", True),
            ("foreign_inventory", False),
            (None, False),
        ],
    )
    async def test_only_unprotected_positions_page_in_quiet_hours(
        self, code: JsonValue, delivered: bool
    ) -> None:
        """Quiet hours never hide a position without a working stop or exit.

        Given: A device whose quiet hours cover the whole test window,
        When: Each code pages and the device policy is applied,
        Then: Only codes for an unprotected position are delivered.
        """
        rows = await _CodedHarness().beat(_base_now(), code)
        assert rows[0]["is_safety_critical"] is delivered
        pref = cast(
            DeviceAlertPrefRow,
            {
                "device_public_id": "device-1",
                "operator_public_id": None,
                "wallet_public_id": None,
                "alert_type": "critical_system_error",
                "enabled": True,
                "min_priority": "low",
                "quiet_hours_start_min": 11 * 60,
                "quiet_hours_end_min": 13 * 60,
                "timezone": "UTC",
                "mute_until": None,
            },
        )
        event = cast(AlertEventRow, rows[0])
        assert allows_device_alert("device-1", event, [pref], [], _base_now()) is delivered

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", [7, "", "Not A Code", "a" * 65])
    async def test_malformed_code_is_treated_as_absent(self, code: JsonValue) -> None:
        """A malformed code falls back to the plain instance episode.

        Given: A heartbeat with an unusable code,
        When: The gate opens,
        Then: It pages under the key without any code.
        """
        rows = await _CodedHarness().beat(_base_now(), code)
        assert rows[0]["dedup_key"] == "sys_error.strategy.live_btc"

    @pytest.mark.parametrize(
        ("value", "seconds"),
        [
            ("60", 60),
            (None, 900),
            ("", 900),
            ("soon", 900),
            ("0", 900),
            ("-5", 900),
            ("nan", 900),
            ("90000", 900),
        ],
    )
    def test_reminder_setting_falls_back_safely(self, value: str | None, seconds: int) -> None:
        """Verify the reminder setting.

        Given: A raw environment value,
        When: The reminder is resolved,
        Then: A usable value applies and anything else means 15 minutes.
        """
        assert _resolve_reminder(value) == timedelta(seconds=seconds)
