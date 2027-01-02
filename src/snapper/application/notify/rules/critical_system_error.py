"""``critical_system_error`` rule — 3-consecutive WARNING heartbeat."""

import math
import os
import re
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import REFUSED_REDUCTION_WINDOW_SECONDS
from snapper.application.notify.rules.dedup import STOP_WAITING_DEDUP_KEY_META_KEY
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.core.degraded_codes import DEGRADED_CANDLES_BEHIND
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_MISSING_CLOSED_CANDLE
from snapper.core.degraded_codes import DEGRADED_NO_MARKET_VIEW
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_REVIEWER_OFFLINE
from snapper.core.degraded_codes import DEGRADED_REVIEWS_UNANSWERED
from snapper.core.degraded_codes import DEGRADED_START_UNFINISHED
from snapper.core.degraded_codes import RECOVERED_CODE_META_KEY
from snapper.core.degraded_codes import RECOVERED_REASON_META_KEY
from snapper.core.degraded_codes import RECOVERY_REPORTED_CODES
from snapper.core.degraded_codes import UNPROTECTED_POSITION_CODES
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import HealthStatusEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message

_CONSECUTIVE_WARNING_THRESHOLD = 3
_ROLLING_WINDOW_SECONDS = 600

_EPISODE_REMINDER_SECONDS = 86400
"""Minimum spacing between pages for one still-degraded component instance.

A degradation episode pages once when it opens and, while it persists, at
most once per this interval. The in-memory gate is cheap; the per-user
``alert_events`` lookup with the stable episode key enforces the same bound
across a sidecar restart that wipes the in-memory state."""

_EPISODE_CLOSE_HEALTHY_STREAK = 3
"""Consecutive HEALTHY heartbeats required before a paged episode closes.

Mirrors the three-WARNING open gate, so one HEALTHY blip in a flapping
component does not end the episode."""

_REOPEN_FLOOR_SECONDS = 3600
"""Minimum spacing between pages for one instance even across a recovery.

A closed episode may page again sooner than the 24 h reminder, but never
within an hour of the previous page, so oscillation cannot page more often
than the former hourly cap."""

_RECOVERY_LOOKBACK_SECONDS = 7 * 86400
"""How far back a recovery looks for the page it answers. While a problem lasts,
a page repeats every 24 hours, so only a component that sent nothing at all in
the meantime can have an older one."""

DEFAULT_EXIT_UNSETTLED_REMINDER_SECONDS: Final[float] = 900.0
"""Spacing between pages while a live exit stays unsettled."""

_EXIT_UNSETTLED_REMINDER_ENV_VAR: Final[str] = "EXIT_UNSETTLED_REMINDER_SECONDS"
ENV_VARS: Final[frozenset[str]] = frozenset({_EXIT_UNSETTLED_REMINDER_ENV_VAR})

_DEGRADED_CODE_PATTERN: Final[re.Pattern[str]] = re.compile(r"[a-z][a-z0-9_]{0,63}")
_CODES_WITH_REASON: Final[frozenset[str]] = frozenset(
    {
        DEGRADED_CANDLES_BEHIND,
        DEGRADED_MISSING_CLOSED_CANDLE,
        DEGRADED_NO_MARKET_VIEW,
        DEGRADED_REVIEWER_OFFLINE,
        DEGRADED_REVIEWS_UNANSWERED,
        DEGRADED_START_UNFINISHED,
    }
)
"""Codes whose alert text also shows the reported reason."""

_PERMISSION_FOR_FAN_OUT = "read:system_status"

type InstanceKey = tuple[str, str]
"""``(component, name)`` of one heartbeat publisher."""

type EpisodeKey = tuple[str, str, str]
"""``(component, name, code)``; the code is empty when none is reported."""


def _resolve_reminder(env_value: str | None) -> timedelta:
    """Parse the unsettled-exit page spacing with a safe default.

    Args:
        env_value: Raw environment value, or ``None`` when unset.

    Returns:
        The spacing, or the default when unset, malformed, non-positive or
        longer than the normal episode reminder.
    """
    default = timedelta(seconds=DEFAULT_EXIT_UNSETTLED_REMINDER_SECONDS)
    try:
        parsed = float(env_value or "")
    except ValueError:
        return default
    if not math.isfinite(parsed) or not 0 < parsed <= _EPISODE_REMINDER_SECONDS:
        return default
    return timedelta(seconds=parsed)


def _reported_code(meta: JsonObject | None, key: str) -> str:
    """Read a stable degradation code.

    Args:
        meta: Heartbeat metadata.
        key: Entry that holds the code.

    Returns:
        The code, or an empty string when absent or malformed.
    """
    code = (meta or {}).get(key)
    if isinstance(code, str) and _DEGRADED_CODE_PATTERN.fullmatch(code):
        return code
    return ""


def _degraded_label(name: str, code: str, reason: JsonValue) -> str:
    """Include the code, and the reason where it helps, in the localized instance label."""
    if code in _CODES_WITH_REASON and isinstance(reason, str) and reason:
        return f"{name} ({code}: {reason})"
    return f"{name} ({code})" if code else name


def _page_key(state_key: EpisodeKey) -> str:
    """Return the dedup key that all pages of an episode share."""
    component, name, code = state_key
    return f"sys_error#{component}.{name}.{code}" if code else f"sys_error.{component}.{name}"


def _recovery_key(state_key: EpisodeKey) -> str:
    """Return the dedup key of the message that an episode is over."""
    return f"sys_recovered#{'.'.join(state_key)}"


async def _unanswered_page_at(
    repo: Repository, user_public_id: str, state_key: EpisodeKey, since: datetime
) -> datetime | None:
    """Return when a user was last paged, unless a recovery message followed.

    Args:
        repo: Repository for the ``alert_events`` lookups.
        user_public_id: Recipient being checked.
        state_key: ``(component, name, code)`` identity of the episode.
        since: Oldest page to consider.

    Returns:
        Time of the newest page, or ``None`` without a page or when the user has
        already been told that the problem is over.
    """
    pages = await repo.list_alert_events_with_dedup_key(
        user_public_id=user_public_id, dedup_key=_page_key(state_key), since=since
    )
    if not pages:
        return None
    paged_at = max(page["timestamp"] for page in pages)
    answered = await check_dedup_since(
        repo=repo,
        user_public_id=user_public_id,
        dedup_key=_recovery_key(state_key),
        since=paged_at,
    )
    return None if answered else paged_at


class CriticalSystemErrorRule(AlertRule):
    """Fan-out system-degradation alert to every admin with READ_SYSTEM_STATUS.

    Heartbeat publishers emit ``HEALTHY | WARNING`` only —
    ``ERROR`` lives at the REST layer and never hits the bus. A
    single WARNING is noisy (transient spikes), so the rule gates on
    3 consecutive WARNING heartbeats inside a 10-minute rolling
    window per ``(component, name)`` pair. The rolling window is
    **in-memory on the rule instance** — restart resets state so the
    first 3 ticks after a restart will re-trigger if degradation is
    ongoing, which is the intentional trade-off (minor alert spam on
    deploy cycles vs the complexity of persisted window state).

    Deduplication is per degradation episode: ``dedup_key`` =
    ``f"sys_error.{component}.{name}"``. A chronic WARNING pages once and
    then at most once per ``_EPISODE_REMINDER_SECONDS`` (24 h), instead of
    every hour. Three consecutive HEALTHY heartbeats after a page close the
    episode in memory, so a later degradation pages again, though never
    within an hour of the previous page; after a restart, with that memory
    gone, the 24 h bound from ``alert_events`` applies.

    A heartbeat may carry a stable ``degraded_code`` in its metadata. Each
    code is an episode of its own, keyed ``sys_error#{component}.{name}.{code}``,
    so one problem never hides a different one on the same instance. The
    three-heartbeat gates count the instance, whatever the code: a component
    that alternates between two problems is degraded throughout. The
    ``exit_unsettled`` code pages again every
    ``EXIT_UNSETTLED_REMINDER_SECONDS`` (15 minutes) for as long as it lasts,
    and that spacing also replaces its hourly floor after a recovery.

    For a code in ``RECOVERY_REPORTED_CODES`` a HEALTHY heartbeat can name the
    code as recovered. Everybody whose last page for it has no answer yet then
    gets one message, and the episode closes at once. Both are read from
    ``alert_events``, so a restart neither loses nor repeats the message, and
    after it a new problem has to wait for the hourly floor only.

    ``is_safety_critical`` is decided per alert: codes in
    ``UNPROTECTED_POSITION_CODES`` mean a live position may have no working
    stop or exit, so they also page during quiet hours. The class attribute
    is the value for every other heartbeat.

    Fan-out: one ``AlertEventInsertRow`` per active user whose role
    grants ``Permission.READ_SYSTEM_STATUS`` (per
    ``list_users_with_permission``).
    """

    alert_type = "critical_system_error"
    subscribe_topic_prefixes = ("system.heartbeats.",)
    priority = "high"
    is_safety_critical = False
    thread_key_prefix = "snapper.system"
    suppression_window_seconds = _EPISODE_REMINDER_SECONDS

    def __init__(self) -> None:
        """Start with empty windows and the configured exit reminder."""
        self._exit_reminder = _resolve_reminder(os.environ.get(_EXIT_UNSETTLED_REMINDER_ENV_VAR))
        self._rolling_window: dict[InstanceKey, list[tuple[datetime, str]]] = {}
        self._last_fired: dict[EpisodeKey, datetime] = {}
        self._pending_last_fired: dict[EpisodeKey, tuple[datetime, datetime | None]] = {}
        self._episode_closed_at: dict[EpisodeKey, datetime] = {}
        self._pending_recovery_closed: dict[EpisodeKey, tuple[datetime, datetime | None]] = {}
        self._healthy_streak: dict[InstanceKey, int] = {}
        self._settled: set[EpisodeKey] = set()

    def _snapshot(self, instance: InstanceKey) -> tuple[
        list[tuple[datetime, str]] | None,
        int | None,
        dict[EpisodeKey, datetime],
        dict[EpisodeKey, tuple[datetime, datetime | None]],
        set[EpisodeKey],
    ]:
        """Capture mutable per-instance rule state so failed retries leave no side effects."""
        prev_window = (
            list(self._rolling_window[instance]) if instance in self._rolling_window else None
        )
        return (
            prev_window,
            self._healthy_streak.get(instance),
            {key: value for key, value in self._episode_closed_at.items() if key[:2] == instance},
            {
                key: value
                for key, value in self._pending_recovery_closed.items()
                if key[:2] == instance
            },
            {key for key in self._settled if key[:2] == instance},
        )

    def _restore(
        self,
        instance: InstanceKey,
        snapshot: tuple[
            list[tuple[datetime, str]] | None,
            int | None,
            dict[EpisodeKey, datetime],
            dict[EpisodeKey, tuple[datetime, datetime | None]],
            set[EpisodeKey],
        ],
    ) -> None:
        """Restore per-instance state after an exception so retries evaluate cleanly once."""
        prev_window, prev_streak, prev_closed, prev_pending_closed, prev_settled = snapshot
        if prev_window is None:
            self._rolling_window.pop(instance, None)
        else:
            self._rolling_window[instance] = prev_window
        if prev_streak is None:
            self._healthy_streak.pop(instance, None)
        else:
            self._healthy_streak[instance] = prev_streak
        for key in [item for item in self._episode_closed_at if item[:2] == instance]:
            del self._episode_closed_at[key]
        self._episode_closed_at.update(prev_closed)
        for key in [item for item in self._pending_recovery_closed if item[:2] == instance]:
            del self._pending_recovery_closed[key]
        self._pending_recovery_closed.update(prev_pending_closed)
        self._settled = {item for item in self._settled if item[:2] != instance} | prev_settled

    def _revert_last_fired(self, state_key: EpisodeKey, now: datetime) -> None:
        """Restore prior ``_last_fired`` when persistence of ``now``'s page exhausted."""
        saved = self._pending_last_fired.get(state_key)
        if saved is None or saved[0] != now or self._last_fired.get(state_key) != now:
            return
        if saved[1] is None:
            self._last_fired.pop(state_key, None)
        else:
            self._last_fired[state_key] = saved[1]
        del self._pending_last_fired[state_key]

    def _revert_recovery_closed(self, state_key: EpisodeKey, now: datetime) -> None:
        """Restore prior ``_episode_closed_at`` when a recovery row's insert exhausted."""
        saved = self._pending_recovery_closed.get(state_key)
        if saved is None or saved[0] != now or self._episode_closed_at.get(state_key) != now:
            return
        if saved[1] is None:
            self._episode_closed_at.pop(state_key, None)
        else:
            self._episode_closed_at[state_key] = saved[1]
        del self._pending_recovery_closed[state_key]

    def on_alert_persist_exhausted(
        self,
        alert_row: AlertEventInsertRow,
        now: datetime,
    ) -> None:
        """Revert in-memory page or recovery suppression after exhausted persistence.

        Allows the next eligible heartbeat to re-check durable per-recipient
        dedup instead of suppressing an unpersisted page for up to 24 hours.

        Args:
            alert_row: Row returned by :meth:`evaluate` whose insert exhausted retries.
            now: Entry-boundary timestamp passed to :meth:`evaluate`.
        """
        payload = alert_row.get("payload")
        if not isinstance(payload, dict):
            return
        component = payload.get("component")
        name = payload.get("name")
        if not isinstance(component, str) or not isinstance(name, str):
            return
        if "recovered_code" in payload:
            code = payload.get("recovered_code")
            if isinstance(code, str):
                self._revert_recovery_closed((component, name, code), now)
            return
        raw_code = payload.get("degraded_code")
        self._revert_last_fired(
            (component, name, raw_code if isinstance(raw_code, str) else ""), now
        )

    def _record_healthy(self, instance: InstanceKey, now: datetime) -> None:
        """Reset the rolling window and close paged episodes on HEALTHY.

        Every paged episode of the instance closes after
        ``_EPISODE_CLOSE_HEALTHY_STREAK`` consecutive HEALTHY heartbeats. A
        warning with any code restarts that streak.

        Args:
            instance: ``(component, name)`` identity of the publisher.
            now: Timestamp of the HEALTHY heartbeat.
        """
        self._rolling_window.pop(instance, None)
        streak = self._healthy_streak.get(instance, 0) + 1
        self._healthy_streak[instance] = streak
        if streak < _EPISODE_CLOSE_HEALTHY_STREAK:
            return
        for state_key in self._last_fired:
            if state_key[:2] == instance and not self._episode_closed(state_key):
                self._episode_closed_at[state_key] = now

    def _record_warning(
        self,
        instance: InstanceKey,
        status: HealthStatusEnum,
        now: datetime,
    ) -> list[tuple[datetime, str]]:
        """Clear healthy streak and append one warning observation to the rolling window."""
        self._healthy_streak.pop(instance, None)
        window = self._rolling_window.setdefault(instance, [])
        cutoff = now - timedelta(seconds=_ROLLING_WINDOW_SECONDS)
        window[:] = [(t, s) for t, s in window if t >= cutoff]
        window.append((now, status))
        return window

    def _episode_since(self, state_key: EpisodeKey, now: datetime) -> datetime:
        """Return the lower bound for the per-user episode dedup lookup.

        Args:
            state_key: ``(component, name, code)`` identity of the episode.
            now: Timestamp of the heartbeat that opened the gate.

        Returns:
            ``now - 24 h`` while the episode is open; after a close, the later
            of that and ``min(closed_at, now - 1 h)``, so a recovery reopens
            paging but never within the hourly floor.
        """
        reminder_since = now - self._reminder(state_key)
        if not self._episode_closed(state_key):
            return reminder_since
        closed_at = self._episode_closed_at[state_key]
        floor_since = now - self._reopen_floor(state_key)
        return max(reminder_since, min(closed_at, floor_since))

    def _reminder(self, state_key: EpisodeKey) -> timedelta:
        """Return the page spacing while an episode lasts.

        Args:
            state_key: ``(component, name, code)`` identity of the episode.

        Returns:
            The configured exit reminder, or 24 h for every other episode.
        """
        if state_key[2] == DEGRADED_EXIT_UNSETTLED:
            return self._exit_reminder
        return timedelta(seconds=_EPISODE_REMINDER_SECONDS)

    def _reopen_floor(self, state_key: EpisodeKey) -> timedelta:
        """Return the page spacing that holds even across a recovery.

        Args:
            state_key: ``(component, name, code)`` identity of the episode.

        Returns:
            One hour, or the episode's reminder when that is shorter.
        """
        return min(timedelta(seconds=_REOPEN_FLOOR_SECONDS), self._reminder(state_key))

    def _episode_closed(self, state_key: EpisodeKey) -> bool:
        """Return whether the instance's last page was followed by a close.

        Args:
            state_key: ``(component, name, code)`` identity of the episode.

        Returns:
            True when an in-memory close is newer than the last page.
        """
        last_fired = self._last_fired.get(state_key)
        closed_at = self._episode_closed_at.get(state_key)
        return last_fired is not None and closed_at is not None and closed_at > last_fired

    async def _holds_back(
        self, repo: Repository, user_public_id: str, state_key: EpisodeKey, now: datetime
    ) -> bool:
        """Return whether an earlier page to this user suppresses a new one.

        A page that a recovery message answered holds back a new one for the
        hourly floor only, also when a restart has lost the close in memory.

        Args:
            repo: Repository for the ``alert_events`` lookups.
            user_public_id: Recipient being checked.
            state_key: ``(component, name, code)`` identity of the episode.
            now: Timestamp of the heartbeat that opened the gate.

        Returns:
            True when the user must not be paged now.
        """
        since = self._episode_since(state_key, now)
        if state_key[2] in RECOVERY_REPORTED_CODES:
            if await _unanswered_page_at(repo, user_public_id, state_key, since) is not None:
                return True
            since = max(since, now - self._reopen_floor(state_key))
        return await check_dedup_since(
            repo=repo,
            user_public_id=user_public_id,
            dedup_key=_page_key(state_key),
            since=since,
        )

    async def _recovery_rows(
        self, topic: str, data: HeartbeatData, repo: Repository, now: datetime
    ) -> list[AlertEventInsertRow]:
        """Return one message per user who was paged for a problem that is over.

        The check stops once nobody is left to tell, until the code is reported
        again. It doesn't stop right after the messages, so a message that
        couldn't be stored is built again at the next heartbeat.

        Args:
            topic: Heartbeat topic, already checked by :meth:`evaluate`.
            data: The HEALTHY heartbeat.
            repo: Repository for the fan-out and the ``alert_events`` lookups.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            The messages; empty when the heartbeat reports no recovery or
            everybody has been told.
        """
        code = _reported_code(data.meta, RECOVERED_CODE_META_KEY)
        component, name = topic.split(".", 3)[2:]
        state_key = (component, name, code)
        if code not in RECOVERY_REPORTED_CODES or state_key in self._settled:
            return []
        if not self._episode_closed(state_key):
            self._pending_recovery_closed[state_key] = (
                now,
                self._episode_closed_at.get(state_key),
            )
            self._episode_closed_at[state_key] = now
        since = now - timedelta(seconds=_RECOVERY_LOOKBACK_SECONDS)
        reason = data.meta.get(RECOVERED_REASON_META_KEY)
        rows: list[AlertEventInsertRow] = []
        for user_public_id in await repo.list_users_with_permission(_PERMISSION_FOR_FAN_OUT):
            if await _unanswered_page_at(repo, user_public_id, state_key, since) is None:
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user_public_id,
                    operator_public_id=None,
                    wallet_public_id=None,
                    alert_type=self.alert_type,
                    priority=self.priority,
                    is_safety_critical=False,
                    title=f"System recovered: {component}",
                    body=f"{component}/{name} has recovered: {reason or code}",
                    payload={
                        "deep_link_path": "/system",
                        "component": component,
                        "name": name,
                        "status": data.status,
                        "recovered_code": code,
                        "recovered_reason": reason,
                        "body_suppressed": False,
                    },
                    dedup_key=_recovery_key(state_key),
                    thread_key=f"{self.thread_key_prefix}.{component}.{name}",
                    source_topic=topic,
                )
            )
        if not rows:
            self._settled.add(state_key)
        return rows

    async def _suppressed_by_stop_waiting(
        self,
        repo: Repository,
        admin_user_id: str,
        meta: JsonObject | None,
        code: str,
        now: datetime,
    ) -> bool:
        """Skip ``exit_unsettled`` for an owner-admin already paged by ``stop_waiting``."""
        if code != DEGRADED_EXIT_UNSETTLED:
            return False
        stop_waiting_key = (meta or {}).get(STOP_WAITING_DEDUP_KEY_META_KEY)
        if not isinstance(stop_waiting_key, str) or not stop_waiting_key:
            return False
        return await check_dedup_window(
            repo=repo,
            user_public_id=admin_user_id,
            dedup_key=stop_waiting_key,
            window_seconds=REFUSED_REDUCTION_WINDOW_SECONDS,
            now=now,
        )

    async def _should_skip_admin(
        self,
        repo: Repository,
        admin_user_id: str,
        state_key: EpisodeKey,
        meta: JsonObject | None,
        now: datetime,
    ) -> bool:
        """Return True when episode dedup or a recent ``stop_waiting`` page suppresses an admin."""
        return await self._holds_back(
            repo, admin_user_id, state_key, now
        ) or await self._suppressed_by_stop_waiting(repo, admin_user_id, meta, state_key[2], now)

    async def evaluate(
        self,
        topic: str,
        payload: bytes,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Return per-admin rows when the 3-consecutive-WARNING gate opens.

        Args:
            topic: ZMQ topic string —
                ``system.heartbeats.{component}.{name}``.
            payload: ``HeartbeatData`` JSON bytes.
            repo: Repository handle for admin fan-out + dedup lookups.
            now: Entry-boundary timestamp threaded from the sidecar.

        Returns:
            One ``AlertEventInsertRow`` per admin user with
            ``READ_SYSTEM_STATUS`` when the rolling window shows 3
            consecutive non-HEALTHY heartbeats. On HEALTHY (window
            reset) only the messages of :meth:`_recovery_rows`. Empty
            list on under-threshold counts, topic / payload
            malformation, empty admin set, or hour-bucket dedup hits.

            Both 4-segment (``system.heartbeats.{component}.{name}``)
            and 5-segment per-wallet executor topics
            (``system.heartbeats.executor.{exchange}.{wallet_short}``)
            are accepted; the per-wallet name joins to
            ``{exchange}.{wallet_short}`` so windows, dedup buckets, and
            alert args stay per-instance. The old 4-only parse silently
            discarded EVERY per-wallet executor heartbeat — non-HEALTHY
            executor frames could never alert.
        """
        parts = topic.split(".")
        if len(parts) not in (4, 5) or parts[0] != "system" or parts[1] != "heartbeats":
            return []
        component = parts[2]
        name = ".".join(parts[3:])
        try:
            data = parse_message(payload.decode("utf-8"))
        except (UnicodeDecodeError, MessageParseError):
            return []
        if not isinstance(data, HeartbeatData):
            return []
        instance = (component, name)
        snapshot = self._snapshot(instance)
        try:
            return await self._evaluate_parsed(topic, instance, data, repo, now)
        except BaseException:
            self._restore(instance, snapshot)
            raise

    async def _evaluate_parsed(
        self,
        topic: str,
        instance: InstanceKey,
        data: HeartbeatData,
        repo: Repository,
        now: datetime,
    ) -> list[AlertEventInsertRow]:
        """Evaluate one parsed heartbeat frame while caller rolls back state on errors."""
        component, name = instance
        if data.status == HealthStatusEnum.HEALTHY:
            self._record_healthy(instance, now)
            return await self._recovery_rows(topic, data, repo, now)
        code = _reported_code(data.meta, DEGRADED_CODE_META_KEY)
        state_key = (component, name, code)
        self._settled.discard(state_key)
        window = self._record_warning(instance, data.status, now)
        if len(window) < _CONSECUTIVE_WARNING_THRESHOLD:
            return []
        recent = window[-_CONSECUTIVE_WARNING_THRESHOLD:]
        if not all(s != HealthStatusEnum.HEALTHY for _, s in recent):
            return []
        last_fired = self._last_fired.get(state_key)
        closed = self._episode_closed(state_key)
        spacing = self._reopen_floor(state_key) if closed else self._reminder(state_key)
        if last_fired is not None and (now - last_fired) < spacing:
            return []
        reason = (data.meta or {}).get(DEGRADED_REASON_META_KEY)
        label = _degraded_label(name, code, reason)
        admin_user_ids = await repo.list_users_with_permission(_PERMISSION_FOR_FAN_OUT)
        if not admin_user_ids:
            logger.info(
                "critical_system_error: no users hold READ_SYSTEM_STATUS — dropping alert"
                " (component={comp}, name={nm})",
                comp=component,
                nm=name,
            )
            return []
        rows: list[AlertEventInsertRow] = []
        for admin_user_id in admin_user_ids:
            if await self._should_skip_admin(repo, admin_user_id, state_key, data.meta, now):
                continue
            body_args: list[JsonValue] = [
                component,
                label,
                data.status,
                _CONSECUTIVE_WARNING_THRESHOLD,
            ]
            rows.append(
                AlertEventInsertRow(
                    user_public_id=admin_user_id,
                    operator_public_id=None,
                    wallet_public_id=None,
                    alert_type=self.alert_type,
                    priority=self.priority,
                    is_safety_critical=code in UNPROTECTED_POSITION_CODES,
                    title=f"System degraded: {component}",
                    body=(
                        f"{body_args[0]}/{body_args[1]} reported {body_args[2]} for"
                        f" {body_args[3]} consecutive heartbeats"
                    ),
                    payload={
                        "deep_link_path": "/system",
                        "component": component,
                        "name": name,
                        "status": data.status,
                        "degraded_code": code or None,
                        "degraded_reason": reason,
                        "body_suppressed": False,
                        "title_loc_key": "alerts.title.critical_system_error",
                        "title_loc_args": [component],
                        "body_loc_key": "alerts.body.critical_system_error",
                        "body_loc_args": body_args,
                    },
                    dedup_key=_page_key(state_key),
                    thread_key=f"{self.thread_key_prefix}.{component}.{name}",
                    source_topic=topic,
                )
            )
        if rows:
            self._pending_last_fired[state_key] = (now, self._last_fired.get(state_key))
            self._last_fired[state_key] = now
        return rows
