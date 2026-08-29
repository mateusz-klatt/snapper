"""``critical_system_error`` rule — 3-consecutive WARNING heartbeat."""

from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.rules.base import AlertRule
from snapper.application.notify.rules.dedup import check_dedup_window
from snapper.core.json_types import JsonValue
from snapper.core.types import HealthStatusEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.messages import MessageParseError
from snapper.messaging.schemas.messages import parse_message

_CONSECUTIVE_WARNING_THRESHOLD = 3
_ROLLING_WINDOW_SECONDS = 600

_ROLLING_COOLDOWN_SECONDS = 3600
"""In-memory minimum spacing between fires for one component instance.

The hour-bucket dedup key alone is CLOCK-bucketed, not rolling: a fire
at 12:59:59 and another at 13:00:01 land in different buckets and page
twice within seconds. This in-memory gate enforces a true rolling hour
cheaply; the DB check additionally probes the PREVIOUS hour's bucket
key through the time-windowed dedup helper, so the rolling guarantee
survives a sidecar restart that wipes this dict."""
_PERMISSION_FOR_FAN_OUT = "read:system_status"


_UNSTATED_REASON: Final[str] = "unstated"
"""Reason reported when the emitter published none.

Emitters that compute a reason put it in ``HeartbeatData.meta``; the two that do
so today are the trade-integrity watchdog and the market-data watchdog. An
emitter that states nothing is reported as ``unstated`` rather than having a
reason invented for it, because a fabricated cause is worse than an admitted
absence — the whole defect this replaces was an alert naming a cause it had not
measured.
"""


def _reason_of(data: HeartbeatData) -> str:
    """Extract the emitter's own stated reason from a heartbeat.

    The emitter computes exactly the distinction the recipient needs — for the
    trade-integrity watchdog, whether the monitor is LAGGED or whether it found
    real integrity FINDINGS — and until now it was dropped between ``meta`` and
    the delivered payload. The alert therefore said "trade_integrity degraded"
    while the truth was "the integrity monitor is hours behind": two entirely
    different sentences, only one of them true, and no way to tell a genuine
    finding from the noise if one ever arrived.

    Args:
        data: The parsed heartbeat.

    Returns:
        The emitter's stated reason, or :data:`_UNSTATED_REASON`.
    """
    meta = data.meta or {}
    reason = meta.get("reason")
    return reason if isinstance(reason, str) and reason else _UNSTATED_REASON


def _evaluation_of(data: HeartbeatData) -> str:
    """Identify which EVALUATION a heartbeat belongs to.

    Both watchdogs deliberately emit a burst of identical frames so a single
    dropped frame does not lose the warning. A burst is one event. Counting
    frames therefore let ONE evaluation satisfy a gate asking for three
    consecutive heartbeats — the burst size and the threshold are both three, so
    the rule was measuring its own echo, and the sentence the operator read on
    his phone was one event repeated rather than three independent readings.

    Emitters that publish one frame per evaluation carry no id and fall back to
    the frame's own public id, which keeps every such frame independent. That
    fallback is correct rather than lenient: for a non-bursting emitter, frame
    and evaluation ARE the same thing.

    Args:
        data: The parsed heartbeat.

    Returns:
        A key equal across one evaluation's frames and distinct between them.
    """
    meta = data.meta or {}
    evaluation = meta.get("evaluation_id")
    if isinstance(evaluation, str) and evaluation:
        return evaluation
    return data.public_id


def _independent_evaluations(window: list[tuple[datetime, str, str]]) -> bool:
    """Whether the window holds enough DISTINCT non-healthy evaluations.

    Args:
        window: Recent ``(seen_at, status, evaluation)`` entries.

    Returns:
        ``True`` when the gate may open.
    """
    seen: list[str] = []
    for _, status, evaluation in window:
        if status == HealthStatusEnum.HEALTHY:
            seen.clear()
            continue
        if evaluation not in seen:
            seen.append(evaluation)
    return len(seen) >= _CONSECUTIVE_WARNING_THRESHOLD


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

    Deduplication is hour-bucketed: ``dedup_key`` =
    ``f"sys_error.{component}.{name}.{hour_bucket}"`` so at most one
    alert fires per ``(component, name)`` per hour even if the
    3-warning gate keeps firing.

    Fan-out: one ``AlertEventInsertRow`` per active user whose role
    grants ``Permission.READ_SYSTEM_STATUS`` (per
    ``list_users_with_permission``).
    """

    alert_type = "critical_system_error"
    subscribe_topic_prefixes = ("system.heartbeats.",)
    priority = "high"
    is_safety_critical = False
    thread_key_prefix = "snapper.system"
    suppression_window_seconds = 3600

    def __init__(self) -> None:
        """Start with an empty per-``(component, name)`` rolling window."""
        self._rolling_window: dict[tuple[str, str], list[tuple[datetime, str, str]]] = {}
        self._last_fired: dict[tuple[str, str], datetime] = {}

    def _window_resets(self, data: HeartbeatData, component: str, name: str) -> bool:
        """Whether this heartbeat clears the rolling window instead of extending it.

        Two states reset it, and both mean the same thing: nothing is wrong right
        now. A HEALTHY heartbeat is the obvious one. A venue in a SCHEDULED
        CLOSURE is the one this rule missed — silence from a session market
        outside its session is the correct state of the world, and counting it as
        degradation produced one page per hour for sixteen consecutive night
        hours on ``kraken_equities``.

        Resetting rather than skipping is deliberate. A skipped frame would leave
        the heartbeats on either side of it still summing to the threshold, which
        is the same off-by-one that lets a single event satisfy a gate meant for
        three independent ones.

        Args:
            data: The parsed heartbeat.
            component: Emitting component, for the log line only.
            name: Emitter instance, for the log line only.

        Returns:
            ``True`` when the window must be cleared and nothing evaluated.
        """
        if data.status == HealthStatusEnum.HEALTHY:
            return True
        if not data.market_closed:
            return False
        logger.debug(
            "critical_system_error: {comp}/{nm} reported {st} while its venue is in a"
            " scheduled closure — expected silence, not degradation",
            comp=component,
            nm=name,
            st=data.status,
        )
        return True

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
            consecutive non-HEALTHY heartbeats. Empty list on HEALTHY
            (window reset), under-threshold counts, topic / payload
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
        state_key = (component, name)
        if self._window_resets(data, component, name):
            self._rolling_window.pop(state_key, None)
            return []
        window = self._rolling_window.setdefault(state_key, [])
        cutoff = now - timedelta(seconds=_ROLLING_WINDOW_SECONDS)
        window[:] = [entry for entry in window if entry[0] >= cutoff]
        window.append((now, data.status, _evaluation_of(data)))
        if not _independent_evaluations(window):
            return []
        last_fired = self._last_fired.get(state_key)
        if last_fired is not None and (now - last_fired) < timedelta(
            seconds=_ROLLING_COOLDOWN_SECONDS
        ):
            return []
        hour_bucket = now.replace(minute=0, second=0, microsecond=0).isoformat()
        dedup_key = f"sys_error.{component}.{name}.{hour_bucket}"
        prev_bucket = (
            (now - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0).isoformat()
        )
        prev_dedup_key = f"sys_error.{component}.{name}.{prev_bucket}"
        reason = _reason_of(data)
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
            if await check_dedup_window(
                repo=repo,
                user_public_id=admin_user_id,
                dedup_key=dedup_key,
                window_seconds=self.suppression_window_seconds,
                now=now,
            ) or await check_dedup_window(
                repo=repo,
                user_public_id=admin_user_id,
                dedup_key=prev_dedup_key,
                window_seconds=self.suppression_window_seconds,
                now=now,
            ):
                continue
            body_args: list[JsonValue] = [
                component,
                name,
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
                    is_safety_critical=self.is_safety_critical,
                    title=f"System degraded: {component}",
                    body=(
                        f"{body_args[0]}/{body_args[1]} reported {body_args[2]}"
                        f" ({reason}) for {body_args[3]} consecutive heartbeats"
                    ),
                    payload={
                        "deep_link_path": "/system",
                        "component": component,
                        "name": name,
                        "status": data.status,
                        "reason": reason,
                        "body_suppressed": False,
                        "title_loc_key": "alerts.title.critical_system_error",
                        "title_loc_args": [component],
                        "body_loc_key": "alerts.body.critical_system_error",
                        "body_loc_args": body_args,
                    },
                    dedup_key=dedup_key,
                    thread_key=f"{self.thread_key_prefix}.{component}.{name}",
                    source_topic=topic,
                )
            )
        if rows:
            self._last_fired[state_key] = now
        return rows
