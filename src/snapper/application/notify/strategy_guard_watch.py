"""Page on silence from a live strategy that owns its exits."""

import asyncio
import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast

from loguru import logger
from sqlalchemy import select

from snapper.application.notify.rules.critical_system_error import exit_reminder_interval
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.process_manager.config_resolver import read_current_process_configs
from snapper.application.process_manager.strategy_guard import guarded_parameters
from snapper.application.process_manager.strategy_guard import resolve_guarded_lot
from snapper.core.json_types import JsonObject
from snapper.data.models import Control
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.strategy_inventory import READ_TIMEOUT_SECONDS

_SILENCE = timedelta(minutes=5)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class StrategyGuardWatch:
    """Track actual heartbeat receipts separately from the warning streak."""

    def __init__(self) -> None:
        """A new listener gives unseen publishers five minutes to report."""
        self._previous: dict[int, tuple[str, JsonObject]] = {}
        self._last_override = 0
        self._started: datetime | None = None
        self._beats: dict[str, datetime] = {}
        self._reminder = exit_reminder_interval()

    def observe(
        self, component: str, name: str, now: datetime, meta: JsonObject | None = None
    ) -> None:
        """Record a parsed heartbeat, including a degraded one.

        Args:
            component: Heartbeat topic component.
            name: Runtime instance name.
            now: Receipt timestamp on the notification host.
            meta: Scope fingerprint on upgraded live guards, absent on older frames.
        """
        if component == "strategy":
            self._beats[str((meta or {}).get("exit_guard") or name)] = now

    async def _read_targets(self, repo: Repository) -> list[tuple[str, JsonObject]]:
        """Follow displaced lots through the exact version linked by the audit.

        Override transactions serialize on the process write fence. Incremental
        reads therefore need only the primary-key range since the previous pass.
        """
        current = await read_current_process_configs(repo)
        async with repo.session() as session:
            changes = await session.execute(
                select(Control.id, Control.payload)
                .where(
                    Control.id > self._last_override,
                    Control.message_type == "live-strategy-override",
                    Control.detail == "scope",
                )
                .order_by(Control.id)
            )
            for identifier, payload in changes:
                audit = json.loads(payload or "")
                row = (
                    await session.scalars(select(Setting).where(Setting.id == audit["setting_id"]))
                ).one()
                config: JsonObject = json.loads(row.value)
                params = cast(JsonObject, config["parameters"])
                params["wallet_public_id"] = audit["wallet_public_id"]
                self._previous[row.id] = (audit["process"], config)
                self._last_override = identifier
        return [*current.items(), *self._previous.values()]

    async def scan(self, repo: Repository, now: datetime) -> list[AlertEventInsertRow]:
        """Check all configured process-local exits, regardless of enabled state.

        Args:
            repo: Inventory and alert history reader.
            now: Time of the recovery pass.

        Returns:
            Safety pages for missing guards or unreadable safety evidence.
        """
        if self._started is None:
            self._started = now
        rows: list[AlertEventInsertRow] = []
        try:
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                configs = await self._read_targets(repo)
        except Exception:
            logger.exception("Live strategy catalogue unavailable")
            return await self._pages(repo, "catalogue", "Live strategy catalogue unavailable", now)
        for process, config in configs:
            params = guarded_parameters(process, config)
            if params is None:
                continue
            name = str(params.get("name"))
            if now - self._beats.get(name, self._started) < _SILENCE:
                continue
            try:
                rows.extend(await self._check(repo, process, config, now))
            except Exception:
                logger.exception("Live strategy guard check failed for {}", process)
                rows.extend(
                    await self._pages(
                        repo,
                        f"read.{process}",
                        f"{process}: ownership unavailable while strategy heartbeat is missing",
                        now,
                    )
                )
        return list({(row["user_public_id"], row["dedup_key"]): row for row in rows}.values())

    async def _check(
        self, repo: Repository, process: str, config: JsonObject, now: datetime
    ) -> list[AlertEventInsertRow]:
        """Recheck receipt time after the read so an intervening beat wins."""
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            lot = await resolve_guarded_lot(repo, process, config)
            key = lot.scope.heartbeat_key
            if now - self._beats.get(key, _EPOCH) < _SILENCE:
                return []
            async with repo.session() as session:
                owned = await lot.quantity(session, now)
        beat = max(self._beats.get(lot.name, _EPOCH), self._beats.get(key, _EPOCH))
        if owned <= lot.dust or now - beat < _SILENCE:
            return []
        return await self._pages(
            repo,
            key,
            f"{process} has sent no heartbeat for five minutes. "
            f"{owned} on {lot.scope.instrument} has no exit guard. "
            "Restore the guard or close the position.",
            now,
        )

    async def _pages(
        self, repo: Repository, key: str, body: str, now: datetime
    ) -> list[AlertEventInsertRow]:
        """Deduplicate per recipient across restarts, including the first scan.

        The database lower bound is inclusive. Exclude a page exactly one
        interval old so the next reminder is due on that scan.
        """
        since = now - self._reminder + timedelta.resolution
        dedup = f"sys_error#strategy.{key}.missing_guard"
        rows: list[AlertEventInsertRow] = []
        for user in await repo.list_users_with_permission("read:system_status"):
            if await check_dedup_since(
                repo=repo,
                user_public_id=user,
                dedup_key=dedup,
                since=since,
            ):
                continue
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user,
                    alert_type="critical_system_error",
                    priority="high",
                    is_safety_critical=True,
                    title="Live strategy guard missing",
                    body=body,
                    dedup_key=dedup,
                    thread_key=f"snapper.system.strategy.{key}",
                    payload={"deep_link_path": "/system", "body_suppressed": False},
                )
            )
        return rows
