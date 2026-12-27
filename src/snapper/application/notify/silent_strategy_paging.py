"""Page when a live strategy with something open sends no heartbeat.

A live strategy watches its own stop loss. When its process hangs, dies or
loses the message bus, its position stays open without that watch. The other
heartbeat alert needs a heartbeat that reports a problem, so silence is no
alert there.

This scanner runs in the notifier. It remembers when each strategy was last
heard, and reads what is open from the stored records. After five minutes of
silence it pages, then every 15 minutes, or once a day for a strategy that an
operator has disabled. The stored pages are the only memory of what was sent,
so a restart of the notifier doesn't repeat one. It does give every strategy
another five minutes.

One scan alone never pages. A strategy that has just been started is silent
until its first heartbeat, a few seconds later, and may have an order by then.
So a second scan has to find it silent too, with no heartbeat in between. A
scan that fails neither confirms nor clears anything, and neither does a
start. Otherwise a strategy that crashes at every start would never be
reported.

Several strategies can share a wallet's market, for example one that runs and
some that are disabled. Each one answers for its own orders and for those that
no other check covers. Orders of execution plans don't belong to any strategy.

The notifier handles one frame at a time, and heartbeats wait in the queue
meanwhile. Only the time in which it was ready to receive counts as silence, so
a slow database or push service can't make a healthy strategy look silent.
"""

import asyncio
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.notify.live_halt_paging import AlertRowEmitter
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.portfolio_drift_paging import (
    resolve_portfolio_drift_recipient_operators,
)
from snapper.application.notify.rules.dedup import check_dedup_since
from snapper.application.process_manager.config_resolver import read_current_process_configs
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.strategy_guard import READ_TIMEOUT_SECONDS
from snapper.application.process_manager.strategy_guard import drop_foreign_orders
from snapper.application.process_manager.strategy_guard import is_scoped_live
from snapper.application.process_manager.strategy_guard import read_exposure
from snapper.application.process_manager.strategy_guard import read_live_configs
from snapper.application.process_manager.strategy_guard import resolve_scopes
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic
from snapper.messaging.topics.builders import signal_topic

SILENT_STRATEGY_SCAN_INTERVAL_SECONDS: Final[float] = 60.0
"""Pause between two scans."""

SILENCE: Final[timedelta] = timedelta(minutes=5)
"""Time without a heartbeat after which a strategy counts as silent.

A strategy sends one every two seconds. A container restart takes less.
"""

FIRST_LOOK: Final[timedelta] = timedelta(minutes=4)
"""Silence after which a scan can raise the suspicion that a page needs.

One scan earlier than ``SILENCE``, so the second look doesn't delay the page.
"""

PAGE_SPACING: Final[timedelta] = timedelta(minutes=15)
"""Time between two pages about an enabled strategy."""

DISABLED_PAGE_SPACING: Final[timedelta] = timedelta(days=1)
"""Time between two pages about a strategy that was switched off on purpose."""

_STRATEGY_TOPIC_PREFIX: Final[str] = heartbeat_topic("strategy", "")
_NAME_MAX_CHARS: Final[int] = 100
_PROBLEM_MAX_CHARS: Final[int] = 180
_THREAD_NAME_MAX_CHARS: Final[int] = 48
"""Apple refuses a push whose thread key is longer than 64 bytes."""

_EPOCH: Final[datetime] = datetime(1970, 1, 1, tzinfo=UTC)

type StrategyIdentity = tuple[str, frozenset[str]]
"""Name and signal topics of a strategy.

A paper twin with the same name has other topics, so it can't hide the silence
of the live one.
"""


def _parameters(config: JsonObject) -> StrategyProcessParameters:
    """Validate the parameters of a live config."""
    return StrategyProcessParameters.model_validate(config["parameters"])


def _configured_identity(config: JsonObject) -> StrategyIdentity | None:
    """Derive what the heartbeats of a live config have to look like.

    A config that can't be read has no heartbeats that could be told apart.
    """
    try:
        parameters = _parameters(config)
    except ValueError:
        return None
    topics = (signal_topic(parameters.exchange, output) for output in parameters.outputs)
    return parameters.name, frozenset(topics)


def _by_wallet(configs: list[JsonObject]) -> list[list[JsonObject]]:
    """Group live configs by wallet, so that no page mentions two of them."""
    groups: dict[str, list[JsonObject]] = {}
    for config in configs:
        groups.setdefault(_parameters(config).wallet_public_id, []).append(config)
    return list(groups.values())


async def _order_scopes(
    repo: SQLAlchemyRepository, name: str, configs: list[JsonObject]
) -> set[StrategyInventoryScope]:
    """Collect what names a strategy on its orders, per wallet and market.

    A reviewed strategy closes a position without an AI review. Such an order
    names it only through its signal.
    """
    scopes = await resolve_scopes(repo, name, configs)
    names = {_parameters(config).name for config in configs}
    return scopes | {
        replace(scope, strategy_public_id=None, strategy_name=strategy)
        for scope in scopes
        for strategy in names
    }


async def _covered_by_others(
    repo: SQLAlchemyRepository, name: str, configs: dict[str, JsonObject]
) -> set[StrategyInventoryScope]:
    """Collect what names any other strategy whose own check covers its orders.

    A strategy that can't be checked covers nothing, so its orders count for
    everybody on the market.
    """
    scopes: set[StrategyInventoryScope] = set()
    for other in configs.keys() - {name}:
        try:
            live = await read_live_configs(repo, other, configs[other])
            covered = [await _order_scopes(repo, other, group) for group in _by_wallet(live)]
        except Exception as exc:
            logger.warning("silent_strategy_paging: '{}' covers nothing: {!r}", other, exc)
            continue
        scopes = scopes.union(*covered)
    return scopes


@dataclass(frozen=True, slots=True)
class _Finding:
    """One reason to page about a silent strategy.

    Attributes:
        process: Process name.
        problem: What is open, or that it is unknown.
        silent: Time since the last heartbeat, or since the notifier listens.
        enabled: Whether the strategy is switched on.
        wallet: Wallet that is affected, or None when it isn't known.
    """

    process: str
    problem: str
    silent: timedelta
    enabled: bool
    wallet: str | None

    @property
    def spacing(self) -> timedelta:
        """Return the time between two pages."""
        return PAGE_SPACING if self.enabled else DISABLED_PAGE_SPACING

    def dedup_key(self, slot: int) -> str:
        """Name the page of one time slot, which the sidecar stores only once."""
        name = self.process[:_NAME_MAX_CHARS]
        return f"{LIVE_WALLET_PAGE_PREFIX}silent.{name}.{self.wallet}.{slot}"

    def page(self, slot: int, user_id: str, operator_id: str | None) -> AlertEventInsertRow:
        """Tell one recipient what is open and what to do.

        The title and the body have no localization keys, because the localized
        text of this alert type is about heartbeats that report a problem. A
        page without a wallet may only go to those who can reset the live halt,
        and the ``reason`` field makes a late delivery check that again.
        """
        minutes = self.silent // timedelta(minutes=1)
        details: JsonObject = (
            {"reason": "exposure_unreadable"}
            if self.wallet is None
            else {"live_wallet_public_id": self.wallet}
        )
        return AlertEventInsertRow(
            user_public_id=user_id,
            operator_public_id=operator_id,
            wallet_public_id=None,
            alert_type="critical_system_error",
            priority="high",
            is_safety_critical=True,
            title="Live strategy is silent",
            body=(
                f"{self.process[:_NAME_MAX_CHARS]} has sent no heartbeat for {minutes} minutes, "
                f"so its stop loss may not be watched. {self.problem[:_PROBLEM_MAX_CHARS]}. "
                "Restart the strategy, or close the position and cancel its orders by hand."
            ),
            payload={**details, "deep_link_path": "/system", "body_suppressed": False},
            dedup_key=self.dedup_key(slot),
            thread_key=f"snapper.silent.{self.process[:_THREAD_NAME_MAX_CHARS]}",
            source_topic=None,
        )


class SilentStrategyPagingScanner:
    """Page the owners of the wallet and everybody who may reset the live halt."""

    def __init__(self, repo: Repository, emit_alert_row: AlertRowEmitter) -> None:
        """Wire the scanner to the sidecar's persistence and delivery path.

        Args:
            repo: Repository for config, exposure, recipient and dedup reads.
            emit_alert_row: Notify sidecar persistence and fanout sink.
        """
        self._repo = repo
        self._emit_alert_row = emit_alert_row
        self._loop_task: asyncio.Task[None] | None = None
        self._listening_since: datetime | None = None
        self._last_heard: dict[StrategyIdentity, datetime] = {}
        self._suspects: dict[str, datetime] = {}
        self._busy_since: datetime | None = None
        self._busy_time = timedelta()

    @contextmanager
    def handling(self, clock: Callable[[], datetime]) -> Iterator[datetime]:
        """Keep the time in which the notifier handles a frame out of every silence.

        Args:
            clock: Source of the current time.

        Yields:
            Time of receipt.
        """
        received_at = clock()
        self._busy_since = received_at
        try:
            yield received_at
        finally:
            self._busy_time += clock() - received_at
            self._busy_since = None

    def _listening_time(self, now: datetime) -> datetime:
        """Convert a time to a clock that stands still while a frame is handled."""
        return (self._busy_since or now) - self._busy_time

    def observe(self, topic: str, payload: bytes, now: datetime) -> None:
        """Remember when a strategy was heard, whatever its heartbeat reports.

        Args:
            topic: Topic of a received frame. Other topics are ignored.
            payload: Raw frame.
            now: Time of receipt.
        """
        if not topic.startswith(_STRATEGY_TOPIC_PREFIX):
            return
        try:
            topics = HeartbeatData.model_validate_json(payload).meta.get("output_topics")
        except ValueError:
            logger.warning("silent_strategy_paging: unreadable heartbeat on {}", topic)
            return
        if isinstance(topics, list):
            name = topic.removeprefix(_STRATEGY_TOPIC_PREFIX)
            identity = name, frozenset(str(item) for item in topics)
            self._last_heard[identity] = self._listening_time(now)

    async def start(self) -> None:
        """Start the scan loop."""
        self._loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Cancel the scan loop, if there is one, and wait for its end."""
        if self._loop_task is not None:
            self._loop_task.cancel()
            await asyncio.wait([self._loop_task])

    async def _loop(self) -> None:
        """Scan until cancelled, containing every failed pass."""
        while True:
            try:
                await self.run_once()
            except Exception as exc:
                logger.error(
                    "silent_strategy_paging: scan failed, will retry: {}", type(exc).__name__
                )
            await asyncio.sleep(SILENT_STRATEGY_SCAN_INTERVAL_SECONDS)

    async def run_once(self, now: datetime | None = None) -> None:
        """Page about every live strategy that two scans find silent and exposed.

        Args:
            now: Reference time override for tests.
        """
        reference = now if now is not None else datetime.now(UTC)
        if self._listening_since is None:
            self._listening_since = self._listening_time(reference)
        if not isinstance(self._repo, SQLAlchemyRepository):
            return
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            configs = await read_current_process_configs(self._repo)
        suspects: dict[str, datetime] = {}
        for name in configs:
            try:
                suspected = await self._check(self._repo, name, configs, reference)
            except Exception as exc:
                logger.error("silent_strategy_paging: '{}' failed, will retry: {!r}", name, exc)
                suspected = self._suspects.get(name)
            if suspected is not None:
                suspects[name] = suspected
        self._suspects = suspects

    async def _check(
        self,
        repo: SQLAlchemyRepository,
        name: str,
        configs: dict[str, JsonObject],
        now: datetime,
    ) -> datetime | None:
        """Check one process, and page once per wallet if a scan before was suspicious.

        The silence is measured after every read, because a heartbeat may arrive
        meanwhile. The result is the time of this suspicion on the listening
        clock, or None if there is nothing to suspect.
        """
        live, problems = await self._read_problems(repo, name, configs, now)
        silent = self._silence(live, now)
        if not problems or silent < FIRST_LOOK:
            return None
        listened = self._listening_time(now)
        heard = listened - silent
        if self._suspects.get(name, heard) > heard:
            enabled = bool(configs[name].get("enabled"))
            for wallet, problem in problems.items():
                silent = self._silence(live, now)
                if silent >= SILENCE:
                    await self._page(_Finding(name, problem, silent, enabled, wallet), now)
        return listened

    async def _read_problems(
        self,
        repo: SQLAlchemyRepository,
        name: str,
        configs: dict[str, JsonObject],
        now: datetime,
    ) -> tuple[list[JsonObject], dict[str | None, str]]:
        """Read the live configs of a process and, if it is silent, what is open per wallet.

        A strategy that is enabled but can't be read has a problem as well,
        without a wallet. For a disabled one the log is enough, because an old
        config whose wallet is gone would otherwise page forever.
        """
        config = configs[name]
        live = [config]
        problems: dict[str | None, str] = {}
        try:
            async with asyncio.timeout(READ_TIMEOUT_SECONDS):
                live = await read_live_configs(repo, name, config)
                if self._silence(live, now) < FIRST_LOOK:
                    return live, {}
                for group in _by_wallet(live):
                    exposure = await read_exposure(repo, name, group)
                    if exposure.commands:
                        own = await _order_scopes(repo, name, group)
                        others = await _covered_by_others(repo, name, configs)
                        await drop_foreign_orders(repo, exposure, own, others)
                    if exposure.problem is not None:
                        for wallet in exposure.wallets:
                            problems[wallet] = f"It {exposure.problem}"
        except Exception as exc:
            logger.warning("silent_strategy_paging: can't check '{}': {!r}", name, exc)
            if not config.get("enabled") or not is_scoped_live(name, config):
                return live, {}
            return live, {None: "What it still has open is unknown"}
        return live, problems

    def _silence(self, live: list[JsonObject], now: datetime) -> timedelta:
        """Measure how long the notifier has listened without hearing any launch."""
        listened = self._listening_time(now)
        latest = self._listening_since or listened
        for identity in map(_configured_identity, live):
            if identity is not None:
                latest = max(latest, self._last_heard.get(identity, latest))
        return listened - latest

    async def _page(self, finding: _Finding, now: datetime) -> None:
        """Page the owners of the wallet and everyone who may reset the live halt."""
        resetters = await self._repo.list_users_with_permission(Permission.RESET_LIVE_HALT.value)
        recipients: dict[str, str | None] = dict.fromkeys(resetters)
        if finding.wallet is not None:
            recipients |= await resolve_portfolio_drift_recipient_operators(
                repo=self._repo, wallet_public_id=finding.wallet, now=now
            )
        if not recipients:
            logger.critical("silent_strategy_paging: nobody to page about '{}'", finding.process)
        for user, operator in sorted(recipients.items()):
            await self._send(finding, user, operator, now)

    async def _send(
        self, finding: _Finding, user_id: str, operator_id: str | None, now: datetime
    ) -> None:
        """Send one page per spacing, keeping other recipients independent.

        A page sent within the spacing belongs to this slot or the one before.
        """
        slot = (now - _EPOCH) // finding.spacing
        try:
            for number in (slot, slot - 1):
                if await check_dedup_since(
                    repo=self._repo,
                    user_public_id=user_id,
                    dedup_key=finding.dedup_key(number),
                    since=now - finding.spacing + timedelta.resolution,
                ):
                    return
            await self._emit_alert_row(finding.page(slot, user_id, operator_id), now)
        except Exception:
            logger.exception("silent_strategy_paging: recipient {} failed, will retry", user_id)
