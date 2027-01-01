"""An outage of the venue doesn't use up the restarts of an executor, and a refused key does."""

import asyncio
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from requests.exceptions import ReadTimeout

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.launcher import _DesiredState
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRestartPolicyEnum
from snapper.core.types import ProcessRoleEnum
from snapper.messaging.executors import patient_start
from snapper.messaging.executors.patient_start import PatientStart
from tests.helpers.local_futures_executor import LocalFuturesExecutor
from tests.helpers.local_futures_executor import no_public_markets
from tests.helpers.native_account_authority import NativeAuthorityScenario
from tests.helpers.native_account_authority import VenueAnswer
from tests.helpers.native_account_authority import native_authority_scenario

NAME = "executor_kraken_futures_w0123456789ab"


class _Executor(LocalFuturesExecutor):
    """An executor that makes its whole start, and is done when its loops would begin."""

    has_run = False

    async def _recover_pending_orders(self, exchange_name: OrderExchange) -> None:
        """Have no orders."""

    async def _run_supervised_tasks(self, supports_ws: bool) -> None:
        """Remember that the start has succeeded."""
        assert self.running
        self.has_run = True


class _Night:
    """The real launcher and real executor starts on a simulated clock."""

    def __init__(self, source: NativeAuthorityScenario, monkeypatch: pytest.MonkeyPatch) -> None:
        """Let every sleep and every wait move the clock instead of taking time."""
        self.now = 0.0
        self.source = source
        self.executors: list[_Executor] = []
        self.runs: list[asyncio.Task[None]] = []
        self.launcher = ProcessLauncherService(MagicMock())
        self.config = ProcessConfigModel(
            name=NAME,
            enabled=True,
            mode="thread",
            class_path="test.Executor",
            method="start",
            parameters={},
            role=ProcessRoleEnum.CORE,
            lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
            restart_policy=ProcessRestartPolicyEnum.ALWAYS,
            tags=("execution", "kraken_futures"),
        )
        self.launcher._desired_state[NAME] = _DesiredState.RUNNING
        self.launcher._restart_configs[NAME] = self.config
        monkeypatch.setattr(self.launcher, "_finalize_lineage_run", AsyncMock())
        monkeypatch.setattr(self.launcher, "_publish_park_heartbeats", AsyncMock())
        monkeypatch.setattr(self.launcher, "start_process", self.launch)
        monkeypatch.setattr(launcher_module, "_monotonic", lambda: self.now)
        simulated = SimpleNamespace(**{**vars(asyncio), "sleep": self.pass_time})
        monkeypatch.setattr(launcher_module, "asyncio", simulated)
        monkeypatch.setattr(patient_start, "time", SimpleNamespace(monotonic=lambda: self.now))
        monkeypatch.setattr(PatientStart, "report_when_overdue", AsyncMock())
        monkeypatch.setattr(PatientStart, "wait", self.wait)
        monkeypatch.setattr(source.client._ccxt_client, "load_markets", no_public_markets)

    async def pass_time(self, seconds: float) -> None:
        """Move both clocks."""
        self.now += seconds
        self.source.clock.current += timedelta(seconds=seconds)
        await asyncio.sleep(0)

    async def wait(self, seconds: float) -> bool:
        """Wait in the middle of a start that nobody stops."""
        await self.pass_time(seconds)
        return True

    async def launch(self, config: ProcessConfigModel, **_: object) -> None:
        """Start a new executor and return at once, as the launcher does."""
        self.launcher._restart_uptime_start[config.name] = self.now
        executor = _Executor(self.source)
        self.executors.append(executor)
        self.runs.append(asyncio.create_task(self._run(executor)))

    async def _run(self, executor: _Executor) -> None:
        """Hand over a failed start to the launcher."""
        start: asyncio.Task[object] = asyncio.create_task(executor.start())
        await asyncio.wait({start})
        if start.exception() is not None:
            await self.launcher._handle_task_completion(
                NAME, start, run_public_id="run", launch_generation=None
            )

    async def pass_until_settled(self) -> None:
        """Start the executor, and go on until it runs or the launcher gives up."""
        await self.launch(self.config)
        while self.runs:
            await self.runs.pop()
            if (restart := self.launcher._restart_tasks.get(NAME)) is not None:
                await restart

    def venue(self, trouble: Callable[[float], Exception | VenueAnswer | None]) -> None:
        """Let the venue answer depending on the time."""
        self.source.adapter.trouble = lambda _url: trouble(self.now)


@pytest.mark.parametrize("outage_s", [10.0, 75.0, 76.0, 600.0, 7200.0])
async def test_an_outage_ends_in_a_running_executor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outage_s: float
) -> None:
    """Bring the executor back by itself, however long the venue was away.

    Given: A venue that doesn't answer for seconds or hours.
    When: The launcher starts the executor at the first second of the outage.
    Then: The same executor runs at most 30 seconds after the outage, and no restart was
        needed or counted. Before, an outage of 76 seconds parked it for good.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as source:
        night = _Night(source, monkeypatch)
        night.venue(lambda now: ReadTimeout() if now < outage_s else None)
        await night.pass_until_settled()
        assert [executor.has_run for executor in night.executors] == [True]
        assert outage_s <= night.now <= outage_s + 30
        assert night.launcher.is_parked(NAME) is False
        assert night.launcher._restart_attempts.get(NAME, 0) == 0
        assert night.launcher._total_failed_restarts.get(NAME, 0) == 0


async def test_a_refused_key_parks_the_executor_as_before(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give up when waiting can't help.

    Given: A venue that refuses the key every time.
    When: The launcher starts the executor.
    Then: No start waits. The launcher tries as often as before, and then parks it.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as source:
        night = _Night(source, monkeypatch)
        night.venue(lambda _now: VenueAnswer(401))
        await night.pass_until_settled()
        assert not any(executor.has_run for executor in night.executors)
        assert len(source.adapter.calls) == len(night.executors)
        assert len(night.executors) == launcher_module._MAX_RESTART_ATTEMPTS
        assert night.launcher.is_parked(NAME) is True


async def test_a_database_outage_during_the_wait_stays_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Treat a lost database as the launcher always does.

    Given: A start that waits for the venue, and a database that goes away during the wait
        for five minutes.
    When: The start tries again and finds no database.
    Then: The start ends, the launcher counts no failure, and a later start runs.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as source:
        night = _Night(source, monkeypatch)
        night.venue(lambda now: ReadTimeout() if now < 20 else None)
        session = source.repository.session

        def unless_away() -> object:
            """Refuse the connection while the database is away."""
            if 10 < night.now < 310:
                raise ConnectionRefusedError("down")
            return session()

        monkeypatch.setattr(source.repository, "session", unless_away)
        await night.pass_until_settled()
        ran = [executor.has_run for executor in night.executors]
        assert len(ran) > launcher_module._MAX_RESTART_ATTEMPTS
        assert ran == [False] * (len(ran) - 1) + [True]
        assert night.now >= 310
        assert night.launcher.is_parked(NAME) is False
        assert night.launcher._restart_attempts.get(NAME, 0) == 0
