"""Show on the health endpoint what the trader and the executors say about themselves."""

import asyncio
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import httpx
import pytest

from snapper.application.engine.trader import TraderCoordinator
from snapper.application.notify.recovery_refusal_paging import RecoveryRefusalPage
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.process_manager.launcher import TRADER_COORDINATOR_PROCESS
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessInstanceInfo
from snapper.application.process_manager.models import RegisterableProcess
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.repository_types import TradeProjectionCheckpointRow
from snapper.messaging.executors import patient_start
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.server.app import create_app
from tests.application.notify.test_recovery_refusal_paging import _LIVE_SHARD
from tests.application.notify.test_recovery_refusal_paging import _PAPER_SHARD
from tests.application.notify.test_recovery_refusal_paging import _checkpoint
from tests.application.notify.test_recovery_refusal_paging import _start
from tests.application.notify.test_recovery_refusal_paging import _trade

_BROKER = "zmq_broker"


class _Server:
    """The health endpoint of a launcher whose one CORE process, the broker, runs."""

    def __init__(self) -> None:
        self.launcher = ProcessLauncherService(MagicMock(server_api_only=False))
        self.launcher.started_processes[_BROKER] = MagicMock()
        self.app = create_app()
        self.app.state.process_factory = self.launcher

    def run_trader(self, trader: RegisterableProcess) -> None:
        """Put a trader in the place of the one before, as a restart does."""
        self.launcher.started_processes[TRADER_COORDINATOR_PROCESS] = trader

    async def status(self) -> str:
        """Ask over HTTP. Docker needs the code 200, whatever the status says."""
        transport = httpx.ASGITransport(app=self.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            response = await client.get("/api/health")
        assert response.status_code == 200
        return str(response.json()["payload"]["status"])


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> _Server:
    """Provide the endpoint with a broker that has to run."""
    broker = ProcessConfigModel(
        name=_BROKER,
        enabled=True,
        mode="thread",
        class_path="test.Broker",
        method="start",
        parameters={},
        role=ProcessRoleEnum.CORE,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
    )
    server = _Server()
    monkeypatch.setattr(server.launcher, "get_process_configs", AsyncMock(return_value=[broker]))
    return server


def _newer(shard: str) -> TradeProjectionCheckpointRow:
    """Store a checkpoint of a newer calculation, which closes only its own market."""
    checkpoint = _checkpoint(shard)
    checkpoint["projection_calc_version"] = PROJECTION_CALC_VERSION + 1
    return checkpoint


async def _trading(
    monkeypatch: pytest.MonkeyPatch, checkpoint: TradeProjectionCheckpointRow
) -> TraderCoordinator:
    """Recover a trader and let it reach the point where its workers have started."""
    coord = await _start(monkeypatch, checkpoint)
    coord._lifetime.workers = [asyncio.create_task(asyncio.sleep(0))]
    return coord


@pytest.mark.parametrize(
    ("checkpoint", "expected"),
    [(_checkpoint(_PAPER_SHARD, extra_cash=0.01), "error"), (_newer(_LIVE_SHARD), "warning")],
    ids=["all-orders", "one-market"],
)
async def test_refusal_shows_while_the_trader_trades(
    server: _Server,
    monkeypatch: pytest.MonkeyPatch,
    checkpoint: TradeProjectionCheckpointRow,
    expected: str,
) -> None:
    """Show a refusal once recovery is over, and until a restart clears it.

    Given: A trader whose recovery ends with a refusal of every order, or of one live market.
    When: The endpoint is asked before the trader trades, while it trades, and after a restart
        that certifies everything.
    Then: Only the second answer changes: error for every order, warning for one market.
    """
    coord = await _start(monkeypatch, checkpoint)
    server.run_trader(coord)
    answers = [await server.status()]

    async def ask(_topic: str, _page: RecoveryRefusalPage) -> None:
        """Ask while the trader sends the notice for the alert."""
        answers.append(await server.status())

    await _trade(coord, monkeypatch, AsyncMock(side_effect=ask), notices=1)
    server.run_trader(await _trading(monkeypatch, _checkpoint(_PAPER_SHARD)))
    answers.append(await server.status())
    assert answers == ["healthy", expected, "healthy"]


async def test_an_executor_that_is_still_starting_after_a_minute_is_an_error(
    server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Show that an executor waits for its venue, and that the waiting is over.

    Given: An executor whose start isn't finished, and a process that fails when it is asked.
    When: The endpoint is asked after 59 seconds, after 60, and when the start has ended.
    Then: Only the second answer is an error, and the failing process breaks nothing.
    """
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(patient_start, "time", SimpleNamespace(monotonic=lambda: clock.now))
    executor = KrakenFuturesOrderExecutor()
    executor._patient_start.begin()
    silent = MagicMock(get_health=MagicMock(side_effect=RuntimeError))
    server.launcher.started_processes.update({"silent": silent, "executor": executor})
    answers = []
    for clock.now in (59.0, 60.0):
        answers.append(await server.status())
    executor._patient_start.end()
    answers.append(await server.status())
    assert answers == ["healthy", "error", "healthy"]
    assert silent.get_health.call_count == 3


@pytest.mark.parametrize("broker_runs", [True, False])
async def test_processes_decide_when_the_trader_adds_nothing(
    server: _Server, monkeypatch: pytest.MonkeyPatch, broker_runs: bool
) -> None:
    """Answer as before for every trader that has no live refusal to tell.

    Given: No trader, a trader in another process, one that refuses nothing, one that refuses
        only a paper market, and one that fails when it is asked.
    When: The endpoint is asked with each of them, with a running and with a missing broker.
    Then: The broker alone decides, and a failing look at the trader breaks nothing.
    """
    if not broker_runs:
        del server.launcher.started_processes[_BROKER]
    remote = ProcessInstanceInfo(
        name=TRADER_COORDINATOR_PROCESS,
        pid=1,
        started_at=datetime.now(UTC),
        config={},
        process=MagicMock(),
    )
    certified = await _trading(monkeypatch, _checkpoint(_PAPER_SHARD))
    paper = await _trading(monkeypatch, _newer(_PAPER_SHARD))
    assert len(paper._failed_recovery_shard_prefixes) == 1
    broken = await _trading(monkeypatch, _checkpoint(_PAPER_SHARD, extra_cash=0.01))
    look = MagicMock(side_effect=RuntimeError("broken"))
    monkeypatch.setattr(broken, "_recovery_refusals", look)
    answers = [await server.status()]
    for trader in (remote, certified, paper, broken):
        server.run_trader(trader)
        answers.append(await server.status())
    assert answers == 5 * ["healthy" if broker_runs else "error"]
    look.assert_called_once_with()


@pytest.mark.parametrize("fault", ["missing", "parked"])
async def test_refused_market_does_not_hide_a_broken_process(
    server: _Server, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """Keep the error of a process when the trader has only a warning.

    Given: A trader that refuses one live market.
    When: The broker is missing, or an executor has used up its restarts.
    Then: The endpoint says error.
    """
    server.run_trader(await _trading(monkeypatch, _newer(_LIVE_SHARD)))
    if fault == "missing":
        del server.launcher.started_processes[_BROKER]
    else:
        server.launcher._parked_processes.add("executor_kraken_waabbccddeeff")
    assert await server.status() == "error"


async def test_api_only_server_shows_a_trader_started_by_hand(
    server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Show the refusal where no process is expected to run.

    Given: An API-only server, and a trader that somebody started there by hand.
    When: The trader refuses every order.
    Then: The endpoint says error.
    """
    monkeypatch.setattr(server.launcher.settings, "server_api_only", True)
    assert await server.status() == "healthy"
    server.run_trader(await _trading(monkeypatch, _checkpoint(_PAPER_SHARD, extra_cash=0.01)))
    assert await server.status() == "error"
