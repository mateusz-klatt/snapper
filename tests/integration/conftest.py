"""Fixtures for paper-mode E2E integration tests.

Spins up a real ZmqBrokerThread, PaperOrderExecutor, and TraderCoordinator
in-process and connects them via random TCP loopback ports. The
mock_settings_for_tests autouse fixture from the root conftest.py is
extended here with broker endpoint overrides.

The fixture is function-scoped (not session-scoped) so each test gets a
clean broker, executor, trader, and SQLite DB. ZMQ contexts are torn down
by the cleanup_zmq_sockets autouse fixture in the root conftest.
"""

import asyncio
import contextlib
import socket
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from typing import cast
from uuid import uuid7

import pytest
import pytest_asyncio
import zmq
import zmq.asyncio

import snapper.application.engine.trader as snapper_trader
import snapper.config.settings as snapper_settings
from snapper.application.engine.trader import TraderCoordinator
from snapper.config.app import AppSettings
from snapper.config.settings import get_bootstrap_settings
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.infrastructure.broker import ZmqBrokerThread

_SIGNAL_TOPIC_PREFIX = "signals."


def _free_tcp_port() -> int:
    """Allocate a free TCP port on localhost.

    Tiny race window between socket close and broker bind, but acceptable
    for in-process tests.

    Returns:
        Free TCP port number on 127.0.0.1.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


@dataclass
class PaperE2EStack:
    """Container for the live paper-mode test stack.

    Attributes:
        broker: Running ZmqBrokerThread.
        executor: Running PaperOrderExecutor (background task).
        trader: Running TraderCoordinator (background task).
        executor_task: Background asyncio task for executor.start().
        trader_task: Background asyncio task for trader.start().
        xsub_endpoint: Broker XSUB endpoint (publishers connect here).
        xpub_endpoint: Broker XPUB endpoint (subscribers connect here).
        client_context: zmq.asyncio.Context owned by the test for ad-hoc
            publisher/subscriber sockets used to inject signals and observe
            events. Closed during teardown.
        repository: Private SQLite ledger shared by both processes.
        wallet_public_id: Synthetic paper wallet routed to this executor.
        operator_public_id: Synthetic operator named on every signal.
    """

    broker: ZmqBrokerThread
    executor: PaperOrderExecutor
    trader: TraderCoordinator
    executor_task: asyncio.Task[None]
    trader_task: asyncio.Task[None]
    xsub_endpoint: str
    xpub_endpoint: str
    client_context: zmq.asyncio.Context
    repository: SQLAlchemyRepository
    wallet_public_id: str
    operator_public_id: str

    def assert_running(self) -> None:
        """Propagate a background failure immediately while waiting for evidence."""
        for task in (self.trader_task, self.executor_task):
            if task.done():
                task.result()
                pytest.fail(f"{task.get_name()} exited before the paper scenario completed")
        assert self.broker.proxy_thread is not None and self.broker.proxy_thread.is_alive()


def _patch_settings_for_e2e(
    monkeypatch: pytest.MonkeyPatch,
    xsub_endpoint: str,
    xpub_endpoint: str,
) -> None:
    """Override mock_settings with broker endpoints and short selling on.

    The root conftest's mock_settings_for_tests autouse fixture has already
    patched get_settings to return a Mock. We mutate the Mock here, and
    additionally patch trader/executor local imports of
    get_settings_with_service so _initialize_settings does not replace
    the mock at start time.

    Args:
        monkeypatch: pytest monkeypatch fixture for module-level patches.
        xsub_endpoint: Broker XSUB endpoint to inject into settings.
        xpub_endpoint: Broker XPUB endpoint to inject into settings.
    """
    mock_settings = snapper_settings.get_settings()
    mock_settings.zmq_broker_xsub = xsub_endpoint
    mock_settings.zmq_broker_xpub = xpub_endpoint
    mock_settings.has_db_access = True

    def _return_mock(_service: object = None) -> object:
        return mock_settings

    async def _return_mock_service(*_args: object, **_kwargs: object) -> None:
        """No DB settings service or executor VPN opt-in in the test stack."""
        return None

    monkeypatch.setattr(
        "snapper.application.engine.trader.get_settings_with_service",
        _return_mock,
    )
    monkeypatch.setattr(
        "snapper.application.engine.trader.get_settings_service",
        _return_mock_service,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.base.get_settings_with_service",
        _return_mock,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.base.get_settings_service",
        _return_mock_service,
    )
    monkeypatch.setattr(
        snapper_trader,
        "_bootstrap_settings",
        get_bootstrap_settings().model_copy(
            update={
                "zmq_broker_xpub": xpub_endpoint,
                "zmq_broker_xsub": xsub_endpoint,
            }
        ),
    )


async def _wait_for_executor_subscription(stack_xsub: str, instrument: str) -> None:
    """Best-effort wait for ZMQ slow-joiner stabilization.

    XPUB/XSUB does not synchronously confirm a subscription has propagated
    to the broker before the publisher's first send. Tests that publish
    immediately after stack startup may lose messages. A short asyncio
    sleep gives the proxy thread + executor subscriber loop time to
    establish the subscription before the test publishes.

    Args:
        stack_xsub: Broker XSUB endpoint (unused; kept for future
            handshake-based readiness check).
        instrument: Instrument symbol the test will publish for.
    """
    del stack_xsub, instrument
    await asyncio.sleep(0.5)


async def _stop_background_process(
    stop_coro: Awaitable[None],
    task: asyncio.Task[None],
) -> None:
    """Stop a background process gracefully before falling back to cancellation.

    Args:
        stop_coro: Awaitable returned by the process ``stop()`` method.
        task: Background task running the process ``start()`` loop.
    """
    with contextlib.suppress(Exception):
        await stop_coro
    if not task.done():
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError, Exception):
            await asyncio.wait_for(task, timeout=2.0)
    if not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError, Exception):
            await asyncio.wait_for(task, timeout=2.0)


async def _seed_paper_scope(repository: SQLAlchemyRepository) -> tuple[str, str]:
    """Seed a real paper credential and the catalog entries needed to book BTC-USD."""
    now = datetime.now(UTC)
    session_id = str(uuid7())
    operator = await repository.create_operator("Paper trader", None, session_id, 1, now)
    wallet = await repository.create_wallet("Paper wallet", None, True, session_id, 2, now)
    await repository.create_wallet_credential(
        wallet_public_id=wallet["public_id"],
        exchange="paper",
        credential_type="paper",
        encrypted_payload=get_encryption_service().encrypt('{"initial_balance":"10000"}'),
        label="Paper simulation",
        session_id=session_id,
        sequence_id=3,
        timestamp=now,
        reconciliation_method="unclassified",
    )
    symbol_id = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=symbol_id,
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                created_at=now,
                timestamp=now,
                session_id=session_id,
                sequence_id=4,
            )
        )
        await session.commit()
    await repository.ensure_instrument(symbol_id, "paper", session_id, 5, now)
    return wallet["public_id"], operator["public_id"]


async def _stop_paper_service(
    service: PaperOrderExecutor | TraderCoordinator, task: asyncio.Task[None]
) -> None:
    """Stop the owner before cancelling any remaining workers, surfacing failures."""
    try:
        await service.stop()
    finally:
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


@pytest_asyncio.fixture
async def paper_e2e_stack(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> AsyncIterator[PaperE2EStack]:
    """Run one wallet-scoped paper executor and one coordinator on a private ledger."""
    async with AsyncExitStack() as cleanup:
        broker = ZmqBrokerThread(
            xsub_endpoint="tcp://127.0.0.1:*", xpub_endpoint="tcp://127.0.0.1:*"
        )
        broker.start()
        cleanup.callback(broker.stop)
        _patch_settings_for_e2e(monkeypatch, broker.xsub_endpoint, broker.xpub_endpoint)
        settings = snapper_settings.get_settings()
        db_url = f"sqlite+aiosqlite:///{tmp_path}/paper.db"
        monkeypatch.setattr(settings, "db_url", db_url)
        monkeypatch.setenv("MASTER_PASSWORD", str(uuid7()))
        bootstrap = get_bootstrap_settings().model_copy(update={"paper_fee_bps": 10.0})
        monkeypatch.setattr(
            "snapper.application.engine.service.get_bootstrap_settings", lambda: bootstrap
        )
        monkeypatch.setattr(
            "snapper.infrastructure.exchanges.implementations.paper.get_bootstrap_settings",
            lambda: bootstrap,
        )
        repository = get_repository(db_url)
        assert isinstance(repository, SQLAlchemyRepository)
        cleanup.push_async_callback(repository.engine.dispose)
        await repository.create_all()
        wallet_id, operator_id = await _seed_paper_scope(repository)

        client_context = zmq.asyncio.Context()
        cleanup.callback(client_context.destroy, linger=0)
        executor = PaperOrderExecutor(wallet_public_id=wallet_id)
        executor_task = asyncio.create_task(executor.start(), name="paper executor")
        cleanup.push_async_callback(_stop_paper_service, executor, executor_task)
        trader = TraderCoordinator(signal_topics=[_SIGNAL_TOPIC_PREFIX], settings=settings)
        trader_task = asyncio.create_task(trader.start(), name="paper coordinator")
        cleanup.push_async_callback(_stop_paper_service, trader, trader_task)
        yield PaperE2EStack(
            broker=broker,
            executor=executor,
            trader=trader,
            executor_task=executor_task,
            trader_task=trader_task,
            xsub_endpoint=broker.xsub_endpoint,
            xpub_endpoint=broker.xpub_endpoint,
            client_context=client_context,
            repository=repository,
            wallet_public_id=wallet_id,
            operator_public_id=operator_id,
        )


def _per_coordinator_settings(
    base: Any,
    instance_id: int,
    instance_count: int = 2,
) -> SimpleNamespace:
    """Copy every attribute from ``base`` and overlay coordinator identity.

    Used by :func:`two_coordinator_stack` to produce per-instance
    settings that differ ONLY on ``coordinator_instance_id`` while
    sharing ``coordinator_instance_count``. All other fields
    (db_url, zmq endpoints, risk_*, etc.) come from the autouse mock
    so the two coordinators land in the same broker + DB.
    """
    fields: dict[str, Any] = {k: getattr(base, k) for k in dir(base) if not k.startswith("_")}
    fields["coordinator_instance_id"] = instance_id
    fields["coordinator_instance_count"] = instance_count
    return SimpleNamespace(**fields)


@dataclass
class TwoCoordinatorStack:
    """Container for the N=2 partitioning integration stack.

    Attributes:
        broker: Running ZmqBrokerThread shared by both coordinators.
        executor: Running PaperOrderExecutor (background task).
        traders: Tuple of the two running TraderCoordinator instances
            (trader_0 at instance_id=0, trader_1 at instance_id=1).
        trader_tasks: Background tasks for each ``trader.start()`` loop.
        executor_task: Background task for ``executor.start()``.
        xsub_endpoint: Broker XSUB endpoint (publishers connect here).
        xpub_endpoint: Broker XPUB endpoint (subscribers connect here).
        client_context: zmq.asyncio.Context owned by the test for
            signal injection / event observation.
        base_mock: Raw autouse mock settings object — scenario tests
            can build a third coordinator via
            :func:`_per_coordinator_settings` for restart scenarios.
    """

    broker: ZmqBrokerThread
    executor: PaperOrderExecutor
    traders: tuple[TraderCoordinator, TraderCoordinator]
    trader_tasks: tuple[asyncio.Task[None], asyncio.Task[None]]
    executor_task: asyncio.Task[None]
    xsub_endpoint: str
    xpub_endpoint: str
    client_context: zmq.asyncio.Context
    base_mock: Any


@pytest_asyncio.fixture
async def two_coordinator_stack(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[TwoCoordinatorStack]:
    """Spin up broker + paper executor + TWO TraderCoordinator instances.

    The dialect override is local to this partitioning fixture. SQLite
    cannot prove PostgreSQL row locking, which is outside these scenarios.
    Both coordinators share the same ZMQ broker + SQLite DB. Each is
    constructed with its own ``coordinator_instance_id`` (0, 1) via
    the ``settings=`` kwarg on ``TraderCoordinator.__init__``.
    The fixture reuses :func:`_patch_settings_for_e2e` for broker +
    executor + module-level ``_bootstrap_settings`` patching
    (essential — ``_setup_signal_subscriber`` reads the module-level
    variable), then threads per-coordinator ownership via
    ``settings=``.

    Readiness: gives the broker proxy thread + both coordinator
    subscribers time to establish subscriptions before yielding.
    The ``_wait_for_executor_subscription`` sleep-based approach works
    for these integration tests because they publish after the
    yield (giving the subscribers extra time beyond the initial
    sleep).
    """
    xsub_port = _free_tcp_port()
    xpub_port = _free_tcp_port()
    xsub_endpoint = f"tcp://127.0.0.1:{xsub_port}"
    xpub_endpoint = f"tcp://127.0.0.1:{xpub_port}"
    _patch_settings_for_e2e(monkeypatch, xsub_endpoint, xpub_endpoint)

    monkeypatch.setattr(
        "snapper.data.repository.SQLAlchemyRepository.dialect_name",
        property(lambda _self: "postgresql"),
    )
    base_mock = snapper_settings.get_settings()

    broker = ZmqBrokerThread(xsub_endpoint=xsub_endpoint, xpub_endpoint=xpub_endpoint)
    broker.start()

    executor = PaperOrderExecutor()
    executor._credentials = {"initial_balance": "1000000"}
    executor_task = asyncio.create_task(executor.start())

    trader_0 = TraderCoordinator(
        signal_topics=[_SIGNAL_TOPIC_PREFIX],
        settings=cast(AppSettings, _per_coordinator_settings(base_mock, 0)),
    )
    trader_1 = TraderCoordinator(
        signal_topics=[_SIGNAL_TOPIC_PREFIX],
        settings=cast(AppSettings, _per_coordinator_settings(base_mock, 1)),
    )
    trader_0_task = asyncio.create_task(trader_0.start())
    trader_1_task = asyncio.create_task(trader_1.start())

    client_context = zmq.asyncio.Context()

    await _wait_for_executor_subscription(xsub_endpoint, "BTC-USD")
    await asyncio.sleep(0.3)

    stack = TwoCoordinatorStack(
        broker=broker,
        executor=executor,
        traders=(trader_0, trader_1),
        trader_tasks=(trader_0_task, trader_1_task),
        executor_task=executor_task,
        xsub_endpoint=xsub_endpoint,
        xpub_endpoint=xpub_endpoint,
        client_context=client_context,
        base_mock=base_mock,
    )
    try:
        yield stack
    finally:
        for trader, task in zip(stack.traders, stack.trader_tasks, strict=True):
            await _stop_background_process(trader.stop(), task)
        await _stop_background_process(executor.stop(), executor_task)
        with contextlib.suppress(Exception):
            broker.stop()
        with contextlib.suppress(Exception):
            client_context.term()
