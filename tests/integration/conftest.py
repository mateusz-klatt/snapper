"""Isolated coordinator stacks using local ZMQ and SQLite.

The paper stack runs a real paper executor. The partitioning stack runs two
coordinators without any executor and observes how they divide the shards.
Each test owns its broker and background tasks for the lifetime of the fixture.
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
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.infrastructure.symbols.functions import invalidate_available_symbols_cache
from snapper.infrastructure.symbols.mapper import CapabilityInfo
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.infrastructure.broker import ZmqBrokerThread
from snapper.messaging.schemas.data import SignalData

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
    """Seed a paper credential, BTC-USD on paper and a perpetual that only the venue lists."""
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
        perpetual_id = str(uuid7())
        session.add(
            Symbol(
                public_id=perpetual_id,
                native_symbol="BTC-USD-PERP",
                base="BTC",
                quote="USD",
                created_at=now,
                timestamp=now,
                session_id=session_id,
                sequence_id=6,
            )
        )
        session.add(
            Instrument(
                symbol_public_id=perpetual_id,
                exchange="kraken_futures",
                timestamp=now,
                session_id=session_id,
                sequence_id=7,
            )
        )
        await session.commit()
    await repository.ensure_instrument(symbol_id, "paper", session_id, 5, now)
    return wallet["public_id"], operator["public_id"]


def _list_perpetual() -> None:
    """Let the symbol mapper know that Kraken Futures lists the perpetual.

    The table of test symbols has none. The coordinator would drop its signals and the bus
    would refuse its topics. The mapper is thrown away after each test.
    """
    mapper = SymbolMapperService.get_instance()
    venue = ExchangeEnum.KRAKEN_FUTURES
    mapper.native_to_kraken_futures_ws["BTC-USD-PERP"] = "PF_XBTUSD"
    mapper.forward[venue, "ws"] = mapper.native_to_kraken_futures_ws
    mapper.capabilities["BTC-USD-PERP", venue] = CapabilityInfo(True, True, "test", None)
    invalidate_available_symbols_cache()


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
        bootstrap = get_bootstrap_settings().model_copy(
            update={"paper_fee_bps": 10.0, "paper_futures_fee_bps": 5.0}
        )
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
        _list_perpetual()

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


class _PartitionCoordinator(TraderCoordinator):
    """Observe completed routing on SQLite without claiming row-lock coverage.

    This test-only coordinator verifies the production startup refusal before
    supplying static ownership for routing and recovery. No exchange clients
    or order executors are started. Every repository operation uses SQLite.
    """

    def __init__(self, base: AppSettings, instance: int) -> None:
        """Add a distinct subscription so XPUB can prove both routes are ready."""
        fields = {k: getattr(base, k) for k in dir(base) if not k.startswith("_")}
        fields.update(coordinator_instance_id=instance, coordinator_instance_count=2)
        self.ready_topic = f"signals.paper.BTC-USD.ready{instance}"
        self.processed: list[str] = []
        super().__init__(
            signal_topics=[_SIGNAL_TOPIC_PREFIX, self.ready_topic],
            settings=cast(AppSettings, SimpleNamespace(**fields)),
        )

    def _build_ownership(self) -> ShardOwnership:
        """Check the real deployment guard and inject only the routing identity."""
        assert self.repository.dialect_name == "sqlite"
        with pytest.raises(ValueError, match="unsupported on a SQLite"):
            super()._build_ownership()
        return ShardOwnership(
            self.settings.coordinator_instance_id, self.settings.coordinator_instance_count
        )

    async def _on_signal(self, signal: SignalData) -> None:
        """Record receipt only after the actual coordinator finishes routing."""
        await super()._on_signal(signal)
        self.processed.append(signal.public_id)


@dataclass
class TwoCoordinatorStack:
    """Own both coordinator lifetimes, a loopback signal publisher and a single ledger."""

    settings: AppSettings
    repository: SQLAlchemyRepository
    publisher: zmq.asyncio.Socket
    traders: list[_PartitionCoordinator]
    tasks: list[asyncio.Task[None]]

    def assert_running(self) -> None:
        """Surface failed startup and supervision errors before testing negative outcomes."""
        for task in self.tasks:
            if task.done():
                task.result()
                pytest.fail(f"{task.get_name()} exited early")

    async def wait_ready(self) -> None:
        """Wait for recovery and the real signal subscriptions of both instances."""
        waiting = {trader.ready_topic.encode() for trader in self.traders}
        async with asyncio.timeout(10):
            while waiting or not all(trader._lifetime.workers for trader in self.traders):
                self.assert_running()
                if await self.publisher.poll(timeout=50):
                    frame = await self.publisher.recv()
                    if frame.startswith(b"\x01"):
                        waiting.discard(frame[1:])
        self.assert_running()
        for trader in self.traders:
            assert trader.repository is self.repository
            assert not trader._recovery_certification_failed

    async def publish(self, signals: list[SignalData]) -> None:
        """Synchronize on both listeners finishing the same ordered batch."""
        self.assert_running()
        for trader in self.traders:
            trader.processed.clear()
        for signal in signals:
            topic = f"signals.{signal.exchange}.{signal.instrument}.live"
            await self.publisher.send_multipart([topic.encode(), signal.to_json().encode()])
        expected = [signal.public_id for signal in signals]
        async with asyncio.timeout(5):
            while any(len(trader.processed) < len(expected) for trader in self.traders):
                self.assert_running()
                await asyncio.sleep(0.01)
        self.assert_running()
        for trader in self.traders:
            assert trader.processed == expected
            assert not trader._recovery_certification_failed

    async def stop(self, index: int) -> None:
        """Join the instance currently occupying the slot, including any replacement."""
        await _stop_paper_service(self.traders[index], self.tasks[index])

    async def restart_second(self) -> None:
        """Replace only instance one and await the end of its full recovery pass."""
        self.assert_running()
        await self.stop(1)
        self.traders[1] = _PartitionCoordinator(self.settings, 1)
        self.tasks[1] = asyncio.create_task(self.traders[1].start(), name="restarted coordinator 1")
        async with asyncio.timeout(10):
            while not self.traders[1]._lifetime.workers:
                self.assert_running()
                await asyncio.sleep(0.01)
        self.assert_running()
        assert self.traders[1].repository is self.repository
        assert not self.traders[1]._recovery_certification_failed


@pytest_asyncio.fixture
async def two_coordinator_stack(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> AsyncIterator[TwoCoordinatorStack]:
    """Exercise partitioning on a private ledger without starting any executor."""
    async with AsyncExitStack() as cleanup:
        broker = ZmqBrokerThread(
            xsub_endpoint="tcp://127.0.0.1:*", xpub_endpoint="tcp://127.0.0.1:*"
        )
        broker.start()
        cleanup.callback(broker.stop)
        _patch_settings_for_e2e(monkeypatch, broker.xsub_endpoint, broker.xpub_endpoint)
        settings = snapper_settings.get_settings()
        db_url = f"sqlite+aiosqlite:///{tmp_path}/partition.db"
        monkeypatch.setattr(settings, "db_url", db_url)
        repository = get_repository(db_url)
        assert isinstance(repository, SQLAlchemyRepository)
        cleanup.push_async_callback(repository.engine.dispose)
        await repository.create_all()
        context = zmq.asyncio.Context()
        cleanup.callback(context.destroy, linger=0)
        publisher = context.socket(zmq.XPUB)
        publisher.connect(broker.xsub_endpoint)
        stack = TwoCoordinatorStack(settings, repository, publisher, [], [])
        for instance in range(2):
            trader = _PartitionCoordinator(settings, instance)
            stack.traders.append(trader)
            stack.tasks.append(asyncio.create_task(trader.start(), name=f"coordinator {instance}"))
            cleanup.push_async_callback(stack.stop, instance)
        await stack.wait_ready()
        yield stack
