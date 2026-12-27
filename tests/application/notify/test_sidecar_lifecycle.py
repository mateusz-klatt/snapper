"""Deterministic ownership and failure precedence for notification workers."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from types import SimpleNamespace
from typing import Final
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from typer.testing import CliRunner

from snapper.application.notify.apns_client import ApnsClientPool
from snapper.application.notify.futures_keeper_paging import FuturesKeeperPagingScanner
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.notify.live_loss_paging import LiveLossPagingScanner
from snapper.application.notify.portfolio_drift_recovery import PortfolioDriftRecoveryScanner
from snapper.application.notify.rules.base import RuleRegistry
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.notify.sidecar import describe_sidecar_task
from snapper.cli import app as cli_app
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber


@dataclass
class _Worker:
    """Expose worker entry, completion and independently gated finalization."""

    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    finalizing: asyncio.Event = field(default_factory=asyncio.Event)
    finalized: asyncio.Event = field(default_factory=asyncio.Event)
    cleanup_release: asyncio.Event = field(default_factory=asyncio.Event)
    failure: RuntimeError | None = None
    cleanup_failure: RuntimeError | None = None
    stop_on_return: asyncio.Event | None = None

    async def run(self) -> None:
        """Wait for an explicit outcome and record completion of cleanup."""
        self.entered.set()
        try:
            await self.release.wait()
            if self.failure is not None:
                raise self.failure
        finally:
            self.finalizing.set()
            await self.cleanup_release.wait()
            self.finalized.set()
            if self.cleanup_failure is not None:
                raise self.cleanup_failure

    async def receive(self) -> tuple[str, bytes]:
        """Adapt the same controlled worker to the subscriber interface."""
        await self.run()
        if self.stop_on_return is not None:
            self.stop_on_return.set()
        return "unused", b""


@dataclass
class _Harness:
    """Hold the actual sidecar and injected workers without external services."""

    receive: _Worker = field(default_factory=_Worker)
    retry: _Worker = field(default_factory=_Worker)
    scanner: MagicMock = field(
        default_factory=lambda: MagicMock(spec=PortfolioDriftRecoveryScanner)
    )
    sidecar: NotifySidecar = field(init=False)
    start: asyncio.Task[None] = field(init=False)

    def configure(self) -> None:
        """Wire collaborators without starting the real sidecar lifecycle."""
        subscriber = MagicMock(spec=ValidatedSubscriber)
        subscriber.recv_multipart = self.receive.receive
        self.scanner.start = AsyncMock()
        self.scanner.stop = AsyncMock()
        self.sidecar = NotifySidecar(
            subscriber=cast(ValidatedSubscriber, subscriber),
            repo=cast(Repository, MagicMock(spec=Repository)),
            apns=cast(ApnsClientPool, MagicMock(spec=ApnsClientPool)),
            apns_topic="test.invalid",
            tracker=SequenceTracker(),
            publisher=cast(MessagePublisher, MagicMock(spec=MessagePublisher)),
            registry=RuleRegistry(),
            portfolio_drift_recovery_scanner=cast(PortfolioDriftRecoveryScanner, self.scanner),
        )
        self.sidecar._live_halt_paging_scanner = MagicMock(spec=LiveHaltPagingScanner)
        self.sidecar._live_loss_paging_scanner = MagicMock(spec=LiveLossPagingScanner)
        self.sidecar._futures_keeper_paging_scanner = MagicMock(spec=FuturesKeeperPagingScanner)
        self.sidecar._drain_outbox = AsyncMock()
        self.sidecar._process_retry_queue_loop = self.retry.run

    def build(self) -> None:
        """Configure the sidecar and start its actual lifecycle."""
        self.configure()
        self.start = asyncio.create_task(self.sidecar.start())

    async def cleanup(self, baseline: set[asyncio.Task[object]]) -> None:
        """Drain every new task even when the behavior under test leaks ownership."""
        self.receive.cleanup_release.set()
        self.retry.cleanup_release.set()
        self.sidecar._stop_event.set()
        if not self.start.done():
            self.start.cancel()
        await asyncio.gather(self.start, return_exceptions=True)
        remaining = asyncio.all_tasks() - baseline
        for task in remaining:
            if not task.done():
                task.cancel()
        await asyncio.gather(*remaining, return_exceptions=True)
        if self.sidecar._retry_task is not None:
            await asyncio.gather(self.sidecar._retry_task, return_exceptions=True)


_WAIT_BUDGET_SECONDS: Final[float] = 5.0
_PENDING_PROBE_SECONDS: Final[float] = 0.05


def _lifecycle_state(harness: _Harness) -> str:
    """Capture worker, owner, cleanup, and scanner states before harness cleanup."""
    return (
        f"receive={harness.receive.entered.is_set()} "
        f"retry={harness.retry.entered.is_set()} "
        f"receive_finalizing={harness.receive.finalizing.is_set()} "
        f"retry_finalizing={harness.retry.finalizing.is_set()} "
        f"receive_finalized={harness.receive.finalized.is_set()} "
        f"retry_finalized={harness.retry.finalized.is_set()} "
        f"owner={describe_sidecar_task(harness.start)} "
        f"{harness.sidecar.diagnostic_state()}"
    )


async def _await_lifecycle_event(
    harness: _Harness,
    event: asyncio.Event,
    name: str,
    *,
    allow_owner_done: bool = False,
    timeout: float = _WAIT_BUDGET_SECONDS,
) -> None:
    """Race a lifecycle barrier against unexpected owner exit with pre-cleanup diagnostics."""
    waiter = asyncio.create_task(event.wait())
    try:
        watched: set[asyncio.Task[object]] = (
            {cast(asyncio.Task[object], waiter)}
            if allow_owner_done
            else {
                cast(asyncio.Task[object], waiter),
                cast(asyncio.Task[object], harness.start),
            }
        )
        done, _ = await asyncio.wait(watched, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        if not allow_owner_done and harness.start in done and not event.is_set():
            harness.start.result()
            raise AssertionError(
                f"Notify sidecar owner completed before {name}: {_lifecycle_state(harness)}"
            )
        if waiter not in done and not event.is_set():
            raise TimeoutError(
                f"Notify sidecar {name} exceeded {timeout:g}s: {_lifecycle_state(harness)}"
            )
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


async def _await_worker_entry(
    harness: _Harness,
    worker: _Worker,
    name: str,
    *,
    timeout: float = _WAIT_BUDGET_SECONDS,
) -> None:
    """Race worker readiness against owner termination within the configured budget."""
    await _await_lifecycle_event(harness, worker.entered, f"{name} entry", timeout=timeout)


@asynccontextmanager
async def _running(
    *,
    gated_cleanup: bool = False,
    receive_exits: bool = False,
    startup_timeout: float = _WAIT_BUDGET_SECONDS,
) -> AsyncIterator[_Harness]:
    """Rendezvous on both workers and always clean them after the assertion."""
    baseline = asyncio.all_tasks()
    harness = _Harness()
    if not gated_cleanup:
        harness.receive.cleanup_release.set()
        harness.retry.cleanup_release.set()
    harness.build()
    if receive_exits:
        harness.sidecar._receive_loop = harness.receive.run
    try:
        await _await_worker_entry(harness, harness.receive, "receive", timeout=startup_timeout)
        await _await_worker_entry(harness, harness.retry, "retry", timeout=startup_timeout)
        yield harness
    finally:
        await harness.cleanup(baseline)


async def _completed(task: asyncio.Task[None], *, timeout: float = _WAIT_BUDGET_SECONDS) -> bool:
    """Bound a lifecycle completion check without cancelling the inspected task."""
    done, _ = await asyncio.wait({task}, timeout=timeout)
    return task in done


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True], ids=["failure", "cancellation"])
async def test_startup_rendezvous_preserves_owner_failure(
    monkeypatch: pytest.MonkeyPatch, cancelled: bool
) -> None:
    """Observe the owner outcome before a worker-entry timeout can hide it.

    Given the start owner fails before creating either worker,
    When the harness waits for worker entry,
    Then the original failure or cancellation survives harness cleanup.
    """
    failure = (
        asyncio.CancelledError("startup cancelled") if cancelled else RuntimeError("startup failed")
    )
    monkeypatch.setattr(NotifySidecar, "start", AsyncMock(side_effect=failure))
    with pytest.raises(type(failure)) as caught:
        async with _running():
            pytest.fail("The harness admitted an owner that failed before startup")
    assert caught.value is failure


@pytest.mark.asyncio
async def test_startup_rendezvous_rejects_completed_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A normal early owner exit is distinct from a worker-entry timeout.

    Given the start owner returns without creating workers,
    When the harness waits for receive entry,
    Then it identifies the completed owner instead of reporting a timeout.
    """
    monkeypatch.setattr(NotifySidecar, "start", AsyncMock(return_value=None))
    with pytest.raises(AssertionError, match="owner completed before receive entry"):
        async with _running():
            pytest.fail("The harness admitted an owner that returned before startup")


@pytest.mark.asyncio
async def test_startup_timeout_records_pending_owner_before_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing entry reports the pending owner before cleanup cancels it.

    Given startup is blocked before either worker is created,
    When the existing one-second entry budget expires,
    Then the diagnostic records pending startup and cleanup still joins it.
    """
    release = asyncio.Event()
    finalized = asyncio.Event()

    async def blocked_start(_self: NotifySidecar) -> None:
        """Hold actual startup at its worker boundary until harness cleanup."""
        try:
            await release.wait()
        finally:
            finalized.set()

    monkeypatch.setattr(NotifySidecar, "_run_workers", blocked_start)
    with pytest.raises(TimeoutError) as caught:
        async with _running(startup_timeout=0.1):
            pytest.fail("The harness admitted workers that never entered")
    message = str(caught.value)
    assert "receive entry exceeded 0.1s" in message
    assert "receive=False retry=False" in message
    assert "owner=pending" in message
    assert "start:" in message
    assert "workers=none" in message
    assert finalized.is_set()


@pytest.mark.asyncio
async def test_retry_failure_surfaces_while_receive_is_blocked() -> None:
    """A failed retry worker fails its owning start task.

    Given a blocked receive and a retry worker,
    When the retry worker raises a specific error,
    Then start raises that same error after owned cleanup completes.
    """
    async with _running() as harness:
        failure = RuntimeError("retry failed")
        harness.retry.failure = failure
        harness.retry.release.set()
        await _await_lifecycle_event(
            harness, harness.retry.finalized, "retry finalization", allow_owner_done=True
        )
        assert await _completed(harness.start), "start ignored failed retry worker"
        assert harness.start.exception() is failure
        assert harness.receive.finalized.is_set()
        harness.scanner.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_unexpected_retry_return_surfaces() -> None:
    """Unexpected successful retry completion cannot leave partial service running.

    Given blocked receive and no stop request,
    When retry returns normally,
    Then start raises a fatal lifecycle error.
    """
    async with _running() as harness:
        harness.retry.release.set()
        await _await_lifecycle_event(
            harness, harness.retry.finalized, "retry finalization", allow_owner_done=True
        )
        assert await _completed(harness.start), "start ignored unexpected retry exit"
        assert isinstance(harness.start.exception(), RuntimeError)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True], ids=["normal-stop", "external-cancellation"])
async def test_start_awaits_owned_finalizers(cancel: bool) -> None:
    """Start remains pending while owned task finalizers are blocked.

    Given blocked receive and retry tasks with gated finalizers,
    When stop or cancellation requests teardown,
    Then start waits for both finalizers before completing.
    """
    async with _running(gated_cleanup=True) as harness:
        if cancel:
            harness.start.cancel()
        else:
            asyncio.create_task(harness.sidecar.stop())
        finalizing = asyncio.create_task(harness.retry.finalizing.wait())
        try:
            done, _ = await asyncio.wait(
                {harness.start, finalizing},
                timeout=_WAIT_BUDGET_SECONDS,
                return_when=asyncio.FIRST_COMPLETED,
            )
            assert done, f"teardown did not begin: {_lifecycle_state(harness)}"
            assert not harness.start.done(), "start completed before owned finalizers"
            harness.receive.cleanup_release.set()
            harness.retry.cleanup_release.set()
            outcomes = await asyncio.wait_for(
                asyncio.gather(harness.start, return_exceptions=True), _WAIT_BUDGET_SECONDS
            )
            assert isinstance(outcomes[0], asyncio.CancelledError) if cancel else outcomes == [None]
            assert harness.receive.finalized.is_set()
            assert harness.retry.finalized.is_set()
        finally:
            finalizing.cancel()
            await asyncio.gather(finalizing, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True], ids=["successful-retry", "failed-retry"])
async def test_retry_outcome_wins_simultaneous_stop(fails: bool) -> None:
    """A stop request permits successful completion but cannot hide a retry failure.

    Given blocked receive and retry workers,
    When stop and retry completion become ready together,
    Then retry failure remains primary while successful retry allows normal stop.
    """
    async with _running() as harness:
        failure = RuntimeError("simultaneous retry failure") if fails else None
        harness.retry.failure = failure
        harness.retry.release.set()
        harness.sidecar._stop_event.set()
        assert await _completed(harness.start)
        assert harness.start.exception() is failure
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()


@pytest.mark.asyncio
async def test_retry_failure_has_priority_over_simultaneous_receive_failure() -> None:
    """Simultaneous worker errors have stable retry-first precedence.

    Given receive and retry workers with distinct failures,
    When both outcomes are released without an intervening yield,
    Then start raises the retry error and retrieves both worker results.
    """
    async with _running() as harness:
        retry_failure = RuntimeError("primary retry error")
        harness.retry.failure = retry_failure
        harness.receive.failure = RuntimeError("secondary receive error")
        harness.receive.release.set()
        harness.retry.release.set()
        assert await _completed(harness.start)
        assert harness.start.exception() is retry_failure
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()


@pytest.mark.asyncio
async def test_independent_retry_cancellation_propagates() -> None:
    """An independently cancelled retry is not a healthy service.

    Given an active sidecar without a stop request,
    When the retry task is cancelled independently,
    Then start propagates cancellation after joining all owned tasks.
    """
    async with _running() as harness:
        assert harness.sidecar._retry_task is not None
        harness.sidecar._retry_task.cancel()
        assert await _completed(harness.start)
        assert harness.start.cancelled()
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True], ids=["retry-error", "external-cancellation"])
async def test_cleanup_failures_preserve_primary_outcome(cancel: bool) -> None:
    """Secondary teardown failures cannot replace the original failure or cancellation.

    Given scanner and receive cleanup that both fail,
    When retry fails or start is externally cancelled,
    Then all cleanup completes and the original outcome survives repeated stop.
    """
    async with _running() as harness:
        primary = RuntimeError("primary retry error")
        harness.receive.cleanup_failure = RuntimeError("secondary receive cleanup")
        harness.scanner.stop.side_effect = RuntimeError("secondary scanner cleanup")
        if cancel:
            harness.start.cancel()
        else:
            harness.retry.failure = primary
            harness.retry.release.set()
        assert await _completed(harness.start)
        if cancel:
            assert harness.start.cancelled()
        else:
            assert harness.start.exception() is primary
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()
        harness.scanner.stop.assert_awaited_once()
        await harness.sidecar.stop()
        await harness.sidecar.stop()
        harness.scanner.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_normal_stop_reports_cleanup_failure_after_joining_workers() -> None:
    """A cleanup failure remains visible when there was no earlier primary error.

    Given healthy workers and a scanner whose stop fails,
    When normal stop is requested,
    Then start raises that cleanup error after both workers have finalized.
    """
    async with _running() as harness:
        failure = RuntimeError("scanner stop failed")
        harness.scanner.stop.side_effect = failure
        await harness.sidecar.stop()
        assert await _completed(harness.start)
        assert harness.start.exception() is failure
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()
        await harness.sidecar.stop()
        harness.scanner.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_partial_scanner_start_failure_is_cleaned_once() -> None:
    """A partially started scanner is cleaned even before workers are spawned.

    Given scanner startup raises a specific error,
    When sidecar start fails and the CLI-style finally calls stop,
    Then the startup error survives and scanner cleanup runs exactly once.
    """
    baseline = asyncio.all_tasks()
    harness = _Harness()
    harness.build()
    failure = RuntimeError("scanner startup failed")
    harness.scanner.start.side_effect = failure
    try:
        with pytest.raises(RuntimeError) as caught:
            try:
                await harness.start
            finally:
                await harness.sidecar.stop()
        assert caught.value is failure
        harness.scanner.stop.assert_awaited_once()
        assert not harness.retry.entered.is_set()
        assert not harness.receive.entered.is_set()
    finally:
        await harness.cleanup(baseline)


def dispatch_call(worker: _Worker) -> Callable[[str, bytes, datetime], Awaitable[None]]:
    """Adapt a controlled worker to the timestamped dispatch interface."""

    async def dispatch(_topic: str, _payload: bytes, _now: datetime) -> None:
        """Block dispatch until explicitly released or cancelled."""
        await worker.run()

    return dispatch


@pytest.mark.asyncio
async def test_retry_failure_interrupts_blocked_dispatch() -> None:
    """Retry supervision remains active during message dispatch.

    Given the receive worker is blocked inside a dispatched message,
    When the retry worker fails,
    Then start raises that failure after the dispatch finalizer completes.
    """
    async with _running() as harness:
        dispatch = _Worker()
        dispatch.cleanup_release.set()
        harness.sidecar._dispatch = AsyncMock(side_effect=dispatch_call(dispatch))
        harness.receive.release.set()
        await _await_lifecycle_event(harness, dispatch.entered, "dispatch entry")
        failure = RuntimeError("retry failed during dispatch")
        harness.retry.failure = failure
        harness.retry.release.set()
        assert await _completed(harness.start)
        assert harness.start.exception() is failure
        assert dispatch.finalized.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("has_primary", [False, True])
@pytest.mark.parametrize("cleanup_fails", [False, True])
async def test_cancellation_during_scanner_cleanup_preserves_primary(
    has_primary: bool, cleanup_fails: bool
) -> None:
    """Cancellation during cleanup preserves the established primary outcome.

    Given normal stop or retry failure has entered blocked scanner cleanup,
    When start is cancelled and scanner cleanup finishes or fails,
    Then start joins cleanup and preserves retry failure or the new cancellation.
    """
    async with _running() as harness:
        entered = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()

        async def stop_scanner() -> None:
            """Expose scanner cleanup that fails after its release rendezvous."""
            entered.set()
            await release.wait()
            finished.set()
            if cleanup_fails:
                raise RuntimeError("scanner cleanup after cancellation")

        harness.scanner.stop.side_effect = stop_scanner
        primary = RuntimeError("retry error before cancellation")
        try:
            if has_primary:
                harness.retry.failure = primary
                harness.retry.release.set()
            else:
                await harness.sidecar.stop()
            await _await_lifecycle_event(harness, entered, "scanner cleanup entry")
            harness.start.cancel()
            release.set()
            assert await _completed(harness.start)
            if has_primary:
                assert harness.start.exception() is primary
            else:
                assert harness.start.cancelled()
            assert finished.is_set()
            assert harness.receive.finalized.is_set()
            assert harness.retry.finalized.is_set()
            await harness.sidecar.stop()
            harness.scanner.stop.assert_awaited_once()
        finally:
            release.set()


def _stub_cli_dependencies(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Replace every CLI transport and configuration boundary with inert collaborators."""
    bootstrap = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        zmq_broker_xpub="tcp://127.0.0.1:7501",
    )
    apns_config = SimpleNamespace(topic="test.invalid", environment="sandbox")
    monkeypatch.setattr(cli_app, "get_bootstrap_settings", lambda: bootstrap)
    repo = MagicMock(spec=Repository, get_active_setting_value=AsyncMock(return_value=None))
    monkeypatch.setattr(cli_app, "get_repository", MagicMock(return_value=repo))
    monkeypatch.setattr(cli_app, "get_settings_service", AsyncMock(return_value=MagicMock()))
    monkeypatch.setattr(cli_app, "load_apns_config", MagicMock(return_value=apns_config))
    monkeypatch.setattr(cli_app, "build_apns_client_pool", MagicMock(return_value=MagicMock()))
    monkeypatch.setattr(cli_app, "ValidatedSubscriber", MagicMock(return_value=MagicMock()))
    monkeypatch.setattr(cli_app, "apply_hwm", MagicMock())
    context = MagicMock()
    monkeypatch.setattr(cli_app.zmq.asyncio, "Context", MagicMock(return_value=context))
    return context


def test_cli_final_stop_preserves_retry_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """The actual CLI finally cannot rethrow an already-observed scanner cleanup failure.

    Given an actual sidecar whose retry and scanner cleanup both fail,
    When the notify CLI awaits start and subsequently calls stop in its finally,
    Then the retry error remains visible and scanner cleanup runs only once.
    """
    context = _stub_cli_dependencies(monkeypatch)
    harness = _Harness()
    primary = RuntimeError("CLI primary retry failure")

    def make_sidecar(**_kwargs: object) -> NotifySidecar:
        """Inject controlled workers while retaining the actual sidecar implementation."""
        harness.configure()
        harness.receive.cleanup_release.set()
        harness.retry.cleanup_release.set()
        harness.retry.failure = primary
        harness.retry.release.set()
        harness.scanner.stop.side_effect = RuntimeError("CLI secondary scanner failure")
        return harness.sidecar

    monkeypatch.setattr(cli_app, "NotifySidecar", make_sidecar)
    result = CliRunner().invoke(cli_app.app, ["notify"])
    assert result.exit_code == 1
    assert result.exception is primary
    harness.scanner.stop.assert_awaited_once()
    assert harness.retry.finalized.is_set()
    context.destroy.assert_called_once_with(linger=cli_app._NOTIFY_LINGER_MS)


@pytest.mark.asyncio
async def test_unexpected_receive_worker_return_surfaces() -> None:
    """An unexpected receive worker exit is fatal independently of retry health.

    Given an active retry worker and no stop request,
    When the receive worker returns normally,
    Then start raises a receive lifecycle error and joins retry.
    """
    async with _running(receive_exits=True) as harness:
        harness.receive.release.set()
        assert await _completed(harness.start)
        failure = harness.start.exception()
        assert isinstance(failure, RuntimeError)
        assert "receive" in str(failure)
        assert harness.retry.finalized.is_set()


@pytest.mark.asyncio
async def test_secondary_cleanup_diagnostics_exclude_exception_payloads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Cleanup diagnostics expose stage and class without exception payloads.

    Given secondary errors containing device-token and database-DSN sentinels,
    When retry failure triggers receive and scanner cleanup,
    Then diagnostics contain both stages but neither secret nor a traceback.
    """
    token = "device-token-secret-sentinel"
    dsn = "postgresql://private-user:private-password@private-host/database"
    handler = logger.add(caplog.handler, format="{message}", level="ERROR")
    try:
        async with _running() as harness:
            harness.receive.cleanup_failure = RuntimeError(token)
            harness.scanner.stop.side_effect = RuntimeError(dsn)
            harness.retry.failure = RuntimeError("primary retry failure")
            harness.retry.release.set()
            assert await _completed(harness.start)
            assert harness.start.exception() is harness.retry.failure
    finally:
        logger.remove(handler)
    messages = [record.getMessage() for record in caplog.records]
    assert any("stage=worker" in message and "RuntimeError" in message for message in messages)
    assert any("stage=scanner" in message and "RuntimeError" in message for message in messages)
    assert all(token not in message and dsn not in message for message in messages)
    assert all(record.exc_info is None for record in caplog.records)


@pytest.mark.asyncio
async def test_stop_arriving_with_received_frame_prevents_dispatch() -> None:
    """A frame received during shutdown cannot start new dispatch work.

    Given a receive already in flight,
    When stop becomes set before that receive returns its frame,
    Then start joins workers without dispatching the received payload.
    """
    async with _running() as harness:
        dispatch = AsyncMock()
        harness.sidecar._dispatch = dispatch
        harness.receive.stop_on_return = harness.sidecar._stop_event
        harness.receive.release.set()
        assert await _completed(harness.start)
        assert harness.start.exception() is None
        dispatch.assert_not_awaited()
        assert harness.retry.finalized.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("has_primary", [False, True], ids=["normal-stop", "retry-error"])
async def test_scanner_self_cancellation_preserves_primary(has_primary: bool) -> None:
    """Observe scanner cancellation without discarding an earlier retry failure.

    Given scanner cleanup independently cancels after all workers have joined,
    When normal stop or a retry failure initiates teardown,
    Then cancellation surfaces only without an older failure and stop stays idempotent.
    """
    async with _running() as harness:
        entered = asyncio.Event()
        release = asyncio.Event()
        primary = RuntimeError("retry failed before scanner cancellation")

        async def stop_scanner() -> None:
            """Cancel independently after the test observes scanner cleanup entry."""
            entered.set()
            await release.wait()
            raise asyncio.CancelledError("scanner cancelled itself")

        harness.scanner.stop.side_effect = stop_scanner
        try:
            if has_primary:
                harness.retry.failure = primary
                harness.retry.release.set()
            else:
                await harness.sidecar.stop()
            await _await_lifecycle_event(harness, entered, "scanner cleanup entry")
            assert harness.receive.finalized.is_set()
            assert harness.retry.finalized.is_set()
            release.set()
            assert await _completed(harness.start)
            if has_primary:
                assert harness.start.exception() is primary
            else:
                assert harness.start.cancelled()
            await harness.sidecar.stop()
            harness.scanner.stop.assert_awaited_once()
        finally:
            release.set()


@pytest.mark.asyncio
async def test_cancellation_during_partial_scanner_start_cleans_once() -> None:
    """Cancellation during startup still releases the partially started scanner.

    Given scanner startup is blocked before any workers can be created,
    When the start owner receives external cancellation,
    Then startup finalizes, scanner cleanup runs once and cancellation propagates.
    """
    baseline = asyncio.all_tasks()
    harness = _Harness()
    harness.configure()
    entered = asyncio.Event()
    finalized = asyncio.Event()
    release = asyncio.Event()

    async def start_scanner() -> None:
        """Expose partial startup and completion of its cancellation finalizer."""
        entered.set()
        try:
            await release.wait()
        finally:
            finalized.set()

    harness.scanner.start.side_effect = start_scanner
    harness.start = asyncio.create_task(harness.sidecar.start())
    try:
        await _await_lifecycle_event(harness, entered, "partial scanner start")
        harness.start.cancel()
        assert await _completed(harness.start)
        assert harness.start.cancelled()
        assert finalized.is_set()
        assert not harness.receive.entered.is_set()
        assert not harness.retry.entered.is_set()
        harness.scanner.stop.assert_awaited_once()
        await harness.sidecar.stop()
        harness.scanner.stop.assert_awaited_once()
    finally:
        release.set()
        await harness.cleanup(baseline)


@pytest.mark.asyncio
async def test_worker_cleanup_failure_precedes_scanner_failure_on_normal_stop() -> None:
    """The first teardown failure becomes primary when workers were healthy.

    Given receive finalization fails before scanner cleanup also fails,
    When normal stop joins the sidecar's owned tasks,
    Then the receive failure surfaces unchanged after all cleanup completes.
    """
    async with _running() as harness:
        primary = RuntimeError("receive cleanup failed first")
        harness.receive.cleanup_failure = primary
        harness.scanner.stop.side_effect = RuntimeError("scanner cleanup failed second")
        await harness.sidecar.stop()
        assert await _completed(harness.start)
        assert harness.start.exception() is primary
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()
        harness.scanner.stop.assert_awaited_once()
        await harness.sidecar.stop()
        harness.scanner.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_direct_start_does_not_adopt_outer_handled_exception() -> None:
    """An unrelated exception handled by the caller is not a lifecycle failure.

    Given the caller directly awaits start from inside an unrelated except block,
    When healthy workers stop normally and scanner cleanup fails,
    Then the scanner error surfaces instead of the caller's ambient exception.
    """
    harness = _Harness()
    harness.configure()
    harness.receive.cleanup_release.set()
    harness.retry.cleanup_release.set()
    failure = RuntimeError("scanner failed during direct start")
    harness.scanner.stop.side_effect = failure

    async def stop_after_entry() -> None:
        """Signal stop after both owned workers enter their controlled waits."""
        await harness.receive.entered.wait()
        await harness.retry.entered.wait()
        await harness.sidecar.stop()

    stopper = asyncio.create_task(stop_after_entry())
    try:
        try:
            raise ValueError("unrelated handled caller error")
        except ValueError:
            async with asyncio.timeout(_WAIT_BUDGET_SECONDS):
                with pytest.raises(RuntimeError) as caught:
                    await harness.sidecar.start()
            assert caught.value is failure
        assert harness.receive.finalized.is_set()
        assert harness.retry.finalized.is_set()
        await harness.sidecar.stop()
        harness.scanner.stop.assert_awaited_once()
    finally:
        harness.sidecar._stop_event.set()
        for task in [stopper, *harness.sidecar._workers]:
            if not task.done():
                task.cancel()
        await asyncio.gather(stopper, *harness.sidecar._workers, return_exceptions=True)


@dataclass
class _RepeatedCancellationProbe:
    """Observe actual shield cancellation and a gated scanner finalizer."""

    scanner_entered: asyncio.Event = field(default_factory=asyncio.Event)
    scanner_release: asyncio.Event = field(default_factory=asyncio.Event)
    scanner_finalized: asyncio.Event = field(default_factory=asyncio.Event)
    cancellations: list[asyncio.CancelledError] = field(default_factory=list)

    async def stop_scanner(self) -> None:
        """Record successful scanner cleanup only after its gate is released."""
        self.scanner_entered.set()
        await self.scanner_release.wait()
        self.scanner_finalized.set()

    def observe_shield(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Record the real cancellation instance without replacing shield behavior."""
        real_shield = asyncio.shield

        async def observed_shield[T](awaitable: Awaitable[T]) -> T:
            """Delegate to asyncio and rethrow the exact delivered cancellation."""
            try:
                return await real_shield(awaitable)
            except asyncio.CancelledError as exc:
                self.cancellations.append(exc)
                raise

        monkeypatch.setattr(asyncio, "shield", observed_shield)


async def _cancel_at_loop_checkpoints(task: asyncio.Task[None], count: int) -> None:
    """Deliver distinct cancellations separated by scheduled owner execution."""
    loop = asyncio.get_running_loop()
    for index in range(count):
        task.cancel(f"owner cancellation {index + 1}")
        checkpoint: asyncio.Future[None] = loop.create_future()
        loop.call_soon(checkpoint.set_result, None)
        await checkpoint


async def _assert_repeated_cancel_outcome(
    harness: _Harness, probe: _RepeatedCancellationProbe, primary: RuntimeError | None
) -> None:
    """Read the owner's actual exception after all cleanup gates have opened."""
    assert await _completed(harness.start)
    if primary is not None:
        with pytest.raises(RuntimeError) as failure:
            await harness.start
        assert failure.value is primary
    else:
        with pytest.raises(asyncio.CancelledError) as cancellation:
            await harness.start
        assert cancellation.value is probe.cancellations[0]
    assert harness.receive.finalized.is_set()
    assert harness.retry.finalized.is_set()
    assert probe.scanner_finalized.is_set()
    assert all(task.done() for task in harness.sidecar._workers)
    assert harness.sidecar._cleanup_complete is True
    assert harness.sidecar._running is False
    await harness.sidecar.stop()
    harness.scanner.stop.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [2, 3], ids=["two-cancellations", "three-cancellations"])
@pytest.mark.parametrize("during_workers", [False, True], ids=["scanner-gate", "worker-gate"])
@pytest.mark.parametrize("has_primary", [False, True], ids=["cancel-primary", "retry-primary"])
async def test_repeated_owner_cancellation_keeps_cleanup_owned(
    monkeypatch: pytest.MonkeyPatch, count: int, during_workers: bool, has_primary: bool
) -> None:
    """Repeated cancellation cannot abandon teardown or publish false completion.

    Given worker or scanner finalization is gated after stop or retry failure,
    When the owner receives two or three distinct cancellation requests,
    Then cleanup remains owned until release and the original primary survives.
    """
    probe = _RepeatedCancellationProbe()
    probe.observe_shield(monkeypatch)
    primary = RuntimeError("retry primary before repeated cancellation") if has_primary else None
    async with _running(gated_cleanup=during_workers) as harness:
        harness.scanner.stop.side_effect = probe.stop_scanner
        try:
            if primary is not None:
                harness.retry.cleanup_release.set()
                harness.retry.failure = primary
                harness.retry.release.set()
            else:
                await harness.sidecar.stop()
            cleanup_entered = (
                harness.receive.finalizing if during_workers else probe.scanner_entered
            )
            await _await_lifecycle_event(harness, cleanup_entered, "cleanup gate entry")
            await _cancel_at_loop_checkpoints(harness.start, count)
            prematurely_completed = await _completed(harness.start, timeout=_PENDING_PROBE_SECONDS)
            assert harness.sidecar._cleanup_complete is False
            assert harness.sidecar._running is True
            assert prematurely_completed is False
            assert len(probe.cancellations) == count
            assert not probe.scanner_finalized.is_set()
            harness.receive.cleanup_release.set()
            harness.retry.cleanup_release.set()
            probe.scanner_release.set()
            await _assert_repeated_cancel_outcome(harness, probe, primary)
        finally:
            probe.scanner_release.set()
            harness.receive.cleanup_release.set()
            harness.retry.cleanup_release.set()


@pytest.mark.asyncio
async def test_independent_cleanup_cancellation_does_not_mark_complete() -> None:
    """An independently aborted cleanup remains incomplete and can be retried.

    Given normal stop has reached scanner cleanup owned by the cleanup task,
    When that cleanup task is cancelled independently rather than its owner,
    Then cancellation propagates without false completion and later stop retries cleanup.
    """
    probe = _RepeatedCancellationProbe()
    async with _running() as harness:
        cleanup_tasks: list[asyncio.Task[BaseException | None]] = []
        original_cleanup: Callable[[BaseException | None], Awaitable[BaseException | None]] = (
            harness.sidecar._cleanup_workers
        )

        async def observe_cleanup(primary: BaseException | None) -> BaseException | None:
            """Expose the real cleanup task while delegating its entire implementation."""
            current = asyncio.current_task()
            assert current is not None
            cleanup_tasks.append(cast(asyncio.Task[BaseException | None], current))
            return await original_cleanup(primary)

        harness.sidecar._cleanup_workers = observe_cleanup
        harness.scanner.stop.side_effect = probe.stop_scanner
        try:
            await harness.sidecar.stop()
            await _await_lifecycle_event(harness, probe.scanner_entered, "scanner cleanup entry")
            (cleanup_task,) = cleanup_tasks
            cleanup_task.cancel("independent cleanup cancellation")
            assert await _completed(harness.start)
            assert harness.start.cancelled()
            assert cleanup_task.cancelled()
            assert harness.sidecar._cleanup_complete is False
            assert harness.sidecar._running is False
            assert harness.receive.finalized.is_set()
            assert harness.retry.finalized.is_set()
            assert not probe.scanner_finalized.is_set()
            harness.scanner.stop.assert_awaited_once()
            probe.scanner_release.set()
            await harness.sidecar.stop()
            assert probe.scanner_finalized.is_set()
            assert harness.scanner.stop.await_count == 2
            assert harness.sidecar._cleanup_complete is True
        finally:
            probe.scanner_release.set()


@pytest.mark.asyncio
async def test_teardown_timeout_captures_redacted_owner_cleanup_and_scanner_states() -> None:
    """Capture live owner, worker, cleanup, and scanner states before teardown cancels them.

    Given: Shutdown is blocked before reaching the awaited scanner barrier while a
        sibling scanner loop task holds a secret-bearing failure.
    When: _await_lifecycle_event reaches its timeout budget.
    Then: The diagnostic records pending owner/cleanup frames and scanner task states
        without leaking exception messages or secrets, and cleanup still completes.
    """
    secret = "postgresql://secret-user:secret-pass@db.internal/snapper"
    unreached = asyncio.Event()
    scanner_gate = asyncio.Event()

    async def blocked_stop() -> None:
        """Hold scanner stop indefinitely until finally releases the gate."""
        await scanner_gate.wait()

    async def failing_scanner_loop() -> None:
        """Fail with a secret payload to verify redaction in diagnostic_state."""
        raise RuntimeError(secret)

    async with _running() as harness:
        failed_loop = asyncio.create_task(failing_scanner_loop())
        await asyncio.gather(failed_loop, return_exceptions=True)
        harness.sidecar._live_halt_paging_scanner._loop_task = failed_loop
        harness.scanner.stop.side_effect = blocked_stop
        try:
            await harness.sidecar.stop()
            with pytest.raises(TimeoutError) as caught:
                await _await_lifecycle_event(harness, unreached, "scanner barrier", timeout=0.05)
            diagnostic = str(caught.value)
            assert "scanner barrier exceeded 0.05s" in diagnostic
            assert "owner=pending[" in diagnostic
            assert "cleanup=pending[" in diagnostic
            assert "workers=cancelled,cancelled,completed" in diagnostic
            assert "halt=failed:RuntimeError" in diagnostic
            assert "drift=idle" in diagnostic
            assert secret not in diagnostic
        finally:
            scanner_gate.set()
        assert await _completed(harness.start)


@pytest.mark.asyncio
async def test_teardown_barrier_surfaces_early_owner_failure_instead_of_timeout() -> None:
    """Distinguish an early owner failure from a blocked teardown barrier.

    Given: Retry worker fails while scanner cleanup returns immediately without
        setting the expected barrier event.
    When: _await_lifecycle_event waits on that unreached barrier.
    Then: The underlying primary retry RuntimeError surfaces immediately instead
        of waiting for a timeout.
    """
    unreached = asyncio.Event()
    primary = RuntimeError("early owner termination before barrier")
    async with _running() as harness:
        harness.retry.failure = primary
        harness.retry.release.set()
        with pytest.raises(RuntimeError) as caught:
            await _await_lifecycle_event(harness, unreached, "unreached barrier")
        assert caught.value is primary
