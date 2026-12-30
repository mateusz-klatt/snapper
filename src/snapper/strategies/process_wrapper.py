"""Strategy process wrapper.

This module provides functionality to wrap strategies as managed processes
that can be controlled via the process manager.
"""

import asyncio
import copy
from collections.abc import Mapping
from typing import Any
from typing import Protocol
from typing import TypedDict
from typing import Unpack
from typing import cast

from loguru import logger

from snapper.application.process_manager.models import RegisterableProcess
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.process_manager.registry import set_process_source_module
from snapper.config.settings import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.strategies.base import BaseStrategy
from snapper.strategies.base import StrategyConfig
from snapper.strategies.factory import StrategyFactory
from snapper.utils.logging import set_log_context


class _StrategyProcessScope(TypedDict, total=False):
    """Optional wallet identity and live quantity caps for the wrapper."""

    wallet_public_id: str
    operator_public_id: str
    max_order_base_qty: int | float | None
    order_base_qty: int | float | None


class _StrategyTeardownState(Protocol):
    """The process state needed to stop its current strategy."""

    config: StrategyConfig
    factory: StrategyFactory
    strategy: BaseStrategy | None
    _stop_event: asyncio.Event | None
    _stop_lock: asyncio.Lock


async def _stop_owned_strategy(
    process: _StrategyTeardownState, *, request_stop: bool = False
) -> None:
    """Stop the strategy captured before waiting and clear it only on success.

    Args:
        process: State of the process that owns the strategy.
        request_stop: Signal the run to exit before its strategy is torn down.
    """
    strategy = process.strategy
    event = process._stop_event
    if request_stop and event is not None and not event.is_set():
        event.set()
    if strategy is None:
        return
    async with process._stop_lock:
        if process.strategy is not strategy:
            return
        await process.factory.stop_strategy(process.config.name)
        process.strategy = None
        logger.success(f"Strategy '{process.config.name}' stopped")


def _supervised_strategy_tasks(strategy: BaseStrategy | None) -> set[asyncio.Task[None]]:
    """Return the listen and poll tasks a strategy process must supervise.

    Args:
        strategy: Running strategy, or None before start finishes.

    Returns:
        Tasks that should keep the process alive. Missing tasks are omitted.
    """
    if strategy is None:
        return set()
    tasks: set[asyncio.Task[None]] = set()
    listen_task = getattr(strategy, "_listen_task", None)
    poll_task = getattr(strategy, "_poll_task", None)
    if isinstance(listen_task, asyncio.Task):
        tasks.add(listen_task)
    if isinstance(poll_task, asyncio.Task):
        tasks.add(poll_task)
    return tasks


def _dead_strategy_task(
    name: str,
    tasks: set[asyncio.Task[None]],
    done: set[asyncio.Future[object]],
    poll_task: asyncio.Task[None] | None,
) -> None:
    """Raise when a supervised task exited before the process stopped.

    Args:
        name: Strategy name used in the error.
        tasks: Tasks that were being supervised.
        done: Tasks completed by the wait.
        poll_task: The strategy poll task, when one is running.

    Raises:
        RuntimeError: A supervised loop exited while the process should run.
    """
    for task in tasks:
        if task not in done:
            continue
        exc = None if task.cancelled() else task.exception()
        kind = "poll loop" if task is poll_task else "listen loop"
        error = RuntimeError(f"Strategy '{name}' {kind} exited unexpectedly")
        if exc is None:
            raise error
        raise error from exc


def _record_factory_source_module(process_name: str, strategy_class: str) -> None:
    """Record the registered strategy class module before wrapper fallback."""
    resolved = StrategyFactory.STRATEGY_CLASSES.get(strategy_class)
    if resolved is not None:
        set_process_source_module(process_name, resolved.__module__)


def create_strategy_process(
    process_name: str,
    strategy_class: str,
    default_config: dict[str, Any],
    reference_identity_params: Mapping[str, str] | None = None,
    seeded_identity_params: tuple[str, ...] = (),
) -> type:
    """Create a process class wrapper for a strategy.

    Dynamically creates a RegisterableProcess subclass that wraps
    a strategy for management by the process manager.

    Args:
        process_name: Name for the process.
        strategy_class: Name of the strategy class.
        default_config: Default configuration for the strategy.
        reference_identity_params: Scoped-strategy nested identity references
            (name -> kind) read from the strategy class, empty otherwise.
        seeded_identity_params: Scoped-strategy nested seeded-identity keys
            read from the strategy class, empty otherwise.

    Returns:
        The dynamically created process class.
    """

    @register_process(
        process_name,
        description=f"Strategy: {strategy_class} ({default_config.get('name', 'unnamed')})",
        priority=50,
        role=ProcessRoleEnum.STRATEGY,
        tags=("strategy", strategy_class.lower()),
        parameters_model=StrategyProcessParameters,
        enabled=False,
        mode=ProcessModeEnum.THREAD,
        reference_identity_params=reference_identity_params,
        seeded_identity_params=seeded_identity_params,
    )
    class StrategyProcess(RegisterableProcess):
        @staticmethod
        def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
            """Return a fresh copy of the strategy's default config.

            A copy — never the shared ``default_config`` template captured in
            this closure — so a caller that mutates the result (for example
            the persistence layer minting a seeded-identity token in place)
            can never pollute the template and leak that value into a later
            instance created from the same strategy.
            """
            return copy.deepcopy(default_config)

        def __init__(
            self,
            name: str,
            inputs: list[str],
            outputs: list[str],
            exchange: OrderExchange = ExchangeEnum.PAPER,
            params: dict[str, Any] | None = None,
            **scope: Unpack[_StrategyProcessScope],
        ) -> None:
            self.process_name = process_name
            self.config = StrategyConfig(
                name=name,
                strategy_class=strategy_class,
                inputs=inputs,
                outputs=outputs,
                exchange=exchange,
                params=params or {},
                **scope,
            )
            self.strategy: BaseStrategy | None = None
            self.factory = StrategyFactory()
            self._stop_event: asyncio.Event | None = None
            self._stop_lock = asyncio.Lock()
            logger.info(
                f"Strategy process '{process_name}' initialized with config: "
                f"name={name}, inputs={inputs}, outputs={outputs}, exchange={exchange}"
            )

        async def start(self) -> None:
            set_log_context(f"strat:{self.config.name}")
            logger.info(f"Starting strategy process: {self.process_name}")
            self._stop_event = asyncio.Event()
            try:
                self.strategy = self.factory.create_strategy(self.config)
                await self.factory.start_strategy(self.config.name)
                logger.success(
                    f"Strategy '{self.config.name}' started successfully "
                    f"(class: {self.config.strategy_class})"
                )
                await self._wait_stop_or_listen_death()
            except asyncio.CancelledError:
                logger.info(f"Strategy process '{self.process_name}' start task cancelled")
                await self._cleanup_failed_run()
                raise
            except Exception as e:
                logger.error(f"Failed to start strategy '{self.config.name}': {e}")
                await self._cleanup_failed_run()
                raise
            finally:
                self._stop_event = None
                logger.debug(f"Strategy process '{self.process_name}' start coroutine exiting")

        async def _cleanup_failed_run(self) -> None:
            """Try to stop a failed run while preserving its original error."""
            try:
                await _stop_owned_strategy(self)
            except Exception as cleanup_error:
                logger.warning(
                    f"Failed to stop strategy '{self.config.name}' during cleanup: {cleanup_error}"
                )

        async def _wait_stop_or_listen_death(self) -> None:
            """Block until stop is requested or the listen loop dies.

            The strategy's listen loop is a fire-and-forget task; before
            this guard its unexpected death produced a ZOMBIE (P7 soak
            finding: heartbeats kept reporting running=True while the
            strategy consumed nothing). Waiting on BOTH the stop event
            and the listen task converts an unexpected loop exit into a
            raised error, so the launcher's task-exception watchdog
            restarts the whole strategy process.

            Raises:
                RuntimeError: The listen loop exited while the process
                    was still supposed to run (chained to the loop's own
                    exception when it raised one).
            """
            assert self._stop_event is not None
            stop_wait = asyncio.ensure_future(self._stop_event.wait())
            tasks = _supervised_strategy_tasks(self.strategy)
            if not tasks:
                await stop_wait
                return
            try:
                done, _ = await asyncio.wait(
                    {stop_wait, *tasks}, return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                if not stop_wait.done():
                    stop_wait.cancel()
            if self._stop_event.is_set():
                return
            poll_task = getattr(self.strategy, "_poll_task", None)
            _dead_strategy_task(
                self.config.name,
                tasks,
                cast(set[asyncio.Future[object]], done),
                poll_task if isinstance(poll_task, asyncio.Task) else None,
            )

        async def stop(self) -> None:
            logger.info(f"Stopping strategy process: {self.process_name}")
            await _stop_owned_strategy(self, request_stop=True)

        def get_status(self) -> dict[str, Any]:
            is_running = self.strategy is not None and self.strategy.is_running
            return {
                "process_name": self.process_name,
                "strategy_name": self.config.name,
                "strategy_class": self.config.strategy_class,
                "inputs": self.config.inputs,
                "outputs": self.config.outputs,
                "exchange": self.config.exchange,
                "params": self.config.params,
                "running": is_running,
            }

    _record_factory_source_module(process_name, strategy_class)
    return StrategyProcess
