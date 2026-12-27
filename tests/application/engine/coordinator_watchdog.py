"""Shared bounded watchdog settings and task-stack diagnostics for coordinator tests.

Inert event-gated coordinator lifetimes complete in a few event-loop ticks,
but under ``pytest -n 2 --cov`` on shared 2-vCPU CI runners a single GC or
OS scheduling pause can exceed 1-2 s and expire a tight 1 s watchdog in the
same event-loop turn that cancellation is delivered. Five seconds adds zero
latency to passing tests while still failing fast on a real deadlock.
"""

import asyncio
import traceback
from typing import cast
from weakref import WeakKeyDictionary

from snapper.application.engine.coordinator_lifecycle import CoordinatorLifetime

WATCHDOG_TIMEOUT_S = 5.0

_TASK_LIFETIMES: WeakKeyDictionary[asyncio.Task[object], CoordinatorLifetime] = WeakKeyDictionary()


def register_task_lifetime(
    task: asyncio.Task[object],
    lifetime: CoordinatorLifetime,
) -> None:
    """Associate a harness task with its coordinator lifetime for timeout diagnostics.

    Args:
        task: Task observed by test watchdogs.
        lifetime: Owning coordinator lifetime state to summarize if the task stalls.
    """
    _TASK_LIFETIMES[task] = lifetime


def _format_task_stack(task: asyncio.Task[object]) -> str:
    """Format one asyncio task's state and active coroutine stack without lifetime expansion.

    Args:
        task: Task whose status and stack frames should be summarized.

    Returns:
        Human-readable task header and active stack frames.
    """
    frames = task.get_stack()
    stack = (
        "".join(traceback.format_stack(frames[-1])).strip()
        if frames
        else "<no active stack frames>"
    )
    return f"task={task.get_name()} done={task.done()} cancelling={task.cancelling()}\n{stack}"


def format_lifetime_stage(lifetime: CoordinatorLifetime) -> str:
    """Summarize coordinator lifetime and cleanup stage for timeout diagnostics.

    Args:
        lifetime: Coordinator lifetime state to inspect on watchdog expiry.

    Returns:
        Multi-line summary of lifecycle flags, cleanup task state, and workers.
    """
    cleanup = lifetime.cleanup_task
    cleanup_state = (
        "none" if cleanup is None else f"done={cleanup.done()} cancelling={cleanup.cancelling()}"
    )
    header = (
        f"lifetime: started={lifetime.started} "
        f"stop_requested={lifetime.stop_requested} "
        f"joining_workers={lifetime.joining_workers} "
        f"finishing={lifetime.finishing} "
        f"cleanup_task={cleanup_state}"
    )
    if not lifetime.workers:
        return header
    worker_blocks = [
        _format_task_stack(cast(asyncio.Task[object], worker)) for worker in lifetime.workers
    ]
    return header + "\nworkers:\n" + "\n---\n".join(worker_blocks)


def format_pending_task(task: asyncio.Task[object]) -> str:
    """Summarize a still-pending asyncio task, its stack, and any registered lifetime stage.

    Args:
        task: Task that remained pending past the test watchdog bound.

    Returns:
        Human-readable task state, coroutine stack frames, and optional lifetime stage.
    """
    summary = _format_task_stack(task)
    lifetime = _TASK_LIFETIMES.get(task)
    if lifetime is None:
        return summary
    return f"{summary}\n{format_lifetime_stage(lifetime)}"
