"""Shared bounded watchdog settings and await-chain diagnostics for coordinator tests.

Inert event-gated coordinator lifetimes normally complete in a few event-loop
ticks, while the intermittent CI failure in ``#1178`` showed a 1.468 s gap
between ``Starting signal listen loop`` and ``Signal listen loop cancelled`` —
consistent with a scheduling delay exceeding the prior 1 s watchdog before
teardown completed, without ruling out a delayed join under load. Raising the
shared bound to 5 s mitigates transient scheduling stalls without slowing
passing tests, while capturing full coroutine await chains and
``CoordinatorLifetime`` / ``cleanup_task`` stage isolates any recurrence.
"""

import asyncio
import traceback
from types import FrameType
from typing import cast
from weakref import WeakKeyDictionary
from weakref import ref

from snapper.application.engine.coordinator_lifecycle import CoordinatorLifetime

WATCHDOG_TIMEOUT_S = 5.0

_TASK_LIFETIMES: WeakKeyDictionary[asyncio.Task[object], ref[CoordinatorLifetime]] = (
    WeakKeyDictionary()
)


def register_task_lifetime(
    task: asyncio.Task[object],
    lifetime: CoordinatorLifetime,
) -> None:
    """Associate a harness task weakly with its coordinator lifetime for diagnostics.

    Storing a weak reference to ``lifetime`` avoids a strong path from this
    registry through ``lifetime.owner`` back to ``task``.

    Args:
        task: Task observed by test watchdogs.
        lifetime: Owning coordinator lifetime state to summarize if the task stalls.
    """
    _TASK_LIFETIMES[task] = ref(lifetime)


def _await_chain_frames(task: asyncio.Task[object]) -> list[FrameType]:
    """Collect active frames along a task's suspended coroutine await chain.

    Args:
        task: Task whose coroutine chain should be inspected.

    Returns:
        Ordered outer-to-inner frame list, falling back to ``task.get_stack()``.
    """
    frames: list[FrameType] = []
    seen: set[int] = set()
    current: object = task.get_coro()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        frame = getattr(current, "cr_frame", None) or getattr(current, "gi_frame", None)
        if isinstance(frame, FrameType):
            frames.append(frame)
        current = getattr(current, "cr_await", None) or getattr(current, "gi_yieldfrom", None)
    if frames:
        return frames
    return list(task.get_stack())


def _format_task_stack(task: asyncio.Task[object]) -> str:
    """Format one asyncio task's state and full coroutine await chain.

    Args:
        task: Task whose status and await-chain frames should be summarized.

    Returns:
        Human-readable task header and formatted coroutine stack frames.
    """
    frames = _await_chain_frames(task)
    if frames:
        summaries = [
            traceback.FrameSummary(frame.f_code.co_filename, frame.f_lineno, frame.f_code.co_name)
            for frame in frames
        ]
        stack = "".join(traceback.format_list(summaries)).strip()
    else:
        stack = "<no active stack frames>"
    return f"task={task.get_name()} done={task.done()} cancelling={task.cancelling()}\n{stack}"


def format_lifetime_stage(lifetime: CoordinatorLifetime) -> str:
    """Summarize coordinator lifetime, cleanup task stack, and worker stacks.

    Args:
        lifetime: Coordinator lifetime state to inspect on watchdog expiry.

    Returns:
        Multi-line summary of lifecycle flags, cleanup task diagnostics, and workers.
    """
    cleanup = lifetime.cleanup_task
    cleanup_state = (
        "none" if cleanup is None else f"done={cleanup.done()} cancelling={cleanup.cancelling()}"
    )
    sections = [
        (
            f"lifetime: started={lifetime.started} "
            f"stop_requested={lifetime.stop_requested} "
            f"joining_workers={lifetime.joining_workers} "
            f"finishing={lifetime.finishing} "
            f"cleanup_task={cleanup_state}"
        )
    ]
    if cleanup is not None:
        sections.append(
            "cleanup_task_detail:\n" + _format_task_stack(cast(asyncio.Task[object], cleanup))
        )
    if lifetime.workers:
        worker_blocks = [
            _format_task_stack(cast(asyncio.Task[object], worker)) for worker in lifetime.workers
        ]
        sections.append("workers:\n" + "\n---\n".join(worker_blocks))
    return "\n".join(sections)


def format_pending_task(task: asyncio.Task[object]) -> str:
    """Summarize a still-pending asyncio task, its await chain, and any live lifetime stage.

    Args:
        task: Task that remained pending past the test watchdog bound.

    Returns:
        Human-readable task state, await-chain frames, and optional lifetime stage.
    """
    summary = _format_task_stack(task)
    lifetime_ref = _TASK_LIFETIMES.get(task)
    lifetime = lifetime_ref() if lifetime_ref is not None else None
    if lifetime is None:
        return summary
    return f"{summary}\n{format_lifetime_stage(lifetime)}"
