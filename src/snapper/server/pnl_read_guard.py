"""Keep one long P&L read away from everything else the server has to do.

The web API shares its event loop with the trading processes. Rebuilding a long P&L
window is seconds of Python, and while that runs on the shared loop nothing else does:
no order, no heartbeat, no candle. The server therefore has one reading thread. Every
guarded read runs there, with its own event loop and its own database connections. While
it calculates, Python lets the shared loop interrupt it sooner than usual.

One thread also means one read at a time. The next read waits in the thread's queue, and
nothing a request does can let it in early: the thread takes it when the read in front has
really ended.

A request doesn't wait forever. It gives up when its turn doesn't come, when its read takes
too long or when its client has left. Its read is then told to stop. A running database call
ends at once, on the database server too. A calculation can't be interrupted, so it ends with
its next database call.
"""

import asyncio
import sys
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from contextlib import contextmanager
from contextvars import copy_context
from typing import Final

from fastapi import HTTPException
from fastapi import Request
from fastapi import status
from sqlalchemy.pool import StaticPool

from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository

_TURN_SECONDS: Final[float] = 30.0
"""Longest wait for the read in front."""

_READ_SECONDS: Final[float] = 60.0
"""Longest time one read may take."""

_INTERRUPT_SECONDS: Final[float] = 0.001
"""How long the calculation may go on when the server's loop wants to run."""

_CLIENT_LEFT_STATUS: Final[int] = 499
"""Status of an answer nobody receives, because the client closed the connection."""

_CONNECTION_NAME: Final[str] = "snapper:pnl-read"
"""Name of the read's own connections in PostgreSQL's ``pg_stat_activity``."""

_READING_THREAD: Final[ThreadPoolExecutor] = ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="pnl-read"
)
"""The one thread of this process that reads P&L, with the queue of the waiting reads."""


async def guarded_pnl_read[R](
    request: Request, repo: Repository, read: Callable[[Repository], Awaitable[R]]
) -> R:
    """Run one P&L read beside the server's event loop, in turn and within its time.

    A database in memory exists only in the one connection of the server's loop, so it is
    read there, without any of this.

    Args:
        request: Request the read answers. Its connection tells whether anybody waits.
        repo: Repository of the request, naming the database to read.
        read: Builds the answer with the repository it is given.

    Returns:
        What ``read`` returned.

    Raises:
        HTTPException: 503 when the read in front didn't end in time, 400 when this one
            took too long, 499 when the client has left.
    """
    if isinstance(repo, SQLAlchemyRepository) and isinstance(repo.engine.pool, StaticPool):
        return await read(repo)
    started: Future[None] = Future()
    stop: Future[None] = Future()
    job = _READING_THREAD.submit(copy_context().run, _run, repo, read, started, stop)
    answer = asyncio.wrap_future(job)
    client = asyncio.create_task(_client_left(request))
    try:
        await _first_of(asyncio.wrap_future(started), client, _TURN_SECONDS)
        if job.cancel():
            raise _refusal(
                client,
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "Another P&L read is still running. Try again in a moment.",
            )
        await _first_of(answer, client, _READ_SECONDS)
        if not answer.done():
            raise _refusal(
                client,
                status.HTTP_400_BAD_REQUEST,
                f"Requested timeline took longer than {_READ_SECONDS:.0f} seconds. "
                "Shorten the window or narrow the wallet scope.",
            )
        return answer.result()
    finally:
        client.cancel()
        answer.cancel()
        job.cancel()
        stop.cancel()


async def _client_left(request: Request) -> None:
    """Return as soon as the client has closed its connection."""
    while (await request.receive())["type"] != "http.disconnect":
        continue


async def _first_of[A, B](
    one: asyncio.Future[A], other: asyncio.Future[B], seconds: float | None = None
) -> None:
    """Wait until one of two things has happened, or for ``seconds``."""
    either: set[asyncio.Future[A] | asyncio.Future[B]] = {one, other}
    await asyncio.wait(either, timeout=seconds, return_when=asyncio.FIRST_COMPLETED)


def _refusal(client: asyncio.Task[None], status_code: int, detail: str) -> HTTPException:
    """Say why a read has no answer, unless the client is the one who gave up."""
    if client.done():
        return HTTPException(_CLIENT_LEFT_STATUS, "The client closed the connection")
    return HTTPException(status_code, detail)


def _run[R](
    repo: Repository,
    read: Callable[[Repository], Awaitable[R]],
    started: Future[None],
    stop: Future[None],
) -> R:
    """Run one read on the reading thread, with an event loop of its own.

    Args:
        repo: Repository of the request.
        read: The read to run.
        started: Told that the read has its turn.
        stop: Cancelled by the request when it no longer wants the answer.

    Returns:
        What ``read`` returned.

    Raises:
        asyncio.CancelledError: When the read was stopped.
    """
    started.set_result(None)
    with _interruptible_calculation():
        return asyncio.run(_read_until_stopped(repo, read, stop))


@contextmanager
def _interruptible_calculation() -> Iterator[None]:
    """Let the server's loop interrupt the calculation after one millisecond.

    Only one thread runs Python at a time, and a thread that wants to run waits five
    milliseconds by default. The loop waits like that after every message it sends. In a
    test with 1,000 messages a second it fell more than half a second behind within a
    read of three seconds. With one millisecond it stayed within 20 milliseconds, and the
    read got as much done.
    """
    usual = sys.getswitchinterval()
    sys.setswitchinterval(_INTERRUPT_SECONDS)
    try:
        yield
    finally:
        sys.setswitchinterval(usual)


async def _read_until_stopped[R](
    repo: Repository, read: Callable[[Repository], Awaitable[R]], stop: Future[None]
) -> R:
    """Read until the answer is there or the request cancels ``stop``."""
    stopped = asyncio.wrap_future(stop)
    async with _own_connections(repo) as own:
        work = asyncio.ensure_future(read(own))
        await _first_of(work, stopped)
        work.cancel()
        await asyncio.wait({work})
        stopped.cancel()
        return work.result()


@asynccontextmanager
async def _own_connections(repo: Repository) -> AsyncIterator[Repository]:
    """Give the read a repository whose connections belong to its own event loop.

    Args:
        repo: Repository of the request, bound to the server's loop.

    Yields:
        A repository for the same database. One without connections is used as it is.
    """
    if not isinstance(repo, SQLAlchemyRepository):
        yield repo
        return
    own = SQLAlchemyRepository(repo.db_url, application_name=_CONNECTION_NAME)
    try:
        yield own
    finally:
        await own.engine.dispose()
