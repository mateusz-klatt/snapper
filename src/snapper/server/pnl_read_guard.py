"""Keep one long P&L read away from everything else the server has to do.

The web API shares its event loop with the trading processes. Rebuilding a long P&L
window is seconds of Python, and while that runs on the shared loop nothing else does:
no order, no heartbeat, no candle. A guarded read therefore runs on a thread of its own,
with its own event loop and its own database connections. While it does, Python lets the
shared loop interrupt the calculation sooner than usual.

It also comes to an end. One read runs at a time, and the next one waits only so long for
its turn. A read is stopped when it takes too long or when its client has left.
"""

import asyncio
import sys
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from contextlib import contextmanager
from typing import Final

from fastapi import HTTPException
from fastapi import Request
from fastapi import status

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


async def guarded_pnl_read[R](
    request: Request, repo: Repository, read: Callable[[Repository], Awaitable[R]]
) -> R:
    """Run one P&L read beside the server's event loop, in turn and within its time.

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
    slot = _reading_slot(request)
    client = asyncio.create_task(_client_left(request))
    turn = asyncio.create_task(slot.acquire())
    try:
        await asyncio.wait(
            {turn, client}, timeout=_TURN_SECONDS, return_when=asyncio.FIRST_COMPLETED
        )
        if not turn.done():
            raise _refusal(
                client,
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "Another P&L read is still running. Try again in a moment.",
            )
        return await _supervised(repo, read, client)
    finally:
        client.cancel()
        if not turn.cancel():
            slot.release()


def _reading_slot(request: Request) -> asyncio.Lock:
    """Return the application's one reading slot, made by its first P&L read."""
    state = request.app.state
    slot: asyncio.Lock | None = getattr(state, "pnl_read_slot", None)
    if slot is None:
        slot = asyncio.Lock()
        state.pnl_read_slot = slot
    return slot


async def _client_left(request: Request) -> None:
    """Return as soon as the client has closed its connection."""
    while (await request.receive())["type"] != "http.disconnect":
        continue


def _refusal(client: asyncio.Task[None], status_code: int, detail: str) -> HTTPException:
    """Say why a read has no answer, unless the client is the one who gave up."""
    if client.done():
        return HTTPException(_CLIENT_LEFT_STATUS, "The client closed the connection")
    return HTTPException(status_code, detail)


async def _supervised[R](
    repo: Repository,
    read: Callable[[Repository], Awaitable[R]],
    client: asyncio.Task[None],
) -> R:
    """Run a read on its own thread and stay until that thread has really ended.

    Returning earlier would free the slot while the old read still computes, so
    impatient clients could pile up reads. A read that was stopped may still finish its
    answer, which is then served. Whatever error it ends with instead comes from the
    stop, so the client hears about the stop and not about a broken server.

    Args:
        repo: Repository of the request.
        read: The read to run.
        client: Ends when the client has left.

    Returns:
        What ``read`` returned.

    Raises:
        HTTPException: 400 when the read took too long, 499 when the client has left.
    """
    stop: Future[None] = Future()
    with _interruptible_calculation():
        worker = asyncio.create_task(asyncio.to_thread(_run, repo, read, stop))
        try:
            await asyncio.wait(
                {worker, client}, timeout=_READ_SECONDS, return_when=asyncio.FIRST_COMPLETED
            )
            stopped = not worker.done()
        finally:
            stop.cancel()
            await asyncio.wait({worker})
    if stopped and (worker.cancelled() or worker.exception() is not None):
        raise _refusal(
            client,
            status.HTTP_400_BAD_REQUEST,
            f"Requested timeline took longer than {_READ_SECONDS:.0f} seconds. "
            "Shorten the window or narrow the wallet scope.",
        )
    return worker.result()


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


def _run[R](repo: Repository, read: Callable[[Repository], Awaitable[R]], stop: Future[None]) -> R:
    """Run one read on this thread, with an event loop of its own."""
    return asyncio.run(_read_until_stopped(repo, read, stop))


async def _read_until_stopped[R](
    repo: Repository, read: Callable[[Repository], Awaitable[R]], stop: Future[None]
) -> R:
    """Read until the answer is there or the server cancels ``stop``.

    A running database call ends at once, on the database server too. A calculation
    can't be interrupted, so it ends with its next database call.

    Args:
        repo: Repository of the request.
        read: The read to run.
        stop: Cancelled by the server when the answer is no longer wanted.

    Returns:
        What ``read`` returned.

    Raises:
        asyncio.CancelledError: When the read was stopped.
    """
    stopped = asyncio.wrap_future(stop)
    async with _own_connections(repo) as own:
        work = asyncio.ensure_future(read(own))
        either: set[asyncio.Future[R] | asyncio.Future[None]] = {work, stopped}
        await asyncio.wait(either, return_when=asyncio.FIRST_COMPLETED)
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
