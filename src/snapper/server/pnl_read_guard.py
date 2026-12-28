"""Keep one long P&L read away from everything else the server has to do.

The web API shares its event loop with the trading processes. Rebuilding a long P&L
window is seconds of Python, and while that runs on the shared loop nothing else does:
no order, no heartbeat, no candle. The server therefore has one reading thread. Every
guarded read runs there, with its own event loop and its own database connections. While
it calculates, Python lets the shared loop interrupt it sooner than usual.

One thread also means one read at a time. The requests stand in line for it, and only the
first one hands its read to the thread. It stays first until that read has really ended, so
nothing that happens to a request can let the next one in early.

A request doesn't wait forever. It gives up when its turn doesn't come, when its read takes
too long or when its client has left. While it stands in line, it simply leaves, and nothing
of it stays behind. Later its read is told to stop. A running database call ends at once, on
the database server too. A calculation can't be interrupted, so it ends with its next
database call.

A read closes its own connections, because only the event loop that opened them can. When the
server shuts down, it waits for that before it closes the others.
"""

import asyncio
import sys
import threading
from collections import deque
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
from loguru import logger
from sqlalchemy.pool import StaticPool

from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository

_TURN_SECONDS: Final[float] = 30.0
"""Longest wait for the read in front."""

_READ_SECONDS: Final[float] = 60.0
"""Longest time one read may take."""

_SHUTDOWN_SECONDS: Final[float] = 10.0
"""Longest wait of the server's shutdown for a read that still calculates."""

_INTERRUPT_SECONDS: Final[float] = 0.001
"""How long the calculation may go on when the server's loop wants to run."""

_CLIENT_LEFT_STATUS: Final[int] = 499
"""Status of an answer nobody receives, because the client closed the connection."""

_CONNECTION_NAME: Final[str] = "snapper:pnl-read"
"""Name of the read's own connections in PostgreSQL's ``pg_stat_activity``."""

_READING_THREAD: Final[ThreadPoolExecutor] = ThreadPoolExecutor(
    max_workers=1, thread_name_prefix="pnl-read"
)
"""The one thread of this process that reads P&L. It only knows the read of the first in line."""


class _Line:
    """The requests that want the reading thread, in the order they came.

    The first one has the turn and keeps it until its ticket leaves the line. A request that
    gives up takes its ticket out itself, on the server's loop. The ticket of a read that has
    started leaves when that read has ended, on the reading thread.
    """

    def __init__(self) -> None:
        """Start with nobody in line."""
        self._lock = threading.Lock()
        self._tickets: deque[Future[None]] = deque()

    def join(self) -> Future[None]:
        """Stand at the end of the line.

        Returns:
            A ticket, done as soon as it is the first one.
        """
        ticket: Future[None] = Future()
        with self._lock:
            self._tickets.append(ticket)
            self._call_the_first()
        return ticket

    def leave(self, ticket: Future[None]) -> None:
        """Take a ticket out, wherever it stands, and call whoever is first then."""
        with self._lock:
            self._tickets.remove(ticket)
            self._call_the_first()

    def _call_the_first(self) -> None:
        """Tell the first one that it has the turn, unless it knows."""
        if self._tickets and not self._tickets[0].done():
            self._tickets[0].set_result(None)


_LINE: Final[_Line] = _Line()
"""The line in front of the reading thread."""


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
    context = copy_context()
    stop: Future[None] = Future()
    client = asyncio.create_task(_client_left(request))
    try:
        job = await _start_in_turn(lambda: context.run(_run, repo, read, stop), client)
        return await _answer_in_time(job, client)
    finally:
        client.cancel()
        stop.cancel()


async def finish_pnl_reads() -> None:
    """Wait at shutdown until the last read has ended and closed its connections.

    Its request is gone by then and has told it to stop, but it may still calculate. The
    server stands in line behind it like another request. If the calculation takes too long,
    the shutdown goes on without it. The process still ends after the reading thread.
    """
    ticket = _LINE.join()
    turn = asyncio.wrap_future(ticket)
    try:
        await asyncio.wait({turn}, timeout=_SHUTDOWN_SECONDS)
        if not ticket.done():
            logger.warning("A P&L read still calculates, so the shutdown goes on without it")
    finally:
        turn.cancel()
        _LINE.leave(ticket)


async def _start_in_turn[R](run: Callable[[], R], client: asyncio.Task[None]) -> Future[R]:
    """Stand in line and give the read to the thread when the turn has come.

    Until then only this request knows the read. From then on the ticket belongs to the read
    and leaves the line when it has ended, whatever happens to the request.

    Args:
        run: The read, as the thread runs it.
        client: Done when the client has left.

    Returns:
        The running read.

    Raises:
        HTTPException: 503 when the read in front didn't end in time, 499 when the client
            has left.
    """
    ticket = _LINE.join()
    turn = asyncio.wrap_future(ticket)
    try:
        await _first_of(turn, client, _TURN_SECONDS)
        if client.done() or not ticket.done():
            raise _refusal(
                client,
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "Another P&L read is still running. Try again in a moment.",
            )
        job = _READING_THREAD.submit(run)
    except BaseException:
        turn.cancel()
        _LINE.leave(ticket)
        raise
    job.add_done_callback(lambda _: _LINE.leave(ticket))
    return job


async def _answer_in_time[R](job: Future[R], client: asyncio.Task[None]) -> R:
    """Wait for the answer of a running read, but only for so long.

    Nothing cancels the read here. It stays the thread's own until the thread has seen that
    nobody wants it, so the next read isn't handed over before that.

    Args:
        job: The running read.
        client: Done when the client has left.

    Returns:
        The answer.

    Raises:
        HTTPException: 400 when the read took too long, 499 when the client has left.
    """
    answer = asyncio.wrap_future(job)
    answer.add_done_callback(_nobody_asks)
    await _first_of(answer, client, _READ_SECONDS)
    if not answer.done():
        raise _refusal(
            client,
            status.HTTP_400_BAD_REQUEST,
            f"Requested timeline took longer than {_READ_SECONDS:.0f} seconds. "
            "Shorten the window or narrow the wallet scope.",
        )
    return answer.result()


def _nobody_asks[R](answer: asyncio.Future[R]) -> None:
    """Take note of an error, so that asyncio doesn't report one that came after the request."""
    answer.exception()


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


def _run[R](repo: Repository, read: Callable[[Repository], Awaitable[R]], stop: Future[None]) -> R:
    """Run one read on the reading thread, with an event loop of its own.

    Args:
        repo: Repository of the request.
        read: The read to run.
        stop: Cancelled by the request when it no longer wants the answer.

    Returns:
        What ``read`` returned.

    Raises:
        asyncio.CancelledError: When the read was stopped.
    """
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
        work = asyncio.ensure_future(_read_if_wanted(own, read, stop))
        await _first_of(work, stopped)
        work.cancel()
        await asyncio.wait({work})
        stopped.cancel()
        return work.result()


async def _read_if_wanted[R](
    own: Repository, read: Callable[[Repository], Awaitable[R]], stop: Future[None]
) -> R:
    """Start the read, unless the request has cancelled ``stop`` by now."""
    if stop.cancelled():
        raise asyncio.CancelledError
    return await read(own)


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
    own = SQLAlchemyRepository(repo.db_url, application_name=_CONNECTION_NAME, caller_disposes=True)
    try:
        yield own
    finally:
        await own.engine.dispose()
