"""A P&L read must not hold up the server's event loop, and it must come to an end.

The PostgreSQL case runs only when SNAPPER_PG_WITNESS_URL names a scratch database.
"""

import asyncio
import gc
import os
import sys
import threading
import weakref
from collections.abc import Awaitable
from collections.abc import Callable
from concurrent.futures import Future
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from pathlib import Path
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from sqlalchemy import event
from sqlalchemy import text
from starlette.requests import Request
from starlette.types import Message

from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.server import pnl_read_guard
from snapper.server import portfolio_timeline_routes
from snapper.server.app import _close_databases
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency
from snapper.server.pnl_read_guard import guarded_pnl_read

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_WALLET = "00000000-0000-7000-8000-000000000801"
_NO_REPOSITORY = cast(Repository, object())
_LABEL: ContextVar[str] = ContextVar("label", default="unset")
_HELD: ContextVar[object] = ContextVar("held")


class _Client:
    """One client connection that a test can close."""

    def __init__(self) -> None:
        """Open a connection."""
        self._gone = asyncio.Event()
        self._loop = asyncio.get_running_loop()
        self._sent_request = False

    async def receive(self) -> Message:
        """Send the empty body of a GET, then nothing until the client leaves."""
        if not self._sent_request:
            self._sent_request = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await self._gone.wait()
        return {"type": "http.disconnect"}

    def leave(self) -> None:
        """Close the connection, from whatever thread."""
        self._loop.call_soon_threadsafe(self._gone.set)

    @property
    def request(self) -> Request:
        """Return the request as an endpoint sees it."""
        return Request({"type": "http", "method": "GET"}, self.receive)


class _EndlessRead:
    """A read whose database call never answers, and that notes how it ended."""

    def __init__(self, on_start: Callable[[], object] = lambda: None) -> None:
        """Call ``on_start`` as soon as the database call is running."""
        self.on_start = on_start
        self.started = threading.Event()
        self.stopped = threading.Event()

    async def __call__(self, _repo: Repository) -> str:
        """Wait for an answer that never comes."""
        self.started.set()
        self.on_start()
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped.set()
        return "never"


class _Calculation:
    """A read that nothing can interrupt until the test lets it end."""

    def __init__(self, then: Callable[[Repository], Awaitable[str]] | None = None) -> None:
        """Go on with ``then`` after the calculation, or answer."""
        self.then = then or _answer
        self.running = threading.Event()
        self.may_end = threading.Event()
        self.ended = False

    async def __call__(self, repo: Repository) -> str:
        """Occupy the thread, without a single await."""
        self.running.set()
        assert self.may_end.wait(timeout=10)
        self.ended = True
        return await self.then(repo)


class _ConnectedCalculation(_Calculation):
    """A calculation that keeps a database connection open, and that notes who closes it."""

    def __init__(self) -> None:
        """Start without a connection."""
        super().__init__()
        self.closed_by: list[str] = []

    async def __call__(self, repo: Repository) -> str:
        """Query the database, then calculate while the pool holds the connection."""
        assert isinstance(repo, SQLAlchemyRepository)
        event.listen(repo.engine.sync_engine, "close", self._note_the_thread)
        async with repo.session() as session:
            await session.execute(text("SELECT 7"))
        return await super().__call__(repo)

    def _note_the_thread(self, *_connection: object) -> None:
        """Remember the thread that closes a connection."""
        self.closed_by.append(threading.current_thread().name)


async def _abandoned(read: _Calculation, database: str) -> SQLAlchemyRepository:
    """Leave a read calculating whose request the server has cancelled."""
    server = SQLAlchemyRepository(database)
    serving = asyncio.create_task(guarded_pnl_read(_Client().request, server, read))
    assert await asyncio.to_thread(read.running.wait, 10)
    serving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await serving
    return server


async def _answer(_repo: Repository) -> str:
    """Read something that is there at once."""
    return "answer"


async def _the_next_read_runs() -> bool:
    """Tell whether another client gets its answer, once the thread is free."""
    return await guarded_pnl_read(_Client().request, _NO_REPOSITORY, _answer) == "answer"


async def test_a_long_calculation_leaves_the_servers_loop_free() -> None:
    """Another task of the same event loop keeps running during a calculation.

    Given: A calculation that goes on until the server's loop has run another task.
    When: It runs in a guarded read.
    Then: The other task runs, so the calculation ends and its answer arrives.
    """
    calculate = _Calculation()
    asyncio.get_running_loop().call_later(0.01, calculate.may_end.set)

    assert await guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate) == "answer"


async def test_the_servers_loop_interrupts_a_calculation_sooner() -> None:
    """The loop doesn't wait Python's usual five milliseconds after every message.

    Given: Python's usual interval between two threads.
    When: A guarded read calculates.
    Then: The interval is one millisecond, and the usual one again afterwards.
    """
    usual = sys.getswitchinterval()

    async def interval(_repo: Repository) -> float:
        """Return the interval that applies during the calculation."""
        return sys.getswitchinterval()

    during = await guarded_pnl_read(_Client().request, _NO_REPOSITORY, interval)

    assert during == pytest.approx(0.001)
    assert usual > during
    assert sys.getswitchinterval() == usual


async def test_a_read_keeps_the_context_of_its_request() -> None:
    """Timing records and log labels of a request reach its read.

    Given: A request that has set a context variable.
    When: Its guarded read looks at it.
    Then: It sees the value of the request, although it runs on another thread.
    """

    async def label(_repo: Repository) -> str:
        """Return the value that applies in the read."""
        return _LABEL.get()

    token = _LABEL.set("this request")
    try:
        assert await guarded_pnl_read(_Client().request, _NO_REPOSITORY, label) == "this request"
    finally:
        _LABEL.reset(token)


async def test_a_left_client_stops_its_read() -> None:
    """Nobody computes an answer for a client that has closed the connection.

    Given: A read that waits for the database.
    When: The client leaves.
    Then: The database call is cancelled and the next read can start.
    """
    client = _Client()
    read = _EndlessRead(client.leave)

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(client.request, _NO_REPOSITORY, read)

    assert ended.value.status_code == 499
    assert await _the_next_read_runs()
    assert read.stopped.is_set()


async def test_a_client_that_left_before_its_turn_gets_no_answer() -> None:
    """Turn and closed connection may arrive at the same moment.

    Given: A client that has already closed the connection.
    When: Its turn comes at once.
    Then: The read never starts, and the next one can.
    """
    client = _Client()
    client.leave()
    read = _EndlessRead()

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(client.request, _NO_REPOSITORY, read)

    assert ended.value.status_code == 499
    assert await _the_next_read_runs()
    assert not read.started.is_set()


async def test_a_read_that_takes_too_long_is_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A read has a time limit, and the client is told what helps.

    Given: A read that waits for the database without end.
    When: Its time is up.
    Then: It is cancelled, the answer asks for a shorter window, and the next read can start.
    """
    monkeypatch.setattr(pnl_read_guard, "_READ_SECONDS", 0.05)
    read = _EndlessRead()

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(_Client().request, _NO_REPOSITORY, read)

    assert ended.value.status_code == 400
    assert ended.value.detail == (
        "Requested timeline took longer than 0 seconds. "
        "Shorten the window or narrow the wallet scope."
    )
    monkeypatch.undo()
    assert await _the_next_read_runs()
    assert read.stopped.is_set()


async def test_a_client_doesnt_wait_for_a_calculation_to_end(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The answer about the time limit comes in time, and the read goes no further.

    Given: A read that calculates beyond its time and then asks the database for more.
    When: Its time is up.
    Then: The client hears it at once. After the calculation the database call is cancelled,
        and asyncio doesn't log that as an error nobody has looked at.
    """
    monkeypatch.setattr(pnl_read_guard, "_READ_SECONDS", 0.05)
    call = _EndlessRead()
    calculate = _Calculation(then=call)

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate)

    assert ended.value.status_code == 400
    assert not calculate.ended
    monkeypatch.undo()
    calculate.may_end.set()
    assert await _the_next_read_runs()
    assert call.stopped.is_set()
    del ended
    gc.collect()
    assert caplog.messages == []


@pytest.mark.parametrize("cancels", [1, 2])
async def test_the_next_read_waits_for_the_thread_and_not_for_the_request(cancels: int) -> None:
    """However a request ends, two reads never calculate at the same time.

    Given: A read that calculates, so nothing can interrupt it.
    When: The server cancels its request, once or twice, and another client asks.
    Then: The other read starts only after the calculation has ended. Until then the loop
        may still interrupt the calculation after one millisecond.
    """
    usual = sys.getswitchinterval()
    calculate, second = _Calculation(), _EndlessRead()
    serving = asyncio.create_task(guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate))
    assert await asyncio.to_thread(calculate.running.wait, 10)

    for _ in range(cancels):
        serving.cancel()
        await asyncio.sleep(0)
    with pytest.raises(asyncio.CancelledError):
        await serving
    behind = _Client()
    waiting = asyncio.create_task(guarded_pnl_read(behind.request, _NO_REPOSITORY, second))

    assert not await asyncio.to_thread(second.started.wait, 0.1)
    assert sys.getswitchinterval() < usual
    calculate.may_end.set()
    assert await asyncio.to_thread(second.started.wait, 10)
    assert calculate.ended
    behind.leave()
    with pytest.raises(HTTPException):
        await waiting
    assert await _the_next_read_runs()
    assert sys.getswitchinterval() == usual


@pytest.mark.parametrize("ending", ["patience", "client", "server"])
async def test_waiting_for_a_turn_has_an_end(monkeypatch: pytest.MonkeyPatch, ending: str) -> None:
    """A request that gives up in the queue takes nobody else's turn.

    Given: A read that calculates, a second request behind it and a third one behind that.
    When: The second one's patience is over, its client leaves or the server cancels it.
    Then: Its read never starts. The third one still waits for the first and then runs.
    """
    monkeypatch.setattr(pnl_read_guard, "_TURN_SECONDS", 0.05 if ending == "patience" else 10.0)
    calculate, never = _Calculation(), _EndlessRead()
    front = asyncio.create_task(guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate))
    assert await asyncio.to_thread(calculate.running.wait, 10)
    behind = _Client()
    second = asyncio.create_task(guarded_pnl_read(behind.request, _NO_REPOSITORY, never))
    await asyncio.sleep(0)
    monkeypatch.setattr(pnl_read_guard, "_TURN_SECONDS", 10.0)
    third = asyncio.create_task(_the_next_read_runs())
    await asyncio.sleep(0)

    if ending == "client":
        behind.leave()
    if ending == "server":
        second.cancel()
    [outcome] = await asyncio.gather(second, return_exceptions=True)

    expected = {"patience": 503, "client": 499, "server": None}[ending]
    assert getattr(outcome, "status_code", None) == expected
    assert not third.done()
    calculate.may_end.set()
    assert await front == "answer"
    assert await third
    assert not never.started.is_set()


@pytest.mark.parametrize("front_left", [False, True])
async def test_a_request_that_gave_up_leaves_nothing_behind(
    monkeypatch: pytest.MonkeyPatch, front_left: bool
) -> None:
    """The thread never knows a read whose turn hasn't come.

    Given: A read that calculates, whether or not its client has left, and a request behind it.
    When: The patience of the request behind is over.
    Then: Its read and its context variables are gone while the first one still calculates.
    """
    calculate, first = _Calculation(), _Client()
    front = asyncio.create_task(guarded_pnl_read(first.request, _NO_REPOSITORY, calculate))
    assert await asyncio.to_thread(calculate.running.wait, 10)
    if front_left:
        first.leave()
        with pytest.raises(HTTPException):
            await front
    monkeypatch.setattr(pnl_read_guard, "_TURN_SECONDS", 0.05)

    async def give_up() -> tuple[int, weakref.ref[_EndlessRead]]:
        """Ask for a read that a context variable refers to as well."""
        read = _EndlessRead()
        _HELD.set(read)
        status_code = 0
        try:
            await guarded_pnl_read(_Client().request, _NO_REPOSITORY, read)
        except HTTPException as refused:
            status_code = refused.status_code
        return status_code, weakref.ref(read)

    status_code, read = await asyncio.create_task(give_up())

    assert status_code == 503
    async with asyncio.timeout(5):
        while read() is not None:
            await asyncio.sleep(0)
    assert not calculate.ended
    monkeypatch.undo()
    calculate.may_end.set()
    assert await _the_next_read_runs()
    await asyncio.wait({front})


async def test_a_turn_that_comes_too_late_goes_to_the_next_one() -> None:
    """A request may end in the very moment its turn comes.

    Given: A read that calculates, a second request behind it and a third one behind that.
    When: The first read ends, and the server cancels the second request before the loop
        could tell it about its turn.
    Then: Its read never starts, and the third one runs.
    """
    calculate, never = _Calculation(), _EndlessRead()
    front = asyncio.create_task(guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate))
    assert await asyncio.to_thread(calculate.running.wait, 10)
    second = asyncio.create_task(guarded_pnl_read(_Client().request, _NO_REPOSITORY, never))
    third = asyncio.create_task(_the_next_read_runs())
    await asyncio.sleep(0)

    calculate.may_end.set()
    pnl_read_guard._READING_THREAD.submit(lambda: None).result(timeout=10)
    second.cancel()

    with pytest.raises(asyncio.CancelledError):
        await second
    assert await third
    assert await front == "answer"
    assert not never.started.is_set()


async def test_a_read_stopped_before_its_start_never_starts() -> None:
    """The thread looks whether anybody still wants a read before it starts it.

    Given: A thread that is still busy when it gets a read.
    When: The server cancels the request before the thread comes to the read.
    Then: The read never starts, and the thread gets the next one only after it has seen that.
    """
    thread, busy, never = pnl_read_guard._READING_THREAD, threading.Event(), _EndlessRead()
    thread.submit(busy.wait, 10)
    serving = asyncio.create_task(guarded_pnl_read(_Client().request, _NO_REPOSITORY, never))
    async with asyncio.timeout(5):
        while thread._work_queue.qsize() == 0:
            await asyncio.sleep(0)

    serving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await serving
    following = asyncio.create_task(_the_next_read_runs())
    await asyncio.wait({following}, timeout=0.1)

    assert thread._work_queue.qsize() == 1
    busy.set()
    assert await following
    assert not never.started.is_set()


async def test_a_read_stopped_at_the_last_moment_never_starts() -> None:
    """Even a read that the thread has already scheduled can still be called off.

    Given: A read that the thread's loop is about to start.
    When: Its request ends before the loop gets to it.
    Then: The read never starts.
    """
    never = _EndlessRead()
    stop: Future[None] = Future()
    reading = asyncio.create_task(pnl_read_guard._read_until_stopped(_NO_REPOSITORY, never, stop))
    await asyncio.sleep(0)

    stop.cancel()

    with pytest.raises(asyncio.CancelledError):
        await reading
    assert not never.started.is_set()


async def test_a_read_that_cannot_start_gives_its_turn_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One failed start doesn't block the reads that follow.

    Given: A thread that takes no more work.
    When: A guarded read wants to start there.
    Then: The error arrives, and the next read runs as soon as the thread takes work again.
    """
    closed = ThreadPoolExecutor(max_workers=1)
    closed.shutdown()

    with monkeypatch.context() as broken:
        broken.setattr(pnl_read_guard, "_READING_THREAD", closed)
        with pytest.raises(RuntimeError, match="after shutdown"):
            await guarded_pnl_read(_Client().request, _NO_REPOSITORY, _answer)

    assert await _the_next_read_runs()


async def test_an_error_of_the_read_arrives_unchanged() -> None:
    """The guard adds nothing to what went wrong inside.

    Given: A read that fails.
    When: It runs in a guarded read.
    Then: The caller gets the same exception and the next read can start.
    """
    problem = ValueError("no such wallet")

    async def fail(_repo: Repository) -> None:
        """Fail like a real read."""
        raise problem

    with pytest.raises(ValueError, match="no such wallet") as raised:
        await guarded_pnl_read(_Client().request, _NO_REPOSITORY, fail)

    assert raised.value is problem
    assert await _the_next_read_runs()


async def test_a_read_has_its_own_connections(tmp_path: Path) -> None:
    """Connections of the server's loop are never used from the read's loop.

    Given: A repository of the server.
    When: A guarded read queries the database.
    Then: It uses another repository for the same database, closed afterwards.
    """
    server = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'own.db'}")
    used: list[SQLAlchemyRepository] = []

    async def query(repo: Repository) -> int:
        """Ask the database something, on the read's own loop."""
        assert isinstance(repo, SQLAlchemyRepository)
        used.append(repo)
        async with repo.session() as session:
            return int((await session.execute(text("SELECT 7"))).scalar_one())

    assert await guarded_pnl_read(_Client().request, server, query) == 7

    [own] = used
    assert own is not server
    assert own.engine is not server.engine
    assert own.db_url == server.db_url
    assert own.engine.pool.status().startswith("Pool size: 5  Connections in pool: 0")
    await server.engine.dispose()


@pytest.fixture(params=["sqlite", "postgresql"])
def database(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    """Name a database that connections of several event loops can open."""
    if request.param == "sqlite":
        return f"sqlite+aiosqlite:///{tmp_path / 'shutdown.db'}"
    if not _PG_URL:
        pytest.skip("SNAPPER_PG_WITNESS_URL is not set")
    return _PG_URL


async def test_the_shutdown_waits_for_a_read_that_nobody_wants(database: str) -> None:
    """The last read closes its own connections before the server closes the others.

    Given: A read that calculates with an open connection, although its request is cancelled.
    When: The server shuts down.
    Then: It waits for the calculation, and the read's own thread closes the connection.
    """
    read = _ConnectedCalculation()
    await _abandoned(read, database)

    stopping = asyncio.create_task(_close_databases())
    await asyncio.wait({stopping}, timeout=0.1)

    assert not stopping.done()
    assert read.closed_by == []
    read.may_end.set()
    await stopping
    assert read.closed_by == ["pnl-read_0"]


async def test_the_shutdown_goes_on_without_a_read_that_takes_too_long(
    monkeypatch: pytest.MonkeyPatch, database: str
) -> None:
    """Even then nobody else closes the connections of the read.

    Given: A read that calculates with an open connection, although its request is cancelled.
    When: The server shuts down and doesn't want to wait any longer.
    Then: The shutdown ends first. Later the read's own thread closes the connection, and
        the thread is free again.
    """
    monkeypatch.setattr(pnl_read_guard, "_SHUTDOWN_SECONDS", 0.05)
    read = _ConnectedCalculation()
    await _abandoned(read, database)

    await _close_databases()

    assert not read.ended
    assert read.closed_by == []
    read.may_end.set()
    assert await _the_next_read_runs()
    assert read.closed_by == ["pnl-read_0"]


async def test_a_database_in_memory_is_read_where_it_lives() -> None:
    """A database that exists in one connection only is still found.

    Given: A repository whose tables are in memory.
    When: A guarded read queries one of them.
    Then: The rows are there, because the read uses the connection of the server.
    """
    server = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    async with server.engine.begin() as connection:
        await connection.execute(text("CREATE TABLE wallets AS SELECT 7 AS id"))

    async def query(repo: Repository) -> int:
        """Read the table through the repository of the guard."""
        assert isinstance(repo, SQLAlchemyRepository)
        async with repo.session() as session:
            return int((await session.execute(text("SELECT id FROM wallets"))).scalar_one())

    assert await guarded_pnl_read(_Client().request, server, query) == 7
    await server.engine.dispose()


def _endpoint(kind: Literal["series", "timeline"]) -> str:
    """Return the URL of one P&L endpoint for a small window."""
    return (
        f"/api/portfolio/pnl/{kind}?wallet_public_id={_WALLET}"
        "&from=2026-10-01T00:00:00Z&to=2026-10-01T00:05:00Z&as_of=2026-10-01T00:06:00Z"
    )


def _server(
    monkeypatch: pytest.MonkeyPatch,
    kind: Literal["series", "timeline"],
    build: Callable[..., Awaitable[object]],
) -> FastAPI:
    """Create the real application, reading P&L with ``build``."""
    app = create_app()
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = lambda: AuthPrincipal(
        username="tester", role=UserRole.ADMIN, operator_public_ids=[]
    )
    app.dependency_overrides[get_repository_dependency] = lambda: AsyncMock(
        list_active_wallets=AsyncMock(return_value=[{"public_id": _WALLET, "is_paper": False}])
    )
    monkeypatch.setattr(portfolio_timeline_routes, f"build_wallet_pnl_{kind}", build)
    return app


@pytest.mark.parametrize("kind", ["series", "timeline"])
async def test_both_endpoints_leave_the_servers_loop_free(
    monkeypatch: pytest.MonkeyPatch, kind: Literal["series", "timeline"]
) -> None:
    """Order handling keeps running while a chart is being computed.

    Given: An endpoint whose calculation goes on until the server's loop ran another task.
    When: A client asks for it through the whole application.
    Then: The other task runs, and the calculation goes on to its own error.
    """
    heartbeat = threading.Event()

    async def build(*_args: object, **_kwargs: object) -> object:
        """Occupy the thread until the heartbeat, then fail in a known way."""
        assert heartbeat.wait(timeout=10)
        raise portfolio_timeline_routes.PnlTimelineWorkBudgetError("calculated")

    transport = httpx.ASGITransport(app=_server(monkeypatch, kind, build))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        asyncio.get_running_loop().call_later(0.01, heartbeat.set)
        response = await client.get(_endpoint(kind))

    assert (response.status_code, response.json()) == (400, {"detail": "calculated"})


@pytest.mark.parametrize("kind", ["series", "timeline"])
async def test_both_endpoints_stop_when_the_browser_leaves(
    monkeypatch: pytest.MonkeyPatch, kind: Literal["series", "timeline"]
) -> None:
    """A closed connection reaches the read through every middleware.

    Given: An endpoint that waits for the database.
    When: The browser closes the connection.
    Then: The read is cancelled, and the request ends without a server error.
    """
    path, _, query = _endpoint(kind).partition("?")
    read = _EndlessRead()

    async def build(repo: Repository, *_args: object, **_kwargs: object) -> object:
        """Wait for the database."""
        return await read(repo)

    client = _Client()
    read.on_start = client.leave
    sent: list[Message] = []

    async def send(message: Message) -> None:
        """Keep what the server would have written to the closed connection."""
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": query.encode(),
        "root_path": "",
        "headers": [],
        "client": ("127.0.0.1", 50000),
        "server": ("test", 80),
        "state": {},
    }
    await _server(monkeypatch, kind, build)(scope, client.receive, send)

    assert sent[0]["status"] == 499
    assert await _the_next_read_runs()
    assert read.stopped.is_set()


@pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
async def test_postgresql_stops_the_statement_too() -> None:
    """The database server doesn't go on with a query nobody waits for.

    Given: A guarded read that runs a statement of thirty seconds.
    When: The client leaves.
    Then: The request ends at once, and PostgreSQL ends the statement within seconds.
    """
    server = SQLAlchemyRepository(_PG_URL)
    client = _Client()
    running = text(
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE application_name = 'snapper:pnl-read' AND state = 'active'"
    )

    async def sleep(repo: Repository) -> None:
        """Run the long statement on the read's own connection."""
        assert isinstance(repo, SQLAlchemyRepository)
        async with repo.session() as session:
            await session.execute(text("SELECT pg_sleep(30)"))

    async def active() -> int:
        """Count the read's statements that PostgreSQL is running."""
        async with server.session() as session:
            return int((await session.execute(running)).scalar_one())

    serving = asyncio.create_task(guarded_pnl_read(client.request, server, sleep))
    try:
        async with asyncio.timeout(10):
            while await active() == 0:
                await asyncio.sleep(0.02)
        client.leave()
        async with asyncio.timeout(5):
            with pytest.raises(HTTPException) as ended:
                await serving
            while await active():
                await asyncio.sleep(0.02)
        assert ended.value.status_code == 499
        assert await _the_next_read_runs()
    finally:
        await server.engine.dispose()
