"""A P&L read must not hold up the server's event loop, and it must come to an end.

The PostgreSQL case runs only when SNAPPER_PG_WITNESS_URL names a scratch database.
"""

import asyncio
import os
import sys
import threading
from collections.abc import Awaitable
from collections.abc import Callable
from pathlib import Path
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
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
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency
from snapper.server.pnl_read_guard import guarded_pnl_read

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_WALLET = "00000000-0000-7000-8000-000000000801"
_NO_REPOSITORY = cast(Repository, object())


class _Client:
    """One client connection that a test can close, and the server it talks to."""

    def __init__(self, app: FastAPI | None = None) -> None:
        """Open a connection to ``app``, or to a server of its own."""
        self.app = app or FastAPI()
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

    def leave_and_block(self) -> None:
        """Close the connection and block the calling thread until the server has noticed."""

        async def notice() -> None:
            """Give the server's loop a few turns to pass the news on."""
            self._gone.set()
            for _ in range(20):
                await asyncio.sleep(0)

        asyncio.run_coroutine_threadsafe(notice(), self._loop).result(timeout=10)

    @property
    def request(self) -> Request:
        """Return the request as an endpoint sees it."""
        return Request({"type": "http", "method": "GET", "app": self.app}, self.receive)

    @property
    def slot_is_free(self) -> bool:
        """Tell whether another read could start on this server."""
        return not cast(asyncio.Lock, self.app.state.pnl_read_slot).locked()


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


async def _answer(_repo: Repository) -> str:
    """Read something that is there at once."""
    return "answer"


async def test_a_long_calculation_leaves_the_servers_loop_free() -> None:
    """Another task of the same event loop keeps running during a calculation.

    Given: A calculation that goes on until the server's loop has run another task.
    When: It runs in a guarded read.
    Then: The other task runs, so the calculation ends and its answer arrives.
    """
    heartbeat = threading.Event()

    async def calculate(_repo: Repository) -> bool:
        """Occupy this thread, without a single await, until the heartbeat."""
        return heartbeat.wait(timeout=10)

    asyncio.get_running_loop().call_later(0.01, heartbeat.set)

    assert await guarded_pnl_read(_Client().request, _NO_REPOSITORY, calculate) is True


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
    assert read.stopped.is_set()
    assert client.slot_is_free


async def test_a_read_that_takes_too_long_is_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A read has a time limit, and the client is told what helps.

    Given: A read that waits for the database without end.
    When: Its time is up.
    Then: It is cancelled, the answer asks for a shorter window, and the next read can start.
    """
    monkeypatch.setattr(pnl_read_guard, "_READ_SECONDS", 0.05)
    client = _Client()
    read = _EndlessRead()

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(client.request, _NO_REPOSITORY, read)

    assert ended.value.status_code == 400
    assert ended.value.detail == (
        "Requested timeline took longer than 0 seconds. "
        "Shorten the window or narrow the wallet scope."
    )
    assert read.stopped.is_set()
    assert client.slot_is_free


async def test_a_calculation_ends_with_its_next_database_call() -> None:
    """A stopped read can't go on to the database.

    Given: A read that is calculating while its client leaves.
    When: The calculation is over and the read asks the database for more.
    Then: That call is cancelled.
    """
    client = _Client()
    call = _EndlessRead()

    async def calculate(repo: Repository) -> str:
        """Calculate until the server has seen the client leave, then read on."""
        client.leave_and_block()
        return await call(repo)

    with pytest.raises(HTTPException) as ended:
        await guarded_pnl_read(client.request, _NO_REPOSITORY, calculate)

    assert ended.value.status_code == 499
    assert call.stopped.is_set()


@pytest.mark.parametrize("answers", [False, True])
async def test_a_stopped_read_may_end_in_its_own_way(answers: bool) -> None:
    """What a read does after the stop is no error of the server.

    Given: A read whose client leaves while it is calculating.
    When: It still finishes its answer, or stumbles over the stopped database call.
    Then: The answer is served. The error isn't, because a client would only try again.
    """
    client = _Client()

    async def calculate(_repo: Repository) -> str:
        """Calculate past the stop, then end without waiting for anything."""
        client.leave_and_block()
        if not answers:
            raise SQLAlchemyError("connection is closed")
        return "answer"

    serving = guarded_pnl_read(client.request, _NO_REPOSITORY, calculate)
    if answers:
        assert await serving == "answer"
        return
    with pytest.raises(HTTPException) as ended:
        await serving
    assert ended.value.status_code == 499


async def test_reads_take_turns() -> None:
    """Two clients never compute at the same time.

    Given: Two clients of one server, the first with a read that is still running.
    When: The second one asks too.
    Then: Its read starts only after the first has ended, and both get their answer.
    """
    app = FastAPI()
    order: list[str] = []
    second_waits = threading.Event()

    async def first(_repo: Repository) -> str:
        """Go on until the second client has had time to push in."""
        order.append("first starts")
        assert await asyncio.to_thread(second_waits.wait, 10)
        order.append("first ends")
        return "first"

    async def second(_repo: Repository) -> str:
        """Note when this read got its turn."""
        order.append("second starts")
        return "second"

    asyncio.get_running_loop().call_later(0.1, second_waits.set)
    answers = await asyncio.gather(
        guarded_pnl_read(_Client(app).request, _NO_REPOSITORY, first),
        guarded_pnl_read(_Client(app).request, _NO_REPOSITORY, second),
    )

    assert answers == ["first", "second"]
    assert order == ["first starts", "first ends", "second starts"]


@pytest.mark.parametrize(("leaves", "status_code"), [(False, 503), (True, 499)])
async def test_waiting_for_a_turn_has_an_end(
    monkeypatch: pytest.MonkeyPatch, leaves: bool, status_code: int
) -> None:
    """A client that gets no turn in time is told so and takes nothing with it.

    Given: A read that doesn't end, and a second client behind it.
    When: The second client's patience or the server's is over.
    Then: Its read never starts. After the first read, a third one runs as usual.
    """
    monkeypatch.setattr(pnl_read_guard, "_TURN_SECONDS", 0.05 if not leaves else 10.0)
    app = FastAPI()
    front, behind = _Client(app), _Client(app)
    endless, never = _EndlessRead(), _EndlessRead()
    running = asyncio.create_task(guarded_pnl_read(front.request, _NO_REPOSITORY, endless))
    assert await asyncio.to_thread(endless.started.wait, 10)
    if leaves:
        behind.leave()

    with pytest.raises(HTTPException) as refused:
        await guarded_pnl_read(behind.request, _NO_REPOSITORY, never)

    assert refused.value.status_code == status_code
    assert not never.started.is_set()
    front.leave()
    with pytest.raises(HTTPException):
        await running
    assert await guarded_pnl_read(_Client(app).request, _NO_REPOSITORY, _answer) == "answer"


async def test_a_stopping_server_takes_its_read_along() -> None:
    """A shutdown doesn't leave a read behind.

    Given: A read that waits for the database.
    When: The server cancels the request.
    Then: The database call is cancelled before the request ends.
    """
    client = _Client()
    read = _EndlessRead()
    serving = asyncio.create_task(guarded_pnl_read(client.request, _NO_REPOSITORY, read))
    assert await asyncio.to_thread(read.started.wait, 10)

    serving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await serving

    assert read.stopped.is_set()
    assert client.slot_is_free


async def test_an_error_of_the_read_arrives_unchanged() -> None:
    """The guard adds nothing to what went wrong inside.

    Given: A read that fails.
    When: It runs in a guarded read.
    Then: The caller gets the same exception and the next read can start.
    """
    client = _Client()
    problem = ValueError("no such wallet")

    async def fail(_repo: Repository) -> None:
        """Fail like a real read."""
        raise problem

    with pytest.raises(ValueError, match="no such wallet") as raised:
        await guarded_pnl_read(client.request, _NO_REPOSITORY, fail)

    assert raised.value is problem
    assert client.slot_is_free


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

    client = _Client(_server(monkeypatch, kind, build))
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
    await client.app(scope, client.receive, send)

    assert read.stopped.is_set()
    assert sent[0]["status"] == 499


@pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
async def test_postgresql_stops_the_statement_too() -> None:
    """The database server doesn't go on with a query nobody waits for.

    Given: A guarded read that runs a statement of thirty seconds.
    When: The client leaves.
    Then: PostgreSQL has ended the statement when the request ends.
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
        assert ended.value.status_code == 499
        assert await active() == 0
    finally:
        await server.engine.dispose()
