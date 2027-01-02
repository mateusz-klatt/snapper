"""Tests for the REST read of the futures keeper rounds (#1420)."""

from collections.abc import AsyncIterator
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from pathlib import Path
from uuid import uuid7

import httpx
import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.auth.dependencies import require_authentication
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.json_types import JsonObject
from snapper.data.futures_keeper_funding_store import store_round_funding
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.server import futures_keeper_round_routes
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency
from tests.helpers.keeper_rounds import KEEPER_START
from tests.helpers.keeper_rounds import KEEPER_WALLET
from tests.helpers.keeper_rounds import OTHER_KEEPER_WALLET
from tests.helpers.keeper_rounds import closed_strategy_round
from tests.helpers.keeper_rounds import keeper_funding
from tests.helpers.keeper_rounds import keeper_order
from tests.helpers.keeper_rounds import open_operator_round
from tests.helpers.keeper_rounds import refused_round

_PATH = "/api/orders/futures-keeper-rounds"
_FIXED_NOW = KEEPER_START + timedelta(hours=1)


class _FixedDateTime(datetime):
    """Return a fixed instant for ``now()`` so fixture trading days never age out."""

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> datetime:
        """Return the fixed clock in the requested timezone."""
        return _FIXED_NOW if tz is None else _FIXED_NOW.astimezone(tz)


@pytest.fixture(autouse=True)
def _fix_route_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the route clock next to the synthetic keeper records."""
    monkeypatch.setattr(futures_keeper_round_routes, "datetime", _FixedDateTime)


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create and dispose a private SQLite schema."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'keeper_rounds.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _principal(
    role: UserRole = UserRole.ADMIN, permissions: list[str] | None = None
) -> AuthPrincipal:
    """Build a principal without operator memberships."""
    return AuthPrincipal(
        username="u", role=role, user_public_id=str(uuid7()), permissions=permissions
    )


async def _get(
    repository: SQLAlchemyRepository, query: str = "", principal: AuthPrincipal | None = None
) -> httpx.Response:
    """Call the endpoint as the given principal, an admin by default."""
    app = create_app()
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    app.dependency_overrides[require_authentication] = lambda: principal or _principal()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(_PATH + query)


def _rows(response: httpx.Response) -> list[JsonObject]:
    """Return the rounds of a successful response."""
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["type"] == "futures_keeper_round_list"
    assert body["count"] == len(body["payload"])
    return list(body["payload"])


async def _journal(repository: SQLAlchemyRepository, *records: KeeperRecord) -> None:
    """Store keeper records the way the loop does."""
    assert await store_records(repository, records) == len(records)


async def _counts(repository: SQLAlchemyRepository) -> tuple[int, int]:
    """Count the keeper records and the trade commands."""
    async with repository.session() as session:
        records = await session.scalar(select(func.count()).select_from(FuturesKeeperRecord))
        commands = await session.scalar(select(func.count()).select_from(TradeCommand))
    return int(records or 0), int(commands or 0)


async def test_empty_journal_answers_an_empty_list(repository: SQLAlchemyRepository) -> None:
    """No round is no error.

    Given: An empty keeper journal.
    When: The rounds are read.
    Then: The list is empty.
    """
    assert _rows(await _get(repository)) == []


async def test_lists_rounds_read_only_and_writes_nothing(repository: SQLAlchemyRepository) -> None:
    """Show the rounds, marked as read-only rounds of the futures loop, without writing.

    Given: A finished strategy round, an open test by hand and a refused round.
    When: The rounds are read.
    Then: They come newest first, each marked as not cancelable, and neither the journal nor
        the trade commands change.
    """
    await _journal(repository, *closed_strategy_round(), *open_operator_round(), *refused_round())
    assert await store_round_funding(repository, keeper_funding(keeper_order(0)), None)
    before = await _counts(repository)

    rows = _rows(await _get(repository))

    assert await _counts(repository) == before
    assert before[1] == 0
    assert [(row["initiator"], row["outcome"]) for row in rows] == [
        ("operator", "in_progress"),
        ("strategy", "closed"),
        ("strategy", "not_opened"),
    ]
    assert {(row["source"], row["cancelable"], row["exchange"]) for row in rows} == {
        ("futures_keeper", False, "kraken_futures")
    }
    closed = rows[1]
    assert (closed["entry_price"], closed["exit_price"], closed["fee_usd"]) == (
        "94000",
        "94100",
        "0.0283",
    )
    assert (closed["result_usd"], closed["fee_source"]) == ("0.0017", "recorded")
    assert closed["trading_day"] == "2026-12-31"
    assert (rows[0]["result_usd"], rows[0]["exit_price"]) == (None, None)
    funding = ("funding_usd", "funding_status", "result_with_funding_usd")
    assert [tuple(row[name] for name in funding) for row in rows] == [
        (None, "unknown", None),
        ("-0.0004", "complete", "0.0013"),
        (None, "none", None),
    ]


async def test_filters_by_mode_days_and_limit(repository: SQLAlchemyRepository) -> None:
    """The optional filters narrow the list.

    Given: A live round today, a rehearsal today and a live round of the day before.
    When: The rounds are read by mode, by a short window and with a limit.
    Then: Each answer has only the matching rounds.
    """
    await _journal(
        repository, *closed_strategy_round(), *open_operator_round("dry_run"), *refused_round()
    )

    assert [row["mode"] for row in _rows(await _get(repository, "?mode=dry_run"))] == ["dry_run"]
    assert len(_rows(await _get(repository, "?mode=live"))) == 2
    assert len(_rows(await _get(repository, "?limit=1"))) == 1
    assert len(_rows(await _get(repository, "?days=366"))) == 3
    assert (await _get(repository, "?limit=0")).status_code == 422
    assert (await _get(repository, "?mode=paper")).status_code == 422


async def test_reads_only_wallets_the_caller_may_read(repository: SQLAlchemyRepository) -> None:
    """Cover exactly the wallets of ``GET /api/orders``.

    Given: Rounds in two wallets.
    When: A user without any wallet reads them, and an admin one wallet or the other.
    Then: The user sees nothing, the admin only the asked wallet, and a user who asks for a
        wallet out of scope gets 403, like ``GET /api/orders``.
    """
    other = KeeperScope(OTHER_KEEPER_WALLET, "live", "BTC-USD-PERP")
    await _journal(repository, *closed_strategy_round(), *closed_strategy_round(other))

    assert _rows(await _get(repository, principal=_principal(UserRole.VIEWER))) == []
    mine = _rows(await _get(repository, f"?wallet_public_id={KEEPER_WALLET}"))
    assert [row["wallet_public_id"] for row in mine] == [KEEPER_WALLET]
    assert len(_rows(await _get(repository))) == 2
    assert _rows(await _get(repository, "?wallet_public_id=not-a-uuid")) == []
    viewer = await _get(
        repository, f"?wallet_public_id={KEEPER_WALLET}", _principal(UserRole.VIEWER)
    )
    assert viewer.status_code == 403
    orders = await _get_orders(repository, f"?wallet_public_id={KEEPER_WALLET}", UserRole.VIEWER)
    assert orders.status_code == viewer.status_code


async def _get_orders(
    repository: SQLAlchemyRepository, query: str, role: UserRole
) -> httpx.Response:
    """Call ``GET /api/orders`` as a principal of the given role."""
    app = create_app()
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    app.dependency_overrides[require_authentication] = lambda: _principal(role)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get("/api/orders" + query)


async def test_needs_the_permission_to_read_orders(repository: SQLAlchemyRepository) -> None:
    """Refuse a caller without ``READ_ORDERS``, like ``GET /api/orders``.

    Given: A principal whose permissions don't include reading orders.
    When: The rounds are read.
    Then: The answer is 403.
    """
    principal = _principal(UserRole.VIEWER, [Permission.READ_MARKET_DATA.value])

    assert (await _get(repository, principal=principal)).status_code == 403


def test_openapi_describes_a_read_only_list() -> None:
    """The route is a GET with a strict, typed response.

    Given: The application.
    When: Its OpenAPI document is built.
    Then: The route has only GET, and each round is marked as a non-cancelable loop round.
    """
    document = create_app().openapi()

    operations = document["paths"][_PATH]
    assert set(operations) == {"get"}
    schema = operations["get"]["responses"]["200"]["content"]["application/json"]["schema"]
    assert schema["$ref"].endswith("/FuturesKeeperRoundListResponse")
    item = document["components"]["schemas"]["FuturesKeeperRound"]
    assert item["additionalProperties"] is False
    assert item["properties"]["cancelable"]["const"] is False
    assert item["properties"]["source"]["const"] == "futures_keeper"
    assert set(item["properties"]["initiator"]["enum"]) == {"strategy", "operator"}
    assert {"result_usd", "fee_usd", "entry_price", "exit_price", "updated_at"} <= set(
        item["properties"]
    )
    assert {"funding_usd", "funding_status", "result_with_funding_usd"} <= set(item["required"])
    assert set(item["properties"]["funding_status"]["enum"]) == {
        "complete",
        "partial",
        "unassigned",
        "unknown",
        "none",
    }
