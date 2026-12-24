"""Tests for the read of orders that were not placed at a venue (#950)."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.auth.dependencies import require_authentication
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.json_types import JsonObject
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency

_WALLET = "0194f000-0000-7000-8000-00000000a001"
_OTHER_WALLET = "0194f000-0000-7000-8000-00000000b002"
_PATH = "/api/orders/not-placed"


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create and dispose a private SQLite schema."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'unplaced.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _command(cid: str, status: str, age: timedelta = timedelta(minutes=5)) -> TradeCommand:
    """Build one order command.

    Args:
        cid: Client order ID.
        status: Stored status.
        age: How long ago the order was given.

    Returns:
        The unsaved row.
    """
    created_at = datetime.now(UTC) - age
    public_id = str(uuid7())
    return TradeCommand(
        public_id=public_id,
        command_type="create",
        shard_key="BTC-EUR|kraken|live",
        exchange="kraken",
        instrument="BTC-EUR",
        mode="live",
        strategy_id="manual",
        client_order_id=cid,
        venue_client_id=cid,
        side="sell",
        order_type="limit",
        quantity=0.5,
        price=100.0,
        reduce_only=True,
        post_only=False,
        status=status,
        attempt_count=1,
        last_error=f"why {cid}",
        created_at=created_at,
        terminal_at=created_at + timedelta(seconds=30),
        correlation_id=public_id,
        session_id="s",
        sequence_id=1,
        timestamp=created_at,
        known_to=KNOWN_TO_MAX,
        wallet_public_id=_WALLET,
        origin="live",
    )


def _order(cid: str) -> Order:
    """Build the row that a placed order has in ``orders``."""
    now = datetime.now(UTC) - timedelta(minutes=4)
    return Order(
        public_id=str(uuid7()),
        instrument_public_id=str(uuid7()),
        mode="live",
        client_order_id=cid,
        side="sell",
        order_type="limit",
        size=0.5,
        status="canceled",
        created_at=now,
        session_id="s",
        sequence_id=1,
        timestamp=now,
        known_to=KNOWN_TO_MAX,
        wallet_public_id=_WALLET,
    )


async def _save(repository: SQLAlchemyRepository, *rows: TradeCommand | Order) -> None:
    """Store rows in one transaction."""
    async with repository.session() as session:
        session.add_all(rows)
        await session.commit()


async def _get(
    repository: SQLAlchemyRepository, query: str = "", role: UserRole = UserRole.ADMIN
) -> httpx.Response:
    """Call the endpoint as a user of the given role."""
    app = create_app()
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    app.dependency_overrides[require_authentication] = lambda: AuthPrincipal(
        username="u", role=role, user_public_id=str(uuid7())
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(_PATH + query)


def _ids(response: httpx.Response) -> list[str]:
    """Return the client order IDs of a successful response."""
    assert response.status_code == 200, response.text
    payload: list[JsonObject] = response.json()["payload"]
    assert response.json()["count"] == len(payload)
    return [str(item["client_order_id"]) for item in payload]


async def test_lists_only_orders_without_a_row_newest_first(
    repository: SQLAlchemyRepository,
) -> None:
    """List what ended before a venue took it, with its reason.

    Given: Ended, open, placed, cancelled, replayed and old commands.
    When: The list is read.
    Then: Only the ended live orders without a row in ``orders`` are in it, newest first.
    """
    cancel = _command("cancel", "rejected")
    cancel.command_type = "cancel"
    replay = _command("replay", "rejected")
    replay.origin = "replay"
    await _save(
        repository,
        _command("failed", "failed", timedelta(minutes=30)),
        _command("expired", "expired", timedelta(minutes=20)),
        _command("refused", "rejected", timedelta(minutes=10)),
        _command("open", "dispatched"),
        _command("filled", "filled"),
        _command("placed", "rejected"),
        _order("placed"),
        cancel,
        replay,
        _command("old", "rejected", timedelta(hours=30)),
    )

    response = await _get(repository)

    assert _ids(response) == ["refused", "expired", "failed"]
    first = response.json()["payload"][0]
    assert (first["reason"], first["status"]) == ("why refused", "rejected")
    assert (first["side"], first["quantity"], first["price"]) == ("sell", 0.5, 100.0)
    assert _ids(await _get(repository, "?limit=1")) == ["refused"]
    assert _ids(await _get(repository, "?hours=48"))[-1] == "old"


async def test_restored_order_leaves_the_list(repository: SQLAlchemyRepository) -> None:
    """Read the state of the moment.

    Given: A rejected order that the reconciliation finds at the venue later.
    When: The list is read before and after a newer version of its command is accepted.
    Then: It is only in the first answer.
    """
    await _save(repository, _command("late", "rejected"))
    assert _ids(await _get(repository)) == ["late"]
    now = datetime.now(UTC)
    accepted = _command("late", "accepted")
    async with repository.session() as session:
        accepted.public_id = await session.scalar(select(TradeCommand.public_id)) or ""
        await session.execute(update(TradeCommand).values(known_to=now))
        accepted.timestamp = now
        session.add(accepted)
        await session.commit()
    assert _ids(await _get(repository)) == []


async def test_reads_only_wallets_the_caller_may_read(repository: SQLAlchemyRepository) -> None:
    """Cover the same wallets as the order list.

    Given: A refused order in one wallet.
    When: A user without any wallet reads the list, and an admin another wallet's.
    Then: Neither sees it, and the admin sees it for its own wallet.
    """
    await _save(repository, _command("refused", "rejected"))
    assert _ids(await _get(repository, role=UserRole.VIEWER)) == []
    assert _ids(await _get(repository, f"?wallet_public_id={_OTHER_WALLET}")) == []
    assert _ids(await _get(repository, f"?wallet_public_id={_WALLET}")) == ["refused"]


async def test_needs_the_permission_to_read_orders(repository: SQLAlchemyRepository) -> None:
    """Refuse a caller without ``READ_ORDERS``.

    Given: A principal whose permissions don't include reading orders.
    When: The list is read.
    Then: The answer is 403.
    """
    app = create_app()
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    app.dependency_overrides[require_authentication] = lambda: AuthPrincipal(
        username="u",
        role=UserRole.VIEWER,
        user_public_id=str(uuid7()),
        permissions=[Permission.READ_SYSTEM_STATUS],
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get(_PATH)).status_code == 403
