"""Exercise full-fill alert attribution against the SQLite command journal."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from uuid import uuid7

import pytest

from snapper.application.notify.rules.order_fill_full import OrderFillFullRule
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.schemas.data import ExecutionData

_NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
_USER = "01975a8b-3c7d-7000-8000-abcdef123451"
_OPERATOR = "01975a8b-3c7d-7000-8000-abcdef123452"
_WALLET = "01975a8b-3c7d-7000-8000-abcdef123453"
_OTHER_WALLET = "01975a8b-3c7d-7000-8000-abcdef123454"
_TOPIC = "orders.events.kraken.BTC-EUR.executed"


@pytest.fixture
async def alert_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Use a fresh command journal for each collision scenario."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path}/alerts.db")
    try:
        await repo.create_all()
        yield repo
    finally:
        await repo.engine.dispose()


def _fill(wallet: str, venue_id: str) -> ExecutionData:
    """Build an authored one-unit fill with a reusable client order ID."""
    return ExecutionData(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=_NOW,
        client_order_id="shared-client-id",
        exchange_order_id=venue_id,
        exchange="kraken",
        instrument="BTC-EUR",
        side="buy",
        size=1.0,
        price=100.0,
        last_size=1.0,
        last_price=100.0,
        fee=0.1,
        fee_asset="EUR",
        status="filled",
        executed_at=_NOW,
        user_public_id=_USER,
        operator_public_id=_OPERATOR,
        wallet_public_id=wallet,
    )


async def _insert(repo: SQLAlchemyRepository, fill: ExecutionData, mode: str) -> str:
    """Persist the request independently of any mutable order or execution rows."""
    command = TradeCommandInsertRow(
        command_type="create",
        shard_key=f"kraken.BTC-EUR.{mode}",
        exchange=fill.exchange,
        instrument=fill.instrument,
        mode=mode,
        strategy_id="manual",
        client_order_id=fill.client_order_id,
        venue_client_id=fill.client_order_id,
        exchange_order_id=fill.exchange_order_id,
        side=fill.side,
        order_type="market",
        quantity=1.0,
        status="accepted",
        created_at=_NOW,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=_NOW,
        wallet_public_id=fill.wallet_public_id,
        operator_public_id=fill.operator_public_id,
        user_public_id=fill.user_public_id,
    )
    _, command_id = await repo.insert_trade_command(command)
    return command_id


async def _alerts(repo: SQLAlchemyRepository, fill: ExecutionData) -> list[AlertEventInsertRow]:
    """Send the actual serialized execution through the rule."""
    return await OrderFillFullRule().evaluate(_TOPIC, fill.publish_to(_TOPIC), repo, _NOW)


@pytest.mark.parametrize("same_wallet", [False, True], ids=["wallet", "venue-order"])
async def test_fill_alert_resolves_each_reused_client_id(
    alert_repo: SQLAlchemyRepository, same_wallet: bool
) -> None:
    """Give each scoped command its own notification identity.

    Given: Two orders share the author, market, side and client order ID.
    When: Only the wallet or only the venue order ID distinguishes the commands.
    Then: Each execution alerts that author once under its own durable command key.

    Paper commands exercise same-wallet reuse without opening two live order guards.
    """
    first = _fill(_WALLET, "venue-one")
    second = _fill(_WALLET, "venue-two") if same_wallet else _fill(_OTHER_WALLET, "venue-one")
    mode = "paper" if same_wallet else "live"
    first_id = await _insert(alert_repo, first, mode)
    second_id = await _insert(alert_repo, second, mode)
    assert first_id != second_id
    for fill, command_id in ((first, first_id), (second, second_id)):
        (row,) = await _alerts(alert_repo, fill)
        assert row["user_public_id"] == _USER
        assert row["wallet_public_id"] == fill.wallet_public_id
        assert row["dedup_key"] == f"order_fill_full.command.{command_id}"


async def test_fill_alert_refuses_indistinguishable_commands(
    alert_repo: SQLAlchemyRepository,
) -> None:
    """Reject unresolved duplicates without failing the rule.

    Given: Two current paper commands match every field in a full execution.
    When: The alert rule resolves their shared client and venue order IDs.
    Then: Neither command is selected.
    """
    fill = _fill(_WALLET, "venue-one")
    first = await _insert(alert_repo, fill, "paper")
    second = await _insert(alert_repo, fill, "paper")
    assert first != second
    assert await _alerts(alert_repo, fill) == []


async def test_fill_alert_requires_matching_author_and_venue_order(
    alert_repo: SQLAlchemyRepository,
) -> None:
    """Require evidence for this execution before notifying the author.

    Given: One authored fill first arrives without a matching command.
    When: Its command appears but another author or venue order is reported.
    Then: None of those executions can alert.
    """
    fill = _fill(_WALLET, "venue-one")
    assert await _alerts(alert_repo, fill) == []
    await _insert(alert_repo, fill, "live")
    other_author = fill.model_copy(update={"user_public_id": str(uuid7())})
    assert await _alerts(alert_repo, other_author) == []
    assert await _alerts(alert_repo, _fill(_WALLET, "venue-two")) == []


async def test_missing_venue_id_keeps_unacknowledged_commands_in_scope(
    alert_repo: SQLAlchemyRepository,
) -> None:
    """An unacknowledged command can match a fill but cannot disambiguate it.

    Given: The command received no venue ID before a fill was published.
    When: A second command later matches that same client and known venue ID.
    Then: The first command initially matches alone and both become ambiguous.
    """
    fill = _fill(_WALLET, "venue-one")
    pending = fill.model_copy(update={"exchange_order_id": None})
    command = await _insert(alert_repo, pending, "paper")
    (row,) = await _alerts(alert_repo, fill)
    assert row["dedup_key"] == f"order_fill_full.command.{command}"
    await _insert(alert_repo, fill, "paper")
    assert await _alerts(alert_repo, pending) == []
    assert await _alerts(alert_repo, fill) == []
