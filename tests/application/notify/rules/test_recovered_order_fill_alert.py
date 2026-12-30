"""End-to-end tests for post-restart fill-alert attribution in ``snapper-notify`` (#1238)."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from snapper.application.notify.rules.order_fill_full import OrderFillFullRule
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.repository import FillAlertScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import OrderRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderEventData
from tests.messaging.executors.test_executor_base import _kraken_fee_executor
from tests.messaging.executors.test_executor_base import _kraken_fee_stream
from tests.messaging.executors.test_executor_base import make_order

_NOW = datetime(2026, 12, 29, 6, 15, tzinfo=UTC)
_AUTHOR = "0194f000-0000-7000-8000-00000000a001"
_OTHER_AUTHOR = "0194f000-0000-7000-8000-00000000a002"
_OPERATOR = "0194f000-0000-7000-8000-00000000b001"
_OTHER_OPERATOR = "0194f000-0000-7000-8000-00000000b002"
_WALLET = "0194f000-0000-7000-8000-000000001001"
_OTHER_WALLET = "0194f000-0000-7000-8000-000000001002"
_PAPER_WALLET = "0194f000-0000-7000-8000-000000001003"
_CMD_ID = "0194f000-0000-7000-8000-00000000c001"
_CMD_ID_2 = "0194f000-0000-7000-8000-00000000c002"
_EX_ID = "ex-1"
_TOPIC = "orders.events.kraken.BTC-EUR.executed"


def _db_order_row(overrides: Mapping[str, object] | None = None) -> OrderRow:
    """Build a recovered ``OrderRow`` matching ``get_active_orders_for_recovery``.

    Args:
        overrides: Optional field overrides merged into the baseline row.

    Returns:
        Complete :class:`OrderRow` representing an open order before restart.
    """
    base: dict[str, object] = {
        "id": 11,
        "public_id": "0194f000-0000-7000-8000-000000005001",
        "instrument_public_id": "0194f000-0000-7000-8000-000000003001",
        "timestamp": _NOW,
        "session_id": "prior-session",
        "sequence_id": 1,
        "instrument": "BTC-EUR",
        "exchange": "kraken",
        "mode": "live",
        "client_order_id": "cid-restart-1",
        "exchange_order_id": _EX_ID,
        "created_at": _NOW,
        "updated_at": None,
        "side": "buy",
        "order_type": "limit",
        "price": 100.0,
        "size": 1.0,
        "filled_size": 0.0,
        "average_price": None,
        "status": "open",
        "time_in_force": "gtc",
        "error": None,
        "leverage": None,
        "reduce_only": False,
        "post_only": False,
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "plan_public_id": None,
    }
    if overrides:
        base.update(overrides)
    return cast(OrderRow, base)


def _wallet_row(*, public_id: str, label: str, is_paper: bool) -> Wallet:
    """Build an active ``Wallet`` ORM row for mode resolution tests.

    Args:
        public_id: Wallet UUID.
        label: Unique wallet label.
        is_paper: Whether the wallet operates in paper mode.

    Returns:
        Unsaved active :class:`Wallet` ORM row.
    """
    return Wallet(
        public_id=public_id,
        label=label,
        is_paper=is_paper,
        timestamp=_NOW,
        known_to=KNOWN_TO_MAX,
        session_id="prior-session",
        sequence_id=1,
    )


def _create_command(overrides: Mapping[str, object] | None = None) -> TradeCommand:
    """Build a durable active CREATE ``TradeCommand`` ORM row.

    Args:
        overrides: Optional field overrides applied to the baseline command.

    Returns:
        Unsaved :class:`TradeCommand` ORM row.
    """
    fields: dict[str, object] = {
        "public_id": _CMD_ID,
        "timestamp": _NOW,
        "known_to": KNOWN_TO_MAX,
        "session_id": "prior-session",
        "sequence_id": 1,
        "command_type": "create",
        "exchange": "kraken",
        "instrument": "BTC-EUR",
        "mode": "live",
        "strategy_id": "manual",
        "client_order_id": "cid-restart-1",
        "exchange_order_id": _EX_ID,
        "side": "buy",
        "order_type": "limit",
        "quantity": 1.0,
        "price": 100.0,
        "status": TradeCommandStatusEnum.ACCEPTED,
        "created_at": _NOW,
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "user_public_id": _AUTHOR,
    }
    if overrides:
        fields.update(overrides)
    fields["shard_key"] = f"{fields['exchange']}:{fields['instrument']}:{fields['mode']}"
    fields["venue_client_id"] = fields["client_order_id"]
    return TradeCommand(**fields)


def _open_snapshot(client_order_id: str = "cid-restart-1") -> ExchangeOrderSnapshot:
    """Build an open venue snapshot for startup recovery.

    Args:
        client_order_id: Client order ID reported by the venue.

    Returns:
        :class:`ExchangeOrderSnapshot` matching ``_EX_ID``.
    """
    return ExchangeOrderSnapshot(
        id=_EX_ID,
        client_order_id=client_order_id,
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=100.0,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=1.0,
        timestamp=_NOW.timestamp(),
    )


def _wire_recovery_executor(
    repo: SQLAlchemyRepository,
    *,
    wallet_public_id: str = _WALLET,
) -> tuple[ExchangeExecutorService[MagicMock], MagicMock, AsyncMock]:
    """Create a fresh post-restart executor wired to ``repo`` with empty in-memory state.

    Args:
        repo: Real SQLite repository containing pre-restart state.
        wallet_public_id: Executor's configured wallet scope.

    Returns:
        Tuple of the restarted executor, its mock exchange client, and published-message mock.
    """
    seed_order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", wallet_public_id=wallet_public_id
    )
    executor, _, published, _ = _kraken_fee_executor(seed_order)
    executor.pending_orders.clear()
    executor.client_by_exchange.clear()
    executor.wallet_public_id = wallet_public_id
    executor.repository = repo
    executor.running = True
    executor.msg_publisher = MagicMock(send=published)
    client = MagicMock()
    client._log_order_update_to_db = AsyncMock(return_value=12)
    client._log_execution_to_db = AsyncMock(return_value=1)
    client.get_order = AsyncMock(return_value=None)
    client.cancel_order = AsyncMock(return_value=True)
    executor.exchange_client = client
    return executor, client, published


def _recovered_fill_event(overrides: Mapping[str, object] | None = None) -> ExecutionData:
    """Build a recovered final ``ExecutionData`` carrying ``user_public_id=None``.

    Args:
        overrides: Optional field overrides applied to the baseline execution.

    Returns:
        Final :class:`ExecutionData` payload matching the baseline recovered order.
    """
    fields: dict[str, object] = {
        "public_id": "0194f000-0000-7000-8000-00000000f001",
        "session_id": "restarted-session",
        "sequence_id": 2,
        "timestamp": _NOW,
        "client_order_id": "cid-restart-1",
        "exchange_order_id": _EX_ID,
        "exchange": "kraken",
        "instrument": "BTC-EUR",
        "side": "buy",
        "size": 1.0,
        "price": 100.0,
        "last_size": 0.6,
        "last_price": 100.0,
        "fee": 0.06,
        "fee_asset": "EUR",
        "status": "filled",
        "executed_at": _NOW,
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "user_public_id": None,
    }
    if overrides:
        fields.update(overrides)
    return ExecutionData.model_validate(fields)


async def test_restarted_executor_fill_alert_resolves_recipient_in_notify_without_duplicates(
    tmp_path: Path,
) -> None:
    """Resolve recovered order author in ``snapper-notify`` across partial, final, and replay.

    Given: A live wallet, an authored CREATE command in SQLite, a competing command in
        another wallet sharing the same ``client_order_id``, and a freshly restarted
        executor recovering the open order without touching the command table.
    When: A partial execution (0.4) and final execution (0.6) arrive on the executor, and
        the published executions (plus a replay of the final execution after storing the
        alert) are evaluated by ``OrderFillFullRule``.
    Then: The executor keeps ``user_public_id=None`` on its recovered request, the partial
        fill produces zero alerts, the final fill emits one alert addressed to ``_AUTHOR``
        under the original command dedup key, and the replay produces zero duplicate alerts.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'restart_ok.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _wallet_row(public_id=_WALLET, label="live-main", is_paper=False),
                    _wallet_row(public_id=_OTHER_WALLET, label="live-other", is_paper=False),
                    _create_command(),
                    _create_command(
                        {
                            "public_id": _CMD_ID_2,
                            "wallet_public_id": _OTHER_WALLET,
                            "user_public_id": _OTHER_AUTHOR,
                        }
                    ),
                ]
            )
            await session.commit()

        executor, _, published = _wire_recovery_executor(repo)
        recovered = await executor._recover_single_order(
            _db_order_row(), {_EX_ID: _open_snapshot()}, ExchangeEnum.KRAKEN
        )
        assert recovered is True
        pending = executor.pending_orders["cid-restart-1"]
        assert pending.request.user_public_id is None

        published.reset_mock()
        partial_trade = _kraken_fee_stream(pending.request, final=False)
        final_trade = replace(
            _kraken_fee_stream(pending.request, final=True), exec_id="ws-final", last_qty=0.6
        )
        await executor._process_execution(partial_trade)
        await executor._process_execution(final_trade)

        emitted = [
            (topic, msg)
            for call in published.await_args_list
            for topic, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        assert len(emitted) == 2
        assert [msg.status for _, msg in emitted] == ["partial", "filled"]
        assert all(msg.user_public_id is None for _, msg in emitted)

        rule = OrderFillFullRule()
        partial_topic, partial_msg = emitted[0]
        assert (
            await rule.evaluate(partial_topic, partial_msg.publish_to(partial_topic), repo, _NOW)
            == []
        )

        final_topic, final_msg = emitted[1]
        final_payload = final_msg.publish_to(final_topic)
        rows = await rule.evaluate(final_topic, final_payload, repo, _NOW)
        assert len(rows) == 1
        assert rows[0]["user_public_id"] == _AUTHOR
        assert rows[0]["operator_public_id"] == _OPERATOR
        assert rows[0]["wallet_public_id"] == _WALLET
        assert rows[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"

        persisted_alert = cast(
            AlertEventInsertRow,
            {
                **rows[0],
                "session_id": "notify-1",
                "sequence_id": 1,
                "timestamp": final_msg.timestamp,
            },
        )
        assert await repo.insert_alert_event_if_dedup_absent(persisted_alert) is not None
        replay_rows = await rule.evaluate(final_topic, final_payload, repo, _NOW)
        assert len(replay_rows) == 1
        assert replay_rows[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"
        replay_persisted = cast(
            AlertEventInsertRow,
            {
                **replay_rows[0],
                "session_id": "notify-1",
                "sequence_id": 2,
                "timestamp": final_msg.timestamp,
            },
        )
        assert await repo.insert_alert_event_if_dedup_absent(replay_persisted) is None
    finally:
        await repo.engine.dispose()


@pytest.mark.parametrize(
    ("scenario", "commands", "wallet_is_paper", "event_overrides"),
    [
        ("missing_command", [], False, {}),
        ("unauthored_strategy_command", [{"user_public_id": None}], False, {}),
        ("other_wallet", [{"wallet_public_id": _OTHER_WALLET}], False, {}),
        ("other_operator", [{"operator_public_id": _OTHER_OPERATOR}], False, {}),
        ("other_exchange", [{"exchange": "kraken_futures"}], False, {}),
        ("other_instrument", [{"instrument": "ETH-EUR"}], False, {}),
        ("other_side", [{"side": "sell"}], False, {}),
        ("other_exchange_order_id", [{"exchange_order_id": "ex-other"}], False, {}),
        ("unacknowledged_command", [{"exchange_order_id": None}], False, {}),
        ("unknown_wallet_mode", [{}], None, {}),
        ("paper_command_for_live_wallet", [{"mode": "paper"}], False, {}),
        (
            "live_command_for_paper_wallet",
            [{"wallet_public_id": _PAPER_WALLET, "mode": "live"}],
            True,
            {"wallet_public_id": _PAPER_WALLET},
        ),
        (
            "ambiguous_two_authors",
            [
                {"public_id": _CMD_ID, "mode": "paper", "wallet_public_id": _PAPER_WALLET},
                {
                    "public_id": _CMD_ID_2,
                    "mode": "paper",
                    "wallet_public_id": _PAPER_WALLET,
                    "user_public_id": _OTHER_AUTHOR,
                },
            ],
            True,
            {"wallet_public_id": _PAPER_WALLET},
        ),
        (
            "ambiguous_authored_and_strategy",
            [
                {"public_id": _CMD_ID, "mode": "paper", "wallet_public_id": _PAPER_WALLET},
                {
                    "public_id": _CMD_ID_2,
                    "mode": "paper",
                    "wallet_public_id": _PAPER_WALLET,
                    "user_public_id": None,
                },
            ],
            True,
            {"wallet_public_id": _PAPER_WALLET},
        ),
        (
            "ambiguous_acknowledged_and_unacknowledged",
            [
                {"public_id": _CMD_ID, "mode": "paper", "wallet_public_id": _PAPER_WALLET},
                {
                    "public_id": _CMD_ID_2,
                    "mode": "paper",
                    "wallet_public_id": _PAPER_WALLET,
                    "exchange_order_id": None,
                    "user_public_id": _OTHER_AUTHOR,
                },
            ],
            True,
            {"wallet_public_id": _PAPER_WALLET},
        ),
    ],
    ids=lambda val: val if isinstance(val, str) else "",
)
async def test_recovered_fill_alert_fails_closed_on_conflicting_scope_or_ambiguity(
    tmp_path: Path,
    scenario: str,
    commands: list[dict[str, object]],
    wallet_is_paper: bool | None,
    event_overrides: dict[str, object],
) -> None:
    """Missing, unacknowledged, cross-mode, unknown-mode, or ambiguous commands fail closed.

    Given: A SQLite command journal populated with one of the negative provenance scenarios.
    When: ``OrderFillFullRule`` evaluates a recovered final execution lacking ``user_public_id``.
    Then: It fails closed immediately in a single lookup and returns no alert rows.
    """
    del scenario
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'fail_closed.db'}")
    await repo.create_all()
    try:
        wallet_id = str(event_overrides.get("wallet_public_id", _WALLET))
        async with repo.session() as session:
            if wallet_is_paper is not None:
                session.add(
                    _wallet_row(public_id=wallet_id, label="target", is_paper=wallet_is_paper)
                )
            for cmd in commands:
                session.add(_create_command(cmd))
            await session.commit()

        fill = _recovered_fill_event(event_overrides)
        rows = await OrderFillFullRule().evaluate(_TOPIC, fill.publish_to(_TOPIC), repo, _NOW)
        assert rows == []
    finally:
        await repo.engine.dispose()


async def test_authored_fill_takes_master_single_query_path_without_wallet_lookup(
    tmp_path: Path,
) -> None:
    """Fills that already carry a user never execute a second query against ``wallets``.

    Given: A SQLite database with a matching authored CREATE command whose ``wallets``
        table has been dropped.
    When: ``OrderFillFullRule`` evaluates a final execution carrying ``user_public_id``.
    Then: The rule resolves the command and emits one alert without touching ``wallets``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'authored_single.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add(_create_command())
            await session.execute(text("DROP TABLE wallets"))
            await session.commit()

        fill = _recovered_fill_event({"user_public_id": _AUTHOR})
        rows = await OrderFillFullRule().evaluate(_TOPIC, fill.publish_to(_TOPIC), repo, _NOW)
        assert len(rows) == 1
        assert rows[0]["user_public_id"] == _AUTHOR
        assert rows[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"
    finally:
        await repo.engine.dispose()


async def test_command_lookup_failure_preserves_executor_fill_and_cancel_recovery(
    tmp_path: Path,
) -> None:
    """Database failure on ``trade_commands`` never blocks executor fill or cancel recovery.

    Given: A repository whose ``trade_commands`` table is unreadable (dropped).
    When: A restarted executor recovers two open orders, processes partial and final fills
        on the first, cancels the second, and ``OrderFillFullRule`` evaluates the fill.
    Then: Both executor recovery flows succeed unaffected while ``OrderFillFullRule`` lets
        the database error propagate for sidecar outage retry.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'outage.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add(_wallet_row(public_id=_WALLET, label="live-main", is_paper=False))
            await session.execute(text("DROP TABLE trade_commands"))
            await session.commit()

        executor, client, published = _wire_recovery_executor(repo)
        assert (
            await executor._recover_single_order(
                _db_order_row(), {_EX_ID: _open_snapshot()}, ExchangeEnum.KRAKEN
            )
            is True
        )
        pending_fill = executor.pending_orders["cid-restart-1"]
        published.reset_mock()
        partial_trade = _kraken_fee_stream(pending_fill.request, final=False)
        final_trade = replace(
            _kraken_fee_stream(pending_fill.request, final=True), exec_id="ws-final", last_qty=0.6
        )
        await executor._process_execution(partial_trade)
        await executor._process_execution(final_trade)

        fills = [
            (topic, msg)
            for call in published.await_args_list
            for topic, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        assert [msg.status for _, msg in fills] == ["partial", "filled"]

        final_topic, final_msg = fills[1]
        with pytest.raises(OperationalError):
            await OrderFillFullRule().evaluate(
                final_topic, final_msg.publish_to(final_topic), repo, _NOW
            )

        await repo.create_all()
        cancel_row = _db_order_row(
            {
                "id": 12,
                "public_id": "0194f000-0000-7000-8000-000000005002",
                "client_order_id": "cid-cancel-1",
                "exchange_order_id": "ex-cancel-1",
            }
        )
        cancel_snap = replace(
            _open_snapshot("cid-cancel-1"),
            id="ex-cancel-1",
            status=ExchangeOrderStatusEnum.CANCELED,
            remaining=0.0,
        )
        client.get_order = AsyncMock(return_value=cancel_snap)
        published.reset_mock()
        real_lookup = repo.get_active_create_command_by_client_order_id
        with patch.object(
            repo,
            "get_active_create_command_by_client_order_id",
            AsyncMock(wraps=real_lookup),
        ) as lookup_spy:
            await executor._recover_single_order(cancel_row, {}, ExchangeEnum.KRAKEN)
            assert all(
                call.kwargs.get("fill_alert_scope") is None for call in lookup_spy.await_args_list
            )
        assert "cid-cancel-1" not in executor.pending_orders
        cancelled = [
            msg
            for call in published.await_args_list
            for _, msg in [call.args]
            if isinstance(msg, OrderEventData) and msg.event == "cancelled"
        ]
        assert len(cancelled) == 1
    finally:
        await repo.engine.dispose()


async def test_userless_fill_alert_mode_resolution_early_returns(tmp_path: Path) -> None:
    """Cover every early return in ``_with_resolved_fill_alert_mode``.

    Given: A SQLite repository containing a live Kraken command and a paper-exchange
        command, with no rows in ``wallets``.
    When: (1) ``OrderFillFullRule`` evaluates a user-less recovered fill on the ``paper``
        exchange, (2) the repository lookup is called with an already-known ``mode``, and
        (3) the repository lookup is called with an empty ``wallet_public_id``.
    Then: The ``paper`` exchange resolves ``mode='paper'`` and emits the alert, the
        pre-populated ``mode`` returns the matching command without a wallet lookup, and
        the empty wallet ID fails closed with ``None``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'mode_early_returns.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _create_command(),
                    _create_command(
                        {
                            "public_id": _CMD_ID_2,
                            "exchange": "paper",
                            "mode": "paper",
                            "client_order_id": "cid-paper-1",
                            "exchange_order_id": "ex-paper-1",
                        }
                    ),
                ]
            )
            await session.commit()

        paper_topic = "orders.events.paper.BTC-EUR.executed"
        paper_fill = _recovered_fill_event(
            {
                "exchange": "paper",
                "client_order_id": "cid-paper-1",
                "exchange_order_id": "ex-paper-1",
            }
        )
        rows = await OrderFillFullRule().evaluate(
            paper_topic, paper_fill.publish_to(paper_topic), repo, _NOW
        )
        assert len(rows) == 1
        assert rows[0]["user_public_id"] == _AUTHOR
        assert rows[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID_2}"

        explicit_mode_scope = FillAlertScope(
            wallet_public_id=_WALLET,
            operator_public_id=_OPERATOR,
            user_public_id=None,
            instrument="BTC-EUR",
            side="buy",
            exchange_order_id=_EX_ID,
            mode="live",
        )
        matched = await repo.get_active_create_command_by_client_order_id(
            "cid-restart-1",
            "kraken",
            fill_alert_scope=explicit_mode_scope,
        )
        assert matched is not None
        assert matched["public_id"] == _CMD_ID

        empty_wallet_scope = FillAlertScope(
            wallet_public_id="",
            operator_public_id=_OPERATOR,
            user_public_id=None,
            instrument="BTC-EUR",
            side="buy",
            exchange_order_id=_EX_ID,
        )
        assert (
            await repo.get_active_create_command_by_client_order_id(
                "cid-restart-1",
                "kraken",
                fill_alert_scope=empty_wallet_scope,
            )
            is None
        )
    finally:
        await repo.engine.dispose()
