"""Regressions for restoring the original alert recipient on order recovery (#1238)."""

import asyncio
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

from snapper.application.engine.service import compute_shard_key
from snapper.application.notify.rules.order_fill_full import OrderFillFullRule
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderStatusEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.recovered_order_recipient import RecoveredOrderRecipientScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import OrderRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderEventData
from tests.messaging.executors.test_executor_base import _kraken_fee_executor
from tests.messaging.executors.test_executor_base import _kraken_fee_stream
from tests.messaging.executors.test_executor_base import make_order

_NOW = datetime(2026, 12, 29, 4, 30, tzinfo=UTC)
_AUTHOR = "0194f000-0000-7000-8000-00000000a001"
_OTHER_AUTHOR = "0194f000-0000-7000-8000-00000000a002"
_OPERATOR = "0194f000-0000-7000-8000-00000000b001"
_OTHER_OPERATOR = "0194f000-0000-7000-8000-00000000b002"
_WALLET = "0194f000-0000-7000-8000-000000001001"
_OTHER_WALLET = "0194f000-0000-7000-8000-000000001002"
_PLAN = "0194f000-0000-7000-8000-000000004001"
_OTHER_PLAN = "0194f000-0000-7000-8000-000000004002"
_CMD_ID = "0194f000-0000-7000-8000-00000000c001"
_CMD_ID_2 = "0194f000-0000-7000-8000-00000000c002"
_EX_ID = "ex-1"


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
        "plan_public_id": _PLAN,
    }
    if overrides:
        base.update(overrides)
    return cast(OrderRow, base)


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
        "plan_public_id": _PLAN,
    }
    if overrides:
        fields.update(overrides)
    fields["shard_key"] = f"{fields['exchange']}:{fields['instrument']}:{fields['mode']}"
    fields["venue_client_id"] = fields["client_order_id"]
    return TradeCommand(**fields)


def _open_snapshot(
    client_order_id: str = "cid-restart-1",
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
) -> ExchangeOrderSnapshot:
    """Build a venue snapshot for startup recovery.

    Args:
        client_order_id: Order client ID reported by the venue.
        status: Venue order status.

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
        status=status,
        filled=0.0,
        remaining=1.0 if status == ExchangeOrderStatusEnum.OPEN else 0.0,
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
    executor.exchange_client = client
    return executor, client, published


async def test_restarted_executor_restores_recipient_for_partial_then_final_fill_without_duplicates(
    tmp_path: Path,
) -> None:
    """Restore recipient across restart so partial stays silent and final fill alerts once.

    Given: A persisted active CREATE command authored by ``_AUTHOR`` in ``_WALLET`` /
        ``_OPERATOR`` (with another wallet's command sharing the same ``client_order_id``)
        and an open ``OrderRow`` recovered by a freshly started executor.
    When: A partial execution (0.4) arrives, followed by the final execution (0.6) and a
        replayed final execution frame after the first alert is stored in SQLite.
    Then: The recovered pending request restores ``_AUTHOR``, the partial fill emits zero
        alerts, the final fill emits exactly one alert to ``_AUTHOR`` in the original scope,
        and the replay emits zero duplicate alerts.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'restart_ok.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _create_command(
                        {
                            "public_id": _CMD_ID,
                            "wallet_public_id": _WALLET,
                            "user_public_id": _AUTHOR,
                            "exchange_order_id": _EX_ID,
                        }
                    ),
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
        db_order = _db_order_row()
        recovered = await executor._recover_single_order(
            db_order, {_EX_ID: _open_snapshot()}, ExchangeEnum.KRAKEN
        )
        assert recovered is True
        pending = executor.pending_orders["cid-restart-1"]
        assert pending.request.user_public_id == _AUTHOR

        published.reset_mock()
        partial_trade = _kraken_fee_stream(pending.request, final=False)
        final_trade = replace(
            _kraken_fee_stream(pending.request, final=True), exec_id="ws-final", last_qty=0.6
        )
        await executor._process_execution(partial_trade)
        await executor._process_execution(final_trade)

        exec_events = [
            (topic, msg)
            for call in published.await_args_list
            for topic, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        assert len(exec_events) == 2
        assert [msg.user_public_id for _, msg in exec_events] == [_AUTHOR, _AUTHOR]

        rule = OrderFillFullRule()
        partial_topic, partial_msg = exec_events[0]
        final_topic, final_msg = exec_events[1]
        assert (
            await rule.evaluate(
                partial_topic, partial_msg.publish_to(partial_topic), repo, partial_msg.timestamp
            )
            == []
        )
        final_alerts = await rule.evaluate(
            final_topic, final_msg.publish_to(final_topic), repo, final_msg.timestamp
        )
        assert len(final_alerts) == 1
        assert final_alerts[0]["user_public_id"] == _AUTHOR
        assert final_alerts[0]["wallet_public_id"] == _WALLET
        assert final_alerts[0]["operator_public_id"] == _OPERATOR
        assert final_alerts[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"

        persisted_alert = cast(
            AlertEventInsertRow,
            {
                **final_alerts[0],
                "session_id": "notify-1",
                "sequence_id": 1,
                "timestamp": final_msg.timestamp,
            },
        )
        assert await repo.insert_alert_event_if_dedup_absent(persisted_alert) is not None
        replay_alerts = await rule.evaluate(
            final_topic, final_msg.publish_to(final_topic), repo, final_msg.timestamp
        )
        assert len(replay_alerts) == 1
        assert replay_alerts[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"
        replay_persisted = cast(
            AlertEventInsertRow,
            {
                **replay_alerts[0],
                "session_id": "notify-1",
                "sequence_id": 2,
                "timestamp": final_msg.timestamp,
            },
        )
        assert await repo.insert_alert_event_if_dedup_absent(replay_persisted) is None
    finally:
        await repo.engine.dispose()


async def test_command_lookup_failure_preserves_execution_and_cancellation_recovery(
    tmp_path: Path,
) -> None:
    """Keep execution and cancellation recovery working when a real lookup query fails.

    Given: A restarted executor backed by a SQLite database whose ``trade_commands``
        table has been dropped so the real recipient SELECT fails with an SQL error.
    When: One open order recovers and fills in full, and a second open order recovers
        and is cancelled on the venue.
    Then: The real lookup is invoked and fails cleanly, both orders recover with
        ``user_public_id=None`` (never substituting wallet or operator), the full fill
        still publishes without alerting, and the cancellation completes cleanly.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'lookup_fail.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            await session.execute(text("DROP TABLE trade_commands"))
            await session.commit()

        executor, client, published = _wire_recovery_executor(repo)
        real_lookup = repo.get_recovered_order_alert_recipient
        with patch.object(
            repo, "get_recovered_order_alert_recipient", wraps=real_lookup
        ) as lookup_spy:
            db_order = _db_order_row({"client_order_id": "cid-fill-fail"})
            assert (
                await executor._recover_single_order(
                    db_order, {_EX_ID: _open_snapshot("cid-fill-fail")}, ExchangeEnum.KRAKEN
                )
                is True
            )
            assert lookup_spy.await_count == 1
            pending = executor.pending_orders["cid-fill-fail"]
            assert pending.request.user_public_id is None

            published.reset_mock()
            await executor._process_execution(_kraken_fee_stream(pending.request, final=True))
            fills = [
                (topic, msg)
                for call in published.await_args_list
                for topic, msg in [call.args]
                if isinstance(msg, ExecutionData)
            ]
            assert len(fills) == 1
            topic, fill = fills[0]
            assert fill.user_public_id is None
            assert (
                await OrderFillFullRule().evaluate(
                    topic, fill.publish_to(topic), repo, fill.timestamp
                )
                == []
            )

        await repo.create_all()
        with patch.object(
            repo,
            "get_recovered_order_alert_recipient",
            side_effect=RuntimeError("lookup failed"),
        ) as cancel_lookup:
            cancel_row = _db_order_row(
                {"client_order_id": "cid-cancel-fail", "exchange_order_id": "ex-cancel-1"}
            )
            cancel_snap = replace(
                _open_snapshot("cid-cancel-fail", status=ExchangeOrderStatusEnum.CANCELED),
                id="ex-cancel-1",
            )
            client.get_order = AsyncMock(return_value=cancel_snap)
            published.reset_mock()
            await executor._recover_single_order(cancel_row, {}, ExchangeEnum.KRAKEN)
            assert cancel_lookup.await_count == 1
            assert "cid-cancel-fail" not in executor.pending_orders
            cancelled_events = [
                msg
                for call in published.await_args_list
                for _, msg in [call.args]
                if isinstance(msg, OrderEventData) and msg.event == "cancelled"
            ]
            assert len(cancelled_events) == 1
            assert cancelled_events[0].user_public_id is None
    finally:
        await repo.engine.dispose()


async def test_hanging_recipient_lookup_never_blocks_registration_or_live_fills(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Register the recovered order first and bound a hanging recipient lookup by timeout.

    Given: A restarted executor whose alert-recipient lookup hangs indefinitely and a
        short post-recovery recipient timeout.
    When: An open order is recovered and a partial fill arrives while the lookup is hung.
    Then: The order is already registered before the lookup blocks, the fill correlates
        and publishes immediately, and the timeout ends the lookup without disturbing
        recovery.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'lookup_hang.db'}")
    await repo.create_all()
    try:
        monkeypatch.setattr(base_module, "_RECOVERED_ALERT_RECIPIENT_TIMEOUT_S", 0.05)
        executor, _, published = _wire_recovery_executor(repo)
        lookup_started = asyncio.Event()

        async def hang_lookup(_scope: RecoveredOrderRecipientScope) -> str | None:
            """Signal entry and block until cancelled by the recipient lookup timeout."""
            lookup_started.set()
            await asyncio.Future()
            return None

        with patch.object(
            repo, "get_recovered_order_alert_recipient", side_effect=hang_lookup
        ) as lookup_mock:
            db_order = _db_order_row({"client_order_id": "cid-hang"})
            recovery = asyncio.create_task(
                executor._recover_single_order(
                    db_order, {_EX_ID: _open_snapshot("cid-hang")}, ExchangeEnum.KRAKEN
                )
            )
            await asyncio.wait_for(lookup_started.wait(), timeout=2.0)

            assert "cid-hang" in executor.pending_orders
            assert executor.client_by_exchange[_EX_ID] == "cid-hang"
            pending = executor.pending_orders["cid-hang"]

            published.reset_mock()
            await executor._process_execution(_kraken_fee_stream(pending.request, final=False))
            fills = [
                msg
                for call in published.await_args_list
                for _, msg in [call.args]
                if isinstance(msg, ExecutionData)
            ]
            assert len(fills) == 1
            assert fills[0].client_order_id == "cid-hang"

            assert await asyncio.wait_for(recovery, timeout=2.0) is True
            assert lookup_mock.await_count == 1
            assert executor.pending_orders["cid-hang"] is pending
            assert pending.request.user_public_id is None
    finally:
        await repo.engine.dispose()


async def test_slow_lookup_skips_attaching_recipient_when_order_already_closed(
    tmp_path: Path,
) -> None:
    """Ignore a late recipient answer if the recovered order finished during the lookup.

    Given: A restarted executor whose recipient lookup pauses until released.
    When: A final fill closes the already-registered order before the lookup returns.
    Then: The late recipient answer does not re-attach or mutate closed state.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'lookup_closed.db'}")
    await repo.create_all()
    try:
        executor, _, _ = _wire_recovery_executor(repo)
        lookup_started = asyncio.Event()
        release_lookup = asyncio.Event()

        async def slow_lookup(_scope: RecoveredOrderRecipientScope) -> str | None:
            """Wait for release before returning a proven author."""
            lookup_started.set()
            await release_lookup.wait()
            return _AUTHOR

        with patch.object(repo, "get_recovered_order_alert_recipient", side_effect=slow_lookup):
            db_order = _db_order_row({"client_order_id": "cid-closed-mid-lookup"})
            recovery = asyncio.create_task(
                executor._recover_single_order(
                    db_order,
                    {_EX_ID: _open_snapshot("cid-closed-mid-lookup")},
                    ExchangeEnum.KRAKEN,
                )
            )
            await asyncio.wait_for(lookup_started.wait(), timeout=2.0)
            pending = executor.pending_orders["cid-closed-mid-lookup"]
            await executor._process_execution(_kraken_fee_stream(pending.request, final=True))
            assert "cid-closed-mid-lookup" not in executor.pending_orders
            release_lookup.set()
            assert await asyncio.wait_for(recovery, timeout=2.0) is True
            assert "cid-closed-mid-lookup" not in executor.pending_orders
            assert pending.request.user_public_id is None
    finally:
        await repo.engine.dispose()


@pytest.mark.parametrize(
    ("command_overrides", "order_overrides"),
    [
        ({"wallet_public_id": _OTHER_WALLET}, {}),
        ({"operator_public_id": _OTHER_OPERATOR}, {}),
        ({"operator_public_id": None}, {}),
        ({"instrument": "ETH-EUR"}, {}),
        ({"side": "sell"}, {}),
        ({"mode": "paper"}, {}),
        ({"exchange": "paper"}, {}),
        ({"exchange_order_id": None}, {}),
        ({"exchange_order_id": "ex-other"}, {}),
        ({"plan_public_id": _OTHER_PLAN}, {}),
        ({"user_public_id": None}, {}),
        ({"user_public_id": "   "}, {}),
        ({}, {"wallet_public_id": ""}),
        ({}, {"wallet_public_id": _OTHER_WALLET}),
        ({}, {"exchange": "paper"}),
        ({}, {"mode": "paper"}),
    ],
    ids=[
        "other-wallet",
        "other-operator",
        "missing-operator",
        "other-instrument",
        "other-side",
        "other-mode",
        "other-exchange",
        "missing-venue-order-id",
        "other-venue-order-id",
        "other-plan",
        "null-user",
        "blank-user",
        "order-missing-wallet",
        "order-wrong-wallet",
        "order-wrong-exchange",
        "order-wrong-mode",
    ],
)
async def test_conflicting_or_missing_scope_never_substitutes_recipient(
    tmp_path: Path,
    command_overrides: dict[str, object],
    order_overrides: dict[str, object],
) -> None:
    """Fail closed to ``None`` whenever any venue, order, or account field conflicts.

    Given: A persisted CREATE command and recovered order row that disagree on one
        venue, order, or account field, or carry a missing/blank user.
    When: ``_resolve_recovered_alert_recipient`` runs during recovery.
    Then: The result is strictly ``None`` without substituting wallet or operator.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'conflict.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add(_create_command(command_overrides))
            await session.commit()

        executor, _, _ = _wire_recovery_executor(repo)
        db_order = _db_order_row(order_overrides)
        resolved = await executor._resolve_recovered_alert_recipient(
            db_order, "cid-restart-1", _EX_ID, ExchangeEnum.KRAKEN
        )
        assert resolved is None
    finally:
        await repo.engine.dispose()


async def test_ambiguous_commands_blank_scope_and_missing_repo_fail_closed(
    tmp_path: Path,
) -> None:
    """Fail closed on duplicate CREATE commands, blank scope fields, and absent repository.

    Given: Two active CREATE commands in the same wallet scope (one authored, one
        null-user), plus blank scope fields and an executor with ``repository=None``.
    When: Recipient attribution is queried through repository and executor helpers.
    Then: Every case returns ``None`` cleanly.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ambig.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add_all(
                [
                    _create_command({"public_id": _CMD_ID, "user_public_id": _AUTHOR}),
                    _create_command({"public_id": _CMD_ID_2, "user_public_id": None}),
                ]
            )
            await session.commit()

        executor, _, _ = _wire_recovery_executor(repo)
        assert (
            await executor._resolve_recovered_alert_recipient(
                _db_order_row(), "cid-restart-1", _EX_ID, ExchangeEnum.KRAKEN
            )
            is None
        )
        assert (
            await repo.get_recovered_order_alert_recipient(
                RecoveredOrderRecipientScope(
                    client_order_id="",
                    exchange="kraken",
                    mode="live",
                    instrument="BTC-EUR",
                    side="buy",
                    wallet_public_id=_WALLET,
                    operator_public_id=_OPERATOR,
                    exchange_order_id=_EX_ID,
                )
            )
            is None
        )
        assert (
            await repo.get_recovered_order_alert_recipient(
                RecoveredOrderRecipientScope(
                    client_order_id="cid-restart-1",
                    exchange="kraken",
                    mode="live",
                    instrument="BTC-EUR",
                    side="buy",
                    wallet_public_id=_WALLET,
                    operator_public_id=_OPERATOR,
                    exchange_order_id="   ",
                )
            )
            is None
        )

        executor.repository = None
        assert (
            await executor._resolve_recovered_alert_recipient(
                _db_order_row(), "cid-restart-1", _EX_ID, ExchangeEnum.KRAKEN
            )
            is None
        )

        stub_repo = MagicMock(spec=SQLAlchemyRepository)
        stub_repo.get_recovered_order_alert_recipient = AsyncMock(return_value="  ")
        executor.repository = stub_repo
        assert (
            await executor._resolve_recovered_alert_recipient(
                _db_order_row(), "cid-restart-1", _EX_ID, ExchangeEnum.KRAKEN
            )
            is None
        )
    finally:
        await repo.engine.dispose()


async def test_historical_null_plan_order_still_restores_recipient(tmp_path: Path) -> None:
    """Restore recipient for a historical order row whose ``plan_public_id`` is ``None``.

    Given: A durable CREATE command linked to ``_PLAN`` and authored by ``_AUTHOR``,
        paired with a recovered ``OrderRow`` whose ``plan_public_id`` is ``None``.
    When: ``_resolve_recovered_alert_recipient`` runs.
    Then: ``_AUTHOR`` is restored because every present order and account field matches.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'null_plan.db'}")
    await repo.create_all()
    try:
        async with repo.session() as session:
            session.add(_create_command({"plan_public_id": _PLAN, "user_public_id": _AUTHOR}))
            await session.commit()

        executor, _, _ = _wire_recovery_executor(repo)
        resolved = await executor._resolve_recovered_alert_recipient(
            _db_order_row({"plan_public_id": None}), "cid-restart-1", _EX_ID, ExchangeEnum.KRAKEN
        )
        assert resolved == _AUTHOR
    finally:
        await repo.engine.dispose()


async def test_offline_full_fill_gap_and_unpublished_fill_replay_alert_restored_recipient(
    tmp_path: Path,
) -> None:
    """Attach recipient before recovery fill replay and offline full-fill gap reconciliation.

    Given: Two persisted live CREATE commands authored by ``_AUTHOR``: one whose order
        filled completely offline while the executor was down (``classification == "terminal"``),
        and one with an unpublished durable full ``fill_observed`` venue event.
    When: A restarted executor runs ``_recover_single_order`` for both orders.
    Then: Both paths emit ``ExecutionData(status=FILLED, user_public_id=_AUTHOR)`` before
        closing the pending entry, and ``OrderFillFullRule`` produces an alert for ``_AUTHOR``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'recovery_full_fills.db'}")
    await repo.create_all()
    try:
        shard = compute_shard_key(
            exchange=ExchangeEnum.KRAKEN,
            instrument="BTC-EUR",
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=_WALLET,
            strategy_tag=None,
        )
        async with repo.session() as session:
            session.add_all(
                [
                    Symbol(
                        public_id="0194f000-0000-7000-8000-000000002001",
                        native_symbol="BTC-EUR",
                        base="BTC",
                        quote="EUR",
                        asset_type="crypto",
                        created_at=_NOW,
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=1,
                    ),
                    Instrument(
                        public_id="0194f000-0000-7000-8000-000000003001",
                        symbol_public_id="0194f000-0000-7000-8000-000000002001",
                        exchange="kraken",
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=2,
                    ),
                    _create_command(
                        {
                            "public_id": _CMD_ID,
                            "client_order_id": "cid-gap-full",
                            "exchange_order_id": "ex-gap-full",
                            "user_public_id": _AUTHOR,
                        }
                    ),
                    _create_command(
                        {
                            "public_id": _CMD_ID_2,
                            "client_order_id": "cid-replay-full",
                            "exchange_order_id": "ex-replay-full",
                            "user_public_id": _AUTHOR,
                        }
                    ),
                    VenueEvent(
                        public_id="0194f000-0000-7000-8000-00000000e001",
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=2,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET,
                        command_public_id=_CMD_ID_2,
                        exchange="kraken",
                        instrument="BTC-EUR",
                        mode="live",
                        exchange_order_id="ex-replay-full",
                        client_order_id="cid-replay-full",
                        venue_client_id="cid-replay-full",
                        side="buy",
                        status="closed",
                        fill_price=100.0,
                        fill_size=1.0,
                        cum_fill_size=1.0,
                        fee=0.1,
                        fee_asset="EUR",
                        exec_id="ve-replay-full-1",
                        trade_id="ve-replay-full-1",
                        venue_timestamp=_NOW,
                        received_at=_NOW,
                    ),
                ]
            )
            await session.commit()

        executor, client, published = _wire_recovery_executor(repo)
        rule = OrderFillFullRule()

        gap_snap = ExchangeOrderSnapshot(
            id="ex-gap-full",
            client_order_id="cid-gap-full",
            symbol="BTC-EUR",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            price=100.0,
            status=ExchangeOrderStatusEnum.CLOSED,
            filled=1.0,
            remaining=0.0,
            fee=0.1,
            fee_currency="EUR",
            timestamp=_NOW.timestamp(),
        )
        client.get_order = AsyncMock(return_value=gap_snap)
        gap_row = _db_order_row(
            {"client_order_id": "cid-gap-full", "exchange_order_id": "ex-gap-full"}
        )
        assert await executor._recover_single_order(gap_row, {}, ExchangeEnum.KRAKEN) is False
        gap_fills = [
            (topic, msg)
            for call in published.await_args_list
            for topic, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        assert len(gap_fills) == 1
        assert gap_fills[0][1].status == OrderStatusEnum.FILLED
        assert gap_fills[0][1].user_public_id == _AUTHOR
        gap_alerts = await rule.evaluate(
            gap_fills[0][0],
            gap_fills[0][1].publish_to(gap_fills[0][0]),
            repo,
            gap_fills[0][1].timestamp,
        )
        assert len(gap_alerts) == 1
        assert gap_alerts[0]["user_public_id"] == _AUTHOR
        assert gap_alerts[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID}"

        published.reset_mock()
        replay_row = _db_order_row(
            {
                "public_id": "0194f000-0000-7000-8000-000000005002",
                "client_order_id": "cid-replay-full",
                "exchange_order_id": "ex-replay-full",
            }
        )
        replay_snap = replace(
            gap_snap,
            id="ex-replay-full",
            client_order_id="cid-replay-full",
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.0,
            remaining=1.0,
        )
        assert (
            await executor._recover_single_order(
                replay_row, {"ex-replay-full": replay_snap}, ExchangeEnum.KRAKEN
            )
            is True
        )
        assert "cid-replay-full" not in executor.pending_orders
        replay_fills = [
            (topic, msg)
            for call in published.await_args_list
            for topic, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        assert len(replay_fills) == 1
        assert replay_fills[0][1].trade_id == "ve-replay-full-1"
        assert replay_fills[0][1].status == OrderStatusEnum.FILLED
        assert replay_fills[0][1].user_public_id == _AUTHOR
        replay_alerts = await rule.evaluate(
            replay_fills[0][0],
            replay_fills[0][1].publish_to(replay_fills[0][0]),
            repo,
            replay_fills[0][1].timestamp,
        )
        assert len(replay_alerts) == 1
        assert replay_alerts[0]["user_public_id"] == _AUTHOR
        assert replay_alerts[0]["dedup_key"] == f"order_fill_full.command.{_CMD_ID_2}"
    finally:
        await repo.engine.dispose()


async def test_restore_confirmed_terminal_attributes_replayed_fill_and_cancellation(
    tmp_path: Path,
) -> None:
    """Attach recipient before confirmed-terminal fill replay and cancellation publish.

    Given: A persisted live CREATE command authored by ``_AUTHOR``, an unpublished partial
        ``fill_observed`` venue event, and a durable ``order_terminal`` cancel event.
    When: A restarted executor runs ``_restore_confirmed_terminal``.
    Then: Both the replayed ``ExecutionData`` and the terminal ``OrderEventData(cancelled)``
        carry ``user_public_id == _AUTHOR`` before the pending entry is forgotten.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'restore_terminal.db'}")
    await repo.create_all()
    try:
        shard = compute_shard_key(
            exchange=ExchangeEnum.KRAKEN,
            instrument="BTC-EUR",
            mode=ExecutionModeEnum.LIVE,
            wallet_public_id=_WALLET,
            strategy_tag=None,
        )
        async with repo.session() as session:
            session.add_all(
                [
                    Symbol(
                        public_id="0194f000-0000-7000-8000-000000002001",
                        native_symbol="BTC-EUR",
                        base="BTC",
                        quote="EUR",
                        asset_type="crypto",
                        created_at=_NOW,
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=1,
                    ),
                    Instrument(
                        public_id="0194f000-0000-7000-8000-000000003001",
                        symbol_public_id="0194f000-0000-7000-8000-000000002001",
                        exchange="kraken",
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=2,
                    ),
                    _create_command(
                        {
                            "public_id": _CMD_ID,
                            "client_order_id": "cid-term-1",
                            "exchange_order_id": "ex-term-1",
                            "user_public_id": _AUTHOR,
                        }
                    ),
                    VenueEvent(
                        public_id="0194f000-0000-7000-8000-00000000e011",
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=2,
                        event_type="fill_observed",
                        shard_key=shard,
                        wallet_public_id=_WALLET,
                        command_public_id=_CMD_ID,
                        exchange="kraken",
                        instrument="BTC-EUR",
                        mode="live",
                        exchange_order_id="ex-term-1",
                        client_order_id="cid-term-1",
                        venue_client_id="cid-term-1",
                        side="buy",
                        status="open",
                        fill_price=100.0,
                        fill_size=0.4,
                        cum_fill_size=0.4,
                        fee=0.04,
                        fee_asset="EUR",
                        exec_id="ve-term-fill-1",
                        trade_id="ve-term-fill-1",
                        venue_timestamp=_NOW,
                        received_at=_NOW,
                    ),
                    VenueEvent(
                        public_id="0194f000-0000-7000-8000-00000000e012",
                        timestamp=_NOW,
                        known_to=KNOWN_TO_MAX,
                        session_id="prior-session",
                        sequence_id=3,
                        event_type="order_terminal",
                        shard_key=shard,
                        wallet_public_id=_WALLET,
                        command_public_id=_CMD_ID,
                        exchange="kraken",
                        instrument="BTC-EUR",
                        mode="live",
                        exchange_order_id="ex-term-1",
                        client_order_id="cid-term-1",
                        venue_client_id="cid-term-1",
                        side="buy",
                        status="canceled",
                        cum_fill_size=0.4,
                        venue_timestamp=_NOW,
                        received_at=_NOW,
                    ),
                ]
            )
            await session.commit()

        executor, client, published = _wire_recovery_executor(repo)
        client.get_order = AsyncMock(
            return_value=ExchangeOrderSnapshot(
                id="ex-term-1",
                client_order_id="cid-term-1",
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=100.0,
                status=ExchangeOrderStatusEnum.CANCELED,
                filled=0.4,
                remaining=0.6,
                timestamp=_NOW.timestamp(),
            )
        )
        term_row = _db_order_row(
            {"client_order_id": "cid-term-1", "exchange_order_id": "ex-term-1"}
        )
        assert await executor._restore_confirmed_terminal(term_row, ExchangeEnum.KRAKEN) is True
        assert "cid-term-1" not in executor.pending_orders

        fills = [
            msg
            for call in published.await_args_list
            for _, msg in [call.args]
            if isinstance(msg, ExecutionData)
        ]
        cancelled = [
            msg
            for call in published.await_args_list
            for _, msg in [call.args]
            if isinstance(msg, OrderEventData) and msg.event == "cancelled"
        ]
        assert len(fills) == 1
        assert fills[0].user_public_id == _AUTHOR
        assert len(cancelled) == 1
        assert cancelled[0].user_public_id == _AUTHOR
    finally:
        await repo.engine.dispose()
