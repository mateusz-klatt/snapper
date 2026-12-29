"""End-to-end regressions for rejection alert reasons from PaperOrderExecutor (#1244)."""

from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import select

from snapper.application.notify.rules.order_rejected import OrderRejectedRule
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderType
from snapper.core.types import OrderTypeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.i18n.catalog import resolve_alert_strings
from snapper.infrastructure.exchanges.errors import PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE
from snapper.infrastructure.exchanges.implementations.paper import PaperExchangeClient
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderRequestData

_NOW = datetime(2026, 12, 29, 4, 30, tzinfo=UTC)
_WALLET = "0194f000-0000-7000-8000-000000001001"
_USER = "0194f000-0000-7000-8000-00000000a001"


def _stop_order_request(order_type: OrderType) -> OrderRequestData:
    """Build a paper stop order command carrying a recipient user.

    Args:
        order_type: Order type to submit through ``PaperOrderExecutor``.

    Returns:
        Complete :class:`OrderRequestData` for ``BTC-USD`` on ``paper``.
    """
    return OrderRequestData(
        session_id="rest-s1",
        sequence_id=1,
        public_id="0194f000-0000-7000-8000-000000009001",
        timestamp=_NOW,
        strategy_id="manual",
        exchange=ExchangeEnum.PAPER,
        instrument="BTC-USD",
        mode=ExecutionModeEnum.PAPER,
        side=TradeSideEnum.SELL,
        order_type=order_type,
        quantity=0.25,
        price=50000.0 if order_type == OrderTypeEnum.STOP_LIMIT else None,
        stop_price=49500.0,
        client_order_id=f"paper-{order_type}-1",
        wallet_public_id=_WALLET,
        user_public_id=_USER,
    )


async def _seed_create_command(repo: SQLAlchemyRepository, request: OrderRequestData) -> None:
    """Persist the durable CREATE TradeCommand matching ``request``.

    Args:
        repo: Real SQLite repository under test.
        request: Outbound order request payload dispatched to the executor.
    """
    async with repo.session() as session:
        session.add(
            TradeCommand(
                public_id="0194f000-0000-7000-8000-00000000c001",
                timestamp=request.timestamp,
                known_to=KNOWN_TO_MAX,
                session_id=request.session_id,
                sequence_id=request.sequence_id,
                command_type="create",
                shard_key="paper:BTC-USD:paper",
                exchange=request.exchange,
                instrument=request.instrument,
                mode=request.mode,
                strategy_id=request.strategy_id,
                client_order_id=request.client_order_id,
                venue_client_id=request.client_order_id,
                side=request.side,
                order_type=request.order_type,
                quantity=request.quantity,
                price=request.price,
                stop_price=request.stop_price,
                status=TradeCommandStatusEnum.CREATED,
                created_at=request.timestamp,
                wallet_public_id=request.wallet_public_id,
                user_public_id=request.user_public_id,
            )
        )
        await session.commit()


@pytest.mark.parametrize(
    "order_type",
    [OrderTypeEnum.STOP, OrderTypeEnum.STOP_LIMIT],
)
async def test_paper_stop_rejection_carries_stored_reason_into_alert(
    tmp_path: Path,
    order_type: OrderType,
) -> None:
    """Propagate the fixed paper-stop refusal reason from executor publish to alert localization.

    Given: A ``PaperOrderExecutor`` backed by a real ``PaperExchangeClient`` and
        SQLite repository receiving a ``stop`` or ``stop_limit`` command via
        ``_handle_submit_command``.
    When: The paper client rejects the unsupported stop order and the captured
        ``orders.events.paper.BTC-USD.rejected`` payload is evaluated by
        ``OrderRejectedRule``.
    Then: The persisted ``order_rejected`` venue event error, published
        ``OrderData.reason``, ``body_loc_args[3]``, and localized English and
        Polish alert bodies all carry ``PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE``.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / f'paper_{order_type}.db'}")
    await repo.create_all()
    try:
        executor = PaperOrderExecutor(wallet_public_id=_WALLET)
        published: list[tuple[str, OrderData]] = []
        publisher = AsyncMock()

        async def capture_send(topic: str, data: OrderData) -> None:
            """Record each published order status topic and payload."""
            published.append((topic, data))

        publisher.send = AsyncMock(side_effect=capture_send)
        executor.repository = repo
        executor.msg_publisher = publisher
        executor.running = True

        async with PaperExchangeClient(repository=repo, fill_delay=0) as client:
            client.set_tracker(SequenceTracker())
            executor.exchange_client = client
            request = _stop_order_request(order_type)
            await _seed_create_command(repo, request)
            await executor._handle_submit_command(request.to_json(), ExchangeEnum.PAPER, "BTC-USD")

        rejected = [(topic, data) for topic, data in published if topic.endswith(".rejected")]
        assert len(rejected) == 1
        rejected_topic, rejected_event = rejected[0]
        assert rejected_topic == "orders.events.paper.BTC-USD.rejected"
        assert rejected_event.reason == PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE

        async with repo.session() as session:
            stored = (
                await session.execute(
                    select(VenueEvent).where(VenueEvent.event_type == "order_rejected")
                )
            ).scalar_one()
        assert stored.error == PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE

        rows = await OrderRejectedRule().evaluate(
            rejected_topic,
            rejected_event.to_json().encode("utf-8"),
            repo,
            _NOW,
        )
        assert len(rows) == 1
        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["body_loc_args"] == [
            "SELL",
            "0.25",
            "BTC-USD",
            PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE,
        ]
        en_title, en_body = resolve_alert_strings(
            payload=payload,
            fallback_title=rows[0]["title"],
            fallback_body=rows[0]["body"],
            user_language="en",
        )
        pl_title, pl_body = resolve_alert_strings(
            payload=payload,
            fallback_title=rows[0]["title"],
            fallback_body=rows[0]["body"],
            user_language="pl",
        )
        assert en_title == "Order rejected"
        assert en_body == f"SELL 0.25 BTC-USD rejected: {PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE}"
        assert pl_title != en_title
        assert PAPER_STOP_ORDER_UNSUPPORTED_MESSAGE in pl_body
        assert "nieznana przyczyna" not in pl_body.lower()
    finally:
        await repo.engine.dispose()


async def test_non_public_submit_exception_keeps_alert_reason_private_with_fallback(
    tmp_path: Path,
) -> None:
    """Keep arbitrary internal exception text off wire events and preserve localized fallback.

    Given: A ``PaperOrderExecutor`` backed by SQLite whose client raises an
        arbitrary ``RuntimeError`` containing sensitive internal text.
    When: The executor handles the submit failure and ``OrderRejectedRule``
        evaluates the emitted rejected event.
    Then: ``OrderData.reason`` remains ``None``, the internal text never appears
        in the alert payload, and English/Polish localization keeps the
        ``unknown reason`` fallback.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'paper_private.db'}")
    await repo.create_all()
    try:
        executor = PaperOrderExecutor(wallet_public_id=_WALLET)
        published: list[tuple[str, OrderData]] = []
        publisher = AsyncMock()

        async def capture_send(topic: str, data: OrderData) -> None:
            """Record each published order status topic and payload."""
            published.append((topic, data))

        publisher.send = AsyncMock(side_effect=capture_send)
        executor.repository = repo
        executor.msg_publisher = publisher
        executor.running = True

        client = MagicMock(spec=PaperExchangeClient)
        client.create_order = AsyncMock(side_effect=RuntimeError("internal-secret-token-xyz"))
        executor.exchange_client = client

        request = _stop_order_request(OrderTypeEnum.LIMIT)
        await _seed_create_command(repo, request)
        await executor._handle_submit_command(request.to_json(), ExchangeEnum.PAPER, "BTC-USD")

        rejected = [(topic, data) for topic, data in published if topic.endswith(".rejected")]
        assert len(rejected) == 1
        rejected_topic, rejected_event = rejected[0]
        assert rejected_event.reason is None
        assert rejected_event.error is None

        rows = await OrderRejectedRule().evaluate(
            rejected_topic,
            rejected_event.to_json().encode("utf-8"),
            repo,
            _NOW,
        )
        assert len(rows) == 1
        payload = rows[0]["payload"]
        assert payload is not None
        assert "internal-secret-token-xyz" not in rows[0]["body"]
        assert payload["body_loc_args"] == ["SELL", "0.25", "BTC-USD", "unknown reason"]
        _, pl_body = resolve_alert_strings(
            payload=payload,
            fallback_title=rows[0]["title"],
            fallback_body=rows[0]["body"],
            user_language="pl",
        )
        assert "internal-secret-token-xyz" not in pl_body
        assert "nieznana przyczyna" in pl_body.lower()
    finally:
        await repo.engine.dispose()
