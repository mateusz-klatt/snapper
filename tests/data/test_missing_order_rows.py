"""Tests for missing-order-row and checkpoint watermark queries."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock

import pytest

from snapper.core.types import AssetTypeEnum
from snapper.data.missing_order_rows import CheckpointFillWatermark
from snapper.data.missing_order_rows import get_checkpoint_fill_watermark
from snapper.data.missing_order_rows import get_commands_missing_order_row
from snapper.data.missing_order_rows import is_fill_booked_by_checkpoint
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import OrderBookedFill
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from tests.helpers.cancel_target_repair import CREATED_AT
from tests.helpers.cancel_target_repair import INSTRUMENT_PUBLIC_ID
from tests.helpers.cancel_target_repair import KRAKEN_SHARD
from tests.helpers.cancel_target_repair import OTHER_WALLET
from tests.helpers.cancel_target_repair import SESSION
from tests.helpers.cancel_target_repair import WALLET
from tests.helpers.cancel_target_repair import sqlite_repository

_SYMBOL_PUBLIC_ID = "00000000-0000-7000-8000-0000000000b1"
_OTHER_SYMBOL_PUBLIC_ID = "00000000-0000-7000-8000-0000000000b2"
_OTHER_INSTRUMENT_PUBLIC_ID = "00000000-0000-7000-8000-0000000000c2"


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty SQLite repository owned by one test."""
    async with sqlite_repository(tmp_path / "missing_order_rows.db") as created:
        yield created


async def _add_all(repository: SQLAlchemyRepository, rows: list[Any]) -> None:
    """Persist ORM rows in a single transaction."""
    async with repository.session() as session:
        session.add_all(rows)
        await session.commit()


def _symbol(
    public_id: str = _SYMBOL_PUBLIC_ID,
    native_symbol: str = "XRP-EUR",
    base: str = "XRP",
    quote: str = "EUR",
) -> Symbol:
    """Build an active Symbol row."""
    return Symbol(
        public_id=public_id,
        session_id=SESSION,
        sequence_id=1,
        timestamp=CREATED_AT,
        known_to=KNOWN_TO_MAX,
        native_symbol=native_symbol,
        base=base,
        quote=quote,
        asset_type=AssetTypeEnum.CRYPTO,
        created_at=CREATED_AT,
    )


def _instrument(
    public_id: str = INSTRUMENT_PUBLIC_ID,
    symbol_public_id: str = _SYMBOL_PUBLIC_ID,
    exchange: str = "kraken",
) -> Instrument:
    """Build an active Instrument row."""
    return Instrument(
        public_id=public_id,
        session_id=SESSION,
        sequence_id=1,
        timestamp=CREATED_AT,
        known_to=KNOWN_TO_MAX,
        symbol_public_id=symbol_public_id,
        exchange=exchange,
    )


def _cmd(
    public_id: str,
    client_order_id: str,
    *,
    status: str = "accepted",
    exchange_order_id: str | None = None,
    **overrides: Any,
) -> TradeCommand:
    """Build an active TradeCommand row."""
    created_at: datetime = overrides.pop("created_at", CREATED_AT)
    defaults: dict[str, Any] = {
        "public_id": public_id,
        "session_id": SESSION,
        "sequence_id": 1,
        "timestamp": created_at,
        "known_to": KNOWN_TO_MAX,
        "command_type": "create",
        "shard_key": KRAKEN_SHARD,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "instrument": "XRP-EUR",
        "mode": "live",
        "strategy_id": "manual",
        "client_order_id": client_order_id,
        "venue_client_id": client_order_id,
        "exchange_order_id": exchange_order_id,
        "side": "buy",
        "order_type": "limit",
        "quantity": 5.0,
        "price": 0.5,
        "status": status,
        "created_at": created_at,
    }
    defaults.update(overrides)
    return TradeCommand(**defaults)


def _order(
    public_id: str,
    client_order_id: str,
    *,
    instrument_public_id: str = INSTRUMENT_PUBLIC_ID,
    known_to: datetime = KNOWN_TO_MAX,
    **overrides: Any,
) -> Order:
    """Build an Order row."""
    defaults: dict[str, Any] = {
        "public_id": public_id,
        "session_id": SESSION,
        "sequence_id": 1,
        "timestamp": CREATED_AT,
        "known_to": known_to,
        "instrument_public_id": instrument_public_id,
        "mode": "live",
        "wallet_public_id": WALLET,
        "client_order_id": client_order_id,
        "exchange_order_id": "OX-1",
        "created_at": CREATED_AT,
        "side": "buy",
        "order_type": "limit",
        "price": 0.5,
        "size": 5.0,
        "status": "open",
    }
    defaults.update(overrides)
    return Order(**defaults)


def _event(
    client_order_id: str,
    *,
    event_type: str = "order_accepted",
    exchange_order_id: str | None = "OX-EV-1",
    **overrides: Any,
) -> VenueEvent:
    """Build an active VenueEvent row."""
    received_at: datetime = overrides.pop("received_at", CREATED_AT)
    defaults: dict[str, Any] = {
        "session_id": SESSION,
        "sequence_id": 1,
        "timestamp": received_at,
        "known_to": KNOWN_TO_MAX,
        "event_type": event_type,
        "shard_key": KRAKEN_SHARD,
        "wallet_public_id": WALLET,
        "command_public_id": None,
        "exchange": "kraken",
        "instrument": "XRP-EUR",
        "mode": "live",
        "exchange_order_id": exchange_order_id,
        "client_order_id": client_order_id,
        "side": "buy",
        "received_at": received_at,
        "liquidity_role": "unknown",
    }
    defaults.update(overrides)
    return VenueEvent(**defaults)


def _booked_fill(
    client_order_id: str,
    exec_key: str,
    *,
    wallet_public_id: str = WALLET,
    exchange: str = "kraken",
) -> OrderBookedFill:
    """Build an OrderBookedFill row for exact booked-identity tests."""
    return OrderBookedFill(
        wallet_public_id=wallet_public_id,
        exchange=exchange,
        client_order_id=client_order_id,
        exec_key=exec_key,
        quantity=1.0,
        shard_key=KRAKEN_SHARD,
        booked_at=CREATED_AT,
    )


def test_is_fill_booked_by_checkpoint_matches_exact_aliases_only() -> None:
    """Booked check matches only exact fill aliases and never event-id ordering.

    Given: An order watermark holding Order B's booked execution key (and a
        trade-id alias for Order A's second fill), plus an unbooked earlier fill
        on Order A with a lower event ID.
    When: Events are evaluated through is_fill_booked_by_checkpoint.
    Then: The unbooked earlier fill on Order A returns False (preventing fill
        loss after another order advances the shard watermark), while exact
        exec_id and trade_id alias matches return True.
    """
    watermark = CheckpointFillWatermark(
        booked_exec_keys=frozenset({"exec-order-b", "trade-a2"}),
    )
    unbooked_order_a = cast(
        VenueEventRow,
        {
            "id": 100,
            "exec_id": "exec-order-a",
            "trade_id": "trade-a1",
            "client_order_id": "cid-a",
            "fill_size": 0.5,
            "fill_price": 100.0,
        },
    )
    booked_by_exec = cast(
        VenueEventRow,
        {
            "id": 105,
            "exec_id": "exec-order-b",
            "trade_id": None,
            "client_order_id": "cid-b",
            "fill_size": 0.5,
            "fill_price": 100.0,
        },
    )
    booked_by_trade = cast(
        VenueEventRow,
        {
            "id": 106,
            "exec_id": "exec-a2",
            "trade_id": "trade-a2",
            "client_order_id": "cid-a",
            "fill_size": 0.5,
            "fill_price": 100.0,
        },
    )
    idless_unbooked = cast(
        VenueEventRow,
        {
            "id": 107,
            "exec_id": None,
            "trade_id": None,
            "client_order_id": "cid-a",
            "fill_size": 0.5,
            "fill_price": 100.0,
        },
    )
    assert is_fill_booked_by_checkpoint(watermark, unbooked_order_a) is False
    assert is_fill_booked_by_checkpoint(watermark, booked_by_exec) is True
    assert is_fill_booked_by_checkpoint(watermark, booked_by_trade) is True
    assert is_fill_booked_by_checkpoint(watermark, idless_unbooked) is False


@pytest.mark.asyncio
async def test_get_checkpoint_fill_watermark_scopes_to_exact_order(
    repository: SQLAlchemyRepository,
) -> None:
    """Watermark loader reads only order_booked_fills rows matching the exact order scope.

    Given: Booked fills for the target order, another order on the same shard,
        another wallet, and another exchange.
    When: get_checkpoint_fill_watermark runs for the target order.
    Then: Only the target order's exact execution keys are returned.
    """
    empty = await get_checkpoint_fill_watermark(
        repository,
        wallet_public_id=WALLET,
        exchange="kraken",
        client_order_id="cid-a",
    )
    assert empty == CheckpointFillWatermark(booked_exec_keys=frozenset())
    await _add_all(
        repository,
        [
            _booked_fill("cid-a", "exec-a1"),
            _booked_fill("cid-a", "exec-a2"),
            _booked_fill("cid-b", "exec-b1"),
            _booked_fill("cid-a", "exec-other-wallet", wallet_public_id=OTHER_WALLET),
            _booked_fill("cid-a", "exec-other-ex", exchange="coinbase"),
        ],
    )
    watermark = await get_checkpoint_fill_watermark(
        repository,
        wallet_public_id=WALLET,
        exchange="kraken",
        client_order_id="cid-a",
    )
    assert watermark == CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-a1", "exec-a2"}))


@pytest.mark.asyncio
async def test_get_commands_missing_order_row_filters_and_resolves_ids(
    repository: SQLAlchemyRepository,
) -> None:
    """Query finds missing-row commands, resolves venue IDs, and honors filters.

    Given: Commands with direct venue IDs, event-only evidence, matching active orders,
        closed or mismatched orders, ineligible statuses/types/scopes, and extra rows.
    When: Missing-order commands are queried with a limit.
    Then: Only eligible commands lacking matching active orders are returned in order,
        with newest matching venue order IDs resolved from resolving events.
    """
    t0 = CREATED_AT
    t1 = CREATED_AT + timedelta(seconds=10)
    t2 = CREATED_AT + timedelta(seconds=20)
    t3 = CREATED_AT + timedelta(seconds=30)
    cmd_direct = _cmd(
        "00000000-0000-7000-8000-000000000101",
        "cid-direct",
        status="accepted",
        exchange_order_id="OX-DIRECT",
        created_at=t0,
    )
    cmd_from_event = _cmd(
        "00000000-0000-7000-8000-000000000102",
        "cid-event",
        status="dispatched",
        exchange_order_id=None,
        created_at=t1,
    )
    cmd_closed_order = _cmd(
        "00000000-0000-7000-8000-000000000103",
        "cid-closed-order",
        status="filled",
        exchange_order_id="OX-CLOSED",
        created_at=t2,
    )
    cmd_wrong_inst_order = _cmd(
        "00000000-0000-7000-8000-000000000104",
        "cid-other-inst",
        status="partially_filled",
        exchange_order_id="OX-OTHER-INST",
        created_at=t3,
    )
    cmd_with_order = _cmd(
        "00000000-0000-7000-8000-000000000105",
        "cid-has-order",
        status="accepted",
        exchange_order_id="OX-OK",
    )
    cmd_no_evidence = _cmd(
        "00000000-0000-7000-8000-000000000106",
        "cid-no-evidence",
        status="dispatched",
        exchange_order_id=None,
    )
    cmd_wrong_status = _cmd(
        "00000000-0000-7000-8000-000000000107",
        "cid-created",
        status="created",
        exchange_order_id="OX-CREATED",
    )
    cmd_cancel = _cmd(
        "00000000-0000-7000-8000-000000000108",
        "cid-cancel",
        command_type="cancel",
        status="dispatched",
        exchange_order_id="OX-CANCEL",
    )
    cmd_other_wallet = _cmd(
        "00000000-0000-7000-8000-000000000109",
        "cid-other-wallet",
        wallet_public_id=OTHER_WALLET,
        exchange_order_id="OX-OW",
    )
    cmd_other_exchange = _cmd(
        "00000000-0000-7000-8000-000000000110",
        "cid-other-ex",
        exchange="coinbase",
        exchange_order_id="OX-OE",
    )
    await _add_all(
        repository,
        [
            _symbol(),
            _symbol(_OTHER_SYMBOL_PUBLIC_ID, "BTC-EUR", "BTC", "EUR"),
            _instrument(),
            _instrument(_OTHER_INSTRUMENT_PUBLIC_ID, _OTHER_SYMBOL_PUBLIC_ID),
            cmd_direct,
            cmd_from_event,
            cmd_closed_order,
            cmd_wrong_inst_order,
            cmd_with_order,
            cmd_no_evidence,
            cmd_wrong_status,
            cmd_cancel,
            cmd_other_wallet,
            cmd_other_exchange,
            _order("00000000-0000-7000-8000-000000000201", "cid-has-order"),
            _order(
                "00000000-0000-7000-8000-000000000202",
                "cid-closed-order",
                known_to=datetime(2026, 11, 10, tzinfo=UTC),
            ),
            _order(
                "00000000-0000-7000-8000-000000000203",
                "cid-other-inst",
                instrument_public_id=_OTHER_INSTRUMENT_PUBLIC_ID,
            ),
            _event(
                "cid-event",
                event_type="order_accepted",
                exchange_order_id="OX-OLD",
                command_public_id=cmd_from_event.public_id,
                received_at=t1,
            ),
            _event(
                "cid-event",
                event_type="fill_observed",
                exchange_order_id="OX-NEW",
                command_public_id=None,
                side=None,
                received_at=t1 + timedelta(seconds=1),
            ),
            _event(
                "cid-event",
                event_type="fill_observed",
                exchange_order_id="OX-WRONG-CMD",
                command_public_id="00000000-0000-7000-8000-000000000999",
                received_at=t1 + timedelta(seconds=2),
            ),
            _event(
                "cid-event",
                event_type="fill_observed",
                exchange_order_id="OX-WRONG-SIDE",
                side="sell",
                received_at=t1 + timedelta(seconds=3),
            ),
        ],
    )
    rows = await get_commands_missing_order_row(repository, "kraken", WALLET, limit=10)
    assert [(entry.command["client_order_id"], entry.exchange_order_id) for entry in rows] == [
        ("cid-direct", "OX-DIRECT"),
        ("cid-event", "OX-NEW"),
        ("cid-closed-order", "OX-CLOSED"),
        ("cid-other-inst", "OX-OTHER-INST"),
    ]
    limited = await get_commands_missing_order_row(repository, "kraken", WALLET, limit=2)
    assert [entry.command["client_order_id"] for entry in limited] == [
        "cid-direct",
        "cid-event",
    ]


@pytest.mark.asyncio
async def test_get_commands_missing_order_row_reselects_filled_command_with_open_order(
    repository: SQLAlchemyRepository,
) -> None:
    """A FILLED command whose active orders row is still open remains eligible for recovery.

    Given: Three active commands with active orders rows — a FILLED command with an open
        orders row, a FILLED command with a closed orders row, and an ACCEPTED command
        with an open orders row.
    When: get_commands_missing_order_row runs.
    Then: Only the FILLED command whose orders row is still open is returned.
    """
    await _add_all(
        repository,
        [
            _symbol(),
            _instrument(),
            _cmd(
                "00000000-0000-7000-8000-000000000301",
                "cid-filled-open",
                status="filled",
                exchange_order_id="OX-FILLED-OPEN",
            ),
            _cmd(
                "00000000-0000-7000-8000-000000000302",
                "cid-filled-closed",
                status="filled",
                exchange_order_id="OX-FILLED-CLOSED",
            ),
            _cmd(
                "00000000-0000-7000-8000-000000000303",
                "cid-accepted-open",
                status="accepted",
                exchange_order_id="OX-ACCEPTED-OPEN",
            ),
            _order(
                "00000000-0000-7000-8000-000000000401",
                "cid-filled-open",
                status="open",
                exchange_order_id="OX-FILLED-OPEN",
            ),
            _order(
                "00000000-0000-7000-8000-000000000402",
                "cid-filled-closed",
                status="closed",
                exchange_order_id="OX-FILLED-CLOSED",
            ),
            _order(
                "00000000-0000-7000-8000-000000000403",
                "cid-accepted-open",
                status="open",
                exchange_order_id="OX-ACCEPTED-OPEN",
            ),
        ],
    )
    rows = await get_commands_missing_order_row(repository, "kraken", WALLET, limit=10)
    assert [(entry.command["client_order_id"], entry.exchange_order_id) for entry in rows] == [
        ("cid-filled-open", "OX-FILLED-OPEN"),
    ]


@pytest.mark.asyncio
async def test_missing_order_queries_fail_closed_without_session_factory() -> None:
    """Mock SQL repositories without a session_factory return empty results cleanly.

    Given: An AsyncMock repository spec lacking a concrete session_factory.
    When: get_checkpoint_fill_watermark and get_commands_missing_order_row are called.
    Then: Both return empty values without invoking unconfigured mock session coroutines.
    """
    mock_repo = AsyncMock(spec=SQLAlchemyRepository)
    assert await get_checkpoint_fill_watermark(
        mock_repo,
        wallet_public_id=WALLET,
        exchange="kraken",
        client_order_id="cid-mock",
    ) == CheckpointFillWatermark(booked_exec_keys=frozenset())
    assert await get_commands_missing_order_row(mock_repo, "kraken", WALLET) == []
