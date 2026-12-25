"""Tests for missing-order-row and checkpoint watermark queries."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from typing import cast

import pytest

from snapper.core.types import AssetTypeEnum
from snapper.data.missing_order_rows import CheckpointFillWatermark
from snapper.data.missing_order_rows import get_checkpoint_fill_watermark
from snapper.data.missing_order_rows import get_commands_missing_order_row
from snapper.data.missing_order_rows import is_fill_booked_by_checkpoint
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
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


def _checkpoint(
    seen_exec_ids: str | None,
    *,
    last_venue_event_id: int | None = 10,
    checkpoint_at: datetime = CREATED_AT,
    known_to: datetime = KNOWN_TO_MAX,
) -> TradeProjectionCheckpoint:
    """Build a TradeProjectionCheckpoint row."""
    return TradeProjectionCheckpoint(
        session_id=SESSION,
        sequence_id=1,
        timestamp=checkpoint_at,
        known_to=known_to,
        shard_key=KRAKEN_SHARD,
        wallet_public_id=WALLET,
        cash=0.0,
        peak_equity=0.0,
        last_venue_event_id=last_venue_event_id,
        seen_exec_ids=seen_exec_ids,
        checkpoint_at=checkpoint_at,
    )


def test_is_fill_booked_by_checkpoint_matches_event_id_or_exec_id() -> None:
    """Booked check matches either the event-id ceiling or seen exec IDs.

    Given: A checkpoint watermark with a venue event ID ceiling and seen exec IDs.
    When: Events before, at, and after the ceiling are checked with varying exec IDs.
    Then: Only events at or below the ceiling or carrying a seen exec ID return True.
    """
    watermark = CheckpointFillWatermark(
        last_venue_event_id=10,
        seen_exec_ids=frozenset({"exec-seen"}),
    )
    assert (
        is_fill_booked_by_checkpoint(
            watermark, cast(VenueEventRow, {"id": 10, "exec_id": "exec-new"})
        )
        is True
    )
    assert (
        is_fill_booked_by_checkpoint(
            watermark, cast(VenueEventRow, {"id": 11, "exec_id": "exec-seen"})
        )
        is True
    )
    assert (
        is_fill_booked_by_checkpoint(
            watermark, cast(VenueEventRow, {"id": 11, "exec_id": "exec-new"})
        )
        is False
    )
    empty_wm = CheckpointFillWatermark(last_venue_event_id=None, seen_exec_ids=frozenset())
    assert (
        is_fill_booked_by_checkpoint(empty_wm, cast(VenueEventRow, {"id": 1, "exec_id": None}))
        is False
    )


@pytest.mark.asyncio
async def test_get_checkpoint_fill_watermark_returns_newest_active_row(
    repository: SQLAlchemyRepository,
) -> None:
    """Watermark loader reads the newest active checkpoint for the shard.

    Given: A closed older checkpoint and an active newer checkpoint with seen exec IDs.
    When: The checkpoint fill watermark is queried.
    Then: The active checkpoint's ceiling and exec IDs are returned.
    """
    assert await get_checkpoint_fill_watermark(repository, KRAKEN_SHARD) is None
    await _add_all(
        repository,
        [
            _checkpoint(
                '["exec-old"]',
                last_venue_event_id=5,
                checkpoint_at=CREATED_AT,
                known_to=CREATED_AT + timedelta(minutes=1),
            ),
            _checkpoint(
                '["exec-a", "exec-b"]',
                last_venue_event_id=42,
                checkpoint_at=CREATED_AT + timedelta(minutes=2),
            ),
        ],
    )
    watermark = await get_checkpoint_fill_watermark(repository, KRAKEN_SHARD)
    assert watermark == CheckpointFillWatermark(
        last_venue_event_id=42,
        seen_exec_ids=frozenset({"exec-a", "exec-b"}),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_seen",
    ["{not-json", '{"exec": 1}', "[1, 2]"],
    ids=["invalid-json", "non-list", "non-string-item"],
)
async def test_get_checkpoint_fill_watermark_fails_closed_on_malformed_json(
    repository: SQLAlchemyRepository, raw_seen: str
) -> None:
    """Malformed seen_exec_ids fails closed by returning None.

    Given: An active checkpoint whose seen_exec_ids payload is invalid.
    When: The checkpoint fill watermark is queried.
    Then: None is returned so recovery does not treat unverified fills as booked.
    """
    await _add_all(repository, [_checkpoint(raw_seen, last_venue_event_id=7)])
    assert await get_checkpoint_fill_watermark(repository, KRAKEN_SHARD) is None


@pytest.mark.asyncio
async def test_get_checkpoint_fill_watermark_treats_empty_seen_as_empty_set(
    repository: SQLAlchemyRepository,
) -> None:
    """Empty seen_exec_ids string decodes to an empty frozenset.

    Given: An active checkpoint with an empty seen_exec_ids string.
    When: The checkpoint fill watermark is queried.
    Then: A watermark with an empty seen_exec_ids set is returned.
    """
    await _add_all(repository, [_checkpoint("", last_venue_event_id=3)])
    watermark = await get_checkpoint_fill_watermark(repository, KRAKEN_SHARD)
    assert watermark == CheckpointFillWatermark(last_venue_event_id=3, seen_exec_ids=frozenset())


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
