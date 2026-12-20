"""Verify live fill booking and restart across a same-shard outbox expiry."""

import asyncio
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from tests.application.engine import test_order_resolution_live_fill_alias as fixtures
from tests.application.trade.test_outbox import _make_cmd_row

alias_repo = fixtures.alias_repo


@pytest.mark.parametrize("expire_sibling", [False, True], ids=["solo-fill", "same-shard-expiry"])
async def test_live_fill_and_checkpoint_survive_outbox_expiry(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    expire_sibling: bool,
) -> None:
    """Keep booking and recovery in step with the live and shadow quantities.

    Given: One durable Kraken fill and a paused alias lookup after ingress.
    When: The lookup resumes with or without a sibling outbox expiry on its shard.
    Then: Both positions and the checkpoint include the fill once, including after redelivery.
    """
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    (durable_fill,) = await alias_repo.get_venue_events_after(shard_key, 0)
    publication = fixtures.trader_fixtures.fill("E1")
    fill_paused = asyncio.Event()
    resume_fill = asyncio.Event()
    read_aliases = alias_repo.get_fill_venue_events_for_order_identity

    async def pause_lookup(
        client_order_id: str,
        wallet_public_id: str,
        mode: str,
        exchange: str,
        exchange_order_id: str | None,
    ) -> list[VenueEventRow]:
        """Pause intake before its real durable alias query."""
        fill_paused.set()
        await resume_fill.wait()
        return await read_aliases(
            client_order_id, wallet_public_id, mode, exchange, exchange_order_id
        )

    with monkeypatch.context() as scoped:
        scoped.setattr(alias_repo, "get_fill_venue_events_for_order_identity", pause_lookup)
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(coord._handle_execution_fill(fixtures._TOPIC, publication))
            await fill_paused.wait()
            if expire_sibling:
                expired = _make_cmd_row("cmd-exp")
                expired.update(
                    status="expired",
                    client_order_id="cid-exp",
                    shard_key=shard_key,
                    instrument="BTC-USD",
                    exchange="kraken",
                    mode="live",
                    wallet_public_id=fixtures.WALLET,
                )
                await coord._on_command_expired(expired)
            resume_fill.set()

    assert live.position_qty == 1.0
    guard = fixtures.trader_fixtures.guard_of(coord)
    assert await guard.booked_exec_keys(fixtures._KEY) == {"E1"}
    checkpoint = await alias_repo.get_checkpoint(shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == durable_fill["id"]
    assert (
        coord.trade_service.get_position(shard_key).position_qty,
        checkpoint["position_qty"],
    ) == (
        1.0,
        1.0,
    )

    restored, restored_engine = fixtures._wire_live_handler(monkeypatch, alias_repo)
    delta = await restored._load_checkpoint_delta_events(checkpoint, shard_key)
    assert delta == []
    restored._restore_trade_service_from_checkpoint(checkpoint, shard_key, delta)
    restored._restore_engine_from_shard(restored_engine, shard_key, restored_engine.instrument)
    await restored._handle_execution_fill(fixtures._TOPIC, fixtures.trader_fixtures.fill("T1"))

    assert restored_engine.position_qty == 1.0
    assert restored.trade_service.get_position(shard_key).position_qty == 1.0
    assert await fixtures.trader_fixtures.guard_of(restored).booked_exec_keys(fixtures._KEY) == {
        "E1"
    }
