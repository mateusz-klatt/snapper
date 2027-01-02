"""Enforce the live halt against the venue's own list of open orders."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
import requests
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_halt_venue
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import unresolved_halt_orders
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_venue import LiveHaltVenueGuard
from snapper.core.json_types import JsonObject
from snapper.data.live_halt_inventory import HaltInventoryReceipt
from snapper.data.live_halt_inventory import decode_halt_inventory_receipt
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import OrderNotFoundError
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations import walutomat as walutomat_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _snapshot(client_id: str | None, status: ExchangeOrderStatusEnum) -> ExchangeOrderSnapshot:
    """Build the venue's view of one order."""
    return ExchangeOrderSnapshot(
        id=f"venue-{client_id}",
        client_order_id=client_id,
        symbol=HALT_MARKET,
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=100.0,
        status=status,
        filled=0.0,
        remaining=1.0,
        timestamp=0.0,
    )


def _venue(
    repository: SQLAlchemyRepository, *open_ids: str | None
) -> tuple[LiveHaltVenueGuard, MagicMock]:
    """Bind a guard to a venue double that lists the given orders as open."""
    client = MagicMock(spec=ExchangeClientBase)
    client.get_orders = AsyncMock(
        return_value=[_snapshot(i, ExchangeOrderStatusEnum.OPEN) for i in open_ids]
    )
    client.cancel_order = AsyncMock(
        return_value=_snapshot("done", ExchangeOrderStatusEnum.CANCELED)
    )
    guard = LiveHaltVenueGuard(repository, client, "kraken", HALT_WALLET, SequenceTracker())
    return guard, client


def _walutomat_venue(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> tuple[LiveHaltVenueGuard, WalutomatExchangeClient, AsyncMock]:
    """Use the real active-order pager with synthetic venue responses."""
    client = WalutomatExchangeClient()
    cancel = AsyncMock(return_value=_snapshot("done", ExchangeOrderStatusEnum.CANCELED))
    monkeypatch.setattr(walutomat_module, "_ACTIVE_ORDER_PAGE_SIZE", 3)
    monkeypatch.setattr(client, "_require_authenticated", MagicMock())
    monkeypatch.setattr(client, "cancel_order", cancel)
    guard = LiveHaltVenueGuard(repository, client, "walutomat", HALT_WALLET, SequenceTracker())
    return guard, client, cancel


def _walutomat_order(order_id: str, minute: int, status: str = "ACTIVE") -> JsonObject:
    """Build a synthetic order in a known submit-time group."""
    return {
        "orderId": order_id,
        "submitId": f"submit-{order_id}",
        "submitTs": f"2026-12-28T11:{minute:02d}:00Z",
        "currencyPair": "USDPLN",
        "buySell": "BUY",
        "limitPrice": "4.2",
        "volume": "1.0",
        "status": status,
        "boughtAmount": "0",
    }


async def _venue_inventory_audits(
    repository: SQLAlchemyRepository, episode_id: str
) -> list[Control]:
    """Read target and completion evidence for one inventory episode."""
    async with repository.session() as session:
        return list(
            await session.scalars(
                select(Control)
                .where(
                    Control.client_public_id == episode_id,
                    Control.message_type.in_(("live-halt-venue-cancel", "live-halt-inventory")),
                )
                .order_by(Control.id)
            )
        )


@pytest.mark.parametrize(
    ("wallet", "payload", "scope"),
    [
        (None, None, None),
        ("wallet", None, ("wallet", None, False)),
        ("wallet", "{", None),
        ("wallet", "[]", None),
        ("wallet", '{"wallet_public_id":"other","exchange":"kraken"}', None),
        ("wallet", '{"exchange":"kraken"}', None),
        ("wallet", '{"wallet_public_id":"wallet"}', ("wallet", None, False)),
        ("wallet", '{"wallet_public_id":"wallet","exchange":null}', None),
        ("wallet", '{"wallet_public_id":"wallet","exchange":"paper"}', None),
        ("wallet", '{"wallet_public_id":"wallet","exchange":"kraken_equities"}', None),
        (
            "wallet",
            '{"wallet_public_id":"wallet","exchange":"walutomat"}',
            ("wallet", "walutomat", False),
        ),
        (
            "wallet",
            (
                '{"episode_id":"episode","wallet_public_id":"wallet","exchange":"kraken",'
                '"inventory_scope":"wallet_venue"}'
            ),
            ("wallet", "kraken", True),
        ),
        ("wallet", '{"episode_id":"other","wallet_public_id":"wallet"}', None),
        ("wallet", '{"episode_id":null,"wallet_public_id":"wallet"}', None),
        (
            "wallet",
            (
                '{"episode_id":"other","wallet_public_id":"wallet","exchange":"kraken",'
                '"inventory_scope":"wallet_venue"}'
            ),
            None,
        ),
        ("wallet", '{"wallet_public_id":"wallet","inventory_scope":"wallet_venue"}', None),
        (
            "wallet",
            '{"wallet_public_id":"wallet","exchange":"kraken","inventory_scope":"wallet"}',
            None,
        ),
    ],
)
def test_decode_halt_inventory_receipt(
    wallet: str | None, payload: str | None, scope: tuple[str, str | None, bool] | None
) -> None:
    """Keep correctly bound historical and venue-specific receipts.

    Given: Legacy, current and malformed inventory evidence from the audit log.
    When: The receipt decoder resolves its scope.
    Then: The receipt retains its real scope or is rejected as unsupported evidence.
    """
    expected = None if scope is None else HaltInventoryReceipt(*scope)
    assert decode_halt_inventory_receipt(wallet, payload, episode_id="episode") == expected


async def test_completed_inventory_receipts_are_idempotent_per_venue(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Record both venues exactly once despite legacy evidence and concurrent scans.

    Given: A stop with historical receipts and a conflicting same-venue receipt.
    When: Guards scan the same venue concurrently and the second venue separately.
    Then: Each new venue has one marked receipt and the historical evidence stays intact.
    """
    episode = (await stop(halt_repo)).state.episode_id
    assert episode
    async with halt_repo.session() as session:
        write = HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker())
        audit_live_halt(
            session,
            "live-halt-inventory",
            {"episode_id": episode, "wallet_public_id": HALT_WALLET},
            write,
        )
        audit_live_halt(
            session,
            "live-halt-inventory",
            {"episode_id": episode, "wallet_public_id": HALT_WALLET, "exchange": "walutomat"},
            write,
        )
        audit_live_halt(
            session,
            "live-halt-inventory",
            {
                "episode_id": episode,
                "wallet_public_id": HALT_WALLET,
                "exchange": "kraken",
                "error": "read failed",
            },
            write,
        )
        session.add(
            Control(
                transport="system",
                direction="inbound",
                message_type="live-halt-inventory",
                outcome="ok",
                detail=HALT_WALLET,
                payload=json.dumps(
                    {
                        "episode_id": str(uuid7()),
                        "wallet_public_id": HALT_WALLET,
                        "exchange": "kraken",
                        "inventory_scope": "wallet_venue",
                    }
                ),
                client_public_id=episode,
                session_id=write.tracker.session_id,
                sequence_id=write.tracker.next_sequence("live_halt.control"),
                timestamp=write.now,
            )
        )
        await session.commit()

    spot, client = _venue(halt_repo)
    concurrent_scans = asyncio.Barrier(2)

    async def open_orders(*, status: ExchangeOrderStatusEnum) -> list[ExchangeOrderSnapshot]:
        assert status == ExchangeOrderStatusEnum.OPEN
        await concurrent_scans.wait()
        return []

    client.get_orders.side_effect = open_orders
    await asyncio.gather(spot.enforce(), replace(spot, tracker=SequenceTracker()).enforce())
    client.get_orders.side_effect = None
    await spot.enforce()
    futures = replace(spot, exchange="kraken_futures", tracker=SequenceTracker())
    await futures.enforce()
    await futures.enforce()
    await replace(spot, exchange="walutomat", tracker=SequenceTracker()).enforce()

    audits = await _venue_inventory_audits(halt_repo, episode)
    assert [
        decode_halt_inventory_receipt(row.detail, row.payload, episode_id=episode)
        for row in audits
        if row.outcome == "ok"
    ] == [
        HaltInventoryReceipt(HALT_WALLET, None, False),
        HaltInventoryReceipt(HALT_WALLET, "walutomat", False),
        None,
        HaltInventoryReceipt(HALT_WALLET, "kraken", True),
        HaltInventoryReceipt(HALT_WALLET, "kraken_futures", True),
    ]


async def _age(repository: SQLAlchemyRepository, minutes: int) -> None:
    """Move the stop and its cancels into the past."""
    past = datetime.now(UTC) - timedelta(minutes=minutes)
    async with repository.session() as session:
        await session.execute(
            update(LiveHaltLatch).where(LiveHaltLatch.state == "latched").values(latched_at=past)
        )
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.command_type == "cancel")
            .values(timestamp=past, status="dispatched")
        )
        await session.commit()


async def test_released_latch_never_queries_or_cancels(halt_repo: SQLAlchemyRepository) -> None:
    """Stay out of the way while live trading is allowed.

    Given: A released latch and an open venue order.
    When: The guard runs.
    Then: It makes no venue call.
    """
    guard, client = _venue(halt_repo, "manual")
    await guard.enforce()
    client.get_orders.assert_not_awaited()
    client.cancel_order.assert_not_awaited()


async def test_orders_without_a_working_command_are_cancelled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Reach orders that the command sweep cannot see.

    Given: A stop, and open venue orders from a probe, without a client id, and
        from a command that already ended.
    When: The guard runs and one cancel fails.
    Then: Each is cancelled at the venue, and every answer is audited.
    """
    await add_rows(halt_repo, halt_order("ended", status="failed"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "probe", None, "ended")
    client.cancel_order.side_effect = [
        _snapshot("probe", ExchangeOrderStatusEnum.CANCELED),
        RuntimeError("venue down"),
        _snapshot("ended", ExchangeOrderStatusEnum.CANCELED),
    ]
    await guard.enforce()
    assert [call.args for call in client.cancel_order.await_args_list] == [
        ("venue-probe", HALT_MARKET),
        ("venue-None", HALT_MARKET),
        ("venue-ended", HALT_MARKET),
    ]
    async with halt_repo.session() as session:
        audits = (
            await session.scalars(
                select(Control)
                .where(Control.message_type == "live-halt-venue-cancel")
                .order_by(Control.id)
            )
        ).all()
    assert [row.outcome for row in audits] == ["ok", "error", "ok"]
    assert audits[1].detail == "RuntimeError: venue down"
    assert json.loads(audits[0].payload or "{}")["client_order_id"] == "probe"


@pytest.mark.parametrize("later_page_fails", [True, False])
async def test_walutomat_cancels_the_confirmed_prefix_before_the_next_page(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, later_page_fails: bool
) -> None:
    """Act on proven orders immediately and require exhaustion to use absence.

    Given: A full first page and a prior unresolved cancel missing from it.
    When: The next page fails or confirms the deferred time group.
    Then: The first open order is cancelled before reading the next page.
        Only a completed scan resolves the missing order and records completion.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    async with halt_repo.session() as session:
        audit_live_halt(
            session,
            "live-halt-venue-cancel",
            {
                "episode_id": state.episode_id,
                "exchange": "walutomat",
                "instrument": "USD-PLN",
                "exchange_order_id": "missing",
                "client_order_id": "submit-missing",
                "wallet_public_id": HALT_WALLET,
                "order_type": "limit",
                "reduce_only": False,
                "venue_status": None,
                "error": "TimeoutError: remote",
            },
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()
    guard, client, cancel = _walutomat_venue(halt_repo, monkeypatch)
    lookup = AsyncMock(
        return_value=replace(
            _snapshot("submit-missing", ExchangeOrderStatusEnum.CANCELED),
            id="missing",
            symbol="USD-PLN",
        )
    )
    monkeypatch.setattr(client, "get_order", lookup)

    async def read_page(_client: object, cursor: object | None) -> list[JsonObject]:
        if cursor is None:
            return [
                _walutomat_order("first", 3),
                _walutomat_order("closed", 2, "CLOSED"),
                _walutomat_order("deferred", 1),
            ]
        cancel.assert_awaited_once_with("first", "USD-PLN")
        if later_page_fails:
            raise TimeoutError("later page failed")
        return [_walutomat_order("deferred", 1), _walutomat_order("tied", 1)]

    monkeypatch.setattr(client, "_read_active_order_page", read_page)
    if later_page_fails:
        with pytest.raises(TimeoutError, match="later page failed"):
            await guard.enforce()
        lookup.assert_not_awaited()
        assert [call.args[0] for call in cancel.await_args_list] == ["first"]
    else:
        await guard.enforce()
        lookup.assert_awaited_once_with("missing", "USD-PLN")
        assert [call.args[0] for call in cancel.await_args_list] == ["first", "deferred", "tied"]

    audits = await _venue_inventory_audits(halt_repo, state.episode_id)
    assert audits[1].outcome == "ok"
    assert json.loads(audits[1].payload or "{}")["exchange_order_id"] == "first"
    assert sum(audit.message_type == "live-halt-inventory" for audit in audits) == (
        0 if later_page_fails else 1
    )
    async with halt_repo.session() as session:
        unresolved = await unresolved_halt_orders(session, state.episode_id, state.latched_at)
    assert unresolved == ([f"{HALT_WALLET}:walutomat:missing"] if later_page_fails else [])


@pytest.mark.parametrize("relatch", [False, True])
async def test_walutomat_scan_cannot_finish_the_episode_after_reset(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, relatch: bool
) -> None:
    """A reset between pages prevents further cancels and inventory completion.

    Given: A latched wallet with a confirmed order and an order deferred to a later page.
    When: An operator resets or replaces the episode while the next page is fetched.
    Then: The earlier cancel remains audited and the old scan cannot complete either episode.
    """
    await set_live_mode(halt_repo, "halted")
    episode = (await stop(halt_repo)).state.episode_id
    assert episode
    guard, client, cancel = _walutomat_venue(halt_repo, monkeypatch)

    async def read_page(_client: object, cursor: object | None) -> list[JsonObject]:
        if cursor is None:
            return [
                _walutomat_order("first", 3),
                _walutomat_order("closed", 2, "CLOSED"),
                _walutomat_order("deferred", 1),
            ]
        async with halt_repo.session() as session:
            await reset_live_halt(session, "reviewed", OWNER_ACTOR, episode_id=episode)
            await session.commit()
        if relatch:
            assert (await stop(halt_repo)).state.episode_id != episode
        return [_walutomat_order("deferred", 1)]

    monkeypatch.setattr(client, "_read_active_order_page", read_page)
    await guard.enforce()

    cancel.assert_awaited_once_with("first", "USD-PLN")
    assert [row.message_type for row in await _venue_inventory_audits(halt_repo, episode)] == [
        "live-halt-venue-cancel"
    ]


async def test_interrupted_walutomat_enforcement_closes_the_scan(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close the paused pager when the guard is cancelled between reads.

    Given: A Walutomat pager paused after yielding a confirmed open order.
    When: Cancellation interrupts enforcement before the pager resumes.
    Then: The guard closes the pager and propagates the cancellation.
    """
    episode = (await stop(halt_repo)).state.episode_id
    assert episode
    guard, client, cancel = _walutomat_venue(halt_repo, monkeypatch)
    closed = asyncio.Event()

    async def active_orders() -> AsyncIterator[JsonObject]:
        try:
            yield _walutomat_order("open", 1)
        finally:
            closed.set()

    monkeypatch.setattr(client, "_confirmed_active_orders", active_orders)
    monkeypatch.setattr(
        LiveHaltVenueGuard, "_enforce_order", AsyncMock(side_effect=asyncio.CancelledError)
    )
    with pytest.raises(asyncio.CancelledError):
        await guard.enforce()

    assert closed.is_set()
    cancel.assert_not_awaited()
    assert await _venue_inventory_audits(halt_repo, episode) == []


async def test_admitted_reductions_and_other_wallets_are_left_alone(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Cancel nothing that the latch admitted or that another wallet owns.

    Given: A stop from five minutes ago, a reduction admitted since, and an open
        order that belongs to another wallet's command.
    When: The guard runs.
    Then: It cancels neither.
    """
    await stop(halt_repo)
    await _age(halt_repo, 5)
    foreign = halt_order("foreign")
    foreign.wallet_public_id = str(uuid7())
    await add_rows(halt_repo, halt_order("reduction", age=timedelta(0)), foreign)
    guard, client = _venue(halt_repo, "reduction", "foreign")
    await guard.enforce()
    client.cancel_order.assert_not_awaited()


async def test_reset_waits_for_an_unclaimed_order_on_the_wire(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Refuse a reset between venue order discovery and the cancel response.

    Given: A venue-only order and a committed stop.
    When: The executor stops before the cancellation returns.
    Then: Reset requires an explicit override and records the venue identity.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id
    guard, client = _venue(halt_repo, "manual")
    client.cancel_order.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await guard.enforce()
    async with halt_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(session, "review", OWNER_ACTOR, episode_id=state.episode_id)
    async with halt_repo.session() as session:
        await reset_live_halt(
            session,
            "review",
            OWNER_ACTOR,
            episode_id=state.episode_id,
            acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
        )
        await session.commit()
        payload = await session.scalar(
            select(Control.payload).where(Control.message_type == "live-halt-reset")
        )
    assert json.loads(payload or "{}")["unresolved_orders"] == [
        f"{HALT_WALLET}:kraken:venue-manual"
    ]


async def test_audit_failure_cannot_prevent_venue_cancel(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve the cancel even if its preliminary audit fails.

    Given: The pending-target write fails.
    When: The executor sees a venue order.
    Then: The cancel still goes to the venue.
    """
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "manual")
    monkeypatch.setattr(
        LiveHaltVenueGuard, "_record_target", AsyncMock(side_effect=[OSError, None])
    )
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("venue-manual", HALT_MARKET)


async def test_every_exposed_wallet_needs_its_own_completed_inventory(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """An empty inventory covers just the wallet that was queried.

    Given: Two non-flat live wallets and a stop.
    When: The first wallet is scanned twice and the second once.
    Then: The report becomes known only after both scans succeed.
    """
    await seed_position(halt_repo, 1)
    other = str(uuid7())
    async with halt_repo.session() as session:
        session.add(
            Position(
                wallet_public_id=other,
                instrument_public_id=HALT_INSTRUMENT,
                mode="live",
                quantity=2,
                realized_pnl=0,
                timestamp=datetime.now(UTC),
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()
    assert (await stop(halt_repo)).protection.protective_cancels_state == "pending"
    guard, _ = _venue(halt_repo)
    await guard.enforce()
    await guard.enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "pending"
    await replace(guard, wallet_public_id=other).enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "known"


async def test_protection_includes_confirmed_venue_only_cancels(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Include audited protective orders placed directly at the venue.

    Given: A stop and venue-only orders with different types and cancel outcomes.
    When: The guard sweeps the venue and the operator requests status.
    Then: Only confirmed protective cancels appear in the report.
    """
    state = (await stop(halt_repo)).state
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot(None, ExchangeOrderStatusEnum.OPEN), type=ExchangeOrderTypeEnum.STOP_LOSS
        ),
        replace(_snapshot("reduce", ExchangeOrderStatusEnum.OPEN), reduce_only=True),
        replace(_snapshot("refused", ExchangeOrderStatusEnum.OPEN), reduce_only=True),
        _snapshot("ordinary", ExchangeOrderStatusEnum.OPEN),
    ]
    client.cancel_order.side_effect = [
        _snapshot("done", status)
        for status in (
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.OPEN,
            ExchangeOrderStatusEnum.CANCELED,
        )
    ]
    await guard.enforce()
    async with halt_repo.session() as session:
        protection = (await live_halt_status(session)).protection
        assert state.episode_id and state.latched_at
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == [
            f"{HALT_WALLET}:kraken:venue-refused"
        ]
    assert protection.cancelled_protective_orders is not None
    assert {
        (order.client_order_id, order.exchange_order_id, order.order_type, order.reduce_only)
        for order in protection.cancelled_protective_orders
    } == {
        (None, "venue-None", "stop-loss", False),
        ("reduce", "venue-reduce", "limit", True),
    }


async def test_missing_venue_audit_details_remain_unknown(halt_repo: SQLAlchemyRepository) -> None:
    """Keep incomplete audit evidence visible as unknown.

    Given: An episode with a venue cancel audit that lacks order details.
    When: The operator requests status.
    Then: The protective cancel list is unknown.
    """
    stopped = await stop(halt_repo)
    async with halt_repo.session() as session:
        audit_live_halt(
            session,
            "live-halt-venue-cancel",
            {"episode_id": stopped.state.episode_id},
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()
        protection = (await live_halt_status(session)).protection
        assert stopped.state.episode_id and stopped.state.latched_at
        assert await unresolved_halt_orders(
            session, stopped.state.episode_id, stopped.state.latched_at
        ) == ["unknown-venue-order"]
    assert protection.protective_cancels_state == "unknown"
    assert protection.cancelled_protective_orders is None


async def test_unknown_cancel_outcome_is_settled_by_the_open_order(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Turn a sent cancel without an answer into a retry when the order is still open.

    Given: A sweep cancel that was sent and never answered.
    When: The guard sees the order open right away and again minutes later.
    Then: The fresh cancel is left alone, the old one fails with the evidence, and
        the next stop retries it.
    """
    await add_rows(halt_repo, halt_order("resting"), halt_order("other"))
    await stop(halt_repo)
    await _age(halt_repo, 0)
    guard, client = _venue(halt_repo, "resting")
    await guard.enforce()
    assert not await _failed(halt_repo)
    await _age(halt_repo, 2)
    await guard.enforce()
    assert await _failed(halt_repo) == {
        "resting": "venue still lists the order as open after the cancel"
    }
    client.cancel_order.assert_not_awaited()
    retried = {row.client_order_id: row.attempt for row in (await stop(halt_repo)).results}
    assert retried == {"resting": 2, "other": 1}


async def _failed(repository: SQLAlchemyRepository) -> dict[str, str | None]:
    """Return the orders whose cancel is recorded as failed."""
    async with repository.session() as session:
        report = await live_halt_status(session)
    return {row.client_order_id: row.cancel_error for row in report.failed}


async def test_stale_inventory_cannot_cancel_after_reset(halt_repo: SQLAlchemyRepository) -> None:
    """Invalidate a slow venue scan when the reviewed episode ends.

    Given: An executor waiting for the open orders response.
    When: An owner releases the halt and a new order appears before the response.
    Then: No cancel is authorized by the old episode.
    """
    await set_live_mode(halt_repo, "halted")
    episode = (await stop(halt_repo)).state.episode_id
    assert episode
    guard, client = _venue(halt_repo)

    async def inventory(*, status: ExchangeOrderStatusEnum) -> list[ExchangeOrderSnapshot]:
        async with halt_repo.session() as session:
            await reset_live_halt(session, "review", OWNER_ACTOR, episode_id=episode)
            await session.commit()
        return [_snapshot("new", status)]

    client.get_orders.side_effect = inventory
    await guard.enforce()
    client.cancel_order.assert_not_awaited()


async def test_inventory_identity_survives_missing_or_reused_client_id(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Prefer the actual venue order identity over an optional client id.

    Given: A working order with no client id on the venue and a second order reusing it.
    When: The inventory is checked.
    Then: The sweep owns the known order and the unexplained venue order is cancelled.
    """
    await add_rows(halt_repo, halt_order("known"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo)
    original = _snapshot("known", ExchangeOrderStatusEnum.OPEN)
    client.get_orders.return_value = [
        replace(original, client_order_id=None),
        replace(original, id="other"),
    ]
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("other", HALT_MARKET)


async def test_inventory_recovers_lost_ack(halt_repo: SQLAlchemyRepository) -> None:
    """Use the venue inventory to resolve an in-flight cancel.

    Given: A created order with no durable acknowledgement.
    When: The venue reports its actual order id.
    Then: The held cancel becomes dispatchable without waiting for another ack.
    """
    await add_rows(halt_repo, halt_order("lost", status="created"))
    await stop(halt_repo)
    guard, _ = _venue(halt_repo, "lost")
    await guard.enforce()
    async with halt_repo.session() as session:
        cancel = await session.scalar(
            select(TradeCommand).where(
                TradeCommand.command_type == "cancel", where_current_revision(TradeCommand.known_to)
            )
        )
        assert cancel and (cancel.status, cancel.exchange_order_id) == ("created", "venue-lost")


async def test_ambiguous_inventory_client_id_does_not_hide_orders(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep sweeping when multiple wallets used the same client id.

    Given: Two unrelated venue orders with the same client id on different wallets.
    When: One inventory includes a local order and an order placed by hand.
    Then: The known order remains with the command sweep and the manual order is reached.
    """
    foreign = halt_order("shared")
    foreign.wallet_public_id = str(uuid7())
    foreign.exchange_order_id = "foreign"
    await add_rows(halt_repo, foreign, halt_order("shared"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "shared", "manual")
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("venue-manual", HALT_MARKET)


async def test_futures_stop_requires_explicit_open_order_inventory(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the STOP scan unconfirmed until Futures returns an explicit inventory.

    Given: A live STOP and a Futures adapter whose SDK reply has no order list.
    When: The guard scans first with the missing list and then with an explicit empty list.
    Then: Only the second scan writes a successful receipt, and neither cancels an order.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id is not None
    client = KrakenFuturesExchangeClient()
    user = MagicMock()
    user.get_open_orders.return_value = {"result": "success"}
    monkeypatch.setattr(client, "_user_client", user)
    monkeypatch.setattr(client, "_require_authenticated", MagicMock())

    async def dispatch(*, sync_call: Any, **_kwargs: Any) -> Any:
        return sync_call()

    monkeypatch.setattr(client, "_dispatch_routed_rest", dispatch)
    cancel = AsyncMock()
    monkeypatch.setattr(client, "cancel_order", cancel)
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken_futures", HALT_WALLET, SequenceTracker())
    receipts = select(Control).where(
        Control.client_public_id == state.episode_id,
        Control.message_type == "live-halt-inventory",
    )

    with pytest.raises(ValueError, match="malformed openOrders envelope"):
        await guard.enforce()
    async with halt_repo.session() as session:
        assert await session.scalar(receipts) is None

    user.get_open_orders.return_value = {"result": "success", "openOrders": []}
    await guard.enforce()
    async with halt_repo.session() as session:
        receipt = await session.scalar(receipts)
        assert receipt is not None and receipt.outcome == "ok"
    cancel.assert_not_awaited()


async def test_stale_inventory_cannot_bypass_unavailable_episode(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not confuse an authorization failure with an optional audit failure.

    Given: The latch is visible before a slow open-order read.
    When: The episode cannot be verified after the response.
    Then: The guard fails without sending any cancellation.
    """
    state = (await stop(halt_repo)).state
    guard, client = _venue(halt_repo, "manual")
    monkeypatch.setattr(live_halt_venue, "read_live_halt", AsyncMock(side_effect=[state, OSError]))
    with pytest.raises(OSError):
        await guard.enforce()
    client.cancel_order.assert_not_awaited()


async def test_reconciles_unclaimed_cancel_timeout_once_venue_confirms_canceled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Clear unresolved venue cancel once the venue confirms it ended as canceled.

    Given: A stop with a protective venue-only order whose cancel timed out, an
        already-cancelled venue order on the same wallet, and an unresolved order
        belonging to another wallet.
    When: The timed-out order disappears from open orders and ``get_order`` reports
        ``canceled``.
    Then: The confirmed protective cancel is shown immediately. Protection becomes known
        after the other wallet finishes its scan, and reset succeeds without override.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    other_wallet = str(uuid7())
    async with halt_repo.session() as session:
        audit_live_halt(
            session,
            "live-halt-venue-cancel",
            {
                "episode_id": state.episode_id,
                "exchange": "kraken",
                "instrument": HALT_MARKET,
                "exchange_order_id": "venue-other-wallet",
                "client_order_id": None,
                "wallet_public_id": other_wallet,
                "order_type": "limit",
                "reduce_only": False,
                "venue_status": None,
                "error": "TimeoutError: remote",
            },
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot("done-first", ExchangeOrderStatusEnum.OPEN),
            id="venue-done-first",
        ),
        replace(
            _snapshot(None, ExchangeOrderStatusEnum.OPEN),
            id="venue-manual",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
        ),
    ]
    client.cancel_order.side_effect = [
        replace(_snapshot("done-first", ExchangeOrderStatusEnum.CANCELED), id="venue-done-first"),
        TimeoutError("cancel timed out"),
    ]
    await guard.enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "pending"
        assert f"{HALT_WALLET}:kraken:venue-manual" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )
    client.get_orders.return_value = []
    client.get_order = AsyncMock(
        return_value=replace(
            _snapshot(None, ExchangeOrderStatusEnum.CANCELED),
            id="venue-manual",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
        )
    )
    await guard.enforce()
    client.get_order.assert_awaited_once_with("venue-manual", HALT_MARKET)
    async with halt_repo.session() as session:
        unresolved = await unresolved_halt_orders(session, state.episode_id, state.latched_at)
        assert unresolved == [f"{other_wallet}:kraken:venue-other-wallet"]
        protection = (await live_halt_status(session)).protection
        assert protection.protective_cancels_state == "pending"
        assert protection.cancelled_protective_orders is not None
        assert [row.exchange_order_id for row in protection.cancelled_protective_orders] == [
            "venue-manual"
        ]
    other_guard, other_client = _venue(halt_repo)
    other_guard = replace(other_guard, wallet_public_id=other_wallet)
    other_client.get_order = AsyncMock(
        return_value=replace(
            _snapshot(None, ExchangeOrderStatusEnum.CANCELED),
            id="venue-other-wallet",
        )
    )
    await other_guard.enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "known"
    async with halt_repo.session() as session:
        await reset_live_halt(session, "confirmed", OWNER_ACTOR, episode_id=state.episode_id)
        await session.commit()


async def test_reconciles_unclaimed_cancel_filled_without_claiming_cancelled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Resolve an order that filled at the venue without listing it as cancelled.

    Given: A protective venue-only order whose cancel attempt failed.
    When: It leaves open orders and ``get_order`` reports ``filled``.
    Then: Unresolved orders clear and protection becomes known with no cancelled
        protective orders reported.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot(None, ExchangeOrderStatusEnum.OPEN),
            id="venue-filled",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
        )
    ]
    client.cancel_order.side_effect = RuntimeError("network drop")
    await guard.enforce()
    client.get_orders.return_value = []
    client.get_order = AsyncMock(
        return_value=replace(
            _snapshot(None, ExchangeOrderStatusEnum.FILLED),
            id="venue-filled",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
        )
    )
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []
        protection = (await live_halt_status(session)).protection
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders == ()


def _terminal_event(
    exchange_order_id: str,
    status: str | None,
    cum_fill_size: float | None,
    received_at: datetime,
    *,
    client_order_id: str | None = None,
) -> VenueEvent:
    """Build one live ``order_terminal`` venue event row for reconciliation tests."""
    return VenueEvent(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        exchange_order_id=exchange_order_id,
        client_order_id=client_order_id or exchange_order_id,
        status=status,
        cum_fill_size=cum_fill_size,
        received_at=received_at,
        timestamp=received_at,
        session_id=str(uuid7()),
        sequence_id=1,
    )


async def test_reconciles_modified_kept_order_from_confirmed_terminal_event_when_get_order_fails(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Confirm a swept modified kept order from a proven terminal event when lookup fails.

    Given: A kept stop-loss order whose modified venue cancel timed out, followed
        by a durable ``order_terminal`` event carrying ``status="canceled"`` and
        a proven ``cum_fill_size=0.0`` recorded after the open observation.
    When: The order disappears from open orders and ``get_order`` raises an error.
    Then: The guard settles the audit row from the confirmed terminal event and
        does not query the venue again on the next tick.
    """
    await seed_position(halt_repo, 1.0)
    kept_stop = halt_order("sl-mod", quantity=0.6)
    kept_stop.order_type = "stop-loss"
    kept_stop.exchange_order_id = "venue-sl-mod"
    await add_rows(halt_repo, kept_stop)
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot("sl-mod", ExchangeOrderStatusEnum.OPEN),
            id="venue-sl-mod",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
            amount=0.9,
        )
    ]
    client.cancel_order.side_effect = TimeoutError("venue timeout")
    await guard.enforce()
    async with halt_repo.session() as session:
        decisions = await latest_order_decisions(session, state.episode_id)
        assert decisions[kept_stop.public_id].decision == "cancel"
        session.add(
            _terminal_event(
                "venue-sl-mod",
                "canceled",
                0.0,
                datetime.now(UTC) + timedelta(seconds=1),
                client_order_id="sl-mod",
            )
        )
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == kept_stop.public_id)
            .values(status="cancelled")
        )
        await session.commit()
    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=OrderNotFoundError("Order not found"))
    await guard.enforce()
    client.get_order.assert_awaited_once_with("venue-sl-mod", HALT_MARKET)
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []
        protection = (await live_halt_status(session)).protection
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders is not None
    assert [row.exchange_order_id for row in protection.cancelled_protective_orders] == [
        "venue-sl-mod"
    ]
    await guard.enforce()
    client.get_order.assert_awaited_once()


async def test_reconcile_fails_closed_on_active_mismatched_or_unproven_orders(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep unresolved orders blocked whenever terminal proof is missing or contradicted.

    Given: Missing venue orders whose lookup fails with no terminal event, returns
        a mismatched order id, or reports ``open`` despite a confirmed terminal event.
    When: The guard reconciles unresolved venue cancels.
    Then: Every unproven or venue-open order stays unresolved.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    await add_rows(
        halt_repo,
        _terminal_event(
            "venue-still-open",
            "canceled",
            0.0,
            datetime.now(UTC) + timedelta(minutes=1),
            client_order_id="still-open",
        ),
    )
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-unproven"),
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-mismatch"),
        replace(_snapshot("still-open", ExchangeOrderStatusEnum.OPEN), id="venue-still-open"),
    ]
    client.cancel_order.side_effect = TimeoutError("venue timeout")
    await guard.enforce()

    async def lookup(order_id: str, _symbol: str) -> ExchangeOrderSnapshot:
        if order_id == "venue-unproven":
            raise TimeoutError("still unreachable")
        if order_id == "venue-mismatch":
            return replace(_snapshot(None, ExchangeOrderStatusEnum.CANCELED), id="venue-other")
        return replace(_snapshot("still-open", ExchangeOrderStatusEnum.OPEN), id="venue-still-open")

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=lookup)
    await guard.enforce()
    async with halt_repo.session() as session:
        unresolved = set(await unresolved_halt_orders(session, state.episode_id, state.latched_at))
    assert unresolved == {
        f"{HALT_WALLET}:kraken:venue-unproven",
        f"{HALT_WALLET}:kraken:venue-mismatch",
        f"{HALT_WALLET}:kraken:venue-still-open",
    }


async def test_reconcile_rejects_provisional_unmapped_or_stale_terminal_events(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Refuse provisional quantity-less, unmapped, invalid, or stale terminal events.

    Given: Four disappeared venue orders whose local ``order_terminal`` events have
        ``cum_fill_size=None`` (inferred Futures end), an unmapped terminal status,
        a negative fill quantity, or a ``received_at`` predating the open observation.
    When: ``get_order`` is unavailable during reconciliation.
    Then: All four remain unresolved.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    future = datetime.now(UTC) + timedelta(minutes=1)
    past = datetime.now(UTC) - timedelta(minutes=1)
    await add_rows(
        halt_repo,
        _terminal_event("venue-inferred", "canceled", None, future),
        _terminal_event("venue-unmapped", "mystery_state", 0.0, future),
        _terminal_event("venue-negative", "canceled", -1.0, future),
        _terminal_event("venue-stale", "canceled", 0.0, past),
    )
    guard, client = _venue(halt_repo)
    guard = replace(guard, max_reconcile_lookups=4)
    client.get_orders.return_value = [
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-inferred"),
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-unmapped"),
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-negative"),
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id="venue-stale"),
    ]
    client.cancel_order.side_effect = TimeoutError("venue timeout")
    await guard.enforce()
    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=OrderNotFoundError("Order not found"))
    await guard.enforce()
    async with halt_repo.session() as session:
        unresolved = set(await unresolved_halt_orders(session, state.episode_id, state.latched_at))
    assert unresolved == {
        f"{HALT_WALLET}:kraken:venue-inferred",
        f"{HALT_WALLET}:kraken:venue-unmapped",
        f"{HALT_WALLET}:kraken:venue-negative",
        f"{HALT_WALLET}:kraken:venue-stale",
    }


async def test_reconcile_bounds_slow_prefix_and_rotates_to_later_orders(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Cap per-cycle lookups and rotate fairly so a slow prefix cannot starve later orders.

    Given: Five disappeared venue orders where the first two hang past the per-lookup
        timeout and the remaining three return ``canceled`` immediately.
    When: Fresh guard instances run consecutive cycles with ``max_reconcile_lookups=2``
        and a short lookup timeout.
    Then: Cycle one bounds work to the first two slow orders, and subsequent cycles
        rotate past them to settle all three later orders cleanly.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    order_ids = [f"venue-o{index}" for index in range(1, 6)]
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(_snapshot(None, ExchangeOrderStatusEnum.OPEN), id=oid) for oid in order_ids
    ]
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    looked_up: list[str] = []

    async def slow_prefix_lookup(order_id: str, _symbol: str) -> ExchangeOrderSnapshot:
        looked_up.append(order_id)
        if order_id in {"venue-o1", "venue-o2"}:
            await asyncio.sleep(5)
        return replace(_snapshot(None, ExchangeOrderStatusEnum.CANCELED), id=order_id)

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=slow_prefix_lookup)
    for _ in range(3):
        cycle_guard = LiveHaltVenueGuard(
            halt_repo,
            client,
            "kraken",
            HALT_WALLET,
            SequenceTracker(),
            max_reconcile_lookups=2,
            reconcile_lookup_timeout_seconds=0.02,
        )
        await cycle_guard.enforce()

    assert looked_up[:4] == ["venue-o1", "venue-o2", "venue-o3", "venue-o4"]
    assert "venue-o5" in looked_up
    async with halt_repo.session() as session:
        unresolved = set(await unresolved_halt_orders(session, state.episode_id, state.latched_at))
    assert unresolved == {
        f"{HALT_WALLET}:kraken:venue-o1",
        f"{HALT_WALLET}:kraken:venue-o2",
    }


async def test_reconcile_skips_write_when_newer_open_observation_arrives_in_flight(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Refuse to commit a terminal witness when a newer open target arrived in flight.

    Given: An unresolved venue order whose ``get_order`` lookup is in progress.
    When: A newer ``live-halt-venue-target`` observation for the same order commits
        before ``get_order`` returns ``canceled``.
    Then: The write-lock check sees the newer open observation and leaves the order
        unresolved without writing a stale terminal cancel row.
    """
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo, "reopened")
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    async def observe_open_again(_order_id: str, _symbol: str) -> ExchangeOrderSnapshot:
        async with halt_repo.session() as session:
            audit_live_halt(
                session,
                "live-halt-venue-target",
                {
                    "episode_id": state.episode_id,
                    "exchange": "kraken",
                    "instrument": HALT_MARKET,
                    "exchange_order_id": "venue-reopened",
                    "client_order_id": "reopened",
                    "wallet_public_id": HALT_WALLET,
                    "order_type": "limit",
                    "reduce_only": False,
                    "venue_status": None,
                },
                HaltWrite(
                    SYSTEM_ACTOR, datetime.now(UTC) + timedelta(seconds=1), SequenceTracker()
                ),
            )
            await session.commit()
        return replace(_snapshot("reopened", ExchangeOrderStatusEnum.CANCELED), id="venue-reopened")

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=observe_open_again)
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == [
            f"{HALT_WALLET}:kraken:venue-reopened"
        ]
        cancels = (
            await session.scalars(
                select(Control).where(
                    Control.client_public_id == state.episode_id,
                    Control.message_type == "live-halt-venue-cancel",
                )
            )
        ).all()
    assert len(cancels) == 1


async def test_reconciles_two_event_terminal_quantity_as_closed_without_claiming_cancelled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Resolve real two-event ``order_terminal_quantity`` as ``closed``, not ``canceled``.

    Given: A protective stop-loss whose modified venue cancel timed out, followed
        by ``insert_order_terminal_once`` writing a provisional quantity-less
        ``order_terminal`` (``status="canceled"``) and then a confirmed cumulative
        fill appended as ``order_terminal_quantity`` (which inherits ``"canceled"``).
    When: ``get_order`` is unavailable across consecutive guard cycles.
    Then: The provisional row leaves the target unresolved, and once the confirmed
        quantity row lands the target settles with ``venue_status="closed"`` so
        protection becomes ``known`` without falsely listing a cancelled stop.
    """
    await seed_position(halt_repo, 1.0)
    kept_stop = halt_order("two-ev", quantity=0.6)
    kept_stop.order_type = "stop-loss"
    kept_stop.exchange_order_id = "venue-two-ev"
    await add_rows(halt_repo, kept_stop)
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot("two-ev", ExchangeOrderStatusEnum.OPEN),
            id="venue-two-ev",
            type=ExchangeOrderTypeEnum.STOP_LOSS,
            amount=0.9,
        )
    ]
    client.cancel_order.side_effect = TimeoutError("venue timeout")
    await guard.enforce()

    session_id = str(uuid7())
    t1 = datetime.now(UTC) + timedelta(seconds=1)
    provisional = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="two-ev",
        exchange_order_id="venue-two-ev",
        status="canceled",
        cum_fill_size=None,
        received_at=t1,
        timestamp=t1,
        session_id=session_id,
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(provisional)

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=OrderNotFoundError("Order not found"))
    await guard.enforce()
    async with halt_repo.session() as session:
        assert f"{HALT_WALLET}:kraken:venue-two-ev" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )

    t2 = datetime.now(UTC) + timedelta(seconds=2)
    confirmed_qty = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="two-ev",
        exchange_order_id="venue-two-ev",
        status="filled",
        cum_fill_size=0.6,
        received_at=t2,
        timestamp=t2,
        session_id=session_id,
        sequence_id=2,
    )
    assert not await halt_repo.insert_order_terminal_once(confirmed_qty)
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == kept_stop.public_id)
            .values(status="filled")
        )
        await session.commit()

    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []
        protection = (await live_halt_status(session)).protection
        latest_payload = await session.scalar(
            select(Control.payload)
            .where(
                Control.client_public_id == state.episode_id,
                Control.message_type == "live-halt-venue-cancel",
            )
            .order_by(Control.id.desc())
            .limit(1)
        )
    assert latest_payload is not None
    assert json.loads(latest_payload)["venue_status"] == "closed"
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders == ()


async def test_reconcile_skips_write_when_episode_resets_or_already_settled_in_flight(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Avoid stale or duplicate venue-cancel audit rows under concurrent updates.

    Given: An unresolved venue order being verified via ``get_order``.
    When: A concurrent worker resolves it during ``get_order``, and on a second
        episode an owner resets the latch during ``get_order``.
    Then: Neither in-flight reconciliation writes an extra ``live-halt-venue-cancel`` row.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id
    guard, client = _venue(halt_repo, "raced")
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    async def resolve_concurrently(_order_id: str, _symbol: str) -> ExchangeOrderSnapshot:
        async with halt_repo.session() as session:
            audit_live_halt(
                session,
                "live-halt-venue-cancel",
                {
                    "episode_id": state.episode_id,
                    "exchange": "kraken",
                    "instrument": HALT_MARKET,
                    "exchange_order_id": "venue-raced",
                    "client_order_id": "raced",
                    "wallet_public_id": HALT_WALLET,
                    "order_type": "limit",
                    "reduce_only": False,
                    "venue_status": "canceled",
                    "error": None,
                },
                HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
            )
            await session.commit()
        return replace(_snapshot("raced", ExchangeOrderStatusEnum.CANCELED), id="venue-raced")

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=resolve_concurrently)
    await guard.enforce()
    async with halt_repo.session() as session:
        rows = (
            await session.scalars(
                select(Control).where(
                    Control.client_public_id == state.episode_id,
                    Control.message_type == "live-halt-venue-cancel",
                )
            )
        ).all()
        assert len(rows) == 2
    async with halt_repo.session() as session:
        await reset_live_halt(session, "done", OWNER_ACTOR, episode_id=state.episode_id)
        await session.commit()

    second = (await stop(halt_repo)).state
    assert second.episode_id
    client.get_orders.return_value = [_snapshot("reset-mid", ExchangeOrderStatusEnum.OPEN)]
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    async def reset_in_flight(_order_id: str, _symbol: str) -> ExchangeOrderSnapshot:
        async with halt_repo.session() as session:
            await reset_live_halt(
                session,
                "override",
                OWNER_ACTOR,
                episode_id=second.episode_id,
                acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
            )
            await session.commit()
        return replace(
            _snapshot("reset-mid", ExchangeOrderStatusEnum.CANCELED), id="venue-reset-mid"
        )

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=reset_in_flight)
    await guard.enforce()
    async with halt_repo.session() as session:
        second_rows = (
            await session.scalars(
                select(Control).where(
                    Control.client_public_id == second.episode_id,
                    Control.message_type == "live-halt-venue-cancel",
                )
            )
        ).all()
    assert len(second_rows) == 1


def test_normalize_instrument_handles_venue_mappers_and_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Normalize venue symbols via loaded mappers and fall back to uppercase safely.

    Given: Kraken Spot and Kraken Futures symbols in native, CCXT, and WS
        forms with working or missing mapper entries.
    When: ``_normalize_instrument`` normalizes each symbol.
    Then: Recognized venue aliases map to canonical native symbols and unknown
        or already-native symbols fall back to trimmed uppercase.
    """
    monkeypatch.setattr(
        live_halt_venue,
        "ccxt_to_native",
        lambda sym: "BTC-USD" if sym == "BTC/USD" else (_ for _ in ()).throw(ValueError(sym)),
    )
    monkeypatch.setattr(
        live_halt_venue,
        "kraken_futures_ws_to_native",
        lambda sym: (
            "BTC-USD-PERP" if sym == "PF_XBTUSD" else (_ for _ in ()).throw(ValueError(sym))
        ),
    )
    assert live_halt_venue._normalize_instrument("kraken", " btc-usd ") == "BTC-USD"
    assert live_halt_venue._normalize_instrument("kraken", "btc/usd") == "BTC-USD"
    assert live_halt_venue._normalize_instrument("kraken", "unknown/usd") == "UNKNOWN/USD"
    assert live_halt_venue._normalize_instrument("kraken_futures", "pf_xbtusd") == "BTC-USD-PERP"
    assert live_halt_venue._normalize_instrument("kraken_futures", "BTC-USD-PERP") == "BTC-USD-PERP"


@pytest.mark.parametrize(
    "contradiction",
    ["wrong-order-id", "wrong-instrument", "wrong-client-id", "malformed-status"],
)
async def test_reconcile_refuses_contradictory_venue_reply_even_with_cached_terminal(
    halt_repo: SQLAlchemyRepository, contradiction: str
) -> None:
    """Never settle on a contradictory venue reply, even when a cached terminal exists.

    Given: An unresolved venue order whose cached ``VenueEvent`` table already
        contains a valid post-observation ``order_terminal`` row.
    When: ``get_order`` returns a reply with a wrong order ID, wrong instrument,
        conflicting client order ID, or malformed non-string status.
    Then: The order remains unresolved without falling back to the cached
        terminal; once ``get_order`` becomes unavailable instead of contradictory,
        the cached terminal settles it cleanly.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo, "contra")
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="contra",
        exchange_order_id="venue-contra",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    base = replace(_snapshot("contra", ExchangeOrderStatusEnum.CANCELED), id="venue-contra")
    reply = {
        "wrong-order-id": replace(base, id="venue-other"),
        "wrong-instrument": replace(base, symbol="ETH-USD"),
        "wrong-client-id": replace(base, client_order_id="different-client"),
        "malformed-status": replace(base, status=cast(Any, 123)),
    }[contradiction]

    client.get_orders.return_value = []
    client.get_order = AsyncMock(return_value=reply)
    await guard.enforce()
    async with halt_repo.session() as session:
        assert f"{HALT_WALLET}:kraken:venue-contra" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )

    client.get_order = AsyncMock(side_effect=OrderNotFoundError("Order not found"))
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []


async def test_reconcile_refuses_conflicting_fallback_terminal_events(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Reject local fallback when cached terminal events disagree on identity or status.

    Given: Two unresolved venue orders whose ``get_order`` lookup is unavailable:
        one with a cached terminal event bearing a conflicting ``client_order_id``
        and one with two proven ``order_terminal`` rows disagreeing on status.
    When: The venue guard runs reconciliation.
    Then: Both orders remain unresolved instead of trusting conflicting history.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo, "fb-cid", "fb-status")
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    t1 = datetime.now(UTC) + timedelta(seconds=1)
    t2 = datetime.now(UTC) + timedelta(seconds=2)
    session_id = str(uuid7())
    async with halt_repo.session() as session:
        session.add_all(
            (
                VenueEvent(
                    event_type="order_terminal",
                    shard_key=f"kraken.{HALT_MARKET}.live",
                    wallet_public_id=HALT_WALLET,
                    exchange="kraken",
                    instrument=HALT_MARKET,
                    mode="live",
                    client_order_id="fb-cid",
                    exchange_order_id="venue-fb-cid",
                    status="canceled",
                    cum_fill_size=0.0,
                    received_at=t1,
                    timestamp=t1,
                    session_id=session_id,
                    sequence_id=1,
                ),
                VenueEvent(
                    event_type="order_terminal",
                    shard_key=f"kraken.{HALT_MARKET}.live",
                    wallet_public_id=HALT_WALLET,
                    exchange="kraken",
                    instrument=HALT_MARKET,
                    mode="live",
                    client_order_id="other-client",
                    exchange_order_id="venue-fb-cid",
                    status="canceled",
                    cum_fill_size=0.0,
                    received_at=t2,
                    timestamp=t2,
                    session_id=session_id,
                    sequence_id=2,
                ),
                VenueEvent(
                    event_type="order_terminal",
                    shard_key=f"kraken.{HALT_MARKET}.live",
                    wallet_public_id=HALT_WALLET,
                    exchange="kraken",
                    instrument=HALT_MARKET,
                    mode="live",
                    client_order_id="fb-status",
                    exchange_order_id="venue-fb-status",
                    status="canceled",
                    cum_fill_size=0.0,
                    received_at=t1,
                    timestamp=t1,
                    session_id=session_id,
                    sequence_id=3,
                ),
                VenueEvent(
                    event_type="order_terminal",
                    shard_key=f"kraken.{HALT_MARKET}.live",
                    wallet_public_id=HALT_WALLET,
                    exchange="kraken",
                    instrument=HALT_MARKET,
                    mode="live",
                    client_order_id="fb-status",
                    exchange_order_id="venue-fb-status",
                    status="filled",
                    cum_fill_size=1.0,
                    received_at=t2,
                    timestamp=t2,
                    session_id=session_id,
                    sequence_id=4,
                ),
            )
        )
        await session.commit()

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=OrderNotFoundError("Order not found"))
    await guard.enforce()
    async with halt_repo.session() as session:
        unresolved = await unresolved_halt_orders(session, state.episode_id, state.latched_at)
    assert f"{HALT_WALLET}:kraken:venue-fb-cid" in unresolved
    assert f"{HALT_WALLET}:kraken:venue-fb-status" in unresolved


async def test_reconcile_real_kraken_spot_native_contradiction_blocks_cached_fallback(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block cached fallback when the real Kraken Spot native adapter flags a contradiction.

    Given: An unresolved Kraken Spot order with a valid cached ``order_terminal``
        event and a real :class:`KrakenExchangeClient` routed through
        ``_get_order_native``.
    When: ``get_orders_info`` returns a contradictory pair or a malformed answer,
        and then later raises a transport ``TimeoutError``.
    Then: Both adapter contradictions keep the order unresolved without touching
        the cached terminal, while the transport timeout settles via the cache.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at

    client = KrakenExchangeClient(api_key="test-key", api_secret="test-secret")
    user_mock = MagicMock()
    monkeypatch.setattr(
        kraken_module,
        "native_to_ccxt",
        lambda sym: (_ for _ in ()).throw(ValueError(sym)),
    )
    monkeypatch.setattr(client, "_get_user_client", lambda: user_mock)
    monkeypatch.setattr(
        client,
        "_resolve_oneshot_open_order_pair",
        lambda pair: {"XETHZUSD": "ETH-USD", "XXBTZUSD": HALT_MARKET}.get(pair),
    )

    async def _run_sync(func: Any, *args: Any, **_kwargs: Any) -> Any:
        return func(*args)

    monkeypatch.setattr(client, "_with_retry", _run_sync)
    monkeypatch.setattr(
        client,
        "get_orders",
        AsyncMock(return_value=[_snapshot("spot-real", ExchangeOrderStatusEnum.OPEN)]),
    )
    monkeypatch.setattr(client, "cancel_order", AsyncMock(side_effect=TimeoutError("timeout")))
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken", HALT_WALLET, SequenceTracker())
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="spot-real",
        exchange_order_id="venue-spot-real",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[]))
    bad_native_replies: list[dict[str, Any]] = [
        {
            "venue-spot-real": {
                "status": "closed",
                "vol": "1.0",
                "vol_exec": "0.0",
                "descr": {
                    "pair": "XETHZUSD",
                    "type": "sell",
                    "ordertype": "limit",
                    "price": "100",
                },
            }
        },
        {"OTHER-TXID": {}},
        {
            "venue-spot-real": {
                "status": "mystery_status",
                "vol": "1.0",
                "vol_exec": "0.0",
                "descr": {
                    "pair": "XXBTZUSD",
                    "type": "sell",
                    "ordertype": "limit",
                    "price": "100",
                },
            }
        },
    ]
    for reply in bad_native_replies:
        user_mock.get_orders_info.return_value = reply
        await guard.enforce()
        async with halt_repo.session() as session:
            assert f"{HALT_WALLET}:kraken:venue-spot-real" in await unresolved_halt_orders(
                session, state.episode_id, state.latched_at
            )

    ccxt_mock = MagicMock()
    ccxt_mock.fetch_order.side_effect = [
        {
            "id": "venue-spot-real",
            "symbol": "BTC/USD",
            "status": "mystery_status",
            "side": "sell",
            "type": "limit",
            "amount": 1.0,
            "filled": 0.0,
            "remaining": 1.0,
        },
        ccxt.OrderNotFound("missing or malformed envelope"),
    ]
    with monkeypatch.context() as ccxt_patch:
        ccxt_patch.setattr(kraken_module, "native_to_ccxt", lambda _sym: "BTC/USD")
        ccxt_patch.setattr(kraken_module, "ccxt_to_native", lambda _sym: HALT_MARKET)
        ccxt_patch.setattr(client, "_ccxt_client", ccxt_mock)
        for _ in range(2):
            await guard.enforce()
            async with halt_repo.session() as session:
                assert f"{HALT_WALLET}:kraken:venue-spot-real" in await unresolved_halt_orders(
                    session, state.episode_id, state.latched_at
                )

    user_mock.get_orders_info.side_effect = TimeoutError("network timeout")
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []


@pytest.mark.parametrize(
    "error",
    [
        ccxt.OrderNotFound("ambiguous ccxt missing order"),
        ccxt.InvalidNonce("bad nonce"),
        ccxt.ExchangeNotAvailable("ambiguous ccxt envelope error"),
        ccxt.DDoSProtection("ambiguous ccxt ddos error"),
        ccxt.RateLimitExceeded("ambiguous ccxt rate limit"),
        ccxt.NetworkError("unattributed network error"),
        requests.exceptions.JSONDecodeError("bad json", "", 0),
        ValueError("Order not found"),
    ],
    ids=[
        "ccxt-order-not-found",
        "ccxt-invalid-nonce",
        "ccxt-exchange-not-available",
        "ccxt-ddos-protection",
        "ccxt-rate-limit-exceeded",
        "ccxt-bare-network-error",
        "requests-json-decode",
        "bare-value-error",
    ],
)
async def test_reconcile_non_allowlisted_lookup_error_blocks_cached_fallback(
    halt_repo: SQLAlchemyRepository, error: Exception
) -> None:
    """Keep orders unresolved when lookup raises an error outside the unavailability allowlist.

    Given: An unresolved venue order with a valid post-observation ``order_terminal`` event.
    When: ``get_order`` raises a non-allowlisted exception such as raw
        ``ccxt.OrderNotFound``, ``ccxt.InvalidNonce``, ``ccxt.ExchangeNotAvailable``,
        ``ccxt.DDoSProtection``, ``ccxt.RateLimitExceeded``, unattributed
        ``ccxt.NetworkError``, ``requests.exceptions.JSONDecodeError``, or bare
        ``ValueError``, and later raises a trusted transport error.
    Then: The non-allowlisted error leaves the order unresolved without touching
        the cached event, while the transport error settles via the cache.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at
    guard, client = _venue(halt_repo, "non-allow")
    client.cancel_order.side_effect = TimeoutError("timeout")
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="non-allow",
        exchange_order_id="venue-non-allow",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    client.get_orders.return_value = []
    client.get_order = AsyncMock(side_effect=error)
    await guard.enforce()
    async with halt_repo.session() as session:
        assert f"{HALT_WALLET}:kraken:venue-non-allow" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )

    transport_network_error = ccxt.NetworkError("connection reset")
    transport_network_error.__cause__ = requests.exceptions.ConnectionError("reset")
    client.get_order = AsyncMock(side_effect=transport_network_error)
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []


async def test_reconcile_real_kraken_spot_ccxt_contradictory_http200_and_rate_limit_stay_unresolved(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block cached fallback on real CCXT contradictory HTTP 200 and rate-limit replies.

    Given: An unresolved Kraken Spot order with a valid cached ``order_terminal``
        event and a real :class:`KrakenExchangeClient` backed by a real synchronous
        ``ccxt.kraken`` instance whose HTTP transport is mocked offline.
    When: QueryOrders returns HTTP 200 carrying ``EService:Unavailable`` alongside
        ``status="open"`` for the target order, or raises ``ccxt.RateLimitExceeded``
        under a short lookup timeout.
    Then: Both stay unresolved without falling back to the cached terminal or
        sleeping into a ``TimeoutError`` reclassification.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at

    client = KrakenExchangeClient(api_key="test-key", api_secret="test-secret")
    real_ccxt = ccxt.kraken({"apiKey": "test-key", "secret": "dGVzdC1zZWNyZXQ="})
    real_ccxt.markets = {"BTC/USD": {"id": "XXBTZUSD", "symbol": "BTC/USD"}}
    real_ccxt.markets_by_id = {"XXBTZUSD": [real_ccxt.markets["BTC/USD"]]}
    client._ccxt_client = real_ccxt

    async def _dispatch(*, sync_call: Any, **_kwargs: Any) -> Any:
        return sync_call()

    monkeypatch.setattr(client, "_dispatch_routed_rest", _dispatch)
    monkeypatch.setattr(kraken_module, "native_to_ccxt", lambda _sym: "BTC/USD")
    monkeypatch.setattr(
        client,
        "get_orders",
        AsyncMock(return_value=[_snapshot("spot-ccxt", ExchangeOrderStatusEnum.OPEN)]),
    )
    monkeypatch.setattr(client, "cancel_order", AsyncMock(side_effect=TimeoutError("timeout")))
    guard = LiveHaltVenueGuard(
        halt_repo,
        client,
        "kraken",
        HALT_WALLET,
        SequenceTracker(),
        reconcile_lookup_timeout_seconds=0.05,
    )
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken.{HALT_MARKET}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        mode="live",
        client_order_id="spot-ccxt",
        exchange_order_id="venue-spot-ccxt",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    contradictory_http200 = json.dumps(
        {
            "error": ["EService:Unavailable"],
            "result": {"venue-spot-ccxt": {"status": "open"}},
        }
    )

    def _mock_fetch(
        _url: str, _method: str = "GET", _headers: Any = None, _body: Any = None
    ) -> Any:
        real_ccxt.handle_errors(
            200,
            "OK",
            _url,
            _method,
            {},
            contradictory_http200,
            json.loads(contradictory_http200),
            {},
            {},
        )
        return json.loads(contradictory_http200)

    monkeypatch.setattr(real_ccxt, "fetch", _mock_fetch)
    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[]))
    await guard.enforce()
    async with halt_repo.session() as session:
        assert f"{HALT_WALLET}:kraken:venue-spot-ccxt" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )

    monkeypatch.setattr(
        real_ccxt, "fetch_order", MagicMock(side_effect=ccxt.RateLimitExceeded("429"))
    )
    await guard.enforce()
    async with halt_repo.session() as session:
        assert f"{HALT_WALLET}:kraken:venue-spot-ccxt" in await unresolved_halt_orders(
            session, state.episode_id, state.latched_at
        )


async def test_reconcile_real_kraken_futures_malformed_reply_blocks_cached_fallback(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block cached fallback when the real Kraken Futures adapter gets a malformed reply.

    Given: An unresolved Kraken Futures order with a valid cached
        ``order_terminal`` event and a real :class:`KrakenFuturesExchangeClient`.
    When: ``get_orders_status`` returns a payload lacking ``orders`` or containing
        a non-dict entry, and then later returns an explicit empty ``orders`` list.
    Then: Both malformed replies keep the order unresolved without falling back
        to the cache, while the explicit empty list settles via the cached terminal.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at

    futures_symbol = "BTC-USD-PERP"
    client = KrakenFuturesExchangeClient(api_key="test-key", api_secret="test-secret")
    trade_mock = MagicMock()
    client._trade_client = trade_mock

    async def _dispatch(*, sync_call: Any, **_kwargs: Any) -> Any:
        return sync_call()

    monkeypatch.setattr(client, "_dispatch_routed_rest", _dispatch)
    open_snap = replace(
        _snapshot("fut-real", ExchangeOrderStatusEnum.OPEN),
        symbol=futures_symbol,
    )
    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[open_snap]))
    monkeypatch.setattr(client, "cancel_order", AsyncMock(side_effect=TimeoutError("timeout")))
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken_futures", HALT_WALLET, SequenceTracker())
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken_futures.{futures_symbol}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken_futures",
        instrument=futures_symbol,
        mode="live",
        client_order_id="fut-real",
        exchange_order_id="venue-fut-real",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        lambda sym: (
            {"PF_XBTUSD": futures_symbol, "PF_ETHUSD": "ETH-USD-PERP"}[sym]
            if sym in {"PF_XBTUSD", "PF_ETHUSD"}
            else (_ for _ in ()).throw(ValueError(sym))
        ),
    )
    bad_replies: list[object] = [
        {"result": "ok"},
        {"result": "error", "orders": []},
        {"result": "error", "orders": [{"status": "notFound", "order": {}}]},
        {"orders": None},
        ["not-a-dict"],
        {"orders": ["bad-entry"]},
        {
            "orders": [
                {"status": "notFound", "order": {}},
                {"status": "ENTERED_BOOK", "order": {"orderId": "venue-fut-real"}},
            ]
        },
        {"orders": [{"status": "notFound", "order": []}]},
        {"orders": [{"status": "notFound", "order": ""}]},
        {"orders": [{"status": "notFound", "order": 0}]},
        {"orders": [{"status": "notFound", "order": False}]},
        {"orders": [{"status": "notFound", "order": {"orderId": "venue-fut-real"}}]},
        {"orders": [{"status": "notFound", "orderId": "other-order", "order": {}}]},
        {"orders": [{"status": "notFound", "orderId": 123, "order": {}}]},
        {
            "orders": [
                {
                    "status": "notFound",
                    "orderId": "venue-fut-real",
                    "cliOrdId": "other-client",
                    "order": {},
                }
            ]
        },
        {"orders": [{"status": "notFound", "symbol": "PF_ETHUSD", "order": {}}]},
        {"orders": [{"status": "notFound", "symbol": 123, "order": {}}]},
        {"orders": [{"status": "ENTERED_BOOK", "order": "bad"}]},
        {"orders": [{"status": "ENTERED_BOOK", "order": ["bad"]}]},
        {
            "orders": [
                {
                    "status": "cancelled",
                    "orderId": "other-order",
                    "order": {
                        "orderId": "venue-fut-real",
                        "cliOrdId": "fut-real",
                        "symbol": "PF_XBTUSD",
                        "side": "sell",
                        "orderType": "lmt",
                        "size": 1.0,
                        "filled": 0.0,
                    },
                }
            ]
        },
    ]
    for bad_reply in bad_replies:
        trade_mock.get_orders_status.return_value = bad_reply
        await guard.enforce()
        async with halt_repo.session() as session:
            assert f"{HALT_WALLET}:kraken_futures:venue-fut-real" in await unresolved_halt_orders(
                session, state.episode_id, state.latched_at
            )

    trade_mock.get_orders_status.return_value = {
        "orders": [
            {
                "status": "notFound",
                "orderId": "venue-fut-real",
                "cliOrdId": "fut-real",
                "symbol": "PF_XBTUSD",
                "order": {},
            }
        ]
    }
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []


async def test_reconcile_real_kraken_futures_empty_orders_list_settles_via_cache(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow an explicit empty Kraken Futures ``orders`` list to fall back to cached terminal.

    Given: An unresolved Kraken Futures order with a valid cached
        ``order_terminal`` event and a real :class:`KrakenFuturesExchangeClient`.
    When: ``get_orders_status`` returns ``{"orders": []}``.
    Then: The adapter proves absence via ``OrderNotFoundError`` and the cached
        terminal event settles the unresolved order cleanly.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id and state.latched_at

    futures_symbol = "BTC-USD-PERP"
    client = KrakenFuturesExchangeClient(api_key="test-key", api_secret="test-secret")
    trade_mock = MagicMock()
    client._trade_client = trade_mock

    async def _dispatch(*, sync_call: Any, **_kwargs: Any) -> Any:
        return sync_call()

    monkeypatch.setattr(client, "_dispatch_routed_rest", _dispatch)
    open_snap = replace(
        _snapshot("fut-empty", ExchangeOrderStatusEnum.OPEN),
        symbol=futures_symbol,
    )
    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[open_snap]))
    monkeypatch.setattr(client, "cancel_order", AsyncMock(side_effect=TimeoutError("timeout")))
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken_futures", HALT_WALLET, SequenceTracker())
    await guard.enforce()

    event_time = datetime.now(UTC) + timedelta(seconds=1)
    cached = VenueEventInsertRow(
        event_type="order_terminal",
        shard_key=f"kraken_futures.{futures_symbol}.live",
        wallet_public_id=HALT_WALLET,
        exchange="kraken_futures",
        instrument=futures_symbol,
        mode="live",
        client_order_id="fut-empty",
        exchange_order_id="venue-fut-empty",
        status="canceled",
        cum_fill_size=0.0,
        received_at=event_time,
        timestamp=event_time,
        session_id=str(uuid7()),
        sequence_id=1,
    )
    assert await halt_repo.insert_order_terminal_once(cached)

    monkeypatch.setattr(client, "get_orders", AsyncMock(return_value=[]))
    trade_mock.get_orders_status.return_value = {
        "result": "error",
        "orders": [],
    }
    with pytest.raises(RuntimeError, match="result='error'"):
        await client.find_order_by_client_id("fut-empty")

    trade_mock.get_orders_status.return_value = {
        "orders": [
            {
                "status": "cancelled",
                "orderId": "other-order",
                "order": {
                    "orderId": "venue-fut-empty",
                    "cliOrdId": "fut-empty",
                    "symbol": "PF_XBTUSD",
                    "side": "sell",
                    "orderType": "lmt",
                    "size": 1.0,
                    "filled": 0.0,
                },
            }
        ]
    }
    with pytest.raises(RuntimeError, match="nested order identity"):
        await client.find_order_by_client_id("fut-empty")

    trade_mock.get_orders_status.return_value = {
        "orders": [{"status": "notFound", "symbol": "PF_XBTUSD", "order": {}}]
    }
    with pytest.raises(OrderNotFoundError):
        await client.get_order("venue-fut-empty")

    trade_mock.get_orders_status.return_value = {"result": "success", "orders": []}
    await guard.enforce()
    async with halt_repo.session() as session:
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == []
