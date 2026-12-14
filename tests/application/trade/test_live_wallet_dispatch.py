"""Wallet evidence and durable command proof in the Kraken dispatch sweep."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import delete
from sqlalchemy import select

from snapper.core.types import OrderEventEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveWalletReservation
from snapper.data.models import TradeCommand
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _Clock
from tests.application.trade.test_live_wallet_admission import _dispatch
from tests.application.trade.test_live_wallet_admission import _sweep_executor
from tests.application.trade.test_live_wallet_admission import wallet_case as wallet_case
from tests.application.trade.test_live_wallet_admission import wallet_clock as wallet_clock


async def test_absence_before_claim_cannot_reject_a_later_send(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require two fresh absences after the claimed deadline and configured delay."""
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "150")
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 5)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    monkeypatch.setattr("snapper.messaging.executors.kraken.datetime", _Clock)
    await executor._verify_unresolved_dispatched(set())
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None
    _Clock.offset = deadline + timedelta(seconds=120) - datetime.now(UTC)
    await executor._verify_unresolved_dispatched(set())
    assert lookup.await_count == 2
    publish.assert_not_awaited()
    assert request.client_order_id not in executor._dispatched_absence_counts
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    _Clock.offset += timedelta(seconds=31)
    await executor._verify_unresolved_dispatched(set())
    publish.assert_not_awaited()
    assert executor._dispatched_absence_counts[request.client_order_id] == 1
    await executor._verify_unresolved_dispatched(set())
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]


@pytest.mark.parametrize("state", ["unreadable", "unbound", "accepted", "unreserved"])
async def test_absence_without_wallet_proof_never_rejects(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Keep positive lookups possible without accumulating unsafe negative evidence."""
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 290)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    if state == "unreadable":
        monkeypatch.setattr(LiveWalletStore, "close_unsent", AsyncMock(side_effect=OSError))
    elif state == "unbound":
        executor._credential_version = None
    elif state == "accepted":
        await wallet_case.gate().submit(request)
        _Clock.offset += timedelta(minutes=3)
    else:
        async with wallet_case.primary.session() as session:
            await session.execute(delete(LiveWalletReservation))
            await session.commit()
    executor._dispatched_absence_counts[request.client_order_id] = 1
    await executor._verify_unresolved_dispatched(set())
    assert request.client_order_id not in executor._dispatched_absence_counts
    lookup.assert_awaited_once()
    publish.assert_not_awaited()


async def test_unsent_conflicting_history_releases_only_capacity(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Release a fenced reservation without rejecting a historically altered command."""
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 290)
    async with wallet_case.primary.session() as session:
        current = (await session.scalars(select(TradeCommand))).one()
        history = wallet_case.command_row(request)
        history["timestamp"] = current.timestamp - timedelta(seconds=1)
        history["post_only"] = True
        history["user_public_id"] = current.user_public_id
        history["created_at"] = current.created_at
        history["correlation_id"] = current.correlation_id
        session.add(
            TradeCommand(**history, public_id=current.public_id, known_to=current.timestamp)
        )
        await session.commit()
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await executor._verify_unresolved_dispatched(set())
    assert await wallet_case.facts(request.client_order_id) == {"closed"}
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    assert await wallet_case.primary.get_order_lifecycle_events([request.client_order_id]) == []
