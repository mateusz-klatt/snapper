"""Wallet evidence and durable command proof in the Kraken dispatch sweep."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete
from sqlalchemy import select

from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletDispatchState
from snapper.core.types import OrderEventEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveWalletReservation
from snapper.data.models import TradeCommand
from tests.application.trade import test_live_wallet_admission as wallet_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _Clock
from tests.application.trade.test_live_wallet_admission import _dispatch
from tests.application.trade.test_live_wallet_admission import _rotate_credential
from tests.application.trade.test_live_wallet_admission import _sweep_executor
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount

wallet_case = wallet_tests.wallet_case
wallet_clock = wallet_tests.wallet_clock


async def test_absence_before_claim_cannot_reject_a_later_send(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require two fresh absences after the claimed deadline and configured delay.

    Given: An old command dispatched recently and a transport with no answer.
    When: Lookups find nothing before the claim and during the settlement delay.
    Then: Neither lookup counts and two subsequent absences are needed for rejection.
    """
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
    """Keep positive lookups possible without accumulating unsafe negative evidence.

    Given: A prior absence and no proof authorizing another one.
    When: A successful venue lookup finds nothing.
    Then: The executor drops the old count without publishing a rejection.
    """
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
    """Release a fenced reservation without rejecting a historically altered command.

    Given: A command whose post-only flag differs between durable revisions.
    When: The Kraken executor proves its reservation was never claimed.
    Then: Capacity returns without a broker rejection or terminal event.
    """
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


async def test_open_orders_failure_still_retires_only_unsent_commands(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original outage visible and avoid negative venue evidence on that pass.

    Given: One claimed and one unsent order.
    When: The open-order read fails.
    Then: Only the unsent order is rejected and the REST failure still propagates.
    """
    await wallet_case.observation("0")
    sent, lost = wallet_case.request(0.1), wallet_case.request(0.1)
    await _dispatch(wallet_case, sent, 300, 290)
    await _dispatch(wallet_case, lost, 300, 290)
    await wallet_case.gate().submit(sent)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    outage = TimeoutError("open orders unavailable")
    monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(side_effect=outage))
    with pytest.raises(TimeoutError) as caught:
        await executor._reconcile_with_exchange_unlocked()
    assert caught.value is outage
    lookup.assert_not_awaited()
    assert await wallet_case.facts(lost.client_order_id) == {"closed"}
    assert await wallet_case.facts(sent.client_order_id) == {"started"}
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert publish.await_args.args[0].client_order_id == lost.client_order_id
    assert publish.await_args.args[1] == OrderEventEnum.REJECTED


async def test_unsent_sweep_error_preserves_open_orders_failure(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report the original REST error even if the wallet sweep also fails.

    Given: An open-order outage and a broken dispatch sweep.
    When: Reconciliation attempts both reads.
    Then: The caller receives the original outage.
    """
    executor, _, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    outage = TimeoutError("open orders unavailable")
    sweep = AsyncMock(side_effect=RuntimeError("ledger failure"))
    monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(side_effect=outage))
    monkeypatch.setattr(executor, "_verify_unresolved_dispatched", sweep)
    with pytest.raises(TimeoutError) as caught:
        await executor._reconcile_with_exchange_unlocked()
    assert caught.value is outage
    sweep.assert_awaited_once()


@pytest.mark.parametrize("ttl", [0.0, 30.0])
async def test_late_frame_skips_reads_and_submitted(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, ttl: float
) -> None:
    """Drop a late frame before stale lookup, submission status or wallet REST reads.

    Given: A command whose reservation already closed without a send claim.
    When: Its frame arrives at the executor or directly at the wallet gate.
    Then: No status is published and neither path reaches Kraken.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 290)
    assert await wallet_case.gate().close_unsent(request.client_order_id)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=ttl)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    wallet_case.venue.calls.clear()
    await executor._process_order(order_request_from_command(command))
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    with pytest.raises(LiveSubmitRefusalError):
        await wallet_case.gate().submit(request)
    assert wallet_case.venue.calls == []
    wallet_case.venue.create_order.assert_not_awaited()
    assert await wallet_case.facts(request.client_order_id) == {"closed"}


@pytest.mark.parametrize("claimed", [False, True])
async def test_stale_replay_requires_an_unclaimed_reservation(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, claimed: bool
) -> None:
    """Keep the stale-frame verifier from rejecting a send still in flight.

    Given: A committed claim with no venue answer, or a temporarily unreadable ledger.
    When: A redelivery reaches the executor after the dispatch TTL.
    Then: The frame is held without a venue lookup or an invented order status.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    if claimed:
        wallet_case.venue.create_order.side_effect = TimeoutError
        with pytest.raises(TimeoutError):
            await wallet_case.gate().submit(request)
    else:
        monkeypatch.setattr(
            live_wallet_reconciliation, "LiveWalletStore", MagicMock(side_effect=OSError)
        )
    lookup.side_effect = None
    lookup.return_value = None
    await executor._process_order(order_request_from_command(command))
    lookup.assert_not_awaited()
    publish.assert_not_awaited()


async def test_resolve_dispatch_refuses_other_account_stale_credential_and_unreadable_account(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never classify an expired send claim as absent across accounts or stale keys.

    Given: An expired send claim placed on account A with no venue answer.
    When: A stale credential, an executor bound to account B, or a client whose account
        cannot be read classifies the dispatch and runs the sweep.
    Then: None returns CLAIM_EXPIRED, account B never rejects the order, and a stale
        credential cannot close an unsent reservation either.
    """
    await wallet_case.observation("0")
    claimed = wallet_case.request(0.2)
    unsent = wallet_case.request(0.1)
    await _dispatch(wallet_case, claimed, 300, 290)
    await wallet_case.command(unsent)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(claimed)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None
    _Clock.offset = deadline + timedelta(seconds=120) - datetime.now(UTC)
    rotated = await _rotate_credential(wallet_case)

    stale_gate = wallet_case.gate()
    assert (
        await stale_gate.resolve_dispatch(claimed.client_order_id)
        is WalletDispatchState.UNAVAILABLE
    )
    assert await stale_gate.close_unsent(unsent.client_order_id) is False

    account_b = KrakenAccount(iban=ACCOUNT_B)
    client_b = account_b.client(monkeypatch)
    gate_b = KrakenWalletAdmission(wallet_case.primary, client_b, rotated)
    assert (
        await gate_b.resolve_dispatch(claimed.client_order_id)
        is WalletDispatchState.CLAIM_PROTECTED
    )

    unreadable_venue = KrakenAccount(failing={"GetApiKeyInfo"})
    unreadable_gate = KrakenWalletAdmission(
        wallet_case.primary, unreadable_venue.client(monkeypatch), rotated
    )
    assert (
        await unreadable_gate.resolve_dispatch(claimed.client_order_id)
        is WalletDispatchState.UNAVAILABLE
    )

    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor._credential_version = rotated
    executor.exchange_client = client_b
    monkeypatch.setattr(client_b, "find_order_by_client_id", lookup)
    lookup.side_effect = None
    lookup.return_value = None
    for _ in range(2):
        await executor._verify_unresolved_dispatched(set())
    assert claimed.client_order_id not in executor._dispatched_absence_counts
    publish.assert_not_awaited()
