"""Wallet evidence and durable command proof in the Kraken dispatch sweep."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
import zmq
from kraken import exceptions as sdk
from loguru import logger
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.live_wallet_paging import build_stalled_fill_alert_rows
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletDispatchState
from snapper.application.trade.live_wallet_reconciliation import WalletReleaseRefusedError
from snapper.core.command_material import TradeCommandMaterialChangedError
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.types import OrderEventEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletAccountChangedError
from snapper.data.models import AlertEvent
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository_types import RecordVenueEventParams
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations import kraken as kraken_adapter
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors import kraken as kraken_executor
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.base import _exchange_order_request_from_core
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from tests.application.trade import test_live_wallet_admission as wallet_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _Clock
from tests.application.trade.test_live_wallet_admission import _dispatch
from tests.application.trade.test_live_wallet_admission import _expired_order
from tests.application.trade.test_live_wallet_admission import _rotate_credential
from tests.application.trade.test_live_wallet_admission import _sweep_executor
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount

wallet_case = wallet_tests.wallet_case
wallet_clock = wallet_tests.wallet_clock


@pytest.mark.parametrize("reason", ["replay", "instrument"])
async def test_local_rejection_requires_unsent_proof(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """Keep local validation paths from rejecting an already claimed order.

    Given: A claim that overtook an executor's initial duplicate check.
    When: The executor detects replay origin or an untradeable instrument.
    Then: The frame is consumed without recording or publishing a rejection.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 5, 1)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    order = order_request_from_command(command)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await wallet_case.gate(wallet_case.rival).submit(request)
    if reason == "replay":
        assert await executor._reject_if_replay_origin(
            order.model_copy(update={"origin": "replay"})
        )
    else:
        monkeypatch.setattr("snapper.messaging.executors.base.is_tradeable", lambda *_: False)
        assert await executor._refuse_before_live_submit(order)
    publish.assert_not_awaited()
    assert await wallet_case.primary.get_order_lifecycle_events([cid]) == []


@pytest.mark.parametrize(
    "failure",
    [
        OrderNotionalWireBoundError,
        ccxt.InvalidOrder,
        ccxt.AuthenticationError,
        ccxt.AccountSuspended,
        sdk.KrakenInsufficientFundsError,
        sdk.KrakenOrderMinimumNotMetError,
        sdk.KrakenInvalidOrderError,
        sdk.KrakenInvalidArgumentsError,
        sdk.KrakenInvalidPriceError,
        sdk.KrakenPermissionDeniedError,
        sdk.KrakenRateLimitExceededError,
        sdk.KrakenInvalidAPIKeyError,
        sdk.KrakenInvalidNonceError,
        sdk.KrakenInvalidSignatureError,
        sdk.KrakenInsufficientMarginError,
        sdk.KrakenCostMinimumNotMetError,
        sdk.KrakenTickSizeInvalidCheckError,
        sdk.KrakenOrderLimitsExceededError,
        sdk.KrakenMarketInOnlyCancelModeError,
        sdk.KrakenApiLimitExceededError,
        OrderLimitPriceUnconfirmedError,
    ],
)
async def test_definitive_refusal_of_own_claim_still_rejects(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, failure: type[Exception]
) -> None:
    """Preserve definitive refusals from the executor that owns the claim.

    Given: A fresh command that passes all pre-claim checks.
    When: The venue rejects it or the adapter refuses its claimed wire terms.
    Then: The reservation closes and the originating executor releases intent.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 5, 1)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
    detail = "rejected" * 100 if failure is sdk.KrakenInsufficientFundsError else "rejected"
    refusal = failure(detail)
    wallet_case.venue.create_order.side_effect = refusal
    await executor._process_order(order_request_from_command(command))
    lookup.assert_not_awaited()
    assert await wallet_case.facts(cid) == {"started", "closed"}
    assert [call.args[1] for call in publish.await_args_list] == [
        OrderEventEnum.SUBMITTED,
        OrderEventEnum.REJECTED,
    ]
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    blocked = (OrderNotionalWireBoundError, OrderLimitPriceUnconfirmedError)
    expected = "order_interlock_blocked" if failure in blocked else "order_rejected"
    assert [entry["event_type"] for entry in events] == [expected]
    if expected == "order_rejected":
        assert events[0]["error"] == str(refusal)[:512]


@pytest.mark.parametrize(
    ("failure", "raised", "closes"),
    [
        (ccxt.DuplicateOrderId("kraken order exists"), ccxt.DuplicateOrderId, False),
        (ccxt.OrderNotFound("kraken unknown order"), ccxt.OrderNotFound, False),
        (
            ccxt.DDoSProtection('kraken {"error":["EOrder:Rate limit exceeded"]}'),
            AmbiguousOrderSubmitError,
            False,
        ),
        (ccxt.DDoSProtection("kraken 429 Too Many Requests"), AmbiguousOrderSubmitError, False),
        (ccxt.RateLimitExceeded("kraken rate limit"), ccxt.RateLimitExceeded, True),
        (ccxt.InvalidOrder("kraken volume minimum"), ccxt.InvalidOrder, True),
    ],
)
async def test_claimed_ccxt_refusal_closes_only_when_placement_is_ruled_out(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    failure: Exception,
    raised: type[Exception],
    closes: bool,
) -> None:
    """Classify AddOrder failures through the real Kraken CCXT submit path.

    Given: A claimed wallet send whose CCXT AddOrder call fails with a typed error.
    When: The real adapter's create_order and _submit_ccxt_order handle the failure.
    Then: Only a refusal that rules out a live order closes the reservation.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await wallet_case.command(request)
    client = wallet_case.client
    venue_send = AsyncMock(side_effect=failure)
    monkeypatch.setattr(client, "create_order", partial(KrakenExchangeClient.create_order, client))
    monkeypatch.setattr(client._ccxt_client, "create_order", venue_send)
    monkeypatch.setattr(kraken_adapter, "_retry_sleep", AsyncMock())
    with pytest.raises(raised):
        await wallet_case.gate().submit(request)
    venue_send.assert_awaited()
    expected = {"started", "closed"} if closes else {"started"}
    assert await wallet_case.facts(request.client_order_id) == expected


@pytest.mark.parametrize("variant", ["uppercase", "retry"])
async def test_acceptance_canonicalizes_wallet_id(wallet_case: WalletCase, variant: str) -> None:
    """Record acceptance under the canonical wallet even for an uppercase identifier.

    Given: An expired claim and an acceptance row naming the wallet in upper case.
    When: The acceptance is recorded, alone or as a retry of a committed one.
    Then: The claim stores the venue ID and exactly one canonical event exists.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor = wallet_tests._wallet_executor(wallet_case)
    row = executor._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": cid,
            "exchange_order_id": "OLATE",
        }
    )
    assert row is not None
    upper: VenueEventInsertRow = {**row, "wallet_public_id": row["wallet_public_id"].upper()}
    if variant == "retry":
        await LiveWalletStore.record_acceptance(wallet_case.primary, row)
    await LiveWalletStore.record_acceptance(wallet_case.primary, upper)
    assert await wallet_case.venue_id(cid) == "OLATE"
    async with wallet_case.primary.session() as session:
        wallets = list(
            await session.scalars(
                select(VenueEvent.wallet_public_id).where(VenueEvent.client_order_id == cid)
            )
        )
    assert [str(wallet) for wallet in wallets] == [order.wallet_public_id]


@pytest.mark.parametrize("event_type", ["fill_observed", "order_terminal"])
async def test_fill_or_terminal_venue_id_protects_claim(
    wallet_case: WalletCase, event_type: str
) -> None:
    """Treat a fill or terminal event that names a venue order as acceptance.

    Given: An expired claim with no accepted fact, only a fill or terminal event.
    When: Absence verification and wallet settlement run.
    Then: An event without a venue ID does not count, one with a venue ID protects the claim.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor = wallet_tests._wallet_executor(wallet_case)
    row = executor._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": cid,
            "exchange_order_id": "OFILLED",
        }
    )
    assert row is not None
    gate = wallet_case.gate(wallet_case.rival)
    await wallet_case.primary.insert_venue_event(
        {**row, "event_type": event_type, "exchange_order_id": None}
    )
    assert await gate.claim_allows_absence(cid)
    await wallet_case.primary.insert_venue_event({**row, "event_type": event_type})
    async with gate.guard_absence(cid) as eligible:
        assert not eligible
    await gate.refresh()
    assert await wallet_case.facts(cid) == {"started"}
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, order.wallet_public_id)
        assert await store.venue_order_id(cid) == "OFILLED"


async def test_venue_order_id_reads_fact_then_executor_records(wallet_case: WalletCase) -> None:
    """Find the venue ID of an acceptance in the fact or in the executor's own rows.

    Given: An expired claim without any venue ID, then a command venue ID, then a fact.
    When: The venue order ID is read after each step.
    Then: It is None, then the command's ID, then the fact's ID.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id

    async def read() -> str | None:
        """Read the venue ID in a fresh session."""
        async with wallet_case.primary.session() as session:
            return await LiveWalletStore(session, order.wallet_public_id).venue_order_id(cid)

    assert await read() is None
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == cid)
            .values(exchange_order_id="OCOMMAND")
        )
        await session.commit()
    assert await read() == "OCOMMAND"
    await wallet_case.gate()._remember_order(cid, "OFACT")
    assert await read() == "OFACT"


async def test_expired_claim_absence_rejects_with_dispatch_ttl_disabled(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let a spent send claim end an absent order even when frames never expire.

    Given: The dispatch TTL is disabled and an expired, unaccepted claim.
    When: Kraken twice reports no order for the client ID.
    Then: The order is rejected, because its only send can no longer be claimed.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=0.0)
    lookup.side_effect = None
    lookup.return_value = None
    await executor._verify_unresolved_dispatched(set())
    await executor._verify_unresolved_dispatched(set())
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert publish.await_args.args[1:] == (OrderEventEnum.REJECTED,)
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


@pytest.mark.parametrize(
    "failure",
    [
        ccxt.BadResponse,
        ccxt.NullResponse,
        ccxt.ExchangeError,
        ccxt.RestrictedLocation,
        ccxt.NotSupported,
        ccxt.DuplicateOrderId,
        ccxt.OrderNotFound,
        sdk.KrakenServiceUnavailableError,
        sdk.KrakenDeadlineElapsedError,
        RuntimeError,
        ValueError,
    ],
)
async def test_unproven_failure_after_claim_parks_unknown(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, failure: type[Exception]
) -> None:
    """Keep unknown outcomes visible after a successful claim.

    Given: The executor owns the committed send and its venue cannot answer lookups.
    When: An unclassified CCXT, native SDK or response decoding error escapes placement.
    Then: The executor verifies, records uncertainty and keeps the engine guard armed.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 5, 1)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
    original = failure("unproven submit" * (50 if failure is RuntimeError else 1))
    wallet_case.venue.create_order.side_effect = original
    handle = AsyncMock(wraps=executor._handle_ambiguous_submit)
    monkeypatch.setattr(executor, "_handle_ambiguous_submit", handle)
    await executor._process_order(order_request_from_command(command))
    assert await wallet_case.facts(cid) == {"started"}
    assert [call.args[1] for call in publish.await_args_list] == [
        OrderEventEnum.SUBMITTED,
        OrderEventEnum.UNKNOWN,
    ]
    assert lookup.await_count == 2
    assert executor.pending_orders[cid].submit_ambiguous
    assert executor.pending_orders[cid].unknown_published
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_submit_unknown"]
    assert handle.await_args is not None
    ambiguous = handle.await_args.args[1]
    assert isinstance(ambiguous, AmbiguousOrderSubmitError)
    assert ambiguous.__cause__ is original
    assert str(original) in str(ambiguous)
    assert events[0]["error"] == str(ambiguous)[:512]
    wallet_case.venue.create_order.assert_awaited_once()


@pytest.mark.parametrize("refusal", ["interlock", "caps", "validation"])
async def test_fresh_refusal_cannot_reject_another_executors_claim(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    """Make a competing claim after the fresh frame passed the duplicate screen.

    Given: Two executors with independent repositories for the same wallet.
    When: One claims the send while the other is checking the interlock or risk.
    Then: The losing frame cannot fail the command or publish a rejection.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 5, 1)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    sender = wallet_tests._wallet_executor(wallet_case)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor.repository = wallet_case.rival
    ready = asyncio.Event()
    claimed = asyncio.Event()
    release = asyncio.Event()

    async def hold_send(prepared: ExchangeOrderRequest) -> None:
        """Stop after the fence commits and before returning a venue answer."""
        del prepared
        claimed.set()
        await release.wait()
        raise TimeoutError

    async def read_mode(key: str) -> str:
        """Start the competing send only after the duplicate check has passed."""
        del key
        ready.set()
        await claimed.wait()
        if refusal == "interlock":
            raise OSError("interlock read failed")
        return "enabled"

    executor._settings_service = MagicMock(get_setting_fresh=read_mode)
    failure = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    monkeypatch.setattr(
        executor,
        "_require_final_live_notional",
        AsyncMock(side_effect=ValueError if refusal == "validation" else failure),
    )
    wallet_case.venue.create_order.side_effect = hold_send
    frame = asyncio.create_task(executor._process_order(order_request_from_command(command)))
    await ready.wait()
    send = asyncio.create_task(sender._place_wallet_checked_order(wallet_case.client, request))
    try:
        await frame
    finally:
        release.set()
        with pytest.raises(TimeoutError):
            await send
    assert await wallet_case.facts(cid) == {"started"}
    assert (
        await wallet_case.primary.get_current_trade_command_status(command["public_id"])
        == "dispatched"
    )
    assert await wallet_case.primary.get_order_lifecycle_events([cid]) == []
    assert OrderEventEnum.REJECTED not in [call.args[1] for call in publish.await_args_list]
    assert cid not in executor.pending_orders
    lookup.assert_not_awaited()


def _live_snapshot(order: OrderRequestData) -> ExchangeOrderSnapshot:
    """Return a live order discovered by client ID after the submit reply was lost."""
    return ExchangeOrderSnapshot(
        id="OLATE",
        client_order_id=order.client_order_id,
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.OPEN,
        amount=0.1,
        filled=0.0,
        remaining=0.1,
        price=100.0,
        timestamp=datetime.now(UTC),
    )


async def _adopt_live_order(executor: KrakenOrderExecutor, order: OrderRequestData) -> None:
    """Run the actual positive lookup disposition for an already parked UNKNOWN."""
    pending = PendingOrderState(request=order, submit_ambiguous=True, unknown_published=True)
    executor.pending_orders[order.client_order_id] = pending
    await executor._adopt_found_order(order, pending, _live_snapshot(order))


def _filled_snapshot(order: OrderRequestData) -> ExchangeOrderSnapshot:
    """Return the order as Kraken lists it after it filled while the executor was down."""
    return replace(
        _live_snapshot(order),
        status=ExchangeOrderStatusEnum.CLOSED,
        filled=0.1,
        remaining=0.0,
        timestamp=datetime.now(UTC).timestamp(),
    )


@pytest.mark.parametrize("entry", ["startup", "reconciliation"])
async def test_unrecorded_acceptance_is_adopted_after_restart(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """Recover an accepted order that left no orders row before the executor restarted.

    Given: A committed Kraken acceptance whose orders row was never written and an order
        that filled while the executor was down.
    When: A restarted executor runs start-up recovery or reconciliation, and the fill
        cannot be booked yet before the next restart.
    Then: It finds the order by client ID and re-arms the engine, and the repaired row
        stays open, so the next start-up recovers the order instead of skipping it.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    previous = wallet_tests._wallet_executor(wallet_case)
    row = previous._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": cid,
            "exchange_order_id": "OLATE",
        }
    )
    assert row is not None
    assert not await LiveWalletStore.record_acceptance(wallet_case.primary, row)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    monkeypatch.setattr(wallet_case.client, "repository", wallet_case.primary)
    monkeypatch.setattr(wallet_case.client, "_tracker", SequenceTracker())
    monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        wallet_case.client, "get_order", AsyncMock(return_value=_filled_snapshot(order))
    )
    lookup.side_effect = None
    lookup.return_value = _filled_snapshot(order)
    await executor._verify_unresolved_dispatched(set())
    lookup.assert_not_awaited()
    for _ in range(2):
        if entry == "startup":
            await executor._recover_pending_orders("kraken")
        else:
            await executor._recover_unrecorded_orders(set())
    lookup.assert_awaited_once()
    assert any(
        call.args[1:] == (OrderEventEnum.ACCEPTED, "OLATE") for call in publish.await_args_list
    )
    assert cid in executor.pending_orders
    assert await wallet_case.primary.get_order_identity_for_client_order_id(cid, datetime.now(UTC))
    restarted, restarted_lookup, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await restarted._recover_pending_orders("kraken")
    restarted_lookup.assert_not_awaited()
    assert cid in restarted.pending_orders


@pytest.mark.parametrize("retire_wallet", [False, True])
async def test_deferred_acceptance_heals_after_wallet_deactivation(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, retire_wallet: bool
) -> None:
    """Keep accepted venue evidence writable after the wallet stops trading.

    Given: A live order deferred by a write outage and a wallet or credential retired since.
    When: Reconciliation retries, including a retry after the event already committed.
    Then: ACCEPTED reaches the engine, the retry queue drains and exactly one event survives.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    with monkeypatch.context() as patch:
        patch.setattr(LiveWalletStore, "record_acceptance", AsyncMock(side_effect=OSError))
        await _adopt_live_order(executor, order)
    model = Wallet if retire_wallet else WalletCredential
    public_id = (
        wallet_case.credential.wallet_public_id
        if retire_wallet
        else wallet_case.credential.public_id
    )
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(model).where(model.public_id == public_id).values(known_to=datetime.now(UTC))
        )
        await session.commit()
    fence = AsyncMock(wraps=wallet_case.primary._acquire_execution_fence_lock)
    monkeypatch.setattr(wallet_case.primary, "_acquire_execution_fence_lock", fence)
    retry = executor._unhealed_accept_events[cid]
    await executor._retry_pending_reconciliation_work()
    publish.assert_awaited_once_with(order, OrderEventEnum.ACCEPTED, "OLATE", reason="adopted")
    assert cid not in executor._unhealed_accept_events
    await executor._record_venue_event(retry)
    assert await wallet_case.facts(cid) == {"started"}
    assert await wallet_case.venue_id(cid) is None
    assert fence.await_count == 2
    assert all(
        call.args[1] != wallet_case.credential.wallet_public_id for call in fence.await_args_list
    )
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_accepted"]


async def test_recon_tries_unknown_once_without_backoff_per_order(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the reconciliation loop moving when both durable writes and publication fail.

    Given: Two deferred acceptances and a publisher that cannot send UNKNOWN.
    When: Reconciliation first fails to publish, then succeeds on the next cycle.
    Then: Each cycle sends once per unconfirmed order with no inline backoff.
    """
    order = await _expired_order(wallet_case)
    executor = wallet_tests._wallet_executor(wallet_case)
    orders = [order, order.model_copy(update={"client_order_id": str(uuid7())})]
    for frame in orders:
        with monkeypatch.context() as patch:
            patch.setattr(LiveWalletStore, "record_acceptance", AsyncMock(side_effect=OSError))
            await _adopt_live_order(executor, frame)
        executor.pending_orders[frame.client_order_id].unknown_published = False
    send = AsyncMock(side_effect=zmq.Again)
    executor.msg_publisher = MagicMock(send=send)
    executor.running = True
    monkeypatch.setattr(LiveWalletStore, "record_acceptance", AsyncMock(side_effect=OSError))
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    await executor._retry_pending_reconciliation_work()
    assert send.await_count == 2
    sleep.assert_not_awaited()
    assert all(call.kwargs == {"flags": zmq.NOBLOCK} for call in send.await_args_list)
    assert all(not pending.unknown_published for pending in executor.pending_orders.values())
    send.reset_mock(side_effect=True)
    await executor._retry_pending_reconciliation_work()
    await executor._retry_pending_reconciliation_work()
    assert send.await_count == 2
    assert all(pending.unknown_published for pending in executor.pending_orders.values())


async def test_deferred_ordinary_acceptance_retries_after_unknown(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Release an ordinary submission's UNKNOWN guard even if the first ACCEPTED send fails.

    Given: A venue ID and a wallet writer outage during ordinary acceptance.
    When: UNKNOWN lands but the first ACCEPTED publication fails after the write recovers.
    Then: Reconciliation retries the ordinary acceptance without another durable event.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor.pending_orders[cid] = PendingOrderState(request=order, exchange_order_id="OLATE")
    with monkeypatch.context() as patch:
        patch.setattr(LiveWalletStore, "record_acceptance", AsyncMock(side_effect=OSError))
        await executor._finalize_accepted_submit(order, "OLATE")
    publish.assert_awaited_once_with(order, OrderEventEnum.UNKNOWN)
    publish.reset_mock()
    publish.return_value = False
    await executor._retry_pending_reconciliation_work()
    assert await wallet_case.venue_id(cid) == "OLATE"
    publish.reset_mock()
    publish.return_value = True
    await executor._retry_pending_reconciliation_work()
    await executor._retry_pending_reconciliation_work()
    publish.assert_awaited_once_with(order, OrderEventEnum.ACCEPTED, "OLATE", reason=None)
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_accepted"]


@pytest.mark.parametrize("broker_outage", [False, True])
async def test_inline_adoption_holds_unknown_until_acceptance_commits(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, broker_outage: bool
) -> None:
    """Keep the engine guard armed across an inline adoption write failure.

    Given: The first inline lookup finds a live order before UNKNOWN was published.
    When: The wallet write fails and the broker may also be unavailable at first.
    Then: UNKNOWN is confirmed once before recovery publishes the durable adopted order.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = _live_snapshot(order)
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0,))
    publish.return_value = not broker_outage
    with monkeypatch.context() as patch:
        patch.setattr(LiveWalletStore, "record_acceptance", AsyncMock(side_effect=OSError))
        await executor._handle_ambiguous_submit(
            order, AmbiguousOrderSubmitError(cid, order.instrument, "lost reply")
        )
        pending = executor.pending_orders[cid]
        assert pending.deferred_wallet_acceptance == "adopted"
        assert pending.unknown_published is not broker_outage
        assert publish.await_count == (3 if broker_outage else 1)
        assert all(call.args[1] == OrderEventEnum.UNKNOWN for call in publish.await_args_list)
        publish.reset_mock()
        publish.return_value = True
        await executor._retry_pending_reconciliation_work()
        await executor._retry_pending_reconciliation_work()
        assert pending.unknown_published
        assert publish.await_count == int(broker_outage)
        assert await wallet_case.venue_id(cid) is None
    publish.reset_mock()
    await executor._retry_pending_reconciliation_work()
    publish.assert_awaited_once_with(order, OrderEventEnum.ACCEPTED, "OLATE", reason="adopted")
    assert await wallet_case.venue_id(cid) == "OLATE"
    lookup.assert_awaited_once()


@pytest.mark.parametrize("path", ["ambiguous", "dispatched"])
@pytest.mark.parametrize("during", ["lookup", "material"])
async def test_acceptance_during_absence_verification_prevents_rejection(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, path: str, during: str
) -> None:
    """Give late acceptance priority over the second negative answer.

    Given: An expired claim with a lost response and one authoritative absence.
    When: A rival adopts a live order during the deciding lookup or material proof.
    Then: Neither verifier rejects, and no absence survives the change in evidence.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    rival = wallet_tests._wallet_executor(wallet_case)
    rival.repository = wallet_case.rival
    accepted = AsyncMock(return_value=True)
    monkeypatch.setattr(rival, "_publish_order_status", accepted)
    check = executor._require_consistent_command_material

    async def negative(client_id: str, instrument: str) -> None:
        """Return a stale negative while a second writer has a venue ID."""
        del client_id, instrument
        if during == "lookup" and lookup.await_count == 2:
            await _adopt_live_order(rival, order)

    async def verify_material(frame: OrderRequestData) -> None:
        """Commit acceptance at the last asynchronous proof before disposition."""
        await check(frame)
        if during == "material" and lookup.await_count == 2:
            await _adopt_live_order(rival, order)

    lookup.side_effect = negative
    monkeypatch.setattr(executor, "_require_consistent_command_material", verify_material)
    if path == "ambiguous":
        monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
        pending = PendingOrderState(request=order, submit_ambiguous=True)
        executor.pending_orders[cid] = pending
        assert not await executor._verify_ambiguous_submit(order, pending, None)
        assert executor.pending_orders[cid] is pending
    else:
        await executor._verify_unresolved_dispatched(set())
        assert executor._dispatched_absence_counts[cid] == 1
        await executor._verify_unresolved_dispatched(set())
    accepted.assert_awaited_once_with(order, OrderEventEnum.ACCEPTED, "OLATE", reason="adopted")
    publish.assert_not_awaited()
    assert cid not in executor._dispatched_absence_counts
    assert await wallet_case.venue_id(cid) == "OLATE"
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_accepted"]


@pytest.mark.parametrize("failure", ["writer", "event", "lost_commit_reply"])
async def test_adoption_waits_for_durable_wallet_acceptance(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Protect the re-arm signal against a transient wallet writer failure.

    Given: The executor has found a live order whose original reply was lost.
    When: The writer, event insert or commit acknowledgement fails until the second cycle.
    Then: The exchange ID stays tracked and is durable before ACCEPTED is published.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor.repository = wallet_case.rival
    observed: list[str | None] = []
    record = executor._record_venue_event

    async def lose_commit_reply(params: RecordVenueEventParams) -> None:
        """Simulate a committed transaction whose reply never reaches the executor."""
        await record(params)
        raise TimeoutError("commit acknowledgement lost")

    async def verify_fact(
        frame: OrderRequestData, event: OrderEventEnum, venue_id: str, *, reason: str
    ) -> bool:
        """Check committed evidence from the other connection before acknowledging."""
        assert (frame, event, venue_id, reason) == (
            order,
            OrderEventEnum.ACCEPTED,
            "OLATE",
            "adopted",
        )
        observed.append(await wallet_case.venue_id(cid))
        return True

    publish.side_effect = verify_fact
    with monkeypatch.context() as patch:
        if failure == "writer":
            patch.setattr(wallet_case.rival, "live_wallet_writer", MagicMock(side_effect=OSError))
        elif failure == "event":
            patch.setattr(
                wallet_case.rival,
                "insert_venue_event_in_transaction",
                AsyncMock(side_effect=OSError),
            )
        else:
            patch.setattr(executor, "_record_venue_event", lose_commit_reply)
        await _adopt_live_order(executor, order)
        await executor._retry_pending_reconciliation_work()
        assert executor.pending_orders[cid].exchange_order_id == "OLATE"
        assert await wallet_case.venue_id(cid) == (
            "OLATE" if failure == "lost_commit_reply" else None
        )
        publish.assert_not_awaited()
    await executor._retry_pending_reconciliation_work()
    await executor._retry_pending_reconciliation_work()
    assert observed == ["OLATE"]
    assert await wallet_case.facts(cid) == {"started"}
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_accepted"]


async def test_wallet_acceptance_requires_a_venue_id(wallet_case: WalletCase) -> None:
    """Prevent incomplete acceptance events from fabricating venue evidence.

    Given: A claim that never received a venue ID.
    When: An incomplete acceptance reaches the wallet writer.
    Then: The writer refuses the event and keeps the original claim unchanged.
    """
    order = await _expired_order(wallet_case)
    executor = wallet_tests._wallet_executor(wallet_case)
    with pytest.raises(ValueError, match="client and venue order IDs"):
        await executor._record_venue_event(
            {
                "event_type": "order_accepted",
                "exchange_name": "kraken",
                "instrument": order.instrument,
                "client_order_id": order.client_order_id,
            }
        )
    assert await wallet_case.venue_id(order.client_order_id) is None
    assert await wallet_case.primary.get_order_lifecycle_events([order.client_order_id]) == []


@pytest.mark.parametrize("consumer", ["guard", "refresh"])
async def test_event_only_acceptance_protects_claim(wallet_case: WalletCase, consumer: str) -> None:
    """Keep earlier releases' event-only adoptions safe during recovery.

    Given: An expired claim with no order row, command venue ID or accepted fact.
    When: A persisted acceptance is the only evidence and Kraken no longer lists it.
    Then: Neither absence verification nor wallet settlement treats it as unaccepted.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor = wallet_tests._wallet_executor(wallet_case)
    row = executor._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": cid,
            "exchange_order_id": "OLEGACY",
        }
    )
    assert row is not None
    gate = wallet_case.gate(wallet_case.rival)
    await wallet_case.primary.insert_venue_event({**row, "wallet_public_id": str(uuid7())})
    assert await gate.claim_allows_absence(cid)
    await wallet_case.primary.insert_venue_event(row)
    assert await wallet_case.venue_id(cid) is None
    if consumer == "guard":
        async with gate.guard_absence(cid) as eligible:
            assert not eligible
    else:
        await gate.refresh()
        assert await wallet_case.facts(cid) == {"started"}


@pytest.mark.parametrize("read_error", [False, True])
async def test_ineligible_guard_releases_wallet_before_yield(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, read_error: bool
) -> None:
    """Release the writer immediately when a negative answer cannot count.

    Given: A claim that was accepted or whose evidence cannot be read.
    When: The guard reports that absence cannot count.
    Then: Its writer transaction has already ended inside the caller's context.
    """
    order = await _expired_order(wallet_case)
    checks: list[AsyncSession] = []

    async def accepted(store: LiveWalletStore, client_id: str) -> bool:
        """Capture the actual fenced session before refusing eligibility."""
        del client_id
        checks.append(store.session)
        if read_error:
            raise OSError("unreadable ledger")
        return True

    monkeypatch.setattr(LiveWalletStore, "has_acceptance", accepted)
    async with wallet_case.gate().guard_absence(order.client_order_id) as eligible:
        assert not eligible
        assert not checks[0].in_transaction()


@pytest.mark.parametrize("path", ["ambiguous", "dispatched"])
async def test_stalled_absence_publication_keeps_commit_and_rearms_late_acceptance(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Bound broker backpressure without holding the wallet fence or undoing the rejection.

    Given: Two authoritative absences and a broker that stalls on REJECTED.
    When: The publish times out and another executor then records acceptance.
    Then: The rejection stays committed, and reconciliation re-arms the order instead.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
    monkeypatch.setattr(kraken_executor, "_ABSENCE_PUBLISH_TIMEOUT_S", 0.05)

    async def stalled(frame: OrderRequestData, event: OrderEventEnum) -> bool:
        """Wait for cancellation as a stalled socket would."""
        assert frame.client_order_id == cid and event == OrderEventEnum.REJECTED
        await asyncio.Event().wait()
        return True

    publish.side_effect = stalled
    async with asyncio.timeout(3):
        if path == "ambiguous":
            executor.pending_orders[cid] = pending
            assert await executor._verify_ambiguous_submit(order, pending, None)
            assert cid not in executor.pending_orders
        else:
            await executor._verify_unresolved_dispatched(set())
            await executor._verify_unresolved_dispatched(set())
            assert cid not in executor._dispatched_absence_counts
        await wallet_case.gate(wallet_case.rival)._remember_order(cid, "OLATE")
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]
    assert set(executor._unpublished_rejections) == {cid}
    publish.reset_mock(side_effect=True)
    publish.return_value = True
    await executor._retry_unpublished_rejections()
    await executor._retry_unpublished_rejections()
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert publish.await_args.args[1:] == (OrderEventEnum.ACCEPTED, "OLATE")
    assert publish.await_args.kwargs == {"reason": "adopted"}
    assert executor._unpublished_rejections == {}


@pytest.mark.parametrize(
    "outcome", ["published", "broker_down", "accepted_meanwhile", "rearm_down", "read_error"]
)
async def test_committed_rejection_publication_retries_until_confirmed(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    """Publish a committed rejection once confirmed, and follow a racing acceptance.

    Given: A committed rejection whose publication runs after the fence is released.
    When: The broker confirms, refuses, an adopter commits acceptance meanwhile, or reads fail.
    Then: The queue drains only after the engine's last message matches venue truth.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    sent: list[OrderEventEnum] = []

    async def broker(
        frame: OrderRequestData, event: OrderEventEnum, *args: object, **kw: str | None
    ) -> bool:
        """Record each status and let an adopter commit while REJECTED is in flight."""
        del frame, args, kw
        sent.append(event)
        late = outcome in ("accepted_meanwhile", "rearm_down")
        if late and event == OrderEventEnum.REJECTED:
            await wallet_case.gate(wallet_case.rival)._remember_order(cid, "OLATE")
        if outcome == "rearm_down":
            return event == OrderEventEnum.REJECTED
        return outcome != "broker_down"

    publish.side_effect = broker
    with monkeypatch.context() as patch:
        if outcome == "read_error":
            patch.setattr(LiveWalletStore, "venue_order_id", AsyncMock(side_effect=OSError))
        await executor._verify_unresolved_dispatched(set())
        await executor._verify_unresolved_dispatched(set())
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]
    expected = {
        "published": [OrderEventEnum.REJECTED],
        "broker_down": [OrderEventEnum.REJECTED],
        "accepted_meanwhile": [OrderEventEnum.REJECTED, OrderEventEnum.ACCEPTED],
        "rearm_down": [OrderEventEnum.REJECTED, OrderEventEnum.ACCEPTED],
        "read_error": [],
    }[outcome]
    assert sent == expected
    queued = outcome in ("broker_down", "rearm_down", "read_error")
    assert set(executor._unpublished_rejections) == ({cid} if queued else set())
    retry = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_order_status", retry)
    await executor._retry_unpublished_rejections()
    if outcome == "rearm_down":
        retry.assert_awaited_once()
        assert retry.await_args is not None
        assert retry.await_args.args[1:] == (OrderEventEnum.ACCEPTED, "OLATE")
    elif queued:
        retry.assert_awaited_once()
        assert retry.await_args is not None
        assert retry.await_args.args[0].client_order_id == cid
        assert retry.await_args.args[1:] == (OrderEventEnum.REJECTED,)
    else:
        retry.assert_not_awaited()
    assert executor._unpublished_rejections == {}


@pytest.mark.parametrize("change", ["unbound", "rotated", "ledger"])
async def test_dispatched_absence_loses_authority_during_lookup(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """Discard a prior negative if the final fenced read cannot prove eligibility.

    Given: One prior absence for an expired send.
    When: The lookup loses its credential binding or the ledger fails.
    Then: The sweep neither rejects nor carries forward an authoritative count.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    _Clock.offset = timedelta(minutes=3)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    cid = request.client_order_id
    executor._dispatched_absence_counts[cid] = 1

    async def negative(client_id: str, instrument: str) -> None:
        """Invalidate the prior eligibility classification before returning."""
        del client_id, instrument
        if change == "unbound":
            executor._credential_version = None
        elif change == "rotated":
            await _rotate_credential(wallet_case)
        else:
            monkeypatch.setattr(LiveWalletStore, "has_acceptance", AsyncMock(side_effect=OSError))

    lookup.side_effect = negative
    await executor._verify_unresolved_dispatched(set())
    lookup.assert_awaited_once()
    assert cid not in executor._dispatched_absence_counts
    publish.assert_not_awaited()


@pytest.mark.parametrize("path", ["ambiguous", "dispatched"])
async def test_absence_rejection_commits_before_unfenced_publication(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Commit the rejection under the fence and publish it with no lock held.

    Given: An expired claim with two negative venue answers.
    When: The executor announces the rejection.
    Then: At publication the rejection is visible to other writers and the fence is released.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    _Clock.offset = timedelta(minutes=3)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    checks: list[AsyncSession] = []
    seen: list[tuple[bool, list[str]]] = []
    original = LiveWalletStore.has_acceptance

    async def track_check(store: LiveWalletStore, client_id: str) -> bool:
        """Track the real transaction of each acceptance check."""
        checks.append(store.session)
        return await original(store, client_id)

    async def publish_rejection(order: OrderRequestData, event: OrderEventEnum) -> bool:
        """Observe the fence and the durable rejection from another connection."""
        assert order.client_order_id == cid and event == OrderEventEnum.REJECTED
        events = await wallet_case.rival.get_order_lifecycle_events([cid])
        seen.append((checks[-1].in_transaction(), [entry["event_type"] for entry in events]))
        return True

    monkeypatch.setattr(LiveWalletStore, "has_acceptance", track_check)
    lookup.side_effect = None
    lookup.return_value = None
    publish.side_effect = publish_rejection
    if path == "ambiguous":
        monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
        order = order_request_from_command(command)
        pending = PendingOrderState(request=order, submit_ambiguous=True)
        assert await executor._verify_ambiguous_submit(order, pending, None)
    else:
        await executor._verify_unresolved_dispatched(set())
        await executor._verify_unresolved_dispatched(set())
    publish.assert_awaited_once()
    assert seen == [(False, ["order_rejected"])]
    assert executor._unpublished_rejections == {}


@pytest.mark.parametrize("committed", [False, True])
async def test_ambiguous_rejection_heals_failed_commit_under_wallet_fence(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    """Retry ambiguous rejection without duplicating a committed rejection.

    Given: Two authoritative absences and a failing rejection transaction or lost commit reply.
    When: The verifier runs again after the database recovers.
    Then: REJECTED goes out once the rejection is durable, the pending order is released
        and exactly one durable rejection remains.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0))
    pending = PendingOrderState(request=order, submit_ambiguous=True, unknown_published=True)
    executor.pending_orders[cid] = pending
    insert = wallet_case.primary.insert_venue_event_in_transaction

    async def lose_commit(session: AsyncSession, row: VenueEventInsertRow) -> VenueEvent:
        """Either roll back a flushed rejection or lose its successful commit reply."""
        await insert(session, row)
        if committed:
            await session.commit()
        raise OSError("commit failed")

    with monkeypatch.context() as patch:
        patch.setattr(wallet_case.primary, "insert_venue_event_in_transaction", lose_commit)
        assert not await executor._verify_ambiguous_submit(order, pending, None)
    assert executor.pending_orders[cid] is pending
    assert publish.await_count == int(committed)
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert len(events) == int(committed)
    assert await executor._verify_ambiguous_submit(order, pending, None)
    assert cid not in executor.pending_orders
    publish.assert_awaited_once_with(order, OrderEventEnum.REJECTED)
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


async def test_ambiguous_absence_streak_resets_when_eligibility_changes(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require consecutive negatives with uninterrupted claim eligibility.

    Given: An expired claim and three negative lookups.
    When: The settlement delay protects the claim during the second response.
    Then: The third lookup cannot combine with the first to reject the order.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    _Clock.offset = timedelta(minutes=2)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)

    async def negative(client_id: str, instrument: str) -> None:
        """Extend the delay temporarily during the second lookup."""
        del client_id, instrument
        delay = "150" if lookup.await_count == 2 else "60"
        await wallet_case.set_value("live_wallet_settlement_delay_seconds", delay)

    lookup.side_effect = negative
    monkeypatch.setattr(executor, "_ambiguous_verify_delays", lambda _: (0, 0, 0))
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    assert not await executor._verify_ambiguous_submit(order, pending, None)
    assert lookup.await_count == 3
    publish.assert_not_awaited()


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
    recipients, page_send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    monkeypatch.setattr(client_b, "find_order_by_client_id", lookup)
    lookup.side_effect = None
    lookup.return_value = None
    for _ in range(2):
        await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert claimed.client_order_id not in executor._dispatched_absence_counts
    publish.assert_not_awaited()
    assert page_send.await_args is not None
    assert page_send.await_args.args[1].issue_kind == "claim_account_mismatch"
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert len(alerts) == len(recipients)
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert all(alert.is_safety_critical and "account" in alert.body for alert in alerts)
    key = f"live_wallet_claim_account_mismatch.{rotated.wallet_public_id}.{claimed.client_order_id}"
    assert {alert.dedup_key for alert in alerts} == {key}


async def test_account_mismatch_page_after_lost_account_release(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original account warning accurate after an operator release.

    Given: A send claim with an unknown outcome on an unreachable account.
    When: An operator releases the reservation and the dispatch sweep sees the claim.
    Then: The alert explains the mismatch without claiming capacity is still reserved.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    rotated = await _rotate_credential(wallet_case)
    client = KrakenAccount(iban=ACCOUNT_B).client(monkeypatch)
    gate = KrakenWalletAdmission(wallet_case.primary, client, rotated)
    async with wallet_case.primary.live_wallet_writer(rotated.wallet_public_id) as session:
        await gate.release(session, cid, account_lost=True)
        await session.commit()
    assert await wallet_case.facts(cid) == {"started", "closed"}
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor._credential_version = rotated
    executor.exchange_client = client
    monkeypatch.setattr(client, "find_order_by_client_id", lookup)
    recipients, _ = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    await executor._verify_unresolved_dispatched(set())
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    publish.assert_not_awaited()
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert len(alerts) == len(recipients)
    for alert in alerts:
        assert "remains reserved" not in alert.body
        assert "original account" in alert.body and cid in alert.body


async def test_stale_replay_waits_for_claim_fence_and_drops(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serialize a stale replay against an in-progress claim on the wallet fence.

    Given: One executor holding the wallet fence while committing a send claim.
    When: Another executor receives a stale replay of the same order during the claim.
    Then: The stale replay blocks on the fence, sees the committed claim, drops without
        a venue lookup or rejection, and the original send succeeds.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)

    rival_executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    rival_executor.repository = wallet_case.rival
    lookup.side_effect = None
    lookup.return_value = None

    started_recorded = asyncio.Event()
    holding = asyncio.Event()
    release = asyncio.Event()
    record_fact, commit = LiveWalletStore.record_fact, AsyncSession.commit

    def noted(
        store: LiveWalletStore,
        client_id: str,
        fact: str,
        detail: JsonObject | None = None,
        *,
        recorded_at: datetime | None = None,
    ) -> None:
        """Pause the claim transaction right after staging the started fact."""
        record_fact(store, client_id, fact, detail, recorded_at=recorded_at)
        if fact == "started":
            started_recorded.set()

    async def held_commit(session: AsyncSession) -> None:
        """Keep the claim fence until the stale replay has queued behind it."""
        if started_recorded.is_set() and not holding.is_set():
            await session.flush()
            holding.set()
            await release.wait()
        await commit(session)

    with monkeypatch.context() as patch:
        patch.setattr(LiveWalletStore, "record_fact", noted)
        patch.setattr(AsyncSession, "commit", held_commit)
        claimer = asyncio.create_task(wallet_case.gate().submit(request))
        stale_replay: asyncio.Task[None] | None = None
        try:
            await holding.wait()
            stale_replay = asyncio.create_task(rival_executor._process_order(order))
            await asyncio.sleep(0.2)
            assert not stale_replay.done()
            publish.assert_not_awaited()
            lookup.assert_not_awaited()
        finally:
            release.set()
            pending_tasks = [claimer] if stale_replay is None else [claimer, stale_replay]
            await asyncio.gather(*pending_tasks)

    wallet_case.venue.create_order.assert_awaited_once()
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    assert await wallet_case.facts(request.client_order_id) == {"started"}


async def test_stale_reject_closes_reservation_and_blocks_later_replay(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close the reservation before rejecting a stale frame so replays can never send.

    Given: An unclaimed Kraken order whose frame arrives past the dispatch TTL while
        venue lookups fail.
    When: The executor processes the stale frame and later receives a fresh replay.
    Then: The stale frame closes the reservation and rejects without a venue lookup,
        and the later replay cannot claim or place the order.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    stale_order = order_request_from_command(command)

    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await executor._process_order(stale_order)

    lookup.assert_not_awaited()
    assert await wallet_case.facts(request.client_order_id) == {"closed"}
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    events = await wallet_case.primary.get_order_lifecycle_events([request.client_order_id])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]

    fresh_replay = stale_order.model_copy(update={"signaled_at": datetime.now(UTC)})
    publish.reset_mock()
    await executor._process_order(fresh_replay)
    publish.assert_not_awaited()
    wallet_case.venue.create_order.assert_not_awaited()
    with pytest.raises(LiveSubmitRefusalError):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("reason", ["missing", "mismatched"])
async def test_unbound_kraken_executor_drops_without_falling_through(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """Stop frames when Kraken wallet admission is unavailable instead of calling super.

    Given: A Kraken executor with a real client and SQL repository whose credential
        revision is missing or belongs to another wallet.
    When: It receives a stale replay of a claimed order, a fresh order, and a replay
        carrying durable interlock-blocked evidence.
    Then: The first two drop without venue lookup or interlock failure, while the third
        still replays its interrupted disposition through the duplicate guard.
    """
    await wallet_case.observation("0")
    claimed = wallet_case.request(0.1)
    fresh = wallet_case.request(0.1)
    interlocked = wallet_case.request(0.1)
    await _dispatch(wallet_case, claimed, 300, 290)
    await _dispatch(wallet_case, fresh, 5, 1)
    await _dispatch(wallet_case, interlocked, 5, 1)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(claimed)
    wallet_case.venue.create_order.reset_mock()

    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    if reason == "missing":
        executor._credential_version = None
    else:
        executor._credential_version = replace(
            wallet_case.credential, wallet_public_id=str(uuid7())
        )

    claimed_cmd = await wallet_case.primary.get_active_create_command_by_client_order_id(
        claimed.client_order_id, "kraken"
    )
    fresh_cmd = await wallet_case.primary.get_active_create_command_by_client_order_id(
        fresh.client_order_id, "kraken"
    )
    interlocked_cmd = await wallet_case.primary.get_active_create_command_by_client_order_id(
        interlocked.client_order_id, "kraken"
    )
    assert claimed_cmd is not None and fresh_cmd is not None and interlocked_cmd is not None

    await executor._process_order(order_request_from_command(claimed_cmd))
    await executor._process_order(order_request_from_command(fresh_cmd))
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    wallet_case.venue.create_order.assert_not_awaited()
    assert await wallet_case.primary.get_order_lifecycle_events([claimed.client_order_id]) == []
    assert await wallet_case.primary.get_order_lifecycle_events([fresh.client_order_id]) == []
    assert (
        await wallet_case.primary.get_current_trade_command_status(fresh_cmd["public_id"])
        == "dispatched"
    )

    await executor._record_venue_event(
        {
            "event_type": "order_interlock_blocked",
            "exchange_name": "kraken",
            "instrument": interlocked.symbol,
            "client_order_id": interlocked.client_order_id,
            "side": interlocked.side.value,
            "error": "live_trading_halted",
            "strategy_tag": None,
        }
    )
    await executor._process_order(order_request_from_command(interlocked_cmd))
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]


async def test_mock_client_kraken_executor_delegates_process_and_stale_to_super(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep unit-test executors without a real Kraken client on the base class paths.

    Given: A KrakenOrderExecutor wired with a mock exchange client instead of
        KrakenExchangeClient.
    When: It processes a stale order frame.
    Then: ``_process_order``, ``_reject_if_stale`` and the absence publish delegate to the
        base executor, and no wallet rejection queue is read.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    mock_client = MagicMock(find_order_by_client_id=AsyncMock(return_value=None))
    executor.exchange_client = mock_client
    await executor._process_order(order)
    mock_client.find_order_by_client_id.assert_awaited_once()
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    assert await executor._publish_absence_rejection(order)
    publish.assert_awaited_with(order, OrderEventEnum.REJECTED)
    publish.reset_mock()
    await executor._retry_unpublished_rejections()
    publish.assert_not_awaited()


async def test_ambiguous_submit_holds_kraken_absence_until_claim_expires(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep ambiguous-submit verification from rejecting a claimed Kraken order early.

    Given: A claimed Kraken order whose submit failed ambiguously and whose venue
        lookups return None.
    When: ``_verify_ambiguous_submit`` runs immediately, while still within deadline
        plus settlement delay, and then again after the claim expires.
    Then: Absence is ignored before expiry (allowing positive adoption meanwhile) and
        only rejects once the claim reaches CLAIM_EXPIRED.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 10, 5)
    wallet_case.venue.create_order.side_effect = AmbiguousOrderSubmitError(
        request.client_order_id, request.symbol, "response lost"
    )
    with pytest.raises(AmbiguousOrderSubmitError):
        await wallet_case.gate().submit(request)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None

    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    monkeypatch.setattr("snapper.messaging.executors.base.asyncio.sleep", AsyncMock())
    lookup.side_effect = None
    lookup.return_value = None
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    executor.pending_orders[order.client_order_id] = pending

    error = AmbiguousOrderSubmitError(
        request.client_order_id, request.symbol, "venue error", venue_answered=True
    )
    assert await executor._verify_ambiguous_submit(order, pending, error) is False
    publish.assert_not_awaited()
    assert order.client_order_id in executor.pending_orders

    _Clock.offset = deadline + timedelta(seconds=61) - datetime.now(UTC)
    assert await executor._verify_ambiguous_submit(order, pending, None) is True
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.parametrize("case", ["unbound", "rotated", "other_account", "ledger_error", "mock"])
async def test_ambiguous_submit_absence_gate_cases(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Verify every fail-closed and non-wallet branch of Kraken's ambiguous absence gate.

    Given: An expired claimed Kraken order.
    When: ``_verify_ambiguous_submit`` runs with a missing credential, rotated
        credential, wrong Kraken account, unreadable ledger, or mock client.
    Then: Only the non-wallet mock client rejects on absence; every Kraken wallet
        failure holds fail-closed without publishing a rejection.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None
    _Clock.offset = deadline + timedelta(seconds=65) - datetime.now(UTC)

    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    monkeypatch.setattr("snapper.messaging.executors.base.asyncio.sleep", AsyncMock())
    lookup.side_effect = None
    lookup.return_value = None
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    executor.pending_orders[order.client_order_id] = pending

    if case == "unbound":
        executor._credential_version = None
    elif case == "rotated":
        await _rotate_credential(wallet_case)
    elif case == "other_account":
        rotated = await _rotate_credential(wallet_case)
        client_b = KrakenAccount(iban=ACCOUNT_B).client(monkeypatch)
        monkeypatch.setattr(client_b, "find_order_by_client_id", lookup)
        executor._credential_version = rotated
        executor.exchange_client = client_b
    elif case == "ledger_error":
        monkeypatch.setattr(LiveWalletStore, "send_claim", AsyncMock(side_effect=OSError("db")))
    else:
        executor.exchange_client = MagicMock(find_order_by_client_id=lookup)

    resolved = await executor._verify_ambiguous_submit(order, pending, None)
    if case == "mock":
        assert resolved is True
        assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    else:
        assert resolved is False
        publish.assert_not_awaited()


async def test_ambiguous_submit_still_adopts_found_kraken_order_before_expiry(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep immediate positive adoption working while absence rejection is held.

    Given: A freshly claimed Kraken order whose submit returned an ambiguous error
        even though Kraken accepted the order.
    When: ``_verify_ambiguous_submit`` finds the order on Kraken before expiry.
    Then: It adopts the order immediately without waiting for the claim deadline.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 10, 5)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, lookup, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    monkeypatch.setattr("snapper.messaging.executors.base.asyncio.sleep", AsyncMock())
    adopt = AsyncMock()
    monkeypatch.setattr(executor, "_adopt_found_order", adopt)
    snapshot = ExchangeOrderSnapshot(
        id="OFOUND",
        client_order_id=request.client_order_id,
        symbol=request.symbol,
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.OPEN,
        amount=0.1,
        filled=0.0,
        remaining=0.1,
        price=100.0,
        timestamp=datetime.now(UTC),
    )
    lookup.side_effect = None
    lookup.return_value = snapshot
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    executor.pending_orders[order.client_order_id] = pending

    assert await executor._verify_ambiguous_submit(order, pending, None) is True
    adopt.assert_awaited_once_with(order, pending, snapshot)


def _wire_safety_sidecar(
    wallet_case: WalletCase,
    executor: KrakenOrderExecutor,
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[list[str], AsyncMock]:
    """Connect executor safety pages directly to a real NotifySidecar in memory."""
    recipients = [str(uuid7()), str(uuid7())]
    monkeypatch.setattr(
        wallet_case.primary,
        "list_users_with_permission",
        AsyncMock(return_value=recipients),
    )
    tracker = SequenceTracker()
    sidecar = NotifySidecar(
        MagicMock(),
        wallet_case.primary,
        None,
        "",
        tracker,
        MagicMock(send=AsyncMock(), tracker=tracker),
    )

    async def forward(topic: str, notice: LiveWalletSafetyPage, *, flags: int) -> None:
        """Deliver each published safety notice to the sidecar."""
        del flags
        await sidecar._dispatch(topic, notice.publish_to(topic), datetime.now(UTC))

    send = AsyncMock(side_effect=forward)
    executor.msg_publisher = MagicMock(tracker=SequenceTracker(), send=send)
    return recipients, send


async def test_observation_pages_for_each_accepted_order_on_previous_account(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Escalate unresolved accepted sends when the wallet changes accounts.

    Given: Two accepted orders on the old account and one unclaimed reservation.
    When: The new account attempts two wallet refreshes.
    Then: Each operator gets one page per mismatched claim and capacity remains held.
    """
    await wallet_case.observation("0")
    claimed = [wallet_case.request(0.1), wallet_case.request(0.1)]
    for request in claimed:
        await wallet_case.place(request)
    await wallet_case.command(wallet_case.request(0.1))
    executor = wallet_tests._wallet_executor(wallet_case)
    executor._credential_version = await _rotate_credential(wallet_case)
    executor.exchange_client = KrakenAccount(iban=ACCOUNT_B).client(monkeypatch)
    recipients, send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    for _ in range(2):
        await executor._refresh_kraken_wallet_exposure()
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert {call.args[1].issue_kind for call in send.await_args_list} == {"claim_account_mismatch"}
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
        store = LiveWalletStore(session, wallet_case.credential.wallet_public_id)
        assert await store.last_snapshot() is None
    assert len(alerts) == len(recipients) * len(claimed)
    assert {(alert.user_public_id, alert.dedup_key) for alert in alerts} == {
        (
            user,
            f"live_wallet_claim_account_mismatch.{executor.wallet_public_id}.{request.client_order_id}",
        )
        for request in claimed
        for user in recipients
    }
    for request in claimed:
        assert await wallet_case.facts(request.client_order_id) == {"started"}


@pytest.mark.parametrize("basis", ["never_accepted", "rejected"])
async def test_late_acceptance_pages_and_blocks_new_wallet_submits(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, basis: str
) -> None:
    """Block fresh exposure when an adopted order had already released its reservation.

    Given: A reservation closed on a negative answer and a separate queued reservation.
    When: Kraken identifies the closed order as live and the executor adopts it twice.
    Then: Operators get one safety page each, and a fresh gate refuses admission and send.
    """
    queued = wallet_case.request(0.01)
    await wallet_case.observation("0")
    await wallet_case.command(queued)
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    if basis == "rejected":
        await wallet_case.gate()._close_rejected(cid)
    await wallet_case.observation("0")
    assert await wallet_case.facts(cid) == {"started", "closed"}
    executor, _, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    recipients, _ = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    for _ in range(2):
        await _adopt_live_order(executor, order)
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert len(alerts) == len(recipients)
    assert all(alert.is_safety_critical and cid in alert.body for alert in alerts)
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_accepted"]
    with pytest.raises(CapsViolationError, match="late acceptance"):
        await wallet_case.command(wallet_case.request(0.01), wallet_case.rival)
    wallet_case.venue.create_order.reset_mock(side_effect=True)
    with pytest.raises(LiveSubmitRefusalError, match="late acceptance"):
        await wallet_case.gate(wallet_case.rival).submit(queued)
    wallet_case.venue.create_order.assert_not_awaited()


async def test_late_acceptance_keeps_every_admission_closed_until_release(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep an uncounted late fill from admitting any exposure, even a covered exit.

    Given: A reservation closed as never accepted whose order Kraken later accepts,
        and held inventory that would cover a sell.
    When: A new buy and a covered sell ask for admission, and an operator tries a release.
    Then: Both are refused and release waits for Kraken, so the floor cannot be exceeded.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await wallet_case.observation("0.5")
    assert await wallet_case.facts(cid) == {"started", "closed"}
    executor, _, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await _adopt_live_order(executor, order)
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, order.wallet_public_id)
        assert cid not in await store.reservations()
        assert cid in await store.reservations(include_late=True)
    for request in (wallet_case.request(0.01), wallet_case.request(0.1, OrderSideEnum.SELL)):
        with pytest.raises(CapsViolationError, match="late acceptance"):
            await wallet_case.command(request)
    wallet_case.venue.accept(wallet_case.venue.sent())
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="still shows the order open"):
            await wallet_case.gate().release(session, cid)


async def test_observed_late_acceptance_pages_until_operator_release(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover a safety page from venue evidence and clear the block through operator release.

    Given: A closed reservation whose venue order is later observed open during a snapshot.
    When: An operator tries release while open, after terminal delay in a dry run, and for real.
    Then: The page and submit block persist until the actual release commits.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    gate = wallet_case.gate()
    await gate.refresh()
    assert await wallet_case.facts(cid) == {"started", "closed"}
    venue_id = wallet_case.venue.accept(wallet_case.venue.sent())
    await gate.refresh()
    assert await wallet_case.venue_id(cid) == venue_id
    monkeypatch.setattr(
        wallet_case.primary, "list_users_with_permission", AsyncMock(return_value=[str(uuid7())])
    )
    pages = await build_stalled_fill_alert_rows(wallet_case.primary, _Clock.now(UTC))
    assert len(pages) == 1
    assert pages[0]["dedup_key"] == f"live_wallet_late_acceptance.{order.wallet_public_id}.{cid}"
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="still shows the order open"):
            await gate.release(session, cid)
    wallet_case.venue.finish(venue_id, "0")
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="settlement delay"):
            await gate.release(session, cid)
    await wallet_case.refresh_after(61)
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        await gate.release(session, cid, dry_run=True)
        await session.rollback()
    assert await build_stalled_fill_alert_rows(wallet_case.primary, _Clock.now(UTC)) == pages
    with pytest.raises(CapsViolationError, match="late acceptance"):
        await wallet_case.command(wallet_case.request(0.01))
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        await gate.release(session, cid)
        await session.commit()
    assert await build_stalled_fill_alert_rows(wallet_case.primary, _Clock.now(UTC)) == []
    assert await wallet_case.facts(cid) == {"started", "closed", "terminal", "late_resolved"}
    assert await wallet_case.command(wallet_case.request(0.01))


async def test_unreserved_kraken_command_logs_critical_and_pages(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Escalate an unreserved dispatched Kraken command at CRITICAL level and page operators.

    Given: An old dispatched Kraken command with no live_wallet_reservations row.
    When: Two reconciliation cycles run while venue lookup returns None.
    Then: The first cycle logs CRITICAL once, operators receive one safety-critical
        alert per recipient, and venue lookups still run without counting absence.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    async with wallet_case.primary.session() as session:
        await session.execute(delete(LiveWalletReservation))
        await session.commit()

    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    recipients, page_send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)

    critical_lines: list[str] = []
    sink = logger.add(critical_lines.append, format="{message}", level="CRITICAL")
    try:
        await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
        await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    finally:
        logger.remove(sink)

    assert len(critical_lines) == 1
    assert request.client_order_id in critical_lines[0]
    assert lookup.await_count == 2
    publish.assert_not_awaited()
    assert request.client_order_id not in executor._dispatched_absence_counts
    assert page_send.await_count == 2
    assert page_send.await_args is not None
    topic, notice = page_send.await_args.args
    assert topic == LIVE_WALLET_SAFETY_TOPIC
    assert notice.client_order_id == request.client_order_id
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert len(alerts) == len(recipients)
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert all(alert.is_safety_critical for alert in alerts)
    assert all("no wallet reservation" in alert.body for alert in alerts)


@pytest.mark.parametrize("stale", [False, True])
async def test_transient_material_read_recovers_on_next_sweep(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, stale: bool
) -> None:
    """Keep transient command proof failures retryable.

    Given: A proven unsent command with temporarily unreadable material.
    When: A stale frame or sweep closes the reservation before proof recovers.
    Then: The next sweep releases intent without a false material conflict alert.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    cid = request.client_order_id
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(cid, "kraken")
    assert command is not None
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    _, page_send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(
            wallet_case.primary,
            "require_consistent_trade_command_material",
            AsyncMock(side_effect=OSError),
        )
        if stale:
            assert await executor._reject_if_stale(order_request_from_command(command))
        else:
            await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert await wallet_case.facts(cid) == {"closed"}
    publish.assert_not_awaited()
    await executor._verify_unresolved_dispatched(set())
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    page_send.assert_not_awaited()
    lookup.assert_not_awaited()
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


@pytest.mark.parametrize(("created", "dispatched"), [(900, 300), (300, None)])
async def test_unavailable_unsent_material_pages_after_ten_minutes_and_recovers(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    created: int,
    dispatched: int | None,
) -> None:
    """Page for missing command proof without suppressing later recovery.

    Given: A proven unsent command whose durable material cannot be read.
    When: Proof stays unavailable past ten minutes from dispatch and then recovers.
    Then: Each operator gets one distinct alert and the next sweep can still reject.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, created, dispatched)
    cid = request.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    recipients, send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    monkeypatch.setattr("snapper.messaging.executors.kraken.datetime", _Clock)
    with monkeypatch.context() as patch:
        patch.setattr(
            wallet_case.primary,
            "require_consistent_trade_command_material",
            AsyncMock(side_effect=OSError),
        )
        await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
        assert await wallet_case.facts(cid) == {"closed"}
        send.assert_not_awaited()
        _Clock.offset = timedelta(minutes=5)
        for _ in range(2):
            await executor._verify_unresolved_dispatched(set())
            await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    publish.assert_not_awaited()
    assert send.await_count == 2
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    key = f"live_wallet_material_unavailable.{executor.wallet_public_id}.{cid}"
    assert len(alerts) == len(recipients)
    assert {(alert.user_public_id, alert.dedup_key) for alert in alerts} == {
        (user, key) for user in recipients
    }
    assert all(alert.is_safety_critical and "unavailable" in alert.body for alert in alerts)
    await executor._verify_unresolved_dispatched(set())
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    lookup.assert_not_awaited()


@pytest.mark.parametrize("failure", ["missing", "transport"])
async def test_material_conflict_page_recovers_without_rechecking(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Retry page delivery independently of the durable conflict barrier.

    Given: An unsent command with a proven conflict and no working publisher.
    When: Publication recovers and the same command is swept twice more.
    Then: Each operator receives one durable alert without another material check.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    proof = AsyncMock(side_effect=TradeCommandMaterialChangedError(str(uuid7()), ("post_only",)))
    monkeypatch.setattr(executor, "_require_consistent_command_material", proof)
    broken = AsyncMock(side_effect=OSError("broker unavailable"))
    if failure == "transport":
        executor.msg_publisher = MagicMock(tracker=SequenceTracker(), send=broken)
    await executor._verify_unresolved_dispatched(set())
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert broken.await_count == int(failure == "transport")
    recipients, _ = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    for _ in range(2):
        await executor._verify_unresolved_dispatched(set())
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    proof.assert_awaited_once()
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert len(alerts) == len(recipients)
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert all("conflicting" in alert.body for alert in alerts)


async def test_conflicting_material_command_pages_once_and_stops_rechecking(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page once for a conflicting-material command instead of rechecking every cycle.

    Given: An unsent Kraken command whose durable history has conflicting post_only
        revisions.
    When: Two dispatch-sweep cycles run, and ``_reject_if_stale`` also sees a stale
        copy of the same command.
    Then: Capacity closes on the first cycle, operators receive one safety-critical
        page, and later cycles skip re-evaluating the conflicting command.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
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

    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)

    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    recipients, page_send = _wire_safety_sidecar(wallet_case, executor, monkeypatch)
    material_check = AsyncMock(wraps=executor._require_consistent_command_material)
    monkeypatch.setattr(executor, "_require_consistent_command_material", material_check)

    await executor._verify_unresolved_dispatched(set())
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    await executor._verify_unresolved_dispatched(set())
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)

    assert await wallet_case.facts(request.client_order_id) == {"closed"}
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    material_check.assert_awaited_once()
    assert page_send.await_count == 2
    assert await executor._reject_if_stale(order) is True
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert page_send.await_count == 3
    material_check.assert_awaited_once()

    async with wallet_case.primary.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert len(alerts) == len(recipients)
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert all(alert.is_safety_critical for alert in alerts)
    assert all("conflicting" in alert.body.lower() for alert in alerts)


@pytest.mark.parametrize("case", ["ttl_disabled", "fresh", "unbound", "close_error", "conflict"])
async def test_reject_if_stale_edge_cases_for_kraken(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Exercise non-stale, fail-closed and material-conflict branches in Kraken _reject_if_stale.

    Given: A Kraken wallet executor and a reserved command.
    When: ``_reject_if_stale`` runs with disabled TTL, fresh age, missing credential,
        failing close, or conflicting command history.
    Then: Non-stale frames proceed, failed/unbound closes drop silently, and conflicting
        material releases capacity without publishing a rejection.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    order = order_request_from_command(command)
    executor, lookup, publish = _sweep_executor(
        wallet_case, monkeypatch, ttl=0.0 if case == "ttl_disabled" else 30.0
    )
    if case == "fresh":
        order = order.model_copy(update={"signaled_at": datetime.now(UTC)})
    elif case == "unbound":
        executor._credential_version = None
    elif case == "close_error":
        monkeypatch.setattr(LiveWalletStore, "close_unsent", AsyncMock(side_effect=OSError("db")))
    elif case == "conflict":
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

    consumed = await executor._reject_if_stale(order)
    lookup.assert_not_awaited()
    publish.assert_not_awaited()
    if case in {"ttl_disabled", "fresh"}:
        assert consumed is False
    else:
        assert consumed is True
    expected_facts = {"closed"} if case == "conflict" else set()
    assert await wallet_case.facts(request.client_order_id) == expected_facts


async def _record_unrecorded_acceptance(wallet_case: WalletCase, order: OrderRequestData) -> None:
    """Commit Kraken's acceptance of an order whose orders row was never written."""
    row = wallet_tests._wallet_executor(wallet_case)._venue_event_row(
        {
            "event_type": "order_accepted",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": order.client_order_id,
            "exchange_order_id": "OLATE",
        }
    )
    assert row is not None
    assert not await LiveWalletStore.record_acceptance(wallet_case.primary, row)


async def _insert_venue_event(wallet_case: WalletCase, params: RecordVenueEventParams) -> None:
    """Insert one executor venue event for the fixture wallet."""
    row = wallet_tests._wallet_executor(wallet_case)._venue_event_row(params)
    assert row is not None
    await wallet_case.primary.insert_venue_event(row)


async def test_adopted_partial_fill_is_not_booked_twice(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a fill the engine already booked out of an adopted order's corrective.

    Given: An accepted order without an orders row whose 0.04 fill reached the engine,
        and which Kraken then filled to 0.10 while the executor was down.
    When: Reconciliation adopts the order by client ID.
    Then: The engine, deduplicating by trade ID, books exactly 0.10.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _record_unrecorded_acceptance(wallet_case, order)
    await _insert_venue_event(
        wallet_case,
        {
            "event_type": "fill_observed",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": cid,
            "exchange_order_id": "OLATE",
            "side": order.side,
            "exec_id": "T1",
            "fill_size": 0.04,
            "cum_fill_size": 0.04,
            "fill_price": 100.0,
        },
    )
    executor, lookup, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    filled = replace(_filled_snapshot(order), fee=0.08, fee_currency="EUR")
    monkeypatch.setattr(wallet_case.client, "repository", wallet_case.primary)
    monkeypatch.setattr(wallet_case.client, "_tracker", SequenceTracker())
    monkeypatch.setattr(wallet_case.client, "get_order", AsyncMock(return_value=filled))
    lookup.side_effect = None
    lookup.return_value = filled
    executions = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_execution", executions)
    await executor._recover_unrecorded_orders(set())
    booked = {"T1": 0.04}
    for call in executions.await_args_list:
        booked.setdefault(call.args[1].trade_id, call.args[1].last_size)
    assert sum(booked.values()) == pytest.approx(0.1)
    assert cid not in executor.pending_orders


async def _record_unrecorded_partial_fill(wallet_case: WalletCase, order: OrderRequestData) -> None:
    """Commit an acceptance without an orders row and the 0.04 fill the engine booked."""
    await _record_unrecorded_acceptance(wallet_case, order)
    await _insert_venue_event(
        wallet_case,
        {
            "event_type": "fill_observed",
            "exchange_name": "kraken",
            "instrument": order.instrument,
            "client_order_id": order.client_order_id,
            "exchange_order_id": "OLATE",
            "side": order.side,
            "exec_id": "T1",
            "fill_size": 0.04,
            "cum_fill_size": 0.04,
            "fill_price": 100.0,
        },
    )


def _live_fill(order: OrderRequestData, exec_id: str, cum: float, last: float) -> ExecutionUpdate:
    """Return a live Kraken fill frame for the adopted order."""
    return ExecutionUpdate(
        order_id="OLATE",
        exec_type="trade",
        exec_id=exec_id,
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        cum_qty=cum,
        last_qty=last,
        last_price=100.0,
    )


def _engine_ledger(
    executor: KrakenOrderExecutor, monkeypatch: pytest.MonkeyPatch, *, failures: int = 0
) -> dict[str, float]:
    """Book published fills once per trade ID, as the engine does, after the given failures.

    The 0.04 fill that reached the engine before the restart is already booked.
    """
    booked = {"T1": 0.04}
    remaining = [failures]

    async def publish(topic: str, fill: ExecutionData) -> bool:
        """Refuse the first publications, then book by trade ID."""
        del topic
        if remaining[0] > 0:
            remaining[0] -= 1
            return False
        if fill.trade_id is not None and fill.last_size is not None:
            booked.setdefault(fill.trade_id, fill.last_size)
        return True

    monkeypatch.setattr(executor, "_publish_execution", publish)
    return booked


def _venue_reads(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, snapshot: ExchangeOrderSnapshot
) -> None:
    """Let Kraken list no open orders and report the given order by ID."""
    monkeypatch.setattr(wallet_case.client, "repository", wallet_case.primary)
    monkeypatch.setattr(wallet_case.client, "_tracker", SequenceTracker())
    monkeypatch.setattr(wallet_case.client, "get_order", AsyncMock(return_value=snapshot))
    monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(return_value=[]))


@pytest.mark.parametrize("race", ["live_fill", "failed_replay"])
async def test_adopted_fill_replay_precedes_live_fills_and_retries(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, race: str
) -> None:
    """Replay an adopted order's durable fills before any live fill or corrective.

    Given: An accepted order without an orders row whose 0.04 fill reached the engine,
        and which Kraken then filled to 0.10 while the executor was down.
    When: Reconciliation adopts it while a live 0.10 cumulative arrives with the
        acceptance, or while the first replay of the 0.04 fill fails.
    Then: The live fill books only its remainder, or the order waits for the replay
        retry before the corrective, so the engine books exactly 0.10.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _record_unrecorded_partial_fill(wallet_case, order)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    filled = replace(_filled_snapshot(order), fee=0.08, fee_currency="EUR")
    _venue_reads(wallet_case, monkeypatch, filled)
    lookup.side_effect = None
    lookup.return_value = filled
    booked = _engine_ledger(executor, monkeypatch, failures=int(race == "failed_replay"))

    async def status(
        frame: OrderRequestData, event: OrderEventEnum, *args: object, **kw: str | None
    ) -> bool:
        """Deliver the live fill while the acceptance is being published."""
        del frame, args, kw
        if race == "live_fill" and event == OrderEventEnum.ACCEPTED:
            await executor._process_execution(_live_fill(order, "T2", 0.1, 0.06))
        return True

    publish.side_effect = status
    await executor._recover_unrecorded_orders(set())
    if race == "failed_replay":
        assert booked == {"T1": 0.04}
        assert cid in executor.pending_orders
        await executor._reconcile_order_reads(wallet_case.client, "kraken")
    assert sum(booked.values()) == pytest.approx(0.1)
    assert cid not in executor.pending_orders


async def test_adoption_with_unreadable_fill_history_stays_tracked(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Track an adopted order whose fill history cannot be read yet, and book nothing.

    Given: An accepted order without an orders row whose 0.04 fill reached the engine,
        and which Kraken filled to 0.10 while the executor was down.
    When: Adoption repairs the orders row but cannot read the fill history, a live 0.08
        cumulative arrives, and a later reconciliation can read the history again.
    Then: The order stays tracked and nothing is booked until the history is read;
        then the engine books exactly 0.10 and the order ends.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _record_unrecorded_partial_fill(wallet_case, order)
    executor, lookup, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    filled = replace(_filled_snapshot(order), fee=0.08, fee_currency="EUR")
    _venue_reads(wallet_case, monkeypatch, filled)
    lookup.side_effect = None
    lookup.return_value = filled
    booked = _engine_ledger(executor, monkeypatch)
    with monkeypatch.context() as patch:
        patch.setattr(
            wallet_case.primary,
            "get_fill_venue_events_for_order",
            AsyncMock(side_effect=OSError("database unavailable")),
        )
        await executor._recover_unrecorded_orders(set())
        assert cid in executor.pending_orders
        await executor._process_execution(_live_fill(order, "T2", 0.08, 0.04))
        await executor._reconcile_order_reads(wallet_case.client, "kraken")
    assert booked == {"T1": 0.04}
    assert cid in executor.pending_orders
    await executor._reconcile_order_reads(wallet_case.client, "kraken")
    assert booked["T2"] == pytest.approx(0.04)
    assert sum(booked.values()) == pytest.approx(0.1)
    assert cid not in executor.pending_orders


@pytest.mark.parametrize("evidence", ["open_order", "unstored_venue_id", "venue_id_store_fails"])
async def test_reconciliation_reads_kraken_before_queued_rejections(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, evidence: str
) -> None:
    """Gather the acceptance evidence of a cycle before publishing a queued rejection.

    Given: A committed rejection whose REJECTED publication failed, for an order that
        Kraken in fact accepted: Kraken lists it as open, or the executor holds its
        Kraken ID only in memory, and storing that ID may fail again.
    When: Reconciliation runs one cycle.
    Then: REJECTED is never published. The engine is re-armed once the acceptance is
        stored, and the rejection stays queued while it is not.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    listed = replace(_live_snapshot(order), timestamp=datetime.now(UTC).timestamp())
    _venue_reads(wallet_case, monkeypatch, listed)
    if evidence == "open_order":
        monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(return_value=[listed]))
    else:
        executor._pending_kraken_order_ids[cid] = "OLATE"
    if evidence == "venue_id_store_fails":
        monkeypatch.setattr(
            KrakenWalletAdmission, "remember_pending_orders", AsyncMock(side_effect=OSError)
        )
    monkeypatch.setattr(wallet_case.client, "get_balance", AsyncMock(return_value={}))
    assert await executor._reconcile_with_exchange_unlocked()
    events = [call.args[1] for call in publish.await_args_list]
    assert OrderEventEnum.REJECTED not in events
    stored = evidence != "venue_id_store_fails"
    assert (OrderEventEnum.ACCEPTED in events) is stored
    assert ("reject_published" in await wallet_case.facts(cid)) is stored


def _accept_event(order: OrderRequestData) -> RecordVenueEventParams:
    """Return the acceptance event of the order as Kraken placed it."""
    return {
        "event_type": "order_accepted",
        "exchange_name": "kraken",
        "instrument": order.instrument,
        "client_order_id": order.client_order_id,
        "exchange_order_id": "OLATE",
    }


@pytest.mark.parametrize("evidence", ["unhealed_acceptance", "unstored_venue_id", "tracked"])
async def test_queued_rejection_waits_for_in_memory_acceptance(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, evidence: str
) -> None:
    """Hold a queued rejection while this executor knows the order was accepted.

    Given: A committed rejection whose publication failed, and an acceptance that this
        executor holds only in memory because its write failed.
    When: Reconciliation retries the rejection.
    Then: Neither REJECTED nor the re-arm is sent, and the rejection stays queued.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    if evidence == "unhealed_acceptance":
        executor._unhealed_accept_events[cid] = _accept_event(order)
    elif evidence == "unstored_venue_id":
        executor._pending_kraken_order_ids[cid] = "OLATE"
    else:
        executor.pending_orders[cid] = PendingOrderState(request=order, exchange_order_id="OLATE")
    await executor._retry_unpublished_rejections()
    publish.assert_not_awaited()
    assert "reject_published" not in await wallet_case.facts(cid)


@pytest.mark.parametrize("readable", [True, False])
async def test_acceptance_retry_after_rejection_rearms_the_engine(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, readable: bool
) -> None:
    """Re-arm the engine when an acceptance heals after the order was rejected.

    Given: A committed rejection, and an acceptance whose write failed, so its
        ordinary ACCEPTED was deferred.
    When: Reconciliation heals the acceptance write, and the rejection can be read
        or its read fails.
    Then: The ACCEPTED it publishes carries the adopted re-arm reason either way.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    executor.pending_orders[cid] = PendingOrderState(
        request=order,
        exchange_order_id="OLATE",
        accept_event_pending=True,
        deferred_wallet_acceptance="ordinary",
    )
    executor._unhealed_accept_events[cid] = _accept_event(order)
    if not readable:
        monkeypatch.setattr(wallet_case.primary, "has_venue_event", AsyncMock(side_effect=OSError))
    await executor._retry_accept_event(cid)
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert publish.await_args.args[1:] == (OrderEventEnum.ACCEPTED, "OLATE")
    assert publish.await_args.kwargs == {"reason": "adopted"}
    assert cid not in executor._unhealed_accept_events


async def _reject_while_broker_is_down(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, order: OrderRequestData
) -> None:
    """Commit an absence rejection whose REJECTED publication fails."""
    executor, lookup, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0, published=False)
    lookup.side_effect = None
    lookup.return_value = None
    await executor._verify_unresolved_dispatched(set())
    await executor._verify_unresolved_dispatched(set())
    events = await wallet_case.primary.get_order_lifecycle_events([order.client_order_id])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


async def test_committed_rejection_is_published_after_restart(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deliver a committed rejection that an executor crash left unpublished.

    Given: An absence rejection committed while the broker refused REJECTED.
    When: A restarted executor runs its reconciliation retries twice.
    Then: REJECTED reaches the engine once and its delivery is recorded durably.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    restarted, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await restarted._retry_unpublished_rejections()
    await restarted._retry_unpublished_rejections()
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert publish.await_args.args[0].client_order_id == cid
    assert publish.await_args.args[1:] == (OrderEventEnum.REJECTED,)
    assert {"reject_queued", "reject_published"} <= await wallet_case.facts(cid)
    assert restarted._unpublished_rejections == {}


async def _record_terminal_evidence(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    order: OrderRequestData,
    evidence: str,
) -> None:
    """Record one kind of proof that Kraken finished the order."""
    cid = order.client_order_id
    if evidence in {"event", "filled_fill"}:
        filled = evidence == "filled_fill"
        await _insert_venue_event(
            wallet_case,
            {
                "event_type": "fill_observed" if filled else "order_terminal",
                "exchange_name": "kraken",
                "instrument": order.instrument,
                "client_order_id": cid,
                "exchange_order_id": "OLATE",
                "status": "filled" if filled else "closed",
            },
        )
    elif evidence == "closed_order":
        monkeypatch.setattr(wallet_case.client, "repository", wallet_case.primary)
        monkeypatch.setattr(wallet_case.client, "_tracker", SequenceTracker())
        request = _exchange_order_request_from_core(order, order.wallet_public_id)
        assert await wallet_case.client._log_order_to_db(request, _filled_snapshot(order))
    elif evidence == "filled_command":
        async with wallet_case.primary.session() as session:
            await session.execute(
                update(TradeCommand)
                .where(TradeCommand.client_order_id == cid)
                .values(status="filled", exchange_order_id="OLATE")
            )
            await session.commit()
    else:
        async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
            store = LiveWalletStore(session, order.wallet_public_id)
            detail: JsonObject | None = {"exchange_id": "OLATE", "filled": "0.1"}
            store.record_fact(cid, evidence, detail if evidence == "terminal" else None)
            await session.commit()


@pytest.mark.parametrize(
    "evidence",
    ["event", "terminal", "filled_fill", "unusable_report", "closed_order", "filled_command"],
)
async def test_committed_rejection_never_rearms_a_terminal_order(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, evidence: str
) -> None:
    """Withhold the adopted re-arm for an order that Kraken already finished.

    Given: An unpublished committed rejection, then a venue ID and proof that the order
        finished: a terminal event or report, a filled fill, an unusable report, or a
        closed order or command row.
    When: Reconciliation retries the publication.
    Then: Neither REJECTED nor ACCEPTED is sent, operators are paged and the queue drains.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    await wallet_case.gate(wallet_case.rival)._remember_order(cid, "OLATE")
    await _record_terminal_evidence(wallet_case, monkeypatch, order, evidence)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    page = MagicMock()
    monkeypatch.setattr(executor, "_schedule_wallet_safety_page", page)
    await executor._retry_unpublished_rejections()
    await executor._retry_unpublished_rejections()
    publish.assert_not_awaited()
    page.assert_called_once()
    assert "reject_published" in await wallet_case.facts(cid)


@pytest.mark.parametrize("committed", [False, True])
async def test_dispatched_rejection_publishes_what_is_durable(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, committed: bool
) -> None:
    """Publish a dispatched-sweep rejection whose commit reply was lost.

    Given: Two authoritative absences and a rejection commit that fails or loses its reply.
    When: The dispatched sweep releases the wallet fence.
    Then: REJECTED goes out exactly when the rejection is durable, and the sweep stops.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    lookup.side_effect = None
    lookup.return_value = None
    insert = wallet_case.primary.insert_venue_event_in_transaction

    async def lose_commit(session: AsyncSession, row: VenueEventInsertRow) -> VenueEvent:
        """Either roll back a flushed rejection or lose its successful commit reply."""
        await insert(session, row)
        if committed:
            await session.commit()
        raise OSError("commit failed")

    with monkeypatch.context() as patch:
        patch.setattr(wallet_case.primary, "insert_venue_event_in_transaction", lose_commit)
        await executor._verify_unresolved_dispatched(set())
        await executor._verify_unresolved_dispatched(set())
    events = await wallet_case.primary.get_order_lifecycle_events([cid])
    assert len(events) == int(committed)
    assert [call.args[1] for call in publish.await_args_list] == (
        [OrderEventEnum.REJECTED] if committed else []
    )
    assert executor._unpublished_rejections == {}


@pytest.mark.parametrize("evidence", ["fill_observed", "order_terminal", "command"])
async def test_late_fill_evidence_keeps_admission_closed(
    wallet_case: WalletCase, evidence: str
) -> None:
    """Treat a late fill or terminal report like a late acceptance.

    Given: A reservation closed as never accepted.
    When: A fill or terminal event, or the command, later names a Kraken order.
    Then: The order counts again and admission is refused until operator release.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await wallet_case.observation("0.5")
    assert await wallet_case.facts(cid) == {"started", "closed"}
    if evidence == "command":
        async with wallet_case.primary.session() as session:
            await session.execute(
                update(TradeCommand)
                .where(TradeCommand.client_order_id == cid)
                .values(exchange_order_id="OLATE")
            )
            await session.commit()
    else:
        await _insert_venue_event(
            wallet_case,
            {
                "event_type": evidence,
                "exchange_name": "kraken",
                "instrument": order.instrument,
                "client_order_id": cid,
                "exchange_order_id": "OLATE",
                "cum_fill_size": 0.1,
            },
        )
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, order.wallet_public_id)
        assert await store.has_late_acceptance(cid)
        assert cid in await store.reservations(include_late=True)
    with pytest.raises(CapsViolationError, match="late acceptance"):
        await wallet_case.command(wallet_case.request(0.01))


async def test_late_acceptance_keeps_its_kraken_account(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the account of an unreleased late acceptance from changing hands.

    Given: A reservation closed as never accepted whose order Kraken later accepted.
    When: The wallet's key names another account, or another wallet asks for this one.
    Then: The account change is refused and this wallet still holds the account.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await wallet_case.observation("0")
    executor, _, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await _adopt_live_order(executor, order)
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, order.wallet_public_id)
        assert cid not in await store.reservations()
        send = await store.send_claim(cid)
        assert send is not None
        with pytest.raises(WalletAccountChangedError):
            await store.require_resolved_account("OTHER")
        session.add(
            LiveWalletObservation(
                wallet_id=order.wallet_public_id,
                observed_at=datetime.now(UTC),
                account_id="OTHER",
                evidence=None,
                spent=False,
            )
        )
        await session.flush()
        assert await store._uses_account(send.account_id)


@pytest.mark.parametrize("failure", ["queue_read", "command_missing", "mark_write"])
async def test_queued_rejection_stays_queued_when_delivery_cannot_finish(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Keep a committed rejection queued until its delivery is durably marked.

    Given: A committed rejection whose first publication failed.
    When: A restarted executor cannot read the queue, rebuild the order or mark it published.
    Then: Nothing is marked published, and a later retry delivers REJECTED once.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    await _reject_while_broker_is_down(wallet_case, monkeypatch, order)
    restarted, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    with monkeypatch.context() as patch:
        if failure == "queue_read":
            patch.setattr(LiveWalletStore, "unpublished_rejections", AsyncMock(side_effect=OSError))
        elif failure == "command_missing":
            patch.setattr(
                wallet_case.primary,
                "get_active_create_command_by_client_order_id",
                AsyncMock(return_value=None),
            )
        else:
            patch.setattr(
                LiveWalletStore, "record_rejection_published", AsyncMock(side_effect=OSError)
            )
        await restarted._retry_unpublished_rejections()
    assert "reject_published" not in await wallet_case.facts(cid)
    assert publish.await_count == int(failure == "mark_write")
    publish.reset_mock()
    await restarted._retry_unpublished_rejections()
    publish.assert_awaited_once()
    assert "reject_published" in await wallet_case.facts(cid)
    assert restarted._unpublished_rejections == {}


async def test_rejection_queue_marks_are_written_once(wallet_case: WalletCase) -> None:
    """Accept a repeated delivery mark and refuse a rejection without a client ID.

    Given: A committed rejection already marked published.
    When: The mark is written again, and a rejection row lacks its client ID.
    Then: One mark remains, and the client-less rejection is refused before any write.
    """
    order = await _expired_order(wallet_case)
    cid = order.client_order_id
    async with wallet_case.primary.live_wallet_writer(order.wallet_public_id) as session:
        row = wallet_tests._wallet_executor(wallet_case)._venue_event_row(
            {
                "event_type": "order_rejected",
                "exchange_name": "kraken",
                "instrument": order.instrument,
                "client_order_id": cid,
            }
        )
        assert row is not None
        await LiveWalletStore.record_rejection(wallet_case.primary, session, row)
        with pytest.raises(ValueError, match="client order ID"):
            await LiveWalletStore.record_rejection(
                wallet_case.primary,
                session,
                {**row, "client_order_id": None, "exchange": "other"},
            )
    for _ in range(2):
        await LiveWalletStore.record_rejection_published(
            wallet_case.primary, order.wallet_public_id, cid
        )
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, order.wallet_public_id)
        assert await store.unpublished_rejections() == []
    assert {"reject_queued", "reject_published"} <= await wallet_case.facts(cid)
