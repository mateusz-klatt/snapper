"""A lost answer to a live order, from the send until the order guard opens or stays."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_store import REJECTION_CONTRADICTED
from snapper.data.order_resolution_store import RELEASED
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.order_resolution_store import unresolved_reason
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_unsent_kraken_order_rejection import _Outage
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

type Outcome = Callable[[_Outage, ExchangeOrderRequest, OrderResolutionGuard], Awaitable[None]]


async def _lose_the_answer(
    case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> tuple[_Outage, ExchangeOrderRequest]:
    """Send one live buy through the real executor and lose Kraken's answer to it.

    The executor then asks Kraken twice for the order and finds nothing, so it
    rejects the order while the wallet still counts it. The minute that it waits
    before it may do that is skipped.
    """
    await case.observation("0")
    executor = wallet_admission_tests._wallet_executor(case)
    send, lookup = AsyncMock(), AsyncMock(return_value=None)
    executor.msg_publisher = MagicMock(send=send)
    monkeypatch.setattr(executor, "_read_live_trading_mode", AsyncMock(return_value="enabled"))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor, "_resolve_dispatch_ttl", lambda: 30.0)
    monkeypatch.setattr(case.client, "find_order_by_client_id", lookup)
    monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0))
    monkeypatch.setattr(type(executor), "LATE_ACCEPTANCE_S", 0.0)
    request = case.request(0.2)
    case.venue.create_order.side_effect = AmbiguousOrderSubmitError(
        request.client_order_id, request.symbol, "lost"
    )
    outage = _Outage(case, executor, send, lookup)
    await outage.dispatched(request, created_s=1, dispatched_s=0)

    await executor._process_order(await outage.frame(request))

    assert lookup.await_count == 2
    assert len(await outage.rejections(request)) == 1
    assert await case.facts(request.client_order_id) == {"started"}
    return outage, request


async def _reason(case: WalletCase, request: ExchangeOrderRequest) -> str | None:
    """Read why the order is unresolved: "open" while it waits, or the kind of its hold."""
    async with case.primary.session() as session:
        return await unresolved_reason(
            session, case.credential.wallet_public_id, "kraken", request.client_order_id
        )


async def _never_accepted(
    outage: _Outage, request: ExchangeOrderRequest, guard: OrderResolutionGuard
) -> None:
    """Kraken lists the order nowhere, so the next buy may go after the wallet's proof."""
    case = outage.case
    await case.refresh_after(100)
    assert await case.facts(request.client_order_id) == {"started", "closed"}

    await guard.sweep()

    assert guard.unresolved_orders() == []
    assert await case.command(case.request(0.1))


async def _accepted(
    outage: _Outage, request: ExchangeOrderRequest, guard: OrderResolutionGuard
) -> None:
    """Kraken shows the order after all and later lists it nowhere, so the guard stays."""
    case = outage.case
    case.venue.accept(case.venue.sent())
    await case.refresh_after(100)
    case.venue.open.clear()
    for _ in range(3):
        await case.refresh_after(100)
    assert await case.facts(request.client_order_id) == {"started"}

    await guard.sweep()

    assert guard.unresolved_orders() == [request.client_order_id]
    assert await _reason(case, request) == REJECTION_CONTRADICTED
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await case.command(case.request(0.1))


async def _shown_after_the_release(
    outage: _Outage, request: ExchangeOrderRequest, guard: OrderResolutionGuard
) -> None:
    """Kraken shows the order only after the guard has opened, so it closes again at once."""
    case = outage.case
    await case.refresh_after(100)
    await guard.sweep()
    assert guard.unresolved_orders() == []
    case.venue.accept(case.venue.sent())

    await case.refresh_after(100)

    assert await case.facts(request.client_order_id) == {"started", "closed"}
    assert await case.venue_id(request.client_order_id) is not None
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await case.command(case.request(0.1))
    await guard.sweep()
    assert guard.unresolved_orders() == [request.client_order_id]
    assert await _reason(case, request) == REJECTION_CONTRADICTED


async def _filled_after_the_release(
    outage: _Outage, request: ExchangeOrderRequest, guard: OrderResolutionGuard
) -> None:
    """The order comes and fills between two readings, so only its client ID finds it.

    Finding it discards the reading before it. The next buy is refused for that
    at first, and by the guard after the following reading.
    """
    case = outage.case
    await case.refresh_after(100)
    await guard.sweep()
    await case.refresh_after(100)
    assert await case.facts(request.client_order_id) == {"started", "closed"}
    assert guard.unresolved_orders() == []
    case.venue.finish(case.venue.accept(case.venue.sent()), "0.2", record=False)

    await case.refresh_after(100)

    assert await case.facts(request.client_order_id) == {"started", "closed", "terminal"}
    assert await case.venue_id(request.client_order_id) is not None
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await case.command(case.request(0.1))
    case.venue.calls.clear()
    await case.refresh_after(10)
    assert "ClosedOrders" not in case.venue.calls
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await case.command(case.request(0.1))
    await guard.sweep()
    assert guard.unresolved_orders() == [request.client_order_id]
    assert await _reason(case, request) == REJECTION_CONTRADICTED


async def _shown_during_the_next_send(
    outage: _Outage, request: ExchangeOrderRequest, guard: OrderResolutionGuard
) -> None:
    """Kraken shows the order while the next buy claims its send, so that buy stays here."""
    case = outage.case
    await case.refresh_after(100)
    await guard.sweep()
    following = case.request(0.1)
    assert await case.command(following)
    case.venue.accept(case.venue.sent())

    with pytest.raises(DispatchGuardUnavailableError, match="another order is unresolved"):
        await case.gate().submit(following)

    assert "started" not in await case.facts(following.client_order_id)
    await guard.sweep()
    assert request.client_order_id in guard.unresolved_orders()
    assert await _reason(case, request) == REJECTION_CONTRADICTED


async def _assert_guard_follows_kraken(
    case: WalletCase, monkeypatch: pytest.MonkeyPatch, outcome: Outcome
) -> None:
    """Prove that the rejection alone opens nothing, then check one outcome at Kraken."""
    outage, request = await _lose_the_answer(case, monkeypatch)
    guard = OrderResolutionGuard(OrderResolutionStore(case.primary))
    for _ in range(3):
        await guard.sweep()
    assert guard.unresolved_orders() == [request.client_order_id]
    assert await _reason(case, request) == "open"
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await case.command(case.request(0.1))

    await outcome(outage, request, guard)

    await outage.executor._process_order(await outage.frame(request))
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await case.gate(case.rival).submit(request)
    case.venue.create_order.assert_awaited_once()


_OUTCOMES = [
    _never_accepted,
    _accepted,
    _shown_after_the_release,
    _filled_after_the_release,
    _shown_during_the_next_send,
]


@pytest.mark.parametrize("outcome", _OUTCOMES)
async def test_guard_after_a_lost_answer_follows_kraken(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, outcome: Outcome
) -> None:
    """The guard opens without a person only when Kraken provably has no such order.

    Given: A live order whose answer was lost and which the executor found nowhere.
    When: The wallet reads the account after the order's deadline and the settlement delay.
    Then: The guard opens if Kraken never had the order, stays if it had, closes again if
        Kraken shows the order later, and nothing is sent twice.
    """
    await _assert_guard_follows_kraken(wallet_case, monkeypatch, outcome)


async def _assert_lookups_end(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> None:
    """Read the account until nobody asks for an order that Kraken never had."""
    _, request = await _lose_the_answer(case, monkeypatch)
    await case.refresh_after(100)
    lookups = []
    for _ in range(12):
        case.venue.calls.clear()
        await case.refresh_after(66)
        lookups.append(case.venue.calls.count("ClosedOrders"))
    assert lookups == [1] * 9 + [0] * 3
    assert await case.facts(request.client_order_id) == {"started", "closed"}


async def test_absent_order_is_looked_up_for_ten_minutes_only(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An order that Kraken never had costs a few extra reads, and then none.

    Given: A lost answer whose order Kraken lists nowhere, so its reservation closed.
    When: The wallet reads the account every 66 seconds.
    Then: The readings ask for the order for ten minutes and then stop.
    """
    await _assert_lookups_end(wallet_case, monkeypatch)


@pytest.mark.parametrize(("away_s", "found"), [(3600, True), (90000, False)])
async def test_late_order_is_found_after_kraken_was_away(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, away_s: int, found: bool
) -> None:
    """Time in which nobody could ask doesn't count, up to a day.

    Given: A reservation that closed as never accepted, after which Kraken stops answering.
    When: The order fills meanwhile, and Kraken answers again after an hour or after 25 hours.
    Then: The next good reading finds the order after an hour, and not after more than a day.
    """
    _, request = await _lose_the_answer(wallet_case, monkeypatch)
    await wallet_case.refresh_after(100)
    wallet_case.venue.failing.add("OpenOrders")
    for _ in range(10):
        await wallet_case.refresh_after(away_s // 10)
    wallet_case.venue.finish(
        wallet_case.venue.accept(wallet_case.venue.sent()), "0.2", record=False
    )
    wallet_case.venue.failing.clear()

    await wallet_case.refresh_after(60)

    assert ("terminal" in await wallet_case.facts(request.client_order_id)) is found


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_absent_order_is_looked_up_for_ten_minutes_only_on_postgresql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lookups end in the same way on the production database.

    Given: A lost answer whose order Kraken lists nowhere, so its reservation closed.
    When: The wallet reads the account every 66 seconds.
    Then: The readings ask for the order for ten minutes and then stop.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        await _assert_lookups_end(case, monkeypatch)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("outcome", _OUTCOMES)
async def test_guard_after_a_lost_answer_follows_kraken_on_postgresql(
    monkeypatch: pytest.MonkeyPatch, outcome: Outcome
) -> None:
    """The same proof decides on the production database.

    Given: A live order in a PostgreSQL scratch schema whose answer was lost.
    When: The wallet reads the account after the order's deadline and the settlement delay.
    Then: The guard opens if Kraken never had the order, stays if it had, closes again if
        Kraken shows the order later, and nothing is sent twice.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        await _assert_guard_follows_kraken(case, monkeypatch, outcome)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_late_order_waits_for_a_running_proof_on_postgresql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A proof that read the wallet too early can't leave the guard open.

    Given: A proof that has read the closed reservation and hasn't committed its release.
    When: The wallet sees the order open at Kraken.
    Then: The wallet waits for the proof, closes the guard again, and the next buy is refused.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        _, request = await _lose_the_answer(case, monkeypatch)
        await case.refresh_after(100)
        decided, commit = asyncio.Event(), asyncio.Event()
        prove = OrderResolutionStore._prove

        async def held_proof(
            store: OrderResolutionStore, session: AsyncSession, key: GuardKey
        ) -> ResolutionProof:
            """Stop the proof between its decision and its release."""
            proof = await prove(store, session, key)
            decided.set()
            await commit.wait()
            return proof

        with monkeypatch.context() as held:
            held.setattr(OrderResolutionStore, "_prove", held_proof)
            key = GuardKey(case.credential.wallet_public_id, "kraken", request.client_order_id)
            async with asyncio.TaskGroup() as tasks:
                proof = tasks.create_task(
                    OrderResolutionStore(case.primary).prove_and_release(key, datetime.now(UTC))
                )
                await decided.wait()
                case.venue.accept(case.venue.sent())
                wallet = tasks.create_task(case.gate(case.rival).refresh())
                await asyncio.wait({wallet}, timeout=1)
                assert not wallet.done()
                commit.set()
        assert proof.result().outcome == RELEASED

        assert await _reason(case, request) == "open"
        with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
            await case.command(case.request(0.1))
