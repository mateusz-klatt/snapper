"""Kraken orders that provably never left end without any answer from Kraken."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.engine.service import compute_shard_key
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.application.trade.trade_service import TradeService
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors import kraken as kraken_executor
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.schemas.data import OrderRequestData
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade import test_unsent_wallet_reservation_recovery as fence_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

_REJECTED_TOPIC = "orders.events.kraken.BTC-EUR.rejected"
_NEVER_SENT = "command was never sent to Kraken"
_UNSENT_EXIT = (
    f"{_NEVER_SENT}. Check whether the position is still open before submitting another close"
)

type FenceWitness = Callable[[WalletCase, pytest.MonkeyPatch], Awaitable[None]]


@dataclass
class _Outage:
    """The real executor of one live wallet while Kraken answers nothing."""

    case: WalletCase
    executor: KrakenOrderExecutor
    send: AsyncMock
    lookup: AsyncMock

    async def dispatched(
        self,
        request: ExchangeOrderRequest,
        *,
        created_s: float = 200,
        dispatched_s: float | None = 200,
    ) -> str:
        """Commit a live order that left the outbox this long ago, or at an unknown time."""
        now = datetime.now(UTC)
        row = self.case.command_row(request)
        row["created_at"] = now - timedelta(seconds=created_s)
        row["shard_key"] = compute_shard_key(
            instrument=request.symbol,
            exchange="kraken",
            mode="live",
            wallet_public_id=self.case.credential.wallet_public_id,
            strategy_tag=None,
        )
        _, command_id = await insert_wallet_admitted_command(self.case.primary, row)
        dispatched_at = None if dispatched_s is None else now - timedelta(seconds=dispatched_s)
        assert await self.case.primary.update_trade_command_status(
            public_id=command_id,
            new_status="dispatched",
            bus_time=now,
            session_id=str(uuid7()),
            sequence_id=2,
            dispatched_at=dispatched_at,
        )
        return command_id

    async def frame(self, request: ExchangeOrderRequest) -> OrderRequestData:
        """Rebuild the frame that the outbox published for a committed order."""
        command = await self.case.primary.get_active_create_command_by_client_order_id(
            request.client_order_id, "kraken"
        )
        assert command is not None
        return order_request_from_command(command)

    async def cycle(self) -> None:
        """Run one real reconciliation cycle and keep the venue's own failure visible."""
        with pytest.raises(TimeoutError, match="OpenOrders"):
            await self.executor._reconcile_with_exchange()

    def published(self) -> list[str]:
        """List the order topics the executor published."""
        topics = [str(call.args[0]) for call in self.send.await_args_list]
        return [topic for topic in topics if topic.startswith("orders.events.")]

    async def rejections(self, request: ExchangeOrderRequest) -> list[str | None]:
        """Read the durable rejection text of one order."""
        async with self.case.primary.session() as session:
            rows = await session.scalars(
                select(VenueEvent.error).where(
                    VenueEvent.client_order_id == request.client_order_id,
                    VenueEvent.event_type == "order_rejected",
                )
            )
            return list(rows)


async def _take_kraken_down(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> _Outage:
    """Stop every Kraken answer after one good account snapshot."""
    await case.observation("0")
    executor = wallet_admission_tests._wallet_executor(case)
    send, lookup = AsyncMock(), AsyncMock(side_effect=TimeoutError("lookup"))
    executor.msg_publisher = MagicMock(send=send)
    monkeypatch.setattr(executor, "_resolve_dispatch_ttl", lambda: 30.0)
    monkeypatch.setattr(
        case.client, "get_orders", AsyncMock(side_effect=TimeoutError("OpenOrders"))
    )
    monkeypatch.setattr(case.client, "find_order_by_client_id", lookup)
    case.venue.failing = {"GetApiKeyInfo", "OpenOrders", "Balance", "OpenPositions"}
    return _Outage(case, executor, send, lookup)


@pytest.fixture
async def outage(wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> _Outage:
    """Run a real executor on the shared wallet while Kraken is down."""
    return await _take_kraken_down(wallet_case, monkeypatch)


async def _assert_unsent_order_ends(outage: _Outage, age_s: int) -> None:
    """Follow one lost dispatch from its reservation to free capacity."""
    case = outage.case
    await case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    request = case.request(0.6)
    command_id = await outage.dispatched(request, created_s=age_s, dispatched_s=age_s)

    await outage.cycle()

    assert await fence_tests._is_closed_as_never_sent(case, request.client_order_id)
    assert await case.facts(request.client_order_id) == {"closed"}
    assert outage.published() == [_REJECTED_TOPIC]
    assert await outage.rejections(request) == [_NEVER_SENT]
    fold = ReconciliationLoop("kraken", case.primary, MagicMock(spec=TradeService))
    await fold._reconcile_cycle()
    assert await case.primary.get_current_trade_command_status(command_id) == "rejected"
    key = GuardKey(case.credential.wallet_public_id, "kraken", request.client_order_id)
    proof = await OrderResolutionStore(case.primary).prove_and_release(key, datetime.now(UTC))
    assert proof.released

    await outage.cycle()
    assert outage.published() == [_REJECTED_TOPIC]
    case.venue.failing.clear()
    await case.observation("0")
    await case.require_room(1.0)
    case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("ttl", [0.0, 30.0])
@pytest.mark.parametrize("age_s", [200, 7200, 864000])
async def test_unsent_order_ends_during_a_kraken_outage(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch, ttl: float, age_s: int
) -> None:
    """A lost dispatch gives its capacity back at any age and with any dispatch TTL.

    Given: A dispatched live order that was reserved but never claimed for sending.
    When: One reconciliation cycle runs while every Kraken read times out.
    Then: The order is rejected once, its guard is released and its capacity is free again.
    """
    monkeypatch.setattr(outage.executor, "_resolve_dispatch_ttl", lambda: ttl)
    await _assert_unsent_order_ends(outage, age_s)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_unsent_order_ends_on_postgresql(monkeypatch: pytest.MonkeyPatch) -> None:
    """The same recovery works on the production database.

    Given: A dispatched live order that was never claimed, in a PostgreSQL scratch schema.
    When: One reconciliation cycle runs while every Kraken read times out.
    Then: The order is rejected once, its guard is released and its capacity is free again.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        await _assert_unsent_order_ends(await _take_kraken_down(case, monkeypatch), 7200)


async def test_unknown_dispatch_time_counts_from_the_creation(outage: _Outage) -> None:
    """An order without a stored dispatch time is not left behind.

    Given: Two unsent orders without a dispatch time, created 200 and 60 seconds ago.
    When: The step for unsent orders runs.
    Then: Only the older one ends.
    """
    older, younger = outage.case.request(0.1), await outage.case.other_buy(0.1)
    await outage.dispatched(older, dispatched_s=None)
    await outage.dispatched(younger, created_s=60, dispatched_s=None)

    await outage.executor._end_unsent_orders()

    assert await outage.case.facts(older.client_order_id) == {"closed"}
    assert await outage.case.facts(younger.client_order_id) == set()


async def test_executor_drops_a_late_frame_of_a_rejected_unsent_order(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The engine hears nothing more about an order after its rejection.

    Given: A rejected unsent order, a disabled dispatch TTL and Kraken answering again.
    When: The executor processes the order's original frame.
    Then: It publishes nothing, reads no account and sends nothing.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    frame = await outage.frame(request)
    await outage.cycle()
    outage.case.venue.failing.clear()
    outage.case.venue.calls.clear()
    monkeypatch.setattr(outage.executor, "_resolve_dispatch_ttl", lambda: 0.0)

    await outage.executor._process_order(frame)

    assert outage.published() == [_REJECTED_TOPIC]
    assert outage.executor.pending_orders == {}
    assert outage.case.venue.calls == []
    outage.case.venue.create_order.assert_not_awaited()


async def test_late_frame_of_a_rejected_unsent_order_cannot_send(outage: _Outage) -> None:
    """The closed reservation stops a frame that arrives after the rejection.

    Given: An unsent order that the executor has rejected.
    When: Its original frame reaches the wallet gate late, with Kraken answering again.
    Then: The gate refuses it before it reads or sends anything.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    await outage.cycle()
    outage.case.venue.failing.clear()
    outage.case.venue.calls.clear()

    with pytest.raises(LiveSubmitRefusalError):
        await outage.case.gate(outage.case.rival).submit(request)

    assert outage.case.venue.calls == []
    outage.case.venue.create_order.assert_not_awaited()


async def test_claimed_order_is_never_treated_as_unsent(outage: _Outage) -> None:
    """A send claim leaves the order to venue evidence, because it may exist.

    Given: A dispatched order whose claimed submit timed out at Kraken.
    When: A reconciliation cycle and a stale replay of its frame run without Kraken.
    Then: The claim stays, nothing is published and only the replay asked Kraken.
    """
    case = outage.case
    request = case.request(0.2)
    await outage.dispatched(request)
    case.venue.failing.clear()
    case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await case.gate().submit(request)

    await outage.cycle()
    outage.lookup.assert_not_awaited()
    assert await outage.executor._reject_if_stale(await outage.frame(request))

    outage.lookup.assert_awaited_once()
    assert await case.facts(request.client_order_id) == {"started"}
    assert outage.published() == []
    assert await outage.rejections(request) == []
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await case.gate(case.rival).submit(request)
    case.venue.create_order.assert_awaited_once()


def _order_row(case: WalletCase, request: ExchangeOrderRequest) -> Order:
    """Build the local row of an order that Kraken numbered."""
    now = datetime.now(UTC)
    return Order(
        public_id=str(uuid7()),
        instrument_public_id=case.instrument_id,
        mode="live",
        wallet_public_id=case.credential.wallet_public_id,
        client_order_id=request.client_order_id,
        exchange_order_id="OKNOWN",
        created_at=now,
        side="buy",
        order_type="limit",
        size=request.amount,
        price=request.price,
        status="open",
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=now,
    )


def _unknown_event(case: WalletCase, request: ExchangeOrderRequest) -> VenueEvent:
    """Build the event of a submit whose answer was lost."""
    now = datetime.now(UTC)
    return VenueEvent(
        event_type="order_submit_unknown",
        shard_key="wallet-test",
        exchange="kraken",
        instrument="BTC-EUR",
        mode="live",
        side="buy",
        client_order_id=request.client_order_id,
        wallet_public_id=case.credential.wallet_public_id,
        received_at=now,
        timestamp=now,
        session_id=str(uuid7()),
        sequence_id=1,
    )


@pytest.mark.parametrize("evidence", [_order_row, _unknown_event])
async def test_order_with_venue_evidence_keeps_its_reservation(
    outage: _Outage, evidence: Callable[[WalletCase, ExchangeOrderRequest], Order | VenueEvent]
) -> None:
    """Stored signs of the order at Kraken win over a missing claim.

    Given: A dispatched order without a claim, and a stored venue ID or lost submit answer.
    When: A reconciliation cycle runs.
    Then: The reservation keeps counting and no rejection is published.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    async with outage.case.primary.session() as session:
        session.add(evidence(outage.case, request))
        await session.commit()

    await outage.cycle()

    assert await outage.case.facts(request.client_order_id) == set()
    assert outage.published() == []


@pytest.mark.parametrize("held", ["just_dispatched", "tracked"])
async def test_order_still_on_its_way_is_left_alone(outage: _Outage, held: str) -> None:
    """Only an abandoned dispatch ends here.

    Given: An old command that left the outbox seconds ago, or one this executor still tracks.
    When: The step for unsent orders runs.
    Then: The reservation stays open and nothing is published.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(
        request, created_s=7200, dispatched_s=5 if held == "just_dispatched" else 7200
    )
    if held == "tracked":
        outage.executor.pending_orders[request.client_order_id] = PendingOrderState(
            request=await outage.frame(request)
        )

    await outage.executor._end_unsent_orders()

    assert await outage.case.facts(request.client_order_id) == set()
    assert outage.published() == []


async def test_order_tracked_during_the_closure_ends_on_its_own_path(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A frame that starts processing while the closure commits is not rejected here.

    Given: An unsent order whose late frame is tracked during the closure.
    When: The closure returns, and the frame is refused and forgotten before the next pass.
    Then: The first pass publishes nothing and the next one rejects the order.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    frame = await outage.frame(request)
    close = KrakenWalletAdmission.close_unsent

    async def close_while_a_frame_arrives(gate: KrakenWalletAdmission, client_id: str) -> bool:
        """Track the order as the frame handler does before it claims the send."""
        outage.executor.pending_orders[client_id] = PendingOrderState(request=frame)
        return await close(gate, client_id)

    with monkeypatch.context() as arriving:
        arriving.setattr(KrakenWalletAdmission, "close_unsent", close_while_a_frame_arrives)
        await outage.executor._end_unsent_orders()
    assert await fence_tests._is_closed_as_never_sent(outage.case, request.client_order_id)
    assert outage.published() == []

    outage.executor._forget_pending_order(request.client_order_id)
    await outage.executor._end_unsent_orders()
    assert await outage.rejections(request) == [_NEVER_SENT]


@pytest.mark.parametrize(
    ("ttl", "refusal"), [(0.0, "order_interlock_blocked"), (30.0, "order_rejected")]
)
async def test_frame_refused_during_the_closure_keeps_its_only_refusal(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch, ttl: float, refusal: str
) -> None:
    """Two different refusals would keep the order guard closed until an owner reset.

    Given: Halted trading and an unsent order whose late frame arrives during the closure.
    When: The frame is refused by the halt, or as stale, before the closure returns.
    Then: That refusal is the only one, it is published once and the guard is released.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    frame = await outage.frame(request)
    outage.executor._settings_service = MagicMock(
        get_setting_fresh=AsyncMock(return_value="halted")
    )
    monkeypatch.setattr(outage.executor, "_resolve_dispatch_ttl", lambda: ttl)
    close = KrakenWalletAdmission.close_unsent

    async def close_after_a_late_frame(gate: KrakenWalletAdmission, client_id: str) -> bool:
        """Process the late frame completely before the first closure starts."""
        monkeypatch.setattr(KrakenWalletAdmission, "close_unsent", close)
        await outage.executor._process_order(frame)
        return await close(gate, client_id)

    monkeypatch.setattr(KrakenWalletAdmission, "close_unsent", close_after_a_late_frame)
    await outage.executor._end_unsent_orders()

    async with outage.case.primary.session() as session:
        events = await session.scalars(
            select(VenueEvent.event_type).where(
                VenueEvent.client_order_id == request.client_order_id
            )
        )
        assert list(events) == [refusal]
    assert outage.published() == [_REJECTED_TOPIC]
    assert await outage.case.facts(request.client_order_id) == {"closed"}
    key = GuardKey(outage.case.credential.wallet_public_id, "kraken", request.client_order_id)
    store = OrderResolutionStore(outage.case.primary)
    assert (await store.prove_and_release(key, datetime.now(UTC))).released


@pytest.mark.parametrize("step", ["read", "publish", "record"])
async def test_interrupted_rejection_completes_in_the_next_cycle(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """An unsent order ends even if one step of its rejection fails once.

    Given: A closed unsent order whose events can't be read, published or recorded.
    When: The next cycle runs without the failure.
    Then: The rejection is durable exactly once and the reservation closed only once.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    with monkeypatch.context() as broken:
        if step == "read":
            broken.setattr(
                outage.case.primary,
                "has_order_submit_evidence",
                AsyncMock(side_effect=OSError("db")),
            )
        elif step == "publish":
            broken.setattr(outage.send, "side_effect", OSError("broker down"))
        else:
            broken.setattr(
                outage.case.primary, "insert_venue_event", AsyncMock(side_effect=OSError("db"))
            )
        await outage.cycle()
    assert await fence_tests._is_closed_as_never_sent(outage.case, request.client_order_id)
    assert await outage.rejections(request) == []

    await outage.cycle()

    assert outage.published()[-1] == _REJECTED_TOPIC
    assert await outage.rejections(request) == [_NEVER_SENT]
    assert await outage.case.facts(request.client_order_id) == {"closed"}


async def test_unusable_terms_still_free_the_capacity(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unsent order returns its capacity even when nothing can be published for it.

    Given: One unsent order that cannot be rebuilt and one whose stored terms are unproven.
    When: A reconciliation cycle runs.
    Then: Both reservations close, and neither order gets a rejection.
    """
    unreadable, unproven = outage.case.request(0.1), await outage.case.other_buy(0.1)
    for request in (unreadable, unproven):
        await outage.dispatched(request)

    def refuse_one(command: TradeCommandRow) -> OrderRequestData:
        """Fail for the command whose vocabulary this build does not know."""
        if command["client_order_id"] == unreadable.client_order_id:
            raise ValueError("unknown order type")
        return order_request_from_command(command)

    monkeypatch.setattr(executor_base, "order_request_from_command", refuse_one)
    monkeypatch.setattr(
        outage.executor,
        "_require_consistent_command_material",
        AsyncMock(side_effect=TradeCommandMaterialUnavailableError(None, "digest_missing")),
    )
    await outage.cycle()

    for request in (unreadable, unproven):
        assert await fence_tests._is_closed_as_never_sent(outage.case, request.client_order_id)
        assert await outage.rejections(request) == []
    assert outage.published() == []


async def test_executor_without_a_credential_decides_nothing(outage: _Outage) -> None:
    """Only the executor that holds the wallet's current credential ends an order.

    Given: An unsent order and an executor that never loaded a credential.
    When: The step for unsent orders runs.
    Then: The reservation stays open and no rejection is published.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    outage.executor._credential_version = None

    await outage.executor._end_unsent_orders()

    assert await outage.case.facts(request.client_order_id) == set()
    assert outage.published() == []


async def test_executor_without_a_sql_repository_skips_the_step(outage: _Outage) -> None:
    """An executor without durable commands has nothing to look for.

    Given: An executor whose repository is not the SQL one.
    When: The step for unsent orders runs.
    Then: It returns without a query or a message.
    """
    outage.executor.repository = None

    await outage.executor._end_unsent_orders()

    assert outage.published() == []


async def _wait_for_a_held_fence(_gate: KrakenWalletAdmission, _client_id: str) -> bool:
    """Wait like a closure whose wallet fence never becomes free."""
    fence: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
    return await fence


async def test_failed_query_and_held_fence_are_retried(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step survives a failing query and a wallet fence that is held elsewhere.

    Given: An unsent order, a query that fails once and a closure that waits past its bound.
    When: Three passes run.
    Then: The first two change nothing and the third ends the order.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request)
    with monkeypatch.context() as broken:
        broken.setattr(
            outage.case.primary,
            "get_unresolved_dispatched_commands",
            AsyncMock(side_effect=OSError("db")),
        )
        await outage.executor._end_unsent_orders()
    with monkeypatch.context() as held:
        held.setattr(kraken_executor, "_END_UNSENT_TIMEOUT_S", 0.01)
        held.setattr(KrakenWalletAdmission, "close_unsent", _wait_for_a_held_fence)
        await outage.executor._end_unsent_orders()
    assert await outage.case.facts(request.client_order_id) == set()
    assert outage.published() == []

    await outage.executor._end_unsent_orders()
    assert await outage.rejections(request) == [_NEVER_SENT]


async def test_held_fence_ends_the_pass_and_not_one_order_after_the_other(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wallet fence that stays held costs one bound per pass, however many orders wait.

    Given: Two unsent orders and a closure that waits past the bound.
    When: One pass runs.
    Then: It ends during the first closure and doesn't start the second.
    """
    older, younger = outage.case.request(0.1), await outage.case.other_buy(0.1)
    await outage.dispatched(older, created_s=300, dispatched_s=300)
    await outage.dispatched(younger)
    commands = await outage.executor._aged_dispatched_commands()
    assert [row["client_order_id"] for row in commands] == [
        older.client_order_id,
        younger.client_order_id,
    ]
    started: list[str] = []

    async def wait_for_a_held_fence(gate: KrakenWalletAdmission, client_id: str) -> bool:
        """Note the order, then wait like a closure behind a held fence."""
        started.append(client_id)
        return await _wait_for_a_held_fence(gate, client_id)

    monkeypatch.setattr(kraken_executor, "_END_UNSENT_TIMEOUT_S", 0.01)
    monkeypatch.setattr(
        outage.executor, "_aged_dispatched_commands", AsyncMock(return_value=commands)
    )
    monkeypatch.setattr(KrakenWalletAdmission, "close_unsent", wait_for_a_held_fence)
    await outage.executor._end_unsent_orders()

    assert started == [older.client_order_id]


async def test_one_failing_closure_does_not_keep_the_others(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each unsent order ends on its own.

    Given: Two unsent orders, and a closure that fails for the older one.
    When: One pass runs.
    Then: Only the younger order ends.
    """
    failing, healthy = outage.case.request(0.1), await outage.case.other_buy(0.1)
    await outage.dispatched(failing, created_s=300, dispatched_s=300)
    await outage.dispatched(healthy)
    close = KrakenWalletAdmission.close_unsent

    async def fail_one(gate: KrakenWalletAdmission, client_id: str) -> bool:
        """Refuse the older order as a broken row would."""
        if client_id == failing.client_order_id:
            raise ValueError("unreadable evidence")
        return await close(gate, client_id)

    monkeypatch.setattr(KrakenWalletAdmission, "close_unsent", fail_one)
    await outage.executor._end_unsent_orders()

    assert await outage.case.facts(failing.client_order_id) == set()
    assert await outage.rejections(failing) == []
    assert await outage.rejections(healthy) == [_NEVER_SENT]


async def test_stale_frame_is_rejected_while_kraken_is_down(outage: _Outage) -> None:
    """A frame that outlived its dispatch TTL ends at once, not after a venue answer.

    Given: A dispatched order whose frame arrives 40 seconds after its creation.
    When: The stale gate checks it while every Kraken read times out.
    Then: The order is rejected and recorded without asking Kraken.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request, created_s=40, dispatched_s=39)

    assert await outage.executor._reject_if_stale(await outage.frame(request))

    outage.lookup.assert_not_awaited()
    assert outage.published() == [_REJECTED_TOPIC]
    assert await outage.rejections(request) == [_NEVER_SENT]
    assert await fence_tests._is_closed_as_never_sent(outage.case, request.client_order_id)


async def _expired_exit(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> tuple[ExchangeOrderRequest, PendingOrderState]:
    """Track a covered sell whose frame is 40 seconds old while Kraken answers nothing."""
    case = outage.case
    case.venue.failing.clear()
    await case.observation("0.2")
    case.venue.failing = {"GetApiKeyInfo", "OpenOrders", "Balance", "OpenPositions"}
    request = case.request(0.2, OrderSideEnum.SELL)
    await outage.dispatched(request, created_s=40, dispatched_s=39)
    pending = PendingOrderState(request=await outage.frame(request), live_halt_deferrals=15)
    outage.executor.pending_orders[request.client_order_id] = pending
    monkeypatch.setattr(executor_base, "_LIVE_HALT_RETRY_DELAY_S", 0)
    return request, pending


async def test_held_exit_ends_when_its_frame_expires(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An exit that never got past the account read ends as soon as its frame is stale.

    Given: A covered sell that the executor holds and repeats, 40 seconds after its creation.
    When: The next repeat runs while every Kraken read times out.
    Then: The exit is rejected, so its owner can sell again, and the executor drops the frame.
    """
    case = outage.case
    request, pending = await _expired_exit(outage, monkeypatch)

    await outage.executor._retry_deferred_reduction(pending.request, pending)

    outage.lookup.assert_not_awaited()
    assert outage.published() == [_REJECTED_TOPIC]
    assert await outage.rejections(request) == [_UNSENT_EXIT]
    assert request.client_order_id not in outage.executor.pending_orders
    case.venue.failing.clear()
    assert await case.command(replace(request, client_order_id=str(uuid7())))
    case.venue.create_order.assert_not_awaited()


async def test_stale_untracked_exit_rejection_prompts_a_position_check(
    outage: _Outage,
) -> None:
    """An unsent exit rejected before tracking still prompts a position check.

    Given: A covered sell whose frame arrives 40 seconds after creation with no pending entry.
    When: ``_reject_if_stale`` rejects the unsent frame while Kraken answers nothing.
    Then: The published event and durable rejection ask the owner to check the position.
    """
    case = outage.case
    case.venue.failing.clear()
    await case.observation("0.2")
    case.venue.failing = {"GetApiKeyInfo", "OpenOrders", "Balance", "OpenPositions"}
    request = case.request(0.2, OrderSideEnum.SELL)
    await outage.dispatched(request, created_s=40, dispatched_s=39)

    assert await outage.executor._reject_if_stale(await outage.frame(request))

    assert outage.published() == [_REJECTED_TOPIC]
    assert [call.args[1].reason for call in outage.send.await_args_list] == [_UNSENT_EXIT]
    assert await outage.rejections(request) == [_UNSENT_EXIT]


@pytest.mark.parametrize(
    ("codes", "cause"),
    [
        (
            [LIVE_WALLET_EXPOSURE_UNVERIFIABLE],
            (
                "Snapper could not verify the account (live_wallet_exposure_unverifiable)."
                " Check whether the position is still open before submitting another close"
            ),
        ),
        (
            [LIVE_WALLET_EXPOSURE_UNVERIFIABLE, LIVE_WALLET_EXIT_CONTESTED],
            (
                "an earlier order for this quantity is not settled yet."
                " Check whether it was filled before you try again"
            ),
        ),
        (
            [LIVE_WALLET_EXIT_CONTESTED, LIVE_HALT_STATE_UNAVAILABLE],
            (
                f"{LIVE_HALT_STATE_UNAVAILABLE}."
                " Check whether the position is still open before submitting another close"
            ),
        ),
    ],
    ids=["account-not-verified", "earlier-order-not-settled", "code-without-a-text"],
)
async def test_rejection_of_a_held_exit_says_why(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch, codes: list[str], cause: str
) -> None:
    """The owner learns what held the order, in the alert and next to the order.

    Given: A covered sell that the executor held back for one or more reasons.
    When: Its frame expires before it could be sent.
    Then: The published and the stored rejection name the last cause, because that one
        kept the order back until it was too old.
    """
    request, pending = await _expired_exit(outage, monkeypatch)
    pending.live_halt_deferrals = 0
    with monkeypatch.context() as patch:
        patch.setattr(outage.executor, "_retry_deferred_reduction", AsyncMock())
        held = [outage.executor._defer_possible_reduction(pending.request, code) for code in codes]
        await asyncio.gather(*outage.executor._live_halt_retry_tasks)

    await outage.executor._retry_deferred_reduction(pending.request, pending)

    assert held == [True] * len(codes)
    reason = f"{_NEVER_SENT}: {cause}"
    assert outage.published() == [_REJECTED_TOPIC]
    assert [call.args[1].reason for call in outage.send.await_args_list] == [reason]
    assert await outage.rejections(request) == [reason]


@pytest.mark.parametrize("gate", ["ttl_disabled", "legacy_frame", "fresh_frame"])
async def test_frame_that_may_still_be_sent_is_not_checked(
    outage: _Outage, monkeypatch: pytest.MonkeyPatch, gate: str
) -> None:
    """The stale gate leaves a frame alone that it has no reason to stop.

    Given: A dispatched order with a disabled TTL, without a creation time or still young.
    When: The stale gate checks its frame.
    Then: The frame may proceed and its reservation stays open.
    """
    request = outage.case.request(0.2)
    await outage.dispatched(request, created_s=5 if gate == "fresh_frame" else 40)
    frame = await outage.frame(request)
    if gate == "legacy_frame":
        frame = frame.model_copy(update={"signaled_at": None})
    if gate == "ttl_disabled":
        monkeypatch.setattr(outage.executor, "_resolve_dispatch_ttl", lambda: 0.0)

    assert not await outage.executor._reject_if_stale(frame)

    assert await outage.case.facts(request.client_order_id) == set()
    outage.lookup.assert_not_awaited()


async def test_gate_reports_only_orders_that_never_left(wallet_case: WalletCase) -> None:
    """The closure answers for unclaimed reservations and never changes its first reason.

    Given: An ID without a reservation, an order released by an operator and a rotated key.
    When: The wallet gate closes each of them as unsent.
    Then: Only the released order counts as unsent, its reason stays and the old key is refused.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    client_id, wallet_id = request.client_order_id, wallet_case.credential.wallet_public_id
    await wallet_case.command(request)
    assert not await wallet_case.gate().close_unsent(str(uuid7()))
    async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
        LiveWalletStore(session, wallet_id).record_fact(client_id, "closed", {"basis": "operator"})
        await session.commit()

    assert await wallet_case.gate().close_unsent(client_id)
    async with wallet_case.rival.session() as session:
        fact = await session.get(LiveWalletReservationFact, (wallet_id, client_id, "closed"))
        assert fact is not None and fact.detail == {"basis": "operator"}

    held = wallet_case.credential
    rotated = CredentialVersion(
        str(uuid7()), held.wallet_public_id, held.exchange, held.credential_type, held.timestamp
    )
    stale = KrakenWalletAdmission(wallet_case.primary, wallet_case.client, rotated)
    with pytest.raises(WalletCredentialChangedError):
        await stale.close_unsent(client_id)


async def _assert_closure_wins(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> None:
    """Hold a staged closure at the fence while another connection submits."""
    await case.observation("0")
    request = case.request(0.2)
    await fence_tests._change_status(case, await case.command(request), "dispatched")
    close = LiveWalletStore.close_unsent
    staged: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    proceed = asyncio.Event()
    entered = fence_tests._fence_entry(case.rival, monkeypatch, proceed)

    async def pause_before_commit(store: LiveWalletStore, client_id: str) -> bool:
        """Keep the real closure uncommitted until the rival waits for the fence."""
        unsent = await close(store, client_id)
        staged.set_result(await fence_tests._writer_pid(store.session))
        await proceed.wait()
        return unsent

    monkeypatch.setattr(LiveWalletStore, "close_unsent", pause_before_commit)
    rival = case.gate(case.rival)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        closing = tasks.create_task(case.gate().close_unsent(request.client_order_id))
        winner_pid = await staged
        send = tasks.create_task(fence_tests._submit_refuses(rival, request))
        await fence_tests._wait_for_contention(case, entered, winner_pid)
        assert not send.done()
        proceed.set()
    assert closing.result()
    assert await fence_tests._is_closed_as_never_sent(case, request.client_order_id)
    assert await case.facts(request.client_order_id) == {"closed"}
    case.venue.create_order.assert_not_awaited()


async def _assert_claim_wins(case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> None:
    """Hold a staged send claim at the fence while another connection closes the order."""
    await case.observation("0")
    request = case.request(0.2)
    await fence_tests._change_status(case, await case.command(request), "dispatched")
    claim = KrakenWalletAdmission._claim_observed
    staged: asyncio.Future[int | None] = asyncio.get_running_loop().create_future()
    proceed = asyncio.Event()
    entered = fence_tests._fence_entry(case.rival, monkeypatch, proceed)

    async def pause_before_commit(
        gate: KrakenWalletAdmission,
        store: LiveWalletStore,
        send: WalletSendRequest,
        snapshot: WalletSnapshot,
    ) -> datetime:
        """Keep the real claim uncommitted until the rival waits for the fence."""
        deadline = await claim(gate, store, send, snapshot)
        await store.session.flush()
        staged.set_result(await fence_tests._writer_pid(store.session))
        await proceed.wait()
        return deadline

    monkeypatch.setattr(KrakenWalletAdmission, "_claim_observed", pause_before_commit)
    async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
        tasks.create_task(case.gate().submit(request))
        winner_pid = await staged
        closing = tasks.create_task(case.gate(case.rival).close_unsent(request.client_order_id))
        await fence_tests._wait_for_contention(case, entered, winner_pid)
        assert not closing.done()
        case.venue.create_order.assert_not_awaited()
        proceed.set()
    assert not closing.result()
    assert await case.facts(request.client_order_id) == {"started"}
    case.venue.create_order.assert_awaited_once()


@pytest.mark.parametrize("winner", [_assert_closure_wins, _assert_claim_wins])
async def test_fence_orders_closure_and_claim_on_sqlite(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, winner: FenceWitness
) -> None:
    """Either the order is sent once or it is closed for good, never both.

    Given: A dispatched order, two SQLite connections and the winner held before its commit.
    When: A closure and a submit of the same order contend for the wallet fence.
    Then: The loser waits and then respects the committed outcome.
    """
    await winner(wallet_case, monkeypatch)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("winner", [_assert_closure_wins, _assert_claim_wins])
async def test_fence_orders_closure_and_claim_on_postgresql(
    monkeypatch: pytest.MonkeyPatch, winner: FenceWitness
) -> None:
    """The advisory fence of PostgreSQL gives the same two outcomes.

    Given: A dispatched order in a scratch schema and two independent engines.
    When: A closure and a submit of the same order contend for the wallet fence.
    Then: The loser waits and then respects the committed outcome.
    """
    async with wallet_admission_tests._postgresql_case(monkeypatch) as case:
        await winner(case, monkeypatch)
