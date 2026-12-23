"""Recheck immutable live admission on both sides of the durable outbox."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_wallet_admission
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.data import order_resolution_dispatch as dispatch
from snapper.data import order_resolution_store as store
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_dispatch import DispatchAlreadyDeliveredError
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_dispatch import DispatchRejectedError
from snapper.data.order_resolution_dispatch import require_dispatch_guard
from snapper.data.order_resolution_dispatch import require_wallet_dispatch_guard
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import current_creates
from snapper.data.order_resolution_store import scoped_events
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _event_matches_create
from snapper.data.repository_types import VenueEventInsertRow
from tests.data.test_order_resolution_store import _started
from tests.helpers.live_loss import seed_loss_anchor
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key
from tests.helpers.order_resolution import seed_trade_command


@pytest.fixture
async def repository() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide fresh command history and guard tables for each dispatch scenario."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def test_predeployment_queue_cannot_create_its_own_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """Legacy rows without admission cannot execute, expire on uncertainty or block cancels.

    Given: an unguarded live create, a safety cancel and a paper submit.
    When: two ticks encounter the old live order with TTL enabled.
    Then: only the cancel and paper order dispatch, with no synthetic admission.
    """
    legacy = command_row("old", "created")
    legacy["command_type"] = "create"
    _, legacy_id = await seed_trade_command(repository, legacy)
    cancel = command_row("safety", "created")
    cancel["command_type"] = "cancel"
    await repository.insert_trade_command(cancel)
    paper = command_row("simulator", "created")
    paper["mode"] = "paper"
    paper["exchange"] = "paper"
    await repository.insert_trade_command(paper)
    publish = AsyncMock()
    outbox = OutboxDispatcher(repository, publish)
    await outbox._dispatch_batch()
    assert {call.args[0]["client_order_id"] for call in publish.await_args_list} == {
        "safety",
        "simulator",
    }
    restarted = OutboxDispatcher(repository, publish, dispatch_ttl_s=1)
    await restarted._dispatch_batch()
    assert publish.await_count == 2
    assert legacy_id in restarted._retry
    async with repository.session() as session:
        rows = (
            await session.scalars(select(TradeCommand).where(TradeCommand.public_id == legacy_id))
        ).all()
        assert [(row.status, row.attempt_count) for row in rows] == [("created", 0)]
        assert await session.scalar(select(OrderResolutionGuard)) is None


@pytest.mark.parametrize("status", ["created", "dispatched", "direct_dispatched"])
async def test_current_live_command_accepts_only_matching_identity_and_terms(
    repository: SQLAlchemyRepository, status: str
) -> None:
    """Publish and executor may observe either side of the dispatch CAS.

    Given: one guarded live command.
    When: a frame reaches the executor, including during outbox publication.
    Then: only its exact original terms can proceed.
    """
    await repository.insert_trade_command(command_row("cid-1", status))
    await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    for changed in ("", "01975a8b-3c7d-7000-8000-cccccccccccc"):
        with pytest.raises(DispatchGuardUnavailableError):
            await require_dispatch_guard(
                repository, replace(key(), wallet_public_id=changed), "BTC-USD", "buy", 1.0
            )
    with pytest.raises(DispatchGuardUnavailableError):
        await require_dispatch_guard(repository, key(generation=1), "BTC-USD", "buy", 1.0)
    for size in (0.0, float("inf"), 0.9):
        with pytest.raises(DispatchGuardUnavailableError):
            await require_dispatch_guard(repository, key(), "BTC-USD", "buy", size)
    with pytest.raises(DispatchGuardUnavailableError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "sell", 1.0)


async def test_ambiguous_live_identity_is_not_a_retryable_read_failure(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep ambiguous identities distinct from transient proof failures.

    Given: two live commands share an execution identity.
    When: dispatch attempts to match a guard.
    Then: no command can proceed and no storage read retry is indicated.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await seed_trade_command(repository, command_row("cid-1", "created"))
    with pytest.raises(DispatchGuardUnavailableError, match="ambiguous") as caught:
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert caught.value.__cause__ is None
    await add_event(repository, "order_rejected")
    assert not (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


async def test_closed_command_or_mismatched_guard_never_authorizes_a_queued_frame(
    repository: SQLAlchemyRepository,
) -> None:
    """Refuse an old frame after a terminal CAS even before guard release.

    Given: a terminal command and another whose guard has different material.
    When: their frames are offered to execution.
    Then: neither is sent.
    """
    await repository.insert_trade_command(command_row("cid-1", "expired"))
    await seed_trade_command(repository, command_row("cid-2", "created"))
    await OrderResolutionStore(repository).open_guard(guard_row("cid-2", 2.0))
    for cid in ("cid-1", "cid-2"):
        with pytest.raises(DispatchGuardUnavailableError):
            await require_dispatch_guard(repository, key(cid), "BTC-USD", "buy", 1.0)


async def test_wallet_claim_rechecks_after_successful_publish(
    repository: SQLAlchemyRepository,
) -> None:
    """Protect the window between the coordinator check and the final wire claim.

    Given: an approved frame whose reservation permits precision rounding.
    When: a refusal or release commits before its send claim.
    Then: the fenced check observes that fact and cannot use a later generation.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    terms = WalletOrderTerms("BTC-USD", "buy", "market", Decimal("0.9"), None, None)
    async with repository.live_wallet_writer(WALLET) as session:
        await require_wallet_dispatch_guard(session, repository.dialect_name, key(), terms)
        for changed in (replace(terms, side="sell"), replace(terms, quantity=Decimal("1.1"))):
            with pytest.raises(DispatchGuardUnavailableError):
                await require_wallet_dispatch_guard(
                    session, repository.dialect_name, key(), changed
                )
    store = OrderResolutionStore(repository)
    await store.refuse_before_send(key(), "credential rotation", NOW)
    async with repository.live_wallet_writer(WALLET) as session:
        with pytest.raises(DispatchGuardUnavailableError):
            await require_wallet_dispatch_guard(session, repository.dialect_name, key(), terms)
    assert (await store.prove_and_release(key(), NOW)).released
    await store.reopen_after_late_fill(key(), NOW)
    with pytest.raises(DispatchGuardUnavailableError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)


async def _seed_instrument(repository: SQLAlchemyRepository) -> None:
    """Store the one Kraken instrument whose financing the final wallet claim checks."""
    stamp = {"timestamp": NOW, "session_id": SESSION, "sequence_id": 1}
    symbol = Symbol(
        public_id=str(uuid7()),
        native_symbol="BTC-USD",
        base="BTC",
        quote="USD",
        created_at=NOW,
        **stamp,
    )
    async with repository.session() as session:
        session.add_all(
            (symbol, Instrument(symbol_public_id=symbol.public_id, exchange="kraken", **stamp))
        )
        await session.commit()


async def _queue_before_reopen(repository: SQLAlchemyRepository, terms: WalletOrderTerms) -> None:
    """Admit and publish the candidate while the preceding guard is still released."""
    guards = OrderResolutionStore(repository)
    await guards.open_guard(guard_row("older"))
    await add_event(repository, "order_terminal", cid="older", cum_fill_size=0.0)
    assert (await guards.prove_and_release(key("older"), NOW)).released
    row = command_row("cid-1", "created")
    row.update({"side": terms.side, "leverage": terms.leverage, "reduce_only": terms.reduce_only})
    await repository.insert_trade_command(row)
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=WALLET, client_id="cid-1", intent=terms.document(), upper_eur="1"
            )
        )
        await session.commit()
    await require_dispatch_guard(repository, key(), terms.instrument, terms.side, 1.0)
    assert await guards.reopen_after_late_fill(key("older"), NOW) == key("older", 1)


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize("reduce_only", [False, True])
async def test_reopened_guard_only_dispatches_reduce_only_margin_orders(
    repository: SQLAlchemyRepository, side: str, reduce_only: bool
) -> None:
    """Keep unrestricted margin orders pending before publishing the queued command.

    Given: A margin order was admitted before a late fill reopened an older guard.
    When: The outbox checks that order and a second dispatcher resumes the same queue.
    Then: Only reduce-only orders reach the wallet check and no other order is marked sent.
    """
    terms = WalletOrderTerms("BTC-USD", side, "market", Decimal(1), None, 2, reduce_only)
    await _queue_before_reopen(repository, terms)
    publish = AsyncMock()
    for _ in range(2):
        await OutboxDispatcher(repository, publish)._dispatch_batch()
    active = await repository.get_active_create_command_by_client_order_id("cid-1", "kraken")
    assert active is not None
    if reduce_only:
        publish.assert_awaited_once()
        assert active["status"] == "dispatched"
    else:
        publish.assert_not_awaited()
        assert active["status"] == "created"
        assert active["attempt_count"] == 0


@pytest.mark.parametrize(("side", "leverage"), [("buy", None), ("sell", 2)])
async def test_reopened_guard_blocks_a_queued_increase_at_the_final_claim(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    side: str,
    leverage: int | None,
) -> None:
    """A released predecessor can reopen after a command passes publication.

    Given: a queued buy or unrestricted margin sale with enough cap and inventory,
    When: a late fill reopens another order before the wallet claim,
    Then: the fresh guard check prevents the send and records no claim.
    """
    terms = WalletOrderTerms("BTC-USD", side, "market", Decimal(1), None, leverage)
    await _seed_instrument(repository)
    await seed_loss_anchor(repository, WALLET, account_id="account")
    await _queue_before_reopen(repository, terms)
    monkeypatch.setattr(
        live_wallet_admission, "_require_exposure", AsyncMock(return_value=Decimal(1))
    )
    evidence = WalletEvidence({"BTC": Decimal(1)}, {"BTC-USD": WalletMarginSize(long=Decimal(1))})
    async with repository.live_wallet_writer(WALLET) as session:
        store = LiveWalletStore(session, WALLET)
        with pytest.raises(DispatchGuardUnavailableError, match="unresolved"):
            await require_wallet_dispatch_guard(
                session, repository.dialect_name, key(), terms, covered_exit=True
            )
        with pytest.raises(DispatchGuardUnavailableError, match="unresolved"):
            await claim_wallet_send(
                repository,
                store,
                WalletSendRequest("cid-1", terms),
                WalletSnapshot(NOW, "account", evidence),
            )
        await session.flush()
        assert not await store.has_send_claim("cid-1")


async def test_reopened_guard_allows_only_the_freshly_covered_wire_exit(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the current claim snapshot after all competing sales are deducted.

    Given: a queued sale of one BTC, rounded down to 0.9, and a reopened guard,
    When: another pair reserves 0.3 BTC and a venue order still needs 0.1 BTC,
    Then: a fresh 1.29 BTC is insufficient and 1.3 BTC covers the exact wire sale.
    """
    terms = WalletOrderTerms("BTC-USD", "sell", "market", Decimal(1), None, None)
    await _seed_instrument(repository)
    await seed_loss_anchor(repository, WALLET, account_id="account")
    await _queue_before_reopen(repository, terms)
    await require_dispatch_guard(repository, key(), "BTC-USD", "sell", 1.0)
    monkeypatch.setattr(
        live_wallet_admission, "_require_exposure", AsyncMock(return_value=Decimal(1))
    )
    pending = replace(terms, instrument="BTC-EUR", quantity=Decimal("0.3"))
    working = WalletVenueOrder(None, pending, Decimal("0.2"), "external")
    request = WalletSendRequest("cid-1", replace(terms, quantity=Decimal("0.9")))
    async with repository.live_wallet_writer(WALLET) as session:
        store = LiveWalletStore(session, WALLET)
        session.add(
            LiveWalletReservation(
                wallet_id=WALLET, client_id="other-pair", intent=pending.document(), upper_eur="1"
            )
        )
        await session.flush()
        with pytest.raises(DispatchGuardUnavailableError, match="unresolved"):
            await require_wallet_dispatch_guard(
                session, repository.dialect_name, key(), request.terms
            )
        short = WalletEvidence({"BTC": Decimal("1.29")}, {}, (working,))
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
            await claim_wallet_send(
                repository, store, request, WalletSnapshot(NOW, "account", short)
            )
        enough = replace(short, inventory={"BTC": Decimal("1.3")})
        await claim_wallet_send(repository, store, request, WalletSnapshot(NOW, "account", enough))
        await session.commit()
    async with repository.session() as session:
        assert await LiveWalletStore(session, WALLET).has_send_claim("cid-1")


async def test_unrelated_open_guards_do_not_block_the_wallet_claim(
    repository: SQLAlchemyRepository,
) -> None:
    """The final check only considers another open guard in the same scope.

    Given: unrelated guards of a different wallet, venue or instrument,
    When: an admitted buy reaches its final guard check,
    Then: those guards and the candidate's own guard do not prevent dispatch.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    guards = OrderResolutionStore(repository)
    await guards.open_guard({**guard_row("peer"), "wallet_public_id": SESSION})
    await guards.open_guard({**guard_row("peer"), "exchange": "kraken_futures"})
    await guards.open_guard({**guard_row("peer"), "instrument": "ETH-USD"})
    terms = WalletOrderTerms("BTC-USD", "buy", "market", Decimal(1), None, None)
    async with repository.live_wallet_writer(WALLET) as session:
        await require_wallet_dispatch_guard(session, repository.dialect_name, key(), terms)


@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_queued_buy_waits_for_an_unresolved_peer_before_dispatch(
    repository: SQLAlchemyRepository, exchange: str
) -> None:
    """The executor must also guard a venue without a separate wallet claim.

    Given: an admitted buy and an older order discovered during recovery,
    When: the executor checks the buy before its first send,
    Then: no unverified increase can proceed on either venue.
    """
    row = command_row("cid-1", "created")
    row["exchange"] = exchange
    await repository.insert_trade_command(row)
    candidate = replace(key(), exchange=exchange)
    await require_dispatch_guard(repository, candidate, "BTC-USD", "buy", 1.0)
    await OrderResolutionStore(repository).open_guard({**guard_row("older"), "exchange": exchange})
    with pytest.raises(DispatchGuardUnavailableError, match="unresolved"):
        await require_dispatch_guard(repository, candidate, "BTC-USD", "buy", 1.0)


async def test_wire_guard_checks_limit_leverage_and_reduce_only(
    repository: SQLAlchemyRepository,
) -> None:
    """Recheck the original command's complete wallet terms under the send fence.

    Given: a live reduce-only limit order.
    When: the wire terms exceed its limit, drop its flag or change its leverage.
    Then: each change is stopped even when the size is unchanged.
    """
    row = command_row("cid-1", "created")
    row.update({"order_type": "limit", "price": 100.0, "reduce_only": True, "leverage": 2})
    await repository.insert_trade_command(row)
    terms = WalletOrderTerms("BTC-USD", "buy", "limit", Decimal(1), Decimal(100), 2, True)
    async with repository.live_wallet_writer(WALLET) as session:
        await require_wallet_dispatch_guard(session, repository.dialect_name, key(), terms)
        for changed in (
            replace(terms, price=Decimal(101)),
            replace(terms, reduce_only=False),
            replace(terms, leverage=3),
            replace(terms, quantity=Decimal(-1)),
        ):
            with pytest.raises(DispatchGuardUnavailableError):
                await require_wallet_dispatch_guard(
                    session, repository.dialect_name, key(), changed
                )


@pytest.mark.parametrize(
    "event_type",
    [
        "order_accepted",
        "fill_observed",
        "order_terminal",
        "order_submit_unknown",
        "order_interlock_blocked",
        "order_breaker_open",
    ],
)
async def test_prior_activity_blocks_final_claim_before_guard_sweep(
    repository: SQLAlchemyRepository, event_type: str
) -> None:
    """A delayed sender must see any evidence committed after its initial approval.

    Given: a guard that still appears open.
    When: venue activity reaches the store before the wallet claim.
    Then: a delayed send is blocked and only the outbox status write is recovered.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    await add_event(repository, event_type)
    terms = WalletOrderTerms("BTC-USD", "buy", "market", Decimal(1), None, None)
    async with repository.live_wallet_writer(WALLET) as session:
        with pytest.raises(DispatchAlreadyDeliveredError) as caught:
            await require_wallet_dispatch_guard(session, repository.dialect_name, key(), terms)
    assert caught.value.kinds == frozenset({event_type})
    publish = AsyncMock()
    await OutboxDispatcher(repository, publish, dispatch_ttl_s=1)._dispatch_batch()
    publish.assert_not_awaited()
    assert await repository.get_current_trade_command_status(pid) == "dispatched"


@pytest.mark.parametrize("event_type", ["order_breaker_open", "order_interlock_blocked"])
async def test_failed_local_disposition_may_resume_only_its_notice(
    repository: SQLAlchemyRepository, event_type: str
) -> None:
    """Keep local refusals recoverable after a crash between the CAS and notification.

    Given: a FAILED order whose executor had completed its status CAS.
    When: only the local disposition is proven, or a later fill contradicts it.
    Then: only the uncontradicted local disposition can resume its notification.
    """
    await repository.insert_trade_command(command_row("cid-1", "failed"))
    with pytest.raises(DispatchGuardUnavailableError, match="inactive"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    await add_event(repository, event_type)
    with pytest.raises(DispatchGuardUnavailableError, match="requested order"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "sell", 1.0)
    with pytest.raises(DispatchAlreadyDeliveredError) as caught:
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert caught.value.kinds == frozenset({event_type})
    await add_event(repository, "fill_observed")
    with pytest.raises(DispatchGuardUnavailableError, match="inactive"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)


async def test_other_wallet_is_unrelated_but_missing_wallet_blocks_dispatch(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep fallback identities out of recovery and actual venue dispatch.

    Given: another wallet has reused the same client order id.
    When: a second live event cannot be attributed to any wallet.
    Then: the unrelated event is ignored, but ambiguity prevents any transition.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    for wallet in (SESSION, ""):
        await repository.insert_venue_event(
            {
                "event_type": "order_rejected",
                "shard_key": SHARD,
                "wallet_public_id": wallet,
                "exchange": "kraken",
                "mode": "live",
                "client_order_id": "cid-1",
                "instrument": "BTC-USD",
                "received_at": NOW,
                "timestamp": NOW,
                "session_id": SESSION,
                "sequence_id": 1,
            }
        )
        if wallet:
            await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    publish = AsyncMock()
    await OutboxDispatcher(repository, publish)._dispatch_batch()
    publish.assert_not_awaited()
    assert await repository.get_current_trade_command_status(pid) == "created"


async def test_exchange_order_id_alone_holds_without_inventing_a_delivery(
    repository: SQLAlchemyRepository,
) -> None:
    """An incomplete venue identity requires investigation.

    Given: a live CREATE has a venue id without any matching event.
    When: the outbox restarts.
    Then: it cannot infer a delivery or send the order again.
    """
    row = command_row("cid-1", "created")
    row["exchange_order_id"] = "venue-id"
    _, pid = await seed_trade_command(repository, row)
    await OrderResolutionStore(repository).open_guard(guard_row())
    with pytest.raises(DispatchGuardUnavailableError, match="exchange id"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert await repository.get_current_trade_command_status(pid) == "created"


async def test_mismatched_event_cannot_retire_command(
    repository: SQLAlchemyRepository,
) -> None:
    """Require the same logical CREATE before recognizing a permanent rejection.

    Given: a rejection carrying a different logical command id.
    When: dispatch attempts to match the event.
    Then: the inconsistent evidence holds the command without a terminal inference.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await add_event(repository, "order_rejected", command_public_id=SESSION)
    with pytest.raises(DispatchGuardUnavailableError, match="conflicting order identity"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert not (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


async def test_guard_read_failure_defers_without_rejecting(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover a transient evidence read without manufacturing a refusal.

    Given: a live CREATE whose admission cannot be read.
    When: an outbox tick runs before storage recovers and another runs after.
    Then: the transaction is preserved, and only the healthy tick dispatches.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    publish = AsyncMock()
    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "begin_guard_transaction", AsyncMock(side_effect=OSError()))
        outbox = OutboxDispatcher(repository, publish)
        await outbox._dispatch_batch()
        assert pid in outbox._retry
        publish.assert_not_awaited()
    assert await repository.get_current_trade_command_status(pid) == "created"
    await OutboxDispatcher(repository, publish)._dispatch_batch()
    publish.assert_awaited_once()
    assert await repository.get_current_trade_command_status(pid) == "dispatched"


async def test_durable_rejection_retires_created_without_another_publish(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash between rejection and the dispatch CAS cannot trigger another order.

    Given: a rejected live order whose command still says CREATED.
    When: retirement initially fails and then a restarted dispatcher runs.
    Then: only the status write retries and no transport call occurs.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    await add_event(repository, "order_rejected")
    with pytest.raises(DispatchRejectedError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    publish = AsyncMock()
    with monkeypatch.context() as patch:
        patch.setattr(repository, "cas_trade_command_status", AsyncMock(side_effect=OSError()))
        outbox = OutboxDispatcher(repository, publish)
        await outbox._dispatch_batch()
        assert pid in outbox._retry
    assert await repository.get_current_trade_command_status(pid) == "created"
    restarted = OutboxDispatcher(repository, publish)
    await restarted._dispatch_batch()
    await restarted._dispatch_batch()
    publish.assert_not_awaited()
    assert pid not in restarted._retry
    assert await repository.get_current_trade_command_status(pid) == "rejected"


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("order_rejected", "order_accepted"),
        ("order_breaker_open", "order_interlock_blocked"),
        ("order_submit_unknown", "order_interlock_blocked"),
        ("order_rejected", "order_submit_unknown"),
    ],
)
async def test_contradicted_rejection_never_authorizes_a_terminal_transition(
    repository: SQLAlchemyRepository,
    first: str,
    second: str,
) -> None:
    """Contradicted evidence requires reconciliation.

    Given: conflicting executor dispositions for the same order.
    When: the old command appears in the queue.
    Then: dispatch neither sends nor overwrites the command with a rejection.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    await add_event(repository, first)
    await add_event(repository, second)
    publish = AsyncMock()
    await OutboxDispatcher(repository, publish)._dispatch_batch()
    publish.assert_not_awaited()
    assert await repository.get_current_trade_command_status(pid) == "created"
    assert not (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


@pytest.mark.parametrize("event", ["order_interlock_blocked", "order_breaker_open"])
async def test_started_send_overrides_local_refusal(
    repository: SQLAlchemyRepository, event: str
) -> None:
    """A replay must not turn a crash during submission into a local rejection.

    Given: a committed send claim and a CREATED command without an executor response.
    When: the dispatcher restarts after expiry and a local refusal races recovery.
    Then: no retry, expiry or release can occur on that evidence.
    """
    _, pid = await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    with pytest.raises(DispatchGuardUnavailableError, match="send claim"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    publish = AsyncMock()
    await OutboxDispatcher(repository, publish, dispatch_ttl_s=1)._dispatch_batch()
    publish.assert_not_awaited()
    assert await repository.get_current_trade_command_status(pid) == "created"
    row: VenueEventInsertRow = {
        "event_type": event,
        "shard_key": SHARD,
        "instrument": "BTC-USD",
        "received_at": NOW,
        "timestamp": NOW,
        "session_id": SESSION,
        "sequence_id": 1,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "mode": "live",
        "client_order_id": "cid-1",
    }
    with pytest.raises(ValueError, match="send claim"):
        await repository.insert_venue_event(row)
    await add_event(repository, event)
    with pytest.raises(DispatchGuardUnavailableError, match="conflicting"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert not (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


@pytest.mark.parametrize("fact", ["started", "accepted", "terminal", "settled", "unusable_report"])
async def test_rejection_cannot_override_wallet_activity(
    repository: SQLAlchemyRepository, fact: str
) -> None:
    """Retain contradictory wallet evidence even after a rejection.

    Given: A send is still open or the wallet has evidence of venue activity.
    When: A venue rejection is observed for the same order.
    Then: Dispatch and proof both hold the order for reconciliation. Only evidence of
        activity turns the wait into a hold that needs an owner.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    if fact != "started":
        async with repository.session() as session:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=WALLET, client_id="cid-1", fact=fact, recorded_at=NOW
                )
            )
            session.add(
                LiveWalletReservationFact(
                    wallet_id=WALLET,
                    client_id="cid-1",
                    fact="closed",
                    recorded_at=NOW,
                    detail={"basis": "rejected"},
                )
            )
            await session.commit()
    await add_event(repository, "order_rejected")
    with pytest.raises(DispatchGuardUnavailableError, match="conflicting"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    proof = await OrderResolutionStore(repository).prove_and_release(key(), NOW)
    assert proof.outcome == ("not_terminal" if fact == "started" else "rejection_contradicted")


@pytest.mark.parametrize(
    ("basis", "delay_s"), [("operator", 0), ("snapshot", 0), ("never_accepted", -1)]
)
async def test_other_wallet_closures_do_not_prove_absence(
    repository: SQLAlchemyRepository, basis: str, delay_s: int
) -> None:
    """Only a refusal or a proven absence after the claim explains a rejection.

    Given: A claimed send that an operator or a snapshot closed, or a close from before it.
    When: The order also has a rejection and the proof runs.
    Then: The order is held for its owner.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    async with repository.session() as session:
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET,
                client_id="cid-1",
                fact="closed",
                recorded_at=NOW + timedelta(seconds=delay_s),
                detail={"basis": basis},
            )
        )
        await session.commit()
    await add_event(repository, "order_rejected")
    proof = await OrderResolutionStore(repository).prove_and_release(key(), NOW)
    assert proof.outcome == "rejection_contradicted"


@pytest.mark.parametrize("basis", ["rejected", "never_accepted"])
async def test_verified_rejection_may_resolve_an_earlier_unknown(
    repository: SQLAlchemyRepository, basis: str
) -> None:
    """Verification is directional.

    Given: an uncertain submission and a subsequent verified venue rejection.
    When: the outbox and proof loop inspect the order before and after wallet closure.
    Then: both wait for the wallet to record that the order is not at the venue.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    await add_event(repository, "order_submit_unknown")
    await add_event(repository, "order_rejected")
    with pytest.raises(DispatchGuardUnavailableError, match="conflicting"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    pending = await OrderResolutionStore(repository).prove_and_release(key(), NOW)
    assert pending.outcome == "not_terminal"
    async with repository.session() as session:
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET,
                client_id="cid-1",
                fact="closed",
                recorded_at=NOW,
                detail={"basis": basis},
            )
        )
        await session.commit()
    with pytest.raises(DispatchRejectedError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


@pytest.mark.parametrize("reads_before", [1, 2])
@pytest.mark.parametrize(
    ("news", "final"),
    [
        (("accepted", None), "rejection_contradicted"),
        (("closed", {"basis": "never_accepted"}), "released"),
    ],
)
async def test_one_proof_never_combines_two_states_of_the_wallet(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    reads_before: int,
    news: tuple[str, JsonObject | None],
    final: str,
) -> None:
    """What the wallet learns during a proof counts from the next proof on.

    On PostgreSQL another session can store it between two statements of a proof.
    SQLite would make that session wait, so here the proof's own session stores it.

    Given: A rejected order whose send is still open in the wallet.
    When: The wallet stores what became of the order right after a proof has read it.
    Then: That proof still waits, and the next one decides.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    await add_event(repository, "order_rejected")
    read, reads = store._reservation_facts, 0

    async def read_before_the_news(
        session: AsyncSession, order: GuardKey
    ) -> dict[str, LiveWalletReservationFact]:
        """Read the wallet and store the news right after the chosen read."""
        nonlocal reads
        reads += 1
        facts = await read(session, order)
        if reads == reads_before:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=WALLET,
                    client_id="cid-1",
                    fact=news[0],
                    recorded_at=NOW,
                    detail=news[1],
                )
            )
            await session.flush()
        return facts

    monkeypatch.setattr(store, "_reservation_facts", read_before_the_news)
    guards = OrderResolutionStore(repository)
    outcomes = [
        (await guards.prove_and_release(key(), NOW)).outcome for _ in range(reads_before + 1)
    ]
    assert outcomes == ["not_terminal"] * reads_before + [final]


@pytest.mark.parametrize("alias", [WALLET.upper(), WALLET.replace("-", "")])
async def test_guard_key_shares_native_wallet_identity(
    repository: SQLAlchemyRepository, alias: str
) -> None:
    """Retain the command spelling while normalizing lookup and guard identity.

    Given: a live CREATE whose wallet spelling differs from PostgreSQL UUID output.
    When: a canonical frame is dispatched and the venue rejects it.
    Then: a lookup with either spelling addresses exactly the same guard.
    """
    row = command_row("cid-1", "created")
    row["wallet_public_id"] = alias
    await repository.insert_trade_command(row)
    alternate = replace(key(), wallet_public_id=alias)
    assert alternate == key()
    await require_dispatch_guard(repository, alternate, "BTC-USD", "buy", 1.0)
    await add_event(repository, "order_rejected")
    with pytest.raises(DispatchRejectedError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert (await OrderResolutionStore(repository).prove_and_release(alternate, NOW)).released


async def test_definitive_local_refusal_after_send_claim(
    repository: SQLAlchemyRepository,
) -> None:
    """A circuit breaker can definitively reject after the one permitted claim.

    Given: the wallet has durably closed a started send with a rejection.
    When: a breaker refusal arrives and the dispatcher recovers.
    Then: no further submit is possible, but the original order can resolve.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    await _started(repository, "cid-1")
    async with repository.session() as session:
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET,
                client_id="cid-1",
                fact="closed",
                recorded_at=NOW,
                detail={"basis": "rejected"},
            )
        )
        await session.commit()
    with pytest.raises(DispatchGuardUnavailableError, match="send claim"):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    await repository.insert_venue_event(
        {
            "event_type": "order_breaker_open",
            "shard_key": SHARD,
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "mode": "live",
            "client_order_id": "cid-1",
            "instrument": "BTC-USD",
            "timestamp": NOW,
            "received_at": NOW,
            "session_id": SESSION,
            "sequence_id": 1,
        }
    )
    with pytest.raises(DispatchAlreadyDeliveredError):
        await require_dispatch_guard(repository, key(), "BTC-USD", "buy", 1.0)
    assert (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


def test_postgresql_rejection_backstop_joins_native_wallet_uuids() -> None:
    """Keep the rejection lookup on the indexed native UUID columns.

    Given: Two wallets may share a venue client ID.
    When: PostgreSQL joins a venue event to a candidate CREATE command.
    Then: The join compares the two wallet UUIDs directly.
    """
    dialect = postgresql.dialect()
    query = select(TradeCommand.id).join(VenueEvent, and_(*_event_matches_create(dialect.name)))
    assert "venue_events.wallet_public_id = trade_commands.wallet_public_id" in str(
        query.compile(dialect=dialect)
    )


async def test_native_uuid_queries_scope_evidence_before_reading_rows() -> None:
    """The native database must apply wallet scope before the command count limit.

    Given: another wallet can use this client ID on PostgreSQL.
    When: dispatch loads active commands and the corresponding venue evidence.
    Then: both compiled queries bind this wallet as UUID before materializing rows.
    """
    session = MagicMock(spec=AsyncSession)
    dialect = postgresql.dialect()
    session.get_bind.return_value.dialect = dialect
    session.scalars = AsyncMock(return_value=[])
    assert await current_creates(session, key()) == []
    assert await scoped_events(session, key()) == []
    for call, table in zip(
        session.scalars.await_args_list, ("trade_commands", "venue_events"), strict=True
    ):
        compiled = call.args[0].compile(dialect=dialect)
        assert f"{table}.wallet_public_id = " in str(compiled)
        assert "::UUID" in str(compiled)
        assert WALLET in compiled.params.values()
