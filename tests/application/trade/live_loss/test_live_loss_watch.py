"""Outages, funding deadlines, and safe exits through the real wallet gate."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.notify import live_halt_paging as halt_paging
from snapper.application.notify import live_loss_paging as paging
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade import live_loss_watch as watch
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_loss_account import AccountReading
from snapper.application.trade.live_loss_gate import exposure_block
from snapper.application.trade.live_loss_sampler import Observation
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_loss_risk import AssetMark
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import alertable_funding
from snapper.data.live_loss_store import alertable_outages
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossOutage
from snapper.data.models import LiveLossSample
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.i18n.catalog import resolve_alert_strings
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from tests.application.trade.live_loss.test_live_loss_sampler import _entry
from tests.application.trade.live_loss.test_live_loss_sampler import _record
from tests.application.trade.live_loss.test_live_loss_sampler import _seen
from tests.application.trade.test_live_halt import _reset
from tests.application.trade.test_live_halt import _state
from tests.application.trade.test_live_halt_sweep import _cancels
from tests.application.trade.test_live_wallet_admission import OrderSideEnum
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_wallet
from tests.application.trade.test_live_wallet_admission import _book_partial_cover
from tests.application.trade.test_live_wallet_admission import _buy_exemptions
from tests.application.trade.test_live_wallet_admission import _cancel_kept_wallet_order
from tests.application.trade.test_live_wallet_admission import _margin
from tests.application.trade.test_live_wallet_admission import _store_booked_short
from tests.application.trade.test_live_wallet_admission import _store_cash_position
from tests.application.trade.test_live_wallet_admission import _wallet_executor
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import margin_position
from tests.helpers.kraken_account import raw_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_loss import loss_anchor
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample
from tests.helpers.live_loss import seed_loss_anchor


@pytest.mark.parametrize("exposed", [False, True])
async def test_restart_outage_boundaries(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, exposed: bool
) -> None:
    """Only exposed wallets stop at fifteen minutes.

    Given a dead executor,
    When the trader restarts,
    Then only exposed wallets stop at fifteen minutes.
    """
    wallet = (await _add_wallet(halt_repo, "watch")).wallet_public_id
    sample = loss_sample(wallet)
    sample.exposure = exposed
    anchor = loss_anchor(sample)
    async with halt_repo.session() as session:
        session.add_all((sample, anchor))
        await session.commit()
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    for seconds in (119, 120, 899, 900, 901):
        now = sample.requested_at + timedelta(seconds=seconds)
        clock.now.return_value = now
        restart = SQLAlchemyRepository(halt_repo.db_url)
        try:
            await watch.watch_live_loss(restart)
        finally:
            await restart.engine.dispose()
        async with halt_repo.session() as session:
            store = LiveLossStore(session, wallet)
            steps = await store.outage_steps(await store.position(anchor))
            assert ("blind" in steps) == (seconds >= 120)
            assert ("latched" in steps) == (seconds >= 900 and exposed)
            assert (exposure_block(await store.position(anchor), now) is not None) == (
                seconds >= 120
            )
        assert (await _state(halt_repo)).latched == (seconds >= 900 and exposed)


@pytest.mark.parametrize(
    "condition", ["new_send", "unreadable", "missing_sample", "margin", "overdue_funding"]
)
async def test_uncertain_exposure_stops(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, condition: str
) -> None:
    """Fail closed.

    Given last known flat,
    When a later send or missing evidence makes exposure possible,
    Then fail closed.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    if condition == "new_send":
        await case.observation("0")
        await case.place(case.request(0.1))
    if condition == "unreadable":
        monkeypatch.setattr(
            LiveLossStore, "claimed_since", AsyncMock(side_effect=RuntimeError("read failed"))
        )
    old = datetime.now(UTC) - timedelta(minutes=16)
    async with case.primary.session() as session:
        if condition == "missing_sample":
            await session.execute(delete(LiveLossSample))
            await session.execute(update(LiveLossAnchor).values(budget_started_at=old))
        elif condition == "overdue_funding":
            session.add(loss_funding(wallet, age=901))
            await session.execute(update(LiveLossSample).values(exposure=True))
        else:
            await session.execute(
                update(LiveLossSample).values(requested_at=old, exposure=condition == "margin")
            )
        await session.commit()
    await watch.watch_live_loss(case.primary)
    state = await _state(case.primary)
    assert state.latched
    assert ("funding" in state.reason) == (condition == "overdue_funding")


async def test_two_outages_one_stop_and_repair(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Repair once and record both outages.

    Given two blind accounts and a missing latch,
    When watched,
    Then repair once and record both outages.
    """
    wallets = [
        (await _add_wallet(halt_repo, label)).wallet_public_id for label in ("first", "second")
    ]
    async with halt_repo.session() as session:
        await session.execute(delete(LiveHaltLatch))
        for wallet in wallets:
            sample = loss_sample(wallet, age=930)
            sample.exposure = True
            session.add_all((sample, loss_anchor(sample)))
        await session.commit()
    latch = AsyncMock(wraps=watch.latch_live_halt)
    monkeypatch.setattr(watch, "latch_live_halt", latch)
    await watch.watch_live_loss(halt_repo)
    await watch.watch_live_loss(halt_repo)
    assert (await _state(halt_repo)).latched
    latch.assert_awaited_once()
    async with halt_repo.session() as session:
        assert sorted(await session.scalars(select(LiveLossOutage.step))) == [
            "blind",
            "blind",
            "latched",
        ]


async def test_watch_read_failure_retries(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The five second sweep survives and retries.

    Given a broken connection,
    When the watch runs,
    Then the five second sweep survives and retries.
    """
    read = AsyncMock(side_effect=[RuntimeError(), []])
    monkeypatch.setattr(watch, "current_anchors", read)
    await watch.watch_live_loss(halt_repo)
    await watch.watch_live_loss(halt_repo)
    assert read.await_count == 2


async def test_paging_survives_restart(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deduplicate by durable evidence.

    Given blind and funding alerts,
    When delivery fails or the scanner restarts,
    Then deduplicate by durable evidence.
    """
    wallet = (await _add_wallet(halt_repo, "watch")).wallet_public_id
    emit = AsyncMock(side_effect=[RuntimeError(), None, None])
    recipients = AsyncMock(return_value={})
    known = AsyncMock(side_effect=[False, False, False, True, True, True])
    monkeypatch.setattr(paging, "resolve_live_halt_recipients", recipients)
    monkeypatch.setattr(paging, "check_dedup_since", known)
    scanner = paging.LiveLossPagingScanner(repo=halt_repo, emit_alert_row=emit)
    await scanner.run_once()
    recipients.assert_not_awaited()
    anchor = await seed_loss_anchor(halt_repo, wallet, age=121)
    funding = loss_funding(wallet)
    async with halt_repo.session() as session:
        session.add(funding)
        await session.commit()
    await watch.watch_live_loss(halt_repo)
    await scanner.run_once()
    emit.assert_not_awaited()
    recipients.return_value = {"owner": None}
    for _ in range(3):
        await paging.LiveLossPagingScanner(repo=halt_repo, emit_alert_row=emit).run_once()
    assert emit.await_count == 3
    outage, deposit, retry = [call.args[0] for call in emit.await_args_list]
    assert outage == retry and outage["dedup_key"].endswith(anchor.sample_id)
    assert deposit["dedup_key"].endswith(funding.ledger_id)
    assert deposit["is_safety_critical"] and outage["priority"] == "high"
    assert known.await_args_list[-1].kwargs["since"] == funding.detected_at
    for row in (outage, deposit):
        assert resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="en",
        ) == (row["title"], row["body"])
        pl_title, pl_body = resolve_alert_strings(
            payload=row["payload"],
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="pl",
        )
        assert pl_title != row["title"]
        assert pl_body != row["body"]


async def test_alerts_pass_the_alert_service(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Publish both alerts with a grouping key that the frame and Apple accept.

    Given an outage and a ledger entry with identities as long as in production,
    When the alert service stores and publishes both alerts,
    Then each frame goes out, grouped by its own evidence in at most 64 bytes.
    """
    wallet = (await _add_wallet(halt_repo, "watch")).wallet_public_id
    anchor = await seed_loss_anchor(halt_repo, wallet, age=121)
    funding = loss_funding(wallet)
    async with halt_repo.session() as session:
        session.add(funding)
        await session.commit()
    await watch.watch_live_loss(halt_repo)
    owner = AsyncMock(return_value={str(uuid7()): None})
    monkeypatch.setattr(paging, "resolve_live_halt_recipients", owner)
    publisher = MagicMock(spec=MessagePublisher, tracker=SequenceTracker(), send=AsyncMock())
    sidecar = NotifySidecar(
        subscriber=MagicMock(spec=ValidatedSubscriber),
        repo=halt_repo,
        apns=None,
        apns_topic="",
        tracker=SequenceTracker(),
        publisher=publisher,
    )
    await paging.LiveLossPagingScanner(
        repo=halt_repo, emit_alert_row=sidecar._persist_and_fanout_row
    ).run_once()
    keys = [call.args[1].thread_key for call in publisher.send.await_args_list]
    assert keys == [
        f"snapper.live_loss.{anchor.sample_id}",
        f"snapper.live_loss.{funding.ledger_id}",
    ]
    assert all(len(key.encode()) <= 64 for key in keys)


async def test_scan_loop_recovers(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The supervised task can still shut down.

    Given a failed scan,
    When a second scan succeeds,
    Then the supervised task can still shut down.
    """
    done = asyncio.Event()
    scanner = paging.LiveLossPagingScanner(
        repo=halt_repo, emit_alert_row=AsyncMock(), interval_seconds=0
    )

    async def scan() -> None:
        """Fail once and signal the next scan."""
        if not failed.is_set():
            failed.set()
            raise RuntimeError
        done.set()

    failed = asyncio.Event()
    monkeypatch.setattr(scanner, "run_once", scan)
    await scanner.stop()
    await scanner.start()
    await asyncio.wait_for(done.wait(), timeout=3)
    await scanner.stop()


_LOSS_BLOCKS = (
    "anchor_missing",
    "sample_stale",
    "limit_reached",
    "funding_unconfirmed",
    "state_unavailable",
)


async def _block(case: WalletCase, state: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Introduce a loss refusal for any order that can increase exposure."""
    async with case.primary.session() as session:
        if state == "anchor_missing":
            await session.execute(delete(LiveLossAnchor))
        elif state == "sample_stale":
            await session.execute(
                update(LiveLossSample).values(requested_at=datetime.now(UTC) - timedelta(minutes=3))
            )
        elif state == "limit_reached":
            session.add(loss_sample(case.credential.wallet_public_id, "50"))
        elif state == "funding_unconfirmed":
            session.add(loss_funding(case.credential.wallet_public_id))
        else:
            monkeypatch.setattr(LiveLossStore, "anchor", AsyncMock(side_effect=RuntimeError()))
        await session.commit()


@pytest.mark.parametrize("state", _LOSS_BLOCKS)
async def test_exit_and_cancel_remain_available(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Recheck the loss gate at the send claim and at every reservation.

    Given a reserved buy,
    When risk deteriorates,
    Then block new buys and refuse an unproven exit before contacting the venue.
    """
    case = wallet_case
    await case.observation("0.1")
    buy = case.request(0.1)
    await case.command(buy)
    await _block(case, state, monkeypatch)
    with pytest.raises(LiveSubmitRefusalError, match=f"live_loss_{state}"):
        await case.gate().submit(buy)
    with pytest.raises(CapsViolationError, match=f"live_loss_{state}"):
        await case.command(case.request(0.1))
    with pytest.raises(CapsViolationError, match="live_halt_reduction_unproven"):
        await case.command(case.request(0.1, OrderSideEnum.SELL))
    case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("state", _LOSS_BLOCKS)
async def test_proven_exit_under_block(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """The sale and its sweep cancel still pass.

    Given booked inventory,
    When loss blocks exposure,
    Then the sale and its sweep cancel still pass.
    """
    case = wallet_case
    await case.observation("0.1")
    await _store_cash_position(case, 0.1)
    await _block(case, state, monkeypatch)
    sell = case.request(0.1, OrderSideEnum.SELL)
    command_id = await case.command(sell)
    venue_id = (await case.gate().submit(sell)).id
    await case.primary.update_trade_command_status(
        command_id, "accepted", datetime.now(UTC), str(uuid7()), 1, exchange_order_id=venue_id
    )
    await _cancel_kept_wallet_order(case, _wallet_executor(case), sell, venue_id, monkeypatch)


@pytest.mark.parametrize("state", _LOSS_BLOCKS)
@pytest.mark.parametrize("boundary", ["reservation", "send"])
async def test_loss_block_defers_a_contested_exit(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str, boundary: str
) -> None:
    """Keep the way out open, as a retry, while another order claims part of it.

    Given: One BTC held, an external open sale of 0.6 BTC and no latch.
    When: A loss block appears, and a 0.7 BTC exit is reserved or sent.
    Then: The exit is deferred as an unproven reduction, never refused for good,
        and nothing reaches the venue.
    """
    case = wallet_case
    await case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await case.observation("1")
    await _store_cash_position(case, 1.0)
    external = case.request(0.6, OrderSideEnum.SELL)
    case.venue.open["MANUAL"] = raw_order(external) | {"cl_ord_id": None}
    await case.refresh_after(11)
    exit_order = case.request(0.7, OrderSideEnum.SELL)
    if boundary == "send":
        await case.command(exit_order)
    await _block(case, state, monkeypatch)
    if boundary == "reservation":
        with pytest.raises(CapsViolationError, match=LIVE_HALT_REDUCTION_UNPROVEN):
            await case.command(exit_order)
    else:
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_REDUCTION_UNPROVEN):
            await case.gate().submit(exit_order)
    assert not (await _state(case.primary)).latched
    case.venue.create_order.assert_not_awaited()
    assert await case.facts(exit_order.client_order_id) == set()


@pytest.mark.parametrize("state", [*_LOSS_BLOCKS, "straddle"])
@pytest.mark.parametrize("snapshot_short", ["1.2", "0.4"])
async def test_proven_short_cover_under_block(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str, snapshot_short: str
) -> None:
    """Allow a proven EUR 120 cover and its cancellation through every loss block.

    Given: The trader booked a 1.18 BTC short and a 0.02 BTC base fee with opt-in enabled.
    When: A reduce-only buy exceeds the order cap and may also exceed the wallet cap.
    Then: The gates audit each exemption, send once after a fresh proof and allow cancellation.
    """
    case = wallet_case
    await case.observation("0", short=snapshot_short)
    await _store_booked_short(case)
    await seed_cap_reduction_exemption(case.primary, "true")
    if state == "straddle":
        await _freeze(case)
    else:
        await _block(case, state, monkeypatch)
    cover = _margin(case.request(1.2), 2)
    command_id = await case.command(cover)
    at_insert = [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]
    if snapshot_short == "0.4":
        at_insert.append(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)
    assert await _buy_exemptions(case) == at_insert
    case.venue.positions = {"sell": margin_position("sell", "1.2")}
    venue_id = (await case.gate().submit(cover)).id
    case.venue.create_order.assert_awaited_once()
    sent = case.venue.sent()
    assert (sent.side, sent.reduce_only, sent.amount) == (OrderSideEnum.BUY, True, 1.2)
    assert await _buy_exemptions(case) == [*at_insert, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]
    await case.primary.update_trade_command_status(
        command_id, "accepted", datetime.now(UTC), str(uuid7()), 1, exchange_order_id=venue_id
    )
    await _cancel_kept_wallet_order(case, _wallet_executor(case), cover, venue_id, monkeypatch)


@pytest.mark.parametrize("condition", ["disabled", "revoked", "partial"])
async def test_loss_block_does_not_grant_a_short_cover_exemption(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, condition: str
) -> None:
    """Recheck the reduction proof before applying the order cap at send time.

    Given: A wallet at its loss limit and a booked short above the order cap.
    When: Opt-in is absent, revoked before send, or a fill consumes part of the short.
    Then: The blocked wallet cannot use the old proof to send the buy.
    """
    case = wallet_case
    await case.observation("0", short="1.2")
    await _store_booked_short(case)
    await _block(case, "limit_reached", monkeypatch)
    cover = _margin(case.request(1.2), 2)
    if condition == "disabled":
        with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
            await case.command(cover)
        assert await _buy_exemptions(case) == []
    else:
        await seed_cap_reduction_exemption(case.primary, "true")
        await case.command(cover)
        if condition == "revoked":
            await case.set_value(LIVE_CAP_REDUCTION_EXEMPTION, "false")
            refusal = LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
        else:
            await _book_partial_cover(case)
            refusal = LIVE_HALT_REDUCTION_UNPROVEN
        with pytest.raises(LiveSubmitRefusalError, match=refusal):
            await case.gate().submit(cover)
        assert await _buy_exemptions(case) == [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]
    assert not await case.facts(cover.client_order_id)
    case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("exposed", [False, True])
async def test_funding_deadline_with_fresh_equity(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, exposed: bool
) -> None:
    """Distinguish funding age from the age of the last valid sample.

    Given an unconfirmed deposit and a fresh sample,
    When the deposit reaches fifteen minutes,
    Then the watch latches only the exposed account.
    """
    wallet = (await _add_wallet(halt_repo, "watch")).wallet_public_id
    funding = loss_funding(wallet, age=899)
    sample = loss_sample(wallet, "120")
    sample.exposure = exposed
    await seed_loss_anchor(halt_repo, wallet, age=1000)
    async with halt_repo.session() as session:
        session.add_all((sample, funding))
        await session.commit()
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    for age in (899, 900):
        clock.now.return_value = funding.detected_at + timedelta(seconds=age)
        await watch.watch_live_loss(halt_repo)
        assert (await _state(halt_repo)).latched == (age == 900 and exposed)


@pytest.mark.parametrize("retire", [True, False])
@pytest.mark.parametrize("action", ["watch", "page"])
async def test_inactive_budget_is_history(
    wallet_case: WalletCase, retire: bool, action: str
) -> None:
    """Limit enforcement to the active wallet and account.

    Given an abandoned anchor,
    When the account moves or retires,
    Then never stop or page.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    async with case.primary.session() as session:
        await session.execute(
            update(LiveLossSample).values(
                requested_at=datetime.now(UTC) - timedelta(minutes=16), exposure=True
            )
        )
        session.add(loss_funding(wallet, age=950))
        if retire:
            await session.execute(update(WalletCredential).values(known_to=datetime.now(UTC)))
        else:
            other = loss_sample(wallet)
            other.account_id = ACCOUNT_B
            session.add(other)
        await session.commit()
    if action == "watch":
        await watch.watch_live_loss(case.primary)
        assert not (await _state(case.primary)).latched
        async with case.primary.session() as session:
            assert not await session.scalar(select(LiveLossOutage))
    else:
        async with case.primary.session() as session:
            assert not await alertable_funding(session)


@pytest.mark.parametrize("condition,expected", [("skew", True), ("open", True), ("other", False)])
async def test_claim_scope_and_skew(
    wallet_case: WalletCase, condition: str, expected: bool
) -> None:
    """Recognize possible sends near the sample boundary.

    Given apparent flatness,
    When claims cross the sample boundary,
    Then only this account counts.
    """
    case = wallet_case
    await case.observation("0")
    order = case.request(0.1)
    await case.place(order)
    seen = datetime.now(UTC) - timedelta(minutes=16)
    async with case.primary.session() as session:
        await session.execute(update(LiveLossSample).values(requested_at=seen, exposure=False))
        started = (
            await session.scalars(
                select(LiveWalletReservationFact).where(LiveWalletReservationFact.fact == "started")
            )
        ).one()
        if condition == "other":
            started.detail = {**(started.detail or {}), "account_id": ACCOUNT_B}
        else:
            started.recorded_at = seen - timedelta(seconds=5 if condition == "skew" else 60)
        if condition == "skew":
            session.add(
                LiveWalletReservationFact(
                    wallet_id=started.wallet_id,
                    client_id=started.client_id,
                    fact="closed",
                    recorded_at=seen,
                )
            )
        await session.commit()
    await watch.watch_live_loss(case.primary)
    assert (await _state(case.primary)).latched is expected


async def test_outage_waiting_to_page_after_move(wallet_case: WalletCase) -> None:
    """Recheck the account before paging an old outage.

    Given a blind wallet with an undelivered page,
    When it moves to another account,
    Then the old outage becomes historical evidence.
    """
    case = wallet_case
    since = datetime.now(UTC) - timedelta(minutes=3)
    async with case.primary.session() as session:
        await session.execute(update(LiveLossSample).values(requested_at=since))
        await session.commit()
    await watch.watch_live_loss(case.primary)
    async with case.primary.session() as session:
        assert await alertable_outages(session, since)
        other = loss_sample(case.credential.wallet_public_id)
        other.account_id = ACCOUNT_B
        session.add(other)
        await session.commit()
    async with case.primary.session() as session:
        assert not await alertable_outages(session, since)


async def _freeze(case: WalletCase) -> Observation:
    """Commit a fresh split verdict to an anchored wallet."""
    uncertain = replace(
        _seen("90"), reading=AccountReading({"EUR": Decimal(90)}, Decimal(40), Decimal(0), False)
    )
    assert await _record(case.primary, uncertain, case.credential) == "uncertain"
    return uncertain


async def test_straddle_deadline_latches_and_pages(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Persist the first uncertain time even after another disputed sample.

    Given last known flat and no sends,
    When readings straddle the limit for two minutes,
    Then latch once with the loss reason and issue the high priority live halt alert,
    whose body leaves the reason out as every halt page does.
    """
    case = wallet_case
    uncertain = await _freeze(case)
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    for seconds in (119, 120, 121):
        clock.now.return_value = uncertain.requested_at + timedelta(seconds=seconds)
        if seconds == 119:
            later = replace(uncertain, requested_at=clock.now.return_value)
            assert await _record(case.primary, later, case.credential) == "uncertain"
        await watch.watch_live_loss(case.rival)
        assert (await _state(case.primary)).latched == (seconds >= 120)
    emit = AsyncMock()
    monkeypatch.setattr(
        halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value={"owner": None})
    )
    monkeypatch.setattr(halt_paging, "check_dedup_since", AsyncMock(return_value=False))
    await halt_paging.LiveHaltPagingScanner(repo=case.primary, emit_alert_row=emit).run_once()
    alert = emit.await_args_list[0].args[0]
    assert alert["alert_type"] == "live_halt_latched" and alert["is_safety_critical"]
    assert "possible loss" in (await _state(case.primary)).reason
    assert "possible loss" not in alert["body"]


@pytest.mark.parametrize("kraken", [40, 100])
async def test_unpriced_funding_deadline(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, kraken: int
) -> None:
    """Bound the uncertainty even if sale proceeds could hide the entire loss.

    Given a previously flat account and an unpriced deposit,
    When the first sample shows a breach or apparently unchanged equity,
    Then a later inconclusive sample cannot postpone the two-minute stop.
    """
    case = wallet_case
    first = _seen(str(kraken), _entry("credit", asset="NEW"))
    assert await _record(case.primary, first, case.credential) == (
        "breach" if kraken == 40 else "uncertain"
    )
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = first.requested_at + timedelta(seconds=119)
    later = replace(_seen("100"), requested_at=clock.now.return_value)
    assert await _record(case.primary, later, case.credential) == "uncertain"
    await watch.watch_live_loss(case.rival)
    assert not (await _state(case.primary)).latched
    clock.now.return_value += timedelta(seconds=1)
    await watch.watch_live_loss(case.rival)
    assert (await _state(case.primary)).latched


async def test_unpriced_funding_requires_valid_recovery(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep uncertainty through a failed read and clear it when the price returns.

    Given a low local reading while Kraken includes an unmarked deposit,
    When the next account read splits and a valid priced sample follows,
    Then neither the split read nor the old deadline latches the halt.
    """
    case = wallet_case
    credit = _entry("credit", amount="1", balance="1", asset="NEW")
    first = replace(
        _seen("40", credit),
        reading=AccountReading(
            {"EUR": Decimal(40), "NEW": Decimal(1)}, Decimal(100), Decimal(0), False
        ),
    )
    assert await _record(case.primary, first, case.credential) == "uncertain"
    split = Observation(datetime.now(UTC), first.account_id, fault="account_moved")
    assert await _record(case.primary, split, case.credential) == "invalid"
    priced = replace(
        _seen("100", credit),
        reading=AccountReading(
            {"EUR": Decimal(100), "NEW": Decimal(1)}, Decimal(160), Decimal(0), False
        ),
        marks={"NEW": AssetMark(Decimal(60))},
    )
    assert await _record(case.primary, priced, case.credential) == "valid"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = first.requested_at + timedelta(seconds=121)
    await watch.watch_live_loss(case.rival)
    assert not (await _state(case.primary)).latched


async def test_straddle_followed_by_invalid_clear_readings(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report the lack of valid clearance accurately.

    Given a split verdict,
    When both readings subsequently show smaller losses but still disagree,
    Then the stop explains that no valid sample cleared the possible loss.
    """
    case = wallet_case
    first = await _freeze(case)
    later = replace(
        _seen("90"), reading=AccountReading({"EUR": Decimal(90)}, Decimal(80), Decimal(0), False)
    )
    assert await _record(case.primary, later, case.credential) == "invalid"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = first.requested_at + timedelta(seconds=120)
    await watch.watch_live_loss(case.rival)
    state = await _state(case.primary)
    assert state.latched and "No valid equity sample" in state.reason
    assert "possible loss" in state.reason


async def test_straddle_allows_exit_and_clears_on_valid_sample(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real reduction remains available during the freeze.

    Given conflicting readings with booked inventory,
    When the wallet reduces exposure and receives a valid sample,
    Then no timeout survives recovery.
    """
    case = wallet_case
    await case.observation("0.1")
    await _store_cash_position(case, 0.1)
    uncertain = await _freeze(case)
    with pytest.raises(CapsViolationError, match="live_loss_sample_stale"):
        await case.command(case.request(0.1))
    sell = case.request(0.1, OrderSideEnum.SELL)
    await case.command(sell)
    assert (await case.gate().submit(sell)).id
    assert await _record(case.primary, _seen("90"), case.credential) == "valid"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = uncertain.requested_at + timedelta(seconds=121)
    await watch.watch_live_loss(case.primary)
    assert not (await _state(case.primary)).latched


async def test_invalid_breach_starts_deadline(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Start the clock even if both valuations already breach.

    Given a flat account whose readings fall to 40 and 45,
    When the retake fails and the confirmation window expires,
    Then the watch latches two minutes after the first breach.
    """
    case = wallet_case
    first = replace(
        _seen("40"), reading=AccountReading({"EUR": Decimal(40)}, Decimal(45), Decimal(0), False)
    )
    assert await _record(case.primary, first, case.credential) == "breach"
    failed = Observation(datetime.now(UTC), first.account_id, fault="account_unreadable")
    assert await _record(case.primary, failed, case.credential) == "invalid"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    for seconds in (119, 120):
        clock.now.return_value = first.requested_at + timedelta(seconds=seconds)
        await watch.watch_live_loss(case.rival)
        assert (await _state(case.primary)).latched == (seconds == 120)


@pytest.mark.parametrize("reason", ["account_moved", "account_unreadable", "negative_balance"])
async def test_pending_credit_does_not_replace_account_fault(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """Distinguish a read outage from an unresolved credit.

    Given a flat wallet whose initially unpriced credit now has a valid mark,
    When the next read fails while confirmation is pending,
    Then the original fault survives and the watch has no short deadline.
    """
    case = wallet_case
    first = _seen("100", _entry("credit", amount="1", asset="NEW"))
    assert await _record(case.primary, first, case.credential) == "uncertain"
    priced = replace(_seen("100"), marks={"NEW": AssetMark(Decimal(1))})
    assert await _record(case.primary, priced, case.credential) == "valid"
    failed = Observation(datetime.now(UTC), first.account_id, fault=reason)
    if reason == "negative_balance":
        failed = replace(
            _seen("100"),
            reading=AccountReading({"BTC": Decimal(-1)}, Decimal(0), Decimal(0), False),
        )
    assert await _record(case.primary, failed, case.credential) == "invalid"
    async with case.primary.session() as session:
        store = LiveLossStore(session, case.credential.wallet_public_id)
        row = await store.latest_attempt()
        assert row and row.invalid_reason == reason
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = failed.requested_at + timedelta(seconds=121)
    await watch.watch_live_loss(case.rival)
    assert not (await _state(case.primary)).latched


@pytest.mark.parametrize("working", [True, False])
async def test_valid_breach_then_outage(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, working: bool
) -> None:
    """Stop after failed retakes regardless of exposure.

    Given a valid loss at the limit with a working order or a flat account,
    When retakes split and then fail to read the account,
    Then the watch latches at 120 seconds and the sweep cancels any working order.
    """
    case = wallet_case
    await case.observation("0")
    order = case.request(0.1)
    if working:
        command = await case.command(order)
        venue_id = (await case.gate().submit(order)).id
        await case.primary.update_trade_command_status(
            command, "accepted", datetime.now(UTC), str(uuid7()), 1, exchange_order_id=venue_id
        )
    first = _seen("50")
    assert await _record(case.primary, first, case.credential) == "breach"
    async with case.primary.session() as session:
        sample = await LiveLossStore(session, case.credential.wallet_public_id).latest_attempt()
        assert sample and sample.valid and sample.breach and sample.exposure is working
    for delay, fault in ((4, "account_moved"), (119, "account_unreadable")):
        failed = Observation(
            first.requested_at + timedelta(seconds=delay), first.account_id, fault=fault
        )
        assert await _record(case.primary, failed, case.credential) == "invalid"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    for seconds in (119, 120):
        clock.now.return_value = first.requested_at + timedelta(seconds=seconds)
        await watch.watch_live_loss(case.rival)
        assert (await _state(case.primary)).latched == (seconds == 120)
        await LiveHaltSweeper(case.rival).run_once()
        expected = [order.client_order_id] if working and seconds == 120 else []
        assert [row.client_order_id for row in await _cancels(case.primary)] == expected


async def test_valid_breach_cleared_before_deadline(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a valid recovery clears the breach deadline.

    Given a valid sample at the limit,
    When a valid sample below the limit arrives just before two minutes,
    Then the active deadline clears and the watch leaves the latch released.
    """
    case = wallet_case
    first = _seen("50")
    assert await _record(case.primary, first, case.credential) == "breach"
    async with case.primary.session() as session:
        store = LiveLossStore(session, case.credential.wallet_public_id)
        assert first.account_id
        anchor = await store.anchor(first.account_id)
        assert anchor
        position = await store.position(anchor)
        assert position.unresolved_since == first.requested_at and position.loss == 50
    recovered = replace(_seen("51"), requested_at=first.requested_at + timedelta(seconds=119))
    assert await _record(case.primary, recovered, case.credential) == "valid"
    async with case.primary.session() as session:
        position = await LiveLossStore(session, anchor.wallet_id).position(anchor)
        assert position.unresolved_since is None and position.loss == 49
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = first.requested_at + timedelta(seconds=120)
    await watch.watch_live_loss(case.rival)
    assert not (await _state(case.primary)).latched


async def _outage_steps(case: WalletCase) -> list[str]:
    """Read every recorded outage step."""
    async with case.primary.session() as session:
        return sorted(await session.scalars(select(LiveLossOutage.step)))


async def test_latched_breaches_leave_later_outages_armed(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Record a latch only where one happens, and reset only after a valid clearance.

    Given a valid breach that latched at its two-minute deadline,
    When further breaches arrive while latched and the loss is then resolved,
    Then no outage step is added, reset waits for a valid sample below the limit,
    and a later blind outage with exposure still latches.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    first = _seen("50", age=200)
    assert await _record(case.primary, first, case.credential) == "breach"
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = first.requested_at + timedelta(seconds=120)
    await watch.watch_live_loss(case.rival)
    episode = (await _state(case.primary)).episode_id
    assert episode and await _outage_steps(case) == ["blind", "latched"]
    for age in (60, 40):
        later = _seen("50", age=age)
        assert await _record(case.primary, later, case.credential) in ("breach", "latched")
        clock.now.return_value = later.requested_at + timedelta(seconds=2)
        await watch.watch_live_loss(case.rival)
    assert await _outage_steps(case) == ["blind", "latched"]
    async with case.primary.session() as session:
        await session.execute(update(LiveLossAnchor).values(equity_eur="90"))
        await session.commit()
    with pytest.raises(LiveHaltRequestError, match="unresolved") as raised:
        await _reset(case.primary, episode)
    assert raised.value.code == "live_loss_limit_reached"
    cleared = _seen("50")
    assert await _record(case.primary, cleared, case.credential) == "valid"
    assert not (await _reset(case.primary, episode)).latched
    async with case.primary.session() as session:
        await session.execute(update(LiveLossSample).values(exposure=True))
        await session.commit()
    clock.now.return_value = cleared.requested_at + timedelta(seconds=901)
    await watch.watch_live_loss(case.rival)
    assert (await _state(case.primary)).latched


async def test_expired_breach_with_an_armed_deadline_blocks_exposure(
    wallet_case: WalletCase,
) -> None:
    """Keep admission closed until a new valid sample clears the watch deadline.

    Given a breach older than the confirmation window and a subsequent funding adjustment,
    When the stored equity is within the limit but the watch deadline is still armed,
    Then new exposure remains blocked.
    """
    case = wallet_case
    first = _seen("50", age=65)
    assert await _record(case.primary, first, case.credential) == "breach"
    async with case.primary.session() as session:
        await session.execute(update(LiveLossAnchor).values(equity_eur="80"))
        await session.commit()
        store = LiveLossStore(session, case.credential.wallet_public_id)
        anchor = await store.anchor(ACCOUNT_A)
        assert anchor
        position = await store.position(anchor)
        now = first.requested_at + timedelta(seconds=65)
        assert position.loss == 30 < position.limit
        assert position.unresolved_since and not position.recent_breach(now)
        assert exposure_block(position, now) == "live_loss_limit_reached"


async def test_new_budget_on_the_outage_sample_starts_unconsumed(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scope outage steps to the budget, so a re-anchor cannot inherit a consumed latch.

    Given a sample whose outage already latched the previous budget,
    When the owner re-anchors on that sample and the account then stays blind with exposure,
    Then the watch latches again at fifteen minutes.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    async with case.primary.session() as session:
        anchor = await LiveLossStore(session, wallet).anchor(ACCOUNT_A)
        assert anchor
        sample = loss_sample(wallet)
        sample.exposure, sample.anchor_id = True, anchor.anchor_id
        session.add(sample)
        session.add(
            LiveLossOutage(
                sample_id=sample.public_id,
                budget_id=anchor.sample_id,
                step="latched",
                wallet_id=wallet,
                recorded_at=datetime.now(UTC),
            )
        )
        await session.execute(
            update(LiveLossAnchor)
            .where(LiveLossAnchor.anchor_id == anchor.anchor_id)
            .values(sample_id=sample.public_id, kind="re_anchor")
        )
        await session.commit()
    clock = MagicMock()
    monkeypatch.setattr(watch, "datetime", clock)
    clock.now.return_value = sample.requested_at + timedelta(seconds=901)
    await watch.watch_live_loss(case.rival)
    assert (await _state(case.primary)).latched
    assert sorted(await _outage_steps(case)) == ["blind", "latched", "latched"]
