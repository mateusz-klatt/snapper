"""Edge-case and branch coverage tests for #1150 Part 2 cutover modules."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest

from snapper.application.futures_keeper import loop as loop_module
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.manual_sync import ManualSyncContext
from snapper.application.futures_keeper.manual_sync import hard_wait_refusal_code
from snapper.application.futures_keeper.manual_sync import manual_round_number
from snapper.application.futures_keeper.manual_sync import record_open_send_outcome
from snapper.application.futures_keeper.manual_sync import strategy_conflict_reason
from snapper.application.futures_keeper.manual_sync import sync_live_manual_requests
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.requests import KeeperState
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.requests import describe_rehearsals
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import read_live_exit
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_halt_store import LIVE_HALT_KEEPER_REFUSAL_CODE
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SIZE = Decimal("0.005")


@pytest.fixture
async def sqlite_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite database with all keeper tables."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'edges.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _live_settings() -> FakeSettings:
    """Return live settings with ETH target enabled."""
    svc = FakeSettings()
    svc.values |= {
        LIVE_TRADING_MODE: "enabled",
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
    }
    return svc


def _open_req(
    now_str: str = "12:00",
    *,
    key: str | None = None,
    valid_for: timedelta = timedelta(minutes=2),
) -> NewKeeperOpenRequest:
    """Build a valid live manual open request."""
    return NewKeeperOpenRequest(
        binding=default_live_binding(),
        requested_by_user_public_id=OWNER_ACTOR,
        mode="live",
        instrument=ETH,
        side=BUY,
        size=SIZE,
        reference_price=PRICE,
        reference_price_at=at(now_str),
        idempotency_key=key or f"edge-{uuid7()}",
        valid_for=valid_for,
    )


def _keeper_request(side: TradeSideEnum | None = BUY) -> KeeperRequest:
    """Build a live KeeperRequest wrapper for KeeperDesk calls."""
    return KeeperRequest(
        instrument=ETH,
        mode="live",
        side=side,
        size=None if side is None else SIZE,
        asked_at=at("12:00"),
        asked_by=OWNER_ACTOR,
    )


def _make_round(
    round_number: int,
    *,
    event: str = SENT,
    finished: bool = False,
    tables: FakeTables | None = None,
) -> KeeperRound:
    """Build one synthetic keeper round with chosen opening outcome and finish state.

    With ``tables`` its records are stored there as well.
    """
    now = at("12:00")
    order = KeeperOrder(scope_of(), now.date(), round_number, "open", 1)
    recs = [KeeperRecord(order, SENT, BUY, SIZE, now, PRICE, ends_at=now + timedelta(hours=1))]
    if event == ACCEPTED:
        recs.append(KeeperRecord(order, ACCEPTED, BUY, SIZE, now + timedelta(seconds=1), PRICE))
    elif event in (EXPIRED, REFUSED, EMPTY):
        recs.append(KeeperRecord(order, event, BUY, Decimal(0), now + timedelta(seconds=1)))
    if finished:
        if event == ACCEPTED:
            close_order = KeeperOrder(scope_of(), now.date(), round_number, "close", 1)
            recs.append(KeeperRecord(close_order, SENT, SELL, SIZE, now + timedelta(seconds=2)))
            recs.append(
                KeeperRecord(close_order, ACCEPTED, SELL, SIZE, now + timedelta(seconds=3), PRICE)
            )
        recs.append(KeeperRecord(order, FINISHED, BUY, Decimal(0), now + timedelta(seconds=4)))
    if tables is not None:
        tables.records = recs
    return read_rounds(recs)[0]


async def _status(tables: KeeperTables, public_id: str) -> str:
    """Return the current durable status of ``public_id``."""
    row = await tables.get_live_request(public_id)
    assert row is not None
    return row.status


def _sync_ctx(rounds: tuple[KeeperRound, ...], moment: str = "12:00") -> ManualSyncContext:
    """Build a live ManualSyncContext at ``moment``."""
    target = read_target({ETH: TARGET}, scope_of())
    assert target is not None
    instr = KeeperInstructions("on", {ETH: TARGET}, None, None)
    return ManualSyncContext(
        scope=scope_of(),
        target=target,
        is_wrong=False,
        rounds=rounds,
        signal=None,
        instructions=instr,
        result_usd=Decimal(0),
        now=at(moment),
        key=default_live_binding(),
        ended=frozenset(
            item.first.client_order_id for item in rounds if item.finished_at is not None
        ),
    )


async def _bind_open(
    tables: FakeTables, round_number: int
) -> tuple[LiveManualRequest, KeeperRecord]:
    """Enqueue, claim, and bind one synthetic live open request to ``round_number``."""
    now = at("12:00")
    req = await tables.enqueue_live_open(_open_req(), now=now)
    await tables.claim_live_request(req.slot, WALLET, now=now)
    order = KeeperOrder(scope_of(), now.date(), round_number, "open", 1)
    step = KeeperRecord(order, SENT, BUY, SIZE, now, PRICE, ends_at=now + timedelta(hours=1))
    assert await tables.claim_live_opening(
        step, manual_request_id=req.public_id, key=default_live_binding(), now=now
    )
    snap = await tables.get_live_request(req.public_id)
    assert snap is not None
    return snap, step


async def test_database_claim_edges_expiry_settlement_and_describe(
    sqlite_repo: SQLAlchemyRepository,
) -> None:
    """Cover claim_live_opening conflict, expiry, mismatch, settlement, and describe projection.

    Given: Real SQLite keeper tables with queued and claimed manual opens.
    When: ``claim_live_opening`` faces an expired open, a non-claimed conflict, and a mismatched
        side, and ``mark_live_expired``, ``settle_live_open_no_execution``, and ``describe`` run.
    Then: Expiry commits ``expired``; conflicts and mismatches roll back cleanly; settlement
        resolves the bound open; and ``describe`` projects ``to_status_dict`` safely.
    """
    tables = KeeperTables(sqlite_repo, _live_settings())
    now = at("12:00")

    expiring = await tables.enqueue_live_open(_open_req(valid_for=timedelta(seconds=30)), now=now)
    await tables.claim_live_request(expiring.slot, WALLET, now=now)
    step_exp = KeeperRecord(
        KeeperOrder(scope_of(), now.date(), 11, "open", 1),
        SENT,
        BUY,
        SIZE,
        now + timedelta(seconds=35),
        PRICE,
        ends_at=now + timedelta(hours=1),
    )
    assert not await tables.claim_live_opening(
        step_exp,
        manual_request_id=expiring.public_id,
        key=default_live_binding(),
        now=now + timedelta(seconds=35),
    )
    assert await _status(tables, expiring.public_id) == "expired"

    active = await tables.enqueue_live_open(_open_req(), now=now)
    assert not await tables.claim_live_opening(
        KeeperRecord(
            KeeperOrder(scope_of(), now.date(), 12, "open", 1),
            SENT,
            BUY,
            SIZE,
            now,
            PRICE,
            ends_at=now + timedelta(hours=1),
        ),
        manual_request_id=active.public_id,
        key=default_live_binding(),
        now=now,
    )
    await tables.claim_live_request(active.slot, WALLET, now=now)
    assert not await tables.claim_live_opening(
        KeeperRecord(
            KeeperOrder(scope_of(), now.date(), 13, "open", 1),
            SENT,
            SELL,
            SIZE,
            now,
            PRICE,
            ends_at=now + timedelta(hours=1),
        ),
        manual_request_id=active.public_id,
        key=default_live_binding(),
        now=now,
    )

    good_order = KeeperOrder(scope_of(), now.date(), 14, "open", 1)
    good_step = KeeperRecord(
        good_order, SENT, BUY, SIZE, now, PRICE, ends_at=now + timedelta(hours=1)
    )
    assert await tables.claim_live_opening(
        good_step, manual_request_id=active.public_id, key=default_live_binding(), now=now
    )
    settled = await tables.settle_live_open_no_execution(
        active.public_id,
        ConclusiveNoExecutionEvidence(
            "send_never_invoked", good_order.client_order_id, "drop", now
        ),
        now=now,
    )
    assert settled.status == "refused"

    to_expire = await tables.enqueue_live_open(_open_req(), now=now)
    marked_exp = await tables.mark_live_expired(to_expire.public_id, now=now + timedelta(minutes=5))
    assert marked_exp.status == "expired"
    described = describe(KeeperState(await tables.read_instructions(), {}, marked_exp), now)
    assert described["last_request"] == marked_exp.to_status_dict()


async def test_request_store_reopen_idempotent_opened_at_and_child_closing_guard(
    sqlite_repo: SQLAlchemyRepository,
) -> None:
    """Cover opened_at preservation on re-open and active child close guard in store.

    Given: An opened manual request that transitions ``open -> closing -> venue_unknown -> open``,
        then acquires an active closing child request.
    When: ``mark_request_open`` runs from ``venue_unknown`` and ``mark_request_closing`` runs on
        the parent while the child is closing.
    Then: The original ``opened_at`` stays immutable and the parent auto-close is rejected.
    """
    now = at("12:00")
    async with sqlite_repo.session() as session:
        opened = await enqueue_open_request(session, _open_req(), now=now)
        slot = default_live_binding().account_slot("live")
        await claim_next_request(session, slot, now=now)
        await bind_open_round(
            session, opened.public_id, KeeperRoundBinding(now.date(), 5, str(uuid7())), now=now
        )
        row = await mark_request_open(session, opened.public_id, now=now + timedelta(seconds=5))
        first_opened_at = row.opened_at
        await mark_request_closing(session, opened.public_id)
        await mark_request_venue_unknown(session, opened.public_id)
        reopened = await mark_request_open(
            session, opened.public_id, now=now + timedelta(seconds=20)
        )
        assert reopened.opened_at == first_opened_at

        close_child = await enqueue_close_request(
            session,
            NewKeeperCloseRequest(
                binding=default_live_binding(),
                requested_by_user_public_id=OWNER_ACTOR,
                mode="live",
                parent_open_public_id=opened.public_id,
                idempotency_key=f"c-{uuid7()}",
                allow_operator_override=True,
            ),
            now=now + timedelta(seconds=25),
        )
        await claim_next_request(session, slot, now=now + timedelta(seconds=26))
        await mark_request_closing(session, close_child.public_id)
        await mark_request_venue_unknown(session, opened.public_id)
        with pytest.raises(KeeperRequestConflictError, match="child close request is already"):
            await mark_request_closing(session, opened.public_id)


async def test_manual_sync_pure_helpers_and_pre_send_refusals() -> None:
    """Exercise manual_round_number collisions, strategy_conflict, hard waits, and pre-send refusals.

    Given: Existing rounds, target/signal combinations, and pre-send refusal conditions.
    When: Pure helpers and ``sync_live_manual_requests`` run across each refusal condition.
    Then: Round numbers skip collisions, strategy conflicts detect open rounds and active
        signals, hard waits map cleanly, and every pre-send refusal transitions terminally.
    """
    now = at("12:00")
    base_num = manual_round_number(now, now.date(), ())
    existing = _make_round(base_num)
    assert manual_round_number(now, now.date(), (existing,)) == base_num + 1

    target = read_target({ETH: TARGET}, scope_of())
    assert target is not None
    assert strategy_conflict_reason(target, (existing,), now) == STRATEGY_CONFLICT_REASON
    assert strategy_conflict_reason(None, (), now) is None
    assert strategy_conflict_reason(target, (), at("09:30")) == STRATEGY_CONFLICT_REASON
    assert strategy_conflict_reason(target, (), at("12:00")) is None
    assert hard_wait_refusal_code("there is a position already") == "existing_position"
    assert hard_wait_refusal_code("transient wait") is None

    cases = [
        (
            KeeperInstructions("on", {ETH: TARGET}, None, "the stop is set"),
            False,
            Decimal(0),
            LIVE_HALT_KEEPER_REFUSAL_CODE,
        ),
        (KeeperInstructions("off", {ETH: TARGET}, None, None), False, Decimal(0), "switch_off"),
        (
            KeeperInstructions("on", {ETH: TARGET}, None, "live trading is not enabled"),
            False,
            Decimal(0),
            "live_trading_disabled",
        ),
        (KeeperInstructions("on", {ETH: TARGET}, None, None), True, Decimal(0), "bad_settings"),
        (
            KeeperInstructions("on", {ETH: TARGET}, None, None),
            False,
            Decimal("-100"),
            "loss_limit_reached",
        ),
    ]
    for instr, is_wrong, result_usd, expected_code in cases:
        tables = FakeTables()
        req = await tables.enqueue_live_open(_open_req(), now=now)
        ctx = ManualSyncContext(
            scope=scope_of(),
            target=None if is_wrong else target,
            is_wrong=is_wrong,
            rounds=(),
            signal=None,
            instructions=instr,
            result_usd=result_usd,
            now=now,
            key=default_live_binding(),
            ended=frozenset(),
        )
        assert (await sync_live_manual_requests(tables, (req,), ctx)).wish is None
        final = await tables.get_live_request(req.public_id)
        assert (
            final is not None and final.status == "refused" and final.refusal_code == expected_code
        )


async def test_manual_sync_expiry_raced_claim_and_missing_or_finished_rounds() -> None:
    """Cover expired queued/claimed opens, raced claims, and missing/finished round paths.

    Given: Stale queued and claimed opens, a raced open, and a bound open with missing,
        unanswered and done rounds.
    When: ``sync_live_manual_requests`` reconciles each case.
    Then: Stale opens expire, raced claims reload, and bound opens become ``venue_unknown``.
        A missing round is reported and ends nothing. Only the stored end does.
    """
    now = at("12:00")
    tables = FakeTables()
    stale_q = await tables.enqueue_live_open(_open_req(valid_for=timedelta(seconds=30)), now=now)
    await sync_live_manual_requests(tables, (stale_q,), _sync_ctx((), "12:01"))
    assert await _status(tables, stale_q.public_id) == "expired"

    claimed_stale = await tables.enqueue_live_open(
        _open_req(valid_for=timedelta(seconds=30)), now=now
    )
    claimed_stale = await tables.claim_live_request(claimed_stale.slot, WALLET, now=now)
    assert claimed_stale is not None
    await sync_live_manual_requests(tables, (claimed_stale,), _sync_ctx((), "12:01"))
    assert await _status(tables, claimed_stale.public_id) == "expired"

    raced_q = await tables.enqueue_live_open(_open_req(), now=now)
    tables.manual_requests[raced_q.public_id] = replace(
        raced_q, status="refused", refusal_code="other", resolved_at=now
    )
    assert (await sync_live_manual_requests(tables, (raced_q,), _sync_ctx(()))).wish is None

    other_round = _make_round(77)
    bound_snap, _ = await _bind_open(tables, 88)
    await sync_live_manual_requests(tables, (bound_snap,), _sync_ctx((other_round,)))
    assert await _status(tables, bound_snap.public_id) == "venue_unknown"
    unk = await tables.get_live_request(bound_snap.public_id)
    assert unk is not None
    lost = await sync_live_manual_requests(tables, (unk,), _sync_ctx((other_round,)))
    assert lost.is_lost and lost.override_strategy and lost.wish is None
    assert await _status(tables, bound_snap.public_id) == "venue_unknown"

    tables.manual_requests[bound_snap.public_id] = replace(bound_snap, status="claimed")
    await sync_live_manual_requests(tables, (bound_snap,), _sync_ctx((_make_round(88),)))
    assert await _status(tables, bound_snap.public_id) == "venue_unknown"

    await sync_live_manual_requests(
        tables, (unk,), _sync_ctx((_make_round(88, event=ACCEPTED, finished=True, tables=tables),))
    )
    assert await _status(tables, bound_snap.public_id) == "closed"


async def test_manual_sync_no_execution_settlements_close_reconcile_and_send_outcomes() -> None:
    """Cover venue refusals, openings without an answer, lost rounds, and send outcomes.

    Given: Bound opens with EXPIRED, REFUSED and EMPTY answers or a finished round without any
        answer, a close child whose round isn't in the records, and send answers with
        unexpected and EXPIRED events.
    When: ``sync_live_manual_requests`` and ``record_open_send_outcome`` run.
    Then: Conclusive negative outcomes settle cleanly. Without an answer the end says that
        nobody knows the outcome. The close child stays until the end of its round is stored,
        and unexpected send answers fail closed to ``venue_unknown``.
    """
    now = at("12:00")
    for ev in (EXPIRED, REFUSED, EMPTY):
        t2 = FakeTables()
        snap, _ = await _bind_open(t2, 89)
        await sync_live_manual_requests(t2, (snap,), _sync_ctx((_make_round(89, event=ev),)))
        assert await _status(t2, snap.public_id) == ("expired" if ev == EXPIRED else "refused")

    t3 = FakeTables()
    snap3, _ = await _bind_open(t3, 90)
    await sync_live_manual_requests(
        t3, (snap3,), _sync_ctx((_make_round(90, event=SENT, finished=True, tables=t3),))
    )
    unknown = await t3.get_live_request(snap3.public_id)
    assert unknown is not None and unknown.opened_at is None
    assert (unknown.status, unknown.refusal_code) == ("refused", OPENING_UNKNOWN_REASON)

    t4 = FakeTables()
    snap4, _ = await _bind_open(t4, 91)
    await t4.mark_live_open(snap4.public_id, now=now)
    close4 = await t4.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=snap4.public_id,
            idempotency_key=f"cl-{uuid7()}",
            allow_operator_override=True,
        ),
        now=now,
    )
    lost = await sync_live_manual_requests(t4, (close4,), _sync_ctx(()))
    assert lost.is_lost and lost.override_strategy and lost.wish is None
    assert await _status(t4, close4.public_id) == "claimed"
    done = _make_round(91, event=ACCEPTED, finished=True, tables=t4)
    claimed4 = await t4.get_live_request(close4.public_id)
    assert claimed4 is not None
    assert not (await sync_live_manual_requests(t4, (claimed4,), _sync_ctx((done,)))).is_lost
    assert await _status(t4, close4.public_id) == "closed"
    close_done = replace(close4, status="closed", resolved_at=now)
    assert (await sync_live_manual_requests(t4, (close_done,), _sync_ctx(()))).wish is None

    t5 = FakeTables()
    snap5, step5 = await _bind_open(t5, 92)
    await record_open_send_outcome(
        t5, snap5, step5, KeeperAnswer(KeeperRecord(step5.order, SENT, BUY, SIZE, now)), now
    )
    assert await _status(t5, snap5.public_id) == "venue_unknown"
    await record_open_send_outcome(
        t5,
        snap5,
        step5,
        KeeperAnswer(KeeperRecord(step5.order, EXPIRED, BUY, Decimal(0), now, reason="")),
        now,
    )
    assert await _status(t5, snap5.public_id) == "expired"


async def test_loop_hard_wait_late_strategy_conflict_and_post_claim_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover hard-wait refusal, late _may_open strategy conflict, and post-claim drop in loop.

    Given: Independent live keeper instances hitting an existing position wait, a switch-off
        after claim, and a late strategy conflict inside ``_may_open``.
    When: ``make_pass`` runs for each case.
    Then: Every pre-send refusal and post-claim drop terminates cleanly without sending an order.
    """
    clock1 = FakeClock(at("12:00"))
    t1 = FakeTables()
    k1 = FakeKraken(t1, clock1)
    k1.sizes[ETH] = LOT
    req1 = await t1.enqueue_live_open(_open_req(), now=clock1())
    await FuturesTargetKeeper(t1, k1, WALLET, clock1, credential=LOADED).make_pass()
    ref1 = await t1.get_live_request(req1.public_id)
    assert (
        ref1 is not None and ref1.status == "refused" and ref1.refusal_code == "existing_position"
    )

    clock2 = FakeClock(at("12:00"))
    t2 = FakeTables()
    k2 = FakeKraken(t2, clock2)
    req2 = await t2.enqueue_live_open(_open_req(), now=clock2())
    reads = 0
    real_read = t2.read_instructions

    async def flip_off() -> KeeperInstructions:
        """Turn switch off on the second read inside _may_open."""
        nonlocal reads
        reads += 1
        base = await real_read()
        return replace(base, switch="off") if reads == 2 else base

    monkeypatch.setattr(t2, "read_instructions", flip_off)
    await FuturesTargetKeeper(t2, k2, WALLET, clock2, credential=LOADED).make_pass()
    assert await _status(t2, req2.public_id) == "refused"
    assert k2.sent == []

    clock3 = FakeClock(at("12:00"))
    t3 = FakeTables()
    k3 = FakeKraken(t3, clock3)
    req3 = await t3.enqueue_live_open(_open_req(), now=clock3())
    monkeypatch.setattr(
        loop_module, "strategy_conflict_reason", lambda *_args: STRATEGY_CONFLICT_REASON
    )
    await FuturesTargetKeeper(t3, k3, WALLET, clock3, credential=LOADED).make_pass()
    assert await _status(t3, req3.public_id) == "refused"
    assert k3.sent == []


async def test_loop_marks_auto_close_and_child_close_venue_unknown_on_no_reply() -> None:
    """Mark both auto-closing open parents and child close requests ``venue_unknown`` on NO_REPLY.

    Given: An opened manual round reaching ``ends_at`` with NO_REPLY, and a second opened manual
        round receiving a child close request with NO_REPLY.
    When: ``make_pass`` sends each closing order while Kraken returns NO_REPLY.
    Then: The auto-closing parent and the child close both transition to ``venue_unknown``.
    """
    clock = FakeClock(at("12:00"))
    tables = FakeTables()
    kraken = FakeKraken(tables, clock)
    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)

    req_open = await tables.enqueue_live_open(_open_req(), now=clock())
    await keeper.make_pass()
    assert await _status(tables, req_open.public_id) == "open"
    kraken.problem = "no_reply"
    clock.move_to("13:01")
    await keeper.make_pass()
    assert await _status(tables, req_open.public_id) == "venue_unknown"

    clock2 = FakeClock(at("14:00"))
    t2 = FakeTables()
    k2 = FakeKraken(t2, clock2)
    keeper2 = FuturesTargetKeeper(t2, k2, WALLET, clock2, credential=LOADED)
    req_open2 = await t2.enqueue_live_open(_open_req("14:00"), now=clock2())
    await keeper2.make_pass()
    close_child = await t2.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=req_open2.public_id,
            idempotency_key=f"c2-{uuid7()}",
            allow_operator_override=True,
        ),
        now=clock2(),
    )
    k2.problem = "no_reply"
    clock2.move_to("14:01")
    await keeper2.make_pass()
    assert await _status(t2, close_child.public_id) == "venue_unknown"


async def test_requests_live_open_errors_timeouts_and_status_interpretations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover live open errors, timeouts, transient read failures, and status interpretations.

    Given: A ``KeeperDesk`` with controlled binding, enqueue, and read failures.
    When: ``start_test`` and ``_interpret_live_open_status`` run across each error and state.
    Then: Missing price, store conflicts, DB timeouts, transient polls, and every terminal state
        produce the documented error or status text.
    """
    clock = FakeClock(at("12:00"))
    tables = FakeTables()
    lines: list[str] = []

    async def advance(_seconds: float) -> None:
        """Advance clock by 60 seconds per poll."""
        clock.now += timedelta(seconds=60)

    desk = KeeperDesk(tables, clock, advance, lines.append)

    with pytest.raises(KeeperRequestError, match="--reference-price"):
        await desk.start_test(_keeper_request())

    monkeypatch.setattr(
        tables, "resolve_live_binding", AsyncMock(side_effect=KeeperRequestConflictError("bad_id"))
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.start_test(_keeper_request(), reference_price=PRICE)
    monkeypatch.undo()

    monkeypatch.setattr(
        tables,
        "enqueue_live_open",
        AsyncMock(side_effect=KeeperRequestConflictError(REQUEST_ACCOUNT_ACTIVE)),
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.start_test(_keeper_request(), reference_price=PRICE)
    monkeypatch.setattr(tables, "enqueue_live_open", AsyncMock(side_effect=TimeoutError("db")))
    with pytest.raises(KeeperRequestUnknownError):
        await desk.start_test(_keeper_request(), reference_price=PRICE)
    monkeypatch.undo()

    tables.failures.add("get_live_request")
    with pytest.raises(KeeperRequestError, match="the loop has not begun it"):
        await desk.start_test(_keeper_request(), reference_price=PRICE)
    assert any("The request can't be read" in line for line in lines)
    tables.failures.clear()
    tables.manual_requests.clear()

    base = await tables.enqueue_live_open(_open_req(), now=at("12:00"))
    assert (
        await desk._interpret_live_open_status(replace(base, status="open"), _keeper_request())
        == f"The test is open (request {base.public_id})."
    )
    assert (
        await desk._interpret_live_open_status(replace(base, status="closed"), _keeper_request())
        == "The test is already closed."
    )
    for status_name, match in (
        ("refused", "refused"),
        ("expired", "expired"),
        ("venue_unknown", "unknown at Kraken"),
    ):
        with pytest.raises(KeeperRequestError, match=match):
            await desk._interpret_live_open_status(
                replace(base, status=status_name, refusal_code="x"), _keeper_request()
            )


async def test_requests_live_close_errors_demo_binding_and_refused_poll(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover live close binding/enqueue errors, explicit handle, demo environment, and refusal.

    Given: A ``KeeperDesk`` over ``FakeTables`` with demo binding and controlled close failures.
    When: ``close`` runs across binding errors, empty demo account, enqueue conflict/timeout,
        transient read None, and refused close status.
    Then: Every error raises cleanly and the refused poll reports the exact refusal code.
    """
    clock = FakeClock(at("12:00"))
    tables = FakeTables()

    async def advance(_seconds: float) -> None:
        """Advance clock by 60 seconds per poll."""
        clock.now += timedelta(seconds=60)

    desk = KeeperDesk(tables, clock, advance, lambda _line: None)
    monkeypatch.setattr(
        tables,
        "resolve_live_binding",
        AsyncMock(side_effect=KeeperRequestConflictError("bad_id")),
    )
    monkeypatch.setattr(
        tables,
        "resolve_live_exit_binding",
        AsyncMock(side_effect=KeeperRequestConflictError("bad_id")),
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.close(_keeper_request(None))
    monkeypatch.undo()

    tables.live_binding = replace(default_live_binding(), environment="demo")
    assert await desk.close(_keeper_request(None)) == "Nothing was open."

    base = await tables.enqueue_live_open(_open_req(), now=at("12:00"))
    monkeypatch.setattr(
        tables, "enqueue_live_close", AsyncMock(side_effect=KeeperRequestConflictError("not_open"))
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.close(_keeper_request(None), request_id=base.public_id)
    monkeypatch.setattr(tables, "enqueue_live_close", AsyncMock(side_effect=TimeoutError("db")))
    with pytest.raises(KeeperRequestUnknownError):
        await desk.close(_keeper_request(None), request_id=base.public_id)
    monkeypatch.undo()

    tables.manual_requests[base.public_id] = replace(
        base,
        status="open",
        trading_day=at("12:00").date(),
        round_number=7,
        first_sent_client_order_id=str(uuid7()),
        opened_at=at("12:00"),
    )
    real_get = tables.get_live_request
    poll_calls = 0

    async def none_then_refused(public_id: str) -> LiveManualRequest | None:
        """Return the named test, then None on the first poll, then a refused close."""
        nonlocal poll_calls
        row = await real_get(public_id)
        assert row is not None
        if public_id == base.public_id:
            return row
        poll_calls += 1
        refused = replace(row, status="refused", refusal_code="blocked")
        return None if poll_calls == 1 else refused

    monkeypatch.setattr(tables, "get_live_request", none_then_refused)
    with pytest.raises(KeeperRequestError, match="close request was refused: blocked"):
        await desk.close(_keeper_request(None), request_id=base.public_id)


async def test_loop_transient_wait_sync_failure_and_open_to_closed_reconcile() -> None:
    """Cover transient pending-open waits, sync failures, and open-to-closed reconciliation.

    Given: A keeper with unreadable account or claim failure, and an opened manual request whose
        round finished.
    When: Each pass and sync runs.
    Then: Transient waits keep the open active, sync failures do not crash the pass, and finished
        opened rounds mark closed.
    """
    clock = FakeClock(at("12:00"))
    t1 = FakeTables()
    k1 = FakeKraken(t1, clock)
    k1.failures.add("read_account")
    req1 = await t1.enqueue_live_open(_open_req(), now=clock())
    await FuturesTargetKeeper(t1, k1, WALLET, clock, credential=LOADED).make_pass()
    assert await _status(t1, req1.public_id) == "claimed"

    t2 = FakeTables()
    k2 = FakeKraken(t2, clock)
    req2 = await t2.enqueue_live_open(_open_req(), now=clock())
    t2.failures.add("claim_live_request")
    await FuturesTargetKeeper(t2, k2, WALLET, clock, credential=LOADED).make_pass()
    assert await _status(t2, req2.public_id) == "queued"

    t3 = FakeTables()
    snap3, _ = await _bind_open(t3, 95)
    opened3 = await t3.mark_live_open(snap3.public_id, now=at("12:00"))
    await sync_live_manual_requests(
        t3, (opened3,), _sync_ctx((_make_round(95, event=ACCEPTED, finished=True, tables=t3),))
    )
    assert await _status(t3, opened3.public_id) == "closed"


async def test_dry_run_rehearsal_write_read_no_fill_and_replace_edges() -> None:
    """Cover dry-run write failure, read stumble, empty opening outcome, and waiting replace.

    Given: A dry-run ``KeeperDesk`` encountering save failures, load failures, a waiting request
        replaced by close, and a round whose opening order got ``empty``.
    When: ``start_test`` and ``close`` run on each scenario.
    Then: Every error, retry notice, replace notice, and empty-outcome message is produced.
    """
    clock = FakeClock(at("12:00"))
    t4 = FakeTables()
    t4.instructions = replace(t4.instructions, switch="dry_run")
    lines: list[str] = []

    fail_load_on_poll = False

    async def step_clock(_seconds: float) -> None:
        """Advance clock by 60s per poll and optionally inject a transient load failure."""
        clock.now += timedelta(seconds=60)
        if fail_load_on_poll:
            t4.failures.add("load")

    desk = KeeperDesk(t4, clock, step_clock, lines.append)
    dry_open = KeeperRequest(
        instrument=ETH, mode="dry_run", side=BUY, size=SIZE, asked_at=clock(), asked_by=OWNER_ACTOR
    )
    dry_close = KeeperRequest(
        instrument=ETH,
        mode="dry_run",
        side=None,
        size=None,
        asked_at=clock(),
        asked_by=OWNER_ACTOR,
    )
    t4.failures.add("save_request")
    with pytest.raises(KeeperRequestUnknownError):
        await desk.start_test(dry_open)
    t4.failures.clear()

    fail_load_on_poll = True
    with pytest.raises(KeeperRequestError, match="the loop has not begun it"):
        await desk.start_test(dry_open)
    assert any("The records can't be read" in line for line in lines)
    fail_load_on_poll = False
    t4.failures.clear()

    clock.move_to("12:00")
    await t4.save_request(dry_open.model_copy(update={"asked_at": clock()}))
    assert await desk.close(dry_close) == "Nothing was open."
    assert any("This replaces the test of ETH-USD-PERP (dry_run)" in line for line in lines)

    clock.move_to("12:10")
    stamped_num = dry_open.model_copy(update={"asked_at": clock()}).round_number
    assert stamped_num is not None
    empty_order = KeeperOrder(scope_of(mode="dry_run"), clock().date(), stamped_num, "open", 1)
    t4.records.extend(
        [
            KeeperRecord(
                empty_order,
                SENT,
                BUY,
                SIZE,
                clock() + timedelta(seconds=5),
                PRICE,
                ends_at=at("13:10"),
            ),
            KeeperRecord(empty_order, EMPTY, BUY, Decimal(0), clock() + timedelta(seconds=6)),
        ]
    )
    with pytest.raises(KeeperRequestError, match="got the answer empty"):
        await desk.start_test(dry_open)

    open_dry = KeeperOrder(scope_of(mode="dry_run"), clock().date(), 2, "open", 1)
    t4.records.extend(
        [
            KeeperRecord(open_dry, SENT, BUY, SIZE, clock(), PRICE, ends_at=at("13:20")),
            KeeperRecord(open_dry, ACCEPTED, BUY, SIZE, clock(), PRICE),
        ]
    )
    with pytest.raises(KeeperRequestError, match="Nobody knows whether the position is closed"):
        await desk.close(dry_close)


async def test_live_flat_send_fence_checks_durable_close_unproven_and_foreign_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify send-fence cutoff checks for durable closes, unproven keys, and foreign exits.

    Given: Live strategy BUY signals inside the opening window facing (1) a durable close
        appearing between pass start and send fence, (2) a ``LiveExitIntent`` appearing at the
        send fence while the loop's account identity is unproven, and (3) a ``LiveExitIntent``
        belonging to a different Kraken account.
    When: ``FuturesTargetKeeper.make_pass`` runs for each case.
    Then: Cases (1) and (2) withhold the send at the fence while case (3) opens normally.
    """
    clock = FakeClock(at("09:05"))
    t_close = FakeTables()
    t_close.signal = KeeperWish(BUY, at("09:03"), "strategy buy")
    close_calls = 0

    async def late_close_times(
        _wallet: str,
        *,
        native_account_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> dict[str, object]:
        """Return empty at pass start and a superseding close at the send fence."""
        nonlocal close_calls
        _ = (native_account_id, environment)
        close_calls += 1
        return {} if close_calls == 1 else {ETH: at("09:04")}

    monkeypatch.setattr(t_close, "latest_live_close_times", late_close_times)
    k_close = FakeKraken(t_close, clock)
    await FuturesTargetKeeper(t_close, k_close, WALLET, clock, credential=LOADED).make_pass()
    assert k_close.sent == []

    t_unproven = FakeTables()
    t_unproven.signal = KeeperWish(BUY, at("09:03"), "strategy buy")
    real_read_instr = t_unproven.read_instructions
    instr_calls = 0
    fence_exit = LiveExitIntent(
        wallet_public_id=WALLET,
        native_account_id=default_live_binding().native_account_id,
        environment="production",
        instrument=ETH,
        asked_at=at("09:04"),
        asked_by=OWNER_ACTOR,
    )

    async def exit_at_fence() -> KeeperInstructions:
        """Return clean instructions at pass start and a live exit intent at the send fence."""
        nonlocal instr_calls
        instr_calls += 1
        base = await real_read_instr()
        return base if instr_calls == 1 else replace(base, live_exits={ETH: fence_exit.document})

    monkeypatch.setattr(t_unproven, "read_instructions", exit_at_fence)
    k_unproven = FakeKraken(t_unproven, clock)
    k_unproven.failures.add("read_account_uid")
    await FuturesTargetKeeper(t_unproven, k_unproven, WALLET, clock, credential=None).make_pass()
    assert k_unproven.sent == []

    t_foreign = FakeTables()
    t_foreign.signal = KeeperWish(BUY, at("09:03"), "strategy buy")
    foreign_exit = LiveExitIntent(
        wallet_public_id=WALLET,
        native_account_id=str(uuid7()),
        environment="production",
        instrument=ETH,
        asked_at=at("09:04"),
        asked_by=OWNER_ACTOR,
    )
    t_foreign.instructions = replace(
        t_foreign.instructions, live_exits={ETH: foreign_exit.document}
    )
    k_foreign = FakeKraken(t_foreign, clock)
    await FuturesTargetKeeper(t_foreign, k_foreign, WALLET, clock, credential=LOADED).make_pass()
    assert len(k_foreign.sent) == 1


async def test_requests_rehearsal_describe_waiting_obstacle_and_live_close_replay_edges() -> None:
    """Cover ``describe_rehearsals``, waiting rehearsal obstacle, cutoff save failure, and replay.

    Given: A keeper state with rehearsal and live rounds, a waiting rehearsal request, a live
        desk whose ``save_live_exit`` fails on cutoff, an active durable close replayed by
        idempotency key, and an invalid ``KeeperVerifiedAccount`` environment.
    When: Each request helper and desk method runs.
    Then: Rehearsal description filters to ``dry_run``, waiting tests block new tests, cutoff
        persistence failures raise ``KeeperRequestUnknownError``, close replay refreshes
        ``LiveExitIntent``, and invalid environments fail validation.
    """
    now = at("12:00")
    clock = FakeClock(now)
    tables = FakeTables()
    tables.instructions = replace(tables.instructions, switch="dry_run")
    dry_open = KeeperRequest(
        instrument=ETH, mode="dry_run", side=BUY, size=SIZE, asked_at=now, asked_by=OWNER_ACTOR
    )
    await tables.save_request(dry_open)
    state = KeeperState(
        tables.instructions,
        {
            scope_of(mode="dry_run"): (_make_round(1),),
            scope_of(mode="live"): (_make_round(2),),
        },
        None,
    )
    rehearsal_view = describe_rehearsals(state, now)
    assert rehearsal_view["is_rehearsing"] is True
    contracts = rehearsal_view["contracts"]
    assert isinstance(contracts, list) and len(contracts) == 1

    async def no_sleep(_seconds: float) -> None:
        """Advance clock without sleeping."""
        clock.now += timedelta(seconds=1)

    desk = KeeperDesk(tables, clock, no_sleep, lambda _line: None)
    with pytest.raises(KeeperRequestError, match="the loop still has the"):
        await desk.hand_in_test(dry_open)

    tables.instructions = replace(tables.instructions, switch="on")
    tables.failures.add("save_live_exit")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows whether"):
        await desk.close(_keeper_request(None))
    tables.failures.clear()

    snap, _ = await _bind_open(tables, 70)
    await tables.mark_live_open(snap.public_id, now=now)
    close_key = f"replay-close-{uuid7()}"
    child = await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=snap.public_id,
            idempotency_key=close_key,
        ),
        now=now,
    )
    tables.instructions = replace(tables.instructions, live_exits=None)

    async def settle_on_wait(_seconds: float) -> None:
        """Close the replayed child request on the first poll wait."""
        tables.manual_requests[child.public_id] = replace(
            tables.manual_requests[child.public_id], status="closed", resolved_at=clock()
        )

    replay_desk = KeeperDesk(tables, clock, settle_on_wait, lambda _line: None)
    result = await replay_desk.close(_keeper_request(None), idempotency_key=close_key)
    assert "closed" in result.lower()
    persisted = read_live_exit(tables.instructions.live_exits, scope_of())
    assert (
        persisted is not None
        and persisted.first_sent_client_order_id == snap.first_sent_client_order_id
    )

    with pytest.raises(KeeperRequestValidationError, match="production or demo"):
        KeeperVerifiedAccount(WALLET, str(uuid7()), cast(KeeperRequestEnvironment, "staging"))


async def test_due_scheduled_close_dispatches_before_stalled_request_and_proof_lookups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch due scheduled closes without waiting behind stalled request or proof lookups.

    Given: First, a due live strategy round (``round_number=0``) on startup whose request,
        cutoff, and proof queries record entry; second, a due manual round with startup
        verified account handover facing a stalled request table and stalled cutoff table.
    When: ``FuturesTargetKeeper.make_pass`` runs at the scheduled exit time.
    Then: The strategy close reaches Kraken BEFORE any request, cutoff, or proof query runs,
        and the manual close dispatches promptly within the short due-close request bound
        without waiting for cutoff or proof queries.
    """
    clock = FakeClock(at("15:01"))
    tables = FakeTables()
    order = KeeperOrder(scope_of(), at("09:05").date(), 0, "open", 1)
    tables.records.extend(
        [
            KeeperRecord(order, SENT, BUY, SIZE, at("09:05"), PRICE, ends_at=at("15:00")),
            KeeperRecord(order, ACCEPTED, BUY, SIZE, at("09:05"), PRICE),
        ]
    )
    kraken = FakeKraken(tables, clock)
    kraken.sizes[ETH] = SIZE
    trace: list[str] = []
    real_send = kraken.send

    async def traced_send(
        record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Record the moment Kraken receives the due reduce-only close."""
        trace.append(f"send:{record.order.purpose}")
        return await real_send(record, expires_at=expires_at)

    async def traced_requests(*_args: object, **_kwargs: object) -> tuple[LiveManualRequest, ...]:
        """Record active-request read ordering."""
        trace.append("list_active_live_requests")
        return ()

    async def traced_flats(*_args: object, **_kwargs: object) -> dict[str, datetime]:
        """Record close-cutoff read ordering."""
        trace.append("latest_live_close_times")
        return {}

    monkeypatch.setattr(kraken, "send", traced_send)
    monkeypatch.setattr(tables, "list_active_live_requests", traced_requests)
    monkeypatch.setattr(tables, "latest_live_close_times", traced_flats)
    await FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED).make_pass()
    assert kraken.sizes[ETH] == 0
    assert trace[0] == "send:close"

    monkeypatch.setattr(loop_module, "_DUE_CLOSE_REQUEST_PATIENCE", 0.05)
    t_manual = FakeTables()
    t_manual.instructions = replace(t_manual.instructions, switch="off")
    m_order = KeeperOrder(scope_of(), at("12:00").date(), 5, "open", 1)
    t_manual.records.extend(
        [
            KeeperRecord(m_order, SENT, BUY, SIZE, at("12:00"), PRICE, ends_at=at("13:00")),
            KeeperRecord(m_order, ACCEPTED, BUY, SIZE, at("12:00"), PRICE),
        ]
    )
    k_manual = FakeKraken(t_manual, FakeClock(at("13:01")))
    k_manual.sizes[ETH] = SIZE
    stalled = asyncio.Event()

    async def stall_forever(*_args: object, **_kwargs: object) -> object:
        """Stall until timeout cancels the optional request lookup."""
        await stalled.wait()
        return ()

    monkeypatch.setattr(t_manual, "list_active_live_requests", stall_forever)
    monkeypatch.setattr(t_manual, "latest_live_close_times", stall_forever)
    loop_manual = FuturesTargetKeeper(
        t_manual, k_manual, WALLET, FakeClock(at("13:01")), credential=default_live_binding()
    )
    async with asyncio.timeout(0.5):
        await loop_manual.make_pass()
    assert k_manual.sizes[ETH] == 0
    assert len(k_manual.sent) == 1
    assert "[processBefore=" in k_manual.sent[0].reason


async def test_round3_edge_branches_across_loop_manual_sync_and_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover remaining Round 3 branches in ``loop``, ``manual_sync``, and ``requests``.

    Given: (1) Both ETH and BTC holding due strategy rounds so no remaining contracts stay
        for ``_read_tests``; (2) ``_live_flat_clear_at_fence`` called with no signal/open and
        with an unproven key; (3) ``sync_live_manual_requests`` receiving an unsent queued
        open older than ``flat_cutoff``; and (4) ``KeeperDesk.close`` encountering a non-store
        binding error, a ``_look_rounds`` error, an unmatched/conflicting unsent open on
        ``_refuse_unsent_manual_opens``, and a store error from ``_resolve_live_close_target``.
    When: Each helper runs.
    Then: Every fail-closed, fast-path, and error branch executes cleanly.
    """
    clock = FakeClock(at("15:01"))
    t_both = FakeTables()
    for name in (ETH, BTC):
        ord_i = KeeperOrder(scope_of(name), at("09:05").date(), 0, "open", 1)
        t_both.records.extend(
            [
                KeeperRecord(ord_i, SENT, BUY, SIZE, at("09:05"), PRICE, ends_at=at("15:00")),
                KeeperRecord(ord_i, ACCEPTED, BUY, SIZE, at("09:05"), PRICE),
            ]
        )
    k_both = FakeKraken(t_both, clock)
    k_both.sizes[ETH] = SIZE
    k_both.sizes[BTC] = SIZE
    loop_both = FuturesTargetKeeper(t_both, k_both, WALLET, clock, credential=None)
    await loop_both.make_pass()
    assert k_both.sizes[ETH] == 0 and k_both.sizes[BTC] == 0

    desk_live = loop_both._desks["live"]
    book_eth = desk_live.books[ETH]
    ctx_none = loop_module._StepContext(
        t_both.instructions,
        loop_module._Brief(None, None, False),
        None,
        loop_module.ActiveManualPlan(),
    )
    assert await loop_both._live_flat_clear_at_fence(
        desk_live, book_eth, t_both.instructions, ctx_none
    )
    ctx_sig = replace(ctx_none, signal=KeeperWish(BUY, at("09:03"), "sig"))
    assert not await loop_both._live_flat_clear_at_fence(
        desk_live, book_eth, t_both.instructions, ctx_sig
    )

    t_sync = FakeTables()
    queued = await t_sync.enqueue_live_open(_open_req(), now=at("12:00"))
    plan = await sync_live_manual_requests(
        t_sync,
        (queued,),
        ManualSyncContext(
            scope=scope_of(),
            target=read_target(t_sync.instructions.targets, scope_of()),
            is_wrong=False,
            rounds=(),
            signal=None,
            instructions=t_sync.instructions,
            result_usd=Decimal(0),
            now=at("12:00:10"),
            key=default_live_binding(),
            ended=frozenset(),
            flat_cutoff=at("12:00:05"),
        ),
    )
    assert plan.open_request is None
    assert t_sync.manual_requests[queued.public_id].refusal_code == "operator_flat"

    t_req = FakeTables()
    desk = KeeperDesk(t_req, FakeClock(at("12:05")), AsyncMock(), lambda _line: None)
    t_req.failures.add("load")
    assert await desk._look_rounds("live", ETH) is None
    t_req.failures.clear()

    t_req.failures.update({"resolve_live_binding", "resolve_live_exit_binding"})
    with pytest.raises(KeeperRequestUnknownError):
        await desk.close(_keeper_request(None))
    t_req.failures.clear()

    other_open = await t_req.enqueue_live_open(
        replace(_open_req(), instrument=BTC, size=Decimal("0.0005")), now=at("12:00")
    )
    assert await desk.close(_keeper_request(None)) == "Nothing was open."
    assert t_req.manual_requests[other_open.public_id].status == "queued"

    t_raced = FakeTables()
    raced_desk = KeeperDesk(t_raced, FakeClock(at("12:05")), AsyncMock(), lambda _line: None)
    raced_eth = await t_raced.enqueue_live_open(_open_req(), now=at("12:00"))
    monkeypatch.setattr(
        t_raced, "mark_live_refused", AsyncMock(side_effect=KeeperRequestConflictError("bound"))
    )
    assert await raced_desk.close(_keeper_request(None)) == "Nothing was open."
    assert t_raced.manual_requests[raced_eth.public_id].status == "queued"
    monkeypatch.undo()

    monkeypatch.setattr(
        t_req,
        "get_live_request",
        AsyncMock(side_effect=KeeperRequestConflictError("store_err")),
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.close(_keeper_request(None), request_id=str(uuid7()))
