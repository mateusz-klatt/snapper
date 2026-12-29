"""Verify #1150 Part 2 cutover, strategy priority, restart safety, and live-halt integration.

PostgreSQL 18.7 two-session concurrency witnesses run whenever ``SNAPPER_PG_WITNESS_URL``
(or ``TEST_POSTGRES_URL``) names a scratch database.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

import snapper.data.futures_keeper_halt_store as halt_store
from snapper.application.futures_keeper import database
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import LONGEST_MANUAL_TEST
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_target
from snapper.application.notify import live_halt_paging
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import unresolved_halt_orders
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_sweep import stop_live_trading
from snapper.application.trade.live_halt_sweep import sweep_live_halt
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import ID_IN_USE
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_halt_store import LIVE_HALT_KEEPER_REFUSAL_CODE
from snapper.data.futures_keeper_halt_store import refuse_live_pre_send_manual_opens
from snapper.data.futures_keeper_halt_store import resolve_live_keeper_account_binding
from snapper.data.futures_keeper_halt_store import resolve_live_keeper_exit_binding
from snapper.data.futures_keeper_halt_store import resolve_single_live_wallet_id
from snapper.data.futures_keeper_halt_store import unknown_live_keeper_openings_to_page
from snapper.data.futures_keeper_halt_store import unsettled_live_keeper_openings
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Control
from snapper.data.models import ExecutionPlan
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import FuturesKeeperRequest
from snapper.data.models import Instrument
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.native_account_identity_store import NativeAccountIdentityBindingError
from snapper.data.native_account_identity_store import retain_native_account_identity
from snapper.data.native_account_read_store import begin_native_account_read
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from tests.application.futures_keeper.fakes import CREDENTIAL
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import IDENTITY_PROOF
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import ProvenTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.live_admission import live_halt_row
from tests.helpers.live_halt import OWNER_ACTOR as HALT_OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import set_live_mode

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
_PG_ENV = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()


def _pg_async_url() -> str | None:
    """Return an asyncpg URL for the configured PostgreSQL witness database, or None."""
    if _PG_ENV:
        parsed = make_url(_PG_ENV).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        return parsed.render_as_string(hide_password=False)
    if _WITNESS_URL is not None:
        return _WITNESS_URL.render_as_string(hide_password=False)
    return None


@pytest.fixture
async def sqlite_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite database with all keeper and live-halt tables."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'part2.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


@pytest.fixture
async def pg_repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated PostgreSQL 18.7 schema for two-session concurrency witnesses."""
    url = _pg_async_url()
    if url is None:
        pytest.skip("SNAPPER_PG_WITNESS_URL / TEST_POSTGRES_URL is not set")
    repo = SQLAlchemyRepository(url)
    schema = f"keeper_p2_{uuid4().hex}"
    repo.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repo.engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(
                Base.metadata.create_all,
                tables=[
                    Base.metadata.tables[model.__tablename__]
                    for model in (
                        Control,
                        ExecutionPlan,
                        FuturesKeeperRecord,
                        FuturesKeeperRequest,
                        Instrument,
                        LiveHaltLatch,
                        LiveLossAnchor,
                        LiveWalletReservation,
                        LiveWalletReservationFact,
                        Order,
                        OrderResolutionGuard,
                        Position,
                        Setting,
                        Symbol,
                        TradeCommand,
                        TradeProjectionCheckpoint,
                        VenueEvent,
                        Wallet,
                        WalletCredential,
                    )
                ],
            )
        async with repo.session() as session:
            session.add(live_halt_row(latched=False))
            await session.commit()
        yield repo
    finally:
        try:
            async with repo.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await repo.engine.dispose()


def _live_settings() -> FakeSettings:
    """Return enabled live settings with the ETH target configured."""
    svc = FakeSettings()
    svc.values |= {
        LIVE_TRADING_MODE: "enabled",
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
    }
    return svc


def _open_request(
    *,
    binding: KeeperAccountBinding | None = None,
    key: str | None = None,
    now: datetime = at("12:00"),
    valid_for: timedelta = timedelta(minutes=2),
) -> NewKeeperOpenRequest:
    """Build a valid live manual open request."""
    return NewKeeperOpenRequest(
        binding=binding or default_live_binding(),
        requested_by_user_public_id=OWNER_ACTOR,
        mode="live",
        instrument=ETH,
        side=BUY,
        size=Decimal("0.005"),
        reference_price=PRICE,
        reference_price_at=now,
        idempotency_key=key or f"open-{uuid7()}",
        valid_for=valid_for,
    )


async def test_legacy_setting_is_inert_and_durable_open_carries_expiry(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Ignore legacy ``futures_keeper_request`` in live mode and carry durable expiry to venue.

    Given: A legacy ``futures_keeper_request`` setting and one durable open expiring in 2 min.
    When: The live keeper runs with the legacy setting alone, then with the durable request.
    Then: The legacy setting produces no order; the durable request opens once with its exact
        ``expires_at`` passed to ``venue.send``, and a scoped close closes it cleanly under halt.
    """
    settings = _live_settings()
    settings.values[FUTURES_KEEPER_REQUEST] = {
        "instrument": ETH,
        "mode": "live",
        "side": "buy",
        "size": "0.005",
        "asked_at": at("12:00").isoformat(),
        "asked_by": "legacy",
    }
    tables = ProvenTables(sqlite_repo, settings)
    clock = FakeClock(at("12:00"))
    kraken = FakeKraken(FakeTables(), clock)

    async def send_with_db(record: KeeperRecord, *, expires_at: datetime | None = None) -> object:
        """Validate opening SENT is committed in SQLite before venue send."""
        loaded = await tables.load("live")
        kraken.tables.records = loaded.get(scope_of(), [])
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(kraken, "send", send_with_db)
    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)

    await keeper.make_pass()
    assert kraken.sent == []

    stored = await tables.enqueue_live_open(
        _open_request(now=at("12:00"), valid_for=timedelta(minutes=2)), now=at("12:00")
    )
    clock.move_to("12:00:10")
    await keeper.make_pass()
    assert len(kraken.sent) == 1
    assert kraken.sent_deadlines == [stored.expires_at]
    opened = await tables.get_live_request(stored.public_id)
    assert opened is not None and opened.status == "open" and opened.opened_at is not None

    await stop_live_trading(sqlite_repo, "halt after fill", SYSTEM_ACTOR)
    close_req = await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=stored.public_id,
            idempotency_key=f"close-{uuid7()}",
            allow_operator_override=True,
        ),
        now=at("12:01"),
    )
    for moment in ("12:01:05", "12:02:10", "12:02:25"):
        clock.move_to(moment)
        await keeper.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    final_open = await tables.get_live_request(stored.public_id)
    final_close = await tables.get_live_request(close_req.public_id)
    assert final_open is not None and final_open.status == "closed"
    assert final_close is not None and final_close.status == "closed"
    assert kraken.forbidden == []


async def test_strategy_priority_refuses_manual_open_with_strategy_conflict(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a live manual open terminally with ``strategy_conflict`` when strategy has priority.

    Given: A queued manual open inside the strategy's opening window.
    When: The keeper makes a pass during strategy hours with a live strategy signal.
    Then: The manual open transitions terminally to ``refused`` (``strategy_conflict``) while
        the strategy opens its own round unimpeded.
    """
    settings = _live_settings()
    tables = ProvenTables(sqlite_repo, settings)
    clock = FakeClock(at("09:05"))
    kraken = FakeKraken(FakeTables(), clock)

    async def read_strategy_wish(_target: object, _now: datetime) -> KeeperWish:
        """Supply a live long signal from the paper strategy."""
        return KeeperWish(BUY, at("09:02"), "strategy signal")

    async def send_with_db(record: KeeperRecord, *, expires_at: datetime | None = None) -> object:
        """Sync SQLite records before FakeKraken validation."""
        kraken.tables.records = (await tables.load("live")).get(scope_of(), [])
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(tables, "read_wish", read_strategy_wish)
    monkeypatch.setattr(kraken, "send", send_with_db)
    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)

    manual = await tables.enqueue_live_open(_open_request(now=at("09:05")), now=at("09:05"))
    await keeper.make_pass()
    refused = await tables.get_live_request(manual.public_id)
    assert refused is not None
    assert refused.status == "refused"
    assert refused.refusal_code == STRATEGY_CONFLICT_REASON
    assert len(kraken.sent) == 1
    assert kraken.sent[0].order.round_number == 0


async def test_restart_across_venue_unknown_never_duplicates_and_reconciles_late_fill(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Survive NO_REPLY and restarts without duplicate open sends or premature auto-expiry.

    Given: A live manual open whose venue send loses its reply (NO_REPLY) while executing.
    When: Two hours pass, the keeper restarts, fills are initially unreadable, and later the
        late fill arrives; then the round reaches ``ends_at`` under a live halt.
    Then: The request enters ``venue_unknown``, never auto-expires, sends no second opening,
        transitions to ``open`` on fill, and scheduled ``ends_at`` still closes it under halt.
    """
    settings = _live_settings()
    tables = ProvenTables(sqlite_repo, settings)
    clock = FakeClock(at("12:00"))
    kraken = FakeKraken(FakeTables(), clock)
    kraken.problem = "no_reply"

    async def send_with_db(record: KeeperRecord, *, expires_at: datetime | None = None) -> object:
        """Sync SQLite records before FakeKraken validation."""
        kraken.tables.records = (await tables.load("live")).get(scope_of(), [])
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(kraken, "send", send_with_db)
    stored = await tables.enqueue_live_open(_open_request(now=at("12:00")), now=at("12:00"))

    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    await keeper.make_pass()
    assert len(kraken.sent) == 1
    unknown = await tables.get_live_request(stored.public_id)
    assert unknown is not None and unknown.status == "venue_unknown"

    kraken.failures.add("read_fills")
    clock.move_to("12:30")
    restarted = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    await restarted.make_pass()
    still_unknown = await tables.get_live_request(stored.public_id)
    assert still_unknown is not None and still_unknown.status == "venue_unknown"
    assert len(kraken.sent) == 1

    await stop_live_trading(sqlite_repo, "halt while unknown", SYSTEM_ACTOR)
    kraken.failures.clear()
    kraken.problem = None
    clock.move_to("12:31")
    await restarted.make_pass()
    opened = await tables.get_live_request(stored.public_id)
    assert opened is not None and opened.status == "open"
    assert kraken.sizes[ETH] == Decimal("0.005")
    assert len(kraken.sent) == 1

    for moment in ("13:01", "13:02:10", "13:02:25"):
        clock.move_to(moment)
        await restarted.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    closed = await tables.get_live_request(stored.public_id)
    assert closed is not None and closed.status == "closed"


async def _seed_three_openings(
    tables: KeeperTables, now: datetime
) -> tuple[LiveManualRequest, LiveManualRequest, KeeperOrder, KeeperOrder]:
    """Seed one pre-SENT manual open, one post-SENT unknown manual open, and one strategy SENT."""
    queued_open = await tables.enqueue_live_open(_open_request(now=now), now=now)
    other_wallet = str(uuid7())
    other_binding = KeeperAccountBinding(
        wallet_public_id=other_wallet,
        native_account_id=str(uuid7()),
        environment="production",
        credential_public_id=CREDENTIAL,
        credential_timestamp=MIDNIGHT - timedelta(hours=1),
        identity_proof_public_id=IDENTITY_PROOF,
        identity_proof_digest="b" * 64,
    )
    bound_open = await tables.enqueue_live_open(
        _open_request(binding=other_binding, now=now), now=now
    )
    await tables.claim_live_request(bound_open.slot, other_wallet, now=now)
    manual_order = KeeperOrder(KeeperScope(other_wallet, "live", ETH), now.date(), 42, "open", 1)
    manual_sent = KeeperRecord(
        manual_order, SENT, BUY, Decimal("0.005"), now, PRICE, ends_at=now + timedelta(hours=1)
    )
    assert await tables.claim_live_opening(
        manual_sent, manual_request_id=bound_open.public_id, key=other_binding, now=now
    )
    await tables.mark_live_venue_unknown(bound_open.public_id)
    strat_order = KeeperOrder(scope_of(), now.date(), 0, "open", 1)
    strat_sent = KeeperRecord(strat_order, SENT, BUY, LOT, now, PRICE, ends_at=at("15:00"))
    assert await tables.claim_live_opening(strat_sent)
    return queued_open, bound_open, manual_order, strat_order


async def test_stop_sweep_refuses_pre_send_discovers_post_sent_and_pages_once(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse pre-send opens, surface unsettled manual and strategy openings, and page once.

    Given: One queued live manual open (pre-SENT), one post-SENT venue_unknown manual open on
        another account, and one unsettled live strategy opening SENT record, with zero
        ``TradeCommand`` rows.
    When: Live halt stops, sweeps, blocks reset, and the paging scanner runs twice (and restarts).
    Then: The pre-SENT manual open is refused with ``live_halt_latched`` and committed; both
        post-SENT openings appear as ``pending`` in sweep/status and block reset; neither
        auto-expires with time; and the owner receives exactly one deduplicated alert per opening.
    """
    tables = ProvenTables(sqlite_repo, _live_settings())
    now = at("12:00")
    queued_open, bound_open, manual_order, strat_order = await _seed_three_openings(tables, now)

    report = await stop_live_trading(sqlite_repo, "emergency stop", SYSTEM_ACTOR)
    assert report.state.latched and report.state.episode_id is not None
    refused = await tables.get_live_request(queued_open.public_id)
    assert refused is not None and refused.status == "refused"
    assert refused.refusal_code == LIVE_HALT_KEEPER_REFUSAL_CODE

    pending_cids = {r.client_order_id for r in report.results if r.outcome == "pending"}
    assert pending_cids == {manual_order.client_order_id, strat_order.client_order_id}
    assert not report.failed
    async with sqlite_repo.session() as session:
        assert {r.client_order_id for r in (await live_halt_status(session)).results} == (
            pending_cids
        )
        unresolved = await unresolved_halt_orders(
            session, report.state.episode_id, report.state.latched_at or now
        )
    assert any(manual_order.client_order_id in item for item in unresolved)
    assert any(strat_order.client_order_id in item for item in unresolved)

    await set_live_mode(sqlite_repo, "halted")
    async with sqlite_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(
                session, "attempt reset", HALT_OWNER_ACTOR, episode_id=report.state.episode_id
            )

    owner_id = str(uuid7())
    emitted: list[AlertEventInsertRow] = []

    async def persist(row: AlertEventInsertRow, ts: datetime) -> None:
        """Persist alert rows using the repository's real dedup index."""
        stored = AlertEventInsertRow(**row, session_id=str(uuid7()), sequence_id=1, timestamp=ts)
        if await sqlite_repo.insert_alert_event_if_dedup_absent(stored):
            emitted.append(row)

    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value={owner_id: None})
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={owner_id: "op-1"}),
    )
    monkeypatch.setattr(
        sqlite_repo, "list_users_with_permission", AsyncMock(return_value=[owner_id])
    )
    scanner = LiveHaltPagingScanner(repo=sqlite_repo, emit_alert_row=persist)
    for delta_hours in (3, 4):
        await scanner.run_once(now + timedelta(hours=delta_hours))
    await LiveHaltPagingScanner(repo=sqlite_repo, emit_alert_row=persist).run_once(
        now + timedelta(hours=5)
    )
    keeper_alerts = [
        row for row in emitted if row["title"] == "Futures keeper opening outcome unknown"
    ]
    assert len(keeper_alerts) == 2
    assert {str(row["payload"]["client_order_id"]) for row in keeper_alerts if row["payload"]} == (
        pending_cids
    )
    assert all(row["is_safety_critical"] is True for row in keeper_alerts)

    await tables.save(
        [
            KeeperRecord(strat_order, EXPIRED, BUY, Decimal(0), now + timedelta(minutes=1)),
            KeeperRecord(
                manual_order, ACCEPTED, BUY, Decimal("0.005"), now + timedelta(minutes=1), PRICE
            ),
        ]
    )
    await tables.mark_live_open(bound_open.public_id, now=now + timedelta(minutes=1))
    async with sqlite_repo.session() as session:
        assert await unsettled_live_keeper_openings(session) == []
    async with sqlite_repo.session() as session:
        released = await reset_live_halt(
            session, "all resolved", HALT_OWNER_ACTOR, episode_id=report.state.episode_id
        )
        await session.commit()
    assert not released.latched


async def test_background_sweeper_refuses_pre_send_manual_open_when_latch_was_not_swept(
    sqlite_repo: SQLAlchemyRepository,
) -> None:
    """Refuse waiting pre-send live opens in the background sweeper even without TradeCommands.

    Given: A committed latch written directly without running ``sweep_live_halt``, and one
        queued live manual open request.
    When: ``LiveHaltSweeper.run_once`` executes.
    Then: The queued live manual open transitions terminally to ``refused`` (``live_halt_latched``).
    """
    tables = ProvenTables(sqlite_repo, _live_settings())
    queued = await tables.enqueue_live_open(_open_request(now=at("12:00")), now=at("12:00"))
    async with sqlite_repo.session() as session:
        await latch_live_halt(session, "auto trigger", SYSTEM_ACTOR)
        await session.commit()
    await LiveHaltSweeper(sqlite_repo).run_once()
    refused = await tables.get_live_request(queued.public_id)
    assert refused is not None
    assert refused.status == "refused"
    assert refused.refusal_code == LIVE_HALT_KEEPER_REFUSAL_CODE


async def test_pg_latch_before_claim_blocks_manual_open(
    pg_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove latch-before-claim blocks manual open binding and SENT insertion on PostgreSQL 18.7.

    Given: A claimed live manual open and a stop writer holding the exclusive ``snapper.live_halt``
        advisory lock before commit.
    When: A second PostgreSQL session executes ``claim_live_opening`` and blocks on the writer,
        then the writer commits.
    Then: The claim returns False with zero ``SENT`` record and unbound request, and the sweep
        refuses the pre-send open with ``live_halt_latched``.
    """
    tables = ProvenTables(pg_repo, _live_settings())
    now = at("12:00")
    stored = await tables.enqueue_live_open(_open_request(now=now), now=now)
    await tables.claim_live_request(stored.slot, WALLET, now=now)
    order = KeeperOrder(scope_of(), now.date(), 101, "open", 1)
    step = KeeperRecord(
        order, SENT, BUY, Decimal("0.005"), now, PRICE, ends_at=now + timedelta(hours=1)
    )
    claim_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def identify_claim(session: AsyncSession) -> LiveHaltState:
        """Record backend PID right before taking the shared live-halt advisory lock."""
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(pid, int)
        claim_pid.set_result(pid)
        return await read_fenced_live_halt(session)

    monkeypatch.setattr(database, "read_fenced_live_halt", identify_claim)
    blocking = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))")
    async with asyncio.timeout(6), asyncio.TaskGroup() as tasks, pg_repo.session() as writer:
        await latch_live_halt(writer, "stop first", SYSTEM_ACTOR)
        claim = tasks.create_task(
            tables.claim_live_opening(
                step,
                manual_request_id=stored.public_id,
                key=default_live_binding(),
                now=now,
            )
        )
        pid = await claim_pid
        while not await writer.scalar(blocking, {"pid": pid}):
            assert not claim.done()
            await asyncio.sleep(0.01)
        await writer.commit()

    assert not claim.result()
    assert await tables.load("live") == {}
    after_claim = await tables.get_live_request(stored.public_id)
    assert after_claim is not None and after_claim.first_sent_client_order_id is None

    await sweep_live_halt(pg_repo, SYSTEM_ACTOR)
    refused = await tables.get_live_request(stored.public_id)
    assert refused is not None
    assert refused.status == "refused"
    assert refused.refusal_code == LIVE_HALT_KEEPER_REFUSAL_CODE


async def _latch_after_claim_blocks_writer(
    pg_repo: SQLAlchemyRepository,
    claim_locked: asyncio.Future[int],
    release_claim: asyncio.Event,
) -> str:
    """Verify stop writer blocks on claim via ``pg_blocking_pids``, then release and commit."""
    claim_pid = await claim_locked
    async with pg_repo.session() as writer:

        async def release_once_blocked() -> None:
            """Wait until PostgreSQL reports claim_pid blocking the concurrent stop writer."""
            async with pg_repo.session() as observer:
                check = text(
                    "SELECT EXISTS("
                    "SELECT 1 FROM pg_stat_activity WHERE :claim_pid = ANY(pg_blocking_pids(pid))"
                    ")"
                )
                while not await observer.scalar(check, {"claim_pid": claim_pid}):
                    await asyncio.sleep(0.01)
            release_claim.set()

        async with asyncio.TaskGroup() as inner:
            inner.create_task(release_once_blocked())
            res = await latch_live_halt(writer, "stop second", SYSTEM_ACTOR)
        await writer.commit()
        assert res.state.episode_id is not None
        return res.state.episode_id


async def test_pg_claim_before_latch_discovers_manual_and_strategy_openings(
    pg_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prove claim-before-latch makes manual and strategy openings visible to stop on PostgreSQL 18.7.

    Given: A manual open claim holding shared ``snapper.live_halt`` and keeper locks before commit,
        plus an unsettled strategy ``SENT`` record.
    When: A concurrent stop writer blocks on the claim, the claim commits, the stop commits,
        and the sweep runs.
    Then: The stop sweep discovers both openings as ``pending``, reset is blocked until
        authoritative venue outcomes clear them, and a filled position is never auto-flattened.
    """
    tables = ProvenTables(pg_repo, _live_settings())
    now = at("12:00")
    stored = await tables.enqueue_live_open(_open_request(now=now), now=now)
    await tables.claim_live_request(stored.slot, WALLET, now=now)
    manual_order = KeeperOrder(scope_of(), now.date(), 202, "open", 1)
    manual_step = KeeperRecord(
        manual_order, SENT, BUY, Decimal("0.005"), now, PRICE, ends_at=now + timedelta(hours=1)
    )
    strat_order = KeeperOrder(KeeperScope(str(uuid7()), "live", ETH), now.date(), 0, "open", 1)
    strat_step = KeeperRecord(strat_order, SENT, BUY, LOT, now, PRICE, ends_at=at("15:00"))
    assert await tables.claim_live_opening(strat_step)

    claim_locked: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    release_claim = asyncio.Event()
    real_insert = insert_keeper_records

    async def pause_before_commit(session: AsyncSession, records: Sequence[KeeperRecord]) -> int:
        """Insert the SENT row under the shared halt lock, then pause for the stop writer."""
        inserted = await real_insert(session, records)
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(pid, int)
        claim_locked.set_result(pid)
        await release_claim.wait()
        return inserted

    monkeypatch.setattr(database, "insert_keeper_records", pause_before_commit)
    async with asyncio.timeout(8), asyncio.TaskGroup() as tasks:
        claim_task = tasks.create_task(
            tables.claim_live_opening(
                manual_step,
                manual_request_id=stored.public_id,
                key=default_live_binding(),
                now=now,
            )
        )
        latch_task = tasks.create_task(
            _latch_after_claim_blocks_writer(pg_repo, claim_locked, release_claim)
        )

    assert claim_task.result() is True
    episode_id = latch_task.result()
    report = await sweep_live_halt(pg_repo, SYSTEM_ACTOR)
    pending_cids = {r.client_order_id for r in report.results if r.outcome == "pending"}
    assert pending_cids == {manual_order.client_order_id, strat_order.client_order_id}

    await set_live_mode(pg_repo, "halted")
    async with pg_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(session, "blocked", HALT_OWNER_ACTOR, episode_id=episode_id)

    monkeypatch.setattr(database, "insert_keeper_records", real_insert)
    await tables.save(
        [
            KeeperRecord(strat_order, EXPIRED, BUY, Decimal(0), now + timedelta(minutes=1)),
            KeeperRecord(
                manual_order, ACCEPTED, BUY, Decimal("0.005"), now + timedelta(minutes=1), PRICE
            ),
        ]
    )
    await tables.mark_live_open(stored.public_id, now=now + timedelta(minutes=1))
    after_fill = await tables.get_live_request(stored.public_id)
    assert after_fill is not None and after_fill.status == "open"
    async with pg_repo.session() as session:
        released = await reset_live_halt(
            session, "resolved cleanly", HALT_OWNER_ACTOR, episode_id=episode_id
        )
        await session.commit()
    assert not released.latched


async def _insert_wallet_with_cred(
    repo: SQLAlchemyRepository, wallet_id: str, cred_id: str, cred_ts: datetime
) -> None:
    """Persist one nonsecret Kraken Futures wallet and credential revision."""
    session_id = str(uuid7())
    async with repo.session() as session:
        session.add_all(
            [
                Wallet(
                    public_id=wallet_id,
                    session_id=session_id,
                    sequence_id=1,
                    timestamp=cred_ts,
                    label=f"keeper-wallet-{wallet_id}",
                    is_paper=False,
                ),
                WalletCredential(
                    public_id=cred_id,
                    session_id=session_id,
                    sequence_id=2,
                    timestamp=cred_ts,
                    wallet_public_id=wallet_id,
                    exchange="kraken_futures",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture-only",
                ),
            ]
        )
        await session.commit()


async def test_resolve_live_keeper_account_binding_verifies_and_fails_closed(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify native account identity binding resolution and every fail-closed error branch.

    Given: An empty database, then one wallet without proof, then a verified identity proof,
        then a second wallet (ambiguous), then a verification failure, then credential rotation.
    When: ``resolve_live_keeper_account_binding`` runs at each stage.
    Then: Missing credentials, multi-wallet ambiguity, missing proof, tampered proof, and
        rotated credentials all raise ``REQUEST_INVALID_IDENTITY`` while a matching active
        credential and retained proof resolves cleanly.
    """
    async with sqlite_repo.session() as session:
        with pytest.raises(KeeperRequestValidationError) as exc_none:
            await resolve_live_keeper_account_binding(session)
        assert exc_none.value.code == REQUEST_INVALID_IDENTITY

    wallet_1, cred_1 = str(uuid7()), str(uuid7())
    now_utc = datetime.now(UTC)
    cred_ts = now_utc - timedelta(hours=1)
    await _insert_wallet_with_cred(sqlite_repo, wallet_1, cred_1, cred_ts)
    async with sqlite_repo.session() as session:
        with pytest.raises(KeeperRequestValidationError) as exc_no_proof:
            await resolve_live_keeper_account_binding(session, wallet_public_id=wallet_1)
        assert exc_no_proof.value.code == REQUEST_INVALID_IDENTITY

    selection = ExecutionClientSelection(
        wallet_public_id=wallet_1,
        exchange="kraken_futures",
        mode="live",
        environment="production",
        credential_public_id=cred_1,
        credential_timestamp=cred_ts,
        public_api_origin="https://futures.kraken.com",
    )
    attempt_id, proof_id, account_uid = str(uuid7()), str(uuid7()), str(uuid7())
    attempt = await begin_native_account_read(
        sqlite_repo,
        selection,
        ExecutionEvidenceIdentity(public_id=attempt_id, session_id=str(uuid7()), sequence_id=2),
    )
    observed_at = attempt.payload.started_at
    await retain_native_account_identity(
        sqlite_repo,
        attempt_id,
        NativeAccountPublicIdentity(
            client_selection=selection,
            account_uid=account_uid,
            general_access="FULL_ACCESS",
            transfer_access="NO_ACCESS",
            request_started_at=observed_at,
            observed_at=observed_at,
        ),
        ExecutionEvidenceIdentity(public_id=proof_id, session_id=str(uuid7()), sequence_id=3),
    )
    async with sqlite_repo.session() as session:
        resolved = await resolve_live_keeper_account_binding(session, environment="production")
    assert resolved.wallet_public_id == wallet_1
    assert resolved.native_account_id == account_uid
    assert resolved.identity_proof_public_id == proof_id
    via_tables = await KeeperTables(sqlite_repo, _live_settings()).resolve_live_binding(
        environment="production"
    )
    assert via_tables == resolved

    wallet_2, cred_2 = str(uuid7()), str(uuid7())
    await _insert_wallet_with_cred(sqlite_repo, wallet_2, cred_2, cred_ts)
    async with sqlite_repo.session() as session:
        with pytest.raises(KeeperRequestValidationError, match="multiple active"):
            await resolve_live_keeper_account_binding(session)

    monkeypatch.setattr(
        halt_store,
        "get_bound_native_account_identity",
        AsyncMock(side_effect=NativeAccountIdentityBindingError("tampered")),
    )
    async with sqlite_repo.session() as session:
        with pytest.raises(KeeperRequestValidationError, match="failed verification"):
            await resolve_live_keeper_account_binding(session, wallet_public_id=wallet_1)
    monkeypatch.undo()

    rotated_at = cred_ts + timedelta(hours=2)
    async with sqlite_repo.session() as session:
        prev = (
            await session.scalars(
                select(WalletCredential).where(
                    WalletCredential.wallet_public_id == wallet_1,
                    WalletCredential.known_to == KNOWN_TO_MAX,
                )
            )
        ).one()
        prev.known_to = rotated_at
        session.add(
            WalletCredential(
                public_id=prev.public_id,
                session_id=str(uuid7()),
                sequence_id=4,
                timestamp=rotated_at,
                wallet_public_id=wallet_1,
                exchange="kraken_futures",
                credential_type="api_key_secret",
                encrypted_payload="rotated-fixture",
            )
        )
        await session.commit()
    async with sqlite_repo.session() as session:
        with pytest.raises(KeeperRequestValidationError, match="rotated"):
            await resolve_live_keeper_account_binding(session, wallet_public_id=wallet_1)
        exit_resolved = await resolve_live_keeper_exit_binding(session, wallet_public_id=wallet_1)
    assert exit_resolved == resolved
    exit_via_tables = await KeeperTables(sqlite_repo, _live_settings()).resolve_live_exit_binding(
        wallet_public_id=wallet_1
    )
    assert exit_via_tables == resolved


async def test_refuse_pre_send_skips_raced_conflict_and_paging_respects_settle_time(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip concurrently transitioned rows on pre-send refusal and page overdue strategy opens.

    Given: One queued pre-send manual open and one fresh live strategy opening ``SENT`` record.
    When: ``refuse_live_pre_send_manual_opens`` meets a concurrent conflict, and
        ``unknown_live_keeper_openings_to_page`` runs before and after ``SETTLE_TIME`` unhalted.
    Then: The conflicted refusal is skipped without failing the sweep, and the strategy opening
        is paged outside a halt only once ``SETTLE_TIME`` has elapsed.
    """
    tables = ProvenTables(sqlite_repo, _live_settings())
    now = at("12:00")
    await tables.enqueue_live_open(_open_request(now=now), now=now)
    monkeypatch.setattr(
        halt_store,
        "mark_request_refused",
        AsyncMock(side_effect=KeeperRequestConflictError("raced")),
    )
    async with sqlite_repo.session() as session:
        assert await refuse_live_pre_send_manual_opens(session, now=now) == []
    monkeypatch.undo()

    strat_order = KeeperOrder(scope_of(), now.date(), 0, "open", 1)
    strat_sent = KeeperRecord(strat_order, SENT, BUY, LOT, now, PRICE, ends_at=at("15:00"))
    assert await tables.claim_live_opening(strat_sent)
    async with sqlite_repo.session() as session:
        before = await unknown_live_keeper_openings_to_page(
            session, now=now + SETTLE_TIME - timedelta(seconds=1), halt_latched=False
        )
        after = await unknown_live_keeper_openings_to_page(
            session, now=now + SETTLE_TIME, halt_latched=False
        )
    assert before == []
    assert [item.client_order_id for item in after] == [strat_order.client_order_id]


async def test_race_stop_after_final_read_with_in_flight_kraken_submission(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Discover an in-flight manual opening when stop lands after the final stop reread.

    Given: A live manual open whose ``SENT`` record committed and passed the final stop reread
        before pausing inside ``kraken.send``, while an unavailable venue returns ``NO_REPLY``.
    When: ``stop_live_trading`` executes while ``kraken.send`` is paused in flight, then the
        venue fails with ``NO_REPLY``, retries run, and later the fill arrives.
    Then: The stop sweep discovers the exact opening ``client_order_id``, reset stays blocked
        while unknown, retries never reopen, and scoped reduce-only close works under halt.
    """
    tables = ProvenTables(sqlite_repo, _live_settings())
    clock = FakeClock(at("12:00"))
    kraken = FakeKraken(FakeTables(), clock)
    kraken.problem = "no_reply"
    in_flight = asyncio.Event()
    resume_send = asyncio.Event()

    async def paused_send(record: KeeperRecord, *, expires_at: datetime | None = None) -> object:
        """Pause after final stop reread while simulating an in-flight Kraken request."""
        kraken.tables.records = (await tables.load("live")).get(scope_of(), [])
        in_flight.set()
        await resume_send.wait()
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(kraken, "send", paused_send)
    stored = await tables.enqueue_live_open(_open_request(now=clock()), now=clock())
    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)

    pass_task = asyncio.create_task(keeper.make_pass())
    await in_flight.wait()
    report = await stop_live_trading(sqlite_repo, "stop mid-send", SYSTEM_ACTOR)
    resume_send.set()
    await pass_task

    assert len(kraken.sent) == 1
    sent_cid = kraken.sent[0].order.client_order_id
    assert {r.client_order_id for r in report.results if r.outcome == "pending"} == {sent_cid}
    after_send = await tables.get_live_request(stored.public_id)
    assert after_send is not None and after_send.status == "venue_unknown"

    kraken.failures.add("read_fills")
    clock.move_to("12:15")
    await keeper.make_pass()
    assert len(kraken.sent) == 1
    await set_live_mode(sqlite_repo, "halted")
    assert report.state.episode_id is not None
    async with sqlite_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(
                session, "blocked", HALT_OWNER_ACTOR, episode_id=report.state.episode_id
            )

    kraken.failures.clear()
    kraken.problem = None
    monkeypatch.setattr(
        kraken,
        "send",
        lambda rec, *, expires_at=None: FakeKraken.send(kraken, rec, expires_at=expires_at),
    )
    clock.move_to("12:16")
    await keeper.make_pass()
    opened = await tables.get_live_request(stored.public_id)
    assert opened is not None and opened.status == "open"
    assert kraken.sizes[ETH] == Decimal("0.005")

    await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=stored.public_id,
            idempotency_key=f"close-under-halt-{uuid7()}",
            allow_operator_override=True,
        ),
        now=clock(),
    )
    for moment in ("12:16:20", "12:17:25", "12:17:45"):
        clock.move_to(moment)
        await keeper.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    final_open = await tables.get_live_request(stored.public_id)
    assert final_open is not None and final_open.status == "closed"


async def test_final_fence_refuses_manual_open_crossing_strategy_reservation_boundary(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a bound-but-unsent manual open when the clock crosses strategy reservation start.

    Given: A manual open admitted 100 ms before ``open_from - LONGEST_MANUAL_TEST`` whose
        fake clock advances +100 ms into the strategy reservation before the final DB reread.
    When: ``FuturesTargetKeeper.make_pass`` reaches ``_may_open``'s final pre-send fence.
    Then: No order is sent to Kraken, an ``EXPIRED`` record is written, and the manual open
        settles terminally as ``refused`` with ``strategy_conflict``.
    """
    settings = _live_settings()
    tables = ProvenTables(sqlite_repo, settings)
    target = read_target({ETH: TARGET}, scope_of())
    assert target is not None
    boundary = (
        target.plan.moment(at("12:00").date(), target.plan.open_from).astimezone(UTC)
        - LONGEST_MANUAL_TEST
    )
    clock = FakeClock(boundary - timedelta(milliseconds=100))
    kraken = FakeKraken(FakeTables(), clock)
    stored = await tables.enqueue_live_open(
        _open_request(now=clock(), valid_for=timedelta(minutes=2)), now=clock()
    )
    real_read = tables.read_instructions
    reads = 0

    async def cross_boundary_on_reread() -> object:
        """Advance fake clock +200 ms past strategy reservation start at final reread."""
        nonlocal reads
        reads += 1
        if reads == 2:
            clock.now = boundary + timedelta(milliseconds=100)
        return await real_read()

    monkeypatch.setattr(tables, "read_instructions", cross_boundary_on_reread)
    await FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED).make_pass()

    assert kraken.sent == []
    final_req = await tables.get_live_request(stored.public_id)
    assert final_req is not None
    assert final_req.status == "refused"
    assert final_req.refusal_code == STRATEGY_CONFLICT_REASON
    records = (await tables.load("live")).get(scope_of(), [])
    assert [rec.event for rec in records] == [SENT, EXPIRED]


async def test_venue_deadline_clamped_to_next_strategy_reservation_boundary(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Clamp an admissible manual open's venue deadline to the upcoming strategy reservation.

    Given: A manual open admissible 5 seconds before ``open_from - LONGEST_MANUAL_TEST`` with
        a 2-minute request expiry extending past that reservation boundary.
    When: ``FuturesTargetKeeper.make_pass`` sends the opening order.
    Then: ``venue.send`` receives ``expires_at`` clamped to the exact strategy reservation start,
        and ``next_strategy_reservation_start`` rolls to tomorrow after today's boundary passes.
    """
    settings = _live_settings()
    tables = ProvenTables(sqlite_repo, settings)
    target = read_target({ETH: TARGET}, scope_of())
    assert target is not None
    boundary = (
        target.plan.moment(at("12:00").date(), target.plan.open_from).astimezone(UTC)
        - LONGEST_MANUAL_TEST
    )
    clock = FakeClock(boundary - timedelta(seconds=5))
    kraken = FakeKraken(FakeTables(), clock)

    async def send_with_db(record: KeeperRecord, *, expires_at: datetime | None = None) -> object:
        """Sync SQLite records before FakeKraken execution."""
        kraken.tables.records = (await tables.load("live")).get(scope_of(), [])
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(kraken, "send", send_with_db)
    await tables.enqueue_live_open(
        _open_request(now=clock(), valid_for=timedelta(minutes=2)), now=clock()
    )
    await FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED).make_pass()

    assert len(kraken.sent) == 1
    assert kraken.sent_deadlines == [boundary]
    tomorrow_boundary = next_strategy_reservation_start(target, boundary)
    assert tomorrow_boundary > boundary
    assert tomorrow_boundary.date() == boundary.date() + timedelta(days=1)


async def test_close_journal_save_failure_and_restart_recovers_exact_close_identity_under_halt(
    sqlite_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover exact deterministic close identity and fill after failed journal save and restart.

    Given: An open live manual round under an active live halt with a scoped child close request
        whose initial ``SENT`` journal save times out while Kraken executes the reduce-only close
        and drops the acknowledgement, followed immediately by an executor restart.
    When: The database recovers and the restarted keeper runs subsequent passes under halt.
    Then: The restarted keeper re-derives the exact same close ``client_order_id``, receives
        ``ID_IN_USE`` without double execution, recovers the exact fill from Kraken, and marks
        both parent and child requests terminally ``closed``.
    """
    settings = _live_settings()
    tables = ProvenTables(sqlite_repo, settings)
    clock = FakeClock(at("12:00"))
    kraken = FakeKraken(FakeTables(), clock)
    seen_cids: set[str] = set()

    async def idempotent_send(
        record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Return ID_IN_USE on duplicate client_order_id just like Kraken Futures."""
        cid = record.order.client_order_id
        if cid in seen_cids:
            kraken.sent.append(record)
            return KeeperAnswer(None, ID_IN_USE)
        seen_cids.add(cid)
        kraken.tables.records = (await tables.load("live")).get(scope_of(), [])
        return await FakeKraken.send(kraken, record, expires_at=expires_at)

    monkeypatch.setattr(kraken, "send", idempotent_send)
    stored = await tables.enqueue_live_open(_open_request(now=clock()), now=clock())
    keeper = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    await keeper.make_pass()
    assert kraken.sizes[ETH] == Decimal("0.005")

    await stop_live_trading(sqlite_repo, "halt before close", SYSTEM_ACTOR)
    close_req = await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=stored.public_id,
            idempotency_key=f"close-fail-save-{uuid7()}",
            allow_operator_override=True,
        ),
        now=clock(),
    )

    real_save = tables.save
    monkeypatch.setattr(tables, "save", AsyncMock(side_effect=TimeoutError("db down")))
    kraken.problem = "no_reply"
    clock.move_to("12:01")
    await keeper.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    assert len(kraken.sent) == 2
    first_close_cid = kraken.sent[1].order.client_order_id
    db_records_before_restart = (await tables.load("live")).get(scope_of(), [])
    assert all(rec.order.purpose == "open" for rec in db_records_before_restart)

    monkeypatch.setattr(tables, "save", real_save)
    kraken.problem = None
    restarted = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    for moment in ("12:02", "12:02:20", "12:03:30", "12:03:50"):
        clock.move_to(moment)
        await restarted.make_pass()

    assert kraken.sizes[ETH] == Decimal(0)
    close_sends = [rec for rec in kraken.sent if rec.order.purpose == "close"]
    assert len(close_sends) == 2
    assert close_sends[0].order.client_order_id == close_sends[1].order.client_order_id
    recovered = (await tables.load("live")).get(scope_of(), [])
    assert any(
        rec.order.client_order_id == first_close_cid and rec.event.startswith("fill:")
        for rec in recovered
    )
    final_open = await tables.get_live_request(stored.public_id)
    final_close = await tables.get_live_request(close_req.public_id)
    assert final_open is not None and final_open.status == "closed"
    assert final_close is not None and final_close.status == "closed"


async def _seed_identity_proof(
    sqlite_repo: SQLAlchemyRepository,
    selection: ExecutionClientSelection,
    account_uid: str,
    sequence_id: int,
) -> None:
    """Persist one verified native account identity proof for ``selection``."""
    att_id, proof_id = str(uuid7()), str(uuid7())
    att = await begin_native_account_read(
        sqlite_repo,
        selection,
        ExecutionEvidenceIdentity(
            public_id=att_id, session_id=str(uuid7()), sequence_id=sequence_id
        ),
    )
    await retain_native_account_identity(
        sqlite_repo,
        att_id,
        NativeAccountPublicIdentity(
            client_selection=selection,
            account_uid=account_uid,
            general_access="FULL_ACCESS",
            transfer_access="NO_ACCESS",
            request_started_at=att.payload.started_at,
            observed_at=att.payload.started_at,
        ),
        ExecutionEvidenceIdentity(
            public_id=proof_id, session_id=str(uuid7()), sequence_id=sequence_id + 100
        ),
    )


async def _replace_active_cred(
    sqlite_repo: SQLAlchemyRepository,
    wallet_id: str,
    cred_id: str,
    ts: datetime,
    seq: int,
) -> None:
    """Close the current active credential row and insert a replacement revision."""
    async with sqlite_repo.session() as session:
        cur = (
            await session.scalars(
                select(WalletCredential).where(
                    WalletCredential.wallet_public_id == wallet_id,
                    WalletCredential.known_to == KNOWN_TO_MAX,
                )
            )
        ).one()
        cur.known_to = ts
        session.add(
            WalletCredential(
                public_id=cred_id,
                session_id=str(uuid7()),
                sequence_id=seq,
                timestamp=ts,
                wallet_public_id=wallet_id,
                exchange="kraken_futures",
                credential_type="api_key_secret",
                encrypted_payload="rotated-fixture",
            )
        )
        await session.commit()


async def test_demo_to_production_switch_selects_production_exit_and_scopes_cutoffs(
    sqlite_repo: SQLAlchemyRepository,
) -> None:
    """Resolve production exit binding after a demo-to-production switch and isolate cutoffs.

    Given: A wallet that accumulated two ``demo`` identity proofs (``family_sequence=2``) and
        then switched to ``production`` (``family_sequence=1``), plus a closed demo manual
        close row recorded before the switch.
    When: ``resolve_live_keeper_exit_binding`` runs both with the active production credential
        and after rotating the production credential without a fresh proof, and
        ``latest_live_close_times`` queries production vs demo.
    Then: Exit binding resolution always chooses the production proof rather than the higher
        demo sequence, and demo close timestamps never leak into the production account.
    """
    wallet_id, demo_cred, prod_cred = str(uuid7()), str(uuid7()), str(uuid7())
    demo_uid, prod_uid = str(uuid7()), str(uuid7())
    t0 = datetime.now(UTC) - timedelta(hours=3)
    await _insert_wallet_with_cred(sqlite_repo, wallet_id, demo_cred, t0)
    async with sqlite_repo.session() as session:
        assert await resolve_single_live_wallet_id(session, wallet_id) == wallet_id
        with pytest.raises(KeeperRequestValidationError):
            await resolve_live_keeper_exit_binding(session, wallet_public_id=wallet_id)
    demo_sel = ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment="demo",
        credential_public_id=demo_cred,
        credential_timestamp=t0,
        public_api_origin="https://demo-futures.kraken.com",
    )
    for seq in (1, 2):
        await _seed_identity_proof(sqlite_repo, demo_sel, demo_uid, seq)
    prod_ts = t0 + timedelta(hours=1)
    await _replace_active_cred(sqlite_repo, wallet_id, prod_cred, prod_ts, 20)
    prod_sel = ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment="production",
        credential_public_id=prod_cred,
        credential_timestamp=prod_ts,
        public_api_origin="https://futures.kraken.com",
    )
    await _seed_identity_proof(sqlite_repo, prod_sel, prod_uid, 21)
    async with sqlite_repo.session() as session:
        chosen = await resolve_live_keeper_exit_binding(session, wallet_public_id=wallet_id)
    assert chosen.environment == "production" and chosen.native_account_id == prod_uid

    await _replace_active_cred(sqlite_repo, wallet_id, prod_cred, t0 + timedelta(hours=2), 23)
    async with sqlite_repo.session() as session:
        after_rot = await resolve_live_keeper_exit_binding(session, wallet_public_id=wallet_id)
    assert after_rot.environment == "production" and after_rot.native_account_id == prod_uid

    tables = KeeperTables(sqlite_repo, _live_settings())
    demo_binding = KeeperAccountBinding(
        wallet_public_id=wallet_id,
        native_account_id=demo_uid,
        environment="demo",
        credential_public_id=demo_cred,
        credential_timestamp=t0,
        identity_proof_public_id=str(uuid7()),
        identity_proof_digest="d" * 64,
    )
    demo_open = await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=demo_binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=TradeSideEnum.BUY,
            size=Decimal("0.005"),
            reference_price=Decimal(1600),
            reference_price_at=t0,
            idempotency_key=f"demo-open-{uuid7()}",
        ),
        now=t0,
    )
    await tables.claim_live_request(demo_binding.account_slot("live"), wallet_id, now=t0)
    d_order = KeeperOrder(KeeperScope(wallet_id, "live", ETH), t0.date(), 1, "open", 1)
    d_sent = KeeperRecord(
        d_order, SENT, TradeSideEnum.BUY, Decimal("0.005"), t0, Decimal(1600), ends_at=t0
    )
    assert await tables.claim_live_opening(
        d_sent, manual_request_id=demo_open.public_id, key=demo_binding, now=t0
    )
    await tables.mark_live_open(demo_open.public_id, now=t0)
    await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=demo_binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=demo_open.public_id,
            idempotency_key=f"demo-close-{uuid7()}",
        ),
        now=t0 + timedelta(minutes=5),
    )
    assert (
        await tables.latest_live_close_times(
            wallet_id, native_account_id=prod_uid, environment="production"
        )
        == {}
    )
    assert ETH in await tables.latest_live_close_times(
        wallet_id, native_account_id=demo_uid, environment="demo"
    )
