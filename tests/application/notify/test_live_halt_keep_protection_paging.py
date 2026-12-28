"""Verify halt protection, reset eligibility, paging and scope revalidation for kept orders."""

import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest

from snapper.application.notify import live_halt_paging
from snapper.application.notify.live_halt_paging import LIVE_HALT_ALERT_TYPE
from snapper.application.notify.live_halt_paging import LiveHaltPagingScanner
from snapper.application.notify.scope_revalidation import _detail_wallets
from snapper.application.notify.scope_revalidation import _skip_wallet_detail
from snapper.application.trade import live_halt_protection
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_keep import HaltOrderDecision
from snapper.application.trade.live_halt_keep import record_order_decisions
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.application.trade.live_halt_protection import read_kept_halt_orders
from snapper.application.trade.live_halt_protection import read_revoked_kept_halt_orders
from snapper.application.trade.live_halt_protection import unresolved_halt_orders
from snapper.core.live_halt_risk import LIVE_HALT_ORDER_DECISION_TYPE
from snapper.core.live_halt_risk import OrderKeepDecision
from snapper.data.live_halt_store import revoked_kept_order_decisions
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.helpers.live_halt import HALT_READ_TEST_BOUND_SECONDS
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import relax_timeout_defaults
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite repository with the seeded released halt latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'keep_prot.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _record_decision(
    repository: SQLAlchemyRepository,
    episode_id: str,
    target: tuple[str, str],
    decision: OrderKeepDecision,
    reason: str,
) -> None:
    """Persist one order decision row in ``episode_id``."""
    target_public_id, client_order_id = target
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    async with repository.session() as session:
        record_order_decisions(
            session,
            episode_id,
            {
                target_public_id: HaltOrderDecision(
                    target_command_public_id=target_public_id,
                    client_order_id=client_order_id,
                    exchange="kraken",
                    instrument="BTC-USD",
                    wallet_public_id=HALT_WALLET,
                    decision=decision,
                    reason=reason,
                    remaining_quantity=None,
                    wait_since=now if decision == "wait" else None,
                )
            },
            {},
            HaltWrite(SYSTEM_ACTOR, now, tracker),
        )
        await session.commit()


async def _record_inventory(repository: SQLAlchemyRepository, episode_id: str) -> None:
    """Record a completed post-latch venue inventory marker for ``HALT_WALLET``."""
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    async with repository.session() as session:
        session.add(
            Control(
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence("live_halt_inventory"),
                timestamp=now,
                transport="internal",
                direction="internal",
                outcome="accepted",
                client_public_id=episode_id,
                message_type="live-halt-inventory",
                detail=HALT_WALLET,
                payload=json.dumps({"wallet_public_id": HALT_WALLET}),
            )
        )
        await session.commit()


async def test_kept_protective_order_allows_reset_and_settles_protection(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A proven kept protective order neither blocks halt reset nor holds protection pending.

    Given: A latched halt with a kept stop-loss order and a completed venue inventory.
    When: ``read_halt_protection``, ``read_kept_halt_orders``, ``unresolved_halt_orders``,
        and ``reset_live_halt`` run, and when a separate waiting protective order is added.
    Then: The kept order settles protection to ``known`` and lets reset succeed, while
        a waiting protective order still keeps protection ``pending`` and blocks reset.
    """
    await seed_position(halt_repo, 1.0)
    protective = halt_order("kept-sl", side="sell", quantity=1.0)
    protective.order_type = "stop-loss"
    protective.reduce_only = True
    await add_rows(halt_repo, protective)
    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None and report.state.latched_at is not None
    await _record_inventory(halt_repo, episode_id)

    async with halt_repo.session() as session:
        protection = await read_halt_protection(session, episode_id, report.state.latched_at)
        kept = await read_kept_halt_orders(session, episode_id)
        unresolved = await unresolved_halt_orders(session, episode_id, report.state.latched_at)
    assert protection.protective_cancels_state == "known"
    assert kept is not None and len(kept) == 1
    assert (kept[0].client_order_id, kept[0].order_type, kept[0].reduce_only) == (
        "kept-sl",
        "stop-loss",
        True,
    )
    assert unresolved == []

    waiting = halt_order("wait-sl", side="sell", quantity=0.5)
    waiting.order_type = "stop-loss"
    waiting.reduce_only = True
    await add_rows(halt_repo, waiting)
    await _record_decision(
        halt_repo, episode_id, (waiting.public_id, "wait-sl"), "wait", "read_failed"
    )
    async with halt_repo.session() as session:
        pending_prot = await read_halt_protection(session, episode_id, report.state.latched_at)
        pending_kept = await read_kept_halt_orders(session, episode_id)
        pending_unresolved = await unresolved_halt_orders(
            session, episode_id, report.state.latched_at
        )
    assert pending_prot.protective_cancels_state == "pending"
    assert pending_kept is not None and [o.client_order_id for o in pending_kept] == ["kept-sl"]
    assert pending_unresolved == [waiting.public_id]

    await _record_decision(
        halt_repo, episode_id, (waiting.public_id, "wait-sl"), "keep", "cash_cover_proven"
    )
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode_id)
        await session.commit()
    assert not released.latched


async def test_revoked_kept_order_reader_filters_history_and_missing_commands(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Only orders previously kept and later cancelled with wallet attribution are returned.

    Given: An episode containing a kept-then-cancelled order, a still-kept order,
        a never-kept cancelled order, a malformed payload, a missing command id,
        and a command with an empty wallet id.
    When: ``revoked_kept_order_decisions`` and ``read_revoked_kept_halt_orders`` run.
    Then: Only the durable attributed kept-then-cancelled order is returned.
    """
    async with halt_repo.session() as session:
        state = (await latch_live_halt(session, "Test stop", SYSTEM_ACTOR)).state
        await session.commit()
    episode_id = state.episode_id
    assert episode_id is not None

    async with halt_repo.session() as session:
        assert await read_kept_halt_orders(session, episode_id) == ()
        assert await read_revoked_kept_halt_orders(session, episode_id) == ()

    revoked_cmd = halt_order("revoked-1", side="sell", quantity=1.0)
    revoked_cmd.order_type = "stop-loss"
    revoked_cmd.reduce_only = True
    still_kept = halt_order("kept-1", side="sell", quantity=0.5)
    never_kept = halt_order("cancel-only", side="buy", quantity=0.5)
    no_wallet = halt_order("no-wallet", side="sell", quantity=0.5)
    no_wallet.wallet_public_id = ""
    await add_rows(halt_repo, revoked_cmd, still_kept, never_kept, no_wallet)

    await _record_decision(
        halt_repo, episode_id, (revoked_cmd.public_id, "revoked-1"), "keep", "cash_cover_proven"
    )
    await _record_decision(
        halt_repo,
        episode_id,
        (revoked_cmd.public_id, "revoked-1"),
        "cancel",
        "venue_attribute_mismatch",
    )
    await _record_decision(
        halt_repo, episode_id, (still_kept.public_id, "kept-1"), "keep", "cash_cover_proven"
    )
    await _record_decision(
        halt_repo, episode_id, (never_kept.public_id, "cancel-only"), "cancel", "increases_exposure"
    )
    await _record_decision(
        halt_repo, episode_id, ("missing-cmd", "missing-cid"), "keep", "cash_cover_proven"
    )
    await _record_decision(
        halt_repo, episode_id, ("missing-cmd", "missing-cid"), "cancel", "cash_cover_vanished"
    )
    await _record_decision(
        halt_repo, episode_id, (no_wallet.public_id, "no-wallet"), "keep", "cash_cover_proven"
    )
    await _record_decision(
        halt_repo, episode_id, (no_wallet.public_id, "no-wallet"), "cancel", "cash_cover_vanished"
    )
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            Control(
                session_id="bad",
                sequence_id=1,
                timestamp=now,
                transport="internal",
                direction="internal",
                outcome="accepted",
                client_public_id=episode_id,
                message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                payload="{broken-json",
            )
        )
        await session.commit()

    async with halt_repo.session() as session:
        decisions = await revoked_kept_order_decisions(session, episode_id)
        orders = await read_revoked_kept_halt_orders(session, episode_id)
    assert set(decisions) == {revoked_cmd.public_id, "missing-cmd", no_wallet.public_id}
    assert len(orders) == 1
    assert orders[0].command_public_id == revoked_cmd.public_id
    assert orders[0].wallet_public_id == HALT_WALLET
    assert orders[0].reason == "venue_attribute_mismatch"


async def test_paging_reports_kept_orders_scoped_by_wallet_and_pages_revoked_kept(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Follow-up pages include wallet-scoped kept orders and revoked kept orders page once.

    Given: A latched halt with one kept protective sell on ``HALT_WALLET`` and three
        recipients (wallet owner, resetter, and another wallet's owner).
    When: The paging scanner runs after the kept decision settles, and again after
        the kept order transitions to ``cancel`` (``venue_attribute_mismatch``).
    Then: Owner and resetter receive kept-order details in the protection update and
        one dedicated safety-critical page when the kept order is revoked; the
        unrelated owner receives neither.
    """
    await seed_position(halt_repo, 1.0)
    protective = halt_order("kept-sl", side="sell", quantity=1.0)
    protective.order_type = "stop-loss"
    protective.reduce_only = True
    await add_rows(halt_repo, protective)
    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    await _record_inventory(halt_repo, episode_id)

    owner, resetter, other_owner = (str(uuid7()) for _ in range(3))
    recipients = {owner: "operator-a", resetter: None, other_owner: "operator-b"}
    emitted: list[AlertEventInsertRow] = []

    async def persist(row: AlertEventInsertRow, now: datetime) -> None:
        stored = AlertEventInsertRow(**row, session_id=str(uuid7()), sequence_id=1, timestamp=now)
        if await halt_repo.insert_alert_event_if_dedup_absent(stored):
            emitted.append(row)

    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={owner: "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[resetter]))
    monkeypatch.setattr(
        live_halt_paging,
        "read_halt_protection",
        AsyncMock(return_value=HaltProtection("known", (), ())),
    )
    scanner = LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist)
    await scanner.run_once()
    followups = [r for r in emitted if r["dedup_key"] == f"live_halt.{episode_id}.protection"]
    assert {r["user_public_id"] for r in followups} == {owner, resetter}
    for row in followups:
        assert (
            "Kept reducing orders: BTC-USD sell 1 stop-loss reduce-only (kept-sl)." in row["body"]
        )
        payload = row["payload"]
        assert payload is not None
        kept_rows = payload["kept_orders"]
        assert isinstance(kept_rows, list) and len(kept_rows) == 1

    await _record_decision(
        halt_repo,
        episode_id,
        (protective.public_id, "kept-sl"),
        "cancel",
        "venue_attribute_mismatch",
    )
    await scanner.run_once()
    await scanner.run_once()
    revoked_pages = [
        r
        for r in emitted
        if r["dedup_key"] == f"live_halt.kept_cancelled.{episode_id}.{protective.public_id}"
    ]
    assert {r["user_public_id"] for r in revoked_pages} == {owner, resetter}
    assert len(revoked_pages) == 2
    for row in revoked_pages:
        assert row["alert_type"] == LIVE_HALT_ALERT_TYPE
        assert row["is_safety_critical"] is True and row["priority"] == "high"
        assert row["title"] == "Live halt no longer keeps an order"
        assert "venue_attribute_mismatch" in row["body"]
        payload = row["payload"]
        assert payload is not None
        assert payload["live_wallet_public_id"] == HALT_WALLET
        assert payload["client_order_id"] == "kept-sl"
        assert payload["reason_code"] == "venue_attribute_mismatch"

    assert live_halt_paging._scoped_kept_orders(None, {HALT_WALLET}) is None
    none_kept_alert = live_halt_paging.build_live_halt_alert_row(
        live_halt_paging.LatchedEpisode(
            episode_id, "stop", "system", "drawdown", datetime.now(UTC), True
        ),
        owner,
        "operator-a",
        HaltProtection("known", (), ()),
        kept_orders=(
            HaltKeptOrder(
                HALT_WALLET, "kraken", "BTC-USD", None, "venue-1", "limit", "sell", 0.5, False, "ok"
            ),
        ),
    )
    assert "Kept reducing orders: BTC-USD sell 0.5 limit (venue-1)." in none_kept_alert["body"]


@pytest.mark.parametrize(
    ("target_status", "cancel_status"),
    [
        pytest.param("accepted", "dispatched", id="venue-has-not-answered"),
        pytest.param("accepted", "rejected", id="venue-refused"),
        pytest.param("cancelled", "accepted", id="venue-confirmed"),
    ],
)
async def test_revoked_kept_order_page_reports_the_decision_not_a_venue_cancellation(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    target_status: str,
    cancel_status: str,
) -> None:
    """The page claims only the decision, whatever the venue answered.

    Given: A kept order whose decision changed to ``cancel``, with a cancel command
        that is unanswered, refused or confirmed, and an unrelated wallet owner.
    When: The scanner runs twice, and once more after a restart.
    Then: The order's owner and the resetter each get one page that states the
        decision and asks for a check at the venue. The unrelated owner gets none.
    """
    kept = halt_order("kept-sl", status=target_status)
    kept.order_type = "stop-loss"
    kept.reduce_only = True
    cancel = halt_order("cancel-kept-sl", status=cancel_status)
    cancel.command_type = "cancel"
    cancel.supersedes_command_id = kept.public_id
    await add_rows(halt_repo, kept)
    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    await add_rows(halt_repo, cancel)
    target = (kept.public_id, "kept-sl")
    await _record_decision(halt_repo, episode_id, target, "keep", "position_cover_proven")
    await _record_decision(halt_repo, episode_id, target, "cancel", "venue_attribute_mismatch")

    owner, resetter, other_owner = (str(uuid7()) for _ in range(3))
    emitted: list[AlertEventInsertRow] = []

    async def persist(row: AlertEventInsertRow, now: datetime) -> None:
        stored = AlertEventInsertRow(**row, session_id=str(uuid7()), sequence_id=1, timestamp=now)
        if await halt_repo.insert_alert_event_if_dedup_absent(stored):
            emitted.append(row)

    monkeypatch.setattr(
        live_halt_paging,
        "resolve_live_halt_recipients",
        AsyncMock(return_value={owner: "operator-a", resetter: None, other_owner: "operator-b"}),
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={owner: "operator-a"}),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[resetter]))
    scanner = LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist)
    await scanner.run_once()
    await scanner.run_once()
    await LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist).run_once()

    dedup_key = f"live_halt.kept_cancelled.{episode_id}.{kept.public_id}"
    pages = [row for row in emitted if row["dedup_key"] == dedup_key]
    assert sorted(row["user_public_id"] for row in pages) == sorted([owner, resetter])
    for row in pages:
        assert row["title"] == "Live halt no longer keeps an order"
        assert row["body"] == (
            "The live halt decided to cancel the previously kept reducing order "
            "BTC-USD stop-loss reduce-only (kept-sl): venue_attribute_mismatch. "
            "This does not confirm the cancellation. "
            "Check the order at the venue before replacing protection."
        )


async def test_scope_revalidation_guards_kept_orders_wallet_payload(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Delayed protection pages carrying ``kept_orders`` revalidate wallet ownership.

    Given: A ``live_halt_latched`` alert row whose payload lists ``kept_orders``
        for a wallet, and a malformed payload variant.
    When: ``_detail_wallets`` and ``_skip_wallet_detail`` evaluate ownership before
        and after the user loses wallet ownership.
    Then: Wallet ownership is required for non-resetters, and malformed ``kept_orders``
        fails closed to resetter-only authority.
    """
    payload = {
        "episode_id": "ep-1",
        "protective_cancels_state": "known",
        "cancelled_protective_orders": [],
        "open_positions": [],
        "kept_orders": [{"wallet_public_id": "wal-1", "client_order_id": "kept-1"}],
    }
    assert _detail_wallets(payload) == {"wal-1"}
    assert _detail_wallets({"kept_orders": "invalid"}) is None
    assert _detail_wallets({"kept_orders": [{"client_order_id": "no-wallet"}]}) is None

    now = datetime.now(UTC)
    alert = cast(
        AlertEventRow,
        {
            "public_id": "evt-1",
            "session_id": "s",
            "sequence_id": 1,
            "timestamp": now,
            "known_to": KNOWN_TO_MAX,
            "user_public_id": "owner-1",
            "operator_public_id": "op-1",
            "wallet_public_id": None,
            "alert_type": LIVE_HALT_ALERT_TYPE,
            "priority": "high",
            "is_safety_critical": True,
            "title": "Live halt protection update",
            "body": "Kept reducing orders",
            "payload": json.loads(json.dumps(payload)),
            "dedup_key": "live_halt.ep-1.protection",
            "thread_key": "snapper.live_halt.ep-1",
            "source_topic": None,
        },
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        "snapper.application.notify.scope_revalidation.resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"owner-1": "op-1"}),
    )
    assert await _skip_wallet_detail(alert, halt_repo, _detail_wallets(payload)) is False

    monkeypatch.setattr(
        "snapper.application.notify.scope_revalidation.resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={}),
    )
    assert await _skip_wallet_detail(alert, halt_repo, _detail_wallets(payload)) is True
    assert await _skip_wallet_detail(alert, halt_repo, None) is True
    assert LiveHaltActor("owner", "o", "rest").kind == "owner"


def test_paging_detail_timeouts_are_relaxed_by_default() -> None:
    """Extend the relaxed paging detail timeouts across all notify test modules.

    Given: A normal notify test without ``@pytest.mark.halt_read_bound``.
    When: ``relax_halt_paging_read_bounds`` runs before the test body.
    Then: The pager pass budget and the keyword-only defaults of
        ``read_halt_protection`` and ``read_kept_halt_orders`` are raised to
        ``HALT_READ_TEST_BOUND_SECONDS``.
    """
    assert live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS == HALT_READ_TEST_BOUND_SECONDS
    for reader in (read_halt_protection, read_kept_halt_orders):
        assert reader.__kwdefaults__ is not None
        assert reader.__kwdefaults__["detail_timeout_seconds"] == HALT_READ_TEST_BOUND_SECONDS


@pytest.mark.halt_read_bound
def test_paging_detail_timeouts_preserve_production_bounds_when_marked() -> None:
    """Retain production detail timeouts when a test opts into ``halt_read_bound``.

    Given: A notify test decorated with ``@pytest.mark.halt_read_bound``.
    When: ``relax_halt_paging_read_bounds`` runs before the test body.
    Then: The pager pass budget stays at ``5.0`` seconds and both detail
        readers retain the production interactive default.
    """
    assert live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS == 5.0
    for reader in (read_halt_protection, read_kept_halt_orders):
        assert reader.__kwdefaults__ is not None
        assert (
            reader.__kwdefaults__["detail_timeout_seconds"]
            == live_halt_protection._DETAILS_TIMEOUT_SECONDS
        )


def test_relax_timeout_defaults_fails_clearly_when_target_is_renamed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail loudly if a relaxed timeout default or attribute is renamed.

    Given: A callable whose timeout keyword-only default was renamed and a
        module object missing the expected timeout attribute.
    When: ``relax_timeout_defaults`` attempts to relax each target.
    Then: An AssertionError names the missing keyword default or attribute
        instead of silently writing a dead entry.
    """

    def renamed_reader(*, renamed_timeout: float = 1.0) -> float:
        return renamed_timeout

    with pytest.raises(AssertionError, match="detail_timeout_seconds"):
        relax_timeout_defaults(
            monkeypatch,
            kwarg_defaults=((renamed_reader, "detail_timeout_seconds"),),
        )
    assert renamed_reader.__kwdefaults__ == {"renamed_timeout": 1.0}

    fake_module = SimpleNamespace(_OTHER_TIMEOUT=5.0)
    with pytest.raises(AssertionError, match="_PROTECTION_DETAIL_TIMEOUT_SECONDS"):
        relax_timeout_defaults(
            monkeypatch,
            module_attrs=((fake_module, "_PROTECTION_DETAIL_TIMEOUT_SECONDS"),),
        )
