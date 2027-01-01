"""Verify a Kraken cash opening and its first verdict through the ordinary account observer."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import DEFAULT
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import pytest
from sqlalchemy import select

from snapper.application.portfolio import margin_cash_observation
from snapper.application.portfolio import margin_cash_poll
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.config.credentials import CredentialVersion
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_verdict_store import MarginCashOpeningWrite
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueLedgerEntry
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import NativeBalanceObservation
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.messaging.executors import base
from tests.application.portfolio import test_margin_cash_processing_integration as cash
from tests.application.portfolio.test_kraken_margin_ledger_observer import _entry
from tests.application.portfolio.test_kraken_margin_ledger_observer import _executor
from tests.application.portfolio.test_kraken_margin_ledger_observer import _LedgerExecutor
from tests.application.portfolio.test_kraken_margin_ledger_observer import _page
from tests.data.test_venue_ledger_repository import _entry as _posting
from tests.helpers.frozen_time import freeze_time_around_running_loop

seeded_wallet = cash.run


def _venue(key: CredentialVersion, account: str) -> MagicMock:
    """Serve the same flat spot account through the normal, cash and ledger reads."""
    client = MagicMock(spec=KrakenExchangeClient)
    client.balance_capability = CapabilityStatus.SUPPORTED
    client.position_observation_capability = CapabilityStatus.SUPPORTED
    client.position_capability = CapabilityStatus.NOT_APPLICABLE
    client.account_history_capability = CapabilityStatus.UNSUPPORTED
    client.read_native_balance_observation.return_value = NativeBalanceObservation(
        [NativeBalanceEntry("EUR", 10.0, 10.0, 0.0)]
    )
    client.read_native_positions.return_value = []
    client.execution_client_selection.return_value = ExecutionClientSelection(
        wallet_public_id=key.wallet_public_id,
        exchange="kraken",
        mode="live",
        environment="production",
        credential_public_id=key.public_id,
        credential_timestamp=key.timestamp,
        public_api_origin="https://api.kraken.com",
    )
    client.private_rest_busy.return_value = False
    client.read_cut_account_id.return_value = client.read_wallet_account_id.return_value = account
    balance = KrakenTradeBalance("10.00", "10.00", "0", "0", "0", "0", None, "0.00")
    client.read_cut_trade_balance.return_value = client.read_trade_balance.return_value = balance
    client.read_account_reply.side_effect = {
        "BalanceEx": {"ZEUR": {"balance": "10.0000", "hold_trade": "0.0000"}},
        "OpenPositions": {},
        "OpenOrders": {"open": {}},
    }.__getitem__
    client.read_venue_ledger_cursor_page.return_value = _page()
    return client


async def _opening(run: cash._Run) -> str:
    """Read the loan-backed opening and the weak evaluation visible before a closing cut."""
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None
        loan = await get_margin_cash_cut_loan_evidence(session, head.opening_cut_public_id)
        assert loan is not None and loan.baseline_public_id == run.baseline_id
        first = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        assert first.evaluation_status == "incomplete"
        assert first.error == "awaiting_closing_capture"
        assert first.margin_certificate_public_id is None
        return head.opening_cut_public_id


async def _assert_match(run: cash._Run, opening_id: str) -> None:
    """Follow both original account attempts through the stored certificate to the public view."""
    async with run.repository.session() as session:
        accounts = select(VenueAccountObservation).order_by(VenueAccountObservation.id)
        first, second = (await session.scalars(accounts)).all()
        assert first.attempt_status == second.attempt_status == "observed"
        assert first.session_id == second.session_id and first.sequence_id < second.sequence_id
        evaluations = select(PortfolioReconciliationObservation.evaluation_status).order_by(
            PortfolioReconciliationObservation.id
        )
        assert list(await session.scalars(evaluations)) == ["incomplete", "matched"]
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    opening, closing = authority.lineage.opening, authority.lineage.closing
    assert opening.public_id == opening_id and opening.venue_account_observation_id == first.id
    assert closing.venue_account_observation_id == second.id
    assert opening.terminal_receipt_id != closing.terminal_receipt_id
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert view.evaluation_status == view.effective_status == "matched"
    assert view.is_authoritative and view.anchor_public_id == opening_id
    assert view.expected == {"assets": {"ZEUR": {"total": "10.0000"}}}
    assert view.actual == {"assets": {"ZEUR": {"total": "10.0000", "ledger_total": "10.0000"}}}


def _configured_executor(run: cash._Run) -> tuple[_LedgerExecutor, MagicMock]:
    """Bind the executor and the ordinary account observer to the seeded production route."""
    scope = run.scope
    key = CredentialVersion(
        scope.credential_public_id,
        scope.wallet_public_id,
        "kraken",
        "api_key_secret",
        scope.credential_timestamp,
    )
    client = _venue(key, scope.account_scope)
    service = _executor()
    service.wallet_public_id = scope.wallet_public_id
    service._credential_version = key
    service.repository = run.repository
    service.exchange_client = client
    service._portfolio_reconciliation_dispatch_open = True
    return service, client


async def test_two_executor_polls_open_then_match_kraken_spot_cash(
    seeded_wallet: cash._Run,
) -> None:
    """Drive both cuts through one running executor and its real SQLite repository.

    Given: A live credential, a margin method, dated loan witnesses and an earlier ledger cursor.
    When: Two ordinary account polls each collect a quiet, settled native ledger page.
    Then: The first opens the account and the next publishes one authoritative match.
    """
    run = seeded_wallet
    prior = await cash._ledger_receipt(
        run, cash._Cycle(0, account_read=0, logical_start=0, end=30), None
    )
    service, client = _configured_executor(run)
    start = run.origin + timedelta(seconds=120, microseconds=125_000)
    with (
        freeze_time_around_running_loop(start) as clock,
        patch.object(margin_cash_poll, "asyncio", wraps=asyncio) as poll_loop,
        patch.object(margin_cash_poll, "margin_cash_asset_catalog", return_value=cash._CATALOG),
        patch.object(service, "_schedule_account_state_changed") as changed,
        patch.object(service, "_schedule_portfolio_drift_notification") as drift,
    ):
        poll_loop.sleep = AsyncMock(side_effect=clock.tick)
        assert await service._observe_account_once()
        opening_id = await _opening(run)
        clock.move_to(start + timedelta(seconds=200))
        assert await service._observe_account_once()
        await _assert_match(run, opening_id)
        assert poll_loop.sleep.await_args_list == [call(61.05), call(61.05)]
    assert [event.kwargs["kind"] for event in changed.call_args_list] == [
        "snapshot",
        "reconciliation",
    ] * 2
    assert [event.args[0]["evaluation_status"] for event in drift.call_args_list] == [
        "incomplete",
        "matched",
    ]
    assert client.read_native_balance_observation.await_count == 2
    assert client.read_native_positions.await_count == 2
    first_end = int(start.timestamp()) + 1
    assert client.read_venue_ledger_cursor_page.await_args_list == [
        call(prior.window_end_second - 1, first_end, None),
        call(first_end - 1, first_end + 200, None),
    ]


async def test_missed_ledger_pass_gets_one_fresh_observation(seeded_wallet: cash._Run) -> None:
    """Reconcile a quiet Spot account again after a ledger timeout.

    Given: Two ordinary polls established a match with 300 seconds of balance authority.
    When: The next settled ledger read times out and the prior verdict suppresses fallback.
    Then: The original deadline holds and only a new snapshot and settled cut restore authority.
    """
    run = seeded_wallet
    await cash._ledger_receipt(run, cash._Cycle(0, account_read=0, logical_start=0, end=30), None)
    service, client = _configured_executor(run)
    start = run.origin + timedelta(seconds=120, microseconds=125_000)
    pauses: list[float] = []
    interim: list[tuple[str, bool, datetime | None]] = []
    with (
        freeze_time_around_running_loop(start) as clock,
        patch.object(margin_cash_poll, "asyncio", wraps=asyncio) as poll_loop,
        patch.object(margin_cash_poll, "margin_cash_asset_catalog", return_value=cash._CATALOG),
        patch.object(service, "_schedule_account_state_changed") as changed,
        patch.object(service, "_schedule_portfolio_drift_notification"),
    ):
        poll_loop.sleep = AsyncMock(side_effect=clock.tick)
        assert await service._observe_account_once()
        clock.move_to(start + timedelta(seconds=200))
        assert await service._observe_account_once()
        clock.move_to(start + timedelta(seconds=400))
        changed.reset_mock()

        async def pause(seconds: float) -> None:
            pauses.append(seconds)
            if len(pauses) == 1:
                clock.tick(seconds)
            else:
                service.running = False

        async def settle(seconds: float) -> None:
            clock.tick(seconds)
            if pauses:
                (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
                    [run.scope.wallet_public_id]
                )
                view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
                interim.append((view.effective_status, view.is_authoritative, view.evaluated_at))

        poll_loop.sleep = AsyncMock(side_effect=settle)
        with (
            patch.object(base, "asyncio", wraps=asyncio) as executor_loop,
            patch.object(base.SpotAccountReread, "wait", side_effect=pause),
            patch.object(margin_cash_poll, "logger") as log,
            patch.object(
                margin_cash_observation,
                "run_kraken_margin_ledger_observation",
                wraps=margin_cash_observation.run_kraken_margin_ledger_observation,
            ) as ledger,
        ):
            executor_loop.sleep = AsyncMock(side_effect=pause)
            ledger.side_effect = [TimeoutError("private response"), DEFAULT]
            await service._account_observer_handler()
        log.info.assert_called_once_with(
            "Kraken cash fallback not published ({})", "observation_failed"
        )
        assert pauses == pytest.approx([10, 138.95])
        assert interim == [("stale", False, start + timedelta(seconds=261.05))]
        assert client.read_native_balance_observation.await_count == 4
        assert [event.kwargs["kind"] for event in changed.call_args_list] == [
            "snapshot",
            "snapshot",
            "reconciliation",
        ]
        (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
            [run.scope.wallet_public_id]
        )
        view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
        assert view.effective_status == "matched" and view.is_authoritative
        assert view.evaluated_at == start + timedelta(seconds=532.1)
        assert view.authoritative_until == start + timedelta(seconds=771.05)


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("balance", "cash_account_native_totals_disagree"),
        ("catalog", "native_cash_asset_catalog_missing"),
        ("order", "order_interrupted_capture"),
    ],
)
async def test_interrupted_or_inconsistent_opening_stays_incomplete(
    seeded_wallet: cash._Run, fault: str, reason: str
) -> None:
    """Refuse an invalid first opening even if its native ledger has settled.

    Given: A normal Kraken Spot cash account with a valid baseline and a prior ledger cursor.
    When: Ordinary totals conflict, currency evidence is missing or an order starts during the write.
    Then: The stored attempt is incomplete and its candidate cannot become the next opening.
    """
    run = seeded_wallet
    await cash._ledger_receipt(run, cash._Cycle(0, account_read=0, logical_start=0, end=30), None)
    service, client = _configured_executor(run)
    if fault == "balance":
        client.read_native_balance_observation.return_value = NativeBalanceObservation(
            [NativeBalanceEntry("EUR", 20.0, 20.0, 0.0)]
        )
    write_opening = run.repository.record_certified_margin_cash_opening

    async def write(candidate: MarginCashOpeningWrite) -> str:
        service._order_generation += 1
        return await write_opening(candidate)

    catalog = None if fault == "catalog" else cash._CATALOG
    start = run.origin + timedelta(seconds=120, microseconds=125_000)
    with (
        freeze_time_around_running_loop(start) as clock,
        patch.object(margin_cash_poll, "asyncio", wraps=asyncio) as poll_loop,
        patch.object(margin_cash_poll, "margin_cash_asset_catalog", return_value=catalog),
        patch.object(
            run.repository,
            "record_certified_margin_cash_opening",
            side_effect=write if fault == "order" else write_opening,
        ),
        patch.object(service, "_schedule_account_state_changed"),
        patch.object(service, "_schedule_portfolio_drift_notification"),
    ):
        poll_loop.sleep = AsyncMock(side_effect=clock.tick)
        assert await service._observe_account_once()
    async with run.repository.session() as session, session.begin():
        assert await get_margin_cash_opening_head(session, run.scope.wallet_public_id) is None
        row = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        assert row.evaluation_status == "incomplete" and row.error == reason
        assert row.margin_certificate_public_id is None
        disposition = (await session.scalars(select(PortfolioMarginCashPendingDisposition))).one()
        assert disposition.status == "refused" and disposition.reason == reason


async def _contradict_cash_evidence(
    run: cash._Run, client: MagicMock, start: datetime, fault: str
) -> None:
    """Keep the ordinary total fixed while changing a later private observation."""
    posted = int(start.timestamp()) + 280
    if fault in ("raw", "scale", "new_asset", "position", "order"):
        totals = {"raw": "20.0000", "scale": "10.00001", "new_asset": "10.0000"}
        assets = {"ZEUR": {"balance": totals.get(fault, "10.0000"), "hold_trade": "0.0000"}}
        if fault == "new_asset":
            assets["NEW"] = {"balance": "1.0", "hold_trade": "0.0"}
        client.read_account_reply.side_effect = {
            "BalanceEx": assets,
            "OpenPositions": {"T1": {"vol": "1.0"}} if fault == "position" else {},
            "OpenOrders": {"open": {"O1": {"vol": "1.0"}} if fault == "order" else {}},
        }.__getitem__
    elif fault == "held":
        client.read_native_balance_observation.return_value = NativeBalanceObservation(
            [NativeBalanceEntry("EUR", 10.0, 7.0, 3.0)]
        )
    elif fault == "credit":
        client.read_cut_trade_balance.return_value = KrakenTradeBalance(
            "10.00", "10.00", "0", "0", "0", "0", None, "1.00"
        )
    elif fault == "missing":
        earlier = _posting("absent", "1.0000")
        earlier["wallet_public_id"] = run.scope.wallet_public_id
        earlier["ledger_time_text"] = str(posted)
        earlier["observed_at"] = start + timedelta(seconds=350)
        async with run.repository.session() as session, session.begin():
            session.add(VenueLedgerEntry(**earlier))
    else:
        client.read_venue_ledger_cursor_page.return_value = _page(
            replace(_entry("in", posted), ledger_type="deposit", balance="11.0000"),
            replace(
                _entry("out", posted + 5),
                ledger_type=fault,
                amount="-1.0000",
                balance="10.0000",
            ),
        )


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("raw", "cash_account_native_totals_disagree"),
        ("scale", "balance_scale_mismatch"),
        ("new_asset", "unknown_asset"),
        ("missing", "stored_posting_missing"),
        ("held", "cash_account_holds_disagree"),
        ("credit", "account_capture_credit_not_excluded"),
        ("position", "account_capture_position_not_flat"),
        ("order", "account_capture_open_orders_not_excluded"),
        ("flexlinetransfer", "flexline_posting_unsupported"),
        ("flexlineinterest", "flexline_posting_unsupported"),
    ],
)
async def test_conflicting_third_capture_disarms_unexpired_match(
    seeded_wallet: cash._Run, fault: str, reason: str
) -> None:
    """Distinguish a contradictory capture from a missed check on the same account.

    Given: Two quiet cash readings already established a fresh authoritative match.
    When: The ordinary total stays equal but private reads contradict the earlier evidence.
    Then: The old verdict remains in history and is no longer presented as authoritative.
    """
    run = seeded_wallet
    await cash._ledger_receipt(run, cash._Cycle(0, account_read=0, logical_start=0, end=30), None)
    service, client = _configured_executor(run)
    start = run.origin + timedelta(seconds=120, microseconds=125_000)
    with (
        freeze_time_around_running_loop(start) as clock,
        patch.object(margin_cash_poll, "asyncio", wraps=asyncio) as poll_loop,
        patch.object(margin_cash_poll, "margin_cash_asset_catalog", return_value=cash._CATALOG),
        patch.object(service, "_schedule_account_state_changed"),
        patch.object(service, "_schedule_portfolio_drift_notification"),
    ):
        poll_loop.sleep = AsyncMock(side_effect=clock.tick)
        assert await service._observe_account_once()
        opening_id = await _opening(run)
        clock.move_to(start + timedelta(seconds=200))
        assert await service._observe_account_once()
        await _assert_match(run, opening_id)
        clock.move_to(start + timedelta(seconds=400))
        await _contradict_cash_evidence(run, client, start, fault)
        assert await service._observe_account_once()
        (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
            [run.scope.wallet_public_id]
        )
        view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
        assert view.effective_status == "incomplete" and not view.is_authoritative
        assert view.error == reason
        async with run.repository.session() as session:
            rows = select(PortfolioReconciliationObservation).order_by(
                PortfolioReconciliationObservation.id
            )
            _, previous, latest = (await session.scalars(rows)).all()
            assert previous.account_authoritative_until is not None
            assert previous.account_authoritative_until > datetime.now(UTC)
            assert previous.evaluation_status == "matched"
            assert latest.margin_certificate_public_id is None
