"""Unit tests for the pure Walutomat opening history and active-order scan evaluator."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_CLEAN_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_REFUSED_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SCHEMA
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatActiveOrderEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatBalanceEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatBoundaryEvidence
from snapper.application.portfolio.walutomat_venue_scan import WalutomatBoundaryOrder
from snapper.application.portfolio.walutomat_venue_scan import WalutomatHistoryWindowRead
from snapper.application.portfolio.walutomat_venue_scan import WalutomatTimestampedHistoryItem
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanInput
from snapper.application.portfolio.walutomat_venue_scan import _step_balances_backwards
from snapper.application.portfolio.walutomat_venue_scan import evaluate_walutomat_venue_scan
from snapper.application.portfolio.walutomat_venue_scan import (
    history_all_currencies_have_pre_since_edge,
)
from snapper.application.portfolio.walutomat_venue_scan import trim_history_to_pre_since_edge
from snapper.application.portfolio.walutomat_venue_scan import verify_two_walutomat_venue_scans
from snapper.application.portfolio.walutomat_venue_scan import walutomat_boundary_target
from snapper.data.repository_types import SpotNeverSubmittedCandidate
from snapper.data.repository_types import SpotOwnedOrderPopulation
from snapper.data.repository_types import SpotOwnedOrderRow
from snapper.data.repository_types import SpotOwnedSubmitCommandRow
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryItem
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.contracts import VenueOrderFillLegs
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient


def _tip(
    item: VenueAccountHistoryItem,
    *,
    reached_genesis: bool = False,
) -> VenueAccountHistoryTip:
    """Build a single-item VenueAccountHistoryTip matching ``read_account_history_tip(1)``."""
    return VenueAccountHistoryTip(
        item_id=item.item_id,
        items=(item,),
        reached_genesis=reached_genesis,
    )


def _bal(total: str, available: str | None = None, reserved: str = "0.00") -> WalutomatBalanceEntry:
    """Build a WalutomatBalanceEntry with exact Decimal components."""
    avail = total if available is None else available
    return WalutomatBalanceEntry(
        total=Decimal(total),
        available=Decimal(avail),
        reserved=Decimal(reserved),
    )


def _window(
    unfiltered_rows: tuple[WalutomatTimestampedHistoryItem, ...],
    *,
    end_item_id: int | None = 500,
    end_item_found: bool = True,
    reached_before_since: bool = True,
    reached_genesis: bool = False,
) -> WalutomatHistoryWindowRead:
    """Build a consistent WalutomatHistoryWindowRead deriving matching date_from_rows."""
    df_rows = tuple(
        row
        for row in unfiltered_rows
        if row.occurred_at.tzinfo is not None
        and row.occurred_at.astimezone(UTC) >= WALUTOMAT_SCAN_SINCE
    )
    return WalutomatHistoryWindowRead(
        unfiltered_rows=unfiltered_rows,
        date_from_rows=df_rows,
        end_item_id=end_item_id,
        end_item_found=end_item_found,
        reached_before_since=reached_before_since,
        reached_genesis=reached_genesis,
        pages_read=2,
        date_from_complete=True,
    )


def _candidate(
    row_id: int,
    status: str,
    event_type: str,
    created_at: datetime,
    include_optional_audit_times: bool = False,
) -> SpotNeverSubmittedCandidate:
    """Build a valid never-submitted candidate payload for tests."""
    dispatched_at = created_at + timedelta(seconds=1) if include_optional_audit_times else None
    terminal_at = created_at + timedelta(seconds=2) if include_optional_audit_times else None
    return {
        "versions": (
            {
                "row_id": row_id - 1,
                "status": "created",
                "exchange_order_id": None,
                "acked_at": None,
                "open_ended": False,
            },
            {
                "row_id": row_id,
                "status": status,
                "exchange_order_id": None,
                "acked_at": None,
                "open_ended": True,
            },
        ),
        "venue_events": (
            {
                "id": row_id * 10,
                "event_type": event_type,
                "command_public_id": None,
                "client_order_id": f"cid-{row_id}",
                "exchange_order_id": None,
                "status": None,
                "error": event_type,
                "received_at": created_at,
            },
        ),
        "order_row_count": 0,
        "audit": {
            "created_at": created_at,
            "dispatched_at": dispatched_at,
            "terminal_at": terminal_at,
            "attempt_count": 1,
            "last_error": event_type,
            "instrument": "EUR-PLN",
            "side": "buy",
            "order_type": "limit",
            "quantity": 10.0,
            "price": 4.30,
        },
    }


def _settled_command(
    index: int, *, client_order_id: str | None = None
) -> SpotOwnedSubmitCommandRow:
    """Build one settled command linked to owned order ``ord-{index}``."""
    cid = f"sub-filled-{index}" if client_order_id is None else client_order_id
    return {
        "public_id": f"cmd-settled-{index}",
        "status": "filled",
        "exchange_order_id": f"ord-{index}",
        "row_id": index,
        "command_type": "create",
        "client_order_id": cid,
        "venue_client_id": cid,
        "wallet_public_id": "wallet-test-1",
        "mode": "live",
        "exchange": "walutomat",
        "acked_at": datetime(2026, 9, index, 10, 0, tzinfo=UTC),
        "candidate": None,
    }


def _refused_command(
    row_id: int,
    status: str,
    event_type: str,
    created_at: datetime,
    include_optional_audit_times: bool = False,
) -> SpotOwnedSubmitCommandRow:
    """Build one pre-venue failed or venue-refused command."""
    cid = f"sub-refused-{row_id}"
    return {
        "public_id": f"cmd-refused-{row_id}",
        "status": status,
        "exchange_order_id": None,
        "row_id": row_id,
        "command_type": "create",
        "client_order_id": cid,
        "venue_client_id": cid,
        "wallet_public_id": "wallet-test-1",
        "mode": "live",
        "exchange": "walutomat",
        "acked_at": None,
        "candidate": _candidate(
            row_id,
            status,
            event_type,
            created_at,
            include_optional_audit_times,
        ),
    }


def _fx_entry(
    item_id: int,
    occurred_at: datetime,
    amount_and_balance: tuple[str, str],
    order_id: str | None,
    submit_id: str | None,
) -> WalutomatTimestampedHistoryItem:
    """Build one timestamped ``MARKET_FX`` Walutomat history item."""
    operation_amount, balance_after = amount_and_balance
    return WalutomatTimestampedHistoryItem(
        item=VenueAccountHistoryItem(
            item_id=item_id,
            operation_type="MARKET_FX",
            operation_amount=Decimal(operation_amount),
            balance_after=Decimal(balance_after),
            currency="EUR",
            transaction_id=f"tx-{item_id}",
            ordered_by="API/key" if submit_id is not None else "",
            order_id=order_id,
            submit_id=submit_id,
            correcting_entry=False,
            occurred_at=occurred_at,
        ),
        occurred_at=occurred_at,
    )


def _pln_fx_leg(
    item_id: int,
    occurred_at: datetime,
    amount_and_balance: tuple[str, str],
    tx_order_submit: tuple[str, str, str | None],
) -> WalutomatTimestampedHistoryItem:
    """Build the matching ``PLN`` ``MARKET_FX`` counter-leg for one fill."""
    operation_amount, balance_after = amount_and_balance
    tx_id, order_id, submit_id = tx_order_submit
    return WalutomatTimestampedHistoryItem(
        item=VenueAccountHistoryItem(
            item_id=item_id,
            operation_type="MARKET_FX",
            operation_amount=Decimal(operation_amount),
            balance_after=Decimal(balance_after),
            currency="PLN",
            transaction_id=tx_id,
            ordered_by="API/key" if submit_id is not None else "",
            order_id=order_id,
            submit_id=submit_id,
            correcting_entry=False,
            occurred_at=occurred_at,
        ),
        occurred_at=occurred_at,
    )


def _with_item(
    entry: WalutomatTimestampedHistoryItem,
    *,
    operation_type: str | None = None,
    ordered_by: str | None = None,
    correcting_entry: bool | None = None,
    currency: str | None = None,
) -> WalutomatTimestampedHistoryItem:
    """Return a copy of ``entry`` with selected ``VenueAccountHistoryItem`` overrides."""
    item = entry.item
    updated = VenueAccountHistoryItem(
        item_id=item.item_id,
        operation_type=item.operation_type if operation_type is None else operation_type,
        operation_amount=item.operation_amount,
        balance_after=item.balance_after,
        currency=item.currency if currency is None else currency,
        transaction_id=item.transaction_id,
        ordered_by=item.ordered_by if ordered_by is None else ordered_by,
        order_id=item.order_id,
        submit_id=item.submit_id,
        correcting_entry=item.correcting_entry if correcting_entry is None else correcting_entry,
        occurred_at=item.occurred_at,
    )
    return replace(entry, item=updated)


def _clean_four_order_scan_input() -> WalutomatVenueScanInput:
    """Build a realistic clean scan input with 4 filled orders, 1 pre-venue fail, and 2 refusals."""
    resolved_orders: tuple[SpotOwnedOrderRow, ...] = tuple(
        {"order_public_id": f"order-pub-{idx}", "exchange_order_id": f"ord-{idx}"}
        for idx in (1, 2, 3, 4)
    )
    pre_venue = _refused_command(
        20,
        "failed",
        "order_interlock_blocked",
        datetime(2026, 7, 19, 15, 24, tzinfo=UTC),
    )
    refused_one = _refused_command(
        30,
        "rejected",
        "order_rejected",
        datetime(2026, 7, 26, 15, 1, tzinfo=UTC),
        include_optional_audit_times=True,
    )
    refused_two = _refused_command(
        40,
        "rejected",
        "order_rejected",
        datetime(2026, 8, 4, 22, 13, tzinfo=UTC),
    )
    population: SpotOwnedOrderPopulation = {
        "owned_order_ids": frozenset({"ord-1", "ord-2", "ord-3", "ord-4"}),
        "resolved_orders": resolved_orders,
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (
            _settled_command(1),
            _settled_command(2),
            _settled_command(3),
            _settled_command(4),
            pre_venue,
            refused_one,
            refused_two,
        ),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }
    unfiltered = (
        _with_item(
            _fx_entry(
                500, datetime(2026, 11, 9, 9, 15, tzinfo=UTC), ("-0.10", "139.80"), "ord-4", None
            ),
            operation_type="COMMISSION",
        ),
        _fx_entry(
            490,
            datetime(2026, 11, 9, 9, 15, tzinfo=UTC),
            ("10.00", "139.90"),
            "ord-4",
            "sub-filled-4",
        ),
        _pln_fx_leg(
            489,
            datetime(2026, 11, 9, 9, 15, tzinfo=UTC),
            ("-43.00", "0.00"),
            ("tx-490", "ord-4", "sub-filled-4"),
        ),
        _with_item(
            _fx_entry(
                480,
                datetime(2026, 10, 20, 12, 0, tzinfo=UTC),
                ("-0.10", "129.90"),
                "ext-web-1",
                None,
            ),
            operation_type="COMMISSION",
        ),
        _fx_entry(
            470, datetime(2026, 10, 20, 12, 0, tzinfo=UTC), ("10.00", "130.00"), "ext-web-1", None
        ),
        _pln_fx_leg(
            469,
            datetime(2026, 10, 20, 12, 0, tzinfo=UTC),
            ("-43.00", "43.00"),
            ("tx-470", "ext-web-1", None),
        ),
        _fx_entry(
            460,
            datetime(2026, 10, 1, 10, 0, tzinfo=UTC),
            ("10.00", "120.00"),
            "ord-3",
            "sub-filled-3",
        ),
        _pln_fx_leg(
            459,
            datetime(2026, 10, 1, 10, 0, tzinfo=UTC),
            ("-43.00", "86.00"),
            ("tx-460", "ord-3", "sub-filled-3"),
        ),
        _fx_entry(
            450,
            datetime(2026, 9, 15, 10, 0, tzinfo=UTC),
            ("10.00", "110.00"),
            "ord-2",
            "sub-filled-2",
        ),
        _pln_fx_leg(
            449,
            datetime(2026, 9, 15, 10, 0, tzinfo=UTC),
            ("-43.00", "129.00"),
            ("tx-450", "ord-2", "sub-filled-2"),
        ),
        _fx_entry(
            440,
            datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
            ("10.00", "100.00"),
            "ord-1",
            "sub-filled-1",
        ),
        _pln_fx_leg(
            439,
            datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
            ("-43.00", "172.00"),
            ("tx-440", "ord-1", "sub-filled-1"),
        ),
        _with_item(
            _fx_entry(430, datetime(2026, 7, 20, 8, 0, tzinfo=UTC), ("40.00", "90.00"), None, None),
            operation_type="PAYIN",
        ),
        _with_item(
            _fx_entry(
                420, datetime(2026, 7, 18, 23, 30, tzinfo=UTC), ("215.00", "215.00"), None, None
            ),
            operation_type="PAYIN",
            currency="PLN",
        ),
        _with_item(
            _fx_entry(
                418, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("50.00", "50.00"), None, None
            ),
            operation_type="PAYIN",
        ),
    )
    tip_500 = _tip(unfiltered[0].item)
    return WalutomatVenueScanInput(
        wallet_public_id="wallet-test-1",
        credential_public_id="cred-test-1",
        credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
        credential_type="rsa_pem",
        mode="live",
        population=population,
        tip_before=tip_500,
        tip_after=tip_500,
        venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00")},
        active_orders=(),
        history=_window(unfiltered),
    )


def _historical_exchange() -> WalutomatVenueScanInput:
    """Build two walks in which the primary fee hides the preceding market credit."""
    original = _clean_four_order_scan_input()
    assert original.history is not None
    at = datetime(2026, 4, 5, 12, tzinfo=UTC)
    prior = at - timedelta(days=3)
    fee = _with_item(
        _fx_entry(420, at, ("-0.10", "50.00"), "older", "submission"),
        operation_type="COMMISSION",
    )
    fee = replace(fee, item=replace(fee.item, transaction_id="tx-418"))
    debit = _pln_fx_leg(419, at, ("-43.00", "215.00"), ("tx-418", "older", "submission"))
    credit = _fx_entry(418, at, ("10.00", "50.10"), "older", "submission")
    pln = _with_item(
        _fx_entry(417, prior, ("258", "258"), None, None), operation_type="PAYIN", currency="PLN"
    )
    eur = _with_item(_fx_entry(416, prior, ("40.10", "40.10"), None, None), operation_type="PAYIN")
    narrow = (*original.history.unfiltered_rows[:-2], fee, debit)
    wide = (*narrow, credit, pln, eur)
    order = WalutomatBoundaryOrder(
        legs=VenueOrderFillLegs(
            order_id="older",
            bought_currency="EUR",
            sold_currency="PLN",
            commission_currency="EUR",
            bought_amount=Decimal("10.00"),
            sold_amount=Decimal("43.00"),
            commission_amount=Decimal("0.10"),
            buy_sell="BUY",
        ),
        submit_id="submission",
        submitted_at=at - timedelta(seconds=2),
        updated_at=at,
    )
    history = replace(_window(wide), date_from_rows=wide[:-2])
    return replace(
        original, history=_window(narrow), boundary=WalutomatBoundaryEvidence(history, order)
    )


def test_verified_historical_exchange_only_accounts_for_the_two_retained_edges() -> None:
    """Require matching terminal and extended evidence in both passes.

    Given: Two historical API rows share an order absent from the current wallet ledger.
    When: A wider walk supplies its missing credit and the venue attests to all three totals.
    Then: The two exact rows are explained and the primary control count is unchanged.
    """
    case = _historical_exchange()
    assert case.history is not None and case.boundary is not None
    assert walutomat_boundary_target(case.history, case.since) == (
        "older",
        datetime(2026, 4, 4, tzinfo=UTC),
    )
    before = evaluate_walutomat_venue_scan(replace(case, boundary=None))
    assert before.refusals == (
        "api_attributed_unknown_order_id",
        "foreign_or_unknown_submit_id_on_venue",
    )
    after = evaluate_walutomat_venue_scan(case)
    assert not after.refusals
    assert after.verified_boundary_row_count == 2
    assert after.calibrated_owned_order_count == after.owned_order_count == 4
    assert (
        after.external_rows_with_submit_id_count == before.external_rows_with_submit_id_count == 2
    )
    assert verify_two_walutomat_venue_scans(after, after).verified_clean
    assert not verify_two_walutomat_venue_scans(before, after).verified_clean
    assert after.to_public_log_summary()["verified_boundary_row_count"] == 2
    changed = replace(
        case.boundary.order, submitted_at=case.boundary.order.submitted_at - timedelta(seconds=1)
    )
    other = evaluate_walutomat_venue_scan(
        replace(case, boundary=replace(case.boundary, order=changed))
    )
    assert not other.refusals
    assert not verify_two_walutomat_venue_scans(after, other).repeat_digest_matched


def test_boundary_target_requires_two_distinct_active_currency_edges() -> None:
    """Reject ambiguous edges even if their timestamps look historical.

    Given: A historical fee and market debit below a populated window.
    When: The primary walk is incomplete, has no current rows, or an edge loses its identity.
    Then: No order lookup can qualify.
    """
    case = _historical_exchange()
    history = case.history
    assert history is not None
    rows = history.unfiltered_rows
    last = rows[-1]
    assert walutomat_boundary_target(replace(history, date_from_complete=False), case.since) is None
    assert walutomat_boundary_target(_window(rows[:-1]), case.since) is None
    assert walutomat_boundary_target(_window(rows[-2:]), case.since) is None
    for item in (
        replace(last.item, order_id=None),
        replace(last.item, submit_id="other"),
        replace(last.item, operation_type="PAYIN"),
        replace(last.item, ordered_by="API/another"),
        replace(last.item, item_id=431),
    ):
        updated = _window((*rows[:-1], replace(last, item=item)))
        assert walutomat_boundary_target(updated, case.since) is None
    minimum = replace(last, occurred_at=datetime(1, 1, 1, tzinfo=UTC))
    assert walutomat_boundary_target(_window((*rows[:-1], minimum)), case.since) is None
    assert not evaluate_walutomat_venue_scan(
        _clean_four_order_scan_input()
    ).verified_boundary_row_count


def test_terminal_dates_identity_and_each_exact_amount_must_agree() -> None:
    """Keep both original refusals for every incompatible terminal response.

    Given: A complete foreign historical group.
    When: Any identity, date, cumulative amount or currency contradicts the history.
    Then: The two attribution reasons survive unchanged.
    """
    case = _historical_exchange()
    evidence = case.boundary
    assert evidence is not None
    order = evidence.order
    legs = order.legs
    for wrong in (
        replace(order, submitted_at=order.submitted_at.replace(tzinfo=None)),
        replace(order, updated_at=order.updated_at.replace(tzinfo=None)),
        replace(order, updated_at=case.since),
        replace(order, submitted_at=order.updated_at + timedelta(seconds=1)),
        replace(order, submit_id="unexpected"),
        *(
            replace(order, legs=values)
            for values in (
                replace(legs, order_id="wrong"),
                replace(legs, bought_amount=Decimal("0")),
                replace(legs, sold_amount=Decimal("NaN")),
                replace(legs, bought_amount=Decimal("11")),
                replace(legs, sold_amount=Decimal("42")),
                replace(legs, commission_amount=Decimal("0.11")),
                replace(legs, bought_currency="PLN"),
                replace(legs, commission_currency="PLN"),
            )
        ),
    ):
        report = evaluate_walutomat_venue_scan(
            replace(case, boundary=replace(evidence, order=wrong))
        )
        assert report.refusals == (
            "api_attributed_unknown_order_id",
            "foreign_or_unknown_submit_id_on_venue",
        )
        assert not report.verified_boundary_row_count


def test_boundary_local_collisions_and_unknown_commands_keep_the_refusal() -> None:
    """Never use historical evidence to bypass local lineage.

    Given: The independent terminal order and complete historical fills match.
    When: A blocked order, identified order, excluded submit or local command collides.
    Then: The attribution refusal survives.
    """
    case = _historical_exchange()
    resolved: SpotOwnedOrderRow = {"order_public_id": "legacy", "exchange_order_id": "older"}
    first, *rest = case.population["commands"]
    command: SpotOwnedSubmitCommandRow = {
        **first,
        "client_order_id": "submission",
        "venue_client_id": "submission",
    }
    variants: tuple[SpotOwnedOrderPopulation, ...] = (
        {**case.population, "blocked_order_ids": frozenset({"older"})},
        {**case.population, "excluded_client_order_ids": frozenset({"submission"})},
        {**case.population, "resolved_orders": (*case.population["resolved_orders"], resolved)},
        {**case.population, "commands": (command, *rest)},
    )
    for population in variants:
        report = evaluate_walutomat_venue_scan(replace(case, population=population))
        assert not report.verified_boundary_row_count
        assert "api_attributed_unknown_order_id" in report.refusals
    clean = _clean_four_order_scan_input()
    assert not evaluate_walutomat_venue_scan(
        replace(clean, boundary=case.boundary)
    ).verified_boundary_row_count


def test_extended_walk_requires_matching_tip_prefix_chain_and_missing_credit() -> None:
    """Do not accept contradictions hidden below the ordinary cutoff.

    Given: A matching credit only appears in a second, extended walk.
    When: The tip, projected prefix, walk completeness, hidden credit or balance changes.
    Then: The edge retains both refusals, and the changed evidence alters the digest.
    """
    case = _historical_exchange()
    evidence = case.boundary
    assert evidence is not None
    history = evidence.history
    rows = history.unfiltered_rows
    fee = rows[-5]
    credit = rows[-3]
    changed_fee = replace(fee, item=replace(fee.item, ordered_by="API/another"))
    changed = (*rows[:-5], changed_fee, *rows[-4:])
    alternatives = [
        replace(history, end_item_id=499),
        replace(history, date_from_complete=False),
        replace(history, unfiltered_rows=changed, date_from_rows=changed[:-2]),
    ]
    for item in (
        replace(credit.item, balance_after=Decimal("50.12")),
        replace(credit.item, correcting_entry=True),
        replace(credit.item, transaction_id="not-the-edge"),
        replace(credit.item, order_id="wrong"),
        replace(credit.item, submit_id=None),
        replace(credit.item, ordered_by=""),
        replace(credit.item, operation_type="PAYIN"),
    ):
        modified = (*rows[:-3], replace(credit, item=item), *rows[-2:])
        alternatives.append(
            replace(history, unfiltered_rows=modified, date_from_rows=modified[:-2])
        )
    complete = evaluate_walutomat_venue_scan(case)
    for extended in alternatives:
        result = evaluate_walutomat_venue_scan(
            replace(case, boundary=replace(evidence, history=extended))
        )
        assert result.refusals == (
            "api_attributed_unknown_order_id",
            "foreign_or_unknown_submit_id_on_venue",
        )
        assert result.scan_digest != complete.scan_digest


def test_historical_settlement_does_not_cover_later_fees_or_reused_identifiers() -> None:
    """Keep later effects in scope even when an older transaction is paid in full.

    Given: All three amounts of a historical exchange agree with the venue.
    When: An in-window fee reuses any of its identifiers or all three.
    Then: The older exchange cannot explain the fee or remove the ownership refusal.
    """
    case = _historical_exchange()
    assert case.history is not None and case.boundary is not None
    history = case.boundary.history
    rows = history.unfiltered_rows
    index = next(i for i, row in enumerate(rows) if row.item.item_id == 480)
    fee = rows[index]
    for item in (
        replace(fee.item, order_id="older"),
        replace(fee.item, transaction_id="tx-418"),
        replace(fee.item, submit_id="submission"),
        replace(
            fee.item,
            order_id="older",
            transaction_id="tx-418",
            submit_id="submission",
            ordered_by="API/key",
        ),
    ):
        wide = (*rows[:index], replace(fee, item=item), *rows[index + 1 :])
        boundary = replace(
            case.boundary, history=replace(history, unfiltered_rows=wide, date_from_rows=wide[:-2])
        )
        result = evaluate_walutomat_venue_scan(
            replace(case, boundary=boundary, history=_window(wide[:-3]))
        )
        assert "api_attributed_unknown_order_id" in result.refusals
        assert not result.verified_boundary_row_count


async def test_verified_boundary_does_not_depend_on_page_size(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use actual descending adapter walks for every supported page size.

    Given: The oldest retained commission hides the market credit in the primary window.
    When: Both the date-filtered and unfiltered adapter walks page at every size from 1 to 200.
    Then: The qualified rows, verdict and complete evidence digest are identical.

    Args:
        monkeypatch: Replace network reads with synthetic descending history pages.
    """
    case = _historical_exchange()
    assert case.boundary is not None
    full = case.boundary.history.unfiltered_rows
    client = WalutomatExchangeClient()

    async def read_page(
        _client: object, cursor: int | None, item_limit: int, date_from: str | None = None
    ) -> list[object]:
        """Return at most one page with the same exclusive cursor and inclusive date bound."""
        return [
            {
                "historyItemId": r.item.item_id,
                "ts": r.occurred_at.isoformat(),
                "operationType": r.item.operation_type,
                "operationAmount": str(r.item.operation_amount),
                "balanceAfter": str(r.item.balance_after),
                "currency": r.item.currency,
                "transactionId": r.item.transaction_id,
                "orderedBy": r.item.ordered_by,
                "orderId": r.item.order_id,
                "submitId": r.item.submit_id,
            }
            for r in full
            if (cursor is None or r.item.item_id < cursor)
            and (date_from is None or r.occurred_at >= datetime.fromisoformat(date_from))
        ][:item_limit]

    monkeypatch.setattr(client, "_require_authenticated", object)
    monkeypatch.setattr(client, "_read_descending_history_page", read_page)
    original = evaluate_walutomat_venue_scan(case)
    for size in range(1, 201):
        primary = await client.read_account_history_back_to(
            case.since, end_item_id=500, item_limit=size
        )
        target = walutomat_boundary_target(primary, case.since)
        assert target is not None
        extended = await client.read_account_history_back_to(
            target[1], end_item_id=500, item_limit=size
        )
        observed = replace(case, history=primary, boundary=replace(case.boundary, history=extended))
        result = evaluate_walutomat_venue_scan(observed)
        assert result.verified_boundary_row_count == 2
        assert verify_two_walutomat_venue_scans(original, result).verified_clean


def test_clean_scan_calibrates_all_four_filled_orders_and_records_external_fx_times() -> None:
    """Verify two clean runs match digests and emit external trade UTC times without IDs.

    Given: A bracketed Walutomat scan covering 4 filled API orders, 1 pre-venue
        interlock-failed command, 2 venue-refused commands, and 1 external website
        MARKET_FX row at ``2026-10-20T12:00:00Z`` without a submitId,
    When: ``evaluate_walutomat_venue_scan`` runs twice and ``verify_two_walutomat_venue_scans``
        compares them,
    Then: All 4 owned orders calibrate, ``external_market_fx_timestamps_utc`` records
        ``('2026-10-20T12:00:00Z',)`` next to ``external_market_fx_row_count=1``,
        and both digests match without leaking order IDs, wallet IDs, or amounts.
    """
    scan_input = _clean_four_order_scan_input()
    first = evaluate_walutomat_venue_scan(scan_input)
    second = evaluate_walutomat_venue_scan(scan_input)
    verified = verify_two_walutomat_venue_scans(first, second)

    assert first.verdict == WALUTOMAT_CLEAN_VERDICT
    assert first.refusals == ()
    assert first.reads_complete is True
    assert first.is_current_tip is True
    assert first.valid_through_item_id == 500
    assert first.owned_order_count == 4
    assert first.calibrated_owned_order_count == 4
    assert first.pre_venue_failed_command_count == 1
    assert first.scanned_refused_command_count == 2
    assert first.external_market_fx_row_count == 2
    assert first.external_market_fx_timestamps_utc == (
        "2026-10-20T12:00:00Z",
        "2026-10-20T12:00:00Z",
    )
    assert first.external_rows_with_submit_id_count == 0
    assert first.website_or_external_trades_carry_submit_id is False
    assert first.boundary_before_since_item_id == 420
    assert verified.repeat_digest_matched is True
    assert verified.both_passes_complete is True
    assert verified.verified_clean is True
    summary = verified.to_public_log_summary()
    first_summary = first.to_public_log_summary()
    assert summary["first_scan"] == first_summary
    assert first_summary["schema"] == WALUTOMAT_SCAN_SCHEMA
    assert first_summary["external_market_fx_timestamps_utc"] == [
        "2026-10-20T12:00:00Z",
        "2026-10-20T12:00:00Z",
    ]
    rendered = str(summary)
    assert "wallet-test-1" not in rendered
    assert "ext-web-1" not in rendered
    assert "139.80" not in rendered


def test_history_attribution_diagnostic_counts_shared_direct_fx_row_once() -> None:
    """Report both attribution refusals for one row seen in both history walks.

    Given: Both history walks contain one DIRECT_FX row with an unrecognised API submission,
    When: The scan is evaluated and its two-pass summary is rendered,
    Then: The shared row is counted once with both refusals and no private values.
    """
    scan_input = _clean_four_order_scan_input()
    assert scan_input.history is not None
    rows = tuple(
        (
            replace(
                row,
                item=replace(
                    row.item,
                    operation_type="DIRECT_FX",
                    ordered_by="API/private-test-key",
                    submit_id="sub-filled-1",
                ),
            )
            if row.item.item_id == 430
            else row
        )
        for row in scan_input.history.unfiltered_rows
    )
    history = _window(rows)
    assert any(row.item.item_id == 430 for row in history.date_from_rows)

    refused = evaluate_walutomat_venue_scan(replace(scan_input, history=history))
    verified = verify_two_walutomat_venue_scans(refused, refused)
    refusals = ["api_attributed_unknown_order_id", "foreign_or_unknown_submit_id_on_venue"]
    expected = [
        {
            "scope": "in_window",
            "operation_type": "DIRECT_FX",
            "utc_day": "2026-07-20",
            "refusals": refusals,
            "row_count": 1,
        }
    ]

    assert refused.verdict == WALUTOMAT_REFUSED_VERDICT
    assert refused.refusals == tuple(refusals)
    assert refused.external_rows_with_submit_id_count == 1
    assert verified.both_passes_complete is True
    assert verified.verified_clean is False
    first_summary = refused.to_public_log_summary()
    assert first_summary["history_attribution_refusal_counts"] == expected
    assert first_summary["history_attribution_identifier_counts"] == {
        "distinct_transaction_ids": 1,
        "distinct_order_ids": 0,
        "distinct_submit_ids": 1,
        "missing_transaction_ids": 0,
        "missing_order_ids": 1,
        "missing_submit_ids": 0,
    }
    summary = verified.to_public_log_summary()
    assert summary["first_scan"] == first_summary
    assert summary["second_history_attribution_refusal_counts"] == expected
    for private_value in ("private-test-key", "sub-filled-1", "tx-430", "40.00", "wallet-test-1"):
        assert private_value not in repr(summary)


@pytest.mark.parametrize(
    ("offset_hours", "scope", "utc_day"),
    [(2, "before_window", "2026-07-18"), (None, "unknown_time", None)],
)
def test_history_attribution_diagnostic_uses_utc_day_and_redacts_unknown_operation(
    offset_hours: int | None, scope: str, utc_day: str | None
) -> None:
    """Use UTC days and redact unknown operation names in the diagnostic.

    Given: A retained API row with an unknown operation and an offset or naive timestamp,
    When: The scan is evaluated and the diagnostic is rendered,
    Then: The report redacts private values and includes a UTC day only for the offset timestamp.
    """
    scan_input = _clean_four_order_scan_input()
    assert scan_input.history is not None
    *other_rows, retained = scan_input.history.unfiltered_rows
    local_time = (
        retained.occurred_at.replace(tzinfo=None)
        if offset_hours is None
        else retained.occurred_at.astimezone(timezone(timedelta(hours=offset_hours)))
    )
    amended = replace(
        retained,
        occurred_at=local_time,
        item=replace(
            retained.item,
            occurred_at=local_time,
            operation_type="private-operation-marker",
            ordered_by="API/private-test-key",
            transaction_id=None if offset_hours is None else retained.item.transaction_id,
            submit_id="" if offset_hours is None else "private-submit-marker",
        ),
    )
    clean = evaluate_walutomat_venue_scan(scan_input)
    refused = evaluate_walutomat_venue_scan(
        replace(scan_input, history=_window((*other_rows, amended)))
    )

    refused_summary = refused.to_public_log_summary()
    count = refused_summary["history_attribution_refusal_counts"]
    refusals = ["api_attributed_unknown_order_id"]
    if offset_hours is not None:
        refusals.append("foreign_or_unknown_submit_id_on_venue")
    assert count == [
        {
            "scope": scope,
            "operation_type": "UNKNOWN",
            "utc_day": utc_day,
            "refusals": refusals,
            "row_count": 1,
        }
    ]
    assert "unsupported_operation_type" in refused.refusals
    summary = verify_two_walutomat_venue_scans(clean, refused).to_public_log_summary()
    assert clean.to_public_log_summary()["history_attribution_refusal_counts"] == []
    assert summary["second_history_attribution_refusal_counts"] == count
    assert refused_summary["history_attribution_identifier_counts"] == {
        "distinct_transaction_ids": int(offset_hours is not None),
        "distinct_order_ids": 0,
        "distinct_submit_ids": int(offset_hours is not None),
        "missing_transaction_ids": int(offset_hours is None),
        "missing_order_ids": 1,
        "missing_submit_ids": int(offset_hours is None),
    }
    assert "private-operation-marker" not in repr(summary)
    assert "private-submit-marker" not in repr(summary)


def test_history_attribution_identifier_counts_distinguish_retained_trade_groups() -> None:
    """Count distinct identifiers when the grouped refusal counts agree.

    Given: Two scans of three retained rows with identical refusal groups but different IDs,
    When: Both scans are evaluated and the diagnostic summaries are rendered,
    Then: The distinct counts separate the scans without revealing identifiers or amounts.
    """
    scan_input = _clean_four_order_scan_input()
    assert scan_input.history is not None
    *unmodified, payin, pln_edge, eur_edge = scan_input.history.unfiltered_rows
    pre_window = pln_edge.occurred_at
    one_trade = ("private-transaction-one", "private-order-one", "private-submit-one")
    another_trade = ("private-transaction-two", "private-order-two", "private-submit-two")
    fee = _with_item(
        _fx_entry(431, pre_window, ("-0.10", "90.00"), one_trade[1], one_trade[2]),
        operation_type="COMMISSION",
    )
    fee = replace(fee, item=replace(fee.item, transaction_id=one_trade[0]))
    payin = replace(
        payin,
        item=replace(payin.item, operation_amount=Decimal("40.10"), balance_after=Decimal("90.10")),
    )
    eur_leg = _fx_entry(
        eur_edge.item.item_id, pre_window, ("50.00", "50.00"), one_trade[1], one_trade[2]
    )
    eur_leg = replace(eur_leg, item=replace(eur_leg.item, transaction_id=one_trade[0]))

    def history_with_pln_leg(attribution: tuple[str, str, str]) -> WalutomatHistoryWindowRead:
        """Keep the PLN leg at the retained edge, where the counter leg may be absent."""
        pln_leg = _pln_fx_leg(pln_edge.item.item_id, pre_window, ("-43.00", "215.00"), attribution)
        return _window((*unmodified, fee, payin, pln_leg, eur_leg))

    first = evaluate_walutomat_venue_scan(
        replace(scan_input, history=history_with_pln_leg(one_trade))
    )
    second = evaluate_walutomat_venue_scan(
        replace(scan_input, history=history_with_pln_leg(another_trade))
    )
    first_summary = first.to_public_log_summary()
    second_summary = second.to_public_log_summary()
    refusals = ("api_attributed_unknown_order_id", "foreign_or_unknown_submit_id_on_venue")
    assert first.refusals == second.refusals == refusals
    assert first.reads_complete and second.reads_complete
    assert (
        first_summary["history_attribution_refusal_counts"]
        == second_summary["history_attribution_refusal_counts"]
        == [
            {
                "scope": "before_window",
                "operation_type": operation,
                "utc_day": "2026-07-18",
                "refusals": list(refusals),
                "row_count": count,
            }
            for operation, count in (("COMMISSION", 1), ("MARKET_FX", 2))
        ]
    )
    for pass_summary, distinct_count in ((first_summary, 1), (second_summary, 2)):
        assert pass_summary["history_attribution_identifier_counts"] == {
            "distinct_transaction_ids": distinct_count,
            "distinct_order_ids": distinct_count,
            "distinct_submit_ids": distinct_count,
            "missing_transaction_ids": 0,
            "missing_order_ids": 0,
            "missing_submit_ids": 0,
        }
    verified = verify_two_walutomat_venue_scans(first, second)
    assert verified.verified_clean is False
    summary = verified.to_public_log_summary()
    assert summary["first_scan"] == first_summary
    assert (
        summary["second_history_attribution_identifier_counts"]
        == second_summary["history_attribution_identifier_counts"]
    )
    for private_value in (*one_trade, *another_trade, "-0.10", "40.10"):
        assert private_value not in repr(summary)


def test_date_from_and_unfiltered_row_content_mismatch_is_refused() -> None:
    """Verify Finding 1: row field differences or extra dateFrom rows above end refuse.

    Given: A scan where row ``470`` carries ``sub-refused-30`` in ``date_from_rows``
        while omitting it in ``unfiltered_rows`` (same item IDs), and a second
        case where ``date_from_rows`` carries an extra row ``520`` above ``end_item_id``,
    When: ``evaluate_walutomat_venue_scan`` evaluates each history read,
    Then: The content discrepancy refuses both ``history_gap_or_incomplete`` and
        ``refused_or_unsettled_submit_id_on_venue``, and the extra row above end
        refuses ``history_gap_or_incomplete``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    tampered_df_rows = tuple(
        (
            replace(row, item=replace(row.item, submit_id="sub-refused-30"))
            if row.item.item_id == 470
            else row
        )
        for row in base_input.history.date_from_rows
    )
    tampered = replace(
        base_input,
        history=replace(base_input.history, date_from_rows=tampered_df_rows),
    )
    report = evaluate_walutomat_venue_scan(tampered)
    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "history_gap_or_incomplete" in report.refusals
    assert "refused_or_unsettled_submit_id_on_venue" in report.refusals
    assert report.reads_complete is False

    timestamp_only_df_rows = tuple(
        (
            replace(
                row,
                occurred_at=row.occurred_at + timedelta(seconds=1),
                item=replace(row.item, occurred_at=row.occurred_at + timedelta(seconds=1)),
            )
            if row.item.item_id == 470
            else row
        )
        for row in base_input.history.date_from_rows
    )
    ts_mismatch_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=replace(base_input.history, date_from_rows=timestamp_only_df_rows),
        )
    )
    assert "history_gap_or_incomplete" in ts_mismatch_report.refusals

    unexpected_above_end = _fx_entry(
        520,
        datetime(2026, 11, 10, 12, 0, tzinfo=UTC),
        ("1.00", "140.80"),
        "ext-520",
        None,
    )
    extra_df = replace(
        base_input,
        history=replace(
            base_input.history,
            date_from_rows=(unexpected_above_end, *base_input.history.date_from_rows),
        ),
    )
    extra_report = evaluate_walutomat_venue_scan(extra_df)
    assert "history_gap_or_incomplete" in extra_report.refusals


def test_genesis_with_old_refused_command_and_pre_since_submit_id_echo_is_refused() -> None:
    """Verify Findings 2 & 7: pre-since refused commands and pre-since submitId echoes refuse.

    Given: A genesis-complete scan (preserving zero opening balance) with a local
        rejected command predating ``since`` whose ``submitId`` is echoed on a
        ``pre_since`` ``MARKET_FX`` row, plus a second case where an in-window
        refused command's ``submitId`` appears on a ``pre_since`` row,
    When: ``evaluate_walutomat_venue_scan`` evaluates both cases,
    Then: The first refuses both ``refused_command_older_than_scan_window`` and
        ``refused_or_unsettled_submit_id_on_venue``, and the second refuses
        ``refused_or_unsettled_submit_id_on_venue``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    old_refused = _refused_command(
        95,
        "rejected",
        "order_rejected",
        datetime(2026, 7, 18, 22, 0, tzinfo=UTC),
    )
    pre_since_echo = _fx_entry(
        418,
        datetime(2026, 7, 18, 23, 0, tzinfo=UTC),
        ("50.00", "50.00"),
        "ext-old-fx",
        "sub-refused-95",
    )
    unfiltered_with_old_fx = (*base_input.history.unfiltered_rows[:-1], pre_since_echo)
    false_clean_attempt = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (*base_input.population["commands"], old_refused),
        },
        history=_window(unfiltered_with_old_fx, reached_genesis=True),
    )
    report = evaluate_walutomat_venue_scan(false_clean_attempt)
    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "refused_command_older_than_scan_window" in report.refusals
    assert "refused_or_unsettled_submit_id_on_venue" in report.refusals

    in_window_cmd_on_old_row = _fx_entry(
        418,
        datetime(2026, 7, 18, 23, 0, tzinfo=UTC),
        ("50.00", "50.00"),
        "ext-old-fx-2",
        "sub-refused-30",
    )
    second_attempt = replace(
        base_input,
        history=_window(
            (*base_input.history.unfiltered_rows[:-1], in_window_cmd_on_old_row),
            reached_genesis=True,
        ),
    )
    second_report = evaluate_walutomat_venue_scan(second_attempt)
    assert second_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "refused_or_unsettled_submit_id_on_venue" in second_report.refusals


async def test_non_monotone_timestamp_adapter_read_passes_clean_in_true_descending_id_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Finding 3: adapter output with non-monotone (item_id, ts) folds cleanly at tip.

    Given: ``WalutomatExchangeClient.read_account_history_back_to`` paging a current
        tip ``500`` where ID ``420`` has ``ts < since`` between in-window IDs
        ``500`` and ``410``, followed by pre-since ID ``400`` (whose running
        ``balanceAfter`` chain ``100 -> 90 -> 60 -> 50`` holds only in true
        descending ID order ``500, 420, 410, 400``),
    When: The adapter output is evaluated twice through ``evaluate_walutomat_venue_scan``,
    Then: Both passes preserve ``500, 420, 410, 400``, fold the balance chain cleanly,
        and produce ``verified_clean=True``.
    """
    client = WalutomatExchangeClient()
    row_500 = {
        "historyItemId": 500,
        "ts": "2026-11-09T10:00:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "100.00 EUR",
        "currency": "EUR",
        "transactionId": "tx-500",
        "submitId": "sub-filled-1",
        "orderedBy": "API/key",
        "operationDetails": [{"key": "orderId", "value": "ord-1"}],
    }
    row_499_pln = {
        "historyItemId": 499,
        "ts": "2026-11-09T10:00:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "-43.00 PLN",
        "balanceAfter": "0.00 PLN",
        "currency": "PLN",
        "transactionId": "tx-500",
        "submitId": "sub-filled-1",
        "orderedBy": "API/key",
        "operationDetails": [{"key": "orderId", "value": "ord-1"}],
    }
    row_420_old = {
        "historyItemId": 420,
        "ts": "2026-07-18T23:59:59Z",
        "operationType": "PAYIN",
        "operationAmount": "30.00 EUR",
        "balanceAfter": "90.00 EUR",
        "currency": "EUR",
    }
    row_410_in_window = {
        "historyItemId": 410,
        "ts": "2026-07-19T00:05:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "60.00 EUR",
        "currency": "EUR",
    }
    row_400_old = {
        "historyItemId": 400,
        "ts": "2026-07-18T23:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "50.00 EUR",
        "balanceAfter": "50.00 EUR",
        "currency": "EUR",
    }
    row_399_pln_old = {
        "historyItemId": 399,
        "ts": "2026-07-18T22:50:00Z",
        "operationType": "PAYIN",
        "operationAmount": "43.00 PLN",
        "balanceAfter": "43.00 PLN",
        "currency": "PLN",
    }
    queue = [
        {"success": True, "result": [row_500, row_499_pln]},
        {"success": True, "result": [row_410_in_window]},
        {"success": True, "result": [row_500, row_499_pln]},
        {"success": True, "result": [row_420_old, row_410_in_window]},
        {"success": True, "result": [row_400_old, row_399_pln_old]},
    ]

    async def fake_get(url: str, headers: dict[str, str]) -> SimpleNamespace:
        assert url and headers["X-API-Key"] == "k"
        payload = queue.pop(0)
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: payload)

    monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=fake_get))
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda endpoint, body: {"X-API-Key": "k"})

    window = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, end_item_id=500, item_limit=2, max_pages=5
    )
    assert [row.item.item_id for row in window.unfiltered_rows] == [500, 499, 420, 410, 400, 399]
    population: SpotOwnedOrderPopulation = {
        "owned_order_ids": frozenset({"ord-1"}),
        "resolved_orders": ({"order_public_id": "order-pub-1", "exchange_order_id": "ord-1"},),
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (_settled_command(1),),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }
    tip_500 = _tip(window.unfiltered_rows[0].item)
    scan_input = WalutomatVenueScanInput(
        wallet_public_id="wallet-test-1",
        credential_public_id="cred-test-1",
        credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
        credential_type="rsa_pem",
        mode="live",
        population=population,
        tip_before=tip_500,
        tip_after=tip_500,
        venue_balances={"EUR": _bal("100.00"), "PLN": _bal("0.00")},
        active_orders=(),
        history=window,
    )
    first = evaluate_walutomat_venue_scan(scan_input)
    second = evaluate_walutomat_venue_scan(scan_input)
    verified = verify_two_walutomat_venue_scans(first, second)
    assert first.verdict == WALUTOMAT_CLEAN_VERDICT
    assert verified.verified_clean is True


def test_missing_touched_currency_balance_and_reserved_funds_without_orders_refuse() -> None:
    """Verify Finding 4: omitted currency balance, negative prior, and reserved funds refuse.

    Given: Scans where (a) ``PLN`` is absent from ``venue_balances`` while a ``PLN``
        payout ends at ``balanceAfter=0``, (b) a row implies a negative prior cash
        balance, (c) ``EUR`` has ``total=10, available=6, reserved=4`` with no active
        orders, and (d) ``available + reserved != total``,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Missing ``PLN`` and negative prior refuse ``history_balance_chain_mismatch``,
        unexplained reservation refuses ``reserved_funds_present``, and mismatched
        split refuses ``balance_split_inconsistent``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    usd_payout = _with_item(
        _fx_entry(
            475,
            datetime(2026, 10, 21, 9, 0, tzinfo=UTC),
            ("-100.00", "0.00"),
            None,
            None,
        ),
        operation_type="PAYOUT",
        currency="USD",
    )
    usd_pre_since = _with_item(
        _fx_entry(
            415,
            datetime(2026, 7, 18, 22, 0, tzinfo=UTC),
            ("100.00", "100.00"),
            None,
            None,
        ),
        operation_type="PAYIN",
        currency="USD",
    )
    rows_with_usd_unlinked = (
        *base_input.history.unfiltered_rows[:4],
        usd_payout,
        *base_input.history.unfiltered_rows[4:],
    )
    unlinked_usd_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "USD": _bal("0.00")},
            history=_window(rows_with_usd_unlinked),
        )
    )
    assert "history_gap_or_incomplete" in unlinked_usd_report.refusals

    rows_with_usd = (*rows_with_usd_unlinked, usd_pre_since)
    missing_usd_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00")},
            history=_window(rows_with_usd),
        )
    )
    assert missing_usd_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "history_balance_chain_mismatch" in missing_usd_report.refusals

    explicit_usd_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "USD": _bal("0.00")},
            history=_window(rows_with_usd),
        )
    )
    assert explicit_usd_report.verdict == WALUTOMAT_CLEAN_VERDICT

    negative_prior_row = _with_item(
        _fx_entry(418, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("80.00", "50.00"), None, None),
        operation_type="PAYIN",
    )
    neg_prior_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window((*base_input.history.unfiltered_rows[:-1], negative_prior_row)),
        )
    )
    assert "history_balance_chain_mismatch" in neg_prior_report.refusals

    reserved_no_orders = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={
                "EUR": _bal("139.80"),
                "PLN": _bal("0.00"),
                "CHF": _bal("10.00", available="6.00", reserved="4.00"),
            },
            active_orders=(),
        )
    )
    assert reserved_no_orders.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "reserved_funds_present" in reserved_no_orders.refusals

    bad_split = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={
                "EUR": _bal("139.80", available="100.00", reserved="10.00"),
                "PLN": _bal("0.00"),
            },
        )
    )
    assert "balance_split_inconsistent" in bad_split.refusals
    assert bad_split.reads_complete is False


def test_pre_since_boundary_row_mutation_changes_scan_digest() -> None:
    """Verify Finding 5: mutating a pre-since boundary row changes ``scan_digest``.

    Given: Two non-genesis clean scans differing only in ``operation_amount`` on
        pre-since boundary row ``420`` (``50.00`` vs ``30.00``, both keeping
        ``balance_after=50.00``),
    When: Both scans are evaluated and compared via ``verify_two_walutomat_venue_scans``,
    Then: Both scans are individually valid, their ``scan_digest`` values differ,
        and ``repeat_digest_matched`` / ``verified_clean`` are ``False``.
    """
    first_input = _clean_four_order_scan_input()
    assert first_input.history is not None
    altered_boundary = _with_item(
        _fx_entry(418, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("30.00", "50.00"), None, None),
        operation_type="PAYIN",
    )
    second_input = replace(
        first_input,
        history=_window((*first_input.history.unfiltered_rows[:-1], altered_boundary)),
    )
    first = evaluate_walutomat_venue_scan(first_input)
    second = evaluate_walutomat_venue_scan(second_input)
    verified = verify_two_walutomat_venue_scans(first, second)

    assert first.verdict == WALUTOMAT_CLEAN_VERDICT
    assert second.verdict == WALUTOMAT_CLEAN_VERDICT
    assert first.scan_digest != second.scan_digest
    assert verified.repeat_digest_matched is False
    assert verified.verified_clean is False


def test_high_precision_balances_do_not_collide_under_narrow_ambient_context() -> None:
    """Verify Finding 9: 29-digit balances keep distinct digests and out-of-range decimals refuse.

    Given: Untouched ``CHF`` balances ``10000000000000000000000000000`` and
        ``10000000000000000000000000001`` evaluated under an ambient 5-digit
        ``decimal`` context, plus an out-of-bounds 40-digit balance,
    When: ``evaluate_walutomat_venue_scan`` evaluates each scan,
    Then: The 29-digit balances both pass cleanly with distinct digests, while
        the 40-digit balance refuses ``malformed_venue_payload``.
    """
    base_input = _clean_four_order_scan_input()
    with localcontext(Context(prec=5)):
        chf_low = evaluate_walutomat_venue_scan(
            replace(
                base_input,
                venue_balances={
                    "EUR": _bal("139.80"),
                    "PLN": _bal("0.00"),
                    "CHF": _bal("10000000000000000000000000000"),
                },
            )
        )
        chf_high = evaluate_walutomat_venue_scan(
            replace(
                base_input,
                venue_balances={
                    "EUR": _bal("139.80"),
                    "PLN": _bal("0.00"),
                    "CHF": _bal("10000000000000000000000000001"),
                },
            )
        )
        scientific_hundred = evaluate_walutomat_venue_scan(
            replace(
                base_input,
                venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "CHF": _bal("1E+2")},
            )
        )
        fixed_hundred = evaluate_walutomat_venue_scan(
            replace(
                base_input,
                venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "CHF": _bal("100.00")},
            )
        )
    assert chf_low.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_high.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_low.scan_digest != chf_high.scan_digest
    assert verify_two_walutomat_venue_scans(chf_low, chf_high).repeat_digest_matched is False
    assert scientific_hundred.scan_digest == fixed_hundred.scan_digest

    forty_digits = "1" + ("0" * 39)
    oversized = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "CHF": _bal(forty_digits)},
        )
    )
    assert oversized.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "malformed_venue_payload" in oversized.refusals


def test_candidate_versions_events_audit_and_scope_bind_into_digest() -> None:
    """Verify Finding 10: candidate event/version/audit mutations change digest and bad scope fails.

    Given: Two clean scans differing only in a refused command's ``audit.last_error``
        or ``venue_events[0].received_at``, plus variants with off-wallet command
        scope and naive candidate timestamps,
    When: ``evaluate_walutomat_venue_scan`` evaluates each variant,
    Then: Every candidate fact mutation changes ``scan_digest``, off-scope commands
        refuse ``order_lineage_incomplete``, and naive candidate timestamps refuse
        ``malformed_venue_payload``.
    """
    base_input = _clean_four_order_scan_input()
    baseline = evaluate_walutomat_venue_scan(base_input)

    cmd_30 = base_input.population["commands"][5]
    assert cmd_30["candidate"] is not None
    altered_cand: SpotNeverSubmittedCandidate = {
        **cmd_30["candidate"],
        "audit": {**cmd_30["candidate"]["audit"], "last_error": "order_rejected_v2"},
    }
    altered_cmd: SpotOwnedSubmitCommandRow = {**cmd_30, "candidate": altered_cand}
    altered_pop: SpotOwnedOrderPopulation = {
        **base_input.population,
        "commands": (
            *base_input.population["commands"][:5],
            altered_cmd,
            base_input.population["commands"][6],
        ),
    }
    mutated = evaluate_walutomat_venue_scan(replace(base_input, population=altered_pop))
    assert mutated.verdict == WALUTOMAT_CLEAN_VERDICT
    assert mutated.scan_digest != baseline.scan_digest

    off_wallet_cmd: SpotOwnedSubmitCommandRow = {
        **base_input.population["commands"][0],
        "wallet_public_id": "other-wallet",
    }
    off_scope_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            population={
                **base_input.population,
                "commands": (off_wallet_cmd, *base_input.population["commands"][1:]),
            },
        )
    )
    assert "order_lineage_incomplete" in off_scope_report.refusals

    naive_acked_cmd: SpotOwnedSubmitCommandRow = {
        **base_input.population["commands"][0],
        "acked_at": datetime(2026, 9, 1, 10, 0),
    }
    naive_acked_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            population={
                **base_input.population,
                "commands": (naive_acked_cmd, *base_input.population["commands"][1:]),
            },
        )
    )
    assert "malformed_venue_payload" in naive_acked_report.refusals

    naive_cand: SpotNeverSubmittedCandidate = {
        **cmd_30["candidate"],
        "audit": {**cmd_30["candidate"]["audit"], "created_at": datetime(2026, 7, 26, 15, 1)},
    }
    naive_cand_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            population={
                **base_input.population,
                "commands": (
                    *base_input.population["commands"][:5],
                    {**cmd_30, "candidate": naive_cand},
                    base_input.population["commands"][6],
                ),
            },
        )
    )
    assert "malformed_venue_payload" in naive_cand_report.refusals


def test_foreign_order_reusing_known_settled_submit_id_is_refused() -> None:
    """Verify a foreign order carrying one of our settled submitIds refuses.

    Given: The clean 4-order fixture modified so ``ext-web-1`` echoes
        ``sub-filled-1`` (which belongs exclusively to ``ord-1``),
    When: ``evaluate_walutomat_venue_scan`` evaluates the scan,
    Then: It refuses ``foreign_or_unknown_submit_id_on_venue`` and flags
        ``website_or_external_trades_carry_submit_id=True``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    hijacked_rows = tuple(
        (
            replace(row, item=replace(row.item, submit_id="sub-filled-1"))
            if row.item.item_id == 470
            else row
        )
        for row in base_input.history.unfiltered_rows
    )
    hijacked = replace(base_input, history=_window(hijacked_rows))
    report = evaluate_walutomat_venue_scan(hijacked)

    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "foreign_or_unknown_submit_id_on_venue" in report.refusals
    assert report.website_or_external_trades_carry_submit_id is True


def test_untouched_currency_balance_and_credential_revision_bind_into_digest() -> None:
    """Verify untouched CHF 10 vs 20, key revision, or missing key binds/refuses.

    Given: Two clean scans differing only in an untouched ``CHF`` balance
        (``10`` vs ``20``), a rotated credential timestamp, and a missing revision,
    When: Both scans are evaluated and compared,
    Then: Untouched balance or key-revision differences produce distinct
        ``scan_digest`` values, and missing revision refuses.
    """
    base_input = _clean_four_order_scan_input()
    chf_ten = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "CHF": _bal("10.00")},
        )
    )
    chf_twenty = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("0.00"), "CHF": _bal("20.00")},
        )
    )
    verified = verify_two_walutomat_venue_scans(chf_ten, chf_twenty)

    assert chf_ten.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_twenty.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_ten.scan_digest != chf_twenty.scan_digest
    assert verified.repeat_digest_matched is False
    assert verified.verified_clean is False

    rotated_key = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            credential_revision_timestamp=datetime(2026, 8, 1, 0, 0, tzinfo=UTC),
        )
    )
    assert rotated_key.scan_digest != chf_ten.scan_digest

    missing_key = evaluate_walutomat_venue_scan(
        replace(base_input, credential_public_id=None, credential_revision_timestamp=None)
    )
    assert "credential_revision_unavailable" in missing_key.refusals
    assert missing_key.reads_complete is False


def test_nan_in_oldest_row_and_malformed_payloads_fail_closed() -> None:
    """Verify NaN, oversized exponents, and malformed fields fail closed.

    Given: Scans with ``Decimal('NaN')`` on the oldest pre-since row, oversized
        exponents, invalid balance currencies, blank wallet IDs, naive timestamps,
        and duplicate active order IDs,
    When: ``evaluate_walutomat_venue_scan`` and ``_step_balances_backwards`` run,
    Then: Every malformed input refuses ``malformed_venue_payload`` and
        ``_step_balances_backwards`` returns ``False``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    oldest = base_input.history.unfiltered_rows[-1]
    nan_oldest = replace(oldest, item=replace(oldest.item, operation_amount=Decimal("NaN")))
    nan_input = replace(
        base_input,
        history=_window((*base_input.history.unfiltered_rows[:-1], nan_oldest)),
    )
    nan_report = evaluate_walutomat_venue_scan(nan_input)
    assert nan_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "malformed_venue_payload" in nan_report.refusals
    assert nan_report.reads_complete is False

    _, step_ok = _step_balances_backwards((nan_oldest,), {"EUR": Decimal("50.00")})
    assert step_ok is False
    _, bad_start_ok = _step_balances_backwards((oldest,), {"EUR": Decimal("-1.00")})
    assert bad_start_ok is False

    max_supported = Decimal("9" * 38)
    overflow_prior_row = replace(
        oldest,
        item=replace(
            oldest.item,
            balance_after=max_supported,
            operation_amount=Decimal("-1"),
        ),
    )
    _, prior_ok = _step_balances_backwards((overflow_prior_row,), {"EUR": max_supported})
    assert prior_ok is False

    bad_wallet = evaluate_walutomat_venue_scan(replace(base_input, wallet_public_id=" "))
    assert "malformed_venue_payload" in bad_wallet.refusals

    bad_balance_ccy = evaluate_walutomat_venue_scan(
        replace(base_input, venue_balances={"eur": _bal("139.80")})
    )
    assert "malformed_venue_payload" in bad_balance_ccy.refusals

    ts = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    dup_active = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            active_orders=(
                WalutomatActiveOrderEntry(order_id="dup-1", submit_id=None, submit_ts=ts),
                WalutomatActiveOrderEntry(order_id="dup-1", submit_id=None, submit_ts=ts),
            ),
        )
    )
    assert "malformed_venue_payload" in dup_active.refusals

    naive_since = evaluate_walutomat_venue_scan(
        replace(base_input, since=datetime(2026, 7, 19, 0, 0))
    )
    assert "malformed_venue_payload" in naive_since.refusals


def test_pinned_end_behind_tip_refuses_clean_and_detects_refused_submit_id_in_newer_rows() -> None:
    """Verify historical cutoffs behind tip refuse clean and inspect newer rows.

    Given: A scan pinned to ``end_item_id=500`` after item ``510`` arrived, first
        as an external PAYIN and second echoing ``sub-refused-30``, plus a broken
        ``newer_rows`` balance link,
    When: ``evaluate_walutomat_venue_scan`` evaluates each case,
    Then: Pinned cutoffs refuse ``pinned_end_behind_history_tip`` with
        ``is_current_tip=False``, refused submitIds in ``newer_rows`` refuse
        ``refused_or_unsettled_submit_id_on_venue``, and broken newer balances
        refuse ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    newer_payin = _with_item(
        _fx_entry(510, datetime(2026, 11, 10, 10, 0, tzinfo=UTC), ("5.00", "144.80"), None, None),
        operation_type="PAYIN",
    )
    tip_510 = _tip(newer_payin.item)
    behind_tip = replace(
        base_input,
        tip_before=tip_510,
        tip_after=tip_510,
        venue_balances={"EUR": _bal("144.80"), "PLN": _bal("0.00")},
        history=_window((newer_payin, *base_input.history.unfiltered_rows), end_item_id=500),
    )
    report = evaluate_walutomat_venue_scan(behind_tip)
    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert report.is_current_tip is False
    assert report.valid_through_item_id == 500
    assert "pinned_end_behind_history_tip" in report.refusals
    assert verify_two_walutomat_venue_scans(report, report).verified_clean is False

    newer_refused = _fx_entry(
        510,
        datetime(2026, 11, 10, 10, 0, tzinfo=UTC),
        ("5.00", "144.80"),
        "ext-late-order",
        "sub-refused-30",
    )
    tip_510_refused = _tip(newer_refused.item)
    late_refused_report = evaluate_walutomat_venue_scan(
        replace(
            behind_tip,
            tip_before=tip_510_refused,
            tip_after=tip_510_refused,
            history=_window((newer_refused, *base_input.history.unfiltered_rows), end_item_id=500),
        )
    )
    assert "refused_or_unsettled_submit_id_on_venue" in late_refused_report.refusals
    assert late_refused_report.to_public_log_summary()["history_attribution_refusal_counts"] == [
        {
            "scope": "newer_than_tip",
            "operation_type": "MARKET_FX",
            "utc_day": "2026-11-10",
            "refusals": [
                "api_attributed_unknown_order_id",
                "foreign_or_unknown_submit_id_on_venue",
            ],
            "row_count": 1,
        }
    ]

    broken_newer = evaluate_walutomat_venue_scan(
        replace(behind_tip, venue_balances={"EUR": _bal("999.00")})
    )
    assert "history_balance_chain_mismatch" in broken_newer.refusals


def test_genesis_window_including_short_page_with_pre_since_rows_enforces_zero_seed() -> None:
    """Verify genesis-reaching scans (with or without pre-since rows) fold to zero.

    Given: A scan with ``reached_genesis=True`` and ``pre_since`` rows present,
    When: Evaluated once with exact zero-seed balances and once where the oldest
        pre-since row leaves a non-zero prior balance,
    Then: Zero-seed genesis passes while a non-zero prior balance refuses
        ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    genesis_with_pre_since = replace(
        base_input,
        history=_window(base_input.history.unfiltered_rows, reached_genesis=True),
    )
    assert evaluate_walutomat_venue_scan(genesis_with_pre_since).verdict == WALUTOMAT_CLEAN_VERDICT

    nonzero_prior_pre_since = _with_item(
        _fx_entry(418, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("30.00", "50.00"), None, None),
        operation_type="PAYIN",
    )
    bad_short_genesis = replace(
        genesis_with_pre_since,
        history=_window(
            (*base_input.history.unfiltered_rows[:-1], nonzero_prior_pre_since),
            reached_genesis=True,
        ),
    )
    bad_report = evaluate_walutomat_venue_scan(bad_short_genesis)
    assert bad_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "history_balance_chain_mismatch" in bad_report.refusals


def test_control_calibration_refuses_missing_duplicate_or_mismatched_submit_id() -> None:
    """Verify control refuses missing, duplicate, blank, or mismatched submitId echoes.

    Given: Variants breaking owned-order calibration (empty owned set, two
        commands on one order, two orders sharing one submitId, blank settled
        client_order_id, wrong submitId echo, and missing order rows),
    When: ``evaluate_walutomat_venue_scan`` runs on each variant,
    Then: Every variant refuses ``control_submit_id_echo_unproven``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    empty_owned = replace(
        base_input,
        population={
            **base_input.population,
            "owned_order_ids": frozenset(),
            "resolved_orders": (),
            "commands": (),
        },
    )
    assert "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(empty_owned).refusals

    duplicate_cmd_for_ord1: SpotOwnedSubmitCommandRow = {
        **_settled_command(1),
        "public_id": "cmd-settled-1-dup",
        "row_id": 99,
    }
    dup_cmd_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (*base_input.population["commands"], duplicate_cmd_for_ord1),
        },
    )
    assert (
        "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(dup_cmd_input).refusals
    )

    shared_submit_cmd2 = _settled_command(2, client_order_id="sub-filled-1")
    shared_submit_cmd3 = _settled_command(3, client_order_id="sub-filled-1")
    shared_submit_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (
                base_input.population["commands"][0],
                shared_submit_cmd2,
                shared_submit_cmd3,
                *base_input.population["commands"][3:],
            ),
        },
    )
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(shared_submit_input).refusals
    )

    blank_settled_cid_cmd = _settled_command(1, client_order_id="")
    blank_cid_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (blank_settled_cid_cmd, *base_input.population["commands"][1:]),
        },
    )
    assert (
        "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(blank_cid_input).refusals
    )
    uncalibrated_ord1 = evaluate_walutomat_venue_scan(
        replace(
            blank_cid_input,
            history=_window(
                tuple(
                    (
                        replace(row, item=replace(row.item, submit_id=None))
                        if row.item.order_id == "ord-1"
                        else row
                    )
                    for row in base_input.history.unfiltered_rows
                )
            ),
        )
    )
    assert "control_submit_id_echo_unproven" in uncalibrated_ord1.refusals

    wrong_echo_rows = (
        replace(
            base_input.history.unfiltered_rows[0],
            item=replace(base_input.history.unfiltered_rows[0].item, submit_id="sub-filled-1"),
        ),
        *base_input.history.unfiltered_rows[1:],
    )
    wrong_echo_tip = _tip(wrong_echo_rows[0].item)
    wrong_echo_input = replace(
        base_input,
        tip_before=wrong_echo_tip,
        tip_after=wrong_echo_tip,
        history=_window(wrong_echo_rows),
    )
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(wrong_echo_input).refusals
    )

    missing_order_rows = tuple(
        row for row in base_input.history.unfiltered_rows if row.item.order_id != "ord-3"
    )
    missing_order_input = replace(base_input, history=_window(missing_order_rows))
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(missing_order_input).refusals
    )


def test_submit_id_and_order_id_refusals_on_history_rows_and_active_orders() -> None:
    """Verify refused/foreign submitIds, missing/unknown orderIds, and active orders refuse.

    Given: A scan containing a website trade with an unexpected submitId, a row
        echoing a refused submitId, missing orderIds on MARKET_FX and COMMISSION,
        an orphan COMMISSION orderId, a truncated pre-since COMMISSION, blocked
        and owned PAYIN orderIds, an OTHER operation, and active orders,
    When: ``evaluate_walutomat_venue_scan`` runs,
    Then: Every corresponding named refusal is reported and
        ``website_or_external_trades_carry_submit_id`` is True.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    ts = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    old_ts = datetime(2026, 7, 18, 22, 0, tzinfo=UTC)
    extra_rows = (
        _with_item(
            _fx_entry(600, ts, ("0.00", "139.80"), "ext-web-submit", "web-generated-submit-id"),
            ordered_by="",
        ),
        _with_item(
            _fx_entry(599, ts, ("0.00", "139.80"), "ext-refused-hit", "sub-refused-30"),
            ordered_by="API/key",
            correcting_entry=True,
        ),
        _fx_entry(598, ts, ("0.00", "139.80"), None, None),
        _with_item(
            _fx_entry(597, ts, ("0.00", "139.80"), "", None),
            operation_type="COMMISSION",
        ),
        _with_item(
            _fx_entry(596, ts, ("0.00", "139.80"), "orphan-fee-order", None),
            operation_type="COMMISSION",
        ),
        _with_item(
            _fx_entry(595, ts, ("0.00", "139.80"), "blocked-ord-1", None),
            operation_type="PAYIN",
        ),
        _with_item(
            _fx_entry(594, ts, ("0.00", "139.80"), "ord-1", None),
            operation_type="PAYIN",
        ),
        _with_item(
            _fx_entry(593, ts, ("0.00", "139.80"), None, None),
            operation_type="OTHER",
        ),
    )
    tail_old_commission = _with_item(
        _fx_entry(410, old_ts, ("0.00", "0.00"), "pre-since-split-order", None),
        operation_type="COMMISSION",
    )
    active_orders = (
        WalutomatActiveOrderEntry(
            order_id="blocked-ord-1",
            submit_id="sub-refused-40",
            submit_ts=ts,
        ),
        WalutomatActiveOrderEntry(
            order_id="ord-1",
            submit_id="sub-filled-1",
            submit_ts=ts,
        ),
        WalutomatActiveOrderEntry(
            order_id="ext-open-no-submit",
            submit_id=None,
            submit_ts=ts,
        ),
    )
    tip_600 = _tip(extra_rows[0].item)
    noisy_input = replace(
        base_input,
        tip_before=tip_600,
        tip_after=tip_600,
        population={
            **base_input.population,
            "blocked_order_ids": frozenset({"blocked-ord-1"}),
            "unresolved_lineage": (
                {
                    "order_public_id": "ord-bad",
                    "instrument_public_id": "inst-bad",
                    "exchange_order_id": "blocked-ord-1",
                    "fact": "instrument_absent",
                },
            ),
        },
        active_orders=active_orders,
        history=_window(
            (*extra_rows, *base_input.history.unfiltered_rows, tail_old_commission),
            end_item_id=600,
        ),
    )
    report = evaluate_walutomat_venue_scan(noisy_input)

    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert report.website_or_external_trades_carry_submit_id is True
    assert report.external_rows_with_submit_id_count == 3
    expected = {
        "api_attributed_unknown_order_id",
        "blocked_order_id_on_venue",
        "commission_missing_order_id",
        "commission_unknown_order_id",
        "correcting_entry_present",
        "foreign_or_unknown_submit_id_on_venue",
        "market_fx_missing_order_id",
        "non_trade_row_carries_order_id",
        "open_orders_present",
        "order_lineage_incomplete",
        "refused_or_unsettled_submit_id_on_venue",
        "unknown_active_order_id",
        "unsupported_operation_type",
    }
    assert expected.issubset(set(report.refusals))


def test_refused_command_age_and_missing_evidence_refusals() -> None:
    """Verify refused-command age checks, unexplained commands, and degraded reads refuse.

    Given: Scans with unavailable history/balances/active-orders, an unexplained
        command lacking a candidate or submitId, a refused command older than
        ``since``, a refused command newer than the history tip, and empty history,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Each expected refusal is emitted deterministically.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    tip_501 = _tip(
        replace(base_input.history.unfiltered_rows[0].item, item_id=501),
    )
    degraded = replace(
        base_input,
        tip_before=base_input.tip_before,
        tip_after=tip_501,
        venue_balances=None,
        active_orders=None,
        history=None,
    )
    degraded_report = evaluate_walutomat_venue_scan(degraded)
    assert {
        "active_orders_incomplete",
        "history_gap_or_incomplete",
        "refused_command_newer_than_history_tip",
        "venue_balances_unavailable",
        "venue_history_advanced",
    }.issubset(set(degraded_report.refusals))

    no_refused_degraded = replace(
        degraded,
        population={
            **base_input.population,
            "commands": base_input.population["commands"][:4],
        },
    )
    no_refused_report = evaluate_walutomat_venue_scan(no_refused_degraded)
    assert "refused_command_newer_than_history_tip" not in no_refused_report.refusals

    unexplained: SpotOwnedSubmitCommandRow = {
        **_refused_command(
            90,
            "dispatched",
            "order_rejected",
            datetime(2026, 8, 10, 12, 0, tzinfo=UTC),
        ),
        "client_order_id": "   ",
        "venue_client_id": "   ",
        "candidate": None,
    }
    too_old = _refused_command(
        91,
        "rejected",
        "order_rejected",
        datetime(2026, 7, 1, 12, 0, tzinfo=UTC),
    )
    too_new = _refused_command(
        92,
        "rejected",
        "order_rejected",
        datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
    )
    aged_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (*base_input.population["commands"], unexplained, too_old, too_new),
        },
    )
    aged_report = evaluate_walutomat_venue_scan(aged_input)
    assert {
        "refused_command_newer_than_history_tip",
        "refused_command_older_than_scan_window",
        "unexplained_command_present",
        "unsettled_command_missing_submit_id",
    }.issubset(set(aged_report.refusals))

    empty_rows_input = replace(
        base_input,
        tip_before=None,
        tip_after=None,
        history=WalutomatHistoryWindowRead(
            unfiltered_rows=(),
            date_from_rows=(),
            end_item_id=None,
            end_item_found=True,
            reached_before_since=False,
            reached_genesis=True,
            pages_read=1,
            date_from_complete=True,
        ),
    )
    empty_rows_report = evaluate_walutomat_venue_scan(empty_rows_input)
    assert "refused_command_newer_than_history_tip" in empty_rows_report.refusals


def test_history_structure_and_balance_chain_edge_cases() -> None:
    """Verify malformed history segments, incomplete dateFrom, and broken balance chains refuse.

    Given: History windows with incomplete dateFrom, unreached bounds, non-empty
        rows when tip_after is None, tip mismatch, non-decreasing item IDs, None
        end_item_id, missing end row, wrong reached_before_since flag, and mid-chain
        balance mismatch,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Malformed structures refuse ``history_gap_or_incomplete`` and broken
        balances refuse ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    df_incomplete = replace(
        base_input,
        history=replace(base_input.history, date_from_complete=False),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(df_incomplete).refusals

    unreached = replace(
        base_input,
        history=replace(base_input.history, reached_before_since=False, reached_genesis=False),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(unreached).refusals

    tip_none_with_rows = replace(base_input, tip_before=None, tip_after=None)
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(tip_none_with_rows).refusals

    tip_999 = _tip(replace(base_input.history.unfiltered_rows[0].item, item_id=999))
    tip_mismatch = replace(base_input, tip_before=tip_999, tip_after=tip_999)
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(tip_mismatch).refusals

    regressed_rows = (
        base_input.history.unfiltered_rows[1],
        base_input.history.unfiltered_rows[0],
        *base_input.history.unfiltered_rows[2:],
    )
    tip_490 = _tip(regressed_rows[0].item)
    regressed = replace(
        base_input,
        tip_before=tip_490,
        tip_after=tip_490,
        history=_window(regressed_rows, end_item_id=490),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(regressed).refusals

    end_none = replace(
        base_input,
        history=replace(base_input.history, end_item_id=None),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(end_none).refusals

    missing_pinned_end = replace(
        base_input,
        history=replace(base_input.history, end_item_id=495),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(missing_pinned_end).refusals

    wrong_before_since_flag = replace(
        base_input,
        history=replace(base_input.history, reached_before_since=False, reached_genesis=True),
    )
    assert (
        "history_gap_or_incomplete"
        in evaluate_walutomat_venue_scan(wrong_before_since_flag).refusals
    )

    tip_499 = _tip(replace(base_input.history.unfiltered_rows[0].item, item_id=499))
    tip_advanced_but_structure_ok = replace(base_input, tip_before=tip_499)
    assert (
        "venue_history_advanced"
        in evaluate_walutomat_venue_scan(tip_advanced_but_structure_ok).refusals
    )

    broken_balance = replace(base_input, venue_balances={"EUR": _bal("999.99")})
    broken_report = evaluate_walutomat_venue_scan(broken_balance)
    assert "history_balance_chain_mismatch" in broken_report.refusals
    verified_refused = verify_two_walutomat_venue_scans(broken_report, broken_report)
    assert verified_refused.repeat_digest_matched is True
    assert verified_refused.both_passes_complete is True
    assert verified_refused.verified_clean is False


def test_bracketing_tip_payload_mismatches_and_extra_records_refuse() -> None:
    """Bracketing tip items must match row 0 on all typed fields and hold one item.

    Given: The clean 4-order fixture with (a) ``tip_after`` returning the same ID
        ``500`` with ``correcting_entry=True`` and ``submit_id='sub-refused-30'``,
        (b) ``tip_before`` differing in ``reached_genesis``, (c) multi-item or
        mismatched-ID ``tip_after``, and (d) ``tip_read_failed=True``,
    When: ``evaluate_walutomat_venue_scan`` and ``verify_two_walutomat_venue_scans`` run,
    Then: Every variant refuses with ``reads_complete=False`` and ``verified_clean=False``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    clean_first = evaluate_walutomat_venue_scan(base_input)
    assert clean_first.verdict == WALUTOMAT_CLEAN_VERDICT

    head_item = base_input.history.unfiltered_rows[0].item
    tampered_tip_item = replace(
        head_item,
        correcting_entry=True,
        submit_id="sub-refused-30",
    )
    external_tip_item = replace(
        tampered_tip_item,
        order_id="ext-tip-ord",
    )
    tampered_second = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            tip_before=_tip(tampered_tip_item),
            tip_after=_tip(external_tip_item),
        )
    )
    verified = verify_two_walutomat_venue_scans(clean_first, tampered_second)
    assert tampered_second.verdict == WALUTOMAT_REFUSED_VERDICT
    assert tampered_second.reads_complete is False
    assert tampered_second.is_current_tip is False
    assert {
        "correcting_entry_present",
        "foreign_or_unknown_submit_id_on_venue",
        "history_gap_or_incomplete",
        "refused_or_unsettled_submit_id_on_venue",
    }.issubset(set(tampered_second.refusals))
    assert verified.repeat_digest_matched is False
    assert verified.both_passes_complete is False
    assert verified.verified_clean is False
    assert tampered_second.to_public_log_summary()["history_attribution_refusal_counts"] == [
        {
            "scope": "tip_only",
            "operation_type": "COMMISSION",
            "utc_day": None,
            "refusals": ["foreign_or_unknown_submit_id_on_venue"],
            "row_count": 2,
        }
    ]

    genesis_mismatch = evaluate_walutomat_venue_scan(
        replace(base_input, tip_before=_tip(head_item, reached_genesis=True))
    )
    assert "history_gap_or_incomplete" in genesis_mismatch.refusals

    two_item_tip = VenueAccountHistoryTip(
        item_id=500,
        items=(head_item, base_input.history.unfiltered_rows[1].item),
        reached_genesis=False,
    )
    extra_tip_report = evaluate_walutomat_venue_scan(replace(base_input, tip_after=two_item_tip))
    assert "malformed_venue_payload" in extra_tip_report.refusals
    assert "history_gap_or_incomplete" in extra_tip_report.refusals

    failed_tip_report = evaluate_walutomat_venue_scan(replace(base_input, tip_read_failed=True))
    assert "history_gap_or_incomplete" in failed_tip_report.refusals
    assert failed_tip_report.reads_complete is False


def test_market_fx_transaction_id_missing_or_contradictory_attribution_refuses() -> None:
    """MARKET_FX rows require usable transaction_id and coherent two-leg attribution.

    Given: The clean 4-order fixture at genesis with (a) external row ``470``
        sharing ``tx-490`` with owned row ``490``, (b) missing ``transaction_id``
        on ``490``, (c) duplicate currency or same-sign or ``NaN`` two-leg ``tx-490``,
        and (d) a valid opposite-signed ``EUR``/``PLN`` two-leg fill on ``ord-4``,
    When: ``evaluate_walutomat_venue_scan`` evaluates each case,
    Then: Missing IDs refuse ``market_fx_missing_transaction_id``, contradictions
        refuse ``market_fx_transaction_inconsistent``, and the valid two-leg fill
        verifies clean.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    rows = base_input.history.unfiltered_rows

    colliding_rows = tuple(
        (
            replace(row, item=replace(row.item, transaction_id="tx-490"))
            if row.item.item_id == 470
            else row
        )
        for row in rows
    )
    colliding = evaluate_walutomat_venue_scan(
        replace(base_input, history=_window(colliding_rows, reached_genesis=True))
    )
    assert colliding.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "market_fx_transaction_inconsistent" in colliding.refusals
    assert verify_two_walutomat_venue_scans(colliding, colliding).verified_clean is False

    missing_tx_rows = tuple(
        (
            replace(row, item=replace(row.item, transaction_id=None))
            if row.item.item_id == 490
            else row
        )
        for row in rows
    )
    missing_tx = evaluate_walutomat_venue_scan(
        replace(base_input, history=_window(missing_tx_rows, reached_genesis=True))
    )
    assert "market_fx_missing_transaction_id" in missing_tx.refusals

    same_sign_rows = tuple(
        (
            replace(
                row,
                item=replace(
                    row.item,
                    operation_amount=Decimal("43.00"),
                    balance_after=Decimal("86.00"),
                ),
            )
            if row.item.item_id == 489
            else row
        )
        for row in rows
    )
    same_sign = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            venue_balances={"EUR": _bal("139.80"), "PLN": _bal("86.00")},
            history=_window(same_sign_rows, reached_genesis=True),
        )
    )
    assert "market_fx_transaction_inconsistent" in same_sign.refusals

    nan_rows = tuple(
        (
            replace(row, item=replace(row.item, operation_amount=Decimal("NaN")))
            if row.item.item_id == 489
            else row
        )
        for row in rows
    )
    nan_tx = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window(nan_rows, reached_genesis=True),
        )
    )
    assert "market_fx_transaction_inconsistent" in nan_tx.refusals
    assert "malformed_venue_payload" in nan_tx.refusals

    valid_two_leg = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window(rows, reached_genesis=True),
        )
    )
    assert valid_two_leg.verdict == WALUTOMAT_CLEAN_VERDICT
    assert verify_two_walutomat_venue_scans(valid_two_leg, valid_two_leg).verified_clean is True


@pytest.mark.asyncio
async def test_history_oldest_edge_and_scan_digest_are_invariant_across_page_sizes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Oldest pre-since edge and scan digest stay identical across page sizes 1, 2, 3, 5, 200.

    Given: A multi-currency ledger containing one in-window two-leg ``MARKET_FX``
        fill (``500`` ``EUR``, ``499`` ``PLN``), each active currency's newest
        pre-``since`` row (``450`` ``EUR``, ``440`` ``PLN``), an untouched currency's
        pre-``since`` row (``445`` ``USD``), and older pre-``since`` rows below them
        (``430`` ``EUR`` with ``correctingEntry=True`` and ``420`` ``PLN`` with
        unsupported ``LEGACY_BONUS``),
    When: ``read_account_history_back_to`` and ``evaluate_walutomat_venue_scan`` run
        at ``item_limit`` 1, 2, 3, 5, and 200,
    Then: Every page size keeps only ``[500, 499, 450, 440]``, ignores the older
        pre-``since`` rows, reports ``reached_genesis=False``, and yields the exact
        same ``WALUTOMAT_CLEAN_VERDICT`` and ``scan_digest``, while untrimmed
        histories or invalid ``truncated_currencies`` fail closed.
    """
    full_ledger: list[dict[str, object]] = [
        {
            "historyItemId": 500,
            "ts": "2026-11-09T10:00:00Z",
            "operationType": "MARKET_FX",
            "operationAmount": "10.00 EUR",
            "balanceAfter": "60.00 EUR",
            "currency": "EUR",
            "transactionId": "tx-500",
            "submitId": "sub-filled-1",
            "orderedBy": "API/key",
            "operationDetails": [{"key": "orderId", "value": "ord-1"}],
        },
        {
            "historyItemId": 499,
            "ts": "2026-11-09T10:00:00Z",
            "operationType": "MARKET_FX",
            "operationAmount": "-43.00 PLN",
            "balanceAfter": "57.00 PLN",
            "currency": "PLN",
            "transactionId": "tx-500",
            "submitId": "sub-filled-1",
            "orderedBy": "API/key",
            "operationDetails": [{"key": "orderId", "value": "ord-1"}],
        },
        {
            "historyItemId": 450,
            "ts": "2026-07-18T23:30:00Z",
            "operationType": "PAYIN",
            "operationAmount": "20.00 EUR",
            "balanceAfter": "50.00 EUR",
            "currency": "EUR",
        },
        {
            "historyItemId": 445,
            "ts": "2026-07-18T23:15:00Z",
            "operationType": "PAYIN",
            "operationAmount": "15.00 USD",
            "balanceAfter": "15.00 USD",
            "currency": "USD",
        },
        {
            "historyItemId": 440,
            "ts": "2026-07-18T23:00:00Z",
            "operationType": "PAYIN",
            "operationAmount": "30.00 PLN",
            "balanceAfter": "100.00 PLN",
            "currency": "PLN",
        },
        {
            "historyItemId": 430,
            "ts": "2026-07-17T10:00:00Z",
            "operationType": "PAYIN",
            "operationAmount": "30.00 EUR",
            "balanceAfter": "30.00 EUR",
            "currency": "EUR",
            "correctingEntry": True,
        },
        {
            "historyItemId": 420,
            "ts": "2026-07-16T10:00:00Z",
            "operationType": "LEGACY_BONUS",
            "operationAmount": "70.00 PLN",
            "balanceAfter": "70.00 PLN",
            "currency": "PLN",
        },
    ]
    in_window_ledger = [row for row in full_ledger if str(row["ts"]) >= "2026-07-19T00:00:00Z"]
    client = WalutomatExchangeClient()

    async def fake_get(url: str, headers: dict[str, str]) -> SimpleNamespace:
        assert headers["X-API-Key"] == "k"
        source = in_window_ledger if "dateFrom=" in url else full_ledger
        cursor: int | None = None
        limit = 200
        for part in url.split("?", 1)[1].split("&"):
            key, val = part.split("=", 1)
            if key == "continueFrom":
                cursor = int(val)
            elif key == "itemLimit":
                limit = int(val)
        sliced = [
            row for row in source if cursor is None or int(str(row["historyItemId"])) < cursor
        ][:limit]
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"success": True, "result": sliced},
        )

    monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=fake_get))
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args: {"X-API-Key": "k"})

    population: SpotOwnedOrderPopulation = {
        "owned_order_ids": frozenset({"ord-1"}),
        "resolved_orders": ({"order_public_id": "order-pub-1", "exchange_order_id": "ord-1"},),
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (_settled_command(1),),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }
    digests: set[str] = set()
    for page_size in (1, 2, 3, 5, 200):
        window = await client.read_account_history_back_to(
            WALUTOMAT_SCAN_SINCE,
            end_item_id=500,
            item_limit=page_size,
            max_pages=20,
        )
        assert [row.item.item_id for row in window.unfiltered_rows] == [500, 499, 450, 440]
        assert window.reached_genesis is False
        assert window.reached_before_since is True
        assert window.truncated_currencies == frozenset()
        tip_500 = _tip(window.unfiltered_rows[0].item)
        report = evaluate_walutomat_venue_scan(
            WalutomatVenueScanInput(
                wallet_public_id="wallet-test-1",
                credential_public_id="cred-test-1",
                credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
                credential_type="rsa_pem",
                mode="live",
                population=population,
                tip_before=tip_500,
                tip_after=tip_500,
                venue_balances={
                    "EUR": _bal("60.00"),
                    "PLN": _bal("57.00"),
                    "USD": _bal("15.00"),
                },
                active_orders=(),
                history=window,
            )
        )
        assert report.verdict == WALUTOMAT_CLEAN_VERDICT
        digests.add(report.scan_digest)
    assert len(digests) == 1

    pinned_below_head = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE,
        end_item_id=499,
        item_limit=1,
        max_pages=20,
    )
    assert [row.item.item_id for row in pinned_below_head.unfiltered_rows] == [500, 499, 450, 440]

    extra_older = _with_item(
        _fx_entry(410, datetime(2026, 7, 15, 10, 0, tzinfo=UTC), ("30.00", "30.00"), None, None),
        operation_type="PAYIN",
    )
    untrimmed = replace(window, unfiltered_rows=(*window.unfiltered_rows, extra_older))
    untrimmed_report = evaluate_walutomat_venue_scan(
        WalutomatVenueScanInput(
            wallet_public_id="wallet-test-1",
            credential_public_id="cred-test-1",
            credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
            credential_type="rsa_pem",
            mode="live",
            population=population,
            tip_before=_tip(window.unfiltered_rows[0].item),
            tip_after=_tip(window.unfiltered_rows[0].item),
            venue_balances={"EUR": _bal("60.00"), "PLN": _bal("57.00")},
            active_orders=(),
            history=untrimmed,
        )
    )
    assert "history_gap_or_incomplete" in untrimmed_report.refusals

    forged_trunc = replace(
        window,
        unfiltered_rows=window.unfiltered_rows[:2],
        reached_before_since=False,
        reached_genesis=True,
        truncated_currencies=frozenset({"EUR"}),
    )
    forged_report = evaluate_walutomat_venue_scan(
        WalutomatVenueScanInput(
            wallet_public_id="wallet-test-1",
            credential_public_id="cred-test-1",
            credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
            credential_type="rsa_pem",
            mode="live",
            population=population,
            tip_before=_tip(window.unfiltered_rows[0].item),
            tip_after=_tip(window.unfiltered_rows[0].item),
            venue_balances={"EUR": _bal("60.00"), "PLN": _bal("57.00")},
            active_orders=(),
            history=forged_trunc,
        )
    )
    assert "history_gap_or_incomplete" in forged_report.refusals

    non_genesis_trunc = replace(window, truncated_currencies=frozenset({"EUR"}))
    non_genesis_trunc_report = evaluate_walutomat_venue_scan(
        WalutomatVenueScanInput(
            wallet_public_id="wallet-test-1",
            credential_public_id="cred-test-1",
            credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
            credential_type="rsa_pem",
            mode="live",
            population=population,
            tip_before=_tip(window.unfiltered_rows[0].item),
            tip_after=_tip(window.unfiltered_rows[0].item),
            venue_balances={"EUR": _bal("60.00"), "PLN": _bal("57.00")},
            active_orders=(),
            history=non_genesis_trunc,
        )
    )
    assert "history_gap_or_incomplete" in non_genesis_trunc_report.refusals

    idle_ledger = [full_ledger[2], full_ledger[4], full_ledger[5]]
    in_window_ledger.clear()
    full_ledger[:] = idle_ledger
    idle_win_1 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, item_limit=1, max_pages=5
    )
    idle_win_3 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, item_limit=3, max_pages=5
    )
    assert [r.item.item_id for r in idle_win_1.unfiltered_rows] == [450]
    assert [r.item.item_id for r in idle_win_3.unfiltered_rows] == [450]
    assert idle_win_3.reached_genesis is False


@pytest.mark.asyncio
async def test_trim_history_preserves_pre_since_end_item_id_next_to_active_currency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserving pre-since end_item_id works when another currency is active or newer.

    Given: Two multi-currency ledgers where ``end_item_id=505`` is a ``< since``
        ``USD`` row — first above a non-monotone in-window two-leg ``EUR``/``PLN``
        fill (``500``/``499``) with older ``< since`` rows below, and second below
        a concurrent ``> end_item_id`` ``EUR`` payin (``510``),
    When: ``read_account_history_back_to`` runs at ``item_limit`` 1 and 4 and
        ``evaluate_walutomat_venue_scan`` evaluates both cases,
    Then: Row ``505`` is retained across page sizes, the non-monotone head passes
        cleanly without ``history_gap_or_incomplete``, and the pinned cutoff
        reports ``pinned_end_behind_history_tip`` without ``history_gap_or_incomplete``.
    """
    row_505_usd_old: dict[str, object] = {
        "historyItemId": 505,
        "ts": "2026-07-18T23:59:59Z",
        "operationType": "PAYIN",
        "operationAmount": "15.00 USD",
        "balanceAfter": "25.00 USD",
        "currency": "USD",
    }
    row_500_eur: dict[str, object] = {
        "historyItemId": 500,
        "ts": "2026-11-09T10:00:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "60.00 EUR",
        "currency": "EUR",
        "transactionId": "tx-500",
        "submitId": "sub-filled-1",
        "orderedBy": "API/key",
        "operationDetails": [{"key": "orderId", "value": "ord-1"}],
    }
    row_499_pln: dict[str, object] = {
        "historyItemId": 499,
        "ts": "2026-11-09T10:00:00Z",
        "operationType": "MARKET_FX",
        "operationAmount": "-43.00 PLN",
        "balanceAfter": "57.00 PLN",
        "currency": "PLN",
        "transactionId": "tx-500",
        "submitId": "sub-filled-1",
        "orderedBy": "API/key",
        "operationDetails": [{"key": "orderId", "value": "ord-1"}],
    }
    row_450_eur_old: dict[str, object] = {
        "historyItemId": 450,
        "ts": "2026-07-18T23:30:00Z",
        "operationType": "PAYIN",
        "operationAmount": "50.00 EUR",
        "balanceAfter": "50.00 EUR",
        "currency": "EUR",
    }
    row_440_pln_old: dict[str, object] = {
        "historyItemId": 440,
        "ts": "2026-07-18T23:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "100.00 PLN",
        "balanceAfter": "100.00 PLN",
        "currency": "PLN",
    }
    row_410_usd_older: dict[str, object] = {
        "historyItemId": 410,
        "ts": "2026-07-17T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00 USD",
        "balanceAfter": "10.00 USD",
        "currency": "USD",
    }
    full_ledger = [
        row_505_usd_old,
        row_500_eur,
        row_499_pln,
        row_450_eur_old,
        row_440_pln_old,
        row_410_usd_older,
    ]
    in_window_ledger = [row_500_eur, row_499_pln]
    client = WalutomatExchangeClient()

    async def fake_get(url: str, headers: dict[str, str]) -> SimpleNamespace:
        assert headers["X-API-Key"] == "k"
        source = in_window_ledger if "dateFrom=" in url else full_ledger
        cursor: int | None = None
        limit = 200
        for part in url.split("?", 1)[1].split("&"):
            key, val = part.split("=", 1)
            if key == "continueFrom":
                cursor = int(val)
            elif key == "itemLimit":
                limit = int(val)
        sliced = [
            row for row in source if cursor is None or int(str(row["historyItemId"])) < cursor
        ][:limit]
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"success": True, "result": sliced},
        )

    monkeypatch.setattr(client, "_require_authenticated", lambda: SimpleNamespace(get=fake_get))
    monkeypatch.setattr(client, "_acquire_rest_slot", AsyncMock())
    monkeypatch.setattr(client, "_get_auth_headers", lambda *_args: {"X-API-Key": "k"})

    win_1 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, end_item_id=505, item_limit=1, max_pages=10
    )
    win_4 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, end_item_id=505, item_limit=4, max_pages=10
    )
    assert [r.item.item_id for r in win_1.unfiltered_rows] == [505, 500, 499, 450, 440]
    assert [r.item.item_id for r in win_4.unfiltered_rows] == [505, 500, 499, 450, 440]
    population: SpotOwnedOrderPopulation = {
        "owned_order_ids": frozenset({"ord-1"}),
        "resolved_orders": ({"order_public_id": "order-pub-1", "exchange_order_id": "ord-1"},),
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (_settled_command(1),),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }
    tip_505 = _tip(win_1.unfiltered_rows[0].item)
    non_monotone_report = evaluate_walutomat_venue_scan(
        WalutomatVenueScanInput(
            wallet_public_id="wallet-test-1",
            credential_public_id="cred-test-1",
            credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
            credential_type="rsa_pem",
            mode="live",
            population=population,
            tip_before=tip_505,
            tip_after=tip_505,
            venue_balances={
                "EUR": _bal("60.00"),
                "PLN": _bal("57.00"),
                "USD": _bal("25.00"),
            },
            active_orders=(),
            history=win_1,
        )
    )
    assert non_monotone_report.verdict == WALUTOMAT_CLEAN_VERDICT

    row_510_eur_newer: dict[str, object] = {
        "historyItemId": 510,
        "ts": "2026-11-10T10:00:00Z",
        "operationType": "PAYIN",
        "operationAmount": "10.00 EUR",
        "balanceAfter": "60.00 EUR",
        "currency": "EUR",
    }
    full_ledger[:] = [row_510_eur_newer, row_505_usd_old, row_450_eur_old, row_410_usd_older]
    in_window_ledger[:] = [row_510_eur_newer]
    pinned_1 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, end_item_id=505, item_limit=1, max_pages=10
    )
    pinned_4 = await client.read_account_history_back_to(
        WALUTOMAT_SCAN_SINCE, end_item_id=505, item_limit=4, max_pages=10
    )
    assert [r.item.item_id for r in pinned_1.unfiltered_rows] == [510, 505, 450]
    assert [r.item.item_id for r in pinned_4.unfiltered_rows] == [510, 505, 450]
    tip_510 = _tip(pinned_1.unfiltered_rows[0].item)
    pinned_report = evaluate_walutomat_venue_scan(
        WalutomatVenueScanInput(
            wallet_public_id="wallet-test-1",
            credential_public_id="cred-test-1",
            credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
            credential_type="rsa_pem",
            mode="live",
            population={
                **population,
                "owned_order_ids": frozenset(),
                "resolved_orders": (),
                "commands": (),
            },
            tip_before=tip_510,
            tip_after=tip_510,
            venue_balances={"EUR": _bal("60.00"), "USD": _bal("25.00")},
            active_orders=(),
            history=pinned_1,
        )
    )
    assert "pinned_end_behind_history_tip" in pinned_report.refusals
    assert "history_gap_or_incomplete" not in pinned_report.refusals
    assert trim_history_to_pre_since_edge((), None, WALUTOMAT_SCAN_SINCE) == ((), frozenset())


def test_pre_since_edge_requires_the_pinned_history_even_for_an_idle_wallet() -> None:
    """An idle wallet needs a retained row below the start to prove its lower edge.

    Given: A history page above the pinned tip and a separate wallet with only pre-window rows.
    When: The scan checks whether each view has enough history to stop paging.
    Then: The first view still needs its pinned history, and the idle wallet has a valid edge.
    """
    history = _clean_four_order_scan_input().history
    assert history is not None
    observed = history.unfiltered_rows
    assert not history_all_currencies_have_pre_since_edge((), observed[:1], WALUTOMAT_SCAN_SINCE)
    assert history_all_currencies_have_pre_since_edge(observed[-2:], (), WALUTOMAT_SCAN_SINCE)


def test_in_window_market_fx_exchange_with_mismatched_transaction_ids_refuses() -> None:
    """In-window single-leg or mismatched-transaction-id MARKET_FX rows refuse; edge anchor passes.

    Given: The clean 4-order fixture where (a) the two legs of ``ord-4`` carry
        distinct ``transaction_id`` values (``tx-490`` on ``EUR`` and ``tx-489-other``
        on ``PLN``), (b) an untruncated ``reached_genesis=True`` scan has a 1-leg
        pre-``since`` ``MARKET_FX`` row, and (c) a non-genesis pre-``since`` edge
        has a 1-leg ``MARKET_FX`` anchor row whose partner lies older than the
        other currency's cutoff,
    When: ``evaluate_walutomat_venue_scan`` evaluates each case,
    Then: Cases (a) and (b) refuse ``market_fx_transaction_inconsistent``, while
        the pre-``since`` boundary anchor in (c) passes cleanly.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    rows = base_input.history.unfiltered_rows

    split_tx_rows = tuple(
        (
            replace(row, item=replace(row.item, transaction_id="tx-489-other"))
            if row.item.item_id == 489
            else row
        )
        for row in rows
    )
    split_report = evaluate_walutomat_venue_scan(
        replace(base_input, history=_window(split_tx_rows))
    )
    assert split_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "market_fx_transaction_inconsistent" in split_report.refusals

    boundary_fx_anchor = WalutomatTimestampedHistoryItem(
        item=VenueAccountHistoryItem(
            item_id=418,
            operation_type="MARKET_FX",
            operation_amount=Decimal("50.00"),
            balance_after=Decimal("50.00"),
            currency="EUR",
            transaction_id="tx-old-boundary",
            ordered_by="",
            order_id="ext-pre-since-1",
            submit_id=None,
            correcting_entry=False,
            occurred_at=datetime(2026, 7, 18, 23, 0, tzinfo=UTC),
        ),
        occurred_at=datetime(2026, 7, 18, 23, 0, tzinfo=UTC),
    )
    rows_with_boundary_fx = (*rows[:-1], boundary_fx_anchor)

    genesis_single_leg = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window(rows_with_boundary_fx, reached_genesis=True),
        )
    )
    assert genesis_single_leg.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "market_fx_transaction_inconsistent" in genesis_single_leg.refusals

    non_genesis_boundary = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window(rows_with_boundary_fx, reached_genesis=False),
        )
    )
    assert non_genesis_boundary.verdict == WALUTOMAT_CLEAN_VERDICT

    capped_incomplete = replace(
        base_input,
        history=WalutomatHistoryWindowRead(
            unfiltered_rows=rows[:2],
            date_from_rows=rows[:2],
            end_item_id=500,
            end_item_found=True,
            reached_before_since=False,
            reached_genesis=False,
            pages_read=1,
            date_from_complete=False,
        ),
    )
    capped_report = evaluate_walutomat_venue_scan(capped_incomplete)
    assert "history_gap_or_incomplete" in capped_report.refusals
    assert "market_fx_transaction_inconsistent" not in capped_report.refusals


def test_pre_since_fx_inside_the_same_currency_chain_is_not_a_boundary() -> None:
    """Refuse a missing FX leg inside a complete currency chain despite its older timestamp.

    Given: Two non-monotone pre-window EUR rows between the complete in-window fills.
    When: Those rows balance but one is an exchange with no matching counter-leg.
    Then: The complete read refuses the interior orphan, leaving the true FX edge rule intact.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    rows = base_input.history.unfiltered_rows
    pre_since = WALUTOMAT_SCAN_SINCE - timedelta(minutes=10)
    orphan = _fx_entry(465, pre_since, ("1.00", "120.00"), "ext-pre-since-inner", None)
    payout = _with_item(
        _fx_entry(464, pre_since, ("-1.00", "119.00"), None, None), operation_type="PAYOUT"
    )
    report = evaluate_walutomat_venue_scan(
        replace(base_input, history=_window((*rows[:6], orphan, payout, *rows[6:])))
    )

    assert report.reads_complete
    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert report.refusals == ("market_fx_transaction_inconsistent",)


def test_genesis_tolerates_an_fx_boundary_partner_trimmed_from_another_currency() -> None:
    """Keep a legitimate FX seed balance when its counter-leg lies beyond a currency edge.

    Given: A complete history from genesis where trimming drops an older EUR counter-leg
        but retains the corresponding PLN boundary row.
    When: The evaluator sees the trimmed rows and the exact record of EUR truncation.
    Then: The retained PLN FX row and nonzero EUR seed at its truncated edge are accepted.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    assert base_input.venue_balances is not None
    rows = base_input.history.unfiltered_rows
    new_currency = _with_item(
        _fx_entry(425, rows[-3].occurred_at, ("12.00", "12.00"), None, None),
        operation_type="PAYIN",
        currency="USD",
    )
    pln_edge = _pln_fx_leg(
        420, rows[-2].occurred_at, ("215.00", "215.00"), ("tx-412", "ext-fx-seed", None)
    )
    eur_edge = replace(rows[-1], item=replace(rows[-1].item, operation_amount=Decimal("5.00")))
    eur_counter_leg = _fx_entry(412, pln_edge.occurred_at, ("-5.00", "45.00"), "ext-fx-seed", None)
    opening_eur = _with_item(
        _fx_entry(400, eur_edge.occurred_at, ("50.00", "50.00"), None, None),
        operation_type="PAYIN",
    )
    trimmed, truncated = trim_history_to_pre_since_edge(
        (*rows[:-2], new_currency, pln_edge, eur_edge, eur_counter_leg, opening_eur),
        500,
        WALUTOMAT_SCAN_SINCE,
    )
    assert trimmed[-2:] == (pln_edge, eur_edge)
    assert truncated == frozenset({"EUR"})
    history = replace(_window(trimmed, reached_genesis=True), truncated_currencies=truncated)
    report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=history,
            venue_balances={**base_input.venue_balances, "USD": _bal("12.00")},
        )
    )

    assert report.reads_complete
    assert report.verdict == WALUTOMAT_CLEAN_VERDICT
    assert not report.refusals


def test_tip_timestamp_missing_mismatched_or_rotated_refuses_and_changes_digest() -> None:
    """Tip timestamp must be timezone-aware, match row 0, and participate in scan_digest.

    Given: The clean 4-order fixture with (a) missing ``occurred_at`` on ``tip_after``,
        (b) naive ``occurred_at`` on ``tip_after``, (c) ``entry.item.occurred_at``
        disagreeing with ``entry.occurred_at``, (d) ``tip_after.items[0].occurred_at``
        shifted by 1 second against ``rows[0].occurred_at``, and (e) ``tip_before``
        advancing from a prior tip with two different ``occurred_at`` timestamps,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Missing or naive timestamps refuse ``malformed_venue_payload``, a shifted
        ``tip_after`` timestamp refuses ``history_gap_or_incomplete``, and changing
        ``tip_before``'s timestamp changes ``scan_digest``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    head_entry = base_input.history.unfiltered_rows[0]

    missing_ts_tip = _tip(replace(head_entry.item, occurred_at=None))
    missing_ts_report = evaluate_walutomat_venue_scan(
        replace(base_input, tip_before=missing_ts_tip, tip_after=missing_ts_tip)
    )
    assert "malformed_venue_payload" in missing_ts_report.refusals
    assert "history_gap_or_incomplete" in missing_ts_report.refusals

    naive_ts_tip = _tip(replace(head_entry.item, occurred_at=datetime(2026, 11, 9, 9, 15)))
    naive_ts_report = evaluate_walutomat_venue_scan(
        replace(base_input, tip_before=naive_ts_tip, tip_after=naive_ts_tip)
    )
    assert "malformed_venue_payload" in naive_ts_report.refusals

    inconsistent_entry = replace(
        head_entry,
        item=replace(head_entry.item, occurred_at=head_entry.occurred_at + timedelta(seconds=5)),
    )
    inconsistent_report = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            history=_window((inconsistent_entry, *base_input.history.unfiltered_rows[1:])),
        )
    )
    assert "malformed_venue_payload" in inconsistent_report.refusals

    shifted_tip = _tip(
        replace(head_entry.item, occurred_at=head_entry.occurred_at + timedelta(seconds=1))
    )
    shifted_report = evaluate_walutomat_venue_scan(
        replace(base_input, tip_before=shifted_tip, tip_after=shifted_tip)
    )
    assert shifted_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert shifted_report.is_current_tip is False
    assert shifted_report.reads_complete is False
    assert "history_gap_or_incomplete" in shifted_report.refusals

    older_tip_a = _tip(
        replace(
            head_entry.item,
            item_id=499,
            occurred_at=datetime(2026, 11, 9, 9, 14, 0, tzinfo=UTC),
        )
    )
    older_tip_b = _tip(
        replace(
            head_entry.item,
            item_id=499,
            occurred_at=datetime(2026, 11, 9, 9, 14, 1, tzinfo=UTC),
        )
    )
    adv_a = evaluate_walutomat_venue_scan(replace(base_input, tip_before=older_tip_a))
    adv_b = evaluate_walutomat_venue_scan(replace(base_input, tip_before=older_tip_b))
    assert adv_a.scan_digest != adv_b.scan_digest
