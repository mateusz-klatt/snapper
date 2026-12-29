"""Verify the composition of exact live Spot cash cuts and proven native history."""

import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest

from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_comparison import MarginCashComparisonCut
from snapper.application.portfolio.margin_cash_comparison import MarginCashComparisonRequest
from snapper.application.portfolio.margin_cash_comparison import compare_margin_cash
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.core.json_types import JsonObject
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_WALLET = str(uuid7())
_ACCOUNT = "synthetic-kraken-account"
_OPENING_RECEIPT = str(uuid7())
_CLOSING_RECEIPT = str(uuid7())
_BASELINE = str(uuid7())
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SCOPE = NativeLedgerScope(_ACCOUNT, str(uuid7()), _EPOCH.isoformat())
_FLAT = KrakenTradeBalance("0", "0", "0", "0", "0", "0", None)
_ASSETS: JsonObject = {
    "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4, "status": "enabled"},
    "XXRP": {"aclass": "currency", "altname": "XRP", "decimals": 8, "status": "enabled"},
}
_PAIRS: JsonObject = {
    "XRP-EUR": {
        "aclass_base": "currency",
        "base": "XXRP",
        "aclass_quote": "currency",
        "quote": "ZEUR",
    }
}


def _balances(euros: str, xrp: str) -> str:
    """Provide BalanceEx totals and explicit absence of any trading hold."""
    return json.dumps(
        {
            "ZEUR": {"balance": euros, "hold_trade": "0"},
            "XXRP": {"balance": xrp, "hold_trade": "0"},
        }
    )


def _cut(cutoff: int, watermark: int, receipt: str, balances: str) -> MarginCashComparisonCut:
    """Provide one already-settled, locally scoped margin cash cut."""
    cut_id = str(uuid7())
    return MarginCashComparisonCut(
        capture=MarginCutCapture(
            wallet_public_id=_WALLET,
            scope=_SCOPE,
            watermark_before=watermark,
            watermark_after=watermark,
            started_at=_EPOCH + timedelta(seconds=cutoff - 3),
            completed_at=_EPOCH + timedelta(seconds=cutoff - 1),
            balances_json=balances,
            trade_balance=_FLAT,
            position_ids=(),
            order_ids=(),
        ),
        settled=SettledMarginCashCapture(
            terminal_receipt_id=receipt,
            cutoff_text=str(cutoff),
            source_watermark=watermark,
            authoritative_until=_EPOCH + timedelta(seconds=cutoff + 30),
        ),
        loan_evidence=MarginCashCutLoanEvidence(cut_id, _BASELINE, "a" * 64, "not_reported"),
        cut_public_id=cut_id,
        attempt_id=f"attempt-{cutoff}",
    )


def _posting(asset: str, amount: str, fee: str, balance: str) -> VenueLedgerEntryRecord:
    """Provide one plain Spot ledger leg carrying its exact native decimal spelling."""
    return VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id=f"posting-{asset}",
        refid="trade",
        ledger_time_text="110.125",
        ledger_type="trade",
        subtype="tradespot",
        aclass="currency",
        asset=asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=_EPOCH + timedelta(seconds=130),
        observation_id=_CLOSING_RECEIPT,
    )


_EUR = _posting("ZEUR", "-4.8815", "0.0195", "95.0990")
_XRP = _posting("XXRP", "5.00000000", "0.00000000", "5.00000000")
_OPENING = _cut(100, 4, _OPENING_RECEIPT, _balances("100.0000", "0.00000000"))
_CLOSING = _cut(120, 5, _CLOSING_RECEIPT, _balances("95.0990", "5.00000000"))
_NATIVE = NativeWindowProof(
    certified=True,
    reason=None,
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    scope=_SCOPE,
    wire_start_second=98,
    logical_start_second=99,
    wire_end_second=120,
    terminal_observation_id=_CLOSING_RECEIPT,
    chain_terminal_ids=(_OPENING_RECEIPT, _CLOSING_RECEIPT),
    postings=(_EUR, _XRP),
)
_EXECUTION = LocalCashExecutionRow(
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    scope_sequence=5,
    instrument="XRP-EUR",
    refid="trade",
    side="buy",
    size_decimal="5.00000000",
    counter_amount_decimal="4.88145000",
    fee_decimal="0.01952580",
    fee_asset="EUR",
    numeric_provenance="venue_raw",
)
_REQUEST = MarginCashComparisonRequest(
    opening=_OPENING,
    closing=_CLOSING,
    native_window=_NATIVE,
    executions=(_EXECUTION,),
    native_assets=_ASSETS,
    native_pairs=_PAIRS,
)


def _assert_incomplete(request: MarginCashComparisonRequest, reason: str) -> None:
    """Ensure one failure exposes no certified comparison balances."""
    certificate = compare_margin_cash(request)
    assert (certificate.status, certificate.reason) == ("incomplete", reason)
    assert not certificate.comparisons


def test_plain_spot_trade_matches_and_retains_native_order() -> None:
    """Use the verified interval and preserve the supplied order of asset legs.

    Given: Two Spot trade legs at the same time and a posting at the opening cutoff.
    When: The supplied native postings are compared with the local execution.
    Then: The trade balances match and the manifest preserves the supplied leg order.
    """
    leading_deposit = replace(
        _EUR, venue_ledger_id="leading", ledger_time_text="100", ledger_type="deposit"
    )
    interval = replace(_NATIVE, postings=(leading_deposit, _XRP, _EUR))
    certificate = compare_margin_cash(replace(_REQUEST, native_window=interval))
    assert certificate.status == "matched", certificate.reason
    assert certificate.venue_ledger_ids == (_XRP.venue_ledger_id, _EUR.venue_ledger_id)
    assert certificate.anchor_certificate_id == _OPENING.cut_public_id
    assert certificate.current_certificate_id == _CLOSING.cut_public_id
    assert certificate.source_watermark == 5
    assert {row.asset.asset: row.actual for row in certificate.comparisons} == {
        "ZEUR": Decimal("95.0990"),
        "XXRP": Decimal("5.00000000"),
    }


def test_independent_closing_balance_mismatch_is_retained() -> None:
    """Report exact cash figures when the certified moves and closing inventory disagree.

    Given: Exact local and native trade legs, and a different closing account total.
    When: The account snapshot is compared with the verified trade interval.
    Then: The mismatch retains both replay totals and the exact venue balance.
    """
    capture = replace(_CLOSING.capture, balances_json=_balances("95.0991", "5.00000000"))
    certificate = compare_margin_cash(replace(_REQUEST, closing=replace(_CLOSING, capture=capture)))
    assert (certificate.status, certificate.reason) == ("mismatched", "closing_balance_mismatch")
    euros = next(row for row in certificate.comparisons if row.asset.asset == "ZEUR")
    assert (euros.expected, euros.ledger, euros.actual) == tuple(
        map(Decimal, ("95.0990", "95.0990", "95.0991"))
    )


def test_unchanged_execution_prefix_matches_with_no_movements() -> None:
    """Certify a covered empty interval with equal explicit snapshots.

    Given: Equal account snapshots and complete coverage with no executions or postings.
    When: The closing snapshot is compared with the opening snapshot.
    Then: The unchanged watermark and empty native movement set accompany a match.
    """
    closing = _cut(120, 4, _CLOSING_RECEIPT, _OPENING.capture.balances_json)
    certificate = compare_margin_cash(
        replace(
            _REQUEST, closing=closing, executions=(), native_window=replace(_NATIVE, postings=())
        )
    )
    assert certificate.status == "matched", certificate.reason
    assert certificate.source_watermark == 4
    assert certificate.venue_ledger_ids == ()


@pytest.mark.parametrize(
    ("native", "reason"),
    [
        (replace(_NATIVE, certified=False, reason="window_chain_gap"), "window_chain_gap"),
        (replace(_NATIVE, certified=False), "window_history_unproven"),
        (
            replace(_NATIVE, witness_since=_EPOCH + timedelta(seconds=105)),
            "cash_replay_requires_full_classification",
        ),
        (replace(_NATIVE, wire_start_second=None), "anchor_bucket_incomplete"),
        (replace(_NATIVE, wire_start_second=99), "anchor_bucket_incomplete"),
        (replace(_NATIVE, logical_start_second=101), "anchor_bucket_incomplete"),
        (replace(_NATIVE, logical_start_second=None), "anchor_bucket_incomplete"),
        (replace(_NATIVE, wire_end_second=None), "cash_closing_receipt_mismatch"),
        (replace(_NATIVE, wire_end_second=121), "cash_closing_receipt_mismatch"),
        (
            replace(_NATIVE, terminal_observation_id=_OPENING_RECEIPT),
            "cash_closing_receipt_mismatch",
        ),
        (replace(_NATIVE, chain_terminal_ids=()), "cash_closing_receipt_mismatch"),
        (replace(_NATIVE, scope=None), "account_scope_mismatch"),
        (replace(_NATIVE, postings=(_EUR, _EUR, _XRP)), "duplicate_posting"),
        (replace(_NATIVE, postings=(replace(_EUR, mode="paper"), _XRP)), "foreign_posting"),
        (
            replace(_NATIVE, postings=(replace(_EUR, ledger_time_text="121"), _XRP)),
            "posting_outside_native_coverage",
        ),
        (
            replace(_NATIVE, postings=(replace(_EUR, ledger_time_text="NaN"), _XRP)),
            "invalid_decimal",
        ),
        (
            replace(_NATIVE, postings=(replace(_EUR, ledger_type="deposit"), _XRP)),
            "unsupported_posting",
        ),
        (
            replace(_NATIVE, postings=(replace(_EUR, subtype="spotfromfutures"), _XRP)),
            "unsupported_posting",
        ),
        (
            replace(_NATIVE, postings=(replace(_EUR, ledger_type="margin"), _XRP)),
            "unattributed_trade_legs",
        ),
        (
            replace(
                _NATIVE,
                postings=(
                    _EUR,
                    _XRP,
                    replace(
                        _XRP, venue_ledger_id="new", refid="unknown", balance_text="10.00000000"
                    ),
                ),
            ),
            "unattributed_trade_legs",
        ),
    ],
)
def test_unproven_native_coverage_is_incomplete(native: NativeWindowProof, reason: str) -> None:
    """Refuse missing coverage, foreign evidence, corrupt receipts and non-Spot movements.

    Given: A native window with a missing or invalid coverage requirement.
    When: The two cuts are compared with that window.
    Then: Comparison returns the specific refusal without exact cash totals.
    """
    _assert_incomplete(replace(_REQUEST, native_window=native), reason)


@pytest.mark.parametrize(
    ("closing", "reason"),
    [
        (replace(_CLOSING, loan_evidence=None), "cash_loan_evidence_unproven"),
        (replace(_CLOSING, loan_evidence=_OPENING.loan_evidence), "cash_loan_evidence_unproven"),
        (replace(_CLOSING, attempt_id=_OPENING.attempt_id), "cash_cut_identity_conflict"),
        (
            replace(_CLOSING, settled=replace(_CLOSING.settled, terminal_receipt_id="")),
            "native_window_boundary_missing",
        ),
        (
            replace(_CLOSING, settled=replace(_CLOSING.settled, cutoff_text="100")),
            "invalid_cut_order",
        ),
        (
            replace(_CLOSING, settled=replace(_CLOSING.settled, source_watermark=True)),
            "invalid_local_execution_watermark",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, watermark_after=6)),
            "invalid_local_execution_watermark",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, wallet_public_id="other")),
            "account_scope_mismatch",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, position_ids=("position",))),
            "margin_not_excluded",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, order_ids=("order",))),
            "open_orders_not_excluded",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, balances_json="[]")),
            "invalid_balance",
        ),
        (
            replace(_CLOSING, capture=replace(_CLOSING.capture, balances_json="{")),
            "invalid_cash_evidence",
        ),
        (
            replace(
                _CLOSING,
                capture=replace(
                    _CLOSING.capture,
                    balances_json='{"ZEUR":{"balance":"95","hold_trade":"0","credit_used":"1"}}',
                ),
            ),
            "cash_loan_credit_not_excluded",
        ),
    ],
)
def test_closing_cut_requires_local_spot_evidence(
    closing: MarginCashComparisonCut, reason: str
) -> None:
    """Require local Spot evidence even when the window is certified.

    Given: A certified window and a closing cut with a missing or inconsistent fact.
    When: The processor compares the closing cut with a verified opening.
    Then: The closing evidence produces a specific incomplete result.
    """
    _assert_incomplete(replace(_REQUEST, closing=closing), reason)


@pytest.mark.parametrize(
    ("executions", "reason"),
    [
        ((), "missing_executions"),
        ((replace(_EXECUTION, mode="paper"),), "foreign_fill"),
        ((replace(_EXECUTION, scope_sequence=6),), "execution_gap"),
        ((replace(_EXECUTION, leverage=2),), "unattributed_trade_legs"),
        ((replace(_EXECUTION, numeric_provenance=None),), "unproven_numeric_source"),
        ((replace(_EXECUTION, refid=None),), "missing_trade_refid"),
        ((replace(_EXECUTION, size_decimal=None),), "missing_execution_text"),
    ],
)
def test_execution_prefix_and_decimal_evidence_are_required(
    executions: tuple[LocalCashExecutionRow, ...], reason: str
) -> None:
    """Keep incomplete local executions from certifying cash.

    Given: Local execution evidence with a gap, a wrong leverage, or missing raw data.
    When: The execution prefix is compared with the trusted ledger interval.
    Then: The result names the unsupported execution evidence and carries no comparisons.
    """
    _assert_incomplete(replace(_REQUEST, executions=executions), reason)


def _levered(closing: str = "95.5000") -> MarginCashComparisonRequest:
    """Provide a purchase and a sale with leverage that cost 4.5000 euros together."""
    entry = replace(_EXECUTION, leverage=2, counter_amount_decimal="100", fee_decimal="1")
    leave = replace(
        entry, scope_sequence=6, refid="close", side="sell", counter_amount_decimal="97.5"
    )
    margin = replace(_EUR, ledger_type="margin", subtype="")
    rows = (
        replace(margin, amount_text="0.0000", fee_text="1.0000", balance_text="99.0000"),
        replace(
            margin,
            venue_ledger_id="closing",
            refid="close",
            ledger_time_text="115.5",
            amount_text="-2.5000",
            fee_text="1.0000",
            balance_text="95.5000",
        ),
    )
    return replace(
        _REQUEST,
        closing=_cut(120, 6, _CLOSING_RECEIPT, _balances(closing, "0.00000000")),
        executions=(entry, leave),
        native_window=replace(_NATIVE, postings=rows),
    )


@pytest.mark.parametrize(
    ("closing", "verdict"),
    [
        ("95.5000", ("matched", None)),
        ("95.5001", ("mismatched", "closing_balance_mismatch")),
    ],
)
def test_a_closed_trade_with_leverage_is_compared(
    closing: str, verdict: tuple[str, str | None]
) -> None:
    """The fees and the result of the trade explain the change of the balance.

    Given: A purchase and a sale of the same size with leverage, both between the cuts.
    When: The interval is compared with the closing account total.
    Then: It matches exactly, and any other total is a mismatch.
    """
    certificate = compare_margin_cash(_levered(closing))
    assert (certificate.status, certificate.reason) == verdict
    assert certificate.venue_ledger_ids == (_EUR.venue_ledger_id, "closing")


def test_several_trades_match_in_every_order_of_the_rows() -> None:
    """Kraken sends the newest row first, and rows of one time in no certain order.

    Given: Two equal purchases and the opening of a 2x trade, all at one time, and its
        closing a few seconds later.
    When: The rows arrive newest first, oldest first or mixed.
    Then: The interval matches each time, although nobody can tell the purchases apart.
    """
    levered = _levered("85.6980")
    entry, leave = levered.native_window.postings
    rows = (
        replace(leave, balance_text="85.6980"),
        replace(entry, venue_ledger_id="opening", refid="open", balance_text="89.1980"),
        replace(_XRP, venue_ledger_id="second coin", refid="second", balance_text="10.00000000"),
        replace(_EUR, venue_ledger_id="second euro", refid="second", balance_text="90.1980"),
        _XRP,
        _EUR,
    )
    opened, closed = levered.executions
    request = replace(
        levered,
        closing=_cut(120, 8, _CLOSING_RECEIPT, _balances("85.6980", "10.00000000")),
        executions=(
            _EXECUTION,
            replace(_EXECUTION, scope_sequence=6, refid="second"),
            replace(opened, scope_sequence=7, refid="open"),
            replace(closed, scope_sequence=8),
        ),
    )
    for order in (rows, rows[::-1], rows[::2] + rows[1::2]):
        window = replace(request.native_window, postings=order)
        certificate = compare_margin_cash(replace(request, native_window=window))
        assert certificate.status == "matched", certificate.reason


def test_a_refused_trade_with_leverage_keeps_its_reason() -> None:
    """The page can only say what is missing if the exact name arrives.

    Given: A correct trade with leverage beside a deposit, a charge for holding the position,
        or orders that were stored without leverage.
    When: The interval is compared.
    Then: Each refusal has its own name, although the trade itself is fine.
    """
    request = _levered()
    entry, leave = request.native_window.postings
    deposit = replace(entry, venue_ledger_id="deposit", ledger_type="deposit", fee_text="0.0000")
    paid = replace(request.native_window, postings=(entry, deposit, leave))
    _assert_incomplete(replace(request, native_window=paid), "unsupported_posting")
    charge = replace(entry, venue_ledger_id="charge", ledger_type="rollover", fee_text="0.0000")
    held = replace(request.native_window, postings=(entry, charge, leave))
    _assert_incomplete(replace(request, native_window=held), "margin_rollover_unproven")
    plain = tuple(replace(row, leverage=None) for row in request.executions)
    _assert_incomplete(replace(request, executions=plain), "unattributed_trade_legs")


def test_a_multi_fill_leveraged_trade_matches_through_certified_cash_replay() -> None:
    """Compare a multi-fill leveraged round trip end-to-end through certified cash replay.

    Given: Two opening buys (3 + 2 XRP) and two closing sells (2 + 3 XRP) with 2x leverage
        whose posted margin fees and results net -4.5000 ZEUR.
    When: Evaluated through ``compare_margin_cash`` with matching and mismatched closing
        totals.
    Then: The matching closing balance produces ``matched`` and any other balance produces
        ``mismatched`` (``closing_balance_mismatch``).
    """
    base_exec = replace(_EXECUTION, leverage=2, fee_decimal="0.5")
    executions = (
        replace(
            base_exec,
            scope_sequence=5,
            refid="o1",
            size_decimal="3",
            counter_amount_decimal="60",
        ),
        replace(
            base_exec,
            scope_sequence=6,
            refid="o2",
            size_decimal="2",
            counter_amount_decimal="40",
        ),
        replace(
            base_exec,
            scope_sequence=7,
            refid="c1",
            side="sell",
            size_decimal="2",
            counter_amount_decimal="39",
        ),
        replace(
            base_exec,
            scope_sequence=8,
            refid="c2",
            side="sell",
            size_decimal="3",
            counter_amount_decimal="58.5",
        ),
    )
    margin = replace(_EUR, ledger_type="margin", subtype="")
    rows = (
        replace(
            margin,
            venue_ledger_id="o1",
            refid="o1",
            ledger_time_text="110.5",
            amount_text="0.0000",
            fee_text="0.5000",
            balance_text="99.5000",
        ),
        replace(
            margin,
            venue_ledger_id="o2",
            refid="o2",
            ledger_time_text="112.5",
            amount_text="0.0000",
            fee_text="0.5000",
            balance_text="99.0000",
        ),
        replace(
            margin,
            venue_ledger_id="c1",
            refid="c1",
            ledger_time_text="115.5",
            amount_text="-1.0000",
            fee_text="0.5000",
            balance_text="97.5000",
        ),
        replace(
            margin,
            venue_ledger_id="c2",
            refid="c2",
            ledger_time_text="117.5",
            amount_text="-1.5000",
            fee_text="0.5000",
            balance_text="95.5000",
        ),
    )
    req = replace(
        _REQUEST,
        closing=_cut(120, 8, _CLOSING_RECEIPT, _balances("95.5000", "0.00000000")),
        executions=executions,
        native_window=replace(_NATIVE, postings=rows),
    )
    matched = compare_margin_cash(req)
    assert (matched.status, matched.reason) == ("matched", None)
    assert matched.venue_ledger_ids == ("o1", "o2", "c1", "c2")
    mismatch = compare_margin_cash(
        replace(req, closing=_cut(120, 8, _CLOSING_RECEIPT, _balances("95.5001", "0.00000000")))
    )
    assert (mismatch.status, mismatch.reason) == ("mismatched", "closing_balance_mismatch")


def test_unresolved_native_market_metadata_refuses_comparison() -> None:
    """Require the catalog provenance data consumed by the existing asset mapper.

    Given: A cash interval with an execution and exact native amount evidence.
    When: The asset catalog or pair map is missing.
    Then: The result identifies the missing native metadata and withholds comparison.
    """
    _assert_incomplete(replace(_REQUEST, native_assets={}), "unknown_asset")
    _assert_incomplete(replace(_REQUEST, native_pairs={}), "unknown_pair")


def _futures_posting(
    ledger_id: str, ledger_type: str, time_text: str, balance_text: str
) -> VenueLedgerEntryRecord:
    """Provide one futures-wallet posting in ZUSD carrying a futures-wallet balance."""
    return VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid=f"ref-{ledger_id}",
        ledger_time_text=time_text,
        ledger_type=ledger_type,
        subtype="",
        aclass="currency",
        asset="ZUSD",
        amount_text="-0.1200",
        fee_text="0.0100",
        balance_text=balance_text,
        observed_at=_EPOCH + timedelta(seconds=130),
        observation_id=_CLOSING_RECEIPT,
    )


def test_futures_only_interval_and_delisted_zero_balance_match_without_false_match() -> None:
    """Certify a futures-only Spot interval with a delisted zero balance, failing on real drift.

    Given: Opening and closing Spot cuts holding a delisted zero balance alongside EUR and USD,
        and an interval containing only futures-wallet postings in ZUSD.
    When: compare_margin_cash runs on unchanged Spot totals, drifted Spot USD, and transfer rows.
    Then: Unchanged Spot totals match, any drifted Spot total mismatches, and transfers refuse.
    """
    assets: JsonObject = {
        **_ASSETS,
        "ZUSD": {"aclass": "currency", "altname": "USD", "decimals": 4, "status": "enabled"},
    }
    balances_json = json.dumps(
        {
            "XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "ZEUR": {"balance": "100.0000", "hold_trade": "0"},
            "ZUSD": {"balance": "20.0000", "hold_trade": "0"},
        }
    )
    futures_postings = (
        _futures_posting("fut-conv", "derivativesflexconversion", "105.0", "45.0000"),
        _futures_posting("fut-trade", "derivativesfuturestrade", "110.125", "44.8700"),
        _futures_posting("fut-fund", "derivativesfundingratechange", "115.5", "44.8600"),
    )
    opening = _cut(100, 4, _OPENING_RECEIPT, balances_json)
    closing = _cut(120, 4, _CLOSING_RECEIPT, balances_json)
    request = replace(
        _REQUEST,
        opening=opening,
        closing=closing,
        executions=(),
        native_assets=assets,
        native_window=replace(_NATIVE, postings=futures_postings),
    )
    certificate = compare_margin_cash(request)
    assert (certificate.status, certificate.reason) == ("matched", None)
    assert certificate.venue_ledger_ids == ()
    assert {row.asset.asset: row.actual for row in certificate.comparisons} == {
        "ZEUR": Decimal("100.0000"),
        "ZUSD": Decimal("20.0000"),
    }

    drifted_json = json.dumps(
        {
            "XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "ZEUR": {"balance": "100.0000", "hold_trade": "0"},
            "ZUSD": {"balance": "19.9999", "hold_trade": "0"},
        }
    )
    drifted = compare_margin_cash(
        replace(request, closing=_cut(120, 4, _CLOSING_RECEIPT, drifted_json))
    )
    assert (drifted.status, drifted.reason) == ("mismatched", "closing_balance_mismatch")

    for transfer_type in ("derivativescrossexchangetransfer", "transfer"):
        with_transfer = replace(
            request.native_window,
            postings=(
                *futures_postings,
                _futures_posting(transfer_type, transfer_type, "118.0", "44.8600"),
            ),
        )
        _assert_incomplete(replace(request, native_window=with_transfer), "unsupported_posting")

    for bad_futures in (
        replace(
            _futures_posting("bad-sub", "derivativesfuturestrade", "118.0", "44.8600"),
            subtype="spotfromfutures",
        ),
        replace(
            _futures_posting("bad-class", "derivativesfuturestrade", "118.0", "44.8600"),
            aclass="tokenized_asset",
        ),
    ):
        with_bad_shape = replace(request.native_window, postings=(*futures_postings, bad_futures))
        _assert_incomplete(replace(request, native_window=with_bad_shape), "unsupported_posting")


def test_spot_usd_trades_between_and_tied_with_futures_results_match_in_any_order() -> None:
    """Reconcile Spot ZUSD executions surrounded and timestamp-tied by futures ZUSD results.

    Given: Spot XRP-USD buy and sell executions whose ZUSD postings sit between and at the exact
        same timestamps as futures ZUSD postings carrying futures-wallet balances.
    When: compare_margin_cash evaluates the interval in oldest-first, newest-first, and mixed order.
    Then: Every ordering matches Spot ZUSD and XXRP totals and excludes futures IDs from manifest.
    """
    assets: JsonObject = {
        **_ASSETS,
        "ZUSD": {"aclass": "currency", "altname": "USD", "decimals": 4, "status": "enabled"},
    }
    pairs: JsonObject = {
        **_PAIRS,
        "XRP-USD": {
            "aclass_base": "currency",
            "base": "XXRP",
            "aclass_quote": "currency",
            "quote": "ZUSD",
        },
    }
    buy_xrp = replace(
        _posting("XXRP", "5.00000000", "0.00000000", "5.00000000"),
        venue_ledger_id="buy-xrp",
        refid="usd-buy",
        ledger_time_text="108.500",
    )
    buy_usd = replace(
        _posting("ZUSD", "-4.8800", "0.0200", "15.1000"),
        venue_ledger_id="buy-usd",
        refid="usd-buy",
        ledger_time_text="108.500",
    )
    sell_xrp = replace(
        _posting("XXRP", "-5.00000000", "0.00000000", "0.00000000"),
        venue_ledger_id="sell-xrp",
        refid="usd-sell",
        ledger_time_text="114.250",
    )
    sell_usd = replace(
        _posting("ZUSD", "5.0000", "0.0200", "20.0800"),
        venue_ledger_id="sell-usd",
        refid="usd-sell",
        ledger_time_text="114.250",
    )
    rows = (
        _futures_posting("fut-before", "derivativesflexconversion", "105.000", "45.0000"),
        buy_xrp,
        _futures_posting("fut-tied-buy", "derivativesfuturestrade", "108.500", "44.8500"),
        buy_usd,
        _futures_posting("fut-between", "derivativesfundingratechange", "111.000", "44.8400"),
        sell_xrp,
        sell_usd,
        _futures_posting("fut-tied-sell", "derivativesfuturestrade", "114.250", "45.1200"),
        _futures_posting("fut-after", "derivativesfundingratechange", "118.000", "45.1100"),
    )
    buy_exec = replace(
        _EXECUTION,
        scope_sequence=5,
        instrument="XRP-USD",
        refid="usd-buy",
        side="buy",
        size_decimal="5.00000000",
        counter_amount_decimal="4.88000000",
        fee_decimal="0.02000000",
        fee_asset="USD",
    )
    sell_exec = replace(
        buy_exec,
        scope_sequence=6,
        refid="usd-sell",
        side="sell",
        counter_amount_decimal="5.00000000",
    )
    opening_json = json.dumps(
        {
            "XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "ZUSD": {"balance": "20.0000", "hold_trade": "0"},
            "XXRP": {"balance": "0.00000000", "hold_trade": "0"},
        }
    )
    closing_json = json.dumps(
        {
            "XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "ZUSD": {"balance": "20.0800", "hold_trade": "0"},
            "XXRP": {"balance": "0.00000000", "hold_trade": "0"},
        }
    )
    request = MarginCashComparisonRequest(
        opening=_cut(100, 4, _OPENING_RECEIPT, opening_json),
        closing=_cut(120, 6, _CLOSING_RECEIPT, closing_json),
        native_window=replace(_NATIVE, postings=rows),
        executions=(buy_exec, sell_exec),
        native_assets=assets,
        native_pairs=pairs,
    )
    expected_ids = {"buy-xrp", "buy-usd", "sell-xrp", "sell-usd"}
    for order in (rows, rows[::-1], rows[::2] + rows[1::2]):
        certificate = compare_margin_cash(
            replace(request, native_window=replace(request.native_window, postings=order))
        )
        assert (certificate.status, certificate.reason) == ("matched", None)
        assert set(certificate.venue_ledger_ids) == expected_ids
        assert {row.asset.asset: row.actual for row in certificate.comparisons} == {
            "ZUSD": Decimal("20.0800"),
            "XXRP": Decimal("0.00000000"),
        }
