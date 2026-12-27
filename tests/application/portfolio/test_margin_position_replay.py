"""Offline Stage 2 acceptance and invariant tests for Kraken Spot margin replay."""

from copy import copy as shallow_copy
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashFill
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashPosting
from snapper.application.portfolio.margin_position_replay import MarginCut
from snapper.application.portfolio.margin_position_replay import MarginGrossPosition
from snapper.application.portfolio.margin_position_replay import MarginLotSnapshot
from snapper.application.portfolio.margin_position_replay import MarginNonPostingObservation
from snapper.application.portfolio.margin_position_replay import MarginPositionComparison
from snapper.application.portfolio.margin_position_replay import MarginRange
from snapper.application.portfolio.margin_position_replay import MarginReplay
from snapper.application.portfolio.margin_position_replay import MarginSettlementLink
from snapper.application.portfolio.margin_position_replay import MarginTradeFill
from snapper.application.portfolio.margin_position_replay import MarginUnmatchedVenueClosure
from snapper.application.portfolio.margin_position_replay import NativeMarginTrade
from snapper.application.portfolio.margin_position_replay import evaluate_margin_replay
from snapper.application.portfolio.margin_position_replay import verify_ledger_window_passes
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_EUR = CashAsset("spot", "currency", "ZEUR")
_EURC = CashAsset("spot", "currency", "EURC")
_XRP = CashAsset("spot", "currency", "XXRP")
_BTC = CashAsset("spot", "currency", "XXBT")
_SOLF = CashAsset("spot", "currency", "SOL.F")
_RULES = (
    CashHalfUpPolicy(_EUR, 4, 4),
    CashHalfUpPolicy(_EURC, 6, 6),
    CashHalfUpPolicy(_XRP, 8, 8),
    CashHalfUpPolicy(_BTC, 10, 10),
    CashHalfUpPolicy(_SOLF, 10, 10),
)


def _tamper[T](item: T, field: str, value: object) -> T:
    """Return a shallow copy with an out-of-contract runtime attribute value.

    Args:
        item: Frozen dataclass instance to copy.
        field: Attribute name to overwrite on the copy.
        value: Out-of-contract runtime value to inject.

    Returns:
        Shallow copy carrying the injected attribute value.
    """
    cloned = shallow_copy(item)
    object.__setattr__(cloned, field, value)
    return cloned


def _native_of(*fills: MarginTradeFill) -> tuple[NativeMarginTrade, ...]:
    """Build matching native Kraken trade projections for local margin fills.

    Args:
        fills: Local margin trade fills to mirror on the native side.

    Returns:
        Matching NativeMarginTrade records in the same order.
    """
    return tuple(
        NativeMarginTrade(
            refid=f.refid,
            market=f.market,
            side=f.side,
            leverage=f.leverage,
            size_text=f.size_text,
            closing=f.closing,
            opening_refid=f.opening_refid,
        )
        for f in fills
    )


def _entry(
    ledger_id: str,
    refid: str,
    when: str,
    kind: tuple[str, str, CashAsset],
    numbers: tuple[str, str, str],
) -> VenueLedgerEntryRecord:
    """Build one synthetic or recorded native Kraken ledger entry.

    Args:
        ledger_id: Unique venue ledger identifier.
        refid: Trade, rollover lot or settlement reference identifier.
        when: Unix timestamp decimal string.
        kind: Tuple of ledger_type, subtype and target CashAsset.
        numbers: Tuple of amount_text, fee_text and balance_text.

    Returns:
        Immutable VenueLedgerEntryRecord for primary live Kraken wallet.
    """
    ledger_type, subtype, asset = kind
    amount, fee, balance = numbers
    return VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid=refid,
        ledger_time_text=when,
        ledger_type=ledger_type,
        subtype=subtype,
        aclass=asset.aclass,
        asset=asset.asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=datetime.fromtimestamp(500, UTC),
        observation_id="obs-1",
    )


def _posting(
    ledger_id: str,
    refid: str,
    when: str,
    kind: tuple[str, str, CashAsset],
    numbers: tuple[str, str, str],
) -> CashPosting:
    """Wrap a native Kraken ledger entry in its balance stream.

    Args:
        ledger_id: Unique venue ledger identifier.
        refid: Trade, rollover lot or settlement reference identifier.
        when: Unix timestamp decimal string.
        kind: Tuple of ledger_type, subtype and target CashAsset.
        numbers: Tuple of amount_text, fee_text and balance_text.

    Returns:
        CashPosting bound to the asset stream.
    """
    return CashPosting(kind[2].stream, _entry(ledger_id, refid, when, kind, numbers))


def _flat_cut(
    cert_id: str,
    when: str,
    watermark: int,
    balances: tuple[CashBalance, ...],
) -> MarginCut:
    """Build a certified flat MarginCut for the primary wallet and scope.

    Args:
        cert_id: Certificate identifier for the cut.
        when: Unix timestamp decimal string.
        watermark: Local execution sequence watermark.
        balances: Certified opening or closing currency balances.

    Returns:
        Certified flat MarginCut with empty lots and gross positions.
    """
    return MarginCut(
        wallet_public_id="wallet",
        account_scope="kraken-spot-live",
        certificate_id=cert_id,
        time_text=when,
        source_watermark=watermark,
        balances=balances,
        gross_positions=(),
        certified=True,
    )


def _assert_incomplete(
    replay: MarginReplay,
    reason: str,
    *,
    withdraw: bool = False,
) -> None:
    """Verify that insufficient or conflicting evidence fails closed.

    Args:
        replay: Candidate margin replay bundle under test.
        reason: Expected deterministic refusal reason code.
        withdraw: Whether prior certificate authority must be revoked.
    """
    result = evaluate_margin_replay(replay)
    assert result.status == "incomplete"
    assert result.reason == reason
    assert result.cash_comparisons == ()
    assert result.position_comparisons == ()
    assert result.native_charge_deltas == ()
    assert result.withdraw_prior_authority is withdraw


def test_scenario_explicit_short_partial_then_flat_and_lot_continuity() -> None:
    """Replay a 2x leveraged short across opening, partial close and flat cuts.

    Given a 5.00000000 2x short opened without crediting sale principal to cash,
    When 2.00000000 closes at cut 2 and 3.00000000 closes at cut 3,
    Then affirmative basis proof, fee matching and closing per-lot continuity hold.
    """
    cut0 = _flat_cut("c0", "100", 0, (CashBalance(_EUR, "90.0000"), CashBalance(_XRP, "0")))
    open_fill = MarginTradeFill(
        "wallet", 1, "open-A", "XXRPZEUR", "sell", 2, "5.00000000", "0.0400", _EUR, False
    )
    p_open = _posting(
        "L-open", "open-A", "110", ("margin", "", _EUR), ("0.0000", "0.0400", "89.9600")
    )
    lot_c1 = MarginLotSnapshot(
        "open-A", "XXRPZEUR", "short", 2, "5.00000000", "5.00000000", basis_certified=True
    )
    cut1 = replace(
        cut0,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "89.9600"), CashBalance(_XRP, "0")),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "0", "5.00000000"),),
        lots=(lot_c1,),
    )
    res_open = evaluate_margin_replay(
        MarginReplay(
            cut0,
            cut1,
            MarginRange("c0", "c1", ("L-open",), certified=True, posting_rules=_RULES),
            (p_open,),
            margin_fills=(open_fill,),
            native_margin_trades=_native_of(open_fill),
        )
    )
    assert res_open.status == "matched"
    assert res_open.position_comparisons == (
        MarginPositionComparison(
            "XXRPZEUR", Decimal(0), Decimal(0), Decimal("5.00000000"), Decimal("5.00000000")
        ),
    )

    _assert_incomplete(
        MarginReplay(
            cut0,
            replace(cut1, lots=()),
            MarginRange("c0", "c1", ("L-open",), certified=True, posting_rules=_RULES),
            (p_open,),
            margin_fills=(open_fill,),
            native_margin_trades=_native_of(open_fill),
        ),
        "current_lot_gross_mismatch",
    )

    unproven_partial = MarginTradeFill(
        "wallet", 2, "close-1", "XXRPZEUR", "buy", 2, "2.00000000", "0.0200", _EUR, True, "open-A"
    )
    partial_fill = replace(unproven_partial, partial_basis_certified=True)
    p_part = _posting(
        "L-part", "close-1", "130", ("margin", "", _EUR), ("0.0100", "0.0200", "89.9500")
    )
    lot_c2 = MarginLotSnapshot(
        "open-A", "XXRPZEUR", "short", 2, "5.00000000", "3.00000000", basis_certified=True
    )
    cut2 = replace(
        cut0,
        certificate_id="c2",
        time_text="140",
        source_watermark=2,
        balances=(CashBalance(_EUR, "89.9500"), CashBalance(_XRP, "0")),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "0", "3.00000000"),),
        lots=(lot_c2,),
    )
    partial_replay = MarginReplay(
        cut1,
        cut2,
        MarginRange("c1", "c2", ("L-part",), certified=True, posting_rules=_RULES),
        (p_part,),
        margin_fills=(partial_fill,),
        native_margin_trades=_native_of(partial_fill),
    )
    assert evaluate_margin_replay(partial_replay).status == "matched"
    _assert_incomplete(
        replace(partial_replay, margin_fills=(unproven_partial,)),
        "margin_partial_close_basis_unproven",
    )

    final_fill = MarginTradeFill(
        "wallet",
        3,
        "close-2",
        "XXRPZEUR",
        "buy",
        2,
        "3.00000000",
        "0.0300",
        _EUR,
        True,
        "open-A",
        liability_extinguished=True,
    )
    p_final = _posting(
        "L-fin", "close-2", "150", ("margin", "", _EUR), ("-0.0050", "0.0300", "89.9150")
    )
    cut3 = replace(
        cut0,
        certificate_id="c3",
        time_text="160",
        source_watermark=3,
        balances=(CashBalance(_EUR, "89.9150"), CashBalance(_XRP, "0")),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "0", "0.00000000"),),
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                cut2,
                cut3,
                MarginRange("c2", "c3", ("L-fin",), certified=True, posting_rules=_RULES),
                (p_final,),
                margin_fills=(final_fill,),
                native_margin_trades=_native_of(final_fill),
            )
        ).status
        == "matched"
    )
    _assert_incomplete(
        MarginReplay(
            cut0,
            cut3,
            MarginRange(
                "c0", "c3", ("L-open", "L-part", "L-fin"), certified=True, posting_rules=_RULES
            ),
            (p_open, p_part, p_final),
            margin_fills=(open_fill, unproven_partial, final_fill),
            native_margin_trades=_native_of(open_fill, unproven_partial, final_fill),
        ),
        "margin_partial_close_basis_unproven",
    )


def test_closing_cut_lot_swap_and_reserved_anchor_refid_guards() -> None:
    """Detect swapped closing lots under equal gross totals and block anchor refid reuse.

    Given two open lots A and B of 5 each where local execution closes 2 of A,
    When the closing cut reports A=5 and B=3 or a closing fill reuses refid open-A,
    Then the swapped closing cut mismatches and the reused anchor refid stays incomplete.
    """
    lot_a = MarginLotSnapshot("open-A", "XXBTZEUR", "long", 2, "5", "5", basis_certified=True)
    lot_b = MarginLotSnapshot("open-B", "XXBTZEUR", "long", 2, "5", "5", basis_certified=True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.0000"),)),
        lots=(lot_a, lot_b),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "10", "0"),),
    )
    close_a = MarginTradeFill(
        "wallet",
        1,
        "close-A",
        "XXBTZEUR",
        "sell",
        2,
        "2",
        "1.0000",
        _EUR,
        True,
        "open-A",
        partial_basis_certified=True,
    )
    p_close = _posting(
        "L1", "close-A", "110", ("margin", "", _EUR), ("0.0000", "1.0000", "99.0000")
    )
    swapped_current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "99.0000"),),
        lots=(lot_a, replace(lot_b, remaining_size_text="3")),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "8", "0"),),
    )
    swapped_res = evaluate_margin_replay(
        MarginReplay(
            anchor,
            swapped_current,
            MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
            (p_close,),
            margin_fills=(close_a,),
            native_margin_trades=_native_of(close_a),
        )
    )
    assert swapped_res.status == "mismatched"
    assert swapped_res.reason == "lot_position_mismatch"

    correct_current = replace(
        swapped_current,
        lots=(replace(lot_a, remaining_size_text="3"), lot_b),
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                anchor,
                correct_current,
                MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
                (p_close,),
                margin_fills=(close_a,),
                native_margin_trades=_native_of(close_a),
            )
        ).status
        == "matched"
    )

    self_closing = replace(close_a, refid="open-A")
    _assert_incomplete(
        MarginReplay(
            anchor,
            correct_current,
            MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
            (replace(p_close, entry=replace(p_close.entry, refid="open-A")),),
            margin_fills=(self_closing,),
            native_margin_trades=_native_of(self_closing),
        ),
        "duplicate_execution",
    )


def test_scenarios_missing_link_overclose_and_opposing_gross_lots() -> None:
    """Refuse FIFO link guessing and over-closes, and detect netted opposing lots.

    Given two open lots or opposing long and short exposure on the same market,
    When a close omits opening_refid, exceeds remaining size, or shrinks both sides equally,
    Then missing links and over-closes stay incomplete and equal-net drift mismatches.
    """
    lot_a = MarginLotSnapshot("open-A", "XXBTZEUR", "long", 2, "2", "2", basis_certified=True)
    lot_b = MarginLotSnapshot("open-B", "XXBTZEUR", "long", 2, "2", "2", basis_certified=True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.0000"),)),
        lots=(lot_a, lot_b),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "4", "0"),),
    )
    unlinked_close = MarginTradeFill(
        "wallet", 1, "close-u", "XXBTZEUR", "sell", 2, "1", "1.0000", _EUR, True, None
    )
    p_close = _posting("L1", "close-u", "110", ("margin", "", _EUR), ("0", "1.0000", "99.0000"))
    current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "99.0000"),),
        lots=(replace(lot_a, remaining_size_text="1"), lot_b),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "3", "0"),),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
            (p_close,),
            margin_fills=(unlinked_close,),
            native_margin_trades=_native_of(unlinked_close),
        ),
        "margin_close_link_missing",
    )

    local_linked = replace(unlinked_close, opening_refid="open-A", partial_basis_certified=True)
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
            (p_close,),
            margin_fills=(local_linked,),
            native_margin_trades=_native_of(unlinked_close),
        ),
        "margin_close_link_missing",
    )

    tiny_lot = MarginLotSnapshot(
        "open-A", "XXBTZEUR", "long", 2, "0.10000000", "0.10000000", basis_certified=True
    )
    tiny_anchor = replace(
        anchor,
        lots=(tiny_lot,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.10000000", "0"),),
    )
    overclose = replace(unlinked_close, size_text="0.10000001", opening_refid="open-A")
    _assert_incomplete(
        MarginReplay(
            tiny_anchor,
            replace(current, lots=(), gross_positions=()),
            MarginRange("c0", "c1", ("L1",), certified=True, posting_rules=_RULES),
            (p_close,),
            margin_fills=(overclose,),
            native_margin_trades=_native_of(overclose),
        ),
        "margin_overclose",
    )

    opposing_anchor = replace(
        anchor,
        lots=(
            MarginLotSnapshot("open-L", "XXBTZEUR", "long", 2, "3", "3", basis_certified=True),
            MarginLotSnapshot("open-S", "XXBTZEUR", "short", 2, "3", "3", basis_certified=True),
        ),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "3", "3"),),
    )
    opposing_current = replace(
        opposing_anchor,
        certificate_id="c1",
        time_text="120",
        lots=(
            MarginLotSnapshot("open-L", "XXBTZEUR", "long", 2, "3", "2", basis_certified=True),
            MarginLotSnapshot("open-S", "XXBTZEUR", "short", 2, "3", "2", basis_certified=True),
        ),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "2", "2"),),
    )
    res_opposing = evaluate_margin_replay(
        MarginReplay(
            opposing_anchor,
            opposing_current,
            MarginRange("c0", "c1", (), certified=True),
            (),
        )
    )
    assert res_opposing.status == "mismatched"
    assert res_opposing.reason == "gross_position_mismatch"


def test_scenarios_charges_closures_and_resumed_page_version_binding() -> None:
    """Verify native charges, venue closures on both cuts and captured version binding.

    Given multi-asset native fees, venue closures on opening or closing cuts, and
    resumed pages with missing counts, altered fee/wallet/refid versions or duplicates,
    When evaluated offline,
    Then conflicts revoke authority immediately, missing page counts stay incomplete,
    and venue closures require witnessed reductions on known lots.
    """
    samples = margin_ledger_contract()
    sol_lot = MarginLotSnapshot("open-sol", "SOLEUR", "long", 4, "2", "2", basis_certified=True)
    btc_lot = MarginLotSnapshot(
        "leg-A-trade", "XXBTZEUR", "short", 2, "0.01", "0.01", basis_certified=True
    )
    anchor = replace(
        _flat_cut(
            "c0",
            "100",
            0,
            (
                CashBalance(_EUR, "50.0000"),
                CashBalance(_BTC, "0.01000000"),
                CashBalance(_SOLF, "1.0000"),
            ),
        ),
        lots=(sol_lot,),
        gross_positions=(MarginGrossPosition("SOLEUR", "2", "0"),),
    )
    open_btc = MarginTradeFill(
        "wallet", 1, "leg-A-trade", "XXBTZEUR", "sell", 2, "0.01", "0.00000123", _BTC, False
    )
    leg_a = _posting(
        "leg-A", "leg-A-trade", "110", ("margin", "", _BTC), ("0", "0.00000123", "0.00999877")
    )
    leg_b = _posting("leg-B", "open-sol", "115", ("rollover", "", _SOLF), ("0", "0.0001", "0.9999"))
    observations = (
        MarginNonPostingObservation("quote-1", "quoted_fee", "ZEUR", "0.12"),
        MarginNonPostingObservation("agg-1", "opening_aggregate", "ZEUR", "0.24"),
        *(
            MarginNonPostingObservation(
                acc.alias, "modeled_accrual", acc.amount_asset, "0.00102532"
            )
            for acc in samples.internal_accruals[:3]
        ),
    )
    current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(
            CashBalance(_EUR, "50.0000"),
            CashBalance(_BTC, "0.00999877"),
            CashBalance(_SOLF, "0.9999"),
        ),
        lots=(sol_lot, btc_lot),
        gross_positions=(
            MarginGrossPosition("SOLEUR", "2", "0"),
            MarginGrossPosition("XXBTZEUR", "0", "0.01"),
        ),
    )
    fee_replay = MarginReplay(
        anchor,
        current,
        MarginRange(
            "c0", "c1", ("leg-A", "leg-B"), certified=True, posting_rules=_RULES, reported_count=2
        ),
        (leg_a, leg_b),
        margin_fills=(open_btc,),
        native_margin_trades=_native_of(open_btc),
        non_posting_observations=observations,
    )
    res_fees = evaluate_margin_replay(fee_replay)
    assert res_fees.status == "matched"
    assert dict(res_fees.native_charge_deltas) == {
        "SOL.F": Decimal("-0.0001"),
        "XXBT": Decimal("-0.00000123"),
    }

    wrong_local_fee = replace(open_btc, fee_text="0.00000223")
    fee_diff_res = evaluate_margin_replay(
        replace(
            fee_replay,
            margin_fills=(wrong_local_fee,),
            native_margin_trades=_native_of(wrong_local_fee),
        )
    )
    assert fee_diff_res.status == "mismatched"
    assert fee_diff_res.reason == "execution_ledger_mismatch"

    _assert_incomplete(
        MarginReplay(
            replace(
                anchor,
                unmatched_venue_closures=(
                    MarginUnmatchedVenueClosure("open-sol", "forced_liquidation", "0", False),
                ),
            ),
            replace(anchor, certificate_id="c1", time_text="120"),
            MarginRange("c0", "c1", (), certified=True),
            (),
        ),
        "forced_liquidation_unlinked",
    )

    for closure, c_reason in (
        (
            MarginUnmatchedVenueClosure("open-sol", "forced_liquidation", "0", False),
            "forced_liquidation_unlinked",
        ),
        (
            MarginUnmatchedVenueClosure("open-sol", "forced_liquidation", "0", True),
            "forced_liquidation_quantity_mismatch",
        ),
        (
            MarginUnmatchedVenueClosure("missing", "forced_liquidation", "0", True),
            "forced_liquidation_lot_unknown",
        ),
    ):
        _assert_incomplete(
            MarginReplay(
                anchor,
                replace(
                    anchor,
                    certificate_id="c1",
                    time_text="120",
                    unmatched_venue_closures=(closure,),
                ),
                MarginRange("c0", "c1", (), certified=True),
                (),
            ),
            c_reason,
        )

    unproven_close = MarginTradeFill(
        "wallet", 1, "close-sol", "SOLEUR", "sell", 4, "2", "0.0000", _EUR, True, "open-sol"
    )
    p_zero = _posting("L-zero", "close-sol", "110", ("margin", "", _EUR), ("0", "0", "50.0000"))
    flat_current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        lots=(),
        gross_positions=(MarginGrossPosition("SOLEUR", "0", "0"),),
        unmatched_venue_closures=(
            MarginUnmatchedVenueClosure("open-sol", "unattributed_venue_close", "0", True),
        ),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_current,
            MarginRange("c0", "c1", ("L-zero",), certified=True, posting_rules=_RULES),
            (p_zero,),
            margin_fills=(unproven_close,),
            native_margin_trades=_native_of(unproven_close),
        ),
        "margin_liability_extinction_unproven",
    )
    proven_close = replace(unproven_close, liability_extinguished=True)
    proven_closure_replay = MarginReplay(
        anchor,
        flat_current,
        MarginRange("c0", "c1", ("L-zero",), certified=True, posting_rules=_RULES),
        (p_zero,),
        margin_fills=(proven_close,),
        native_margin_trades=_native_of(proven_close),
    )
    assert evaluate_margin_replay(proven_closure_replay).status == "matched"
    dup_closures = flat_current.unmatched_venue_closures * 2
    _assert_incomplete(
        replace(
            proven_closure_replay,
            current=replace(flat_current, unmatched_venue_closures=dup_closures),
        ),
        "duplicate_venue_closure",
    )


def test_resumed_page_conflicts_missing_counts_and_observation_idempotence() -> None:
    """Verify resumed-page version binding, missing count refusal and idempotent repeats.

    Given captured pages with conflicting duplicates, stale replay rows, missing
    provider counts, or identical rows with different observation metadata,
    When evaluated offline,
    Then conflicts revoke authority, missing counts refuse, and identical repeats pass.
    """
    sol_lot = MarginLotSnapshot("open-sol", "SOLEUR", "long", 4, "2", "2", basis_certified=True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "50.0000"),)),
        lots=(sol_lot,),
        gross_positions=(MarginGrossPosition("SOLEUR", "2", "0"),),
    )
    row_a = _entry("A", "open-sol", "105", ("rollover", "", _EUR), ("1", "0", "51.0000"))
    row_b_v1 = _entry("B", "open-sol", "106", ("rollover", "", _EUR), ("2", "0", "53.0000"))
    row_b_v2 = replace(row_b_v1, fee_text="0.0100", balance_text="52.9900")
    row_b_v3 = replace(row_b_v1, wallet_public_id="other")
    row_c = _entry("C", "open-sol", "107", ("rollover", "", _EUR), ("3", "0", "56.0000"))

    conflict_passes = ((row_a, row_b_v1), (row_b_v2, row_c), (row_b_v3,), ())
    assert not verify_ledger_window_passes(4, conflict_passes).valid
    assert not verify_ledger_window_passes(None, ((row_a,),)).valid
    assert verify_ledger_window_passes(None, ()).valid

    _assert_incomplete(
        MarginReplay(
            None,
            replace(anchor, certified=False),
            MarginRange(
                "c0",
                "c1",
                ("A", "B", "C"),
                certified=False,
                reported_count=4,
                capture_passes=conflict_passes,
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        ),
        "source_version_conflict",
        withdraw=True,
    )

    for mutated_b in (
        row_b_v2,
        row_b_v3,
        replace(row_b_v1, refid="other-ref"),
    ):
        _assert_incomplete(
            MarginReplay(
                anchor,
                replace(anchor, certificate_id="c1", time_text="120"),
                MarginRange(
                    "c0",
                    "c1",
                    ("A", "B", "C"),
                    certified=True,
                    reported_count=3,
                    capture_passes=((row_c, mutated_b), (mutated_b, row_a)),
                ),
                tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
            ),
            "source_version_conflict",
            withdraw=True,
        )

    reobserved_b = replace(
        row_b_v1, observation_id="obs-2", observed_at=datetime.fromtimestamp(505, UTC)
    )
    newest_first_passes = ((row_c, reobserved_b), (row_b_v1, row_a), ())
    end_cut = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        balances=(CashBalance(_EUR, "56.0000"),),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            end_cut,
            MarginRange(
                "c0", "c1", ("A", "B", "C"), certified=True, capture_passes=newest_first_passes
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        ),
        "native_count_unexplained",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            end_cut,
            MarginRange(
                "c0",
                "c1",
                ("A", "B", "C"),
                certified=True,
                reported_count=4,
                capture_passes=newest_first_passes,
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        ),
        "native_count_unexplained",
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                anchor,
                end_cut,
                MarginRange(
                    "c0",
                    "c1",
                    ("A", "B", "C"),
                    certified=True,
                    reported_count=3,
                    capture_passes=newest_first_passes,
                ),
                tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
            )
        ).status
        == "matched"
    )


def test_recorded_t5_to_t8_conversions_and_one_sided_conversion_refusal() -> None:
    """Replay recorded T5..T8 with quantized EURC fees and reject one-sided conversions.

    Given T5..T8 with 8-decimal trade fee_value rounding half-up to 6-decimal EURC fees,
    When local fills and two-sided conversions agree or are tampered with,
    Then the intact replay matches, tampered sizes mismatch, and one-sided conversions refuse.
    """
    samples = margin_ledger_contract()
    by_alias = {row.alias: row for row in samples.ledgers}
    trades = {row.alias: row for row in samples.trades}
    ordered_aliases = ("L9", "L10", "L11", "L12", "L15", "L16", "L14", "L13", "L19", "L18", "L17")
    stamps = {"T5": "105", "T6": "106", "T7": "107", "T8": "108"}
    postings = tuple(
        _posting(
            alias,
            by_alias[alias].refid,
            stamps[by_alias[alias].refid],
            (
                by_alias[alias].type,
                by_alias[alias].subtype,
                CashAsset("spot", "currency", by_alias[alias].asset),
            ),
            (by_alias[alias].amount, by_alias[alias].fee, by_alias[alias].balance),
        )
        for alias in ordered_aliases
    )
    cash_fills = (
        CashFill(
            "wallet", 1, "T5", _XRP, _EUR, "buy", "5.00000000", "4.88145000", "0.01952580", _EUR
        ),
        CashFill(
            "wallet", 2, "T6", _XRP, _EUR, "sell", "4.99999999", "4.88480001", "0.01953920", _EUR
        ),
    )
    margin_fills = (
        MarginTradeFill(
            "wallet",
            3,
            "T7",
            "XXRPZEUR",
            "buy",
            3,
            "5.00000000",
            trades["T7"].fee_value,
            _EURC,
            False,
        ),
        MarginTradeFill(
            "wallet",
            4,
            "T8",
            "XXRPZEUR",
            "sell",
            3,
            "5.00000000",
            trades["T8"].fee_value,
            _EURC,
            True,
            opening_refid="T7",
            liability_extinguished=True,
        ),
    )
    anchor = _flat_cut(
        "c0",
        "100",
        0,
        (CashBalance(_EUR, "90.0503"), CashBalance(_XRP, "0"), CashBalance(_EURC, "0")),
    )
    current = _flat_cut(
        "c1",
        "120",
        4,
        (CashBalance(_EUR, "89.9353"), CashBalance(_XRP, "0"), CashBalance(_EURC, "0")),
    )
    interval = MarginRange(
        "c0",
        "c1",
        ordered_aliases,
        certified=True,
        posting_rules=_RULES,
        reported_count=len(ordered_aliases),
        capture_passes=(tuple(reversed(tuple(p.entry for p in postings))),),
    )
    replay = MarginReplay(
        anchor,
        current,
        interval,
        postings,
        cash_fills,
        margin_fills,
        _native_of(*margin_fills),
    )
    result = evaluate_margin_replay(replay)
    assert result.status == "matched"

    tampered_local = (
        replace(margin_fills[0], size_text="4.00000000"),
        replace(margin_fills[1], size_text="4.00000000"),
    )
    tampered_res = evaluate_margin_replay(replace(replay, margin_fills=tampered_local))
    assert tampered_res.status == "mismatched"
    assert tampered_res.reason == "execution_ledger_mismatch"

    one_sided_anchor = _flat_cut(
        "c0", "100", 0, (CashBalance(_EUR, "90.0000"), CashBalance(_EURC, "9.000000"))
    )
    one_sided_current = replace(
        one_sided_anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "90.0000"), CashBalance(_EURC, "0.000000")),
        lots=(MarginLotSnapshot("T7", "XXRPZEUR", "buy" if False else "long", 3, "5", "5", True),),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "5", "0"),),
    )
    f_t7 = MarginTradeFill("wallet", 1, "T7", "XXRPZEUR", "buy", 3, "5", "0.0000", _EUR, False)
    p_conv_only_debit = _posting(
        "c-debit", "T7", "110", ("collateralconversion", "", _EURC), ("-9.000000", "0", "0.000000")
    )
    p_m_zero = _posting("m-zero", "T7", "110", ("margin", "", _EUR), ("0", "0", "90.0000"))
    _assert_incomplete(
        MarginReplay(
            one_sided_anchor,
            one_sided_current,
            MarginRange("c0", "c1", ("c-debit", "m-zero"), certified=True, posting_rules=_RULES),
            (p_conv_only_debit, p_m_zero),
            margin_fills=(f_t7,),
            native_margin_trades=_native_of(f_t7),
        ),
        "invalid_collateral_conversion",
    )


def test_recorded_unlinked_closes_rollovers_r1_and_zero_settlement_rules() -> None:
    """Verify recorded T9..T16, R1 settlement, zero-size settlements and event ordering.

    Given margin_ledger_slice1.json excerpts and out-of-order or zero-qty settlement probes,
    When zero-size settlement targets an open lot vs a trade-closed lot, or rollovers misfire,
    Then open-lot zero settlements and out-of-order charges refuse while valid cases match.
    """
    samples = margin_ledger_contract()
    by_alias = {row.alias: row for row in samples.ledgers}
    trades = {row.alias: row for row in samples.trades}

    t11_t12_fills = (
        MarginTradeFill(
            "wallet", 1, "T11", "XXRPZEUR", "sell", 3, "5", trades["T11"].fee_value, _EUR, False
        ),
        MarginTradeFill(
            "wallet",
            2,
            "T12",
            "XXRPZEUR",
            "buy",
            3,
            "5",
            trades["T12"].fee_value,
            _EUR,
            True,
            opening_refid=trades["T12"].opening_trade_alias,
        ),
    )
    _assert_incomplete(
        MarginReplay(
            _flat_cut("c0", "100", 0, (CashBalance(_EUR, "89.8906"),)),
            _flat_cut("c1", "120", 2, (CashBalance(_EUR, "89.8129"),)),
            MarginRange("c0", "c1", ("L26", "L27"), certified=True, posting_rules=_RULES),
            (
                _posting(
                    "L26", "T11", "110", ("margin", "", _EUR), ("0.0000", "0.0399", "89.8507")
                ),
                _posting(
                    "L27", "T12", "115", ("margin", "", _EUR), ("0.0012", "0.0390", "89.8129")
                ),
            ),
            margin_fills=t11_t12_fills,
            native_margin_trades=_native_of(*t11_t12_fills),
        ),
        "margin_close_link_missing",
    )

    syn = samples.synthetic_native_rollover
    lot_t16 = MarginLotSnapshot("T16", "SOLEUR", "long", 4, "10", "10", basis_certified=True)
    lot_syn = MarginLotSnapshot(syn.refid, "XXRPZEUR", "short", 2, "5", "5", basis_certified=True)
    lot_t15 = MarginLotSnapshot("T15", "XXBTZEUR", "short", 2, "0.01", "0.01", basis_certified=True)
    roll_anchor = replace(
        _flat_cut(
            "c0",
            "100",
            0,
            (
                CashBalance(_EUR, "956.6685"),
                CashBalance(_BTC, "0.5000000000"),
                CashBalance(_SOLF, "2.0315323800"),
                CashBalance(_XRP, "0.0000000001"),
            ),
        ),
        lots=(lot_t16, lot_syn),
        gross_positions=(
            MarginGrossPosition("SOLEUR", "10", "0"),
            MarginGrossPosition("XXRPZEUR", "0", "5"),
        ),
    )
    open_t15 = MarginTradeFill(
        "wallet", 1, "T15", "XXBTZEUR", "sell", 2, "0.01", "0.0013500000", _BTC, False
    )
    p_l31 = _posting(
        "L31",
        "T15",
        "105",
        ("margin", "", _BTC),
        (by_alias["L31"].amount, by_alias["L31"].fee, by_alias["L31"].balance),
    )
    p_l30 = _posting(
        "L30",
        "T15",
        "106",
        ("rollover", "", _EUR),
        (by_alias["L30"].amount, by_alias["L30"].fee, by_alias["L30"].balance),
    )
    p_l32 = _posting(
        "L32",
        "T16",
        "107",
        ("rollover", "", _SOLF),
        (by_alias["L32"].amount, by_alias["L32"].fee, by_alias["L32"].balance),
    )
    p_syn = _posting(
        syn.alias, syn.refid, "108", ("rollover", "", _XRP), (syn.amount, syn.fee, syn.balance)
    )
    roll_current = replace(
        roll_anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(
            CashBalance(_EUR, "956.6212"),
            CashBalance(_BTC, "0.4986500000"),
            CashBalance(_SOLF, "2.0306912700"),
            CashBalance(_XRP, "0.0000000000"),
        ),
        lots=(lot_t16, lot_syn, lot_t15),
        gross_positions=(
            MarginGrossPosition("SOLEUR", "10", "0"),
            MarginGrossPosition("XXRPZEUR", "0", "5"),
            MarginGrossPosition("XXBTZEUR", "0", "0.01"),
        ),
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                roll_anchor,
                roll_current,
                MarginRange(
                    "c0",
                    "c1",
                    ("L31", "L30", "L32", syn.alias),
                    certified=True,
                    posting_rules=_RULES,
                ),
                (p_l31, p_l30, p_l32, p_syn),
                margin_fills=(open_t15,),
                native_margin_trades=_native_of(open_t15),
            )
        ).status
        == "matched"
    )

    _assert_incomplete(
        MarginReplay(
            roll_anchor,
            roll_current,
            MarginRange(
                "c0", "c1", ("L30", "L31", "L32", syn.alias), certified=True, posting_rules=_RULES
            ),
            (
                replace(p_l30, entry=replace(p_l30.entry, ledger_time_text="104")),
                p_l31,
                p_l32,
                p_syn,
            ),
            margin_fills=(open_t15,),
            native_margin_trades=_native_of(open_t15),
        ),
        "rollover_lot_unattributed",
    )

    _assert_incomplete(
        MarginReplay(
            roll_anchor,
            roll_current,
            MarginRange(
                "c0", "c1", ("L31", "L30", "L32", syn.alias), certified=True, posting_rules=_RULES
            ),
            (
                p_l31,
                replace(p_l30, entry=replace(p_l30.entry, ledger_time_text="105")),
                p_l32,
                p_syn,
            ),
            margin_fills=(open_t15,),
            native_margin_trades=_native_of(open_t15),
        ),
        "lifecycle_order_unproven",
    )


def test_r1_settlement_partial_basis_and_post_trade_zero_settlement() -> None:
    """Verify R1 settlement links, partial settlement basis and zero-quantity settlement rules.

    Given recorded R1 settled postings and a zero-quantity settlement link,
    When zero-quantity settlement targets an open lot versus a trade-closed lot,
    Then open-lot zero settlements refuse while post-close zero settlements extinguish liability.
    """
    samples = margin_ledger_contract()
    by_alias = {row.alias: row for row in samples.ledgers}
    lot_r1 = MarginLotSnapshot(
        "lot-r1", "XXBTZEUR", "long", 2, "0.0054014300", "0.0054014300", basis_certified=True
    )
    r1_anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "8.3723"), CashBalance(_BTC, "0.1573507097"))),
        lots=(lot_r1,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.0054014300", "0"),),
    )
    r1_postings = (
        _posting(
            "L34",
            "R1",
            "110",
            ("settled", "", _BTC),
            (by_alias["L34"].amount, by_alias["L34"].fee, by_alias["L34"].balance),
        ),
        _posting(
            "L33",
            "R1",
            "111",
            ("settled", "", _EUR),
            (by_alias["L33"].amount, by_alias["L33"].fee, by_alias["L33"].balance),
        ),
    )
    r1_current = _flat_cut(
        "c1", "120", 0, (CashBalance(_EUR, "0.0000"), CashBalance(_BTC, "0.1627521397"))
    )
    unlinked_r1 = MarginReplay(
        r1_anchor,
        r1_current,
        MarginRange("c0", "c1", ("L34", "L33"), certified=True, posting_rules=_RULES),
        r1_postings,
    )
    _assert_incomplete(unlinked_r1, "settlement_liability_unproven")

    zero_on_open = MarginSettlementLink("R1", "lot-r1", "0", liability_extinguished=True)
    _assert_incomplete(
        replace(unlinked_r1, settlements=(zero_on_open,)), "settlement_liability_unproven"
    )

    unproven_link = MarginSettlementLink(
        "R1", "lot-r1", "0.0054014300", liability_extinguished=False
    )
    _assert_incomplete(
        replace(unlinked_r1, settlements=(unproven_link,)), "settlement_liability_unproven"
    )

    proven_link = replace(unproven_link, liability_extinguished=True)
    assert (
        evaluate_margin_replay(replace(unlinked_r1, settlements=(proven_link,))).status == "matched"
    )

    close_trade = MarginTradeFill(
        "wallet",
        1,
        "close-r1",
        "XXBTZEUR",
        "sell",
        2,
        "0.0054014300",
        "0.0000",
        _EUR,
        True,
        "lot-r1",
        liability_extinguished=False,
    )
    p_close_r1 = _posting("L-cr1", "close-r1", "105", ("margin", "", _EUR), ("0", "0", "8.3723"))
    assert (
        evaluate_margin_replay(
            MarginReplay(
                r1_anchor,
                replace(r1_current, source_watermark=1),
                MarginRange(
                    "c0", "c1", ("L-cr1", "L34", "L33"), certified=True, posting_rules=_RULES
                ),
                (p_close_r1, *r1_postings),
                margin_fills=(close_trade,),
                native_margin_trades=_native_of(close_trade),
                settlements=(zero_on_open,),
            )
        ).status
        == "matched"
    )

    roll_after_r1 = _posting(
        "L-after", "lot-r1", "115", ("rollover", "", _EUR), ("0", "0", "0.0000")
    )
    _assert_incomplete(
        MarginReplay(
            r1_anchor,
            r1_current,
            MarginRange("c0", "c1", ("L34", "L33", "L-after"), certified=True),
            (*r1_postings, roll_after_r1),
            settlements=(proven_link,),
        ),
        "rollover_after_lot_closed",
    )

    open_r1_later = MarginTradeFill(
        "wallet", 1, "lot-r1", "XXBTZEUR", "buy", 2, "0.0054014300", "0.0000", _EUR, False
    )
    p_open_later = _posting(
        "L-open-r1", "lot-r1", "115", ("margin", "", _EUR), ("0.0000", "0.0000", "0.0000")
    )
    _assert_incomplete(
        MarginReplay(
            _flat_cut(
                "c0", "100", 0, (CashBalance(_EUR, "8.3723"), CashBalance(_BTC, "0.1573507097"))
            ),
            replace(r1_current, source_watermark=1),
            MarginRange(
                "c0", "c1", ("L34", "L33", "L-open-r1"), certified=True, posting_rules=_RULES
            ),
            (*r1_postings, p_open_later),
            margin_fills=(open_r1_later,),
            native_margin_trades=_native_of(open_r1_later),
            settlements=(proven_link,),
        ),
        "settlement_lot_unknown",
    )

    big_lot = MarginLotSnapshot(
        "lot-r1", "XXBTZEUR", "long", 2, "0.0100000000", "0.0100000000", basis_certified=True
    )
    rem_lot = MarginLotSnapshot(
        "lot-r1", "XXBTZEUR", "long", 2, "0.0100000000", "0.0045985700", basis_certified=True
    )
    partial_r1_anchor = replace(
        r1_anchor,
        lots=(big_lot,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.0100000000", "0"),),
    )
    partial_r1_current = replace(
        r1_current,
        lots=(rem_lot,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.0045985700", "0"),),
    )
    _assert_incomplete(
        MarginReplay(
            partial_r1_anchor,
            partial_r1_current,
            MarginRange("c0", "c1", ("L34", "L33"), certified=True),
            r1_postings,
            settlements=(proven_link,),
        ),
        "margin_partial_close_basis_unproven",
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                partial_r1_anchor,
                partial_r1_current,
                MarginRange("c0", "c1", ("L34", "L33"), certified=True),
                r1_postings,
                settlements=(replace(proven_link, partial_basis_certified=True),),
            )
        ).status
        == "matched"
    )


def test_cut_lot_and_observation_validation_guards() -> None:
    """Exercise cut, inventory, opening-lot, manifest and observation refusal branches.

    Given malformed identities, watermarks, asset classes, cuts or non-posting observations,
    When evaluated offline,
    Then every invalid boundary fails closed with its deterministic refusal reason.
    """
    base_anchor = _flat_cut("c0", "100", 0, (CashBalance(_EUR, "10"),))
    base_current = _flat_cut("c1", "120", 0, (CashBalance(_EUR, "10"),))
    empty = MarginReplay(
        base_anchor,
        base_current,
        MarginRange("c0", "c1", (), certified=True),
        (),
    )
    _assert_incomplete(replace(empty, anchor=None), "missing_anchor")
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, wallet_public_id=" bad ")), "invalid_identity"
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, time_text="1e2")), "invalid_decimal"
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, certified=False)), "uncertified_cut"
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, source_watermark=True)), "invalid_watermark"
    )
    _assert_incomplete(
        replace(
            empty,
            anchor=replace(
                base_anchor, balances=(CashBalance(CashAsset("spot", "equity", "SPY"), "1"),)
            ),
        ),
        "unsupported_asset_class",
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, balances=base_anchor.balances * 2)),
        "duplicate_balance",
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, balances=(CashBalance(_EUR, "-1"),))),
        "negative_balance",
    )
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, balances=())), "missing_inventory"
    )
    _assert_incomplete(
        replace(empty, current=replace(base_current, wallet_public_id="other")),
        "account_scope_mismatch",
    )
    _assert_incomplete(
        replace(empty, interval=MarginRange("c0", "c1", (), certified=False)),
        "uncertified_range",
    )
    _assert_incomplete(
        replace(empty, current=replace(base_current, time_text="100")),
        "invalid_cut_order",
    )
    _assert_incomplete(
        replace(empty, current=replace(base_current, balances=(CashBalance(_BTC, "0"),))),
        "inventory_coverage",
    )
    _assert_incomplete(
        replace(empty, interval=MarginRange("c0", "c1", (), certified=True, reported_count=1)),
        "native_count_unexplained",
    )
    row = _entry("A", "r1", "110", ("rollover", "", _EUR), ("0", "0", "10"))
    _assert_incomplete(
        replace(
            empty,
            interval=MarginRange(
                "c0", "c1", (), certified=True, reported_count=1, capture_passes=((row,),)
            ),
            postings=(_posting("X", "r1", "110", ("rollover", "", _EUR), ("0", "0", "10")),),
        ),
        "invalid_manifest",
    )
    bad_obs = MarginNonPostingObservation("o1", "quoted_fee", "ZEUR", "1")
    _assert_incomplete(
        replace(empty, non_posting_observations=(bad_obs, bad_obs)),
        "duplicate_observation",
    )
    _assert_incomplete(
        replace(empty, non_posting_observations=(_tamper(bad_obs, "kind", "unknown"),)),
        "invalid_observation",
    )

    dup_pos = (MarginGrossPosition("XXBTZEUR", "0", "0"), MarginGrossPosition("XXBTZEUR", "0", "0"))
    _assert_incomplete(
        replace(empty, anchor=replace(base_anchor, gross_positions=dup_pos)),
        "duplicate_market_position",
    )
    _assert_incomplete(
        replace(
            empty,
            anchor=replace(
                base_anchor, gross_positions=(MarginGrossPosition("XXBTZEUR", "-1", "0"),)
            ),
        ),
        "negative_position",
    )
    _assert_incomplete(
        replace(
            empty,
            anchor=replace(
                base_anchor, gross_positions=(MarginGrossPosition("XXBTZEUR", "1", "0"),)
            ),
        ),
        "anchor_lot_gross_mismatch",
    )
    zero_gross_ok = replace(
        empty,
        anchor=replace(base_anchor, gross_positions=(MarginGrossPosition("XXBTZEUR", "0", "0"),)),
    )
    assert evaluate_margin_replay(zero_gross_ok).status == "matched"

    _assert_incomplete(
        replace(
            empty,
            current=replace(
                base_current,
                unmatched_venue_closures=(
                    MarginUnmatchedVenueClosure("L1", "forced_liquidation", "-1", True),
                ),
            ),
        ),
        "invalid_lot_quantity",
    )


@pytest.mark.parametrize(
    ("lot", "gross", "reason"),
    [
        (
            _tamper(MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1", True), "side", "flat"),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "invalid_side",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 1, "1", "1", True),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "invalid_margin_leverage",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "2", True),
            (MarginGrossPosition("XXBTZEUR", "2", "0"),),
            "invalid_lot_quantity",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1"),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "margin_partial_close_basis_unproven",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1", True),
            (MarginGrossPosition("XXBTZEUR", "2", "0"),),
            "anchor_lot_gross_mismatch",
        ),
    ],
)
def test_opening_lot_snapshot_invariants(
    lot: MarginLotSnapshot,
    gross: tuple[MarginGrossPosition, ...],
    reason: str,
) -> None:
    """Reject invalid opening margin lot snapshots at the anchor boundary.

    Given an opening cut carrying a malformed or uncertified MarginLotSnapshot,
    When evaluate_margin_replay inspects the opening cut,
    Then the replay refuses certification with the expected reason code.

    Args:
        lot: Candidate opening MarginLotSnapshot under test.
        gross: Gross position observation paired with the cut.
        reason: Expected incomplete refusal reason.
    """
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "10"),)),
        lots=(lot,),
        gross_positions=gross,
    )
    current = _flat_cut("c1", "120", 0, (CashBalance(_EUR, "10"),))
    _assert_incomplete(
        MarginReplay(anchor, current, MarginRange("c0", "c1", (), certified=True), ()),
        reason,
    )
    valid_lot = MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1", True)
    dup_anchor = replace(
        anchor,
        lots=(valid_lot, valid_lot),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "2", "0"),),
    )
    _assert_incomplete(
        MarginReplay(dup_anchor, current, MarginRange("c0", "c1", (), certified=True), ()),
        "duplicate_opening_lot",
    )


def test_execution_sequence_and_margin_spec_validation_branches() -> None:
    """Exercise local sequence type, posting rule, cash fill and margin spec guards.

    Given invalid sequence types, duplicate rules, malformed cash fills or margin specs,
    When evaluated offline,
    Then no TypeError escapes and every structural fault returns incomplete.
    """
    lot1 = MarginLotSnapshot("open-1", "XXBTZEUR", "long", 2, "1.00", "1.00", True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.00"), CashBalance(_BTC, "1.00"))),
        lots=(lot1,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "1.00", "0"),),
    )
    current = replace(anchor, certificate_id="c1", time_text="120", source_watermark=1)
    rules = (CashHalfUpPolicy(_BTC, 2, 2), CashHalfUpPolicy(_EUR, 2, 2))
    base_iv = MarginRange("c0", "c1", (), certified=True, posting_rules=rules)

    _assert_incomplete(MarginReplay(anchor, current, base_iv, ()), "missing_executions")
    m_open = MarginTradeFill(
        "wallet", 1, "m-open", "XXBTZEUR", "buy", 2, "1.00", "0.00", _EUR, False
    )
    non_int_seq = _tamper(m_open, "scope_sequence", None)
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(current, source_watermark=2),
            base_iv,
            (),
            margin_fills=(m_open, non_int_seq),
        ),
        "execution_gap",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_iv, posting_rules=(rules[0], rules[0])),
            (),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "duplicate_posting_rule",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_iv, posting_rules=(CashHalfUpPolicy(_BTC, -1, 2),)),
            (),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "invalid_posting_precision",
    )
    _assert_incomplete(
        MarginReplay(anchor, current, base_iv, (), margin_fills=(m_open,)),
        "unmatched_native_margin_trade",
    )
    nt_open = _native_of(m_open)[0]
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            base_iv,
            (),
            margin_fills=(m_open,),
            native_margin_trades=(nt_open, nt_open),
        ),
        "duplicate_native_margin_trade",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(current, source_watermark=0),
            base_iv,
            (),
            native_margin_trades=(nt_open,),
        ),
        "unmatched_native_margin_trade",
    )

    cash_sell = CashFill("wallet", 1, "c-sell", _BTC, _EUR, "sell", "1.00", "10.00", "0.01", _BTC)
    for bad_cash, reason in (
        (replace(cash_sell, wallet_public_id="other"), "foreign_fill"),
        (replace(cash_sell, scope_sequence=2), "execution_gap"),
        (replace(cash_sell, leverage=2), "margin_execution_in_cash_fills"),
        (_tamper(cash_sell, "side", "hold"), "invalid_side"),
        (replace(cash_sell, quote=_BTC), "invalid_pair"),
        (replace(cash_sell, fee_asset=_XRP), "unsupported_fee_asset"),
        (replace(cash_sell, size_text="0"), "invalid_fill"),
        (replace(cash_sell, size_text="0.001"), "zero_posted_amount"),
    ):
        _assert_incomplete(
            MarginReplay(anchor, current, base_iv, (), cash_fills=(bad_cash,)),
            reason,
        )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_iv, posting_rules=(rules[0],)),
            (),
            cash_fills=(cash_sell,),
        ),
        "missing_posting_rule",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(current, source_watermark=2),
            base_iv,
            (),
            cash_fills=(cash_sell, replace(cash_sell, scope_sequence=2)),
        ),
        "duplicate_execution",
    )

    for bad_margin, m_reason in (
        (_tamper(m_open, "side", "hold"), "invalid_side"),
        (replace(m_open, leverage=1), "invalid_margin_leverage"),
        (replace(m_open, size_text="0"), "invalid_fill"),
        (replace(m_open, opening_refid="open-1"), "unexpected_opening_link"),
        (replace(m_open, fee_text="-0.01"), "invalid_fill"),
        (
            replace(m_open, fee_asset=CashAsset("spot", "equity", "SPY")),
            "unsupported_asset_class",
        ),
        (replace(m_open, fee_asset=_XRP), "missing_posting_rule"),
    ):
        _assert_incomplete(
            MarginReplay(anchor, current, base_iv, (), margin_fills=(bad_margin,)),
            m_reason,
        )


def test_posting_lifecycle_duplicate_legs_and_mismatch_branches() -> None:
    """Exercise runtime margin, duplicate-leg, split-time and mismatch branches.

    Given valid boundaries with duplicate margin rows, split timestamps, wrong fee
    assets or economic mismatches,
    When evaluated offline,
    Then duplicate rows and structural faults refuse while complete differences mismatch.
    """
    lot1 = MarginLotSnapshot("open-1", "XXBTZEUR", "long", 2, "1.00", "1.00", True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.00"), CashBalance(_BTC, "1.00"))),
        lots=(lot1,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "1.00", "0"),),
    )
    current = replace(anchor, certificate_id="c1", time_text="120", source_watermark=1)
    rules = (CashHalfUpPolicy(_BTC, 2, 2), CashHalfUpPolicy(_EUR, 2, 2))
    base_iv = MarginRange("c0", "c1", (), certified=True, posting_rules=rules)

    m_open = MarginTradeFill(
        "wallet", 1, "m-open", "XXBTZEUR", "buy", 2, "1.00", "0.00", _EUR, False
    )
    for runtime_margin, p_id, r_reason in (
        (
            MarginTradeFill(
                "wallet", 1, "m-close", "XXBTZEUR", "sell", 2, "1.00", "0.00", _EUR, True, "unknown"
            ),
            "m-close",
            "margin_close_link_unknown",
        ),
        (
            MarginTradeFill(
                "wallet", 1, "m-close", "XXBTZEUR", "buy", 2, "1.00", "0.00", _EUR, True, "open-1"
            ),
            "m-close",
            "margin_close_side_mismatch",
        ),
    ):
        p_m = _posting("pm1", p_id, "110", ("margin", "", _EUR), ("0.00", "0.00", "100.00"))
        _assert_incomplete(
            MarginReplay(
                anchor,
                current,
                replace(base_iv, venue_ledger_ids=("pm1",)),
                (p_m,),
                margin_fills=(runtime_margin,),
                native_margin_trades=_native_of(runtime_margin),
            ),
            r_reason,
        )

    p_m1 = _posting("pm1", "m-open", "110", ("margin", "", _EUR), ("0.00", "0.00", "100.00"))
    p_m1_dup = _posting("pm2", "m-open", "110", ("margin", "", _EUR), ("0.00", "0.00", "100.00"))
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                current,
                lots=(
                    lot1,
                    MarginLotSnapshot("m-open", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                ),
                gross_positions=(MarginGrossPosition("XXBTZEUR", "2.00", "0"),),
            ),
            replace(base_iv, venue_ledger_ids=("pm1", "pm2")),
            (p_m1, p_m1_dup),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "ambiguous_trade_legs",
    )

    p_m_btc = _posting("pm-btc", "m-open", "110", ("margin", "", _BTC), ("0.00", "0.00", "1.00"))
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                current,
                lots=(
                    lot1,
                    MarginLotSnapshot("m-open", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                ),
                gross_positions=(MarginGrossPosition("XXBTZEUR", "2.00", "0"),),
            ),
            replace(base_iv, venue_ledger_ids=("pm-btc",)),
            (p_m_btc,),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "unattributed_margin_fee",
    )

    m_open_b = MarginTradeFill(
        "wallet", 2, "m-open-b", "XXBTZEUR", "buy", 2, "1.00", "0.00", _EUR, False
    )
    pm_a = _posting("pm-a", "m-open", "115", ("margin", "", _EUR), ("0.00", "0.00", "100.00"))
    pm_b = _posting("pm-b", "m-open-b", "110", ("margin", "", _EUR), ("0.00", "0.00", "100.00"))
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                current,
                source_watermark=2,
                lots=(
                    lot1,
                    MarginLotSnapshot("m-open", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                    MarginLotSnapshot("m-open-b", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                ),
                gross_positions=(MarginGrossPosition("XXBTZEUR", "3.00", "0"),),
            ),
            replace(base_iv, venue_ledger_ids=("pm-b", "pm-a")),
            (pm_b, pm_a),
            margin_fills=(m_open, m_open_b),
            native_margin_trades=_native_of(m_open, m_open_b),
        ),
        "lifecycle_order_unproven",
    )

    pm_conv = _posting(
        "pm-c", "m-open", "110", ("collateralconversion", "", _EUR), ("1.00", "0.00", "101.00")
    )
    pm_split = _posting("pm-m", "m-open", "111", ("margin", "", _EUR), ("0.00", "0.00", "101.00"))
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                current,
                lots=(
                    lot1,
                    MarginLotSnapshot("m-open", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                ),
                gross_positions=(MarginGrossPosition("XXBTZEUR", "2.00", "0"),),
            ),
            replace(base_iv, venue_ledger_ids=("pm-c", "pm-m")),
            (pm_conv, pm_split),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "split_trade_time",
    )


def test_settlement_and_tradespot_edge_cases() -> None:
    """Exercise remaining settlement link, tradespot split-time and balance branches.

    Given settlements with two-sided collateral conversions, invalid quantities, or
    tradespot postings with split timestamps, missing legs or mismatched totals,
    When evaluated offline,
    Then structural errors return incomplete and balance/gross drifts return mismatched.
    """
    lot1 = MarginLotSnapshot("open-1", "XXBTZEUR", "long", 2, "1.00", "1.00", True)
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.00"), CashBalance(_BTC, "1.00"))),
        lots=(lot1,),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "1.00", "0"),),
    )
    current = replace(anchor, certificate_id="c1", time_text="120", source_watermark=1)
    rules = (CashHalfUpPolicy(_BTC, 2, 2), CashHalfUpPolicy(_EUR, 2, 2))
    base_iv = MarginRange("c0", "c1", (), certified=True, posting_rules=rules)

    s_link = MarginSettlementLink("S1", "open-1", "1.00", True)
    flat_cur = replace(current, source_watermark=0, lots=(), gross_positions=())
    _assert_incomplete(
        MarginReplay(anchor, flat_cur, base_iv, (), settlements=(s_link, s_link)),
        "duplicate_settlement_link",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_cur,
            base_iv,
            (),
            settlements=(replace(s_link, settled_size_text="-1"),),
        ),
        "invalid_settlement_quantity",
    )
    ps_c1 = _posting(
        "psc1", "S1", "110", ("collateralconversion", "", _EUR), ("-1.00", "0.00", "99.00")
    )
    ps_c2 = _posting(
        "psc2", "S1", "110", ("collateralconversion", "", _BTC), ("0.10", "0.00", "1.10")
    )
    ps_1 = _posting("ps1", "S1", "110", ("settled", "", _EUR), ("0.00", "0.00", "99.00"))
    assert (
        evaluate_margin_replay(
            MarginReplay(
                anchor,
                replace(
                    flat_cur,
                    balances=(CashBalance(_EUR, "99.00"), CashBalance(_BTC, "1.10")),
                ),
                replace(base_iv, venue_ledger_ids=("psc1", "psc2", "ps1")),
                (ps_c1, ps_c2, ps_1),
                settlements=(s_link,),
            )
        ).status
        == "matched"
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_cur,
            replace(base_iv, venue_ledger_ids=("ps1",)),
            (_posting("ps1", "S1", "110", ("settled", "", _EUR), ("0.00", "0.00", "100.00")),),
            settlements=(replace(s_link, settled_size_text="1.01"),),
        ),
        "margin_overclose",
    )
    _assert_incomplete(
        MarginReplay(anchor, flat_cur, base_iv, (), settlements=(s_link,)),
        "settlement_posting_missing",
    )
    m_open = MarginTradeFill(
        "wallet", 1, "m-open", "XXBTZEUR", "buy", 2, "1.00", "0.00", _EUR, False
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                current,
                lots=(
                    lot1,
                    MarginLotSnapshot("m-open", "XXBTZEUR", "long", 2, "1.00", "1.00", True),
                ),
                gross_positions=(MarginGrossPosition("XXBTZEUR", "2.00", "0"),),
            ),
            base_iv,
            (),
            margin_fills=(m_open,),
            native_margin_trades=_native_of(m_open),
        ),
        "owned_execution_unwitnessed",
    )

    cash_sell = CashFill("wallet", 1, "c-sell", _BTC, _EUR, "sell", "1.00", "10.00", "0.00", _BTC)
    p_b = _posting("p1", "c-sell", "110", ("trade", "tradespot", _BTC), ("-1.00", "0.00", "0.00"))
    p_q = _posting("p2", "c-sell", "110", ("trade", "tradespot", _EUR), ("10.00", "0.00", "110.00"))
    cash_cur = replace(
        current,
        balances=(CashBalance(_EUR, "110.00"), CashBalance(_BTC, "0.00")),
    )
    cash_iv = replace(base_iv, venue_ledger_ids=("p1", "p2"))
    valid_cash_replay = MarginReplay(anchor, cash_cur, cash_iv, (p_b, p_q), cash_fills=(cash_sell,))
    assert evaluate_margin_replay(valid_cash_replay).status == "matched"

    _assert_incomplete(
        replace(
            valid_cash_replay,
            postings=(p_b, replace(p_q, entry=replace(p_q.entry, ledger_time_text="111"))),
        ),
        "split_trade_time",
    )
    assert (
        evaluate_margin_replay(
            replace(valid_cash_replay, cash_fills=(replace(cash_sell, size_text="1.05"),))
        ).reason
        == "execution_ledger_mismatch"
    )
    assert (
        evaluate_margin_replay(
            replace(
                valid_cash_replay,
                current=replace(
                    cash_cur, balances=(CashBalance(_EUR, "110.01"), CashBalance(_BTC, "0.00"))
                ),
            )
        ).reason
        == "closing_balance_mismatch"
    )
    assert (
        evaluate_margin_replay(
            replace(
                valid_cash_replay,
                current=replace(
                    cash_cur,
                    lots=(
                        lot1,
                        MarginLotSnapshot("s-extra", "SOLEUR", "short", 2, "1.00", "1.00", True),
                    ),
                    gross_positions=(
                        MarginGrossPosition("XXBTZEUR", "1.00", "0"),
                        MarginGrossPosition("SOLEUR", "0", "1.00"),
                    ),
                ),
            )
        ).reason
        == "gross_position_mismatch"
    )

    for bad_post, post_reason in (
        (replace(p_b, entry=replace(p_b.entry, exchange="zonda")), "foreign_posting"),
        (
            replace(p_b, entry=replace(p_b.entry, ledger_time_text="100")),
            "native_ordering_unproven",
        ),
        (
            replace(p_b, entry=replace(p_b.entry, ledger_type="margin", subtype="")),
            "native_execution_unattributed",
        ),
        (
            replace(p_b, entry=replace(p_b.entry, ledger_type="collateralconversion", subtype="")),
            "native_execution_unattributed",
        ),
        (
            replace(p_b, entry=replace(p_b.entry, ledger_type="rollover", subtype="")),
            "rollover_lot_unattributed",
        ),
        (
            replace(p_b, entry=replace(p_b.entry, ledger_type="deposit", subtype="")),
            "unsupported_posting",
        ),
        (replace(p_b, entry=replace(p_b.entry, asset="XXRP")), "unknown_balance_stream"),
        (replace(p_b, entry=replace(p_b.entry, fee_text="-0.01")), "unsupported_fee"),
        (replace(p_b, entry=replace(p_b.entry, balance_text="0.50")), "native_balance_chain_break"),
        (
            replace(p_b, entry=replace(p_b.entry, amount_text="-2.00", balance_text="-1.00")),
            "negative_balance",
        ),
    ):
        _assert_incomplete(replace(valid_cash_replay, postings=(bad_post, p_q)), post_reason)

    _assert_incomplete(
        replace(
            valid_cash_replay,
            interval=replace(cash_iv, venue_ledger_ids=("p1",)),
            postings=(p_b,),
        ),
        "unattributed_trade_legs",
    )
    c2 = CashFill("wallet", 2, "c-buy", _BTC, _EUR, "buy", "1.00", "10.00", "0.00", _EUR)
    p2_b = _posting("p3", "c-buy", "110", ("trade", "tradespot", _BTC), ("1.00", "0.00", "1.00"))
    p2_q = _posting(
        "p4", "c-buy", "110", ("trade", "tradespot", _EUR), ("-10.00", "0.00", "100.00")
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(current, source_watermark=2),
            replace(cash_iv, venue_ledger_ids=("p1", "p2", "p3", "p4")),
            (p_b, p_q, p2_b, p2_q),
            cash_fills=(cash_sell, c2),
        ),
        "native_ordering_unproven",
    )
