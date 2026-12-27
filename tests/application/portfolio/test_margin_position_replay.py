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
from snapper.application.portfolio.margin_position_replay import evaluate_margin_replay
from snapper.application.portfolio.margin_position_replay import verify_ledger_window_passes
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_EUR = CashAsset("spot", "currency", "ZEUR")
_EURC = CashAsset("spot", "currency", "EURC")
_XRP = CashAsset("spot", "currency", "XXRP")
_BTC = CashAsset("spot", "currency", "XXBT")
_SOLF = CashAsset("spot", "currency", "SOL.F")


def _tamper[T](item: T, field: str, value: object) -> T:
    """Return a shallow copy with an out-of-contract runtime attribute value."""
    cloned = shallow_copy(item)
    object.__setattr__(cloned, field, value)
    return cloned


def _entry(
    ledger_id: str,
    refid: str,
    when: str,
    kind: tuple[str, str, CashAsset],
    numbers: tuple[str, str, str],
) -> VenueLedgerEntryRecord:
    """Build one synthetic or recorded native Kraken ledger entry."""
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
    """Wrap a native Kraken ledger entry in its balance stream."""
    return CashPosting(kind[2].stream, _entry(ledger_id, refid, when, kind, numbers))


def _flat_cut(
    cert_id: str,
    when: str,
    watermark: int,
    balances: tuple[CashBalance, ...],
) -> MarginCut:
    """Build a certified flat MarginCut for the primary wallet and scope."""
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
    """Verify that insufficient or conflicting evidence fails closed."""
    result = evaluate_margin_replay(replay)
    assert result.status == "incomplete"
    assert result.reason == reason
    assert result.cash_comparisons == ()
    assert result.position_comparisons == ()
    assert result.native_charge_deltas == ()
    assert result.withdraw_prior_authority is withdraw


def test_scenario_explicit_short_partial_then_flat_and_missing_basis() -> None:
    """Replay a 2x leveraged short across opening, partial close and flat cuts.

    Given a 5.00000000 2x short opened without crediting sale principal to cash,
    When 2.00000000 closes at cut 2 and 3.00000000 closes at cut 3,
    Then each cut matches only with certified partial basis and proven liability end.
    """
    cut0 = _flat_cut("c0", "100", 0, (CashBalance(_EUR, "90.0000"), CashBalance(_XRP, "0")))
    open_fill = MarginTradeFill(
        wallet_public_id="wallet",
        scope_sequence=1,
        refid="open-A",
        market="XXRPZEUR",
        side="sell",
        leverage=2,
        size_text="5.00000000",
        closing=False,
    )
    p_open = _posting(
        "L-open", "open-A", "110", ("margin", "", _EUR), ("0.0000", "0.0400", "89.9600")
    )
    cut1 = replace(
        cut0,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "89.9600"), CashBalance(_XRP, "0")),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "0", "5.00000000"),),
    )
    res_open = evaluate_margin_replay(
        MarginReplay(
            cut0,
            cut1,
            MarginRange("c0", "c1", ("L-open",), certified=True),
            (p_open,),
            margin_fills=(open_fill,),
        )
    )
    assert res_open.status == "matched"
    assert res_open.position_comparisons == (
        MarginPositionComparison(
            "XXRPZEUR", Decimal(0), Decimal(0), Decimal("5.00000000"), Decimal("5.00000000")
        ),
    )

    cut1_seeded = replace(
        cut1,
        lots=(MarginLotSnapshot("open-A", "XXRPZEUR", "short", 2, "5.00000000", "5.00000000"),),
    )
    partial_fill = MarginTradeFill(
        wallet_public_id="wallet",
        scope_sequence=2,
        refid="close-1",
        market="XXRPZEUR",
        side="buy",
        leverage=2,
        size_text="2.00000000",
        closing=True,
        opening_refid="open-A",
    )
    p_part = _posting(
        "L-part", "close-1", "130", ("margin", "", _EUR), ("0.0100", "0.0200", "89.9500")
    )
    cut2 = replace(
        cut0,
        certificate_id="c2",
        time_text="140",
        source_watermark=2,
        balances=(CashBalance(_EUR, "89.9500"), CashBalance(_XRP, "0")),
        gross_positions=(MarginGrossPosition("XXRPZEUR", "0", "3.00000000"),),
    )
    partial_replay = MarginReplay(
        cut1_seeded,
        cut2,
        MarginRange("c1", "c2", ("L-part",), certified=True),
        (p_part,),
        margin_fills=(partial_fill,),
    )
    res_partial = evaluate_margin_replay(partial_replay)
    assert res_partial.status == "matched"
    assert res_partial.position_comparisons[0].expected_short == Decimal("3.00000000")

    unproven_partial = replace(partial_fill, partial_basis_certified=False)
    _assert_incomplete(
        replace(partial_replay, margin_fills=(unproven_partial,)),
        "margin_partial_close_basis_unproven",
    )

    cut2_seeded = replace(
        cut2,
        lots=(MarginLotSnapshot("open-A", "XXRPZEUR", "short", 2, "5.00000000", "3.00000000"),),
    )
    final_fill = MarginTradeFill(
        wallet_public_id="wallet",
        scope_sequence=3,
        refid="close-2",
        market="XXRPZEUR",
        side="buy",
        leverage=2,
        size_text="3.00000000",
        closing=True,
        opening_refid="open-A",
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
    res_final = evaluate_margin_replay(
        MarginReplay(
            cut2_seeded,
            cut3,
            MarginRange("c2", "c3", ("L-fin",), certified=True),
            (p_final,),
            margin_fills=(final_fill,),
        )
    )
    assert res_final.status == "matched"
    assert res_final.position_comparisons[0].expected_short == Decimal(0)

    combined_unproven = MarginReplay(
        cut0,
        cut3,
        MarginRange("c0", "c3", ("L-open", "L-part", "L-fin"), certified=True),
        (p_open, p_part, p_final),
        margin_fills=(open_fill, unproven_partial, final_fill),
    )
    _assert_incomplete(combined_unproven, "margin_partial_close_basis_unproven")


def test_scenarios_missing_link_overclose_and_opposing_gross_lots() -> None:
    """Refuse FIFO link guessing and over-closes, and detect netted opposing lots.

    Given two open lots or opposing long and short exposure on the same market,
    When a close omits opening_refid, exceeds remaining size, or shrinks both sides equally,
    Then missing links and over-closes stay incomplete and equal-net drift mismatches.
    """
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100"),)),
        lots=(
            MarginLotSnapshot("open-A", "XXBTZEUR", "long", 2, "2.00000000", "2.00000000"),
            MarginLotSnapshot("open-B", "XXBTZEUR", "long", 2, "2.00000000", "2.00000000"),
        ),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "4.00000000", "0"),),
    )
    unlinked_close = MarginTradeFill(
        wallet_public_id="wallet",
        scope_sequence=1,
        refid="close-unlinked",
        market="XXBTZEUR",
        side="sell",
        leverage=2,
        size_text="1.00000000",
        closing=True,
        opening_refid=None,
    )
    p_close = _posting("L1", "close-unlinked", "110", ("margin", "", _EUR), ("0", "1", "99"))
    current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        balances=(CashBalance(_EUR, "99"),),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "3.00000000", "0"),),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            MarginRange("c0", "c1", ("L1",), certified=True),
            (p_close,),
            margin_fills=(unlinked_close,),
        ),
        "margin_close_link_missing",
    )

    tiny_anchor = replace(
        anchor,
        lots=(MarginLotSnapshot("open-A", "XXBTZEUR", "long", 2, "0.10000000", "0.10000000"),),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.10000000", "0"),),
    )
    overclose = replace(unlinked_close, size_text="0.10000001", opening_refid="open-A")
    _assert_incomplete(
        MarginReplay(
            tiny_anchor,
            replace(current, gross_positions=()),
            MarginRange("c0", "c1", ("L1",), certified=True),
            (p_close,),
            margin_fills=(overclose,),
        ),
        "margin_overclose",
    )

    opposing_anchor = replace(
        anchor,
        lots=(
            MarginLotSnapshot("open-L", "XXBTZEUR", "long", 2, "3", "3"),
            MarginLotSnapshot("open-S", "XXBTZEUR", "short", 2, "3", "3"),
        ),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "3", "3"),),
    )
    opposing_current = replace(
        opposing_anchor,
        certificate_id="c1",
        time_text="120",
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
    assert res_opposing.position_comparisons == (
        MarginPositionComparison("XXBTZEUR", Decimal(3), Decimal(2), Decimal(3), Decimal(2)),
    )


def test_scenarios_no_quote_fee_double_debit_liquidation_settlement_and_resumed_pages() -> None:
    """Verify native charge isolation, forced liquidations, settlement proof and page conflicts.

    Given multi-asset native fees alongside quoted/accrual observations, forced venue
    closures, equal-cash closes without liability proof, and resumed-page overlaps,
    When evaluated offline,
    Then native assets debit once, unlinked liquidations and unproven liabilities stay
    incomplete, and altered repeated ledger rows revoke prior certificate authority.
    """
    samples = margin_ledger_contract()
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
        lots=(MarginLotSnapshot("open-sol", "SOLEUR", "long", 4, "2", "2"),),
        gross_positions=(MarginGrossPosition("SOLEUR", "2", "0"),),
    )
    open_btc = MarginTradeFill("wallet", 1, "leg-A-trade", "XXBTZEUR", "sell", 2, "0.01", False)
    leg_a = _posting(
        "leg-A",
        "leg-A-trade",
        "110",
        ("margin", "", _BTC),
        ("0", "0.00000123", "0.00999877"),
    )
    leg_b = _posting(
        "leg-B",
        "open-sol",
        "115",
        ("rollover", "", _SOLF),
        ("0", "0.0001", "0.9999"),
    )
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
        gross_positions=(
            MarginGrossPosition("SOLEUR", "2", "0"),
            MarginGrossPosition("XXBTZEUR", "0", "0.01"),
        ),
    )
    res_fees = evaluate_margin_replay(
        MarginReplay(
            anchor,
            current,
            MarginRange("c0", "c1", ("leg-A", "leg-B"), certified=True, reported_count=2),
            (leg_a, leg_b),
            margin_fills=(open_btc,),
            non_posting_observations=observations,
        )
    )
    assert res_fees.status == "matched"
    assert dict(res_fees.native_charge_deltas) == {
        "SOL.F": Decimal("-0.0001"),
        "XXBT": Decimal("-0.00000123"),
    }

    liquidated_current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        gross_positions=(),
        unmatched_venue_closures=(
            MarginUnmatchedVenueClosure("open-sol", "forced_liquidation", "0", False),
        ),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            liquidated_current,
            MarginRange("c0", "c1", (), certified=True),
            (),
        ),
        "forced_liquidation_unlinked",
    )

    unproven_close_fill = MarginTradeFill(
        "wallet",
        1,
        "close-sol",
        "SOLEUR",
        "sell",
        4,
        "2",
        True,
        opening_refid="open-sol",
        liability_extinguished=False,
    )
    p_zero = _posting("L-zero", "close-sol", "110", ("margin", "", _EUR), ("0", "0", "50.0000"))
    flat_current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
        gross_positions=(MarginGrossPosition("SOLEUR", "0", "0"),),
        unmatched_venue_closures=(
            MarginUnmatchedVenueClosure("open-sol", "unattributed_venue_close", "0", True),
        ),
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_current,
            MarginRange("c0", "c1", ("L-zero",), certified=True),
            (p_zero,),
            margin_fills=(unproven_close_fill,),
        ),
        "margin_liability_extinction_unproven",
    )

    row_a = _entry("A", "open-sol", "105", ("rollover", "", _EUR), ("1", "0", "51.0000"))
    row_b_v1 = _entry("B", "open-sol", "106", ("rollover", "", _EUR), ("2", "0", "53.0000"))
    row_b_v2 = replace(row_b_v1, amount_text="7", balance_text="58.0000")
    row_b_v3 = replace(row_b_v1, amount_text="9", balance_text="60.0000")
    row_c = _entry("C", "open-sol", "107", ("rollover", "", _EUR), ("3", "0", "56.0000"))
    conflict_passes = ((row_a, row_b_v1), (row_b_v2, row_c), (row_b_v3,), ())
    check_conflict = verify_ledger_window_passes(4, conflict_passes)
    assert not check_conflict.valid
    assert check_conflict.reason == "source_version_conflict"
    assert check_conflict.unique_ids == ("A", "B", "C")
    assert check_conflict.conflicting_ids == ("B",)
    assert check_conflict.withdraw_prior_authority is True

    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(anchor, certificate_id="c1", time_text="120"),
            MarginRange(
                "c0",
                "c1",
                ("A", "B", "C"),
                certified=True,
                reported_count=4,
                capture_passes=conflict_passes,
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        ),
        "source_version_conflict",
        withdraw=True,
    )

    idempotent_passes = ((row_a, row_b_v1), (row_b_v1, row_c), ())
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(
                anchor,
                certificate_id="c1",
                time_text="120",
                balances=(
                    CashBalance(_EUR, "56.0000"),
                    CashBalance(_BTC, "0.01000000"),
                    CashBalance(_SOLF, "1.0000"),
                ),
            ),
            MarginRange(
                "c0",
                "c1",
                ("A", "B", "C"),
                certified=True,
                reported_count=4,
                capture_passes=idempotent_passes,
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        ),
        "native_count_unexplained",
    )

    matched_overlap = evaluate_margin_replay(
        MarginReplay(
            anchor,
            replace(
                anchor,
                certificate_id="c1",
                time_text="120",
                balances=(
                    CashBalance(_EUR, "56.0000"),
                    CashBalance(_BTC, "0.01000000"),
                    CashBalance(_SOLF, "1.0000"),
                ),
            ),
            MarginRange(
                "c0",
                "c1",
                ("A", "B", "C"),
                certified=True,
                reported_count=3,
                capture_passes=idempotent_passes,
            ),
            tuple(CashPosting("spot", r) for r in (row_a, row_b_v1, row_c)),
        )
    )
    assert matched_overlap.status == "matched"


def test_recorded_t5_to_t8_linked_margin_with_collateral_conversion_dust() -> None:
    """Replay recorded T5..T8 combining spot dust creation and 3-leg collateral conversion.

    Given T5 and T6 leaving 0.00000001 XXRP dust, followed by linked 3x T7 and T8,
    When T7 converts ZEUR and the 0.00000001 XXRP dust into EURC to pay its margin fee,
    Then the causal manifest chains cleanly to 89.9353 ZEUR, 0 XXRP, 0 EURC and flat lots.
    """
    samples = margin_ledger_contract()
    by_alias = {row.alias: row for row in samples.ledgers}
    ordered_aliases = ("L9", "L10", "L11", "L12", "L15", "L16", "L14", "L13", "L19", "L18", "L17")
    stamps = {
        "T5": "105",
        "T6": "106",
        "T7": "107",
        "T8": "108",
    }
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
        MarginTradeFill("wallet", 3, "T7", "XXRPZEUR", "buy", 3, "5.00000000", False),
        MarginTradeFill(
            "wallet",
            4,
            "T8",
            "XXRPZEUR",
            "sell",
            3,
            "5.00000000",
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
        posting_rules=(CashHalfUpPolicy(_XRP, 8, 8), CashHalfUpPolicy(_EUR, 4, 4)),
        capture_passes=(tuple(p.entry for p in postings),),
    )
    result = evaluate_margin_replay(
        MarginReplay(anchor, current, interval, postings, cash_fills, margin_fills)
    )
    assert result.status == "matched"
    assert dict(result.native_charge_deltas) == {
        "EURC": Decimal(0),
        "XXRP": Decimal("-0.00000001"),
        "ZEUR": Decimal("-0.0793"),
    }


def test_recorded_unlinked_closes_rollovers_and_r1_settlement_excerpts() -> None:
    """Verify recorded T9/T10, T11/T12, T15/T16, synthetic dust rollover and R1 settlement.

    Given the sanitized excerpts in margin_ledger_slice1.json,
    When T10 and T12 omit opening links or R1 omits proven settlement liability extinction,
    Then those intervals remain incomplete while linked R1 and multi-asset rollovers match.
    """
    samples = margin_ledger_contract()
    by_alias = {row.alias: row for row in samples.ledgers}
    trades = {row.alias: row for row in samples.trades}

    t9_t10_aliases = ("L22", "L21", "L20", "L25", "L24", "L23")
    t9_t10_postings = tuple(
        _posting(
            alias,
            by_alias[alias].refid,
            "110" if by_alias[alias].refid == "T9" else "115",
            (
                by_alias[alias].type,
                by_alias[alias].subtype,
                CashAsset("spot", "currency", by_alias[alias].asset),
            ),
            (by_alias[alias].amount, by_alias[alias].fee, by_alias[alias].balance),
        )
        for alias in t9_t10_aliases
    )
    anchor_t9 = _flat_cut(
        "c0",
        "100",
        0,
        (CashBalance(_EUR, "89.9353"), CashBalance(_EURC, "0")),
    )
    current_t10 = _flat_cut(
        "c1",
        "120",
        2,
        (CashBalance(_EUR, "89.8906"), CashBalance(_EURC, "0")),
    )
    fills_t9_t10 = (
        MarginTradeFill(
            "wallet",
            1,
            "T9",
            trades["T9"].pair,
            trades["T9"].side,
            trades["T9"].leverage,
            "2.5",
            False,
        ),
        MarginTradeFill(
            "wallet",
            2,
            "T10",
            trades["T10"].pair,
            trades["T10"].side,
            trades["T10"].leverage,
            "2.5",
            trades["T10"].closing,
            opening_refid=trades["T10"].opening_trade_alias,
        ),
    )
    _assert_incomplete(
        MarginReplay(
            anchor_t9,
            current_t10,
            MarginRange("c0", "c1", t9_t10_aliases, certified=True),
            t9_t10_postings,
            margin_fills=fills_t9_t10,
        ),
        "margin_close_link_missing",
    )

    t11_t12_postings = (
        _posting("L26", "T11", "110", ("margin", "", _EUR), ("0.0000", "0.0399", "89.8507")),
        _posting("L27", "T12", "115", ("margin", "", _EUR), ("0.0012", "0.0390", "89.8129")),
    )
    _assert_incomplete(
        MarginReplay(
            _flat_cut("c0", "100", 0, (CashBalance(_EUR, "89.8906"),)),
            _flat_cut("c1", "120", 2, (CashBalance(_EUR, "89.8129"),)),
            MarginRange("c0", "c1", ("L26", "L27"), certified=True),
            t11_t12_postings,
            margin_fills=(
                MarginTradeFill("wallet", 1, "T11", "XXRPZEUR", "sell", 3, "5", False),
                MarginTradeFill(
                    "wallet",
                    2,
                    "T12",
                    "XXRPZEUR",
                    "buy",
                    3,
                    "5",
                    True,
                    opening_refid=trades["T12"].opening_trade_alias,
                ),
            ),
        ),
        "margin_close_link_missing",
    )

    syn = samples.synthetic_native_rollover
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
        lots=(
            MarginLotSnapshot("T16", "SOLEUR", "long", 4, "10", "10"),
            MarginLotSnapshot(syn.refid, "XXRPZEUR", "short", 2, "5", "5"),
        ),
        gross_positions=(
            MarginGrossPosition("SOLEUR", "10", "0"),
            MarginGrossPosition("XXRPZEUR", "0", "5"),
        ),
    )
    roll_postings = (
        _posting(
            "L31",
            "T15",
            "105",
            ("margin", "", _BTC),
            (by_alias["L31"].amount, by_alias["L31"].fee, by_alias["L31"].balance),
        ),
        _posting(
            "L30",
            "T15",
            "106",
            ("rollover", "", _EUR),
            (by_alias["L30"].amount, by_alias["L30"].fee, by_alias["L30"].balance),
        ),
        _posting(
            "L32",
            "T16",
            "107",
            ("rollover", "", _SOLF),
            (by_alias["L32"].amount, by_alias["L32"].fee, by_alias["L32"].balance),
        ),
        _posting(
            syn.alias, syn.refid, "108", ("rollover", "", _XRP), (syn.amount, syn.fee, syn.balance)
        ),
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
        gross_positions=(
            MarginGrossPosition("SOLEUR", "10", "0"),
            MarginGrossPosition("XXRPZEUR", "0", "5"),
            MarginGrossPosition("XXBTZEUR", "0", "0.01"),
        ),
    )
    res_roll = evaluate_margin_replay(
        MarginReplay(
            roll_anchor,
            roll_current,
            MarginRange("c0", "c1", ("L31", "L30", "L32", syn.alias), certified=True),
            roll_postings,
            margin_fills=(
                MarginTradeFill("wallet", 1, "T15", "XXBTZEUR", "sell", 2, "0.01", False),
            ),
        )
    )
    assert res_roll.status == "matched"
    assert dict(res_roll.native_charge_deltas)["XXRP"] == Decimal("-0.0000000001")

    r1_anchor = replace(
        _flat_cut(
            "c0",
            "100",
            0,
            (CashBalance(_EUR, "8.3723"), CashBalance(_BTC, "0.1573507097")),
        ),
        lots=(MarginLotSnapshot("lot-r1", "XXBTZEUR", "long", 2, "0.0054014300", "0.0054014300"),),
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
        "c1",
        "120",
        0,
        (CashBalance(_EUR, "0.0000"), CashBalance(_BTC, "0.1627521397")),
    )
    unlinked_r1 = MarginReplay(
        r1_anchor,
        r1_current,
        MarginRange("c0", "c1", ("L34", "L33"), certified=True),
        r1_postings,
    )
    _assert_incomplete(unlinked_r1, "settlement_liability_unproven")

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

    partial_r1_anchor = replace(
        r1_anchor,
        lots=(MarginLotSnapshot("lot-r1", "XXBTZEUR", "long", 2, "0.0100000000", "0.0100000000"),),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.0100000000", "0"),),
    )
    partial_r1_current = replace(
        r1_current,
        gross_positions=(MarginGrossPosition("XXBTZEUR", "0.0045985700", "0"),),
    )
    assert (
        evaluate_margin_replay(
            MarginReplay(
                partial_r1_anchor,
                partial_r1_current,
                MarginRange("c0", "c1", ("L34", "L33"), certified=True),
                r1_postings,
                settlements=(proven_link,),
            )
        ).status
        == "matched"
    )


def test_cut_lot_and_observation_validation_guards() -> None:
    """Exercise cut, inventory, opening-lot, manifest and observation refusal branches.

    Given malformed identities, watermarks, asset classes, opening lots or observations,
    When evaluated offline,
    Then every invalid boundary fails closed with its specific deterministic reason.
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
            interval=MarginRange("c0", "c1", (), certified=True, capture_passes=((row,),)),
        ),
        "invalid_manifest",
    )
    bad_obs = MarginNonPostingObservation("o1", "quoted_fee", "ZEUR", "1")
    _assert_incomplete(
        replace(empty, non_posting_observations=(bad_obs, bad_obs)),
        "duplicate_observation",
    )
    invalid_kind_obs = _tamper(bad_obs, "kind", "unknown")
    _assert_incomplete(
        replace(empty, non_posting_observations=(invalid_kind_obs,)),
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


@pytest.mark.parametrize(
    ("lot", "gross", "reason"),
    [
        (
            _tamper(MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1"), "side", "flat"),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "invalid_side",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 1, "1", "1"),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "invalid_margin_leverage",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "2"),
            (MarginGrossPosition("XXBTZEUR", "2", "0"),),
            "invalid_lot_quantity",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1", basis_certified=False),
            (MarginGrossPosition("XXBTZEUR", "1", "0"),),
            "margin_partial_close_basis_unproven",
        ),
        (
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1"),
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
    """Reject invalid opening margin lot snapshots at the anchor boundary."""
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
    dup_anchor = replace(
        anchor,
        lots=(
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1"),
            MarginLotSnapshot("L1", "XXBTZEUR", "long", 2, "1", "1"),
        ),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "2", "0"),),
    )
    _assert_incomplete(
        MarginReplay(dup_anchor, current, MarginRange("c0", "c1", (), certified=True), ()),
        "duplicate_opening_lot",
    )


def test_execution_settlement_posting_and_mismatch_branches() -> None:
    """Exercise remaining cash/margin fill, settlement, posting and mismatch branches.

    Given valid boundaries with targeted faults in local fills, settlements or postings,
    When evaluated offline,
    Then structural gaps stay incomplete and complete economic differences return mismatched.
    """
    anchor = replace(
        _flat_cut("c0", "100", 0, (CashBalance(_EUR, "100.00"), CashBalance(_BTC, "1.00"))),
        lots=(MarginLotSnapshot("open-1", "XXBTZEUR", "long", 2, "1.00", "1.00"),),
        gross_positions=(MarginGrossPosition("XXBTZEUR", "1.00", "0"),),
    )
    current = replace(
        anchor,
        certificate_id="c1",
        time_text="120",
        source_watermark=1,
    )
    rules = (CashHalfUpPolicy(_BTC, 2, 2), CashHalfUpPolicy(_EUR, 2, 2))
    base_interval = MarginRange("c0", "c1", (), certified=True, posting_rules=rules)

    _assert_incomplete(
        MarginReplay(anchor, current, base_interval, ()),
        "missing_executions",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_interval, posting_rules=(rules[0], rules[0])),
            (),
            margin_fills=(MarginTradeFill("wallet", 1, "m1", "XXBTZEUR", "buy", 2, "1", False),),
        ),
        "duplicate_posting_rule",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_interval, posting_rules=(CashHalfUpPolicy(_BTC, -1, 2),)),
            (),
            margin_fills=(MarginTradeFill("wallet", 1, "m1", "XXBTZEUR", "buy", 2, "1", False),),
        ),
        "invalid_posting_precision",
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
            MarginReplay(anchor, current, base_interval, (), cash_fills=(bad_cash,)),
            reason,
        )
    _assert_incomplete(
        MarginReplay(
            anchor,
            current,
            replace(base_interval, posting_rules=(rules[0],)),
            (),
            cash_fills=(cash_sell,),
        ),
        "missing_posting_rule",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            replace(current, source_watermark=2),
            base_interval,
            (),
            cash_fills=(cash_sell, replace(cash_sell, scope_sequence=2)),
        ),
        "duplicate_execution",
    )

    m_open = MarginTradeFill("wallet", 1, "m-open", "XXBTZEUR", "buy", 2, "1.00", False)
    for bad_margin, m_reason in (
        (_tamper(m_open, "side", "hold"), "invalid_side"),
        (replace(m_open, leverage=1), "invalid_margin_leverage"),
        (replace(m_open, size_text="0"), "invalid_fill"),
        (replace(m_open, opening_refid="open-1"), "unexpected_opening_link"),
        (replace(m_open, refid="open-1"), "duplicate_opening_lot"),
        (
            MarginTradeFill("wallet", 1, "m-close", "XXBTZEUR", "sell", 2, "1.00", True, "unknown"),
            "margin_close_link_unknown",
        ),
        (
            MarginTradeFill("wallet", 1, "m-close", "XXBTZEUR", "buy", 2, "1.00", True, "open-1"),
            "margin_close_side_mismatch",
        ),
    ):
        _assert_incomplete(
            MarginReplay(anchor, current, base_interval, (), margin_fills=(bad_margin,)),
            m_reason,
        )

    s_link = MarginSettlementLink("S1", "open-1", "1.00", True)
    flat_cur = replace(current, source_watermark=0)
    _assert_incomplete(
        MarginReplay(anchor, flat_cur, base_interval, (), settlements=(s_link, s_link)),
        "duplicate_settlement_link",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_cur,
            base_interval,
            (),
            settlements=(replace(s_link, opening_refid="missing"),),
        ),
        "settlement_lot_unknown",
    )
    _assert_incomplete(
        MarginReplay(
            anchor,
            flat_cur,
            base_interval,
            (),
            settlements=(replace(s_link, settled_size_text="1.01"),),
        ),
        "margin_overclose",
    )
    _assert_incomplete(
        MarginReplay(anchor, flat_cur, base_interval, (), settlements=(s_link,)),
        "settlement_posting_missing",
    )
    _assert_incomplete(
        MarginReplay(anchor, current, base_interval, (), margin_fills=(m_open,)),
        "owned_execution_unwitnessed",
    )

    p_b = _posting("p1", "c-sell", "110", ("trade", "tradespot", _BTC), ("-1.00", "0.00", "0.00"))
    p_q = _posting("p2", "c-sell", "110", ("trade", "tradespot", _EUR), ("10.00", "0.00", "110.00"))
    cash_cur = replace(
        current,
        balances=(CashBalance(_EUR, "110.00"), CashBalance(_BTC, "0.00")),
    )
    cash_iv = replace(base_interval, venue_ledger_ids=("p1", "p2"))
    valid_cash_replay = MarginReplay(
        anchor,
        cash_cur,
        cash_iv,
        (p_b, p_q),
        cash_fills=(replace(cash_sell, fee_text="0.00"),),
    )
    assert evaluate_margin_replay(valid_cash_replay).status == "matched"

    mismatch_exec = evaluate_margin_replay(
        replace(
            valid_cash_replay, cash_fills=(replace(cash_sell, size_text="1.05", fee_text="0.00"),)
        )
    )
    assert mismatch_exec.status == "mismatched"
    assert mismatch_exec.reason == "execution_ledger_mismatch"

    mismatch_bal = evaluate_margin_replay(
        replace(
            valid_cash_replay,
            current=replace(
                cash_cur, balances=(CashBalance(_EUR, "110.01"), CashBalance(_BTC, "0.00"))
            ),
        )
    )
    assert mismatch_bal.status == "mismatched"
    assert mismatch_bal.reason == "closing_balance_mismatch"

    mismatch_extra_mkt = evaluate_margin_replay(
        replace(
            valid_cash_replay,
            current=replace(
                cash_cur,
                gross_positions=(
                    MarginGrossPosition("XXBTZEUR", "1.00", "0"),
                    MarginGrossPosition("SOLEUR", "0", "1.00"),
                ),
            ),
        )
    )
    assert mismatch_extra_mkt.status == "mismatched"
    assert mismatch_extra_mkt.reason == "gross_position_mismatch"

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
        _assert_incomplete(
            replace(valid_cash_replay, postings=(bad_post, p_q)),
            post_reason,
        )

    _assert_incomplete(
        replace(
            valid_cash_replay,
            interval=replace(cash_iv, venue_ledger_ids=("p1",)),
            postings=(p_b,),
        ),
        "unattributed_trade_legs",
    )
    p_dup_leg = _posting(
        "p3", "c-sell", "110", ("trade", "tradespot", _BTC), ("0.00", "0.00", "0.00")
    )
    _assert_incomplete(
        replace(
            valid_cash_replay,
            interval=replace(cash_iv, venue_ledger_ids=("p1", "p3", "p2")),
            postings=(p_b, p_dup_leg, p_q),
        ),
        "ambiguous_trade_legs",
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
            cash_fills=(replace(cash_sell, fee_text="0.00"), c2),
        ),
        "native_ordering_unproven",
    )
