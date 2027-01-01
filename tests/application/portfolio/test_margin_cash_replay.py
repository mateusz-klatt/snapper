"""Synthetic Kraken cash evidence for accounts that can also use margin."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import Inexact
from decimal import localcontext

import pytest

from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashComparison
from snapper.application.portfolio.margin_cash_replay import CashCut
from snapper.application.portfolio.margin_cash_replay import CashFill
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashPosting
from snapper.application.portfolio.margin_cash_replay import CashRange
from snapper.application.portfolio.margin_cash_replay import CashReplay
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.application.portfolio.margin_cash_replay import evaluate_cash_replay
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_BTC = CashAsset("spot", "currency", "XXBT")
_EUR = CashAsset("spot", "currency", "ZEUR")
_ANCHOR = CashCut(
    wallet_public_id="wallet",
    account_scope="account",
    certificate_id="opening",
    time_text="100",
    source_watermark=7,
    balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "100")),
    certified=True,
    flat_confirmed=True,
)
_CURRENT = replace(
    _ANCHOR,
    certificate_id="closing",
    time_text="120",
    source_watermark=9,
    balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "100.98")),
)
_INTERVAL = CashRange(
    anchor_certificate_id="opening",
    current_certificate_id="closing",
    venue_ledger_ids=("b1", "b2", "s1", "s2"),
    certified=True,
    margin_free=True,
    posting_rules=(CashHalfUpPolicy(_BTC, 10, 10), CashHalfUpPolicy(_EUR, 4, 4)),
)
_BUY = CashFill(
    wallet_public_id="wallet",
    scope_sequence=8,
    refid="buy",
    base=_BTC,
    quote=_EUR,
    side="buy",
    size_text="1.0000000001",
    counter_amount_text="10.30",
    fee_text="0.0000000001",
    fee_asset=_BTC,
)
_SELL = replace(
    _BUY,
    scope_sequence=9,
    refid="sell",
    side="sell",
    size_text="1",
    counter_amount_text="11.30",
    fee_text="0.02",
    fee_asset=_EUR,
)


def _posting(
    ledger_id: str, refid: str, when: str, asset: CashAsset, values: tuple[str, str, str]
) -> CashPosting:
    """Supply native amount, fee and running balance independently of the local fill."""
    amount, fee, balance = values
    entry = VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid=refid,
        ledger_time_text=when,
        ledger_type="trade",
        subtype="tradespot",
        aclass=asset.aclass,
        asset=asset.asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=datetime.fromtimestamp(121, UTC),
        observation_id="observation",
    )
    return CashPosting(asset.stream, entry)


_LEGS = (
    _posting("b1", "buy", "110.125", _BTC, ("1.0000000001", "0.0000000001", "1")),
    _posting("b2", "buy", "110.125", _EUR, ("-10.30", "0", "89.70")),
    _posting("s1", "sell", "120", _BTC, ("-1", "0", "0")),
    _posting("s2", "sell", "120", _EUR, ("11.30", "0.02", "100.98")),
)
_ROUND_TRIP = CashReplay(_ANCHOR, _CURRENT, _INTERVAL, _LEGS, (_BUY, _SELL))
_EMPTY = CashReplay(
    _ANCHOR,
    replace(_CURRENT, source_watermark=7, balances=_ANCHOR.balances),
    replace(_INTERVAL, venue_ledger_ids=()),
    (),
    (),
)
_CONSOLIDATED_CASH = replace(
    _ROUND_TRIP,
    current=replace(_CURRENT, balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "97.96"))),
    interval=replace(
        _INTERVAL,
        venue_ledger_ids=("b1", "b2"),
        posting_rules=(CashHalfUpPolicy(_BTC, 2, 2), CashHalfUpPolicy(_EUR, 2, 2)),
    ),
    postings=(
        _posting("b1", "aggregate", "110", _BTC, ("1", "0", "1")),
        _posting("b2", "aggregate", "110", _EUR, ("-2.02", "0.02", "97.96")),
    ),
    fills=tuple(
        replace(
            _BUY,
            scope_sequence=seq,
            refid=f"part-{seq}",
            size_text=size,
            counter_amount_text="1.005",
            fee_text="0.005",
            fee_asset=_EUR,
        )
        for seq, size in ((8, "0.004"), (9, "0.996"))
    ),
    trade_groups=(CashTradeGroup("aggregate", ("part-8", "part-9"), ("b1", "b2")),),
)


def _assert_incomplete(replay: CashReplay, reason: str | None = None) -> None:
    """Insufficient evidence must withhold every comparison."""
    result = evaluate_cash_replay(replay)
    assert result.status == "incomplete"
    assert result.reason
    if reason is not None:
        assert result.reason == reason
    assert result.comparisons == ()


def test_consolidated_cash_sums_individually_rounded_legs() -> None:
    """Use each part's independently posted amounts for a consolidated trade.

    Given two buys with half-unit quote amounts and fees and one subunit base amount,
    When the proven group cites the two native ledger legs,
    Then each amount and fee is rounded separately before combining the legs.
    """
    result = evaluate_cash_replay(_CONSOLIDATED_CASH)
    assert (result.status, result.reason) == ("matched", None)
    actual = Decimal("97.96")
    assert result.comparisons[1] == CashComparison(_EUR, actual, actual, actual)
    first, last = _CONSOLIDATED_CASH.fills
    all_subunit = replace(_CONSOLIDATED_CASH, fills=(first, replace(last, size_text="0.004")))
    _assert_incomplete(all_subunit, "zero_posted_amount")


def test_cash_replay_keeps_consolidated_and_raw_trades_separate() -> None:
    """Use a certified alias only for its group and keep other trades on raw IDs.

    Given two buys consolidated by Kraken and one unrelated sell under its own ID,
    When the whole inventory is replayed through the certified ledger sequence,
    Then both settle independently and clearing the proof leaves the buy unattributed.
    """
    grouped = _CONSOLIDATED_CASH
    first, last = grouped.fills
    exact_parts = replace(first, size_text="0.01"), replace(last, size_text="0.99")
    replay = replace(
        grouped,
        current=replace(
            _CURRENT,
            source_watermark=10,
            balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "109.24")),
        ),
        interval=replace(grouped.interval, venue_ledger_ids=("b1", "b2", "s1", "s2")),
        postings=(
            *grouped.postings,
            _posting("s1", "sell", "120", _BTC, ("-1", "0", "0")),
            _posting("s2", "sell", "120", _EUR, ("11.30", "0.02", "109.24")),
        ),
        fills=(*exact_parts, replace(_SELL, scope_sequence=10)),
    )
    assert evaluate_cash_replay(replay).status == "matched"
    _assert_incomplete(replace(replay, trade_groups=()), "unattributed_trade_legs")


@pytest.mark.parametrize(
    ("groups", "reason"),
    [
        ((CashTradeGroup("other", ("part-8", "part-9"), ("b1", "b2")),), "unproven_trade_group"),
        (
            (CashTradeGroup("aggregate", ("part-8", "missing"), ("b1", "b2")),),
            "unproven_trade_group",
        ),
        (
            (CashTradeGroup("aggregate", ("part-8", "part-8"), ("b1", "b2")),),
            "unproven_trade_group",
        ),
        ((CashTradeGroup("aggregate", ("part-8", "part-9"), ("b1",)),), "unproven_trade_group"),
        (
            (CashTradeGroup("aggregate", ("part-8", "part-9"), ("b1", "b1", "b2")),),
            "unproven_trade_group",
        ),
        (
            (CashTradeGroup("aggregate", ("part-8", "part-9"), ("b1", "other-order")),),
            "unproven_trade_group",
        ),
        (
            (
                _CONSOLIDATED_CASH.trade_groups[0],
                CashTradeGroup("other", ("part-8", "part-9"), ("x",)),
            ),
            "unproven_trade_group",
        ),
        (_CONSOLIDATED_CASH.trade_groups * 2, "ambiguous_trade_group"),
        ((CashTradeGroup("part-8", ("part-8", "part-9"), ("b1", "b2")),), "ambiguous_trade_group"),
    ],
)
def test_consolidated_cash_requires_unique_membership(
    groups: tuple[CashTradeGroup, ...], reason: str
) -> None:
    """Refuse to associate local fills with unauthenticated or overlapping references.

    Given a valid consolidated ledger and the complete local execution prefix,
    When the proof leaves a member out, reuses it, or cites different ledger rows,
    Then the native balance chain cannot establish the match on its own.
    """
    _assert_incomplete(replace(_CONSOLIDATED_CASH, trade_groups=groups), reason)


@pytest.mark.parametrize("refid", ["aggregate", "part-8"])
def test_consolidated_cash_refuses_an_extra_posting_under_any_group_reference(refid: str) -> None:
    """Keep the aggregate binding limited to its exact certified set of native rows.

    Given a complete consolidated trade proof,
    When the certified interval also carries a posting for the alias or a raw member,
    Then the extra row cannot share the group's reconciliation.
    """
    replay = _CONSOLIDATED_CASH
    extra = _posting("extra", refid, "110", _BTC, ("0", "0", "1"))
    interval = replace(replay.interval, venue_ledger_ids=("b1", "b2", "extra"))
    _assert_incomplete(
        replace(replay, interval=interval, postings=(*replay.postings, extra)),
        "unproven_trade_group",
    )


def test_consolidated_cash_still_requires_the_raw_execution_prefix() -> None:
    """Keep sequence, raw ID uniqueness and economic compatibility independent of aliases.

    Given a proven aggregate for two distinct same-side fills,
    When the input skips a sequence, repeats a raw fill, or supplies incompatible economics,
    Then the aggregate cannot cover those inconsistencies.
    """
    replay = _CONSOLIDATED_CASH
    first, last = replay.fills
    _assert_incomplete(
        replace(replay, fills=(first, replace(last, scope_sequence=10))), "execution_gap"
    )
    duplicate = replace(
        replay,
        current=replace(replay.current, source_watermark=10),
        fills=(first, last, replace(first, scope_sequence=10)),
    )
    _assert_incomplete(duplicate, "duplicate_execution")
    _assert_incomplete(
        replace(replay, fills=(first, replace(last, side="sell"))), "inconsistent_trade_group"
    )


def test_cash_example_uses_recorded_kraken_postings() -> None:
    """Replay the sanitized T1 through T6 legs with synthetic cuts and local costs.

    Given the recorded postings and quoted fees plus independent half-up rules,
    When the fifth cost is exactly halfway between two posting units,
    Then all six transfers agree and the closing base residual remains visible.
    """
    samples = margin_ledger_contract()
    base = CashAsset("spot", "currency", "XXRP")
    amounts = ("4.07", "4.07", "5", "5", "5", "4.99999999")
    costs = ("4.10129999", "3.98376001", "4.88298765", "4.87996789", "4.88145000", "4.88480001")
    fills = tuple(
        replace(
            _BUY,
            scope_sequence=i + 8,
            base=base,
            side=trade.side,
            refid=trade.alias,
            size_text=amounts[i],
            counter_amount_text=costs[i],
            fee_text=trade.fee_value,
            fee_asset=_EUR,
        )
        for i, trade in enumerate(samples.trades[:6])
    )
    rows = samples.ledgers[:12]
    assert {(x.type, x.subtype, x.aclass) for x in rows} == {("trade", "tradespot", "currency")}
    postings = tuple(
        _posting(
            row.alias,
            row.refid,
            str(101 + i // 2),
            CashAsset("spot", row.aclass, row.asset),
            (row.amount, row.fee, row.balance),
        )
        for i, row in enumerate(rows)
    )
    anchor = replace(_ANCHOR, balances=(CashBalance(base, "0"), CashBalance(_EUR, "90.3136")))
    current = replace(
        _CURRENT,
        source_watermark=13,
        balances=(CashBalance(base, "0.00000001"), CashBalance(_EUR, "90.0146")),
    )
    interval = replace(
        _INTERVAL,
        venue_ledger_ids=tuple(row.alias for row in rows),
        posting_rules=(CashHalfUpPolicy(base, 8, 8), CashHalfUpPolicy(_EUR, 4, 4)),
    )
    result = evaluate_cash_replay(CashReplay(anchor, current, interval, postings, fills))
    assert result.status == "matched"
    assert result.comparisons[0].expected == Decimal("0.00000001")


@pytest.mark.parametrize(
    ("rules", "reason"),
    [
        ((), "missing_posting_rule"),
        ((_INTERVAL.posting_rules[0],), "missing_posting_rule"),
        (_INTERVAL.posting_rules * 2, "duplicate_posting_rule"),
        ((CashHalfUpPolicy(_EUR, -1, 4),), "invalid_posting_precision"),
        ((CashHalfUpPolicy(_BTC, 8, 63),), "invalid_posting_precision"),
        ((CashHalfUpPolicy(_BTC, True, 8),), "invalid_posting_precision"),
    ],
)
def test_posting_precision_must_be_proven(rules: tuple[CashHalfUpPolicy, ...], reason: str) -> None:
    """Refuse to infer rounding from ledger values.

    Given two fully attributed trades,
    When a needed rule is absent or ambiguous,
    Then matching amounts cannot authorize a comparison.
    """
    _assert_incomplete(
        replace(_ROUND_TRIP, interval=replace(_INTERVAL, posting_rules=rules)), reason
    )


def test_fee_and_amount_round_independently_per_trade() -> None:
    """Apply each field's certified scale before computing net cash.

    Given a four-decimal gross amount rule and a two-decimal fee rule,
    When the trade reports more digits in both fields,
    Then only differences remaining after each rounding operation are discrepancies.
    """
    interval = replace(
        _INTERVAL, posting_rules=(CashHalfUpPolicy(_BTC, 10, 10), CashHalfUpPolicy(_EUR, 4, 2))
    )
    sell = replace(_SELL, counter_amount_text="11.30004", fee_text="0.015")
    replay = replace(_ROUND_TRIP, interval=interval, fills=(_BUY, sell))
    assert evaluate_cash_replay(replay).status == "matched"
    wrong = replace(replay, fills=(_BUY, replace(sell, fee_text="0.025")))
    result = evaluate_cash_replay(wrong)
    assert result.status == "mismatched"
    assert result.reason == "execution_ledger_mismatch"
    tiny = replace(replay, fills=(_BUY, replace(sell, counter_amount_text="0.00004")))
    _assert_incomplete(tiny, "zero_posted_amount")


def test_buy_and_sell_charge_each_native_fee_once() -> None:
    """Keep the base fee on entry and the quote fee on exit in their own currencies.

    Given two trades with paired postings at identical times within each pair,
    When the second trade lands exactly at the closing cut under low ambient precision,
    Then the tiny entry fee and the closing fee both settle exactly once.
    """
    with localcontext() as context:
        context.prec = 3
        context.traps[Inexact] = True
        result = evaluate_cash_replay(_ROUND_TRIP)
    assert result.status == "matched"
    assert result.reason is None
    zero = Decimal(0)
    final = Decimal("100.98")
    assert set(result.comparisons) == {
        CashComparison(_BTC, zero, zero, zero),
        CashComparison(_EUR, final, final, final),
    }


def test_empty_interval_preserves_separate_streams() -> None:
    """An empty certified interval preserves the opening inventory.

    Given two balance streams with the same currency code,
    When no trades or postings occur,
    Then both amounts remain individually identifiable.
    """
    reserve = replace(_EUR, stream="reserve")
    balances = (*_ANCHOR.balances, CashBalance(reserve, "7"))
    replay = replace(
        _EMPTY,
        anchor=replace(_ANCHOR, balances=balances),
        current=replace(_EMPTY.current, balances=balances),
    )
    result = evaluate_cash_replay(replay)
    assert result.status == "matched"
    assert {row.asset: row.expected for row in result.comparisons} == {
        _BTC: Decimal(0),
        _EUR: Decimal(100),
        reserve: Decimal(7),
    }


def test_unsupported_balance_class_stays_incomplete_even_without_trades() -> None:
    """Constrain replay to proven currency streams.

    Given two identical snapshots in an unsupported asset class,
    When there is no intervening ledger activity,
    Then the evidence still cannot prove a currency balance.
    """
    balances = (CashBalance(replace(_EUR, aclass="other"), "1"),)
    _assert_incomplete(
        replace(
            _EMPTY,
            anchor=replace(_ANCHOR, balances=balances),
            current=replace(_EMPTY.current, balances=balances),
        ),
        "unsupported_asset_class",
    )


def test_unexplained_venue_total_mismatches() -> None:
    """Keep the venue total independent of the two reconstructed balances.

    Given fully covered and consistent trades,
    When the reported closing total differs by a small amount,
    Then all three exact totals remain available for investigation.
    """
    actual = Decimal("100.98000000000001")
    balances = (CashBalance(_BTC, "0"), CashBalance(_EUR, str(actual)))
    result = evaluate_cash_replay(
        replace(_ROUND_TRIP, current=replace(_CURRENT, balances=balances))
    )
    assert result.status == "mismatched"
    assert result.reason == "closing_balance_mismatch"
    expected = Decimal("100.98")
    assert CashComparison(_EUR, expected, expected, actual) in result.comparisons


def test_discrepancies_with_equal_net_cash_are_still_visible() -> None:
    """Each attributed fill must agree with the venue individually.

    Given local purchase and sale costs both overstated by one cent,
    When the closing totals agree because the two mistakes offset,
    Then the fill comparison still detects the discrepancy.
    """
    fills = (
        replace(_BUY, counter_amount_text="10.31"),
        replace(_SELL, counter_amount_text="11.31"),
    )
    result = evaluate_cash_replay(replace(_ROUND_TRIP, fills=fills))
    assert result.status == "mismatched"
    assert result.reason == "execution_ledger_mismatch"
    assert result.comparisons
    assert all(row.expected == row.ledger == row.actual for row in result.comparisons)


def test_inconsistent_local_fee_mismatches() -> None:
    """The venue's ledger cannot silently determine the local fee.

    Given the sale reports a higher fee locally than on the exchange,
    When both legs and the venue balances are present,
    Then only the expected EUR balance reflects that extra cent.
    """
    fills = (_BUY, replace(_SELL, fee_text="0.03"))
    result = evaluate_cash_replay(replace(_ROUND_TRIP, fills=fills))
    assert result.status == "mismatched"
    final = Decimal("100.98")
    assert CashComparison(_EUR, Decimal("100.97"), final, final) in result.comparisons


def test_external_deposit_needs_attribution() -> None:
    """An external posting cannot establish cash ownership by arithmetic alone.

    Given a deposit that fully explains the change in EUR,
    When the interval contains no local execution or deposit ownership evidence,
    Then the result remains incomplete even with a continuous ledger.
    """
    credit = _posting("d1", "deposit", "115", _EUR, ("5", "0", "105"))
    credit = replace(credit, entry=replace(credit.entry, ledger_type="deposit"))
    closing = replace(_EMPTY.current, balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "105")))
    _assert_incomplete(
        replace(
            _EMPTY,
            current=closing,
            interval=replace(_INTERVAL, venue_ledger_ids=("d1",)),
            postings=(credit,),
        ),
        "unsupported_posting",
    )


def test_without_certification_even_an_empty_interval_is_incomplete() -> None:
    """Matching totals cannot replace explicit evidence for both boundaries.

    Given an empty interval whose start and end have identical balances,
    When the starting anchor or any required proof is missing,
    Then the cash comparison cannot establish a match.
    """
    _assert_incomplete(replace(_EMPTY, anchor=None), "missing_anchor")
    _assert_incomplete(replace(_EMPTY, anchor=replace(_ANCHOR, certified=False)))
    _assert_incomplete(replace(_EMPTY, current=replace(_EMPTY.current, certified=False)))
    _assert_incomplete(replace(_EMPTY, interval=replace(_EMPTY.interval, certified=False)))


def test_margin_or_unknown_liabilities_require_the_position_evaluator() -> None:
    """Cash consistency alone cannot account for leverage.

    Given apparently matching cash totals at both ends,
    When either cut lacks flatness proof or margin occurred between the cuts,
    Then even a closed position prevents a cash-only verdict.
    """
    _assert_incomplete(replace(_EMPTY, anchor=replace(_ANCHOR, flat_confirmed=False)))
    _assert_incomplete(replace(_EMPTY, current=replace(_EMPTY.current, flat_confirmed=False)))
    _assert_incomplete(
        replace(_EMPTY, interval=replace(_EMPTY.interval, margin_free=False)), "margin_not_excluded"
    )
    _assert_incomplete(
        replace(_ROUND_TRIP, fills=(_BUY, replace(_SELL, leverage=2))), "margin_execution"
    )


@pytest.mark.parametrize(
    "current",
    [
        replace(_CURRENT, wallet_public_id="another-wallet"),
        replace(_CURRENT, account_scope="another-account"),
        replace(_CURRENT, certificate_id="another-certificate"),
        replace(_CURRENT, source_watermark=6),
        replace(_CURRENT, source_watermark=-1),
        replace(_CURRENT, certificate_id=" "),
        replace(_CURRENT, time_text="99"),
        replace(_CURRENT, time_text="100"),
    ],
)
def test_foreign_or_reversed_cut_is_incomplete(current: CashCut) -> None:
    """Both cuts must describe one account and a strictly forward interval.

    Given a valid opening inventory,
    When the closing cut belongs to another scope or moves backward,
    Then the interval is unusable.
    """
    _assert_incomplete(replace(_ROUND_TRIP, current=current))


def test_incomplete_or_duplicate_inventory_is_unusable() -> None:
    """A missing asset is distinct from an explicitly witnessed zero.

    Given a round trip with a zero closing BTC balance,
    When either inventory omits a row or gives two totals for one stream,
    Then no total may be guessed or silently overwritten.
    """
    _assert_incomplete(replace(_EMPTY, anchor=replace(_ANCHOR, balances=())))
    _assert_incomplete(replace(_EMPTY, current=replace(_EMPTY.current, balances=())))
    missing_btc = replace(_CURRENT, balances=(_CURRENT.balances[1],))
    _assert_incomplete(replace(_ROUND_TRIP, current=missing_btc))
    duplicate = replace(_ANCHOR, balances=(*_ANCHOR.balances, _ANCHOR.balances[0]))
    _assert_incomplete(replace(_ROUND_TRIP, anchor=duplicate), "duplicate_balance")
    negative = replace(_CURRENT, balances=(CashBalance(_BTC, "-1"), CashBalance(_EUR, "1")))
    _assert_incomplete(replace(_ROUND_TRIP, current=negative), "negative_balance")


@pytest.mark.parametrize("value", ["nan", "Infinity", "", "1_0", "0.01 ", "9" * 65])
def test_invalid_native_numbers_are_refused(value: str) -> None:
    """Require exact, finite and unambiguous decimal text.

    Given a native amount in an invalid format,
    When replay encounters the posting,
    Then no exception or partial balance escapes.
    """
    malformed = replace(_LEGS[0], entry=replace(_LEGS[0].entry, amount_text=value))
    _assert_incomplete(replace(_ROUND_TRIP, postings=(malformed, *_LEGS[1:])), "invalid_decimal")


def test_manifest_cannot_omit_or_duplicate_ledger_ids() -> None:
    """Enforce exact membership even when the arithmetic would otherwise work.

    Given a continuous ledger with a valid local prefix,
    When the manifest names another start, omits an identity or repeats an entry,
    Then the selection cannot be certified.
    """
    _assert_incomplete(
        replace(_ROUND_TRIP, interval=replace(_INTERVAL, anchor_certificate_id="wrong"))
    )
    _assert_incomplete(replace(_ROUND_TRIP, interval=replace(_INTERVAL, venue_ledger_ids=("b1",))))
    repeated = replace(_LEGS[1], entry=replace(_LEGS[1].entry, venue_ledger_id="b1"))
    duplicated = replace(_INTERVAL, venue_ledger_ids=("b1", "b1", "s1", "s2"))
    _assert_incomplete(
        replace(_ROUND_TRIP, interval=duplicated, postings=(_LEGS[0], repeated, *_LEGS[2:]))
    )


@pytest.mark.parametrize(
    "entry",
    [
        replace(_LEGS[0].entry, wallet_public_id="elsewhere"),
        replace(_LEGS[0].entry, exchange="kraken_futures"),
        replace(_LEGS[0].entry, mode="paper"),
        replace(_LEGS[0].entry, ledger_time_text="100"),
        replace(_LEGS[0].entry, ledger_time_text="120.01"),
        replace(_LEGS[0].entry, subtype="unknown"),
        replace(_LEGS[0].entry, subtype=""),
        replace(_LEGS[0].entry, ledger_type="staking", subtype=""),
        replace(_LEGS[0].entry, ledger_time_text="110.124"),
        replace(_LEGS[0].entry, refid="unknown"),
        replace(_LEGS[0].entry, balance_text="1.0000000001"),
        replace(_LEGS[0].entry, asset="BTC"),
        replace(_LEGS[0].entry, fee_text="-0.0000000001"),
        replace(_LEGS[0].entry, amount_text="-1", fee_text="0", balance_text="-1"),
    ],
)
def test_posting_identity_timing_and_continuity_are_required(entry: VenueLedgerEntryRecord) -> None:
    """The closing balance alone cannot certify the posting chain.

    Given a round trip with its original closing inventory,
    When a posting breaks the account, timing, ownership or balance evidence,
    Then the entire comparison remains incomplete.
    """
    first = replace(_LEGS[0], entry=entry)
    _assert_incomplete(replace(_ROUND_TRIP, postings=(first, *_LEGS[1:])))


@pytest.mark.parametrize("times", [("120", "110.125"), ("100", "120"), ("110.125", "120.5")])
def test_times_that_go_back_or_leave_the_interval_are_refused(times: tuple[str, str]) -> None:
    """Fitting balances don't make up for a wrong time.

    Given a purchase and a sale whose balances fit,
    When the sale is older than the purchase, or one of them lies outside the interval,
    Then the comparison refuses the order.
    """
    legs = tuple(
        replace(leg, entry=replace(leg.entry, ledger_time_text=times[index // 2]))
        for index, leg in enumerate(_LEGS)
    )
    _assert_incomplete(replace(_ROUND_TRIP, postings=legs), "native_ordering_unproven")


def test_running_balance_orders_trades_of_the_same_moment() -> None:
    """Two trades can have the same time, for example two fills of one order.

    Given two distinct trades at the same exact time in the same asset streams,
    When they come in the order of their balances, or the other way round,
    Then only the order of the balances leads to a result.
    """
    purchases = tuple(replace(p, entry=replace(p.entry, ledger_time_text="120")) for p in _LEGS[:2])
    fitting = (*purchases, *_LEGS[2:])
    assert evaluate_cash_replay(replace(_ROUND_TRIP, postings=fitting)).status == "matched"
    turned = (*_LEGS[2:], *purchases)
    ids = tuple(posting.entry.venue_ledger_id for posting in turned)
    interval = replace(_INTERVAL, venue_ledger_ids=ids)
    _assert_incomplete(
        replace(_ROUND_TRIP, postings=turned, interval=interval), "native_balance_chain_break"
    )


def test_incomplete_or_duplicate_trade_legs_are_unusable() -> None:
    """Require a complete and uniquely attributed set of trade legs.

    Given a manifest covering every supplied ledger ID,
    When a local execution lacks a leg or has a third posting,
    Then structural gaps are detected independently of the manifest.
    """
    missing = replace(_INTERVAL, venue_ledger_ids=("b1", "b2", "s1"))
    _assert_incomplete(
        replace(_ROUND_TRIP, interval=missing, postings=_LEGS[:-1]), "unattributed_trade_legs"
    )
    extra = _posting("b3", "buy", "111", _EUR, ("0", "0", "89.70"))
    expanded = replace(_INTERVAL, venue_ledger_ids=("b1", "b2", "b3", "s1", "s2"))
    _assert_incomplete(
        replace(_ROUND_TRIP, interval=expanded, postings=(*_LEGS[:2], extra, *_LEGS[2:])),
        "ambiguous_trade_legs",
    )


@pytest.mark.parametrize(
    "sell",
    [
        replace(_SELL, scope_sequence=8),
        replace(_SELL, scope_sequence=10),
        replace(_SELL, wallet_public_id="elsewhere"),
        replace(_SELL, refid="buy"),
        replace(_SELL, refid="other"),
        replace(_SELL, quote=_BTC),
        replace(_SELL, size_text="0"),
        replace(_SELL, counter_amount_text="-1"),
        replace(_SELL, fee_text="-0.02"),
        replace(_SELL, fee_asset=replace(_EUR, asset="EURC")),
    ],
)
def test_invalid_or_unattributed_fill_is_incomplete(sell: CashFill) -> None:
    """Require a continuous, uniquely owned and economically valid execution prefix.

    Given a valid ledger with both sides of each trade,
    When the second fill has an invalid sequence, identity, amount or asset,
    Then its ledger entries alone cannot establish a match.
    """
    _assert_incomplete(replace(_ROUND_TRIP, fills=(_BUY, sell)))


_MARGIN_LEGS = (
    _posting("m1", "buy", "110.125", _EUR, ("0.0000", "0.0200", "99.9800")),
    _posting("m2", "sell", "120", _EUR, ("1.0000", "0.0300", "100.9500")),
)
_MARGIN_TRIP = replace(
    _ROUND_TRIP,
    current=replace(_CURRENT, balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "100.95"))),
    interval=replace(
        _INTERVAL, venue_ledger_ids=("m1", "m2"), margin_free=False, leverage_proven=True
    ),
    postings=tuple(
        replace(posting, entry=replace(posting.entry, ledger_type="margin", subtype=""))
        for posting in _MARGIN_LEGS
    ),
    fills=(
        replace(
            _BUY,
            size_text="1",
            counter_amount_text="100",
            fee_text="0.02",
            fee_asset=_EUR,
            leverage=2,
        ),
        replace(_SELL, counter_amount_text="101", fee_text="0.03", leverage=2),
    ),
)


@pytest.mark.parametrize(
    ("buy_fees", "group_sell", "reason"),
    [
        (("0.01004", "0.00996"), True, None),
        (("0.01004", "0.00996"), False, None),
        (("0.01005", "0.00995"), True, "rounding_unproven"),
    ],
)
def test_consolidated_margin_replays_one_native_event_for_each_settlement(
    buy_fees: tuple[str, str], group_sell: bool, reason: str | None
) -> None:
    """Settle a leveraged cycle with a consolidated opening and either kind of close.

    Given a split buy and a split or single sell with exact unrounded fees,
    When the original executions reconcile against one native margin row per trade,
    Then the closing balance is verified only if fee rounding gives the same total both ways.
    """
    buy, sell = _MARGIN_TRIP.fills
    fills: tuple[CashFill, ...] = (
        replace(
            buy, refid="b1", size_text="0.4", counter_amount_text="39.995", fee_text=buy_fees[0]
        ),
        replace(
            buy,
            refid="b2",
            scope_sequence=9,
            size_text="0.6",
            counter_amount_text="60.005",
            fee_text=buy_fees[1],
        ),
        replace(
            sell,
            refid="s1",
            scope_sequence=10,
            size_text="0.4",
            counter_amount_text="40.005",
            fee_text="0.01004",
        ),
        replace(
            sell,
            refid="s2",
            scope_sequence=11,
            size_text="0.6",
            counter_amount_text="60.995",
            fee_text="0.01996",
        ),
    )
    groups: tuple[CashTradeGroup, ...] = (
        CashTradeGroup("buy", ("b1", "b2"), ("m1",)),
        CashTradeGroup("sell", ("s1", "s2"), ("m2",)),
    )
    if not group_sell:
        fills = (*fills[:2], replace(sell, scope_sequence=10))
        groups = groups[:1]
    replay = replace(
        _MARGIN_TRIP,
        current=replace(_MARGIN_TRIP.current, source_watermark=fills[-1].scope_sequence),
        fills=fills,
        trade_groups=groups,
    )
    if reason is not None:
        _assert_incomplete(replay, reason)
        return
    result = evaluate_cash_replay(replay)
    assert (result.status, result.reason) == ("matched", None)
    total = Decimal("100.95")
    assert result.comparisons[1] == CashComparison(_EUR, total, total, total)


@pytest.mark.parametrize(
    ("cited_ledger_id", "charged_at", "trade_time", "reason"),
    [
        ("m1", "14510.125", None, None),
        ("m1", "14510.125", Decimal("110.124"), None),
        ("m1", "14510.125000001", Decimal("110.125000001"), None),
        ("m1", "14510.125", Decimal("110.125000001"), "margin_rollover_unproven"),
        ("m1", "14510.125", Decimal("110.125" + "0" * 170 + "1"), "margin_rollover_unproven"),
        ("m1", "14510.125", Decimal("14515"), "margin_rollover_unproven"),
        ("m1", "14510", Decimal("110"), "margin_rollover_unproven"),
        ("m1", "110.125", None, "unproven_trade_group"),
        ("rollover", "14510.125", None, "unproven_trade_group"),
    ],
)
def test_consolidated_opening_keeps_later_rollover_conversion_independent(
    cited_ledger_id: str, charged_at: str, trade_time: Decimal | None, reason: str | None
) -> None:
    """Keep the original margin settlement while replaying independently observed charges.

    Given a consolidated buy with its initial margin row and an ordinary closing fill,
    When the ledger includes a rollover fee paid through an EURC conversion,
    Then only the cited settlement and a charge due after both opening clocks support a match.
    """
    eurc = CashAsset("spot", "currency", "EURC")
    buy, sell = _MARGIN_TRIP.fills
    charge_rows = (
        (
            _posting("credit", "buy", charged_at, eurc, ("0.020000", "0", "0.020000")),
            "collateralconversion",
        ),
        (
            _posting("debit", "buy", charged_at, _EUR, ("-0.0200", "0", "99.9600")),
            "collateralconversion",
        ),
        (_posting("rollover", "buy", charged_at, eurc, ("0", "0.020000", "0")), "rollover"),
    )
    opening, closing = _MARGIN_TRIP.postings
    postings = (
        opening,
        *(
            replace(row, entry=replace(row.entry, ledger_type=kind, subtype=""))
            for row, kind in charge_rows
        ),
        replace(
            closing, entry=replace(closing.entry, ledger_time_text="14520", balance_text="100.9300")
        ),
    )
    replay = replace(
        _MARGIN_TRIP,
        anchor=replace(_ANCHOR, balances=(*_ANCHOR.balances, CashBalance(eurc, "0"))),
        current=replace(
            _CURRENT,
            time_text="15000",
            source_watermark=10,
            balances=(
                CashBalance(_BTC, "0"),
                CashBalance(_EUR, "100.9300"),
                CashBalance(eurc, "0"),
            ),
        ),
        interval=replace(
            _MARGIN_TRIP.interval,
            posting_rules=(*_INTERVAL.posting_rules, CashHalfUpPolicy(eurc, 6, 6)),
            venue_ledger_ids=tuple(posting.entry.venue_ledger_id for posting in postings),
        ),
        postings=postings,
        fills=(
            replace(buy, refid="buy-a", size_text="0.5", counter_amount_text="50", fee_text="0.01"),
            replace(
                buy,
                refid="buy-b",
                scope_sequence=9,
                size_text="0.5",
                counter_amount_text="50",
                fee_text="0.01",
            ),
            replace(sell, scope_sequence=10),
        ),
        trade_groups=(CashTradeGroup("buy", ("buy-a", "buy-b"), (cited_ledger_id,), trade_time),),
    )
    result = evaluate_cash_replay(replay)
    assert (result.status, result.reason) == ("matched" if reason is None else "incomplete", reason)


@pytest.mark.parametrize("cash_fills", [False, True])
def test_margin_free_flag_still_refuses_leveraged_activity(cash_fills: bool) -> None:
    """Keep the original restrictions when the interval is declared margin-free.

    Given the existing margin-free replay mode with affirmative leverage proof as well,
    When the fills or only the postings indicate leveraged activity,
    Then the original margin execution or unsupported posting refusal wins.
    """
    fills = (_BUY, _SELL) if cash_fills else _MARGIN_TRIP.fills
    replay = replace(
        _MARGIN_TRIP, interval=replace(_MARGIN_TRIP.interval, margin_free=True), fills=fills
    )
    _assert_incomplete(replay, "unsupported_posting" if cash_fills else "margin_execution")


@pytest.mark.parametrize("leverage", [0, 1, -2, True, 2.0, "2"])
def test_only_proven_integer_leverage_of_at_least_two_is_supported(leverage: object) -> None:
    """A raw leverage field must distinctly describe cash or a leveraged fill.

    Given an otherwise complete leveraged round trip with affirmative provenance,
    When a fill's leverage is malformed or below two,
    Then replay refuses it before comparing the postings.
    """
    buy, sell = _MARGIN_TRIP.fills
    _assert_incomplete(
        replace(_MARGIN_TRIP, fills=(replace(buy, leverage=leverage), sell)), "margin_execution"
    )


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"side": "short"}, "invalid_side"),
        ({"fee_asset": _BTC}, "unsupported_fee_asset"),
        ({"fee_asset": replace(_EUR, stream="other")}, "unsupported_fee_asset"),
        ({"fee_asset": replace(_EUR, asset="EURC")}, "unsupported_fee_asset"),
        ({"size_text": "0"}, "invalid_fill"),
        ({"scope_sequence": 7}, "execution_gap"),
    ],
)
def test_leveraged_fills_need_the_same_local_execution_evidence(
    changes: dict[str, str | int | CashAsset], reason: str
) -> None:
    """A fill with leverage has to be as clear as any other one.

    Given a complete leveraged round trip,
    When a local execution contains an invalid side, sequence or amount, or names its fee in
        another asset than the euros of the pair, even in the one that Kraken charged,
    Then replay reports the corresponding failure independent of its valid postings.
    """
    buy, sell = _MARGIN_TRIP.fills
    _assert_incomplete(replace(_MARGIN_TRIP, fills=(replace(buy, **changes), sell)), reason)


@pytest.mark.parametrize(
    ("postings", "reason"),
    [
        ((), "unattributed_trade_legs"),
        (_MARGIN_TRIP.postings[:1], "unattributed_trade_legs"),
        (
            (
                replace(
                    _MARGIN_TRIP.postings[0],
                    entry=replace(_MARGIN_TRIP.postings[0].entry, balance_text="100"),
                ),
                _MARGIN_TRIP.postings[1],
            ),
            "native_balance_chain_break",
        ),
    ],
)
def test_leveraged_postings_need_a_native_chain_and_complete_attribution(
    postings: tuple[CashPosting, ...], reason: str
) -> None:
    """Proving leverage alone is insufficient to settle a position.

    Given a local opening and closing fill between two flat cuts,
    When the selected ledger is missing a charge or breaks a running balance,
    Then replay withholds the comparison using its stable reason.
    """
    interval = replace(
        _MARGIN_TRIP.interval, venue_ledger_ids=tuple(p.entry.venue_ledger_id for p in postings)
    )
    _assert_incomplete(replace(_MARGIN_TRIP, interval=interval, postings=postings), reason)


def test_leverage_needs_a_unique_balance_stream_per_raw_code() -> None:
    """A raw margin asset must identify exactly one balance stream.

    Given valid postings in one euro stream and the same raw code in a second stream,
    When the leveraged event amounts are applied to the expected inventory,
    Then replay refuses the ambiguity.
    """
    reserve = CashBalance(replace(_EUR, stream="reserve"), "7")
    anchor = replace(_ANCHOR, balances=(*_ANCHOR.balances, reserve))
    current = replace(_MARGIN_TRIP.current, balances=(*_MARGIN_TRIP.current.balances, reserve))
    _assert_incomplete(
        replace(_MARGIN_TRIP, anchor=anchor, current=current), "ambiguous_asset_name"
    )


def test_leveraged_pair_cannot_select_another_inventory_stream() -> None:
    """Keep local asset identities bound to the proven stream during raw-code replay.

    Given a valid margin balance chain in the spot wallet,
    When the local execution mapping puts its quote in a separate reserve stream,
    Then equal monetary amounts cannot make those two streams agree.
    """
    buy, sell = _MARGIN_TRIP.fills
    reserve = replace(_EUR, stream="reserve")
    changed = replace(buy, quote=reserve, fee_asset=reserve)
    _assert_incomplete(replace(_MARGIN_TRIP, fills=(changed, sell)), "ambiguous_asset_name")


@pytest.mark.parametrize(
    ("rules", "reason"),
    [
        (_INTERVAL.posting_rules[:1], "missing_posting_rule"),
        ((_INTERVAL.posting_rules[0], CashHalfUpPolicy(_EUR, 4, 2)), "invalid_posting_precision"),
    ],
)
def test_leveraged_charges_need_one_shared_posting_scale(
    rules: tuple[CashHalfUpPolicy, ...], reason: str
) -> None:
    """Check that the leveraged charge has an applicable asset rule.

    Given a complete leveraged round trip in euros,
    When the rounding scale for the charge is missing or disagrees between amount and fee,
    Then the comparison cannot apply a single scale to the event.
    """
    interval = replace(_MARGIN_TRIP.interval, posting_rules=rules)
    _assert_incomplete(replace(_MARGIN_TRIP, interval=interval), reason)


def test_leveraged_fee_difference_reaches_the_closing_comparison() -> None:
    """Local rounded fees determine the expected totals for leveraged trades.

    Given a margin round trip with a continuous native ledger,
    When the local closing fee is one euro posting unit higher,
    Then the expected balance shows that extra charge and replay reports a difference.
    """
    buy, sell = _MARGIN_TRIP.fills
    result = evaluate_cash_replay(
        replace(_MARGIN_TRIP, fills=(buy, replace(sell, fee_text="0.0301")))
    )
    assert (result.status, result.reason) == ("mismatched", "execution_ledger_mismatch")
    assert result.comparisons[1] == CashComparison(
        _EUR, Decimal("100.9499"), Decimal("100.95"), Decimal("100.95")
    )


def test_leveraged_and_cash_round_trips_can_share_a_ledger() -> None:
    """Add the expected movements of both types of fill to a single inventory.

    Given a cash round trip followed by a separate leveraged round trip on the same pair,
    When fees and results agree and the ledger contains the complete chain,
    Then the expected closing total includes both movements.
    """
    leveraged = tuple(
        replace(
            posting,
            entry=replace(
                posting.entry,
                refid=f"leveraged-{posting.entry.refid}",
                ledger_time_text=when,
                balance_text=balance,
            ),
        )
        for posting, when, balance in zip(
            _MARGIN_TRIP.postings, ("121", "122"), ("100.96", "101.93"), strict=True
        )
    )
    fills = tuple(
        replace(fill, refid=f"leveraged-{fill.refid}", scope_sequence=fill.scope_sequence + 2)
        for fill in _MARGIN_TRIP.fills
    )
    current = replace(
        _CURRENT,
        source_watermark=11,
        time_text="122",
        balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "101.93")),
    )
    interval = replace(
        _MARGIN_TRIP.interval, venue_ledger_ids=(*_INTERVAL.venue_ledger_ids, "m1", "m2")
    )
    result = evaluate_cash_replay(
        CashReplay(_ANCHOR, current, interval, (*_LEGS, *leveraged), (_BUY, _SELL, *fills))
    )
    assert (result.status, result.reason) == ("matched", None)
    total = Decimal("101.93")
    assert result.comparisons[1] == CashComparison(_EUR, total, total, total)


def test_malformed_rollover_and_conversion_timestamps_report_margin_rollover_unproven() -> None:
    """Classify malformed rollover and rollover-ref conversion timestamps as contradictory.

    Given: A certified replay with (1) a rollover row having an empty or non-decimal
        timestamp, (2) a collateral conversion sharing a rollover's refid with a non-decimal
        timestamp, and (3) a non-rollover margin row with a non-decimal timestamp.
    When: ``evaluate_cash_replay`` evaluates each replay.
    Then: Both rollover-related cases refuse with ``margin_rollover_unproven`` while the
        non-rollover margin row preserves ``invalid_decimal``.
    """
    for bad_time in ("", "-1", "not-a-decimal"):
        base = _posting("r-bad", "ref-1", bad_time, _EUR, ("0.0000", "0.0200", "99.9800"))
        bad_roll = replace(base, entry=replace(base.entry, ledger_type="rollover", subtype=""))
        replay = replace(
            _MARGIN_TRIP,
            interval=replace(_MARGIN_TRIP.interval, venue_ledger_ids=("r-bad",)),
            postings=(bad_roll,),
        )
        assert evaluate_cash_replay(replay).reason == "margin_rollover_unproven"

    for bad_amount, bad_fee in (("", "0.0200"), ("0.0000", "")):
        base_af = _posting("r-af", "ref-1", "115", _EUR, (bad_amount, bad_fee, "99.9800"))
        bad_af_roll = replace(
            base_af, entry=replace(base_af.entry, ledger_type="rollover", subtype="")
        )
        af_replay = replace(
            _MARGIN_TRIP,
            interval=replace(_MARGIN_TRIP.interval, venue_ledger_ids=("r-af",)),
            postings=(bad_af_roll,),
        )
        assert evaluate_cash_replay(af_replay).reason == "margin_rollover_unproven"

    good_roll = replace(
        _posting("r-ok", "ref-1", "115", _EUR, ("0.0000", "0.0200", "99.9800")),
        entry=replace(
            _posting("r-ok", "ref-1", "115", _EUR, ("0.0000", "0.0200", "99.9800")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    bad_conv = replace(
        _posting("c-bad", "ref-1", "bad-ts", _EUR, ("-0.0200", "0.0000", "99.9600")),
        entry=replace(
            _posting("c-bad", "ref-1", "bad-ts", _EUR, ("-0.0200", "0.0000", "99.9600")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    conv_replay = replace(
        _MARGIN_TRIP,
        interval=replace(_MARGIN_TRIP.interval, venue_ledger_ids=("r-ok", "c-bad")),
        postings=(good_roll, bad_conv),
    )
    assert evaluate_cash_replay(conv_replay).reason == "margin_rollover_unproven"

    bad_margin = replace(
        _MARGIN_TRIP.postings[0],
        entry=replace(_MARGIN_TRIP.postings[0].entry, ledger_time_text="bad-ts"),
    )
    margin_replay = replace(
        _MARGIN_TRIP,
        interval=replace(
            _MARGIN_TRIP.interval, venue_ledger_ids=(bad_margin.entry.venue_ledger_id,)
        ),
        postings=(bad_margin,),
    )
    assert evaluate_cash_replay(margin_replay).reason == "invalid_decimal"


def test_unmatched_tradespot_respects_earlier_rollover_timeline_in_cash_replay() -> None:
    """Queue unmatched ``trade/tradespot`` postings on the rollover timeline after balance checks.

    Given: ``_MARGIN_TRIP`` with a rollover at ``14510.125`` (over-cap ``0.0402`` vs valid
        ``0.0200``), close at ``14511``, and an unmatched ``trade/tradespot`` posting on an
        unknown refid at ``14512`` with valid running balances through a closing cut at ``15000``.
    When: Evaluated by ``evaluate_cash_replay``.
    Then: The earlier over-cap rollover refuses with ``margin_rollover_unproven`` ahead of the
        later unmatched cash row, while the valid-rollover control refuses with
        ``unattributed_trade_legs`` at ``14512``.
    """
    m1 = _MARGIN_TRIP.postings[0]
    for fee_text, roll_bal, close_bal, extra_bal, expected in (
        ("0.0402", "99.9398", "100.9098", "101.9098", "margin_rollover_unproven"),
        ("0.0200", "99.9600", "100.9300", "101.9300", "unattributed_trade_legs"),
    ):
        roll_base = _posting("r1", "buy", "14510.125", _EUR, ("0.0000", fee_text, roll_bal))
        roll = replace(
            roll_base, entry=replace(roll_base.entry, ledger_type="rollover", subtype="")
        )
        m2 = replace(
            _MARGIN_TRIP.postings[1],
            entry=replace(
                _MARGIN_TRIP.postings[1].entry,
                ledger_time_text="14511",
                balance_text=close_bal,
            ),
        )
        extra_spot = _posting("t-extra", "unknown", "14512", _EUR, ("1.0000", "0.0000", extra_bal))
        replay = replace(
            _MARGIN_TRIP,
            current=replace(
                _MARGIN_TRIP.current,
                time_text="15000",
                balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, extra_bal)),
            ),
            interval=replace(
                _MARGIN_TRIP.interval,
                venue_ledger_ids=("m1", "r1", "m2", "t-extra"),
            ),
            postings=(m1, roll, m2, extra_spot),
        )
        assert evaluate_cash_replay(replay).reason == expected

    neg_fee_spot = _posting("t-neg", "unknown", "14512", _EUR, ("1.0000", "-0.0001", "101.9099"))
    overcap_roll = replace(
        _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0402", "99.9398")),
        entry=replace(
            _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0402", "99.9398")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2_over = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(
            _MARGIN_TRIP.postings[1].entry,
            ledger_time_text="14511",
            balance_text="100.9098",
        ),
    )
    neg_over_replay = replace(
        _MARGIN_TRIP,
        current=replace(
            _MARGIN_TRIP.current,
            time_text="15000",
            balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "101.9099")),
        ),
        interval=replace(_MARGIN_TRIP.interval, venue_ledger_ids=("m1", "r1", "m2", "t-neg")),
        postings=(m1, overcap_roll, m2_over, neg_fee_spot),
    )
    assert evaluate_cash_replay(neg_over_replay).reason == "margin_rollover_unproven"

    valid_roll = replace(
        _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9600")),
        entry=replace(
            _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9600")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2_ok = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(
            _MARGIN_TRIP.postings[1].entry,
            ledger_time_text="14511",
            balance_text="100.9300",
        ),
    )
    neg_fee_ok = _posting("t-neg", "unknown", "14512", _EUR, ("1.0000", "-0.0001", "101.9301"))
    neg_ok_replay = replace(
        _MARGIN_TRIP,
        current=replace(
            _MARGIN_TRIP.current,
            time_text="15000",
            balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "101.9301")),
        ),
        interval=replace(_MARGIN_TRIP.interval, venue_ledger_ids=("m1", "r1", "m2", "t-neg")),
        postings=(m1, valid_roll, m2_ok, neg_fee_ok),
    )
    assert evaluate_cash_replay(neg_ok_replay).reason == "unsupported_fee"


def test_off_grid_and_malformed_rollover_conversion_and_leading_zero_fill_only() -> None:
    """Reject off-grid/malformed rollover conversion debits and keep fill-only leading zeros.

    Given: (1) A EURC rollover at 14510.125 paid with an 11-decimal XXBT debit under a
        10-decimal XXBT rule; (2) the same EURC rollover group with empty ``amount_text`` or
        ``fee_text`` on its conversion debit; and (3) fill-only ``_ROUND_TRIP`` with leading-
        zero buy timestamps ``0110.125``.
    When: Evaluated by ``evaluate_cash_replay``.
    Then: Cases (1) and (2) refuse with ``margin_rollover_unproven``, while case (3) matches
        identically to #1306.
    """
    eurc = CashAsset("spot", "currency", "EURC")
    rules = (*_MARGIN_TRIP.interval.posting_rules, CashHalfUpPolicy(eurc, 6, 6))
    assert _MARGIN_TRIP.anchor is not None and _MARGIN_TRIP.current is not None
    anchor = replace(
        _MARGIN_TRIP.anchor,
        balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "100"), CashBalance(eurc, "0")),
    )
    current = replace(
        _MARGIN_TRIP.current,
        time_text="15000",
        balances=(
            CashBalance(_BTC, "0.99979999999"),
            CashBalance(_EUR, "100.9500"),
            CashBalance(eurc, "0"),
        ),
    )
    conv_credit = replace(
        _posting("cc", "buy", "14510.125", eurc, ("0.020000", "0.000000", "0.020000")),
        entry=replace(
            _posting("cc", "buy", "14510.125", eurc, ("0.020000", "0.000000", "0.020000")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    conv_debit = replace(
        _posting("cd", "buy", "14510.125", _BTC, ("-0.00020000001", "0", "0.99979999999")),
        entry=replace(
            _posting(
                "cd", "buy", "14510.125", _BTC, ("-0.00020000001", "0", "0.99979999999")
            ).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    eurc_roll = replace(
        _posting("rr", "buy", "14510.125", eurc, ("0.000000", "0.020000", "0.000000")),
        entry=replace(
            _posting("rr", "buy", "14510.125", eurc, ("0.000000", "0.020000", "0.000000")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2 = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(_MARGIN_TRIP.postings[1].entry, ledger_time_text="14511"),
    )
    off_grid_replay = replace(
        _MARGIN_TRIP,
        anchor=anchor,
        current=current,
        interval=replace(
            _MARGIN_TRIP.interval,
            posting_rules=rules,
            venue_ledger_ids=("m1", "cc", "cd", "rr", "m2"),
        ),
        postings=(_MARGIN_TRIP.postings[0], conv_credit, conv_debit, eurc_roll, m2),
    )
    assert evaluate_cash_replay(off_grid_replay).reason == "margin_rollover_unproven"

    for field_name in ("amount_text", "fee_text"):
        bad_debit = replace(conv_debit, entry=replace(conv_debit.entry, **{field_name: ""}))
        bad_replay = replace(
            off_grid_replay,
            postings=(_MARGIN_TRIP.postings[0], conv_credit, bad_debit, eurc_roll, m2),
        )
        assert evaluate_cash_replay(bad_replay).reason == "margin_rollover_unproven"

    leading_zero_postings = tuple(
        (
            replace(p, entry=replace(p.entry, ledger_time_text="0110.125"))
            if p.entry.ledger_time_text == "110.125"
            else p
        )
        for p in _ROUND_TRIP.postings
    )
    assert evaluate_cash_replay(replace(_ROUND_TRIP, postings=leading_zero_postings)).status == (
        "matched"
    )


@pytest.mark.parametrize(
    ("first", "last", "reason"),
    [
        (("0.000000", "0.010000", "0.010000"), ("0.000000", "0.010000"), None),
        (
            ("0.0000001", "0.010000", "0.0099999"),
            ("-0.0000001", "0.0100001"),
            "posting_scale_mismatch",
        ),
        (
            ("0.000000", "0.0100001", "0.0100001"),
            ("0.000000", "0.010000"),
            "margin_conversion_unproven",
        ),
    ],
)
def test_direct_rollover_replay_requires_on_grid_closing_results_and_credits(
    first: tuple[str, str, str],
    last: tuple[str, str],
    reason: str | None,
) -> None:
    """Require the closing results and EURC credits to sit on the certified grid.

    Given: Two partial closes with offsetting results and a rollover between them.
    When: Direct cash replay checks balanced native postings with six-decimal EURC rules.
    Then: The on-grid replay matches and off-grid results or credits withhold comparison.
    """
    eurc = CashAsset("spot", "currency", "EURC")
    buy, sell = _MARGIN_TRIP.fills
    balances = (*_ANCHOR.balances, CashBalance(eurc, "0"))
    first_result, first_fee, first_credit = first
    last_result, last_credit = last
    rows = (
        (
            _posting("c1", "sell", "120", eurc, (first_credit, "0", first_credit)),
            "collateralconversion",
        ),
        (_posting("d1", "sell", "120", _EUR, ("-0.0100", "0", "99.9700")), "collateralconversion"),
        (_posting("m2", "sell", "120", eurc, (first_result, first_fee, "0")), "margin"),
        (_posting("rr", "buy", "14510.125", _EUR, ("0", "0.0200", "99.9500")), "rollover"),
        (
            _posting("c2", "last", "14511", eurc, (last_credit, "0", last_credit)),
            "collateralconversion",
        ),
        (
            _posting("d2", "last", "14511", _EUR, ("-0.0100", "0", "99.9400")),
            "collateralconversion",
        ),
        (_posting("m3", "last", "14511", eurc, (last_result, "0.010000", "0")), "margin"),
    )
    postings = (_MARGIN_TRIP.postings[0],) + tuple(
        replace(posting, entry=replace(posting.entry, ledger_type=kind, subtype=""))
        for posting, kind in rows
    )
    replay = replace(
        _MARGIN_TRIP,
        anchor=replace(_ANCHOR, balances=balances),
        current=replace(
            _CURRENT,
            time_text="15000",
            source_watermark=10,
            balances=(CashBalance(_BTC, "0"), CashBalance(_EUR, "99.9400"), CashBalance(eurc, "0")),
        ),
        interval=replace(
            _MARGIN_TRIP.interval,
            posting_rules=(*_INTERVAL.posting_rules, CashHalfUpPolicy(eurc, 6, 6)),
            venue_ledger_ids=tuple(posting.entry.venue_ledger_id for posting in postings),
        ),
        postings=postings,
        fills=(
            replace(buy, size_text="2", counter_amount_text="200"),
            replace(sell, counter_amount_text="100", fee_text="0.01"),
            replace(
                sell, scope_sequence=10, refid="last", counter_amount_text="100", fee_text="0.01"
            ),
        ),
    )
    result = evaluate_cash_replay(replay)
    assert (result.status, result.reason) == ("matched" if reason is None else "incomplete", reason)


def test_round5_fill_conv_grid_known_neg_fee_shifted_conv_and_fill_only_sign() -> None:
    """Enforce fill conversion grid, defer known negative fees, keep shifted rollover reason, and preserve fill-only sign parity.

    Given: (1) A rollover interval whose opening EURC fill conversion takes an 11-decimal
        XXBT debit; (2) a known unleveraged spot buy at 14512 with a ``-0.0001`` ZEUR fee
        after either an over-cap or valid rollover at 14510.125; (3) a shifted rollover
        conversion at 14510.126 with an empty ``fee_text``; and (4) fill-only ``_ROUND_TRIP``
        with negative timestamp ``"-110.125"``.
    When: Evaluated by ``evaluate_cash_replay``.
    Then: Case (1) returns ``margin_conversion_unproven``; case (2) returns
        ``margin_rollover_unproven`` when over-cap and ``unsupported_fee`` when valid;
        case (3) returns ``margin_rollover_unproven``; and case (4) returns
        ``native_ordering_unproven`` identically to #1306.
    """
    eurc = CashAsset("spot", "currency", "EURC")
    rules = (*_MARGIN_TRIP.interval.posting_rules, CashHalfUpPolicy(eurc, 6, 6))
    assert _MARGIN_TRIP.anchor is not None and _MARGIN_TRIP.current is not None
    anchor_grid = replace(
        _MARGIN_TRIP.anchor,
        balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "100"), CashBalance(eurc, "0")),
    )
    current_grid = replace(
        _MARGIN_TRIP.current,
        time_text="15000",
        balances=(
            CashBalance(_BTC, "0.99979999999"),
            CashBalance(_EUR, "100.9500"),
            CashBalance(eurc, "0"),
        ),
    )
    open_cc = replace(
        _posting("cc", "buy", "110.125", eurc, ("0.020000", "0.000000", "0.020000")),
        entry=replace(
            _posting("cc", "buy", "110.125", eurc, ("0.020000", "0.000000", "0.020000")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    open_cd = replace(
        _posting("cd", "buy", "110.125", _BTC, ("-0.00020000001", "0", "0.99979999999")),
        entry=replace(
            _posting("cd", "buy", "110.125", _BTC, ("-0.00020000001", "0", "0.99979999999")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    open_m1 = replace(
        _posting("m1", "buy", "110.125", eurc, ("0.000000", "0.020000", "0.000000")),
        entry=replace(
            _posting("m1", "buy", "110.125", eurc, ("0.000000", "0.020000", "0.000000")).entry,
            ledger_type="margin",
            subtype="",
        ),
    )
    zeur_roll = replace(
        _posting("rr", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9800")),
        entry=replace(
            _posting("rr", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9800")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2_grid = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(
            _MARGIN_TRIP.postings[1].entry,
            ledger_time_text="14511",
            balance_text="100.9500",
        ),
    )
    fill_off_grid = replace(
        _MARGIN_TRIP,
        anchor=anchor_grid,
        current=current_grid,
        interval=replace(
            _MARGIN_TRIP.interval,
            posting_rules=rules,
            venue_ledger_ids=("cc", "cd", "m1", "rr", "m2"),
        ),
        postings=(open_cc, open_cd, open_m1, zeur_roll, m2_grid),
    )
    assert evaluate_cash_replay(fill_off_grid).reason == "margin_conversion_unproven"

    m1 = _MARGIN_TRIP.postings[0]
    spot_fill = CashFill(
        _MARGIN_TRIP.anchor.wallet_public_id,
        10,
        "spot",
        _BTC,
        _EUR,
        "buy",
        "1",
        "1",
        "0",
        _EUR,
        leverage=None,
    )
    spot_btc = _posting("s-btc", "spot", "14512", _BTC, ("1", "0", "1"))
    overcap_roll = replace(
        _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0402", "99.9398")),
        entry=replace(
            _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0402", "99.9398")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2_over = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(
            _MARGIN_TRIP.postings[1].entry,
            ledger_time_text="14511",
            balance_text="100.9098",
        ),
    )
    spot_eur_over = _posting("s-eur", "spot", "14512", _EUR, ("-1.0000", "-0.0001", "99.9099"))
    known_neg_over = replace(
        _MARGIN_TRIP,
        current=replace(
            _MARGIN_TRIP.current,
            time_text="15000",
            source_watermark=10,
            balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "99.9099")),
        ),
        interval=replace(
            _MARGIN_TRIP.interval,
            venue_ledger_ids=("m1", "r1", "m2", "s-btc", "s-eur"),
        ),
        fills=(*_MARGIN_TRIP.fills, spot_fill),
        postings=(m1, overcap_roll, m2_over, spot_btc, spot_eur_over),
    )
    assert evaluate_cash_replay(known_neg_over).reason == "margin_rollover_unproven"

    valid_roll = replace(
        _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9600")),
        entry=replace(
            _posting("r1", "buy", "14510.125", _EUR, ("0.0000", "0.0200", "99.9600")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    m2_ok = replace(
        _MARGIN_TRIP.postings[1],
        entry=replace(
            _MARGIN_TRIP.postings[1].entry,
            ledger_time_text="14511",
            balance_text="100.9300",
        ),
    )
    spot_eur_ok = _posting("s-eur", "spot", "14512", _EUR, ("-1.0000", "-0.0001", "99.9301"))
    known_neg_ok = replace(
        known_neg_over,
        current=replace(
            known_neg_over.current,
            balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "99.9301")),
        ),
        postings=(m1, valid_roll, m2_ok, spot_btc, spot_eur_ok),
    )
    assert evaluate_cash_replay(known_neg_ok).reason == "unsupported_fee"

    anchor_shift = replace(
        _MARGIN_TRIP.anchor,
        balances=(CashBalance(_BTC, "1"), CashBalance(_EUR, "100"), CashBalance(eurc, "0.020000")),
    )
    current_shift = replace(
        _MARGIN_TRIP.current,
        time_text="15000",
        balances=(
            CashBalance(_BTC, "0.9998"),
            CashBalance(_EUR, "100.9500"),
            CashBalance(eurc, "0.020000"),
        ),
    )
    eurc_roll = replace(
        _posting("rr", "buy", "14510.125", eurc, ("0.000000", "0.020000", "0.000000")),
        entry=replace(
            _posting("rr", "buy", "14510.125", eurc, ("0.000000", "0.020000", "0.000000")).entry,
            ledger_type="rollover",
            subtype="",
        ),
    )
    shifted_cc = replace(
        _posting("cc", "buy", "14510.126", eurc, ("0.020000", "0.000000", "0.020000")),
        entry=replace(
            _posting("cc", "buy", "14510.126", eurc, ("0.020000", "0.000000", "0.020000")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    shifted_cd = replace(
        _posting("cd", "buy", "14510.126", _BTC, ("-0.0002000000", "", "0.9998")),
        entry=replace(
            _posting("cd", "buy", "14510.126", _BTC, ("-0.0002000000", "", "0.9998")).entry,
            ledger_type="collateralconversion",
            subtype="",
        ),
    )
    shifted_replay = replace(
        _MARGIN_TRIP,
        anchor=anchor_shift,
        current=current_shift,
        interval=replace(
            _MARGIN_TRIP.interval,
            posting_rules=rules,
            venue_ledger_ids=("m1", "rr", "cc", "cd", "m2"),
        ),
        postings=(m1, eurc_roll, shifted_cc, shifted_cd, m2_grid),
    )
    assert evaluate_cash_replay(shifted_replay).reason == "margin_rollover_unproven"

    negative_time_postings = (
        replace(
            _ROUND_TRIP.postings[0],
            entry=replace(_ROUND_TRIP.postings[0].entry, ledger_time_text="-110.125"),
        ),
        *_ROUND_TRIP.postings[1:],
    )
    assert evaluate_cash_replay(replace(_ROUND_TRIP, postings=negative_time_postings)).reason == (
        "native_ordering_unproven"
    )


def _typed(posting: CashPosting, ledger_type: str) -> CashPosting:
    """Book a posting under a type that has no subtype."""
    return replace(posting, entry=replace(posting.entry, ledger_type=ledger_type, subtype=""))


def _booked(
    replay: CashReplay, postings: tuple[CashPosting, ...], totals: tuple[str, str]
) -> CashReplay:
    """Give an interval another ledger and the closing totals in bitcoin and euros."""
    return replace(
        replay,
        current=replace(
            replay.current,
            time_text=postings[-1].entry.ledger_time_text,
            balances=(CashBalance(_BTC, totals[0]), CashBalance(_EUR, totals[1])),
        ),
        interval=replace(
            replay.interval, venue_ledger_ids=tuple(row.entry.venue_ledger_id for row in postings)
        ),
        postings=postings,
    )


_REWARD = _typed(
    _posting("r1", "reward", "120", _BTC, ("1.0000000001", "0.0000000001", "1.0000000000")),
    "staking",
)
_HELD_TRIP = _booked(
    _MARGIN_TRIP,
    (
        _MARGIN_TRIP.postings[0],
        _typed(_posting("c1", "buy", "14510.125", _EUR, ("0", "0.0200", "99.9600")), "rollover"),
        _typed(_posting("m2", "sell", "14511", _EUR, ("1", "0.0300", "100.9300")), "margin"),
    ),
    ("0", "100.9300"),
)


def _rewarded(replay: CashReplay, refid: str = "reward") -> CashReplay:
    """End an interval with a reward of as many coins as the purchase, for the same fee."""
    when = replay.current.time_text
    reward = replace(_REWARD, entry=replace(_REWARD.entry, refid=refid, ledger_time_text=when))
    return _booked(replay, (*replay.postings, reward), ("1", replay.current.balances[1].total_text))


@pytest.mark.parametrize("refid", ["reward", "another"])
@pytest.mark.parametrize(
    ("asset", "values", "totals"),
    [
        (_BTC, ("0.0000000102", "0.0000000020", "1.0000000082"), ("1.0000000082", "100")),
        (_EUR, ("0.0003", "0.0000", "100.0003"), ("1", "100.0003")),
    ],
)
def test_every_reward_of_an_interval_is_credited(
    refid: str, asset: CashAsset, values: tuple[str, str, str], totals: tuple[str, str]
) -> None:
    """Count each reward once, whatever its asset and its refid are.

    Given an account without bitcoin that gets a reward in bitcoin,
    When a later reward in the same or another asset has the same or another refid,
    Then the closing balances contain both of them.
    """
    second = _typed(_posting("r2", refid, "120.5", asset, values), "staking")
    result = evaluate_cash_replay(_booked(_EMPTY, (_REWARD, second), totals))
    assert (result.status, result.reason) == ("matched", None)


@pytest.mark.parametrize("balance", ["0.0000000000", "1.0000000001"])
def test_a_reward_needs_a_fitting_running_balance(balance: str) -> None:
    """Check the balance of a reward like that of any other posting.

    Given a reward whose running balance leaves out the credit or only its fee,
    When the closing balance has the right total,
    Then the chain of native balances is still broken.
    """
    wrong = replace(_REWARD, entry=replace(_REWARD.entry, balance_text=balance))
    _assert_incomplete(_booked(_EMPTY, (wrong,), ("1", "100")), "native_balance_chain_break")


@pytest.mark.parametrize("actual", ["0.0000000000", "1.0000000001"])
def test_a_closing_balance_without_the_reward_or_its_fee_mismatches(actual: str) -> None:
    """Compare the credit after its fee with the venue's own total.

    Given a reward with a fee and a fitting running balance,
    When the closing balance leaves out the credit or only the fee,
    Then the difference is reported with all three totals.
    """
    result = evaluate_cash_replay(_booked(_EMPTY, (_REWARD,), (actual, "100")))
    assert (result.status, result.reason) == ("mismatched", "closing_balance_mismatch")
    assert result.comparisons[0] == CashComparison(_BTC, Decimal(1), Decimal(1), Decimal(actual))


@pytest.mark.parametrize(
    ("refid", "fills", "reason"),
    [
        ("reward", (_SELL,), "missing_executions"),
        ("reward", (replace(_SELL, scope_sequence=8),), "unattributed_trade_legs"),
        ("buy", (replace(_SELL, scope_sequence=8),), "unattributed_trade_legs"),
        ("reward", (_BUY, _SELL, replace(_BUY, scope_sequence=10)), "duplicate_execution"),
        (
            "reward",
            (_BUY, _SELL, replace(_BUY, scope_sequence=10, refid="again")),
            "unattributed_trade_legs",
        ),
        (
            "reward",
            (replace(_BUY, size_text="2.0000000001"), _SELL),
            "execution_ledger_mismatch",
        ),
        (
            "reward",
            (replace(_BUY, counter_amount_text="10.31"), _SELL),
            "execution_ledger_mismatch",
        ),
        ("reward", (replace(_BUY, fee_text="0.0000000002"), _SELL), "execution_ledger_mismatch"),
    ],
    ids=[
        "not supplied",
        "never recorded",
        "never recorded, and the reward has its refid",
        "doubled",
        "doubled under another refid",
        "amount off by the reward",
        "other cost",
        "other fee",
    ],
)
def test_a_reward_never_makes_up_for_a_wrong_fill(
    refid: str, fills: tuple[CashFill, ...], reason: str
) -> None:
    """Keep the result that the local fills have without the reward.

    Given a purchase that is missing, doubled or changed in the local fills,
    When a reward brings as many coins for the same fee, even under the missing purchase's refid,
    Then the refusal or the difference stays exactly the same.
    """
    current = replace(_CURRENT, source_watermark=fills[-1].scope_sequence)
    wrong = replace(_ROUND_TRIP, current=current, fills=fills)
    without, beside = (evaluate_cash_replay(x) for x in (wrong, _rewarded(wrong, refid)))
    assert without.reason == beside.reason == reason
    assert without.status == beside.status != "matched"
    assert [row.expected - row.actual for row in without.comparisons] == [
        row.expected - row.actual for row in beside.comparisons
    ]


@pytest.mark.parametrize(
    ("changes", "total"),
    [
        ({"amount_text": "-0.5000"}, "99.5000"),
        ({"amount_text": "0.0000"}, "100.0000"),
        ({"fee_text": "-0.5000"}, "101.0000"),
        ({"fee_text": "0.5000"}, "100.0000"),
        ({"amount_text": "5e-1"}, "100.5000"),
        ({"subtype": "stakingfromspot"}, "100.5000"),
        ({"ledger_type": "transfer"}, "100.5000"),
        ({"aclass": "tokenized_asset"}, "100.5000"),
    ],
)
def test_what_only_looks_like_a_reward_stays_unsupported(
    changes: dict[str, str], total: str
) -> None:
    """Credit nothing but the exact shape of a reward.

    Given a posting that differs from a reward in a single field,
    When its running balance and the closing balance fit,
    Then it is refused like any other unexplained posting.
    """
    reward = _typed(_posting("r1", "reward", "120", _EUR, ("0.5000", "0.0000", total)), "staking")
    changed = replace(reward, entry=replace(reward.entry, **changes))
    _assert_incomplete(_booked(_EMPTY, (changed,), ("0", total)), "unsupported_posting")


@pytest.mark.parametrize("trip", [_MARGIN_TRIP, _HELD_TRIP], ids=["leverage", "rollover"])
def test_a_reward_is_credited_beside_a_trade_with_leverage(trip: CashReplay) -> None:
    """Keep a reward out of the evaluation of trades with leverage.

    Given a closed trade with leverage, with or without a charge for holding it,
    When the account also gets a reward,
    Then the fees, the result and the reward explain the closing balances.
    """
    result = evaluate_cash_replay(_rewarded(trip))
    assert (result.status, result.reason) == ("matched", None)


@pytest.mark.parametrize(
    "trip",
    [
        _ROUND_TRIP,
        replace(_ROUND_TRIP, fills=(replace(_BUY, size_text="2.0000000001"), _SELL)),
        _MARGIN_TRIP,
        _HELD_TRIP,
    ],
    ids=["cash", "changed amount", "leverage", "rollover"],
)
def test_a_reward_cannot_carry_the_refid_of_a_local_fill(trip: CashReplay) -> None:
    """Refuse an entry that looks like a reward but belongs to a trade.

    Given a purchase and a sale that are both among the local fills,
    When a reward with fitting balances has the refid of the purchase,
    Then it is refused as an unsupported posting.
    """
    _assert_incomplete(_rewarded(trip, "buy"), "unsupported_posting")
