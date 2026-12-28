"""Names, totals and rounding rules for the Kraken cash comparison."""

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime

import pytest

from snapper.application.portfolio.margin_cash_assets import CashAssetEvidence
from snapper.application.portfolio.margin_cash_assets import CashAssetRequest
from snapper.application.portfolio.margin_cash_assets import prepare_cash_assets
from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashCut
from snapper.application.portfolio.margin_cash_replay import CashFill
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashPosting
from snapper.application.portfolio.margin_cash_replay import CashRange
from snapper.application.portfolio.margin_cash_replay import CashReplay
from snapper.application.portfolio.margin_cash_replay import evaluate_cash_replay
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_EUR = CashAsset("spot", "currency", "ZEUR")
_XRP = CashAsset("spot", "currency", "XXRP")
_BTC = CashAsset("spot", "currency", "XXBT")


def _listed(decimals: JsonValue, aclass: str = "currency") -> JsonObject:
    """One row of Kraken's asset list."""
    return {"aclass": aclass, "altname": "name", "decimals": decimals, "status": "enabled"}


def _pair(base: str, quote: str, aclass: str = "currency") -> JsonObject:
    """One row of Kraken's pair list."""
    return {"aclass_base": aclass, "base": base, "aclass_quote": "currency", "quote": quote}


_ASSETS: JsonObject = {
    "ZEUR": _listed(4),
    "XXRP": _listed("8"),
    "XXBT": _listed(10),
    "TSLAx": _listed(10, "tokenized_asset"),
    "BAD": _listed(None),
    "FINE": _listed(63),
    "TEXT": "row",
}
_PAIRS: JsonObject = {
    "XRP-EUR": _pair("XXRP", "ZEUR"),
    "BTC-EUR": _pair("XXBT", "ZEUR"),
    "XRP-BTC": _pair("XXRP", "XXBT"),
    "EUR-XRP": _pair("ZEUR", "XXRP"),
}


@dataclass(frozen=True)
class _Execution:
    """A local execution with the text that Kraken reported."""

    instrument: str = "XRP-EUR"
    side: str = "buy"
    size_decimal: str | None = "5.00000000"
    counter_amount_decimal: str | None = "4.88145000"
    fee_decimal: str | None = "0.01952580"
    fee_asset: str = "EUR"


def _posting(asset: str, amount: str, fee: str, balance: str) -> VenueLedgerEntryRecord:
    """One native posting. The time and the IDs play no part here."""
    return VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=f"{asset}{balance}",
        refid="trade",
        ledger_time_text="110",
        ledger_type="trade",
        subtype="tradespot",
        aclass="currency",
        asset=asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=datetime(2026, 11, 9, tzinfo=UTC),
        observation_id="observation",
    )


_POSTINGS = (
    _posting("XXRP", "5.00000000", "0.00000000", "5.00000000"),
    _posting("ZEUR", "-4.8815", "0.0195", "95.0990"),
)
_REQUEST = CashAssetRequest(
    native_assets=_ASSETS,
    native_pairs=_PAIRS,
    opening_balances=(CashBalance(_EUR, "100.0000"), CashBalance(_XRP, "0.00000000")),
    closing_balances=(CashBalance(_EUR, "95.0990"), CashBalance(_XRP, "5.00000000")),
    executions=(_Execution(),),
    postings=_POSTINGS,
)


def _evidence(request: CashAssetRequest) -> CashAssetEvidence:
    """Return the evidence of a request that must not be refused."""
    result = prepare_cash_assets(request)
    assert result.reason is None
    assert result.evidence is not None
    return result.evidence


def _assert_refused(request: CashAssetRequest, reason: str) -> None:
    """A refusal names its reason and hands out no evidence."""
    result = prepare_cash_assets(request)
    assert (result.reason, result.evidence) == (reason, None)


def test_recorded_trades_pass_the_cash_comparison() -> None:
    """Join the recorded lists, trades and postings with the comparison itself.

    Given: Six recorded trades with their native costs, one of them exactly on a half.
    When: The names, totals and rules from this module feed the cash comparison.
    Then: Every posting is explained and the balances match to the last digit.
    """
    samples = margin_ledger_contract()
    amounts = ("4.07000000",) * 2 + ("5.00000000",) * 3 + ("4.99999999",)
    costs = ("4.10129830", "3.98383810", "4.88295000", "4.87995000", "4.88145000", "4.88479999")
    executions = tuple(
        _Execution("XRP-EUR", trade.side, amounts[i], costs[i], trade.fee_value)
        for i, trade in enumerate(samples.trades[:6])
    )
    rows = tuple(
        replace(
            _posting(row.asset, row.amount, row.fee, row.balance),
            venue_ledger_id=row.alias,
            refid=row.refid,
            ledger_time_text=str(101 + i // 2),
        )
        for i, row in enumerate(samples.ledgers[:12])
    )
    evidence = _evidence(
        replace(
            _REQUEST,
            opening_balances=(CashBalance(_EUR, "90.3136"),),
            closing_balances=(CashBalance(_EUR, "90.0146"), CashBalance(_XRP, "0.00000001")),
            executions=executions,
            postings=rows,
        )
    )
    base, quote = evidence.instrument_assets["XRP-EUR"]
    fills = tuple(
        CashFill(
            wallet_public_id="wallet",
            scope_sequence=i + 1,
            refid=trade.alias,
            base=base,
            quote=quote,
            side=trade.side,
            size_text=amounts[i],
            counter_amount_text=costs[i],
            fee_text=trade.fee_value,
            fee_asset=evidence.fee_assets["EUR"],
        )
        for i, trade in enumerate(samples.trades[:6])
    )
    opening = CashCut(
        wallet_public_id="wallet",
        account_scope="account",
        certificate_id="opening",
        time_text="100",
        source_watermark=0,
        balances=evidence.opening_balances,
        certified=True,
        flat_confirmed=True,
    )
    closing = replace(
        opening,
        certificate_id="closing",
        time_text="120",
        source_watermark=6,
        balances=evidence.closing_balances,
    )
    interval = CashRange(
        anchor_certificate_id="opening",
        current_certificate_id="closing",
        venue_ledger_ids=tuple(row.venue_ledger_id for row in rows),
        certified=True,
        margin_free=True,
        posting_rules=evidence.posting_rules,
    )
    postings = tuple(
        CashPosting(evidence.posting_streams[row.aclass, row.asset], row) for row in rows
    )
    result = evaluate_cash_replay(CashReplay(opening, closing, interval, postings, fills))
    assert (result.status, result.reason) == ("matched", None)


def test_evidence_covers_exactly_the_traded_pairs() -> None:
    """Hand out one consistent set of names, streams and rules.

    Given: One purchase and two inventories that also hold an untouched currency.
    When: The evidence is prepared.
    Then: Rules exist for the two traded currencies only, streams for all three.
    """
    untouched = CashBalance(_BTC, "0.0000000001")
    evidence = _evidence(
        replace(
            _REQUEST,
            opening_balances=(*_REQUEST.opening_balances, untouched),
            closing_balances=(untouched, *_REQUEST.closing_balances),
        )
    )
    assert evidence.instrument_assets == {"XRP-EUR": (_XRP, _EUR)}
    assert evidence.fee_assets == {"XRP": _XRP, "EUR": _EUR}
    assert evidence.posting_rules == (
        CashHalfUpPolicy(_XRP, 8, 8),
        CashHalfUpPolicy(_EUR, 4, 4),
    )
    assert evidence.posting_streams == {
        ("currency", "XXBT"): "spot",
        ("currency", "XXRP"): "spot",
        ("currency", "ZEUR"): "spot",
    }
    assert [x.asset for x in evidence.opening_balances] == [_BTC, _XRP, _EUR]
    assert evidence.closing_balances[0] == untouched


def test_balance_reply_keeps_every_digit() -> None:
    """Read totals from the raw reply, not from converted numbers.

    Given: A reply with a tiny and a whole amount, a reserved part and unused credit.
    When: The totals are read.
    Then: Each text is unchanged and the reserved part stays inside the total.
    """
    result = read_cash_balances(
        {
            "ZEUR": {"balance": "100.0000", "hold_trade": "60.0000"},
            "XXRP": {"balance": "0.00006000", "credit": "0.00000000", "credit_used": "0"},
            "XXBT": {"balance": "2"},
        },
        _ASSETS,
    )
    assert result.reason is None
    assert result.balances == (
        CashBalance(_BTC, "2"),
        CashBalance(_XRP, "0.00006000"),
        CashBalance(_EUR, "100.0000"),
    )


@pytest.mark.parametrize(
    ("reply", "reason"),
    [
        ({}, "missing_inventory"),
        ({"EUR": {"balance": "1.0000"}}, "unknown_asset"),
        ({"TSLAx": {"balance": "1.0000"}}, "unsupported_asset_class"),
        ({"BAD": {"balance": "1.0000"}}, "invalid_asset_list"),
        ({"FINE": {"balance": "1.0000"}}, "invalid_asset_list"),
        ({"TEXT": {"balance": "1.0000"}}, "invalid_asset_list"),
        ({"ZEUR": "100.0000"}, "invalid_balance"),
        ({"ZEUR": {}}, "invalid_balance"),
        ({"ZEUR": {"balance": 100.0}}, "invalid_balance"),
        ({"ZEUR": {"balance": "-0.0001"}}, "invalid_balance"),
        ({"ZEUR": {"balance": "1e2"}}, "invalid_balance"),
        ({"ZEUR": {"balance": "1" * 65}}, "invalid_balance"),
        ({"ZEUR": {"balance": "0." + "0" * 62 + "1"}}, "invalid_balance"),
        ({"ZEUR": {"balance": "100.00001"}}, "balance_scale_mismatch"),
        ({"ZEUR": {"balance": "1.0000", "credit": "5.0000"}}, "credit_line_unsupported"),
        ({"ZEUR": {"balance": "1.0000", "credit_used": "0.0001"}}, "credit_line_unsupported"),
        ({"ZEUR": {"balance": "1.0000", "credit": 0}}, "invalid_balance"),
    ],
)
def test_unclear_balances_are_refused(reply: JsonObject, reason: str) -> None:
    """Refuse a total that is incomplete, imprecise or partly borrowed.

    Given: A reply with one unclear part.
    When: The totals are read.
    Then: The reason is named and no total is returned.
    """
    result = read_cash_balances(reply, _ASSETS)
    assert (result.reason, result.balances) == (reason, ())


@pytest.mark.parametrize(
    "execution",
    [
        _Execution(side="buy", counter_amount_decimal="4.88145"),
        _Execution(side="buy", counter_amount_decimal="4.88155"),
        _Execution(side="sell", counter_amount_decimal="4.87995"),
        _Execution(side="sell", counter_amount_decimal="4.8814500000001"),
        _Execution(side="sell", counter_amount_decimal="4.8814"),
        _Execution(fee_decimal="0.0195499999"),
        _Execution(fee_decimal="0"),
        _Execution(fee_asset="XRP", fee_decimal="0.00000001"),
        _Execution("XRP-BTC", "buy", "5", "0.0000123456", "0.0000000001", "BTC"),
        _Execution("EUR-XRP", "sell", "5.0001", "4.88145", "0.0195", "EUR"),
        _Execution(size_decimal="123456789012", counter_amount_decimal="123456789012.34565"),
    ],
    ids=[
        "purchase on a half",
        "purchase on a half after an odd digit",
        "sale on a half after an odd digit",
        "sale just above a half",
        "sale without extra digits",
        "fee just below a half",
        "no fee",
        "fee in the traded asset",
        "nothing to round in bitcoin",
        "nothing to round in traded euros",
        "purchase with more digits than a float holds",
    ],
)
def test_settled_amounts_are_accepted(execution: _Execution) -> None:
    """Accept a value if every possible rounding rule gives the same posting.

    Given: One execution whose values the recorded trades settle.
    When: The evidence is prepared.
    Then: Its two currencies have a rule.
    """
    evidence = _evidence(replace(_REQUEST, executions=(execution,)))
    assert len(evidence.posting_rules) == 2


@pytest.mark.parametrize(
    "execution",
    [
        _Execution(side="sell", counter_amount_decimal="4.88145"),
        _Execution(fee_decimal="0.01955"),
        _Execution(fee_decimal="0.01945"),
        _Execution(size_decimal="5.000000001"),
        _Execution(side="sell", size_decimal="5.000000001"),
        _Execution(fee_asset="XRP", fee_decimal="0.000000001"),
        _Execution("XRP-BTC", "buy", "5", "0.00001234561", "0", "BTC"),
        _Execution("XRP-BTC", "sell", "5", "0.00001234561", "0", "BTC"),
        _Execution("XRP-BTC", "buy", "5", "0.0000123456", "0.00000000001", "BTC"),
        _Execution("EUR-XRP", "sell", "5.00001", "4.88145", "0.0195", "EUR"),
        _Execution("EUR-XRP", "sell", "5.0001", "4.88145", "0.01951", "EUR"),
    ],
    ids=[
        "sale on a half after an even digit",
        "fee on a half after an odd digit",
        "fee on a half after an even digit",
        "bought quantity with extra digits",
        "sold quantity with extra digits",
        "fee with extra digits in the traded asset",
        "bitcoin paid with extra digits",
        "bitcoin received with extra digits",
        "bitcoin fee with extra digits",
        "traded euros with extra digits",
        "fee with extra digits in traded euros",
    ],
)
def test_open_rounding_is_refused(execution: _Execution) -> None:
    """Refuse a value if two possible rounding rules give different postings.

    Given: One execution with a value that no recorded trade settles.
    When: The evidence is prepared.
    Then: The rounding is refused instead of a difference being reported later.
    """
    _assert_refused(replace(_REQUEST, executions=(execution,)), "rounding_unproven")


def test_recorded_rounding_needs_the_recorded_decimals() -> None:
    """Forget the recorded trades when Kraken keeps another number of decimals.

    Given: An asset list that now keeps five decimals for euros.
    When: A purchase has a cost with six.
    Then: The trades recorded with four decimals don't settle it.
    """
    request = replace(
        _REQUEST,
        native_assets={**_ASSETS, "ZEUR": _listed(5)},
        executions=(_Execution(counter_amount_decimal="4.881451", fee_decimal="0"),),
        postings=(),
    )
    _assert_refused(request, "rounding_unproven")


@pytest.mark.parametrize(
    ("execution", "reason"),
    [
        (_Execution(instrument="ETH-EUR"), "unknown_pair"),
        (_Execution(side="short"), "invalid_side"),
        (_Execution(fee_asset="BTC"), "unsupported_fee_asset"),
        (_Execution(size_decimal=None), "missing_execution_text"),
        (_Execution(counter_amount_decimal="-4.88"), "missing_execution_text"),
        (_Execution(fee_decimal=""), "missing_execution_text"),
    ],
)
def test_unclear_executions_are_refused(execution: _Execution, reason: str) -> None:
    """Refuse an execution without a known pair, side, fee asset or exact text.

    Given: One execution with one unclear part.
    When: The evidence is prepared.
    Then: The reason is named.
    """
    _assert_refused(replace(_REQUEST, executions=(execution,)), reason)


def test_fee_asset_of_another_pair_is_refused() -> None:
    """Keep the fee inside the pair that was traded.

    Given: Two traded pairs, so that three asset names are known.
    When: One execution claims a fee in the asset of the other pair.
    Then: It is refused.
    """
    executions = (
        _Execution(),
        _Execution("BTC-EUR", size_decimal="0.0001", fee_asset="XRP", fee_decimal="0"),
    )
    _assert_refused(replace(_REQUEST, executions=executions), "unsupported_fee_asset")


@pytest.mark.parametrize(
    ("instrument", "row", "reason"),
    [
        ("XRP-EUR", _pair("XXRP", "ZUSD"), "unknown_asset"),
        ("XRP-EUR", {"aclass_base": "currency", "aclass_quote": "currency"}, "unknown_asset"),
        ("XRP-EUR", _pair("TSLAx", "ZEUR", "tokenized_asset"), "unsupported_asset_class"),
        ("XRP-EUR", _pair("TSLAx", "ZEUR"), "unsupported_asset_class"),
        ("XRP-EUR", _pair("XXRP", "ZEUR", "tokenized_asset"), "unsupported_asset_class"),
        ("XRP-EUR", "XXRPZEUR", "unknown_pair"),
        ("XRPEUR", _pair("XXRP", "ZEUR"), "invalid_instrument"),
        ("XRP-", _pair("XXRP", "ZEUR"), "invalid_instrument"),
    ],
)
def test_unclear_pairs_are_refused(instrument: str, row: JsonValue, reason: str) -> None:
    """Refuse a pair whose raw codes or names are unclear.

    Given: A row of the pair list with one unclear part.
    When: This pair was traded.
    Then: The reason is named.
    """
    request = replace(
        _REQUEST,
        native_pairs={instrument: row},
        executions=(_Execution(instrument=instrument),),
    )
    _assert_refused(request, reason)


def test_one_name_cannot_stand_for_two_raw_codes() -> None:
    """Refuse a name that Kraken's list resolves in two ways.

    Given: Two traded pairs that share the name EUR but not its raw code.
    When: The evidence is prepared.
    Then: The name is refused as ambiguous.
    """
    request = replace(
        _REQUEST,
        native_pairs={**_PAIRS, "BTC-EUR": _pair("XXBT", "XXRP")},
        executions=(_Execution(), _Execution("BTC-EUR")),
    )
    _assert_refused(request, "ambiguous_asset_name")


@pytest.mark.parametrize(
    ("posting", "reason"),
    [
        (replace(_POSTINGS[1], aclass="tokenized_asset"), "unsupported_asset_class"),
        (replace(_POSTINGS[1], asset="EUR"), "unknown_asset"),
        (replace(_POSTINGS[1], amount_text="-4.88150"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], fee_text="0"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], balance_text="95.099"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], amount_text="+4.8815"), "invalid_posting"),
    ],
)
def test_unclear_postings_are_refused(posting: VenueLedgerEntryRecord, reason: str) -> None:
    """Refuse a posting that doesn't fit Kraken's asset list.

    Given: One posting with another class, code or number of decimals.
    When: The evidence is prepared.
    Then: The reason is named.
    """
    _assert_refused(replace(_REQUEST, postings=(_POSTINGS[0], posting)), reason)


@pytest.mark.parametrize(
    ("opening", "reason"),
    [
        ((), "missing_inventory"),
        ((CashBalance(_EUR, "1"), CashBalance(_EUR, "1")), "duplicate_balance"),
        ((CashBalance(replace(_EUR, stream="earn"), "1"),), "invalid_balance"),
        ((CashBalance(replace(_EUR, asset="EUR"), "1"),), "unknown_asset"),
        ((CashBalance(_EUR, "1,0"),), "invalid_balance"),
        ((CashBalance(_EUR, "1.00001"),), "balance_scale_mismatch"),
    ],
)
def test_unclear_inventories_are_refused(opening: tuple[CashBalance, ...], reason: str) -> None:
    """Check a stored inventory again before it is used.

    Given: An opening inventory that is empty, ambiguous or imprecise.
    When: The evidence is prepared.
    Then: The reason is named.
    """
    _assert_refused(replace(_REQUEST, opening_balances=opening), reason)


def _omitting(
    opening: Sequence[CashBalance],
    closing: Sequence[CashBalance],
    postings: Sequence[VenueLedgerEntryRecord],
) -> CashAssetRequest:
    """A request without executions, for inventories that differ in their codes."""
    return replace(
        _REQUEST,
        opening_balances=tuple(opening),
        closing_balances=tuple(closing),
        executions=(),
        postings=tuple(postings),
    )


_SOLD = _posting("XXRP", "-5.00000000", "0.00000000", "0.00000000")
_EURO_ONLY = (CashBalance(_EUR, "95.0990"),)
_WITH_XRP = (*_EURO_ONLY, CashBalance(_XRP, "5.00000000"))
_WITH_EMPTY_XRP = (*_EURO_ONLY, CashBalance(_XRP, "0.00000000"))


@pytest.mark.parametrize(
    "interval",
    [
        _omitting(_EURO_ONLY, _WITH_XRP, _POSTINGS[:1]),
        _omitting(_WITH_XRP, _EURO_ONLY, (_SOLD,)),
        _omitting(_EURO_ONLY, _EURO_ONLY, (_POSTINGS[0], _SOLD)),
        _omitting(_EURO_ONLY, _WITH_EMPTY_XRP, ()),
        _omitting(_WITH_EMPTY_XRP, _EURO_ONLY, ()),
    ],
    ids=["first purchase", "all sold", "bought and sold", "listed later", "no longer listed"],
)
def test_an_omitted_empty_asset_gets_an_explicit_zero(interval: CashAssetRequest) -> None:
    """Complete an inventory only where the ledger or the other reply shows zero.

    Given: A currency that one of the two replies omits, or both.
    When: Its postings start or end at zero, or the other reply lists a zero.
    Then: Both inventories cover the same currencies.
    """
    evidence = _evidence(interval)
    for balances in (evidence.opening_balances, evidence.closing_balances):
        assert [balance.asset for balance in balances] == [_XRP, _EUR]
    given = {*interval.opening_balances, *interval.closing_balances}
    added = {*evidence.opening_balances, *evidence.closing_balances} - given
    assert added == {CashBalance(_XRP, "0")}


@pytest.mark.parametrize(
    "interval",
    [
        _omitting(_EURO_ONLY, _WITH_XRP, ()),
        _omitting(_WITH_XRP, _EURO_ONLY, ()),
        _omitting(
            _EURO_ONLY,
            _WITH_XRP,
            (_posting("XXRP", "4.00000000", "0.00000000", "5.00000000"),),
        ),
        _omitting(
            _WITH_XRP,
            _EURO_ONLY,
            (_posting("XXRP", "-4.00000000", "0.00000000", "1.00000000"),),
        ),
        _omitting(
            _EURO_ONLY,
            _WITH_XRP,
            (_posting("XXRP", "5.00000000", "0.00000001", "5.00000000"),),
        ),
    ],
    ids=[
        "appears without a posting",
        "vanishes without a posting",
        "ledger did not start at zero",
        "ledger does not end at zero",
        "fee hides a remainder",
    ],
)
def test_an_omitted_asset_with_a_balance_is_refused(interval: CashAssetRequest) -> None:
    """Never invent a zero that the ledger contradicts or doesn't show.

    Given: A currency that one reply omits.
    When: The ledger has no posting for it, or shows a remainder.
    Then: The inventories stay incomplete.
    """
    _assert_refused(interval, "inventory_coverage")
