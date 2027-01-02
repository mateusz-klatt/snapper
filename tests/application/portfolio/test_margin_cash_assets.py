"""Names, totals and rounding rules for the Kraken cash comparison."""

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.application.portfolio.margin_cash_assets import CashAssetEvidence
from snapper.application.portfolio.margin_cash_assets import CashAssetRequest
from snapper.application.portfolio.margin_cash_assets import CashAssetResult
from snapper.application.portfolio.margin_cash_assets import prepare_cash_assets
from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_certificate import CashCertificateRequest
from snapper.application.portfolio.margin_cash_certificate import CashCutCertificate
from snapper.application.portfolio.margin_cash_certificate import CashCutInput
from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_certificate import certify_cash_cut
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.application.portfolio.test_margin_round_trips import _recorded_trips
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_EUR = CashAsset("spot", "currency", "ZEUR")
_XRP = CashAsset("spot", "currency", "XXRP")
_BTC = CashAsset("spot", "currency", "XXBT")


def _listed(decimals: JsonValue, short_name: str = "", aclass: str = "currency") -> JsonObject:
    """One row of Kraken's asset list."""
    return {"aclass": aclass, "altname": short_name, "decimals": decimals, "status": "enabled"}


def _pair(base: str, quote: str, aclass: str = "currency") -> JsonObject:
    """One row of Kraken's pair list."""
    return {"aclass_base": aclass, "base": base, "aclass_quote": "currency", "quote": quote}


_ASSETS: JsonObject = {
    "ZEUR": _listed(4, "EUR"),
    "ZUSD": _listed(4, "USD"),
    "XXRP": _listed("8", "XRP"),
    "XXBT": _listed(10, "XBT"),
    "XXDG": _listed(8, "XDG"),
    "EURO": _listed(4, "EUR"),
    "EURC": _listed(6, "EURC"),
    "XETH": _listed(10, "ETH"),
    "TSLAx": _listed(10, "TSLAx", "tokenized_asset"),
    "BAD": _listed(None),
    "FINE": _listed(63),
    "TEXT": "row",
}
_PAIRS: JsonObject = {
    "XRP-EUR": _pair("XXRP", "ZEUR"),
    "BTC-EUR": _pair("XXBT", "ZEUR"),
    "XRP-BTC": _pair("XXRP", "XXBT"),
    "XRP-USD": _pair("XXRP", "ZUSD"),
    "DOGE-EUR": _pair("XXDG", "ZEUR"),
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
    refid: str | None = "trade"
    leverage: int | None = None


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


def _certify(
    request: CashAssetRequest,
    executions: tuple[LocalCashExecutionRow, ...],
    window: tuple[str, str] = ("100", "120"),
    *,
    leverage_proven: bool = False,
) -> CashCutCertificate:
    """Hand the evidence of an interval to the certificate, like the dispatch will."""
    evidence = _evidence(replace(request, executions=executions))
    opening = CashCutInput(
        wallet_public_id="wallet",
        account_scope="account",
        certificate_id="opening",
        time_text=window[0],
        source_watermark=0,
        balances=evidence.opening_balances,
        attempt_id="1",
        flat_confirmed=True,
        open_orders_absent=True,
        liabilities_absent=True,
        certified=True,
    )
    closing = replace(
        opening,
        certificate_id="closing",
        time_text=window[1],
        source_watermark=len(executions),
        balances=evidence.closing_balances,
        attempt_id="2",
    )
    return certify_cash_cut(
        CashCertificateRequest(
            anchor=opening,
            current=closing,
            anchor_time_text=window[0],
            current_time_text=window[1],
            ledger_rows=tuple(request.postings),
            execution_rows=executions,
            instrument_assets=evidence.instrument_assets,
            fee_assets=evidence.fee_assets,
            posting_streams=evidence.posting_streams,
            window_history_proven=True,
            anchor_bucket_complete=True,
            anchor_flat_proven=True,
            current_flat_proven=True,
            interval_margin_free_proven=not leverage_proven,
            execution_leverage_proven=leverage_proven,
            open_orders_absent=True,
            liabilities_absent=True,
            account_scope_proven=True,
            posting_rules=evidence.posting_rules,
            trade_groups=request.trade_groups,
        )
    )


_LOCAL = LocalCashExecutionRow(
    wallet_public_id="wallet",
    exchange="kraken",
    mode="live",
    scope_sequence=1,
    instrument="XRP-EUR",
    refid="trade",
    side="buy",
    size_decimal="5.00000000",
    counter_amount_decimal="4.88145000",
    fee_decimal="0.01952580",
    fee_asset="EUR",
    numeric_provenance="venue_raw",
)


@pytest.mark.parametrize(
    ("posted_cost", "status"),
    [("-2.2344", "incomplete"), ("-2.2345", "matched"), ("-2.2346", "mismatched")],
)
def test_consolidated_cash_preserves_report_rounding_uncertainty(
    posted_cost: str, status: str
) -> None:
    """Distinguish a half-tie ambiguity from an exact match and a definite difference.

    Given: Two original fills with costs of 1.23445 and 1 euro.
    When: The combined debit is compared with the sum of the two rounded costs.
    Then: 2.2344 is possible, 2.2345 matches half up, and 2.2346 is a mismatch.
    """
    fills = (
        replace(_LOCAL, refid="part-a", counter_amount_decimal="1.23445", fee_decimal="0"),
        replace(
            _LOCAL, refid="part-b", scope_sequence=2, counter_amount_decimal="1", fee_decimal="0"
        ),
    )
    closing = str(Decimal("100.0000") + Decimal(posted_cost))
    postings = (
        _posting("XXRP", "10.00000000", "0.00000000", "10.00000000"),
        _posting("ZEUR", posted_cost, "0.0000", closing),
    )
    request = replace(
        _REQUEST,
        executions=fills,
        postings=postings,
        closing_balances=(CashBalance(_EUR, closing), CashBalance(_XRP, "10.00000000")),
        trade_groups=(
            CashTradeGroup(
                "trade", ("part-a", "part-b"), tuple(p.venue_ledger_id for p in postings)
            ),
        ),
    )
    if status == "incomplete":
        _assert_refused(request, "rounding_unproven")
    else:
        assert _certify(request, fills).status == status


def test_recorded_trades_pass_the_certificate() -> None:
    """Join the recorded lists, trades and postings with the certificate itself.

    Given: Six recorded trades with their native costs, three of them exactly on a half.
    When: The names, totals and rules from this module feed the certificate.
    Then: Every posting is explained and the balances match to the last digit.
    """
    samples = margin_ledger_contract()
    amounts = ("4.07000000",) * 2 + ("5.00000000",) * 3 + ("4.99999999",)
    costs = ("4.10129830", "3.98383810", "4.88295000", "4.87995000", "4.88145000", "4.88479999")
    executions = tuple(
        replace(
            _LOCAL,
            scope_sequence=i + 1,
            refid=trade.alias,
            side=trade.side,
            size_decimal=amounts[i],
            counter_amount_decimal=costs[i],
            fee_decimal=trade.fee_value,
        )
        for i, trade in enumerate(samples.trades[:6])
    )
    postings = tuple(
        replace(
            _posting(row.asset, row.amount, row.fee, row.balance),
            venue_ledger_id=row.alias,
            refid=row.refid,
            ledger_time_text=str(101 + i // 2),
        )
        for i, row in enumerate(samples.ledgers[:12])
    )
    request = replace(
        _REQUEST,
        opening_balances=(CashBalance(_EUR, "90.3136"),),
        closing_balances=(CashBalance(_EUR, "90.0146"), CashBalance(_XRP, "0.00000001")),
        postings=postings,
    )
    result = _certify(request, executions)
    assert (result.status, result.reason) == ("matched", None)


@pytest.mark.parametrize(
    ("aliases", "instrument", "leverage", "euros"),
    [
        (("T7", "T8", "T9", "T10", "T11", "T12"), "XRP-EUR", 3, ("90.0146", "89.8129")),
        (("T13", "T14"), "BTC-EUR", 2, ("315.9778", "315.9318")),
    ],
)
def test_published_leveraged_intervals_pass_from_newest_first(
    aliases: tuple[str, ...], instrument: str, leverage: int, euros: tuple[str, str]
) -> None:
    """Prepare assets and certify the two separate intervals of the public excerpt.

    Given the published rows for T7 through T14 with synthetic sizes and cut inventories,
    When the ledger is supplied newest first and every local fee is in euros,
    Then both flat intervals match their native chains and independent closing balances.
    """
    trip = _recorded_trips(aliases)
    executions = tuple(
        replace(
            _LOCAL,
            scope_sequence=index,
            instrument=instrument,
            refid=trade.refid,
            side=trade.side,
            size_decimal=str(trade.size),
            counter_amount_decimal=str(trade.cost),
            fee_decimal=str(trade.fee),
            leverage=leverage,
        )
        for index, trade in enumerate(trip.trades, 1)
    )
    opening = (CashBalance(_EUR, euros[0]),)
    if instrument == "XRP-EUR":
        opening = (*opening, CashBalance(_XRP, "0.00000001"))
    request = replace(
        _REQUEST,
        opening_balances=opening,
        closing_balances=(CashBalance(_EUR, euros[1]),),
        postings=tuple(reversed(trip.postings)),
    )
    window = (
        str(Decimal(trip.postings[0].ledger_time_text) - 1),
        trip.postings[-1].ledger_time_text,
    )
    result = _certify(request, executions, window, leverage_proven=True)
    assert (result.status, result.reason) == ("matched", None)
    assert set(result.venue_ledger_ids) == {row.venue_ledger_id for row in trip.postings}
    balances = {"ZEUR": Decimal(euros[1])}
    if instrument == "XRP-EUR":
        balances.update({"XXRP": Decimal(0), "EURC": Decimal(0)})
    assert {row.asset.asset: row.actual for row in result.comparisons} == balances


def test_every_posted_asset_gets_a_posting_rule() -> None:
    """Assets can move without being a part of any traded pair.

    Given an XRP fill with leverage, a charge in EURC for the open position, and ETH that
        Kraken took to pay for it,
    When the assets are prepared,
    Then EURC and ETH have rules, and the names of the pair stay the only ones for a fee.
    """
    rollover = replace(
        _posting("EURC", "0.000000", "0.020000", "0.000000"), ledger_type="rollover", subtype=""
    )
    debit = replace(
        _posting("XETH", "-0.0100000000", "0.0000000000", "0.0000000000"),
        ledger_type="collateralconversion",
        subtype="",
    )
    credit = replace(
        rollover,
        amount_text="0.020000",
        fee_text="0.000000",
        balance_text="0.020000",
        venue_ledger_id="credit",
        ledger_type="collateralconversion",
    )
    request = replace(
        _REQUEST,
        opening_balances=(
            *_REQUEST.opening_balances,
            CashBalance(CashAsset("spot", "currency", "XETH"), "0.01"),
        ),
        executions=(_Execution(leverage=2),),
        postings=(rollover, debit, credit),
    )
    evidence = _evidence(request)
    assert {rule.asset.asset: rule.amount_decimals for rule in evidence.posting_rules} == {
        "ZEUR": 4,
        "XXRP": 8,
        "EURC": 6,
        "XETH": 10,
    }
    assert evidence.fee_assets == {"EUR": _EUR, "XRP": _XRP}


def test_collateral_cannot_replace_a_cash_trade_leg_in_rounding_evidence() -> None:
    """Use only the native trade posting to check cash rounding.

    Given an uncertain cash posting and a later collateral debit with the same trade ID,
    When the collateral happens to have the expected half-up cash amount,
    Then it cannot settle the cash trade's rounding.
    """
    cash = _euros("-4.8814")
    collateral = replace(
        _euros("-4.8815"), ledger_type="collateralconversion", ledger_time_text="111"
    )
    _assert_refused(replace(_REQUEST, postings=(cash, collateral)), "rounding_unproven")


def test_a_posting_one_unit_off_is_reported_as_a_difference() -> None:
    """Keep a difference visible that no rounding explains.

    Given: A purchase for 4.88145 EUR that was posted as 4.8816, with fitting balances.
    When: The evidence feeds the certificate.
    Then: The interval is a mismatch and not a refusal.
    """
    request = replace(
        _REQUEST,
        closing_balances=(CashBalance(_EUR, "95.0989"), CashBalance(_XRP, "5.00000000")),
        postings=(_POSTINGS[0], _posting("ZEUR", "-4.8816", "0.0195", "95.0989")),
    )
    result = _certify(request, (_LOCAL,))
    assert (result.status, result.reason) == ("mismatched", "execution_ledger_mismatch")


@pytest.mark.parametrize(
    ("quantity", "fee", "cost"),
    [
        ("5.00000000", "0.00000000", "4.8814"),
        ("5.00000000", "0.00000000", "4.8815"),
        ("4.00000000", "0.00000000", "-4.8814"),
        ("5.00000000", "0.00100000", "-4.8814"),
        ("5.00000000", "0.00000001", "-4.8814"),
    ],
    ids=[
        "wrong direction near a half",
        "wrong direction",
        "wrong quantity beside a half",
        "extra fee beside a half",
        "smallest extra fee beside a half",
    ],
)
def test_a_real_difference_wins_over_open_rounding(quantity: str, fee: str, cost: str) -> None:
    """Never hide a proven difference behind the rounding of an amount.

    Given: A purchase of 5 XRP for 4.88145 EUR, with balances that fit its postings.
    When: A posting has the wrong direction or quantity, or takes a fee that the trade
        doesn't name, and the cost may be on a half.
    Then: The certificate reports the difference.
    """
    euros = f"{Decimal('100.0000') + Decimal(cost) - Decimal('0.0195')}"
    ripples = f"{Decimal(quantity) - Decimal(fee)}"
    request = replace(
        _REQUEST,
        closing_balances=(CashBalance(_EUR, euros), CashBalance(_XRP, ripples)),
        postings=(
            _posting("XXRP", quantity, fee, ripples),
            _posting("ZEUR", cost, "0.0195", euros),
        ),
    )
    result = _certify(request, (_LOCAL,))
    assert (result.status, result.reason) == ("mismatched", "execution_ledger_mismatch")


def test_a_posting_that_equals_the_report_to_the_last_digit_matches() -> None:
    """Compare with the amount that really moved, not with one that nobody reported.

    Given: A cost in bitcoin, reported with eight decimals and posted with ten.
    When: The posting has the reported amount, and the balances moved by exactly that.
    Then: The interval matches. Other digits in the last two places leave it open.
    """
    bitcoin = replace(
        _LOCAL,
        instrument="XRP-BTC",
        counter_amount_decimal="0.00006302",
        fee_decimal="0.00000016",
        fee_asset="BTC",
    )
    request = replace(
        _REQUEST,
        opening_balances=(CashBalance(_BTC, "1.0000000000"),),
        closing_balances=(CashBalance(_BTC, "0.9999368200"), CashBalance(_XRP, "5.00000000")),
        postings=(
            _POSTINGS[0],
            _posting("XXBT", "-0.0000630200", "0.0000001600", "0.9999368200"),
        ),
    )
    result = _certify(request, (bitcoin,))
    assert (result.status, result.reason) == ("matched", None)
    hidden = _posting("XXBT", "-0.0000630185", "0.0000001600", "0.9999368215")
    _assert_refused(
        replace(request, executions=(bitcoin,), postings=(_POSTINGS[0], hidden)),
        "rounding_unproven",
    )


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


def test_postings_from_newest_to_oldest_lead_to_the_same_evidence() -> None:
    """Only the first posting of an asset shows that the asset was empty before.

    Given: Two purchases of one moment, and an opening reply that doesn't name the coin.
    When: The assets are prepared from the postings as Kraken sends them, newest first,
        and from oldest to newest.
    Then: Both show that the account had none of the coin at the start.
    """
    second = replace(_posting("XXRP", "5.00000000", "0.00000000", "10.00000000"), refid="second")
    paid = replace(_posting("ZEUR", "-4.8815", "0.0195", "90.1980"), refid="second")
    oldest_first = (*_POSTINGS, second, paid)
    request = replace(
        _REQUEST,
        opening_balances=(CashBalance(_EUR, "100.0000"),),
        closing_balances=(CashBalance(_EUR, "90.1980"), CashBalance(_XRP, "10.00000000")),
        executions=(_Execution(), _Execution(refid="second")),
        postings=oldest_first[::-1],
    )
    result = prepare_cash_assets(request)
    assert result.reason is None
    assert result.evidence is not None
    assert result.evidence.opening_balances[0] == CashBalance(_XRP, "0")
    assert result == prepare_cash_assets(replace(request, postings=oldest_first))


def test_a_coin_that_came_back_is_not_taken_for_an_empty_one() -> None:
    """A sale and a purchase of one moment pass through zero, but don't end there.

    Given: An account with 5 coins that sold and bought back all of them in one moment, and
        a closing reply that doesn't name the coin.
    When: The assets are prepared.
    Then: They are refused, because the ledger shows 5 coins at the end.
    """
    request = replace(
        _REQUEST,
        opening_balances=(CashBalance(_EUR, "100.0000"), CashBalance(_XRP, "5.00000000")),
        closing_balances=(CashBalance(_EUR, "99.9610"),),
        executions=(_Execution(side="sell"), _Execution(refid="second")),
        postings=(
            _posting("XXRP", "-5.00000000", "0.00000000", "0.00000000"),
            _posting("ZEUR", "4.8815", "0.0195", "104.8620"),
            replace(_POSTINGS[0], refid="second"),
            replace(_POSTINGS[1], refid="second", balance_text="99.9610"),
        ),
    )
    assert prepare_cash_assets(request) == CashAssetResult(None, "inventory_coverage")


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
        ({"ZEUR": {"balance": "1.0000", "credit": None}}, "invalid_balance"),
        ({"ZEUR": {"balance": "1.0000", "credit_used": None}}, "invalid_balance"),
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


def test_delisted_zero_balance_counts_as_absent_when_listed_assets_remain() -> None:
    """Omit an unlisted BalanceEx row only when balance, hold, and credit fields are zero.

    Given: Extended balances pairing listed EUR with synthetic delisted zero rows.
    When: read_cash_balances parses the reply, and also a reply holding only the delisted zero.
    Then: Listed totals survive unchanged, and a delisted-only reply refuses as missing_inventory.
    """
    result = read_cash_balances(
        {
            "XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "XOLD2": {
                "balance": "0",
                "hold_trade": "0.0000",
                "credit": "0.0000",
                "credit_used": "0",
            },
            "ZEUR": {"balance": "100.0000", "hold_trade": "0.0000"},
        },
        _ASSETS,
    )
    assert result.reason is None
    assert result.balances == (CashBalance(_EUR, "100.0000"),)
    only_delisted = read_cash_balances(
        {"XOLD": {"balance": "0.0000000000", "hold_trade": "0.0000000000"}},
        _ASSETS,
    )
    assert (only_delisted.reason, only_delisted.balances) == ("missing_inventory", ())


@pytest.mark.parametrize(
    "delisted_reply",
    [
        {"XOLD": {"balance": "0.0000000001", "hold_trade": "0"}},
        {"XOLD": {"balance": "0", "hold_trade": "0.0001"}},
        {"XOLD": {"balance": "0", "hold_trade": "0", "credit": "1.0000"}},
        {"XOLD": {"balance": "0", "hold_trade": "0", "credit_used": "0.0001"}},
        {"XOLD": {"balance": "0"}},
        {"XOLD": {"hold_trade": "0"}},
        {"XOLD": {"balance": "0", "hold_trade": "0", "extra": "0"}},
        {"XOLD": "0"},
        {"XOLD": {"balance": 0, "hold_trade": "0"}},
        {"XOLD": {"balance": "-0.0000", "hold_trade": "0"}},
        {"XOLD": {"balance": "0e0", "hold_trade": "0"}},
        {"XOLD": {"balance": "0" * 65, "hold_trade": "0"}},
        {"XOLD": {"balance": "0." + "0" * 63, "hold_trade": "0"}},
        {"": {"balance": "0", "hold_trade": "0"}},
        {" XOLD": {"balance": "0", "hold_trade": "0"}},
    ],
)
def test_delisted_nonzero_incomplete_or_malformed_row_stays_unknown_asset(
    delisted_reply: JsonObject,
) -> None:
    """Keep every nonzero, incomplete, extra-key, or malformed unlisted BalanceEx row refused.

    Given: A valid listed EUR balance beside one defective or nonzero unlisted row.
    When: read_cash_balances validates the reply, and prepare_cash_assets checks unlisted activity.
    Then: Every case fails closed with unknown_asset.

    Args:
        delisted_reply: Unlisted BalanceEx entry with a nonzero, missing, or malformed field.
    """
    reply: JsonObject = {"ZEUR": {"balance": "100.0000", "hold_trade": "0.0000"}, **delisted_reply}
    result = read_cash_balances(reply, _ASSETS)
    assert (result.reason, result.balances) == ("unknown_asset", ())
    _assert_refused(
        replace(
            _REQUEST,
            postings=(
                _POSTINGS[0],
                _POSTINGS[1],
                _posting("XOLD", "0.00000000", "0.00000000", "0.00000000"),
            ),
        ),
        "unknown_asset",
    )
    _assert_refused(
        replace(
            _REQUEST,
            native_pairs={**_PAIRS, "XOLD-EUR": _pair("XOLD", "ZEUR")},
            executions=(_Execution(instrument="XOLD-EUR"),),
        ),
        "unknown_asset",
    )


def test_prepare_and_certify_ignore_futures_results_around_spot_usd_trades() -> None:
    """Exclude futures-wallet results in ZUSD while reconciling Spot XRP-USD trades.

    Given: A Spot XRP-USD purchase surrounded and timestamp-tied by futures ZUSD postings.
    When: prepare_cash_assets and certify_cash_cut evaluate the interval.
    Then: Spot ZUSD and XXRP match to the last digit and only Spot postings enter the manifest.
    """
    usd = CashAsset("spot", "currency", "ZUSD")
    spot_xrp = replace(_posting("XXRP", "5.00000000", "0.00000000", "5.00000000"), refid="usd-buy")
    spot_usd = replace(_posting("ZUSD", "-4.8800", "0.0200", "45.1000"), refid="usd-buy")
    fut_before = replace(
        spot_usd,
        venue_ledger_id="fut-conv",
        refid="fut-1",
        ledger_time_text="105",
        ledger_type="derivativesflexconversion",
        subtype="",
        amount_text="0.5000",
        fee_text="0.0000",
        balance_text="120.5000",
    )
    fut_tied = replace(
        fut_before,
        venue_ledger_id="fut-trade",
        refid="fut-2",
        ledger_time_text="110",
        ledger_type="derivativesfuturestrade",
        amount_text="-0.2500",
        fee_text="0.0100",
        balance_text="120.2400",
    )
    fut_after = replace(
        fut_before,
        venue_ledger_id="fut-funding",
        refid="fut-3",
        ledger_time_text="115",
        ledger_type="derivativesfundingratechange",
        amount_text="-0.0100",
        fee_text="0.0000",
        balance_text="120.2300",
    )
    execution = replace(
        _LOCAL,
        instrument="XRP-USD",
        refid="usd-buy",
        size_decimal="5.00000000",
        counter_amount_decimal="4.88000000",
        fee_decimal="0.02000000",
        fee_asset="USD",
    )
    request = replace(
        _REQUEST,
        opening_balances=(CashBalance(usd, "50.0000"), CashBalance(_XRP, "0.00000000")),
        closing_balances=(CashBalance(usd, "45.1000"), CashBalance(_XRP, "5.00000000")),
        postings=(fut_before, spot_xrp, fut_tied, spot_usd, fut_after),
    )
    result = _certify(request, (execution,))
    assert (result.status, result.reason) == ("matched", None)
    assert set(result.venue_ledger_ids) == {spot_xrp.venue_ledger_id, spot_usd.venue_ledger_id}


def _euros(amount: str, fee: str = "0.0195") -> VenueLedgerEntryRecord:
    """The euro posting of the one execution."""
    return _posting("ZEUR", amount, fee, "1.0000")


def _bitcoin(amount: str, fee: str) -> VenueLedgerEntryRecord:
    """The bitcoin posting of the one execution."""
    return _posting("XXBT", amount, fee, "1.0000000000")


def _dollars(amount: str) -> VenueLedgerEntryRecord:
    """The dollar posting of the one execution. No recorded trade shows how these round."""
    return _posting("ZUSD", amount, "0.0195", "1.0000")


_FOR_BITCOIN = _Execution("XRP-BTC", "buy", "5", "0.00006302", "0.00000016", "BTC")
_FOR_DOLLARS = _Execution("XRP-USD", "buy", "5", "4.88141", "0.0195", "USD")


@pytest.mark.parametrize(
    ("execution", "posting"),
    [
        (_Execution(), _euros("-4.8815")),
        (_Execution(side="sell", counter_amount_decimal="4.87995"), _euros("4.8800")),
        (_Execution(counter_amount_decimal="4.88144999"), _euros("-4.8814")),
        (_Execution(fee_decimal="0.02315"), _euros("-4.8815", "0.0232")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630200", "0.0000001600")),
        (
            _Execution(size_decimal="123456789012", counter_amount_decimal="123456789012.34565"),
            _euros("-123456789012.3457"),
        ),
        (_Execution(counter_amount_decimal="4.8814"), _euros("-4.8815")),
        (_Execution(), _euros("-4.8816")),
        (_Execution(fee_decimal="0.0195"), _euros("-4.8815", "0.0196")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630301", "0.0000001600")),
        (
            _Execution("BTC-EUR", size_decimal="0.00010000"),
            _bitcoin("0.0001000050", "0.0000000000"),
        ),
        (_Execution(counter_amount_decimal="4.83589999"), _euros("-4.8358")),
        (_Execution(counter_amount_decimal="4.88141"), _euros("-4.8815")),
        (_Execution(), _euros("4.8814")),
        (_Execution(side="sell"), _euros("-4.8815")),
        (_Execution(), replace(_euros("-4.8814"), refid="other")),
    ],
    ids=[
        "purchase on a half",
        "sale on a half",
        "just below a half",
        "fee on a half",
        "bitcoin without hidden digits",
        "more digits than a float holds",
        "one unit away",
        "two units above a half",
        "fee one unit away",
        "bitcoin more than one reported unit away",
        "bitcoin quantity off by half a reported unit",
        "rounded down far above a half",
        "rounded up far below a half",
        "purchase that added euros",
        "sale that took euros",
        "posting of another trade",
    ],
)
def test_half_up_or_a_real_difference_is_accepted(
    execution: _Execution, posting: VenueLedgerEntryRecord
) -> None:
    """Hand out the rules if half up explains the posting or no rounding can.

    Given: One execution and the posting that Kraken made of it.
    When: The posting has the half up value, is out of reach or belongs to another trade.
    Then: Its two currencies have a rule, and the comparison decides about the rest.
    """
    bitcoin = CashBalance(_BTC, "2")
    evidence = _evidence(
        replace(
            _REQUEST,
            opening_balances=(*_REQUEST.opening_balances, bitcoin),
            closing_balances=(*_REQUEST.closing_balances, bitcoin),
            executions=(execution,),
            postings=(posting,),
        )
    )
    assert len(evidence.posting_rules) == 2


@pytest.mark.parametrize(
    ("execution", "posting"),
    [
        (_Execution(counter_amount_decimal="4.83585000"), _euros("-4.8358")),
        (_Execution(side="sell"), _euros("4.8814")),
        (_Execution(fee_decimal="0.02315"), _euros("-4.8815", "0.0231")),
        (_FOR_DOLLARS, _dollars("-4.8815")),
        (replace(_FOR_DOLLARS, counter_amount_decimal="4.88149"), _dollars("-4.8814")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630185", "0.0000001600")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630100", "0.0000001600")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630300", "0.0000001600")),
        (_FOR_BITCOIN, _bitcoin("-0.0000630200", "0.0000001575")),
        (
            _Execution(size_decimal="5.000000005"),
            _posting("XXRP", "5.00000000", "0.00000000", "5.00000000"),
        ),
        (
            _Execution(fee_asset="XRP", fee_decimal="0.000000015"),
            _posting("XXRP", "5.00000000", "0.00000001", "5.00000000"),
        ),
    ],
    ids=[
        "half that only the report shows",
        "sale rounded down on a half",
        "fee rounded down on a half",
        "dollars rounded up below a half",
        "dollars rounded down above a half",
        "bitcoin with hidden digits",
        "bitcoin one reported unit below",
        "bitcoin one reported unit above",
        "bitcoin fee with hidden digits",
        "quantity with extra digits",
        "fee with extra digits in the traded asset",
    ],
)
def test_open_rounding_is_refused(execution: _Execution, posting: VenueLedgerEntryRecord) -> None:
    """Refuse an interval in which another rounding rule explains a posting.

    Given: One execution whose posting is not the half up value, but within its range.
    When: The evidence is prepared.
    Then: The rounding is refused instead of a difference being reported later.
    """
    _assert_refused(
        replace(_REQUEST, executions=(execution,), postings=(posting,)), "rounding_unproven"
    )


def test_a_fee_is_compared_with_the_posting_that_charged_it() -> None:
    """Leave the fee of the other posting alone.

    Given: A fee in the traded asset that would be open if it were posted in euros.
    When: Both postings are there and only the one of the traded asset has a fee.
    Then: The rounding is settled.
    """
    request = replace(
        _REQUEST,
        executions=(_Execution(fee_asset="XRP", fee_decimal="0.00006"),),
        postings=(
            _posting("XXRP", "5.00000000", "0.00006000", "4.99994000"),
            _euros("-4.8815", "0.0000"),
        ),
    )
    assert _evidence(request).fee_assets == {"XRP": _XRP, "EUR": _EUR}


@pytest.mark.parametrize("instrument", ["BTC-EUR", "DOGE-EUR"])
def test_names_that_differ_from_the_short_name_are_known(instrument: str) -> None:
    """Accept the two assets that Snapper names differently from Kraken.

    Given: A pair whose first asset has another short name in Kraken's list.
    When: This pair was traded.
    Then: Both of Snapper's names lead to a raw code.
    """
    evidence = _evidence(
        replace(_REQUEST, executions=(_Execution(instrument),), postings=(_euros("-4.8815"),))
    )
    assert list(evidence.fee_assets) == instrument.split("-")


@pytest.mark.parametrize(
    ("execution", "reason"),
    [
        (_Execution(instrument="ETH-EUR"), "unknown_pair"),
        (_Execution(side="short"), "invalid_side"),
        (_Execution(refid=None), "missing_trade_refid"),
        (_Execution(fee_asset="USD"), "unsupported_fee_asset"),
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
        ("XRP-EUR", _pair("XXRP", "ZGBP"), "unknown_asset"),
        ("XRP-EUR", {"aclass_base": "currency", "aclass_quote": "currency"}, "unknown_asset"),
        ("XRP-EUR", _pair("TSLAx", "ZEUR", "tokenized_asset"), "unsupported_asset_class"),
        ("XRP-EUR", _pair("TSLAx", "ZEUR"), "unsupported_asset_class"),
        ("XRP-EUR", _pair("XXRP", "ZEUR", "tokenized_asset"), "unsupported_asset_class"),
        ("XRP-EUR", "XXRPZEUR", "unknown_pair"),
        ("XRPEUR", _pair("XXRP", "ZEUR"), "invalid_instrument"),
        ("XRP-", _pair("XXRP", "ZEUR"), "invalid_instrument"),
        ("XRP-EUR", _pair("ZEUR", "XXRP"), "pair_name_mismatch"),
        ("XRP-EUR", _pair("XXBT", "ZEUR"), "pair_name_mismatch"),
        ("XRP-EUR", _pair("XXRP", "XXBT"), "pair_name_mismatch"),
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
        native_pairs={**_PAIRS, "BTC-EUR": _pair("XXBT", "EURO")},
        executions=(_Execution(), _Execution("BTC-EUR")),
    )
    _assert_refused(request, "ambiguous_asset_name")


_REWARD = replace(
    _posting("XETH", "0.0000000102", "0.0000000000", "0.0209130102"),
    ledger_type="staking",
    subtype="",
)


@pytest.mark.parametrize(
    ("posting", "reason"),
    [
        (replace(_POSTINGS[1], aclass="tokenized_asset"), "unsupported_asset_class"),
        (replace(_POSTINGS[1], asset="EUR"), "unknown_asset"),
        (replace(_POSTINGS[1], amount_text="-4.88150"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], fee_text="0"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], balance_text="95.099"), "posting_scale_mismatch"),
        (replace(_POSTINGS[1], amount_text="+4.8815"), "invalid_posting"),
        (replace(_REWARD, amount_text="0.00000001"), "posting_scale_mismatch"),
        (replace(_REWARD, fee_text="0"), "posting_scale_mismatch"),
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
