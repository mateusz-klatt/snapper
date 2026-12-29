"""Published Kraken examples and synthetic leveraged round trips."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import ROUND_HALF_UP
from decimal import Decimal
from decimal import Inexact
from decimal import localcontext

import pytest

from snapper.application.portfolio.margin_round_trips import LeveragedTrade
from snapper.application.portfolio.margin_round_trips import RoundTripRequest
from snapper.application.portfolio.margin_round_trips import RoundTripResult
from snapper.application.portfolio.margin_round_trips import evaluate_round_trips
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract

_DECIMALS = {"ZEUR": 4, "EURC": 6, "XETH": 10, "XXRP": 8, "XXBT": 10}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_OPEN = LeveragedTrade("open", "XETH", "ZEUR", "buy", Decimal(3), Decimal(100), Decimal("0.02"))
_CLOSE = LeveragedTrade("close", "XETH", "ZEUR", "sell", Decimal(3), Decimal(101), Decimal("0.03"))


def _posting(
    refid: str, time: str, kind: str, asset: str, amounts: tuple[str, str]
) -> VenueLedgerEntryRecord:
    """Make a stored row. Balance chains are tested separately in replay."""
    amount, fee = amounts
    return VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=f"{refid}:{time}:{kind}:{asset}",
        refid=refid,
        ledger_time_text=time,
        ledger_type=kind,
        subtype="",
        aclass="currency",
        asset=asset,
        amount_text=amount,
        fee_text=fee,
        balance_text="0",
        observed_at=_EPOCH,
        observation_id="snapshot",
    )


def _timestamp(instant: datetime) -> str:
    """Keep the original timestamp to the microsecond."""
    elapsed = instant - _EPOCH
    return f"{elapsed.days * 86400 + elapsed.seconds}.{elapsed.microseconds:06}"


def _recorded_trips(aliases: tuple[str, ...]) -> RoundTripRequest:
    """Read the published rows, with invented sizes and costs from reported margin."""
    fixture = margin_ledger_contract()
    trades = [
        LeveragedTrade(
            trade.alias,
            trade.pair.removesuffix("ZEUR"),
            "ZEUR",
            trade.side,
            Decimal(5) if trade.pair == "XXRPZEUR" else Decimal("0.00005"),
            (Decimal(trade.margin) * trade.leverage).quantize(
                Decimal("0.00001"), rounding=ROUND_HALF_UP
            ),
            Decimal(trade.fee_value),
        )
        for trade in fixture.trades
        if trade.alias in aliases
    ]
    rows = [
        replace(
            _posting(row.refid, _timestamp(row.at), row.type, row.asset, (row.amount, row.fee)),
            venue_ledger_id=row.alias,
            balance_text=row.balance,
        )
        for row in fixture.ledgers
        if row.refid in aliases
    ]
    return RoundTripRequest(trades=trades, postings=rows, decimals=_DECIMALS, reference_prices={})


_ENTRY = _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0200"))
_EXIT = _posting("close", "30000", "margin", "ZEUR", ("1.0000", "0.0300"))
_TRIP = RoundTripRequest(
    trades=(_OPEN, _CLOSE), postings=(_ENTRY, _EXIT), decimals=_DECIMALS, reference_prices={}
)
_EURC_ENTRY = replace(_ENTRY, asset="EURC", amount_text="0.000000", fee_text="0.020000")
_CREDIT = _posting("open", "1.0", "collateralconversion", "EURC", ("0.020000", "0.000000"))
_DEBIT = _posting("open", "1.00", "collateralconversion", "ZEUR", ("-0.0200", "0.0000"))
_COLLATERAL = replace(_TRIP, postings=(_CREDIT, _DEBIT, _EURC_ENTRY, _EXIT))
_ROLLOVER = _posting("open", "100", "rollover", "ZEUR", ("0.0000", "0.0501"))


@pytest.mark.parametrize(
    ("aliases", "movements"),
    [
        (
            ("T7", "T8", "T9", "T10", "T11", "T12"),
            {"EURC": "0", "ZEUR": "-0.2017", "XXRP": "-1e-8"},
        ),
        (("T13", "T14"), {"ZEUR": "-0.0460"}),
    ],
)
def test_published_round_trips(aliases: tuple[str, ...], movements: dict[str, str]) -> None:
    """Check all leveraged fills from T7 through T14 in their separate intervals.

    Given the published fee and result postings and costs derived from reported margin,
    When the fills are compared with the postings,
    Then half-up results and collateral explain the exact movements in each currency.
    """
    assert evaluate_round_trips(_recorded_trips(aliases)) == RoundTripResult(
        None, True, {asset: Decimal(amount) for asset, amount in movements.items()}
    )


def test_interleaved_long_and_short_positions_at_the_same_time() -> None:
    """Each market has its own direction and sequence of fills.

    Given a long in ETH and a short in XRP, with both opens and closes at one time,
    When the ledger rows arrive with closes before opens,
    Then local source order establishes the two distinct positions and euro profit.
    """
    short_entry = replace(_OPEN, refid="short-open", side="sell", base="XXRP", cost=Decimal(40))
    short_exit = replace(_CLOSE, refid="short-close", side="buy", base="XXRP", cost=Decimal(39))
    rows = (
        replace(_EXIT, ledger_time_text="1.00"),
        replace(_EXIT, ledger_time_text="1.0", refid="short-close"),
        _ENTRY,
        replace(_ENTRY, refid="short-open"),
    )
    request = replace(_TRIP, trades=(_OPEN, short_entry, _CLOSE, short_exit), postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult(None, True, {"ZEUR": Decimal("1.90")})


@pytest.mark.parametrize(
    ("last_cost", "last_amount", "agrees", "stablecoin"),
    [
        ("65", "0.699951", True, "0.669951"),
        ("65", "0.699949", False, "0.670000"),
        ("65.00000054", "0.699950", True, "0.669950"),
        ("65.00000055", "0.699950", False, "0.670001"),
    ],
)
def test_split_opening_and_closing_use_aggregate_cost(
    last_cost: str, last_amount: str, agrees: bool, stablecoin: str
) -> None:
    """Check the sum across two closing fills and assign a correction to the last one.

    Given two buys for 95 and two sells for about 96 that close the same position,
    When both closing postings together miss the result by just under or over what the
        rounding of the postings and of the four reported costs can explain,
    Then the expected movements retain the first close and correct only a clear difference.
    """
    trades = (
        replace(_OPEN, size=Decimal(1), cost=Decimal(35)),
        replace(_OPEN, refid="add", size=Decimal(2), cost=Decimal(60)),
        replace(_CLOSE, refid="reduce", size=Decimal(1), cost=Decimal(31)),
        replace(_CLOSE, size=Decimal(2), cost=Decimal(last_cost)),
    )
    rows = (
        _ENTRY,
        replace(_ENTRY, refid="add", ledger_time_text="2"),
        replace(_EXIT, refid="reduce", ledger_time_text="3", amount_text="0.3000"),
        replace(_EXIT, asset="EURC", amount_text=last_amount),
    )
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert result == RoundTripResult(
        None, agrees, {"ZEUR": Decimal("0.2300"), "EURC": Decimal(stablecoin)}
    )


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        ((_ENTRY,), "unattributed_trade_legs"),
        ((_ENTRY, replace(_EXIT, refid="unknown")), "unattributed_trade_legs"),
        ((_ENTRY, _ENTRY, _EXIT), "ambiguous_trade_legs"),
        ((_ENTRY, replace(_ENTRY, ledger_time_text="2"), _EXIT), "ambiguous_trade_legs"),
        ((replace(_ENTRY, subtype="settled"), _EXIT), "unsupported_posting"),
        ((_ENTRY, _EXIT, replace(_DEBIT, ledger_time_text="30001")), "unsupported_posting"),
        ((replace(_ENTRY, asset="XETH"), _EXIT), "unsupported_result_asset"),
    ],
)
def test_unproven_margin_event_membership(
    rows: tuple[VenueLedgerEntryRecord, ...], reason: str
) -> None:
    """Each margin event must have one supported charge and one local trade.

    Given the two fills of a closed position,
    When the postings contain a missing, duplicate or unsupported event,
    Then no movements are returned and the event problem is named.
    """
    assert evaluate_round_trips(replace(_TRIP, postings=rows)) == RoundTripResult(reason, False, {})


def test_an_event_without_a_local_fill_is_refused() -> None:
    """Require evidence in both directions.

    Given the two margin events of a closed position,
    When only the opening fill is present locally,
    Then the close cannot be attributed.
    """
    request = replace(_TRIP, trades=(_OPEN,))
    assert evaluate_round_trips(request).reason == "unattributed_trade_legs"


def test_duplicate_local_fills_cannot_share_a_charge() -> None:
    """Local identity is unique even for fills with the same amounts.

    Given postings for one pair of fills,
    When the local source repeats the opening fill,
    Then the shared margin posting is ambiguous.
    """
    request = replace(_TRIP, trades=(_OPEN, _OPEN, _CLOSE))
    assert evaluate_round_trips(request).reason == "ambiguous_trade_legs"


@pytest.mark.parametrize(
    ("size", "reason"),
    [("3.00001", "margin_position_crossed"), ("2.99999", "margin_position_open")],
)
def test_position_must_close_exactly_without_reversing(size: str, reason: str) -> None:
    """Reject both an open remainder and a reversal within one fill.

    Given a leveraged opening of three units and the usual closing posting,
    When the local close is slightly larger or smaller than the opening,
    Then the position is refused for the exact size problem.
    """
    request = replace(_TRIP, trades=(_OPEN, replace(_CLOSE, size=Decimal(size))))
    assert evaluate_round_trips(request) == RoundTripResult(reason, False, {})


def test_only_the_proven_quote_can_settle_the_result() -> None:
    """Use the table of proven result currencies.

    Given a market quoted in dollars and a fee posted in euros,
    When the margin events are evaluated,
    Then the matching amounts cannot establish that currency relationship.
    """
    request = replace(_TRIP, trades=tuple(replace(trade, quote="ZUSD") for trade in _TRIP.trades))
    assert evaluate_round_trips(request).reason == "unsupported_result_asset"


@pytest.mark.parametrize("asset", ["ZEUR", "EURC"])
def test_each_raw_asset_needs_its_posting_rule(asset: str) -> None:
    """Require the scale of every posted currency.

    Given a round trip with EURC settlement and EUR collateral,
    When a needed raw currency is absent from the rules,
    Then no movements are returned.
    """
    decimals = {code: scale for code, scale in _DECIMALS.items() if code != asset}
    request = replace(_COLLATERAL, decimals=decimals)
    assert evaluate_round_trips(request) == RoundTripResult("missing_posting_rule", False, {})


def test_third_currency_needs_a_rule_before_its_value_can_be_checked() -> None:
    """Include collateral currencies when checking the completeness of posting rules.

    Given a trip whose collateral debit comes from a third currency,
    When the request supplies neither its posting scale nor a reference price,
    Then the missing posting scale is identified before the value check.
    """
    debit = replace(_DEBIT, asset="XXRP", amount_text="-0.01")
    request = replace(
        _COLLATERAL,
        postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT),
        decimals={code: scale for code, scale in _DECIMALS.items() if code != "XXRP"},
    )
    assert evaluate_round_trips(request) == RoundTripResult("missing_posting_rule", False, {})


@pytest.mark.parametrize(
    "rows",
    [
        (replace(_ENTRY, fee_text="0.0201"), _EXIT),
        (_ENTRY, replace(_EXIT, amount_text="1.0001")),
        (replace(_ENTRY, amount_text="0.0001"), _EXIT),
    ],
)
def test_clear_fee_and_result_differences_keep_the_expected_amounts(
    rows: tuple[VenueLedgerEntryRecord, ...],
) -> None:
    """A one-unit difference in a fee, opening result or closing result is visible.

    Given fixed local fills with exact figures away from any rounding boundary,
    When one posting is off by one unit,
    Then the independently calculated movements remain available with a difference.
    """
    assert evaluate_round_trips(replace(_TRIP, postings=rows)) == RoundTripResult(
        None, False, {"ZEUR": Decimal("0.9500")}
    )


@pytest.mark.parametrize(
    ("trades", "rows"),
    [
        (
            (_OPEN, replace(_CLOSE, fee=Decimal("0.02995"))),
            (_ENTRY, replace(_EXIT, fee_text="0.0299")),
        ),
        ((_OPEN, replace(_CLOSE, cost=Decimal("101.00005"))), (_ENTRY, _EXIT)),
    ],
)
def test_half_unit_boundary_can_leave_rounding_unproven(
    trades: tuple[LeveragedTrade, ...], rows: tuple[VenueLedgerEntryRecord, ...]
) -> None:
    """The reported precision can obscure a real half unit.

    Given a fee or result apparently on a rounding boundary,
    When a change in the last reported digit could explain the posting,
    Then the comparison refuses without publishing movements.
    """
    request = replace(_TRIP, trades=trades, postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult("rounding_unproven", False, {})


def test_clear_difference_wins_over_rounding_doubt() -> None:
    """Keep an independently proven result difference even with an uncertain fee.

    Given an opening fee that could round differently within report precision,
    When the closing result also posts too much to fit any rounding,
    Then the verdict is a difference and the movements still use local values.
    """
    trades = (replace(_OPEN, fee=Decimal("0.01995")), _CLOSE)
    rows = (replace(_ENTRY, fee_text="0.0199"), replace(_EXIT, amount_text="1.0001"))
    assert evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows)) == RoundTripResult(
        None, False, {"ZEUR": Decimal("0.9500")}
    )


@pytest.mark.parametrize(
    "rows",
    [
        (_CREDIT, _DEBIT, _ENTRY, _EXIT),
        (_DEBIT, _EURC_ENTRY, _EXIT),
        (_CREDIT, _EURC_ENTRY, _EXIT),
        (replace(_CREDIT, asset="XXRP"), _DEBIT, _EURC_ENTRY, _EXIT),
        (_CREDIT, replace(_DEBIT, amount_text="0"), _EURC_ENTRY, _EXIT),
        (_CREDIT, replace(_DEBIT, amount_text="0.0200"), _EURC_ENTRY, _EXIT),
        (_CREDIT, replace(_DEBIT, asset="EURC"), _EURC_ENTRY, _EXIT),
        (_CREDIT, _DEBIT, _DEBIT, _EURC_ENTRY, _EXIT),
        (_CREDIT, _CREDIT, _DEBIT, _EURC_ENTRY, _EXIT),
        (_CREDIT, replace(_DEBIT, ledger_type="trade"), _EURC_ENTRY, _EXIT),
        (
            replace(_CREDIT, amount_text="0.000000"),
            replace(_DEBIT, amount_text="-0.0001"),
            _EURC_ENTRY,
            _EXIT,
        ),
        (_CREDIT, replace(_DEBIT, fee_text="0.0001"), _EURC_ENTRY, _EXIT),
        (_CREDIT, replace(_DEBIT, subtype="future"), _EURC_ENTRY, _EXIT),
        (replace(_CREDIT, amount_text="0.020001"), _DEBIT, _EURC_ENTRY, _EXIT),
    ],
)
def test_conversion_requires_one_credit_and_distinct_fee_free_debits(
    rows: tuple[VenueLedgerEntryRecord, ...],
) -> None:
    """Check the shape of the collateral conversion independently of its price.

    Given the rows of an otherwise complete round trip,
    When a conversion has an unsupported type, amount, currency, fee or row count,
    Then the conversion cannot be used to settle the event.
    """
    request = replace(_COLLATERAL, postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult("unsupported_posting", False, {})


@pytest.mark.parametrize(
    ("taken", "euros", "coins"),
    [("ZEUR", "0.0200", "-0.0200"), ("XETH", "0.0200", "-0.0006"), ("EURC", "0.0100", "-0.010000")],
)
def test_other_assets_can_pay_for_a_charge(taken: str, euros: str, coins: str) -> None:
    """Kraken takes what the account holds, whatever the currency of the charge.

    Given a fee in EURC that euros pay for, and one in euros that ETH or a part of it in
        EURC pays for,
    When the trades are compared with their rows,
    Then the conversion is a movement of both assets, and everything agrees.
    """
    entry = _EURC_ENTRY if taken == "ZEUR" else _ENTRY
    credit = replace(_CREDIT, asset=entry.asset, amount_text=euros)
    debit = replace(_DEBIT, asset=taken, amount_text=coins)
    result = evaluate_round_trips(replace(_TRIP, postings=(credit, debit, entry, _EXIT)))
    paid = {entry.asset: Decimal(euros), taken: Decimal(coins)}
    expected = {"ZEUR": Decimal("0.97")}
    expected[entry.asset] = expected.get(entry.asset, Decimal(0)) - Decimal("0.02")
    for asset, amount in paid.items():
        expected[asset] = expected.get(asset, Decimal(0)) + amount
    assert result == RoundTripResult(None, True, expected)


@pytest.mark.parametrize(
    ("fee", "asset", "taken", "reason"),
    [
        ("0.001250", "ZEUR", "0.0013", None),
        ("0.001250", "ZEUR", "0.0014", "conversion_rate_unproven"),
        ("0.000020", "XETH", "0.00000062", None),
        ("0.000020", "XETH", "0.00000065", "conversion_rate_unproven"),
    ],
)
def test_a_tiny_charge_can_only_be_paid_in_whole_units(
    fee: str, asset: str, taken: str, reason: str | None
) -> None:
    """The last decimal of an asset is a large part of a tiny amount.

    Given a fee in EURC that is worth only a few units of the last decimal,
    When the assets that Kraken took are worth up to one unit more than it, or more,
    Then the rounding explains the difference of up to one unit, although it is over 2%.
    """
    trades = (replace(_OPEN, fee=Decimal(fee)), _CLOSE)
    rows = (
        replace(_EURC_ENTRY, fee_text=fee),
        replace(_CREDIT, amount_text=fee),
        replace(_DEBIT, asset=asset, amount_text=f"-{taken}"),
        _EXIT,
    )
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert (result.reason, result.agrees) == (reason, reason is None)


@pytest.mark.parametrize(
    ("taken", "reason"),
    [
        ("0.000587", "conversion_rate_unproven"),
        ("0.000588", None),
        ("0.000612", None),
        ("0.000613", "conversion_rate_unproven"),
    ],
)
def test_the_traded_coin_has_the_price_of_its_trade(taken: str, reason: str | None) -> None:
    """The trade itself shows what its coin was worth at that moment.

    Given a fee of 0.02 EURC and a trade in which 0.0006 ETH were worth that much,
    When Kraken takes up to two percent more or less than that, or even more or less,
    Then only up to two percent are accepted.
    """
    debit = replace(_DEBIT, asset="XETH", amount_text=f"-{taken}")
    result = evaluate_round_trips(replace(_TRIP, postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT)))
    assert (result.reason, result.agrees) == (reason, reason is None)


def test_collateral_in_the_traded_base_uses_its_fill_price() -> None:
    """A repeating division must work under the caller's exact arithmetic trap.

    Given 0.0006 ETH of collateral and a fill of three ETH for 100 euros,
    When the price is needed in an ambient context trapping inexact calculations,
    Then the EURC fee is covered and the matching ETH debit remains visible.
    """
    debit = replace(_DEBIT, asset="XETH", amount_text="-0.0006")
    request = replace(_COLLATERAL, postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT))
    with localcontext(prec=3) as context:
        context.traps[Inexact] = True
        result = evaluate_round_trips(request)
    assert result == RoundTripResult(
        None, True, {"ZEUR": Decimal("0.9700"), "EURC": Decimal(0), "XETH": Decimal("-0.0006")}
    )
    priced = replace(request, reference_prices={debit.venue_ledger_id: Decimal(40)})
    assert evaluate_round_trips(priced).reason == "conversion_rate_unproven"


@pytest.mark.parametrize(
    ("price", "reason"),
    [
        (None, "conversion_price_missing"),
        ("0", "conversion_rate_unproven"),
        ("NaN", "conversion_rate_unproven"),
        ("1.79", "conversion_rate_unproven"),
        ("1.80", None),
        ("2", None),
        ("2.20", None),
        ("2.21", "conversion_rate_unproven"),
    ],
)
def test_third_currency_needs_a_reference_price_within_the_allowance(
    price: str | None, reason: str | None
) -> None:
    """A third currency is valued by a reference price for the exact debit.

    Given a debit of 0.01 XRP that paid for a 0.02 EURC credit,
    When the reference is missing or impossible, or off by up to ten percent or more,
    Then only a rate within ten percent proves the conversion, because Kraken charges for it.
    """
    debit = replace(_DEBIT, asset="XXRP", amount_text="-0.01")
    prices = {} if price is None else {debit.venue_ledger_id: Decimal(price)}
    request = replace(
        _COLLATERAL, postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT), reference_prices=prices
    )
    result = evaluate_round_trips(request)
    assert (result.reason, result.agrees) == (reason, reason is None)
    if reason is None:
        assert result.movements["XXRP"] == Decimal("-0.01")
    else:
        assert result.movements == {}


def test_a_negative_price_cannot_hide_behind_another_asset() -> None:
    """Every price has to make sense on its own, not only the sum of the values.

    Given a fee of 0.02 EURC and a conversion that takes 0.03 euros and 0.01 XRP for it,
    When the reference price of XRP is one euro below zero,
    Then the conversion is refused, although the sum of the values would fit.
    """
    coins = replace(_DEBIT, asset="XXRP", amount_text="-0.01", venue_ledger_id="coins")
    rows = (_CREDIT, replace(_DEBIT, amount_text="-0.0300"), coins, _EURC_ENTRY, _EXIT)
    request = replace(_TRIP, postings=rows, reference_prices={"coins": Decimal(-1)})
    assert evaluate_round_trips(request).reason == "conversion_rate_unproven"


def test_euro_rollover_fee_and_timing_use_the_opening_fill() -> None:
    """Accept the first rollover and a second at the minimum elapsed time.

    Given an opening fill of 100 euros and two euro rollover fees,
    When the first fee equals the bound and the second is four hours after the opening,
    Then both observed fees are included in the closing euro total.
    """
    second = replace(_ROLLOVER, ledger_time_text="14401", fee_text="0.05")
    request = replace(_TRIP, postings=(_ENTRY, _ROLLOVER, second, _EXIT))
    assert evaluate_round_trips(request) == RoundTripResult(None, True, {"ZEUR": Decimal("0.8499")})


@pytest.mark.parametrize(
    ("taken", "reason"),
    [
        ("0.00107", "conversion_rate_unproven"),
        ("0.00109", None),
        ("0.0012", None),
        ("0.00131", None),
        ("0.00133", "conversion_rate_unproven"),
    ],
)
def test_stablecoin_rollover_conversion_uses_opening_price(taken: str, reason: str | None) -> None:
    """The charge for an open position has no price of its own, only an older one.

    Given a charge of 0.04 EURC, paid with ETH that was worth 0.0012 ETH at the opening,
    When Kraken took up to ten percent more or less than that, or even more or less,
    Then only up to ten percent are accepted, and the ETH stays visible in the movements.
    """
    rollover = replace(_ROLLOVER, asset="EURC", fee_text="0.040000")
    credit = replace(_CREDIT, ledger_time_text="100", amount_text="0.040000")
    debit = replace(_DEBIT, ledger_time_text="100", asset="XETH", amount_text=f"-{taken}")
    result = evaluate_round_trips(replace(_TRIP, postings=(_ENTRY, rollover, credit, debit, _EXIT)))
    assert (result.reason, result.agrees) == (reason, reason is None)
    if reason is None:
        assert result.movements == {
            "ZEUR": Decimal("0.9500"),
            "EURC": Decimal(0),
            "XETH": -Decimal(taken),
        }


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        ((_ENTRY, replace(_ROLLOVER, refid="unknown"), _EXIT), "unattributed_trade_legs"),
        ((replace(_ROLLOVER, ledger_time_text="0"), _ENTRY, _EXIT), "unattributed_trade_legs"),
        ((_ENTRY, _EXIT, replace(_ROLLOVER, ledger_time_text="30001")), "unattributed_trade_legs"),
        (
            (_ENTRY, _EXIT, replace(_ROLLOVER, refid="close", ledger_time_text="30001")),
            "unattributed_trade_legs",
        ),
        ((_ENTRY, replace(_ROLLOVER, amount_text="0.0001"), _EXIT), "unsupported_posting"),
        ((_ENTRY, replace(_ROLLOVER, fee_text="0"), _EXIT), "unsupported_posting"),
        ((_ENTRY, replace(_ROLLOVER, fee_text="0.0502"), _EXIT), "rollover_unproven"),
        (
            (_ENTRY, _ROLLOVER, replace(_ROLLOVER, ledger_time_text="14400.999"), _EXIT),
            "rollover_unproven",
        ),
    ],
)
def test_rollover_needs_an_active_opening_and_a_bounded_fee(
    rows: tuple[VenueLedgerEntryRecord, ...], reason: str
) -> None:
    """A rollover must belong to an opening fill within the current position.

    Given the fill postings and one or more claimed rollover charges,
    When a charge uses the wrong reference, time, amount or fee,
    Then the supplied rollovers do not prove a cash movement.
    """
    request = replace(_TRIP, postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult(reason, False, {})
