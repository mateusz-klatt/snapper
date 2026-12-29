"""Published Kraken examples and synthetic trades with leverage."""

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
    return RoundTripRequest(trades=trades, postings=rows, decimals=_DECIMALS)


_ENTRY = _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0200"))
_EXIT = _posting("close", "30000", "margin", "ZEUR", ("1.0000", "0.0300"))
_TRIP = RoundTripRequest(trades=(_OPEN, _CLOSE), postings=(_ENTRY, _EXIT), decimals=_DECIMALS)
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


def test_two_markets_can_have_fills_at_the_same_time() -> None:
    """Each market has its own position.

    Given a long in ETH and a short in XRP that are opened at one time and closed at another,
    When the ledger rows arrive with the closings first,
    Then every closing belongs to the opening of its own market, and both results count.
    """
    short_entry = replace(_OPEN, refid="short-open", side="sell", base="XXRP", cost=Decimal(40))
    short_exit = replace(_CLOSE, refid="short-close", side="buy", base="XXRP", cost=Decimal(39))
    rows = (
        _EXIT,
        replace(_EXIT, ledger_time_text="30000.0", refid="short-close"),
        _ENTRY,
        replace(_ENTRY, refid="short-open"),
    )
    request = replace(_TRIP, trades=(_OPEN, short_entry, _CLOSE, short_exit), postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult(None, True, {"ZEUR": Decimal("1.90")})


_HALF_OPEN = replace(_OPEN, size=Decimal(1), cost=Decimal(100))


@pytest.mark.parametrize(
    ("trades", "rows", "reason"),
    [
        (
            (
                replace(_OPEN, size=Decimal(2), cost=Decimal(200)),
                replace(_CLOSE, refid="part", size=Decimal(1), cost=Decimal(110)),
                replace(_CLOSE, size=Decimal(1), cost=Decimal(120)),
            ),
            (
                _ENTRY,
                replace(_EXIT, refid="part", ledger_time_text="2", amount_text="100.0000"),
                replace(_EXIT, amount_text="-70.0000"),
            ),
            "margin_partial_close_unproven",
        ),
        (
            (
                _HALF_OPEN,
                replace(_HALF_OPEN, refid="second"),
                replace(_CLOSE, size=Decimal(2), cost=Decimal(201)),
            ),
            (_ENTRY, replace(_ENTRY, refid="second", ledger_time_text="2"), _EXIT),
            "margin_split_opening_unproven",
        ),
        (
            (_OPEN, replace(_CLOSE, size=Decimal("3.00001"))),
            (_ENTRY, _EXIT),
            "margin_partial_close_unproven",
        ),
        (
            (_OPEN, replace(_CLOSE, size=Decimal("2.99999"))),
            (_ENTRY, _EXIT),
            "margin_partial_close_unproven",
        ),
        ((_OPEN, _CLOSE), (_ENTRY, _ROLLOVER, _EXIT), "margin_rollover_unproven"),
        ((_OPEN,), (_ENTRY,), "margin_position_open"),
    ],
)
def test_shapes_without_a_recorded_example_are_refused(
    trades: tuple[LeveragedTrade, ...], rows: tuple[VenueLedgerEntryRecord, ...], reason: str
) -> None:
    """Only one fill that opens a position and one that closes all of it are recorded.

    Given two closings whose wrong results cancel out in the sum, two openings, a closing
        with another size, a charge for an open position, or a position without a closing,
    When the trades are compared with their rows,
    Then the comparison is refused under the name of that shape, without any movements.
    """
    request = replace(_TRIP, trades=trades, postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult(reason, False, {})


def test_fills_of_one_market_at_the_same_time_have_no_proven_order() -> None:
    """The order of storing doesn't show what happened first at Kraken.

    Given one or two purchases and as many sales of the same size, all at one time,
    When they would make complete trades in the order in which they were stored,
    Then they are refused, because a sale could have been first, or both purchases.
    """
    trades = (
        _OPEN,
        _CLOSE,
        replace(_OPEN, refid="open again"),
        replace(_CLOSE, refid="close again"),
    )
    rows = tuple(
        replace(row, refid=trade.refid, ledger_time_text=time)
        for trade, row, time in zip(
            trades, (_ENTRY, _EXIT) * 2, ("1", "1.0", "1.00", "1.000"), strict=True
        )
    )
    for count in (2, 4):
        request = replace(_TRIP, trades=trades[:count], postings=rows[:count])
        assert evaluate_round_trips(request) == RoundTripResult(
            "margin_fill_order_unproven", False, {}
        )


def test_an_opening_has_no_result_at_all() -> None:
    """Nothing is calculated for an opening, so no rounding can explain an amount.

    Given an opening whose row in EURC shows a gain of 0.00001,
    When the rest of its conversion fits,
    Then this is a difference and not an open question.
    """
    rows = (
        replace(_EURC_ENTRY, amount_text="0.000010"),
        replace(_CREDIT, amount_text="0.019990"),
        _DEBIT,
        _EXIT,
    )
    result = evaluate_round_trips(replace(_TRIP, postings=rows))
    assert (result.reason, result.agrees) == (None, False)


def test_the_time_in_the_ledger_decides_which_fill_came_first() -> None:
    """A missed fill is recovered later, so it can be stored after its successor.

    Given a closing that was stored before the opening of the same position,
    When both are compared with their rows,
    Then the earlier row still belongs to the opening, and the result to the closing.
    """
    request = replace(_TRIP, trades=(_CLOSE, _OPEN))
    assert evaluate_round_trips(request) == RoundTripResult(None, True, {"ZEUR": Decimal("0.95")})


def test_an_opening_in_eurc_can_have_a_closing_in_euros() -> None:
    """Kraken chooses the currency of the charge for each fill on its own.

    Given an opening whose fee was booked in EURC and paid with the traded coin,
    When its closing brings a gain that is booked in euros,
    Then both rows agree with their fills, and the coin that Kraken took is a movement.
    """
    debit = replace(_DEBIT, asset="XETH", amount_text="-0.0006")
    request = replace(_TRIP, postings=(debit, _EURC_ENTRY, _CREDIT, _EXIT))
    assert evaluate_round_trips(request) == RoundTripResult(
        None, True, {"EURC": Decimal(0), "XETH": Decimal("-0.0006"), "ZEUR": Decimal("0.97")}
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
        (
            (_CREDIT, replace(_DEBIT, ledger_type="trade"), _EURC_ENTRY, _EXIT),
            "unsupported_posting",
        ),
        ((_CREDIT, replace(_DEBIT, subtype="future"), _EURC_ENTRY, _EXIT), "unsupported_posting"),
        ((_CREDIT, _DEBIT, _EXIT), "unsupported_posting"),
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


def test_only_the_proven_quote_can_settle_the_result() -> None:
    """Use the table of proven result currencies.

    Given a market quoted in dollars and a fee posted in euros,
    When the margin events are evaluated,
    Then the matching amounts cannot establish that currency relationship.
    """
    request = replace(_TRIP, trades=tuple(replace(trade, quote="ZUSD") for trade in _TRIP.trades))
    assert evaluate_round_trips(request).reason == "unsupported_result_asset"


@pytest.mark.parametrize("asset", ["ZEUR", "EURC"])
def test_each_charged_asset_needs_its_posting_rule(asset: str) -> None:
    """Without the decimals of an asset nobody knows how its amounts are rounded.

    Given an opening in EURC that was paid with euros, and a closing in euros,
    When the decimals of one of the two are unknown,
    Then the comparison is refused without any movements.
    """
    decimals = {code: scale for code, scale in _DECIMALS.items() if code != asset}
    request = replace(_COLLATERAL, decimals=decimals)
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
    ("fee", "cost", "posted", "outcome"),
    [
        ("0.02996", "101", ("1.0000", "0.0299"), (None, False)),
        ("0.02995", "101", ("1.0000", "0.0299"), ("rounding_unproven", False)),
        ("0.02995", "101", ("1.0000", "0.0300"), (None, True)),
        ("0.03004", "101", ("1.0000", "0.0301"), ("rounding_unproven", False)),
        ("0.03003", "101", ("1.0000", "0.0301"), (None, False)),
        ("0.03", "101.00007", ("1.0000", "0.0300"), (None, False)),
        ("0.03", "101.00006", ("1.0000", "0.0300"), ("rounding_unproven", False)),
        ("0.03", "101.00005", ("1.0001", "0.0300"), (None, True)),
        ("0.03", "101.00003", ("1.0001", "0.0300"), ("rounding_unproven", False)),
        ("0.03", "101.00002", ("1.0001", "0.0300"), (None, False)),
    ],
)
def test_a_rounded_report_can_leave_the_posted_amount_open(
    fee: str, cost: str, posted: tuple[str, str], outcome: tuple[str | None, bool]
) -> None:
    """Kraken rounds what it reports too, so its last decimal can be off.

    Given a fee or a result close to the middle between two amounts that Kraken can post,
    When the posted amount isn't the reported one, rounded half up,
    Then it is only an open question if the last reported decimal can explain it. A result
        has two of them, one for each cost.
    """
    trades = (_OPEN, replace(_CLOSE, fee=Decimal(fee), cost=Decimal(cost)))
    rows = (_ENTRY, replace(_EXIT, amount_text=posted[0], fee_text=posted[1]))
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert (result.reason, result.agrees) == outcome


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
        (
            replace(_CREDIT, amount_text="0.000000"),
            replace(_DEBIT, amount_text="-0.0001"),
            _EURC_ENTRY,
            _EXIT,
        ),
        (_CREDIT, replace(_DEBIT, fee_text="0.0001"), _EURC_ENTRY, _EXIT),
        (replace(_CREDIT, amount_text="0.020001"), _DEBIT, _EURC_ENTRY, _EXIT),
        (_EURC_ENTRY, _EXIT),
    ],
)
def test_conversion_requires_one_credit_and_distinct_fee_free_debits(
    rows: tuple[VenueLedgerEntryRecord, ...],
) -> None:
    """Check the shape of the collateral conversion independently of its price.

    Given the rows of an otherwise complete round trip,
    When a conversion has an unsupported amount, currency, fee or row count, or is missing,
    Then the conversion cannot be used to settle the event.
    """
    request = replace(_COLLATERAL, postings=rows)
    assert evaluate_round_trips(request) == RoundTripResult("margin_conversion_unproven", False, {})


def test_nothing_can_be_taken_when_nothing_is_due() -> None:
    """Even a tiny amount needs a reason.

    Given an opening in EURC without a fee,
    When a conversion brings nothing for it and still takes a little of the traded coin,
    Then the conversion is refused, although its value is close to zero.
    """
    trades = (replace(_OPEN, fee=Decimal(0)), _CLOSE)
    rows = (
        replace(_CREDIT, amount_text="0.000000"),
        replace(_DEBIT, asset="XETH", amount_text="-0.0000000001"),
        replace(_EURC_ENTRY, fee_text="0.000000"),
        _EXIT,
    )
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert result == RoundTripResult("margin_conversion_unproven", False, {})


@pytest.mark.parametrize(
    ("fee", "taken", "reason"),
    [
        ("0.020000", "0.0197", "margin_conversion_rate_unproven"),
        ("0.020000", "0.0199", "margin_conversion_rate_unproven"),
        ("0.020000", "0.0200", None),
        ("0.020000", "0.0201", "margin_conversion_rate_unproven"),
        ("0.020000", "0.0203", "margin_conversion_rate_unproven"),
        ("0.020050", "0.0200", None),
        ("0.020050", "0.0201", None),
        ("0.020051", "0.0200", None),
        ("0.020052", "0.0200", "margin_conversion_rate_unproven"),
        ("0.020049", "0.0201", None),
        ("0.020048", "0.0201", "margin_conversion_rate_unproven"),
    ],
)
def test_euros_are_exchanged_one_to_one(fee: str, taken: str, reason: str | None) -> None:
    """Only the rounding can make a difference between euros and EURC.

    Given a fee in EURC that euros pay for,
    When Kraken takes the same amount, rounded to four decimals either way, or 1.5% more,
    Then nothing but the rounding is accepted, with one unit of EURC for the fee itself.
    """
    trades = (replace(_OPEN, fee=Decimal(fee)), _CLOSE)
    rows = (
        replace(_CREDIT, amount_text=fee),
        replace(_DEBIT, amount_text=f"-{taken}"),
        replace(_EURC_ENTRY, fee_text=fee),
        _EXIT,
    )
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert (result.reason, result.agrees) == (reason, reason is None)


@pytest.mark.parametrize(
    ("taken", "reason"),
    [
        ("0.000594", "margin_conversion_rate_unproven"),
        ("0.000595", None),
        ("0.000606", None),
        ("0.000607", "margin_conversion_rate_unproven"),
    ],
)
def test_the_traded_coin_has_the_price_of_its_trade(taken: str, reason: str | None) -> None:
    """The trade itself shows what its coin was worth at that moment.

    The limit is a part of the value, so it also holds for the smallest amounts.

    Given a fee of 0.02 EURC and a trade in which 0.0006 ETH were worth that much,
    When Kraken takes up to one percent more or less than that, or even more or less,
    Then only up to one percent is accepted.
    """
    debit = replace(_DEBIT, asset="XETH", amount_text=f"-{taken}")
    result = evaluate_round_trips(replace(_TRIP, postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT)))
    assert (result.reason, result.agrees) == (reason, reason is None)
    trades = (replace(_OPEN, fee=Decimal("0.000001")), _CLOSE)
    rows = (
        replace(_CREDIT, amount_text="0.000001"),
        replace(_DEBIT, asset="XETH", amount_text=f"{-Decimal(taken) / 20000:f}"),
        replace(_EURC_ENTRY, fee_text="0.000001"),
        _EXIT,
    )
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert (result.reason, result.agrees) == (reason, reason is None)


@pytest.mark.parametrize(
    ("euros", "reason"),
    [
        ("0.0099", None),
        ("0.0100", None),
        ("0.0101", None),
        ("0.0102", "margin_conversion_rate_unproven"),
        ("0.0098", "margin_conversion_rate_unproven"),
    ],
)
def test_euros_and_the_coin_can_pay_together(euros: str, reason: str | None) -> None:
    """The limit for the price only applies to the part that was paid with the coin.

    Given a fee of 0.02 EURC, and a coin that Kraken took for half of it,
    When euros pay for the other half, or for a little more or less,
    Then one percent of the coin and the rounding of the euros are the limit.
    """
    coin = replace(_DEBIT, asset="XETH", amount_text="-0.0003", venue_ledger_id="coin")
    rows = (_CREDIT, coin, replace(_DEBIT, amount_text=f"-{euros}"), _EURC_ENTRY, _EXIT)
    result = evaluate_round_trips(replace(_TRIP, postings=rows))
    assert (result.reason, result.agrees) == (reason, reason is None)


@pytest.mark.parametrize(
    "debits",
    [
        (replace(_DEBIT, asset="XXRP", amount_text="-0.01"),),
        (_DEBIT, replace(_DEBIT, asset="XXRP", amount_text="-0.00000001")),
    ],
)
def test_nothing_here_proves_the_price_of_another_asset(
    debits: tuple[VenueLedgerEntryRecord, ...],
) -> None:
    """The trade shows the price of its own coin only.

    Given a fee in EURC for a trade with ETH,
    When Kraken takes XRP for it, alone or beside enough euros,
    Then the conversion is refused, whatever the XRP was worth.
    """
    request = replace(_TRIP, postings=(_CREDIT, *debits, _EURC_ENTRY, _EXIT))
    assert evaluate_round_trips(request) == RoundTripResult(
        "margin_third_asset_conversion_unproven", False, {}
    )


def test_the_calculation_does_not_depend_on_the_context_of_the_caller() -> None:
    """The price of the coin has endless decimals in most trades.

    Given a caller who allows three digits and no inexact result,
    When a fee is paid with ETH at a price of 100 euros for three,
    Then the comparison calculates with its own precision and agrees.
    """
    debit = replace(_DEBIT, asset="XETH", amount_text="-0.0006")
    request = replace(_COLLATERAL, postings=(_CREDIT, debit, _EURC_ENTRY, _EXIT))
    with localcontext(prec=3) as context:
        context.traps[Inexact] = True
        result = evaluate_round_trips(request)
    assert result == RoundTripResult(
        None, True, {"ZEUR": Decimal("0.9700"), "EURC": Decimal(0), "XETH": Decimal("-0.0006")}
    )
