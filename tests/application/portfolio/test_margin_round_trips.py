"""Published Kraken examples and synthetic trades with leverage."""

import random
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import ROUND_HALF_UP
from decimal import Decimal
from decimal import Inexact
from decimal import localcontext
from typing import Literal

import pytest

from snapper.application.portfolio import margin_round_trips
from snapper.application.portfolio.margin_round_trips import LeveragedTrade
from snapper.application.portfolio.margin_round_trips import RoundTripRequest
from snapper.application.portfolio.margin_round_trips import RoundTripResult
from snapper.application.portfolio.margin_round_trips import _affine_reduce
from snapper.application.portfolio.margin_round_trips import _count_bounds
from snapper.application.portfolio.margin_round_trips import _expand_half_sums
from snapper.application.portfolio.margin_round_trips import _meet_in_the_middle
from snapper.application.portfolio.margin_round_trips import _order_subset_groups
from snapper.application.portfolio.margin_round_trips import _passes_modular_checks
from snapper.application.portfolio.margin_round_trips import _reachable_mod
from snapper.application.portfolio.margin_round_trips import _subset_search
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
            (
                _ENTRY,
                replace(_ENTRY, refid="second", ledger_time_text="2"),
                replace(_EXIT, amount_text="1.0001"),
            ),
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
    """Refuse unsupported shapes, failed multi-fill bounds, over-closes, and open positions.

    Given two closings whose wrong results cancel out in the sum, a split opening with an
        off-by-one result, an over-close, a partial close left open, a rollover charge, or
        an unclosed opening,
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


def _quant(value: Decimal, asset: str) -> Decimal:
    """Round ``value`` half up to Kraken's posting unit for ``asset``."""
    unit = Decimal(1).scaleb(-_DECIMALS[asset])
    return value.quantize(unit, rounding=ROUND_HALF_UP)


def _build_multi_request(
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]],
    results: dict[str, Decimal],
) -> RoundTripRequest:
    """Build a multi-fill ``RoundTripRequest`` with valid fees and EURC conversions."""
    trades: list[LeveragedTrade] = []
    postings: list[VenueLedgerEntryRecord] = []
    for idx, (time_text, side, size, cost, fee, asset) in enumerate(steps):
        refid = f"f-{idx}"
        trades.append(LeveragedTrade(refid, "XETH", "ZEUR", side, size, cost, fee))
        posted_result = results.get(refid, Decimal(0))
        posted_fee = _quant(fee, asset)
        postings.append(
            _posting(refid, time_text, "margin", asset, (f"{posted_result:f}", f"{posted_fee:f}"))
        )
        if asset == "EURC":
            due = posted_fee - posted_result
            if due > 0:
                postings.append(
                    _posting(refid, time_text, "collateralconversion", "EURC", (f"{due:f}", "0"))
                )
                euro_debit = _quant(due, "ZEUR")
                postings.append(
                    _posting(
                        refid,
                        time_text,
                        "collateralconversion",
                        "ZEUR",
                        (f"{-euro_debit:f}", "0"),
                    )
                )
    return RoundTripRequest(trades=trades, postings=postings, decimals=_DECIMALS)


def _simulate_results(
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]],
    *,
    method: Literal["fifo", "average"],
) -> dict[str, Decimal]:
    """Compute exact per-closing posted results under FIFO or weighted average cost."""
    open_side = steps[0][1]
    lots: list[tuple[Decimal, Decimal]] = []
    avg_size = Decimal(0)
    avg_cost = Decimal(0)
    results: dict[str, Decimal] = {}
    for idx, (_, side, size, cost, _, asset) in enumerate(steps):
        refid = f"f-{idx}"
        if side == open_side:
            lots.append((size, cost / size))
            avg_size += size
            avg_cost += cost
            continue
        if method == "average":
            matched_cost = avg_cost * size / avg_size
            avg_size -= size
            avg_cost -= matched_cost
        else:
            remaining = size
            matched_cost = Decimal(0)
            while remaining > 0:
                lot_size, lot_price = lots[0]
                take = min(lot_size, remaining)
                matched_cost += take * lot_price
                remaining -= take
                if take == lot_size:
                    lots.pop(0)
                else:
                    lots[0] = (lot_size - take, lot_price)
        raw = cost - matched_cost if open_side == "buy" else matched_cost - cost
        results[refid] = _quant(raw, asset)
    return results


@pytest.mark.parametrize("open_side", ["buy", "sell"])
@pytest.mark.parametrize("method", ["fifo", "average"])
def test_fifo_and_average_cost_both_agree_on_interleaved_fills(
    open_side: Literal["buy", "sell"], method: Literal["fifo", "average"]
) -> None:
    """Accept interleaved openings and partial closings under both FIFO and average cost.

    Given: A long or short position opened in two legs at different prices, partly closed,
        added to at a third price, and closed in two remaining legs (including a EURC loss
        leg paid via collateral conversion).
    When: Closing results are computed using either FIFO or weighted average cost.
    Then: Both lot-matching methods agree and movements take the posted results directly.
    """
    close_side: Literal["buy", "sell"] = "sell" if open_side == "buy" else "buy"
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", open_side, Decimal(1), Decimal(100), Decimal("0.02"), "EURC"),
        ("2", open_side, Decimal(1), Decimal(120), Decimal("0.02"), "ZEUR"),
        ("3", close_side, Decimal("0.5"), Decimal(55), Decimal("0.01"), "ZEUR"),
        ("4", open_side, Decimal(1), Decimal(150), Decimal("0.03"), "ZEUR"),
        ("5", close_side, Decimal(1), Decimal(110), Decimal("0.02"), "ZEUR"),
        ("6", close_side, Decimal("1.5"), Decimal(210), Decimal("0.03"), "ZEUR"),
    ]
    results = _simulate_results(steps, method=method)
    request = _build_multi_request(steps, results)
    outcome = evaluate_round_trips(request)
    expected_result = sum(results.values(), Decimal(0))
    expected_fees = Decimal("0.13")
    assert outcome == RoundTripResult(
        None,
        True,
        {"EURC": Decimal(0), "ZEUR": expected_result - expected_fees},
    )


def test_split_opening_single_closing_agrees() -> None:
    """Accept a split opening closed by one fill when the result matches sales minus purchases.

    Given: Two openings of 1 ETH each at 100 EUR and one closing of 2 ETH at 201 EUR.
    When: The closing posts 1.0000 EUR.
    Then: The round trip agrees with the exact expected net EUR movement.
    """
    trades = (
        _HALF_OPEN,
        replace(_HALF_OPEN, refid="second"),
        replace(_CLOSE, size=Decimal(2), cost=Decimal(201)),
    )
    rows = (_ENTRY, replace(_ENTRY, refid="second", ledger_time_text="2"), _EXIT)
    result = evaluate_round_trips(replace(_TRIP, trades=trades, postings=rows))
    assert result == RoundTripResult(None, True, {"ZEUR": Decimal("0.9300")})


def test_same_time_same_side_fills_are_order_independent() -> None:
    """Allow same-time fills of one side and give the same result in any storage order.

    Given: Two opening buys at t=1 (at different prices) and two closing sells at t=2
        summing to the open size, stored in reversed orders.
    When: Evaluated in forward and reversed trade/posting orders.
    Then: Every storage order agrees with identical movements.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("1", "buy", Decimal(2), Decimal(220), Decimal("0.02"), "ZEUR"),
        ("2", "sell", Decimal(1), Decimal(115), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal(2), Decimal(230), Decimal("0.02"), "ZEUR"),
    ]
    results = _simulate_results(steps, method="average")
    base_req = _build_multi_request(steps, results)
    expected = evaluate_round_trips(base_req)
    assert expected == RoundTripResult(None, True, {"ZEUR": Decimal("24.9400")})

    rev_req = RoundTripRequest(
        trades=list(reversed(base_req.trades)),
        postings=list(reversed(base_req.postings)),
        decimals=_DECIMALS,
    )
    assert evaluate_round_trips(rev_req) == expected


@pytest.mark.parametrize(
    ("open_size", "close_sizes", "expected_reason"),
    [
        (Decimal(2), (Decimal(2), Decimal(1)), "margin_fill_order_unproven"),
        (Decimal(2), (Decimal(1), Decimal(2)), "margin_fill_order_unproven"),
        (Decimal(2), (Decimal(1), Decimal(1), Decimal(1)), "margin_fill_order_unproven"),
        (Decimal(2), (Decimal("1.5"), Decimal("1.5")), "margin_partial_close_unproven"),
        (Decimal(2), (Decimal(3), Decimal(3)), "margin_partial_close_unproven"),
        (
            Decimal(1001),
            tuple(Decimal(2 * (2**i)) for i in range(9)),
            "margin_partial_close_unproven",
        ),
        (
            Decimal(510),
            tuple(Decimal(2**i) for i in range(9)),
            "margin_fill_order_unproven",
        ),
        (
            Decimal(62),
            (*([Decimal(3)] * 21), Decimal(2)),
            "margin_fill_order_unproven",
        ),
        (
            Decimal(64),
            (*([Decimal(3)] * 21), Decimal(2)),
            "margin_partial_close_unproven",
        ),
        (
            Decimal(1000),
            (*([Decimal(50)] * 20), Decimal("50.00000001")),
            "margin_fill_order_unproven",
        ),
        (
            Decimal(1000),
            (*([Decimal(50)] * 19), Decimal("50.00000001"), Decimal("50.00000001")),
            "margin_partial_close_unproven",
        ),
        (
            Decimal("250000"),
            (
                Decimal("100001"),
                Decimal("100002"),
                Decimal("100003"),
                Decimal("100004"),
                Decimal("100005"),
                Decimal("100006"),
            ),
            "margin_partial_close_unproven",
        ),
    ],
    ids=[
        "exact-plus-extra",
        "extra-plus-exact",
        "two-end-plus-third",
        "no-subset-ends-overclose",
        "every-fill-exceeds-open",
        "even-sizes-odd-target-impossible",
        "powers-of-two-exact-subset",
        "large-batch-bitset-reachable",
        "large-batch-bitset-unreachable",
        "large-target-21-fill-dfs-reachable",
        "large-target-21-fill-dfs-unreachable",
        "large-target-dfs-memoized-dead-state",
    ],
)
def test_same_time_closing_overclose_and_position_end_ambiguity(
    open_size: Decimal, close_sizes: tuple[Decimal, ...], expected_reason: str
) -> None:
    """Refuse same-time closing fills that exceed open size with the exact right reason.

    Given: An open long position and multiple same-time closing sells whose total exceeds
        what is open.
    When: Some subset equals the open size versus no subset ending the position (including
        provably impossible parity batches and >20-fill bitset batches).
    Then: Subset-ending batches fail with ``margin_fill_order_unproven`` regardless of
        storage order, while provably non-ending over-closes fail with
        ``margin_partial_close_unproven``.
    """
    trades: list[LeveragedTrade] = [
        LeveragedTrade("open", "XETH", "ZEUR", "buy", open_size, open_size * 100, Decimal("0.01"))
    ]
    postings: list[VenueLedgerEntryRecord] = [
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))
    ]
    for idx, size in enumerate(close_sizes):
        refid = f"c-{idx}"
        trades.append(
            LeveragedTrade(refid, "XETH", "ZEUR", "sell", size, size * 100, Decimal("0.01"))
        )
        postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    req = RoundTripRequest(trades=trades, postings=postings, decimals=_DECIMALS)
    assert evaluate_round_trips(req) == RoundTripResult(expected_reason, False, {})


def test_closing_cannot_use_later_opening_price_and_fee_diff_keeps_posted_results() -> None:
    """Enforce chronological opening-price bounds and preserve fee-difference reporting.

    Given: An interleaved long position where an early partial close posts a result that
        would only fit a later opening price, and a valid multi-fill position whose opening
        fee differs from the fill.
    When: Evaluated by ``evaluate_round_trips``.
    Then: The premature-price result is refused with ``margin_partial_close_unproven``,
        while the valid multi-fill position with a fee mismatch returns ``agrees=False``
        and preserves the posted closing results in its movements.
    """
    bad_steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal("0.5"), Decimal(60), Decimal("0.01"), "ZEUR"),
        ("3", "buy", Decimal(1), Decimal(200), Decimal("0.01"), "ZEUR"),
        ("4", "sell", Decimal("1.5"), Decimal(260), Decimal("0.01"), "ZEUR"),
    ]
    bad_req = _build_multi_request(
        bad_steps, {"f-1": Decimal("-40.0000"), "f-3": Decimal("60.0000")}
    )
    assert evaluate_round_trips(bad_req) == RoundTripResult(
        "margin_partial_close_unproven", False, {}
    )

    good_steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("2", "buy", Decimal(1), Decimal(110), Decimal("0.01"), "ZEUR"),
        ("3", "sell", Decimal(2), Decimal(220), Decimal("0.02"), "ZEUR"),
    ]
    fee_diff_req = _build_multi_request(good_steps, {"f-2": Decimal("10.0000")})
    altered = [
        replace(row, fee_text="0.0150") if row.refid == "f-0" else row
        for row in fee_diff_req.postings
    ]
    outcome = evaluate_round_trips(replace(fee_diff_req, postings=altered))
    assert outcome == RoundTripResult(None, False, {"ZEUR": Decimal("9.9600")})


def test_cancelling_wrong_closing_results_stay_refused() -> None:
    """Refuse closing results whose sum matches overall P&L but whose legs are out of bounds.

    Given: A long opened at 100 and 110 (1 ETH each) and closed at 110 and 130 (1 ETH each),
        where exact FIFO results are 10 and 20 (sum 30).
    When: The ledger posts 100 and -70 (also summing to 30).
    Then: Evaluation refuses with ``margin_partial_close_unproven``.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("2", "buy", Decimal(1), Decimal(110), Decimal("0.01"), "ZEUR"),
        ("3", "sell", Decimal(1), Decimal(110), Decimal("0.01"), "ZEUR"),
        ("4", "sell", Decimal(1), Decimal(130), Decimal("0.01"), "ZEUR"),
    ]
    exact = _build_multi_request(steps, {"f-2": Decimal("10.0000"), "f-3": Decimal("20.0000")})
    assert evaluate_round_trips(exact) == RoundTripResult(None, True, {"ZEUR": Decimal("29.9600")})
    cancelling = _build_multi_request(
        steps, {"f-2": Decimal("100.0000"), "f-3": Decimal("-70.0000")}
    )
    assert evaluate_round_trips(cancelling) == RoundTripResult(
        "margin_partial_close_unproven", False, {}
    )


def _random_position_steps(
    rng: random.Random,
) -> list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]]:
    """Generate one valid random multi-fill closed position with 2..6 fills."""
    open_side: Literal["buy", "sell"] = rng.choice(["buy", "sell"])
    close_side: Literal["buy", "sell"] = "sell" if open_side == "buy" else "buy"
    n_opens = rng.randint(1, 3)
    n_closes = rng.randint(1, 3)
    if n_opens == 1 and n_closes == 1:
        n_closes = 2
    open_sizes = [Decimal(rng.randint(n_closes, 50)) / Decimal(10) for _ in range(n_opens)]
    total_size = sum(open_sizes, Decimal(0))
    close_sizes: list[Decimal] = []
    remaining = total_size
    for idx in range(n_closes - 1):
        max_tenths = int(remaining * 10) - (n_closes - 1 - idx)
        take = Decimal(rng.randint(1, max(1, max_tenths))) / Decimal(10)
        close_sizes.append(take)
        remaining -= take
    close_sizes.append(remaining)

    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = []
    open_idx = 0
    close_idx = 0
    currently_open = Decimal(0)
    t = 1
    while open_idx < n_opens or close_idx < n_closes:
        can_open = open_idx < n_opens
        can_close = close_idx < n_closes and (
            (close_idx < n_closes - 1 and currently_open > close_sizes[close_idx])
            or (
                close_idx == n_closes - 1
                and not can_open
                and currently_open == close_sizes[close_idx]
            )
        )
        choose_open = can_open and (not can_close or rng.random() < 0.5)
        if choose_open:
            size = open_sizes[open_idx]
            open_idx += 1
            currently_open += size
            side = open_side
        else:
            size = close_sizes[close_idx]
            close_idx += 1
            currently_open -= size
            side = close_side
        price = Decimal(rng.randint(9000, 12000)) / Decimal(100)
        cost = (size * price).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP)
        fee = (cost * Decimal("0.0026")).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP)
        asset = "ZEUR"
        steps.append((str(t), side, size, cost, fee, asset))
        t += 1
    return steps


def _assert_per_closing_bound_rejected(
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]],
    fifo_results: dict[str, Decimal],
    closing_ids: list[str],
    unit: Decimal,
) -> None:
    """Shift the first closing result 1 unit past its price bound with an offsetting shift."""
    open_side = steps[0][1]
    first_id, last_id = closing_ids[0], closing_ids[-1]
    min_price: Decimal | None = None
    max_price: Decimal | None = None
    first_step: tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str] | None = None
    fills_before = 0
    for idx, step in enumerate(steps):
        fills_before += 1
        if step[1] == open_side:
            price = step[3] / step[2]
            min_price = price if min_price is None else min(min_price, price)
            max_price = price if max_price is None else max(max_price, price)
        elif f"f-{idx}" == first_id:
            first_step = step
            break
    assert first_step is not None and min_price is not None and max_price is not None
    high = (
        first_step[3] - min_price * first_step[2]
        if open_side == "buy"
        else max_price * first_step[2] - first_step[3]
    )
    per_limit = unit / 2 + fills_before * Decimal("0.00001")
    shifted_first = (high + per_limit).quantize(unit, rounding=ROUND_HALF_UP) + unit
    if shifted_first <= high + per_limit:
        shifted_first += unit
    delta = shifted_first - fifo_results[first_id]
    bound_bad = {
        **fifo_results,
        first_id: shifted_first,
        last_id: fifo_results[last_id] - delta,
    }
    assert evaluate_round_trips(_build_multi_request(steps, bound_bad)) == RoundTripResult(
        "margin_partial_close_unproven", False, {}
    )


def test_three_hundred_random_positions_agree_and_reject_one_unit_beyond_limits() -> None:
    """Verify FIFO and average cost agree across 300 random positions while excess never agrees.

    Given: 300 seeded random multi-fill closed positions (long and short, split openings
        and partial/interleaved closes).
    When: Evaluated with exact FIFO and average-cost postings, and then perturbed by one
        posting unit beyond the allowed sum tolerance (or one unit on any single-closing
        position) as well as one unit beyond a closing row's price bound.
    Then: Both FIFO and average cost agree on every position, and every over-limit
        perturbation is refused (never ``agrees=True``).
    """
    rng = random.Random(1251)
    unit = Decimal("0.0001")
    for _ in range(300):
        steps = _random_position_steps(rng)
        for method in ("fifo", "average"):
            results = _simulate_results(steps, method=method)
            req = _build_multi_request(steps, results)
            ok = evaluate_round_trips(req)
            assert ok.reason is None and ok.agrees is True

        fifo_results = _simulate_results(steps, method="fifo")
        closing_ids = list(fifo_results)
        open_side = steps[0][1]
        open_cost = sum((s[3] for s in steps if s[1] == open_side), Decimal(0))
        close_cost = sum((s[3] for s in steps if s[1] != open_side), Decimal(0))
        total_expected = close_cost - open_cost if open_side == "buy" else open_cost - close_cost
        sum_allowance = len(closing_ids) * (unit / 2)
        target_id = closing_ids[-1]
        other_sum = sum((v for k, v in fifo_results.items() if k != target_id), Decimal(0))
        sign = Decimal(1) if rng.random() < 0.5 else Decimal(-1)
        exact_boundary = total_expected + sign * sum_allowance - other_sum
        over_by_one = exact_boundary.quantize(unit, rounding=ROUND_HALF_UP) + sign * unit
        if abs((other_sum + over_by_one) - total_expected) <= sum_allowance:
            over_by_one += sign * unit
        perturbed = {**fifo_results, target_id: over_by_one}
        bad = evaluate_round_trips(_build_multi_request(steps, perturbed))
        expected_refusal = (
            "margin_partial_close_unproven"
            if len(closing_ids) > 1
            else "margin_split_opening_unproven"
        )
        assert bad == RoundTripResult(expected_refusal, False, {})
        if len(closing_ids) == 1:
            away = Decimal(1) if fifo_results[target_id] >= total_expected else Decimal(-1)
            one_unit = {target_id: fifo_results[target_id] + away * unit}
            assert evaluate_round_trips(_build_multi_request(steps, one_unit)) == RoundTripResult(
                "margin_split_opening_unproven", False, {}
            )
        else:
            _assert_per_closing_bound_rejected(steps, fifo_results, closing_ids, unit)


def test_repeating_opening_price_boundary_exact_rational_agreement() -> None:
    """Avoid rounding drift on repeating opening prices at the exact per-closing bound.

    Given: Two openings of 3 units for 1 EUR each (exact price 1/3) and two closings of 3
        units for 1.00008 EUR and 0.99992 EUR posting 0.0000 EUR (sitting at the exact
        0.00005 + 3 * 0.00001 = 0.00008 allowance boundary).
    When: Evaluated by ``evaluate_round_trips``.
    Then: Exact rational comparison accepts the position with zero P&L net of fees.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(3), Decimal(1), Decimal("0.01"), "ZEUR"),
        ("2", "buy", Decimal(3), Decimal(1), Decimal("0.01"), "ZEUR"),
        ("3", "sell", Decimal(3), Decimal("1.00008"), Decimal("0.01"), "ZEUR"),
        ("4", "sell", Decimal(3), Decimal("0.99992"), Decimal("0.01"), "ZEUR"),
    ]
    req = _build_multi_request(steps, {"f-2": Decimal("0.0000"), "f-3": Decimal("0.0000")})
    assert evaluate_round_trips(req) == RoundTripResult(None, True, {"ZEUR": Decimal("-0.0400")})


def test_same_time_refusal_reason_is_independent_of_storage_order() -> None:
    """Return the same refusal reason regardless of trade/posting storage order at one time.

    Given: Two same-time opening buys at t=1 in EURC where one lacks a conversion
        (``margin_conversion_unproven``) and the other has an excessive EUR debit
        (``margin_conversion_rate_unproven``), closed at t=2.
    When: Evaluated in forward and reversed trade/posting storage orders.
    Then: Both storage orders return the exact same refusal reason.
    """
    trades = (
        LeveragedTrade("a", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01")),
        LeveragedTrade("b", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01")),
        LeveragedTrade("c", "XETH", "ZEUR", "sell", Decimal(2), Decimal(200), Decimal("0.02")),
    )
    postings = (
        _posting("a", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("b", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("b", "1", "collateralconversion", "EURC", ("0.010000", "0.000000")),
        _posting("b", "1", "collateralconversion", "ZEUR", ("-0.0200", "0.0000")),
        _posting("c", "2", "margin", "ZEUR", ("0.0000", "0.0200")),
    )
    forward = RoundTripRequest(trades=trades, postings=postings, decimals=_DECIMALS)
    backward = RoundTripRequest(
        trades=tuple(reversed(trades)),
        postings=tuple(reversed(postings)),
        decimals=_DECIMALS,
    )
    expected = RoundTripResult("margin_conversion_unproven", False, {})
    assert evaluate_round_trips(forward) == expected
    assert evaluate_round_trips(backward) == expected


def test_single_fill_failure_precedence_matches_1290_ledger_time_order() -> None:
    """Preserve #1290 ledger-time precedence for flat single-open/single-close trips.

    Given: An opening at t=1 with an EURC fee lacking a conversion and a closing at t=2
        booked in an unsupported asset (ZUSD).
    When: Evaluated by ``evaluate_round_trips``.
    Then: The earlier opening failure (``margin_conversion_unproven``) wins over the later
        closing asset failure (``unsupported_result_asset``), matching #1290.
    """
    rows = (_EURC_ENTRY, replace(_EXIT, asset="ZUSD"))
    assert evaluate_round_trips(replace(_TRIP, postings=rows)) == RoundTripResult(
        "margin_conversion_unproven", False, {}
    )


def test_multi_fill_eurc_closing_result_and_mixed_eur_eurc_sum() -> None:
    """Accept EURC closing results (including loss conversion) alongside EUR closings.

    Given: A long opened in two legs (1 ETH @ 100 EUR, 1 ETH @ 120 EUR) and closed in two
        legs: a gain in ZEUR (1 ETH @ 115 EUR, result +15.0000 ZEUR) and a loss in EURC
        (1 ETH @ 110 EUR, result -10.000000 EURC, fee 0.020000 EURC, paid by EUR
        collateral conversion of 10.0200 ZEUR).
    When: Evaluated by ``evaluate_round_trips``.
    Then: Euros and EURC count 1:1 in the total result check (+5 = 225 - 220), EURC nets
        to zero, and ZEUR reflects all fees and the converted EURC loss.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("2", "buy", Decimal(1), Decimal(120), Decimal("0.01"), "ZEUR"),
        ("3", "sell", Decimal(1), Decimal(115), Decimal("0.01"), "ZEUR"),
        ("4", "sell", Decimal(1), Decimal(110), Decimal("0.02"), "EURC"),
    ]
    results = {"f-2": Decimal("15.0000"), "f-3": Decimal("-10.000000")}
    req = _build_multi_request(steps, results)
    assert evaluate_round_trips(req) == RoundTripResult(
        None,
        True,
        {"ZEUR": Decimal("15.0000") - Decimal("0.0300") - Decimal("10.0200"), "EURC": Decimal(0)},
    )


def test_same_time_closing_batch_enforces_successive_fill_count_bounds() -> None:
    """Require an ordering of same-time closings that satisfies per-fill allowances.

    Given: A long of 2 ETH for 4000 EUR followed by two same-time sells of 1 ETH each.
    When: Both sells need 0.00008 allowance (only one slot can be the 3rd fill; the 2nd
        fill only allows 0.00007), versus one needing 0.00007 and the other 0.00008.
    Then: The infeasible pair refuses with ``margin_partial_close_unproven``, while the
        feasible pair agrees in both storage orders.
    """
    infeasible_steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(2), Decimal(4000), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal(1), Decimal("2000.00008"), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal(1), Decimal("1999.99992"), Decimal("0.01"), "ZEUR"),
    ]
    infeasible = _build_multi_request(
        infeasible_steps, {"f-1": Decimal("0.0000"), "f-2": Decimal("0.0000")}
    )
    assert evaluate_round_trips(infeasible) == RoundTripResult(
        "margin_partial_close_unproven", False, {}
    )

    feasible_steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(2), Decimal(4000), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal(1), Decimal("2000.00008"), Decimal("0.01"), "ZEUR"),
        ("2", "sell", Decimal(1), Decimal("1999.99993"), Decimal("0.01"), "ZEUR"),
    ]
    feasible = _build_multi_request(
        feasible_steps, {"f-1": Decimal("0.0000"), "f-2": Decimal("0.0000")}
    )
    reversed_feasible = RoundTripRequest(
        trades=tuple(reversed(feasible.trades)),
        postings=tuple(reversed(feasible.postings)),
        decimals=_DECIMALS,
    )
    expected = RoundTripResult(None, True, {"ZEUR": Decimal("-0.0300")})
    assert evaluate_round_trips(feasible) == expected
    assert evaluate_round_trips(reversed_feasible) == expected


def test_single_fill_conversion_row_validation_order_matches_1290() -> None:
    """Preserve #1290 conversion-row evaluation order on flat single-open/single-close trips.

    Given: A flat 1-open/1-close trip whose EURC opening conversion lists a third-asset
        debit (ZUSD) before a ZEUR debit, while ZEUR decimals are omitted.
    When: Evaluated by ``evaluate_round_trips``.
    Then: The earlier ZUSD debit fails with ``margin_third_asset_conversion_unproven``
        before ZEUR's missing posting rule is checked, matching #1290.
    """
    zusd_debit = _posting("open", "1", "collateralconversion", "ZUSD", ("-0.01", "0"))
    zeur_debit = _posting("open", "1", "collateralconversion", "ZEUR", ("-0.0100", "0"))
    req = RoundTripRequest(
        trades=(_OPEN, _CLOSE),
        postings=(_EURC_ENTRY, _CREDIT, zusd_debit, zeur_debit, _EXIT),
        decimals={"EURC": 6, "XETH": 10},
    )
    assert evaluate_round_trips(req) == RoundTripResult(
        "margin_third_asset_conversion_unproven", False, {}
    )


def test_subset_search_handles_deep_multiplicity_and_modular_obstruction_without_recursion() -> (
    None
):
    """Solve 1,100-fill and 63-fill modular-obstruction over-closes iteratively in constant time.

    Given: (1) Open 1,100 with 1,100 same-time closes of 1 plus one close of 1.00000001,
        (2) the 63-fill mod-4 obstruction batch (30 x 4*(K+2^i), 32 x 4*K, 1 x 1 vs
        124*K + 2 in 1e-8 units), and (3) a direct bounded-memo call with ``memo_limit=1``.
    When: Evaluated via ``evaluate_round_trips`` and ``_subset_search``.
    Then: Case (1) returns ``margin_fill_order_unproven`` without hitting Python's recursion
        limit, case (2) returns ``margin_partial_close_unproven`` via GCD-breaker pruning,
        and case (3) respects the bounded memo cap.
    """
    deep_trades: list[LeveragedTrade] = [
        LeveragedTrade(
            "open", "XETH", "ZEUR", "buy", Decimal(1100), Decimal(110000), Decimal("0.01")
        )
    ]
    deep_postings: list[VenueLedgerEntryRecord] = [
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))
    ]
    for idx in range(1100):
        refid = f"c-{idx}"
        deep_trades.append(
            LeveragedTrade(refid, "XETH", "ZEUR", "sell", Decimal(1), Decimal(100), Decimal("0.01"))
        )
        deep_postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    deep_trades.append(
        LeveragedTrade(
            "c-extra", "XETH", "ZEUR", "sell", Decimal("1.00000001"), Decimal(100), Decimal("0.01")
        )
    )
    deep_postings.append(_posting("c-extra", "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=deep_trades, postings=deep_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_fill_order_unproven", False, {})

    unit8 = Decimal("0.00000001")
    k_val = 2**30
    mod_open = Decimal(124 * k_val + 2) * unit8
    mod_sizes = [
        *[Decimal(4 * (k_val + 2**i)) * unit8 for i in range(30)],
        *[Decimal(4 * k_val) * unit8 for _ in range(32)],
        unit8,
    ]
    mod_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", mod_open, Decimal(100), Decimal("0.01"))
    ]
    mod_postings = [_posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))]
    for idx, size in enumerate(mod_sizes):
        refid = f"m-{idx}"
        mod_trades.append(
            LeveragedTrade(refid, "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
        )
        mod_postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=mod_trades, postings=mod_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    assert (
        _subset_search(
            [100001, 100003, 100007, 100019, 100043, 100069, 100109, 100153, 100207, 100267],
            300101,
            memo_limit=1,
        )
        == "absent"
    )


def test_single_fill_tied_cross_market_precedence_preserves_request_order() -> None:
    """Preserve #1290 input-order tie-breaking for single-fill markets at one ledger time.

    Given: An XRP/EUR trade with an unsupported ZUSD margin row and an ETH/EUR trade with
        an EURC fee lacking a conversion, both opening at t=1 and closing at t=2.
    When: XRP/EUR appears before ETH/EUR in ``request.trades``, and then in reversed order.
    Then: The earlier trade in ``request.trades`` determines the refusal reason, matching
        #1290's stable sort on ledger time.
    """
    xrp_open = LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01"))
    xrp_close = LeveragedTrade(
        "x-c", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(6), Decimal("0.01")
    )
    eth_open = LeveragedTrade(
        "e-o", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01")
    )
    eth_close = LeveragedTrade(
        "e-c", "XETH", "ZEUR", "sell", Decimal(1), Decimal(101), Decimal("0.01")
    )
    postings = (
        _posting("x-o", "1", "margin", "ZUSD", ("0.0000", "0.0100")),
        _posting("x-c", "2", "margin", "ZEUR", ("1.0000", "0.0100")),
        _posting("e-o", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("e-c", "2", "margin", "ZEUR", ("1.0000", "0.0100")),
    )
    xrp_first = RoundTripRequest(
        trades=(xrp_open, eth_open, xrp_close, eth_close), postings=postings, decimals=_DECIMALS
    )
    eth_first = RoundTripRequest(
        trades=(eth_open, xrp_open, eth_close, xrp_close), postings=postings, decimals=_DECIMALS
    )
    assert evaluate_round_trips(xrp_first) == RoundTripResult("unsupported_result_asset", False, {})
    assert evaluate_round_trips(eth_first) == RoundTripResult(
        "margin_conversion_unproven", False, {}
    )


def test_two_odd_modular_obstruction_and_event_validation_order_match_1290() -> None:
    """Reject 64-fill two-odd mod-4 obstruction quickly and keep #1290 ``_event`` order.

    Given: (1) A 64-fill batch (30 x 4*(K+2^i), 32 x 4*K, 1_000_000_001, 1_200_000_001
        in 1e-8 units) against 124*K + 3 where two odd fills mask each other's GCD yet
        can only hit {0, 1, 2} mod 4, and (2) ``z-open`` (non-empty subtype) followed by
        ``a-close`` (duplicate margin rows).
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_partial_close_unproven`` via the modular precheck, and
        case (2) validates ``z-open`` first (``unsupported_posting``), matching #1290.
    """
    unit8 = Decimal("0.00000001")
    k_val = 2**30
    open_size = Decimal(124 * k_val + 3) * unit8
    close_sizes = [
        *[Decimal(4 * (k_val + 2**i)) * unit8 for i in range(30)],
        *[Decimal(4 * k_val) * unit8 for _ in range(32)],
        Decimal(1_000_000_001) * unit8,
        Decimal(1_200_000_001) * unit8,
    ]
    trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", open_size, Decimal(100), Decimal("0.01"))
    ]
    postings = [_posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))]
    for idx, size in enumerate(close_sizes):
        refid = f"o-{idx}"
        trades.append(
            LeveragedTrade(refid, "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
        )
        postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=trades, postings=postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    z_open = replace(_OPEN, refid="z-open")
    a_close = replace(_CLOSE, refid="a-close")
    bad_rows = (
        replace(_ENTRY, refid="z-open", subtype="margin"),
        replace(_EXIT, refid="a-close", venue_ledger_id="a1"),
        replace(_EXIT, refid="a-close", venue_ledger_id="a2"),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=(z_open, a_close), postings=bad_rows, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(trades=(a_close, z_open), postings=bad_rows, decimals=_DECIMALS)
    ) == RoundTripResult("ambiguous_trade_legs", False, {})


def test_dynamic_mod7_step_cap_nonzero_opening_and_same_time_batch_membership() -> None:
    """Verify dynamic GCD moduli, step-limit fail-closed, multi-fill opening results, and batch order.

    Given: (1) A 64-fill mod-7 obstruction batch (30 x 7*(K+2^i), 32 x 7*K, two mod-7
        breakers) plus a direct ``step_limit=1`` fail-closed check; (2) a multi-fill position
        with a spurious +1.0000 opening result; and (3) two same-market same-time buys at t=1
        with competing membership errors (duplicate margin vs non-empty subtype).
    When: Evaluated via ``evaluate_round_trips`` (in both orders for case 3) and
        ``_subset_search``.
    Then: Mod-7 rejects quickly with ``margin_partial_close_unproven``, ``step_limit=1``
        fails closed to True, nonzero opening results refuse with
        ``margin_split_opening_unproven`` / ``margin_partial_close_unproven``, and same-time
        batch membership returns ``ambiguous_trade_legs`` in both storage orders.
    """
    unit8 = Decimal("0.00000001")
    k_val = 1_080_000_000
    mod7_open = Decimal(31 * k_val * 7 + 43_201) * unit8
    mod7_sizes = [
        *[Decimal(7 * (k_val + 2**i)) * unit8 for i in range(30)],
        *[Decimal(7 * k_val) * unit8 for _ in range(32)],
        Decimal(1_008_000_001) * unit8,
        Decimal(1_209_600_001) * unit8,
    ]
    mod7_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", mod7_open, Decimal(100), Decimal("0.01"))
    ]
    mod7_postings = [_posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))]
    for idx, size in enumerate(mod7_sizes):
        refid = f"s-{idx}"
        mod7_trades.append(
            LeveragedTrade(refid, "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
        )
        mod7_postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=mod7_trades, postings=mod7_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})
    assert (
        _subset_search(
            [100001, 100003, 100007, 100019, 100043, 100069, 100109, 100153, 100207, 100267],
            300101,
            step_limit=1,
            mitm_limit=1,
        )
        == "exhausted"
    )

    split_steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("2", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("3", "sell", Decimal(2), Decimal(200), Decimal("0.02"), "ZEUR"),
    ]
    split_req = _build_multi_request(split_steps, {"f-2": Decimal("0.0000")})
    spurious_open = [
        replace(row, amount_text="1.0000") if row.refid == "f-0" else row
        for row in split_req.postings
    ]
    assert evaluate_round_trips(replace(split_req, postings=spurious_open)) == RoundTripResult(
        "margin_split_opening_unproven", False, {}
    )
    cancelling_opens = [
        (
            replace(row, amount_text="1.0000")
            if row.refid == "f-0"
            else (replace(row, amount_text="-1.0000") if row.refid == "f-1" else row)
        )
        for row in split_req.postings
    ]
    assert evaluate_round_trips(replace(split_req, postings=cancelling_opens)) == RoundTripResult(
        "margin_split_opening_unproven", False, {}
    )

    t_a = LeveragedTrade("a", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01"))
    t_b = LeveragedTrade("b", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01"))
    t_c = LeveragedTrade("c", "XETH", "ZEUR", "sell", Decimal(2), Decimal(200), Decimal("0.02"))
    batch_rows = (
        replace(_ENTRY, refid="a", venue_ledger_id="a1"),
        replace(_ENTRY, refid="a", venue_ledger_id="a2"),
        replace(_ENTRY, refid="b", subtype="margin"),
        replace(_EXIT, refid="c"),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=(t_a, t_b, t_c), postings=batch_rows, decimals=_DECIMALS)
    ) == RoundTripResult("ambiguous_trade_legs", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(trades=(t_b, t_a, t_c), postings=batch_rows, decimals=_DECIMALS)
    ) == RoundTripResult("ambiguous_trade_legs", False, {})


def test_margin_time_batch_key_singleton_precedence_and_unbounded_modulus(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify margin-time batch keying, #1290 residual precedence, and large-modulus pruning.

    Given: (1) Two ETH buys at t=1 where buy A has a misaligned conversion at t=2 and buy B
        has two margin rows at t=1; (2) Buy 3 ETH (EURC fee without conversion) followed by
        Sell 2.99999 ETH (plus 1-open/2-partial-close unclosed control); and (3) Codex's
        Q = 257 * 14,400 mod-257 40-fill batch, ``_reachable_mod`` subgroup/cap edges, and
        an end-to-end exhausted search budget.
    When: Evaluated in forward and reversed orders and with ``_SUBSET_STEP_LIMIT`` patched to 1.
    Then: Case (1) returns ``unsupported_posting`` in both orders; case (2) preserves #1290
        ``margin_conversion_unproven`` before the size residual (and 1-open/2-partial-close
        stays ``margin_position_open``); case (3) rejects mod-257 with
        ``margin_partial_close_unproven`` and fails closed to ``margin_fill_order_unproven``
        when search steps are exhausted.
    """
    t_a = LeveragedTrade("a", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01"))
    t_b = LeveragedTrade("b", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01"))
    t_c = LeveragedTrade("c", "XETH", "ZEUR", "sell", Decimal(2), Decimal(200), Decimal("0.02"))
    misaligned_rows = (
        replace(_ENTRY, refid="a"),
        _posting("a", "2", "collateralconversion", "ZEUR", ("-0.0100", "0")),
        replace(_ENTRY, refid="b", venue_ledger_id="b1"),
        replace(_ENTRY, refid="b", venue_ledger_id="b2"),
        replace(_EXIT, refid="c"),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=(t_a, t_b, t_c), postings=misaligned_rows, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(trades=(t_b, t_a, t_c), postings=misaligned_rows, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})

    smaller = replace(_CLOSE, size=Decimal("2.99999"))
    assert evaluate_round_trips(
        RoundTripRequest(trades=(_OPEN, smaller), postings=(_EURC_ENTRY, _EXIT), decimals=_DECIMALS)
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, smaller),
            postings=(_ENTRY, replace(_EXIT, asset="XETH")),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_result_asset", False, {})
    larger = replace(_CLOSE, size=Decimal("3.1"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, larger),
            postings=(_ENTRY, replace(_EXIT, asset="XETH")),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_result_asset", False, {})

    mixed_b = LeveragedTrade("mb", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01"))
    mixed_s = LeveragedTrade(
        "ms", "XETH", "ZEUR", "sell", Decimal(1), Decimal(100), Decimal("0.01")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, mixed_b, mixed_s),
            postings=(
                _EURC_ENTRY,
                _posting("mb", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("ms", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_fill_order_unproven", False, {})

    open3 = LeveragedTrade("o3", "XETH", "ZEUR", "buy", Decimal(3), Decimal(300), Decimal("0.01"))
    part1 = LeveragedTrade("p1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(100), Decimal("0.01"))
    part2 = LeveragedTrade("p2", "XETH", "ZEUR", "sell", Decimal(1), Decimal(100), Decimal("0.01"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(open3, part1, part2),
            postings=(
                _posting("o3", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("p1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("p2", "3", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_position_open", False, {})

    unit8 = Decimal("0.00000001")
    q_mod = 257 * 14_400
    k_val = 2**19
    open_q = Decimal(q_mod * (19 * k_val + 2**18) + 14_401) * unit8
    close_q = [
        *[Decimal(q_mod * (k_val + 2**i)) * unit8 for i in range(18)],
        *[Decimal(q_mod * k_val) * unit8 for _ in range(20)],
        Decimal(1) * unit8,
        Decimal(q_mod + 1) * unit8,
    ]
    q_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", open_q, Decimal(100), Decimal("0.01"))
    ]
    q_postings = [_posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))]
    for idx, size in enumerate(close_q):
        refid = f"q-{idx}"
        q_trades.append(
            LeveragedTrade(refid, "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
        )
        q_postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=q_trades, postings=q_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    m_diff = 14_400
    k_aff = 2**20
    aff_open = Decimal(20 * m_diff * k_aff + 100) * unit8
    aff_closes = [
        *[Decimal(m_diff * (k_aff - 1) + 1) * unit8 for _ in range(21)],
        *[Decimal(m_diff * k_aff + 1) * unit8 for _ in range(21)],
        *[Decimal(m_diff * (k_aff + 2**i) + 1) * unit8 for i in range(18)],
    ]
    aff_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", aff_open, Decimal(100), Decimal("0.01"))
    ]
    aff_postings = [_posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100"))]
    for idx, size in enumerate(aff_closes):
        refid = f"a-{idx}"
        aff_trades.append(
            LeveragedTrade(refid, "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
        )
        aff_postings.append(_posting(refid, "2", "margin", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=aff_trades, postings=aff_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    monkeypatch.setattr(margin_round_trips, "_MITM_HALF_LIMIT", 1)
    monkeypatch.setattr(margin_round_trips, "_SUBSET_STEP_LIMIT", 1)
    cap_sizes = (
        "1.00001",
        "1.00003",
        "1.00007",
        "1.00019",
        "1.00043",
        "1.00069",
        "1.00109",
        "1.00153",
        "1.00207",
        "1.00267",
    )
    cap_trades = (
        LeveragedTrade(
            "open", "XXRP", "ZEUR", "buy", Decimal("3.00101"), Decimal(100), Decimal("0.01")
        ),
        *[
            LeveragedTrade(
                f"c-{i}",
                "XXRP",
                "ZEUR",
                "sell",
                Decimal(size),
                Decimal(10),
                Decimal("0.01"),
            )
            for i, size in enumerate(cap_sizes)
        ],
    )
    cap_postings = (
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        *[
            _posting(f"c-{i}", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
            for i in range(len(cap_sizes))
        ],
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=cap_trades, postings=cap_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_fill_order_unproven", False, {})


def test_proven_position_end_precedence_and_storage_independent_batch_tie_break() -> None:
    """Proven same-time ends precede earlier settlement and multi-fill tie-breaks ignore order.

    Given: An opening with a missing EURC conversion followed by a same-time sell pair that
        contains an exact close, and a same-time competing multi-fill over-close alongside a
        singleton invalid-asset close in both storage orders.
    When: ``evaluate_round_trips`` checks each request.
    Then: The proven position end returns ``margin_fill_order_unproven`` ahead of the earlier
        opening conversion failure, and the competing same-time refusal stays invariant across
        storage permutations.
    """
    open2 = LeveragedTrade("open", "XETH", "ZEUR", "buy", Decimal(2), Decimal(100), Decimal("0.02"))
    end_s2 = LeveragedTrade("s2", "XETH", "ZEUR", "sell", Decimal(2), Decimal(100), Decimal("0.01"))
    end_s1 = LeveragedTrade("s1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(open2, end_s2, end_s1),
            postings=(
                _EURC_ENTRY,
                _posting("s2", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("s1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_fill_order_unproven", False, {})

    xrp_open = LeveragedTrade("xo", "XXRP", "ZEUR", "buy", Decimal(1), Decimal(10), Decimal("0.01"))
    xrp_close = LeveragedTrade(
        "xc", "XXRP", "ZEUR", "sell", Decimal(1), Decimal(11), Decimal("0.01")
    )
    eth_e1 = LeveragedTrade("e1", "XETH", "ZEUR", "sell", Decimal(2), Decimal(70), Decimal("0.01"))
    eth_e2 = LeveragedTrade("e2", "XETH", "ZEUR", "sell", Decimal(2), Decimal(70), Decimal("0.01"))
    t2_postings = (
        _ENTRY,
        _posting("xo", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e2", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("xc", "2", "margin", "ZUSD", ("1.0000", "0.0100")),
    )
    for t2_order in ((eth_e1, xrp_close, eth_e2), (xrp_close, eth_e2, eth_e1)):
        assert evaluate_round_trips(
            RoundTripRequest(
                trades=(_OPEN, xrp_open, *t2_order),
                postings=t2_postings,
                decimals=_DECIMALS,
            )
        ) == RoundTripResult("unsupported_result_asset", False, {})


def test_affine_and_meet_in_the_middle_exact_subset_sum_at_default_budget() -> None:
    """Affine reduction and grouped meet-in-the-middle prove hard over-closes at default limits.

    Given: The ``B + 14400 * 3^i`` batch shape that defeats raw DFS at 200,000 steps, a
        meet-in-the-middle family with distinct counts, and direct helper edge cases.
    When: ``evaluate_round_trips`` and ``_subset_search`` run at the default budget.
    Then: Provable over-closes return ``margin_partial_close_unproven`` and every helper branch
        classifies found, absent, and fallback cases accurately.
    """
    unit8 = Decimal("0.00000001")
    m_pow3 = 14_400
    base_pow3 = m_pow3 * (3**19) + 1
    pow3_open = Decimal(20 * base_pow3 + 2 * m_pow3 * (3**17)) * unit8
    pow3_closes = [
        *[Decimal(base_pow3) * unit8 for _ in range(21)],
        *[Decimal(base_pow3 + m_pow3 * (3**i)) * unit8 for i in range(19)],
    ]
    pow3_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", pow3_open, Decimal(100), Decimal("0.01")),
        *[
            LeveragedTrade(f"p3-{i}", "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
            for i, size in enumerate(pow3_closes)
        ],
    ]
    pow3_postings = [
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        *[
            _posting(f"p3-{i}", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
            for i in range(len(pow3_closes))
        ],
    ]
    assert evaluate_round_trips(
        RoundTripRequest(trades=pow3_trades, postings=pow3_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    mitm_values = (
        12_000,
        12_000,
        12_000,
        12_000,
        12_001,
        12_005,
        12_017,
        12_053,
        12_161,
        12_485,
        25_003,
        37_007,
    )
    mitm_target = 72_017
    mitm_groups = _order_subset_groups(mitm_values)
    mitm_bounds = _count_bounds(mitm_groups, mitm_target)
    assert _passes_modular_checks(mitm_groups, mitm_target, mitm_bounds) is True
    assert _affine_reduce(mitm_groups, mitm_target, mitm_bounds) is None
    assert (
        _meet_in_the_middle(
            mitm_groups,
            mitm_target,
            margin_round_trips._MITM_HALF_LIMIT,
            margin_round_trips._SUBSET_STEP_LIMIT,
        )
        == "absent"
    )
    mitm_closes = [Decimal(value) * unit8 for value in mitm_values]
    mitm_open = Decimal(mitm_target) * unit8
    mitm_trades = [
        LeveragedTrade("open", "XXRP", "ZEUR", "buy", mitm_open, Decimal(100), Decimal("0.01")),
        *[
            LeveragedTrade(f"m-{i}", "XXRP", "ZEUR", "sell", size, Decimal(10), Decimal("0.01"))
            for i, size in enumerate(mitm_closes)
        ],
    ]
    mitm_postings = [
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        *[
            _posting(f"m-{i}", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
            for i in range(len(mitm_closes))
        ],
    ]
    assert evaluate_round_trips(
        RoundTripRequest(trades=mitm_trades, postings=mitm_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    assert _subset_search([1] * 16_000 + [2] * 16_000 + [3] * 16_000, 80_001) == "found"
    assert (
        _meet_in_the_middle([(301, 1_085), (300, 445), (100, 445)], 326_585, 65_536, 200_000)
        is None
    )
    assert _subset_search([301] * 1_085 + [300] * 445 + [100] * 445, 326_585) == "found"
    assert _expand_half_sums([(10, 1), (3, 1)], 5, 16, 16) == ({0, 3}, 1)
    assert _expand_half_sums([(2, 5)], 10, 16, 2) is None
    assert _reachable_mod([(32, 2)], 1, 64) is False
    assert _reachable_mod([(1 << i, 1) for i in range(14)], 100_000, 100_003) is True
    assert _subset_search([100_000, 100_001, 100_002], 250_000) == "absent"
    assert _subset_search([100_001, 100_001, 100_007], 200_002) == "found"
    assert _subset_search([100_000, 100_000, 100_000, 200_001, 200_003], 200_003) == "found"
    assert (
        _subset_search(
            [100_000, 100_000, 100_000, 100_004, 100_008, 100_012, 114_414, 114_416],
            300_014,
        )
        == "absent"
    )
    assert (
        _subset_search([100_000, 100_000, 100_000, 100_004, 100_008, 100_016], 300_012) == "found"
    )
    colliding = [100001, 100002, 100004, 100009, 100021, 100049, 100101, 100103, 100105, 100107]
    assert _subset_search(colliding, 400202, mitm_limit=1) == "absent"
    assert _subset_search(colliding, 400202, memo_limit=1, mitm_limit=1) == "absent"
    assert _subset_search([100_001, 100_002, 100_005, 100_011], 200_013, mitm_limit=1) == "found"
    assert _subset_search([100_001, 100_001, 200_003, 200_007], 400_010, mitm_limit=3) == "found"


def test_exhausted_search_validation_order_and_chronological_scaling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exhausted search defers to timeline, event validation ignores multi-fill order, closes scale.

    Given: A forced-limit over-close whose earlier opening misses its EURC conversion, competing
        invalid multi-fill and singleton event rows across storage permutations, and a position
        closed across 200 distinct timestamps.
    When: ``evaluate_round_trips`` evaluates each case.
    Then: Exhaustion defers behind the earlier opening conversion failure, multi-fill validation
        yields a permutation-invariant refusal while singletons retain request order, and the
        200-close round trip settles cleanly.
    """
    monkeypatch.setattr(margin_round_trips, "_MITM_HALF_LIMIT", 1)
    monkeypatch.setattr(margin_round_trips, "_SUBSET_STEP_LIMIT", 1)
    cap_sizes = (
        "1.00001",
        "1.00003",
        "1.00007",
        "1.00019",
        "1.00043",
        "1.00069",
        "1.00109",
        "1.00153",
        "1.00207",
        "1.00267",
    )
    cap_trades = (
        LeveragedTrade(
            "open", "XXRP", "ZEUR", "buy", Decimal("3.00101"), Decimal(100), Decimal("0.01")
        ),
        *[
            LeveragedTrade(
                f"c-{i}", "XXRP", "ZEUR", "sell", Decimal(size), Decimal(10), Decimal("0.01")
            )
            for i, size in enumerate(cap_sizes)
        ],
    )
    cap_postings = (
        _posting("open", "1", "margin", "EURC", ("0.000000", "0.010000")),
        *[
            _posting(f"c-{i}", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
            for i in range(len(cap_sizes))
        ],
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=cap_trades, postings=cap_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    split_cap_trades = (
        LeveragedTrade("o1", "XXRP", "ZEUR", "buy", Decimal("1.5"), Decimal(50), Decimal("0.01")),
        LeveragedTrade(
            "o2", "XXRP", "ZEUR", "buy", Decimal("1.50101"), Decimal(50), Decimal("0.01")
        ),
        *cap_trades[1:],
    )
    split_cap_postings = (
        _posting("o1", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("o2", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        *cap_postings[1:],
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=split_cap_trades, postings=split_cap_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    earlier_multi_trades = (
        LeveragedTrade("eo1", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("eo2", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("ec1", "XETH", "ZEUR", "sell", Decimal(2), Decimal(102), Decimal("0.01")),
        *cap_trades,
    )
    earlier_multi_postings = (
        _posting("eo1", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("eo2", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("ec1", "1.5", "margin", "ZEUR", ("2.0000", "0.0100")),
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        *cap_postings[1:],
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=earlier_multi_trades, postings=earlier_multi_postings, decimals=_DECIMALS
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    prior_close_trades = (
        LeveragedTrade(
            "open", "XXRP", "ZEUR", "buy", Decimal("4.00101"), Decimal(130), Decimal("0.01")
        ),
        LeveragedTrade("pc", "XXRP", "ZEUR", "sell", Decimal(1), Decimal(30), Decimal("0.01")),
        *cap_trades[1:],
    )
    prior_close_postings = (
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("pc", "1.5", "margin", "EURC", ("0.000000", "0.010000")),
        *cap_postings[1:],
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=prior_close_trades, postings=prior_close_postings, decimals=_DECIMALS
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    xrp_open4 = LeveragedTrade(
        "xo", "XXRP", "ZEUR", "buy", Decimal(4), Decimal(40), Decimal("0.01")
    )
    xrp_c1 = LeveragedTrade("xc1", "XXRP", "ZEUR", "sell", Decimal(1), Decimal(10), Decimal("0.01"))
    xrp_c2 = LeveragedTrade("xc2", "XXRP", "ZEUR", "sell", Decimal(1), Decimal(10), Decimal("0.01"))
    xrp_over = LeveragedTrade(
        "xc3", "XXRP", "ZEUR", "sell", Decimal(3), Decimal(30), Decimal("0.01")
    )
    eth_open1 = LeveragedTrade(
        "eo", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01")
    )
    eth_close1 = LeveragedTrade(
        "ec", "XETH", "ZEUR", "sell", Decimal(1), Decimal(51), Decimal("0.01")
    )
    tie_postings = (
        _posting("xo", "1", "margin", "XXRP", ("0.00000000", "0.01000000")),
        _posting("eo", "1", "margin", "EURC", ("0.000000", "0.010000")),
        _posting("xc1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("xc2", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("ec", "4", "margin", "ZEUR", ("1.0000", "0.0100")),
    )
    for perm in (
        (xrp_open4, eth_open1, xrp_c1, xrp_c2, eth_close1),
        (eth_open1, xrp_open4, xrp_c1, xrp_c2, eth_close1),
    ):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=tie_postings, decimals=_DECIMALS)
        ) == RoundTripResult("margin_conversion_unproven", False, {})
    over_tie_postings = (
        *tie_postings,
        _posting("xc3", "3", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    for perm in (
        (xrp_open4, eth_open1, xrp_c1, xrp_c2, xrp_over, eth_close1),
        (eth_open1, xrp_open4, xrp_c1, xrp_c2, xrp_over, eth_close1),
    ):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=over_tie_postings, decimals=_DECIMALS)
        ) == RoundTripResult("margin_conversion_unproven", False, {})

    eth_e1 = LeveragedTrade("e1", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01"))
    eth_e2 = LeveragedTrade("e2", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01"))
    xrp_x = LeveragedTrade("x1", "XXRP", "ZEUR", "buy", Decimal(1), Decimal(10), Decimal("0.01"))
    mixed_postings = (
        _posting("e1", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e1", "2", "collateralconversion", "ZEUR", ("-0.0100", "0.0000")),
        _posting("e2", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x1", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        replace(
            _posting("x1", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
            venue_ledger_id="x1:1:margin:ZEUR:2",
        ),
    )
    for perm in ((eth_e1, xrp_x, eth_e2), (xrp_x, eth_e2, eth_e1), (eth_e2, eth_e1, xrp_x)):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=mixed_postings, decimals=_DECIMALS)
        ) == RoundTripResult("ambiguous_trade_legs", False, {})

    xrp_x2 = LeveragedTrade("x2", "XXRP", "ZEUR", "buy", Decimal(1), Decimal(10), Decimal("0.01"))
    two_group_postings = (
        *mixed_postings,
        _posting("x2", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    for perm in ((eth_e1, eth_e2, xrp_x, xrp_x2), (xrp_x2, xrp_x, eth_e2, eth_e1)):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=two_group_postings, decimals=_DECIMALS)
        ) == RoundTripResult("unsupported_posting", False, {})

    conv_only_postings = (
        _posting("e1", "1", "collateralconversion", "ZEUR", ("-0.0100", "0.0000")),
        _posting("e2", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x1", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(eth_e1, xrp_x, eth_e2), postings=conv_only_postings, decimals=_DECIMALS
        )
    ) == RoundTripResult("ambiguous_trade_legs", False, {})

    many_count = 200
    many_trades = [
        LeveragedTrade(
            "open",
            "XETH",
            "ZEUR",
            "buy",
            Decimal(many_count),
            Decimal(many_count * 100),
            Decimal("1.00"),
        ),
        *[
            LeveragedTrade(
                f"cl-{i}", "XETH", "ZEUR", "sell", Decimal(1), Decimal(101), Decimal("0.01")
            )
            for i in range(many_count)
        ],
    ]
    many_postings = [
        _posting("open", "1", "margin", "ZEUR", ("0.0000", "1.0000")),
        *[
            _posting(f"cl-{i}", str(i + 2), "margin", "ZEUR", ("1.0000", "0.0100"))
            for i in range(many_count)
        ],
    ]
    assert evaluate_round_trips(
        RoundTripRequest(trades=many_trades, postings=many_postings, decimals=_DECIMALS)
    ) == RoundTripResult(None, True, {"ZEUR": Decimal("197.0000")})


def test_recorded_rollover_fixtures_t15_agrees_and_t16_stays_refused() -> None:
    """Accept recorded L30 rollover charge on T15, keep L31 XXBT fill & T16 SOL.F refused.

    Given: The recorded T15 trade with rollover L30 (ZEUR, 4h01m after opening, 0.01% fee)
        and historical XXBT margin row L31, plus recorded T16 with rollover L32 (SOL.F)
        from ``tests/fixtures/margin_ledger_slice1.json``.
    When: T15/L30 is evaluated with a valid ZEUR opening row and synthetic closing fill,
        T15/L30 is also evaluated with recorded L31 (XXBT) intact, and T16/L32 is evaluated
        with a synthetic ZEUR opening and close.
    Then: The recorded L30 rollover charge agrees and deducts 0.0473 ZEUR, retaining L31
        preserves ``unsupported_result_asset``, and T16/L32 refuses with
        ``margin_rollover_unproven``.
    """
    fixture = margin_ledger_contract()
    trades_by_alias = {item.alias: item for item in fixture.trades}
    rows_by_alias = {item.alias: item for item in fixture.ledgers}

    t15 = trades_by_alias["T15"]
    l30, l31 = rows_by_alias["L30"], rows_by_alias["L31"]
    t15_cost = (Decimal(t15.margin) * t15.leverage).quantize(
        Decimal("0.00001"), rounding=ROUND_HALF_UP
    )
    t15_open = LeveragedTrade(
        "T15", "XXBT", "ZEUR", t15.side, Decimal("0.5"), t15_cost, Decimal(t15.fee_value)
    )
    t15_close = LeveragedTrade(
        "T15-close", "XXBT", "ZEUR", "buy", Decimal("0.5"), t15_cost - Decimal(1), Decimal("0.50")
    )
    t15_open_time = _timestamp(l31.at)
    t15_roll_time = _timestamp(l30.at)
    t15_close_time = f"{Decimal(t15_roll_time) + Decimal(600):f}"
    l30_row = replace(
        _posting("T15", t15_roll_time, l30.type, l30.asset, (l30.amount, l30.fee)),
        venue_ledger_id=l30.alias,
        balance_text=l30.balance,
    )
    t15_close_row = _posting("T15-close", t15_close_time, "margin", "ZEUR", ("1.0000", "0.5000"))
    t15_req = RoundTripRequest(
        trades=(t15_open, t15_close),
        postings=(
            _posting("T15", t15_open_time, "margin", "ZEUR", ("0.0000", "1.2758")),
            l30_row,
            t15_close_row,
        ),
        decimals=_DECIMALS,
    )
    assert evaluate_round_trips(t15_req) == RoundTripResult(
        None,
        True,
        {"ZEUR": Decimal("1.0000") - Decimal("1.2758") - Decimal("0.0473") - Decimal("0.5000")},
    )
    l31_row = replace(
        _posting("T15", t15_open_time, l31.type, l31.asset, (l31.amount, l31.fee)),
        venue_ledger_id=l31.alias,
        balance_text=l31.balance,
    )
    assert evaluate_round_trips(
        replace(t15_req, postings=(l31_row, l30_row, t15_close_row))
    ) == RoundTripResult("unsupported_result_asset", False, {})

    t16 = trades_by_alias["T16"]
    l32 = rows_by_alias["L32"]
    t16_cost = (Decimal(t16.margin) * t16.leverage).quantize(
        Decimal("0.00001"), rounding=ROUND_HALF_UP
    )
    t16_open = LeveragedTrade(
        "T16", "SOL", "ZEUR", t16.side, Decimal(10), t16_cost, Decimal(t16.fee_value)
    )
    t16_close = LeveragedTrade(
        "T16-close", "SOL", "ZEUR", "sell", Decimal(10), t16_cost + Decimal(1), Decimal("0.50")
    )
    t16_open_time = _timestamp(t16.at)
    t16_roll_time = _timestamp(l32.at)
    t16_close_time = f"{Decimal(t16_roll_time) + Decimal(600):f}"
    t16_req = RoundTripRequest(
        trades=(t16_open, t16_close),
        postings=(
            _posting("T16", t16_open_time, "margin", "ZEUR", ("0.0000", "9.3411")),
            replace(
                _posting("T16", t16_roll_time, l32.type, l32.asset, (l32.amount, l32.fee)),
                venue_ledger_id=l32.alias,
                balance_text=l32.balance,
            ),
            _posting("T16-close", t16_close_time, "margin", "ZEUR", ("1.0000", "0.5000")),
        ),
        decimals={**_DECIMALS, "SOL": 10, "SOL.F": 10},
    )
    assert evaluate_round_trips(t16_req) == RoundTripResult("margin_rollover_unproven", False, {})


def test_rollover_schedule_exact_boundaries_and_same_time_as_close() -> None:
    """Accept k*4h rollovers up to the closing timestamp and refuse early or post-close charges.

    Given: A position opened at t=1 and closed at t=28801 (8 hours later).
    When: Two rollover charges arrive at t=14401 (4h) and t=28801 (8h, same timestamp as the
        closing fill), stored in reversed order, versus charges 1 microsecond early, on a
        closing fill, or 1 microsecond after close (even with a later position reopened).
    Then: The valid same-time-as-close schedule agrees and deducts both fees, while every
        timing or closing-fill violation refuses with ``margin_rollover_unproven``.
    """
    close_at_8h = replace(_EXIT, ledger_time_text="28801")
    r1 = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    r2 = _posting("open", "28801", "rollover", "ZEUR", ("0.0000", "0.0401"))
    ok = evaluate_round_trips(replace(_TRIP, postings=(r2, close_at_8h, r1, _ENTRY)))
    assert ok == RoundTripResult(None, True, {"ZEUR": Decimal("0.8899")})

    early_first = replace(r1, ledger_time_text="14400.999999")
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, early_first, close_at_8h))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    early_second = replace(r2, ledger_time_text="28800.999999")
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, r1, early_second, close_at_8h))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    after_close = replace(r2, ledger_time_text="28801.000001")
    reopen_open = replace(_OPEN, refid="open-2")
    reopen_close = replace(_CLOSE, refid="close-2")
    reopen_entry = replace(_ENTRY, refid="open-2", ledger_time_text="28801.000001")
    reopen_exit = replace(_EXIT, refid="close-2", ledger_time_text="50000")
    reopened = replace(
        _TRIP,
        trades=(_OPEN, _CLOSE, reopen_open, reopen_close),
        postings=(_ENTRY, close_at_8h, reopen_entry, reopen_exit),
    )
    assert evaluate_round_trips(
        replace(reopened, postings=(*reopened.postings, after_close))
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    after_reopen = replace(after_close, ledger_time_text="43201.000001")
    assert evaluate_round_trips(
        replace(reopened, postings=(*reopened.postings, after_reopen))
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    new_charge = replace(after_reopen, refid="open-2")
    assert evaluate_round_trips(replace(reopened, postings=(*reopened.postings, new_charge))) == (
        RoundTripResult(None, True, {"ZEUR": Decimal("1.8599")})
    )

    close_roll = _posting("close", "44401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, close_at_8h, close_roll))
    ) == RoundTripResult("margin_rollover_unproven", False, {})


@pytest.mark.parametrize(
    "extra_rows",
    [
        (_posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0402")),),
        (_posting("open", "14401", "rollover", "ZEUR", ("0.0001", "0.0200")),),
        (_posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0000")),),
        (_posting("open", "14401", "rollover", "ZEUR", ("0.0000", "-0.0001")),),
        (_posting("open", "1", "rollover", "ZEUR", ("0.0000", "0.0200")),),
        (
            _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
            replace(
                _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
                venue_ledger_id="dup",
            ),
        ),
        (
            replace(
                _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
                subtype="margin",
            ),
        ),
        (
            _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
            _posting("open", "14401", "trade", "ZEUR", ("0.0000", "0.0000")),
        ),
        (_posting("open", "14401", "rollover", "XETH", ("0.0000000000", "0.0006000000")),),
        (_posting("unknown", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),),
        (
            _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000")),
            _posting("open", "14401.000001", "collateralconversion", "EURC", ("0.020000", "0")),
            _posting("open", "14401.000001", "collateralconversion", "ZEUR", ("-0.0200", "0")),
        ),
        (
            _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.0200001")),
            _posting("open", "14401", "collateralconversion", "EURC", ("0.0200001", "0.000000")),
            _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0200", "0.0000")),
        ),
        (
            _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.040002")),
            _posting("open", "14401", "collateralconversion", "EURC", ("0.040002", "0.000000")),
            _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0400", "0.0000")),
        ),
    ],
    ids=[
        "fee-over-cap",
        "non-zero-amount",
        "zero-fee",
        "negative-fee",
        "same-time-as-fill",
        "duplicate-same-time",
        "non-empty-subtype",
        "extra-non-conversion-row",
        "charged-in-coin",
        "unknown-refid-rollover",
        "misaligned-conversion-timestamp",
        "off-grid-eurc-fee",
        "eurc-fee-over-cap",
    ],
)
def test_rollover_fee_cap_and_shape_refusals(
    extra_rows: tuple[VenueLedgerEntryRecord, ...],
) -> None:
    """Refuse malformed, over-cap, off-grid, unattributed, or unsupported-asset rollovers.

    Given: A valid long position held for more than four hours.
    When: A rollover posting exceeds 0.04% + 1 unit (ZEUR or EURC), carries off-grid
        decimals, has non-zero amount or non-positive fee, shares the fill timestamp,
        duplicates at one time, carries a subtype or non-conversion sibling, has a
        misaligned conversion timestamp, references an unknown trade ID, or is booked in
        the traded coin.
    Then: Evaluation refuses with ``margin_rollover_unproven``.
    """
    req = replace(_TRIP, postings=(_ENTRY, *extra_rows, _EXIT))
    assert evaluate_round_trips(req) == RoundTripResult("margin_rollover_unproven", False, {})


def test_rollover_only_trade_and_same_time_competing_fill_failure() -> None:
    """Preserve ``margin_rollover_unproven`` on rollover-only trades and same-time closes.

    Given: (1) An opening trade ID whose postings contain only a rollover row (no margin
        row), and (2) an over-cap rollover at t=14401 sharing its timestamp with a closing
        fill booked in ZUSD.
    When: Evaluated in forward and reversed storage orders.
    Then: Both cases return ``margin_rollover_unproven`` (taking charges before same-time
        fills).
    """
    rollover_only = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(replace(_TRIP, postings=(rollover_only, _EXIT))) == RoundTripResult(
        "margin_rollover_unproven", False, {}
    )

    bad_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0402"))
    bad_close = replace(_EXIT, ledger_time_text="14401", asset="ZUSD")
    fwd = replace(_TRIP, postings=(_ENTRY, bad_roll, bad_close))
    rev = replace(
        _TRIP, trades=tuple(reversed(_TRIP.trades)), postings=(bad_close, bad_roll, _ENTRY)
    )
    expected = RoundTripResult("margin_rollover_unproven", False, {})
    assert evaluate_round_trips(fwd) == expected
    assert evaluate_round_trips(rev) == expected


@pytest.mark.parametrize(
    ("asset", "taken", "reason"),
    [
        ("XETH", "0.000546", None),
        ("XETH", "0.000666", None),
        ("XETH", "0.000545", "margin_rollover_unproven"),
        ("XETH", "0.000667", "margin_rollover_unproven"),
        ("ZEUR", "0.0200", None),
        ("ZEUR", "0.0202", "margin_rollover_unproven"),
        ("XXRP", "0.02", "margin_rollover_unproven"),
    ],
)
def test_rollover_eurc_conversion_uses_ten_percent_opening_price_bound(
    asset: str, taken: str, reason: str | None
) -> None:
    """Validate EURC rollover conversions with 10% opening-price tolerance on the coin.

    Given: A long opened at 100 EUR for 3 ETH (0.0006 ETH = 0.02 EUR at opening price)
        and a 0.020000 EURC rollover charge at t=14401 (plus exact EURC cap 0.040001).
    When: Collateral conversion takes ETH within or outside 10% of the opening price,
        takes EUR within or outside rounding, or takes a third asset (XRP).
    Then: Up to 10% coin deviation and exact EUR conversion agree with zero net EURC
        movement, while out-of-range rates or third assets refuse with
        ``margin_rollover_unproven``.
    """
    rollover = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    credit = _posting("open", "14401", "collateralconversion", "EURC", ("0.020000", "0.000000"))
    debit = _posting("open", "14401", "collateralconversion", asset, (f"-{taken}", "0"))
    result = evaluate_round_trips(replace(_TRIP, postings=(_ENTRY, rollover, credit, debit, _EXIT)))
    assert (result.reason, result.agrees) == (reason, reason is None)
    if reason is None:
        expected_moves: dict[str, Decimal] = {"ZEUR": Decimal("0.9500"), "EURC": Decimal(0)}
        expected_moves[asset] = expected_moves.get(asset, Decimal(0)) - Decimal(taken)
        assert result.movements == expected_moves

    cap_roll = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.040001"))
    cap_credit = _posting("open", "14401", "collateralconversion", "EURC", ("0.040001", "0.000000"))
    cap_debit = _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0400", "0.0000"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, cap_roll, cap_credit, cap_debit, _EXIT))
    ) == RoundTripResult(None, True, {"ZEUR": Decimal("0.9100"), "EURC": Decimal(0)})


def test_rollover_exact_ten_percent_boundary_keeps_fill_1290_decimal_behavior() -> None:
    """Use exact rational 10% bounds for rollovers while preserving #1290 Decimal fill math.

    Given: A long opened at 200 EUR for 3 ETH (repeating price 200/3).
    When: (1) A fill with 0.066000 EURC fee and 0.001 ETH debit (no rollover) is evaluated,
        and (2) a 0.060000 EURC rollover with 0.001 ETH debit (exact 10% boundary:
        200/3 * 0.001 = 1/15, 0.9 * 1/15 = 0.06 exactly) is evaluated.
    Then: The fill preserves #1290's ``margin_conversion_rate_unproven`` under Decimal
        precision, while the rollover conversion agrees under exact rational arithmetic.
    """
    open_200 = replace(_OPEN, cost=Decimal(200), fee=Decimal("0.066000"))
    close_200 = replace(_CLOSE, cost=Decimal(201))
    fill_only = RoundTripRequest(
        trades=(open_200, close_200),
        postings=(
            replace(_EURC_ENTRY, fee_text="0.066000"),
            replace(_CREDIT, amount_text="0.066000"),
            replace(_DEBIT, asset="XETH", amount_text="-0.001"),
            _EXIT,
        ),
        decimals=_DECIMALS,
    )
    assert evaluate_round_trips(fill_only) == RoundTripResult(
        "margin_conversion_rate_unproven", False, {}
    )

    open_200_eur = replace(_OPEN, cost=Decimal(200))
    rollover = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.060000"))
    credit = _posting("open", "14401", "collateralconversion", "EURC", ("0.060000", "0.000000"))
    debit = _posting("open", "14401", "collateralconversion", "XETH", ("-0.001", "0"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(open_200_eur, close_200),
            postings=(_ENTRY, rollover, credit, debit, _EXIT),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult(
        None,
        True,
        {"ZEUR": Decimal("0.9500"), "EURC": Decimal(0), "XETH": Decimal("-0.001")},
    )


def test_rollover_conversion_shape_and_multi_fill_rollovers() -> None:
    """Check rollover conversion requirements and multi-fill positions with multiple openings.

    Given: A ZEUR rollover with a stray conversion, an EURC rollover missing a conversion,
        and a split-opening / partial-closing position with rollovers on both openings
        (including one coinciding with the close consuming its opening).
    When: Evaluated by ``evaluate_round_trips``.
    Then: Malformed conversions and a charge after consumption refuse. Charges on openings
        with quantity at the fee's timestamp agree with exact net movements across currencies.
    """
    eur_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    stray_conv = _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0200", "0.0000"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, eur_roll, stray_conv, _EXIT))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    eurc_roll = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, eurc_roll, _EXIT))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("0", "buy", Decimal(1), Decimal(100), Decimal("0.01"), "ZEUR"),
        ("3600", "buy", Decimal(1), Decimal(120), Decimal("0.01"), "ZEUR"),
        ("18000", "sell", Decimal(1), Decimal(115), Decimal("0.01"), "ZEUR"),
        ("36000", "sell", Decimal(1), Decimal(125), Decimal("0.01"), "ZEUR"),
    ]
    results = _simulate_results(steps, method="fifo")
    base_req = _build_multi_request(steps, results)
    extra_rollovers = (
        _posting("f-0", "18000", "rollover", "ZEUR", ("0.0000", "0.0200")),
        _posting("f-1", "18000", "rollover", "EURC", ("0.000000", "0.024000")),
        _posting("f-1", "18000", "collateralconversion", "EURC", ("0.024000", "0.000000")),
        _posting("f-1", "18000", "collateralconversion", "XETH", ("-0.0002100000", "0")),
        _posting("f-1", "36000", "rollover", "ZEUR", ("0.0000", "0.0240")),
    )
    req = replace(base_req, postings=(*base_req.postings, *extra_rollovers))
    assert evaluate_round_trips(req) == RoundTripResult(
        None,
        True,
        {
            "ZEUR": Decimal("20.0000") - Decimal("0.0200") - Decimal("0.0640"),
            "EURC": Decimal(0),
            "XETH": Decimal("-0.0002100000"),
        },
    )
    expired = _posting("f-0", "28800", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(replace(req, postings=(*req.postings, expired))) == RoundTripResult(
        "margin_rollover_unproven", False, {}
    )


@pytest.mark.parametrize("open_side", ["buy", "sell"])
@pytest.mark.parametrize("reverse_storage", [False, True])
def test_rollover_fifo_handles_repeated_partial_closes_and_spanning_close(
    open_side: Literal["buy", "sell"], reverse_storage: bool
) -> None:
    """Apply several closes to the correct opening quantities for longs and shorts.

    Given: Two openings, two small closes, and a close that consumes the rest of the
        first opening and part of the second.
    When: Charges arrive after the small closes and after the spanning close.
    Then: The charge cap uses the original cost for either surviving opening. After the
        spanning close only the second opening can accrue a charge in either storage order.
    """
    close_side: Literal["buy", "sell"] = "sell" if open_side == "buy" else "buy"
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", open_side, Decimal(3), Decimal(300), Decimal(0), "ZEUR"),
        ("2", open_side, Decimal(3), Decimal(300), Decimal(0), "ZEUR"),
        ("3", close_side, Decimal("0.5"), Decimal(50), Decimal(0), "ZEUR"),
        ("4", close_side, Decimal("0.5"), Decimal(50), Decimal(0), "ZEUR"),
        ("15000", close_side, Decimal(3), Decimal(300), Decimal(0), "ZEUR"),
        ("30000", close_side, Decimal(2), Decimal(200), Decimal(0), "ZEUR"),
    ]
    base = _build_multi_request(steps, {})
    first_charge = _posting("f-0", "14401", "rollover", "ZEUR", ("0.0000", "0.1000"))
    second_charge = _posting("f-1", "28802", "rollover", "ZEUR", ("0.0000", "0.1000"))
    for charge, expected in (
        (second_charge, RoundTripResult(None, True, {"ZEUR": Decimal("-0.2000")})),
        (
            replace(second_charge, refid="f-0"),
            RoundTripResult("margin_rollover_unproven", False, {}),
        ),
    ):
        postings = (*base.postings, first_charge, charge)
        request = replace(base, postings=postings)
        if reverse_storage:
            request = replace(request, trades=base.trades[::-1], postings=postings[::-1])
        assert evaluate_round_trips(request) == expected


@pytest.mark.parametrize(
    ("fills", "charge", "second_market"),
    [
        pytest.param(
            (("0", 1), ("0", 1), ("14400", -1), ("14400.000001", -1)),
            (0, "14400"),
            (),
            id="charge-before-split",
        ),
        pytest.param(
            (("0", 2), ("0", 1), ("14400", -1), ("14400.000001", -2)),
            (0, "14400.000001"),
            (),
            id="charged-opening-survives-split",
        ),
        pytest.param(
            (("0", 1), ("0", 1), ("0.000001", 1), ("0.000002", -1), ("14400.000001", -2)),
            (2, "14400.000001"),
            (),
            id="later-opening-in-same-episode",
        ),
        pytest.param(
            (
                ("0", 1),
                ("0", 1),
                ("0.000001", -1),
                ("0.000002", -1),
                ("0.000003", 1),
                ("14400.000003", -1),
            ),
            (4, "14400.000003"),
            (),
            id="later-same-market-episode",
        ),
        pytest.param(
            (("0", 1), ("0", 1), ("0.000001", -1), ("0.000002", -1), ("0", 1), ("14400", -1)),
            (4, "14400"),
            (4, 5),
            id="independent-market",
        ),
    ],
)
def test_rollover_fifo_accepts_universally_supported_openings(
    fills: tuple[tuple[str, int], ...],
    charge: tuple[int, str],
    second_market: tuple[int, ...],
) -> None:
    """Settle a charge whenever its named opening survives in every FIFO order.

    Given: Five minimal witnesses with a partial close of simultaneous openings.
    When: Charges arrive before the split, on a larger opening that survives it, on a
        later opening in the same position, or in a separate episode or market.
    Then: Every charge settles with the exact fee in either storage order.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        (
            time,
            "buy" if size > 0 else "sell",
            Decimal(abs(size)),
            Decimal(100 * abs(size)),
            Decimal(0),
            "ZEUR",
        )
        for time, size in fills
    ]
    base = _build_multi_request(steps, {})
    trades = tuple(
        replace(trade, base="XXRP") if index in second_market else trade
        for index, trade in enumerate(base.trades)
    )
    index, time = charge
    rollover = _posting(f"f-{index}", time, "rollover", "ZEUR", ("0.0000", "0.0001"))
    postings = (*base.postings, rollover)
    expected = RoundTripResult(None, True, {"ZEUR": Decimal("-0.0001")})
    assert evaluate_round_trips(replace(base, trades=trades, postings=postings)) == expected
    assert (
        evaluate_round_trips(replace(base, trades=trades[::-1], postings=postings[::-1]))
        == expected
    )


@pytest.mark.parametrize(
    ("first_close", "reason"),
    [(1, "margin_fill_order_unproven"), (2, "margin_rollover_unproven")],
)
def test_rollover_fifo_refuses_an_ambiguous_or_consumed_opening(
    first_close: int, reason: str
) -> None:
    """Require positive quantity on the charged opening in every FIFO order.

    Given: Two simultaneous openings followed by a newer opening in the same market.
    When: A charge names one of the simultaneous openings after a close consumes one or both.
    Then: Refuse the charge as ambiguous after a split and consumed after the group is exhausted.
    """
    final_close = 3 - first_close
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("1", "buy", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
        ("1.0", "buy", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
        ("2", "buy", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
        ("3", "sell", Decimal(first_close), Decimal(100 * first_close), Decimal(0), "ZEUR"),
        ("30000", "sell", Decimal(final_close), Decimal(100 * final_close), Decimal(0), "ZEUR"),
    ]
    base = _build_multi_request(steps, {})
    rollover = _posting("f-0", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    postings = (*base.postings, rollover)
    expected = RoundTripResult(reason, False, {})
    assert evaluate_round_trips(replace(base, postings=postings)) == expected
    assert (
        evaluate_round_trips(replace(base, trades=base.trades[::-1], postings=postings[::-1]))
        == expected
    )


def test_rollover_fifo_counts_cumulative_fractional_closes() -> None:
    """Check survival before and after cumulative consumption reaches the opening size.

    Given: Simultaneous one-unit openings and successive closes of 0.3 and 0.7 units.
    When: A fee names the first opening at the second close or a microsecond later.
    Then: The opening is still proven at the close and may be exhausted a microsecond later.
    """
    steps: list[tuple[str, Literal["buy", "sell"], Decimal, Decimal, Decimal, str]] = [
        ("0", "buy", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
        ("0", "buy", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
        ("2", "sell", Decimal("0.3"), Decimal(30), Decimal(0), "ZEUR"),
        ("14400", "sell", Decimal("0.7"), Decimal(70), Decimal(0), "ZEUR"),
        ("14400.000002", "sell", Decimal(1), Decimal(100), Decimal(0), "ZEUR"),
    ]
    base = _build_multi_request(steps, {})
    charge = _posting("f-0", "14400", "rollover", "ZEUR", ("0.0000", "0.0001"))
    assert evaluate_round_trips(
        replace(base, postings=(*base.postings, charge))
    ) == RoundTripResult(None, True, {"ZEUR": Decimal("-0.0001")})
    later_charge = replace(charge, ledger_time_text="14400.000001")
    assert evaluate_round_trips(
        replace(base, postings=(*base.postings, later_charge))
    ) == RoundTripResult("margin_fill_order_unproven", False, {})


def test_rollover_priority_over_overclose_cross_market_and_misplaced_conversion() -> None:
    """Enforce charge-first priority over over-closes, cross-market closes, and misplaced rows.

    Given: (1) Buy 2 ETH @ t=1, sell 1 ETH @ t=2, then over-cap 0.0402 rollover + over-close
        sell 2 ETH at t=14401; (2) multi-fill ETH with invalid rollover at t=14401 beside a
        single-fill XRP close in ZUSD at t=14401; and (3) a ZEUR opening at t=1 with an EURC
        rollover at t=14401 whose conversion rows were placed at t=1.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Every case returns ``margin_rollover_unproven``.
    """
    overclose_trades = (
        LeveragedTrade("o", "XETH", "ZEUR", "buy", Decimal(2), Decimal(100), Decimal("0.01")),
        LeveragedTrade("c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("c2", "XETH", "ZEUR", "sell", Decimal(2), Decimal(100), Decimal("0.01")),
    )
    overclose_postings = (
        _posting("o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("o", "14401", "rollover", "ZEUR", ("0.0000", "0.0402")),
        _posting("c2", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=overclose_trades, postings=overclose_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    cross_trades = (
        LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01")),
        LeveragedTrade("x-c", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(6), Decimal("0.01")),
        LeveragedTrade("e-o", "XETH", "ZEUR", "buy", Decimal(2), Decimal(100), Decimal("0.01")),
        LeveragedTrade("e-c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("e-c2", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
    )
    cross_postings = (
        _posting("x-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x-c", "14401", "margin", "ZUSD", ("1.0000", "0.0100")),
        _posting("e-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-o", "14401", "rollover", "ZEUR", ("0.0000", "0.0402")),
        _posting("e-c2", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=cross_trades, postings=cross_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    misplaced_roll = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    shifted_credit = _posting("open", "14402", "collateralconversion", "EURC", ("0.020000", "0"))
    shifted_debit = _posting("open", "14402", "collateralconversion", "ZEUR", ("-0.0200", "0"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, misplaced_roll, shifted_credit, shifted_debit, _EXIT))
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    early_credit = _posting("open", "1", "collateralconversion", "EURC", ("0.020000", "0"))
    early_debit = _posting("open", "1", "collateralconversion", "ZEUR", ("-0.0200", "0"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, early_credit, early_debit, misplaced_roll, _EXIT))
    ) == RoundTripResult("margin_conversion_unproven", False, {})


def test_rollover_deferred_subtype_fill_only_order_stray_conversion_and_unclosed_rollover() -> None:
    """Verify deferred fill-group subtype checks, fill-only market order, and valid rollover controls.

    Given: (1) Cross-market ETH invalid 0.0402 rollover at t=14401 alongside an XRP close
        with non-empty subtype at t=14401 (plus control with valid 0.0200 rollover); (2) a
        fill-only cross-market request (ETH buy 1 @ t=1, XRP buy+sell @ t=2, ETH sell 2 @ t=4);
        (3) a ZEUR open at t=1 with stray conversion rows alongside a valid 0.0200 ZEUR
        rollover at t=14401; and (4) an unclosed position holding a valid rollover at t=14401.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_rollover_unproven`` (and control returns
        ``unsupported_posting``), case (2) preserves #1306 chronological
        ``margin_fill_order_unproven``, case (3) returns ``margin_conversion_unproven``,
        and case (4) returns ``margin_position_open``.
    """
    cross_trades = (
        LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01")),
        LeveragedTrade("x-c", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(6), Decimal("0.01")),
        LeveragedTrade("e-o", "XETH", "ZEUR", "buy", Decimal(2), Decimal(100), Decimal("0.01")),
        LeveragedTrade("e-c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("e-c2", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
    )
    subtype_close = replace(
        _posting("x-c", "14401", "margin", "ZEUR", ("1.0000", "0.0100")), subtype="margin"
    )
    bad_roll_postings = (
        _posting("x-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        subtype_close,
        _posting("e-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-o", "14401", "rollover", "ZEUR", ("0.0000", "0.0402")),
        _posting("e-c2", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=cross_trades, postings=bad_roll_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=tuple(reversed(cross_trades)),
            postings=tuple(reversed(bad_roll_postings)),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    good_roll_postings = tuple(
        replace(row, fee_text="0.0200") if row.ledger_type == "rollover" else row
        for row in bad_roll_postings
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=cross_trades, postings=good_roll_postings, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})

    fill_only_trades = (
        LeveragedTrade("e-o", "XETH", "ZEUR", "buy", Decimal(1), Decimal(100), Decimal("0.01")),
        LeveragedTrade("x-b", "XXRP", "ZEUR", "buy", Decimal(1), Decimal(1), Decimal("0.01")),
        LeveragedTrade("x-s", "XXRP", "ZEUR", "sell", Decimal(1), Decimal(1), Decimal("0.01")),
        LeveragedTrade("e-c", "XETH", "ZEUR", "sell", Decimal(2), Decimal(200), Decimal("0.01")),
    )
    fill_only_postings = (
        _posting("e-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x-b", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("x-s", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-c", "4", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=fill_only_trades, postings=fill_only_postings, decimals=_DECIMALS)
    ) == RoundTripResult("margin_fill_order_unproven", False, {})

    valid_eur_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    stray_credit = _posting("open", "1", "collateralconversion", "EURC", ("0.020000", "0"))
    stray_debit = _posting("open", "1", "collateralconversion", "ZEUR", ("-0.0200", "0"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, stray_credit, stray_debit, valid_eur_roll, _EXIT))
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    assert evaluate_round_trips(
        RoundTripRequest(trades=(_OPEN,), postings=(_ENTRY, valid_eur_roll), decimals=_DECIMALS)
    ) == RoundTripResult("margin_position_open", False, {})


def test_rollover_duplicate_margin_deferred_overclose_and_multi_market_open() -> None:
    """Verify charge-first on duplicate/non-margin closes, deferred over-close, and open markets.

    Given: (1) Cross-market ETH 0.0402 invalid rollover at t=14401 beside an XRP close at
        t=14401 with two margin rows (or one non-margin trade row), plus valid-rollover
        controls; (2) Buy 3 ETH (EURC fee without conversion) @ t=1 + valid 0.0200 ZEUR
        rollover @ t=14401 + Sell 4 ETH @ t=14401 (plus fill-only and valid-open controls);
        and (3) unclosed XRP @ t=1 (EURC missing conversion) beside unclosed ETH @ t=2 with
        valid rollover @ t=14402.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_rollover_unproven`` (and valid-rollover controls return
        ``ambiguous_trade_legs`` / ``unsupported_posting``); case (2) returns
        ``margin_conversion_unproven`` (and valid-open control returns
        ``margin_partial_close_unproven``); case (3) returns ``margin_conversion_unproven``.
    """
    cross_trades = (
        LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01")),
        LeveragedTrade("x-c", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(6), Decimal("0.01")),
        LeveragedTrade("e-o", "XETH", "ZEUR", "buy", Decimal(2), Decimal(100), Decimal("0.01")),
        LeveragedTrade("e-c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
        LeveragedTrade("e-c2", "XETH", "ZEUR", "sell", Decimal(1), Decimal(50), Decimal("0.01")),
    )
    base_eth = (
        _posting("x-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("e-c2", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    bad_roll = _posting("e-o", "14401", "rollover", "ZEUR", ("0.0000", "0.0402"))
    good_roll = _posting("e-o", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    dup_close = (
        replace(
            _posting("x-c", "14401", "margin", "ZEUR", ("1.0000", "0.0100")), venue_ledger_id="d1"
        ),
        replace(
            _posting("x-c", "14401", "margin", "ZEUR", ("1.0000", "0.0100")), venue_ledger_id="d2"
        ),
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=cross_trades, postings=(*base_eth, bad_roll, *dup_close), decimals=_DECIMALS
        )
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=cross_trades, postings=(*base_eth, good_roll, *dup_close), decimals=_DECIMALS
        )
    ) == RoundTripResult("ambiguous_trade_legs", False, {})

    trade_only_close = _posting("x-c", "14401", "trade", "ZEUR", ("1.0000", "0.0100"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=cross_trades,
            postings=(*base_eth, bad_roll, trade_only_close),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=cross_trades,
            postings=(*base_eth, good_roll, trade_only_close),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_posting", False, {})

    over_close = replace(_CLOSE, size=Decimal(4))
    over_exit = replace(_EXIT, ledger_time_text="14401")
    valid_open_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_EURC_ENTRY, valid_open_roll, over_exit),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_EURC_ENTRY, over_exit),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    after_over = LeveragedTrade(
        "after", "XETH", "ZEUR", "buy", Decimal(1), Decimal(50), Decimal("0.01")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close, after_over),
            postings=(
                _ENTRY,
                valid_open_roll,
                over_exit,
                _posting("after", "14402", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    xrp_open = LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01"))
    eth_open = LeveragedTrade(
        "e-o", "XETH", "ZEUR", "buy", Decimal(3), Decimal(100), Decimal("0.02")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(xrp_open, eth_open),
            postings=(
                _posting("x-o", "1", "margin", "EURC", ("0.000000", "0.010000")),
                _posting("e-o", "2", "margin", "ZEUR", ("0.0000", "0.0200")),
                _posting("e-o", "14402", "rollover", "ZEUR", ("0.0000", "0.0200")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    later_roll = _posting("open", "28801", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_EURC_ENTRY, valid_open_roll, over_exit, later_roll),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_ENTRY, valid_open_roll, over_exit, later_roll),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    end_s3 = LeveragedTrade("s3", "XETH", "ZEUR", "sell", Decimal(3), Decimal(100), Decimal("0.01"))
    end_s1 = LeveragedTrade("s1", "XETH", "ZEUR", "sell", Decimal(1), Decimal(33), Decimal("0.01"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, end_s3, end_s1),
            postings=(
                _EURC_ENTRY,
                valid_open_roll,
                _posting("s3", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("s1", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, end_s3, end_s1),
            postings=(
                _ENTRY,
                valid_open_roll,
                _posting("s3", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("s1", "14401", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_fill_order_unproven", False, {})


def test_deferred_malformed_rollovers_and_fill_errors_resolve_chronologically() -> None:
    """Resolve malformed rollovers and fill-parsing errors in time order, charges first.

    Given: (1) An EURC opening without conversion at t=1, valid rollover and over-close at
        t=14401, and a zero-fee rollover at t=28801; (2) a trade with two margin rows at t=1
        and t=5 alongside a trade with a malformed rollover at t=28801 (and at t=1) in both
        input orders; and (3) missing-margin trades paired with rollovers.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) surfaces ``margin_conversion_unproven`` from t=1 ahead of the t=28801
        malformed rollover; case (2) is input-order invariant, raising ``ambiguous_trade_legs``
        before t=28801 and ``margin_rollover_unproven`` first at shared t=1; and case (3)
        surfaces exact charge-first and missing-margin refusals chronologically.
    """
    over_close = replace(_CLOSE, size=Decimal(4))
    over_exit = replace(_EXIT, ledger_time_text="14401")
    valid_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    zero_roll = _posting("open", "28801", "rollover", "ZEUR", ("0.0000", "0.0000"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_EURC_ENTRY, valid_roll, over_exit, zero_roll),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    dup_trade = LeveragedTrade(
        "dup", "XXRP", "ZEUR", "buy", Decimal(1), Decimal(10), Decimal("0.01")
    )
    dup_postings = (
        _posting("dup", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("dup", "5", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    later_zero_postings = (*dup_postings, _ENTRY, valid_roll, zero_roll)
    for perm in ((dup_trade, _OPEN), (_OPEN, dup_trade)):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=later_zero_postings, decimals=_DECIMALS)
        ) == RoundTripResult("ambiguous_trade_legs", False, {})

    shared_bad_roll = _posting("open", "1", "rollover", "ZEUR", ("0.0000", "0.0200"))
    shared_postings = (*dup_postings, _ENTRY, shared_bad_roll)
    for perm in ((dup_trade, _OPEN), (_OPEN, dup_trade)):
        assert evaluate_round_trips(
            RoundTripRequest(trades=perm, postings=shared_postings, decimals=_DECIMALS)
        ) == RoundTripResult("margin_rollover_unproven", False, {})

    dup_with_roll = (*dup_postings, _posting("dup", "1", "rollover", "ZEUR", ("0.0000", "0.0100")))
    assert evaluate_round_trips(
        RoundTripRequest(trades=(dup_trade,), postings=dup_with_roll, decimals=_DECIMALS)
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    missing_with_roll_only = (_posting("dup", "14401", "rollover", "ZEUR", ("0.0000", "0.0100")),)
    assert evaluate_round_trips(
        RoundTripRequest(trades=(dup_trade,), postings=missing_with_roll_only, decimals=_DECIMALS)
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    missing_mixed_postings = (
        _posting("dup", "2", "settled", "ZEUR", ("0.0000", "0.0100")),
        _posting("dup", "14401", "rollover", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=(dup_trade,), postings=missing_mixed_postings, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})

    missing_tradespot_postings = (
        replace(
            _posting("dup", "2", "trade", "ZEUR", ("0.0000", "0.0100")),
            subtype="tradespot",
        ),
        _posting("dup", "14401", "rollover", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(dup_trade,), postings=missing_tradespot_postings, decimals=_DECIMALS
        )
    ) == RoundTripResult("unattributed_trade_legs", False, {})


def test_rollover_unmatched_order_stray_group_precedence_and_canonical_ties() -> None:
    """Enforce chronological unmatched/stray refusals and canonical tie-breaks with rollovers.

    Given: (1) ETH open @ t=1 + over-close @ t=14401 + unmatched-refid zero-fee rollover
        @ t=28801, plus unmatched non-rollover postings before and at an invalid rollover;
        (2) ETH open @ t=1 + valid XRP open @ t=2 with a same-ref XRP ``settled`` or
        negative-fee conversion at t=30000 beside an ETH over-cap (or valid) rollover at
        t=14401, plus fill-group negative fee; and (3) tied ETH and XRP openings at t=1
        with competing refusals and a valid rollover at t=14401 in both input orders.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Earlier refusals never get masked by later unmatched/stray rows, negative fill
        and stray-conversion fees return ``unsupported_fee``, and tied openings/closings
        on the rollover path are completely invariant across trade/posting permutations.
    """
    over_close = replace(_CLOSE, size=Decimal(4))
    over_exit = replace(_EXIT, ledger_time_text="14401")
    late_unknown_roll = _posting("unknown", "28801", "rollover", "ZEUR", ("0.0000", "0.0000"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, over_close),
            postings=(_ENTRY, over_exit, late_unknown_roll),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_partial_close_unproven", False, {})

    valid_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    early_unknown_margin = _posting("unknown", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE),
            postings=(_ENTRY, early_unknown_margin, valid_roll, _EXIT),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unattributed_trade_legs", False, {})

    same_time_unknown = _posting("unknown", "14401", "margin", "ZEUR", ("0.0000", "0.0100"))
    bad_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0402"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE),
            postings=(_ENTRY, bad_roll, same_time_unknown, _EXIT),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    xrp_open = LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01"))
    xrp_close = LeveragedTrade(
        "x-c", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(6), Decimal("0.01")
    )
    xrp_entry = _posting("x-o", "2", "margin", "ZEUR", ("0.0000", "0.0100"))
    xrp_exit = _posting("x-c", "14403", "margin", "ZEUR", ("1.0000", "0.0100"))
    xrp_settled_late = _posting("x-o", "30000", "settled", "ZEUR", ("0.0000", "0.0000"))
    eth_close_late = replace(_EXIT, ledger_time_text="14402")
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_open, xrp_close),
            postings=(_ENTRY, xrp_entry, bad_roll, eth_close_late, xrp_exit, xrp_settled_late),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_rollover_unproven", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_open, xrp_close),
            postings=(_ENTRY, xrp_entry, valid_roll, eth_close_late, xrp_exit, xrp_settled_late),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_posting", False, {})

    xrp_stray_neg_conv = _posting(
        "x-o", "30000", "collateralconversion", "ZEUR", ("-0.0100", "-0.0001")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_open, xrp_close),
            postings=(
                _ENTRY,
                xrp_entry,
                valid_roll,
                eth_close_late,
                xrp_exit,
                xrp_stray_neg_conv,
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_fee", False, {})

    neg_fill_entry = replace(_ENTRY, fee_text="-0.0001")
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE),
            postings=(neg_fill_entry, valid_roll, eth_close_late),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_fee", False, {})

    tied_eth_open = replace(_ENTRY, asset="XETH")
    tied_xrp_open = _posting("x-o", "1", "margin", "EURC", ("0.000000", "0.010000"))
    tied_postings = (tied_eth_open, tied_xrp_open, valid_roll, eth_close_late, xrp_exit)
    fwd_trades = (_OPEN, xrp_open, _CLOSE, xrp_close)
    rev_trades = (xrp_open, _OPEN, xrp_close, _CLOSE)
    assert evaluate_round_trips(
        RoundTripRequest(trades=fwd_trades, postings=tied_postings, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_result_asset", False, {})
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=rev_trades, postings=tuple(reversed(tied_postings)), decimals=_DECIMALS
        )
    ) == RoundTripResult("unsupported_result_asset", False, {})


def test_earlier_fill_settlement_and_early_stop_precede_later_rollover_and_residuals() -> None:
    """Ensure earlier fill settlement beats later rollover refusals and early stop skips fake residuals.

    Given: (1) ``_EURC_ENTRY`` at t=1 missing conversion alongside a negative rollover (or
        unmatched-ref rollover) at t=14401 and close at t=30000; and (2) buy 3 at t=1, sell 1
        at t=2, valid rollover at t=14401, stray ``settled`` at t=15000, and sell 2 at t=16000.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_conversion_unproven`` from t=1 ahead of t=14401 for both
        bad-fee and unmatched-ref rollovers, and case (2) returns ``unsupported_posting`` at
        t=15000 rather than manufacturing ``margin_partial_close_unproven`` at t=2.
    """
    late_exit = replace(_EXIT, ledger_time_text="30000")
    neg_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "-0.0001"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_EURC_ENTRY, neg_roll, late_exit))
    ) == RoundTripResult("margin_conversion_unproven", False, {})
    unknown_roll = _posting("unknown", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_EURC_ENTRY, unknown_roll, late_exit))
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    p_open = LeveragedTrade("o", "XETH", "ZEUR", "buy", Decimal(3), Decimal(100), Decimal("0.01"))
    p_c1 = LeveragedTrade(
        "c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal("33.33333"), Decimal("0.01")
    )
    p_c2 = LeveragedTrade(
        "c2", "XETH", "ZEUR", "sell", Decimal(2), Decimal("66.66667"), Decimal("0.01")
    )
    partial_postings = (
        _posting("o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
        _posting("o", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
        _posting("o", "15000", "settled", "ZEUR", ("0.0000", "0.0000")),
        _posting("c2", "16000", "margin", "ZEUR", ("0.0000", "0.0100")),
    )
    assert evaluate_round_trips(
        RoundTripRequest(trades=(p_open, p_c1, p_c2), postings=partial_postings, decimals=_DECIMALS)
    ) == RoundTripResult("unsupported_posting", False, {})


def test_zero_duplicate_margin_per_timestamp_refusals_and_fill_only_negative_fee() -> None:
    """Keep per-timestamp refusals on zero/duplicate margin rows and preserve #1306 fill-only.

    Given: (1) A valid ETH rollover trip plus a local XRP fill having only ``trade/tradespot``
        at t=2 and ``settled`` at t=3; (2) the same XRP fill having ``settled`` at t=2 and
        duplicate ``margin`` rows at t=3 and t=5; and (3) fill-only ``_TRIP`` with negative
        opening fee ``-0.0001`` directly passed to ``evaluate_round_trips``.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``unattributed_trade_legs``, case (2) returns
        ``unsupported_posting``, and case (3) matches #1306 (``reason=None``, ``agrees=False``,
        expected ZEUR ``0.9500``).
    """
    valid_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    late_exit = replace(_EXIT, ledger_time_text="30000")
    xrp_fill = LeveragedTrade("x-o", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01"))
    xrp_spot = replace(
        _posting("x-o", "2", "trade", "ZEUR", ("-5.0000", "0.0100")), subtype="tradespot"
    )
    xrp_settled_3 = _posting("x-o", "3", "settled", "ZEUR", ("0.0000", "0.0000"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_fill),
            postings=(_ENTRY, xrp_spot, xrp_settled_3, valid_roll, late_exit),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unattributed_trade_legs", False, {})

    xrp_settled_2 = _posting("x-o", "2", "settled", "ZEUR", ("0.0000", "0.0000"))
    xrp_dup_3 = _posting("x-o", "3", "margin", "ZEUR", ("0.0000", "0.0100"))
    xrp_dup_5 = _posting("x-o", "5", "margin", "ZEUR", ("0.0000", "0.0100"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_fill),
            postings=(_ENTRY, xrp_settled_2, xrp_dup_3, xrp_dup_5, valid_roll, late_exit),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("unsupported_posting", False, {})

    fill_only_neg = evaluate_round_trips(
        replace(_TRIP, postings=(replace(_ENTRY, fee_text="-0.0001"), _EXIT))
    )
    assert fill_only_neg == RoundTripResult(None, False, {"ZEUR": Decimal("0.9500")})


def test_rollover_conversion_malformed_mixed_batch_and_closed_multi_fill_order() -> None:
    """Classify malformed rollover conversions and settle earlier fills before later batch defects.

    Given: (1) A direct ``evaluate_round_trips`` call with empty conversion ``amount_text``
        or ``fee_text``; (2) ``_EURC_ENTRY`` at t=1 without conversion, valid rollover at
        t=14401, and a mixed buy/sell batch at t=30000 (plus opening-flat mixed batch); and
        (3) a closed multi-fill position opening in EURC at t=1 without conversion and
        closing in ZUSD at t=16000 alongside a valid rollover at t=14401.
    When: Evaluated by ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_rollover_unproven`` without raising ``InvalidOperation``,
        case (2) returns ``margin_conversion_unproven`` ahead of t=30000 (and flat mixed
        batch returns ``margin_fill_order_unproven``), and case (3) returns
        ``margin_conversion_unproven`` at t=1 ahead of ``unsupported_result_asset`` at t=16000.
    """
    eurc_roll = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    conv_c = _posting("open", "14401", "collateralconversion", "EURC", ("0.020000", "0"))
    conv_d = _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0200", "0"))
    late_exit = replace(_EXIT, ledger_time_text="30000")
    for field_name in ("amount_text", "fee_text"):
        bad_d = replace(conv_d, **{field_name: ""})
        assert evaluate_round_trips(
            replace(_TRIP, postings=(_ENTRY, conv_c, bad_d, eurc_roll, late_exit))
        ) == RoundTripResult("margin_rollover_unproven", False, {})

    valid_roll = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    extra_buy = LeveragedTrade(
        "b2", "XETH", "ZEUR", "buy", Decimal(1), Decimal(33), Decimal("0.01")
    )
    extra_buy_row = _posting("b2", "30000", "margin", "ZEUR", ("0.0000", "0.0100"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, extra_buy),
            postings=(_EURC_ENTRY, valid_roll, late_exit, extra_buy_row),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})

    xrp_b = LeveragedTrade("xb", "XXRP", "ZEUR", "buy", Decimal(5), Decimal(5), Decimal("0.01"))
    xrp_s = LeveragedTrade("xs", "XXRP", "ZEUR", "sell", Decimal(5), Decimal(5), Decimal("0.01"))
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(_OPEN, _CLOSE, xrp_b, xrp_s),
            postings=(
                _ENTRY,
                valid_roll,
                late_exit,
                _posting("xb", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("xs", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_fill_order_unproven", False, {})

    p_open = LeveragedTrade("o", "XETH", "ZEUR", "buy", Decimal(3), Decimal(100), Decimal("0.01"))
    p_c1 = LeveragedTrade(
        "c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal("33.33333"), Decimal("0.01")
    )
    p_c2 = LeveragedTrade(
        "c2", "XETH", "ZEUR", "sell", Decimal(2), Decimal("66.66667"), Decimal("0.01")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(p_open, p_c1, p_c2),
            postings=(
                _posting("o", "1", "margin", "EURC", ("0.000000", "0.010000")),
                _posting("c1", "2", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("o", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
                _posting("c2", "16000", "margin", "ZUSD", ("0.0000", "0.0100")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_conversion_unproven", False, {})


def test_round5_direct_malformed_rollover_inputs_and_per_batch_closing_bounds() -> None:
    """Reject malformed rollover timestamps/exponents safely and check closing bounds per batch.

    Given: (1) Direct ``evaluate_round_trips`` rollover fixtures with empty ``conv_d``
        timestamp, empty ``margin`` timestamp, or scientific-notation ``"1e200"`` rollover fee;
        and (2) a closed multi-fill position whose first close ``c1`` at t=2 breaches its
        individual price bound while ``c2`` at t=16000 has a missing EURC conversion.
    When: Evaluated directly via ``evaluate_round_trips``.
    Then: Case (1) returns ``margin_rollover_unproven`` (or ``invalid_decimal`` for malformed
        margin time) without raising ``InvalidOperation``, and case (2) reports
        ``margin_partial_close_unproven`` at t=2 ahead of ``margin_conversion_unproven`` at
        t=16000.
    """
    eurc_roll = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    conv_c = _posting("open", "14401", "collateralconversion", "EURC", ("0.020000", "0"))
    conv_d = _posting("open", "14401", "collateralconversion", "ZEUR", ("-0.0200", "0"))
    late_exit = replace(_EXIT, ledger_time_text="30000")

    bad_conv_time = replace(conv_d, ledger_time_text="")
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, conv_c, bad_conv_time, eurc_roll, late_exit))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    bad_margin_time = replace(_ENTRY, ledger_time_text="")
    assert evaluate_round_trips(
        replace(_TRIP, postings=(bad_margin_time, conv_c, conv_d, eurc_roll, late_exit))
    ) == RoundTripResult("invalid_decimal", False, {})

    huge_fee_roll = replace(eurc_roll, fee_text="1e200")
    assert evaluate_round_trips(
        replace(_TRIP, postings=(_ENTRY, conv_c, conv_d, huge_fee_roll, late_exit))
    ) == RoundTripResult("margin_rollover_unproven", False, {})

    p_open = LeveragedTrade("o", "XETH", "ZEUR", "buy", Decimal(3), Decimal(100), Decimal("0.01"))
    p_c1 = LeveragedTrade(
        "c1", "XETH", "ZEUR", "sell", Decimal(1), Decimal("33.33333"), Decimal("0.01")
    )
    p_c2 = LeveragedTrade(
        "c2", "XETH", "ZEUR", "sell", Decimal(2), Decimal("66.66667"), Decimal("0.01")
    )
    assert evaluate_round_trips(
        RoundTripRequest(
            trades=(p_open, p_c1, p_c2),
            postings=(
                _posting("o", "1", "margin", "ZEUR", ("0.0000", "0.0100")),
                _posting("c1", "2", "margin", "ZEUR", ("0.0100", "0.0100")),
                _posting("o", "14401", "rollover", "ZEUR", ("0.0000", "0.0200")),
                _posting("c2", "16000", "margin", "EURC", ("-0.010000", "0.010000")),
            ),
            decimals=_DECIMALS,
        )
    ) == RoundTripResult("margin_partial_close_unproven", False, {})


@pytest.mark.parametrize("opening_ref", ["a-open", "zz-open"])
def test_closing_batch_checks_keep_chronological_precedence(opening_ref: str) -> None:
    """Check prior closing bounds after an early stop and fill checks before tied bounds.

    Given: An earlier out-of-bounds partial close and a later rollover, with an opening
        ref that sorts before or after the first closing ref.
    When: The rollover exceeds its cap, or the earlier close is posted in an unsupported asset.
    Then: The earlier closing batch still gets checked, and the closing asset refusal wins
        before the bound at the same timestamp regardless of the opening ref.
    """
    opening = LeveragedTrade(
        opening_ref, "XETH", "ZEUR", "buy", Decimal(3), Decimal(300), Decimal(0)
    )
    first_close = LeveragedTrade(
        "z-close", "XETH", "ZEUR", "sell", Decimal(1), Decimal(100), Decimal(0)
    )
    final_close = replace(first_close, refid="end", size=Decimal(2), cost=Decimal(200))
    entry = _posting(opening_ref, "1", "margin", "ZEUR", ("0.0000", "0.0000"))
    partial = _posting("z-close", "2", "margin", "ZEUR", ("0.0100", "0.0000"))
    rollover = _posting(opening_ref, "14401", "rollover", "ZEUR", ("0.0000", "0.1202"))
    exit_row = _posting("end", "16000", "margin", "ZEUR", ("-0.0100", "0.0000"))
    request = RoundTripRequest(
        trades=(opening, first_close, final_close),
        postings=(entry, partial, rollover, exit_row),
        decimals={**_DECIMALS, "ZUSD": 4},
    )
    assert evaluate_round_trips(request) == RoundTripResult(
        "margin_partial_close_unproven", False, {}
    )

    unsupported_close = replace(partial, asset="ZUSD")
    valid_rollover = replace(rollover, fee_text="0.0200")
    assert evaluate_round_trips(
        replace(request, postings=(entry, unsupported_close, valid_rollover, exit_row))
    ) == RoundTripResult("unsupported_result_asset", False, {})


@pytest.mark.parametrize("bad_text", ["", "1e200"])
def test_direct_rollover_requests_refuse_malformed_fill_and_stray_numbers(bad_text: str) -> None:
    """Return a refusal for malformed posting fields on the rollover timeline.

    Given: A valid rollover and an invalid fill fee, stray conversion fee or unmatched amount.
    When: The request enters the round-trip matcher directly.
    Then: The bad posting returns an incomplete result with an empty movement map.
    """
    rollover = _posting("open", "14401", "rollover", "ZEUR", ("0.0000", "0.0200"))
    bad_entry = replace(_ENTRY, fee_text=bad_text)
    stray = _posting("close", "30001", "collateralconversion", "ZEUR", ("-0.0100", bad_text))
    unmatched = _posting("unknown", "30001", "margin", "ZEUR", (bad_text, "0.0000"))
    for postings in (
        (bad_entry, rollover, _EXIT),
        (_ENTRY, rollover, _EXIT, stray),
        (_ENTRY, rollover, _EXIT, unmatched),
    ):
        assert evaluate_round_trips(replace(_TRIP, postings=postings)) == RoundTripResult(
            "invalid_decimal", False, {}
        )


@pytest.mark.parametrize("scale", [-1, 200])
def test_direct_rollover_requests_refuse_out_of_range_scales(scale: int) -> None:
    """Reject unsupported posting scales before arithmetic.

    Given: An EURC rollover with a certified scale outside the native decimal field width.
    When: The request enters the round-trip matcher directly.
    Then: The matcher returns a precision refusal and no movements.
    """
    rollover = _posting("open", "14401", "rollover", "EURC", ("0.000000", "0.020000"))
    request = replace(
        _TRIP, postings=(_ENTRY, rollover, _EXIT), decimals={**_DECIMALS, "EURC": scale}
    )
    assert evaluate_round_trips(request) == RoundTripResult("invalid_posting_precision", False, {})
