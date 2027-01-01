"""Verify the decision rules of the live loss halt at their boundaries."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.live_loss_risk import MAX_LOSS_LIMIT_EUR
from snapper.core.live_loss_risk import AssetMark
from snapper.core.live_loss_risk import FundingClaim
from snapper.core.live_loss_risk import Holding
from snapper.core.live_loss_risk import LedgerBalance
from snapper.core.live_loss_risk import account_holdings
from snapper.core.live_loss_risk import adjusted_anchor_eur
from snapper.core.live_loss_risk import breach_verdict
from snapper.core.live_loss_risk import confirmation_floor_eur
from snapper.core.live_loss_risk import effective_loss_limit
from snapper.core.live_loss_risk import halt_reason
from snapper.core.live_loss_risk import has_unexplained_inflow
from snapper.core.live_loss_risk import holds_assets
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.core.live_loss_risk import is_funding
from snapper.core.live_loss_risk import is_staking_reward
from snapper.core.live_loss_risk import ledger_cut
from snapper.core.live_loss_risk import loss_eur
from snapper.core.live_loss_risk import outage_stage
from snapper.core.live_loss_risk import parse_loss_limit
from snapper.core.live_loss_risk import pending_incoming_eur
from snapper.core.live_loss_risk import read_equity

_NOW = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
_BTC = AssetMark(Decimal(50000))


def _balances(**units: str) -> dict[str, Decimal]:
    """Build balances from decimal text."""
    return {asset: Decimal(amount) for asset, amount in units.items()}


@pytest.mark.parametrize(
    "loss,last_breach_age,expected",
    [
        ("49.99", None, "clear"),
        ("50", None, "breach"),
        ("50.01", None, "breach"),
        ("50", 60, "latch"),
        ("50", 61, "breach"),
        ("49.99", 5, "clear"),
        ("500", None, "breach"),
    ],
)
def test_breach_needs_a_second_sample_within_a_minute(
    loss: str, last_breach_age: int | None, expected: str
) -> None:
    """Latch on two breaching samples close together, never on one.

    Given: A 50 EUR limit and an optional earlier breaching sample.
    When: A sample shows a loss just below, at or above the limit.
    Then: The loss at the limit is a breach, and only a second one within 60 seconds latches.
    """
    last = None if last_breach_age is None else _NOW - timedelta(seconds=last_breach_age)
    assert breach_verdict(Decimal(loss), Decimal(50), _NOW, last) == expected


@pytest.mark.parametrize(
    "seconds,stage",
    [
        (0, "none"),
        (119, "none"),
        (120, "block"),
        (899, "block"),
        (900, "latch"),
        (-5, "none"),
        (-6, "block"),
    ],
)
def test_outage_stages(seconds: int, stage: str) -> None:
    """Block from 2 minutes and latch from 15 minutes without a valid sample.

    Given: The time of the last valid sample.
    When: The outage is measured at 1:59, 2:00, 14:59, 15:00 and for a future sample.
    Then: Each boundary belongs to the stricter stage.
    """
    assert outage_stage(_NOW - timedelta(seconds=seconds), _NOW) == stage


def test_equity_is_the_lower_of_two_readings() -> None:
    """Count every balance once, with held amounts, and use the lower reading.

    Given: 60 EUR, 0.001 BTC at 50000 EUR, partly held by a sell order, and 2 EUR of unrealized loss.
    When: Kraken reports 109 EUR.
    Then: Snapper's 108 EUR counts and the sample is valid.
    """
    holdings = account_holdings(_balances(EUR="60", BTC="0.001", ADA="0"), {"BTC": _BTC})
    equity = read_equity(Decimal(109), Decimal(-2), holdings)
    assert (equity.own_eur, equity.equity_eur, equity.invalid) == (108, 108, None)
    assert [item.asset for item in holdings] == ["BTC", "EUR"]


@pytest.mark.parametrize(
    "kraken,invalid", [("103", None), ("97", None), ("103.01", "readings_disagree"), ("96.99", "x")]
)
def test_readings_that_disagree(kraken: str, invalid: str | None) -> None:
    """Refuse a sample whose two readings differ by more than 3 EUR.

    Given: 100 EUR at Snapper's marks.
    When: Kraken reports 3 EUR or slightly more on either side.
    Then: Only the larger difference makes the sample invalid.
    """
    equity = read_equity(Decimal(kraken), Decimal(0), account_holdings(_balances(EUR="100"), {}))
    assert (equity.invalid is None) == (invalid is None)


@pytest.mark.parametrize(
    "side,unrealized,own", [("long", "-12.5", "87.5"), ("short", "7.25", "107.25")]
)
def test_margin_result_counts_in_both_readings(side: str, unrealized: str, own: str) -> None:
    """Count unrealized margin P&L once in each reading.

    Given: 100 EUR and one open long or short margin position.
    When: Kraken reports its unrealized result.
    Then: Both readings move by exactly that result.
    """
    pnl = Decimal(unrealized)
    equity = read_equity(Decimal(100) + pnl, pnl, account_holdings(_balances(EUR="100"), {}))
    assert (equity.own_eur, equity.kraken_eur, equity.invalid) == (Decimal(own), Decimal(own), None)


def test_rollover_below_zero_eur_stays_valid() -> None:
    """Accept a negative EUR balance but no other negative asset.

    Given: Margin rollover fees that took EUR below zero, and a negative BTC balance.
    When: Both accounts are valued.
    Then: The fee is a loss and the negative BTC makes its sample invalid.
    """
    fees = read_equity(Decimal(-1), Decimal(0), account_holdings(_balances(EUR="-1"), {}))
    assert (fees.equity_eur, fees.invalid) == (-1, None)
    short = account_holdings(_balances(EUR="50", BTC="-0.001"), {"BTC": _BTC})
    assert read_equity(Decimal(0), Decimal(0), short).invalid == "negative_balance"


@pytest.mark.parametrize("value,invalid", [("0.49", None), ("0.50", "stale_mark")])
def test_stale_marks_only_for_dust(value: str, invalid: str | None) -> None:
    """Use an old mark only for less than 0.50 EUR in total.

    Given: Two assets with stale marks.
    When: They are worth just below or exactly 0.50 EUR together.
    Then: Only the smaller total is valid.
    """
    half = AssetMark(Decimal(value) / 2, stale=True)
    holdings = account_holdings(_balances(EUR="100", ADA="1", DOT="1"), {"ADA": half, "DOT": half})
    assert read_equity(Decimal(100), Decimal(0), holdings).invalid == invalid


def test_asset_without_any_mark_is_bounded_by_kraken() -> None:
    """Leave an unpriced asset out when Kraken's reading bounds it.

    Given: 100 EUR and an asset without a mark.
    When: Kraken values the account 2 EUR or 20 EUR higher.
    Then: The bounded one counts as zero and the other sample is invalid.
    """
    holdings = account_holdings(_balances(EUR="100", NEW="7"), {})
    assert holdings[1].value_eur is None
    bounded = read_equity(Decimal(102), Decimal(0), holdings)
    assert (bounded.equity_eur, bounded.invalid) == (100, None)
    assert read_equity(Decimal(120), Decimal(0), holdings).invalid == "readings_disagree"


@pytest.mark.parametrize(
    "holdings,expected",
    [
        ((), False),
        ((Holding("EUR", Decimal(90), AssetMark(Decimal(1))),), False),
        ((Holding("ADA", Decimal(1), AssetMark(Decimal("0.49"))),), False),
        ((Holding("ADA", Decimal(1), AssetMark(Decimal("0.50"))),), True),
        ((Holding("NEW", Decimal(1), None),), True),
    ],
)
def test_exposure_ignores_dust_but_not_unknown_assets(
    holdings: tuple[Holding, ...], expected: bool
) -> None:
    """Treat anything that may be worth something as exposure.

    Given: EUR, dust, 0.50 EUR of an asset, or an asset without a mark.
    When: The account is checked for exposure.
    Then: Only EUR and dust are none.
    """
    assert holds_assets(holdings) is expected


def test_market_moves_and_ledger_backed_trades_are_no_inflow() -> None:
    """Distinguish price changes from large transfers.

    Given large trades,
    When balances change,
    Then require both legs but ignore pure price moves.
    """
    marks = {"BTC": _BTC}
    before = _balances(EUR="100")
    held = _balances(BTC="0.002")
    assert not has_unexplained_inflow(held, held, {"BTC": AssetMark(Decimal(90000))}, None)
    for previous, current in (
        (before, _balances(EUR="49.9", BTC="0.001")),
        (before, held),
        (held, _balances(EUR="104")),
    ):
        assert has_unexplained_inflow(previous, current, marks, None)
        ledger = [
            _posting(
                asset,
                1,
                str(current.get(asset, 0) - previous.get(asset, 0)),
                str(current.get(asset, 0)),
                "fill",
            )
            for asset in ("EUR", "BTC")
        ]
        assert not has_unexplained_inflow(previous, current, marks, ledger)


@pytest.mark.parametrize("added,unexplained", [("5", False), ("5.01", True)])
def test_deposit_before_its_ledger_entry(added: str, unexplained: bool) -> None:
    """Distrust a balance that grew by more than 5 EUR without a ledger entry.

    Given: 100 EUR in the previous sample.
    When: 5 EUR or slightly more appear without a ledger read.
    Then: Only the larger jump makes the sample unusable.
    """
    after = {"EUR": Decimal(100) + Decimal(added)}
    assert has_unexplained_inflow(_balances(EUR="100"), after, {}, None) is unexplained


def test_inflow_is_explained_by_the_newest_matching_ledger_balance() -> None:
    """Accept an inflow once the ledger reports exactly the sampled balance.

    Given: A 20 EUR deposit that shows in the balance.
    When: The complete ledger read lacks it, has it, or has a newer entry with another balance.
    Then: Only the read whose newest entry matches explains it.
    """
    before, after = _balances(EUR="100"), _balances(EUR="120")
    old, deposit = _posting("EUR", 1, "100", "100"), _posting("EUR", 2, "20", "120")
    assert has_unexplained_inflow(before, after, {}, [])
    assert has_unexplained_inflow(before, after, {}, [old])
    assert not has_unexplained_inflow(before, after, {}, [deposit, old])
    assert not has_unexplained_inflow(before, after, {}, [old, deposit])
    tied = _posting("EUR", 2, "10", "110")
    assert not has_unexplained_inflow(before, after, {}, [tied, deposit])
    assert has_unexplained_inflow(before, after, {}, [deposit, _posting("EUR", 3, "-30", "90")])


def test_unpriced_inflow_needs_an_exact_ledger_balance() -> None:
    """Never wave through an asset that nobody can price.

    Given: An asset without a mark that appeared in the account.
    When: The ledger is missing, differs slightly or matches exactly.
    Then: Only the exact match explains it.
    """
    before, after = _balances(EUR="1"), _balances(EUR="1", NEW="1000")
    assert has_unexplained_inflow(before, after, {}, None)
    assert has_unexplained_inflow(before, after, {}, [_posting("NEW", 1, "1000", "1000.1")])
    assert not has_unexplained_inflow(before, after, {}, [_posting("NEW", 1, "1000", "1000")])


def test_ledger_types() -> None:
    """Treat every ledger type that is not a known trading result as funding.

    Given: Kraken's documented types and one it may add later.
    When: They are classified.
    Then: Spot and Futures trades are results, while transfers and unknown types stay reviewable.
    """
    results = (
        "trade",
        "fee",
        "margin",
        "rollover",
        "settled",
        "derivativesfuturestrade",
        "derivativesfundingratechange",
        "derivativesflexconversion",
    )
    reviewable = (
        "deposit",
        "withdrawal",
        "transfer",
        "staking",
        "derivativestransfer",
        "derivativescrossexchangetransfer",
        "derivatives_new_posting",
        "brand_new",
    )
    assert not any(map(is_funding, results))
    assert all(map(is_funding, reviewable))
    for kind in (
        "derivativesfuturestrade",
        "derivativesfundingratechange",
        "derivativesflexconversion",
    ):
        assert is_derivatives_ledger_result(kind, "", "currency")
        assert not is_derivatives_ledger_result(kind, "spotfromfutures", "currency")
        assert not is_derivatives_ledger_result(kind, "", "tokenized_asset")
    assert not is_derivatives_ledger_result("derivativescrossexchangetransfer", "", "currency")
    assert not is_derivatives_ledger_result("transfer", "", "currency")
    assert not is_derivatives_ledger_result("trade", "tradespot", "currency")


@pytest.mark.parametrize(
    "amount,fee",
    [
        ("0.0000000002", "0.0000000000"),
        ("0.0000000102", "0.0000000020"),
        ("0.00000156", "0"),
        ("1", "0.99999999"),
    ],
)
def test_staking_reward_may_carry_a_fee(amount: str, fee: str) -> None:
    """Recognize a reward with and without a fee.

    Given: A staking entry with an empty subtype in the currency class.
    When: Its fee is zero or takes only a part of the credit.
    Then: It has the shape of a reward.
    """
    assert is_staking_reward("staking", "", "currency", amount, fee)


@pytest.mark.parametrize(
    "ledger_type,subtype,aclass,amount,fee",
    [
        ("deposit", "", "currency", "1", "0"),
        ("transfer", "", "currency", "1", "0"),
        ("earn", "reward", "currency", "1", "0"),
        ("staking", "stakingfromspot", "currency", "1", "0"),
        ("staking", "bonding", "currency", "1", "0"),
        ("Staking", "", "currency", "1", "0"),
        ("staking", "", "tokenized_asset", "1", "0"),
        ("staking", "", "", "1", "0"),
        ("staking", "", "currency", "0", "0"),
        ("staking", "", "currency", "-1", "0"),
        ("staking", "", "currency", "1", "-0.1"),
        ("staking", "", "currency", "1", "1.00"),
        ("staking", "", "currency", "1", "1.01"),
        ("staking", "", "currency", "NaN", "0"),
        ("staking", "", "currency", "Infinity", "0"),
        ("staking", "", "currency", "1e3", "0"),
        ("staking", "", "currency", "1", ""),
        ("staking", "", "currency", " 1", "0"),
        ("staking", "", "currency", "1\n", "0"),
        ("staking", "", "currency", "1", "0." + "0" * 63),
    ],
)
def test_other_entries_are_no_staking_reward(
    ledger_type: str, subtype: str, aclass: str, amount: str, fee: str
) -> None:
    """Refuse every entry that misses one part of the shape.

    Given: An entry with another type, subtype or class, no remaining credit, or a malformed number.
    When: Its shape is checked.
    Then: It is no reward, and the check raises nothing.
    """
    assert not is_staking_reward(ledger_type, subtype, aclass, amount, fee)


def _claim(
    amount: str, *, asset: str = "EUR", detected: str | None = None, current: str | None = None
) -> FundingClaim:
    """Build one unconfirmed entry."""
    return FundingClaim(
        asset,
        Decimal(amount),
        None if detected is None else Decimal(detected),
        None if current is None else Decimal(current),
    )


def test_pending_funds_never_help() -> None:
    """Take unconfirmed deposits out of the equity and ignore withdrawals.

    Given: A 30 EUR deposit, a BTC deposit that gained value, a withdrawal and its cancellation.
    When: The pending funds are valued and the loss is computed.
    Then: Every incoming amount counts at its highest value and no outgoing one is credited.
    """
    claims = [_claim("30"), _claim("0.001", asset="BTC", detected="48", current="50")]
    assert pending_incoming_eur(claims) == 80
    assert pending_incoming_eur([_claim("-20")]) == 0
    assert pending_incoming_eur([_claim("-20"), _claim("20")]) == 20
    assert pending_incoming_eur([_claim("1", asset="NEW")]) is None
    assert loss_eur(Decimal(100), Decimal(130), Decimal(30)) == 0
    assert loss_eur(Decimal(100), Decimal(80), Decimal(0)) == 20


@pytest.mark.parametrize(
    "claim,floor",
    [
        (_claim("30"), "30"),
        (_claim("-30"), "-30"),
        (_claim("1", asset="BTC", detected="48", current="50"), "50"),
        (_claim("-1", asset="BTC", detected="-48", current="-50"), "-48"),
        (_claim("1", asset="NEW"), "0"),
        (_claim("-1", asset="NEW"), "0"),
        (FundingClaim("EUR", Decimal(-30), None, None, before_anchor=True), "0"),
        (FundingClaim("EUR", Decimal(30), None, None, before_anchor=True), "30"),
    ],
)
def test_confirmed_amount_cannot_grant_budget(claim: FundingClaim, floor: str) -> None:
    """Bound a confirmed amount so that the loss cannot shrink.

    Given: Incoming and outgoing entries with known, unknown and changing values.
    When: The lowest acceptable amount is computed.
    Then: Incoming funds count in full and outgoing ones at their smallest proven value.
    """
    assert confirmation_floor_eur(claim) == Decimal(floor)


@pytest.mark.parametrize("value", ["0", "-1", "50.01", "NaN", "Infinity", "fifty", ""])
def test_invalid_limit_means_fifty(value: str) -> None:
    """Refuse an invalid limit on write and fall back to 50 EUR on read.

    Given: Values outside the domain.
    When: An admin sets one, or a stored one is read.
    Then: The write fails and enforcement uses 50 EUR.
    """
    with pytest.raises(ValueError, match="loss limit"):
        parse_loss_limit(value)
    assert effective_loss_limit(value) == MAX_LOSS_LIMIT_EUR


def test_valid_limits() -> None:
    """Accept the whole documented range.

    Given: The largest, a small and a missing limit.
    When: They are read.
    Then: The stored value applies and a missing one means 50.
    """
    assert effective_loss_limit("50") == 50
    assert effective_loss_limit(" 0.01 ") == Decimal("0.01")
    assert effective_loss_limit(None) == 50


def test_halt_reason_names_the_numbers_and_fits() -> None:
    """Explain the halt within the latch column.

    Given: A breached limit with no holdings, one holding and very many.
    When: The reason is written.
    Then: It names loss, limit, anchor and holdings in at most 256 characters.
    """
    numbers = Decimal("50.126"), Decimal(50), Decimal(100)
    assert halt_reason(*numbers, []) == (
        "Loss 50.13 EUR reached the limit of 50.00 EUR. Anchor 100.00 EUR. "
        "Holdings: none besides EUR"
    )
    held = account_holdings(_balances(EUR="5", BTC="0.00100"), {})
    assert halt_reason(*numbers, held).endswith("Holdings: 0.001 BTC")
    many = [Holding(f"ASSET{index}", Decimal(1), None) for index in range(60)]
    long = halt_reason(*numbers, many)
    assert len(long) == 256
    assert long.endswith("...")


def test_negative_cash_repaid_to_omitted_zero() -> None:
    """Treat absent EUR as zero.

    Given a cash debit,
    When repayment removes the balance,
    Then match the ledger zero.
    """
    assert not has_unexplained_inflow(_balances(EUR="-10"), {}, {}, [_posting("EUR", 1, "10", "0")])


def test_backward_clock_is_not_a_confirming_sample() -> None:
    """Reject negative elapsed time across restarts.

    Given no shared timer,
    When a sample predates a breach,
    Then start a new window.
    """
    assert breach_verdict(Decimal(50), Decimal(50), _NOW, _NOW + timedelta(seconds=1)) == "breach"


def _posting(
    asset: str, tick: int, change: str, balance: str, trade: str | None = None
) -> LedgerBalance:
    """Describe one posting and its balance after fees."""
    return LedgerBalance(asset, Decimal(tick), Decimal(balance), Decimal(change), trade)


@pytest.mark.parametrize("scenario", ["two_buys", "partial_sale", "sold_deposit"])
def test_trace_every_trade_back_to_prior_balances(scenario: str) -> None:
    """Require the missing credit even when the last trade alone balances.

    Given an unpublished deposit,
    When the wallet buys twice, sells part or sells the deposit for EUR,
    Then only the ledger containing the deposit reconciles.
    """
    previous = _balances(EUR="100")
    deposit = _posting("EUR", 1, "50", "150")
    entries = [_posting("BTC", 2, "1", "1", "T1"), _posting("EUR", 2, "-50", "100", "T1")]
    if scenario == "two_buys":
        current = _balances(EUR="99.80", BTC="1.01")
        entries += [
            _posting("BTC", 3, "0.01", "1.01", "T2"),
            _posting("EUR", 3, "-0.20", "99.80", "T2"),
        ]
    elif scenario == "partial_sale":
        current = _balances(EUR="104", BTC="0.8")
        entries += [_posting("BTC", 3, "-0.2", "0.8", "S"), _posting("EUR", 3, "4", "104", "S")]
    else:
        previous, current = _balances(BTC="1"), _balances(BTC="1", EUR="50")
        deposit = _posting("BTC", 1, "1", "2")
        entries = [_posting("BTC", 2, "-1", "1", "S"), _posting("EUR", 2, "50", "50", "S")]
    marks = {"BTC": AssetMark(Decimal(50))}
    assert has_unexplained_inflow(previous, current, marks, entries)
    assert not has_unexplained_inflow(previous, current, marks, [deposit, *entries])


@pytest.mark.parametrize("cash", ["50.009", "50.01"])
def test_trade_chain_tolerates_priced_rounding(cash: str) -> None:
    """Apply the cent tolerance to a payment too.

    Given a reconciled buy,
    When a sampled balance differs by up to one cent,
    Then rounding alone does not invalidate it.
    """
    entries = [_posting("BTC", 1, "0.001", "0.001", "T"), _posting("EUR", 1, "-50", "50", "T")]
    previous = _balances(EUR="100")
    assert not has_unexplained_inflow(
        previous, _balances(EUR=cash, BTC="0.001"), {"BTC": _BTC}, entries
    )
    assert has_unexplained_inflow(
        previous, _balances(EUR="50.011", BTC="0.001"), {"BTC": _BTC}, entries
    )


def test_missing_intermediate_posting_on_grown_asset() -> None:
    """Check the entire acquisition history even without a visible purchase.

    Given a ledger with the right closing balance,
    When an earlier credit is missing,
    Then the newer deposit alone cannot make the inflow trustworthy.
    """
    assert has_unexplained_inflow(
        _balances(EUR="100"), _balances(EUR="125"), {}, [_posting("EUR", 2, "5", "125")]
    )


def test_payment_chain_follows_intermediate_asset() -> None:
    """Trace a purchase whose funding was converted first.

    Given an unreported deposit converted through an intermediate asset,
    When the intermediate asset ends flat,
    Then the original debit must also reconcile.
    """
    before = _balances(EUR="100")
    after = _balances(EUR="100", BTC="1")
    entries = [
        _posting("EUR", 2, "-40", "100", "E"),
        _posting("ETH", 2, "2", "2", "E"),
        _posting("ETH", 3, "-2", "0", "B"),
        _posting("BTC", 3, "1", "1", "B"),
    ]
    prices = {"BTC": AssetMark(Decimal(40))}
    assert has_unexplained_inflow(before, after, prices, entries)
    entries.append(_posting("EUR", 1, "40", "140"))
    assert not has_unexplained_inflow(before, after, prices, entries)


def test_stale_price_cannot_relax_ledger_rounding() -> None:
    """Treat stale inventory as unpriced when reconciling its balance.

    Given an increase and a ledger off by one unit,
    When a stale mark makes the discrepancy look smaller than one cent,
    Then an exact quantity match is still required.
    """
    marks = {"NEW": AssetMark(Decimal("0.001"), stale=True)}
    ledger = [_posting("NEW", 1, "5999", "5999")]
    assert has_unexplained_inflow({}, _balances(NEW="6000"), marks, ledger)


_LONG_ANCHOR = Decimal("10367.0028047347051767094214270204842")


@pytest.mark.parametrize(
    "amounts,expected",
    [
        ((Decimal(0),), _LONG_ANCHOR),
        ((Decimal(10),), Decimal("10377.0028047347051767094214270204842")),
        ((Decimal("-1E-60"),), None),
        ((Decimal("1E-60"),), None),
        ((Decimal(10), Decimal("-1E-60")), None),
        ((Decimal("9E+999999"), Decimal("9E+999999")), None),
    ],
)
def test_anchor_moves_at_reading_precision(
    amounts: tuple[Decimal, ...], expected: Decimal | None
) -> None:
    """Keep every digit of a reading and refuse an amount that would vanish.

    Given an anchor sealed from a USD-priced reading with 37 digits,
    When funding of nothing, of 10 EUR, of a vanishing sliver or of an overflow is confirmed,
    Then the exact amounts move it and the others are refused.
    """
    assert adjusted_anchor_eur(_LONG_ANCHOR, amounts) == expected


def test_anchor_from_a_tiny_amount_stays_adjustable() -> None:
    """A tiny first amount cannot block every later confirmation.

    Given an anchor of zero,
    When a tiny amount is confirmed and then 10 EUR,
    Then the second move rounds upwards instead of failing.
    """
    tiny = adjusted_anchor_eur(Decimal(0), (Decimal("1E-100"),))
    assert tiny == Decimal("1E-100")
    moved = adjusted_anchor_eur(tiny, (Decimal(10),))
    assert moved is not None and Decimal(10) < moved < Decimal("10.0000001")


def test_loss_keeps_reading_precision() -> None:
    """Round the loss upwards instead of to 28 digits.

    Given an anchor with 41 significant digits,
    When the loss is measured,
    Then no digit is lost.
    """
    anchor = Decimal("10000000000.000000000000000000000000000001")
    assert loss_eur(anchor, Decimal("0.5"), Decimal(0)) == Decimal(
        "9999999999.500000000000000000000000000001"
    )


def _post(asset: str, at: str, balance: str, change: str) -> LedgerBalance:
    """One posting with the balance it left."""
    return LedgerBalance(asset, Decimal(at), Decimal(balance), Decimal(change))


def test_ledger_cut_follows_the_balances() -> None:
    """Place the last valid sample after every posting it already contains.

    Given a pre-sample allocation and deallocation debit, and a later credit,
    When the sample's balances are located within its read bounds,
    Then the cut lies after the debit, with tied postings in either order.
    """
    entries = (
        _post("EUR", "100.3", "40", "-60"),
        _post("EUR.F", "100.3", "60", "60"),
        _post("EUR.F", "100.6", "0", "-60"),
        _post("EUR", "120", "100", "60"),
    )
    previous = _balances(EUR="40")
    assert ledger_cut(entries, previous, {}, (Decimal(95), Decimal(106))) == Decimal("100.6")
    assert ledger_cut(entries, previous, {}, (Decimal(95), Decimal(100))) is None
    tied = (_post("EUR", "100", "70", "-10"), _post("EUR", "100", "80", "-20"))
    assert ledger_cut(tied, _balances(EUR="100"), {}, (Decimal(90), Decimal(99))) == 90
    assert ledger_cut(tied, _balances(EUR="80"), {}, (Decimal(90), Decimal(101))) == 100
