"""Verify Kraken spot balance resilience, Earn valuation, and LiveLoss parity (#612)."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_loss_account import read_marks
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_loss_risk import account_holdings
from snapper.core.live_loss_risk import holds_assets
from snapper.core.live_loss_risk import read_equity
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import UNNAMED_WALLET_ASSET
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSpotTotals
from snapper.core.live_wallet_risk import spot_valuation_asset
from snapper.core.live_wallet_risk import uncovered_quantity
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.models import Candle
from snapper.data.models import LiveWalletObservation
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_pair
from tests.application.trade.test_live_wallet_admission import _fx
from tests.application.trade.test_live_wallet_admission import wallet_case as _wallet_case
from tests.application.trade.test_live_wallet_admission import wallet_clock as _wallet_clock


@pytest.fixture(autouse=True)
def balance_wallet_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep wallet module clocks synchronized with settlement advances."""
    _wallet_clock.__wrapped__(monkeypatch)


@pytest.fixture
async def wallet_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Provide an isolated SQLite live wallet fixture with BTC-EUR at 100 EUR."""
    async for case in _wallet_case.__wrapped__(tmp_path, monkeypatch):
        yield case


def test_spot_valuation_asset_maps_only_documented_earn_suffixes() -> None:
    """Map documented Kraken Earn suffixes without blind suffix stripping or EUR.HOLD aliasing.

    Given: Canonical Earn, held, fee, and bare-suffix balance currency codes.
    When: Each currency code is mapped through spot_valuation_asset.
    Then: Only documented Earn suffixes map to the base asset while held and fee codes stay exact.
    """
    assert spot_valuation_asset("BTC.F") == "BTC"
    assert spot_valuation_asset("ETH.S") == "ETH"
    assert spot_valuation_asset("SOL.M") == "SOL"
    assert spot_valuation_asset("USD.B") == "USD"
    assert spot_valuation_asset("EUR.F") == "EUR"
    assert spot_valuation_asset("EUR.HOLD") == "EUR.HOLD"
    assert spot_valuation_asset("BTC.HOLD") == "BTC.HOLD"
    assert spot_valuation_asset("KFEE") == "KFEE"
    assert spot_valuation_asset(".F") == ".F"


def test_wallet_decimal_rejects_invalid_strings_as_value_error() -> None:
    """Convert InvalidOperation on non-numeric strings into ValueError.

    Given: A non-numeric string quantity from a raw balance or persisted document.
    When: wallet_decimal validates the quantity.
    Then: A ValueError is raised without leaking InvalidOperation.
    """
    with pytest.raises(ValueError, match="Invalid wallet quantity"):
        wallet_decimal("not-a-number")


async def test_earn_balances_count_exposure_once_without_covering_spot_exits(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep Earn balances separate from available spot funds while pricing exposure once.

    Given: 0.05 spot BTC, 0.70 BTC.F, 0.1 ETH.S, 10 USD.F, and 50 EUR.F (93 EUR exposure).
    When: Orders test the 100 EUR cap and spot exit coverage on BTC and ETH.
    Then: Exposure counts 93 EUR once, 0.05 BTC sell is covered, larger BTC/ETH sells refuse.
    """
    await _add_pair(wallet_case, "ETH", "EUR", 100.0)
    _fx(monkeypatch, wallet_case, 0.8)
    wallet_case.venue.balances = {
        "ZEUR": "200",
        "EUR.F": "50",
        "XXBT": "0.05",
        "XBT.F": "0.70",
        "ETH.S": "0.1",
        "USD.F": "10",
    }
    totals = await wallet_case.client.read_wallet_spot_totals()
    assert totals == WalletSpotTotals(
        {
            "EUR.F": Decimal("50"),
            "BTC": Decimal("0.05"),
            "BTC.F": Decimal("0.70"),
            "ETH.S": Decimal("0.1"),
            "USD.F": Decimal("10"),
        },
        {},
    )
    await wallet_case.gate().refresh()

    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.07001))

    uncovered_btc_cap_breach = wallet_case.request(0.15, OrderSideEnum.SELL)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(uncovered_btc_cap_breach)

    uncovered_btc_submit = wallet_case.request(0.06, OrderSideEnum.SELL)
    await wallet_case.command(uncovered_btc_submit)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_NOT_COVERED):
        await wallet_case.gate().submit(uncovered_btc_submit)

    wallet_case.venue.balances["XXBT"] = "0.12"
    await wallet_case.gate().refresh()
    covered_btc_sell = wallet_case.request(0.05, OrderSideEnum.SELL)
    await wallet_case.command(covered_btc_sell)
    await wallet_case.gate().submit(covered_btc_sell)
    wallet_case.venue.accept(wallet_case.venue.sent())

    staked_only_eth_sell = replace(
        wallet_case.request(0.05, OrderSideEnum.SELL),
        symbol="ETH-EUR",
    )
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(staked_only_eth_sell)


@pytest.mark.parametrize(
    "extra_balances,expected_asset",
    [
        ({"EUR.HOLD": "25.00"}, "EUR.HOLD"),
        ({"KFEE": "10"}, "KFEE"),
        ({"XBT.HOLD": "0.05"}, "BTC.HOLD"),
    ],
)
async def test_unpriced_nonzero_balances_refuse_buys_but_permit_covered_exits(
    wallet_case: WalletCase,
    extra_balances: dict[str, str],
    expected_asset: str,
) -> None:
    """Refuse exposure-increasing orders on nonzero EUR.HOLD/KFEE while allowing covered exits.

    Given: Zero EUR.HOLD/KFEE first, then a nonzero unpriced balance alongside 0.3 spot BTC.
    When: A snapshot runs, followed by a BTC buy and a covered 0.3 BTC sell.
    Then: Zero rows admit buys, nonzero rows refuse buys naming the asset, and covered exits send.
    """
    wallet_case.venue.balances = {"ZEUR": "500", "EUR.HOLD": "0.0000", "KFEE": "0", "XXBT": "0.3"}
    await wallet_case.gate().refresh()
    assert await wallet_case.command(wallet_case.request(0.1))

    wallet_case.venue.balances = {"ZEUR": "500", "XXBT": "0.3", **extra_balances}
    await wallet_case.gate().refresh()

    with pytest.raises(CapsViolationError) as refusal:
        await wallet_case.command(wallet_case.request(0.1))
    assert refusal.value.cap_type == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert expected_asset in refusal.value.detail

    covered_exit = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(covered_exit)
    await wallet_case.gate().submit(covered_exit)


async def test_nonzero_dust_requires_fresh_mark_for_buys_without_blocking_covered_exit(
    wallet_case: WalletCase,
) -> None:
    """Price tiny nonzero dust with fresh marks and fail closed when the dust mark goes stale.

    Given: A wallet holding 0.3 BTC and tiny 0.00001 ETH dust with a fresh ETH-EUR mark.
    When: The ETH-EUR mark becomes stale before a new buy and a covered BTC exit.
    Then: The buy refuses naming ETH while the covered BTC exit still admits and sends.
    """
    eth_instrument_id = await _add_pair(wallet_case, "ETH", "EUR", 2000.0)
    wallet_case.venue.balances = {"ZEUR": "500", "XXBT": "0.3", "XETH": "0.00001"}
    await wallet_case.gate().refresh()
    assert await wallet_case.command(wallet_case.request(0.1))

    stale_open = datetime.now(UTC) - timedelta(minutes=30)
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(Candle)
            .where(Candle.instrument_public_id == eth_instrument_id)
            .values(open_at=stale_open)
        )
        await session.commit()

    with pytest.raises(CapsViolationError) as refusal:
        await wallet_case.command(wallet_case.request(0.1))
    assert refusal.value.cap_type == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert "ETH" in refusal.value.detail

    covered_exit = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(covered_exit)
    await wallet_case.gate().submit(covered_exit)


@pytest.mark.parametrize(
    "bad_balances,expected_key",
    [
        ({"XETH": "-0.01"}, "ETH"),
        ({"XETH": "bad"}, "ETH"),
        ({"XETH ": "0.2"}, "ETH"),
        ({"XXBT": "0.3", "XETH": "0.2", "ETH": "0"}, "ETH"),
        ({"ZEUR": "100", "EUR": "0"}, "EUR"),
        ({"ZEUR": "NaN"}, "EUR"),
        ({"": "0"}, UNNAMED_WALLET_ASSET),
        ({"   ": "1"}, UNNAMED_WALLET_ASSET),
        ({"EUR.": "1"}, "EUR"),
        ({".F": "1"}, UNNAMED_WALLET_ASSET),
        ({"EUR.HOLD.X": "1"}, UNNAMED_WALLET_ASSET),
        ({"XETH XXBT": "-1"}, UNNAMED_WALLET_ASSET),
        ({"XX BT": "-1"}, UNNAMED_WALLET_ASSET),
    ],
)
async def test_corrupt_or_duplicate_balance_rows_isolate_to_unresolved(
    wallet_case: WalletCase,
    bad_balances: dict[str, str],
    expected_key: str,
) -> None:
    """Isolate corrupt, negative, duplicate, or CCXT-truncatable keys into unresolved.

    Given: Clean 0.3 XXBT balance paired with a corrupt, duplicate, or ambiguous raw balance row.
    When: KrakenExchangeClient reads wallet spot totals.
    Then: The faulty currency key lands only in unresolved while clean BTC stays held.
    """
    payload = {"XXBT": "0.3", **bad_balances}
    totals = await _read_totals_with_payload(wallet_case, payload)
    assert expected_key in totals.unresolved
    assert expected_key not in totals.held
    assert totals.held.get("BTC") == Decimal("0.3")


async def test_non_string_settlement_and_ccxt_none_currency_fail_closed(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Handle boolean settlement payloads and CCXT currency-code degradation fail-closed.

    Given: A boolean ZEUR private payload and a degraded CCXT safe_currency_code returning None.
    When: Spot totals and LiveLoss account balances are read from the client.
    Then: Spot totals classify EUR and unnamed asset as unresolved and LiveLoss raises ValueError.
    """
    monkeypatch.setattr(
        wallet_case.client,
        "_read_oneshot_private_result",
        AsyncMock(return_value={"ZEUR": True}),
    )
    totals = await wallet_case.client.read_wallet_spot_totals()
    assert "EUR" in totals.unresolved
    with pytest.raises(ValueError, match="Nonfinite Kraken balance"):
        await wallet_case.client.read_account_balances()

    monkeypatch.setattr(
        wallet_case.client,
        "_read_oneshot_private_result",
        wallet_case.venue.answer,
    )
    monkeypatch.setattr(wallet_case.client._ccxt_client, "safe_currency_code", lambda _raw: None)
    wallet_case.venue.balances = {"XXBT": "0.5"}
    degraded = await wallet_case.client.read_wallet_spot_totals()
    assert UNNAMED_WALLET_ASSET in degraded.unresolved
    assert degraded.held == {}


@pytest.mark.parametrize(
    "ambiguous_balances",
    [
        {"XXBT": "0.3", "BTC ": "0", "ZEUR": "500"},
        {"BTC ": "0", "XXBT": "0.3", "ZEUR": "500"},
        {"XXBT ": "0.3", "ZEUR": "500"},
        {"XXBT": "0.3", "": "0", "ZEUR": "500"},
        {"XXBT": "0.3", "XETH XXBT": "-1", "ZEUR": "500"},
        {"XXBT": "0.3", "XX BT": "-1", "ZEUR": "500"},
    ],
)
async def test_malformed_alias_collision_refuses_presend_in_both_orders_and_matches_roundtrip(
    wallet_case: WalletCase,
    ambiguous_balances: dict[str, str],
) -> None:
    """Refuse presend when a malformed alias or nameless row taints BTC in either order.

    Given: An admitted 0.2 BTC-EUR sell and a presend Balance read with a colliding or nameless key.
    When: Spot totals round-trip through WalletEvidence and presend submit runs.
    Then: Held BTC becomes unproven in both representations and submit refuses with zero venue sends.
    """
    wallet_case.venue.balances = {"XXBT": "0.3", "ZEUR": "500"}
    await wallet_case.gate().refresh()
    sell = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(sell)

    wallet_case.venue.balances = ambiguous_balances
    totals = await wallet_case.client.read_wallet_spot_totals()
    in_memory = WalletEvidence(totals.held, {}, (), totals.unresolved)
    round_tripped = WalletEvidence.from_document(in_memory.document())
    terms = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal("0.2"), Decimal("100"), None)
    assert in_memory.held(("BTC", "spot")) == Decimal(0)
    assert round_tripped.held(("BTC", "spot")) == Decimal(0)
    assert uncovered_quantity(in_memory, terms, []) == uncovered_quantity(round_tripped, terms, [])
    assert uncovered_quantity(in_memory, terms, []) == Decimal("0.2")

    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_NOT_COVERED):
        await wallet_case.gate().submit(sell)
    assert wallet_case.venue.create_order.await_count == 0


async def test_unrelated_malformed_alias_still_permits_covered_btc_exit(
    wallet_case: WalletCase,
) -> None:
    """Keep unrelated identifiable malformed aliases isolated so covered BTC exits proceed.

    Given: An admitted 0.2 BTC-EUR sell covered by 0.3 BTC and a malformed XETH row at presend.
    When: The gate submits the covered BTC sell.
    Then: Unrelated ETH stays isolated in unresolved and the covered BTC exit is sent once.
    """
    wallet_case.venue.balances = {"XXBT": "0.3", "ZEUR": "500"}
    await wallet_case.gate().refresh()
    sell = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(sell)

    wallet_case.venue.balances = {"XXBT": "0.3", "XETH ": "bad", "ZEUR": "500"}
    await wallet_case.gate().submit(sell)
    assert wallet_case.venue.create_order.await_count == 1


@pytest.mark.parametrize(
    "corrupt_balances",
    [
        {"ZEUR": "480", "XXBT ": "bad"},
        {"ZEUR": "480", "XXBT.": "0.6"},
        {"ZEUR": "480", "": "0.6"},
        {"ZEUR": "480", "XETH XXBT": "-1"},
        {"ZEUR": "480", "XX BT": "-1"},
    ],
)
async def test_malformed_or_unidentifiable_balance_keeps_filled_reservation_open(
    wallet_case: WalletCase,
    corrupt_balances: dict[str, str],
) -> None:
    """Withhold settlement and closure when malformed or nameless rows hide the traded asset.

    Given: A filled 0.2 BTC-EUR buy followed by corrupt or nameless balance snapshots past delay.
    When: Reconciliation runs on the corrupt snapshots and later on two clean snapshots.
    Then: Corrupt snapshots keep the reservation unsettled until two clean reads settle and close it.
    """
    wallet_case.venue.balances = {"ZEUR": "500", "XXBT": "0.4"}
    await wallet_case.gate().refresh()
    order = wallet_case.request(0.2)
    txid = await wallet_case.place(order)
    wallet_case.venue.finish(txid, "0.2")

    wallet_case.venue.balances = corrupt_balances
    await wallet_case.gate().refresh()
    await wallet_case.refresh_after(61)
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(order.client_order_id) == {"started", "terminal"}

    wallet_case.venue.balances = {"ZEUR": "480", "XXBT": "0.6"}
    await wallet_case.refresh_after(11)
    assert "settled" in await wallet_case.facts(order.client_order_id)
    assert "closed" not in await wallet_case.facts(order.client_order_id)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(order.client_order_id)


async def _read_totals_with_payload(
    wallet_case: WalletCase, payload: dict[str, str]
) -> WalletSpotTotals:
    """Read spot totals from a raw Balance payload on the fixture client."""
    wallet_case.venue.balances = payload
    return await wallet_case.client.read_wallet_spot_totals()


async def test_unrelated_unresolved_asset_allows_btc_exit_and_settlement_but_blocks_buy(
    wallet_case: WalletCase,
) -> None:
    """Allow covered BTC exits and BTC reservation settlement while ETH is unresolved.

    Given: A filled 0.2 BTC-EUR buy and snapshots carrying negative XETH alongside clean BTC/EUR.
    When: Settlement runs and the wallet attempts a new BTC buy and a covered BTC sell.
    Then: BTC settles and closes, persisted ETH round-trips unresolved, buys refuse, and exits send.
    """
    wallet_case.venue.balances = {"ZEUR": "500", "XXBT": "0.4"}
    await wallet_case.gate().refresh()
    order = wallet_case.request(0.2)
    txid = await wallet_case.place(order)
    wallet_case.venue.finish(txid, "0.2")

    wallet_case.venue.balances = {"ZEUR": "480", "XXBT": "0.6", "XETH": "-0.01"}
    await wallet_case.gate().refresh()
    await wallet_case.refresh_after(61)
    assert "settled" in await wallet_case.facts(order.client_order_id)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(order.client_order_id)

    async with wallet_case.primary.session() as session:
        latest = await session.scalar(
            select(LiveWalletObservation)
            .where(LiveWalletObservation.wallet_id == wallet_case.credential.wallet_public_id)
            .order_by(LiveWalletObservation.id.desc())
        )
    assert latest is not None and latest.evidence is not None
    raw_inventory = latest.evidence["inventory"]
    raw_unresolved = latest.evidence["unresolved"]
    assert isinstance(raw_inventory, dict) and raw_inventory["ETH"] is None
    assert isinstance(raw_unresolved, dict) and "ETH" in raw_unresolved
    decoded = WalletEvidence.from_document(latest.evidence)
    assert decoded.unresolved == raw_unresolved
    assert "ETH" not in decoded.inventory

    with pytest.raises(CapsViolationError) as refusal:
        await wallet_case.command(wallet_case.request(0.1))
    assert refusal.value.cap_type == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert "ETH" in refusal.value.detail

    covered_exit = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(covered_exit)
    await wallet_case.gate().submit(covered_exit)


def test_wallet_evidence_agrees_checks_every_leg_and_rejects_conflicting_document() -> None:
    """Refuse agreement when base, quote, or settlement currency is unresolved.

    Given: Clean and leg-unresolved WalletEvidence snapshots plus conflicting unresolved documents.
    When: Agreement is evaluated across cash and margin terms and conflicting documents decode.
    Then: Traded or settlement leg faults refuse cash agreement and overlapping balances raise.
    """
    clean = WalletEvidence({"BTC": Decimal("0.5"), "USD": Decimal("100")}, {})
    usd_broken = WalletEvidence({"BTC": Decimal("0.5")}, {}, (), {"USD": "duplicate"})
    eur_broken = WalletEvidence({"BTC": Decimal("0.5")}, {}, (), {"EUR": "duplicate"})
    eth_broken = WalletEvidence(
        {"BTC": Decimal("0.5"), "USD": Decimal("100")}, {}, (), {"ETH": "negative"}
    )

    btc_usd = WalletOrderTerms("BTC-USD", "sell", "limit", Decimal("0.1"), Decimal("100"), None)
    btc_eur = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal("0.1"), Decimal("100"), None)
    margin_btc = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal("0.1"), Decimal("100"), 2)

    assert not clean.agrees(usd_broken, btc_usd)
    assert not usd_broken.agrees(clean, btc_usd)
    assert not clean.agrees(eur_broken, btc_eur)
    assert clean.agrees(eth_broken, btc_usd)
    assert clean.agrees(eth_broken, btc_eur)
    assert clean.agrees(usd_broken, margin_btc)

    bad_doc = clean.document()
    bad_doc["unresolved"] = {"BTC": "duplicate"}
    with pytest.raises(ValueError, match="Unresolved wallet asset BTC also has a balance"):
        WalletEvidence.from_document(bad_doc)
    with pytest.raises(ValueError, match="Unresolved wallet asset BTC also has a balance"):
        WalletSpotTotals({"BTC": Decimal("0.5")}, {"BTC": "duplicate"})
    with pytest.raises(ValueError, match="Unresolved wallet asset BTC also has a balance"):
        WalletEvidence({"BTC": Decimal("0.5")}, {}, (), {"BTC": "duplicate"})


async def test_undecodable_prior_snapshot_breaks_pair_fail_closed_without_failing_refresh(
    wallet_case: WalletCase,
) -> None:
    """Recover from a corrupt prior LiveWalletObservation without failing the new snapshot.

    Given: A persisted LiveWalletObservation whose JSON evidence was corrupted on disk.
    When: A subsequent wallet observation refresh and order admission run.
    Then: Refresh ignores the undecodable prior row fail-closed and writes a usable fresh snapshot.
    """
    await wallet_case.observation("0.3")
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(LiveWalletObservation)
            .where(LiveWalletObservation.wallet_id == wallet_case.credential.wallet_public_id)
            .values(evidence={"corrupt": True})
        )
        await session.commit()

    await wallet_case.observation("0.3")
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(LiveWalletObservation)
            .where(LiveWalletObservation.wallet_id == wallet_case.credential.wallet_public_id)
            .values(evidence=WalletEvidence({"EUR.HOLD": Decimal(0)}, {}).document())
        )
        await session.commit()
    assert await wallet_case.command(wallet_case.request(0.2))


@pytest.mark.parametrize(
    "bad_balances",
    [
        {"": "1"},
        {"   ": "0"},
        {"EUR.": "1"},
        {".F": "1"},
        {"EUR.HOLD.X": "1"},
        {"XXBT": "1", "XBT": "0"},
        {"ZEUR": "10", "EUR": "0"},
        {"XXBT": "not-a-number"},
    ],
)
async def test_read_account_balances_rejects_malformed_or_duplicate_codes_in_parity(
    wallet_case: WalletCase,
    bad_balances: dict[str, str],
) -> None:
    """Enforce identical currency-code validation in LiveLoss read_account_balances.

    Given: Malformed, empty, trailing-dot, duplicate-alias, or non-numeric Kraken Balance payloads.
    When: LiveLoss calls read_account_balances on the Kraken client.
    Then: Every invalid payload raises ValueError fail-closed.
    """
    wallet_case.venue.balances = bad_balances
    with pytest.raises(ValueError):
        await wallet_case.client.read_account_balances()


async def test_live_loss_and_wallet_valuation_parity_for_earn_and_eur_hold(
    wallet_case: WalletCase,
) -> None:
    """Verify LiveLoss and wallet admission agree on Earn pricing and nonzero EUR.HOLD refusal.

    Given: Kraken balances with spot, Earn, and zero EUR.HOLD first, then nonzero EUR.HOLD.
    When: LiveLoss reads marks and computes account equity readings.
    Then: Earn balances price at underlying marks while nonzero EUR.HOLD flags readings_disagree.
    """
    await _add_pair(wallet_case, "ETH", "EUR", 100.0)
    wallet_case.venue.balances = {
        "ZEUR": "40",
        "EUR.F": "20",
        "EUR.HOLD": "0",
        "XXBT": "0.1",
        "XBT.F": "0.2",
        "ETH.S": "0.1",
    }
    balances = await wallet_case.client.read_account_balances()
    marks = await read_marks(
        wallet_case.primary,
        wallet_case.credential.wallet_public_id,
        set(balances),
    )
    holdings = account_holdings(balances, marks)
    reading = read_equity(Decimal("100"), Decimal("0"), holdings)
    assert reading.invalid is None
    assert reading.own_eur == Decimal("100")

    wallet_case.venue.balances["EUR.HOLD"] = "25"
    held_balances = await wallet_case.client.read_account_balances()
    held_marks = await read_marks(
        wallet_case.primary,
        wallet_case.credential.wallet_public_id,
        set(held_balances),
    )
    assert "EUR.HOLD" not in held_marks
    held_holdings = account_holdings(held_balances, held_marks)
    assert holds_assets(held_holdings)
    assert read_equity(Decimal("125"), Decimal("0"), held_holdings).invalid == "readings_disagree"


async def test_supervised_cash_round_trip_with_earn_zero_hold_and_marked_dust(
    wallet_case: WalletCase,
) -> None:
    """Complete a cash BTC-EUR buy, settlement, and covered sell with Earn and zero EUR.HOLD.

    Given: Spot EUR, zero EUR.HOLD, Earn balances, and marked ETH dust on a live Kraken account.
    When: A cash BTC-EUR buy fills and closes, followed by a covered BTC-EUR sell that closes.
    Then: Both reservations settle and close cleanly across the full supervised round trip.
    """
    await _add_pair(wallet_case, "ETH", "EUR", 100.0)
    wallet_case.venue.balances = {
        "ZEUR": "500",
        "EUR.HOLD": "0.0000",
        "EUR.F": "50",
        "XBT.F": "0.2",
        "XETH": "0.01",
    }
    await wallet_case.gate().refresh()

    buy = wallet_case.request(0.2)
    buy_txid = await wallet_case.place(buy)
    wallet_case.venue.finish(buy_txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.gate().refresh()
    await wallet_case.refresh_after(61)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(buy.client_order_id)

    sell = wallet_case.request(0.2, OrderSideEnum.SELL)
    sell_txid = await wallet_case.place(sell)
    wallet_case.venue.finish(sell_txid, "0.2")
    wallet_case.venue.balances.pop("XXBT")
    await wallet_case.gate().refresh()
    await wallet_case.refresh_after(61)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(sell.client_order_id)
