"""An order that somebody placed on Kraken's own page doesn't freeze the live wallet."""

from collections.abc import Iterator
from dataclasses import replace

import pytest
from loguru import logger

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletUnreadableOrder
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from tests.application.trade import test_live_wallet_admission as wallet_admission_tests
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_pair
from tests.application.trade.test_live_wallet_admission import _stop
from tests.application.trade.test_live_wallet_admission import _store_cash_position
from tests.helpers.kraken_account import raw_order
from tests.helpers.kraken_account import raw_order_by_hand

wallet_case = wallet_admission_tests.wallet_case
wallet_clock = wallet_admission_tests.wallet_clock

_REASON = "Kraken working order status, units or attached order are unsupported"


def _by_hand(case: WalletCase, pair: str) -> JsonObject:
    """List a buy on the pair that Snapper can't read."""
    return raw_order_by_hand(replace(case.request(0.1), symbol=pair))


def _sale(case: WalletCase, base: str, amount: float = 0.2) -> ExchangeOrderRequest:
    """Prepare a sale of a held asset for euros."""
    return replace(case.request(amount, OrderSideEnum.SELL), symbol=f"{base}-EUR")


@pytest.fixture
async def two_assets(wallet_case: WalletCase) -> WalletCase:
    """Hold 0.3 BTC and 0.3 ETH, read before anybody else has placed an order."""
    await _add_pair(wallet_case, "ETH", "EUR", 100.0)
    await wallet_case.observation("0.3")
    wallet_case.venue.balances["ETH"] = "0.3"
    await wallet_case.gate().refresh()
    return wallet_case


@pytest.fixture
def warnings() -> Iterator[list[str]]:
    """Collect the warnings of the wallet modules."""
    seen: list[str] = []
    sink = logger.add(lambda line: seen.append(str(line)), level="WARNING", format="{message}")
    yield seen
    logger.remove(sink)


@pytest.mark.parametrize(("pair", "instrument"), [("ETH-EUR", "ETH-EUR"), ("NEWPAIR", None)])
async def test_account_read_names_the_order_beside_the_readable_ones(
    wallet_case: WalletCase, pair: str, instrument: str | None
) -> None:
    """The size of one foreign order is unknown, everything else is read.

    Given: An order of Snapper, and one placed by hand on a pair that is known or not.
    When: The adapter reads the open orders for the wallet and for the round trip.
    Then: The wallet gets both, the foreign one by its Kraken ID, its pair and the reason. The
        round trip has to prove that nothing else is open, so its read still fails.
    """
    client = wallet_case.client
    own = raw_order(wallet_case.request(0.2))
    wallet_case.venue.open = {"HAND": _by_hand(wallet_case, pair), "OWN": own}

    orders = await client.read_wallet_working_orders()
    assert [order.exchange_id for order in orders.readable] == ["OWN"]
    reason = _REASON if instrument else "Invalid live wallet order terms"
    assert orders.unreadable == (WalletUnreadableOrder("HAND", reason, instrument),)
    with pytest.raises(ValueError, match=f"^Cannot read Kraken order HAND: {reason}$"):
        await client.read_wallet_open_orders()


async def test_unreadable_order_with_a_client_id_still_fails_the_read(
    wallet_case: WalletCase,
) -> None:
    """Snapper gives every order a client ID, so this one may be its own.

    Given: An order that can't be read and that carries a client ID.
    When: The adapter reads the open orders for the wallet.
    Then: The read fails, and works again once Kraken lists nothing.
    """
    client = wallet_case.client
    wallet_case.venue.open = {"OWN": _by_hand(wallet_case, "ETH-EUR") | {"cl_ord_id": "sent"}}
    with pytest.raises(ValueError, match=f"^{_REASON}$"):
        await client.read_wallet_working_orders()

    wallet_case.venue.open.clear()
    assert await client.read_wallet_working_orders() == WalletWorkingOrders()


async def test_only_what_the_foreign_order_can_touch_waits(
    two_assets: WalletCase, warnings: list[str]
) -> None:
    """Kraken could reject the sale of an asset that the other order holds already.

    Given: Reserved sales of BTC and ETH and a reserved SOL buy. Then somebody places an
        ETH order by hand that Snapper can't read.
    When: All three orders are sent, and again after the foreign order is gone.
    Then: The BTC sale leaves at once. The ETH sale and the buy get refusals that a protective
        exit retries, and leave afterwards. The log names the foreign order and its pair.
    """
    case = two_assets
    btc, eth, buy = _sale(case, "BTC"), _sale(case, "ETH"), await case.other_buy(0.1, "SOL")
    for request in (btc, eth, buy):
        await case.command(request)
    case.venue.open["HAND"] = _by_hand(case, "ETH-EUR")

    await case.gate().submit(btc)
    case.venue.accept(case.venue.sent())
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await case.gate().submit(eth)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE) as buying:
        await case.gate().submit(buy)
    assert buying.value.detail == f"order HAND: {_REASON}"
    assert case.venue.create_order.await_count == 1
    named = f"Kraken order HAND on ETH-EUR can't be read and blocks new exposure: {_REASON}\n"
    assert named in warnings

    del case.venue.open["HAND"]
    for request in (eth, buy):
        await case.gate().submit(request)
        assert case.venue.sent().client_order_id == request.client_order_id
        case.venue.accept(case.venue.sent())


@pytest.mark.parametrize("pair", ["ETH-EUR", "NEWPAIR"])
async def test_new_order_beside_a_foreign_order_needs_an_untouched_holding(
    two_assets: WalletCase, pair: str
) -> None:
    """The check before the reservation uses the last account reading, which works again.

    Given: An account reading with an order placed by hand on ETH, or on an unknown pair.
    When: New sales of BTC and ETH and a new buy are admitted.
    Then: Only the BTC sale beside the ETH order is. An order on an unknown pair can hold any
        asset, so all three wait for it.
    """
    case = two_assets
    case.venue.open["HAND"] = _by_hand(case, pair)
    await case.refresh_after(11)
    buy = await case.other_buy(0.1, "SOL")

    refused = [_sale(case, "ETH"), buy]
    if pair == "ETH-EUR":
        await case.command(_sale(case, "BTC"))
    else:
        refused.append(_sale(case, "BTC"))
    for request in refused:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await case.command(request)


async def test_stop_lets_the_exit_of_an_untouched_holding_through(two_assets: WalletCase) -> None:
    """A stopped wallet can still sell what the foreign order can't hold.

    Given: A stop, 0.3 BTC and an order placed by hand, first on ETH and then on BTC.
    When: A BTC sale is admitted beside each of them.
    Then: The first one passes. The second one waits as a reduction that isn't proven yet.
    """
    case = two_assets
    await _store_cash_position(case, 0.3)
    case.venue.open["HAND"] = _by_hand(case, "ETH-EUR")
    await case.refresh_after(11)
    await _stop(case.rival)
    await case.command(_sale(case, "BTC", 0.1))

    case.venue.open["HAND"] = _by_hand(case, "BTC-USD")
    await case.refresh_after(11)
    with pytest.raises(CapsViolationError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await case.command(_sale(case, "BTC", 0.1))


async def test_own_order_settles_while_the_foreign_order_works(two_assets: WalletCase) -> None:
    """Before, one such order stopped every reservation of the wallet from closing.

    Given: A BTC sale of Snapper that Kraken has filled, and an ETH order placed by hand.
    When: The wallet is read twice after the settlement delay.
    Then: The reservation closes. The stored snapshots keep the name of the foreign order.
    """
    case = two_assets
    sale = _sale(case, "BTC")
    txid = await case.place(sale)
    case.venue.open["HAND"] = _by_hand(case, "ETH-EUR")
    case.venue.finish(txid, "0.2")
    case.venue.balances["XXBT"] = "0.1"
    for _ in range(3):
        await case.refresh_after(100)
    assert "closed" in await case.facts(sale.client_order_id)

    async with case.primary.session() as session:
        store = LiveWalletStore(session, case.credential.wallet_public_id)
        evidence = (await store.fresh_snapshot()).evidence
    assert evidence.unreadable_orders == (WalletUnreadableOrder("HAND", _REASON, "ETH-EUR"),)
    assert evidence.orders == () and evidence.shows_open_orders
