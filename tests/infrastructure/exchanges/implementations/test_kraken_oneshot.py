"""Verify Kraken's authenticated evidence for one-shot spot cash orders."""

import errno
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import pytest

from snapper.infrastructure.exchanges import kraken_rest_egress
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeLedgerRefs
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletFillQuery
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletMarginClose
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletPosting
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_order_trade_ids
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_trade_fee_is_quote
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_trade_ledger_refs
from snapper.infrastructure.exchanges.kraken_ledger import parse_kraken_private_result
from snapper.infrastructure.exchanges.kraken_ledger import read_oneshot_quote_fee_evidence
from snapper.infrastructure.exchanges.kraken_ledger import read_wallet_trade_postings
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target

_QUANTITY = Decimal("0.00006")
_TRADE_IDS = ("T1", "T2")
_ORDERS = {"O1": {"status": "closed", "vol_exec": "0.00006000", "trades": list(_TRADE_IDS)}}
_TRADES = {
    "T1": {"ordertxid": "O1", "vol": "0.00002", "ledgers": ["L1", "L2"]},
    "T2": {"ordertxid": "O1", "vol": "0.00004", "ledgers": ["L3", "L4"]},
}


@pytest.mark.parametrize("side", [OrderSideEnum.BUY, OrderSideEnum.SELL])
@pytest.mark.parametrize("prefer_quote_fee", [True, False])
async def test_order_fee_flags_are_scoped(side: OrderSideEnum, prefer_quote_fee: bool) -> None:
    """Both Kraken AddOrder routes scope the fee preference to the request.

    Given a BUY or SELL with or without the explicit quote-fee preference,
    When the two Kraken venue routes build AddOrder,
    Then both include fciq exactly when explicitly requested.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    request = ExchangeOrderRequest(
        symbol="BTC-EUR",
        side=side,
        amount=float(_QUANTITY),
        type=ExchangeOrderTypeEnum.MARKET,
        client_order_id="client-id",
        prefer_quote_fee=prefer_quote_fee,
    )
    with (
        patch.object(kraken_module, "native_to_ccxt", return_value="BTC/EUR"),
        patch.object(kraken_module, "native_to_kraken_rest", return_value="XBTEUR"),
        patch.object(kraken_module, "native_to_kraken_asset_class", return_value="currency"),
        patch.object(client, "_get_trade_client"),
        patch.object(client, "_submit_native_order", return_value={"txid": ["O1"]}) as submit,
        patch.object(client, "_log_order_to_db", return_value=None),
    ):
        _, _, ccxt_params = client._build_ccxt_order_submit(request)
        await client._create_order_via_native(request)

    native_call = submit.await_args
    assert native_call is not None
    native_params = native_call.args[2]
    expected = "fciq" if prefer_quote_fee else None
    assert ccxt_params.get("oflags") == expected
    assert native_params.get("oflags") == expected


async def test_native_quote_flag_preserves_existing_post_flag() -> None:
    """Native spot keeps post-only on a request for both flags.

    Given a post-only limit order with a quote fee preference,
    When the native Kraken submission is constructed,
    Then both independent flags reach the native AddOrder call.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    request = ExchangeOrderRequest(
        symbol="BTC-EUR",
        side=OrderSideEnum.SELL,
        amount=float(_QUANTITY),
        type=ExchangeOrderTypeEnum.LIMIT,
        client_order_id="client-id",
        price=60_000.0,
        post_only=True,
        prefer_quote_fee=True,
    )
    with (
        patch.object(kraken_module, "native_to_kraken_rest", return_value="XBTEUR"),
        patch.object(kraken_module, "native_to_kraken_asset_class", return_value="currency"),
        patch.object(client, "_get_trade_client"),
        patch.object(client, "_submit_native_order", return_value={"txid": ["O1"]}) as submit,
        patch.object(client, "_log_order_to_db", return_value=None),
    ):
        await client._create_order_via_native(request)

    native_call = submit.await_args
    assert native_call is not None
    assert native_call.args[2]["oflags"] == "post,fciq"


@pytest.mark.parametrize(
    ("orders", "expected"),
    [
        ({"open": {}}, False),
        ({"open": {"O1": {"descr": {"pair": "XBTEUR"}, "status": "pending"}}}, True),
        ({"open": {"O1": {"descr": {"pair": "XBTUSD"}}}}, False),
    ],
)
async def test_scope_read_is_private_and_unfiltered(
    orders: dict[str, object], expected: bool
) -> None:
    """Read raw private OpenOrders without omitting pending venue orders.

    Given authenticated Kraken orders without local command identities,
    When the executor reads the account's raw open orders,
    Then any order on the instrument counts and the query uses private routing.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    private = MagicMock()
    with (
        patch.object(client, "_get_ledger_ccxt_client", return_value=private),
        patch.object(client, "_with_retry", return_value={"error": [], "result": orders}) as read,
        patch.object(
            kraken_module,
            "kraken_rest_to_native",
            side_effect={"XBTEUR": "BTC-EUR", "XBTUSD": "BTC-USD"}.__getitem__,
        ),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is expected

    read.assert_awaited_once_with(
        private.privatePostOpenOrders,
        {},
        retry_network_errors=False,
        retry_rate_limit_errors=False,
        egress_kind="private_direct_read",
        egress_operation="privatePostOpenOrders",
        egress_target=ccxt_proxy_target(private),
    )


@pytest.mark.parametrize("include_foreign", [False, True])
async def test_open_orders_excludes_only_the_completed_leg(include_foreign: bool) -> None:
    """Ignore the completed leg even when Kraken briefly reports it as open.

    Given: The account lists the completed leg and possibly a distinct order in scope.
    When: The client scans by venue order ID.
    Then: Only the distinct order can block the leg.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    orders = {"O1": {"descr": {"pair": "XBTEUR"}}}
    if include_foreign:
        orders["O2"] = orders["O1"]
    with (
        patch.object(client, "_read_oneshot_private_result", return_value={"open": orders}),
        patch.object(kraken_module, "kraken_rest_to_native", return_value="BTC-EUR"),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR", "O1") is include_foreign


async def test_oneshot_presend_failure_does_not_fall_back_to_vpn() -> None:
    """Keep the one-shot private lookup on the direct connection.

    Given: A usable VPN fallback and a provable direct connection failure.
    When: Kraken OpenOrders is invoked.
    Then: The failure propagates without a second request or a fallback reservation.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    pool = MagicMock()
    pool.size.return_value = 1
    pool.reserve_private_direct.return_value.proxy_url = None
    with (
        patch.object(kraken_rest_egress, "get_egress_pool", return_value=pool),
        patch.object(
            client._get_ledger_ccxt_client(),
            "privatePostOpenOrders",
            side_effect=ConnectionRefusedError(errno.ECONNREFUSED, "direct unavailable"),
        ) as read,
        pytest.raises(ConnectionRefusedError, match="direct unavailable"),
    ):
        await client.has_oneshot_open_orders("BTC-EUR")
    read.assert_called_once_with({})
    pool.reserve_private_direct.assert_called_once()
    pool.reserve_private_fallback.assert_not_called()


@pytest.mark.parametrize(
    "orders",
    [{}, {"open": []}],
)
async def test_malformed_open_orders_cannot_prove_absence(orders: dict[str, object]) -> None:
    """A malformed OpenOrders response cannot certify an empty scope.

    Given an invalid native envelope,
    When the client queries the full scope,
    Then the read fails closed.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        pytest.raises(RuntimeError, match="malformed open"),
    ):
        await client.has_oneshot_open_orders("BTC-EUR")


@pytest.mark.parametrize(
    "orders",
    [{"open": {1: {}}}, {"open": {None: {}}}, {"open": {"": {}}}, {"open": {"O1": None}}],
)
async def test_malformed_open_order_counts_as_unsafe(orders: dict[str, object]) -> None:
    """Keep positively observed unknown orders in scope.

    Given: The authenticated open-order mapping contains an unclassifiable row.
    When: The client scans the account's open orders.
    Then: The row triggers the same incident as an identified open order.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    with patch.object(client, "_read_oneshot_private_result", return_value=orders):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True


async def test_unmapped_open_order_cannot_prove_absence() -> None:
    """An open order with an unresolvable symbol is unsafe for the exit.

    Given a native open order on an unknown pair,
    When the client scans the account's open orders,
    Then the undecodable pair counts as an open-order incident.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    orders = {"open": {"O1": {"descr": {"pair": "unmapped"}}}}
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        patch.object(
            kraken_module, "kraken_rest_to_native", side_effect=ValueError("unknown pair")
        ),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True


def _loaded_spot_client() -> KrakenExchangeClient:
    """Build a Kraken client with loaded spot markets including Kraken altnames."""
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    client._ccxt_client.set_markets(
        [
            {
                "id": "XXBTZEUR",
                "symbol": "BTC/EUR",
                "base": "BTC",
                "quote": "EUR",
                "altname": "XBTEUR",
                "spot": True,
                "type": "spot",
                "active": True,
            },
            {
                "id": "XXBTZUSD",
                "symbol": "BTC/USD",
                "base": "BTC",
                "quote": "USD",
                "altname": "XBTUSD",
                "spot": True,
                "type": "spot",
                "active": True,
            },
            {
                "id": "XETHZEUR",
                "symbol": "ETH/EUR",
                "base": "ETH",
                "quote": "EUR",
                "altname": "ETHEUR",
                "spot": True,
                "type": "spot",
                "active": True,
            },
        ]
    )
    client._ccxt_client.markets["SOL/EUR"] = {
        "id": None,
        "symbol": "SOL/EUR",
        "base": "SOL",
        "quote": "EUR",
        "altname": "SOLEUR",
        "spot": True,
        "type": "spot",
        "active": True,
    }
    return client


@pytest.mark.parametrize(
    ("pair", "filled_order_id", "expected"),
    [
        ("XBTUSD", None, False),
        ("XXBTZUSD", None, False),
        ("ETHEUR", None, False),
        ("SOLEUR", None, False),
        ("XBTEUR", None, True),
        ("XXBTZEUR", None, True),
        ("XBTEUR", "O1", False),
        ("UNKNOWNPAIR", None, True),
        ("", None, True),
    ],
)
async def test_open_orders_resolves_loaded_spot_catalog_by_altname_and_id(
    pair: str, filled_order_id: str | None, expected: bool
) -> None:
    """Resolve OpenOrders pairs through the loaded spot market catalog.

    Given: A Kraken client with loaded spot markets and an OpenOrders entry.
    When: The open order names an unrelated pair by altname or id, the run's
        own pair by altname or id, or an unknown pair.
    Then: Unrelated pairs do not block, the run's own pair blocks unless
        excluded by order id, and unknown pairs fail closed.
    """
    client = _loaded_spot_client()
    orders = {"open": {"O1": {"descr": {"pair": pair}}}}
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        patch.object(
            kraken_module,
            "kraken_rest_to_native",
            side_effect=lambda rest_id: (
                "BTC-EUR"
                if rest_id == "XXBTZEUR"
                else (_ for _ in ()).throw(ValueError(f"unmapped {rest_id}"))
            ),
        ),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR", filled_order_id) is expected


@pytest.mark.parametrize(
    "market_entry",
    [
        None,
        {
            "id": "PI_XBTUSD",
            "symbol": "BTC/USD:USD",
            "base": "BTC",
            "quote": "USD",
            "altname": "XBTUSD",
            "spot": False,
            "type": "swap",
        },
        {
            "id": "BTC/USD:BTNL",
            "symbol": "BTC/USD:BTNL",
            "base": "BTC",
            "quote": "USD",
            "altname": "BTCUSD_BTNL",
            "spot": True,
            "type": "spot",
        },
        {
            "id": "XBTUSD:BTNL",
            "symbol": "BTC/USD",
            "base": "BTC",
            "quote": "USD",
            "altname": "XBTUSD_BTNL",
            "spot": True,
            "type": "spot",
        },
        {
            "id": "NOBASE",
            "symbol": "NO/BASE",
            "base": "",
            "quote": "USD",
            "altname": "NOBASE",
            "spot": True,
            "type": "spot",
        },
    ],
)
async def test_open_orders_fails_closed_for_non_spot_or_malformed_markets(
    market_entry: object,
) -> None:
    """Reject non-spot, Bitnomial, and incomplete loaded market entries.

    Given: A loaded catalog containing a non-spot or malformed market entry
        matching an OpenOrders pair.
    When: Checking open orders on the run's instrument.
    Then: The order cannot be proven unrelated and blocks fail-closed.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    client._ccxt_client.markets = {"BAD": None, "TARGET": market_entry}
    pair = (
        str(market_entry["altname"])
        if isinstance(market_entry, dict) and market_entry.get("altname")
        else "NO_MATCH"
    )
    orders = {"open": {"O1": {"descr": {"pair": pair}}}}
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unmapped")),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True


async def test_ledger_verifier_uses_private_executor_client() -> None:
    """Use the selected private client for each ledger evidence lookup.

    Given a closed split order with linked ledger postings,
    When the executor verifies the exact fee assets,
    Then order, trade and ledger calls share the private client route.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    private = MagicMock()
    ledger = {
        "L1": _posting("T1", "XXBT", "0.00002", "0"),
        "L2": _posting("T1", "ZEUR", "-1", ".01"),
        "L3": _posting("T2", "XXBT", "0.00004", "0"),
        "L4": _posting("T2", "ZEUR", "-2", ".02"),
    }
    payloads: list[dict[str, object]] = [
        {"error": [], "result": result} for result in (_ORDERS, _TRADES, ledger)
    ]
    with (
        patch.object(client, "_get_ledger_ccxt_client", return_value=private),
        patch.object(client, "_with_retry", side_effect=payloads) as read,
    ):
        assert await client.verify_oneshot_quote_fees("O1", "BTC-EUR", _QUANTITY) is True

    assert [entry.args[0] for entry in read.await_args_list] == [
        private.privatePostQueryOrders,
        private.privatePostQueryTrades,
        private.privatePostQueryLedgers,
    ]
    for entry in read.await_args_list:
        assert entry.kwargs["egress_kind"] == "private_direct_read"
        assert entry.kwargs["egress_target"] == ccxt_proxy_target(private)


def _posting(
    trade_id: str, asset: str, amount: str, fee: str, *, ledger_type: str = "trade"
) -> dict[str, object]:
    """Build a native QueryLedgers posting."""
    return {
        "refid": trade_id,
        "asset": asset,
        "amount": amount,
        "fee": fee,
        "type": ledger_type,
        "subtype": "",
        "aclass": "currency",
        "balance": amount,
        "time": 1_700_000_000.1,
    }


def _currency_code(code: str) -> str:
    """Normalize Kraken legacy currency codes for the tests."""
    return {"ZEUR": "EUR", "XXBT": "BTC"}.get(code, code)


@pytest.mark.parametrize("leveraged", [False, True])
async def test_wallet_reads_trade_linked_sell_postings(leveraged: bool) -> None:
    """Use actual ledger debits and credits for an attributed sell or margin settlement.

    Given: Authenticated order and trade responses and their linked ledger posts.
    When: The exact sell is verified in the appropriate Kraken accounting book.
    Then: The result preserves each posted balance and uses its actual fee.
    """
    query = KrakenWalletFillQuery("O1", "BTC-EUR", "sell", Decimal("0.1"), leveraged)
    rows = {
        "LQ": _posting("T1", "ZEUR", "10", "0.01", ledger_type="margin" if leveraged else "trade")
        | {"balance": "19.99"},
    }
    if not leveraged:
        rows["LB"] = _posting("T1", "XXBT", "-0.1", "0") | {"balance": "0.9"}
    read = AsyncMock(
        side_effect=[
            {"O1": {"vol_exec": "0.1", "trades": ["T1"]}},
            {"T1": {"ordertxid": "O1", "vol": "0.1", "ledgers": list(rows), "postxid": "OPEN"}},
            rows,
        ]
    )
    attributed = await read_wallet_trade_postings(read, query, _currency_code)
    assert set(attributed) == {"T1"}
    assert attributed["T1"].quantity == query.quantity
    postings = (KrakenWalletPosting("EUR", Decimal("9.99"), Decimal("19.99")),)
    if not leveraged:
        postings += (KrakenWalletPosting("BTC", Decimal("-0.1"), Decimal("0.9")),)
    assert attributed["T1"].postings == postings
    assert attributed["T1"].closes_position == ("OPEN" if leveraged else None)


@pytest.mark.parametrize(
    ("reference", "misc", "valid"),
    [
        ("TKH2SE-M7IF5-CFI7LT", "", True),
        (None, "closing", False),
        (3, "closing", False),
        (" ", "closing", False),
        ("OPEN,OTHER", "closing", False),
    ],
)
async def test_wallet_requires_valid_closing_trade_reference(
    reference: object, misc: str, valid: bool
) -> None:
    """Prevent close credit without an exact opening trade ID.

    Given: A leveraged fill lookup with a close flag or an old opening placeholder.
    When: The client assembles authenticated margin ledger evidence.
    Then: It preserves opens and refuses an ambiguous or malformed close reference.
    """
    read = AsyncMock(
        side_effect=[
            {"O1": {"vol_exec": "0.1", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.1",
                    "ledgers": ["L"],
                    "postxid": reference,
                    "misc": misc,
                }
            },
            {"L": _posting("T1", "ZEUR", "10", "0", ledger_type="margin")},
        ]
    )
    query = KrakenWalletFillQuery("O1", "BTC-EUR", "sell", Decimal("0.1"), True)
    if valid:
        assert (await read_wallet_trade_postings(read, query, _currency_code))[
            "T1"
        ].closes_position is None
    else:
        with pytest.raises(ValueError, match="opening position reference"):
            await read_wallet_trade_postings(read, query, _currency_code)


@pytest.mark.parametrize(
    ("response", "error"),
    [
        ({"OPEN": {"cvol": "0.1", "trades": ["T1"]}}, None),
        ({"OTHER": {"cvol": "0.1", "trades": ["T1"]}}, "different IDs"),
        ({"OPEN": {"cvol": "0.1", "trades": []}}, "lacks closing-volume"),
        ({"OPEN": {"cvol": "0", "trades": ["T1"]}}, "lacks closing-volume"),
    ],
)
async def test_wallet_reads_authentic_opening_trade_closures(
    monkeypatch: pytest.MonkeyPatch, response: object, error: str | None
) -> None:
    """Require the exact opening trade, final closed volume, and closing IDs.

    Given: A margin close refers to an opening trade.
    When: The Kraken adapter queries for closing trade IDs.
    Then: Only the exact and complete closure evidence is returned.
    """
    client = KrakenExchangeClient("api-key", "api-secret")
    read = AsyncMock(return_value=response)
    monkeypatch.setattr(client, "_read_oneshot_private_result", read)
    if error is None:
        assert await client.read_wallet_margin_closures(("OPEN",)) == {
            "OPEN": KrakenWalletMarginClose(Decimal("0.1"), ("T1",)),
        }
    else:
        with pytest.raises(ValueError, match=error):
            await client.read_wallet_margin_closures(("OPEN",))
    read.assert_awaited_once_with("QueryTrades", {"txid": "OPEN", "trades": True})


@pytest.mark.parametrize(
    "failure",
    [
        "order_id",
        "order_missing",
        "no_trades",
        "cumulative",
        "trade_volume",
        "different_order",
        "refid",
        "margin_posting",
        "spot_assets",
        "spot_type",
        "spot_sign",
    ],
)
async def test_wallet_rejects_unrelated_or_incomplete_trade_postings(failure: str) -> None:
    """Fail closed when the venue cannot prove the exact trade and its account postings.

    Given: An order lookup whose evidence can fail at any link to its ledger postings.
    When: The wallet requests its cumulative posting proof.
    Then: Malformed, unrelated or incomplete results never certify the fill.
    """
    query = KrakenWalletFillQuery(
        "O1,O2" if failure == "order_id" else "O1",
        "BTC-EUR",
        "buy",
        Decimal("0.1"),
        failure == "margin_posting",
    )
    orders = (
        {}
        if failure == "order_missing"
        else {
            "O1": {
                "vol_exec": "0.05" if failure == "cumulative" else "0.1",
                "trades": [] if failure == "no_trades" else ["T1"],
            },
        }
    )
    trades = {
        "T1": {
            "ordertxid": "O2" if failure == "different_order" else "O1",
            "vol": "0.05" if failure == "trade_volume" else "0.1",
            "ledgers": ["LB", "LQ"],
        }
    }
    ledgers = {
        "LB": _posting(
            "T2" if failure == "refid" else "T1",
            "ZEUR" if failure == "spot_assets" else "XXBT",
            "-0.1" if failure == "spot_sign" else "0.1",
            "0",
            ledger_type="deposit" if failure == "spot_type" else "trade",
        ),
        "LQ": _posting("T1", "ZEUR", "-10", "0"),
    }
    read = AsyncMock(side_effect=[orders, trades, ledgers])
    with pytest.raises(ValueError, match="Kraken"):
        await read_wallet_trade_postings(read, query, _currency_code)


def test_private_result_requires_a_native_answer() -> None:
    """An invalid envelope cannot certify an empty result.

    Given a native success envelope and one missing its result,
    When the private lookup parser reads them,
    Then only the complete envelope yields a result.
    """
    assert parse_kraken_private_result({"error": [], "result": _ORDERS}) == _ORDERS
    with pytest.raises(ValueError, match="private lookup envelope is malformed"):
        parse_kraken_private_result({"error": []})


@pytest.mark.parametrize(
    "orders",
    [
        {},
        {"O1": {"status": "open", "trades": ["T1"]}},
        {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
        {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": None}},
        {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": ["T1", "T1"]}},
        {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": [1]}},
        {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": [""]}},
        {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": ["T1,T2"]}},
    ],
)
def test_trade_ids_require_the_closed_full_order(orders: dict[str, object]) -> None:
    """Require the entire closed order before verifying its fees.

    Given an incomplete or malformed QueryOrders result,
    When the verifier reads the linked trade IDs,
    Then no trade evidence is derived.
    """
    assert oneshot_order_trade_ids(orders, "O1", _QUANTITY) == ()


@pytest.mark.parametrize(
    "trade",
    [
        {"ordertxid": "O2", "vol": "0.00002", "ledgers": ["L1", "L2"]},
        {"ordertxid": "O1", "vol": "0.00002", "ledgers": ["L1"]},
        {"ordertxid": "O1", "vol": "0", "ledgers": ["L1", "L2"]},
    ],
)
def test_ledger_ids_require_complete_named_trade(trade: dict[str, object]) -> None:
    """Each expected trade needs its complete pair of ledger references.

    Given a trade response with invalid order, volume or ledger identity,
    When the verifier resolves its ledger references,
    Then no trade is confirmed.
    """
    assert not oneshot_trade_ledger_refs({"T1": trade}, "O1", ("T1",))


@pytest.mark.parametrize(
    ("base_posting", "quote_posting", "expected"),
    [
        (_posting("T1", "XXBT", "0.00002", "0"), _posting("T1", "ZEUR", "-1", ".01"), True),
        (_posting("T1", "XXBT", "0.00002", "0.000001"), _posting("T1", "ZEUR", "-1", "0"), False),
        (_posting("T1", "XXBT", "0.00003", "0"), _posting("T1", "ZEUR", "-1", "0"), None),
        (_posting("T1", "XXBT", "0.00002", "0"), _posting("T2", "ZEUR", "-1", "0"), None),
        (_posting("T1", "XXBT", "0.00002", "0"), _posting("T1", "XXBT", "-1", "0"), None),
        (_posting("T1", "XXBT", "0.00002", "0"), _posting("T1", "ZUSD", "-1", "0"), None),
        (_posting("T1", "XXBT", "0.00002", "0"), _posting("T1", "ZUSD", "-1", ".01"), False),
        (
            _posting("T1", "XXBT", "0.00002", "0"),
            _posting("T1", "ZEUR", "-1", "0", ledger_type="margin"),
            None,
        ),
        (_posting("T1", "XXBT", "0.00002", "0"), None, None),
    ],
)
def test_only_linked_quote_asset_fees_count(
    base_posting: object, quote_posting: object, expected: bool | None
) -> None:
    """Prove quote-only from both actual balance rows of this exact trade.

    Given native ledger entries with varying fee assets and trade identities,
    When the verifier resolves the matched pair postings,
    Then it distinguishes verified quote fees, non-quote fees and missing proof.
    """
    ref = KrakenTradeLedgerRefs("T1", Decimal("0.00002"), ("L1", "L2"))
    ledgers = {"L1": base_posting, "L2": quote_posting}
    assert oneshot_trade_fee_is_quote(ledgers, ref, "BTC", "EUR", _currency_code) is expected


@pytest.mark.parametrize("base_fee", ["0", "0.00000001"])
async def test_read_fees_from_private_ledger_for_every_fill(base_fee: str) -> None:
    """Check every split trade for actual base or quote fees.

    Given split fills with quote fees and an optional base debit on one fill,
    When the verifier reads all matched balance ledger entries,
    Then any base debit fails verification despite the quote fees.
    """
    ledgers = {
        "L1": _posting("T1", "XXBT", "0.00002", "0"),
        "L2": _posting("T1", "ZEUR", "-1", "0.01"),
        "L3": _posting("T2", "XXBT", "0.00004", base_fee),
        "L4": _posting("T2", "ZEUR", "-2", "0.02"),
    }
    read = AsyncMock(side_effect=[_ORDERS, _TRADES, ledgers])
    verdict = await read_oneshot_quote_fee_evidence(
        read, "O1", "BTC-EUR", _QUANTITY, _currency_code
    )
    assert verdict is (base_fee == "0")
    assert read.await_args_list == [
        call("QueryOrders", {"txid": "O1", "trades": True, "consolidate_taker": False}),
        call("QueryTrades", {"txid": "T1,T2", "ledgers": True}),
        call("QueryLedgers", {"id": "L1,L2,L3,L4"}),
    ]


@pytest.mark.parametrize(
    ("instrument", "responses"),
    [
        ("BTC", []),
        ("-EUR", []),
        ("BTC-", []),
        ("BTC-EUR-OTHER", []),
        ("BTC-EUR", [{}]),
        ("BTC-EUR", [_ORDERS, {}]),
        ("BTC-EUR", [_ORDERS, {**_TRADES, "T2": {**_TRADES["T2"], "vol": "0.00003"}}]),
        ("BTC-EUR", [_ORDERS, {**_TRADES, "T2": {**_TRADES["T2"], "ledgers": ["L1", "L3"]}}]),
        ("BTC-EUR", [_ORDERS, _TRADES, {}]),
    ],
)
async def test_incomplete_fee_proof_waits_for_evidence(
    instrument: str, responses: list[dict[str, object]]
) -> None:
    """Wait for full proof rather than inferring a fee verdict.

    Given incomplete or ambiguous order, trade or ledger responses,
    When the verifier reads them in chain order,
    Then it stops without a confirmed fee asset.
    """
    read = AsyncMock(side_effect=responses)
    assert (
        await read_oneshot_quote_fee_evidence(read, "O1", instrument, _QUANTITY, _currency_code)
        is None
    )
    assert read.await_count == len(responses)


async def test_open_orders_warm_cache_miss_falls_back_to_mapper_and_altname_map() -> None:
    """Resolve foreign open-order pairs on warm cache misses via altname and mapper.

    Given: A warm CCXT market cache that holds only BTC/EUR while an open order
        exists for a pair missing from cache.markets.
    When: Checking for unsafe open orders with AssetPairs id known to
        kraken_rest_to_native, via options marketsByAltname, or truly unknown.
    Then: Foreign mapped or altname-resolved pairs do not block BTC-EUR, own
        pair resolved via fallback blocks, and unmapped pairs fail closed.
    """
    btc_eur = {
        "id": "XXBTZEUR",
        "altname": "XBTEUR",
        "base": "BTC",
        "quote": "EUR",
        "spot": True,
        "symbol": "BTC/EUR",
    }
    sol_usd = {
        "id": "SOLUSD",
        "altname": "SOLUSD",
        "base": "SOL",
        "quote": "USD",
        "spot": True,
        "symbol": "SOL/USD",
    }
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    client._ccxt_client.markets = {"BTC/EUR": btc_eur}
    client._ccxt_client.options = {}

    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-FOR": {"descr": {"pair": "SOLUSD"}}}},
        ),
        patch.object(
            kraken_module,
            "kraken_rest_to_native",
            side_effect=lambda pair: "SOL-USD" if pair == "SOLUSD" else None,
        ),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is False

    client._ccxt_client.options = {"marketsByAltname": {"SOLUSD": sol_usd}}
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-FOR": {"descr": {"pair": "SOLUSD"}}}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unmapped")),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is False

    client._ccxt_client.markets = {"SOL/USD": sol_usd}
    client._ccxt_client.options = {"marketsByAltname": {"XBTEUR": btc_eur}}
    with patch.object(
        client,
        "_read_oneshot_private_result",
        return_value={"open": {"O-OWN": {"descr": {"pair": "XBTEUR"}}}},
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True

    client._ccxt_client.markets = {"BTC/EUR": btc_eur}
    client._ccxt_client.options = {}
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-UNK": {"descr": {"pair": "NOPEUSD"}}}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unknown")),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True

    client._ccxt_client.markets = {
        "BTC/EUR": btc_eur,
        "BTC/EUR:BTNL": {
            "id": "BTCEUR_DERIV",
            "altname": "DERIVPAIR",
            "spot": False,
            "symbol": "BTC/EUR:BTNL",
        },
    }
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-NONSPOT": {"descr": {"pair": "DERIVPAIR"}}}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", return_value="SOL-USD"),
    ):
        assert await client.has_oneshot_open_orders("BTC-EUR") is True
