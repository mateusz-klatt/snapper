"""Verify Kraken's authenticated evidence for one-shot spot orders and fill recovery."""

import errno
import json
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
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
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_order_trade_ids
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_trade_fee_is_quote
from snapper.infrastructure.exchanges.kraken_ledger import oneshot_trade_ledger_refs
from snapper.infrastructure.exchanges.kraken_ledger import parse_kraken_private_result
from snapper.infrastructure.exchanges.kraken_ledger import read_kraken_order_fills
from snapper.infrastructure.exchanges.kraken_ledger import read_oneshot_quote_fee_evidence
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target

_QUANTITY = Decimal("0.00006")
_TRADE_IDS = ("T1", "T2")
_ORDERS = {"O1": {"status": "closed", "vol_exec": "0.00006000", "trades": list(_TRADE_IDS)}}
_TRADES = {
    "T1": {"ordertxid": "O1", "vol": "0.00002", "ledgers": ["L1", "L2"]},
    "T2": {"ordertxid": "O1", "vol": "0.00004", "ledgers": ["L3", "L4"]},
}


@pytest.mark.parametrize(
    ("filled", "reported"), [(None, False), ("invalid", False), ("-1", False), ("0.25", True)]
)
def test_ccxt_order_requires_valid_quantity_evidence(filled: object, reported: bool) -> None:
    """Use a fetched fill only when its normalized and native quantities agree.

    Given: The native order states a fill of 0.25 and CCXT supplies a normalized quantity.
    When: The client converts the fetched order to a snapshot.
    Then: The fill is marked reported only when both quantities are valid and match.
    """
    client = KrakenExchangeClient()
    order = {
        "id": "O1",
        "status": "open",
        "amount": "1",
        "filled": filled,
        "remaining": "0.75",
        "info": {"vol": "1", "vol_exec": "0.25"},
    }

    assert client._convert_ccxt_order(order).filled_reported is reported


def test_ledger_asset_uses_the_balance_currency_mapping() -> None:
    """Use one currency identity for ledger and balance evidence.

    Given: A ledger entry names Bitcoin with the Kraken currency code XXBT.
    When: The client resolves the ledger asset.
    Then: It carries the same BTC identity as the balance path.
    """
    client = KrakenExchangeClient()

    assert client.ledger_asset("XXBT") == "BTC"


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


def _open_order(pair: str, status: str = "open") -> dict[str, object]:
    """Return one working cash order as Kraken lists it."""
    descr = {
        "pair": pair,
        "type": "buy",
        "ordertype": "limit",
        "price": "1000.0",
        "leverage": "none",
    }
    return {"status": status, "descr": descr, "vol": "1.0", "vol_exec": "0.0", "oflags": "fciq"}


async def _listed_pairs(client: KrakenExchangeClient) -> list[str] | None:
    """Name the pair of every open order, or None when one of them has no known pair."""
    try:
        return [order.terms.instrument for order in await client.read_wallet_open_orders()]
    except ValueError as exc:
        assert str(exc).endswith(": Invalid live wallet order terms")
        return None


@pytest.mark.parametrize(
    ("orders", "expected"),
    [
        ({"open": {}}, []),
        ({"open": {"O1": _open_order("XBTEUR", "pending")}}, ["BTC-EUR"]),
        ({"open": {"O1": _open_order("XBTUSD")}}, ["BTC-USD"]),
    ],
)
async def test_scope_read_is_private_and_unfiltered(
    orders: dict[str, object], expected: list[str]
) -> None:
    """Read raw private OpenOrders without omitting pending venue orders.

    Given authenticated Kraken orders without local command identities,
    When the executor reads the account's raw open orders,
    Then every order is listed and the query uses private routing.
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
        assert await _listed_pairs(client) == expected

    read.assert_awaited_once_with(
        private.privatePostOpenOrders,
        {},
        retry_network_errors=False,
        retry_rate_limit_errors=False,
        egress_kind="private_direct_read",
        egress_operation="privatePostOpenOrders",
        egress_target=ccxt_proxy_target(private),
    )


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
        await client.read_wallet_open_orders()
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
        await client.read_wallet_open_orders()


@pytest.mark.parametrize(
    "orders",
    [{"open": {1: {}}}, {"open": {None: {}}}, {"open": {"": {}}}, {"open": {"O1": None}}],
)
async def test_malformed_open_order_rejects_the_whole_read(orders: dict[str, object]) -> None:
    """Never leave an unclassifiable order out of the list.

    Given: The authenticated open-order mapping contains an unclassifiable row.
    When: The client reads the account's open orders.
    Then: The read fails instead of returning the orders it could parse.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        pytest.raises(ValueError, match="Malformed Kraken wallet order"),
    ):
        await client.read_wallet_open_orders()


async def test_unmapped_open_order_cannot_prove_absence() -> None:
    """An open order with an unresolvable symbol is unsafe for the exit.

    Given a native open order on an unknown pair,
    When the client reads the account's open orders,
    Then the whole read is rejected, so the order cannot be overlooked.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O1": _open_order("unmapped")}},
        ),
        patch.object(
            kraken_module, "kraken_rest_to_native", side_effect=ValueError("unknown pair")
        ),
    ):
        assert await _listed_pairs(client) is None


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
    ("pair", "expected"),
    [
        ("XBTUSD", ["BTC-USD"]),
        ("XXBTZUSD", ["BTC-USD"]),
        ("ETHEUR", ["ETH-EUR"]),
        ("SOLEUR", ["SOL-EUR"]),
        ("XBTEUR", ["BTC-EUR"]),
        ("XXBTZEUR", ["BTC-EUR"]),
        ("UNKNOWNPAIR", None),
        ("", None),
    ],
)
async def test_open_orders_resolves_loaded_spot_catalog_by_altname_and_id(
    pair: str, expected: list[str] | None
) -> None:
    """Resolve OpenOrders pairs through the loaded spot market catalog.

    Given: A Kraken client with loaded spot markets and an OpenOrders entry.
    When: The open order names its pair by altname, by id, or by an unknown name.
    Then: The loaded catalog names the pair, and an unknown pair rejects the read.
    """
    client = _loaded_spot_client()
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O1": _open_order(pair)}},
        ),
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
        assert await _listed_pairs(client) == expected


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
    When: Reading the account's open orders.
    Then: The order cannot be proven unrelated, so the read is rejected.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    client._ccxt_client.markets = {"BAD": None, "TARGET": market_entry}
    pair = (
        str(market_entry["altname"])
        if isinstance(market_entry, dict) and market_entry.get("altname")
        else "NO_MATCH"
    )
    orders = {"open": {"O1": _open_order(pair)}}
    with (
        patch.object(client, "_read_oneshot_private_result", return_value=orders),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unmapped")),
    ):
        assert await _listed_pairs(client) is None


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
    return {"ZEUR": "EUR", "XXBT": "BTC", "XETH": "ETH"}.get(code, code)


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
    When: Reading open orders with an AssetPairs id known to
        kraken_rest_to_native, via options marketsByAltname, or truly unknown.
    Then: Mapped and altname-resolved pairs get their name, and unmapped or
        non-spot pairs reject the read.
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
            return_value={"open": {"O-FOR": _open_order("SOLUSD")}},
        ),
        patch.object(
            kraken_module,
            "kraken_rest_to_native",
            side_effect=lambda pair: "SOL-USD" if pair == "SOLUSD" else None,
        ),
    ):
        assert await _listed_pairs(client) == ["SOL-USD"]

    client._ccxt_client.options = {"marketsByAltname": {"SOLUSD": sol_usd}}
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-FOR": _open_order("SOLUSD")}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unmapped")),
    ):
        assert await _listed_pairs(client) == ["SOL-USD"]

    client._ccxt_client.markets = {"SOL/USD": sol_usd}
    client._ccxt_client.options = {"marketsByAltname": {"XBTEUR": btc_eur}}
    with patch.object(
        client,
        "_read_oneshot_private_result",
        return_value={"open": {"O-OWN": _open_order("XBTEUR")}},
    ):
        assert await _listed_pairs(client) == ["BTC-EUR"]

    client._ccxt_client.markets = {"BTC/EUR": btc_eur}
    client._ccxt_client.options = {}
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            return_value={"open": {"O-UNK": _open_order("NOPEUSD")}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", side_effect=ValueError("unknown")),
    ):
        assert await _listed_pairs(client) is None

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
            return_value={"open": {"O-NONSPOT": _open_order("DERIVPAIR")}},
        ),
        patch.object(kraken_module, "kraken_rest_to_native", return_value="SOL-USD"),
    ):
        assert await _listed_pairs(client) is None


async def test_get_native_order_fills_returns_sorted_fills_with_ledger_fees() -> None:
    """Recover chronologically sorted per-fill records and native ledger fees for an order.

    Given: A Kraken order O1 split across two trades (T1 later, T2 earlier) with maker/taker
        flags, integer/string trade numbers, and quote/zero ledger fees,
    When: KrakenExchangeClient.get_native_order_fills runs,
    Then: It returns both VenueOrderFill items ordered chronologically with exact decimal
        fields, trade numbers, liquidity indicators, and per-asset ExecutionFeeBreakdown tuples.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    trades_payload: dict[str, object] = {
        "T1": {
            "ordertxid": "O1",
            "vol": "0.00002",
            "price": "50000.0",
            "cost": "1.0000",
            "time": "1700000010.5",
            "trade_id": 101,
            "maker": True,
            "ledgers": ["L1", "L2"],
        },
        "T2": {
            "ordertxid": "O1",
            "vol": "0.00004",
            "price": "50100.0",
            "time": "1700000005.0",
            "trade_id": "102",
            "maker": False,
            "ledgers": ["L3", "L4"],
        },
    }
    ledgers_payload: dict[str, object] = {
        "L1": _posting("T1", "XXBT", "0.00002", "0"),
        "L2": _posting("T1", "ZEUR", "-1", "0.0100"),
        "L3": _posting("T2", "XXBT", "0.00004", "0"),
        "L4": _posting("T2", "ZEUR", "-2", "0"),
    }
    assert client.supports_native_order_fills is True
    with (
        patch.object(
            client,
            "_read_oneshot_private_result",
            AsyncMock(side_effect=[_ORDERS, trades_payload, ledgers_payload]),
        ),
        patch.object(client, "_oneshot_currency_code", side_effect=_currency_code),
    ):
        fills = await client.get_native_order_fills("O1", "BTC-EUR")

    assert fills is not None
    assert [item.exec_id for item in fills] == ["T2", "T1"]
    assert fills[0].trade_id == 102
    assert fills[0].liquidity_ind == "t"
    assert fills[0].counter_amount_decimal is None
    assert fills[0].fees == ()
    assert fills[1].trade_id == 101
    assert fills[1].liquidity_ind == "m"
    assert fills[1].counter_amount_decimal == "1.0000"
    assert len(fills[1].fees) == 1
    assert fills[1].fees[0].asset == "EUR"
    assert fills[1].fees[0].quantity_decimal == "0.0100"


def _margin_fill_lookup(
    ledgers: dict[str, object],
    descr: object,
    *,
    pair: object = "XXBTZEUR",
    nominal_fee: object = "0.0390245",
) -> AsyncMock:
    """Return one native fill with the supplied order description and linked ledger rows."""
    order: dict[str, object] = {"status": "closed", "vol_exec": "0.00002000", "trades": ["T1"]}
    if descr is not None:
        order["descr"] = descr
    trades = {
        "T1": {
            "ordertxid": "O1",
            "pair": pair,
            "vol": "0.00002000",
            "price": "50000.0",
            "cost": "1.0000",
            "time": "1700000001.0",
            "trade_id": 42,
            "fee": nominal_fee,
            "ledgers": list(ledgers),
        }
    }
    return AsyncMock(side_effect=[{"O1": order}, trades, ledgers])


@pytest.mark.parametrize(
    ("amount", "asset", "posted_fee", "conversion_credit", "nominal_fee"),
    [
        pytest.param("0.0000", "ZEUR", "0.0399", None, "0.0398500", id="opening"),
        pytest.param("0.0012", "ZEUR", "0.0390", None, "0.039049", id="profitable-close"),
        pytest.param(
            "0.000000", "EURC", "0.039025", "0.039025", "0.0390245", id="opening-with-conversion"
        ),
        pytest.param(
            "-0.000300",
            "EURC",
            "0.039025",
            "0.039325",
            "0.0390245",
            id="loss-close-with-conversion",
        ),
        pytest.param("0.0000", "ZEUR", "0.0000", None, "0.000000", id="known-zero-fee"),
    ],
)
async def test_read_kraken_order_fills_recovers_margin_fee_from_linked_postings(
    amount: str, asset: str, posted_fee: str, conversion_credit: str | None, nominal_fee: str
) -> None:
    """Recover a leveraged fill with exact native identity, quantities and fee currency.

    Given: A leveraged order with one margin posting, and two fee-free conversion
        legs when collateral covers the fee and any settlement loss.
    When: read_kraken_order_fills reads the linked evidence.
    Then: The ledger verifies the charge and the fill carries the exact reported fee in EUR.
    """
    ledgers: dict[str, object] = {}
    ledgers["L1"] = _posting("T1", asset, amount, posted_fee, ledger_type="margin")
    if conversion_credit is not None:
        ledgers["L2"] = _posting(
            "T1", "XETH", "-0.0000184466", "0.0000000000", ledger_type="collateralconversion"
        )
        ledgers["L3"] = _posting(
            "T1", "EURC", conversion_credit, "0.000000", ledger_type="collateralconversion"
        )
    read = _margin_fill_lookup(ledgers, {"leverage": "3:1"}, nominal_fee=nominal_fee)

    fills = await read_kraken_order_fills(read, "O1", _currency_code)

    assert fills is not None
    (fill,) = fills
    assert (fill.exec_id, fill.order_id, fill.trade_id) == ("T1", "O1", 42)
    assert (fill.size_decimal, fill.price_decimal, fill.counter_amount_decimal) == (
        "0.00002000",
        "50000.0",
        "1.0000",
    )
    expected_fees = [] if not Decimal(nominal_fee) else [("EUR", nominal_fee)]
    assert [(part.asset, part.quantity_decimal) for part in fill.fees] == expected_fees
    assert read.await_args_list == [
        call("QueryOrders", {"txid": "O1", "trades": True, "consolidate_taker": False}),
        call("QueryTrades", {"txid": "T1", "ledgers": True}),
        call("QueryLedgers", {"id": ",".join(ledgers)}),
    ]


@pytest.mark.parametrize("duplicate_debit", [False, True])
async def test_read_kraken_order_fills_handles_multiple_collateral_assets(
    duplicate_debit: bool,
) -> None:
    """Recover the recorded T7 shape where Kraken sold two collateral assets.

    Given: The published T7 sample has one margin posting, one EURC credit and two debits.
    When: Kraken returns their linked ledger shape, with or without a duplicate debit asset.
    Then: The complete conversion proves the nominal quote fee and the duplicate defers it.
    """
    fixture_path = Path(__file__).parents[3] / "fixtures" / "margin_ledger_slice1.json"
    sample = json.loads(fixture_path.read_text(encoding="utf-8"))
    trade = next(row for row in sample["trades"] if row["alias"] == "T7")
    ledgers: dict[str, object] = {
        row["alias"]: {
            **row,
            "refid": "T1",
            "time": "1700000001.0",
            "asset": "ZEUR" if duplicate_debit and row["alias"] == "L16" else row["asset"],
        }
        for row in sample["ledgers"]
        if row["refid"] == "T7"
    }
    nominal_fee = trade["fee_value"]
    read = _margin_fill_lookup(
        ledgers, {"leverage": "3:1"}, pair=trade["pair"], nominal_fee=nominal_fee
    )
    aliases = {"XXRPZEUR": "XRP-EUR"}
    fills = await read_kraken_order_fills(read, "O1", _currency_code, resolve_pair=aliases.get)
    if duplicate_debit:
        assert fills is None
        return
    assert fills is not None
    (fill,) = fills
    assert [(fee.asset, fee.quantity_decimal) for fee in fill.fees] == [("EUR", nominal_fee)]


@pytest.mark.parametrize(
    "descr",
    [
        pytest.param(None, id="no-description"),
        pytest.param("margin", id="malformed-description"),
        pytest.param({}, id="no-leverage"),
        pytest.param({"leverage": "none"}, id="cash"),
        pytest.param({"leverage": 3}, id="malformed-leverage"),
        pytest.param({"leverage": "1:1"}, id="unit-leverage"),
        pytest.param({"leverage": "3:2"}, id="unsupported-ratio"),
    ],
)
async def test_read_kraken_order_fills_requires_explicit_margin_leverage(descr: object) -> None:
    """Require explicit leverage before recovering a margin fill.

    Given: The order description does not prove a leveraged trade.
    When: The lookup encounters linked margin entries for that order.
    Then: The recovery does not accept it as a margin fill.
    """
    ledgers: dict[str, object] = {
        "L1": _posting("T1", "EURC", "-0.000300", "0.039025", ledger_type="margin"),
        "L2": _posting(
            "T1", "XETH", "-0.0000184466", "0.0000000000", ledger_type="collateralconversion"
        ),
        "L3": _posting("T1", "EURC", "0.039325", "0.000000", ledger_type="collateralconversion"),
    }
    read = _margin_fill_lookup(ledgers, descr)
    assert await read_kraken_order_fills(read, "O1", _currency_code) is None


@pytest.mark.parametrize(
    ("confirmed_margin_close", "instrument", "lookup_succeeds"),
    [
        pytest.param(True, "BTC-EUR", True, id="tracked-close"),
        pytest.param(False, "BTC-EUR", False, id="close-without-local-proof"),
        pytest.param(True, "BTC-USD", False, id="wrong-instrument"),
    ],
)
async def test_native_fills_can_use_a_tracked_margin_close(
    confirmed_margin_close: bool, instrument: str, lookup_succeeds: bool
) -> None:
    """Use the locally tracked intent when Kraken omits leverage on a close.

    Given: The exchange order does not report leverage and its linked margin row proves
        an exact fee in the trade's quote asset.
    When: The client reads native fills with or without a confirmed leveraged close.
    Then: The client recovers the fill only for a tracked close on the trade's instrument.
    """
    client = KrakenExchangeClient(api_key="key", api_secret="secret")
    read = _margin_fill_lookup(
        {"L1": _posting("T1", "ZEUR", "0.0000", "0.0390", ledger_type="margin")},
        {"leverage": "none"},
        nominal_fee="0.0390",
    )
    with (
        patch.object(client, "_read_oneshot_private_result", read),
        patch.object(client, "_oneshot_currency_code", side_effect=_currency_code),
    ):
        fills = await client.get_native_order_fills(
            "O1", instrument, confirmed_margin_close=confirmed_margin_close
        )
    if not lookup_succeeds:
        assert fills is None
        return
    assert fills is not None
    (fill,) = fills
    assert [(fee.asset, fee.quantity_decimal) for fee in fill.fees] == [("EUR", "0.0390")]


@pytest.mark.parametrize(
    ("ledger_id", "change"),
    [
        pytest.param("L1", {"type": "trade"}, id="no-margin-posting"),
        pytest.param("L1", {"fee": "-0.039025"}, id="negative-margin-fee"),
        pytest.param("L1", {"subtype": "unknown"}, id="unknown-margin-subtype"),
        pytest.param(
            "L1", {"amount": "-3.000000000000000001e-300"}, id="inexact-margin-settlement"
        ),
        pytest.param("L2", None, id="incomplete-conversion"),
        pytest.param("L2", {"type": "margin"}, id="second-margin-posting"),
        pytest.param("L2", {"type": "rollover"}, id="unknown-type"),
        pytest.param("L2", {"refid": "T2"}, id="unrelated-conversion"),
        pytest.param("L2", {"fee": "0.01"}, id="conversion-charges-fee"),
        pytest.param("L2", {"amount": "0.0393"}, id="same-direction"),
        pytest.param("L2", {"asset": "EURC"}, id="same-asset"),
        pytest.param("L3", {"asset": "USD"}, id="does-not-fund-margin-asset"),
        pytest.param("L3", {"amount": "0.039025"}, id="credit-fails-to-cover-settlement"),
        pytest.param("L3", {"subtype": "unknown"}, id="unknown-conversion-subtype"),
    ],
)
async def test_read_kraken_order_fills_rejects_unproven_margin_fee(
    ledger_id: str, change: dict[str, object] | None
) -> None:
    """Require complete evidence before recovering the margin fee.

    Given: The linked ledger entries of a confirmed leveraged order contradict the fill proof.
    When: The recovery reads those entries.
    Then: It defers rather than booking an uncertain fee.
    """
    postings = {
        "L1": _posting("T1", "EURC", "-0.000300", "0.039025", ledger_type="margin"),
        "L2": _posting(
            "T1", "XETH", "-0.0000184466", "0.0000000000", ledger_type="collateralconversion"
        ),
        "L3": _posting("T1", "EURC", "0.039325", "0.000000", ledger_type="collateralconversion"),
    }
    if change is None:
        del postings[ledger_id]
    else:
        postings[ledger_id].update(change)
    ledgers: dict[str, object] = dict(postings)
    read = _margin_fill_lookup(ledgers, {"leverage": "3:1"})
    assert await read_kraken_order_fills(read, "O1", _currency_code) is None


async def test_read_kraken_order_fills_defers_null_linked_margin_posting() -> None:
    """Require the actual margin row behind the linked ledger ID.

    Given: The ledger response echoes a linked ID but supplies no row.
    When: Recovery looks for the fee in the ledger.
    Then: It cannot recover the fill from that ID alone.
    """
    read = _margin_fill_lookup({"L1": None}, {"leverage": "3:1"})
    assert await read_kraken_order_fills(read, "O1", _currency_code) is None
    assert read.await_count == 3


@pytest.mark.parametrize(
    ("pair", "nominal_fee", "asset", "posted_fee"),
    [
        pytest.param("UNKNOWN", "0.0390", "ZEUR", "0.0390", id="unknown-trade-pair"),
        pytest.param(None, "0.0390", "ZEUR", "0.0390", id="missing-trade-pair"),
        pytest.param("XXBTZUSD", "0.0390", "ZEUR", "0.0390", id="unrelated-trade-pair"),
        pytest.param("XXBTZEUR", None, "ZEUR", "0.0390", id="missing-nominal-fee"),
        pytest.param("XXBTZEUR", "-0.0390", "ZEUR", "0.0390", id="negative-nominal"),
        pytest.param("XXBTZEUR", "1e400", "ZEUR", "0.0390", id="unrepresentable-nominal"),
        pytest.param("XXBTZEUR", "1e-400", "ZEUR", "0.0000", id="underflowing-nominal"),
        pytest.param("XXBTZEUR", "1e200", "ZEUR", "0.0390", id="out-of-range-rounding"),
        pytest.param("XXBTZEUR", "0.0391500", "ZEUR", "0.0391", id="wrong-round-up-amount"),
        pytest.param("XXBTZEUR", "0.0390", "EURC", "0.039000", id="missing-conversion-for-eurc"),
        pytest.param("XXBTZEUR", "0.0390", "USD", "0.0390", id="unwitnessed-asset"),
    ],
)
async def test_read_kraken_order_fills_defers_unproven_nominal_fee(
    pair: object, nominal_fee: object, asset: str, posted_fee: str
) -> None:
    """Require both a known quote currency and a proved match to the ledger fee.

    Given: A leveraged order whose reported fee or pair conflicts with linked evidence.
    When: Recovery tries to prove the nominal fee from the margin posting.
    Then: It leaves the fill unresolved to retry the evidence lookup later.
    """
    read = _margin_fill_lookup(
        {"L1": _posting("T1", asset, "0.0000", posted_fee, ledger_type="margin")},
        {"leverage": "3:1"},
        pair=pair,
        nominal_fee=nominal_fee,
    )
    assert await read_kraken_order_fills(read, "O1", _currency_code) is None


@pytest.mark.parametrize("posted_fee", ["0.039000", "0.0391"])
async def test_read_kraken_order_fills_matches_exact_same_asset_outside_eur(
    posted_fee: str,
) -> None:
    """Require exact agreement on pairs without a witnessed posting rule.

    Given: A leveraged BTC-USD trade where the ledger also charges USD.
    When: Recovery verifies the reported quote fee against the ledger.
    Then: An exact numeric match recovers the nominal fee and a difference defers the fill.
    """
    read = _margin_fill_lookup(
        {"L1": _posting("T1", "USD", "0.0000", posted_fee, ledger_type="margin")},
        {"leverage": "3:1"},
        pair="XXBTZUSD",
        nominal_fee="0.0390",
    )
    fills = await read_kraken_order_fills(read, "O1", _currency_code)
    if posted_fee == "0.0391":
        assert fills is None
        return
    assert fills is not None
    (fill,) = fills
    assert [(fee.asset, fee.quantity_decimal) for fee in fill.fees] == [("USD", "0.0390")]


@pytest.mark.parametrize(
    ("trade_id_raw", "maker_raw", "expected_tid", "expected_liq"),
    [
        (True, None, None, None),
        (0, "unknown", None, None),
        ("bad", None, None, None),
        ("0", None, None, None),
    ],
)
async def test_read_kraken_order_fills_normalizes_optional_trade_metadata(
    trade_id_raw: object,
    maker_raw: object,
    expected_tid: int | None,
    expected_liq: str | None,
) -> None:
    """Optional trade_id and maker metadata normalize invalid sentinels to None.

    Given: A single-fill Kraken order whose QueryTrades entry carries optional/edge
        trade_id and maker values,
    When: read_kraken_order_fills parses the response,
    Then: Invalid or absent metadata normalizes to None while preserving the valid fill.
    """
    orders = {"O1": {"status": "open", "vol_exec": "0.00002", "trades": ["T1"]}}
    trades = {
        "T1": {
            "ordertxid": "O1",
            "vol": "0.00002",
            "price": "50000.0",
            "cost": "1.0",
            "time": "1700000001.0",
            "trade_id": trade_id_raw,
            "maker": maker_raw,
            "ledgers": ["L1", "L2"],
        }
    }
    ledgers = {
        "L1": _posting("T1", "XXBT", "0.00002", "0"),
        "L2": _posting("T1", "ZEUR", "-1", "0.01"),
    }
    read = AsyncMock(side_effect=[orders, trades, ledgers])
    fills = await read_kraken_order_fills(read, "O1", _currency_code)
    assert fills is not None
    assert fills[0].trade_id == expected_tid
    assert fills[0].liquidity_ind == expected_liq


@pytest.mark.parametrize(
    "responses",
    [
        [{}],
        [{"O1": {"status": "open", "vol_exec": "0", "trades": ["T1"]}}],
        [{"O1": {"status": "closed", "vol_exec": "0.00002", "trades": []}}],
        [{"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}}, {}],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O2",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "0",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "253402300800",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1e1000000",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "cost": "-1",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00006", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
            {},
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
            {
                "L1": _posting("T2", "XXBT", "0.00002", "0"),
                "L2": _posting("T1", "ZEUR", "-1", "0.01"),
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
            {
                "L1": _posting("T1", "XXBT", "0.00002", "0"),
                "L2": _posting("T1", "XXBT", "-1", "0.01"),
            },
        ],
        [
            {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}},
            {
                "T1": {
                    "ordertxid": "O1",
                    "vol": "0.00002",
                    "price": "50000",
                    "time": "1700000001",
                    "ledgers": ["L1", "L2"],
                }
            },
            {
                "L1": _posting("T1", "XXBT", "0.00002", "0"),
                "L2": _posting("T1", "ZEUR", "-1", "-0.01"),
            },
        ],
    ],
)
async def test_read_kraken_order_fills_fails_closed_on_incomplete_or_bad_evidence(
    responses: list[dict[str, object]],
) -> None:
    """Fail closed to None whenever order, trade, or ledger responses are incomplete or invalid.

    Given: Incomplete or contradictory QueryOrders, QueryTrades, or QueryLedgers responses,
    When: read_kraken_order_fills inspects them,
    Then: None is returned so the caller defers rather than fabricating fill or fee data.
    """
    read = AsyncMock(side_effect=responses)
    assert await read_kraken_order_fills(read, "O1", _currency_code) is None


async def test_read_kraken_order_fills_rejects_missing_posting_after_batch_lookup() -> None:
    """Fail closed when _resolve_trade_fee_breakdown encounters a missing posting key.

    Given: A trade referencing a ledger key absent from the postings mapping,
    When: _resolve_trade_fee_breakdown is exercised via patched postings,
    Then: read_kraken_order_fills returns None.
    """
    orders = {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}}
    trades = {
        "T1": {
            "ordertxid": "O1",
            "vol": "0.00002",
            "price": "50000",
            "time": "1700000001",
            "ledgers": ["L1", "L2"],
        }
    }
    read = AsyncMock(side_effect=[orders, trades])
    with patch(
        "snapper.infrastructure.exchanges.kraken_ledger._read_oneshot_ledger_postings",
        new=AsyncMock(return_value={"L1": _posting("T1", "XXBT", "0.00002", "0")}),
    ):
        assert await read_kraken_order_fills(read, "O1", _currency_code) is None


@pytest.mark.parametrize(
    ("raw_time", "expected_timestamp"),
    [
        ("1798286400.1235", datetime(2026, 12, 26, 12, 0, 0, 123500, tzinfo=UTC)),
        ("1798286400.123456", datetime(2026, 12, 26, 12, 0, 0, 123456, tzinfo=UTC)),
        ("1798286400.9999999", datetime(2026, 12, 26, 12, 0, 0, 999999, tzinfo=UTC)),
        (
            "1798286400.9999999999999999999",
            datetime(2026, 12, 26, 12, 0, 0, 999999, tzinfo=UTC),
        ),
        (
            "253402300799.9999999999999999999",
            datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC),
        ),
        ("0.0000001", datetime(1970, 1, 1, 0, 0, 0, 0, tzinfo=UTC)),
    ],
)
async def test_read_kraken_order_fills_converts_decimal_timestamps_without_float_drift(
    raw_time: str, expected_timestamp: datetime
) -> None:
    """Convert QueryTrades Unix timestamps via exact Decimal microsecond flooring.

    Given: A QueryTrades entry carrying a 4-decimal, 6-decimal, or sub-microsecond
        Unix epoch timestamp string,
    When: read_kraken_order_fills parses the trade timestamp,
    Then: The resulting UTC datetime matches exact integer Decimal microsecond flooring
        without binary64 float rounding drift across microsecond or second boundaries.
    """
    orders = {"O1": {"status": "closed", "vol_exec": "0.00002", "trades": ["T1"]}}
    trades = {
        "T1": {
            "ordertxid": "O1",
            "vol": "0.00002",
            "price": "50000.0",
            "cost": "1.0",
            "time": raw_time,
            "trade_id": 42,
            "maker": False,
            "ledgers": ["L1", "L2"],
        }
    }
    ledgers = {
        "L1": _posting("T1", "XXBT", "0.00002", "0"),
        "L2": _posting("T1", "ZEUR", "-1", "0.01"),
    }
    read = AsyncMock(side_effect=[orders, trades, ledgers])
    fills = await read_kraken_order_fills(read, "O1", _currency_code)
    assert fills is not None
    assert len(fills) == 1
    assert fills[0].timestamp == expected_timestamp
