"""Verify the codec used by Snapper's real CCXT clients without venue traffic."""

import json
from decimal import Decimal

import ccxt
import pytest

from snapper.infrastructure.exchanges.implementations.kraken import _EXACT_TRADE_GROUP_READ
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)


@pytest.mark.asyncio
async def test_real_ccxt_clients_use_stdlib_json_per_instance() -> None:
    """Keep JSON parsing and compact encoding on the configured CCXT instances.

    Given: The default CCXT methods and real Spot, ledger, and Futures clients.
    When: The clients read ordinary JSON and the ledger client reads a native group proof.
    Then: Only the scoped ledger proof preserves decimal precision, and defaults stay intact.
    """
    default_codecs = (ccxt.Exchange.on_json_response, ccxt.Exchange.json)
    spot = KrakenExchangeClient()
    futures = KrakenFuturesExchangeClient()
    try:
        ordinary_clients = (spot.get_ccxt_client(), futures._ccxt_client)
        ledger = spot._get_ledger_ccxt_client()
        for client in ordinary_clients:
            assert client.on_json_response is json.loads
        assert ledger.on_json_response is KrakenExchangeClient._decode_ledger_json
        for client in (*ordinary_clients, ledger):
            assert client.parse_json('{"status":"open","amount":2}') == {
                "status": "open",
                "amount": 2,
            }
            assert client.parse_json('{"status":') is None
            assert client.json({"note": "caf\u00e9", "status": "open"}, params={}) == (
                '{"note":"caf\\u00e9","status":"open"}'
            )
        response = '{"time":1798833900.123456789}'
        ordinary = json.loads(response)
        with _EXACT_TRADE_GROUP_READ.set(True):
            assert ledger.parse_json(response) == {"time": Decimal("1798833900.123456789")}
            for client in ordinary_clients:
                assert client.parse_json(response) == ordinary
        assert ledger.parse_json(response) == ordinary
        assert (ccxt.Exchange.on_json_response, ccxt.Exchange.json) == default_codecs
    finally:
        await spot.disconnect()
        await futures.disconnect()


@pytest.mark.asyncio
async def test_ccxt_signing_uses_compact_stdlib_request_bodies() -> None:
    """Preserve the body formats CCXT uses for JSON requests.

    Given: A Spot client with synthetic credentials and request data.
    When: Its main and ledger CCXT clients sign requests without sending them.
    Then: Both prepare the body using compact standard-library JSON.
    """
    spot = KrakenExchangeClient(api_key="synthetic", api_secret="c3ludGhldGlj")
    params = {"orders": [{"symbol": "BTC-EUR", "note": "caf\u00e9"}]}
    try:
        for client in (spot.get_ccxt_client(), spot._get_ledger_ccxt_client()):
            signed = client.sign("AddOrderBatch", ["private"], "POST", params)
            body = json.loads(signed["body"])
            assert body["orders"] == params["orders"]
            assert signed["body"] == json.dumps(body, separators=(",", ":"))
    finally:
        await spot.disconnect()
