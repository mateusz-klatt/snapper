"""Verify the Kraken trade-group adapter with synthetic HTTP through real CCXT."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import field
from decimal import Decimal
from io import BytesIO

import ccxt
import pytest
import requests
from loguru import logger
from requests.adapters import HTTPAdapter

from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookupOperation

_TIMESTAMP = "1798833900.123456789"
_RESULT = b'{"error":[],"result":{"row":{"time":1798833900.123456789}}}'
_PRIVATE_DETAIL = "synthetic-private-order-details"
_PARAMS: dict[str, object] = {"txid": "row"}


@dataclass(slots=True)
class _PrivateTransport:
    """Replace only the final requests HTTP step of the real CCXT client."""

    entity: bytes = _RESULT
    calls: list[tuple[str, object]] = field(default_factory=list)

    def send(self, request: requests.PreparedRequest, **options: object) -> requests.Response:
        """Return synthetic JSON and record the actual socket timeout."""
        assert request.url is not None
        self.calls.append((request.url.rsplit("/", 1)[-1], options["timeout"]))
        response = requests.Response()
        response.status_code = 200
        response.url = request.url
        response.request = request
        response.headers["Content-Type"] = "application/json"
        response.raw = BytesIO(self.entity)
        return response


@pytest.fixture
async def private_client(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[KrakenExchangeClient, _PrivateTransport]]:
    """Create one authenticated CCXT client without outgoing socket traffic."""
    transport = _PrivateTransport()
    monkeypatch.setattr(HTTPAdapter, "send", transport.send)
    client = KrakenExchangeClient(api_key="test-key", api_secret="c2VjcmV0")
    try:
        yield client, transport
    finally:
        await client.disconnect()


@pytest.mark.parametrize("operation", ["QueryOrders", "QueryTrades"])
async def test_exact_lookup_preserves_native_time_and_restores_ordinary_reads(
    private_client: tuple[KrakenExchangeClient, _PrivateTransport],
    operation: KrakenPrivateLookupOperation,
) -> None:
    """Use the precise JSON decoder and short socket timeout only for proof requests.

    Args:
        private_client: Synthetic HTTP over a real Kraken CCXT client.
        operation: A native private history endpoint admitted to the proof lookup.

    Given: A time value beyond binary float precision in the native wire reply.
    When: A proof read is followed by the normal private read on the same client.
    Then: The exact read retains the value and the normal read retains its prior behavior.
    """
    client, transport = private_client
    ledger = client._get_ledger_ccxt_client()
    original_timeout = ledger.timeout
    exact = await client.read_spot_trade_group_lookup(operation, _PARAMS)
    assert exact == {"row": {"time": Decimal(_TIMESTAMP)}}
    assert ledger.timeout == original_timeout

    ordinary = await client._read_oneshot_private_result(operation, _PARAMS)
    assert ordinary == {"row": {"time": float(_TIMESTAMP)}}
    assert ledger.timeout == original_timeout
    assert transport.calls == [(operation, 1.0), (operation, original_timeout / 1000)]


@pytest.mark.parametrize(
    "operation",
    [
        "Balance",
        "BalanceEx",
        "ClosedOrders",
        "GetApiKeyInfo",
        "OpenOrders",
        "OpenPositions",
        "QueryLedgers",
    ],
)
async def test_exact_lookup_rejects_nonproof_operations_without_sending(
    private_client: tuple[KrakenExchangeClient, _PrivateTransport],
    operation: KrakenPrivateLookupOperation,
) -> None:
    """Reject other private operations before sending or using the evidence reader.

    Args:
        private_client: Synthetic HTTP over a real Kraken CCXT client.
        operation: A private route outside the trade-group proof surface.

    Given: A supported private lookup endpoint other than QueryOrders or QueryTrades.
    When: It is requested through the exact trade-group adapter.
    Then: The call raises before sending an HTTP request.
    """
    client, transport = private_client
    with pytest.raises(ValueError, match="Unsupported Kraken Spot trade group history lookup"):
        await client.read_spot_trade_group_lookup(operation, _PARAMS)
    assert transport.calls == []


async def test_exact_lookup_skips_an_occupied_private_nonce(
    private_client: tuple[KrakenExchangeClient, _PrivateTransport],
) -> None:
    """Keep the proof path from adding to the queue behind a busy private nonce.

    Args:
        private_client: Synthetic HTTP over a real Kraken CCXT client.

    Given: A private operation already holds the client lock.
    When: A trade-group read is attempted while the lock stays held.
    Then: It returns busy without waiting for the lock or sending any request.
    """
    client, transport = private_client
    async with client._private_rest_lock:
        with pytest.raises(PrivateRestBusyError):
            await asyncio.wait_for(client.read_spot_trade_group_lookup("QueryTrades", _PARAMS), 0.5)
    assert transport.calls == []


@pytest.mark.parametrize(
    "payload",
    [
        b'{"error":[],"result":{"row":{},"row":{"time":1.25}}}',
        b'{"error":[],"result":{"row":{"time":NaN}}}',
    ],
    ids=["duplicate-result-key", "nonfinite-number"],
)
async def test_exact_lookup_rejects_ambiguous_wire_json(
    private_client: tuple[KrakenExchangeClient, _PrivateTransport], payload: bytes
) -> None:
    """Reject ambiguous native evidence before interpreting a trade identity or amount.

    Given: An authenticated HTTP reply with duplicate keys or a nonfinite numeric value.
    When: The exact trade-group path decodes the native text.
    Then: The shared strict JSON parser refuses it after one private request.
    """
    client, transport = private_client
    transport.entity = payload
    with pytest.raises(ValueError, match="Kraken private lookup envelope is malformed"):
        await client.read_spot_trade_group_lookup("QueryTrades", _PARAMS)
    assert transport.calls == [("QueryTrades", 1.0)]


async def test_exact_lookup_restores_socket_timeout_and_redacts_a_ccxt_error(
    private_client: tuple[KrakenExchangeClient, _PrivateTransport],
) -> None:
    """Restore ordinary reads and log only the exception type after a rejected proof.

    Args:
        private_client: Synthetic HTTP over a real Kraken CCXT client.

    Given: A native reply containing private text in a Kraken error response.
    When: Real CCXT rejects the proof reply and a normal read follows.
    Then: The error log omits private text and the same client uses its ordinary timeout and decoder.
    """
    client, transport = private_client
    ledger = client._get_ledger_ccxt_client()
    original_timeout = ledger.timeout
    transport.entity = ('{"error":["EGeneral:' + _PRIVATE_DETAIL + '"]}').encode()
    records: list[str] = []
    sink = logger.add(records.append, format="{message}", level="WARNING", diagnose=False)
    try:
        with pytest.raises(ccxt.ExchangeError, match=_PRIVATE_DETAIL):
            await client.read_spot_trade_group_lookup("QueryTrades", _PARAMS)
    finally:
        logger.remove(sink)
    assert ledger.timeout == original_timeout
    assert any("Kraken trade group lookup failed (ExchangeError)" in record for record in records)
    assert all(_PRIVATE_DETAIL not in record for record in records)

    transport.entity = _RESULT
    ordinary = await client._read_oneshot_private_result("QueryTrades", _PARAMS)
    assert ordinary == {"row": {"time": float(_TIMESTAMP)}}
    assert transport.calls == [("QueryTrades", 1.0), ("QueryTrades", original_timeout / 1000)]
