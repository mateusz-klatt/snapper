"""Exercise the locked Spot and Futures JSON adapters with synthetic transport replies."""

import asyncio
import base64
import importlib
import json
from importlib.util import find_spec
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import ccxt
import requests
from kraken.futures import FuturesWSClient
from kraken.futures import User as FuturesUser
from kraken.spot import SpotWSClient
from kraken.spot import User as SpotUser

_CREDENTIALS = {"key": "offline-fixture", "secret": base64.b64encode(b"offline-fixture").decode()}
_SPOT_FILL: dict[str, object] = {
    "channel": "executions",
    "type": "update",
    "data": [{"symbol": "BTC/USD", "last_qty": 0.001}],
}
_FUTURES_FILL: dict[str, object] = {
    "feed": "fills",
    "fills": [{"instrument": "PF_XBTUSD", "qty": 0.001}],
}


def require(condition: bool, message: str) -> None:
    """Keep the smoke assertions active even under Python optimization.

    Args:
        condition: Boolean invariant that must hold.
        message: Error message raised when the invariant fails.
    """
    if not condition:
        raise RuntimeError(message)


def response(payload: dict[str, object]) -> requests.Response:
    """Build a real Response with an in-memory JSON body.

    Args:
        payload: JSON-serializable response body dictionary.

    Returns:
        HTTP 200 response carrying the encoded payload.
    """
    reply = requests.Response()
    reply.status_code = 200
    reply.encoding = "utf-8"
    reply.headers["Content-Type"] = "application/json"
    reply._content = json.dumps(payload).encode()
    return reply


def check_rest() -> None:
    """Leave request creation, signing with dummy keys and decoding to the installed clients."""
    ccxt_keys = {"apiKey": _CREDENTIALS["key"], "secret": _CREDENTIALS["secret"]}
    spot_payload: dict[str, object] = {"error": [], "result": {"ZUSD": "12.50"}}
    futures_payload: dict[str, object] = {
        "result": "success",
        "accounts": {"flex": {"balanceValue": 12.5}},
    }
    with patch.object(requests.Session, "request", return_value=response(spot_payload)) as send:
        require(
            SpotUser(key=_CREDENTIALS["key"], secret=_CREDENTIALS["secret"]).get_account_balance()
            == spot_payload["result"],
            "Spot SDK REST decode",
        )
        require(
            ccxt.kraken(ccxt_keys).private_post_balance() == spot_payload, "Spot CCXT REST decode"
        )
        require(send.call_count == 2, "Expected two mocked Spot REST transport calls")
    with patch.object(requests.Session, "request", return_value=response(futures_payload)) as send:
        require(
            FuturesUser(key=_CREDENTIALS["key"], secret=_CREDENTIALS["secret"]).get_wallets()
            == futures_payload,
            "Futures SDK REST decode",
        )
        require(
            ccxt.krakenfutures(ccxt_keys).private_get_accounts() == futures_payload,
            "Futures CCXT REST decode",
        )
        require(send.call_count == 2, "Expected two mocked Futures REST transport calls")
    print("PASS Spot and Futures native SDK and CCXT REST codecs")


async def check_websocket(
    client_type: type[SpotWSClient] | type[FuturesWSClient],
    transport: str,
    frame: dict[str, object],
) -> None:
    """Replace only the dial and socket I/O, then wait for the real SDK's decoded callback.

    Args:
        client_type: Kraken Spot or Futures WebSocket client class to test.
        transport: Dotted patch target for the WebSocket connector function.
        frame: Synthetic JSON message frame offered to the client.
    """
    received = asyncio.get_running_loop().create_future()
    closing = asyncio.Event()
    offered = False

    async def on_message(message: dict[str, object]) -> None:
        if not received.done():
            received.set_result(message)

    async def recv() -> str:
        nonlocal offered
        if not offered:
            offered = True
            return json.dumps(frame)
        await closing.wait()
        return "{}"

    socket = MagicMock()
    socket.recv = recv
    socket.send = AsyncMock()
    socket.close = AsyncMock()
    connection = MagicMock()
    connection.__aenter__.return_value = socket
    with patch(transport, return_value=connection) as dial:
        client = client_type(callback=on_message)
        try:
            async with asyncio.timeout(12):
                await client.start()
                require(await received == frame, f"{client_type.__name__} WebSocket decode")
        finally:
            closing.set()
            await asyncio.wait_for(client.close(), timeout=12)
        dial.assert_called_once()


def check_ccxt_websocket() -> None:
    """Check the same synthetic frame shapes through CCXT's shared text decoder."""
    ws = importlib.import_module("ccxt.async_support.base.ws.client")
    rest = importlib.import_module("ccxt.base.exchange")
    if find_spec("orjson") is None:
        require(
            ws.json_parser is json and rest.json_parser is json, "CCXT did not select stdlib JSON"
        )
    sink = MagicMock()
    client = ws.Client("wss://offline.invalid", sink, MagicMock(), MagicMock(), MagicMock())
    for frame in (_SPOT_FILL, _FUTURES_FILL):
        client.handle_text_or_binary_message(json.dumps(frame))
        sink.assert_called_with(client, frame)
    require(sink.call_count == 2, "CCXT did not deliver both mocked WebSocket frames")


async def check_websockets() -> None:
    """Exercise both installed WebSocket client types and their common CCXT alternative."""
    await check_websocket(SpotWSClient, "kraken.spot.websocket.connectors.connect", _SPOT_FILL)
    await check_websocket(FuturesWSClient, "kraken.futures.websocket.connect", _FUTURES_FILL)
    check_ccxt_websocket()
    print("PASS Spot and Futures native SDK and CCXT WebSocket codecs")


def main() -> int:
    """Run all offline REST and WebSocket codec checks.

    Returns:
        Zero exit status once every codec check succeeds.
    """
    check_rest()
    asyncio.run(check_websockets())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
