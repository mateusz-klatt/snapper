"""Tests for the offline Kraken REST and WebSocket codec checks."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import kraken.futures.websocket as futures_websocket
import kraken.spot.websocket.connectors as spot_websocket
import pytest

from scripts.public_image import exchange_codecs


def test_require_and_response_helpers() -> None:
    """Enforce runtime assertions and construct synthetic JSON responses.

    Given: Boolean assertions and a dictionary payload.
    When: require() and response() run.
    Then: True passes, False raises RuntimeError, and response encodes UTF-8 JSON.
    """
    exchange_codecs.require(True, "ok")
    with pytest.raises(RuntimeError, match="broken"):
        exchange_codecs.require(False, "broken")
    reply = exchange_codecs.response({"ok": True})
    assert reply.status_code == 200
    assert reply.json() == {"ok": True}


def test_check_rest_and_main_pass_with_synthetic_transports(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exercise REST, WebSocket, and CCXT codec checks offline.

    Given: Synthetic transport callbacks and both orjson-present and orjson-absent states.
    When: main() and check_ccxt_websocket() run.
    Then: All codec checks pass and return exit code zero.
    """

    class _FakeClient:
        """Minimal CCXT WebSocket client stub invoking the supplied sink."""

        def __init__(self, _url: str, sink: MagicMock, *_args: object) -> None:
            """Store the decoded frame sink."""
            self._sink = sink

        def handle_text_or_binary_message(self, message: str) -> None:
            """Decode one JSON frame and pass it to the sink."""
            self._sink(self, json.loads(message))

    fake_ws = SimpleNamespace(json_parser=json, Client=_FakeClient)
    fake_rest = SimpleNamespace(json_parser=json)
    real_import = exchange_codecs.importlib.import_module

    def _import_module(name: str) -> object:
        """Return lightweight stubs for CCXT internal modules."""
        if name == "ccxt.async_support.base.ws.client":
            return fake_ws
        if name == "ccxt.base.exchange":
            return fake_rest
        return real_import(name)

    monkeypatch.setattr(spot_websocket, "json", json)
    monkeypatch.setattr(futures_websocket, "json", json)
    monkeypatch.setattr(exchange_codecs.importlib, "import_module", _import_module)
    monkeypatch.setattr(exchange_codecs, "find_spec", lambda _name: None)
    assert exchange_codecs.main() == 0

    monkeypatch.setattr(exchange_codecs, "find_spec", lambda _name: object())
    exchange_codecs.check_ccxt_websocket()

    output = capsys.readouterr().out
    assert "PASS Spot and Futures native SDK and CCXT REST codecs" in output
    assert "PASS Spot and Futures native SDK and CCXT WebSocket codecs" in output


async def test_check_websocket_ignores_duplicate_frames() -> None:
    """Resolve the future on the first callback and ignore subsequent frames.

    Given: A WebSocket client stub that invokes its callback twice before closing.
    When: check_websocket() runs.
    Then: The first frame satisfies the check and the second does not fail the future.
    """
    frame: dict[str, object] = {"channel": "executions", "type": "update"}

    class _DoubleCallbackClient:
        """Stub SDK client delivering two callbacks and exercising recv twice."""

        def __init__(self, callback: object) -> None:
            """Capture the async frame callback."""
            self._callback = callback
            self._task: asyncio.Task[None] | None = None

        async def start(self) -> None:
            """Invoke the mocked dial and deliver two callbacks."""
            exchange_codecs.response({})
            assert callable(self._callback)
            await self._callback(frame)
            await self._callback(frame)

        async def close(self) -> None:
            """Complete shutdown cleanly."""
            return None

    await exchange_codecs.check_websocket(
        _DoubleCallbackClient,
        "scripts.public_image.exchange_codecs.response",
        frame,
    )
