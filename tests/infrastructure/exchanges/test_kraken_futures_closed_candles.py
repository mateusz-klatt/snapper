"""Validate bounded Kraken Futures Charts 1m history without inventing missing statistics."""

from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_closed_candles import ClosedCandleRequest
from snapper.infrastructure.exchanges.kraken_futures_closed_candles import (
    parse_kraken_futures_closed_candles,
)


def _request() -> ClosedCandleRequest:
    """Build one canonical bounded Kraken Futures Charts request."""
    return ClosedCandleRequest(
        symbol="BTC-USD-PERP",
        pair="PF_XBTUSD",
        start=datetime(2026, 12, 25, 18, 55, tzinfo=UTC),
        end=datetime(2026, 12, 25, 19, 5, tzinfo=UTC),
        observed_at=datetime(2026, 12, 25, 19, 5, 30, tzinfo=UTC),
    )


def _row(open_at: datetime, *, volume: object = "12.5") -> dict[str, object]:
    """Build one Kraken Futures Charts wire row."""
    return {
        "time": int(open_at.timestamp()) * 1000,
        "open": "100.0",
        "high": "105.0",
        "low": "99.0",
        "close": "102.0",
        "volume": volume,
    }


def test_parse_preserves_window_bounds_and_distinguishes_zero_volume() -> None:
    """Closed Futures rows keep OHLCV, mark zero-volume as zero trades, and omit VWAP.

    Given: A Charts response containing rows before, inside, and at/after the window,
        including both a traded minute and a zero-volume minute.
    When: The payload is parsed for the bounded closed request.
    Then: Only rows in ``[start, end)`` remain, ``vwap`` is ``None`` for all rows,
        traded minutes keep ``trades=None``, and zero-volume minutes carry ``trades=0``.
    """
    request = _request()
    before = request.start - timedelta(minutes=1)
    traded = request.start
    quiet = request.start + timedelta(minutes=1)
    tiny = request.start + timedelta(minutes=2)
    signed_zero = request.start + timedelta(minutes=3)
    at_end = request.end
    payload = {
        "candles": [
            _row(before),
            _row(traded, volume="4.25"),
            {
                "time": int(quiet.timestamp()) * 1000,
                "open": 102.0,
                "high": 102.0,
                "low": 102.0,
                "close": 102.0,
                "volume": 0,
            },
            _row(tiny, volume="1e-12"),
            _row(signed_zero, volume="-0.0"),
            _row(at_end),
        ],
        "more_candles": True,
    }

    candles = parse_kraken_futures_closed_candles(payload, request)

    assert [c.interval_begin for c in candles] == [traded, quiet, tiny, signed_zero]
    assert candles[0].symbol == "BTC-USD-PERP"
    assert (candles[0].open, candles[0].high, candles[0].low, candles[0].close) == (
        100.0,
        105.0,
        99.0,
        102.0,
    )
    assert candles[0].volume == 4.25
    assert candles[0].vwap is None
    assert candles[0].trades is None
    assert candles[0].complete is True
    assert candles[0].interval == 60
    assert candles[1].volume == 0.0
    assert candles[1].vwap is None
    assert candles[1].trades == 0
    assert candles[2].volume == 1e-12
    assert candles[2].trades is None
    assert candles[3].volume == 0.0
    assert candles[3].trades == 0


def test_parse_accepts_empty_candles_list() -> None:
    """An empty venue response yields no candles without raising.

    Given: A valid Charts envelope with an empty ``candles`` list.
    When: Closed history is parsed.
    Then: An empty list is returned.
    """
    assert parse_kraken_futures_closed_candles({"candles": []}, _request()) == []


@pytest.mark.parametrize(
    "payload",
    [
        "not-a-dict",
        {"error": "rate_limited", "candles": []},
        {"candles": "not-a-list"},
        {"candles": [_row(datetime(2026, 12, 25, 18, 55, tzinfo=UTC))] * 2001},
        {"candles": ["not-a-dict"]},
        {"candles": [{"time": 1766688900000, "open": "100.0"}]},
    ],
)
def test_parse_rejects_malformed_envelopes_and_oversized_responses(payload: object) -> None:
    """Malformed envelopes, errors, and oversized lists fail closed.

    Given: A non-dict payload, error field, non-list candles, oversized list,
        non-dict item, or item missing required OHLCV keys.
    When: Closed history is parsed.
    Then: A ``ValueError`` is raised.
    """
    with pytest.raises(ValueError, match="Kraken Futures OHLC"):
        parse_kraken_futures_closed_candles(payload, _request())


@pytest.mark.parametrize(
    "bad_time",
    [
        True,
        "1766688900000",
        -60_000,
        1766688900001,
        10**25 * 60_000,
    ],
)
def test_parse_rejects_invalid_timestamps(bad_time: object) -> None:
    """Timestamps must be nonnegative whole-minute epoch milliseconds.

    Given: A candle row with a boolean, string, negative, unaligned, or
        out-of-range epoch-millisecond timestamp.
    When: Closed history is parsed.
    Then: A ``ValueError`` is raised.
    """
    row = _row(_request().start)
    row["time"] = bad_time
    with pytest.raises(ValueError, match="timestamp"):
        parse_kraken_futures_closed_candles({"candles": [row]}, _request())


@pytest.mark.parametrize(
    "overrides",
    [
        {"open": True},
        {"high": "bad"},
        {"low": "nan"},
        {"close": "inf"},
        {"volume": "1e500"},
        {"low": "0"},
        {"low": "101.0", "open": "100.0"},
        {"high": "101.0", "close": "102.0"},
        {"volume": "-0.1"},
    ],
)
def test_parse_rejects_invalid_numbers_and_geometry(overrides: dict[str, object]) -> None:
    """Non-finite, boolean, negative-volume, or inconsistent OHLC values are refused.

    Given: A candle row with one corrupted numeric field or impossible OHLC geometry.
    When: Closed history is parsed.
    Then: A ``ValueError`` is raised.
    """
    row = _row(_request().start) | overrides
    with pytest.raises(ValueError, match="Kraken Futures OHLC"):
        parse_kraken_futures_closed_candles({"candles": [row]}, _request())


def test_parse_rejects_duplicate_and_unordered_minutes() -> None:
    """Non-ascending candle sequences fail closed instead of picking a winner.

    Given: A Charts response with duplicate or descending timestamps.
    When: Closed history is parsed.
    Then: A ``ValueError`` is raised for both cases.
    """
    request = _request()
    first = _row(request.start)
    second = _row(request.start + timedelta(minutes=1))
    with pytest.raises(ValueError, match="duplicate or unordered"):
        parse_kraken_futures_closed_candles({"candles": [first, first]}, request)
    with pytest.raises(ValueError, match="duplicate or unordered"):
        parse_kraken_futures_closed_candles({"candles": [second, first]}, request)


@pytest.mark.asyncio
async def test_client_get_closed_1m_candles_dispatches_routed_charts_request() -> None:
    """Client closed-1m fetch queries Kraken Futures Charts trade/1m via routed REST.

    Given: A ``KrakenFuturesExchangeClient`` with a stubbed routed REST dispatcher and
        CCXT client returning one Charts trade 1m row.
    When: ``get_closed_1m_candles`` is called for ``BTC-USD-PERP`` over a 5-minute window.
    Then: The CCXT ``chartsGetPriceTypeSymbolInterval`` call receives ``from`` and ``to``
        bounds matching ``[start, end - 1s]`` and returns validated ``FuturesClosedCandle``s.
    """
    client = KrakenFuturesExchangeClient(sandbox=False)
    start = datetime(2026, 12, 25, 18, 55, tzinfo=UTC)
    end = datetime(2026, 12, 25, 19, 0, tzinfo=UTC)
    payload = {"candles": [_row(start, volume="3.5")]}
    ccxt_mock = MagicMock()
    ccxt_mock.chartsGetPriceTypeSymbolInterval = MagicMock(return_value=payload)
    client._ccxt_client = ccxt_mock

    async def _run_sync(
        *,
        operation: str,
        kind: str,
        target: str,
        sync_call: Callable[[], dict[str, object]],
    ) -> dict[str, object]:
        assert operation == "closed_ohlc_catchup"
        assert kind == "public_read"
        return sync_call()

    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.native_to_kraken_futures_ws",
            return_value="PF_XBTUSD",
        ),
        patch.object(client, "_dispatch_routed_rest", new=AsyncMock(side_effect=_run_sync)),
    ):
        candles = await client.get_closed_1m_candles("BTC-USD-PERP", start, end)

    ccxt_mock.chartsGetPriceTypeSymbolInterval.assert_called_once_with(
        {
            "symbol": "PF_XBTUSD",
            "price_type": "trade",
            "interval": "1m",
            "from": int(start.timestamp()),
            "to": int(end.timestamp()) - 1,
        }
    )
    assert len(candles) == 1
    assert candles[0].symbol == "BTC-USD-PERP"
    assert candles[0].interval_begin == start
    assert candles[0].volume == 3.5
    assert candles[0].vwap is None
    assert candles[0].trades is None


@pytest.mark.asyncio
async def test_client_disconnect_websocket_and_trade_epoch_helpers() -> None:
    """WebSocket teardown keeps REST intact while trade liveness and builder state fence cleanly.

    Given: A ``KrakenFuturesExchangeClient`` with an active WS client, confirmed trade health,
        and a queued trade-built candle.
    When: ``disconnect_websocket`` runs across empty, failed-close, replaced-slot, and owned-slot
        cases, and ``trade_live_since``, ``await_trade_replay``, and ``reset_trade_candle_epoch``
        are invoked.
    Then: Only an owned closed WS slot is cleared, trade liveness withdraws until re-confirmed,
        and queued trade-built candles are drained.
    """
    client = KrakenFuturesExchangeClient(sandbox=False)
    await client.disconnect_websocket()
    assert client._ws_client is None

    ws_first = MagicMock()
    client._ws_client = ws_first
    with patch.object(client, "_bounded_ws_close", new=AsyncMock(return_value=False)):
        await client.disconnect_websocket()
    assert client._ws_client is ws_first

    ws_replacement = MagicMock()

    async def _close_and_replace(_ws: object, _label: str) -> bool:
        client._ws_client = ws_replacement
        return True

    with patch.object(client, "_bounded_ws_close", new=AsyncMock(side_effect=_close_and_replace)):
        await client.disconnect_websocket()
    assert client._ws_client is ws_replacement

    with patch.object(client, "_bounded_ws_close", new=AsyncMock(return_value=True)):
        await client.disconnect_websocket()
    assert client._ws_client is None

    client._health_tracker.mark_pending("trade", "PF_XBTUSD")
    client._health_tracker.mark_confirmed("trade", "PF_XBTUSD")
    assert client.trade_live_since("PF_XBTUSD") is not None
    assert client.await_trade_replay(["PF_XBTUSD"]) == 1
    assert client.trade_live_since("PF_XBTUSD") is None

    queued = CandleUpdate(
        symbol="BTC-USD-PERP",
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1.0,
        vwap=100.2,
        trades=1,
        interval_begin=datetime(2026, 12, 25, 18, 55, tzinfo=UTC),
        interval=60,
        complete=True,
    )
    client._candle_queue.put_nowait(queued)
    previous_builder = client._candle_builder
    client.reset_trade_candle_epoch()
    assert client._candle_builder is not previous_builder
    assert client._candle_queue.empty()
