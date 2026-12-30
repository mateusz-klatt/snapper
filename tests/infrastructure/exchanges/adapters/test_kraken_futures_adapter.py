"""Tests for Kraken Futures data format adapter functions."""

from collections.abc import Generator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import patch

import pytest

from snapper.infrastructure.exchanges.adapters.kraken_futures import _raw_fill_decimal
from snapper.infrastructure.exchanges.adapters.kraken_futures import _tick_size_to_precision
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_fill
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_instrument
from snapper.infrastructure.exchanges.adapters.kraken_futures import (
    parse_kraken_futures_instrument_list,
)
from snapper.infrastructure.exchanges.adapters.kraken_futures import (
    parse_kraken_futures_order_status,
)
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_ticker
from snapper.infrastructure.exchanges.adapters.kraken_futures import (
    parse_kraken_futures_ticker_list,
)
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_trade
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_trade_list
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)

_TIMESTAMP_PATH_CASES = (
    (
        8615030419946,
        "2243-01-01T00:00:19.946000Z",
    ),
    (
        -32264771900095,
        "0947-07-28T03:21:39.905000Z",
    ),
    (
        -1,
        "1969-12-31T23:59:59.999999Z",
    ),
    (
        0,
        "1970-01-01T00:00:00.000999Z",
    ),
    (
        1,
        "1970-01-01T00:00:00.001999Z",
    ),
    (
        1710053999999,
        "2024-03-10T01:59:59.999500-05:00",
    ),
    (
        1710054000000,
        "2024-03-10T03:00:00.000500-04:00",
    ),
    (
        1730611800123,
        "2024-11-03T01:30:00.123999-04:00",
    ),
    (
        1730615400123,
        "2024-11-03T01:30:00.123999-05:00",
    ),
)


def _identity_symbol(symbol: str) -> str:
    """Return a symbol unchanged for timestamp-only execution tests."""
    return symbol


@pytest.fixture(autouse=True)
def _patch_symbol_mapper() -> Generator[None]:
    """Patch symbol mapper for all adapter tests."""
    rev = {
        "PF_XBTUSD": "BTC-USD-PERP",
        "PF_ETHUSD": "ETH-USD-PERP",
        "PI_XBTUSD": "BTC-USD-PERP-INV",
    }

    def _lookup(s: str) -> str:
        if s in rev:
            return rev[s]
        raise ValueError(f"Unknown Kraken Futures WS symbol: {s}")

    with patch(
        "snapper.infrastructure.exchanges.adapters.kraken_futures.kraken_futures_ws_to_native",
        side_effect=_lookup,
    ):
        yield


class TestParseKrakenFuturesTicker:
    """Tests for parse_kraken_futures_ticker."""

    def test_parse_full_ticker(self) -> None:
        """Parse a complete Kraken Futures ticker into TickerUpdate.

        Given: Full ticker dict from REST API,
        When: parse_kraken_futures_ticker is called,
        Then: Returns TickerUpdate with mapped fields.
        """
        raw = {
            "symbol": "PF_XBTUSD",
            "last": 66621.0,
            "lastTime": "2026-03-31T12:00:00Z",
            "lastSize": 10.0,
            "tag": "perpetual",
            "pair": "BTC:USD",
            "markPrice": 66500.5,
            "bid": 66500.0,
            "bidSize": 50.0,
            "ask": 66510.0,
            "askSize": 30.0,
            "vol24h": 12345.0,
            "open24h": 66000.0,
            "high24h": 67000.0,
            "low24h": 65500.0,
            "fundingRate": -0.0004,
            "fundingRatePrediction": 0.0005,
            "indexPrice": 66505.0,
            "suspended": False,
            "postOnly": False,
            "change24h": 0.94,
        }
        result = parse_kraken_futures_ticker(raw, capture_quote=True)
        assert result.symbol == "BTC-USD-PERP"
        assert result.bid == pytest.approx(66500.0)
        assert result.ask == pytest.approx(66510.0)
        assert result.last == pytest.approx(66621.0)
        assert result.volume == pytest.approx(12345.0)
        assert result.low == pytest.approx(65500.0)
        assert result.high == pytest.approx(67000.0)
        assert result.quote_venue_timestamp is None
        assert result.predicted_relative_funding is None
        assert result.next_funding_at is None

    def test_parse_minimal_ticker(self) -> None:
        """Parse ticker with mostly None fields.

        Given: Ticker dict with only symbol,
        When: parse_kraken_futures_ticker is called,
        Then: Returns TickerUpdate with zeroed optional fields.
        """
        raw = {"symbol": "PF_XBTUSD"}
        result = parse_kraken_futures_ticker(raw)
        assert result.symbol == "BTC-USD-PERP"
        assert result.bid == pytest.approx(0.0)
        assert result.ask == pytest.approx(0.0)

    @pytest.mark.parametrize("prediction", [-0.00015, 0.0, 0.00015])
    def test_parse_websocket_relative_forecast_and_exact_clocks(self, prediction: float) -> None:
        """Preserve zero and signed forecasts apart from the currently applicable rate."""
        result = parse_kraken_futures_ticker(
            {
                "feed": "ticker",
                "symbol": "PF_XBTUSD",
                "time": 1710053999123.0,
                "next_funding_rate_time": 1710054000000,
                "relative_funding_rate_prediction": prediction,
                "relative_funding_rate": -0.0007,
                "funding_rate_prediction": 0.05,
                "bid": 66500.0,
                "bid_size": 1.5,
                "ask": 66510.0,
                "ask_size": 2.5,
            },
            capture_quote=True,
        )
        assert result.quote_venue_timestamp == datetime(2024, 3, 10, 6, 59, 59, 123000, tzinfo=UTC)
        assert result.next_funding_at == datetime(2024, 3, 10, 7, tzinfo=UTC)
        assert result.predicted_relative_funding == prediction
        assert (result.bid, result.bid_qty, result.ask, result.ask_qty) == (
            66500.0,
            1.5,
            66510.0,
            2.5,
        )
        assert result.venue_timestamp is None
        assert result.quote_book_present is True
        assert (result.quote_bid_size, result.quote_ask_size) == (1.5, 2.5)
        assert result.quote_invalid_funding_time is False
        assert result.quote_invalid_venue_time is False

    @pytest.mark.parametrize("malformed", [True, "invalid", float("nan"), float("inf"), 10**400])
    def test_parse_websocket_ticker_keeps_prices_with_invalid_metadata(
        self, malformed: object
    ) -> None:
        """Ignore malformed sampling fields without dropping the ordinary ticker."""
        result = parse_kraken_futures_ticker(
            {
                "feed": "ticker",
                "symbol": "PF_ETHUSD",
                "bid": 3500.0,
                "time": malformed,
                "relative_funding_rate_prediction": malformed,
                "next_funding_rate_time": malformed,
            },
            capture_quote=True,
        )
        assert result.bid == 3500.0
        assert result.quote_venue_timestamp is None
        assert result.predicted_relative_funding is None
        assert result.next_funding_at is None
        assert result.quote_invalid_funding_time is True
        assert result.quote_invalid_venue_time is True

    @pytest.mark.parametrize("invalid_time", [0, -1, 1710053999123.5, 1e30])
    def test_parse_lite_ticker_does_not_invent_clock_or_forecast(self, invalid_time: float) -> None:
        """Keep an absolute prediction or current rate out of the relative forecast."""
        result = parse_kraken_futures_ticker(
            {
                "feed": "ticker_lite",
                "symbol": "PF_ETHUSD",
                "last": 3500.0,
                "time": invalid_time,
                "funding_rate_prediction": 0.05,
                "relative_funding_rate": 0.0007,
            },
            capture_quote=True,
        )
        assert result.last == 3500.0
        assert result.quote_venue_timestamp is None
        assert result.predicted_relative_funding is None
        assert result.next_funding_at is None
        assert result.quote_invalid_funding_time is False
        assert result.quote_invalid_venue_time is True

    def test_documented_funding_clock_is_absolute_milliseconds(self) -> None:
        """Use the exchange's epoch-millisecond example without a duration conversion.

        Given: Venue clock values from the ticker documentation,
        When: The clocks are decoded for capture,
        Then: The absolute UTC times agree with the reported epochs.
        """
        update = parse_kraken_futures_ticker(
            {
                "feed": "ticker",
                "symbol": "PF_XBTUSD",
                "time": 1676393235406,
                "next_funding_rate_time": 1676394000000.0,
            },
            capture_quote=True,
        )
        assert update.quote_venue_timestamp == datetime.fromtimestamp(1676393235.406, UTC)
        assert update.next_funding_at == datetime.fromtimestamp(1676394000, UTC)
        assert update.quote_invalid_funding_time is False
        assert update.quote_invalid_venue_time is False

    @pytest.mark.parametrize(
        "invalid", [None, -1, 0, 3_600_000, 1_676_394_000, 1_676_394_000_000.5, 4_102_444_800_000]
    )
    def test_supplied_invalid_funding_clock_remains_distinct_from_absence(
        self, invalid: object
    ) -> None:
        """Reject an invalid next funding clock without treating it as missing.

        Given: A duration, seconds, fractional epoch or out-of-range funding time,
        When: The sample adapter validates the field,
        Then: No settlement time is emitted and the invalid flag is set.
        """
        update = parse_kraken_futures_ticker(
            {"feed": "ticker", "symbol": "PF_XBTUSD", "next_funding_rate_time": invalid},
            capture_quote=True,
        )
        assert update.next_funding_at is None
        assert update.quote_invalid_funding_time is True
        assert update.quote_invalid_venue_time is False

    @pytest.mark.parametrize(
        ("sizes", "expected"),
        [
            ({"bid_size": 0}, (0.0, None)),
            ({"ask_size": 2.5}, (None, 2.5)),
            ({"bid_size": -1, "ask_size": float("inf")}, (None, None)),
        ],
    )
    def test_quote_sizes_keep_zero_and_drop_invalid_values(
        self, sizes: dict[str, float], expected: tuple[float | None, float | None]
    ) -> None:
        """Keep zero and distinguish unusable captured sizes.

        Given: Real, missing or invalid sizes on either side of the book,
        When: Capture decodes the sizes,
        Then: Real zeros survive and ordinary size normalization stays unchanged.
        """
        data = {"feed": "ticker", "symbol": "PF_XBTUSD", **sizes}
        update = parse_kraken_futures_ticker(data, capture_quote=True)
        ordinary = parse_kraken_futures_ticker(data)

        assert (update.quote_bid_size, update.quote_ask_size) == expected
        assert (ordinary.quote_bid_size, ordinary.quote_ask_size) == (None, None)
        assert (update.bid_qty, update.ask_qty) == (ordinary.bid_qty, ordinary.ask_qty)

    @pytest.mark.parametrize("book", [{}, {"bid": 0}, {"ask_size": None}])
    def test_book_field_presence_is_distinct_from_forecast_only(
        self, book: dict[str, int | None]
    ) -> None:
        """A forecast-only frame cannot be mistaken for an explicit empty book."""
        result = parse_kraken_futures_ticker(
            {
                "feed": "ticker",
                "symbol": "PF_XBTUSD",
                "relative_funding_rate_prediction": 0,
                **book,
            },
            capture_quote=True,
        )
        assert result.predicted_relative_funding == 0.0
        assert result.quote_book_present is bool(book)
        assert result.next_funding_at is None
        assert result.quote_invalid_funding_time is False
        assert result.quote_invalid_venue_time is False

    @pytest.mark.parametrize(
        ("enabled", "product_id", "sampled"),
        [(False, "PF_XBTUSD", False), (True, "PF_XBTUSD", True), (True, "PI_XBTUSD", False)],
    )
    @pytest.mark.asyncio
    async def test_ticker_envelope_preserves_selected_quote_metadata(
        self, enabled: bool, product_id: str, sampled: bool
    ) -> None:
        """The actual adapter enriches the ordinary queue without changing the routing."""
        with patch("snapper.infrastructure.exchanges.implementations.kraken_futures.ccxt"):
            client = KrakenFuturesExchangeClient(sandbox=True)
        if enabled:
            client.enable_quote_funding_capture()
        receipt_floor = datetime.now(UTC)
        await client._on_ws_message(
            {
                "feed": "ticker",
                "product_id": product_id,
                "time": 1710053999999,
                "bid": 66500.0,
                "bid_size": 1.5,
                "ask": 66510.0,
                "ask_size": 2.5,
                "relative_funding_rate_prediction": -0.0002,
                "next_funding_rate_time": 1710054000000,
            }
        )

        update = client._tick_queue.get_nowait()
        assert not client._tick_queue.qsize()
        assert (update.bid, update.bid_qty, update.ask, update.ask_qty) == (
            66500.0,
            1.5,
            66510.0,
            2.5,
        )
        assert update.venue_timestamp is None
        if sampled:
            assert update.quote_venue_timestamp == datetime(
                2024, 3, 10, 6, 59, 59, 999000, tzinfo=UTC
            )
            assert update.predicted_relative_funding == -0.0002
            assert update.next_funding_at == datetime(2024, 3, 10, 7, tzinfo=UTC)
            assert update.quote_received_at is not None
            assert receipt_floor <= update.quote_received_at <= datetime.now(UTC)
        else:
            assert update.quote_venue_timestamp is None
            assert update.predicted_relative_funding is None
            assert update.next_funding_at is None
            assert update.quote_received_at is None

    @pytest.mark.asyncio
    async def test_native_receipt_is_captured_before_the_websocket_handler_yields(self) -> None:
        """A ticker near a minute boundary keeps its original local receipt time.

        Given: An opted-in ticker arriving before the callback first yields,
        When: The callback dispatches the frame to the queue,
        Then: The captured receipt comes from before that yield.
        """
        with patch("snapper.infrastructure.exchanges.implementations.kraken_futures.ccxt"):
            client = KrakenFuturesExchangeClient(sandbox=True)
        client.enable_quote_funding_capture()
        native_time = datetime(2026, 12, 30, 2, 59, 59, 999000, tzinfo=UTC)
        observed: list[str] = []

        def now(tz: object) -> datetime:
            assert tz is UTC
            observed.append("receipt")
            return native_time

        async def yield_control(_delay: float) -> None:
            observed.append("yield")

        with (
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.datetime"
            ) as clock,
            patch(
                "snapper.infrastructure.exchanges.implementations.kraken_futures.asyncio.sleep",
                side_effect=yield_control,
            ),
        ):
            clock.now.side_effect = now
            await client._on_ws_message({"feed": "ticker", "product_id": "PF_XBTUSD"})

        assert observed == ["receipt", "yield"]
        assert client._tick_queue.get_nowait().quote_received_at == native_time


class TestParseKrakenFuturesTickerList:
    """Tests for parse_kraken_futures_ticker_list."""

    def test_parse_list_with_valid_items(self) -> None:
        """Parse list of valid tickers.

        Given: List with two valid ticker dicts,
        When: parse_kraken_futures_ticker_list is called,
        Then: Returns list of two TickerUpdate objects.
        """
        data = [
            {"symbol": "PF_XBTUSD", "last": 66621.0},
            {"symbol": "PF_ETHUSD", "last": 3500.0},
        ]
        results = parse_kraken_futures_ticker_list(data)
        assert len(results) == 2

    def test_skip_unparseable_items(self) -> None:
        """Skip items that fail to parse.

        Given: List with one valid and one invalid ticker,
        When: parse_kraken_futures_ticker_list is called,
        Then: Returns only the successfully parsed item.
        """
        data = [
            {"symbol": "PF_XBTUSD", "last": 66621.0},
            {"symbol": "UNMAPPED_SYMBOL", "last": 100.0},
        ]
        results = parse_kraken_futures_ticker_list(data)
        assert len(results) == 1
        assert results[0].symbol == "BTC-USD-PERP"


class TestParseKrakenFuturesTrade:
    """Tests for parse_kraken_futures_trade."""

    @pytest.mark.parametrize(
        ("uid", "trade_id", "expected"),
        [
            ("actual-uid", 17, "actual-uid"),
            (None, 17, "kraken-futures:trade_id:17"),
            (None, 0, "kraken-futures:trade_id:0"),
            (None, None, None),
        ],
    )
    def test_preserves_the_available_stable_trade_identity(
        self, uid: str | None, trade_id: int | None, expected: str | None
    ) -> None:
        """Keep authoritative UIDs and namespace numeric fallback IDs without inventing absent IDs."""
        result = parse_kraken_futures_trade(
            {
                "product_id": "PI_XBTUSD",
                "time": 1640995200000,
                "qty": 1.0,
                "price": 100.0,
                "side": "buy",
                "uid": uid,
                "trade_id": trade_id,
            }
        )
        assert result.trade_id == expected

    @pytest.mark.parametrize(
        ("milliseconds", "iso_timestamp"),
        _TIMESTAMP_PATH_CASES,
        ids=(
            "far-future-float-counterexample",
            "far-past-float-counterexample",
            "pre-epoch-sub-millisecond",
            "epoch-sub-millisecond",
            "post-epoch-sub-millisecond",
            "dst-spring-before",
            "dst-spring-after",
            "dst-fall-first-fold",
            "dst-fall-second-fold",
        ),
    )
    def test_integer_and_iso_paths_normalize_identically(
        self,
        milliseconds: int,
        iso_timestamp: str,
    ) -> None:
        """Normalize every supported timestamp representation to exact UTC milliseconds.

        Given: Equivalent integer-ms and ISO timestamps spanning epoch boundaries,
            sub-millisecond fractions, DST-adjacent offsets, and distant dates,
        When: Each representation is parsed through the Kraken Futures trade adapter,
        Then: Both paths return the same exact millisecond and UTC timezone object.
        """
        integer_result = parse_kraken_futures_trade(
            {
                "product_id": "PI_XBTUSD",
                "time": milliseconds,
                "price": 50000.0,
                "qty": 0.5,
                "side": "buy",
                "uid": "timestamp-contract",
            }
        )
        iso_results = parse_kraken_futures_trade_list(
            [
                {
                    "product_id": "PI_XBTUSD",
                    "time": iso_timestamp,
                    "price": 50000.0,
                    "qty": 0.5,
                    "side": "buy",
                    "uid": "timestamp-contract",
                }
            ]
        )
        assert len(iso_results) == 1
        iso_result = iso_results[0]
        expected = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=milliseconds)

        assert integer_result.timestamp == expected
        assert iso_result.timestamp == expected
        assert integer_result.timestamp.isoformat() == iso_result.timestamp.isoformat()
        assert integer_result.timestamp.tzinfo is UTC
        assert iso_result.timestamp.tzinfo is UTC

    def test_parse_rest_trade(self) -> None:
        """Parse a trade from REST API with ISO 8601 time.

        Given: REST trade dict with string timestamp and qty field,
        When: parse_kraken_futures_trade is called,
        Then: Returns TradeUpdate with parsed timestamp.
        """
        raw = {
            "symbol": "PF_XBTUSD",
            "time": "2026-03-31T11:32:44.255Z",
            "trade_id": 100,
            "price": 66621.0,
            "qty": 10.0,
            "side": "sell",
            "type": "fill",
            "uid": "b3416619-01a6-4593-8aab-faa496aa8d72",
        }
        result = parse_kraken_futures_trade(raw)
        assert result.symbol == "BTC-USD-PERP"
        assert result.price == pytest.approx(66621.0)
        assert result.quantity == pytest.approx(10.0)
        assert result.side == "sell"
        assert result.trade_id == "b3416619-01a6-4593-8aab-faa496aa8d72"

    def test_parse_ws_trade(self) -> None:
        """Parse a trade from WS with integer millisecond timestamp.

        Given: WS trade dict with int ms time and product_id context,
        When: parse_kraken_futures_trade is called,
        Then: Returns TradeUpdate with correctly converted timestamp.
        """
        raw = {
            "product_id": "PI_XBTUSD",
            "time": 1640995200123,
            "price": 50000.0,
            "qty": 0.5,
            "side": "buy",
            "uid": "abc-123",
        }
        result = parse_kraken_futures_trade(raw)
        assert result.symbol == "BTC-USD-PERP-INV"
        assert result.quantity == pytest.approx(0.5)
        assert result.timestamp.year == 2022

    def test_rejects_timezone_naive_iso_timestamp(self) -> None:
        """Reject an ISO timestamp whose instant is ambiguous across host timezones.

        Given: A Kraken Futures trade carrying an ISO timestamp without an offset,
        When: The trade adapter normalizes its venue execution time,
        Then: Parsing fails instead of applying the host's local timezone.
        """
        raw = {
            "product_id": "PI_XBTUSD",
            "time": "2024-01-01T00:00:00.123",
            "price": 50000.0,
            "qty": 0.5,
            "side": "buy",
            "uid": "naive-timestamp",
        }

        with pytest.raises(ValueError, match="must include a timezone offset"):
            parse_kraken_futures_trade(raw)

    def test_raises_when_both_product_id_and_symbol_missing(self) -> None:
        """Raise ValueError when trade has neither product_id nor symbol.

        Given: Trade dict without product_id or symbol keys,
        When: parse_kraken_futures_trade is called,
        Then: Raises ValueError indicating missing identifier.
        """
        raw = {
            "time": 1640995200000,
            "price": 100.0,
            "qty": 5.0,
            "side": "buy",
        }
        with pytest.raises(ValueError, match="missing both product_id and symbol"):
            parse_kraken_futures_trade(raw)


class TestParseKrakenFuturesTradeList:
    """Tests for parse_kraken_futures_trade_list."""

    def test_parse_list_with_valid_items(self) -> None:
        """Parse list of valid trades.

        Given: List with one valid trade,
        When: parse_kraken_futures_trade_list is called,
        Then: Returns list with one TradeUpdate.
        """
        data = [
            {
                "symbol": "PF_XBTUSD",
                "time": 1640995200000,
                "price": 50000.0,
                "qty": 1.0,
                "side": "buy",
            }
        ]
        results = parse_kraken_futures_trade_list(data)
        assert len(results) == 1

    def test_skip_unparseable_items(self) -> None:
        """Skip trades that fail to parse.

        Given: List with one valid and one invalid trade,
        When: parse_kraken_futures_trade_list is called,
        Then: Returns only the valid trade.
        """
        data = [
            {
                "symbol": "PF_XBTUSD",
                "time": 1640995200000,
                "price": 50000.0,
                "qty": 1.0,
                "side": "buy",
            },
            {"invalid": "data"},
        ]
        results = parse_kraken_futures_trade_list(data)
        assert len(results) == 1


class TestParseKrakenFuturesInstrument:
    """Tests for parse_kraken_futures_instrument."""

    @pytest.mark.parametrize(
        ("precision", "expected_step", "expected_decimals"),
        (
            (4, 0.0001, 4),
            (2, 0.01, 2),
            (0, 1.0, 0),
            (-1, 10.0, 0),
            (-2, 100.0, 0),
            (-3, 1000.0, 0),
            (308, 1e-308, 308),
            (-308, 1e308, 0),
        ),
    )
    def test_quantity_step_uses_signed_precision_independently_of_multiplier(
        self,
        precision: int,
        expected_step: float,
        expected_decimals: int,
    ) -> None:
        """Derive fractional and whole quantity steps from the catalog precision.

        Given: A venue precision and a separate contract multiplier of 3.5,
        When: The instrument definition is parsed,
        Then: Minimum and incremental quantities follow precision without scaling.
        """
        raw = {
            "symbol": "PF_XBTUSD",
            "type": "flexible_futures",
            "tickSize": 1.0,
            "contractSize": 3.5,
            "contractValueTradePrecision": precision,
            "tradeable": True,
        }

        result = parse_kraken_futures_instrument(raw)

        assert result.qty_increment == expected_step
        assert result.qty_min == expected_step
        assert result.qty_precision == expected_decimals

    @pytest.mark.parametrize(
        "precision",
        (None, True, False, 1.5, 2.0, "2", float("nan"), float("inf"), 309, -309, 10**1000),
    )
    def test_invalid_quantity_precision_is_rejected(self, precision: object) -> None:
        """Refuse missing, coerced, and unrepresentable quantity increments.

        Given: Catalog precision that cannot describe a finite verified quantity step,
        When: The instrument definition is parsed,
        Then: Parsing fails before a guessed contract multiplier can become its step.
        """
        raw = {
            "symbol": "PF_XBTUSD",
            "type": "flexible_futures",
            "tickSize": 1.0,
            "contractSize": 1,
            "contractValueTradePrecision": precision,
            "tradeable": True,
        }

        with pytest.raises(ValueError):
            parse_kraken_futures_instrument(raw)

    def test_absent_quantity_precision_is_rejected(self) -> None:
        """Refuse a catalog definition that omits quantity precision entirely.

        Given: A valid multiplier without a quantity precision observation,
        When: The instrument definition is parsed,
        Then: No default integer quantity step is fabricated.
        """
        raw = {
            "symbol": "PF_XBTUSD",
            "type": "flexible_futures",
            "tickSize": 1.0,
            "contractSize": 1,
            "tradeable": True,
        }

        with pytest.raises(ValueError, match="quantity precision"):
            parse_kraken_futures_instrument(raw)

    def test_parse_perpetual(self) -> None:
        """Parse a perpetual futures instrument.

        Given: Full instrument dict for PI_XBTUSD,
        When: parse_kraken_futures_instrument is called,
        Then: Returns InstrumentPairDescriptor with correct fields.
        """
        raw = {
            "symbol": "PI_XBTUSD",
            "type": "futures_inverse",
            "underlying": "rr_xbtusd",
            "tickSize": 0.5,
            "contractSize": 1,
            "contractValueTradePrecision": 0,
            "tradeable": True,
            "isExpired": False,
            "suspended": False,
            "postOnly": False,
            "base": "BTC",
            "quote": "USD",
            "pair": "BTC:USD",
            "marginLevels": [{"contracts": 0, "initialMargin": 0.02, "maintenanceMargin": 0.01}],
        }
        result = parse_kraken_futures_instrument(raw)
        assert result.symbol == "PI_XBTUSD"
        assert result.base == "BTC"
        assert result.quote == "USD"
        assert result.status == "active"
        assert result.marginable is True
        assert result.has_index is True
        assert result.margin_initial == pytest.approx(0.02)
        assert result.tick_size == pytest.approx(0.5)
        assert result.price_precision == 1

    def test_parse_inactive_instrument(self) -> None:
        """Parse an inactive instrument.

        Given: Instrument with tradeable=False and no margins,
        When: parse_kraken_futures_instrument is called,
        Then: Returns descriptor with status=inactive and marginable=False.
        """
        raw = {
            "symbol": "FF_EXPIRED",
            "type": "futures_vanilla",
            "tickSize": 1.0,
            "contractSize": 0.001,
            "contractValueTradePrecision": 3,
            "tradeable": False,
        }
        result = parse_kraken_futures_instrument(raw)
        assert result.status == "inactive"
        assert result.marginable is False
        assert result.margin_initial is None
        assert result.has_index is False


class TestParseKrakenFuturesInstrumentList:
    """Tests for parse_kraken_futures_instrument_list."""

    def test_parse_list(self) -> None:
        """Parse list of instruments.

        Given: List with two valid instruments,
        When: parse_kraken_futures_instrument_list is called,
        Then: Returns list of InstrumentPairDescriptor objects.
        """
        data = [
            {
                "symbol": "PI_XBTUSD",
                "type": "futures_inverse",
                "tickSize": 0.5,
                "contractSize": 1,
                "contractValueTradePrecision": 0,
                "tradeable": True,
            },
            {
                "symbol": "PI_ETHUSD",
                "type": "futures_inverse",
                "tickSize": 0.05,
                "contractSize": 1,
                "contractValueTradePrecision": 0,
                "tradeable": True,
            },
        ]
        results = parse_kraken_futures_instrument_list(data)
        assert len(results) == 2

    def test_skip_invalid(self) -> None:
        """Skip instruments that fail to parse.

        Given: List with one valid and one missing required fields,
        When: parse_kraken_futures_instrument_list is called,
        Then: Returns only the valid instrument.
        """
        data = [
            {
                "symbol": "PI_XBTUSD",
                "type": "futures_inverse",
                "tickSize": 0.5,
                "contractSize": 1,
                "contractValueTradePrecision": 0,
                "tradeable": True,
            },
            {"invalid": "data"},
        ]
        results = parse_kraken_futures_instrument_list(data)
        assert len(results) == 1


class TestTickSizeToPrecision:
    """Tests for _tick_size_to_precision helper."""

    def test_whole_number(self) -> None:
        """Tick size of 1.0 yields precision 0.

        Given: tick_size=1.0,
        When: _tick_size_to_precision is called,
        Then: Returns 0.
        """
        assert _tick_size_to_precision(1.0) == 0

    def test_half_step(self) -> None:
        """Tick size of 0.5 yields precision 1.

        Given: tick_size=0.5,
        When: _tick_size_to_precision is called,
        Then: Returns 1.
        """
        assert _tick_size_to_precision(0.5) == 1

    def test_two_decimals(self) -> None:
        """Tick size of 0.05 yields precision 2.

        Given: tick_size=0.05,
        When: _tick_size_to_precision is called,
        Then: Returns 2.
        """
        assert _tick_size_to_precision(0.05) == 2

    def test_large_tick(self) -> None:
        """Tick size of 10.0 yields precision 0.

        Given: tick_size=10.0,
        When: _tick_size_to_precision is called,
        Then: Returns 0.
        """
        assert _tick_size_to_precision(10.0) == 0

    def test_decimal_above_one(self) -> None:
        """Tick size of 2.5 yields precision 1.

        Given: tick_size=2.5 (some equity index futures),
        When: _tick_size_to_precision is called,
        Then: Returns 1 (not 0).
        """
        assert _tick_size_to_precision(2.5) == 1


class TestParseKrakenFuturesFill:
    """Tests for parse_kraken_futures_fill."""

    def test_parse_fill_to_execution_update(self) -> None:
        """Parse a fill event into an ExecutionUpdate.

        Given: Fill dict from the fills WS channel with buy=True,
        When: parse_kraken_futures_fill is called with a symbol mapper,
        Then: Returns ExecutionUpdate with correct fields mapped.
        """
        data = {
            "fill_id": "fill-001",
            "order_id": "order-001",
            "instrument": "PF_XBTUSD",
            "buy": True,
            "qty": 5.0,
            "price": 66500.0,
            "time": 1743676200000,
            "fill_type": "taker",
            "order_type": "lmt",
            "fee_paid": 1.25,
            "fee_currency": "USD",
            "cli_ord_id": "my-order-1",
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_fill(data, lambda s: mapper[s])
        assert result.order_id == "order-001"
        assert result.exec_type == "trade"
        assert result.symbol == "BTC-USD-PERP"
        assert result.side == OrderSideEnum.BUY
        assert result.order_type == ExchangeOrderTypeEnum.LIMIT
        assert result.last_qty == pytest.approx(5.0)
        assert result.last_price == pytest.approx(66500.0)
        assert result.exec_id == "fill-001"
        assert result.cl_ord_id == "my-order-1"
        assert result.fee_usd_equiv == pytest.approx(1.25)
        assert result.timestamp.year == 2025

    def test_parse_sell_fill(self) -> None:
        """Parse a sell-side fill.

        Given: Fill dict with buy=False,
        When: parse_kraken_futures_fill is called,
        Then: Returns ExecutionUpdate with SELL side.
        """
        data = {
            "fill_id": "fill-002",
            "order_id": "order-002",
            "instrument": "PF_ETHUSD",
            "buy": False,
            "qty": 10.0,
            "price": 3500.0,
            "time": 1743678000000,
        }
        mapper = {"PF_ETHUSD": "ETH-USD-PERP"}
        result = parse_kraken_futures_fill(data, lambda s: mapper[s])
        assert result.side == OrderSideEnum.SELL
        assert result.symbol == "ETH-USD-PERP"

    def test_integer_timestamp_uses_exact_millisecond_arithmetic(self) -> None:
        """Preserve a distant integer-millisecond fill timestamp exactly.

        Given: A Kraken Futures fill at an instant where float seconds lose a microsecond,
        When: The fill adapter parses the integer venue timestamp,
        Then: The resulting UTC datetime remains on the exact source millisecond.
        """
        data = {
            "fill_id": "fill-exact-time",
            "order_id": "order-exact-time",
            "instrument": "PF_XBTUSD",
            "buy": True,
            "qty": 1.0,
            "price": 66000.0,
            "time": 8615030419946,
        }

        result = parse_kraken_futures_fill(data, _identity_symbol)

        assert result.timestamp == datetime(2243, 1, 1, 0, 0, 19, 946000, tzinfo=UTC)

    def test_usd_fee_maps_to_fee_usd_equiv(self) -> None:
        """Map USD fee to fee_usd_equiv.

        Given: Fill with fee_currency=USD,
        When: parse_kraken_futures_fill is called,
        Then: fee_usd_equiv is populated and fees is None.
        """
        data = {
            "fill_id": "fill-usd",
            "order_id": "order-usd",
            "instrument": "PF_XBTUSD",
            "buy": True,
            "qty": 1.0,
            "price": 66000.0,
            "time": 1743676200000,
            "fee_paid": 2.50,
            "fee_currency": "USD",
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_fill(data, lambda s: mapper[s])
        assert result.fee_usd_equiv == pytest.approx(2.50)
        assert result.fees is None

    def test_non_usd_fee_maps_to_fees_breakdown(self) -> None:
        """Map non-USD fee to fees breakdown list.

        Given: Fill with fee_currency=ETH (not USD),
        When: parse_kraken_futures_fill is called,
        Then: fee_usd_equiv is None and fees contains breakdown.
        """
        data = {
            "fill_id": "fill-eth",
            "order_id": "order-eth",
            "instrument": "PF_ETHUSD",
            "buy": True,
            "qty": 5.0,
            "price": 3500.0,
            "time": 1743676200000,
            "fee_paid": 0.001,
            "fee_currency": "ETH",
        }
        mapper = {"PF_ETHUSD": "ETH-USD-PERP"}
        result = parse_kraken_futures_fill(data, lambda s: mapper[s])
        assert result.fee_usd_equiv is None
        assert result.fees is not None
        assert len(result.fees) == 1
        assert result.fees[0] == ExecutionFeeBreakdown(asset="ETH", quantity=0.001)

    def test_missing_fee_currency_remains_unproven(self) -> None:
        """Keep absent fee currency explicit rather than inventing a USD cash leg.

        Given: Fill with fee_paid but no fee_currency,
        When: parse_kraken_futures_fill is called,
        Then: Neither USD nor another native fee currency is fabricated.
        """
        data = {
            "fill_id": "fill-noc",
            "order_id": "order-noc",
            "instrument": "PF_XBTUSD",
            "buy": True,
            "qty": 1.0,
            "price": 66000.0,
            "time": 1743676200000,
            "fee_paid": 1.0,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_fill(data, lambda s: mapper[s])
        assert result.fee_usd_equiv is None
        assert result.fee_usd_equiv_decimal is None
        assert result.fees is None


class TestParseKrakenFuturesOrderStatus:
    """Tests for parse_kraken_futures_order_status."""

    def test_parse_partially_filled_order(self) -> None:
        """Parse a partially filled order status update.

        Given: Order dict with filled < qty (partially filled),
        When: parse_kraken_futures_order_status is called,
        Then: Returns ExecutionUpdate with OPEN status and cum_qty.
        """
        data = {
            "order_id": "order-001",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "limit",
            "qty": 10.0,
            "filled": 3.0,
            "limit_price": 66000.0,
            "time": 1743676200000,
            "cli_ord_id": "my-order-1",
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.order_id == "order-001"
        assert result.exec_type == "status"
        assert result.symbol == "BTC-USD-PERP"
        assert result.side == OrderSideEnum.BUY
        assert result.order_type == ExchangeOrderTypeEnum.LIMIT
        assert result.order_status == ExchangeOrderStatusEnum.OPEN
        assert result.cum_qty == pytest.approx(3.0)
        assert result.order_qty == pytest.approx(10.0)
        assert result.limit_price == pytest.approx(66000.0)
        assert result.cl_ord_id == "my-order-1"

    def test_parse_fully_filled_order(self) -> None:
        """Parse a fully filled order status update.

        Given: Order dict with filled >= qty,
        When: parse_kraken_futures_order_status is called,
        Then: Returns ExecutionUpdate with CLOSED status.
        """
        data = {
            "order_id": "order-002",
            "instrument": "PF_ETHUSD",
            "direction": 1,
            "type": "limit",
            "qty": 5.0,
            "filled": 5.0,
            "time": 1743678000000,
        }
        mapper = {"PF_ETHUSD": "ETH-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.order_status == ExchangeOrderStatusEnum.CLOSED
        assert result.exec_type == "status"
        assert result.side == OrderSideEnum.SELL

    def test_integer_timestamp_uses_exact_millisecond_arithmetic(self) -> None:
        """Preserve a distant integer-millisecond order timestamp exactly.

        Given: An order update at an instant where float seconds lose a microsecond,
        When: The order-status adapter parses the integer venue timestamp,
        Then: The resulting UTC datetime remains on the exact source millisecond.
        """
        data = {
            "order_id": "order-exact-time",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "limit",
            "qty": 1.0,
            "time": 8615030419946,
        }

        result = parse_kraken_futures_order_status(data, _identity_symbol)

        assert result.timestamp == datetime(2243, 1, 1, 0, 0, 19, 946000, tzinfo=UTC)

    def test_parse_stop_order_type(self) -> None:
        """Parse an order with stop type.

        Given: Order dict with type=stop,
        When: parse_kraken_futures_order_status is called,
        Then: Returns ExecutionUpdate with STOP_LOSS order type.
        """
        data = {
            "order_id": "order-003",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "stop",
            "qty": 1.0,
            "time": 1743676200000,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.order_type == ExchangeOrderTypeEnum.STOP_LOSS
        assert result.order_status == ExchangeOrderStatusEnum.OPEN

    def test_parse_take_profit_order_type(self) -> None:
        """Parse an order with take_profit type.

        Given: Order dict with type=take_profit,
        When: parse_kraken_futures_order_status is called,
        Then: Returns ExecutionUpdate with TAKE_PROFIT order type.
        """
        data = {
            "order_id": "order-004",
            "instrument": "PF_XBTUSD",
            "direction": 1,
            "type": "take_profit",
            "qty": 2.0,
            "time": 1743676200000,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.order_type == ExchangeOrderTypeEnum.TAKE_PROFIT
        assert result.side == OrderSideEnum.SELL

    def test_zero_limit_price_becomes_none(self) -> None:
        """Parse order with zero limit_price maps to None.

        Given: Order dict with limit_price=0.0,
        When: parse_kraken_futures_order_status is called,
        Then: Returns ExecutionUpdate with limit_price=None.
        """
        data = {
            "order_id": "order-005",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "limit",
            "qty": 1.0,
            "limit_price": 0.0,
            "time": 1743676200000,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.limit_price is None

    def test_last_update_time_preferred_over_time(self) -> None:
        """Prefer last_update_time over creation time for timestamp.

        Given: Order dict with both time and last_update_time,
        When: parse_kraken_futures_order_status is called,
        Then: Timestamp uses last_update_time (the more recent value).
        """
        data = {
            "order_id": "order-ts",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "limit",
            "qty": 1.0,
            "time": 1743676200000,
            "last_update_time": 1743680000000,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        assert result.timestamp.year == 2025
        expected_ts = 1743680000000 / 1000
        assert result.timestamp.timestamp() == pytest.approx(expected_ts)

    def test_fallback_to_time_when_no_last_update_time(self) -> None:
        """Fall back to creation time when last_update_time is absent.

        Given: Order dict with only time (no last_update_time),
        When: parse_kraken_futures_order_status is called,
        Then: Timestamp uses time field.
        """
        data = {
            "order_id": "order-ft",
            "instrument": "PF_XBTUSD",
            "direction": 0,
            "type": "limit",
            "qty": 1.0,
            "time": 1743676200000,
        }
        mapper = {"PF_XBTUSD": "BTC-USD-PERP"}
        result = parse_kraken_futures_order_status(data, lambda s: mapper[s])
        expected_ts = 1743676200000 / 1000
        assert result.timestamp.timestamp() == pytest.approx(expected_ts)


@pytest.mark.parametrize("value", [True, False])
def test_boolean_raw_operands_never_become_exact_financial_quantities(value: bool) -> None:
    """Keep Python boolean integer inheritance out of exact fill evidence.

    Given: A raw financial operand is a boolean instead of a numeric source value.
    When: The precision-preservation boundary inspects that operand.
    Then: It refuses exact evidence rather than recording one or zero contracts.
    """
    assert _raw_fill_decimal(value) is None
