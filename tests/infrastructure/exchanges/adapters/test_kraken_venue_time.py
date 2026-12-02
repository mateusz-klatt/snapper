"""Kraken envelope time parsing and ticker stamping."""

from datetime import UTC
from datetime import datetime
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.infrastructure.exchanges.adapters.kraken import kraken_venue_time
from snapper.infrastructure.exchanges.adapters.kraken import parse_kraken_ticker_list
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient


def test_kraken_venue_time_rejects_unusable_values() -> None:
    """Only a positive finite number becomes a venue time.

    Given: Booleans, text, non-finite floats, and non-positive numbers.
    When: They are parsed as envelope times.
    Then: Each one is rejected.
    """
    assert kraken_venue_time(True) is None
    assert kraken_venue_time("1700000000") is None
    assert kraken_venue_time(float("nan")) is None
    assert kraken_venue_time(0) is None
    assert kraken_venue_time(-1.5) is None


def test_kraken_venue_time_accepts_seconds_and_milliseconds() -> None:
    """Seconds and large millisecond values land on the same instant.

    Given: A unix second and the same instant in milliseconds.
    When: They are parsed.
    Then: Both are that UTC time.
    """
    expected = datetime.fromtimestamp(1_700_000_000, UTC)
    assert kraken_venue_time(1_700_000_000) == expected
    assert kraken_venue_time(1_700_000_000_000) == expected


def test_ticker_batch_stores_the_envelope_time() -> None:
    """A ticker batch keeps the envelope time on every parsed ticker.

    Given: A ticker update whose envelope carries a unix time.
    When: The ticker handler parses the batch.
    Then: The parsed ticker stores that venue time.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    ticker = MagicMock(venue_timestamp=None)
    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken.parse_kraken_ticker_list",
            return_value=[ticker],
        ),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken._enqueue_or_drop_oldest",
        ),
    ):
        client._handle_ticker_data([{"symbol": "BTC/USD"}], 1_700_000_000)
    assert ticker.venue_timestamp == kraken_venue_time(1_700_000_000)


def test_ticker_rows_read_the_rfc3339_timestamps() -> None:
    """Use each data row's source timestamp.

    Given timestamped, malformed and legacy un-timestamped data rows,
    When the Kraken ticker adapter parses a batch,
    Then each valid row preserves its own source time or its absence.
    """
    with patch(
        "snapper.infrastructure.exchanges.adapters.kraken.kraken_websocket_to_native",
        return_value="BTC-EUR",
    ):
        ticks = parse_kraken_ticker_list(
            [
                {"symbol": "BTC/EUR", "timestamp": "2026-11-30T12:00:00.123456Z"},
                {"symbol": "BTC/EUR", "timestamp": "2026-11-30T13:00:01.222Z"},
                {"symbol": "BTC/EUR", "timestamp": "2026-11-30T12:00:00"},
                {"symbol": "BTC/EUR"},
            ]
        )

    assert [tick.venue_timestamp for tick in ticks] == [
        datetime(2026, 11, 30, 12, 0, 0, 123000, tzinfo=UTC),
        datetime(2026, 11, 30, 13, 0, 1, 222000, tzinfo=UTC),
        None,
    ]


@pytest.mark.parametrize("envelope_time", [None, 1_700_000_000])
def test_ticker_batch_keeps_the_row_time(envelope_time: float | None) -> None:
    """An envelope timestamp cannot replace a ticker's own source time.

    Given a ticker row with an explicit venue timestamp,
    When the Kraken client handles it with or without an envelope time,
    Then the publisher queue receives the source row time.
    """
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    row_time = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    with patch(
        "snapper.infrastructure.exchanges.adapters.kraken.kraken_websocket_to_native",
        return_value="BTC-EUR",
    ):
        client._handle_ticker_data(
            [{"symbol": "BTC/EUR", "timestamp": row_time.isoformat()}], envelope_time
        )

    assert client._tick_queue.get_nowait().venue_timestamp == row_time
