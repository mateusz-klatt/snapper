"""Kraken envelope time parsing and ticker stamping."""

from datetime import UTC
from datetime import datetime
from unittest.mock import MagicMock
from unittest.mock import patch

from snapper.infrastructure.exchanges.adapters.kraken import kraken_venue_time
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
    ticker = MagicMock()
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
