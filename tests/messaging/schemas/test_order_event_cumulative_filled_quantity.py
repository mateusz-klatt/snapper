"""Tests for optional cumulative fill quantity on terminal order events."""

import json
from datetime import UTC
from datetime import datetime

import pytest
from pydantic import ValidationError

from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.messages import parse_message


def _order_event(cumulative_filled_quantity: float | None = None) -> OrderEventData:
    """Build one OrderEventData payload with an optional cumulative fill quantity."""
    return OrderEventData(
        sequence_id=1,
        public_id="order-event-1",
        timestamp=datetime(2026, 12, 20, 17, 0, tzinfo=UTC),
        session_id="session-1",
        exchange_order_id="EX-1",
        client_order_id="CID-1",
        exchange="kraken",
        instrument="BTC-EUR",
        event="cancelled",
        cumulative_filled_quantity=cumulative_filled_quantity,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
    )


def test_order_event_omits_unset_cumulative_filled_quantity() -> None:
    """Unset cumulative fill quantity is omitted from serialized order events.

    Given: An OrderEventData constructed without a cumulative fill quantity.
    When: The payload is dumped to Python and JSON wire formats and parsed back.
    Then: Both serialized representations omit the key and decode back to None.
    """
    event = _order_event()

    dumped = event.model_dump()
    raw_json = event.to_json()
    wire_payload = json.loads(raw_json)
    parsed = parse_message(raw_json)

    assert "cumulative_filled_quantity" not in dumped
    assert "cumulative_filled_quantity" not in wire_payload
    assert isinstance(parsed, OrderEventData)
    assert parsed.cumulative_filled_quantity is None


def test_order_event_round_trips_reported_cumulative_filled_quantity() -> None:
    """Reported cumulative fill quantity survives JSON serialization and parsing.

    Given: An OrderEventData carrying a non-negative cumulative fill quantity.
    When: The payload is serialized to JSON and decoded through parse_message.
    Then: The serialized JSON frame retains the exact reported fill quantity.
    """
    event = _order_event(cumulative_filled_quantity=1.25)

    dumped = event.model_dump()
    raw_json = event.to_json()
    wire_payload = json.loads(raw_json)
    parsed = parse_message(raw_json)

    assert dumped["cumulative_filled_quantity"] == pytest.approx(1.25)
    assert wire_payload["cumulative_filled_quantity"] == pytest.approx(1.25)
    assert isinstance(parsed, OrderEventData)
    assert parsed.cumulative_filled_quantity == pytest.approx(1.25)


@pytest.mark.parametrize("invalid_qty", [-0.01, float("nan"), float("inf"), float("-inf")])
def test_order_event_rejects_invalid_cumulative_filled_quantity(invalid_qty: float) -> None:
    """Negative and non-finite cumulative fill quantities fail schema validation.

    Given: A negative or non-finite cumulative fill quantity candidate.
    When: OrderEventData validates the candidate value.
    Then: Pydantic raises ValidationError before publication.
    """
    with pytest.raises(ValidationError):
        _order_event(cumulative_filled_quantity=invalid_qty)
