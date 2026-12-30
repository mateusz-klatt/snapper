"""Tests for owner browser futures keeper request schemas."""

import json

import pytest
from pydantic import ValidationError

from snapper.api.schemas.base import StrictBody
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseBody
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenBody

_BINDING = {
    "wallet_public_id": "00000000-0000-4000-8000-000000000001",
    "credential_public_id": "00000000-0000-4000-8000-000000000002",
    "credential_timestamp": "2026-12-29T20:00:00+00:00",
    "identity_proof_public_id": "00000000-0000-4000-8000-000000000003",
}
_CONFIRMATION = {
    "idempotency_key": "00000000-0000-4000-8000-000000000005",
    "confirmation_proof": "fixture-proof",
}
_OPEN = (
    _BINDING
    | _CONFIRMATION
    | {
        "instrument": "ETH-USD-PERP",
        "side": "buy",
        "size": "0.01",
        "reference_price": "2000",
        "reference_price_at": "2026-12-29T20:10:00+00:00",
    }
)
_CLOSE = _CONFIRMATION | {
    "wallet_public_id": _BINDING["wallet_public_id"],
    "parent_open_public_id": "00000000-0000-4000-8000-000000000004",
}


@pytest.mark.parametrize(
    ("body_type", "fields", "confirmation"),
    [
        (FuturesKeeperLiveOpenBody, _OPEN, "confirmed_real_money"),
        (FuturesKeeperLiveCloseBody, _CLOSE, "confirmed_close"),
    ],
)
def test_futures_keeper_confirmation_requires_exact_boolean_true(
    body_type: type[StrictBody], fields: dict[str, str], confirmation: str
) -> None:
    """Require an explicit boolean confirmation and retain the generated contract.

    Given: Valid order terms for an opening or a scoped closing request.
    When: The confirmation is missing, false, a number, a string, null or true.
    Then: Only boolean true is accepted, and the published field remains a required bool const.

    Args:
        body_type: Model for the opening or closing route's request body.
        fields: Valid request fields other than confirmation.
        confirmation: Body field requiring an explicit boolean true.
    """
    with pytest.raises(ValidationError, match=confirmation):
        body_type.model_validate_json(json.dumps(fields))
    for rejected in (False, 1, 1.0, "true", "1", None):
        with pytest.raises(ValidationError, match=confirmation):
            body_type.model_validate_json(json.dumps(fields | {confirmation: rejected}))

    body = body_type.model_validate_json(json.dumps(fields | {confirmation: True}))
    assert getattr(body, confirmation) is True

    contract = body_type.model_json_schema()
    assert confirmation in contract["required"]
    assert contract["properties"][confirmation]["type"] == "boolean"
    assert contract["properties"][confirmation]["const"] is True
