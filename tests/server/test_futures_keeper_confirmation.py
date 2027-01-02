"""Verify when a signed futures keeper confirmation counts as over."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid7

import pytest

from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseTerms
from snapper.server.futures_keeper_confirmation import confirmation_has_ended
from snapper.server.futures_keeper_confirmation import issue_confirmation

_KEY = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"


def test_key_shows_the_end_of_its_confirmation() -> None:
    """Call a confirmation over only after its signed expiry and some spare time.

    Given: A confirmation that the server has just issued.
    When: Its key alone is checked around the signed expiry.
    Then: It isn't over at the expiry or 29 seconds later, but it is a minute later.
    """
    terms = FuturesKeeperLiveCloseTerms(
        wallet_public_id=str(uuid7()), parent_open_public_id=str(uuid7())
    )
    issued = issue_confirmation("fixture-secret", str(uuid7()), terms, datetime.now(UTC))

    for spare, is_over in ((0, False), (29, False), (60, True)):
        moment = issued.expires_at + timedelta(seconds=spare)
        assert confirmation_has_ended(issued.idempotency_key, moment) is is_over


@pytest.mark.parametrize(
    "key",
    ["", "owner-key", "9b2f6c1e-3d44-4f0a-8c55-2f1f6a7b8c9d", _KEY.upper(), f" {_KEY}"],
    ids=["empty", "text", "version-4", "capitals", "space"],
)
def test_text_that_the_server_never_issued_is_never_over(key: str) -> None:
    """Leave the outcome open for a key that says nothing about a confirmation.

    Given: Text that isn't the exact form of a key from this server.
    When: It is checked long after any confirmation has ended.
    Then: It never counts as over, while the exact key does.
    """
    later = datetime(2100, 1, 1, tzinfo=UTC)
    assert not confirmation_has_ended(key, later)
    assert confirmation_has_ended(_KEY, later)
