"""Check what an account reading remembers about its time, and when it can confirm another one."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot

_ASKED = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
_ANSWERED = _ASKED + timedelta(seconds=1)
_EVIDENCE = WalletEvidence({"BTC": Decimal("0.5")}, {})


@pytest.mark.parametrize("answered_at", [_ANSWERED, _ASKED, None])
@pytest.mark.parametrize("spent", [False, True])
def test_stored_reading_keeps_its_times(answered_at: datetime | None, spent: bool) -> None:
    """Read back exactly what was stored, also from the time before answers had one.

    Given: A reading with or without the time of its last answer.
    When: Its document is stored and decoded.
    Then: The same reading comes back, and an unknown time is left out of the document.
    """
    snapshot = WalletSnapshot(_ASKED, "account", _EVIDENCE, spent, answered_at)
    document = snapshot.document()
    assert ("answered_at" in document) is (answered_at is not None)
    assert "first_half_only" not in document
    assert WalletSnapshot.from_document(_ASKED, "account", document, spent=spent) == snapshot


def test_reading_that_came_too_soon_is_not_taken_for_a_spent_one() -> None:
    """Tell apart the two reasons for which a row is stored as spent.

    Given: A reading that can't confirm the one before it. Its row counts as spent, because
        earlier versions of Snapper know no other mark.
    When: It is decoded.
    Then: The present version knows that the next reading can still confirm it.
    """
    snapshot = WalletSnapshot(
        _ASKED, "account", _EVIDENCE, answered_at=_ANSWERED, first_half_only=True
    )
    stored = WalletSnapshot.from_document(_ASKED, "account", snapshot.document(), spent=True)
    assert stored == snapshot
    assert not stored.spent


@pytest.mark.parametrize("first_half_only", [False, True])
def test_earlier_version_can_read_the_new_document(first_half_only: bool) -> None:
    """Go back to the previous version of Snapper without repairing stored readings.

    Given: A reading stored with the time of its last answer.
    When: Only its evidence is decoded, as the previous version does.
    Then: The evidence is unchanged.
    """
    snapshot = WalletSnapshot(
        _ASKED, "account", _EVIDENCE, answered_at=_ANSWERED, first_half_only=first_half_only
    )
    assert WalletEvidence.from_document(snapshot.document()) == _EVIDENCE


@pytest.mark.parametrize(
    "answered_at",
    [
        "soon",
        None,
        "2026-12-28",
        "2026-12-28T12:00:01",
        (_ASKED - timedelta(microseconds=1)).isoformat(),
    ],
)
def test_reading_with_a_damaged_time_is_refused(answered_at: str | None) -> None:
    """Never take a damaged time for a missing one, because only earlier versions leave it out.

    Given: A stored reading whose time is no time, has no time zone or lies before the request.
    When: It is decoded.
    Then: The whole reading is refused as malformed, before anybody calculates with the time.
    """
    document = _EVIDENCE.document() | {"answered_at": answered_at}
    with pytest.raises(ValueError):
        WalletSnapshot.from_document(_ASKED, "account", document)


@pytest.mark.parametrize(
    ("answered_at", "seconds_later", "confirms"),
    [
        (_ANSWERED, 10.9, False),
        (_ANSWERED, 11, True),
        (_ANSWERED, -30, False),
        (None, 3600, False),
    ],
)
def test_reading_confirms_another_only_ten_seconds_after_its_last_answer(
    answered_at: datetime | None, seconds_later: float, confirms: bool
) -> None:
    """Count the distance from the last answer of one reading to the request of the next.

    Given: A reading that took a second, or one from before answers had a time.
    When: The next one is asked for at different times.
    Then: It confirms from ten seconds after the last answer on. It never confirms a reading
        without that time, because nobody knows the distance.
    """
    previous = WalletSnapshot(_ASKED, "account", _EVIDENCE, answered_at=answered_at)
    current = WalletSnapshot(_ASKED + timedelta(seconds=seconds_later), "account", _EVIDENCE)
    assert current.can_confirm(previous) is confirms


def test_first_reading_confirms_nothing() -> None:
    """A reading needs one before it.

    Given: A reading after a failed one, or the first one of a wallet.
    When: It looks for a reading to confirm.
    Then: There is none.
    """
    assert not WalletSnapshot(_ASKED, "account", _EVIDENCE).can_confirm(None)
