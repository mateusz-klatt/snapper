"""Check what an account reading remembers about its time, and when it can confirm another one."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot

_ASKED = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
_ANSWERED = _ASKED + timedelta(seconds=1)
_EVIDENCE = WalletEvidence({"BTC": Decimal("0.5")}, {})


@pytest.mark.parametrize("answered_at", [_ANSWERED, _ASKED, None])
@pytest.mark.parametrize("spent", [False, True])
def test_stored_reading_comes_back_unchanged(answered_at: datetime | None, spent: bool) -> None:
    """Read back exactly what was stored, also from the time before answers had one.

    Given: A reading with or without the time of its last answer.
    When: It is stored and decoded.
    Then: The same reading comes back, and an unknown time is left out of the document.
    """
    snapshot = WalletSnapshot(_ASKED, "account", _EVIDENCE, spent, answered_at)
    document = snapshot.document()
    assert ("answered_at" in document) is (answered_at is not None)
    assert ("closed_fill" in document) is (answered_at is not None)
    stored = WalletSnapshot.from_document(
        _ASKED, "account", document, spent=snapshot.stored_as_spent
    )
    assert stored == snapshot


@pytest.mark.parametrize("spent", [False, True])
def test_earlier_version_reads_the_evidence_and_leaves_the_pair_alone(spent: bool) -> None:
    """Go back to the previous version of Snapper without repairing stored readings.

    Given: A reading with the time of its last answer.
    When: The previous version looks at it, which knows the evidence and the stored mark only.
    Then: The evidence is unchanged, and the mark keeps the reading out of any pair.
    """
    snapshot = WalletSnapshot(_ASKED, "account", _EVIDENCE, spent, _ANSWERED)
    assert WalletEvidence.from_document(snapshot.document()) == _EVIDENCE
    assert snapshot.stored_as_spent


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
    document = _EVIDENCE.document() | {"answered_at": answered_at, "closed_fill": False}
    with pytest.raises(ValueError):
        WalletSnapshot.from_document(_ASKED, "account", document, spent=True)


@pytest.mark.parametrize(
    ("parts", "spent"),
    [
        ({"answered_at": _ANSWERED.isoformat()}, True),
        ({"closed_fill": False}, True),
        ({"answered_at": _ANSWERED.isoformat(), "closed_fill": None}, True),
        ({"answered_at": _ANSWERED.isoformat(), "closed_fill": "false"}, True),
        ({"answered_at": _ANSWERED.isoformat(), "closed_fill": 0}, True),
        ({"answered_at": _ANSWERED.isoformat(), "closed_fill": False}, False),
        ({"answered_at": _ANSWERED.isoformat(), "closed_fill": True}, False),
    ],
)
def test_reading_with_contradictory_marks_is_refused(parts: JsonObject, spent: bool) -> None:
    """Never let a damaged mark turn a spent reading into an unused one.

    Given: A stored reading without one of the two new parts, with a mark that is neither true
        nor false, or without the mark for earlier versions.
    When: It is decoded.
    Then: The whole reading is refused as malformed.
    """
    with pytest.raises((KeyError, ValueError)):
        WalletSnapshot.from_document(_ASKED, "account", _EVIDENCE.document() | parts, spent=spent)


@pytest.mark.parametrize(
    ("previous_answer", "current_answer", "seconds_later", "confirms"),
    [
        (True, True, 10.9, False),
        (True, True, 11, True),
        (True, True, -30, False),
        (True, False, 10.9, False),
        (True, False, 11, True),
        (False, True, 3600, False),
        (False, False, 1, True),
    ],
)
def test_reading_confirms_another_only_ten_seconds_after_its_last_answer(
    previous_answer: bool, current_answer: bool, seconds_later: float, confirms: bool
) -> None:
    """Count the distance from the last answer of one reading to the request of the next.

    Given: A reading that took a second, and a later one. Either may come from an earlier
        version, which didn't store when the last answer arrived.
    When: The later one was asked for at different times.
    Then: It confirms from ten seconds after the last answer on. Without that time nobody knows
        the distance, so only two readings of earlier versions keep what they confirmed.
    """
    asked = _ASKED + timedelta(seconds=seconds_later)
    previous = WalletSnapshot(
        _ASKED, "account", _EVIDENCE, answered_at=_ANSWERED if previous_answer else None
    )
    current = WalletSnapshot(
        asked, "account", _EVIDENCE, answered_at=asked if current_answer else None
    )
    assert current.can_confirm(previous) is confirms


def test_first_reading_confirms_nothing() -> None:
    """A reading needs one before it.

    Given: A reading after a failed one, or the first one of a wallet.
    When: It looks for a reading to confirm.
    Then: There is none.
    """
    assert not WalletSnapshot(_ASKED, "account", _EVIDENCE).can_confirm(None)
