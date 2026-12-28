"""Verify persisted Kraken margin window certification and conflict diagnostics."""

import json
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import UUID

import pytest

from snapper.application.portfolio.margin_window_certifier import PersistedWindowObservation
from snapper.application.portfolio.margin_window_certifier import WindowCertificationResult
from snapper.application.portfolio.margin_window_certifier import certify_window_observations
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PAGE_SIZE
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PLACEHOLDER_COUNT

_WALLET = "abcdef00-0000-4000-8000-000000000001"
_OTHER_WALLET = "abcdef00-0000-4000-8000-000000000002"
_FIRST = "abcdef00-0000-4000-8000-000000000003"
_SECOND = "abcdef00-0000-4000-8000-000000000004"
_TERMINAL = "abcdef00-0000-4000-8000-000000000005"
_NOW = datetime(2026, 12, 28, tzinfo=UTC)
_BASE = PersistedWindowObservation(
    observation_id=_FIRST,
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    window_start=100,
    window_end=200,
    first_offset=0,
    next_offset=0,
    previous_observation_id=None,
    reported_count=None,
    received_count=0,
    evidence_status=None,
    started_at=_NOW,
    completed_at=_NOW + timedelta(seconds=1),
    pages_json="[]",
)


def _entry(ledger_id: str = "A", **changes: str) -> dict[str, str]:
    """Build a retained posting using the store's exact JSON field names."""
    return {
        "venue_ledger_id": ledger_id,
        "refid": "T01",
        "ledger_time_text": "150.00",
        "ledger_type": "trade",
        "subtype": "tradespot",
        "aclass": "currency",
        "asset": "XXBT",
        "amount_text": "1.20",
        "fee_text": "0.001",
        "balance_text": "2.20",
        **changes,
    }


def _page(offset: int, count: int, *entries: dict[str, str]) -> dict[str, object]:
    """Build one persisted page with its raw offset and count."""
    return {"offset": offset, "count": count, "entries": list(entries)}


def _single_page(count: int, *entries: dict[str, str]) -> PersistedWindowObservation:
    """Return a single-pass receipt with one retained page."""
    return replace(
        _BASE,
        next_offset=len(entries),
        received_count=len(entries),
        pages_json=json.dumps([_page(0, count, *entries)]),
    )


def _resumed_window(
    second_b: dict[str, str], reported_count: int
) -> tuple[PersistedWindowObservation, ...]:
    """Retain the two overlapping passes and the final empty page out of input order."""
    first = replace(
        _single_page(reported_count, _entry("A"), _entry("B")),
        evidence_status="ledger_backlog",
    )
    second = replace(
        _BASE,
        observation_id=_SECOND,
        previous_observation_id=_FIRST,
        first_offset=2,
        next_offset=4,
        received_count=4,
        evidence_status="ledger_backlog",
        pages_json=json.dumps([_page(2, reported_count, second_b, _entry("C"))]),
        started_at=_NOW + timedelta(seconds=3),
        completed_at=_NOW + timedelta(seconds=4),
    )
    terminal = replace(
        _BASE,
        observation_id=_TERMINAL,
        previous_observation_id=_SECOND,
        first_offset=4,
        next_offset=4,
        reported_count=reported_count,
        received_count=4,
        pages_json=json.dumps([_page(4, reported_count)]),
        started_at=_NOW + timedelta(seconds=6),
        completed_at=_NOW + timedelta(seconds=7),
    )
    return terminal, first, second


def _certify(
    *observations: PersistedWindowObservation,
    terminal_id: str = _FIRST,
    stored_entries: Sequence[VenueLedgerEntryRecord] = (),
) -> WindowCertificationResult:
    """Call the public certifier with the fixture wallet."""
    return certify_window_observations(
        observations, terminal_id, wallet_public_id=_WALLET, stored_entries=stored_entries
    )


def _entry_ids(result: WindowCertificationResult) -> tuple[str, ...]:
    """Return the retained IDs in certificate order."""
    return tuple(entry.venue_ledger_id for entry in result.unique_entries)


def test_overlapping_pages_cannot_prove_reported_count() -> None:
    """Refuse the Stage 2 A,B then B,C trap even when the final page is empty."""
    result = _certify(*_resumed_window(_entry("B"), 4), terminal_id=_TERMINAL)

    assert not result.certified
    assert result.reason == "unique_count_mismatch"
    assert result.chain_observation_ids == (_FIRST, _SECOND, _TERMINAL)
    assert _entry_ids(result) == ("A", "B", "C")
    assert result.duplicate_ids == ("B",)
    assert result.conflicting_ids == ()
    assert result.distinct_count == 3
    assert result.reported_count == 4


def test_identical_repeats_are_idempotent_when_distinct_count_matches() -> None:
    """Certify a drained chain when its deduplicated count matches."""
    result = _certify(*_resumed_window(_entry("B"), 3), terminal_id=_TERMINAL)

    assert result.certified
    assert result.reason is None
    assert result.duplicate_ids == ("B",)
    assert result.distinct_count == result.reported_count == 3
    assert [entry.observation_id for entry in result.unique_entries] == [_FIRST, _FIRST, _SECOND]
    assert [entry.observed_at for entry in result.unique_entries] == [
        _NOW,
        _NOW,
        _NOW + timedelta(seconds=3),
    ]


def test_changed_overlap_invalidates_window_before_count_check() -> None:
    """Refuse the mutated B despite a matching stored first version or a count mismatch."""
    chain = _resumed_window(_entry("B", amount_text="1.21"), 4)
    baseline = _certify(_single_page(2, _entry("A"), _entry("B")))
    stored_b = baseline.unique_entries[1]

    result = _certify(*chain, terminal_id=_TERMINAL, stored_entries=(stored_b,))

    assert not result.certified
    assert result.reason == "source_version_conflict"
    assert result.conflicting_ids == ("B",)
    assert result.duplicate_ids == ()
    assert result.unique_entries[1] == stored_b
    assert result.distinct_count == 3
    assert result.reported_count == 4


def test_uuid_aliases_resolve_scope_links_and_requested_terminal() -> None:
    """Resolve UUID aliases while keeping literal mode and exchange scope."""
    first = replace(
        _single_page(1, _entry()),
        observation_id=UUID(_FIRST).hex.upper(),
        wallet_public_id=UUID(_WALLET).hex,
        mode="paper",
    )
    terminal = replace(
        _BASE,
        observation_id=_TERMINAL,
        previous_observation_id="{" + _FIRST.upper() + "}",
        mode="paper",
        first_offset=1,
        next_offset=1,
    )
    unrelated = replace(_BASE, observation_id=_SECOND, wallet_public_id=_OTHER_WALLET)
    result = certify_window_observations(
        (terminal, unrelated, first),
        UUID(_TERMINAL).hex.upper(),
        wallet_public_id=_WALLET.upper(),
        exchange="kraken",
        mode="paper",
    )

    assert result.certified
    assert result.chain_observation_ids == (_FIRST, _TERMINAL)
    assert result.unique_entries[0].wallet_public_id == _WALLET
    assert result.unique_entries[0].mode == "paper"


@pytest.mark.parametrize(
    ("observations", "terminal_id", "wallet"),
    [
        ((_BASE,), "bad terminal UUID", _WALLET),
        ((replace(_BASE, observation_id="bad row UUID"),), _FIRST, _WALLET),
        ((_BASE,), _FIRST, "bad request wallet UUID"),
        ((replace(_BASE, wallet_public_id="bad row wallet UUID"),), _FIRST, _WALLET),
        ((replace(_BASE, previous_observation_id="bad predecessor UUID"),), _FIRST, _WALLET),
        ((_BASE, replace(_BASE, observation_id=_FIRST.upper())), _FIRST, _WALLET),
    ],
)
def test_invalid_observation_chain_uuid(
    observations: tuple[PersistedWindowObservation, ...], terminal_id: str, wallet: str
) -> None:
    """Reject malformed UUIDs and ambiguous canonical observation identities."""
    result = certify_window_observations(observations, terminal_id, wallet_public_id=wallet)

    assert not result.certified
    assert result.reason == "invalid_observation_chain"


@pytest.mark.parametrize(
    ("observations", "terminal_id", "reason"),
    [
        ((), _FIRST, "missing_terminal_observation"),
        ((_BASE,), _SECOND, "missing_terminal_observation"),
        (
            (replace(_BASE, previous_observation_id=_SECOND),),
            _FIRST,
            "missing_previous_observation",
        ),
        (
            (replace(_BASE, previous_observation_id=_FIRST.upper()),),
            _FIRST,
            "observation_chain_cycle",
        ),
        (
            (
                replace(_BASE, previous_observation_id=_SECOND),
                replace(_BASE, observation_id=_SECOND, previous_observation_id=_FIRST),
            ),
            _SECOND,
            "observation_chain_cycle",
        ),
        ((replace(_BASE, first_offset=1, next_offset=1),), _FIRST, "incomplete_window_start"),
    ],
)
def test_chain_requires_a_unique_path_to_offset_zero(
    observations: tuple[PersistedWindowObservation, ...], terminal_id: str, reason: str
) -> None:
    """Detect missing and cyclic links before validating pages."""
    result = _certify(*observations, terminal_id=terminal_id)

    assert not result.certified
    assert result.reason == reason


@pytest.mark.parametrize(
    ("observation", "exchange"),
    [
        (replace(_BASE, exchange="Kraken"), "kraken"),
        (replace(_BASE, exchange="other"), "other"),
        (replace(_BASE, mode="paper"), "kraken"),
        (replace(_BASE, wallet_public_id=_OTHER_WALLET), "kraken"),
    ],
)
def test_scope_must_match_kraken_wallet_and_mode(
    observation: PersistedWindowObservation, exchange: str
) -> None:
    """Refuse mismatched scope even when both sides agree on a non-Kraken exchange."""
    result = certify_window_observations(
        (observation,), _FIRST, wallet_public_id=_WALLET, exchange=exchange
    )

    assert result.reason == "observation_scope_mismatch"


@pytest.mark.parametrize(
    "observation",
    [
        replace(_BASE, window_start=-1),
        replace(_BASE, window_end=99),
        replace(_BASE, completed_at=_NOW - timedelta(seconds=1)),
        replace(_BASE, completed_at=_NOW.replace(tzinfo=None)),
    ],
)
def test_invalid_window_bounds_or_pass_times(observation: PersistedWindowObservation) -> None:
    """Require nonnegative ordered bounds and comparable ordered times."""
    assert _certify(observation).reason == "window_bounds_mismatch"


def test_linked_oldest_window_must_equal_terminal_bounds() -> None:
    """Refuse a linked pass from another window despite matching scope."""
    terminal, first, second = _resumed_window(_entry("B"), 3)
    result = _certify(terminal, replace(first, window_end=201), second, terminal_id=_TERMINAL)

    assert result.reason == "window_bounds_mismatch"


def test_terminal_evidence_has_priority_over_page_parse() -> None:
    """Reject an unreconciled terminal before inspecting its pages."""
    observation = replace(
        _BASE, evidence_status="ledger_backlog", pages_json="malformed", reported_count=4
    )
    result = _certify(observation)

    assert result.reason == "terminal_evidence_unreconciled"
    assert result.chain_observation_ids == (_FIRST,)
    assert result.reported_count == 4


@pytest.mark.parametrize(("next_offset", "resume_offset"), [(1, 2), (-1, -1)])
def test_resume_offset_must_be_contiguous_and_nonnegative(
    next_offset: int, resume_offset: int
) -> None:
    """Validate consecutive observations independently of retained page offsets."""
    previous = replace(_BASE, next_offset=next_offset)
    terminal = replace(
        _BASE, observation_id=_TERMINAL, previous_observation_id=_FIRST, first_offset=resume_offset
    )

    assert _certify(previous, terminal, terminal_id=_TERMINAL).reason == "observation_offset_gap"


@pytest.mark.parametrize(
    ("pages", "next_offset"),
    [
        ([_page(1, 1, _entry())], 1),
        ([_page(0, 2, _entry()), _page(2, 2, _entry("B"))], 2),
        ([_page(0, 1, _entry())], 2),
        ([], 1),
    ],
)
def test_pages_must_account_for_every_advanced_offset(
    pages: list[dict[str, object]], next_offset: int
) -> None:
    """Reject first-page, internal, terminal and empty-receipt offset gaps."""
    observation = replace(_BASE, pages_json=json.dumps(pages), next_offset=next_offset)

    assert _certify(observation).reason == "observation_offset_gap"


@pytest.mark.parametrize(
    "pages_json",
    [
        "[",
        "{}",
        "[null]",
        '[{"offset":0,"entries":[]}]',
        '[{"offset":0,"offset":0,"count":0,"entries":[]}]',
        '[{"offset":0,"count":0,"entries":[],"extra":null}]',
        '[{"offset":true,"count":0,"entries":[]}]',
        '[{"offset":-1,"count":0,"entries":[]}]',
        '[{"offset":0,"count":true,"entries":[]}]',
        '[{"offset":0,"count":-1,"entries":[]}]',
        '[{"offset":0,"count":0.0,"entries":[]}]',
        '[{"offset":0,"count":0,"entries":{}}]',
        '[{"offset":0,"count":1,"entries":[1]}]',
        '[{"offset":0,"count":1,"entries":[{}]}]',
        json.dumps([_page(0, 1, _entry(extra="value"))]),
        json.dumps([{"offset": 0, "count": 1, "entries": [_entry() | {"amount_text": 1}]}]),
        json.dumps([_page(0, 1, _entry(""))]),
        json.dumps([_page(0, 1, _entry(" A"))]),
        json.dumps([_page(0, 1, _entry("A\t"))]),
        "[" * 2_000 + "]" * 2_000,
    ],
)
def test_malformed_page_or_entry_shape(pages_json: str) -> None:
    """Reject invalid JSON, ambiguous keys, nonexact numbers and malformed entry shapes."""
    observation = replace(_BASE, pages_json=pages_json)

    assert _certify(observation).reason == "malformed_pages_json"


@pytest.mark.parametrize(
    "stamp", ["", "150e0", "150.", ".150", "+150", "150 ", "NaN", "Infinity", "１２３", "0" * 65]
)
def test_timestamp_must_be_a_bounded_decimal_lexeme(stamp: str) -> None:
    """Refuse numbers outside the exact persisted timestamp grammar."""
    observation = _single_page(1, _entry(ledger_time_text=stamp))

    assert _certify(observation).reason == "malformed_pages_json"


@pytest.mark.parametrize("stamp", ["-1", "99.9999", "201", "201.0001"])
def test_timestamp_outside_inclusive_window_second(stamp: str) -> None:
    """Reject valid Decimal text before start or in the second after end."""
    result = _certify(_single_page(1, _entry(ledger_time_text=stamp)))

    assert result.reason == "entry_outside_window"
    assert result.reported_count == 1


def test_supported_entries_preserve_first_seen_order_and_lexemes() -> None:
    """Accept all five supported pairs and fractional timestamps in the last second."""
    first_page = _page(
        0,
        5,
        _entry("Z", refid="", ledger_time_text="100"),
        _entry("X", ledger_type="margin", subtype=""),
    )
    final_stamp = "200." + "9" * 60
    next_page = _page(
        2,
        5,
        _entry("A", ledger_type="collateralconversion", subtype="", ledger_time_text=final_stamp),
        _entry("D", ledger_type="rollover", subtype=""),
        _entry("C", ledger_type="settled", subtype=""),
    )
    observation = replace(_BASE, pages_json=json.dumps([first_page, next_page]), next_offset=5)
    result = _certify(observation)

    assert result.certified
    assert _entry_ids(result) == ("Z", "X", "A", "D", "C")
    assert result.unique_entries[2].ledger_time_text == final_stamp
    assert result.unique_entries[0].refid == ""
    assert result.unique_entries[0].aclass == "currency"
    assert result.unique_entries[0].amount_text == "1.20"
    assert result.duplicate_ids == result.flexline_ids == result.unsupported_ids == ()


@pytest.mark.parametrize("entries", [(), (_entry(),)])
def test_placeholder_on_short_page_is_refused(entries: tuple[dict[str, str], ...]) -> None:
    """Reject the placeholder on short and empty pages even with a terminal count."""
    observation = replace(
        _single_page(KRAKEN_LEDGER_PLACEHOLDER_COUNT, *entries), reported_count=len(entries)
    )

    assert _certify(observation).reason == "placeholder_count_on_short_page"


@pytest.mark.parametrize("terminal_count", [None, KRAKEN_LEDGER_PLACEHOLDER_COUNT, 0])
def test_placeholder_only_requires_an_exact_terminal_count(terminal_count: int | None) -> None:
    """Require an exact count even with zero raw advancement at the window end."""
    observation = replace(_BASE, reported_count=terminal_count)
    result = _certify(observation)

    assert result.reason == ("missing_reported_count" if terminal_count != 0 else None)
    assert result.certified == (terminal_count == 0)


@pytest.mark.parametrize("count_source", ["page", "terminal", "missing"])
def test_full_placeholder_page_with_exact_count_from_terminal_or_page(count_source: str) -> None:
    """Ignore the sentinel on a full page and resolve only authoritative counts."""
    size = KRAKEN_LEDGER_PAGE_SIZE
    entries = [_entry(str(index)) for index in range(size)]
    pages = [_page(0, KRAKEN_LEDGER_PLACEHOLDER_COUNT, *entries)]
    if count_source == "page":
        pages.append(_page(size, size))
    observation = replace(
        _BASE,
        pages_json=json.dumps(pages),
        next_offset=size,
        reported_count=size if count_source == "terminal" else None,
    )
    result = _certify(observation)

    assert result.certified == (count_source != "missing")
    assert result.reason == ("missing_reported_count" if count_source == "missing" else None)
    assert result.reported_count == (None if count_source == "missing" else size)


@pytest.mark.parametrize("mismatch", ["earlier_page", "terminal_count"])
def test_exact_counts_must_agree_across_passes(mismatch: str) -> None:
    """Reject count changes between retained pages and terminal reported metadata."""
    terminal, first, second = _resumed_window(_entry("B"), 3)
    if mismatch == "earlier_page":
        first = replace(first, pages_json=json.dumps([_page(0, 4, _entry("A"), _entry("B"))]))
    else:
        terminal = replace(terminal, reported_count=4)

    assert _certify(first, second, terminal, terminal_id=_TERMINAL).reason == (
        "inconsistent_reported_count"
    )


@pytest.mark.parametrize(
    ("field", "changed"),
    [
        ("refid", "T02"),
        ("ledger_time_text", "150"),
        ("ledger_type", "margin"),
        ("subtype", ""),
        ("aclass", "other-class"),
        ("asset", "XETH"),
        ("amount_text", "1.200"),
        ("fee_text", "0.002"),
        ("balance_text", "3.20"),
    ],
)
def test_all_nine_signature_fields_can_conflict_in_pages_or_storage(
    field: str, changed: str
) -> None:
    """Compare exact signature text against every same-ID source version."""
    original = _entry()
    saved = _certify(_single_page(1, original)).unique_entries[0]
    json_field = field

    repeated = _certify(_single_page(1, original, original | {json_field: changed}))
    stored = _certify(
        _single_page(1, original),
        stored_entries=(replace(saved, **{field: changed}), saved),
    )

    assert repeated.reason == stored.reason == "source_version_conflict"
    assert repeated.conflicting_ids == stored.conflicting_ids == ("A",)
    assert repeated.duplicate_ids == stored.duplicate_ids == ()


def test_stored_comparison_filters_scope_and_keeps_same_id_outside_window() -> None:
    """Compare stored versions by in-window observed ID regardless of stored timestamp."""
    observation = _single_page(1, _entry())
    saved = _certify(observation).unique_entries[0]
    same_version = replace(
        saved, wallet_public_id=UUID(_WALLET).hex.upper(), observed_at=_NOW, observation_id=_SECOND
    )
    different_version = replace(same_version, ledger_time_text="99.9")
    unrelated = (
        replace(different_version, venue_ledger_id="unobserved"),
        replace(different_version, wallet_public_id=_OTHER_WALLET),
        replace(different_version, exchange="other"),
        replace(different_version, mode="paper"),
        replace(different_version, wallet_public_id="bad wallet"),
    )

    assert _certify(observation, stored_entries=(*unrelated, same_version, same_version)).certified
    result = _certify(observation, stored_entries=(*unrelated, same_version, different_version))

    assert result.reason == "source_version_conflict"
    assert result.conflicting_ids == ("A",)
    assert result.unique_entries == (saved,)


def test_conflicting_versions_can_also_repeat_and_change_posting_taxonomy() -> None:
    """Report each diagnostic exactly once and keep the first version's order and fields."""
    first = _entry("Z")
    newer = _entry("Z", ledger_type="flexlineinterest", subtype="")
    other = _entry("A", ledger_type="deposit", subtype="")
    result = _certify(_single_page(5, first, other, newer, newer, other | {"fee_text": "1"}, other))

    assert result.reason == "source_version_conflict"
    assert _entry_ids(result) == ("Z", "A")
    assert result.unique_entries[0].ledger_type == "trade"
    assert result.duplicate_ids == ("A", "Z")
    assert result.conflicting_ids == ("A", "Z")
    assert result.flexline_ids == ("Z",)
    assert result.unsupported_ids == ("A", "Z")
    assert result.distinct_count == 2
    assert result.reported_count == 5


@pytest.mark.parametrize(
    ("reported_count", "reason"),
    [(5, "unique_count_mismatch"), (3, "flexline_posting_unsupported")],
)
def test_flexline_is_reported_as_unsupported_and_has_its_own_priority(
    reported_count: int, reason: str
) -> None:
    """Classify both Flexline types and preserve diagnostics through count refusal."""
    observation = _single_page(
        reported_count,
        _entry("Z", ledger_type="flexlineinterest", subtype="synthetic-subtype"),
        _entry("B", ledger_type="flexlinetransfer", subtype=""),
        _entry("A", ledger_type="margin", subtype="unknown"),
    )
    result = _certify(observation)

    assert result.reason == reason
    assert result.distinct_count == 3
    assert result.duplicate_ids == result.conflicting_ids == ()
    assert result.flexline_ids == ("B", "Z")
    assert result.unsupported_ids == ("A", "B", "Z")


def test_unsupported_pairs_are_rejected_after_count_proof() -> None:
    """Reject a recognized ledger type paired with an unsupported subtype."""
    result = _certify(_single_page(1, _entry(subtype="other")))

    assert result.reason == "unsupported_posting"
    assert result.unsupported_ids == ("A",)
    assert result.flexline_ids == ()
    assert _entry_ids(result) == ("A",)
