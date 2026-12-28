"""Certify a persisted Kraken margin ledger window from its linked observations.

Completeness requires an exact count of unique ledger IDs after deduplication.
Changed signatures for the same ID invalidate the evidence. Flexline postings
are reported both as Flexline and as unsupported for margin reconciliation.

This module validates legacy offset-based ``0090`` window receipts only. It
cannot certify a ``#1221`` native cursor chain (``kraken_native_cursor_v1``)
or authorize a cash or margin reconciliation verdict.
"""

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from itertools import pairwise
from typing import Literal
from typing import TypedDict
from typing import Unpack
from typing import cast
from uuid import UUID

from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PAGE_SIZE
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PLACEHOLDER_COUNT

type _Reason = Literal[
    "invalid_observation_chain",
    "missing_terminal_observation",
    "observation_chain_cycle",
    "missing_previous_observation",
    "incomplete_window_start",
    "observation_scope_mismatch",
    "window_bounds_mismatch",
    "observation_offset_gap",
    "terminal_evidence_unreconciled",
    "malformed_pages_json",
    "placeholder_count_on_short_page",
    "inconsistent_reported_count",
    "missing_reported_count",
    "entry_outside_window",
    "source_version_conflict",
    "unique_count_mismatch",
    "flexline_posting_unsupported",
    "unsupported_posting",
]
type _Scope = tuple[str, str, str]
type _Signature = tuple[str, str, str, str, str, str, str, str, str]

_ENTRY_KEYS = frozenset(
    {
        "venue_ledger_id",
        "refid",
        "ledger_time_text",
        "ledger_type",
        "subtype",
        "aclass",
        "asset",
        "amount_text",
        "fee_text",
        "balance_text",
    }
)
_LEDGER_TIME = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_MAX_LEDGER_TIME_LENGTH = 64
_FLEXLINE_TYPES = frozenset({"flexlinetransfer", "flexlineinterest"})
_SUPPORTED_POSTINGS = frozenset(
    {
        ("trade", "tradespot"),
        ("margin", ""),
        ("collateralconversion", ""),
        ("rollover", ""),
        ("settled", ""),
    }
)


@dataclass(frozen=True, slots=True)
class PersistedWindowObservation:
    """One immutable observation read from the venue ledger window store."""

    observation_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    window_start: int
    window_end: int
    first_offset: int
    next_offset: int
    previous_observation_id: str | None
    reported_count: int | None
    received_count: int
    evidence_status: str | None
    started_at: datetime
    completed_at: datetime
    pages_json: str


@dataclass(frozen=True, slots=True)
class WindowCertificationResult:
    """Return chain evidence, first-seen entries and sorted ID diagnostics."""

    certified: bool
    reason: _Reason | None
    chain_observation_ids: tuple[str, ...] = ()
    unique_entries: tuple[VenueLedgerEntryRecord, ...] = ()
    duplicate_ids: tuple[str, ...] = ()
    conflicting_ids: tuple[str, ...] = ()
    flexline_ids: tuple[str, ...] = ()
    unsupported_ids: tuple[str, ...] = ()
    reported_count: int | None = None
    distinct_count: int = 0


@dataclass(frozen=True, slots=True)
class _Page:
    """One decoded page in its original entry order."""

    offset: int
    count: int
    entries: tuple[VenueLedgerEntryRecord, ...]


@dataclass(slots=True)
class _EntryDiagnostics:
    """Track first copies and classify every observed version."""

    unique: dict[str, VenueLedgerEntryRecord] = field(default_factory=dict)
    duplicates: set[str] = field(default_factory=set)
    conflicts: set[str] = field(default_factory=set)
    flexline: set[str] = field(default_factory=set)
    unsupported: set[str] = field(default_factory=set)


class _StoredEntryOptions(TypedDict, total=False):
    """Optional keyword for same-ID comparisons with the append-only store."""

    stored_entries: Sequence[VenueLedgerEntryRecord]


class _InvalidEvidenceError(ValueError):
    """Stop validation with a public certification reason."""

    def __init__(self, reason: _Reason) -> None:
        """Save the reason to return to the caller."""
        super().__init__(reason)
        self.reason = reason


def _canonical_uuid(value: str) -> str:
    """Normalize a persisted or requested UUID and refuse malformed values."""
    try:
        return str(UUID(value))
    except (ValueError, TypeError, AttributeError) as exc:
        raise _InvalidEvidenceError("invalid_observation_chain") from exc


def _load_chain(
    observations: Sequence[PersistedWindowObservation], terminal_id: str
) -> tuple[PersistedWindowObservation, ...]:
    """Resolve the requested chain by canonical IDs and return it oldest first."""
    if not observations:
        raise _InvalidEvidenceError("missing_terminal_observation")
    terminal_id = _canonical_uuid(terminal_id)
    by_id: dict[str, PersistedWindowObservation] = {}
    for row in observations:
        canonical_id = _canonical_uuid(row.observation_id)
        if canonical_id in by_id:
            raise _InvalidEvidenceError("invalid_observation_chain")
        by_id[canonical_id] = row
    if terminal_id not in by_id:
        raise _InvalidEvidenceError("missing_terminal_observation")

    chain: list[PersistedWindowObservation] = []
    visited: set[str] = set()
    current_id = terminal_id
    while current_id not in visited:
        visited.add(current_id)
        observation = by_id.get(current_id)
        if observation is None:
            raise _InvalidEvidenceError("missing_previous_observation")
        chain.append(replace(observation, observation_id=current_id))
        if observation.previous_observation_id is None:
            return tuple(reversed(chain))
        current_id = _canonical_uuid(observation.previous_observation_id)
    raise _InvalidEvidenceError("observation_chain_cycle")


def _validate_bounds(
    observation: PersistedWindowObservation, terminal: PersistedWindowObservation
) -> None:
    """Require the terminal's window bounds and comparable, ordered pass times."""
    start, end = observation.window_start, observation.window_end
    if (start, end) != (terminal.window_start, terminal.window_end) or not 0 <= start <= end:
        raise _InvalidEvidenceError("window_bounds_mismatch")
    try:
        ordered = observation.started_at <= observation.completed_at
    except TypeError as exc:
        raise _InvalidEvidenceError("window_bounds_mismatch") from exc
    if not ordered:
        raise _InvalidEvidenceError("window_bounds_mismatch")


def _validate_chain(chain: tuple[PersistedWindowObservation, ...], scope: _Scope) -> None:
    """Require a full window from offset zero and a reconciled terminal pass."""
    if chain[0].first_offset != 0:
        raise _InvalidEvidenceError("incomplete_window_start")
    terminal = chain[-1]
    for node in chain:
        node_scope = (_canonical_uuid(node.wallet_public_id), node.exchange, node.mode)
        if node_scope != scope or node.exchange != "kraken":
            raise _InvalidEvidenceError("observation_scope_mismatch")
        _validate_bounds(node, terminal)
    for previous, current in pairwise(chain):
        if current.first_offset < 0 or current.first_offset != previous.next_offset:
            raise _InvalidEvidenceError("observation_offset_gap")
    if terminal.evidence_status is not None:
        raise _InvalidEvidenceError("terminal_evidence_unreconciled")


def _json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Decode a JSON object without silently overwriting repeated keys."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Repeated JSON key")
    return result


def _json_list(value: object) -> list[object]:
    """Return the items of a decoded JSON array."""
    if not isinstance(value, list):
        raise _InvalidEvidenceError("malformed_pages_json")
    return cast(list[object], value)


def _entry_record(
    value: object, observation: PersistedWindowObservation, scope: _Scope
) -> VenueLedgerEntryRecord:
    """Validate a retained posting and restore its observation metadata."""
    if not isinstance(value, dict) or value.keys() != _ENTRY_KEYS:
        raise _InvalidEvidenceError("malformed_pages_json")
    if not all(isinstance(item, str) for item in value.values()):
        raise _InvalidEvidenceError("malformed_pages_json")
    fields = cast(dict[str, str], value)
    ledger_id = fields["venue_ledger_id"]
    stamp = fields["ledger_time_text"]
    if not ledger_id or ledger_id != ledger_id.strip():
        raise _InvalidEvidenceError("malformed_pages_json")
    if len(stamp) > _MAX_LEDGER_TIME_LENGTH or _LEDGER_TIME.fullmatch(stamp) is None:
        raise _InvalidEvidenceError("malformed_pages_json")
    return VenueLedgerEntryRecord(
        wallet_public_id=scope[0],
        exchange=scope[1],
        mode=scope[2],
        venue_ledger_id=ledger_id,
        refid=fields["refid"],
        ledger_time_text=stamp,
        ledger_type=fields["ledger_type"],
        subtype=fields["subtype"],
        aclass=fields["aclass"],
        asset=fields["asset"],
        amount_text=fields["amount_text"],
        fee_text=fields["fee_text"],
        balance_text=fields["balance_text"],
        observed_at=observation.started_at,
        observation_id=observation.observation_id,
    )


def _parse_page(value: object, observation: PersistedWindowObservation, scope: _Scope) -> _Page:
    """Decode an exact page envelope and its posting sequence."""
    if not isinstance(value, dict) or value.keys() != {"offset", "count", "entries"}:
        raise _InvalidEvidenceError("malformed_pages_json")
    page = cast(dict[str, object], value)
    offset, count = page["offset"], page["count"]
    if type(offset) is not int or offset < 0 or type(count) is not int or count < 0:
        raise _InvalidEvidenceError("malformed_pages_json")
    entries = tuple(_entry_record(item, observation, scope) for item in _json_list(page["entries"]))
    return _Page(offset, count, entries)


def _parse_pages(observation: PersistedWindowObservation, scope: _Scope) -> tuple[_Page, ...]:
    """Parse the original page order from one pass."""
    try:
        decoded: object = json.loads(observation.pages_json, object_pairs_hook=_json_object)
    except (ValueError, RecursionError) as exc:
        raise _InvalidEvidenceError("malformed_pages_json") from exc
    return tuple(_parse_page(value, observation, scope) for value in _json_list(decoded))


def _validate_offsets(node: PersistedWindowObservation, pages: tuple[_Page, ...]) -> None:
    """Require raw page lengths to account for every offset advanced in a pass."""
    expected_offset = node.first_offset
    for page in pages:
        if page.offset != expected_offset:
            raise _InvalidEvidenceError("observation_offset_gap")
        expected_offset += len(page.entries)
    if expected_offset != node.next_offset:
        raise _InvalidEvidenceError("observation_offset_gap")


def _expected_count(pages: Sequence[_Page], terminal_count: int | None) -> int:
    """Resolve one exact count using page counts and the terminal count."""
    counts: set[int] = set()
    for page in pages:
        if page.count != KRAKEN_LEDGER_PLACEHOLDER_COUNT:
            counts.add(page.count)
        elif len(page.entries) < KRAKEN_LEDGER_PAGE_SIZE:
            raise _InvalidEvidenceError("placeholder_count_on_short_page")
    if len(counts) > 1:
        raise _InvalidEvidenceError("inconsistent_reported_count")
    if counts:
        exact = counts.pop()
        if terminal_count not in (None, exact):
            raise _InvalidEvidenceError("inconsistent_reported_count")
        return exact
    if terminal_count is None or terminal_count == KRAKEN_LEDGER_PLACEHOLDER_COUNT:
        raise _InvalidEvidenceError("missing_reported_count")
    return terminal_count


def _window_entries(
    pages: Sequence[_Page], terminal: PersistedWindowObservation
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Require timestamps in [start, end + 1), including fractions of the end second."""
    start, exclusive_end = Decimal(terminal.window_start), Decimal(terminal.window_end + 1)
    entries = tuple(entry for page in pages for entry in page.entries)
    if any(not start <= Decimal(entry.ledger_time_text) < exclusive_end for entry in entries):
        raise _InvalidEvidenceError("entry_outside_window")
    return entries


def _signature(entry: VenueLedgerEntryRecord) -> _Signature:
    """Return the exact immutable fields independent of observation metadata."""
    return (
        entry.refid,
        entry.ledger_time_text,
        entry.ledger_type,
        entry.subtype,
        entry.aclass,
        entry.asset,
        entry.amount_text,
        entry.fee_text,
        entry.balance_text,
    )


def _stored_in_scope(entry: VenueLedgerEntryRecord, scope: _Scope) -> bool:
    """Identify stored rows with the same canonical wallet and exact exchange and mode."""
    if (entry.exchange, entry.mode) != (scope[1], scope[2]):
        return False
    try:
        return _canonical_uuid(entry.wallet_public_id) == scope[0]
    except _InvalidEvidenceError:
        return False


def _diagnose_entries(
    entries: Sequence[VenueLedgerEntryRecord],
    stored_entries: Sequence[VenueLedgerEntryRecord],
    scope: _Scope,
) -> _EntryDiagnostics:
    """Compare every version while keeping the first copy and all posting diagnostics."""
    result = _EntryDiagnostics()
    signatures: dict[str, set[_Signature]] = {}
    for entry in entries:
        ledger_id = entry.venue_ledger_id
        result.unique.setdefault(ledger_id, entry)
        versions = signatures.setdefault(ledger_id, set())
        signature = _signature(entry)
        if signature in versions:
            result.duplicates.add(ledger_id)
        versions.add(signature)
        if len(versions) > 1:
            result.conflicts.add(ledger_id)
        if entry.ledger_type in _FLEXLINE_TYPES:
            result.flexline.add(ledger_id)
        if (entry.ledger_type, entry.subtype) not in _SUPPORTED_POSTINGS:
            result.unsupported.add(ledger_id)
    for stored in stored_entries:
        observed = result.unique.get(stored.venue_ledger_id)
        if observed is not None and _stored_in_scope(stored, scope):
            if _signature(stored) != _signature(observed):
                result.conflicts.add(stored.venue_ledger_id)
    return result


def _final_reason(diagnostics: _EntryDiagnostics, expected_count: int) -> _Reason | None:
    """Choose the first refusal while preserving all entry diagnostics."""
    if diagnostics.conflicts:
        return "source_version_conflict"
    if len(diagnostics.unique) != expected_count:
        return "unique_count_mismatch"
    if diagnostics.flexline:
        return "flexline_posting_unsupported"
    if diagnostics.unsupported:
        return "unsupported_posting"
    return None


def certify_window_observations(
    observations: Sequence[PersistedWindowObservation],
    terminal_observation_id: str,
    *,
    wallet_public_id: str,
    exchange: str = "kraken",
    mode: str = "live",
    **options: Unpack[_StoredEntryOptions],
) -> WindowCertificationResult:
    """Prove a persisted window, optionally comparing its IDs with stored entries."""
    return _certify(
        observations, terminal_observation_id, (wallet_public_id, exchange, mode), **options
    )


def _certify(
    observations: Sequence[PersistedWindowObservation],
    terminal_observation_id: str,
    requested_scope: _Scope,
    *,
    stored_entries: Sequence[VenueLedgerEntryRecord] = (),
) -> WindowCertificationResult:
    """Validate the observation chain and retain diagnostics for the final verdict."""
    ids: tuple[str, ...] = ()
    reported_count: int | None = None
    try:
        chain = _load_chain(observations, terminal_observation_id)
        terminal = chain[-1]
        ids = tuple(node.observation_id for node in chain)
        reported_count = terminal.reported_count
        wallet_public_id, exchange, mode = requested_scope
        scope = (_canonical_uuid(wallet_public_id), exchange, mode)
        _validate_chain(chain, scope)
        grouped_pages = tuple(_parse_pages(node, scope) for node in chain)
        for node, pages in zip(chain, grouped_pages, strict=True):
            _validate_offsets(node, pages)
        all_pages = tuple(page for pages in grouped_pages for page in pages)
        expected_count = _expected_count(all_pages, reported_count)
        reported_count = expected_count
        entries = _window_entries(all_pages, terminal)
    except _InvalidEvidenceError as exc:
        return WindowCertificationResult(False, exc.reason, ids, reported_count=reported_count)

    diagnostics = _diagnose_entries(entries, stored_entries, scope)
    reason = _final_reason(diagnostics, expected_count)
    return WindowCertificationResult(
        certified=reason is None,
        reason=reason,
        chain_observation_ids=ids,
        unique_entries=tuple(diagnostics.unique.values()),
        duplicate_ids=tuple(sorted(diagnostics.duplicates)),
        conflicting_ids=tuple(sorted(diagnostics.conflicts)),
        flexline_ids=tuple(sorted(diagnostics.flexline)),
        unsupported_ids=tuple(sorted(diagnostics.unsupported)),
        reported_count=reported_count,
        distinct_count=len(diagnostics.unique),
    )
