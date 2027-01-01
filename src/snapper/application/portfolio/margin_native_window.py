"""Prove native Kraken ledger coverage and check a quiet-band closing cut.

This module validates receipt envelopes, cursor chains, page clocks, cross-chain
overlap membership, and quiet-band timing. It does not parse numeric posting
amounts, fees, or balances (such as ``"NaN"``); exact numeric validation belongs
in ``margin_cash_certificate`` and ``margin_cash_replay``. Only a ``staking``
entry needs its amount and fee here, because they decide whether it is a reward.
"""

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Context
from decimal import Decimal
from typing import TypedDict
from typing import Unpack
from typing import cast
from uuid import UUID

from snapper.core.json_types import JsonArray
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledger_cursor_token

_FORMAT = "kraken_native_cursor_v1"
_RECEIPT_KEYS = {"format", "scope", "logical_start_second", "resume_token", "next_token", "pages"}
_RECEIPT_KEYS_WITH_SEEN = _RECEIPT_KEYS | {"seen_tokens"}
_SCOPE_KEYS = {"account_id", "credential_public_id", "credential_timestamp"}
_PAGE_KEYS = {"requested_cursor", "next_cursor", "requested_at", "completed_at", "entries"}
_MAX_TIME_TEXT_LENGTH = 64
_TIME_PATTERN = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECONDS_PER_SECOND = 1_000_000
_FLEXLINE_TYPES = {"flexlinetransfer", "flexlineinterest"}
_SUPPORTED_POSTINGS = {
    ("trade", "tradespot"),
    ("margin", ""),
    ("collateralconversion", ""),
    ("rollover", ""),
    ("settled", ""),
}

type _WalletIdentity = tuple[str, str, str]
type _PostingSignature = tuple[str, str, str, str, str, str, str, str, str]


@dataclass(frozen=True, slots=True)
class NativeLedgerScope:
    """Identify the Kraken account and loaded credential revision."""

    account_id: str
    credential_public_id: str
    credential_timestamp: str


@dataclass(frozen=True, slots=True)
class NativeWindowReceipt:
    """Retain the observation columns that can prove native cursor coverage."""

    observation_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    window_start: int
    window_end: int
    previous_observation_id: str | None
    evidence_status: str | None
    started_at: datetime
    completed_at: datetime
    pages_json: str
    received_count: int | None = None


@dataclass(frozen=True, slots=True)
class NativeWindowChain:
    """Supply receipts and identify the terminal receipt to walk back from."""

    observations: Sequence[NativeWindowReceipt]
    terminal_observation_id: str


@dataclass(frozen=True, slots=True)
class NativeWindowProof:
    """Report coverage, lower-overfetch evidence, and posting diagnostics.

    ``postings`` covers ``[logical_start_second, wire_end_second]`` while
    ``overfetch_postings`` retains legal lower-overfetch rows in
    ``(window_start, logical_start_second)`` for quiet-band checks.
    When ``witness_since`` is set, type classification covers only the dated
    loan observation interval. All receipts, postings and overlaps still
    undergo integrity checks. Such a proof cannot certify a cash replay.
    """

    certified: bool
    reason: str | None
    wallet_public_id: str
    exchange: str
    mode: str
    scope: NativeLedgerScope | None = None
    wire_start_second: int | None = None
    logical_start_second: int | None = None
    wire_end_second: int | None = None
    terminal_observation_id: str | None = None
    first_requested_at: datetime | None = None
    terminal_requested_at: datetime | None = None
    chain_terminal_ids: tuple[str, ...] = ()
    postings: tuple[VenueLedgerEntryRecord, ...] = ()
    overfetch_postings: tuple[VenueLedgerEntryRecord, ...] = ()
    duplicate_ids: tuple[str, ...] = ()
    conflicting_ids: tuple[str, ...] = ()
    overlap_mismatch_ids: tuple[str, ...] = ()
    missing_stored_ids: tuple[str, ...] = ()
    flexline_ids: tuple[str, ...] = ()
    unsupported_ids: tuple[str, ...] = ()
    witness_since: datetime | None = None


@dataclass(frozen=True, slots=True)
class CutTimingInput:
    """Supply account-read times, page request clocks, and local prefix evidence.

    Callers pass ``wire_start_second``, ``wire_end_second``, and the closing
    chain's ``pages[].requested_at`` clocks from ``NativeWindowProof``.
    ``certify_native_window`` independently checks settlement on every stitched
    chain against its own ``wire_end_second``.
    """

    wire_start_second: int
    wire_end_second: int
    last_account_read_completed_at: datetime
    balance_started_at: datetime
    first_requested_at: datetime
    terminal_requested_at: datetime
    settle_margin_seconds: Decimal
    watermark_before: int
    watermark_after: int
    posting_times_text: Sequence[str]


class _NativeWindowOptions(TypedDict, total=False):
    """Allow callers to bind the proof to their scope and stored postings."""

    exchange: str
    mode: str
    expected_scope: NativeLedgerScope | None
    stored_entries: Sequence[VenueLedgerEntryRecord]
    witness_since: datetime | None


class _PostingFields(TypedDict):
    """Represent the immutable posting strings in a receipt entry."""

    venue_ledger_id: str
    refid: str
    ledger_time_text: str
    ledger_type: str
    subtype: str
    aclass: str
    asset: str
    amount_text: str
    fee_text: str
    balance_text: str


@dataclass(frozen=True, slots=True)
class _NativePayload:
    """Hold the validated receipt envelope before checking page continuity."""

    scope: NativeLedgerScope
    logical_start_second: int
    resume_token: str | None
    next_token: str | None
    pages: JsonArray
    has_seen_tokens: bool


@dataclass(frozen=True, slots=True)
class _ChainEvidence:
    """Hold the proven bounds, page request clocks, and ordered postings for one chain."""

    scope: NativeLedgerScope
    logical_start_second: int
    terminal: NativeWindowReceipt
    first_requested_at: datetime
    terminal_requested_at: datetime
    postings: tuple[VenueLedgerEntryRecord, ...]


@dataclass(frozen=True, slots=True)
class _ChainPages:
    """Carry stitched postings alongside the chain's monotonic page clocks."""

    postings: tuple[VenueLedgerEntryRecord, ...]
    first_requested_at: datetime
    terminal_requested_at: datetime
    last_completed_at: datetime


class _InvalidEvidenceError(ValueError):
    """Carry the reason for refusing structural evidence."""


def _unique_json_object(pairs: list[tuple[str, JsonValue]]) -> JsonObject:
    """Reject duplicate keys at every level of the receipt."""
    result: JsonObject = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate receipt key")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> JsonValue:
    """Reject decoder extensions for non-finite numbers."""
    raise ValueError(f"Invalid JSON constant: {value}")


def _unpadded_text(value: JsonValue, reason: str) -> str:
    """Require nonempty text without leading or trailing whitespace."""
    if not isinstance(value, str) or not value or value != value.strip():
        raise _InvalidEvidenceError(reason)
    return value


def _read_scope(value: JsonValue) -> NativeLedgerScope:
    """Read the exact account and credential identity without normalizing it."""
    reason = "credential_scope_mismatch"
    if not isinstance(value, dict) or value.keys() != _SCOPE_KEYS:
        raise _InvalidEvidenceError(reason)
    return NativeLedgerScope(
        account_id=_unpadded_text(value["account_id"], reason),
        credential_public_id=_unpadded_text(value["credential_public_id"], reason),
        credential_timestamp=_unpadded_text(value["credential_timestamp"], reason),
    )


def _read_cursor(value: JsonValue) -> str | None:
    """Accept a null cursor or preserve a non-blank opaque token verbatim."""
    try:
        return parse_ledger_cursor_token(value)
    except ValueError as exc:
        raise _InvalidEvidenceError("cursor_chain_break") from exc


def _validate_seen_tokens(value: JsonValue) -> None:
    """Validate optional ``seen_tokens`` without trusting it for cursor cycles."""
    if not isinstance(value, list):
        raise _InvalidEvidenceError("malformed_pages_json")
    for token in value:
        try:
            parsed = parse_ledger_cursor_token(token)
        except ValueError as exc:
            raise _InvalidEvidenceError("malformed_pages_json") from exc
        if parsed is None:
            raise _InvalidEvidenceError("malformed_pages_json")


def _read_payload(pages_json: str) -> _NativePayload:
    """Decode a versioned receipt envelope and validate its field shapes."""
    try:
        value: JsonValue = json.loads(
            pages_json, object_pairs_hook=_unique_json_object, parse_constant=_reject_json_constant
        )
    except (ValueError, TypeError, RecursionError) as exc:
        raise _InvalidEvidenceError("malformed_pages_json") from exc
    if isinstance(value, list):
        raise _InvalidEvidenceError("legacy_offset_receipt_not_native")
    if not isinstance(value, dict) or value.keys() not in (_RECEIPT_KEYS, _RECEIPT_KEYS_WITH_SEEN):
        raise _InvalidEvidenceError("malformed_pages_json")
    receipt_format = value["format"]
    if receipt_format != _FORMAT:
        reason = (
            "unsupported_receipt_format"
            if isinstance(receipt_format, str)
            else "malformed_pages_json"
        )
        raise _InvalidEvidenceError(reason)
    logical_start = value["logical_start_second"]
    if type(logical_start) is not int or logical_start < 0:
        raise _InvalidEvidenceError("window_bounds_mismatch")
    pages = value["pages"]
    if not isinstance(pages, list):
        raise _InvalidEvidenceError("malformed_pages_json")
    if "seen_tokens" in value:
        _validate_seen_tokens(value["seen_tokens"])
    return _NativePayload(
        scope=_read_scope(value["scope"]),
        logical_start_second=logical_start,
        resume_token=_read_cursor(value["resume_token"]),
        next_token=_read_cursor(value["next_token"]),
        pages=pages,
        has_seen_tokens=bool(value.get("seen_tokens")),
    )


def superseded_empty_ledger_attempt(
    attempt: NativeWindowReceipt, restart: NativeWindowReceipt
) -> bool:
    """Recognize a pass with no usable response before a restart of the same window.

    A pause before dispatch and a read timeout can leave identical receipts.
    Neither proves anything about the account. Only a later independent root
    for the same scope and interval can replace the empty attempt. The caller
    must still verify that entire chain.

    Args:
        attempt: Earlier stored pass, with its actual received count.
        restart: Immediately following pass in the same wallet and venue.

    Returns:
        True only if the earlier pass contributes no page or progress.
    """
    if (
        attempt.evidence_status != "ledger_backlog"
        or attempt.received_count != 0
        or attempt.previous_observation_id is not None
        or restart.previous_observation_id is not None
        or not attempt.started_at <= attempt.completed_at <= restart.started_at
        or (attempt.window_start, attempt.window_end) != (restart.window_start, restart.window_end)
    ):
        return False
    try:
        first = _read_payload(attempt.pages_json)
        following = _read_payload(restart.pages_json)
    except _InvalidEvidenceError:
        return False
    return (
        not first.pages
        and not first.has_seen_tokens
        and first.resume_token is None
        and first.next_token is None
        and following.resume_token is None
        and first.scope == following.scope
        and first.logical_start_second == following.logical_start_second
    )


def _posting_time(text: str) -> Decimal | None:
    """Read a bounded decimal lexeme without float conversion."""
    if (
        not isinstance(text, str)
        or len(text) > _MAX_TIME_TEXT_LENGTH
        or not _TIME_PATTERN.fullmatch(text)
    ):
        return None
    return Decimal(text)


def _read_utc_timestamp(value: JsonValue) -> datetime:
    """Decode an explicit UTC ISO-8601 timestamp string and normalize it to UTC."""
    text = _unpadded_text(value, "malformed_pages_json")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise _InvalidEvidenceError("malformed_pages_json") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise _InvalidEvidenceError("malformed_pages_json")
    return parsed.astimezone(UTC)


def _read_page_timestamps(
    page: JsonObject, receipt: NativeWindowReceipt, previous_completed_at: datetime | None
) -> tuple[datetime, datetime]:
    """Validate one page's monotonic UTC clocks inside its receipt envelope."""
    requested_at = _read_utc_timestamp(page["requested_at"])
    completed_at = _read_utc_timestamp(page["completed_at"])
    if (
        requested_at > completed_at
        or requested_at < receipt.started_at
        or completed_at > receipt.completed_at
        or (previous_completed_at is not None and requested_at < previous_completed_at)
    ):
        raise _InvalidEvidenceError("page_clock_order")
    return requested_at, completed_at


def _read_posting(value: JsonValue, receipt: NativeWindowReceipt) -> VenueLedgerEntryRecord:
    """Validate a posting's immutable fields and native ``(start, end]`` window."""
    reason = "malformed_pages_json"
    if not isinstance(value, dict) or value.keys() != _PostingFields.__required_keys__:
        raise _InvalidEvidenceError(reason)
    if not all(isinstance(field, str) for field in value.values()):
        raise _InvalidEvidenceError(reason)
    fields = cast(_PostingFields, value)
    _unpadded_text(fields["venue_ledger_id"], reason)
    stamp = _posting_time(fields["ledger_time_text"])
    if stamp is None:
        raise _InvalidEvidenceError(reason)
    if not Decimal(receipt.window_start) < stamp <= Decimal(receipt.window_end):
        raise _InvalidEvidenceError("entry_outside_window")
    return VenueLedgerEntryRecord(
        wallet_public_id=receipt.wallet_public_id,
        exchange=receipt.exchange,
        mode=receipt.mode,
        observed_at=receipt.started_at,
        observation_id=receipt.observation_id,
        **fields,
    )


def _read_pages(
    receipt: NativeWindowReceipt,
    payload: _NativePayload,
    requested: set[str],
    previous_completed_at: datetime | None,
) -> _ChainPages:
    """Verify page cursor links, UTC page clocks, and raw postings in response order."""
    expected = payload.resume_token
    postings: list[VenueLedgerEntryRecord] = []
    first_requested_at: datetime | None = None
    terminal_requested_at: datetime | None = None
    last_completed_at = previous_completed_at
    for index, page in enumerate(payload.pages):
        if not isinstance(page, dict) or page.keys() != _PAGE_KEYS:
            raise _InvalidEvidenceError("malformed_pages_json")
        cursor = _read_cursor(page["requested_cursor"])
        if cursor != expected or (index > 0 and expected is None):
            raise _InvalidEvidenceError("cursor_chain_break")
        if cursor is not None:
            requested.add(cursor)
        expected = _read_cursor(page["next_cursor"])
        if expected is not None and expected in requested:
            raise _InvalidEvidenceError("cursor_cycle_detected")
        page_requested_at, page_completed_at = _read_page_timestamps(
            page, receipt, last_completed_at
        )
        if first_requested_at is None:
            first_requested_at = page_requested_at
        terminal_requested_at = page_requested_at
        last_completed_at = page_completed_at
        entries = page["entries"]
        if not isinstance(entries, list):
            raise _InvalidEvidenceError("malformed_pages_json")
        postings.extend(_read_posting(entry, receipt) for entry in entries)
    if expected != payload.next_token:
        raise _InvalidEvidenceError("cursor_chain_break")
    assert (
        first_requested_at is not None
        and terminal_requested_at is not None
        and last_completed_at is not None
    )
    return _ChainPages(
        tuple(postings), first_requested_at, terminal_requested_at, last_completed_at
    )


def _linked_receipts(chain: NativeWindowChain) -> list[NativeWindowReceipt]:
    """Follow predecessor IDs to the root and return receipts in request order."""
    if not chain.terminal_observation_id:
        raise _InvalidEvidenceError("missing_terminal_observation")
    by_id = {receipt.observation_id: receipt for receipt in chain.observations}
    if len(by_id) != len(chain.observations):
        raise _InvalidEvidenceError("invalid_observation_chain")
    if chain.terminal_observation_id not in by_id:
        raise _InvalidEvidenceError("missing_terminal_observation")
    current_id: str | None = chain.terminal_observation_id
    visited: set[str] = set()
    linked: list[NativeWindowReceipt] = []
    while current_id is not None:
        if current_id in visited:
            raise _InvalidEvidenceError("observation_chain_cycle")
        receipt = by_id.get(current_id)
        if receipt is None:
            raise _InvalidEvidenceError("missing_previous_observation")
        visited.add(current_id)
        linked.append(receipt)
        current_id = receipt.previous_observation_id
    linked.reverse()
    return linked


def _validate_receipt(
    receipt: NativeWindowReceipt, terminal: NativeWindowReceipt, identity: _WalletIdentity
) -> None:
    """Bind the receipt to the Kraken wallet and the chain's frozen bounds."""
    if (
        receipt.wallet_public_id,
        receipt.exchange,
        receipt.mode,
    ) != identity or receipt.exchange != "kraken":
        raise _InvalidEvidenceError("observation_scope_mismatch")
    bounds = (receipt.window_start, receipt.window_end)
    if (
        type(receipt.window_start) is not int
        or type(receipt.window_end) is not int
        or not 0 <= receipt.window_start <= receipt.window_end
        or bounds != (terminal.window_start, terminal.window_end)
    ):
        raise _InvalidEvidenceError("window_bounds_mismatch")
    if (
        not _aware(receipt.started_at)
        or not _aware(receipt.completed_at)
        or receipt.started_at > receipt.completed_at
    ):
        raise _InvalidEvidenceError("window_bounds_mismatch")


def _check_empty_backlog_receipt(
    receipt: NativeWindowReceipt, payload: _NativePayload, previous_cursor: str | None
) -> None:
    """Allow an empty receipt only for a linked nonterminal ``ledger_backlog`` no-op."""
    if (
        receipt.evidence_status != "ledger_backlog"
        or previous_cursor is None
        or payload.resume_token != previous_cursor
        or payload.next_token != previous_cursor
    ):
        raise _InvalidEvidenceError("malformed_pages_json")


def _chain_postings(
    receipts: list[NativeWindowReceipt], payloads: list[_NativePayload]
) -> _ChainPages:
    """Verify the credential, logical bounds, cursor links, and page clocks across receipts."""
    first = payloads[0]
    if first.resume_token is not None:
        raise _InvalidEvidenceError("incomplete_window_start")
    previous_cursor: str | None = None
    requested: set[str] = set()
    postings: list[VenueLedgerEntryRecord] = []
    first_requested_at: datetime | None = None
    terminal_requested_at: datetime | None = None
    last_completed_at: datetime | None = None
    for index, (receipt, payload) in enumerate(zip(receipts, payloads, strict=True)):
        if payload.scope != first.scope:
            raise _InvalidEvidenceError("credential_scope_mismatch")
        start = payload.logical_start_second
        if (
            start != first.logical_start_second
            or not receipt.window_start < start <= receipt.window_end
        ):
            raise _InvalidEvidenceError("window_bounds_mismatch")
        if index < len(receipts) - 1 and receipt.evidence_status != "ledger_backlog":
            raise _InvalidEvidenceError("nonterminal_evidence_invalid")
        if index > 0 and (previous_cursor is None or payload.resume_token != previous_cursor):
            raise _InvalidEvidenceError("cursor_chain_break")
        if not payload.pages:
            _check_empty_backlog_receipt(receipt, payload, previous_cursor)
            continue
        page_batch = _read_pages(receipt, payload, requested, last_completed_at)
        if first_requested_at is None:
            first_requested_at = page_batch.first_requested_at
        terminal_requested_at = page_batch.terminal_requested_at
        last_completed_at = page_batch.last_completed_at
        postings.extend(page_batch.postings)
        previous_cursor = payload.next_token
    if previous_cursor is not None:
        raise _InvalidEvidenceError("incomplete_terminal_page")
    assert (
        first_requested_at is not None
        and terminal_requested_at is not None
        and last_completed_at is not None
    )
    return _ChainPages(
        tuple(postings), first_requested_at, terminal_requested_at, last_completed_at
    )


def _read_chain(
    chain: NativeWindowChain, identity: _WalletIdentity, expected_scope: NativeLedgerScope | None
) -> _ChainEvidence:
    """Prove one chain from its root through its reconciled terminal."""
    receipts = _linked_receipts(chain)
    terminal = receipts[-1]
    for receipt in receipts:
        _validate_receipt(receipt, terminal, identity)
    if terminal.evidence_status is not None:
        raise _InvalidEvidenceError("terminal_evidence_unreconciled")
    payloads = [_read_payload(receipt.pages_json) for receipt in receipts]
    first = payloads[0]
    if expected_scope is not None and first.scope != expected_scope:
        raise _InvalidEvidenceError("credential_scope_mismatch")
    pages = _chain_postings(receipts, payloads)
    return _ChainEvidence(
        first.scope,
        first.logical_start_second,
        terminal,
        pages.first_requested_at,
        pages.terminal_requested_at,
        pages.postings,
    )


def _signature(row: VenueLedgerEntryRecord) -> _PostingSignature:
    """Compare immutable posting text verbatim across observations."""
    return (
        row.refid,
        row.ledger_time_text,
        row.ledger_type,
        row.subtype,
        row.aclass,
        row.asset,
        row.amount_text,
        row.fee_text,
        row.balance_text,
    )


def _posting_reason(
    conflicts: set[str],
    overlap_mismatches: tuple[str, ...],
    missing_stored: tuple[str, ...],
    flexline: set[str],
    unsupported: set[str],
) -> str | None:
    """Prioritize conflicts, overlap gaps, and missing stored rows over posting types."""
    if conflicts:
        return "source_version_conflict"
    if overlap_mismatches:
        return "window_chain_overlap_mismatch"
    if missing_stored:
        return "stored_posting_missing"
    if flexline:
        return "flexline_posting_unsupported"
    if unsupported:
        return "unsupported_posting"
    return None


def _window_ids(rows: tuple[VenueLedgerEntryRecord, ...], start: Decimal, end: Decimal) -> set[str]:
    """Return posting IDs from one chain whose exact time lies in ``(start, end]``."""
    ids: set[str] = set()
    for row in rows:
        stamp = _posting_time(row.ledger_time_text)
        assert stamp is not None
        if start < stamp <= end:
            ids.add(row.venue_ledger_id)
    return ids


def _chain_overlap_mismatches(windows: list[_ChainEvidence]) -> tuple[str, ...]:
    """Return sorted posting IDs that disagree inside any overlapping wire pair."""
    mismatches: set[str] = set()
    for index, left in enumerate(windows):
        for right in windows[index + 1 :]:
            start = Decimal(max(left.terminal.window_start, right.terminal.window_start))
            end = Decimal(min(left.terminal.window_end, right.terminal.window_end))
            if start < end:
                mismatches.update(
                    _window_ids(left.postings, start, end) ^ _window_ids(right.postings, start, end)
                )
    return tuple(sorted(mismatches))


def _collect_stored(
    stored_entries: Sequence[VenueLedgerEntryRecord],
    proof: NativeWindowProof,
    logical_start: Decimal,
    wire_end: Decimal,
) -> tuple[dict[str, set[_PostingSignature]], tuple[str, ...]]:
    """Index same-scope stored versions and list IDs required in coverage."""
    stored: dict[str, set[_PostingSignature]] = {}
    required: list[str] = []
    for row in stored_entries:
        if (row.wallet_public_id, row.exchange, row.mode) == (
            proof.wallet_public_id,
            proof.exchange,
            proof.mode,
        ):
            stored.setdefault(row.venue_ledger_id, set()).add(_signature(row))
            stamp = _posting_time(row.ledger_time_text)
            if stamp is None or logical_start <= stamp <= wire_end:
                required.append(row.venue_ledger_id)
    return stored, tuple(dict.fromkeys(required))


def _classification_start(proof: NativeWindowProof) -> Decimal:
    """Keep opening history classification separate from full cash replay."""
    assert proof.logical_start_second is not None and proof.wire_end_second is not None
    if proof.witness_since is None:
        return Decimal(proof.logical_start_second)
    if not _aware(proof.witness_since):
        raise _InvalidEvidenceError("invalid_witness_clock")
    start = _decimal_seconds(proof.witness_since - _UNIX_EPOCH)
    if not proof.logical_start_second <= start <= proof.wire_end_second:
        raise _InvalidEvidenceError("witness_history_gap")
    return start


def _is_supported(row: VenueLedgerEntryRecord) -> bool:
    """Tell whether the cash replay can account for a posting of this shape."""
    return (
        (row.ledger_type, row.subtype) in _SUPPORTED_POSTINGS
        or row.is_staking_reward
        or is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass)
    )


def _diagnose_postings(
    proof: NativeWindowProof,
    rows: list[VenueLedgerEntryRecord],
    stored_entries: Sequence[VenueLedgerEntryRecord],
    overlap_mismatches: tuple[str, ...],
) -> NativeWindowProof:
    """Deduplicate by ledger ID, cross-check stored rows, and split overfetch."""
    assert proof.logical_start_second is not None and proof.wire_end_second is not None
    logical_start = Decimal(proof.logical_start_second)
    classify_from = _classification_start(proof)
    wire_end = Decimal(proof.wire_end_second)
    stored, required_ids = _collect_stored(stored_entries, proof, logical_start, wire_end)
    first: dict[str, VenueLedgerEntryRecord] = {}
    versions: dict[str, set[_PostingSignature]] = {}
    covered_ids: set[str] = set()
    overfetch_ids: set[str] = set()
    duplicates: set[str] = set()
    conflicts: set[str] = set()
    flexline: set[str] = set()
    unsupported: set[str] = set()
    for row in rows:
        ledger_id = row.venue_ledger_id
        signature = _signature(row)
        first.setdefault(ledger_id, row)
        observed = versions.setdefault(ledger_id, set())
        if signature in observed:
            duplicates.add(ledger_id)
        observed.add(signature)
        stored_versions = stored.get(ledger_id)
        if len(observed) > 1 or (stored_versions is not None and stored_versions != {signature}):
            conflicts.add(ledger_id)
        stamp = _posting_time(row.ledger_time_text)
        assert stamp is not None
        if stamp < logical_start:
            overfetch_ids.add(ledger_id)
            continue
        covered_ids.add(ledger_id)
        if stamp >= classify_from:
            if row.ledger_type in _FLEXLINE_TYPES:
                flexline.add(ledger_id)
            if not _is_supported(row):
                unsupported.add(ledger_id)
    missing_stored = tuple(ledger_id for ledger_id in required_ids if ledger_id not in first)
    reason = _posting_reason(conflicts, overlap_mismatches, missing_stored, flexline, unsupported)
    return replace(
        proof,
        certified=reason is None,
        reason=reason,
        postings=tuple(row for ledger_id, row in first.items() if ledger_id in covered_ids),
        overfetch_postings=tuple(
            row for ledger_id, row in first.items() if ledger_id in overfetch_ids
        ),
        duplicate_ids=tuple(ledger_id for ledger_id in first if ledger_id in duplicates),
        conflicting_ids=tuple(ledger_id for ledger_id in first if ledger_id in conflicts),
        overlap_mismatch_ids=overlap_mismatches,
        missing_stored_ids=missing_stored,
        flexline_ids=tuple(ledger_id for ledger_id in first if ledger_id in flexline),
        unsupported_ids=tuple(ledger_id for ledger_id in first if ledger_id in unsupported),
    )


def _valid_settle_margin(value: Decimal) -> bool:
    """Require a finite, nonnegative Decimal settle margin."""
    return isinstance(value, Decimal) and value.is_finite() and value >= 0


def _stitch_chains(
    chains: Sequence[NativeWindowChain],
    proof: NativeWindowProof,
    settle_margin_seconds: Decimal,
    expected_scope: NativeLedgerScope | None,
    stored_entries: Sequence[VenueLedgerEntryRecord],
) -> NativeWindowProof:
    """Require settled, overlapping logical coverage through each wire end."""
    identity = (proof.wallet_public_id, proof.exchange, proof.mode)
    scope = expected_scope
    windows: list[_ChainEvidence] = []
    postings: list[VenueLedgerEntryRecord] = []
    for chain in chains:
        current = _read_chain(chain, identity, scope)
        if (
            _decimal_seconds(current.first_requested_at - _UNIX_EPOCH, current.terminal.window_end)
            < settle_margin_seconds
        ):
            raise _InvalidEvidenceError("window_chain_not_settled")
        if windows:
            previous_end = windows[-1].terminal.window_end
            if current.logical_start_second > previous_end:
                raise _InvalidEvidenceError("window_chain_gap")
            if current.terminal.window_end < previous_end:
                raise _InvalidEvidenceError("window_chain_order_invalid")
        scope = current.scope
        windows.append(current)
        postings.extend(current.postings)
    closing = windows[-1]
    terminal = closing.terminal
    covered = replace(
        proof,
        scope=scope,
        wire_start_second=min(window.terminal.window_start for window in windows),
        logical_start_second=windows[0].logical_start_second,
        wire_end_second=terminal.window_end,
        terminal_observation_id=terminal.observation_id,
        first_requested_at=closing.first_requested_at,
        terminal_requested_at=closing.terminal_requested_at,
        chain_terminal_ids=tuple(window.terminal.observation_id for window in windows),
    )
    return _diagnose_postings(covered, postings, stored_entries, _chain_overlap_mismatches(windows))


def certify_native_window(
    chains: Sequence[NativeWindowChain],
    *,
    wallet_public_id: str,
    settle_margin_seconds: Decimal,
    **options: Unpack[_NativeWindowOptions],
) -> NativeWindowProof:
    """Certify settled, ordered, scope-bound Kraken receipt chains and postings.

    Reconciliation callers must pass ``expected_scope`` to bind the chains to
    the loaded credential revision; omitting it only checks agreement across
    the supplied chains.

    Args:
        chains: Ordered native receipt chains whose wire windows overlap.
        wallet_public_id: Expected Kraken wallet UUID.
        settle_margin_seconds: Finite, nonnegative settle margin checked
            against every stitched chain's initial page request clock.
        **options: Optional ``exchange``, ``mode``, ``expected_scope``, and
            ``stored_entries`` cross-check inputs. Use ``witness_since`` only
            for the separately verified, dated loan observation history.

    Returns:
        NativeWindowProof with certification status, refusal reason when
        unprovable, wire bounds, page request clocks, covered postings,
        lower-overfetch postings, and diagnostic ID tuples.
    """
    proof = NativeWindowProof(
        False,
        None,
        wallet_public_id,
        options.get("exchange", "kraken"),
        options.get("mode", "live"),
        witness_since=options.get("witness_since"),
    )
    if not _valid_settle_margin(settle_margin_seconds):
        return replace(proof, reason="invalid_cut_timing")
    if not chains:
        return replace(proof, reason="missing_native_chains")
    try:
        wallet = str(UUID(wallet_public_id))
    except (ValueError, AttributeError):
        return replace(proof, reason="invalid_observation_chain")
    proof = replace(proof, wallet_public_id=wallet)
    try:
        return _stitch_chains(
            chains,
            proof,
            settle_margin_seconds,
            options.get("expected_scope"),
            options.get("stored_entries", ()),
        )
    except _InvalidEvidenceError as exc:
        return replace(proof, reason=str(exc))


def _aware(value: datetime) -> bool:
    """Require a datetime whose timezone supplies a UTC offset."""
    return isinstance(value, datetime) and value.utcoffset() is not None


def _valid_timing(timing: CutTimingInput) -> bool:
    """Screen the typed timing inputs and ordering before doing exact arithmetic."""
    return (
        _aware(timing.last_account_read_completed_at)
        and _aware(timing.balance_started_at)
        and _aware(timing.first_requested_at)
        and _aware(timing.terminal_requested_at)
        and timing.balance_started_at <= timing.last_account_read_completed_at
        and timing.first_requested_at <= timing.terminal_requested_at
        and _valid_settle_margin(timing.settle_margin_seconds)
        and type(timing.wire_start_second) is int
        and type(timing.wire_end_second) is int
        and 0 <= timing.wire_start_second < timing.wire_end_second
        and type(timing.watermark_before) is int
        and type(timing.watermark_after) is int
    )


def _whole_seconds(elapsed: timedelta) -> int:
    """Floor a signed epoch delta without dropping its day component."""
    return elapsed.days * 86_400 + elapsed.seconds


def _decimal_seconds(elapsed: timedelta, origin_second: int = 0) -> Decimal:
    """Convert exact microseconds to seconds independently of Decimal context."""
    whole = _whole_seconds(elapsed) - origin_second
    micros = Decimal(whole * _MICROSECONDS_PER_SECOND + elapsed.microseconds).as_tuple()
    return Decimal((micros.sign, micros.digits, -6))


def covers_quiet_band_start(
    wire_start_second: int, balance_started_at: datetime, settle_margin_seconds: Decimal
) -> bool:
    """Require the quiet band's first instant to be inside the exclusive wire bound.

    Args:
        wire_start_second: Exclusive Kraken wire start.
        balance_started_at: Earliest observation bound to the balance comparison.
        settle_margin_seconds: Exact nonnegative margin before the balance.

    Returns:
        Whether the window can prove the start of the quiet band.
    """
    balance = _decimal_seconds(balance_started_at - _UNIX_EPOCH)
    return Context(prec=_MAX_TIME_TEXT_LENGTH + 18).subtract(
        balance, settle_margin_seconds
    ) > Decimal(wire_start_second)


def check_cut_timing(timing: CutTimingInput) -> str | None:
    """Return the first refusal reason or confirm that the closing cut is safe.

    Both the initial and terminal page requests must satisfy the settle margin
    because ``_valid_timing`` enforces ``first_requested_at <= terminal_requested_at``.
    ``wire_end_second`` is the exact inclusive upper bound of Kraken's native
    ``(start, end]`` wire window, so ``last_account_read_completed_at`` is
    compared at microsecond precision rather than floored to a whole second.

    Args:
        timing: Account-read clocks, native window bounds, initial and terminal
            page request clocks, settle margin, watermarks, and posting times.

    Returns:
        Refusal reason string if the cut is unsafe, or None when the window
        settled and remained quiescent across the required band.
    """
    if not _valid_timing(timing):
        return "invalid_cut_timing"
    if timing.watermark_before != timing.watermark_after:
        return "cut_local_prefix_moved"
    end = timing.wire_end_second
    quiet_end = Decimal(end)
    if quiet_end < _decimal_seconds(timing.last_account_read_completed_at - _UNIX_EPOCH):
        return "cut_window_before_balance"
    first_gap = _decimal_seconds(timing.first_requested_at - _UNIX_EPOCH, end)
    margin = timing.settle_margin_seconds
    if first_gap < margin:
        return "cut_window_not_settled"

    balance = _decimal_seconds(timing.balance_started_at - _UNIX_EPOCH)
    context = Context(prec=_MAX_TIME_TEXT_LENGTH + 18)
    if not covers_quiet_band_start(timing.wire_start_second, timing.balance_started_at, margin):
        return "cut_band_outside_window"
    for text in timing.posting_times_text:
        stamp = _posting_time(text)
        if stamp is None:
            return "invalid_decimal"
        if stamp <= quiet_end and context.subtract(balance, stamp) <= margin:
            return "cut_not_quiescent"
    return None
