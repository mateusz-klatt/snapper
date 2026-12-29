"""Verify one Kraken window or a day of continuous windows ending at the same pass.

Only linked pages prove the Kraken account and key revision. A stored posting
has wallet and venue identity but no credential scope. It can contradict the
pages or corroborate a posting, never fill in a missing page. An overlap may
have been stored by an earlier pass, so compare immutable terms rather than
requiring the original insert to name this observation.
"""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from itertools import groupby
from itertools import pairwise
from typing import TypedDict
from typing import Unpack
from uuid import UUID

from sqlalchemy import Numeric
from sqlalchemy import case
from sqlalchemy import cast
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import true
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowChain
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_native_window import NativeWindowReceipt
from snapper.application.portfolio.margin_native_window import certify_native_window
from snapper.application.portfolio.margin_native_window import superseded_empty_ledger_attempt
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PAGE_SIZE
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second

_MAX_RECEIPTS = 32
_MAX_RECEIPT_CHARS = 1_048_576
_MAX_HISTORY_RECEIPTS = 512
_MAX_HISTORY_CHARS = 8_388_608
_MAX_POSTINGS = _MAX_RECEIPTS * 2 * KRAKEN_LEDGER_PAGE_SIZE
_DECIMAL_TIME = r"^-?[0-9]+([.][0-9]+)?$"


class _ProofOptions(TypedDict, total=False):
    """Optional history boundary and publication lock."""

    since: datetime | None
    cash_since: datetime | None
    pin: bool


class _ReceiptError(ValueError):
    """Report a refusal without exposing account identifiers."""


def _receipt(row: VenueLedgerWindowObservation) -> NativeWindowReceipt:
    """Keep immutable scope, clocks, predecessor and exact page evidence."""
    return NativeWindowReceipt(
        observation_id=row.observation_id,
        wallet_public_id=row.wallet_public_id,
        exchange=row.exchange,
        mode=row.mode,
        window_start=row.window_start,
        window_end=row.window_end,
        previous_observation_id=row.previous_observation_id,
        evidence_status=row.evidence_status,
        started_at=row.started_at,
        completed_at=row.completed_at,
        pages_json=row.pages_json,
        received_count=(
            row.received_count
            if (row.first_offset, row.next_offset, row.reported_count) == (0, 0, None)
            else None
        ),
    )


def _check_terminal(terminal: NativeWindowReceipt, receipt: MarginLedgerPass) -> None:
    """Bind the final stored receipt to the exact pass returned by the observer."""
    if (
        terminal.observation_id != receipt.observation_id
        or terminal.started_at != receipt.pass_started_at
        or terminal.completed_at != receipt.observed_at
        or terminal.window_end != receipt.window_end_second
        or terminal.evidence_status != receipt.evidence_status
    ):
        raise _ReceiptError("terminal_receipt_mismatch")


async def _load_chain(
    session: AsyncSession, wallet: str, receipt: MarginLedgerPass
) -> NativeWindowChain:
    """Follow only the terminal's own predecessors within the live wallet."""
    linked: dict[str, NativeWindowReceipt] = {}
    current: str | None = receipt.observation_id
    observation = VenueLedgerWindowObservation
    while current is not None:
        if current in linked:
            raise _ReceiptError("observation_chain_cycle")
        if len(linked) >= _MAX_RECEIPTS:
            raise _ReceiptError("observation_chain_too_long")
        row = await session.scalar(
            select(observation)
            .where(
                observation.observation_id == current,
                observation.wallet_public_id == wallet,
                observation.exchange == "kraken",
                observation.mode == "live",
                func.length(observation.pages_json) <= _MAX_RECEIPT_CHARS,
            )
            .execution_options(populate_existing=True)
        )
        if row is None:
            raise _ReceiptError(
                "missing_previous_observation" if linked else "missing_terminal_observation"
            )
        linked[current] = _receipt(row)
        current = row.previous_observation_id
    _check_terminal(linked[receipt.observation_id], receipt)
    return NativeWindowChain(tuple(linked.values()), receipt.observation_id)


def _history_start(since: datetime, end: int) -> int:
    """Select the first inclusive wire end capable of covering the witness time."""
    if since.utcoffset() is None:
        raise _ReceiptError("invalid_witness_clock")
    instant = datetime.fromtimestamp(end, UTC)
    if not timedelta(0) <= instant - since <= timedelta(days=1):
        raise _ReceiptError("witness_outside_window")
    return ledger_unix_second(since) + int(bool(since.microsecond))


def _started_chain(group: tuple[NativeWindowReceipt, ...]) -> tuple[NativeWindowReceipt, ...]:
    """Use a fresh root only after a leading run with no pages or progress."""
    if len(group) > _MAX_RECEIPTS:
        raise _ReceiptError("observation_chain_too_long")
    offset = 0
    while offset + 1 < len(group) and superseded_empty_ledger_attempt(
        group[offset], group[offset + 1]
    ):
        offset += 1
    return group[offset:]


def _history_chains(
    rows: tuple[NativeWindowReceipt, ...], receipt: MarginLedgerPass
) -> tuple[NativeWindowChain, ...]:
    """Require one unambiguous linked sequence for every frozen window.

    Only continuations link to their predecessors in storage. Separate
    complete windows must overlap, as checked by certify_native_window.
    Count every attempt and check chronology before skipping any empty prefix.
    A fresh root must prove the whole interval independently of that prefix.
    """
    if not rows:
        raise _ReceiptError("missing_terminal_observation")
    for earlier, later in pairwise(rows):
        if earlier.completed_at > later.started_at or earlier.started_at >= later.started_at:
            raise _ReceiptError("window_chain_order_invalid")
    chains: list[NativeWindowChain] = []
    for _, group in groupby(rows, key=lambda row: row.window_end):
        linked = _started_chain(tuple(group))
        predecessor = None
        for row in linked:
            if row.previous_observation_id != predecessor:
                raise _ReceiptError("ambiguous_window_history")
            predecessor = row.observation_id
        chains.append(NativeWindowChain(linked, linked[-1].observation_id))
    _check_terminal(rows[-1], receipt)
    return tuple(chains)


async def _load_history(
    session: AsyncSession, wallet: str, receipt: MarginLedgerPass, since: datetime
) -> tuple[NativeWindowChain, ...]:
    """Limit both the count and total size before reading immutable page text."""
    observation = VenueLedgerWindowObservation
    start = _history_start(since, receipt.window_end_second)
    query = select(observation).where(
        observation.wallet_public_id == wallet,
        observation.exchange == "kraken",
        observation.mode == "live",
        observation.window_end.between(start, receipt.window_end_second),
    )
    sizes = (
        await session.scalars(
            query.with_only_columns(func.length(observation.pages_json)).limit(
                _MAX_HISTORY_RECEIPTS + 1
            )
        )
    ).all()
    if (
        len(sizes) > _MAX_HISTORY_RECEIPTS
        or max(sizes, default=0) > _MAX_RECEIPT_CHARS
        or sum(sizes) > _MAX_HISTORY_CHARS
    ):
        raise _ReceiptError("receipt_history_limit_exceeded")
    rows = await session.scalars(
        query.order_by(observation.window_end, observation.started_at, observation.completed_at)
        .limit(_MAX_HISTORY_RECEIPTS + 1)
        .execution_options(populate_existing=True)
    )
    history = tuple(_receipt(row) for row in rows)
    if len(history) != len(sizes):
        raise _ReceiptError("ledger_history_changed")
    return _history_chains(history, receipt)


async def _current(
    session: AsyncSession, proof: NativeWindowProof, receipt: MarginLedgerPass, *, pin: bool
) -> bool:
    """Check the current pass and rule out contradictory terminal counts.

    The terminal counts only postings from its own pass. Earlier pages can
    contain duplicates first observed on a preceding pass of the same window.
    """
    cursor = VenueLedgerCursor
    terminal = VenueLedgerWindowObservation
    first_seen = sum(row.observation_id == receipt.observation_id for row in proof.postings)
    statement = (
        select(cursor.id)
        .join(terminal, terminal.observation_id == cursor.observation_id)
        .where(
            cursor.wallet_public_id == proof.wallet_public_id,
            cursor.exchange == "kraken",
            cursor.mode == "live",
            cursor.observation_id == receipt.observation_id,
            cursor.cursor_second == receipt.window_end_second,
            cursor.evidence_status.is_(None),
            cursor.pass_started_at == receipt.pass_started_at,
            cursor.observed_at == receipt.observed_at,
            cursor.ingested_count == terminal.received_count,
            cursor.ingested_count.between(first_seen, len(proof.postings)),
        )
    )
    if pin:
        statement = statement.with_for_update(of=cursor)
    return await session.scalar(statement) is not None


def _posting(row: VenueLedgerEntry) -> VenueLedgerEntryRecord:
    """Preserve each stored decimal lexeme and its original insertion identity."""
    return VenueLedgerEntryRecord(
        wallet_public_id=row.wallet_public_id,
        exchange=row.exchange,
        mode=row.mode,
        venue_ledger_id=row.venue_ledger_id,
        refid=row.refid,
        ledger_time_text=row.ledger_time_text,
        ledger_type=row.ledger_type,
        subtype=row.subtype,
        aclass=row.aclass,
        asset=row.asset,
        amount_text=row.amount_text,
        fee_text=row.fee_text,
        balance_text=row.balance_text,
        observed_at=row.observed_at,
        observation_id=row.observation_id,
    )


async def _stored_postings(
    session: AsyncSession, proof: NativeWindowProof
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Bound the candidates, leaving exact text comparisons to the certifier.

    Include malformed times so they cannot silently disappear, plus all
    observed IDs so a changed timestamp outside the window still conflicts.
    SQLite can round adjacent decimals onto an inclusive edge. The certifier
    checks membership again using the original text and Decimal.
    """
    assert proof.wire_start_second is not None and proof.wire_end_second is not None
    ids = tuple(row.venue_ledger_id for row in proof.postings + proof.overfetch_postings)
    if len(ids) > _MAX_POSTINGS:
        raise _ReceiptError("receipt_posting_limit_exceeded")
    entry = VenueLedgerEntry
    stamp = entry.ledger_time_text
    in_window = case(
        (
            stamp.regexp_match(_DECIMAL_TIME),
            cast(stamp, Numeric()).between(proof.wire_start_second, proof.wire_end_second),
        ),
        else_=true(),
    )
    candidates = await session.scalars(
        select(entry)
        .where(
            entry.wallet_public_id == proof.wallet_public_id,
            entry.exchange == "kraken",
            entry.mode == "live",
            or_(entry.venue_ledger_id.in_(ids), in_window),
        )
        .order_by(entry.id)
        .limit(_MAX_POSTINGS + 1)
        .execution_options(populate_existing=True)
    )
    rows = candidates.all()
    if len(rows) > _MAX_POSTINGS:
        raise _ReceiptError("stored_posting_limit_exceeded")
    return tuple(_posting(row) for row in rows)


def _check_overfetch(
    proof: NativeWindowProof, stored: tuple[VenueLedgerEntryRecord, ...]
) -> NativeWindowProof:
    """Reject missing local evidence in the extra second used to establish quietness.

    The native certifier has already rejected malformed stored times and
    conflicting versions. Extra page entries need no insert, but an existing
    posting strictly inside the overfetch must be on the page.
    """
    assert proof.wire_start_second is not None and proof.logical_start_second is not None
    seen = {row.venue_ledger_id for row in proof.overfetch_postings}
    missing = tuple(
        row.venue_ledger_id
        for row in stored
        if proof.wire_start_second < Decimal(row.ledger_time_text) < proof.logical_start_second
        and row.venue_ledger_id not in seen
    )
    if missing:
        return replace(
            proof, certified=False, reason="stored_posting_missing", missing_stored_ids=missing
        )
    return proof


async def _cross_check(
    session: AsyncSession,
    chains: tuple[NativeWindowChain, ...],
    proof: NativeWindowProof,
    settle_margin_seconds: Decimal,
) -> NativeWindowProof:
    """Require both directions of membership for the logical interval."""
    stored = await _stored_postings(session, proof)
    checked = certify_native_window(
        chains,
        wallet_public_id=proof.wallet_public_id,
        expected_scope=proof.scope,
        settle_margin_seconds=settle_margin_seconds,
        stored_entries=stored,
        witness_since=proof.witness_since,
    )
    if not checked.certified:
        return checked
    present = {row.venue_ledger_id for row in stored}
    missing = tuple(
        row.venue_ledger_id for row in checked.postings if row.venue_ledger_id not in present
    )
    if missing:
        return replace(
            checked,
            certified=False,
            reason="receipt_posting_not_stored",
            missing_stored_ids=missing,
        )
    return _check_overfetch(checked, stored)


async def load_margin_receipt_proof(
    session: AsyncSession,
    wallet_public_id: str,
    receipt: MarginLedgerPass,
    *,
    settle_margin_seconds: Decimal,
    **options: Unpack[_ProofOptions],
) -> NativeWindowProof:
    """Check a closing window, dated loan history, or ordinary Spot cash history.

    A real terminal page with no entries can prove a quiet interval. Missing
    receipts, a stale cursor or an empty local result for a nonempty covered
    interval cannot. A publishing caller holding the wallet fences must request
    the cursor pin in the same transaction that writes the verdict.

    Args:
        session: Open session for the caller's transaction.
        wallet_public_id: Expected wallet UUID.
        receipt: Exact reference returned by the observer.
        settle_margin_seconds: Required delay between the end and the first read.
        **options: Set since to the earlier verified witness time, or cash_since
            to the opening cutoff for ordinary cash replay. Both histories are
            bounded to 24 hours. Omit both for a single quiet-band window. Set
            pin to lock the exact PostgreSQL cursor through the caller's commit.

    Returns:
        The validated native proof or a refusal with a stable reason.
    """
    try:
        wallet = str(UUID(wallet_public_id))
        terminal = str(UUID(receipt.observation_id))
    except (ValueError, AttributeError):
        return NativeWindowProof(
            False, "invalid_observation_chain", wallet_public_id, "kraken", "live"
        )
    if (
        terminal != receipt.observation_id
        or receipt.scope.credential_timestamp.utcoffset() is None
        or type(receipt.window_end_second) is not int
    ):
        return NativeWindowProof(False, "invalid_observation_chain", wallet, "kraken", "live")
    scope = NativeLedgerScope(
        receipt.scope.account_id,
        receipt.scope.credential_public_id,
        receipt.scope.credential_timestamp.isoformat(),
    )
    since = options.get("since")
    cash_since = options.get("cash_since")
    if since is not None and cash_since is not None:
        return NativeWindowProof(False, "ambiguous_native_history_start", wallet, "kraken", "live")
    history_start = since or cash_since
    try:
        chains = (
            (await _load_chain(session, wallet, receipt),)
            if history_start is None
            else await _load_history(session, wallet, receipt, history_start)
        )
        proof = certify_native_window(
            chains,
            wallet_public_id=wallet,
            expected_scope=scope,
            settle_margin_seconds=settle_margin_seconds,
            witness_since=since,
        )
        if not proof.certified:
            return proof
        if cash_since is not None and (
            proof.logical_start_second is None
            or proof.logical_start_second > ledger_unix_second(cash_since)
        ):
            raise _ReceiptError("cash_history_gap")
        checked = await _cross_check(session, chains, proof, settle_margin_seconds)
        if not await _current(session, checked, receipt, pin=options.get("pin", False)):
            raise _ReceiptError("stale_ledger_receipt")
        return checked
    except _ReceiptError as exc:
        return NativeWindowProof(False, str(exc), wallet, "kraken", "live")
