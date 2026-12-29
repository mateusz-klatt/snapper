"""Pure read-only Walutomat history and open-order scan evaluator for #1146.

Evaluates one bracketed read of a Walutomat account's descending history back
to ``2026-07-19T00:00:00Z`` (combining inclusive ``dateFrom`` coverage with an
unfiltered contiguous balance-chain walk), its open orders, its native
per-currency balances, its loaded credential revision, and one atomic
``SpotOwnedOrderPopulation`` database snapshot. This module performs no I/O,
holds no clock, and mutates no input.

Every statement carried by a clean report names its exact source and is scoped
strictly to the inspected wallet, credential revision, and window through
``valid_through_item_id``. The 4/4 filled-order control proves ``submitId``
echo on ``MARKET_FX`` rows only; balance completeness rests separately on the
unfiltered per-currency ``balanceAfter`` chain and whole-account balance reads.
"""

import hashlib
import json
from collections import Counter
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal

from snapper.application.portfolio.spot_anchor_ownership import is_venue_order_id
from snapper.application.portfolio.spot_anchor_ownership import never_submitted_document
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.repository_types import SpotNeverSubmittedCandidate
from snapper.data.repository_types import SpotOwnedOrderPopulation
from snapper.data.repository_types import SpotOwnedSubmitCommandRow
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryItem

WALUTOMAT_SCAN_SCHEMA: Final = "snapper.walutomat_venue_scan.v1"
"""Schema identifier bound into every canonical Walutomat scan digest."""

WALUTOMAT_SCAN_SINCE: Final = datetime(2026, 7, 19, 0, 0, 0, tzinfo=UTC)
"""Inclusive UTC lower bound covering every live Walutomat trade command."""

WALUTOMAT_CLEAN_VERDICT: Final = "these_orders_had_no_effect_on_the_balance"
"""Honest clean-scan statement scoped to this wallet, key revision, and tip."""

WALUTOMAT_REFUSED_VERDICT: Final = "refused"
"""Verdict emitted whenever any coverage, control, payload, or ownership check refuses."""

WALUTOMAT_STATEMENT_SOURCES: Final[dict[str, str]] = {
    "active_orders_completeness": "documentation_and_proof_for_this_wallet_and_instant",
    "history_contiguity_and_balance_chain": (
        "proof_for_this_wallet_and_window_through_end_item_id"
    ),
    "order_id_presence_in_window": "proof_for_this_wallet_and_window_through_end_item_id",
    "refused_orders_balance_effect": (
        "proof_for_this_wallet_key_and_window_through_end_item_id:"
        "these_orders_had_no_effect_on_the_balance"
    ),
    "submit_id_echo_control": (
        "observation_for_this_wallet_and_window:settled_owned_market_fx_rows_echo_submit_id_only"
    ),
}
"""Explicit provenance for each claim resting on the scan."""

type WalutomatScanVerdict = Literal["these_orders_had_no_effect_on_the_balance", "refused"]

type WalutomatScanRefusal = Literal[
    "active_orders_incomplete",
    "api_attributed_unknown_order_id",
    "blocked_order_id_on_venue",
    "commission_missing_order_id",
    "commission_unknown_order_id",
    "control_submit_id_echo_unproven",
    "correcting_entry_present",
    "credential_revision_unavailable",
    "foreign_or_unknown_submit_id_on_venue",
    "history_balance_chain_mismatch",
    "history_gap_or_incomplete",
    "malformed_venue_payload",
    "market_fx_missing_order_id",
    "non_trade_row_carries_order_id",
    "open_orders_present",
    "order_lineage_incomplete",
    "pinned_end_behind_history_tip",
    "refused_command_newer_than_history_tip",
    "refused_or_unsettled_submit_id_on_venue",
    "unexplained_command_present",
    "unknown_active_order_id",
    "unsettled_command_missing_submit_id",
    "unsupported_operation_type",
    "venue_balances_unavailable",
    "venue_history_advanced",
]

_MARKET_FX: Final = "MARKET_FX"
_COMMISSION: Final = "COMMISSION"
_EXTERNAL_NON_ORDER_OPERATIONS: Final[frozenset[str]] = frozenset(
    {"PAYIN", "PAYOUT", "TRANSFER", "DIRECT_FX"}
)
_SETTLED_COMMAND_STATUSES: Final[frozenset[str]] = frozenset(
    {
        TradeCommandStatusEnum.FILLED.value,
        TradeCommandStatusEnum.CANCELLED.value,
        TradeCommandStatusEnum.EXPIRED.value,
        TradeCommandStatusEnum.REJECTED.value,
        TradeCommandStatusEnum.FAILED.value,
    }
)
_ZERO: Final = Decimal(0)
_INCOMPLETE_READ_REFUSALS: Final[frozenset[WalutomatScanRefusal]] = frozenset(
    {
        "active_orders_incomplete",
        "credential_revision_unavailable",
        "history_gap_or_incomplete",
        "malformed_venue_payload",
        "pinned_end_behind_history_tip",
        "venue_balances_unavailable",
        "venue_history_advanced",
    }
)


@dataclass(frozen=True)
class WalutomatActiveOrderEntry:
    """Validated subset of one active Walutomat order returned during a scan."""

    order_id: str
    submit_id: str | None
    submit_ts: datetime


@dataclass(frozen=True)
class WalutomatTimestampedHistoryItem:
    """One faithful Walutomat history item paired with its UTC timestamp."""

    item: VenueAccountHistoryItem
    occurred_at: datetime


@dataclass(frozen=True)
class WalutomatHistoryWindowRead:
    """Descending Walutomat account-history read covering ``[since .. end_item_id]``.

    ``rows`` holds the in-window rows (``item_id <= end_item_id`` and
    ``occurred_at >= since``) in strictly descending ``item_id`` order.
    ``newer_rows`` holds rows strictly above ``end_item_id`` when the account
    advanced past a pinned ``end_item_id``. ``pre_since_rows`` holds trailing
    unfiltered rows with ``occurred_at < since`` bridging the balance chain.
    ``date_from_complete`` records whether an independent ``dateFrom=since``
    query exhausted cleanly and matched the exact ``rows`` item-ID set.
    """

    rows: tuple[WalutomatTimestampedHistoryItem, ...]
    newer_rows: tuple[WalutomatTimestampedHistoryItem, ...]
    pre_since_rows: tuple[WalutomatTimestampedHistoryItem, ...]
    end_item_id: int | None
    end_item_found: bool
    reached_before_since: bool
    reached_genesis: bool
    pages_read: int
    date_from_complete: bool = True


@dataclass(frozen=True)
class WalutomatVenueScanInput:
    """All pure evidence required to evaluate one Walutomat opening history scan."""

    wallet_public_id: str
    credential_public_id: str | None
    mode: str
    population: SpotOwnedOrderPopulation
    tip_before_item_id: int | None
    tip_after_item_id: int | None
    venue_balances: Mapping[str, Decimal] | None
    active_orders: tuple[WalutomatActiveOrderEntry, ...] | None
    history: WalutomatHistoryWindowRead | None
    since: datetime = WALUTOMAT_SCAN_SINCE
    credential_revision_timestamp: datetime | None = None
    credential_type: str | None = None


@dataclass(frozen=True)
class _CommandClassification:
    """Partition of in-scope submit commands into settled, pre-venue, and scan targets."""

    settled_by_order_id: Mapping[str, tuple[SpotOwnedSubmitCommandRow, ...]]
    expected_order_by_submit_id: Mapping[str, str]
    unsettled_submit_ids: frozenset[str]
    pre_venue_failed_count: int
    scan_required_commands: tuple[SpotOwnedSubmitCommandRow, ...]
    refusals: frozenset[WalutomatScanRefusal]


@dataclass(frozen=True)
class _RowInspection:
    """Aggregated findings across scanned history rows and active orders."""

    calibrated_owned_order_count: int
    external_market_fx_row_count: int
    external_rows_with_submit_id_count: int
    refusals: frozenset[WalutomatScanRefusal]


@dataclass(frozen=True)
class _DigestContext:
    """Derived balance and inspection values bound into the canonical scan digest."""

    verdict: WalutomatScanVerdict
    refusals: tuple[WalutomatScanRefusal, ...]
    boundary_before_since_item_id: int | None
    target_balances_at_end: Mapping[str, Decimal] | None
    inspection: _RowInspection


@dataclass(frozen=True)
class WalutomatVenueScanReport:
    """Deterministic outcome and content-addressed digest of one Walutomat scan."""

    verdict: WalutomatScanVerdict
    refusals: tuple[WalutomatScanRefusal, ...]
    reads_complete: bool
    is_current_tip: bool
    valid_through_item_id: int | None
    scan_digest: str
    since: datetime
    end_item_id: int | None
    boundary_before_since_item_id: int | None
    reached_before_since: bool
    reached_genesis: bool
    history_pages_read: int
    in_window_row_count: int
    active_order_count: int
    owned_order_count: int
    calibrated_owned_order_count: int
    pre_venue_failed_command_count: int
    scanned_refused_command_count: int
    external_market_fx_row_count: int
    external_rows_with_submit_id_count: int
    website_or_external_trades_carry_submit_id: bool
    statement_sources: Mapping[str, str]

    def to_public_log_summary(self) -> JsonObject:
        """Render non-secret scan counts, bounds, sources, verdict, and digest.

        Returns:
            JSON-serializable summary containing no private identifiers or balances.
        """
        return {
            "schema": WALUTOMAT_SCAN_SCHEMA,
            "verdict": self.verdict,
            "reads_complete": self.reads_complete,
            "is_current_tip": self.is_current_tip,
            "valid_through_item_id": self.valid_through_item_id,
            "refusals": list[JsonValue](self.refusals),
            "scan_digest": self.scan_digest,
            "since": self.since.isoformat(),
            "end_item_id": self.end_item_id,
            "boundary_before_since_item_id": self.boundary_before_since_item_id,
            "reached_before_since": self.reached_before_since,
            "reached_genesis": self.reached_genesis,
            "history_pages_read": self.history_pages_read,
            "in_window_row_count": self.in_window_row_count,
            "active_order_count": self.active_order_count,
            "owned_order_count": self.owned_order_count,
            "calibrated_owned_order_count": self.calibrated_owned_order_count,
            "pre_venue_failed_command_count": self.pre_venue_failed_command_count,
            "scanned_refused_command_count": self.scanned_refused_command_count,
            "external_market_fx_row_count": self.external_market_fx_row_count,
            "external_rows_with_submit_id_count": self.external_rows_with_submit_id_count,
            "website_or_external_trades_carry_submit_id": (
                self.website_or_external_trades_carry_submit_id
            ),
            "statement_sources": dict[str, JsonValue](self.statement_sources),
        }


@dataclass(frozen=True)
class WalutomatVerifiedVenueScanReport:
    """Two-pass Walutomat scan outcome verifying digest equality at one ``end_item_id``."""

    first: WalutomatVenueScanReport
    second: WalutomatVenueScanReport
    repeat_digest_matched: bool
    both_passes_complete: bool
    verified_clean: bool

    def to_public_log_summary(self) -> JsonObject:
        """Render the two-pass digest verification and first-pass non-secret summary.

        Returns:
            JSON-serializable summary comparing both runs and embedding the first scan.
        """
        return {
            "repeat_digest_matched": self.repeat_digest_matched,
            "both_passes_complete": self.both_passes_complete,
            "verified_clean": self.verified_clean,
            "first_scan_digest": self.first.scan_digest,
            "second_scan_digest": self.second.scan_digest,
            "first_scan": self.first.to_public_log_summary(),
            "second_refusals": list[JsonValue](self.second.refusals),
        }


def _canonical_decimal(value: Decimal) -> str:
    """Format a finite Decimal deterministically without signed-zero ambiguity."""
    normalized = _ZERO if value == _ZERO else value.normalize()
    return format(normalized, "f")


def _is_canonical_currency(code: str) -> bool:
    """Return whether ``code`` is a non-blank uppercase ASCII currency symbol."""
    return bool(code) and code.isascii() and code == code.strip().upper() and code.isalpha()


def _payload_is_well_formed(scan_input: WalutomatVenueScanInput) -> bool:
    """Validate identity, timestamp, currency, and finite-Decimal invariants."""
    if (
        not is_venue_order_id(scan_input.wallet_public_id)
        or not is_venue_order_id(scan_input.mode)
        or scan_input.since.tzinfo is None
    ):
        return False
    if scan_input.venue_balances is not None and any(
        not _is_canonical_currency(currency) or not amount.is_finite()
        for currency, amount in scan_input.venue_balances.items()
    ):
        return False
    if scan_input.active_orders is not None:
        order_ids = [order.order_id for order in scan_input.active_orders]
        if len(set(order_ids)) != len(order_ids) or any(
            not is_venue_order_id(order.order_id) or order.submit_ts.tzinfo is None
            for order in scan_input.active_orders
        ):
            return False
    history = scan_input.history
    if history is None:
        return True
    all_rows = (*history.newer_rows, *history.rows, *history.pre_since_rows)
    return all(
        entry.occurred_at.tzinfo is not None
        and entry.item.item_id > 0
        and _is_canonical_currency(entry.item.currency)
        and is_venue_order_id(entry.item.operation_type)
        and entry.item.operation_amount.is_finite()
        and entry.item.balance_after.is_finite()
        for entry in all_rows
    )


def _is_settled_command(
    command: SpotOwnedSubmitCommandRow,
    owned_order_ids: frozenset[str],
    carriers: Mapping[str | None, int],
) -> bool:
    """Return whether one command settles uniquely into ``owned_order_ids``."""
    venue_order_id = command["exchange_order_id"]
    return (
        command["status"] in _SETTLED_COMMAND_STATUSES
        and is_venue_order_id(venue_order_id)
        and venue_order_id in owned_order_ids
        and carriers[venue_order_id] == 1
    )


def _is_pre_venue_failed_command(command: SpotOwnedSubmitCommandRow) -> bool:
    """Return whether the database snapshot alone proves the command never left Snapper."""
    return (
        command["status"] == TradeCommandStatusEnum.FAILED.value
        and never_submitted_document(command) is not None
    )


def _build_expected_submit_pairing(
    settled_by_order: Mapping[str, Sequence[SpotOwnedSubmitCommandRow]],
) -> tuple[dict[str, str], bool]:
    """Map each unique settled ``submitId`` to its exact owned ``orderId``."""
    expected: dict[str, str] = {}
    ambiguous: set[str] = set()
    conflict = False
    for order_id, commands in sorted(settled_by_order.items()):
        if len(commands) != 1:
            conflict = True
            continue
        submit_id = commands[0]["client_order_id"]
        if not is_venue_order_id(submit_id):
            conflict = True
            continue
        existing = expected.get(submit_id)
        if submit_id in ambiguous or (existing is not None and existing != order_id):
            expected.pop(submit_id, None)
            ambiguous.add(submit_id)
            conflict = True
            continue
        expected[submit_id] = order_id
    return expected, conflict


def _classify_population(population: SpotOwnedOrderPopulation) -> _CommandClassification:
    """Classify local Order lineage and in-scope commands from one snapshot."""
    refusals: set[WalutomatScanRefusal] = set()
    resolved = population["resolved_orders"]
    carriers = Counter(order["exchange_order_id"] for order in resolved)
    if (
        population["unresolved_lineage"]
        or population["other_exchange_unidentified_orders"]
        or population["retired_command_public_ids"]
        or any(not is_venue_order_id(order["exchange_order_id"]) for order in resolved)
        or any(count != 1 for count in carriers.values())
    ):
        refusals.add("order_lineage_incomplete")
    owned_order_ids = population["owned_order_ids"]
    settled_by_order: dict[str, list[SpotOwnedSubmitCommandRow]] = {}
    unsettled_submit_ids: set[str] = set()
    pre_venue_failed_count = 0
    scan_required: list[SpotOwnedSubmitCommandRow] = []
    for command in population["commands"]:
        if _is_settled_command(command, owned_order_ids, carriers):
            order_id = str(command["exchange_order_id"])
            settled_by_order.setdefault(order_id, []).append(command)
            continue
        for candidate_id in (command["client_order_id"], command["venue_client_id"]):
            if is_venue_order_id(candidate_id):
                unsettled_submit_ids.add(candidate_id)
        if _is_pre_venue_failed_command(command):
            pre_venue_failed_count += 1
            continue
        scan_required.append(command)
        if not is_venue_order_id(command["client_order_id"]):
            refusals.add("unsettled_command_missing_submit_id")
        if never_submitted_document(command) is None:
            refusals.add("unexplained_command_present")
    expected_order_by_submit_id, pairing_conflict = _build_expected_submit_pairing(settled_by_order)
    if pairing_conflict:
        refusals.add("control_submit_id_echo_unproven")
    return _CommandClassification(
        settled_by_order_id={key: tuple(rows) for key, rows in settled_by_order.items()},
        expected_order_by_submit_id=expected_order_by_submit_id,
        unsettled_submit_ids=frozenset(unsettled_submit_ids),
        pre_venue_failed_count=pre_venue_failed_count,
        scan_required_commands=tuple(scan_required),
        refusals=frozenset(refusals),
    )


def _candidate_timestamps(candidate: SpotNeverSubmittedCandidate) -> tuple[datetime, datetime]:
    """Return the earliest and latest UTC timestamps recorded on one candidate."""
    audit = candidate["audit"]
    instants = [audit["created_at"].astimezone(UTC)]
    if audit["dispatched_at"] is not None:
        instants.append(audit["dispatched_at"].astimezone(UTC))
    if audit["terminal_at"] is not None:
        instants.append(audit["terminal_at"].astimezone(UTC))
    for event in candidate["venue_events"]:
        instants.append(event["received_at"].astimezone(UTC))
    return min(instants), max(instants)


def _check_refused_command_ages(
    scan_required_commands: Sequence[SpotOwnedSubmitCommandRow],
    history: WalutomatHistoryWindowRead,
    since_utc: datetime,
) -> set[WalutomatScanRefusal]:
    """Check that every venue-refused command falls inside the scanned history window."""
    refusals: set[WalutomatScanRefusal] = set()
    if not scan_required_commands:
        return refusals
    if not history.rows:
        refusals.add("refused_command_newer_than_history_tip")
        return refusals
    newest_row_ts = max(entry.occurred_at.astimezone(UTC) for entry in history.rows)
    for command in scan_required_commands:
        candidate = command["candidate"]
        if candidate is None:
            continue
        earliest_ts, latest_ts = _candidate_timestamps(candidate)
        if earliest_ts < since_utc and not history.reached_genesis:
            refusals.add("history_gap_or_incomplete")
        if latest_ts > newest_row_ts:
            refusals.add("refused_command_newer_than_history_tip")
    return refusals


def _history_structure_valid(
    history: WalutomatHistoryWindowRead,
    tip_after_item_id: int | None,
    since_utc: datetime,
) -> bool:
    """Return whether the history segments form a complete contiguous descending prefix."""
    if (
        not history.date_from_complete
        or not history.end_item_found
        or not (history.reached_before_since or history.reached_genesis)
    ):
        return False
    all_rows = (*history.newer_rows, *history.rows, *history.pre_since_rows)
    if tip_after_item_id is None:
        return len(all_rows) == 0 and history.end_item_id is None
    if not all_rows or all_rows[0].item.item_id != tip_after_item_id:
        return False
    if any(
        all_rows[index].item.item_id <= all_rows[index + 1].item.item_id
        for index in range(len(all_rows) - 1)
    ):
        return False
    end_id = history.end_item_id
    if end_id is None:
        return False
    return (
        all(row.item.item_id > end_id for row in history.newer_rows)
        and all(
            row.item.item_id <= end_id and row.occurred_at.astimezone(UTC) >= since_utc
            for row in history.rows
        )
        and all(
            row.item.item_id <= end_id and row.occurred_at.astimezone(UTC) < since_utc
            for row in history.pre_since_rows
        )
    )


def _step_balances_backwards(
    rows: Sequence[WalutomatTimestampedHistoryItem],
    starting_balances: Mapping[str, Decimal],
) -> tuple[dict[str, Decimal], bool]:
    """Fold ``rows`` backwards in exact Decimal and report whether every link matched."""
    running = dict(starting_balances)
    for entry in rows:
        item = entry.item
        if not item.operation_amount.is_finite() or not item.balance_after.is_finite():
            return running, False
        target = running.get(item.currency, _ZERO)
        if item.balance_after != target:
            return running, False
        prior = item.balance_after - item.operation_amount
        if not prior.is_finite():
            return running, False
        running[item.currency] = prior
    return running, True


def _derive_target_balances_and_verify_chain(
    history: WalutomatHistoryWindowRead,
    venue_balances: Mapping[str, Decimal],
) -> tuple[dict[str, Decimal] | None, bool]:
    """Derive whole-account balances at ``end_item_id`` and verify the entire chain."""
    target_at_end, newer_ok = _step_balances_backwards(history.newer_rows, venue_balances)
    if not newer_ok:
        return None, False
    seed_balances, window_ok = _step_balances_backwards(
        (*history.rows, *history.pre_since_rows),
        target_at_end,
    )
    if not window_ok:
        return target_at_end, False
    if history.reached_genesis and any(amount != _ZERO for amount in seed_balances.values()):
        return target_at_end, False
    return target_at_end, True


def _calibrate_owned_orders(
    in_window_rows: Sequence[WalutomatTimestampedHistoryItem],
    owned_order_ids: frozenset[str],
    settled_by_order_id: Mapping[str, tuple[SpotOwnedSubmitCommandRow, ...]],
) -> tuple[int, bool]:
    """Verify that every owned order in ``S`` echoes its settled ``submitId`` on FX rows."""
    if not owned_order_ids:
        return 0, False
    market_fx_by_order: dict[str, list[VenueAccountHistoryItem]] = {}
    commission_by_order: dict[str, list[VenueAccountHistoryItem]] = {}
    for entry in in_window_rows:
        item = entry.item
        if item.order_id in owned_order_ids:
            if item.operation_type == _MARKET_FX:
                market_fx_by_order.setdefault(item.order_id, []).append(item)
            elif item.operation_type == _COMMISSION:
                commission_by_order.setdefault(item.order_id, []).append(item)
    calibrated = 0
    all_ok = True
    for order_id in sorted(owned_order_ids):
        commands = settled_by_order_id.get(order_id, ())
        rows = market_fx_by_order.get(order_id, [])
        if len(commands) != 1 or not rows:
            all_ok = False
            continue
        client_order_id = commands[0]["client_order_id"]
        if not is_venue_order_id(client_order_id):
            all_ok = False
            continue
        commission_conflict = any(
            is_venue_order_id(fee.submit_id) and fee.submit_id != client_order_id
            for fee in commission_by_order.get(order_id, [])
        )
        if any(row.submit_id != client_order_id for row in rows) or commission_conflict:
            all_ok = False
            continue
        calibrated += 1
    return calibrated, all_ok and calibrated == len(owned_order_ids)


def _inspect_submit_id(
    submit_id: str | None,
    order_id: str | None,
    owned_order_ids: frozenset[str],
    classification: _CommandClassification,
) -> tuple[set[WalutomatScanRefusal], bool]:
    """Check an optional venue ``submitId`` echo against exact ``(submitId, orderId)`` pairs."""
    refusals: set[WalutomatScanRefusal] = set()
    if not is_venue_order_id(submit_id):
        return refusals, False
    if submit_id in classification.unsettled_submit_ids:
        refusals.add("refused_or_unsettled_submit_id_on_venue")
    expected_order_id = classification.expected_order_by_submit_id.get(submit_id)
    if expected_order_id is None or order_id != expected_order_id:
        refusals.add("foreign_or_unknown_submit_id_on_venue")
    return refusals, order_id not in owned_order_ids


def _inspect_operation_order_id(
    item: VenueAccountHistoryItem,
    owned_order_ids: frozenset[str],
    external_market_fx_order_ids: frozenset[str],
) -> set[WalutomatScanRefusal]:
    """Check operation taxonomy and ``orderId`` presence on one history row."""
    refusals: set[WalutomatScanRefusal] = set()
    if item.operation_type == _MARKET_FX:
        if not is_venue_order_id(item.order_id):
            refusals.add("market_fx_missing_order_id")
    elif item.operation_type == _COMMISSION:
        if not is_venue_order_id(item.order_id):
            refusals.add("commission_missing_order_id")
        elif (
            item.order_id not in owned_order_ids
            and item.order_id not in external_market_fx_order_ids
        ):
            refusals.add("commission_unknown_order_id")
    elif item.operation_type in _EXTERNAL_NON_ORDER_OPERATIONS:
        if is_venue_order_id(item.order_id):
            refusals.add("non_trade_row_carries_order_id")
    else:
        refusals.add("unsupported_operation_type")
    return refusals


def _inspect_single_history_row(
    item: VenueAccountHistoryItem,
    owned_order_ids: frozenset[str],
    blocked_order_ids: frozenset[str],
    external_market_fx_order_ids: frozenset[str],
    classification: _CommandClassification,
) -> tuple[set[WalutomatScanRefusal], bool]:
    """Check one history row for submit-ID, order-ID, and taxonomy refusals."""
    refusals, external_has_submit_id = _inspect_submit_id(
        item.submit_id, item.order_id, owned_order_ids, classification
    )
    if item.correcting_entry:
        refusals.add("correcting_entry_present")
    if is_venue_order_id(item.order_id) and item.order_id in blocked_order_ids:
        refusals.add("blocked_order_id_on_venue")
    if item.ordered_by.startswith("API/") and (
        item.operation_type not in (_MARKET_FX, _COMMISSION)
        or not is_venue_order_id(item.order_id)
        or item.order_id not in owned_order_ids
    ):
        refusals.add("api_attributed_unknown_order_id")
    refusals |= _inspect_operation_order_id(item, owned_order_ids, external_market_fx_order_ids)
    return refusals, external_has_submit_id


def _inspect_active_orders(
    active_orders: Sequence[WalutomatActiveOrderEntry] | None,
    owned_order_ids: frozenset[str],
    blocked_order_ids: frozenset[str],
    classification: _CommandClassification,
) -> tuple[set[WalutomatScanRefusal], int]:
    """Inspect active orders for open-order, unknown-order, and submit-ID refusals."""
    if active_orders is None:
        return {"active_orders_incomplete"}, 0
    refusals: set[WalutomatScanRefusal] = set()
    external_with_submit_id = 0
    if active_orders:
        refusals.add("open_orders_present")
    for order in active_orders:
        if order.order_id in blocked_order_ids:
            refusals.add("blocked_order_id_on_venue")
        if order.order_id not in owned_order_ids:
            refusals.add("unknown_active_order_id")
        submit_refusals, ext_submit = _inspect_submit_id(
            order.submit_id, order.order_id, owned_order_ids, classification
        )
        refusals |= submit_refusals
        if ext_submit:
            external_with_submit_id += 1
    return refusals, external_with_submit_id


def _inspect_rows_and_active_orders(
    in_window_rows: Sequence[WalutomatTimestampedHistoryItem],
    newer_rows: Sequence[WalutomatTimestampedHistoryItem],
    active_orders: Sequence[WalutomatActiveOrderEntry] | None,
    population: SpotOwnedOrderPopulation,
    classification: _CommandClassification,
) -> _RowInspection:
    """Inspect in-window rows, leading rows above a pinned end, and active orders."""
    owned_order_ids = population["owned_order_ids"]
    blocked_order_ids = population["blocked_order_ids"]
    refusals: set[WalutomatScanRefusal] = set()
    calibrated, control_ok = _calibrate_owned_orders(
        in_window_rows, owned_order_ids, classification.settled_by_order_id
    )
    if not control_ok:
        refusals.add("control_submit_id_echo_unproven")
    inspected_rows = (*newer_rows, *in_window_rows)
    external_market_fx_order_ids = frozenset(
        entry.item.order_id
        for entry in inspected_rows
        if entry.item.operation_type == _MARKET_FX
        and is_venue_order_id(entry.item.order_id)
        and entry.item.order_id not in owned_order_ids
    )
    external_market_fx_row_count = sum(
        1
        for entry in in_window_rows
        if entry.item.operation_type == _MARKET_FX and entry.item.order_id not in owned_order_ids
    )
    external_with_submit_id = 0
    for entry in inspected_rows:
        row_refusals, ext_submit = _inspect_single_history_row(
            entry.item,
            owned_order_ids,
            blocked_order_ids,
            external_market_fx_order_ids,
            classification,
        )
        refusals |= row_refusals
        if ext_submit:
            external_with_submit_id += 1
    active_refusals, active_ext_submit = _inspect_active_orders(
        active_orders, owned_order_ids, blocked_order_ids, classification
    )
    refusals |= active_refusals
    external_with_submit_id += active_ext_submit
    return _RowInspection(
        calibrated_owned_order_count=calibrated,
        external_market_fx_row_count=external_market_fx_row_count,
        external_rows_with_submit_id_count=external_with_submit_id,
        refusals=frozenset(refusals),
    )


def _canonical_population_evidence(population: SpotOwnedOrderPopulation) -> JsonObject:
    """Serialize stable local Order and TradeCommand ownership evidence for digest binding."""
    return {
        "blocked_order_ids": list[JsonValue](sorted(population["blocked_order_ids"])),
        "commands": [
            [
                cmd["public_id"],
                cmd["row_id"],
                cmd["command_type"],
                cmd["status"],
                cmd["exchange_order_id"],
                cmd["client_order_id"],
                cmd["venue_client_id"],
            ]
            for cmd in sorted(
                population["commands"],
                key=lambda item: (item["public_id"], item["row_id"]),
            )
        ],
        "owned_order_ids": list[JsonValue](sorted(population["owned_order_ids"])),
        "resolved_orders": [
            [row["order_public_id"], row["exchange_order_id"]]
            for row in sorted(
                population["resolved_orders"],
                key=lambda item: (item["order_public_id"], item["exchange_order_id"] or ""),
            )
        ],
        "retired_command_public_ids": list[JsonValue](
            sorted(population["retired_command_public_ids"])
        ),
    }


def _canonical_scan_digest(
    scan_input: WalutomatVenueScanInput,
    context: _DigestContext,
) -> str:
    """Compute the deterministic SHA-256 digest binding history, balances, key, and population."""
    history = scan_input.history
    canonical_rows: list[JsonValue] = []
    if history is not None:
        for entry in history.rows:
            item = entry.item
            canonical_rows.append(
                [
                    item.item_id,
                    entry.occurred_at.astimezone(UTC).isoformat(),
                    item.operation_type,
                    item.currency,
                    str(item.operation_amount),
                    str(item.balance_after),
                    item.transaction_id,
                    item.ordered_by,
                    item.order_id,
                    item.submit_id,
                    item.correcting_entry,
                ]
            )
    canonical_active: list[JsonValue] | None = None
    if scan_input.active_orders is not None:
        canonical_active = [
            [
                order.order_id,
                order.submit_id,
                order.submit_ts.astimezone(UTC).isoformat(),
            ]
            for order in sorted(scan_input.active_orders, key=lambda item: item.order_id)
        ]
    target_balances: JsonObject | None = None
    if context.target_balances_at_end is not None:
        target_balances = {
            currency: _canonical_decimal(amount)
            for currency, amount in sorted(context.target_balances_at_end.items())
            if amount.is_finite()
        }
    observed_currencies: list[JsonValue] | None = None
    if scan_input.venue_balances is not None:
        observed_currencies = list[JsonValue](sorted(scan_input.venue_balances))
    cred_ts = (
        None
        if scan_input.credential_revision_timestamp is None
        else scan_input.credential_revision_timestamp.astimezone(UTC).isoformat()
    )
    payload: JsonObject = {
        "active_orders": canonical_active,
        "boundary_before_since_item_id": context.boundary_before_since_item_id,
        "calibrated_owned_order_count": context.inspection.calibrated_owned_order_count,
        "credential_public_id": scan_input.credential_public_id,
        "credential_revision_timestamp": cred_ts,
        "credential_type": scan_input.credential_type,
        "end_item_id": None if history is None else history.end_item_id,
        "external_market_fx_row_count": context.inspection.external_market_fx_row_count,
        "external_rows_with_submit_id_count": (
            context.inspection.external_rows_with_submit_id_count
        ),
        "history_rows": canonical_rows,
        "mode": scan_input.mode,
        "observed_balance_currencies": observed_currencies,
        "population": _canonical_population_evidence(scan_input.population),
        "reached_before_since": False if history is None else history.reached_before_since,
        "reached_genesis": False if history is None else history.reached_genesis,
        "refusals": list[JsonValue](context.refusals),
        "schema": WALUTOMAT_SCAN_SCHEMA,
        "since": scan_input.since.astimezone(UTC).isoformat(),
        "statement_sources": dict[str, JsonValue](WALUTOMAT_STATEMENT_SOURCES),
        "target_balances_at_end_item_id": target_balances,
        "verdict": context.verdict,
        "wallet_public_id": scan_input.wallet_public_id,
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _evaluate_history_and_balances(
    scan_input: WalutomatVenueScanInput,
    classification: _CommandClassification,
    since_utc: datetime,
    well_formed: bool,
) -> tuple[
    set[WalutomatScanRefusal],
    tuple[WalutomatTimestampedHistoryItem, ...],
    tuple[WalutomatTimestampedHistoryItem, ...],
    int | None,
    dict[str, Decimal] | None,
    bool,
]:
    """Evaluate history contiguity, balance-chain continuity, and current-tip alignment."""
    refusals: set[WalutomatScanRefusal] = set()
    history = scan_input.history
    if history is None:
        refusals.add("history_gap_or_incomplete")
        if classification.scan_required_commands:
            refusals.add("refused_command_newer_than_history_tip")
        return refusals, (), (), None, None, False
    boundary_id = history.pre_since_rows[0].item.item_id if history.pre_since_rows else None
    is_current_tip = (
        scan_input.tip_before_item_id == scan_input.tip_after_item_id == history.end_item_id
        and not history.newer_rows
    )
    if bool(history.newer_rows) or scan_input.tip_after_item_id != history.end_item_id:
        refusals.add("pinned_end_behind_history_tip")
    target_balances: dict[str, Decimal] | None = None
    structure_ok = well_formed and _history_structure_valid(
        history, scan_input.tip_after_item_id, since_utc
    )
    if not structure_ok:
        refusals.add("history_gap_or_incomplete")
    elif (
        scan_input.tip_before_item_id == scan_input.tip_after_item_id
        and scan_input.venue_balances is not None
    ):
        target_balances, chain_ok = _derive_target_balances_and_verify_chain(
            history, scan_input.venue_balances
        )
        if not chain_ok:
            refusals.add("history_balance_chain_mismatch")
    refusals |= _check_refused_command_ages(
        classification.scan_required_commands, history, since_utc
    )
    return (
        refusals,
        history.rows,
        history.newer_rows,
        boundary_id,
        target_balances,
        is_current_tip,
    )


def evaluate_walutomat_venue_scan(
    scan_input: WalutomatVenueScanInput,
) -> WalutomatVenueScanReport:
    """Evaluate one Walutomat read-only opening scan and derive its deterministic digest.

    Args:
        scan_input: Pure bracketed venue reads and atomic owned-order population.

    Returns:
        Deterministic scan report with named refusals and SHA-256 digest.
    """
    well_formed = _payload_is_well_formed(scan_input)
    since_utc = (
        scan_input.since.astimezone(UTC)
        if scan_input.since.tzinfo is not None
        else WALUTOMAT_SCAN_SINCE
    )
    classification = _classify_population(scan_input.population)
    refusals: set[WalutomatScanRefusal] = set(classification.refusals)
    if not well_formed:
        refusals.add("malformed_venue_payload")
    if (
        not is_venue_order_id(scan_input.credential_public_id)
        or scan_input.credential_revision_timestamp is None
        or scan_input.credential_revision_timestamp.tzinfo is None
    ):
        refusals.add("credential_revision_unavailable")
    if scan_input.tip_before_item_id != scan_input.tip_after_item_id:
        refusals.add("venue_history_advanced")
    if scan_input.venue_balances is None:
        refusals.add("venue_balances_unavailable")
    (
        history_refusals,
        in_window_rows,
        newer_rows,
        boundary_item_id,
        target_balances,
        is_current_tip,
    ) = _evaluate_history_and_balances(scan_input, classification, since_utc, well_formed)
    refusals |= history_refusals
    inspection = _inspect_rows_and_active_orders(
        in_window_rows,
        newer_rows,
        scan_input.active_orders,
        scan_input.population,
        classification,
    )
    refusals |= inspection.refusals
    ordered_refusals = tuple(sorted(refusals))
    reads_complete = not bool(refusals & _INCOMPLETE_READ_REFUSALS)
    verdict: WalutomatScanVerdict = (
        WALUTOMAT_REFUSED_VERDICT if ordered_refusals else WALUTOMAT_CLEAN_VERDICT
    )
    history = scan_input.history
    end_item_id = None if history is None else history.end_item_id
    digest = _canonical_scan_digest(
        scan_input,
        _DigestContext(
            verdict=verdict,
            refusals=ordered_refusals,
            boundary_before_since_item_id=boundary_item_id,
            target_balances_at_end=target_balances,
            inspection=inspection,
        ),
    )
    return WalutomatVenueScanReport(
        verdict=verdict,
        refusals=ordered_refusals,
        reads_complete=reads_complete,
        is_current_tip=is_current_tip,
        valid_through_item_id=end_item_id,
        scan_digest=digest,
        since=since_utc,
        end_item_id=end_item_id,
        boundary_before_since_item_id=boundary_item_id,
        reached_before_since=False if history is None else history.reached_before_since,
        reached_genesis=False if history is None else history.reached_genesis,
        history_pages_read=0 if history is None else history.pages_read,
        in_window_row_count=len(in_window_rows),
        active_order_count=0 if scan_input.active_orders is None else len(scan_input.active_orders),
        owned_order_count=len(scan_input.population["owned_order_ids"]),
        calibrated_owned_order_count=inspection.calibrated_owned_order_count,
        pre_venue_failed_command_count=classification.pre_venue_failed_count,
        scanned_refused_command_count=len(classification.scan_required_commands),
        external_market_fx_row_count=inspection.external_market_fx_row_count,
        external_rows_with_submit_id_count=inspection.external_rows_with_submit_id_count,
        website_or_external_trades_carry_submit_id=(
            inspection.external_rows_with_submit_id_count > 0
        ),
        statement_sources=dict(WALUTOMAT_STATEMENT_SOURCES),
    )


def verify_two_walutomat_venue_scans(
    first: WalutomatVenueScanReport,
    second: WalutomatVenueScanReport,
) -> WalutomatVerifiedVenueScanReport:
    """Compare two Walutomat scans targeting the same ``end_item_id`` for digest equality.

    Args:
        first: First scan report.
        second: Second scan report pinned to the same ``end_item_id``.

    Returns:
        Two-pass verification report recording digest equality and clean status.
    """
    matched = first.end_item_id == second.end_item_id and first.scan_digest == second.scan_digest
    both_complete = (
        matched
        and first.reads_complete
        and second.reads_complete
        and first.is_current_tip
        and second.is_current_tip
    )
    clean = (
        both_complete
        and first.verdict == WALUTOMAT_CLEAN_VERDICT
        and second.verdict == WALUTOMAT_CLEAN_VERDICT
    )
    return WalutomatVerifiedVenueScanReport(
        first=first,
        second=second,
        repeat_digest_matched=matched,
        both_passes_complete=both_complete,
        verified_clean=clean,
    )
