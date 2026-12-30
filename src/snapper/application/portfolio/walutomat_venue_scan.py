"""Pure read-only Walutomat history and open-order scan evaluator for #1146.

Evaluates one bracketed read of a Walutomat account's descending history back
to ``2026-07-19T00:00:00Z`` (combining inclusive ``dateFrom`` full-row coverage
with an unfiltered contiguous descending balance-chain walk), its open orders,
its native per-currency ``available`` / ``reserved`` / ``total`` balances, its
loaded credential revision, and one atomic ``SpotOwnedOrderPopulation``
database snapshot. This module performs no I/O, holds no clock, and mutates no
input.

Every statement carried by a clean report names its exact source and is scoped
strictly to the inspected wallet, credential revision, and window through
``valid_through_item_id``. The 4/4 filled-order control proves ``submitId``
echo on ``MARKET_FX`` rows only; balance completeness rests separately on the
unfiltered descending per-currency ``balanceAfter`` chain and explicit
per-currency balance splits.
"""

import hashlib
import json
import math
from collections import Counter
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Context
from decimal import Decimal
from decimal import DivisionByZero
from decimal import Inexact
from decimal import InvalidOperation
from decimal import Overflow
from decimal import Underflow
from decimal import localcontext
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
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.contracts import VenueOrderFillLegs

WALUTOMAT_SCAN_SCHEMA: Final = "snapper.walutomat_venue_scan.v2"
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
    "balance_split_inconsistent",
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
    "market_fx_missing_transaction_id",
    "market_fx_transaction_inconsistent",
    "non_trade_row_carries_order_id",
    "open_orders_present",
    "order_lineage_incomplete",
    "pinned_end_behind_history_tip",
    "refused_command_newer_than_history_tip",
    "refused_command_older_than_scan_window",
    "refused_or_unsettled_submit_id_on_venue",
    "reserved_funds_present",
    "unexplained_command_present",
    "unknown_active_order_id",
    "unsettled_command_missing_submit_id",
    "unsupported_operation_type",
    "venue_balances_unavailable",
    "venue_history_advanced",
]

_MARKET_FX: Final = "MARKET_FX"
_COMMISSION: Final = "COMMISSION"
_WALUTOMAT_EXCHANGE: Final = "walutomat"
_MAX_DECIMAL_DIGITS: Final = 38
_MIN_DECIMAL_EXPONENT: Final = -18
_MAX_DECIMAL_EXPONENT: Final = 38
_EXACT_ARITHMETIC_CONTEXT: Final = Context(
    prec=80,
    traps=[Inexact, Overflow, Underflow, InvalidOperation, DivisionByZero],
)
_EXTERNAL_NON_ORDER_OPERATIONS: Final[frozenset[str]] = frozenset(
    {"PAYIN", "PAYOUT", "TRANSFER", "DIRECT_FX"}
)
_ATTRIBUTION_OPERATIONS: Final = _EXTERNAL_NON_ORDER_OPERATIONS | {_MARKET_FX, _COMMISSION}
_ATTRIBUTION_REFUSALS: Final[frozenset[WalutomatScanRefusal]] = frozenset(
    {"api_attributed_unknown_order_id", "foreign_or_unknown_submit_id_on_venue"}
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
        "balance_split_inconsistent",
        "credential_revision_unavailable",
        "history_gap_or_incomplete",
        "malformed_venue_payload",
        "pinned_end_behind_history_tip",
        "venue_balances_unavailable",
        "venue_history_advanced",
    }
)


@dataclass(frozen=True)
class WalutomatBalanceEntry:
    """Exact per-currency Walutomat cash balance split at scan time."""

    total: Decimal
    available: Decimal
    reserved: Decimal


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

    ``unfiltered_rows`` holds the contiguous descending ``account/history``
    prefix from the current tip down to genesis or the pre-``since`` boundary,
    preserving exact descending ``historyItemId`` order even when timestamps
    are non-monotone across adjacent IDs. ``date_from_rows`` holds the
    independent descending ``dateFrom=since`` walk for full-row comparison.
    """

    unfiltered_rows: tuple[WalutomatTimestampedHistoryItem, ...]
    date_from_rows: tuple[WalutomatTimestampedHistoryItem, ...]
    end_item_id: int | None
    end_item_found: bool
    reached_before_since: bool
    reached_genesis: bool
    pages_read: int
    date_from_complete: bool = True
    truncated_currencies: frozenset[str] = frozenset()

    @property
    def newer_rows(self) -> tuple[WalutomatTimestampedHistoryItem, ...]:
        """Return rows strictly above ``end_item_id`` in descending ID order.

        Returns:
            Leading history rows newer than ``end_item_id``.
        """
        if self.end_item_id is None:
            return ()
        return tuple(row for row in self.unfiltered_rows if row.item.item_id > self.end_item_id)

    @property
    def at_or_below_end_rows(self) -> tuple[WalutomatTimestampedHistoryItem, ...]:
        """Return rows at or below ``end_item_id`` in descending ID order.

        Returns:
            Trailing history rows at or below ``end_item_id``.
        """
        if self.end_item_id is None:
            return ()
        return tuple(row for row in self.unfiltered_rows if row.item.item_id <= self.end_item_id)

    def in_window_rows(
        self,
        since_utc: datetime,
    ) -> tuple[WalutomatTimestampedHistoryItem, ...]:
        """Return rows at or below ``end_item_id`` with ``occurred_at >= since_utc``.

        Args:
            since_utc: Inclusive UTC lower timestamp bound.

        Returns:
            In-window rows preserving descending ``item_id`` order.
        """
        return tuple(
            row
            for row in self.at_or_below_end_rows
            if row.occurred_at.tzinfo is not None and row.occurred_at.astimezone(UTC) >= since_utc
        )

    def pre_since_rows(
        self,
        since_utc: datetime,
    ) -> tuple[WalutomatTimestampedHistoryItem, ...]:
        """Return rows at or below ``end_item_id`` with ``occurred_at < since_utc``.

        Args:
            since_utc: Inclusive UTC lower timestamp bound.

        Returns:
            Pre-window rows preserving descending ``item_id`` order.
        """
        return tuple(
            row
            for row in self.at_or_below_end_rows
            if row.occurred_at.tzinfo is not None and row.occurred_at.astimezone(UTC) < since_utc
        )


@dataclass(frozen=True)
class WalutomatBoundaryOrder:
    """A closed, completely filled venue order with exact cumulative legs."""

    legs: VenueOrderFillLegs
    submit_id: str
    submitted_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class WalutomatBoundaryEvidence:
    """A second, wider walk and the terminal order for a retained currency edge."""

    history: WalutomatHistoryWindowRead
    order: WalutomatBoundaryOrder


@dataclass(frozen=True)
class WalutomatVenueScanInput:
    """All pure evidence required to evaluate one Walutomat opening history scan."""

    wallet_public_id: str
    credential_public_id: str | None
    mode: str
    population: SpotOwnedOrderPopulation
    tip_before: VenueAccountHistoryTip | None
    tip_after: VenueAccountHistoryTip | None
    venue_balances: Mapping[str, WalutomatBalanceEntry] | None
    active_orders: tuple[WalutomatActiveOrderEntry, ...] | None
    history: WalutomatHistoryWindowRead | None
    since: datetime = WALUTOMAT_SCAN_SINCE
    credential_revision_timestamp: datetime | None = None
    credential_type: str | None = None
    tip_read_failed: bool = False
    boundary: WalutomatBoundaryEvidence | None = None


@dataclass(frozen=True)
class _CommandClassification:
    """Partition of in-scope submit commands into settled, pre-venue, and scan targets."""

    settled_by_order_id: Mapping[str, tuple[SpotOwnedSubmitCommandRow, ...]]
    expected_order_by_submit_id: Mapping[str, str]
    unsettled_submit_ids: frozenset[str]
    pre_venue_failed_count: int
    scan_required_commands: tuple[SpotOwnedSubmitCommandRow, ...]
    refusals: frozenset[WalutomatScanRefusal]


@dataclass(frozen=True, order=True)
class _HistoryAttributionKey:
    """Group the refusal pair without retaining private row identifiers or values."""

    scope: str
    operation_type: str
    utc_day: str
    refusals: tuple[WalutomatScanRefusal, ...]


type _HistoryAttributionCounts = tuple[tuple[_HistoryAttributionKey, int], ...]


@dataclass(frozen=True, slots=True)
class _HistoryAttributionIdentifierCounts:
    """Retain counts, with no raw identifiers in the returned report."""

    distinct_transaction_ids: int = 0
    distinct_order_ids: int = 0
    distinct_submit_ids: int = 0
    missing_transaction_ids: int = 0
    missing_order_ids: int = 0
    missing_submit_ids: int = 0

    def to_public_log_summary(self) -> JsonObject:
        """Render integer counts of present distinct IDs and rows missing each ID."""
        return {
            "distinct_transaction_ids": self.distinct_transaction_ids,
            "distinct_order_ids": self.distinct_order_ids,
            "distinct_submit_ids": self.distinct_submit_ids,
            "missing_transaction_ids": self.missing_transaction_ids,
            "missing_order_ids": self.missing_order_ids,
            "missing_submit_ids": self.missing_submit_ids,
        }


@dataclass(slots=True)
class _AttributionIdentifierTally:
    """Remember distinct identifiers only during the pure evaluation."""

    distinct: set[str] = field(default_factory=set)
    missing: int = 0

    def record(self, value: str | None) -> None:
        """Count an absent or invalid identifier as missing."""
        if is_venue_order_id(value):
            self.distinct.add(value)
        else:
            self.missing += 1


@dataclass(slots=True)
class _HistoryAttributionTally:
    """Accumulate grouped refusals and transient identifier sets together."""

    groups: Counter[_HistoryAttributionKey] = field(default_factory=Counter)
    transactions: _AttributionIdentifierTally = field(default_factory=_AttributionIdentifierTally)
    orders: _AttributionIdentifierTally = field(default_factory=_AttributionIdentifierTally)
    submissions: _AttributionIdentifierTally = field(default_factory=_AttributionIdentifierTally)

    def identifier_counts(self) -> _HistoryAttributionIdentifierCounts:
        """Drop the raw ID sets from the resulting report."""
        return _HistoryAttributionIdentifierCounts(
            distinct_transaction_ids=len(self.transactions.distinct),
            distinct_order_ids=len(self.orders.distinct),
            distinct_submit_ids=len(self.submissions.distinct),
            missing_transaction_ids=self.transactions.missing,
            missing_order_ids=self.orders.missing,
            missing_submit_ids=self.submissions.missing,
        )


def _public_history_attribution_counts(counts: _HistoryAttributionCounts) -> list[JsonValue]:
    """Render grouped evidence using only known operation names and UTC days."""
    return [
        {
            "scope": key.scope,
            "operation_type": key.operation_type,
            "utc_day": key.utc_day or None,
            "refusals": list[JsonValue](key.refusals),
            "row_count": count,
        }
        for key, count in counts
    ]


@dataclass(frozen=True)
class _RowInspection:
    """Aggregated findings across scanned history rows and active orders."""

    calibrated_owned_order_count: int
    external_market_fx_row_count: int
    external_market_fx_timestamps_utc: tuple[str, ...]
    external_rows_with_submit_id_count: int
    history_attribution_counts: _HistoryAttributionCounts
    history_attribution_identifier_counts: _HistoryAttributionIdentifierCounts
    refusals: frozenset[WalutomatScanRefusal]
    verified_boundary_row_count: int


@dataclass(frozen=True)
class _DigestContext:
    """Derived balance and inspection values bound into the canonical scan digest."""

    verdict: WalutomatScanVerdict
    refusals: tuple[WalutomatScanRefusal, ...]
    boundary_before_since_item_id: int | None
    target_balances_at_end: Mapping[str, Decimal] | None
    seed_balances_at_lower_boundary: Mapping[str, Decimal] | None
    inspection: _RowInspection


@dataclass(frozen=True, repr=False)
class _WalutomatOpeningBinding:
    """Immutable scope of one clean current scan, for local comparison at seal time."""

    scan_digest: str
    wallet_public_id: str
    mode: str
    credential_public_id: str
    credential_revision_timestamp: datetime
    credential_type: str
    end_item_id: int
    population_digest: str
    totals: tuple[tuple[str, Decimal], ...]
    reserved: tuple[tuple[str, Decimal], ...]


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
    external_market_fx_timestamps_utc: tuple[str, ...]
    external_rows_with_submit_id_count: int
    website_or_external_trades_carry_submit_id: bool
    statement_sources: Mapping[str, str]
    verified_boundary_row_count: int = 0
    history_attribution_counts: _HistoryAttributionCounts = ()
    history_attribution_identifier_counts: _HistoryAttributionIdentifierCounts = (
        _HistoryAttributionIdentifierCounts()
    )
    _opening_binding: _WalutomatOpeningBinding | None = field(default=None, repr=False)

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
            "verified_boundary_row_count": self.verified_boundary_row_count,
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
            "external_market_fx_timestamps_utc": list[JsonValue](
                self.external_market_fx_timestamps_utc
            ),
            "external_rows_with_submit_id_count": self.external_rows_with_submit_id_count,
            "history_attribution_refusal_counts": _public_history_attribution_counts(
                self.history_attribution_counts
            ),
            "history_attribution_identifier_counts": (
                self.history_attribution_identifier_counts.to_public_log_summary()
            ),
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
            "second_history_attribution_refusal_counts": _public_history_attribution_counts(
                self.second.history_attribution_counts
            ),
            "second_history_attribution_identifier_counts": (
                self.second.history_attribution_identifier_counts.to_public_log_summary()
            ),
        }


def is_supported_walutomat_decimal(value: Decimal) -> bool:
    """Return whether ``value`` is finite and within supported fixed-point bounds.

    Args:
        value: Exact decimal value parsed from venue history or balances.

    Returns:
        Whether ``value`` is finite and fits within 38 digits and ``[-18, 38]`` exponent.
    """
    _, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        return False
    return (
        len(digits) <= _MAX_DECIMAL_DIGITS
        and _MIN_DECIMAL_EXPONENT <= exponent <= _MAX_DECIMAL_EXPONENT
        and len(digits) + max(0, exponent) <= _MAX_DECIMAL_DIGITS
    )


def _canonical_decimal(value: Decimal) -> str:
    """Render a Decimal in exact canonical fixed-point without ambient-context rounding."""
    if not is_supported_walutomat_decimal(value):
        return f"unsupported:{value}"
    sign, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)
    if not any(digits):
        return "0"
    coeff = "".join(str(digit) for digit in digits)
    if exponent >= 0:
        rendered = (coeff + ("0" * exponent)).lstrip("0")
    else:
        scale = -exponent
        padded = coeff.rjust(scale + 1, "0")
        whole = padded[:-scale].lstrip("0") or "0"
        frac = padded[-scale:].rstrip("0")
        rendered = f"{whole}.{frac}" if frac else whole
    return f"-{rendered}" if sign == 1 else rendered


def _canonical_dt(value: datetime | None) -> str | None:
    """Format an optional datetime canonically in UTC (or tag naive timestamps)."""
    if value is None:
        return None
    if value.tzinfo is None:
        return f"naive:{value.isoformat()}"
    return value.astimezone(UTC).isoformat()


def _is_canonical_currency(code: str) -> bool:
    """Return whether ``code`` is a non-blank uppercase ASCII currency symbol."""
    return bool(code) and code.isascii() and code == code.strip().upper() and code.isalpha()


def _exact_history_item_key(item: VenueAccountHistoryItem) -> tuple[object, ...]:
    """Build an exact context-free comparison key across all typed item fields."""
    return (
        item.item_id,
        item.operation_type,
        item.currency,
        _canonical_decimal(item.operation_amount),
        _canonical_decimal(item.balance_after),
        item.transaction_id,
        item.ordered_by,
        item.order_id,
        item.submit_id,
        item.correcting_entry,
    )


def _exact_history_entry_key(
    entry: WalutomatTimestampedHistoryItem,
) -> tuple[object, ...]:
    """Build an exact context-free comparison key across all fields of one row."""
    return (_canonical_dt(entry.occurred_at), *_exact_history_item_key(entry.item))


def _min_post_since_item_id_by_currency(
    rows: Sequence[WalutomatTimestampedHistoryItem],
    end_item_id: int,
    since_utc: datetime,
) -> dict[str, int]:
    """Return the lowest ``item_id`` per currency among ``> end_item_id`` and ``>= since_utc`` rows."""
    minimums: dict[str, int] = {}
    for entry in rows:
        above_end = entry.item.item_id > end_item_id
        in_window = (
            entry.occurred_at.tzinfo is not None and entry.occurred_at.astimezone(UTC) >= since_utc
        )
        if above_end or in_window:
            currency = entry.item.currency
            previous = minimums.get(currency)
            minimums[currency] = (
                entry.item.item_id if previous is None else min(previous, entry.item.item_id)
            )
    return minimums


def trim_history_to_pre_since_edge(
    rows: Sequence[WalutomatTimestampedHistoryItem],
    end_item_id: int | None,
    since_utc: datetime,
) -> tuple[tuple[WalutomatTimestampedHistoryItem, ...], frozenset[str]]:
    """Trim descending history so each active currency stops at its newest row before ``since_utc``.

    Args:
        rows: Contiguous descending unfiltered history rows.
        end_item_id: Inclusive upper ``historyItemId`` bound, or ``None`` when empty.
        since_utc: Inclusive UTC lower timestamp bound.

    Returns:
        Tuple of ``(trimmed_rows, truncated_currencies)`` independent of page size.
    """
    if end_item_id is None or not rows:
        return (), frozenset()
    min_post_id_by_ccy = _min_post_since_item_id_by_currency(rows, end_item_id, since_utc)
    kept: list[WalutomatTimestampedHistoryItem] = []
    seen_pre_since: set[str] = set()
    truncated: set[str] = set()
    for entry in rows:
        currency = entry.item.currency
        item_id = entry.item.item_id
        min_post_id = min_post_id_by_ccy.get(currency)
        if min_post_id is not None and item_id >= min_post_id:
            kept.append(entry)
        elif (min_post_id is not None and currency not in seen_pre_since) or (
            min_post_id is None and item_id == end_item_id
        ):
            kept.append(entry)
            seen_pre_since.add(currency)
        else:
            truncated.add(currency)
    return tuple(kept), frozenset(truncated)


def history_all_currencies_have_pre_since_edge(
    at_or_below_end_rows: Sequence[WalutomatTimestampedHistoryItem],
    newer_rows: Sequence[WalutomatTimestampedHistoryItem],
    since_utc: datetime,
) -> bool:
    """Return whether every active currency has an observed ``< since_utc`` anchor row below it.

    Args:
        at_or_below_end_rows: Descending unfiltered rows at or below ``end_item_id``.
        newer_rows: Descending unfiltered rows strictly above ``end_item_id``.
        since_utc: Inclusive UTC lower timestamp bound.

    Returns:
        Whether the walk can stop without depending on ``reached_genesis`` or page size.
    """
    if not at_or_below_end_rows:
        return False
    end_id = at_or_below_end_rows[0].item.item_id
    combined = (*newer_rows, *at_or_below_end_rows)
    min_post_id_by_ccy = _min_post_since_item_id_by_currency(combined, end_id, since_utc)
    if not min_post_id_by_ccy:
        return (
            at_or_below_end_rows[0].occurred_at.tzinfo is not None
            and at_or_below_end_rows[0].occurred_at.astimezone(UTC) < since_utc
        )
    return all(
        any(
            row.item.currency == currency
            and row.item.item_id < min_post_id
            and row.occurred_at.tzinfo is not None
            and row.occurred_at.astimezone(UTC) < since_utc
            for row in at_or_below_end_rows
        )
        for currency, min_post_id in min_post_id_by_ccy.items()
    )


def history_pre_since_links_complete(
    at_or_below_end_rows: Sequence[WalutomatTimestampedHistoryItem],
    newer_rows: Sequence[WalutomatTimestampedHistoryItem],
    since_utc: datetime,
    *,
    reached_genesis: bool,
) -> bool:
    """Return whether every post-``since`` currency links to a pre-``since`` row or genesis.

    Args:
        at_or_below_end_rows: Descending unfiltered rows at or below ``end_item_id``.
        newer_rows: Descending unfiltered rows strictly above ``end_item_id``.
        since_utc: Inclusive UTC lower timestamp bound.
        reached_genesis: Whether the unfiltered walk reached account genesis.

    Returns:
        Whether every currency touched in ``newer_rows`` or ``>= since_utc`` ends on
        an observed pre-``since`` row below it, or the walk reached genesis.
    """
    if reached_genesis:
        return True
    return history_all_currencies_have_pre_since_edge(
        at_or_below_end_rows,
        newer_rows,
        since_utc,
    )


def history_walks_agree(
    unfiltered_rows: Sequence[WalutomatTimestampedHistoryItem],
    date_from_rows: Sequence[WalutomatTimestampedHistoryItem],
    since_utc: datetime,
) -> bool:
    """Return whether ``date_from_rows`` matches every ``>= since_utc`` unfiltered row.

    Args:
        unfiltered_rows: Contiguous descending unfiltered history rows.
        date_from_rows: Descending ``dateFrom=since_utc`` history rows.
        since_utc: Inclusive UTC lower timestamp bound.

    Returns:
        Whether both walks contain the exact same typed rows in descending order.
    """
    expected = tuple(
        _exact_history_entry_key(row)
        for row in unfiltered_rows
        if row.occurred_at.tzinfo is not None and row.occurred_at.astimezone(UTC) >= since_utc
    )
    actual = tuple(_exact_history_entry_key(row) for row in date_from_rows)
    return actual == expected


def _candidate_is_well_formed(candidate: SpotNeverSubmittedCandidate) -> bool:
    """Validate timezone-aware timestamps and finite numbers on one candidate."""
    audit = candidate["audit"]
    price = audit["price"]
    return (
        audit["created_at"].tzinfo is not None
        and (audit["dispatched_at"] is None or audit["dispatched_at"].tzinfo is not None)
        and (audit["terminal_at"] is None or audit["terminal_at"].tzinfo is not None)
        and math.isfinite(audit["quantity"])
        and (price is None or math.isfinite(price))
        and all(
            ver["acked_at"] is None or ver["acked_at"].tzinfo is not None
            for ver in candidate["versions"]
        )
        and all(event["received_at"].tzinfo is not None for event in candidate["venue_events"])
    )


def _population_is_well_formed(population: SpotOwnedOrderPopulation) -> bool:
    """Validate command and candidate timestamp/float invariants on one snapshot."""
    for command in population["commands"]:
        if command["acked_at"] is not None and command["acked_at"].tzinfo is None:
            return False
        candidate = command["candidate"]
        if candidate is not None and not _candidate_is_well_formed(candidate):
            return False
    return True


def _history_item_is_well_formed(item: VenueAccountHistoryItem) -> bool:
    """Return whether one history item satisfies positive-ID, currency, ts, and Decimal bounds."""
    return (
        item.item_id > 0
        and _is_canonical_currency(item.currency)
        and is_venue_order_id(item.operation_type)
        and is_supported_walutomat_decimal(item.operation_amount)
        and is_supported_walutomat_decimal(item.balance_after)
        and (item.occurred_at is None or item.occurred_at.tzinfo is not None)
    )


def _tip_is_well_formed(tip: VenueAccountHistoryTip | None) -> bool:
    """Return whether an optional single-item scan tip satisfies structural and ts invariants."""
    if tip is None:
        return True
    return (
        len(tip.items) == 1
        and tip.item_id == tip.items[0].item_id
        and tip.items[0].occurred_at is not None
        and tip.items[0].occurred_at.tzinfo is not None
        and _history_item_is_well_formed(tip.items[0])
    )


def _payload_is_well_formed(scan_input: WalutomatVenueScanInput) -> bool:
    """Validate identity, timestamp, currency, tip, and supported-Decimal invariants."""
    if (
        not is_venue_order_id(scan_input.wallet_public_id)
        or not is_venue_order_id(scan_input.mode)
        or scan_input.since.tzinfo is None
        or not _population_is_well_formed(scan_input.population)
        or not _tip_is_well_formed(scan_input.tip_before)
        or not _tip_is_well_formed(scan_input.tip_after)
    ):
        return False
    if scan_input.venue_balances is not None and any(
        not _is_canonical_currency(currency)
        or not is_supported_walutomat_decimal(balance.total)
        or not is_supported_walutomat_decimal(balance.available)
        or not is_supported_walutomat_decimal(balance.reserved)
        for currency, balance in scan_input.venue_balances.items()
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
    all_rows = (*history.unfiltered_rows, *history.date_from_rows)
    return all(
        entry.occurred_at.tzinfo is not None
        and _history_item_is_well_formed(entry.item)
        and (
            entry.item.occurred_at is None
            or _canonical_dt(entry.item.occurred_at) == _canonical_dt(entry.occurred_at)
        )
        for entry in all_rows
    )


def _evaluate_balance_splits(
    venue_balances: Mapping[str, WalutomatBalanceEntry] | None,
) -> set[WalutomatScanRefusal]:
    """Validate per-currency ``available + reserved == total`` and reservation state."""
    if venue_balances is None:
        return {"venue_balances_unavailable"}
    refusals: set[WalutomatScanRefusal] = set()
    with localcontext(_EXACT_ARITHMETIC_CONTEXT):
        for entry in venue_balances.values():
            if not (
                is_supported_walutomat_decimal(entry.total)
                and is_supported_walutomat_decimal(entry.available)
                and is_supported_walutomat_decimal(entry.reserved)
            ):
                continue
            if (
                entry.total < _ZERO
                or entry.available < _ZERO
                or entry.reserved < _ZERO
                or entry.available + entry.reserved != entry.total
            ):
                refusals.add("balance_split_inconsistent")
            if entry.reserved > _ZERO:
                refusals.add("reserved_funds_present")
    return refusals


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
        if not is_venue_order_id(submit_id) or commands[0]["venue_client_id"] != submit_id:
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


def _classify_population(
    population: SpotOwnedOrderPopulation,
    wallet_public_id: str,
    mode: str,
) -> _CommandClassification:
    """Classify local Order lineage and in-scope commands from one snapshot."""
    refusals: set[WalutomatScanRefusal] = set()
    resolved = population["resolved_orders"]
    carriers = Counter(order["exchange_order_id"] for order in resolved)
    scope_mismatch = any(
        cmd["wallet_public_id"] != wallet_public_id
        or cmd["exchange"] != _WALUTOMAT_EXCHANGE
        or cmd["mode"] != mode
        for cmd in population["commands"]
    )
    if (
        scope_mismatch
        or population["unresolved_lineage"]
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
    in_window_rows: Sequence[WalutomatTimestampedHistoryItem],
    since_utc: datetime,
) -> set[WalutomatScanRefusal]:
    """Require every venue-refused command to sit within ``[since_utc .. newest_row_ts]``."""
    refusals: set[WalutomatScanRefusal] = set()
    if not scan_required_commands:
        return refusals
    newest_row_ts = (
        max(entry.occurred_at.astimezone(UTC) for entry in in_window_rows)
        if in_window_rows
        else None
    )
    if newest_row_ts is None:
        refusals.add("refused_command_newer_than_history_tip")
    for command in scan_required_commands:
        candidate = command["candidate"]
        if candidate is None:
            continue
        earliest_ts, latest_ts = _candidate_timestamps(candidate)
        if earliest_ts < since_utc:
            refusals.add("refused_command_older_than_scan_window")
        if newest_row_ts is not None and latest_ts > newest_row_ts:
            refusals.add("refused_command_newer_than_history_tip")
    return refusals


def _tip_matches_first_row(
    tip: VenueAccountHistoryTip | None,
    rows: Sequence[WalutomatTimestampedHistoryItem],
) -> bool:
    """Return whether a single-item scan tip agrees with ``rows[0]`` across all fields and ``ts``."""
    if tip is None:
        return len(rows) == 0
    return (
        len(tip.items) == 1
        and tip.item_id == tip.items[0].item_id
        and tip.items[0].occurred_at is not None
        and tip.items[0].occurred_at.tzinfo is not None
        and bool(rows)
        and _canonical_dt(tip.items[0].occurred_at) == _canonical_dt(rows[0].occurred_at)
        and _exact_history_item_key(tip.items[0]) == _exact_history_item_key(rows[0].item)
    )


def _tips_match_history_head(
    scan_input: WalutomatVenueScanInput,
    rows: Sequence[WalutomatTimestampedHistoryItem],
) -> bool:
    """Return whether the bracketing tips are valid and agree with ``rows[0].item``."""
    if scan_input.tip_read_failed or not _tip_matches_first_row(scan_input.tip_after, rows):
        return False
    tip_before = scan_input.tip_before
    tip_after = scan_input.tip_after
    if tip_before is not None and tip_after is not None and tip_before.item_id == tip_after.item_id:
        return tip_before.reached_genesis == tip_after.reached_genesis and _tip_matches_first_row(
            tip_before, rows
        )
    return True


def _truncated_currencies_valid(
    history: WalutomatHistoryWindowRead,
    at_or_below: Sequence[WalutomatTimestampedHistoryItem],
    since_utc: datetime,
) -> bool:
    """Validate ``truncated_currencies`` against genesis state and active-currency anchors."""
    if not history.truncated_currencies:
        return True
    if not history.reached_genesis or any(
        not _is_canonical_currency(ccy) for ccy in history.truncated_currencies
    ):
        return False
    required_ccys = {row.item.currency for row in history.newer_rows} | {
        row.item.currency for row in at_or_below if row.occurred_at.astimezone(UTC) >= since_utc
    }
    pre_since_ccys = {
        row.item.currency for row in at_or_below if row.occurred_at.astimezone(UTC) < since_utc
    }
    return all(
        ccy not in required_ccys or ccy in pre_since_ccys for ccy in history.truncated_currencies
    )


def _history_structure_valid(
    scan_input: WalutomatVenueScanInput,
    since_utc: datetime,
) -> bool:
    """Return whether the unfiltered, ``dateFrom``, and tip reads form a valid prefix."""
    history = scan_input.history
    if (
        history is None
        or not history.date_from_complete
        or not history.end_item_found
        or not (history.reached_before_since or history.reached_genesis)
        or not history_walks_agree(history.unfiltered_rows, history.date_from_rows, since_utc)
        or not _tips_match_history_head(scan_input, history.unfiltered_rows)
    ):
        return False
    rows = history.unfiltered_rows
    if scan_input.tip_after is None:
        return (
            history.end_item_id is None
            and not history.reached_before_since
            and not history.truncated_currencies
        )
    end_id = history.end_item_id
    if end_id is None or any(
        rows[index].item.item_id <= rows[index + 1].item.item_id for index in range(len(rows) - 1)
    ):
        return False
    trimmed, _ = trim_history_to_pre_since_edge(rows, end_id, since_utc)
    if rows != trimmed:
        return False
    at_or_below = history.at_or_below_end_rows
    if (
        not at_or_below
        or at_or_below[0].item.item_id != end_id
        or not _truncated_currencies_valid(history, at_or_below, since_utc)
    ):
        return False
    has_pre_since = any(row.occurred_at.astimezone(UTC) < since_utc for row in at_or_below)
    if history.reached_before_since != has_pre_since:
        return False
    return history_pre_since_links_complete(
        at_or_below,
        history.newer_rows,
        since_utc,
        reached_genesis=history.reached_genesis,
    )


def _step_balances_backwards(
    rows: Sequence[WalutomatTimestampedHistoryItem],
    starting_balances: Mapping[str, Decimal],
) -> tuple[dict[str, Decimal], bool]:
    """Fold ``rows`` backwards in exact fixed-point without assuming missing currencies."""
    running = dict(starting_balances)
    if any(
        not is_supported_walutomat_decimal(amount) or amount < _ZERO for amount in running.values()
    ):
        return running, False
    with localcontext(_EXACT_ARITHMETIC_CONTEXT):
        for entry in rows:
            item = entry.item
            if (
                not is_supported_walutomat_decimal(item.operation_amount)
                or not is_supported_walutomat_decimal(item.balance_after)
                or item.balance_after < _ZERO
                or item.currency not in running
            ):
                return running, False
            if item.balance_after != running[item.currency]:
                return running, False
            prior = item.balance_after - item.operation_amount
            if not is_supported_walutomat_decimal(prior) or prior < _ZERO:
                return running, False
            running[item.currency] = prior
    return running, True


def _derive_target_balances_and_verify_chain(
    history: WalutomatHistoryWindowRead,
    venue_balances: Mapping[str, WalutomatBalanceEntry],
) -> tuple[dict[str, Decimal] | None, dict[str, Decimal] | None, bool]:
    """Derive whole-account balances at ``end_item_id`` and lower boundary, verifying chain."""
    totals = {currency: entry.total for currency, entry in venue_balances.items()}
    target_at_end, newer_ok = _step_balances_backwards(history.newer_rows, totals)
    if not newer_ok:
        return None, None, False
    seed_balances, window_ok = _step_balances_backwards(
        history.at_or_below_end_rows,
        target_at_end,
    )
    if not window_ok:
        return target_at_end, None, False
    if history.reached_genesis and any(
        amount != _ZERO
        for currency, amount in seed_balances.items()
        if currency not in history.truncated_currencies
    ):
        return target_at_end, seed_balances, False
    return target_at_end, seed_balances, True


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
    require_known_commission: bool,
) -> set[WalutomatScanRefusal]:
    """Check operation taxonomy and ``orderId`` presence on one history row."""
    refusals: set[WalutomatScanRefusal] = set()
    if item.operation_type == _MARKET_FX:
        if not is_venue_order_id(item.order_id):
            refusals.add("market_fx_missing_order_id")
        if not is_venue_order_id(item.transaction_id):
            refusals.add("market_fx_missing_transaction_id")
    elif item.operation_type == _COMMISSION:
        if not is_venue_order_id(item.order_id):
            refusals.add("commission_missing_order_id")
        elif (
            require_known_commission
            and item.order_id not in owned_order_ids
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
    classification_and_commission_scope: tuple[_CommandClassification, bool],
) -> tuple[set[WalutomatScanRefusal], bool]:
    """Check one history row for submit-ID, order-ID, and taxonomy refusals."""
    classification, require_known_commission = classification_and_commission_scope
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
    refusals |= _inspect_operation_order_id(
        item, owned_order_ids, external_market_fx_order_ids, require_known_commission
    )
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


def _deduplicated_observed_rows(
    history: WalutomatHistoryWindowRead | None,
) -> tuple[WalutomatTimestampedHistoryItem, ...]:
    """Collect every unique observed row across both ``unfiltered_rows`` and ``date_from_rows``."""
    if history is None:
        return ()
    seen_keys: set[tuple[object, ...]] = set()
    collected: list[WalutomatTimestampedHistoryItem] = []
    for entry in (*history.unfiltered_rows, *history.date_from_rows):
        key = _exact_history_entry_key(entry)
        if key not in seen_keys:
            seen_keys.add(key)
            collected.append(entry)
    return tuple(collected)


def _collect_unique_items_and_extra_tips(
    inspected_rows: Sequence[WalutomatTimestampedHistoryItem],
    tip_before: VenueAccountHistoryTip | None,
    tip_after: VenueAccountHistoryTip | None,
) -> tuple[tuple[VenueAccountHistoryItem, ...], tuple[VenueAccountHistoryItem, ...]]:
    """Collect unique history items across rows and any distinct bracketing tip items."""
    seen_item_keys: set[tuple[object, ...]] = set()
    unique_items: list[VenueAccountHistoryItem] = []
    for entry in inspected_rows:
        key = _exact_history_item_key(entry.item)
        if key not in seen_item_keys:
            seen_item_keys.add(key)
            unique_items.append(entry.item)
    extra_tip_items: list[VenueAccountHistoryItem] = []
    for tip in (tip_before, tip_after):
        if tip is None:
            continue
        for item in tip.items:
            key = _exact_history_item_key(item)
            if key not in seen_item_keys:
                seen_item_keys.add(key)
                unique_items.append(item)
                extra_tip_items.append(item)
    return tuple(unique_items), tuple(extra_tip_items)


def _boundary_rows(
    history: WalutomatHistoryWindowRead, since: datetime
) -> tuple[WalutomatTimestampedHistoryItem, ...]:
    """Collect only retained pre-window currency edges marked as API activity."""
    oldest = {row.item.currency: row.item.item_id for row in history.unfiltered_rows}
    return tuple(
        row
        for row in history.pre_since_rows(since)
        if row.item.ordered_by.startswith("API/") and row.item.item_id == oldest[row.item.currency]
    )


def _boundary_identity(item: VenueAccountHistoryItem) -> tuple[str | None, str | None, str | None]:
    """Keep transaction, native order and submission identities in their own namespaces."""
    return item.transaction_id, item.order_id, item.submit_id


def walutomat_boundary_target(
    history: WalutomatHistoryWindowRead, since: datetime
) -> tuple[str, datetime] | None:
    """Choose one candidate for an additional read without granting ownership.

    Both active currencies must have a retained API edge below every in-window
    ID. A fee in the received currency can mask the preceding market credit
    when the ordinary read stops at that currency's most recent old row.

    Args:
        history: The primary tip-pinned scan.
        since: Inclusive start of the primary scan.

    Returns:
        The native order and an earlier UTC bound, or no candidate.
    """
    if since.utcoffset() is None or not history.date_from_complete or history.newer_rows:
        return None
    rows = _boundary_rows(history, since)
    current = history.in_window_rows(since)
    if len(rows) != 2 or not current:
        return None
    one, two = (entry.item for entry in rows)
    if (
        {one.operation_type, two.operation_type} != {_MARKET_FX, _COMMISSION}
        or one.currency == two.currency
        or one.ordered_by != two.ordered_by
        or _boundary_identity(one) != _boundary_identity(two)
        or not all(is_venue_order_id(value) for value in _boundary_identity(one))
        or max(one.item_id, two.item_id) >= min(entry.item.item_id for entry in current)
    ):
        return None
    earliest = min(entry.occurred_at.astimezone(UTC) for entry in rows)
    if earliest.year == 1:
        return None
    return str(one.order_id), earliest.replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=1)


def _boundary_overlaps_local(
    population: SpotOwnedOrderPopulation, order: WalutomatBoundaryOrder
) -> bool:
    """Reject even a partial link to owned, blocked or excluded local activity."""
    native = order.legs.order_id
    submission = order.submit_id
    if native in population["owned_order_ids"] | population["blocked_order_ids"]:
        return True
    if submission in population["excluded_client_order_ids"]:
        return True
    if any(row["exchange_order_id"] == native for row in population["resolved_orders"]):
        return True
    return any(
        command["exchange_order_id"] == native
        or submission in (command["client_order_id"], command["venue_client_id"])
        for command in population["commands"]
    )


def _boundary_history_agrees(
    primary: WalutomatHistoryWindowRead,
    extended: WalutomatHistoryWindowRead,
    scan_input: WalutomatVenueScanInput,
    earlier: datetime,
) -> bool:
    """Require independent walks, identical retained rows, one tip and exact balances."""
    if extended.end_item_id != primary.end_item_id or scan_input.venue_balances is None:
        return False
    widened = replace(scan_input, history=extended, since=earlier, boundary=None)
    if not _payload_is_well_formed(widened) or not _history_structure_valid(widened, earlier):
        return False
    trimmed, _ = trim_history_to_pre_since_edge(
        extended.unfiltered_rows, primary.end_item_id, scan_input.since
    )
    if tuple(map(_exact_history_entry_key, trimmed)) != tuple(
        map(_exact_history_entry_key, primary.unfiltered_rows)
    ):
        return False
    _, _, continuous = _derive_target_balances_and_verify_chain(extended, scan_input.venue_balances)
    return continuous


def _boundary_totals_match(
    rows: Sequence[WalutomatTimestampedHistoryItem], legs: VenueOrderFillLegs
) -> bool:
    """Match one fee and the two signed amounts against the complete venue order."""
    totals = (legs.bought_amount, legs.sold_amount, legs.commission_amount)
    if not all(is_supported_walutomat_decimal(amount) and amount > _ZERO for amount in totals):
        return False
    if (
        legs.bought_currency == legs.sold_currency
        or legs.commission_currency != legs.bought_currency
    ):
        return False
    return {(r.item.operation_type, r.item.currency, r.item.operation_amount) for r in rows} == {
        (_MARKET_FX, legs.bought_currency, legs.bought_amount),
        (_MARKET_FX, legs.sold_currency, legs.sold_amount.copy_negate()),
        (_COMMISSION, legs.commission_currency, legs.commission_amount.copy_negate()),
    }


def _boundary_group_matches(
    history: WalutomatHistoryWindowRead,
    evidence: WalutomatBoundaryEvidence,
    since: datetime,
    earlier: datetime,
) -> bool:
    """Require a single prior, settled exchange without a reused identifier or later effect."""
    first = _boundary_rows(history, since)[0].item
    order = evidence.order
    if (
        first.order_id != order.legs.order_id
        or first.submit_id != order.submit_id
        or order.submitted_at.utcoffset() is None
        or order.updated_at.utcoffset() is None
        or not order.submitted_at <= order.updated_at < since
    ):
        return False
    related = tuple(
        row
        for row in evidence.history.unfiltered_rows
        if row.item.transaction_id == first.transaction_id
        or row.item.order_id == first.order_id
        or row.item.submit_id == first.submit_id
    )
    floor = min(row.item.item_id for row in history.in_window_rows(since))
    return (
        len(related) == 3
        and all(
            _boundary_identity(row.item) == _boundary_identity(first)
            and row.item.ordered_by == first.ordered_by
            and not row.item.correcting_entry
            and earlier <= row.occurred_at < since
            and row.item.item_id < floor
            for row in related
        )
        and _boundary_totals_match(related, order.legs)
    )


def _verified_boundary_items(
    scan_input: WalutomatVenueScanInput, since: datetime
) -> frozenset[int]:
    """Qualify two exact edge rows only, without expanding the owned order population."""
    history = scan_input.history
    evidence = scan_input.boundary
    if history is None or evidence is None or scan_input.active_orders != ():
        return frozenset()
    target = walutomat_boundary_target(history, since)
    if target is None or _boundary_overlaps_local(scan_input.population, evidence.order):
        return frozenset()
    _, earlier = target
    if not _boundary_history_agrees(history, evidence.history, scan_input, earlier):
        return frozenset()
    if not _boundary_group_matches(history, evidence, since, earlier):
        return frozenset()
    return frozenset(row.item.item_id for row in _boundary_rows(history, since))


def _pre_since_fx_boundary_ids(
    history: WalutomatHistoryWindowRead, since_utc: datetime
) -> set[int]:
    """Find retained currency edges whose counter-leg could have been omitted.

    IDs descend even when timestamps do not. An older timestamp in the middle
    of a currency's history does not place that row at the retained edge. At
    genesis, only truncation of another currency can hide the counter-leg.

    Args:
        history: Retained descending account history and its truncation evidence.
        since_utc: Inclusive lower bound of the scan.

    Returns:
        Pre-window edge item IDs whose counter-legs could lie outside retained rows.
    """
    oldest_by_currency = {row.item.currency: row.item.item_id for row in history.unfiltered_rows}
    return {
        row.item.item_id
        for row in history.pre_since_rows(since_utc)
        if row.item.item_id == oldest_by_currency[row.item.currency]
        and (
            not history.reached_genesis or bool(history.truncated_currencies - {row.item.currency})
        )
    }


def _single_leg_allowed_item_ids(
    scan_input: WalutomatVenueScanInput,
    since_utc: datetime,
    extra_tip_items: Sequence[VenueAccountHistoryItem],
) -> frozenset[int]:
    """Return ``item_id``s whose ``MARKET_FX`` partner leg can lie outside the scan."""
    allowed: set[int] = {item.item_id for item in extra_tip_items}
    history = scan_input.history
    if history is None or not history.unfiltered_rows:
        return frozenset(allowed)
    rows = history.unfiltered_rows
    tip_after = scan_input.tip_after
    if tip_after is None or tip_after.item_id > rows[0].item.item_id:
        allowed.add(rows[0].item.item_id)
    allowed.update(_pre_since_fx_boundary_ids(history, since_utc))
    if not history.reached_before_since and not history.reached_genesis:
        allowed.add(rows[-1].item.item_id)
        if not history.date_from_complete and history.date_from_rows:
            allowed.add(history.date_from_rows[-1].item.item_id)
    return frozenset(allowed)


def _fx_transaction_group_is_valid(
    legs: Sequence[VenueAccountHistoryItem],
    single_leg_allowed_item_ids: frozenset[int],
) -> bool:
    """Return whether observed ``MARKET_FX`` legs sharing one ``transaction_id`` cohere."""
    if (
        len(legs) > 2
        or len({leg.item_id for leg in legs}) != len(legs)
        or len({leg.currency for leg in legs}) != len(legs)
        or len({leg.order_id for leg in legs}) > 1
        or len({leg.submit_id for leg in legs}) > 1
        or len({leg.ordered_by for leg in legs}) > 1
    ):
        return False
    if len(legs) == 1:
        return legs[0].item_id in single_leg_allowed_item_ids
    first_amt = legs[0].operation_amount
    second_amt = legs[1].operation_amount
    if not (
        is_supported_walutomat_decimal(first_amt) and is_supported_walutomat_decimal(second_amt)
    ):
        return False
    return (first_amt > _ZERO and second_amt < _ZERO) or (first_amt < _ZERO and second_amt > _ZERO)


def _inspect_market_fx_transactions(
    items: Sequence[VenueAccountHistoryItem],
    single_leg_allowed_item_ids: frozenset[int],
) -> set[WalutomatScanRefusal]:
    """Validate that observed ``MARKET_FX`` ``transaction_id`` groups have both legs unless bounded."""
    by_tx: dict[str, list[VenueAccountHistoryItem]] = {}
    for item in items:
        if item.operation_type == _MARKET_FX and is_venue_order_id(item.transaction_id):
            by_tx.setdefault(item.transaction_id, []).append(item)
    if any(
        not _fx_transaction_group_is_valid(legs, single_leg_allowed_item_ids)
        for legs in by_tx.values()
    ):
        return {"market_fx_transaction_inconsistent"}
    return set()


def _count_history_attribution(
    counts: _HistoryAttributionTally,
    item: VenueAccountHistoryItem,
    refusals: set[WalutomatScanRefusal],
    *,
    occurred_at: datetime | None,
    window: tuple[datetime, int | None],
) -> None:
    """Group the attribution refusals of one distinct row without affecting its verdict."""
    attribution = tuple(sorted(refusals & _ATTRIBUTION_REFUSALS))
    if not attribution:
        return
    utc_day = ""
    scope = "tip_only"
    if occurred_at is not None:
        since_utc, end_item_id = window
        scope = "unknown_time"
        if occurred_at.utcoffset() is not None:
            instant = occurred_at.astimezone(UTC)
            utc_day = instant.date().isoformat()
            scope = "before_window" if instant < since_utc else "in_window"
        if end_item_id is not None and item.item_id > end_item_id:
            scope = "newer_than_tip"
    operation = item.operation_type if item.operation_type in _ATTRIBUTION_OPERATIONS else "UNKNOWN"
    counts.groups[_HistoryAttributionKey(scope, operation, utc_day, attribution)] += 1
    counts.transactions.record(item.transaction_id)
    counts.orders.record(item.order_id)
    counts.submissions.record(item.submit_id)


def _inspect_rows_and_active_orders(
    scan_input: WalutomatVenueScanInput,
    since_utc: datetime,
    classification: _CommandClassification,
    verified_boundary: frozenset[int],
) -> _RowInspection:
    """Inspect all observed rows (newer, in-window, pre-since, dateFrom, tips) and orders."""
    history = scan_input.history
    population = scan_input.population
    owned_order_ids = population["owned_order_ids"]
    blocked_order_ids = population["blocked_order_ids"]
    in_window_rows = () if history is None else history.in_window_rows(since_utc)
    reached_genesis = False if history is None else history.reached_genesis
    refusals: set[WalutomatScanRefusal] = set()
    calibrated, control_ok = _calibrate_owned_orders(
        in_window_rows, owned_order_ids, classification.settled_by_order_id
    )
    if not control_ok:
        refusals.add("control_submit_id_echo_unproven")
    inspected_rows = _deduplicated_observed_rows(history)
    unique_items, extra_tip_items = _collect_unique_items_and_extra_tips(
        inspected_rows,
        scan_input.tip_before,
        scan_input.tip_after,
    )
    external_market_fx_order_ids = frozenset(
        item.order_id
        for item in unique_items
        if item.operation_type == _MARKET_FX
        and is_venue_order_id(item.order_id)
        and item.order_id not in owned_order_ids
    )
    external_market_fx_timestamps_utc = tuple(
        entry.occurred_at.astimezone(UTC).isoformat().replace("+00:00", "Z")
        for entry in in_window_rows
        if entry.item.operation_type == _MARKET_FX and entry.item.order_id not in owned_order_ids
    )
    external_with_submit_id = 0
    attribution_counts = _HistoryAttributionTally()
    window = (since_utc, None if history is None else history.end_item_id)
    for entry in inspected_rows:
        in_or_above_since = (
            entry.occurred_at.tzinfo is not None and entry.occurred_at.astimezone(UTC) >= since_utc
        )
        row_refusals, ext_submit = _inspect_single_history_row(
            entry.item,
            owned_order_ids,
            blocked_order_ids,
            external_market_fx_order_ids,
            (classification, reached_genesis or in_or_above_since),
        )
        if entry.item.item_id in verified_boundary:
            row_refusals.difference_update(
                ("api_attributed_unknown_order_id", "foreign_or_unknown_submit_id_on_venue")
            )
        refusals |= row_refusals
        _count_history_attribution(
            attribution_counts,
            entry.item,
            row_refusals,
            occurred_at=entry.occurred_at,
            window=window,
        )
        if ext_submit:
            external_with_submit_id += 1
    for tip_item in extra_tip_items:
        tip_refusals, tip_ext_submit = _inspect_single_history_row(
            tip_item,
            owned_order_ids,
            blocked_order_ids,
            external_market_fx_order_ids,
            (classification, True),
        )
        refusals |= tip_refusals
        _count_history_attribution(
            attribution_counts,
            tip_item,
            tip_refusals,
            occurred_at=None,
            window=window,
        )
        if tip_ext_submit:
            external_with_submit_id += 1
    single_leg_allowed = _single_leg_allowed_item_ids(scan_input, since_utc, extra_tip_items)
    refusals |= _inspect_market_fx_transactions(unique_items, single_leg_allowed)
    active_refusals, active_ext_submit = _inspect_active_orders(
        scan_input.active_orders, owned_order_ids, blocked_order_ids, classification
    )
    refusals |= active_refusals
    external_with_submit_id += active_ext_submit
    return _RowInspection(
        verified_boundary_row_count=len(verified_boundary),
        calibrated_owned_order_count=calibrated,
        external_market_fx_row_count=len(external_market_fx_timestamps_utc),
        external_market_fx_timestamps_utc=external_market_fx_timestamps_utc,
        external_rows_with_submit_id_count=external_with_submit_id,
        history_attribution_counts=tuple(sorted(attribution_counts.groups.items())),
        history_attribution_identifier_counts=attribution_counts.identifier_counts(),
        refusals=frozenset(refusals),
    )


def _canonical_candidate_evidence(
    candidate: SpotNeverSubmittedCandidate | None,
) -> JsonObject | None:
    """Serialize all candidate versions, events, order counts, and audit timestamps."""
    if candidate is None:
        return None
    audit = candidate["audit"]
    return {
        "audit": {
            "attempt_count": audit["attempt_count"],
            "created_at": _canonical_dt(audit["created_at"]),
            "dispatched_at": _canonical_dt(audit["dispatched_at"]),
            "instrument": audit["instrument"],
            "last_error": audit["last_error"],
            "order_type": audit["order_type"],
            "price": None if audit["price"] is None else repr(audit["price"]),
            "quantity": repr(audit["quantity"]),
            "side": audit["side"],
            "terminal_at": _canonical_dt(audit["terminal_at"]),
        },
        "order_row_count": candidate["order_row_count"],
        "venue_events": [
            [
                event["id"],
                event["event_type"],
                event["command_public_id"],
                event["client_order_id"],
                event["exchange_order_id"],
                event["status"],
                event["error"],
                _canonical_dt(event["received_at"]),
            ]
            for event in candidate["venue_events"]
        ],
        "versions": [
            [
                version["row_id"],
                version["status"],
                version["exchange_order_id"],
                _canonical_dt(version["acked_at"]),
                version["open_ended"],
            ]
            for version in candidate["versions"]
        ],
    }


def _canonical_population_evidence(population: SpotOwnedOrderPopulation) -> JsonObject:
    """Serialize complete Order, lineage, exclusion, and TradeCommand snapshot evidence."""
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
                cmd["wallet_public_id"],
                cmd["mode"],
                cmd["exchange"],
                _canonical_dt(cmd["acked_at"]),
                _canonical_candidate_evidence(cmd["candidate"]),
            ]
            for cmd in sorted(
                population["commands"],
                key=lambda item: (item["public_id"], item["row_id"]),
            )
        ],
        "excluded_client_order_ids": list[JsonValue](
            sorted(population["excluded_client_order_ids"])
        ),
        "excluded_command_public_ids": list[JsonValue](
            sorted(population["excluded_command_public_ids"])
        ),
        "other_exchange_unidentified_orders": list[JsonValue](
            sorted(population["other_exchange_unidentified_orders"])
        ),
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
        "unresolved_lineage": [
            [
                fact["order_public_id"],
                fact["instrument_public_id"],
                fact["exchange_order_id"],
                fact["fact"],
            ]
            for fact in sorted(
                population["unresolved_lineage"],
                key=lambda item: (
                    item["order_public_id"],
                    item["instrument_public_id"],
                    item["exchange_order_id"] or "",
                    item["fact"],
                ),
            )
        ],
    }


def _canonical_history_item(item: VenueAccountHistoryItem) -> list[JsonValue]:
    """Serialize one typed history item deterministically for digest hashing."""
    return [
        item.item_id,
        item.operation_type,
        item.currency,
        _canonical_decimal(item.operation_amount),
        _canonical_decimal(item.balance_after),
        item.transaction_id,
        item.ordered_by,
        item.order_id,
        item.submit_id,
        item.correcting_entry,
    ]


def _canonical_history_row(entry: WalutomatTimestampedHistoryItem) -> list[JsonValue]:
    """Serialize one timestamped history row deterministically for digest hashing."""
    return [_canonical_dt(entry.occurred_at), *_canonical_history_item(entry.item)]


def _canonical_tip(tip: VenueAccountHistoryTip | None) -> JsonObject | None:
    """Serialize an optional bracketing history tip deterministically for digest hashing."""
    if tip is None:
        return None
    return {
        "item_id": tip.item_id,
        "items": [
            [_canonical_dt(item.occurred_at), *_canonical_history_item(item)] for item in tip.items
        ],
        "reached_genesis": tip.reached_genesis,
    }


def _canonical_decimal_map(values: Mapping[str, Decimal] | None) -> JsonObject | None:
    """Serialize an optional currency-to-Decimal mapping in canonical fixed-point."""
    if values is None:
        return None
    return {currency: _canonical_decimal(amount) for currency, amount in sorted(values.items())}


def _canonical_boundary(evidence: WalutomatBoundaryEvidence | None) -> JsonObject | None:
    """Bind the entire extended walk, including the hidden credit, without page boundaries."""
    if evidence is None:
        return None
    history = evidence.history
    order = evidence.order
    legs = order.legs
    return {
        "end": history.end_item_id,
        "end_found": history.end_item_found,
        "genesis": history.reached_genesis,
        "before": history.reached_before_since,
        "truncated": list[JsonValue](sorted(history.truncated_currencies)),
        "date_complete": history.date_from_complete,
        "rows": [_canonical_history_row(row) for row in history.unfiltered_rows],
        "dated": [_canonical_history_row(row) for row in history.date_from_rows],
        "closed_filled_order": [
            legs.order_id,
            order.submit_id,
            _canonical_dt(order.submitted_at),
            _canonical_dt(order.updated_at),
            legs.buy_sell,
            legs.bought_currency,
            _canonical_decimal(legs.bought_amount),
            legs.sold_currency,
            _canonical_decimal(legs.sold_amount),
            legs.commission_currency,
            _canonical_decimal(legs.commission_amount),
        ],
    }


def _population_digest(population: SpotOwnedOrderPopulation) -> str:
    """Use the scan's complete canonical command, audit, event, and lineage evidence."""
    encoded = json.dumps(
        _canonical_population_evidence(population),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _opening_binding(
    scan_input: WalutomatVenueScanInput, digest: str, end_item_id: int | None
) -> _WalutomatOpeningBinding | None:
    """Freeze the independently observable subset of a clean live scan at its current tip."""
    if (
        scan_input.mode != "live"
        or scan_input.since != WALUTOMAT_SCAN_SINCE
        or scan_input.credential_type != "rsa_pem"
        or scan_input.credential_public_id is None
        or scan_input.credential_revision_timestamp is None
        or end_item_id is None
        or not scan_input.venue_balances
    ):
        return None
    balances = sorted(scan_input.venue_balances.items())
    return _WalutomatOpeningBinding(
        scan_digest=digest,
        wallet_public_id=scan_input.wallet_public_id,
        mode=scan_input.mode,
        credential_public_id=scan_input.credential_public_id,
        credential_revision_timestamp=scan_input.credential_revision_timestamp,
        credential_type=scan_input.credential_type,
        end_item_id=end_item_id,
        population_digest=_population_digest(scan_input.population),
        totals=tuple((currency, entry.total) for currency, entry in balances),
        reserved=tuple((currency, entry.reserved) for currency, entry in balances),
    )


def _canonical_scan_bytes(
    scan_input: WalutomatVenueScanInput,
    context: _DigestContext,
) -> bytes:
    """Serialize the exact bytes that bind all proof rows, balances, and population."""
    history = scan_input.history
    proof_rows: list[JsonValue] = (
        []
        if history is None
        else [_canonical_history_row(entry) for entry in history.at_or_below_end_rows]
    )
    date_from_rows: list[JsonValue] = (
        []
        if history is None
        else [
            _canonical_history_row(entry)
            for entry in history.date_from_rows
            if history.end_item_id is not None and entry.item.item_id <= history.end_item_id
        ]
    )
    canonical_active: list[JsonValue] | None = None
    if scan_input.active_orders is not None:
        canonical_active = [
            [
                order.order_id,
                order.submit_id,
                _canonical_dt(order.submit_ts),
            ]
            for order in sorted(scan_input.active_orders, key=lambda item: item.order_id)
        ]
    observed_balances: JsonObject | None = None
    if scan_input.venue_balances is not None:
        observed_balances = {
            currency: [
                _canonical_decimal(entry.total),
                _canonical_decimal(entry.available),
                _canonical_decimal(entry.reserved),
            ]
            for currency, entry in sorted(scan_input.venue_balances.items())
        }
    payload: JsonObject = {
        "active_orders": canonical_active,
        "boundary_before_since_item_id": context.boundary_before_since_item_id,
        "boundary_evidence": _canonical_boundary(scan_input.boundary),
        "verified_boundary_row_count": context.inspection.verified_boundary_row_count,
        "calibrated_owned_order_count": context.inspection.calibrated_owned_order_count,
        "credential_public_id": scan_input.credential_public_id,
        "credential_revision_timestamp": _canonical_dt(scan_input.credential_revision_timestamp),
        "credential_type": scan_input.credential_type,
        "date_from_complete": False if history is None else history.date_from_complete,
        "date_from_rows_at_or_below_end": date_from_rows,
        "end_item_id": None if history is None else history.end_item_id,
        "external_market_fx_row_count": context.inspection.external_market_fx_row_count,
        "external_market_fx_timestamps_utc": list[JsonValue](
            context.inspection.external_market_fx_timestamps_utc
        ),
        "external_rows_with_submit_id_count": (
            context.inspection.external_rows_with_submit_id_count
        ),
        "history_rows_at_or_below_end": proof_rows,
        "mode": scan_input.mode,
        "observed_venue_balances": observed_balances,
        "population": _canonical_population_evidence(scan_input.population),
        "reached_before_since": False if history is None else history.reached_before_since,
        "reached_genesis": False if history is None else history.reached_genesis,
        "refusals": list[JsonValue](context.refusals),
        "schema": WALUTOMAT_SCAN_SCHEMA,
        "seed_balances_at_lower_boundary": _canonical_decimal_map(
            context.seed_balances_at_lower_boundary
        ),
        "since": _canonical_dt(scan_input.since),
        "statement_sources": dict[str, JsonValue](WALUTOMAT_STATEMENT_SOURCES),
        "target_balances_at_end_item_id": _canonical_decimal_map(context.target_balances_at_end),
        "tip_after": _canonical_tip(scan_input.tip_after),
        "tip_before": _canonical_tip(scan_input.tip_before),
        "tip_read_failed": scan_input.tip_read_failed,
        "truncated_currencies": (
            [] if history is None else list[JsonValue](sorted(history.truncated_currencies))
        ),
        "verdict": context.verdict,
        "wallet_public_id": scan_input.wallet_public_id,
    }
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    return encoded.encode("utf-8")


def _evaluate_history_and_balances(
    scan_input: WalutomatVenueScanInput,
    classification: _CommandClassification,
    since_utc: datetime,
    well_formed: bool,
) -> tuple[
    set[WalutomatScanRefusal],
    tuple[WalutomatTimestampedHistoryItem, ...],
    int | None,
    dict[str, Decimal] | None,
    dict[str, Decimal] | None,
    bool,
]:
    """Evaluate history contiguity, balance-chain continuity, and current-tip alignment."""
    refusals: set[WalutomatScanRefusal] = set()
    if scan_input.tip_read_failed:
        refusals.add("history_gap_or_incomplete")
    history = scan_input.history
    if history is None:
        refusals.add("history_gap_or_incomplete")
        refusals |= _check_refused_command_ages(
            classification.scan_required_commands, (), since_utc
        )
        return refusals, (), None, None, None, False
    tip_before_id = None if scan_input.tip_before is None else scan_input.tip_before.item_id
    tip_after_id = None if scan_input.tip_after is None else scan_input.tip_after.item_id
    in_window_rows = history.in_window_rows(since_utc)
    pre_since_rows = history.pre_since_rows(since_utc)
    boundary_id = pre_since_rows[0].item.item_id if pre_since_rows else None
    tips_match_head = _tips_match_history_head(scan_input, history.unfiltered_rows)
    is_current_tip = (
        tips_match_head
        and tip_before_id == tip_after_id == history.end_item_id
        and not history.newer_rows
    )
    if bool(history.newer_rows) or tip_after_id != history.end_item_id:
        refusals.add("pinned_end_behind_history_tip")
    target_balances: dict[str, Decimal] | None = None
    seed_balances: dict[str, Decimal] | None = None
    structure_ok = well_formed and _history_structure_valid(scan_input, since_utc)
    if not structure_ok:
        refusals.add("history_gap_or_incomplete")
    elif tip_before_id == tip_after_id and scan_input.venue_balances is not None:
        target_balances, seed_balances, chain_ok = _derive_target_balances_and_verify_chain(
            history, scan_input.venue_balances
        )
        if not chain_ok:
            refusals.add("history_balance_chain_mismatch")
    refusals |= _check_refused_command_ages(
        classification.scan_required_commands, in_window_rows, since_utc
    )
    return (
        refusals,
        in_window_rows,
        boundary_id,
        target_balances,
        seed_balances,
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
    report, _ = evaluate_walutomat_venue_scan_with_receipt(scan_input)
    return report


def evaluate_walutomat_venue_scan_with_receipt(
    scan_input: WalutomatVenueScanInput,
) -> tuple[WalutomatVenueScanReport, bytes]:
    """Evaluate one opening scan and keep the canonical input separate from its report.

    Args:
        scan_input: Pure bracketed venue reads and atomic owned-order population.

    Returns:
        Deterministic report and the sensitive canonical bytes covered by its digest.
    """
    well_formed = _payload_is_well_formed(scan_input)
    since_utc = (
        scan_input.since.astimezone(UTC)
        if scan_input.since.tzinfo is not None
        else WALUTOMAT_SCAN_SINCE
    )
    classification = _classify_population(
        scan_input.population,
        scan_input.wallet_public_id,
        scan_input.mode,
    )
    refusals: set[WalutomatScanRefusal] = set(classification.refusals)
    if not well_formed:
        refusals.add("malformed_venue_payload")
    if (
        not is_venue_order_id(scan_input.credential_public_id)
        or scan_input.credential_revision_timestamp is None
        or scan_input.credential_revision_timestamp.tzinfo is None
    ):
        refusals.add("credential_revision_unavailable")
    tip_before_id = None if scan_input.tip_before is None else scan_input.tip_before.item_id
    tip_after_id = None if scan_input.tip_after is None else scan_input.tip_after.item_id
    if tip_before_id != tip_after_id:
        refusals.add("venue_history_advanced")
    refusals |= _evaluate_balance_splits(scan_input.venue_balances)
    (
        history_refusals,
        in_window_rows,
        boundary_item_id,
        target_balances,
        seed_balances,
        is_current_tip,
    ) = _evaluate_history_and_balances(scan_input, classification, since_utc, well_formed)
    refusals |= history_refusals
    inspection = _inspect_rows_and_active_orders(
        scan_input,
        since_utc,
        classification,
        frozenset() if refusals else _verified_boundary_items(scan_input, since_utc),
    )
    refusals |= inspection.refusals
    ordered_refusals = tuple(sorted(refusals))
    reads_complete = not bool(refusals & _INCOMPLETE_READ_REFUSALS)
    verdict: WalutomatScanVerdict = (
        WALUTOMAT_REFUSED_VERDICT if ordered_refusals else WALUTOMAT_CLEAN_VERDICT
    )
    history = scan_input.history
    end_item_id = None if history is None else history.end_item_id
    canonical = _canonical_scan_bytes(
        scan_input,
        _DigestContext(
            verdict=verdict,
            refusals=ordered_refusals,
            boundary_before_since_item_id=boundary_item_id,
            target_balances_at_end=target_balances,
            seed_balances_at_lower_boundary=seed_balances,
            inspection=inspection,
        ),
    )
    digest = hashlib.sha256(canonical).hexdigest()
    report = WalutomatVenueScanReport(
        verified_boundary_row_count=inspection.verified_boundary_row_count,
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
        external_market_fx_timestamps_utc=inspection.external_market_fx_timestamps_utc,
        external_rows_with_submit_id_count=inspection.external_rows_with_submit_id_count,
        website_or_external_trades_carry_submit_id=(
            inspection.external_rows_with_submit_id_count > 0
        ),
        statement_sources=dict(WALUTOMAT_STATEMENT_SOURCES),
        history_attribution_counts=inspection.history_attribution_counts,
        history_attribution_identifier_counts=inspection.history_attribution_identifier_counts,
        _opening_binding=(
            _opening_binding(scan_input, digest, end_item_id)
            if verdict == WALUTOMAT_CLEAN_VERDICT and is_current_tip
            else None
        ),
    )
    return report, canonical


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
