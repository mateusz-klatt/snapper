"""Bind immutable Kraken trade-group evidence to one offline cash comparison."""

import hashlib
import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import asdict
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import Decimal

from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_replay import CashTradeGroup
from snapper.core.json_types import JsonValue
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.adapters.kraken_timestamps import normalize_kraken_timestamp
from snapper.infrastructure.exchanges.kraken_ledger import _unix_decimal_to_utc
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup


@dataclass(frozen=True, slots=True)
class BoundSpotTradeGroups:
    """Keep replay memberships and the identity of the complete source proofs."""

    groups: tuple[CashTradeGroup, ...]
    source_digest: str | None


def spot_trade_postings(
    postings: tuple[VenueLedgerEntryRecord, ...], start: str, end: str
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Select the actual cash certificate interval, excluding native lower overfetch.

    Args:
        postings: Ordered native ledger evidence.
        start: Exclusive opening cutoff as native decimal seconds.
        end: Inclusive closing cutoff as native decimal seconds.

    Returns:
        The postings inside the certified interval, in their original order.
    """
    opening, closing = Decimal(start), Decimal(end)
    return tuple(row for row in postings if opening < Decimal(row.ledger_time_text) <= closing)


def spot_trade_group_gap(
    executions: tuple[LocalCashExecutionRow, ...],
    postings: tuple[VenueLedgerEntryRecord, ...],
    bound: BoundSpotTradeGroups,
) -> tuple[str, frozenset[str]] | None:
    """Prefer the first native ledger gap when local split candidates exist.

    Args:
        executions: Exact local fill prefix for the replay.
        postings: Independent ledger postings in the same interval.
        bound: Groups already proven in the same interval.

    Returns:
        One native reference and the known candidate orders, or None without a gap.
    """
    local_refs = {fill.refid for fill in executions}
    native_refs = {row.refid for row in postings}
    proven_members = {member for group in bound.groups for member in group.member_refids}
    proven_aggregates = {group.aggregate_refid for group in bound.groups}
    order_counts = Counter(
        fill.venue_order_id
        for fill in executions
        if fill.venue_order_id
        and fill.refid not in native_refs
        and fill.refid not in proven_members
    )
    candidates = frozenset(order for order, count in order_counts.items() if count > 1)
    if not candidates:
        return None
    for row in postings:
        if (
            row.ledger_type in {"trade", "margin"}
            and row.refid not in local_refs
            and row.refid not in proven_aggregates
        ):
            return row.refid, candidates
    return None


def _raw_decimal(value: str | None) -> Decimal:
    """Reject missing exact values rather than borrowing an aggregate field."""
    if value is None:
        raise ValueError("invalid_consolidated_trade_evidence")
    return Decimal(value)


def _execution_time_agrees(executed_at: datetime | None, native_time: Decimal) -> bool:
    """Compare against the exact REST time or a supported Kraken ISO millisecond.

    Kraken may display the next microsecond when an exact decimal time has
    more than six fractional digits. The display can cross a millisecond
    boundary before the WebSocket parser floors it to that millisecond.
    """
    if executed_at is None:
        return True
    native = _unix_decimal_to_utc(native_time)
    if native is None:
        return False
    if executed_at in (native, normalize_kraken_timestamp(native.isoformat())):
        return True
    display_time = native_time.quantize(Decimal("0.000001"), rounding=ROUND_CEILING)
    display = _unix_decimal_to_utc(display_time)
    return display is not None and executed_at == normalize_kraken_timestamp(display.isoformat())


def bind_spot_trade_groups(
    proofs: tuple[KrakenSpotTradeGroup, ...],
    executions: tuple[LocalCashExecutionRow, ...],
    native_pairs: Mapping[str, JsonValue],
) -> BoundSpotTradeGroups:
    """Match every native member to an exact raw execution from the certified prefix.

    Args:
        proofs: Already scoped immutable evidence from the private Kraken reads.
        executions: Local fills in the verified execution prefix.
        native_pairs: Native pair metadata, keyed by local instrument.

    Returns:
        Accounting aliases and a digest of the proofs supporting them.

    Raises:
        ValueError: If a native member conflicts with the exact local execution.
    """
    if not proofs:
        return BoundSpotTradeGroups((), None)
    fills = {fill.refid: fill for fill in executions}
    bound = []
    for proof in proofs:
        for part in proof.members:
            fill = fills.get(part.trade_id)
            if fill is None:
                raise ValueError("invalid_consolidated_trade_evidence")
            pair = native_pairs.get(fill.instrument)
            if (
                not isinstance(pair, dict)
                or pair.get("rest_id") != proof.pair
                or fill.venue_order_id != proof.order_id
                or fill.side != proof.side
                or (fill.leverage if fill.leverage is not None else 0) != proof.leverage
                or fill.numeric_provenance != "venue_raw"
                or fill.trade_id not in {None, part.trade_id, str(part.trade_number)}
                or not _execution_time_agrees(fill.executed_at, part.time)
                or _raw_decimal(fill.size_decimal) != part.volume
                or _raw_decimal(fill.counter_amount_decimal) != part.cost
                or _raw_decimal(fill.fee_decimal) != part.fee
            ):
                raise ValueError("invalid_consolidated_trade_evidence")
        bound.append(
            CashTradeGroup(
                proof.aggregate_trade_id,
                tuple(part.trade_id for part in proof.members),
                proof.ledger_ids,
                trade_time=proof.time,
            )
        )
    canonical = json.dumps([asdict(proof) for proof in proofs], default=str, sort_keys=True)
    return BoundSpotTradeGroups(tuple(bound), hashlib.sha256(canonical.encode()).hexdigest())
