"""Project Kraken Spot margin rollover postings into P&L timeline accruals.

Kraken charges a leveraged Spot position a rollover fee every four hours and
posts each charge to the account ledger. The margin ledger pass stores those
postings unchanged in ``venue_ledger_entries``. The trader books no estimate
for a live Kraken Spot position, so the postings are the only record of that
cost. This module reads them back as accrual-shaped rows for the timeline. It
stores nothing.

Rules of the projection:

1. Only ``rollover`` postings of the live ``kraken`` account count. A
   ``collateralconversion`` posting beside a rollover moves cash between two
   balances of the same account and is not a cost.
2. The cost of a posting is its fee minus its amount, at the posting's own
   ledger time. ``observed_at`` bounds what an earlier knowledge horizon sees.
3. The posting's ``refid`` is Kraken's ID of the trade that opened the
   position. The local fill that carries this ID in ``exec_id`` names the
   instrument. A posting without exactly one such instrument is unassigned: it
   is returned apart and charged to no instrument.
4. A fee in ``ZEUR`` or ``EURC`` counts as ``EUR`` one to one, as the margin
   reconciliation counts it. Every other asset takes its canonical ticker:
   ``ZUSD`` is ``USD``, and ``XXBT`` and ``XBT.F`` are ``BTC``. A fee in the
   traded coin therefore converts through the instrument's own price, and any
   other currency needs a proven rate.
5. Schedule estimates that an earlier release wrote to ``accrual_ledger`` for a
   live Kraken Spot position never count beside the venue's postings.
"""

import hashlib
import json
import math
from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_FLOOR
from decimal import Context
from decimal import Decimal
from decimal import InvalidOperation
from typing import Final
from uuid import UUID

from sqlalchemy import ColumnElement
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import not_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.kraken_spot_assets import normalize_kraken_spot_asset
from snapper.core.live_wallet_risk import spot_valuation_asset
from snapper.data.models import AccrualLedger
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import where_current_revision
from snapper.data.pnl_correction_state import IdAggregate
from snapper.data.repository_types import PnlTimelineAccrualRow
from snapper.data.repository_types import VenueHoldingCostRow
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

NATIVE_ROLLOVER_EXCHANGE: Final = "kraken"
"""The venue whose Spot ledger carries the rollover postings this module reads."""

_LIVE: Final = "live"
_ROLLOVER: Final = "rollover"
_EUR: Final = "EUR"
_EUR_ONE_TO_ONE: Final = frozenset({"ZEUR", "EURC"})
_LEGACY_FIAT: Final[Mapping[str, str]] = {
    "ZUSD": "USD",
    "ZGBP": "GBP",
    "ZJPY": "JPY",
    "ZCAD": "CAD",
    "ZAUD": "AUD",
}
"""Kraken's prefixed ledger codes of fiat currencies other than the euro.

``ZCHF`` is absent on purpose: it is the Frankencoin token, and Kraken's franc
is ``CHF``.
"""

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_CALENDAR_END_SECONDS: Final = Decimal(
    (datetime.max.replace(tzinfo=UTC) - _EPOCH) // timedelta(seconds=1) + 1
)
"""Unix seconds of the first instant a ``datetime`` cannot hold."""

_MICROSECONDS_PER_SECOND: Final = Decimal(1_000_000)
_ARITHMETIC: Final = Context(prec=128, traps=[])
"""Exact for two 64-character decimals and never raising; a result is checked instead."""

_IDENTITY_BASE: Final = 1 << 64
"""Keeps a posting identity above every 64-bit ``accrual_ledger`` row ID."""

_NO_ROWS: Final = IdAggregate(0, 0, 0, None)


class NativeRolloverPostingError(ValueError):
    """A stored rollover posting holds a time or an amount that cannot be charged."""


@dataclass(frozen=True, slots=True)
class NativeRolloverWindow:
    """The scope and bounds of one P&L accrual read.

    Attributes:
        wallet_public_id: Wallet of the read, in any UUID spelling.
        mode: Trading mode of the read. Only ``live`` has venue postings.
        as_of: Knowledge horizon and inclusive upper bound of the posting time.
        after_exclusive: Optional exclusive lower bound of the posting time.
        through: Optional inclusive upper bound of the posting time.
    """

    wallet_public_id: str
    mode: str
    as_of: datetime
    after_exclusive: datetime | None = None
    through: datetime | None = None


@dataclass(frozen=True, slots=True)
class RolloverCharge:
    """One rollover posting inside a read's window, before it has an instrument.

    Attributes:
        venue_posting_id: Kraken's ledger ID of the posting.
        refid: Kraken's ID of the trade that opened the charged position.
        accrued_at: Ledger time of the posting.
        cost: Fee minus amount, positive for a charge.
        asset: Canonical currency of the cost.
        observed_at: Instant the collector stored the posting.
    """

    venue_posting_id: str
    refid: str
    accrued_at: datetime
    cost: Decimal
    asset: str
    observed_at: datetime


@dataclass(frozen=True, slots=True)
class NativeRolloverProjection:
    """Rollover postings of one read, split by whether a local fill names the instrument.

    Attributes:
        assigned: Costs with an instrument, ordered by time and posting ID.
        unassigned: Costs no local fill explains, in the same order. They are
            charged to no instrument.
    """

    assigned: tuple[VenueHoldingCostRow, ...] = ()
    unassigned: tuple[VenueHoldingCostRow, ...] = ()


def estimated_rollover_exclusion(mode: str) -> tuple[ColumnElement[bool], ...]:
    """Exclude stored schedule estimates where only the venue's postings count.

    The trader once wrote a schedule estimate to ``accrual_ledger`` for every
    rollover boundary of a live Kraken Spot position. Those rows stay stored,
    but the venue's own postings are the cost, so the estimate is never added
    on top. Other modes, venues and accrual types keep every stored row.

    Args:
        mode: Trading mode of the accrual read.

    Returns:
        The extra ``accrual_ledger`` predicates of the read; empty unless the
        mode is ``live``.
    """
    if mode != _LIVE:
        return ()
    return (
        not_(
            and_(
                AccrualLedger.exchange == NATIVE_ROLLOVER_EXCHANGE,
                AccrualLedger.accrual_type == _ROLLOVER,
            )
        ),
    )


def ledger_wallet(window: NativeRolloverWindow) -> str | None:
    """Name the stored ledger scope of a read, if it has one.

    Args:
        window: Scope and bounds of the accrual read.

    Returns:
        The canonical wallet ID the ledger is stored under, or ``None`` when
        the mode is not ``live`` or the wallet is not a UUID.
    """
    if window.mode != _LIVE:
        return None
    try:
        return str(UUID(window.wallet_public_id))
    except ValueError:
        return None


def rollover_cost_asset(asset: str) -> str:
    """Translate the ledger asset of a rollover fee into a currency code.

    Args:
        asset: Asset code of the posting as Kraken spells it.

    Returns:
        ``EUR`` for ``ZEUR`` and ``EURC``; otherwise the canonical ticker, with
        a prefixed fiat code resolved, an Earn suffix dropped and a legacy
        Kraken alias resolved.
    """
    code = asset.strip().upper()
    if code in _EUR_ONE_TO_ONE:
        return _EUR
    fiat = _LEGACY_FIAT.get(code)
    if fiat is not None:
        return fiat
    return normalize_kraken_spot_asset(spot_valuation_asset(code))


def _finite_decimal(text: str) -> Decimal | None:
    """Parse venue decimal text as the ledger ingest does, or return None."""
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None
    return value if value.is_finite() else None


def _unreadable(posting: VenueLedgerEntryRecord, field: str) -> NativeRolloverPostingError:
    """Name the posting and the field that cannot be charged."""
    return NativeRolloverPostingError(
        f"unreadable_rollover_posting: venue_ledger_id={posting.venue_ledger_id} field={field}"
    )


def rollover_time(posting: VenueLedgerEntryRecord) -> datetime:
    """Convert a posting's ledger time exactly, cut to the microsecond.

    Args:
        posting: Stored rollover posting.

    Returns:
        The posting's ledger time in UTC.

    Raises:
        NativeRolloverPostingError: When the stored text is not a finite,
            non-negative number of Unix seconds inside the calendar.
    """
    seconds = _finite_decimal(posting.ledger_time_text)
    if seconds is None or seconds < 0 or seconds >= _CALENDAR_END_SECONDS:
        raise _unreadable(posting, "ledger_time_text")
    microseconds = _ARITHMETIC.multiply(seconds, _MICROSECONDS_PER_SECOND)
    return _EPOCH + timedelta(microseconds=int(microseconds.to_integral_value(ROUND_FLOOR)))


def rollover_cost(posting: VenueLedgerEntryRecord) -> Decimal:
    """Compute what a posting took from the account: its fee minus its amount.

    Args:
        posting: Stored rollover posting.

    Returns:
        The signed cost in the posting's asset; positive is a charge.

    Raises:
        NativeRolloverPostingError: When an amount is not a finite number or
            the cost is too large to be valued.
    """
    fee = _finite_decimal(posting.fee_text)
    if fee is None:
        raise _unreadable(posting, "fee_text")
    amount = _finite_decimal(posting.amount_text)
    if amount is None:
        raise _unreadable(posting, "amount_text")
    cost = _ARITHMETIC.subtract(fee, amount)
    if not cost.is_finite() or not math.isfinite(float(cost)):
        raise _unreadable(posting, "cost")
    return cost


def _is_visible_rollover(posting: VenueLedgerEntryRecord, wallet: str, as_of: datetime) -> bool:
    """Tell whether a posting is a rollover charge of this account known by ``as_of``."""
    return (
        posting.wallet_public_id == wallet
        and posting.exchange == NATIVE_ROLLOVER_EXCHANGE
        and posting.mode == _LIVE
        and posting.ledger_type == _ROLLOVER
        and posting.observed_at <= as_of
    )


def _in_window(accrued_at: datetime, window: NativeRolloverWindow) -> bool:
    """Apply the time bounds the ``accrual_ledger`` read applies to ``accrued_at``."""
    return (
        accrued_at <= window.as_of
        and (window.after_exclusive is None or accrued_at > window.after_exclusive)
        and (window.through is None or accrued_at <= window.through)
    )


def rollover_charges(
    postings: Iterable[VenueLedgerEntryRecord], window: NativeRolloverWindow
) -> tuple[RolloverCharge, ...]:
    """Select the rollover postings one read may charge.

    Args:
        postings: Stored ledger postings of any type and account.
        window: Scope and bounds of the accrual read.

    Returns:
        The live Kraken ``rollover`` postings of the wallet that were observed
        by ``window.as_of`` and fall inside its time bounds, ordered by ledger
        time and then by posting ID.

    Raises:
        NativeRolloverPostingError: When such a posting cannot be read.
    """
    wallet = ledger_wallet(window)
    if wallet is None:
        return ()
    charges: list[RolloverCharge] = []
    for posting in postings:
        if not _is_visible_rollover(posting, wallet, window.as_of):
            continue
        accrued_at = rollover_time(posting)
        if not _in_window(accrued_at, window):
            continue
        charges.append(
            RolloverCharge(
                venue_posting_id=posting.venue_ledger_id,
                refid=posting.refid,
                accrued_at=accrued_at,
                cost=rollover_cost(posting),
                asset=rollover_cost_asset(posting.asset),
                observed_at=posting.observed_at,
            )
        )
    return tuple(sorted(charges, key=lambda charge: (charge.accrued_at, charge.venue_posting_id)))


def assign_rollover_charges(
    wallet_public_id: str,
    charges: Iterable[RolloverCharge],
    instruments: Mapping[str, Collection[str]],
) -> NativeRolloverProjection:
    """Give every charge the instrument of the local fill its ``refid`` names.

    Args:
        wallet_public_id: Canonical wallet ID of the account.
        charges: Rollover postings of one read, in their final order.
        instruments: Instruments of the wallet's local fills, keyed by the
            Kraken trade ID each fill carries.

    Returns:
        The charges whose trade ID names exactly one instrument, and apart
        from them the charges it names none or several for.
    """
    assigned: list[VenueHoldingCostRow] = []
    unassigned: list[VenueHoldingCostRow] = []
    for charge in charges:
        named = instruments.get(charge.refid, ()) if charge.refid.strip() else ()
        instrument = next(iter(named)) if len(named) == 1 else None
        row: VenueHoldingCostRow = {
            "wallet_public_id": wallet_public_id,
            "exchange": NATIVE_ROLLOVER_EXCHANGE,
            "instrument_public_id": instrument,
            "accrual_type": _ROLLOVER,
            "accrued_at": charge.accrued_at,
            "cost": charge.cost,
            "asset": charge.asset,
            "venue_posting_id": charge.venue_posting_id,
            "observed_at": charge.observed_at,
        }
        (unassigned if instrument is None else assigned).append(row)
    return NativeRolloverProjection(tuple(assigned), tuple(unassigned))


def timeline_accrual_rows(costs: Iterable[VenueHoldingCostRow]) -> list[PnlTimelineAccrualRow]:
    """Shape venue holding costs as the accrual rows the timeline consumes.

    Args:
        costs: Holding costs a venue posted to a live account.

    Returns:
        One accrual row per cost that has an instrument, in the given order.
        An unassigned cost is charged to no instrument and yields no row.
    """
    rows: list[PnlTimelineAccrualRow] = []
    for cost in costs:
        instrument = cost["instrument_public_id"]
        if instrument is None:
            continue
        rows.append(
            {
                "instrument_public_id": instrument,
                "exchange": cost["exchange"],
                "mode": _LIVE,
                "accrual_type": cost["accrual_type"],
                "accrued_at": cost["accrued_at"],
                "amount": float(cost["cost"]),
                "amount_asset": cost["asset"],
            }
        )
    return rows


def merge_timeline_accruals(
    stored: list[PnlTimelineAccrualRow], costs: Iterable[VenueHoldingCostRow]
) -> list[PnlTimelineAccrualRow]:
    """Merge venue holding costs into the stored accrual rows of one read.

    Args:
        stored: Accrual rows read from ``accrual_ledger``, ordered by time.
        costs: Holding costs the venue posted, ordered by time.

    Returns:
        ``stored`` itself when no cost has an instrument. Otherwise all rows
        ordered by ``accrued_at``, with a venue cost after a stored row of the
        same instant and both kinds in their given order.
    """
    native = timeline_accrual_rows(costs)
    if not native:
        return stored
    return sorted([*stored, *native], key=lambda row: row["accrued_at"])


def _identity(cost: VenueHoldingCostRow) -> int:
    """Derive a row identity from everything the timeline reads of one cost."""
    content = json.dumps(
        [
            cost["exchange"],
            cost["venue_posting_id"],
            cost["instrument_public_id"],
            cost["accrual_type"],
            cost["accrued_at"].isoformat(),
            str(cost["cost"]),
            cost["asset"],
        ],
        separators=(",", ":"),
    )
    digest = hashlib.sha256(content.encode()).digest()
    return _IDENTITY_BASE + int.from_bytes(digest[:8], "big")


def holding_cost_fingerprint(costs: Iterable[VenueHoldingCostRow]) -> IdAggregate:
    """Fingerprint the venue holding costs one read charges.

    A stored ``accrual_ledger`` row is identified by its row ID. A venue cost
    has no such row, so its identity is derived from its content: the posting,
    the instrument it is charged to, its time, its cost and its asset. The
    identities lie above every 64-bit row ID. The aggregate therefore changes
    when a posting arrives late, when a late fill gives a posting an
    instrument, and when a posting loses its instrument, and it folds into the
    ``accrual_ledger`` aggregate without a new key in a stored certificate.

    Args:
        costs: Holding costs a venue posted to a live account.

    Returns:
        The aggregate over the costs that have an instrument; its latest
        timestamp is the latest ``observed_at`` among them.
    """
    charged = [cost for cost in costs if cost["instrument_public_id"] is not None]
    if not charged:
        return _NO_ROWS
    identities = [_identity(cost) for cost in charged]
    return IdAggregate(
        count=len(identities),
        id_sum=sum(identities),
        max_id=max(identities),
        max_timestamp=max(cost["observed_at"] for cost in charged),
    )


def _stored_rollovers(wallet: str, as_of: datetime) -> tuple[ColumnElement[bool], ...]:
    """Select an account's stored rollover postings known by ``as_of``."""
    return (
        VenueLedgerEntry.wallet_public_id == wallet,
        VenueLedgerEntry.exchange == NATIVE_ROLLOVER_EXCHANGE,
        VenueLedgerEntry.mode == _LIVE,
        VenueLedgerEntry.ledger_type == _ROLLOVER,
        VenueLedgerEntry.observed_at <= as_of,
    )


def _opening_fill_instruments(wallet: str, as_of: datetime) -> Select[str, str]:
    """Pair every rollover ``refid`` with the instruments of the fills that carry it.

    The order supplies the instrument through its current version, as the
    timeline's own execution read does, and must belong to the same account.
    """
    return (
        select(VenueLedgerEntry.refid, Order.instrument_public_id)
        .join(
            Execution,
            and_(
                Execution.exec_id == VenueLedgerEntry.refid,
                Execution.wallet_public_id == wallet,
                Execution.exchange == NATIVE_ROLLOVER_EXCHANGE,
                Execution.mode == _LIVE,
                where_current_revision(Execution.known_to),
                Execution.timestamp <= as_of,
            ),
        )
        .join(
            Order,
            and_(
                Order.public_id == Execution.order_public_id,
                Order.wallet_public_id == wallet,
                Order.mode == _LIVE,
                where_current_revision(Order.known_to),
            ),
        )
        .where(*_stored_rollovers(wallet, as_of))
        .distinct()
    )


def _record(row: VenueLedgerEntry) -> VenueLedgerEntryRecord:
    """Copy a stored posting into the detached record the projection reads."""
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


async def load_native_rollover_accruals(
    session: AsyncSession, window: NativeRolloverWindow
) -> NativeRolloverProjection:
    """Read the rollover charges Kraken posted inside one P&L accrual read.

    The posting read uses the account prefix of the ledger's identity index.
    Ledger time is venue text, so the time bounds are applied after the read.
    The fill lookup runs only when a posting falls inside the bounds.

    Args:
        session: Open session of the accrual read.
        window: Scope and bounds of the accrual read.

    Returns:
        The projected charges; empty for any mode but ``live`` and for a
        wallet without stored rollover postings.

    Raises:
        NativeRolloverPostingError: When a stored rollover posting in the
            window cannot be read.
    """
    wallet = ledger_wallet(window)
    if wallet is None:
        return NativeRolloverProjection()
    stored = await session.scalars(
        select(VenueLedgerEntry).where(*_stored_rollovers(wallet, window.as_of))
    )
    charges = rollover_charges([_record(row) for row in stored], window)
    if not charges:
        return NativeRolloverProjection()
    instruments: dict[str, set[str]] = {}
    for refid, instrument in await session.execute(_opening_fill_instruments(wallet, window.as_of)):
        instruments.setdefault(refid, set()).add(instrument)
    return assign_rollover_charges(wallet, charges, instruments)
