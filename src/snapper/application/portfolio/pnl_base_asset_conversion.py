"""Instrument-anchored two-step base-asset conversion for P&L timelines.

When a fee or accrual is denominated in an instrument's own base asset (for
example a ``BTC`` fee on ``BTC-EUR`` or an ``ETH`` accrual on ``ETH-EUR``) and
no direct pinned ``BASE -> valuation_ccy`` FX plane exists (for example when
valuing in ``PLN`` or in a real database where crypto pairs are not ``forex``
symbols), this module converts the flow through two explicitly proven legs:

1. ``BASE -> QUOTE`` via the instrument's own finalized 1m candle stream
   (exact on exact reads; carried within :data:`FX_CARRY_BOUND` on carried
   reads, never carrying across a conflicted or invalid exact minute).
2. ``QUOTE -> valuation_ccy`` via the series's pinned FX book (identity when
   ``QUOTE == valuation_ccy``).

Direct one-hop FX conversions always run first and remain bit-identical when
available. A direct contradiction at an exact minute is never bypassed, and
currencies other than the instrument's own proven base asset are never
triangulated.
"""

import math
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from typing import Protocol
from typing import cast

from snapper.application.portfolio.fx_rates import CarriedConversion
from snapper.application.portfolio.fx_rates import FxCarryBook
from snapper.application.portfolio.fx_rates import FxPairKey
from snapper.application.portfolio.fx_rates import FxRateKey
from snapper.application.portfolio.fx_rates import FxRateMap
from snapper.application.portfolio.fx_rates import FxVenueMap
from snapper.application.portfolio.fx_rates import build_fx_carry_book
from snapper.application.portfolio.fx_rates import currency_pair_key
from snapper.application.portfolio.fx_rates import exact_fx_book
from snapper.application.portfolio.pnl_carry import CARRY_ANCHOR_LIMIT
from snapper.application.portfolio.pnl_carry import FX_CARRY_READ_STEPS
from snapper.application.portfolio.pnl_carry import carry_serves
from snapper.application.portfolio.pnl_carry import fx_gap_anchors
from snapper.application.portfolio.pnl_carry import read_windows
from snapper.application.portfolio.pnl_fx_replay_state import _FxInstrumentRequirements
from snapper.application.portfolio.pnl_fx_replay_state import _FxMinuteRequirements
from snapper.application.portfolio.pnl_timeline import PnlCarriedInput
from snapper.application.portfolio.pnl_timeline import canonical_carried_inputs
from snapper.core.numeric import is_exact_zero
from snapper.core.numeric import is_positive_finite
from snapper.data.repository import Repository
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlFxRatePlane
from snapper.data.repository_types import PnlTimelineAccrualRow
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PnlTimelineOpeningExecutionRow


class FxEvidenceLookup(Protocol):
    """Minimal read-only FX evidence interface needed for fallback detection."""

    @property
    def book(self) -> FxCarryBook:
        """Return the active exact or carried FX conversion book.

        Returns:
            The series FX conversion book.
        """

    @property
    def observed_direct_pairs(self) -> frozenset[FxPairKey]:
        """Return unordered currency pairs with any candidate direct FX evidence.

        Returns:
            Unordered currency pairs observed in candidate direct FX rows.
        """

    def venues_at(self, instrument_public_id: str, minute: datetime) -> FxVenueMap:
        """Return the pinned FX planes for one instrument at one exact minute.

        Args:
            instrument_public_id: Consuming instrument identifier.
            minute: Floored UTC conversion minute.

        Returns:
            Mapping from unordered currency pair to pinned oriented plane.
        """


@dataclass(frozen=True, slots=True)
class InstrumentBaseAnchor:
    """Instrument-owned ``BASE -> QUOTE`` candle book for one proven instrument.

    Attributes:
        plane: Exact ``(base_currency, quote_currency, source_exchange)`` plane.
        book: Exact or carried conversion book built solely from the
            instrument's own finalized 1m candles.
    """

    plane: PnlFxRatePlane
    book: FxCarryBook


@dataclass(frozen=True, slots=True)
class FlowAmountInput:
    """One fee or accrual flow amount to value in the requested currency.

    Attributes:
        instrument_public_id: Owning instrument identifier.
        amount: Signed raw flow amount.
        from_currency: Recorded denomination of ``amount``.
        rate_minute: Floored UTC minute whose closing bar prices the flow.
    """

    instrument_public_id: str
    amount: float
    from_currency: str
    rate_minute: datetime


@dataclass(frozen=True, slots=True)
class FlowConversionContext:
    """Conversion inputs shared across direct and two-step flow valuation.

    Attributes:
        valuation_ccy: Target series valuation currency.
        fx_book: Series exact or carried FX book.
        venues: Pinned FX venue map for the flow's instrument and minute.
        anchor: Optional instrument-owned ``BASE -> QUOTE`` candle anchor.
        observed_direct_pairs: Unordered currency pairs that already have
            candidate direct FX plane evidence (authoritative even on gaps or
            contradictions).
    """

    valuation_ccy: str
    fx_book: FxCarryBook
    venues: FxVenueMap | None
    anchor: InstrumentBaseAnchor | None = None
    observed_direct_pairs: frozenset[FxPairKey] = frozenset()


@dataclass(frozen=True, slots=True)
class BaseAssetConversionOutcome:
    """Result and provenance of converting one fee or accrual flow.

    Attributes:
        amount: Finite converted amount in ``valuation_ccy``, or ``None`` when
            conversion failed closed.
        carried_inputs: Canonical carried-input disclosures for any carried leg.
        used_anchor_plane: Instrument-owned ``(base, quote, exchange)`` plane
            when the two-step fallback succeeded, otherwise ``None``.
        failure_from_currency: Source currency of the failing leg for diagnostics.
        failure_to_currency: Target currency of the failing leg for diagnostics.
        failure_rates: Exact rate map backing the failing leg for diagnostics.
        failure_venues: Pinned venue map backing the failing leg for diagnostics.
    """

    amount: float | None
    carried_inputs: tuple[PnlCarriedInput, ...]
    used_anchor_plane: PnlFxRatePlane | None
    failure_from_currency: str
    failure_to_currency: str
    failure_rates: FxRateMap
    failure_venues: FxVenueMap | None


@dataclass(frozen=True, slots=True)
class BaseAssetAnchorLoadRequest:
    """Inputs required to load instrument-owned Leg-1 candles on demand.

    Attributes:
        anchor_ref_by_instrument: Proven symbol references keyed by instrument.
        mark_candles: Finalized 1m mark candles already loaded for the window.
        trusted_mark_instruments: Instruments already covered by ``mark_candles``.
        mark_from_time: Inclusive series start anchoring ``mark_candles``.
        mark_to_time: Inclusive series end anchoring ``mark_candles``.
        as_of: Knowledge horizon threading every repository read.
        carry_valuation: Whether missing exact Leg-1 minutes may carry back.
    """

    anchor_ref_by_instrument: Mapping[str, InstrumentSymbolRefRow]
    mark_candles: Sequence[PnlTimelineCandleRow]
    trusted_mark_instruments: frozenset[str]
    mark_from_time: datetime
    mark_to_time: datetime
    as_of: datetime
    carry_valuation: bool


@dataclass(frozen=True, slots=True)
class UnresolvedBaseAssetRequest:
    """Inputs for identifying unresolved base-asset fee and accrual minutes.

    Attributes:
        execution_rows: Replayed scope executions passed to conversion.
        accrual_rows: Loaded scope accruals passed to conversion.
        anchor_ref_by_instrument: Proven symbol references keyed by instrument.
        valuation_ccy: Target series valuation currency.
    """

    execution_rows: Sequence[PnlTimelineOpeningExecutionRow]
    accrual_rows: Sequence[PnlTimelineAccrualRow]
    anchor_ref_by_instrument: Mapping[str, InstrumentSymbolRefRow]
    valuation_ccy: str


def _plane_label(plane: PnlFxRatePlane) -> str:
    """Format an oriented plane label matching the series carried-input contract."""
    return f"{plane[0]}/{plane[1]}@{plane[2]}"


def _carried_input_for(
    instrument_public_id: str,
    conversion: CarriedConversion | None,
) -> PnlCarriedInput | None:
    """Return one carried-input disclosure when a conversion reached back."""
    rate = None if conversion is None else conversion.rate
    if rate is None or rate.age_minutes == 0:
        return None
    return PnlCarriedInput(
        instrument_public_id=instrument_public_id,
        role="event",
        source_minute=rate.source_minute,
        age_minutes=rate.age_minutes,
        source_plane=_plane_label(rate.plane),
    )


def has_direct_exact_contradiction(
    from_currency: str,
    valuation_ccy: str,
    rate_minute: datetime,
    fx_book: FxCarryBook,
    venues: FxVenueMap | None,
) -> bool:
    """Return whether a pinned direct plane observed contradictory evidence at ``rate_minute``.

    Args:
        from_currency: Original flow currency.
        valuation_ccy: Target valuation currency.
        rate_minute: Exact conversion minute.
        fx_book: Series exact or carried FX book.
        venues: Consumer-pinned planes for this instrument and minute.

    Returns:
        ``True`` when the pinned direct plane has an exact entry at
        ``rate_minute`` (meaning a failed direct conversion was a contradiction,
        invalid close, or overflow rather than an absent rate).
    """
    plane = None if venues is None else venues.get(currency_pair_key(from_currency, valuation_ccy))
    return plane is not None and (*plane, rate_minute) in fx_book.exact


def _direct_outcome(
    flow: FlowAmountInput,
    context: FlowConversionContext,
    direct: CarriedConversion,
) -> BaseAssetConversionOutcome:
    """Wrap one successful direct conversion without invoking any fallback."""
    carried = _carried_input_for(flow.instrument_public_id, direct)
    return BaseAssetConversionOutcome(
        amount=direct.amount,
        carried_inputs=() if carried is None else (carried,),
        used_anchor_plane=None,
        failure_from_currency=flow.from_currency,
        failure_to_currency=context.valuation_ccy,
        failure_rates=context.fx_book.exact,
        failure_venues=context.venues,
    )


def _failure_outcome(
    from_currency: str,
    to_currency: str,
    rates: FxRateMap,
    venues: FxVenueMap | None,
) -> BaseAssetConversionOutcome:
    """Build a fail-closed conversion outcome carrying failing-leg diagnostics."""
    return BaseAssetConversionOutcome(
        amount=None,
        carried_inputs=(),
        used_anchor_plane=None,
        failure_from_currency=from_currency,
        failure_to_currency=to_currency,
        failure_rates=rates,
        failure_venues=venues,
    )


def convert_flow_amount(
    flow: FlowAmountInput,
    context: FlowConversionContext,
) -> BaseAssetConversionOutcome:
    """Convert one flow directly first, falling back to two-step base-asset anchoring.

    Args:
        flow: Flow amount, recorded currency, owning instrument, and minute.
        context: Target currency, series FX book, venue pins, and optional
            instrument-owned ``BASE -> QUOTE`` anchor.

    Returns:
        The converted amount and provenance, or a fail-closed outcome when no
        proven direct or instrument-anchored conversion exists.
    """
    direct = context.fx_book.convert(
        flow.amount,
        flow.from_currency,
        context.valuation_ccy,
        flow.rate_minute,
        context.venues,
    )
    if direct is not None:
        return _direct_outcome(flow, context, direct)
    anchor = context.anchor
    direct_pair = currency_pair_key(flow.from_currency, context.valuation_ccy)
    if (
        anchor is None
        or flow.from_currency != anchor.plane[0]
        or anchor.plane[0] == anchor.plane[1]
        or direct_pair in context.observed_direct_pairs
        or has_direct_exact_contradiction(
            flow.from_currency,
            context.valuation_ccy,
            flow.rate_minute,
            context.fx_book,
            context.venues,
        )
    ):
        return _failure_outcome(
            flow.from_currency,
            context.valuation_ccy,
            context.fx_book.exact,
            context.venues,
        )
    base_currency, quote_currency, _exchange = anchor.plane
    anchor_venues: FxVenueMap = {currency_pair_key(base_currency, quote_currency): anchor.plane}
    leg1 = anchor.book.convert(
        flow.amount,
        base_currency,
        quote_currency,
        flow.rate_minute,
        anchor_venues,
    )
    if leg1 is None:
        return _failure_outcome(base_currency, quote_currency, anchor.book.exact, anchor_venues)
    leg2 = context.fx_book.convert(
        leg1.amount,
        quote_currency,
        context.valuation_ccy,
        flow.rate_minute,
        context.venues,
    )
    if leg2 is None:
        return _failure_outcome(
            quote_currency,
            context.valuation_ccy,
            context.fx_book.exact,
            context.venues,
        )
    carried = canonical_carried_inputs(
        [
            entry
            for entry in (
                _carried_input_for(flow.instrument_public_id, leg1),
                _carried_input_for(flow.instrument_public_id, leg2),
            )
            if entry is not None
        ]
    )
    return BaseAssetConversionOutcome(
        amount=leg2.amount,
        carried_inputs=carried,
        used_anchor_plane=anchor.plane,
        failure_from_currency=flow.from_currency,
        failure_to_currency=context.valuation_ccy,
        failure_rates=context.fx_book.exact,
        failure_venues=context.venues,
    )


def _iter_base_asset_flow_candidates(
    request: UnresolvedBaseAssetRequest,
) -> list[tuple[str, InstrumentSymbolRefRow, str, datetime]]:
    """Collect nonzero base-asset fee and accrual minutes with proven anchor refs."""
    candidates: list[tuple[str, InstrumentSymbolRefRow, str, datetime]] = []
    for row in request.execution_rows:
        instrument_public_id = row["instrument_public_id"]
        ref = request.anchor_ref_by_instrument.get(instrument_public_id)
        if (
            ref is not None
            and (quote_currency := ref["quote_currency"]) is not None
            and ref["base_currency"] != quote_currency
            and math.isfinite(row["fee"])
            and not is_exact_zero(row["fee"])
            and row["fee_asset"] == ref["base_currency"]
            and row["fee_asset"] != request.valuation_ccy
        ):
            candidates.append(
                (
                    instrument_public_id,
                    ref,
                    quote_currency,
                    row["timestamp"].replace(second=0, microsecond=0),
                )
            )
    for accrual in request.accrual_rows:
        instrument_public_id = accrual["instrument_public_id"]
        ref = request.anchor_ref_by_instrument.get(instrument_public_id)
        if (
            ref is not None
            and (quote_currency := ref["quote_currency"]) is not None
            and ref["base_currency"] != quote_currency
            and math.isfinite(accrual["amount"])
            and not is_exact_zero(accrual["amount"])
            and accrual["amount_asset"] == ref["base_currency"]
            and accrual["amount_asset"] != request.valuation_ccy
        ):
            candidates.append(
                (
                    instrument_public_id,
                    ref,
                    quote_currency,
                    accrual["accrued_at"].replace(second=0, microsecond=0),
                )
            )
    return candidates


def unresolved_base_asset_minutes(
    request: UnresolvedBaseAssetRequest,
    fx_evidence: FxEvidenceLookup,
) -> dict[str, set[datetime]]:
    """Identify base-asset minutes lacking a direct FX rate without direct contradictions.

    Args:
        request: Replayed executions, accruals, proven anchor refs, and target
            valuation currency.
        fx_evidence: Initial direct FX evidence loaded for the series.

    Returns:
        Mapping from instrument identifier to minutes needing instrument-owned
        ``BASE -> QUOTE`` candles.
    """
    needed_leg1: dict[str, set[datetime]] = {}
    for instrument_public_id, ref, _quote_currency, rate_minute in _iter_base_asset_flow_candidates(
        request
    ):
        base_currency = ref["base_currency"]
        venues = fx_evidence.venues_at(instrument_public_id, rate_minute)
        direct_pair = currency_pair_key(base_currency, request.valuation_ccy)
        if (
            fx_evidence.book.resolve(
                base_currency,
                request.valuation_ccy,
                rate_minute,
                venues,
            )
            is not None
            or direct_pair in fx_evidence.observed_direct_pairs
            or has_direct_exact_contradiction(
                base_currency,
                request.valuation_ccy,
                rate_minute,
                fx_evidence.book,
                venues,
            )
        ):
            continue
        needed_leg1.setdefault(instrument_public_id, set()).add(rate_minute)
    return needed_leg1


def resolved_leg2_fx_requirements(
    needed_leg1: Mapping[str, set[datetime]],
    base_anchors: Mapping[str, InstrumentBaseAnchor],
    existing_requirements: Mapping[str, _FxMinuteRequirements],
    valuation_ccy: str,
) -> _FxInstrumentRequirements:
    """Collect missing ``QUOTE -> valuation_ccy`` FX minutes for resolved Leg-1 flows.

    Only minutes whose instrument-owned Leg-1 ``BASE -> QUOTE`` conversion actually
    resolves request Leg-2 FX evidence, preventing missing or conflicted Leg-1
    candles from issuing unused Leg-2 reads or polluting disclosed rate sources.

    Args:
        needed_leg1: Unresolved base-asset flow minutes keyed by instrument.
        base_anchors: Loaded instrument-owned ``BASE -> QUOTE`` anchor books.
        existing_requirements: Already-planned FX minutes per instrument and pair.
        valuation_ccy: Target series valuation currency.

    Returns:
        Additional ``QUOTE -> valuation_ccy`` FX minutes not already present in
        ``existing_requirements``.
    """
    extra_quote: _FxInstrumentRequirements = {}
    for instrument_public_id, minutes in needed_leg1.items():
        anchor = base_anchors.get(instrument_public_id)
        if anchor is None:
            continue
        base_currency, quote_currency, _exchange = anchor.plane
        if quote_currency == valuation_ccy:
            continue
        anchor_venues: FxVenueMap = {currency_pair_key(base_currency, quote_currency): anchor.plane}
        quote_pair = currency_pair_key(quote_currency, valuation_ccy)
        already = existing_requirements.get(instrument_public_id, {}).get(quote_pair, set())
        for rate_minute in minutes:
            if rate_minute in already:
                continue
            if (
                anchor.book.resolve(base_currency, quote_currency, rate_minute, anchor_venues)
                is None
            ):
                continue
            extra_quote.setdefault(instrument_public_id, {}).setdefault(quote_pair, set()).add(
                rate_minute
            )
    return extra_quote


def _fold_instrument_candles_to_rates(
    candles: Sequence[PnlTimelineCandleRow],
    plane: PnlFxRatePlane,
) -> dict[FxRateKey, float]:
    """Fold finalized 1m instrument candles into conflict-safe plane-qualified rates."""
    rates: dict[FxRateKey, float] = {}
    base_currency, quote_currency, exchange = plane
    for candle in candles:
        minute = candle["open_at"] + timedelta(minutes=1)
        key: FxRateKey = (base_currency, quote_currency, exchange, minute)
        close = candle["close"]
        if not is_positive_finite(close):
            rates[key] = math.nan
            continue
        previous = rates.get(key)
        if previous is None:
            rates[key] = close
        elif previous != close:
            rates[key] = math.nan
    return rates


def _published_and_blocked_minutes(
    rates: Mapping[FxRateKey, float],
) -> tuple[list[datetime], set[datetime]]:
    """Split folded instrument-candle rates into usable publications and blocked minutes."""
    published: list[datetime] = []
    blocked: set[datetime] = set()
    for (_base, _quote, _exchange, minute), close in rates.items():
        if is_positive_finite(close):
            published.append(minute)
        else:
            blocked.add(minute)
    return sorted(published), blocked


async def _load_carried_leg1_candles(
    repo: Repository,
    request: BaseAssetAnchorLoadRequest,
    ref: InstrumentSymbolRefRow,
    minutes: set[datetime],
    rates: dict[FxRateKey, float],
) -> list[PnlTimelineCandleRow]:
    """Search behind missing exact Leg-1 minutes using bounded carry windows."""
    plane: PnlFxRatePlane = (
        ref["base_currency"],
        cast(str, ref["quote_currency"]),
        ref["exchange"],
    )
    published, blocked = _published_and_blocked_minutes(rates)
    gaps = fx_gap_anchors(minutes, published, blocked)
    fetched: list[PnlTimelineCandleRow] = []
    searched = 0
    for anchor in gaps:
        if carry_serves(published, anchor) or searched >= CARRY_ANCHOR_LIMIT:
            continue
        searched += 1
        for lower, upper in read_windows(anchor, FX_CARRY_READ_STEPS):
            found = await repo.get_pnl_timeline_candles([ref], lower, upper, request.as_of)
            fetched.extend(found)
            newly_usable, _ = _published_and_blocked_minutes(
                _fold_instrument_candles_to_rates(found, plane)
            )
            if newly_usable:
                published = sorted({*published, *newly_usable})
                break
    return fetched


async def _collect_leg1_candles_by_instrument(
    repo: Repository,
    request: BaseAssetAnchorLoadRequest,
    needed_leg1: Mapping[str, set[datetime]],
) -> dict[str, list[PnlTimelineCandleRow]]:
    """Reuse in-window mark candles and load only out-of-window or accrual-only Leg-1 candles."""
    candles_by_instrument: dict[str, list[PnlTimelineCandleRow]] = {
        instrument_public_id: [] for instrument_public_id in needed_leg1
    }
    for candle in request.mark_candles:
        bucket = candles_by_instrument.get(candle["instrument_public_id"])
        if bucket is not None:
            bucket.append(candle)
    mark_open_start = request.mark_from_time.replace(second=0, microsecond=0) - timedelta(minutes=1)
    for instrument_public_id, minutes in sorted(needed_leg1.items()):
        ref = request.anchor_ref_by_instrument[instrument_public_id]
        missing_opens = [
            minute - timedelta(minutes=1)
            for minute in minutes
            if instrument_public_id not in request.trusted_mark_instruments
            or minute - timedelta(minutes=1) < mark_open_start
            or minute - timedelta(minutes=1) > request.mark_to_time
        ]
        if missing_opens:
            loaded = await repo.get_pnl_timeline_candles(
                [ref],
                min(missing_opens),
                max(missing_opens),
                request.as_of,
            )
            candles_by_instrument[instrument_public_id].extend(loaded)
    return candles_by_instrument


async def load_base_asset_anchor_books(
    repo: Repository,
    request: BaseAssetAnchorLoadRequest,
    needed_leg1: Mapping[str, set[datetime]],
) -> dict[str, InstrumentBaseAnchor]:
    """Load finalized 1m instrument candles for unresolved base-asset flow minutes.

    Reuses ``request.mark_candles`` already in memory for minutes inside the
    series mark window, issuing bounded repository reads only for accrual-only
    instruments, pre-window suffix events, or carried predecessors.

    Args:
        repo: Repository providing finalized 1m instrument candle reads.
        request: Proven anchor refs, already-loaded mark candles, and horizon.
        needed_leg1: Unresolved base-asset flow minutes keyed by instrument.

    Returns:
        Instrument-owned ``BASE -> QUOTE`` conversion anchors keyed by
        instrument identifier.
    """
    if not needed_leg1:
        return {}
    candles_by_instrument = await _collect_leg1_candles_by_instrument(repo, request, needed_leg1)
    anchors: dict[str, InstrumentBaseAnchor] = {}
    for instrument_public_id, minutes in sorted(needed_leg1.items()):
        ref = request.anchor_ref_by_instrument[instrument_public_id]
        plane: PnlFxRatePlane = (
            ref["base_currency"],
            cast(str, ref["quote_currency"]),
            ref["exchange"],
        )
        instrument_candles = candles_by_instrument[instrument_public_id]
        rates = _fold_instrument_candles_to_rates(instrument_candles, plane)
        if request.carry_valuation:
            carried_rows = await _load_carried_leg1_candles(
                repo,
                request,
                ref,
                minutes,
                rates,
            )
            if carried_rows:
                rates = _fold_instrument_candles_to_rates(
                    [*instrument_candles, *carried_rows],
                    plane,
                )
            book = build_fx_carry_book(rates)
        else:
            book = exact_fx_book(rates)
        anchors[instrument_public_id] = InstrumentBaseAnchor(plane=plane, book=book)
    return anchors
