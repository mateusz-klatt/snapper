"""Async orchestrator + mark builder for the P&L timeline (Phase 5A API layer).

The pure :mod:`snapper.application.portfolio.pnl_timeline` builder performs no
I/O. It consumes already-fetched executions, accruals, and a mark lookup whose
money values are all expressed in the requested valuation currency. This module
is the thin async seam that proves the native denomination, loads finalized 1m
candles, converts those inputs, and calls the pure builder.

For each instrument the orchestrator resolves its ``(native_symbol,
source_exchange, instrument_exchange, base_currency, quote_currency)`` history
via :meth:`Repository.get_instrument_symbol_refs`. Every version known at the
response horizon must unanimously carry one base and one non-null quote currency.
Adjacent or overlapping knowledge intervals with the same full price projection
are merged before one projection is required to cover every fill. Missing,
gapped, conflicting, or venue-mismatched evidence remains untrusted and never
reaches the average-cost kernel as a certified price.

A proven foreign quote is converted rather than rejected. Each positive
execution price is converted at the fill's own minute before pool replay, and
each positive mark close is converted at the grid minute it values. General
consumers resolve one exact ``(base, quote, exchange)`` plane per unordered
currency pair by their own exact-minute coverage. A held instrument whose own
currency legs match a needed pair instead uses its canonical oriented source
plane for all of that instrument's conversions on the pair. Neither a rival
venue nor the opposite orientation can fill that instrument plane's gap, while
the gap cannot suppress independently covered peers. No triangulation,
nearest-minute match, or stale carry-forward is permitted on an exact-only read.
A missing execution rate becomes ``NaN`` so the pure builder applies its existing
opening-versus-closing trust tiers. A missing mark rate emits no mark, producing
mark-incomplete valuation without tainting mark-independent cumulatives.

API reads set :attr:`PnlSeriesReadPolicy.carry_valuation`, the operator's 2026-11-09
decision that availability outranks minute-exact proof. A minute with no exact
evidence then uses the latest earlier close on the same plane or series inside a
bound, and the point discloses that input and its age. Exact evidence always wins:
a conflicted or invalid exact FX rate stays withheld, an invalid exact candle is not
replaced by an older one, and no candle is written. Two disagreeing rows for one
exact mark minute still resolve to the last row, as they did before carry; only a
carried source requires its rows to agree. Plane election still counts only
exact-consuming minutes, so a carried minute can never change which plane an exact
minute uses. The snapshotter and anchor derivation stay
exact-only, which keeps persisted samples and the activation anchor on their
existing contracts.

The mark for grid minute ``M`` is the close of the finalized candle covering
``[M-1m, M)`` (``open_at == M - 1min``), and its FX rate follows the same
convention. Execution, fee, and accrual conversions use the last rate bar that
had closed at the event's floored minute. Exact zero remains currency-invariant;
an unconvertible nonzero flow is passed as ``NaN`` rather than silently zeroed or
dropped.
"""

import asyncio
import json
import math
from bisect import bisect_left
from bisect import bisect_right
from collections.abc import Callable
from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from itertools import islice
from types import MappingProxyType
from typing import Final
from typing import Literal
from typing import NamedTuple
from typing import cast
from uuid import UUID
from uuid import uuid7

from loguru import logger
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import TypeAdapter
from pydantic import ValidationError
from pydantic import field_validator

from snapper.application.portfolio.average_cost import FLAT_EPSILON
from snapper.application.portfolio.basket_valuation import CandleVersionIdentity
from snapper.application.portfolio.basket_valuation import FiatVenuesByMinute
from snapper.application.portfolio.basket_valuation import FiatVersionMap
from snapper.application.portfolio.execution_chain import ExecutionChainError
from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import SpotPoolFinancing
from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import next_spot_pool_financing
from snapper.application.portfolio.fill_booking import resolve_effective_signed_quantity
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.application.portfolio.fill_booking import spot_pool_before_fill
from snapper.application.portfolio.fill_booking import validate_spot_pool_financing
from snapper.application.portfolio.fx_conversion_shadow import FxShadowEvaluation
from snapper.application.portfolio.fx_conversion_shadow import PointwiseFxShadowRequirement
from snapper.application.portfolio.fx_conversion_shadow import collect_pointwise_fx_shadow
from snapper.application.portfolio.fx_conversion_shadow import current_fx_shadow_context
from snapper.application.portfolio.fx_rates import FX_CARRY_BOUND
from snapper.application.portfolio.fx_rates import CarriedConversion
from snapper.application.portfolio.fx_rates import FxCarryBook
from snapper.application.portfolio.fx_rates import FxPairKey
from snapper.application.portfolio.fx_rates import FxRateKey
from snapper.application.portfolio.fx_rates import FxRateMap
from snapper.application.portfolio.fx_rates import FxVenueMap
from snapper.application.portfolio.fx_rates import build_fx_carry_book
from snapper.application.portfolio.fx_rates import convert_amount
from snapper.application.portfolio.fx_rates import currency_pair_key
from snapper.application.portfolio.fx_rates import exact_fx_book
from snapper.application.portfolio.pnl_anchor_identity import normalize_portfolio_pnl_valuation_ccy
from snapper.application.portfolio.pnl_anchor_identity import (
    normalize_portfolio_pnl_wallet_public_id,
)
from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.application.portfolio.pnl_base_asset_conversion import BaseAssetAnchorLoadRequest
from snapper.application.portfolio.pnl_base_asset_conversion import FlowAmountInput
from snapper.application.portfolio.pnl_base_asset_conversion import FlowConversionContext
from snapper.application.portfolio.pnl_base_asset_conversion import InstrumentBaseAnchor
from snapper.application.portfolio.pnl_base_asset_conversion import UnresolvedBaseAssetRequest
from snapper.application.portfolio.pnl_base_asset_conversion import convert_flow_amount
from snapper.application.portfolio.pnl_base_asset_conversion import load_base_asset_anchor_books
from snapper.application.portfolio.pnl_base_asset_conversion import resolved_leg2_fx_requirements
from snapper.application.portfolio.pnl_base_asset_conversion import unresolved_base_asset_minutes
from snapper.application.portfolio.pnl_carry import CARRY_ANCHOR_LIMIT
from snapper.application.portfolio.pnl_carry import FX_CARRY_READ_STEPS
from snapper.application.portfolio.pnl_carry import MARK_CARRY_BOUND
from snapper.application.portfolio.pnl_carry import MARK_CARRY_READ_STEPS
from snapper.application.portfolio.pnl_carry import CarriedMarkSource
from snapper.application.portfolio.pnl_carry import carried_mark_sources
from snapper.application.portfolio.pnl_carry import carry_serves
from snapper.application.portfolio.pnl_carry import fx_gap_anchors
from snapper.application.portfolio.pnl_carry import leading_mark_gaps
from snapper.application.portfolio.pnl_carry import read_windows
from snapper.application.portfolio.pnl_conversion_mark_evidence import (
    _accrual_with_conversion_mark_evidence,
)
from snapper.application.portfolio.pnl_conversion_mark_evidence import (
    _execution_with_conversion_mark_evidence,
)
from snapper.application.portfolio.pnl_engine_options import PNL_ENGINE_OPTIONS_OFF
from snapper.application.portfolio.pnl_engine_options import PnlEngineOptions
from snapper.application.portfolio.pnl_engine_options import pnl_engine_options_for
from snapper.application.portfolio.pnl_fx_diagnostics import PnlFxFailure
from snapper.application.portfolio.pnl_fx_diagnostics import pnl_fx_conversion_scope
from snapper.application.portfolio.pnl_fx_diagnostics import pnl_fx_diagnostics_active
from snapper.application.portfolio.pnl_fx_diagnostics import pnl_fx_execution_time
from snapper.application.portfolio.pnl_fx_diagnostics import record_pnl_fx_election
from snapper.application.portfolio.pnl_fx_diagnostics import record_pnl_fx_failure
from snapper.application.portfolio.pnl_fx_diagnostics import reset_pnl_fx_execution_order
from snapper.application.portfolio.pnl_fx_replay_state import _EventFxReplayState
from snapper.application.portfolio.pnl_fx_replay_state import _FxInstrumentRequirements
from snapper.application.portfolio.pnl_fx_replay_state import _FxMinuteRequirements
from snapper.application.portfolio.pnl_fx_replay_state import _MarkReplayState
from snapper.application.portfolio.pnl_fx_replay_state import _PoolKey
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import PnlCheckpointStateBundle
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import PnlMarkFxReplayStatePayload
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import event_walk_state_from_replay
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import event_walk_state_to_replay
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import mark_walk_state_from_replay
from snapper.application.portfolio.pnl_opening_checkpoint_bundle import mark_walk_state_to_replay
from snapper.application.portfolio.pnl_opening_checkpoint_capture import (
    PnlCheckpointCaptureFinalization,
)
from snapper.application.portfolio.pnl_opening_checkpoint_capture import PnlCheckpointCaptureRequest
from snapper.application.portfolio.pnl_opening_checkpoint_capture import _AccrualPrefixRequest
from snapper.application.portfolio.pnl_opening_checkpoint_capture import capture_checkpoint_write
from snapper.application.portfolio.pnl_opening_checkpoint_certificate import (
    execution_manifest_digest,
)
from snapper.application.portfolio.pnl_opening_checkpoint_resume import PnlCheckpointSuffixBounds
from snapper.application.portfolio.pnl_opening_checkpoint_resume import has_late_resume_execution
from snapper.application.portfolio.pnl_opening_checkpoint_resume import load_checkpoint_suffix
from snapper.application.portfolio.pnl_opening_checkpoint_resume import merge_resume_spans
from snapper.application.portfolio.pnl_opening_checkpoint_resume import resume_engine_opening
from snapper.application.portfolio.pnl_opening_checkpoint_verifier import (
    PnlCheckpointFallbackReason,
)
from snapper.application.portfolio.pnl_opening_checkpoint_verifier import PnlCheckpointResume
from snapper.application.portfolio.pnl_read_timing import pnl_read_core
from snapper.application.portfolio.pnl_read_timing import pnl_read_count
from snapper.application.portfolio.pnl_read_timing import pnl_read_fx_window
from snapper.application.portfolio.pnl_read_timing import pnl_read_max
from snapper.application.portfolio.pnl_read_timing import pnl_read_phase
from snapper.application.portfolio.pnl_read_timing import pnl_read_stage
from snapper.application.portfolio.pnl_timeline import MarkIncompletenessReasonMap
from snapper.application.portfolio.pnl_timeline import MarkMap
from snapper.application.portfolio.pnl_timeline import OpeningPool
from snapper.application.portfolio.pnl_timeline import PnlAttributionContribution
from snapper.application.portfolio.pnl_timeline import PnlCarriedInput
from snapper.application.portfolio.pnl_timeline import PnlCarriedInputRole
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReason
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReasonEntry
from snapper.application.portfolio.pnl_timeline import PnlInstrumentContribution
from snapper.application.portfolio.pnl_timeline import PnlTimelinePoint
from snapper.application.portfolio.pnl_timeline import PnlTimelineResult
from snapper.application.portfolio.pnl_timeline import (
    PnlTimelineWorkBudgetError as _PnlTimelineWorkBudgetError,
)
from snapper.application.portfolio.pnl_timeline import TimelineAccrual
from snapper.application.portfolio.pnl_timeline import TimelineCheckpointOpening
from snapper.application.portfolio.pnl_timeline import TimelineExecution
from snapper.application.portfolio.pnl_timeline import TimelineExecutionLineage
from snapper.application.portfolio.pnl_timeline import TimelineMarkEvidence
from snapper.application.portfolio.pnl_timeline import TimelineOpening
from snapper.application.portfolio.pnl_timeline import TimelineOpeningDerivation
from snapper.application.portfolio.pnl_timeline import TimelineWindow
from snapper.application.portfolio.pnl_timeline import build_pnl_timeline
from snapper.application.portfolio.pnl_timeline import canonical_carried_inputs
from snapper.application.portfolio.pnl_timeline import canonical_incompleteness_reasons
from snapper.application.portfolio.pnl_timeline import derive_timeline_opening
from snapper.application.portfolio.pnl_timeline import published_minutes
from snapper.core.numeric import is_exact_zero
from snapper.core.numeric import is_positive_finite
from snapper.data.futures_target_keeper_store import first_keeper_pnl_gap
from snapper.data.fx_conversion_carry import MAX_CARRIED_MINUTES
from snapper.data.pnl_correction_state import PnlOpeningCheckpointWrite
from snapper.data.repository import PnlTimelineAnchorEvidenceMismatchError
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import Repository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION as _PNL_SAMPLE_CALC_VERSION
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlFxRatePlane
from snapper.data.repository_types import PnlFxRateRow
from snapper.data.repository_types import PnlTimelineAccrualRow
from snapper.data.repository_types import PnlTimelineAiDecisionMarkerRow
from snapper.data.repository_types import PnlTimelineAppliedAnnulment
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PnlTimelineExecutionLineageRow
from snapper.data.repository_types import PnlTimelineExecutionPrefix
from snapper.data.repository_types import PnlTimelineExecutionPrefixBundle
from snapper.data.repository_types import PnlTimelineExecutionRow
from snapper.data.repository_types import PnlTimelineFillWitnessCut
from snapper.data.repository_types import PnlTimelineOpeningExecutionRow
from snapper.data.repository_types import PnlTimelineSignalMarkerRow
from snapper.data.repository_types import PortfolioPnlAnchorRow
from snapper.data.repository_types import PortfolioPnlAnchorWriteEvidence
from snapper.data.repository_types import PortfolioPnlSampleRow

PnlTimelineWorkBudgetError = _PnlTimelineWorkBudgetError

_timed_build_pnl_timeline = pnl_read_core(build_pnl_timeline)

PNL_TIMELINE_MARK_SOURCE = "finalized_1m_candle_close"
"""Provenance label for the mark plane the timeline values against."""

PNL_TIMELINE_CALC_VERSION = "5A.21"
"""Reconstruction algorithm version stamped on every series response.

Bumped whenever the pool replay, decomposition, mark resolution, or public point
contract changes so a cached or persisted point can be told apart from a
re-derivation under a newer contract. ``5A.14`` adds carried prices and FX rates
to API reads; a point with exact evidence is bit-identical to ``5A.13``. ``5A.15``
lets any bucket absorb the last-place rounding of unrealized values on those reads,
so a point withheld only by that rounding now publishes; published points are
unchanged.

``5A.16`` adds bounded faithful multi-bucket recovery after every historical
flow-publication pass has failed. The request shares a deterministic candidate
budget and reuses completed projections for unchanged exact inputs. Existing
published flow bits remain unchanged; newly representable points may publish.

``5A.18`` (``5A.17`` skipped after PR #384 closed) adds the ``(a″)``
adjusted-total fallback on public reads when all historical and bounded
faithful recovery passes complete without a projection. Every point published
under ``5A.16`` keeps its exact bits; adjusted points disclose their total and
absorber ULP deviations and chosen absorber identities additively.

``5A.19`` clamps unleveraged spot SELL fills so sales of unrecorded pre-existing
spot holdings cannot open a phantom short position or fabricate unrealized P&L
while preserving leveraged spot margin shorts and derivative shorts.

``5A.20`` lets a Kraken Spot fill with the other proven financing start from flat
when the open pool holds no more than one venue step. ``5A.19`` withheld every
later point of such a wallet, so points it published keep their exact bits. The
bump discards checkpoints that may have latched the withheld instrument.

``5A.21`` adds instrument-anchored two-step conversion (``BASE -> QUOTE`` via
the instrument's own finalized 1m candle stream followed by the pinned
``QUOTE -> valuation_ccy`` FX plane) when a base-asset fee or accrual has no
direct pinned FX plane, keeping direct one-hop conversions bit-identical and
failing closed whenever either leg is missing, contradicted, or non-finite.
"""

PNL_ANCHOR_CALC_VERSION: Final[str] = "5A.13"
"""Contract version emitted by the exact-opening-mark anchor writer."""

PNL_CARRIED_ANCHOR_CALC_VERSION: Final[str] = "5A.14-carry"
"""Read contract for activation anchors with optional carried mark evidence."""

PNL_SAMPLE_CALC_VERSION = _PNL_SAMPLE_CALC_VERSION
"""Re-exposed Phase-5B sample algorithm version.

The canonical definition lives in :mod:`snapper.data.repository_types` so the
data-layer sample validator compares against the real constant rather than a
caller-supplied scope echo; this module re-exposes it for the snapshotter and
overlay callers that already import from here.
"""

_FX_CARRY_WINDOW: Final[timedelta] = timedelta(minutes=MAX_CARRIED_MINUTES)
"""Look-back a conversion minute may reach for an earlier mark on its plane.

Evidence reads widen their lower bound by this window, and plane selection
counts a minute as servable when the plane published within it. Without both,
bounded carry-forward is unreachable: the rows never load, and a minute with no
exact mark leaves every candidate plane at zero coverage, so none is pinned.
"""

_FX_SPARSE_EVENT_INTERVAL_LIMIT: Final[int] = 16
"""Maximum sparse event intervals before retaining the original range read."""

PNL_TIMELINE_MAX_WORK_UNITS: Final[int] = 131_040
"""Maximum point-instrument work for one reconstruction.

The budget preserves the former 91-day allowance for one instrument while
making multi-instrument requests pay for the points they value: every minute of
a minute series, only the published minutes of a coarser one. The raw minute span
is bounded by the same number, because events replay through every minute.
"""

PNL_TIMELINE_DENSE_WORK_UNITS: Final[int] = PNL_TIMELINE_MAX_WORK_UNITS
"""Minute-instrument work up to which a coarse series still reads every minute.

Shared FX venues are elected by how many valued minutes they cover, so a series
that reads fewer minutes can elect another venue and publish other money. A coarse
request that fits this limit therefore reads and votes with every minute. Only a
request too large for that reads its published minutes alone, and votes with the
minutes every coarse granularity shares, so all of them elect the same venue.
"""

PNL_TIMELINE_MARKER_LIMIT: Final[int] = 2_000
"""Maximum markers returned, retaining the latest markers deterministically.

Marker reads request one extra row from each independently bounded decision
source. The response exposes both this limit and whether older markers were
omitted, so a busy window never looks indistinguishable from a complete one.
"""

_ANCHOR_SCHEMA_VERSION: Final[Literal[3]] = 3
"""Persisted activation payload version shared by both anchor replay contracts.

Bumped 2 -> 3 when the opening payload gained its ``annulments`` audit: an
anchor is permanent and its opening is derived from the EFFECTIVE prefix, so a
payload that did not record which repudiations that derivation folded cannot be
told apart from one derived before any correction existed. A v2 row therefore
fails to parse rather than being read as "no corrections applied" — the shape
change is exactly what the version exists to make loud."""

_STRICT_ANCHOR_CONFIG: Final[ConfigDict] = ConfigDict(
    extra="forbid",
    strict=True,
    frozen=True,
    allow_inf_nan=False,
)
"""Strict finite configuration shared by every persisted anchor model."""

_HEX_DIGITS: Final[frozenset[str]] = frozenset("0123456789abcdef")
"""Lowercase hex alphabet the persisted annulment row digests must use.

Pinned locally rather than imported so the anchor payload validator states its
own storage contract; the digest itself is produced by
``snapper.application.portfolio.execution_chain.execution_row_digest``."""


class _AnchorPoolPayload(BaseModel):
    """Raw historical valuation audit for one surviving opening shard."""

    model_config = _STRICT_ANCHOR_CONFIG

    instrument_public_id: str
    shard_key: str
    exchange: str
    position_qty: float
    historical_entry_price: float
    t0_mark: float
    opening_unrealized_value: float

    @field_validator("instrument_public_id", "shard_key")
    @classmethod
    def _nonempty_identity(cls, value: str) -> str:
        """Require canonical nonempty identities without hidden whitespace."""
        if not value or value != value.strip():
            raise ValueError("anchor pool identities must be nonempty and canonical")
        return value

    @field_validator("exchange")
    @classmethod
    def _canonical_exchange(cls, value: str) -> str:
        """Require the repository's canonical lowercase exchange identity."""
        if not value or value != value.strip().lower():
            raise ValueError("anchor pool exchange must be canonical lowercase")
        return value

    @field_validator("position_qty")
    @classmethod
    def _nonflat_quantity(cls, value: float) -> float:
        """Persist only genuinely surviving non-flat pools."""
        if abs(value) < FLAT_EPSILON:
            raise ValueError("anchor pool quantity must be non-flat")
        return value

    @field_validator("historical_entry_price", "t0_mark")
    @classmethod
    def _positive_price(cls, value: float) -> float:
        """Require positive finite historical basis and t0 mark."""
        if not is_positive_finite(value):
            raise ValueError("anchor pool prices must be positive and finite")
        return value


class _AnchorAnnulmentPayload(BaseModel):
    """One repudiation the anchor's opening derivation provably folded.

    Recorded as the pair that IDENTIFIES a correction — the manifest row's own
    public id and the target execution's immutable id — plus the canonical row
    digest that says which row CONTENT was repudiated. Together they let an
    auditor reconstruct, from the anchor alone, exactly why its opening differs
    from a naive replay of the raw ledger, without trusting the manifest to
    still say the same thing later.
    """

    model_config = _STRICT_ANCHOR_CONFIG

    public_id: str
    target_execution_public_id: str
    target_execution_digest: str
    exchange: str
    scope_sequence: int

    @field_validator("public_id", "target_execution_public_id")
    @classmethod
    def _canonical_uuid(cls, value: str) -> str:
        """Require canonical UUID identities for both correction endpoints."""
        try:
            canonical = str(UUID(value))
        except (AttributeError, TypeError, ValueError) as exc:
            raise ValueError("anchor annulment identities must be UUIDs") from exc
        if value != canonical:
            raise ValueError("anchor annulment identities must be canonical")
        return value

    @field_validator("target_execution_digest")
    @classmethod
    def _canonical_digest(cls, value: str) -> str:
        """Require the manifest's lowercase 64-hex canonical row digest."""
        if len(value) != 64 or value != value.lower() or not set(value) <= _HEX_DIGITS:
            raise ValueError("anchor annulment digest must be 64 lowercase hex characters")
        return value

    @field_validator("exchange")
    @classmethod
    def _canonical_exchange(cls, value: str) -> str:
        """Require the repository's canonical lowercase exchange identity."""
        if not value or value != value.strip().lower():
            raise ValueError("anchor annulment exchange must be canonical lowercase")
        return value

    @field_validator("scope_sequence")
    @classmethod
    def _positive_sequence(cls, value: int) -> int:
        """Require a real per-scope commit-order coordinate."""
        if isinstance(value, bool) or value < 1:
            raise ValueError("anchor annulment scope_sequence must be positive")
        return value


class _AnchorOpeningPayload(BaseModel):
    """Canonical v3 opening audit, inventory basket, and folded corrections.

    ``annulments`` is empty for the overwhelmingly common case of an opening
    derived from an uncorrected ledger, and non-empty exactly when the sealed
    prefix excluded a repudiated booking. It is part of the OPENING payload
    rather than a sibling because it is a property of this derivation: the same
    scope certified at a horizon that did not yet know the correction derives a
    different opening, and the anchor must be able to say which one it is.
    """

    model_config = _STRICT_ANCHOR_CONFIG

    schema_version: Literal[3]
    pools: tuple[_AnchorPoolPayload, ...]
    native_basket: dict[str, float]
    annulments: tuple[_AnchorAnnulmentPayload, ...]


class _CarriedAnchorPoolPayload(_AnchorPoolPayload):
    """Opening shard audit with an optional UTC close minute for its mark."""

    t0_mark_source_minute: datetime | None = Field(
        default=None,
        exclude_if=lambda value: value is None,
    )


class _CarriedAnchorOpeningPayload(_AnchorOpeningPayload):
    """Opening audit accepted under the carried-anchor calc version."""

    pools: tuple[_CarriedAnchorPoolPayload, ...]


class _AnchorWeightPayload(BaseModel):
    """One legacy unattributed quantity weight for an opening shard."""

    model_config = _STRICT_ANCHOR_CONFIG

    origin: Literal["unattributed"]
    strategy_name: None
    quantity: float

    @field_validator("quantity")
    @classmethod
    def _positive_quantity(cls, value: float) -> float:
        """Require a real positive inventory weight."""
        if value <= 0.0:
            raise ValueError("anchor contribution quantity must be positive")
        return value


class _AnchorContributionPoolPayload(BaseModel):
    """Legacy attribution seed for one exact opening shard."""

    model_config = _STRICT_ANCHOR_CONFIG

    instrument_public_id: str
    shard_key: str
    exchange: str
    weights: tuple[_AnchorWeightPayload, ...]

    @field_validator("instrument_public_id", "shard_key")
    @classmethod
    def _nonempty_identity(cls, value: str) -> str:
        """Require canonical nonempty identities without hidden whitespace."""
        if not value or value != value.strip():
            raise ValueError("anchor contribution identities must be nonempty and canonical")
        return value

    @field_validator("exchange")
    @classmethod
    def _canonical_exchange(cls, value: str) -> str:
        """Require the repository's canonical lowercase exchange identity."""
        if not value or value != value.strip().lower():
            raise ValueError("anchor contribution exchange must be canonical lowercase")
        return value


class _AnchorContributionsPayload(BaseModel):
    """Canonical v3 legacy attribution seeds for every opening shard."""

    model_config = _STRICT_ANCHOR_CONFIG

    schema_version: Literal[3]
    pools: tuple[_AnchorContributionPoolPayload, ...]


_WATERMARKS_ADAPTER: Final[TypeAdapter[dict[str, int]]] = TypeAdapter(
    dict[str, int],
    config=ConfigDict(strict=True),
)
"""Strict adapter for the canonical per-exchange execution prefix map."""


@dataclass(frozen=True, slots=True)
class _ResolvedPnlAnchor:
    """Validated rebased opening, frozen t0 marks, and replay watermarks.

    ``annulments`` carries the corrections the persisted opening audit says this
    anchor's derivation folded. It travels with the anchor rather than being
    re-read because it is the only surviving statement of WHICH effective
    history produced these frozen numbers, and every later read has to be able
    to check that the ledger still agrees with it.
    """

    row: PortfolioPnlAnchorRow
    opening: TimelineOpening
    marks: dict[tuple[str, datetime], float]
    watermarks: dict[str, int]
    annulments: tuple[_AnchorAnnulmentPayload, ...]


@dataclass(frozen=True, slots=True)
class _AnchorScope:
    """Canonical activation scope and the exact evidence horizons it uses.

    ``requested_horizon`` and ``requested_activation_horizon`` are the caller's
    ORIGINAL arguments for the two cuts, and they are the exact values handed to
    every repository read: ``None`` when no horizon was requested for that cut,
    otherwise the instant that was. ``knowledge_horizon`` and ``activation_time``
    are the resolved instants everything else (candles, FX, accruals, the anchor
    row's own timestamps) needs, so the invariant every constructor establishes
    is that each requested field is either ``None`` or exactly its resolved
    partner. Carrying nullable instants rather than flags beside them is what
    keeps "a past horizon exempt from the durability proof" unspellable on the
    way down to the repository — for the activation cut as much as the request
    cut, since an anchor's activation instant is derived from the present rather
    than named whenever the read itself was.
    """

    wallet_public_id: str
    mode: str
    valuation_ccy: str
    activation_time: datetime
    knowledge_horizon: datetime
    requested_horizon: datetime | None
    requested_activation_horizon: datetime | None


@dataclass(frozen=True, slots=True)
class _SeriesReadEvidence:
    """One preloaded anchor, its certified request prefix, and any actual activation proof."""

    visible_anchor: PortfolioPnlAnchorRow | None
    request_prefix: PnlTimelineExecutionPrefix
    activation_bundle: PnlTimelineExecutionPrefixBundle | None = None


@dataclass(frozen=True, slots=True)
class PnlSeriesReplayOptions:
    """Optional replay inputs for :func:`build_wallet_pnl_series` (D3).

    Bundles the builder's two independent optional replay knobs into one argument
    so its parameter surface stays small: the marker endpoint's preloaded anchor
    read and request prefix (avoiding a duplicate durable boundary read), and the
    snapshotter's per-exchange baseline watermark map that turns on R3 late-fill
    replay metadata. Both default to absent, which reproduces the plain series
    build with no preloaded evidence and no replay metadata. ``offload_valuation``
    moves only the already-loaded synchronous valuation onto a worker, keeping
    all asynchronous repository access on the caller's event loop. The
    snapshotter opts in so a catch-up does not stall the live order handlers.
    ``previous_replay_as_of`` is the completed durable generation's knowledge
    horizon. A snapshotter probe supplies it with that generation's detector
    watermarks to find newly known annulments inside the already scanned cut.
    ``frozen_execution_watermarks`` identifies the full certified raw ledger cut
    captured by a probe. Resumed chunks recertify exactly those coordinates
    under the generation's recorded knowledge horizon.
    ``frozen_execution_manifest_digest`` pins the certified annulments for those
    coordinates so a resumed chunk cannot mix two effective histories.
    ``frozen_has_fill_gap`` reuses the scope-level gap fact certified by the probe.
    ``frozen_fill_witness_cut`` pins the venue event bounds and membership proof
    used to certify the captured execution cut.
    ``replay_generation_tip`` fixes the price and display reference proof scope
    across resumed chunks at the generation's finalized tip. It also sets the
    faithful-recovery allowance and terminal state per persisted sample.
    ``verify_replay_probe`` recertifies a new generation's cut after fill-gap
    analysis so observations cannot be bound to a superseded prefix.
    ``pointwise_exact_fx`` values each required minute independently of the
    physical replay chunk. It is an exact-only snapshotter calculation policy.
    ``metadata_only`` skips lineage, accruals, market data, FX, shadow collection,
    and timeline valuation once ``replay_metadata`` is certified for a probe.
    ``checkpoint_capture`` carries an optional source-bound capture request whose
    ordered evidence reads and soft refusal never change ordinary published points.
    """

    preloaded_evidence: _SeriesReadEvidence | None = None
    baseline_watermarks: Mapping[str, int] | None = None
    offload_valuation: bool = False
    previous_replay_as_of: datetime | None = None
    frozen_execution_watermarks: Mapping[str, int] | None = None
    frozen_execution_manifest_digest: str | None = None
    frozen_has_fill_gap: bool | None = None
    frozen_fill_witness_cut: PnlTimelineFillWitnessCut | None = None
    replay_generation_tip: datetime | None = None
    verify_replay_probe: bool = False
    pointwise_exact_fx: bool = False
    metadata_only: bool = False
    checkpoint_capture: PnlCheckpointCaptureRequest | None = None
    checkpoint_resume: PnlCheckpointResume | None = None


_NO_SERIES_REPLAY_OPTIONS: Final[PnlSeriesReplayOptions] = PnlSeriesReplayOptions()
"""Shared empty replay options: no preloaded evidence and no replay metadata.

Used as the immutable default for :func:`build_wallet_pnl_series` so a caller that
supplies neither knob shares one frozen instance instead of allocating per call."""


@dataclass(frozen=True, slots=True)
class PnlSeriesReadPolicy:
    """Separates anchor-mutation permission from money-disclosure eligibility (B1).

    ``allow_anchor_creation`` grants a live request permission to persist a missing
    activation anchor; it is an anchor-mutation capability only. ``current_truth``
    is the independent, safe-by-default OFF capability that alone unlocks the
    Phase-5B observed-equity overlay: the routes set it to ``as_of is None`` (a
    live current-truth read), and the snapshotter and any other internal caller
    leave it ``False`` so present-epoch equity is never attached to a historical or
    forward-only result. The two are deliberately distinct: granting anchor
    creation must never, by itself, disclose present-epoch money.

    ``current_truth_horizon`` is a third, again independent, statement: that the
    caller requested NO knowledge horizon and is asking about whatever is
    durable now. It decides how the annulment manifest is narrowed (see
    ``snapper.data.repository.annulment_knowledge_bound``) and nothing else. It
    is NOT the same fact as ``current_truth`` even though the routes derive both
    from ``as_of is None``: the snapshotter reads at its own unrequested tick —
    a current-truth HORIZON — while deliberately leaving the money-disclosure
    grant off. Conflating them would either leak present-epoch equity into the
    snapshotter's results or make it answer as though it had named a past
    instant. The default is the conservative one: an explicit horizon.

    ``carry_valuation`` lets a minute without exact evidence use a bounded earlier
    close. Only the API routes grant it. It stays OFF for the snapshotter so a
    persisted sample keeps its exact-minute contract without a recompute from t0.

    ``public_read`` unlocks the ``5A.18`` ``(a″)`` adjusted-total fallback on
    flow families after faithful recovery completes without a solution. Only
    the public series and timeline routes set it; the snapshotter, anchor, and
    replay callers keep it ``False``.

    ``allow_anchor_creation`` still defaults ON, which is the one permissive
    default here and a known wart: it is a durable WRITE reachable from a GET, so
    a caller that forgets to state the capability receives it. Flipping it is a
    defense-in-depth change, not a fix — every current construction site passes
    the flag explicitly or is deliberately permissive — and it requires auditing
    ``_DEFAULT_READ_POLICY`` and every implicit construction site together, so it
    belongs in its own change rather than riding along with an authority fix.
    """

    allow_anchor_creation: bool = True
    current_truth: bool = False
    current_truth_horizon: bool = False
    carry_valuation: bool = False
    public_read: bool = False


_DEFAULT_READ_POLICY: Final[PnlSeriesReadPolicy] = PnlSeriesReadPolicy()
"""Shared default read policy: anchor creation permitted, overlay disabled.

The overlay-disabled default makes the observed-equity disclosure opt-in, so a
caller that never sets ``current_truth`` (the snapshotter, any historical read)
can never leak present-epoch equity onto its result."""


@dataclass(frozen=True, slots=True)
class _AnchorLoadRequest:
    """One anchor boundary with optional preloaded request evidence."""

    scope: _AnchorScope
    allow_anchor_creation: bool
    preloaded_evidence: _SeriesReadEvidence | None


@dataclass(frozen=True, slots=True)
class _AnchorLoadResult:
    """The visible anchor, its validated scope, and any prefix already captured.

    ``scope`` is the NORMALIZED scope the anchor was actually loaded or created
    against, returned so the series replay reuses the exact horizons and horizon
    INTENT the anchor boundary used rather than re-deriving them from raw
    arguments and risking a different manifest narrowing.
    """

    anchor: _ResolvedPnlAnchor | None
    scope: _AnchorScope
    execution_prefix: PnlTimelineExecutionPrefix | None


@dataclass(frozen=True, slots=True)
class _SeriesReplayInputs:
    """Bounded suffix rows, lineage, accruals, and global evidence reasons.

    ``applied_annulments`` is read straight off the certified prefix this replay
    consumed, so the series can disclose exactly the corrections its own fold
    applied rather than a set some later read might compute differently.
    ``raw_watermarks`` certifies the physical prefix before that annulment fold.
    """

    loaded_execution_rows: list[PnlTimelineOpeningExecutionRow]
    replayed_execution_rows: list[PnlTimelineOpeningExecutionRow]
    accrual_rows: list[PnlTimelineAccrualRow]
    reference_tip: datetime
    reference_execution_rows: list[PnlTimelineOpeningExecutionRow]
    reference_accrual_rows: list[PnlTimelineAccrualRow]
    lineage: dict[str, TimelineExecutionLineage]
    fill_gap_reason: PnlIncompletenessReasonEntry | None
    late_pre_activation_reason: PnlIncompletenessReasonEntry | None
    applied_annulments: tuple[PnlTimelineAppliedAnnulment, ...]
    raw_watermarks: Mapping[str, int]
    fill_witness_cut: PnlTimelineFillWitnessCut | None = None
    initial_last_effective: Mapping[_PoolKey, datetime] = field(default_factory=dict)
    initial_applied_watermarks: Mapping[str, int] = field(default_factory=dict)
    carried_price_ref_spans: Mapping[str, tuple[datetime, datetime]] = field(default_factory=dict)
    carried_display_spans: Mapping[str, tuple[datetime, datetime]] = field(default_factory=dict)
    carried_seen_instruments: tuple[str, ...] = ()
    carried_pool_keys: tuple[_PoolKey, ...] = ()
    checkpoint_minute: datetime | None = None
    validated_opening: TimelineOpening | None = None


@dataclass(frozen=True, slots=True)
class _SeriesReplayAccountingTail:
    """Windowed executions, accruals, and lineage skipped by metadata-only probes."""

    replayed_execution_rows: list[PnlTimelineOpeningExecutionRow]
    accrual_rows: list[PnlTimelineAccrualRow]
    reference_tip: datetime
    reference_execution_rows: list[PnlTimelineOpeningExecutionRow]
    reference_accrual_rows: list[PnlTimelineAccrualRow]
    lineage: dict[str, TimelineExecutionLineage]
    late_pre_activation_reason: PnlIncompletenessReasonEntry | None


@dataclass(frozen=True, slots=True)
class _SeriesMarketRefs:
    """Partitioned symbol references and initial untrusted price reasons for a series."""

    trusted_refs: list[InstrumentSymbolRefRow]
    quote_by_instrument: dict[str, str]
    base_by_instrument: dict[str, str]
    untrusted_price_reasons_by_instrument: dict[str, set[PnlIncompletenessReason]]
    anchor_ref_by_instrument: dict[str, InstrumentSymbolRefRow] = field(default_factory=dict)


class _CheckpointResumeFallbackError(Exception):
    """Internal signal requesting an anchor replay after a resume soundness fallback."""

    def __init__(self, reason: PnlCheckpointFallbackReason) -> None:
        """Bind the closed resume fallback reason to emit on anchor replay.

        Args:
            reason: Closed fallback reason explaining why resume cannot serve the suffix.
        """
        super().__init__(reason)
        self.reason: PnlCheckpointFallbackReason = reason


class PnlAnchorEvidenceError(ValueError):
    """The durable evidence plane cannot support a truthful activation anchor."""


class PnlFrozenReplayEvidenceChangedError(RuntimeError):
    """The certified generation or admission probe spans different execution evidence."""


def _canonical_anchor_json(model: BaseModel) -> str:
    """Serialize one validated anchor payload deterministically and finitely."""
    return json.dumps(
        model.model_dump(mode="json"),
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _canonical_watermarks(watermarks: Mapping[str, int]) -> str:
    """Serialize one validated watermark map in canonical key order."""
    return json.dumps(
        dict(watermarks),
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    )


def _watermarks_are_valid(watermarks: Mapping[str, int]) -> bool:
    """Return whether every present exchange has a positive canonical sequence."""
    return all(
        bool(exchange)
        and exchange == exchange.strip().lower()
        and not isinstance(sequence, bool)
        and sequence > 0
        for exchange, sequence in watermarks.items()
    )


def _anchor_annulment_payloads(
    annulments: Sequence[PnlTimelineAppliedAnnulment],
) -> tuple[_AnchorAnnulmentPayload, ...]:
    """Project the sealed prefix's applied corrections into the anchor audit.

    Stably ordered by scope coordinate so the persisted canonical JSON is a
    function of WHICH corrections applied and never of the order a read
    happened to return them in.

    Args:
        annulments: The corrections the certified prefix proved and applied.

    Returns:
        The canonical anchor annulment audit entries.
    """
    return tuple(
        _AnchorAnnulmentPayload(
            public_id=annulment["public_id"],
            target_execution_public_id=annulment["target_execution_public_id"],
            target_execution_digest=annulment["target_execution_digest"],
            exchange=annulment["exchange"],
            scope_sequence=annulment["scope_sequence"],
        )
        for annulment in sorted(
            annulments,
            key=lambda row: (row["exchange"], row["scope_sequence"]),
        )
    )


def _anchor_payloads(
    derivation: TimelineOpeningDerivation,
    annulments: Sequence[PnlTimelineAppliedAnnulment],
) -> tuple[_AnchorOpeningPayload, _AnchorContributionsPayload]:
    """Build canonical v3 persisted payloads from a pure opening derivation.

    Args:
        derivation: The pure opening derivation this anchor seeds from.
        annulments: The corrections the sealed activation prefix applied, so
            the permanent anchor records what its opening actually folded.

    Returns:
        The canonical opening and contribution payloads.
    """
    pools = tuple(
        _AnchorPoolPayload(
            instrument_public_id=valuation.instrument_public_id,
            shard_key=valuation.shard_key,
            exchange=valuation.exchange,
            position_qty=valuation.position_qty,
            historical_entry_price=valuation.historical_entry_price,
            t0_mark=valuation.t0_mark,
            opening_unrealized_value=valuation.opening_unrealized_value,
        )
        for valuation in derivation.per_pool
    )
    quantities_by_instrument: dict[str, list[float]] = {}
    for pool in pools:
        quantities_by_instrument.setdefault(pool.instrument_public_id, []).append(pool.position_qty)
    native_basket = {
        instrument_public_id: math.fsum(quantities_by_instrument[instrument_public_id])
        for instrument_public_id in sorted(quantities_by_instrument)
    }
    opening = _AnchorOpeningPayload(
        schema_version=_ANCHOR_SCHEMA_VERSION,
        pools=pools,
        native_basket=native_basket,
        annulments=_anchor_annulment_payloads(annulments),
    )
    contributions = _AnchorContributionsPayload(
        schema_version=_ANCHOR_SCHEMA_VERSION,
        pools=tuple(
            _AnchorContributionPoolPayload(
                instrument_public_id=pool.instrument_public_id,
                shard_key=pool.shard_key,
                exchange=pool.exchange,
                weights=(
                    _AnchorWeightPayload(
                        origin="unattributed",
                        strategy_name=None,
                        quantity=abs(pool.position_qty),
                    ),
                ),
            )
            for pool in pools
        ),
    )
    return opening, contributions


def _require_uuid(value: str, field_name: str) -> None:
    """Require one canonical UUID string in persisted anchor metadata."""
    try:
        canonical = str(UUID(value))
    except (AttributeError, TypeError, ValueError) as exc:
        raise PnlAnchorEvidenceError(f"anchor {field_name} must be a UUID") from exc
    if value != canonical:
        raise PnlAnchorEvidenceError(f"anchor {field_name} must be canonical")


def _validated_anchor_raw_unrealized(row: PortfolioPnlAnchorRow) -> float:
    """Validate canonical row metadata and return its finite raw audit value."""
    try:
        normalized_ccy = normalize_portfolio_pnl_valuation_ccy(row["valuation_ccy"])
        expected_public_id = portfolio_pnl_anchor_public_id(
            row["wallet_public_id"],
            row["mode"],
            normalized_ccy,
        )
    except ValueError as exc:
        raise PnlAnchorEvidenceError("anchor scope identity is invalid") from exc
    if (
        row["valuation_ccy"] != normalized_ccy
        or row["public_id"] != expected_public_id
        or row["epoch_public_id"] != row["public_id"]
        or row["point_kind"] != "anchor"
        or row["calc_version"] not in (PNL_ANCHOR_CALC_VERSION, PNL_CARRIED_ANCHOR_CALC_VERSION)
        or row["valuation_status"] != "complete"
        or type(row["realized_pnl"]) is not float
        or not is_exact_zero(row["realized_pnl"])
        or type(row["fee_pnl"]) is not float
        or not is_exact_zero(row["fee_pnl"])
        or type(row["accrual_pnl"]) is not float
        or not is_exact_zero(row["accrual_pnl"])
        or type(row["external_flow_adjustment"]) is not float
        or not is_exact_zero(row["external_flow_adjustment"])
        or row["cash_usd"] is not None
        or row["position_value_usd"] is not None
        or row["drawdown"] is not None
        or row["mark_source"] != PNL_TIMELINE_MARK_SOURCE
        or row["mark_time"] != row["point_time"]
        or row["watermarks_json"] is None
        or row["opening_basket_json"] is None
        or row["contributions_json"] is None
    ):
        raise PnlAnchorEvidenceError("anchor row metadata is not canonical")
    _require_uuid(row["public_id"], "public_id")
    _require_uuid(row["session_id"], "session_id")
    _require_uuid(row["epoch_public_id"], "epoch_public_id")
    if isinstance(row["sequence_id"], bool) or row["sequence_id"] <= 0:
        raise PnlAnchorEvidenceError("anchor sequence_id must be positive")
    if (
        row["point_time"].utcoffset() != timedelta(0)
        or row["point_time"].second != 0
        or row["point_time"].microsecond != 0
        or row["timestamp"].utcoffset() != timedelta(0)
        or row["timestamp"] < row["point_time"]
    ):
        raise PnlAnchorEvidenceError("anchor timestamps must form a canonical UTC activation cut")
    raw_unrealized = row["unrealized_pnl"]
    if not isinstance(raw_unrealized, float) or not math.isfinite(raw_unrealized):
        raise PnlAnchorEvidenceError("anchor raw opening unrealized audit must be finite")
    return raw_unrealized


def _decode_anchor_payloads(
    row: PortfolioPnlAnchorRow,
) -> tuple[_AnchorOpeningPayload, _AnchorContributionsPayload, dict[str, int]]:
    """Strictly decode canonical JSON payloads from one validated anchor row."""
    opening_model = (
        _CarriedAnchorOpeningPayload
        if row["calc_version"] == PNL_CARRIED_ANCHOR_CALC_VERSION
        else _AnchorOpeningPayload
    )
    try:
        opening_payload = opening_model.model_validate_json(
            cast(str, row["opening_basket_json"]),
            strict=True,
        )
        contributions_payload = _AnchorContributionsPayload.model_validate_json(
            cast(str, row["contributions_json"]),
            strict=True,
        )
        watermarks = _WATERMARKS_ADAPTER.validate_json(
            cast(str, row["watermarks_json"]),
            strict=True,
        )
    except ValidationError as exc:
        raise PnlAnchorEvidenceError("anchor payload validation failed") from exc
    if (
        not _watermarks_are_valid(watermarks)
        or row["watermarks_json"] != _canonical_watermarks(watermarks)
        or row["opening_basket_json"] != _canonical_anchor_json(opening_payload)
        or row["contributions_json"] != _canonical_anchor_json(contributions_payload)
    ):
        raise PnlAnchorEvidenceError("anchor payload JSON is not canonical")
    return opening_payload, contributions_payload, watermarks


def _validate_anchor_mark_source_minutes(opening: _AnchorOpeningPayload, t0: datetime) -> None:
    """Require each recorded source to be a whole UTC minute at or before t0."""
    if not isinstance(opening, _CarriedAnchorOpeningPayload):
        return
    for pool in opening.pools:
        source = pool.t0_mark_source_minute
        if source is not None and (
            source.utcoffset() != timedelta(0)
            or source.second != 0
            or source.microsecond != 0
            or source > t0
        ):
            raise PnlAnchorEvidenceError("anchor mark source must be a UTC minute at or before t0")


def _validate_anchor_annulment_topology(opening_payload: _AnchorOpeningPayload) -> None:
    """Require stably ordered, uniquely targeted corrections in one anchor audit.

    Mirrors the manifest's own TOTAL uniqueness on both the target execution
    and its scope slot, so a persisted anchor that claims to have folded two
    corrections of one booking is refused rather than believed.

    Args:
        opening_payload: The decoded v3 opening audit.

    Raises:
        PnlAnchorEvidenceError: If the audit is unordered or not uniquely
            targeted.
    """
    annulments = opening_payload.annulments
    expected_order = tuple(sorted(annulments, key=lambda row: (row.exchange, row.scope_sequence)))
    if annulments != expected_order:
        raise PnlAnchorEvidenceError("anchor annulments are not stably ordered")
    targets = [row.target_execution_public_id for row in annulments]
    coordinates = [(row.exchange, row.scope_sequence) for row in annulments]
    if len(set(targets)) != len(targets) or len(set(coordinates)) != len(coordinates):
        raise PnlAnchorEvidenceError("anchor annulments are not uniquely targeted")


def _validate_anchor_payload_topology(
    opening_payload: _AnchorOpeningPayload,
    contributions_payload: _AnchorContributionsPayload,
) -> None:
    """Require stable unique opening pools and matching contribution identities."""
    _validate_anchor_annulment_topology(opening_payload)
    expected_pool_order = tuple(
        sorted(
            opening_payload.pools,
            key=lambda pool: (pool.instrument_public_id, pool.shard_key),
        )
    )
    if opening_payload.pools != expected_pool_order:
        raise PnlAnchorEvidenceError("anchor pools are not stably ordered")
    opening_keys = [(pool.instrument_public_id, pool.shard_key) for pool in opening_payload.pools]
    if len(opening_keys) != len(set(opening_keys)):
        raise PnlAnchorEvidenceError("anchor pools are not unique")
    contribution_keys = [
        (pool.instrument_public_id, pool.shard_key) for pool in contributions_payload.pools
    ]
    if contribution_keys != opening_keys:
        raise PnlAnchorEvidenceError("anchor contribution pools do not match opening pools")


def _opening_pool_from_payload(
    pool: _AnchorPoolPayload,
    contribution: _AnchorContributionPoolPayload,
) -> OpeningPool:
    """Validate one pool's arithmetic and return its rebased kernel seed."""
    expected_unrealized = pool.position_qty * (pool.t0_mark - pool.historical_entry_price)
    if (
        not math.isfinite(expected_unrealized)
        or expected_unrealized != pool.opening_unrealized_value
        or contribution.exchange != pool.exchange
        or len(contribution.weights) != 1
        or contribution.weights[0].origin != "unattributed"
        or contribution.weights[0].strategy_name is not None
        or contribution.weights[0].quantity != abs(pool.position_qty)
    ):
        raise PnlAnchorEvidenceError("anchor pool arithmetic or contribution is inconsistent")
    return OpeningPool(
        instrument_public_id=pool.instrument_public_id,
        shard_key=pool.shard_key,
        exchange=pool.exchange,
        position_qty=pool.position_qty,
        entry_price=pool.t0_mark,
    )


def _resolve_anchor_opening(
    row: PortfolioPnlAnchorRow,
    opening_payload: _AnchorOpeningPayload,
    contributions_payload: _AnchorContributionsPayload,
    raw_unrealized: float,
) -> tuple[TimelineOpening, dict[tuple[str, datetime], float]]:
    """Reconcile native/raw audits and rebuild rebased pools plus frozen marks."""
    quantities_by_instrument: dict[str, list[float]] = {}
    opening_pools: list[OpeningPool] = []
    frozen_marks: dict[tuple[str, datetime], float] = {}
    raw_values: list[float] = []
    for pool, contribution in zip(
        opening_payload.pools,
        contributions_payload.pools,
        strict=True,
    ):
        opening_pool = _opening_pool_from_payload(pool, contribution)
        quantities_by_instrument.setdefault(pool.instrument_public_id, []).append(pool.position_qty)
        mark_key = (pool.instrument_public_id, row["point_time"])
        previous_mark = frozen_marks.setdefault(mark_key, pool.t0_mark)
        if previous_mark != pool.t0_mark:
            raise PnlAnchorEvidenceError("one anchor instrument carries conflicting t0 marks")
        opening_pools.append(opening_pool)
        raw_values.append(pool.opening_unrealized_value)
    try:
        expected_basket = {
            instrument_public_id: math.fsum(quantities_by_instrument[instrument_public_id])
            for instrument_public_id in sorted(quantities_by_instrument)
        }
    except OverflowError as exc:
        raise PnlAnchorEvidenceError("anchor native basket audit overflows") from exc
    if opening_payload.native_basket != expected_basket:
        raise PnlAnchorEvidenceError("anchor native basket does not reconcile with its pools")
    try:
        expected_raw_unrealized = math.fsum(raw_values)
    except OverflowError as exc:
        raise PnlAnchorEvidenceError("anchor raw opening audit overflows") from exc
    if expected_raw_unrealized != raw_unrealized:
        raise PnlAnchorEvidenceError("anchor raw opening audit does not reconcile")
    return (
        TimelineOpening(
            pools=tuple(opening_pools),
            t0=row["point_time"],
        ),
        frozen_marks,
    )


def _parse_anchor(row: PortfolioPnlAnchorRow) -> _ResolvedPnlAnchor:
    """Validate a supported persisted anchor and rebuild its rebased kernel seed."""
    raw_unrealized = _validated_anchor_raw_unrealized(row)
    opening_payload, contributions_payload, watermarks = _decode_anchor_payloads(row)
    _validate_anchor_mark_source_minutes(opening_payload, row["point_time"])
    _validate_anchor_payload_topology(opening_payload, contributions_payload)
    opening, frozen_marks = _resolve_anchor_opening(
        row,
        opening_payload,
        contributions_payload,
        raw_unrealized,
    )
    return _ResolvedPnlAnchor(
        row=row,
        opening=opening,
        marks=frozen_marks,
        watermarks=dict(watermarks),
        annulments=opening_payload.annulments,
    )


def _parse_scoped_anchor(
    row: PortfolioPnlAnchorRow,
    wallet_public_id: str,
    mode: str,
    valuation_ccy: str,
) -> _ResolvedPnlAnchor:
    """Parse an anchor and require it to belong to the requested scope."""
    parsed = _parse_anchor(row)
    if (
        row["wallet_public_id"] != wallet_public_id
        or row["mode"] != mode
        or row["valuation_ccy"] != valuation_ccy
    ):
        raise PnlAnchorEvidenceError("visible anchor crossed the requested scope")
    return parsed


@dataclass(frozen=True, slots=True)
class PnlFillMarker:
    """One immutable execution projected as an executed timeline marker."""

    marker_time: datetime
    instrument_public_id: str
    side: str
    size: float
    price: float | None
    execution_public_id: str
    order_public_id: str
    status: str
    kind: Literal["fill"] = field(default="fill", init=False)
    outcome: Literal["executed"] = field(default="executed", init=False)


@dataclass(frozen=True, slots=True)
class PnlSignalMarker:
    """One source signal with its independently established fill outcome."""

    marker_time: datetime
    instrument_public_id: str
    side: str
    strategy_name: str | None
    strength: float
    reason: str
    price: float | None
    signal_public_id: str
    outcome: Literal["executed", "no_fill"]
    status: Literal["executed", "no_fill"]
    kind: Literal["signal"] = field(default="signal", init=False)


@dataclass(frozen=True, slots=True)
class PnlAiDecisionMarker:
    """One append-only AI decision event and its observable outcome."""

    marker_time: datetime
    instrument_public_id: str
    strategy_public_id: str
    review_public_id: str
    event_public_id: str
    decision: str | None
    rationale: str | None
    outcome: Literal["executed", "rejected", "no_fill"]
    status: str
    kind: Literal["ai_decision"] = field(default="ai_decision", init=False)


type PnlTimelineMarker = PnlFillMarker | PnlSignalMarker | PnlAiDecisionMarker
"""Service-layer marker union emitted in chronological chart order."""


@dataclass(frozen=True, slots=True)
class PnlFxRateSource:
    """One used FX plane expressed with conversion provenance."""

    source_currency: str
    valuation_currency: str
    base_currency: str
    quote_currency: str
    exchange: str


class _SampleCoverageAudit(BaseModel):
    """The venue-scope disclosure parsed from one persisted sample's audit JSON."""

    model_config = ConfigDict(extra="ignore", strict=True)

    venue_scope: str
    external_flows_adjusted: bool


class _SampleAuditEnvelope(BaseModel):
    """The minimal projection of a sample's audit JSON the overlay reads back."""

    model_config = ConfigDict(extra="ignore", strict=True)

    coverage: _SampleCoverageAudit


@dataclass(frozen=True, slots=True)
class PnlPointEquityOverlay:
    """The persisted observed-equity stocks overlaid on one series point (D13).

    Every field is populated together from one ``complete`` sample or is ``None``
    together when the point's minute has no qualifying sample. ``equity`` is
    ``cash + position_value`` computed from the SAME persisted floats the sample
    stored, never an independent recompute.
    """

    equity: float | None
    cash: float | None
    position_value: float | None
    drawdown: float | None


@dataclass(frozen=True, slots=True)
class PnlEquityCoverage:
    """Envelope-level disclosure of the observed-equity overlay (D13/R10/R11).

    ``sampled`` is ``True`` only for a current-truth scope whose window is
    backed by at least one ``complete`` current-epoch sample that survived
    valuation into the requested currency; every other scope and every
    fail-closed withholding reports ``sampled=False`` with null/zero
    provenance. ``venue_scope`` and ``external_flows_adjusted`` are surfaced from
    the samples' uniform coverage blocks; ``complete_minutes`` / ``first_minute``
    / ``last_minute`` describe the ``complete`` sample minutes in the requested
    window; ``sample_calc_version`` is the exact backing sample version.

    Samples persist in USD alone, so a non-USD request is served by converting
    each minute's stocks at that same minute's proven fiat close.
    ``valuation_basis`` is the currency the served stocks are denominated in and
    ``converted_from`` names the persisted basis whenever a conversion was
    applied, so a consumer can never mistake a converted number for a natively
    sampled one. ``conversion_rate_source`` is the elected venue plane backing
    every converted minute. ``conversion_withheld_minutes`` counts the
    ``complete`` sample minutes dropped because that exact minute had no proven
    close — the same fail-closed refusal the curve applies, never a nearest
    minute or a carried rate. ``drawdown_withheld_reason`` is set on a converted
    overlay because a drawdown's running peak is basis-dependent: converting a
    USD-peak fraction would misstate the target-currency drawdown, so the
    fraction is withheld rather than restated (Phase-6 scope).
    """

    sampled: bool
    venue_scope: Literal["spot_only"] | None
    external_flows_adjusted: bool | None
    complete_minutes: int
    first_minute: datetime | None
    last_minute: datetime | None
    sample_calc_version: str | None
    valuation_basis: str | None
    converted_from: str | None
    conversion_rate_source: str | None
    conversion_withheld_minutes: int
    drawdown_withheld_reason: Literal["currency_basis_unsupported"] | None


@dataclass(frozen=True, slots=True)
class _EquityOverlayRequest:
    """The inputs one series computation hands the overlay resolver.

    ``current_truth`` is the caller's explicit, safe-by-default OFF money-disclosure
    grant (``PnlSeriesReadPolicy.current_truth``), which the routes set to ``as_of
    is None`` (a live current-truth read) and which every historical, snapshotter,
    or other internal caller leaves ``False``. It is deliberately decoupled from
    anchor-creation permission, so granting anchor creation never, by itself,
    resolves an overlay. A global fill-evidence gap also disables disclosure.
    """

    wallet_public_id: str
    mode: str
    valuation_ccy: str
    epoch_public_id: str
    activation_t0: datetime
    from_time: datetime
    to_time: datetime
    current_truth: bool
    as_of: datetime
    points: tuple[PnlTimelinePoint, ...]
    granularity: str


@dataclass(frozen=True, slots=True)
class _EquityOverlayResult:
    """The resolved per-minute overlay map and its envelope disclosure."""

    overlay: Mapping[datetime, PnlPointEquityOverlay]
    coverage: PnlEquityCoverage


_EMPTY_EQUITY_OVERLAY: Final[PnlPointEquityOverlay] = PnlPointEquityOverlay(
    equity=None,
    cash=None,
    position_value=None,
    drawdown=None,
)
"""The null overlay served for any point with no qualifying sample."""

_EMPTY_EQUITY_OVERLAY_MAP: Final[Mapping[datetime, PnlPointEquityOverlay]] = MappingProxyType({})
"""Shared immutable empty overlay map for unsampled series results."""

_USD_VALUATION_BASIS: Final[str] = "USD"
"""The only currency Phase-5B samples persist in; every other basis is converted."""

_UNSAMPLED_EQUITY_COVERAGE: Final[PnlEquityCoverage] = PnlEquityCoverage(
    sampled=False,
    venue_scope=None,
    external_flows_adjusted=None,
    complete_minutes=0,
    first_minute=None,
    last_minute=None,
    sample_calc_version=None,
    valuation_basis=None,
    converted_from=None,
    conversion_rate_source=None,
    conversion_withheld_minutes=0,
    drawdown_withheld_reason=None,
)
"""The disclosure for every unsampled or fail-closed overlay resolution."""

_UNSAMPLED_EQUITY_OVERLAY_RESULT: Final[_EquityOverlayResult] = _EquityOverlayResult(
    overlay=_EMPTY_EQUITY_OVERLAY_MAP,
    coverage=_UNSAMPLED_EQUITY_COVERAGE,
)
"""The resolver result withholding the overlay from the whole response."""


@dataclass(frozen=True)
class PnlWalletSeriesResult(PnlTimelineResult):
    """A pure P&L series augmented with attributable FX rate venues.

    ``replay_metadata`` is the optional Phase-5B late-fill boundary (R3),
    populated only when :func:`build_wallet_pnl_series` is called with a baseline
    watermark map and the scope has a visible anchor with a post-t0 window; it
    stays ``None`` for every existing caller so their result shape is unchanged.

    ``equity_overlay`` maps a point minute to its persisted observed-equity stocks
    (D13) and ``equity_coverage`` is the envelope disclosure. Both default to the
    unsampled shape, so a pre-activation, empty, historical, or non-USD result
    carries a null overlay without a sample read.

    ``applied_annulments`` is the series-level correction disclosure (A3): the
    exact repudiations the certified prefix behind THESE numbers folded away,
    copied from that prefix rather than re-derived. It stays empty for a result
    built without any execution evidence — no anchor, or a wholly pre-activation
    window — because such a result folded nothing and must not claim otherwise.
    """

    rate_sources: tuple[PnlFxRateSource, ...]
    replay_metadata: PnlSeriesReplayMetadata | None = None
    equity_overlay: Mapping[datetime, PnlPointEquityOverlay] = _EMPTY_EQUITY_OVERLAY_MAP
    equity_coverage: PnlEquityCoverage = _UNSAMPLED_EQUITY_COVERAGE
    applied_annulments: tuple[PnlTimelineAppliedAnnulment, ...] = ()
    checkpoint_write: PnlOpeningCheckpointWrite | None = field(default=None, kw_only=True)
    checkpoint_capture_refusal: str | None = field(default=None, kw_only=True)
    checkpoint_resume_fallback: str | None = field(default=None, kw_only=True)

    def equity_overlay_at(self, point_time: datetime) -> PnlPointEquityOverlay:
        """Return the persisted equity overlay for one point, or the null overlay.

        Args:
            point_time: The exact grid minute of the point being projected.

        Returns:
            The overlay stored for that minute, or the all-null overlay when the
            minute has no qualifying sample.
        """
        return self.equity_overlay.get(point_time, _EMPTY_EQUITY_OVERLAY)


@dataclass(frozen=True, slots=True)
class PnlWalletTimelineResult:
    """One reconstructed series with a bounded marker overlay.

    ``applied_annulments`` is the disclosure seam for the series-level
    correction channel: it names, without any re-derivation, exactly which
    repudiations the certified prefix behind THIS result folded. It is carried
    here rather than recomputed downstream because only the fold that excluded
    a booking can honestly say it did — a later independent read could see a
    different manifest and disagree with the numbers already returned. The
    transport-level disclosure that consumes it is a separate slice; an empty
    tuple means the scope's history is uncorrected.
    """

    series: PnlWalletSeriesResult
    markers: tuple[PnlTimelineMarker, ...]
    marker_limit: int
    markers_truncated: bool
    applied_annulments: tuple[PnlTimelineAppliedAnnulment, ...] = ()


def _empty_pnl_series(granularity: str, valuation_ccy: str) -> PnlWalletSeriesResult:
    """Return the honest no-anchor result without inventing pre-activation points."""
    return PnlWalletSeriesResult(
        points=(),
        granularity=granularity,
        valuation_ccy=valuation_ccy,
        rate_sources=(),
    )


def _metadata_only_pnl_series(
    granularity: str,
    valuation_ccy: str,
    replay_metadata: PnlSeriesReplayMetadata | None,
    applied_annulments: tuple[PnlTimelineAppliedAnnulment, ...],
) -> PnlWalletSeriesResult:
    """Return certified replay metadata and annulments without valuing market data or points."""
    return replace(
        _empty_pnl_series(granularity, valuation_ccy),
        replay_metadata=replay_metadata,
        applied_annulments=applied_annulments,
    )


def _preactivation_pnl_series(
    anchor: _ResolvedPnlAnchor,
    from_time: datetime,
    to_time: datetime,
    granularity: str,
    valuation_ccy: str,
) -> PnlWalletSeriesResult:
    """Return a wholly pre-t0 grid without demanding post-activation evidence."""
    result = _timed_build_pnl_timeline(
        (),
        (),
        anchor.marks,
        TimelineWindow(
            from_time=from_time,
            to_time=to_time,
            granularity=granularity,
            valuation_ccy=valuation_ccy,
        ),
        opening=anchor.opening,
    )
    return PnlWalletSeriesResult(
        points=result.points,
        granularity=result.granularity,
        valuation_ccy=result.valuation_ccy,
        rate_sources=(),
    )


def _execution_rows_with_effective_time(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    initial_last_effective: Mapping[_PoolKey, datetime] | None = None,
) -> list[tuple[PnlTimelineOpeningExecutionRow, datetime]]:
    """Pair each suffix execution with its per-pool monotone-clamped event time.

    The single source of the service-level clamp: each durable shard pool's
    running maximum event time is carried forward so an out-of-order row is placed
    at that maximum. Both the accounting window bound
    (:func:`_series_replay_execution_windows`) and the replay-metadata boundary
    (:func:`_derive_series_replay_metadata`) read this exact result, so the clamp
    arithmetic is written once and never duplicated.

    Args:
        execution_rows: Suffix rows in ``(exchange, scope_sequence)`` order.
        initial_last_effective: Optional checkpoint per-pool replay cursors.

    Returns:
        Each row paired with its clamped effective time, preserving input order.
    """
    last_effective: dict[tuple[str, str], datetime] = dict(initial_last_effective or {})
    paired: list[tuple[PnlTimelineOpeningExecutionRow, datetime]] = []
    for row in execution_rows:
        pool_key = (row["instrument_public_id"], row["shard_key"])
        event_time = row["timestamp"]
        effective_time = max(last_effective.get(pool_key, event_time), event_time)
        last_effective[pool_key] = effective_time
        paired.append((row, effective_time))
    return paired


def _series_replay_execution_windows(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    to_time: datetime,
    reference_tip: datetime,
    initial_last_effective: Mapping[_PoolKey, datetime] | None = None,
) -> tuple[list[PnlTimelineOpeningExecutionRow], list[PnlTimelineOpeningExecutionRow]]:
    """Return the accounting and reference windows under the same effective clock."""
    paired = _execution_rows_with_effective_time(execution_rows, initial_last_effective)
    replayed = [row for row, effective_time in paired if effective_time <= to_time]
    if reference_tip == to_time:
        return replayed, replayed
    return replayed, [row for row, effective_time in paired if effective_time <= reference_tip]


@dataclass(frozen=True, slots=True)
class PnlSeriesReplayMetadata:
    """Late-fill boundary derived from one series computation's suffix (R3).

    The snapshotter passes the per-exchange baseline watermark map reflected in
    its already-persisted samples; the engine reports, without duplicating the
    clamp, which suffix executions crossed that baseline and how far the watermark
    advanced. ``max_scope_sequence_by_exchange`` is the greatest ``scope_sequence``
    per exchange whose clamped effective time is at or before the series ``to_time``
    — the watermark the samples through ``to_time`` reflect, recorded by the caller
    as the next baseline. ``earliest_affected_minute`` is the minute ceiling of the
    earliest clamped effective time among executions ABOVE the caller's baseline,
    or ``None`` when no suffix execution crosses it. The caller supersedes forward
    only when that minute is at or before its last persisted minute.

    A probe against a prior durable generation also sets ``detection_watermarks``.
    This cut retains already scanned raw sequences after their effective rows are
    annulled. It admits new sequences only through the current effective end.
    A newly known annulment inside that prior cut can move the earliest affected
    minute back to the first post-activation minute.
    ``raw_execution_watermarks`` gives the complete certified ledger coordinates
    before effective-time clipping, including immutable rows excluded by annulments.
    It is the evidence cut a snapshotter must recertify when replay resumes.
    ``execution_manifest_digest`` names the certified annulments that were
    applied to that same raw cut.
    ``has_fill_gap`` records whether the associated venue witness read proved a gap.
    ``fill_witness_cut`` identifies the bounded physical venue event candidates
    used by that execution certificate.
    ``sample_watermarks_by_minute`` gives each persisted writer minute its own
    causal execution boundary, independent of the chunk end.
    """

    max_scope_sequence_by_exchange: dict[str, int]
    earliest_affected_minute: datetime | None
    detection_watermarks: dict[str, int] | None = None
    raw_execution_watermarks: dict[str, int] | None = None
    execution_manifest_digest: str | None = None
    has_fill_gap: bool | None = None
    fill_witness_cut: PnlTimelineFillWitnessCut | None = None
    sample_watermarks_by_minute: dict[datetime, dict[str, int]] | None = None


@dataclass(frozen=True, slots=True)
class _SeriesAssembly:
    """Every envelope-level disclosure wrapped around one built series.

    Bundled rather than passed separately so the assembly seam keeps a small
    parameter surface as disclosures accumulate: FX provenance, the optional
    late-fill boundary, the applied corrections, and the equity-overlay request
    all attach to the same result and are never independently derivable from it.
    """

    rate_sources: tuple[PnlFxRateSource, ...]
    replay_metadata: PnlSeriesReplayMetadata | None
    applied_annulments: tuple[PnlTimelineAppliedAnnulment, ...]
    overlay_request: _EquityOverlayRequest
    checkpoint_write: PnlOpeningCheckpointWrite | None = None
    checkpoint_capture_refusal: str | None = None
    checkpoint_resume_fallback: str | None = None


@dataclass(frozen=True, slots=True)
class _SeriesRequirementInput:
    """Inputs for planning ordinary or checkpoint-resumed FX evidence."""

    replay: _SeriesReplayInputs
    trusted_replayed_rows: Sequence[PnlTimelineOpeningExecutionRow]
    mark_request: _MarkCarryRequest
    options: PnlSeriesReplayOptions
    policy: PnlSeriesReadPolicy
    opening: TimelineOpening


class _SeriesRequirementPlan(NamedTuple):
    """Requirement walks, carry plan, and identity pins for FX loading."""

    mark_requirements: _FxInstrumentRequirements
    event_requirements: _FxInstrumentRequirements
    mark_carry: _MarkCarryPlan
    identity_planes: _FxIdentityPlanes


def _ceil_to_minute(instant: datetime) -> datetime:
    """Return the first minute-aligned instant at or after ``instant``."""
    floored = instant.replace(second=0, microsecond=0)
    return floored if floored == instant else floored + timedelta(minutes=1)


@dataclass(frozen=True, slots=True)
class _ReplayMetadataSeed:
    """Optional checkpoint cursors and applied watermarks seeding metadata replay."""

    last_effective: Mapping[_PoolKey, datetime] = field(default_factory=dict)
    applied_watermarks: Mapping[str, int] = field(default_factory=dict)


_EMPTY_METADATA_SEED: Final[_ReplayMetadataSeed] = _ReplayMetadataSeed()
"""Shared empty metadata seed for ordinary anchor replay."""


def _derive_series_replay_metadata(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    baseline_watermarks: Mapping[str, int],
    to_time: datetime,
    *,
    rewind_scope_regressions: bool = False,
    seed: _ReplayMetadataSeed = _EMPTY_METADATA_SEED,
) -> PnlSeriesReplayMetadata:
    """Derive the late-fill boundary from the clamped suffix and one baseline.

    Reuses :func:`_execution_rows_with_effective_time` so the effective-time clamp
    is never re-implemented. An execution counts toward the advanced watermark only
    when its clamped effective time is at or before ``to_time``; it counts toward
    the earliest affected minute only when its ``scope_sequence`` exceeds the
    caller's baseline for its exchange (defaulting to zero for an unseen exchange).

    A late-fill probe must never run over a resumed suffix: on a resumed read,
    ``earliest_affected_minute`` only sees suffix rows and cannot see earlier
    prefix rows.

    Args:
        execution_rows: The suffix rows already filtered above the anchor
            watermark, in commit order.
        baseline_watermarks: Per-exchange watermark the caller's persisted samples
            already reflect.
        to_time: Inclusive series end bounding the advanced watermark.
        rewind_scope_regressions: Include a late execution's raw event time when
            it precedes its clamped time. Previously served minutes in this gap
            can become untrusted under the replay's scope-order check.
        seed: Verified checkpoint cursors and prefix applied watermarks.

    Returns:
        The advanced per-exchange watermark and the earliest affected minute.
    """
    max_scope_sequence: dict[str, int] = dict(seed.applied_watermarks)
    earliest_affected: datetime | None = None
    for row, effective_time in _execution_rows_with_effective_time(
        execution_rows,
        seed.last_effective,
    ):
        exchange = row["exchange"]
        scope_sequence = row["scope_sequence"]
        if effective_time <= to_time:
            current = max_scope_sequence.get(exchange)
            if current is None or scope_sequence > current:
                max_scope_sequence[exchange] = scope_sequence
        if scope_sequence > baseline_watermarks.get(exchange, 0):
            affected_time = (
                min(row["timestamp"], effective_time)
                if rewind_scope_regressions
                else effective_time
            )
            affected_minute = _ceil_to_minute(affected_time)
            if earliest_affected is None or affected_minute < earliest_affected:
                earliest_affected = affected_minute
    return PnlSeriesReplayMetadata(
        max_scope_sequence_by_exchange=max_scope_sequence,
        earliest_affected_minute=earliest_affected,
    )


def _durable_detection_watermarks(
    prior: Mapping[str, int], effective: Mapping[str, int], certified: Mapping[str, int]
) -> dict[str, int]:
    """Keep already processed coordinates without admitting effective future fills."""
    if any(certified.get(exchange, 0) < sequence for exchange, sequence in prior.items()):
        raise PnlAnchorEvidenceError("P&L detector cut exceeds its certified physical prefix")
    result = dict(prior)
    for exchange, sequence in effective.items():
        result[exchange] = max(result.get(exchange, 0), sequence)
    return result


def _applied_annulment_identity(
    annulment: PnlTimelineAppliedAnnulment,
) -> tuple[str, str, str, str, int]:
    """Return one correction's full certified ledger identity."""
    return (
        annulment["public_id"],
        annulment["target_execution_public_id"],
        annulment["target_execution_digest"],
        annulment["exchange"],
        annulment["scope_sequence"],
    )


def _execution_manifest_digest(annulments: Sequence[PnlTimelineAppliedAnnulment]) -> str:
    """Hash all certified correction identities in canonical order, including an empty set."""
    return execution_manifest_digest(annulments)


async def _new_annulments_inside_replay_cut(
    repo: Repository,
    anchor_load: _AnchorLoadResult,
    replay: _SeriesReplayInputs,
    baseline: Mapping[str, int],
    previous_as_of: datetime,
) -> bool:
    """Check whether the current certified fold changed the pre-existing detector cut.

    Args:
        repo: Source of exact historical physical-prefix and manifest proof.
        anchor_load: Active money scope and its frozen coverage.
        replay: Current replay's certified annulment fold.
        baseline: Raw coordinates previously admitted through the old effective tip.
        previous_as_of: Prior generation's historical knowledge horizon.

    Returns:
        Whether current corrections require rewinding an already scanned suffix.
    """
    scope = anchor_load.scope
    anchor = cast(_ResolvedPnlAnchor, anchor_load.anchor)
    current_ids = {
        row["public_id"]
        for row in replay.applied_annulments
        if anchor.watermarks.get(row["exchange"], 0)
        < row["scope_sequence"]
        <= baseline.get(row["exchange"], 0)
    }
    if not current_ids:
        return False
    try:
        previous = await repo.get_pnl_timeline_execution_prefix_at_watermarks(
            scope.wallet_public_id, scope.mode, baseline, previous_as_of
        )
    except ExecutionChainError:
        return True
    return not current_ids.issubset(row["public_id"] for row in previous["annulments"])


async def _series_replay_metadata(
    repo: Repository,
    anchor_load: _AnchorLoadResult,
    replay: _SeriesReplayInputs,
    options: PnlSeriesReplayOptions,
    window: tuple[datetime, datetime],
) -> PnlSeriesReplayMetadata | None:
    """Derive legacy sample metadata or the durable correction detector's probe."""
    baseline = options.baseline_watermarks
    if baseline is None:
        return None
    _, to_time = window
    previous_as_of = options.previous_replay_as_of
    metadata_seed = _ReplayMetadataSeed(
        last_effective=replay.initial_last_effective,
        applied_watermarks=replay.initial_applied_watermarks,
    )
    metadata = _derive_series_replay_metadata(
        replay.loaded_execution_rows,
        baseline,
        to_time,
        rewind_scope_regressions=previous_as_of is not None,
        seed=metadata_seed,
    )
    metadata = replace(
        metadata,
        raw_execution_watermarks=dict(replay.raw_watermarks),
        execution_manifest_digest=_execution_manifest_digest(replay.applied_annulments),
        has_fill_gap=replay.fill_gap_reason is not None,
        fill_witness_cut=replay.fill_witness_cut,
        sample_watermarks_by_minute=(
            _sample_watermarks_for_window(
                replay.loaded_execution_rows,
                window,
                metadata_seed,
            )
            if options.replay_generation_tip is not None
            else None
        ),
    )
    if previous_as_of is None:
        return metadata
    if previous_as_of > anchor_load.scope.knowledge_horizon:
        raise ValueError("P&L previous replay horizon cannot follow the current one")
    detection = _durable_detection_watermarks(
        baseline, metadata.max_scope_sequence_by_exchange, replay.raw_watermarks
    )
    earliest = metadata.earliest_affected_minute
    if await _new_annulments_inside_replay_cut(repo, anchor_load, replay, baseline, previous_as_of):
        anchor = cast(_ResolvedPnlAnchor, anchor_load.anchor)
        first = anchor.opening.t0 + timedelta(minutes=1)
        earliest = first if earliest is None else min(first, earliest)
    return replace(metadata, detection_watermarks=detection, earliest_affected_minute=earliest)


def _sample_watermarks_for_window(
    rows: Sequence[PnlTimelineOpeningExecutionRow],
    window: tuple[datetime, datetime],
    seed: _ReplayMetadataSeed = _EMPTY_METADATA_SEED,
) -> dict[datetime, dict[str, int]]:
    """Fold the effective execution prefix independently for each exact writer minute."""
    start, end = window
    changes: dict[datetime, dict[str, int]] = {}
    for row, effective in _execution_rows_with_effective_time(rows, seed.last_effective):
        minute = max(start, _ceil_to_minute(effective))
        if minute > end:
            continue
        exchange, scope_sequence = row["exchange"], row["scope_sequence"]
        minute_changes = changes.setdefault(minute, {})
        minute_changes[exchange] = max(minute_changes.get(exchange, 0), scope_sequence)
    result: dict[datetime, dict[str, int]] = {}
    cumulative: dict[str, int] = dict(seed.applied_watermarks)
    minute = start
    while minute <= end:
        for exchange, sequence in changes.get(minute, {}).items():
            cumulative[exchange] = max(cumulative.get(exchange, 0), sequence)
        result[minute] = cumulative.copy()
        minute += timedelta(minutes=1)
    return result


def _rate_minute(moment: datetime) -> datetime:
    """Return the grid minute whose closing bar prices a flow at ``moment``.

    Flooring to the minute selects the bar that CLOSED at that instant — the last
    finalized evidence available when the flow happened — matching the mark
    convention exactly, so a fee and the position it belongs to are valued off the
    same bar and neither can look ahead.

    Args:
        moment: Event time of the flow being converted.

    Returns:
        The minute key to look the rate up under.
    """
    return moment.replace(second=0, microsecond=0)


def build_fx_rates(rows: Sequence[PnlFxRateRow]) -> FxRateMap:
    """Fold FX candle rows into the plane-qualified minute rate map.

    Venue is part of the key, so cross-venue quotes remain distinct evidence. If
    two rows still conflict on the full identity, that key becomes ``NaN`` and
    conversion refuses it rather than allowing row order to elect a price. The
    caller filters the book through one consumer-pinned oriented plane per pair.

    Args:
        rows: Finalized 1m closes from ``get_pnl_fx_rate_candles``.

    Returns:
        Rate map keyed by ``(base, quote, exchange, minute)`` where the minute
        is the instant the bar closed.
    """
    rates: dict[tuple[str, str, str, datetime], float] = {}
    for row in rows:
        key = (
            row["base"],
            row["quote"],
            row["exchange"],
            row["open_at"] + timedelta(minutes=1),
        )
        existing = rates.get(key)
        if existing is not None and existing != row["close"]:
            rates[key] = math.nan
        else:
            rates[key] = row["close"]
    return rates


def _basket_fiat_grid_minutes(start: datetime, end: datetime) -> set[datetime]:
    """Return every minute-aligned grid instant in an inclusive window."""
    minutes: set[datetime] = set()
    cursor = start
    while cursor <= end:
        minutes.add(cursor)
        cursor += timedelta(minutes=1)
    return minutes


def _build_fiat_versions(rows: Sequence[PnlFxRateRow]) -> FiatVersionMap:
    """Index fiat candle version identity by ``(base, quote, exchange, minute)``.

    Deterministic last-writer-wins on a duplicate plane-minute identity; such a
    key already carries a ``NaN`` rate in :func:`build_fx_rates`, so its version
    is never consumed. The minute keys the grid instant the bar closed.

    Args:
        rows: Finalized 1m forex closes from ``get_pnl_fx_rate_candles``.

    Returns:
        Version identity keyed identically to the fiat rate map.
    """
    versions: dict[FxRateKey, CandleVersionIdentity] = {}
    for row in sorted(
        rows,
        key=lambda candle: (
            candle["base"],
            candle["quote"],
            candle["exchange"],
            candle["open_at"],
            candle["candle_id"],
        ),
    ):
        key = (row["base"], row["quote"], row["exchange"], row["open_at"] + timedelta(minutes=1))
        versions[key] = CandleVersionIdentity(
            instrument_public_id=row["instrument_public_id"],
            native_symbol=row["native_symbol"],
            candle_id=row["candle_id"],
            candle_public_id=row["candle_public_id"],
            candle_open_at=row["open_at"],
            candle_timestamp=row["candle_timestamp"],
        )
    return versions


async def load_basket_fiat_evidence(
    repo: Repository,
    currencies: frozenset[str],
    start: datetime,
    end: datetime,
    as_of: datetime,
) -> tuple[FxRateMap, FxVenueMap, FiatVersionMap]:
    """Discover, elect and load the USD fiat forex evidence valuing a basket (D6/R8).

    Every non-USD currency is requested vs USD in both orientations; the existing
    FX plane discovery, coverage election and rate fold are reused verbatim (no new
    conversion math), so a fiat leg values off the SAME finalized forex plane the
    timeline marks use, with the same deterministic tie-break (Walutomat preferred
    for a fully-covered PLN pair). A crypto currency yields no forex plane and is
    silently absent from the venue map, deferring to the crypto plane; a fiat
    currency with no usable close at a minute is absent too and the basket valuator
    fails that minute closed. Scoped to USD because v1 samples only USD scopes (D3).

    Args:
        repo: Repository providing forex plane discovery and candle reads.
        currencies: Distinct basket currencies to price.
        start: Inclusive lower grid minute of the chunk.
        end: Inclusive upper grid minute of the chunk.
        as_of: Knowledge horizon threading every considered instrument, symbol and
            candle version.

    Returns:
        The fiat rate map, the pinned oriented plane per pair, and the parallel
        version identity map — exactly the three fields
        :class:`ValuationEvidence` consumes.
    """
    minutes = _basket_fiat_grid_minutes(start, end)
    requirements: dict[FxPairKey, set[datetime]] = {
        currency_pair_key(currency, "USD"): set(minutes)
        for currency in currencies
        if currency and currency != "USD"
    }
    if not requirements:
        return {}, {}, {}
    candidates = await _discover_fx_candidates(repo, requirements, as_of)
    candidate_planes = _candidate_planes(candidates, {})
    rows = await _load_fx_candidate_rows(repo, requirements, candidate_planes, as_of)
    resolved = _resolve_fx_planes(requirements, candidate_planes, rows, "USD", {})
    rates = build_fx_rates(rows)
    shadow_context = current_fx_shadow_context()
    if shadow_context is not None:
        shadow_context.collect(
            lambda: [
                FxShadowEvaluation(
                    scope_kind="shared_pair",
                    consumer_instrument_public_id=None,
                    pair=pair,
                    target_currency="USD",
                    required_minutes=frozenset(pair_minutes),
                    candidate_planes=frozenset(candidate_planes.get(pair, set())),
                    selected_plane=resolved.get(pair),
                    requested_knowledge_at=as_of,
                    rows=tuple(rows),
                    authoritative_rates=rates,
                )
                for pair, pair_minutes in sorted(requirements.items())
            ]
        )
    return (
        rates,
        resolved,
        _build_fiat_versions(rows),
    )


async def load_basket_fiat_evidence_by_minute(
    repo: Repository,
    currencies: frozenset[str],
    start: datetime,
    end: datetime,
    as_of: datetime,
) -> tuple[FxRateMap, FiatVenuesByMinute, FiatVersionMap]:
    """Load bounded snapshotter basket FX evidence and elect each minute independently.

    Args:
        repo: Repository providing finalized forex planes and candle rows.
        currencies: Distinct currencies of the observed basket balances.
        start: Inclusive first replay minute.
        end: Inclusive last replay minute.
        as_of: Frozen knowledge horizon for all versions read.

    Returns:
        Conflict-checked exact closes, minute-specific oriented pins, and version identities.
    """
    minutes = _basket_fiat_grid_minutes(start, end)
    requirements = {
        currency_pair_key(currency, "USD"): minutes
        for currency in currencies
        if currency and currency != "USD"
    }
    candidates = await _discover_fx_candidates(repo, requirements, as_of)
    candidate_planes = _candidate_planes(candidates, {})
    rows = await _load_fx_candidate_rows(repo, requirements, candidate_planes, as_of)
    rates = build_fx_rates(rows)
    resolved = _pointwise_basket_fx_venues(requirements, rates)
    collect_pointwise_fx_shadow(
        lambda: (
            PointwiseFxShadowRequirement(pair, minute, plane)
            for minute, venues in sorted(resolved.items())
            for pair, plane in sorted(venues.items())
        ),
        rows,
        rates,
        "USD",
        as_of,
    )
    return rates, resolved, _build_fiat_versions(rows)


def _as_fx_book(rates: FxRateMap | FxCarryBook) -> FxCarryBook:
    """Give exact-only callers the same conversion path as a carried read."""
    return rates if isinstance(rates, FxCarryBook) else exact_fx_book(rates)


def _fx_carried_input(
    instrument_public_id: str,
    role: PnlCarriedInputRole,
    conversion: CarriedConversion | None,
) -> PnlCarriedInput | None:
    """Describe the evidence behind one conversion when it reached back.

    Args:
        instrument_public_id: Instrument whose value depends on the conversion.
        role: Which valuation input the rate served.
        conversion: The completed conversion, if any.

    Returns:
        The disclosure entry, or ``None`` for exact, identity or failed conversions.
    """
    rate = None if conversion is None else conversion.rate
    if rate is None or rate.age_minutes == 0:
        return None
    return PnlCarriedInput(
        instrument_public_id=instrument_public_id,
        role=role,
        source_minute=rate.source_minute,
        age_minutes=rate.age_minutes,
        source_plane=_oriented_plane_label(rate.plane),
    )


@dataclass(frozen=True, slots=True)
class _ExecutionConversionParams:
    """Conversion inputs shared by direct and instrument-anchored execution mapping."""

    valuation_ccy: str
    rates: FxRateMap | FxCarryBook
    base_asset: str | None = None
    price_currency: str | None = None
    venues: FxVenueMap | None = None
    base_anchor: InstrumentBaseAnchor | None = None
    used_anchor_sources: set[PnlFxRateSource] | None = None
    observed_direct_pairs: frozenset[FxPairKey] = frozenset()


@dataclass(frozen=True, slots=True)
class _AccrualConversionParams:
    """Conversion inputs shared by direct and instrument-anchored accrual mapping."""

    valuation_ccy: str
    rates: FxRateMap | FxCarryBook
    venues: FxVenueMap | None = None
    base_anchor: InstrumentBaseAnchor | None = None
    used_anchor_sources: set[PnlFxRateSource] | None = None
    observed_direct_pairs: frozenset[FxPairKey] = frozenset()


def _record_anchor_rate_source(
    used_anchor_sources: set[PnlFxRateSource] | None,
    plane: PnlFxRatePlane | None,
) -> None:
    """Record one consumed Leg-1 instrument plane as a disclosed FX rate source."""
    if used_anchor_sources is None or plane is None:
        return
    used_anchor_sources.add(
        PnlFxRateSource(
            source_currency=plane[0],
            valuation_currency=plane[1],
            base_currency=plane[0],
            quote_currency=plane[1],
            exchange=plane[2],
        )
    )


def _convert_timeline_execution(
    row: PnlTimelineOpeningExecutionRow,
    params: _ExecutionConversionParams,
) -> TimelineExecution:
    """Map one repository execution row with optional two-step base-asset fee anchoring."""
    rate_minute = _rate_minute(row["timestamp"])
    effective_time = pnl_fx_execution_time(
        row["instrument_public_id"], row["shard_key"], row["timestamp"]
    )
    book = _as_fx_book(params.rates)
    fee_outcome = convert_flow_amount(
        FlowAmountInput(
            instrument_public_id=row["instrument_public_id"],
            amount=row["fee"],
            from_currency=row["fee_asset"],
            rate_minute=rate_minute,
        ),
        FlowConversionContext(
            valuation_ccy=params.valuation_ccy,
            fx_book=book,
            venues=params.venues,
            anchor=params.base_anchor,
            observed_direct_pairs=params.observed_direct_pairs,
        ),
    )
    _record_anchor_rate_source(params.used_anchor_sources, fee_outcome.used_anchor_plane)
    converted_fee = fee_outcome.amount
    fee = math.nan if converted_fee is None else converted_fee
    fee_incompleteness_reason: PnlIncompletenessReason | None = (
        "fx_conversion_unproven"
        if math.isfinite(row["fee"])
        and not is_exact_zero(row["fee"])
        and row["fee_asset"] != params.valuation_ccy
        and converted_fee is None
        else None
    )
    if fee_incompleteness_reason is not None:
        record_pnl_fx_failure(
            PnlFxFailure(
                instrument=row["instrument_public_id"],
                role="fee",
                event_time=row["timestamp"],
                rate_minute=rate_minute,
                from_currency=fee_outcome.failure_from_currency,
                to_currency=fee_outcome.failure_to_currency,
                causal_order=(
                    effective_time,
                    1,
                    row["exchange"],
                    row["scope_sequence"],
                    row["instrument_public_id"],
                    0,
                ),
            ),
            fee_outcome.failure_rates,
            fee_outcome.failure_venues,
        )
    raw_price = row["price"]
    price = raw_price
    price_incompleteness_reason: PnlIncompletenessReason | None = None
    price_conversion: CarriedConversion | None = None
    if params.price_currency is not None and is_positive_finite(raw_price):
        price_conversion = book.convert(
            raw_price, params.price_currency, params.valuation_ccy, rate_minute, params.venues
        )
        converted_price = None if price_conversion is None else price_conversion.amount
        price = converted_price if is_positive_finite(converted_price) else math.nan
        if params.price_currency != params.valuation_ccy and not is_positive_finite(
            converted_price
        ):
            price_incompleteness_reason = "fx_conversion_unproven"
            record_pnl_fx_failure(
                PnlFxFailure(
                    instrument=row["instrument_public_id"],
                    role="price",
                    event_time=row["timestamp"],
                    rate_minute=rate_minute,
                    from_currency=params.price_currency,
                    to_currency=params.valuation_ccy,
                    causal_order=(
                        effective_time,
                        1,
                        row["exchange"],
                        row["scope_sequence"],
                        row["instrument_public_id"],
                        1,
                    ),
                ),
                book.exact,
                params.venues,
            )
    price_carried = _fx_carried_input(row["instrument_public_id"], "event", price_conversion)
    carried_inputs = [
        *fee_outcome.carried_inputs,
        *(() if price_carried is None else (price_carried,)),
    ]
    return TimelineExecution(
        order_public_id=row["order_public_id"],
        instrument_public_id=row["instrument_public_id"],
        shard_key=row["shard_key"],
        exchange=row["exchange"],
        scope_sequence=row["scope_sequence"],
        event_time=row["timestamp"],
        side=row["side"],
        size=row["size"],
        position_delta=booked_signed_quantity(
            row["side"],
            row["size"],
            row["fee"],
            row["fee_asset"],
            params.base_asset or "",
            resolve_position_quantity_unit(row["exchange"]),
        ),
        price=price,
        fee=fee,
        fee_asset=row["fee_asset"],
        price_incompleteness_reason=price_incompleteness_reason,
        fee_incompleteness_reason=fee_incompleteness_reason,
        carried_inputs=canonical_carried_inputs(carried_inputs),
        conversion_uses_mark_evidence=fee_outcome.used_anchor_plane is not None,
        spot_financing=row.get("spot_financing"),
    )


def _to_timeline_execution(
    row: PnlTimelineOpeningExecutionRow,
    valuation_ccy: str,
    rates: FxRateMap | FxCarryBook,
    base_asset: str | None = None,
    price_currency: str | None = None,
    venues: FxVenueMap | None = None,
) -> TimelineExecution:
    """Map a repository execution row onto the pure builder's input.

    A positive execution price with a proven ``price_currency`` is converted at
    the fill's exact rate minute before entering the average-cost pool. A missing
    rate becomes ``NaN`` so the builder chooses its existing weakest honest tier.
    Raw non-positive or non-finite prices pass through unchanged so the D1 guard
    remains authoritative. Exact-zero fees pass through regardless of asset; a
    nonzero foreign fee is converted at the same event minute or becomes
    ``NaN``. ``event_time`` is the row's ``timestamp`` axis, never nullable
    ``executed_at``.

    Args:
        row: One ``get_pnl_timeline_executions`` row.
        valuation_ccy: Currency the series is valued in.
        rates: Minute-keyed FX rates, or a carry book on a carried read.
        base_asset: Proven base asset of the execution instrument.
        price_currency: Proven quote currency of the execution price. ``None``
            leaves the raw price unchanged for callers that enforce trust
            separately.
        venues: Instrument-pinned oriented plane for each converted currency pair.

    Returns:
        The equivalent :class:`TimelineExecution`.
    """
    return _convert_timeline_execution(
        row,
        _ExecutionConversionParams(
            valuation_ccy=valuation_ccy,
            rates=rates,
            base_asset=base_asset,
            price_currency=price_currency,
            venues=venues,
        ),
    )


def _build_execution_lineage(
    rows: Sequence[PnlTimelineExecutionLineageRow],
) -> dict[str, TimelineExecutionLineage]:
    """Build a fail-closed order-lineage lookup from repository candidates.

    Exactly one row is required for an order to carry resolved lineage into the
    pure engine. Repeated rows are ambiguous even when their projected values
    happen to match, so the order is removed from the lookup instead of choosing
    a winner. A missing map entry is intentionally classified as unattributed by
    the builder.

    Args:
        rows: Candidate initiating-command lineage rows keyed by order public id.

    Returns:
        Unique lineage keyed by order public id, excluding every duplicate key.
    """
    lineage: dict[str, TimelineExecutionLineage] = {}
    seen: set[str] = set()
    ambiguous: set[str] = set()
    for row in rows:
        order_public_id = row["order_public_id"]
        if order_public_id in seen:
            ambiguous.add(order_public_id)
            lineage.pop(order_public_id, None)
            continue
        seen.add(order_public_id)
        lineage[order_public_id] = TimelineExecutionLineage(
            source_surface=row["source_surface"],
            plan_public_id=row["plan_public_id"],
            signal_public_id=row["signal_public_id"],
            origin=row["origin"],
            strategy_name=row["strategy_name"],
        )
    for order_public_id in ambiguous:
        lineage.pop(order_public_id, None)
    return lineage


def _convert_timeline_accrual(
    row: PnlTimelineAccrualRow,
    params: _AccrualConversionParams,
) -> TimelineAccrual:
    """Map one repository accrual row with optional two-step base-asset anchoring."""
    book = _as_fx_book(params.rates)
    rate_minute = _rate_minute(row["accrued_at"])
    outcome = convert_flow_amount(
        FlowAmountInput(
            instrument_public_id=row["instrument_public_id"],
            amount=row["amount"],
            from_currency=row["amount_asset"],
            rate_minute=rate_minute,
        ),
        FlowConversionContext(
            valuation_ccy=params.valuation_ccy,
            fx_book=book,
            venues=params.venues,
            anchor=params.base_anchor,
            observed_direct_pairs=params.observed_direct_pairs,
        ),
    )
    _record_anchor_rate_source(params.used_anchor_sources, outcome.used_anchor_plane)
    converted = outcome.amount
    amount = math.nan if converted is None else converted
    incompleteness_reason: PnlIncompletenessReason | None = (
        "fx_conversion_unproven"
        if math.isfinite(row["amount"])
        and not is_exact_zero(row["amount"])
        and row["amount_asset"] != params.valuation_ccy
        and converted is None
        else None
    )
    if incompleteness_reason is not None:
        record_pnl_fx_failure(
            PnlFxFailure(
                instrument=row["instrument_public_id"],
                role="accrual",
                event_time=row["accrued_at"],
                rate_minute=rate_minute,
                from_currency=outcome.failure_from_currency,
                to_currency=outcome.failure_to_currency,
                causal_order=(row["accrued_at"], 0, row["instrument_public_id"], 0, "", 0),
            ),
            outcome.failure_rates,
            outcome.failure_venues,
        )
    return TimelineAccrual(
        instrument_public_id=row["instrument_public_id"],
        accrued_at=row["accrued_at"],
        amount_usd=amount,
        incompleteness_reason=incompleteness_reason,
        carried_inputs=outcome.carried_inputs,
        conversion_uses_mark_evidence=outcome.used_anchor_plane is not None,
    )


def _to_timeline_accrual(
    row: PnlTimelineAccrualRow,
    valuation_ccy: str,
    rates: FxRateMap | FxCarryBook,
    venues: FxVenueMap | None = None,
) -> TimelineAccrual:
    """Map a repository accrual row onto the pure builder's input.

    Exact zero passes through regardless of asset because it needs no currency
    conversion. A nonzero foreign amount is CONVERTED at the accrual's own minute
    from our finalized 1m candles, and only an unresolvable pair leaves it as
    ``NaN`` so the builder withholds the affected cumulatives.

    Args:
        row: One ``get_accruals_for_pnl`` row.
        valuation_ccy: Currency the series is valued in.
        rates: Minute-keyed FX rates, or a carry book on a carried read.
        venues: Instrument-pinned oriented plane for each converted currency pair.

    Returns:
        The equivalent :class:`TimelineAccrual`.
    """
    return _convert_timeline_accrual(
        row,
        _AccrualConversionParams(
            valuation_ccy=valuation_ccy,
            rates=rates,
            venues=venues,
        ),
    )


def _withhold_series_for_global_reason(
    result: PnlTimelineResult,
    global_reason: PnlIncompletenessReasonEntry,
    *,
    capture_requested: bool = False,
    from_time: datetime | None = None,
) -> PnlTimelineResult:
    """Post-transform a built series when one global ledger guard fails.

    Fill gaps and late pre-activation suffix rows both invalidate every
    cumulative monetary value. Timestamps and contributing identities remain
    visible, while the exact global cause is merged with independent replay
    reasons.

    Args:
        result: Series built from the currently visible execution prefix.
        global_reason: Global cause stamped by the positive evidence read.
        capture_requested: Whether the caller requested checkpoint capture.
        from_time: First affected instant, or ``None`` when the whole grid is affected.

    Returns:
        The same grid and metadata with the affected points fully untrusted.
    """
    points = tuple(
        (
            point
            if from_time is not None and point.point_time < from_time
            else PnlTimelinePoint(
                point_time=point.point_time,
                realized_pnl=None,
                fee_pnl=None,
                accrual_pnl=None,
                unrealized_pnl=None,
                net_pnl=None,
                valuation_status="incomplete",
                incompleteness_reasons=canonical_incompleteness_reasons(
                    (
                        *point.incompleteness_reasons,
                        global_reason,
                    )
                ),
                per_instrument=tuple(
                    PnlInstrumentContribution(
                        instrument_public_id=contribution.instrument_public_id,
                        native_symbol=contribution.native_symbol,
                        exchange=contribution.exchange,
                        realized_pnl=None,
                        fee_pnl=None,
                        accrual_pnl=None,
                        unrealized_pnl=None,
                    )
                    for contribution in point.per_instrument
                ),
                attribution=tuple(
                    PnlAttributionContribution(
                        origin=contribution.origin,
                        strategy_name=contribution.strategy_name,
                        realized_pnl=None,
                        fee_pnl=None,
                        accrual_pnl=None,
                        unrealized_pnl=None,
                    )
                    for contribution in point.attribution
                ),
            )
        )
        for point in result.points
    )
    return PnlTimelineResult(
        points=points,
        granularity=result.granularity,
        valuation_ccy=result.valuation_ccy,
        closing_checkpoint=None,
        closing_checkpoint_refusal=(
            "global_withhold"
            if capture_requested or result.closing_checkpoint is not None
            else None
        ),
    )


def _with_instrument_display_identity(
    contribution: PnlInstrumentContribution,
    identity: tuple[str, str] | None,
) -> PnlInstrumentContribution:
    """Attach one proven display identity or retain an honest null pair.

    Args:
        contribution: Pure-builder contribution to decorate.
        identity: Proven native symbol and canonical source venue, when available.

    Returns:
        The contribution with only its display metadata replaced.
    """
    return PnlInstrumentContribution(
        instrument_public_id=contribution.instrument_public_id,
        native_symbol=None if identity is None else identity[0],
        exchange=None if identity is None else identity[1],
        realized_pnl=contribution.realized_pnl,
        fee_pnl=contribution.fee_pnl,
        accrual_pnl=contribution.accrual_pnl,
        unrealized_pnl=contribution.unrealized_pnl,
    )


def _instrument_display_identities(
    activity_spans: Mapping[str, tuple[datetime, datetime]],
    refs: Sequence[InstrumentSymbolRefRow],
) -> dict[str, tuple[str, str]]:
    """Prove display identities independently from price denomination.

    Args:
        activity_spans: Inclusive replay activity bounds keyed by instrument.
        refs: Symbol references loaded at the response knowledge horizon.

    Returns:
        Native symbol and canonical source venue for instruments whose relevant
        activity is continuously covered by one unanimous display projection.
    """
    refs_by_instrument: dict[str, list[InstrumentSymbolRefRow]] = {}
    for ref in refs:
        refs_by_instrument.setdefault(ref["instrument_public_id"], []).append(ref)
    identities: dict[str, tuple[str, str]] = {}
    for instrument_public_id, (span_start, span_end) in activity_spans.items():
        candidates = [
            ref
            for ref in refs_by_instrument.get(instrument_public_id, [])
            if ref["valid_from"] <= span_end and ref["valid_to"] > span_start
        ]
        display_projections = {(ref["native_symbol"], ref["exchange"]) for ref in candidates}
        if len(display_projections) != 1:
            continue
        ordered = sorted(candidates, key=lambda ref: (ref["valid_from"], ref["valid_to"]))
        coverage_start = ordered[0]["valid_from"]
        coverage_end = ordered[0]["valid_to"]
        merged_intervals: list[tuple[datetime, datetime]] = []
        for ref in ordered[1:]:
            if ref["valid_from"] > coverage_end:
                merged_intervals.append((coverage_start, coverage_end))
                coverage_start = ref["valid_from"]
                coverage_end = ref["valid_to"]
            else:
                coverage_end = max(coverage_end, ref["valid_to"])
        merged_intervals.append((coverage_start, coverage_end))
        if any(start <= span_start and end > span_end for start, end in merged_intervals):
            identities[instrument_public_id] = next(iter(display_projections))
    return identities


def _with_instrument_display_identities(
    result: PnlTimelineResult,
    identities: Mapping[str, tuple[str, str]],
) -> PnlTimelineResult:
    """Attach only symbol identities proven by the request's ``as_of`` refs.

    Args:
        result: Fully built, downsampled, and gap-withheld series.
        identities: Display projections proven over the relevant replay spans.

    Returns:
        The same series values and causes with nullable contribution identities.
    """
    points = tuple(
        _with_point_instrument_display_identities(point, identities) for point in result.points
    )
    return PnlTimelineResult(
        points=points,
        granularity=result.granularity,
        valuation_ccy=result.valuation_ccy,
        closing_checkpoint=result.closing_checkpoint,
        closing_checkpoint_refusal=result.closing_checkpoint_refusal,
    )


def _with_point_instrument_display_identities(
    point: PnlTimelinePoint,
    identities: Mapping[str, tuple[str, str]],
) -> PnlTimelinePoint:
    """Attach proven display identities to one immutable timeline point."""
    return PnlTimelinePoint(
        point_time=point.point_time,
        realized_pnl=point.realized_pnl,
        fee_pnl=point.fee_pnl,
        accrual_pnl=point.accrual_pnl,
        unrealized_pnl=point.unrealized_pnl,
        net_pnl=point.net_pnl,
        valuation_status=point.valuation_status,
        incompleteness_reasons=point.incompleteness_reasons,
        per_instrument=tuple(
            _with_instrument_display_identity(
                contribution,
                identities.get(contribution.instrument_public_id),
            )
            for contribution in point.per_instrument
        ),
        attribution=point.attribution,
        carried_inputs=point.carried_inputs,
        total_rounding_adjusted=point.total_rounding_adjusted,
        total_deviation_ulps=point.total_deviation_ulps,
        absorber_deviation_ulps=point.absorber_deviation_ulps,
        instrument_absorber_id=point.instrument_absorber_id,
        attribution_absorber_key=point.attribution_absorber_key,
    )


async def _scope_has_fill_gap(
    repo: Repository,
    wallet_public_id: str,
    mode: str,
    as_of: datetime | None,
    execution_prefix: PnlTimelineExecutionPrefix,
) -> PnlIncompletenessReasonEntry | None:
    """Consult one bounded durable gap analysis for the complete scope.

    The repository seals every shared venue shard in one exact-scope read,
    resolves one execution prefix, aggregates both sides once by durable shard,
    and compares the resulting multisets bidirectionally. The recovery gap read
    is intentionally not reused because it describes current state rather than
    historical P&L completeness.

    Args:
        repo: Repository providing one scope-level historical gap analysis.
        wallet_public_id: Full wallet scope.
        mode: Trading mode scope.
        as_of: Temporal anchor bounding the consumed execution evidence.
            Both call sites ALWAYS supply the sealed prefix, so this read never
            folds the manifest itself and the instant is used purely to bound
            the venue-shard read — which is why the activation analysis passes
            the activation instant rather than the request horizon.
        execution_prefix: Already sealed execution evidence reused by replay.

    Returns:
        The stamped global reason when the scope has a proven fill gap,
        otherwise ``None``.
    """
    return _fill_gap_reason(
        await repo.pnl_timeline_scope_has_fill_gap(
            wallet_public_id,
            mode,
            as_of,
            execution_prefix,
        )
    )


def _fill_gap_reason(has_gap: bool) -> PnlIncompletenessReasonEntry | None:
    """Express a certified gap as the global incomplete-valuation reason."""
    if not has_gap:
        return None
    return PnlIncompletenessReasonEntry(
        reason="fill_evidence_gap",
        withholding_tier="untrusted",
        withholding_scope="global",
        trigger_instrument_public_id=None,
    )


def _enforce_total_work_budget(point_count: int, distinct_instrument_count: int) -> None:
    """Reject a reconstruction whose valuation fan-out exceeds the budget.

    Work is measured as valued points multiplied by the number of distinct
    instruments participating through executions or accruals. A minute series
    values every grid minute; a coarser one values and loads its published
    minutes only. A factor of one applies to an empty scope.

    Args:
        point_count: Points to value, or raw grid minutes when bounding the span.
        distinct_instrument_count: Unique instruments in all input flows.

    Raises:
        PnlTimelineWorkBudgetError: When minute-instrument work exceeds the
            configured maximum.
    """
    work_units = point_count * max(1, distinct_instrument_count)
    if work_units > PNL_TIMELINE_MAX_WORK_UNITS:
        raise PnlTimelineWorkBudgetError(
            f"Requested timeline requires {work_units:,} minute-instrument work units; "
            f"maximum is {PNL_TIMELINE_MAX_WORK_UNITS:,}. Shorten the window or narrow "
            "the wallet scope."
        )


@dataclass(frozen=True, slots=True)
class _SeriesGrid:
    """The minutes one series values, and how its marks are read.

    ``coarse_minutes`` is ``None`` for a series that reads its whole window.
    Otherwise it lists the published bucket endpoints, and marks are read at those
    minutes plus the bars a held endpoint without its own bar needs.
    """

    from_time: datetime
    to_time: datetime
    coarse_minutes: tuple[datetime, ...] | None = None

    @property
    def raw_minutes(self) -> int:
        """Return the inclusive minute span of the window."""
        grid_start = self.from_time.replace(second=0, microsecond=0)
        return (self.to_time - grid_start) // timedelta(minutes=1) + 1

    @property
    def valued_points(self) -> int:
        """Return how many grid minutes this series values."""
        return self.raw_minutes if self.coarse_minutes is None else len(self.coarse_minutes)

    @property
    def ballot_minutes(self) -> frozenset[datetime] | None:
        """Return the published minutes that every coarse granularity has in common.

        Bucket widths divide each other and start at the same minute, so the daily
        endpoints are published at every granularity. ``None`` means every minute.
        """
        if self.coarse_minutes is None:
            return None
        return frozenset(published_minutes(self.from_time, self.to_time, "1d"))

    def for_work(self, participants: int) -> _SeriesGrid:
        """Read every minute when that fits the dense limit, and bound the work.

        Args:
            participants: Distinct pools and instruments the series values.

        Returns:
            The window without its published minutes when all minutes are read.

        Raises:
            PnlTimelineWorkBudgetError: When the points to value exceed the maximum.
        """
        dense = self.raw_minutes * max(1, participants) <= PNL_TIMELINE_DENSE_WORK_UNITS
        grid = replace(self, coarse_minutes=None) if dense else self
        _enforce_total_work_budget(grid.valued_points, participants)
        return grid


def _series_grid(
    from_time: datetime, to_time: datetime, granularity: str, policy: PnlSeriesReadPolicy
) -> _SeriesGrid:
    """Plan the valued minutes of one window after bounding its raw span.

    Events replay through every minute whatever the granularity, so the span
    itself stays bounded even when few points are published. A series without
    carried valuation always reads every minute: whether it may use a second
    price anchor depends on rates anywhere in the window.

    Args:
        from_time: Requested series start; its minute floor anchors the grid.
        to_time: Inclusive series end.
        granularity: Requested point granularity.
        policy: Whether earlier closes may value a minute.

    Returns:
        The window, with its published minutes when they may be read alone.

    Raises:
        PnlTimelineWorkBudgetError: When the raw span alone exceeds the maximum.
        ValueError: When ``granularity`` is unsupported.
    """
    grid = _SeriesGrid(from_time, to_time)
    _enforce_total_work_budget(grid.raw_minutes, 0)
    minutes = published_minutes(from_time, to_time, granularity)
    if granularity == "1m" or not policy.carry_valuation:
        return grid
    return replace(grid, coarse_minutes=minutes)


async def _load_series_mark_candles(
    repo: Repository,
    refs: Sequence[InstrumentSymbolRefRow],
    grid: _SeriesGrid,
    as_of: datetime,
) -> list[PnlTimelineCandleRow]:
    """Load the mark candles that can value one series' own minutes.

    Args:
        repo: Repository providing the timeline candle reads.
        refs: Trusted symbol references to load.
        grid: Window and published minutes of the series.
        as_of: Snapshot time threading the candle read.

    Returns:
        Raw finalized one-minute candles closing at a valued minute.
    """
    if grid.coarse_minutes is None:
        return await _load_mark_candles(repo, refs, grid.from_time, grid.to_time, as_of)
    opens = [minute - timedelta(minutes=1) for minute in grid.coarse_minutes]
    return await repo.get_pnl_timeline_candles_in(
        refs, [(open_at, open_at) for open_at in opens], as_of
    )


async def _load_mark_candles(
    repo: Repository,
    refs: Sequence[InstrumentSymbolRefRow],
    from_time: datetime,
    to_time: datetime,
    as_of: datetime,
) -> list[PnlTimelineCandleRow]:
    """Load one bounded batch of raw mark candles for trusted references.

    Args:
        repo: Repository providing the timeline candle read.
        refs: Trusted symbol references to load.
        from_time: Window start whose minute floor anchors the read.
        to_time: Inclusive series end.
        as_of: Snapshot time threading the candle read.

    Returns:
        Raw finalized one-minute mark candles, or an empty list when no
        references need marks.
    """
    if not refs:
        return []
    grid_start = from_time.replace(second=0, microsecond=0)
    candles = await repo.get_pnl_timeline_candles(
        refs,
        grid_start - timedelta(minutes=1),
        to_time,
        as_of,
    )
    return list(candles)


type _FxPlanesByInstrumentMinute = dict[tuple[str, datetime], dict[FxPairKey, PnlFxRatePlane]]
"""Selected conversion planes for each consuming instrument at each required minute."""


def _fx_venues_at(
    venues_by_instrument: Mapping[str, FxVenueMap],
    venues_by_instrument_minute: _FxPlanesByInstrumentMinute | None,
    instrument_public_id: str,
    minute: datetime,
) -> FxVenueMap:
    """Read one consumer's exact minute pins or its legacy window-wide pins."""
    if venues_by_instrument_minute is None:
        return venues_by_instrument.get(instrument_public_id, {})
    return venues_by_instrument_minute.get((instrument_public_id, minute), {})


@dataclass(frozen=True, slots=True)
class _MarkValuation:
    """Everything needed to turn one raw close into a valuation-currency mark."""

    quote_by_instrument: Mapping[str, str]
    valuation_ccy: str
    book: FxCarryBook
    venues_by_instrument: Mapping[str, FxVenueMap]
    venues_by_instrument_minute: _FxPlanesByInstrumentMinute | None = None


@dataclass(frozen=True, slots=True)
class _MarkBuild:
    """Marks, conversion failures and carried inputs collected for one request."""

    marks: dict[tuple[str, datetime], float | None] = field(default_factory=dict)
    reasons: dict[tuple[str, datetime], PnlIncompletenessReason] = field(default_factory=dict)
    carried_inputs: dict[tuple[str, datetime], tuple[PnlCarriedInput, ...]] = field(
        default_factory=dict
    )


def _record_mark(
    build: _MarkBuild,
    valuation: _MarkValuation,
    key: tuple[str, datetime],
    close: float,
    carried_mark: PnlCarriedInput | None = None,
) -> None:
    """Convert one positive close at the minute it values and record the outcome.

    Args:
        build: Mutable marks, failures and disclosures for this request.
        valuation: Currency, rate evidence and instrument plane pins.
        key: ``(instrument, grid minute)`` being valued.
        close: Positive close in the instrument's quote currency.
        carried_mark: Disclosure when the close itself came from an earlier bar.
    """
    instrument_public_id, minute = key
    quote_currency = valuation.quote_by_instrument[instrument_public_id]
    venues = _fx_venues_at(
        valuation.venues_by_instrument,
        valuation.venues_by_instrument_minute,
        instrument_public_id,
        minute,
    )
    converted = valuation.book.convert(
        close, quote_currency, valuation.valuation_ccy, minute, venues
    )
    if converted is None or not is_positive_finite(converted.amount):
        build.reasons[key] = "fx_conversion_unproven"
        record_pnl_fx_failure(
            PnlFxFailure(
                instrument=instrument_public_id,
                role="mark",
                event_time=minute,
                rate_minute=minute,
                from_currency=quote_currency,
                to_currency=valuation.valuation_ccy,
                causal_order=(minute, 2, instrument_public_id, 0, "", 0),
            ),
            valuation.book.exact,
            venues,
        )
        return
    build.marks[key] = converted.amount
    carried = [
        item
        for item in (carried_mark, _fx_carried_input(instrument_public_id, "fx", converted))
        if item is not None
    ]
    if carried:
        build.carried_inputs[key] = tuple(carried)


def _mark_build_from_candles(
    candles: Sequence[PnlTimelineCandleRow],
    valuation: _MarkValuation,
) -> _MarkBuild:
    """Value every positive raw close at the grid minute its bar closed.

    Args:
        candles: Raw finalized mark candles.
        valuation: Currency, rate evidence and instrument plane pins.

    Returns:
        Marks, caller-stamped conversion failures and carried FX inputs.
    """
    build = _MarkBuild()
    for candle in candles:
        close = candle["close"]
        if is_positive_finite(close):
            key = (candle["instrument_public_id"], candle["open_at"] + timedelta(minutes=1))
            _record_mark(build, valuation, key, close)
    return build


def _add_carried_marks(
    build: _MarkBuild,
    valuation: _MarkValuation,
    sources: Mapping[tuple[str, datetime], CarriedMarkSource],
) -> None:
    """Value held minutes without a bar from their planned earlier closes.

    The FX rate is taken at the valued minute rather than the close's own minute,
    because the position is worth its last price in today's rate.

    Args:
        build: Mutable marks, failures and disclosures for this request.
        valuation: Currency, rate evidence and instrument plane pins.
        sources: Earlier close chosen for each demanded minute.
    """
    for key, source in sorted(sources.items()):
        instrument_public_id, minute = key
        carried_mark = PnlCarriedInput(
            instrument_public_id=instrument_public_id,
            role="mark",
            source_minute=source.source_minute,
            age_minutes=int((minute - source.source_minute).total_seconds() // 60),
        )
        _record_mark(build, valuation, key, source.close, carried_mark)


def _build_marks_and_reasons_from_candles(
    candles: Sequence[PnlTimelineCandleRow],
    quote_by_instrument: Mapping[str, str],
    valuation_ccy: str,
    rates: FxRateMap | FxCarryBook,
    venues_by_instrument: Mapping[str, FxVenueMap],
) -> tuple[MarkMap, MarkIncompletenessReasonMap]:
    """Convert raw closes and retain exact caller-side FX failures.

    Args:
        candles: Raw finalized mark candles.
        quote_by_instrument: Proven denomination of each candle close.
        valuation_ccy: Currency the returned marks are denominated in.
        rates: Plane-qualified exact-minute FX closes, or a carry book.
        venues_by_instrument: Consumer-pinned planes keyed by instrument and pair.

    Returns:
        Positive converted marks and caller-stamped conversion failures keyed by
        instrument and closing minute.
    """
    build = _mark_build_from_candles(
        candles,
        _MarkValuation(
            quote_by_instrument, valuation_ccy, _as_fx_book(rates), venues_by_instrument
        ),
    )
    return build.marks, build.reasons


def _build_marks_from_candles(
    candles: Sequence[PnlTimelineCandleRow],
    quote_by_instrument: Mapping[str, str],
    valuation_ccy: str,
    rates: FxRateMap,
    venues_by_instrument: Mapping[str, FxVenueMap],
) -> MarkMap:
    """Convert positive raw closes through each instrument's FX plane map."""
    marks, _ = _build_marks_and_reasons_from_candles(
        candles,
        quote_by_instrument,
        valuation_ccy,
        rates,
        venues_by_instrument,
    )
    return marks


async def build_marks(
    repo: Repository,
    refs: Sequence[InstrumentSymbolRefRow],
    from_time: datetime,
    to_time: datetime,
    as_of: datetime,
    valuation_ccy: str,
    rates: FxRateMap | None = None,
    venues: FxVenueMap | None = None,
) -> MarkMap:
    """Resolve valuation-currency marks from one batched candle read.

    Every non-null-quote reference participates when a rate map is supplied.
    Each positive candle close is converted from that quote into
    ``valuation_ccy`` at ``open_at + 1min``, the grid minute the bar values
    without look-ahead. A missing exact-minute rate emits no mark. When ``rates``
    is omitted, only already-native references participate, retaining the
    helper's direct-mark mode. The repository resolves each reference on its
    canonical source venue but projects the requesting instrument's own public
    id, preserving PAPER identity in the mark map.

    Args:
        repo: Repository providing the batched timeline candle read.
        refs: Symbol references for the instruments the executions touch.
        from_time: Window start (its minute floor anchors the candle range).
        to_time: Window end.
        as_of: Snapshot time threading the candle read.
        valuation_ccy: Currency the returned marks are denominated in.
        rates: Exact-minute pinned-plane rates for foreign closes. Omission
            selects direct-mark mode and skips foreign references.
        venues: One consumer-pinned oriented plane per unordered currency pair.

    Returns:
        A mapping keyed by ``(instrument_public_id, grid_minute)`` to the
        converted valuation-currency close mark for that minute.
    """
    eligible_refs = [
        ref
        for ref in refs
        if ref["quote_currency"] == valuation_ccy
        or (rates is not None and ref["quote_currency"] is not None)
    ]
    if not eligible_refs:
        return {}
    resolved_rates: FxRateMap = {} if rates is None else rates
    resolved_venues: FxVenueMap = {} if venues is None else venues
    quote_by_instrument = {
        ref["instrument_public_id"]: cast(str, ref["quote_currency"]) for ref in eligible_refs
    }
    candles = await _load_mark_candles(
        repo,
        eligible_refs,
        from_time,
        to_time,
        as_of,
    )
    return _build_marks_from_candles(
        candles,
        quote_by_instrument,
        valuation_ccy,
        resolved_rates,
        dict.fromkeys(quote_by_instrument, resolved_venues),
    )


def _merge_price_ref_intervals(
    refs: Sequence[InstrumentSymbolRefRow],
) -> list[InstrumentSymbolRefRow]:
    """Merge touching intervals that carry the same price-proof projection."""
    grouped: dict[tuple[str, str, str, str, str | None], list[InstrumentSymbolRefRow]] = {}
    for ref in refs:
        key = (
            ref["native_symbol"],
            ref["exchange"],
            ref["instrument_exchange"],
            ref["base_currency"],
            ref["quote_currency"],
        )
        grouped.setdefault(key, []).append(ref)
    merged: list[InstrumentSymbolRefRow] = []
    for group in grouped.values():
        ordered = sorted(group, key=lambda ref: (ref["valid_from"], ref["valid_to"]))
        current = ordered[0].copy()
        for ref in ordered[1:]:
            if ref["valid_from"] > current["valid_to"]:
                merged.append(current)
                current = ref.copy()
                continue
            current["valid_to"] = max(current["valid_to"], ref["valid_to"])
        merged.append(current)
    return merged


type _InstrumentIncompletenessReasons = dict[str, set[PnlIncompletenessReason]]
"""Caller-stamped causal reasons keyed by the affected instrument."""


def _partition_series_price_refs(
    instrument_spans: Mapping[str, tuple[datetime, datetime]],
    refs: Sequence[InstrumentSymbolRefRow],
) -> tuple[list[InstrumentSymbolRefRow], _InstrumentIncompletenessReasons]:
    """Partition instrument spans by convertible price-currency proof.

    Every version known at the response horizon must agree on one base currency
    and one non-null quote currency. The quote may differ from the requested
    valuation currency because the series layer converts it later. Candidates are collapsed by
    their denomination-relevant projection, and touching intervals for one
    projection are merged before exactly one candidate must cover the event
    span. Missing, gapped, conflicting, and null-quote references remain
    untrusted while metadata-only version churn does not blank the series.

    Args:
        instrument_spans: Inclusive event-time bounds keyed by instrument.
        refs: Historical symbol-reference intervals for those instruments.

    Returns:
        Uniquely proven convertible references in input-instrument order and the
        exact stamped reasons for instruments whose execution-price currency is
        untrusted.
    """
    refs_by_instrument: dict[str, list[InstrumentSymbolRefRow]] = {}
    for ref in refs:
        refs_by_instrument.setdefault(ref["instrument_public_id"], []).append(ref)
    trusted_refs: list[InstrumentSymbolRefRow] = []
    untrusted_reasons: _InstrumentIncompletenessReasons = {}
    for instrument_public_id, (span_start, span_end) in instrument_spans.items():
        instrument_refs = refs_by_instrument.get(instrument_public_id, [])
        base_currencies = {ref["base_currency"] for ref in instrument_refs}
        quote_currencies = {ref["quote_currency"] for ref in instrument_refs}
        candidates = _merge_price_ref_intervals(
            [
                ref
                for ref in instrument_refs
                if ref["valid_from"] <= span_end and ref["valid_to"] > span_start
            ]
        )
        if (
            len(base_currencies) == 1
            and len(quote_currencies) == 1
            and None not in quote_currencies
            and len(candidates) == 1
            and candidates[0]["valid_from"] <= span_start
            and candidates[0]["valid_to"] > span_end
        ):
            trusted_refs.append(candidates[0])
        else:
            untrusted_reasons.setdefault(instrument_public_id, set()).add(
                "execution_price_provenance_unproven"
            )
    return trusted_refs, untrusted_reasons


def _partition_price_refs(
    instrument_spans: Mapping[str, tuple[datetime, datetime]],
    refs: Sequence[InstrumentSymbolRefRow],
    valuation_ccy: str,
) -> tuple[list[InstrumentSymbolRefRow], set[str]]:
    """Partition raw marker prices by direct valuation-currency proof.

    Marker prices are intentionally not converted. This gate layers the raw
    overlay's direct-currency requirement on top of the same unanimous quote,
    interval-coverage, and projection proof used by the converted series.

    Args:
        instrument_spans: Inclusive event-time bounds keyed by instrument.
        refs: Historical symbol-reference intervals for those instruments.
        valuation_ccy: Currency a raw marker price must already represent.

    Returns:
        Direct-currency references and every instrument that fails either the
        shared identity proof or the marker-specific valuation gate.
    """
    trusted_refs, untrusted_reasons = _partition_series_price_refs(
        instrument_spans,
        refs,
    )
    untrusted_instruments = set(untrusted_reasons)
    direct_refs: list[InstrumentSymbolRefRow] = []
    for ref in trusted_refs:
        if ref["quote_currency"] == valuation_ccy:
            direct_refs.append(ref)
        else:
            untrusted_instruments.add(ref["instrument_public_id"])
    return direct_refs, untrusted_instruments


def _partition_series_execution_price_refs(
    execution_rows: Sequence[PnlTimelineExecutionRow],
    refs: Sequence[InstrumentSymbolRefRow],
    carried_spans: Mapping[str, tuple[datetime, datetime]] | None = None,
) -> tuple[list[InstrumentSymbolRefRow], _InstrumentIncompletenessReasons]:
    """Prove convertible execution prices over complete instrument spans.

    The shared series proof establishes one non-null quote and one unchanged
    source projection over every fill, then independently requires immutable
    execution venue lineage to match the reference's owning venue.

    Args:
        execution_rows: Scope execution prefix replayed by the P&L kernel.
        refs: Historical symbol-reference intervals for those instruments.
        carried_spans: Optional verified prefix price-reference spans.

    Returns:
        References whose quote and venue can be converted safely, and the
        stamped per-instrument reasons whose denomination or venue remains
        untrusted.
    """
    spans: dict[str, tuple[datetime, datetime]] = dict(carried_spans or {})
    for row in execution_rows:
        instrument_public_id = row["instrument_public_id"]
        event_time = row["timestamp"]
        existing = spans.get(instrument_public_id)
        if existing is None:
            spans[instrument_public_id] = (event_time, event_time)
        else:
            spans[instrument_public_id] = (
                min(existing[0], event_time),
                max(existing[1], event_time),
            )
    trusted_refs, untrusted_reasons = _partition_series_price_refs(spans, refs)
    trusted_by_instrument = {ref["instrument_public_id"]: ref for ref in trusted_refs}
    for row in execution_rows:
        instrument_public_id = row["instrument_public_id"]
        ref = trusted_by_instrument.get(instrument_public_id)
        if ref is not None and row["exchange"] != ref["instrument_exchange"]:
            untrusted_reasons.setdefault(instrument_public_id, set()).add(
                "execution_price_provenance_unproven"
            )
    if untrusted_reasons:
        trusted_refs = [
            ref for ref in trusted_refs if ref["instrument_public_id"] not in untrusted_reasons
        ]
    return trusted_refs, untrusted_reasons


def _partition_execution_price_refs(
    execution_rows: Sequence[PnlTimelineExecutionRow],
    refs: Sequence[InstrumentSymbolRefRow],
    valuation_ccy: str,
) -> tuple[list[InstrumentSymbolRefRow], set[str]]:
    """Partition replayed execution instruments using their complete spans.

    Args:
        execution_rows: Scope execution prefix replayed by the P&L kernel.
        refs: Historical symbol-reference intervals for those instruments.
        valuation_ccy: Currency every execution price must already represent.

    Returns:
        References that prove one unchanged identity and owning venue covered
        every fill, and the instruments whose execution-price denomination or
        venue remains untrusted.
    """
    trusted_refs, untrusted_reasons = _partition_series_execution_price_refs(
        execution_rows,
        refs,
    )
    untrusted_instruments = set(untrusted_reasons)
    direct_refs: list[InstrumentSymbolRefRow] = []
    for ref in trusted_refs:
        if ref["quote_currency"] == valuation_ccy:
            direct_refs.append(ref)
        else:
            untrusted_instruments.add(ref["instrument_public_id"])
    return direct_refs, untrusted_instruments


type _FxIdentityPlanes = dict[str, PnlFxRatePlane]
"""Canonical source plane keyed by the held instrument that justifies it."""

type _FxPlanesByInstrument = dict[str, dict[FxPairKey, PnlFxRatePlane]]
"""Selected conversion planes keyed by consuming instrument and pair."""


@dataclass(frozen=True, slots=True)
class _EventFxContext:
    """Immutable denomination evidence used by execution FX replay."""

    base_by_instrument: Mapping[str, str]
    quote_by_instrument: Mapping[str, str]
    valuation_ccy: str
    request_all_conversion_minutes: bool = False


def _add_fx_minute(
    requirements: _FxInstrumentRequirements,
    instrument_public_id: str,
    currency: str,
    valuation_ccy: str,
    minute: datetime,
) -> None:
    """Add one foreign-currency conversion minute when evidence is required.

    Args:
        requirements: Mutable exact-minute requirements grouped by instrument.
        instrument_public_id: Instrument whose contribution needs the rate.
        currency: Denomination of the value being converted.
        valuation_ccy: Target series currency.
        minute: Exact rate minute needed by the conversion.
    """
    if not currency or currency == valuation_ccy:
        return
    pair_requirements = requirements.setdefault(instrument_public_id, {})
    pair_requirements.setdefault(currency_pair_key(currency, valuation_ccy), set()).add(minute)


def _opening_pool_quantities(
    opening: TimelineOpening | TimelineCheckpointOpening | None,
) -> dict[_PoolKey, float]:
    """Return opening quantities keyed by their durable replay pools."""
    if opening is None:
        return {}
    return {
        (pool.instrument_public_id, pool.shard_key): pool.position_qty for pool in opening.pools
    }


def _opening_pool_spot_financing(
    opening: TimelineOpening | TimelineCheckpointOpening | None,
) -> dict[_PoolKey, SpotPoolFinancing | None]:
    """Return proven Kraken Spot pool financing keyed by durable replay pools."""
    if opening is None:
        return {}
    return {
        (pool.instrument_public_id, pool.shard_key): pool.spot_financing
        for pool in opening.pools
        if pool.spot_financing is not None
    }


def _set_pool_spot_financing[TKey](
    pool_financing: dict[TKey, SpotPoolFinancing | None],
    key: TKey,
    value: SpotPoolFinancing | None,
) -> None:
    """Store active Kraken Spot pool financing sparsely, omitting None entries."""
    if value is None:
        pool_financing.pop(key, None)
    else:
        pool_financing[key] = value


def _next_effective_time(
    last_effective: dict[_PoolKey, datetime],
    pool_key: _PoolKey,
    event_time: datetime,
) -> datetime:
    """Clamp one pool event monotonically and retain its new replay cursor."""
    effective_time = max(last_effective.get(pool_key, event_time), event_time)
    last_effective[pool_key] = effective_time
    return effective_time


def _record_event_position(
    state: _EventFxReplayState,
    pool_key: _PoolKey,
    old_qty: float,
    signed_size: float,
    price_is_known_valid: bool,
) -> None:
    """Advance one pool quantity and its unknown-basis latch."""
    new_qty = old_qty + signed_size
    if abs(new_qty) < FLAT_EPSILON:
        new_qty = 0.0
        state.basis_unknown.discard(pool_key)
    elif abs(signed_size) > 0.0 and not price_is_known_valid:
        state.basis_unknown.add(pool_key)
    state.position_qty[pool_key] = new_qty


def _add_execution_fx_requirements(
    state: _EventFxReplayState,
    context: _EventFxContext,
    row: PnlTimelineOpeningExecutionRow,
) -> None:
    """Replay one execution into exact FX requirements and trust state."""
    instrument_public_id = row["instrument_public_id"]
    pool_key = (instrument_public_id, row["shard_key"])
    effective_time = _next_effective_time(
        state.last_effective,
        pool_key,
        row["timestamp"],
    )
    if instrument_public_id in state.untrusted_at:
        return
    size = row["size"]
    if not math.isfinite(size) or size < 0.0 or not row["shard_key"]:
        state.untrusted_at[instrument_public_id] = effective_time
        return
    old_qty, old_financing = spot_pool_before_fill(
        row["exchange"],
        state.position_qty.get(pool_key, 0.0),
        state.pool_spot_financing.get(pool_key),
        row.get("spot_financing"),
    )
    if is_exact_zero(old_qty):
        state.basis_unknown.discard(pool_key)
    raw_signed_size = booked_signed_quantity(
        row["side"],
        size,
        row["fee"],
        row["fee_asset"],
        context.base_by_instrument[instrument_public_id],
        resolve_position_quantity_unit(row["exchange"]),
    )
    try:
        validate_spot_pool_financing(
            row["exchange"],
            old_qty,
            old_financing,
            row.get("spot_financing"),
        )
        signed_size = resolve_effective_signed_quantity(
            row["exchange"],
            old_qty,
            raw_signed_size,
            spot_financing=row.get("spot_financing"),
        )
    except AmbiguousSpotFinancingError:
        state.untrusted_at[instrument_public_id] = effective_time
        return
    position_size = abs(signed_size)
    is_increasing = (old_qty >= 0.0 and signed_size > 0.0) or (old_qty <= 0.0 and signed_size < 0.0)
    closed_qty = 0.0 if is_increasing else min(position_size, abs(old_qty))
    price_is_known_valid = is_positive_finite(row["price"])
    if closed_qty > 0.0 and (not price_is_known_valid or pool_key in state.basis_unknown):
        state.untrusted_at[instrument_public_id] = effective_time
        return
    minute = _rate_minute(row["timestamp"])
    quote_currency = context.quote_by_instrument.get(instrument_public_id)
    if (
        quote_currency is not None
        and not is_exact_zero(signed_size)
        and price_is_known_valid
        and pool_key not in state.basis_unknown
    ):
        _add_fx_minute(
            state.requirements,
            instrument_public_id,
            quote_currency,
            context.valuation_ccy,
            minute,
        )
    if not is_exact_zero(row["fee"]):
        _add_fx_minute(
            state.requirements,
            instrument_public_id,
            row["fee_asset"],
            context.valuation_ccy,
            minute,
        )
    _record_event_position(
        state,
        pool_key,
        old_qty,
        signed_size,
        price_is_known_valid,
    )
    _set_pool_spot_financing(
        state.pool_spot_financing,
        pool_key,
        next_spot_pool_financing(
            row["exchange"],
            state.position_qty[pool_key],
            old_financing,
            row.get("spot_financing"),
        ),
    )


def _add_accrual_fx_requirement(
    state: _EventFxReplayState,
    valuation_ccy: str,
    accrual: PnlTimelineAccrualRow,
) -> None:
    """Add one publishable nonzero accrual's exact conversion minute."""
    if is_exact_zero(accrual["amount"]):
        return
    invalid_at = state.untrusted_at.get(accrual["instrument_public_id"])
    if invalid_at is not None and accrual["accrued_at"] >= invalid_at:
        return
    _add_fx_minute(
        state.requirements,
        accrual["instrument_public_id"],
        accrual["amount_asset"],
        valuation_ccy,
        _rate_minute(accrual["accrued_at"]),
    )


def _replay_event_fx_state(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    accrual_rows: Sequence[PnlTimelineAccrualRow],
    context: _EventFxContext,
    opening: TimelineOpening | None = None,
    initial_state: _EventFxReplayState | None = None,
) -> _EventFxReplayState:
    """Replay event evidence and expose every final carried state field.

    Args:
        execution_rows: Trusted scope executions replayed by the kernel.
        accrual_rows: Scope accruals, whose amount carries ``amount_asset``.
        context: Immutable denomination evidence used by execution FX replay.
        opening: Rebased per-shard quantities active before the suffix.
        initial_state: Optional verified event-walk state captured at C.

    Returns:
        The complete mutable event replay state after all prefix rows.
    """
    state = (
        initial_state
        if initial_state is not None
        else _EventFxReplayState(
            requirements={},
            last_effective={},
            position_qty=_opening_pool_quantities(opening),
            basis_unknown=set(),
            untrusted_at={},
            pool_spot_financing=_opening_pool_spot_financing(opening),
        )
    )
    for row in execution_rows:
        _add_execution_fx_requirements(state, context, row)
    for accrual in accrual_rows:
        _add_accrual_fx_requirement(state, context.valuation_ccy, accrual)
    return state


def _event_fx_minutes(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    accrual_rows: Sequence[PnlTimelineAccrualRow],
    context: _EventFxContext,
    opening: TimelineOpening | None = None,
) -> _FxInstrumentRequirements:
    """Collect exact rate minutes needed by publishable prices, fees, and accruals.

    A positive foreign execution price enters the average-cost kernel only after
    conversion at its fill minute. Requirements stop when an invalid size or an
    unknown-basis close permanently withholds that instrument, and prices that
    cannot repair an already unknown basis do not steer peer selection; nonzero
    foreign fees and accruals need proof while their instrument remains
    publishable. The ``5C.6`` snapshotter rule
    (``context.request_all_conversion_minutes``) does not alter this walk; it
    lives in ``_conversion_fx_minutes`` (requested from the conversion
    population) and ``_mark_fx_minutes`` (where the invalid-event latch is
    ignored). Exact zero and native-currency values need no candle.

    Service FX conversion inventory (a new conversion site must add an explicit
    FX-minute requirement or a justified exemption here):
    - ``_to_timeline_execution`` fee -> fee minute (``_event_fx_minutes`` and,
      under ``5C.6``, ``_conversion_fx_minutes``).
    - ``_to_timeline_execution`` price (any size) -> price minute
      (``_event_fx_minutes`` and, under ``5C.6``, ``_conversion_fx_minutes``).
    - ``_to_timeline_accrual`` -> accrual minute (``_event_fx_minutes`` and,
      under ``5C.6``, ``_conversion_fx_minutes``).
    - ``_record_mark`` -> requested by ``_mark_fx_minutes`` at every positive
      close while the walk holds a non-flat position, and under ``5C.6`` the
      invalid-event latch no longer suppresses it.
    - ``_opening_marks_from_candles`` (``convert_amount``) -> covered by
      ``_opening_mark_requirements`` and fails closed with
      ``PnlAnchorEvidenceError``.
    - ``_converted_point_overlay`` (``convert_amount``) -> none needed
      (reader-side, never persisted).

    Args:
        execution_rows: Trusted scope executions replayed by the kernel.
        accrual_rows: Scope accruals, whose amount carries ``amount_asset``.
        context: Proven base and quote denominations, the valuation currency,
            and the ``5C.6`` conversion-minute flag consumed by
            ``_mark_fx_minutes`` and ``_series_event_fx_minutes``.
        opening: Rebased per-shard quantities active before the suffix.

    Returns:
        Exact required minutes grouped by instrument and unordered currency pair.
    """
    return _replay_event_fx_state(execution_rows, accrual_rows, context, opening).requirements


def _conversion_fx_minutes(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    accrual_rows: Sequence[PnlTimelineAccrualRow],
    context: _EventFxContext,
) -> _FxInstrumentRequirements:
    """Collect exact rate minutes consulted by service execution and accrual conversions.

    Mirrors the conversion predicates in ``_to_timeline_execution`` and
    ``_to_timeline_accrual`` across the full conversion population without
    trust, provenance, or position-state gating.

    Args:
        execution_rows: Loaded scope executions passed to ``_to_timeline_execution``.
        accrual_rows: Scope accruals passed to ``_to_timeline_accrual``.
        context: Proven denominations and target valuation currency.

    Returns:
        Exact conversion minutes grouped by instrument and unordered currency pair.
    """
    requirements: _FxInstrumentRequirements = {}
    for row in execution_rows:
        instrument_public_id = row["instrument_public_id"]
        minute = _rate_minute(row["timestamp"])
        if math.isfinite(row["fee"]) and not is_exact_zero(row["fee"]):
            _add_fx_minute(
                requirements,
                instrument_public_id,
                row["fee_asset"],
                context.valuation_ccy,
                minute,
            )
        quote_currency = context.quote_by_instrument.get(instrument_public_id)
        if quote_currency is not None and is_positive_finite(row["price"]):
            _add_fx_minute(
                requirements,
                instrument_public_id,
                quote_currency,
                context.valuation_ccy,
                minute,
            )
    for accrual in accrual_rows:
        if math.isfinite(accrual["amount"]) and not is_exact_zero(accrual["amount"]):
            _add_fx_minute(
                requirements,
                accrual["instrument_public_id"],
                accrual["amount_asset"],
                context.valuation_ccy,
                _rate_minute(accrual["accrued_at"]),
            )
    return requirements


type _EffectiveMarkEvent = tuple[
    datetime, str, int, str, float, bool, bool, SpotFillFinancing | None
]
"""Monotone event time, ordering lineage, delta, size/price invalidity, and spot financing."""


@dataclass(frozen=True, slots=True)
class _MarkFxWindow:
    """Immutable grid bounds and global regression shadows for mark selection."""

    grid_start: datetime
    to_time: datetime
    regression_shadows: Sequence[tuple[datetime, datetime]]
    ignore_invalid_event_latch: bool = False
    opening_spot_financing: Mapping[_PoolKey, SpotPoolFinancing | None] = field(
        default_factory=dict
    )
    coarse_minutes: tuple[datetime, ...] | None = None

    def valued_minutes(self) -> Iterable[datetime]:
        """Yield the ascending minutes this series values."""
        if self.coarse_minutes is not None:
            yield from self.coarse_minutes
            return
        minute = self.grid_start
        while minute <= self.to_time:
            yield minute
            minute += timedelta(minutes=1)


def _mark_event_delta(
    row: PnlTimelineOpeningExecutionRow,
    base_asset: str,
) -> tuple[float, bool, bool]:
    """Return replay delta, size-invalidity latch, and price-invalidity flag."""
    size = row["size"]
    if not math.isfinite(size) or size < 0.0:
        return 0.0, True, False
    signed_size = booked_signed_quantity(
        row["side"],
        size,
        row["fee"],
        row["fee_asset"],
        base_asset,
        resolve_position_quantity_unit(row["exchange"]),
    )
    return signed_size, False, not is_positive_finite(row["price"])


def _effective_mark_events(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    base_by_instrument: Mapping[str, str],
    quote_by_instrument: Mapping[str, str],
    initial_last_effective: Mapping[_PoolKey, datetime] | None = None,
) -> tuple[dict[str, list[_EffectiveMarkEvent]], list[tuple[datetime, datetime]]]:
    """Build monotone mark replay events and scope-wide regression shadows."""
    effective_events: dict[str, list[_EffectiveMarkEvent]] = {}
    last_effective: dict[_PoolKey, datetime] = dict(initial_last_effective or {})
    regression_shadows: list[tuple[datetime, datetime]] = []
    for row in execution_rows:
        instrument_public_id = row["instrument_public_id"]
        pool_key = (instrument_public_id, row["shard_key"])
        event_time = row["timestamp"]
        previous_effective = last_effective.get(pool_key)
        if previous_effective is not None and event_time < previous_effective:
            regression_shadows.append((event_time, previous_effective))
        effective_time = _next_effective_time(last_effective, pool_key, event_time)
        if instrument_public_id not in quote_by_instrument:
            continue
        signed_size, invalid_size, invalid_price = _mark_event_delta(
            row,
            base_by_instrument[instrument_public_id],
        )
        effective_events.setdefault(instrument_public_id, []).append(
            (
                effective_time,
                row["exchange"],
                row["scope_sequence"],
                row["shard_key"],
                signed_size,
                invalid_size,
                invalid_price,
                row.get("spot_financing"),
            )
        )
    return effective_events, regression_shadows


def _candles_by_instrument(
    candles: Sequence[PnlTimelineCandleRow],
) -> dict[str, list[PnlTimelineCandleRow]]:
    """Group mark candles by their consuming instrument."""
    grouped: dict[str, list[PnlTimelineCandleRow]] = {}
    for candle in candles:
        grouped.setdefault(candle["instrument_public_id"], []).append(candle)
    return grouped


def _advance_mark_replay(
    state: _MarkReplayState,
    events: Sequence[_EffectiveMarkEvent],
    mark_minute: datetime,
) -> None:
    """Apply all monotone execution events visible at one mark minute."""
    while state.event_index < len(events) and events[state.event_index][0] <= mark_minute:
        event = events[state.event_index]
        shard_key = event[3]
        old_quantity, old_financing = spot_pool_before_fill(
            event[1],
            state.pool_quantities.get(shard_key, 0.0),
            state.pool_spot_financing.get(shard_key),
            event[7],
        )
        try:
            validate_spot_pool_financing(
                event[1],
                old_quantity,
                old_financing,
                event[7],
            )
            effective_delta = resolve_effective_signed_quantity(
                event[1],
                old_quantity,
                event[4],
                spot_financing=event[7],
            )
        except AmbiguousSpotFinancingError:
            state.mark_eligible = False
            state.event_index += 1
            continue
        pool_quantity = old_quantity + effective_delta
        if abs(pool_quantity) < FLAT_EPSILON:
            pool_quantity = 0.0
        state.pool_quantities[shard_key] = pool_quantity
        _set_pool_spot_financing(
            state.pool_spot_financing,
            shard_key,
            next_spot_pool_financing(
                event[1],
                pool_quantity,
                old_financing,
                event[7],
            ),
        )
        if event[5] or (abs(effective_delta) > 0.0 and event[6]):
            state.mark_eligible = False
        state.event_index += 1


def _mark_minute_is_eligible(
    candle: PnlTimelineCandleRow,
    mark_minute: datetime,
    state: _MarkReplayState,
    window: _MarkFxWindow,
) -> bool:
    """Return whether one positive close truthfully consumes an FX rate."""
    return is_positive_finite(candle["close"]) and _mark_minute_is_consumed(
        mark_minute, state, window
    )


def _mark_minute_is_consumed(
    mark_minute: datetime,
    state: _MarkReplayState,
    window: _MarkFxWindow,
) -> bool:
    """Return whether one grid minute values a trusted open position."""
    if not state.mark_eligible and not window.ignore_invalid_event_latch:
        return False
    if mark_minute < window.grid_start or mark_minute > window.to_time:
        return False
    if not any(abs(quantity) >= FLAT_EPSILON for quantity in state.pool_quantities.values()):
        return False
    return not any(
        shadow_start <= mark_minute < shadow_end
        for shadow_start, shadow_end in window.regression_shadows
    )


def _eligible_mark_minutes(
    instrument_public_id: str,
    candles: Sequence[PnlTimelineCandleRow],
    events: Sequence[_EffectiveMarkEvent],
    opening_quantities: Mapping[_PoolKey, float],
    window: _MarkFxWindow,
) -> set[datetime]:
    """Replay one instrument and return the exact minutes needing mark FX."""
    return _eligible_mark_minutes_and_state(
        instrument_public_id,
        candles,
        events,
        opening_quantities,
        window,
    )[0]


def _eligible_mark_minutes_and_state(
    instrument_public_id: str,
    candles: Sequence[PnlTimelineCandleRow],
    events: Sequence[_EffectiveMarkEvent],
    opening_quantities: Mapping[_PoolKey, float],
    window: _MarkFxWindow,
) -> tuple[set[datetime], _MarkReplayState]:
    """Replay one instrument and expose its minutes and complete final state."""
    state = _MarkReplayState(
        event_index=0,
        pool_quantities={
            shard_key: quantity
            for (opening_instrument, shard_key), quantity in opening_quantities.items()
            if opening_instrument == instrument_public_id
        },
        mark_eligible=True,
        pool_spot_financing={
            shard_key: financing
            for (opening_instrument, shard_key), financing in window.opening_spot_financing.items()
            if opening_instrument == instrument_public_id
        },
    )
    minutes = _eligible_mark_minutes_from_state(
        instrument_public_id,
        candles,
        events,
        window,
        state,
    )
    return minutes, state


def _eligible_mark_minutes_from_state(
    instrument_public_id: str,
    candles: Sequence[PnlTimelineCandleRow],
    events: Sequence[_EffectiveMarkEvent],
    window: _MarkFxWindow,
    state: _MarkReplayState,
) -> set[datetime]:
    """Walk suffix candles from a supplied mutable mark replay state.

    Args:
        instrument_public_id: Instrument being replayed.
        candles: Its suffix candles.
        events: Its suffix-effective execution events.
        window: Grid bounds and all carried plus suffix regression shadows.
        state: Carried quantities and latch with a suffix-local event index.

    Returns:
        Exact eligible mark minutes from the suffix.
    """
    minutes: set[datetime] = set()
    for candle in sorted(candles, key=lambda item: item["open_at"]):
        mark_minute = candle["open_at"] + timedelta(minutes=1)
        if mark_minute > window.to_time:
            break
        _advance_mark_replay(state, events, mark_minute)
        if _mark_minute_is_eligible(candle, mark_minute, state, window):
            minutes.add(mark_minute)
    _advance_mark_replay(state, events, window.to_time)
    return minutes


def _mark_fx_minutes(
    candles: Sequence[PnlTimelineCandleRow],
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    context: _EventFxContext,
    from_time: datetime,
    to_time: datetime,
    opening: TimelineOpening | None = None,
) -> _FxInstrumentRequirements:
    """Collect exact rate minutes for positive marks of non-flat instruments.

    Position quantities replay in the same per-instrument monotone-clamped event
    order as the pure builder. Global regression shadows are derived from the
    complete replay prefix, including instruments whose price identity is not
    trusted. Candles before an opening fill, after a full close, or, under the
    default policy, after a known-invalid size or price are not valuation
    consumers, so they cannot steer a shared FX plane. Under ``5C.6``
    (``context.request_all_conversion_minutes``), the invalid-event latch is
    ignored so a snap-flat invalid fill cannot suppress later non-flat mark FX
    minutes.

    Args:
        candles: Raw finalized mark candles already bounded to the chart window.
        execution_rows: Complete scope fills in replay order through the chart end.
        context: Proven base and quote denominations, target valuation currency,
            and whether ``5C.6`` ignores the invalid-event mark latch.
        from_time: Requested chart start whose minute floor anchors the grid.
        to_time: Inclusive requested chart end.
        opening: Rebased durable shard pools active at t0, when present.

    Returns:
        Exact required minutes grouped by instrument and unordered currency pair.
    """
    effective_events, regression_shadows = _effective_mark_events(
        execution_rows,
        context.base_by_instrument,
        context.quote_by_instrument,
    )
    needed: _FxInstrumentRequirements = {}
    opening_quantities = _opening_pool_quantities(opening)
    window = _MarkFxWindow(
        grid_start=from_time.replace(second=0, microsecond=0),
        to_time=to_time,
        regression_shadows=regression_shadows,
        ignore_invalid_event_latch=context.request_all_conversion_minutes,
        opening_spot_financing=_opening_pool_spot_financing(opening),
    )
    for instrument_public_id, instrument_candles in _candles_by_instrument(candles).items():
        events = sorted(effective_events.get(instrument_public_id, []))
        quote_currency = context.quote_by_instrument[instrument_public_id]
        for mark_minute in _eligible_mark_minutes(
            instrument_public_id,
            instrument_candles,
            events,
            opening_quantities,
            window,
        ):
            _add_fx_minute(
                needed,
                instrument_public_id,
                quote_currency,
                context.valuation_ccy,
                mark_minute,
            )
    return needed


def _instrument_carry_minutes(
    instrument_public_id: str,
    candles: Sequence[PnlTimelineCandleRow],
    events: Sequence[_EffectiveMarkEvent],
    opening_quantities: Mapping[_PoolKey, float],
    window: _MarkFxWindow,
) -> list[datetime]:
    """Replay one instrument and return held minutes that have no bar at all.

    A minute that has a bar is never demanded, whether or not it is usable: a
    valid close is exact evidence, and an invalid close is contradictory evidence
    that must stay withheld rather than be papered over by an older price.

    Args:
        instrument_public_id: Instrument being replayed.
        candles: Its raw finalized candles inside the chart window.
        events: Its monotone effective position events.
        opening_quantities: Rebased pool quantities active at t0.
        window: Grid bounds and global regression shadows.

    Returns:
        Ascending grid minutes that need a carried mark.
    """
    state = _MarkReplayState(
        event_index=0,
        pool_quantities={
            shard_key: quantity
            for (opening_instrument, shard_key), quantity in opening_quantities.items()
            if opening_instrument == instrument_public_id
        },
        mark_eligible=True,
        pool_spot_financing={
            shard_key: financing
            for (opening_instrument, shard_key), financing in window.opening_spot_financing.items()
            if opening_instrument == instrument_public_id
        },
    )
    observed = {candle["open_at"] + timedelta(minutes=1) for candle in candles}
    demand: list[datetime] = []
    for minute in window.valued_minutes():
        _advance_mark_replay(state, events, minute)
        if minute not in observed and _mark_minute_is_consumed(minute, state, window):
            demand.append(minute)
    return demand


@dataclass(frozen=True, slots=True)
class _MarkCarryRequest:
    """Inputs for deciding which held minutes need an earlier close."""

    candles: Sequence[PnlTimelineCandleRow]
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow]
    fx_context: _EventFxContext
    base_by_instrument: Mapping[str, str]
    quote_by_instrument: Mapping[str, str]
    refs: Sequence[InstrumentSymbolRefRow]
    valuation_ccy: str
    from_time: datetime
    to_time: datetime
    opening: TimelineOpening | None
    as_of: datetime
    coarse_minutes: tuple[datetime, ...] | None = None


def _capture_mark_walk_state(request: _MarkCarryRequest) -> PnlMarkFxReplayStatePayload:
    """Capture every final per-instrument mark state and global regression shadow."""
    effective_events, regression_shadows = _effective_mark_events(
        request.execution_rows,
        request.base_by_instrument,
        request.quote_by_instrument,
    )
    opening_quantities = _opening_pool_quantities(request.opening)
    candles_by_instrument = _candles_by_instrument(request.candles)
    window = _MarkFxWindow(
        grid_start=request.from_time.replace(second=0, microsecond=0),
        to_time=request.to_time,
        regression_shadows=regression_shadows,
        opening_spot_financing=_opening_pool_spot_financing(request.opening),
    )
    instrument_ids = sorted(
        set(candles_by_instrument)
        | set(effective_events)
        | {instrument_public_id for instrument_public_id, _ in opening_quantities}
    )
    states: dict[str, _MarkReplayState] = {}
    for instrument_public_id in instrument_ids:
        _, state = _eligible_mark_minutes_and_state(
            instrument_public_id,
            candles_by_instrument.get(instrument_public_id, ()),
            sorted(effective_events.get(instrument_public_id, [])),
            opening_quantities,
            window,
        )
        states[instrument_public_id] = state
    return mark_walk_state_from_replay(states, regression_shadows)


def _conversion_only_fx_requirements(
    event: _FxInstrumentRequirements,
    causal: _FxInstrumentRequirements,
) -> _FxInstrumentRequirements:
    """Return stateless conversion minutes absent from the causal event-FX walk.

    Args:
        event: Complete event FX requirements computed for the prefix window.
        causal: Causal event FX requirements tracked by ``_replay_event_fx_state``.

    Returns:
        Per-instrument conversion-only minutes that suffix replay must preserve.
    """
    result: _FxInstrumentRequirements = {}
    for instrument_public_id, pair_requirements in event.items():
        causal_pairs = causal.get(instrument_public_id, {})
        for pair, minutes in pair_requirements.items():
            extra = minutes - causal_pairs.get(pair, set())
            if extra:
                result.setdefault(instrument_public_id, {})[pair] = set(extra)
    return result


def _has_fx_minute_after(
    requirements: _FxInstrumentRequirements,
    checkpoint_minute: datetime,
) -> bool:
    """Return whether any FX minute requires a candle opening after the checkpoint.

    Args:
        requirements: Event FX requirements grouped by instrument, pair, and minute.
        checkpoint_minute: Inclusive certificate ceiling for ``open_at`` queries.

    Returns:
        ``True`` when at least one required minute has ``open_at > checkpoint_minute``.
    """
    cutoff_minute = checkpoint_minute + timedelta(minutes=1)
    return any(
        minute > cutoff_minute
        for pairs in requirements.values()
        for minutes in pairs.values()
        for minute in minutes
    )


def _capture_walk_states(
    options: PnlSeriesReplayOptions,
    replay: _SeriesReplayInputs,
    trusted_replayed_rows: Sequence[PnlTimelineOpeningExecutionRow],
    mark_request: _MarkCarryRequest,
    event: _FxInstrumentRequirements,
) -> None:
    """Capture real event and mark walk states without changing ordinary replay.

    Args:
        options: Replay options carrying the optional capture request.
        replay: Loaded accounting evidence for the current prefix.
        trusted_replayed_rows: Event rows with trusted denomination evidence.
        mark_request: Complete mark replay inputs and bounds.
        event: Complete prefix event FX requirements including stateless conversions.
    """
    request = options.checkpoint_capture
    if request is None or not request.active:
        return
    if _has_fx_minute_after(event, mark_request.to_time):
        request.refuse_value_error()
        return
    try:
        event_state = _replay_event_fx_state(
            trusted_replayed_rows,
            replay.accrual_rows,
            mark_request.fx_context,
            mark_request.opening,
        )
        event_state.conversion_requirements = _conversion_only_fx_requirements(
            event,
            event_state.requirements,
        )
        request.set_walk_states(
            event_walk_state_from_replay(event_state),
            _capture_mark_walk_state(mark_request),
        )
    except ValueError:
        request.refuse_value_error()


def _resume_event_requirements(
    resume: PnlCheckpointResume,
    replay: _SeriesReplayInputs,
    trusted_replayed_rows: Sequence[PnlTimelineOpeningExecutionRow],
    request: _MarkCarryRequest,
) -> _FxInstrumentRequirements:
    """Walk suffix event inputs, add suffix conversions, and merge carried prefix conversions."""
    state = event_walk_state_to_replay(resume.bundle.event_walk_state)
    state.pool_spot_financing = _opening_pool_spot_financing(resume_engine_opening(resume))
    event_requirements = _replay_event_fx_state(
        trusted_replayed_rows,
        replay.accrual_rows,
        request.fx_context,
        initial_state=state,
    ).requirements
    return _merge_instrument_fx_minutes(
        _with_conversion_fx_minutes(event_requirements, replay, request.fx_context),
        state.conversion_requirements,
    )


def _resume_mark_requirements(
    resume: PnlCheckpointResume,
    request: _MarkCarryRequest,
) -> _FxInstrumentRequirements:
    """Walk suffix marks from carried quantities, latches, cursors, and shadows."""
    opening = resume_engine_opening(resume)
    effective_events, suffix_shadows = _effective_mark_events(
        request.execution_rows,
        request.base_by_instrument,
        request.quote_by_instrument,
        dict(opening.last_effective_by_pool),
    )
    states, prefix_shadows = mark_walk_state_to_replay(resume.bundle.mark_walk_state)
    opening_quantities = _opening_pool_quantities(opening)
    opening_financing = _opening_pool_spot_financing(opening)
    window = _MarkFxWindow(
        grid_start=request.from_time.replace(second=0, microsecond=0),
        to_time=request.to_time,
        regression_shadows=(*prefix_shadows, *suffix_shadows),
        ignore_invalid_event_latch=request.fx_context.request_all_conversion_minutes,
        opening_spot_financing=opening_financing,
    )
    needed: _FxInstrumentRequirements = {}
    for instrument_public_id, candles in _candles_by_instrument(request.candles).items():
        state = states.get(instrument_public_id)
        if state is None:
            state = _MarkReplayState(
                event_index=0,
                pool_quantities={
                    shard_key: quantity
                    for (instrument, shard_key), quantity in opening_quantities.items()
                    if instrument == instrument_public_id
                },
                mark_eligible=True,
            )
        state.pool_spot_financing = {
            shard_key: financing
            for (instrument, shard_key), financing in opening_financing.items()
            if instrument == instrument_public_id
        }
        state.event_index = 0
        minutes = _eligible_mark_minutes_from_state(
            instrument_public_id,
            candles,
            sorted(effective_events.get(instrument_public_id, [])),
            window,
            state,
        )
        for minute in minutes:
            _add_fx_minute(
                needed,
                instrument_public_id,
                request.quote_by_instrument[instrument_public_id],
                request.valuation_ccy,
                minute,
            )
    return needed


def _series_requirements_for_replay(
    resume: PnlCheckpointResume | None,
    replay: _SeriesReplayInputs,
    trusted_replayed_rows: Sequence[PnlTimelineOpeningExecutionRow],
    request: _MarkCarryRequest,
    opening: TimelineOpening,
) -> tuple[_FxInstrumentRequirements, _FxInstrumentRequirements]:
    """Return ordinary anchor requirements or seeded suffix-only requirements."""
    if resume is not None:
        return (
            _resume_mark_requirements(resume, request),
            _resume_event_requirements(resume, replay, trusted_replayed_rows, request),
        )
    mark = _mark_fx_minutes(
        request.candles,
        replay.loaded_execution_rows,
        request.fx_context,
        request.from_time,
        request.to_time,
        opening,
    )
    event = _series_event_fx_minutes(
        trusted_replayed_rows,
        replay,
        request.fx_context,
        opening,
    )
    return mark, event


@dataclass(frozen=True, slots=True)
class _ResumeFxElectionInputs:
    """Complete suffix election evidence checked against captured prefix elections."""

    event_requirements: Mapping[str, _FxMinuteRequirements]
    mark_requirements: Mapping[str, _FxMinuteRequirements]
    fx_evidence: _SeriesFxEvidence
    trusted_refs: Sequence[InstrumentSymbolRefRow]
    identity_planes: Mapping[str, PnlFxRatePlane]
    valuation_ccy: str
    pointwise_exact_fx: bool


def _ref_binding_tuple(ref: InstrumentSymbolRefRow) -> tuple[str, str, str, str, str] | None:
    """Project one symbol reference row into its canonical denomination binding."""
    quote_currency = ref["quote_currency"]
    if quote_currency is None:
        return None
    return (
        ref["native_symbol"],
        ref["exchange"],
        ref["instrument_exchange"],
        ref["base_currency"],
        quote_currency,
    )


def _validate_prefix_ref_bindings(
    bundle: PnlCheckpointStateBundle,
    trusted_refs: Sequence[InstrumentSymbolRefRow],
) -> None:
    """Refuse resume if any prefix-active instrument's trusted ref binding changed."""
    actual_by_instrument = {
        ref["instrument_public_id"]: _ref_binding_tuple(ref) for ref in trusted_refs
    }
    for entry in bundle.prefix_ref_bindings:
        expected = (
            None
            if entry.binding is None
            else (
                entry.binding.native_symbol,
                entry.binding.exchange,
                entry.binding.instrument_exchange,
                entry.binding.base_currency,
                entry.binding.quote_currency,
            )
        )
        if actual_by_instrument.get(entry.instrument_public_id) != expected:
            raise _CheckpointResumeFallbackError("checkpoint_fx_election_changed")


def _window_elected_venues_with_prefix_coverage(
    bundle: PnlCheckpointStateBundle,
    inputs: _ResumeFxElectionInputs,
) -> _FxPlanesByInstrument:
    """Re-run window-wide FX election over unioned prefix coverage and suffix loads."""
    observed: dict[PnlFxRatePlane, set[datetime]] = {
        plane: set(minutes) for plane, minutes in inputs.fx_evidence.coverage_by_plane.items()
    }
    for cov in bundle.prefix_fx_coverage:
        observed.setdefault((cov.base, cov.quote, cov.exchange), set()).update(cov.minutes)
    exact = _merge_instrument_fx_minutes(inputs.mark_requirements, inputs.event_requirements)
    general = _general_fx_minutes(exact, inputs.identity_planes)
    general_events = _general_fx_minutes(inputs.event_requirements, inputs.identity_planes)
    candidate_planes = _candidate_planes(list(observed), inputs.identity_planes)
    shared = _resolve_fx_planes_from_observations(
        general,
        candidate_planes,
        observed,
        inputs.valuation_ccy,
        general_events,
    )
    resolved_identity = _resolve_identity_fx_planes_from_observations(
        exact,
        inputs.identity_planes,
        observed,
        inputs.event_requirements,
    )
    return _fx_planes_by_instrument(exact, shared, inputs.identity_planes, resolved_identity)


def _validate_resume_fx_election(
    resume: PnlCheckpointResume | None,
    inputs: _ResumeFxElectionInputs,
) -> None:
    """Refuse resume whenever any prefix conversion's FX election or ref binding diverges.

    Executes after FX loading runs the active election function over the merged
    prefix-plus-suffix requirement sets and compares every prefix consumer-minute
    election and trusted ref binding against what capture actually recorded. This
    general invariant subsumes unproven opening-pool checks, span-reclassification
    switches, and shared-plane moves across peers.

    Args:
        resume: Verified checkpoint resume state, or ``None`` on cold/anchor replay.
        inputs: Resumed election results, requirements, and resolved market references.

    Raises:
        _CheckpointResumeFallbackError: With ``"checkpoint_fx_election_changed"`` when any
            prefix conversion's elected plane or instrument ref binding changed.
    """
    if resume is None:
        return
    _validate_prefix_ref_bindings(resume.bundle, inputs.trusted_refs)
    window_venues = (
        None
        if inputs.pointwise_exact_fx
        else _window_elected_venues_with_prefix_coverage(resume.bundle, inputs)
    )
    for entry in resume.bundle.prefix_fx_elections:
        actual = inputs.fx_evidence.venues_at(entry.instrument_public_id, entry.minute).get(
            entry.pair
        )
        if actual != entry.elected_plane:
            raise _CheckpointResumeFallbackError("checkpoint_fx_election_changed")
        if (
            window_venues is not None
            and window_venues.get(entry.instrument_public_id, {}).get(entry.pair)
            != entry.elected_plane
        ):
            raise _CheckpointResumeFallbackError("checkpoint_fx_election_changed")


async def _series_requirement_plan(
    repo: Repository,
    inputs: _SeriesRequirementInput,
) -> _SeriesRequirementPlan:
    """Plan mark and event FX requirements and carry windows in domain order.

    Args:
        repo: Repository providing carried-mark evidence.
        inputs: Replay rows, mark inputs, and exact read policies.

    Returns:
        The complete requirement walks, carry plan, and identity pins.
    """
    request = inputs.mark_request
    mark, event = _series_requirements_for_replay(
        inputs.options.checkpoint_resume,
        inputs.replay,
        inputs.trusted_replayed_rows,
        request,
        inputs.opening,
    )
    carry = (
        await _plan_mark_carry(repo, request) if inputs.policy.carry_valuation else _NO_MARK_CARRY
    )
    identity = _identity_fx_planes(
        request.refs,
        _merge_instrument_fx_minutes(
            _merge_instrument_fx_minutes(mark, event),
            carry.fx_requirements,
        ),
    )
    _capture_walk_states(
        inputs.options,
        inputs.replay,
        inputs.trusted_replayed_rows,
        request,
        event,
    )
    return _SeriesRequirementPlan(mark, event, carry, identity)


def _series_valuation_context(
    resume: PnlCheckpointResume | None,
    replay: _SeriesReplayInputs,
    anchor: _ResolvedPnlAnchor,
) -> tuple[
    tuple[PnlIncompletenessReasonEntry, ...],
    TimelineOpening | TimelineCheckpointOpening,
]:
    """Select global withhold reasons and the anchor or decoded engine opening."""
    reasons = tuple(
        reason
        for reason in (replay.fill_gap_reason, replay.late_pre_activation_reason)
        if reason is not None
    )
    opening = (
        resume_engine_opening(resume)
        if resume is not None
        else (replay.validated_opening or anchor.opening)
    )
    return reasons, opening


def _resume_rate_sources(
    suffix: tuple[PnlFxRateSource, ...],
    resume: PnlCheckpointResume,
) -> tuple[PnlFxRateSource, ...]:
    """Union suffix sources with the event-only carried source prefix."""
    carried = tuple(
        PnlFxRateSource(
            source_currency=source.source_currency,
            valuation_currency=source.valuation_currency,
            base_currency=source.base_currency,
            quote_currency=source.quote_currency,
            exchange=source.exchange,
        )
        for source in resume.bundle.rate_sources_prefix
    )
    unique = set(suffix) | set(carried)
    return tuple(
        sorted(
            unique,
            key=lambda source: (
                source.source_currency,
                source.valuation_currency,
                source.base_currency,
                source.quote_currency,
                source.exchange,
            ),
        )
    )


@dataclass(frozen=True, slots=True)
class _MarkCarryPlan:
    """Earlier closes chosen for held minutes, and the FX minutes they consume."""

    sources: Mapping[tuple[str, datetime], CarriedMarkSource]
    fx_requirements: Mapping[str, _FxMinuteRequirements]


_NO_MARK_CARRY: Final[_MarkCarryPlan] = _MarkCarryPlan(sources={}, fx_requirements={})
"""Plan for exact-only reads, which never reach back for a mark."""


def _carried_mark_demand(request: _MarkCarryRequest) -> dict[str, list[datetime]]:
    """Collect the held minutes of every trusted instrument that have no bar."""
    effective_events, regression_shadows = _effective_mark_events(
        request.execution_rows,
        request.base_by_instrument,
        request.quote_by_instrument,
    )
    window = _MarkFxWindow(
        grid_start=request.from_time.replace(second=0, microsecond=0),
        to_time=request.to_time,
        regression_shadows=regression_shadows,
        opening_spot_financing=_opening_pool_spot_financing(request.opening),
        coarse_minutes=request.coarse_minutes,
    )
    opening_quantities = _opening_pool_quantities(request.opening)
    candles_by_instrument = _candles_by_instrument(request.candles)
    demand: dict[str, list[datetime]] = {}
    for instrument_public_id in sorted(request.quote_by_instrument):
        minutes = _instrument_carry_minutes(
            instrument_public_id,
            candles_by_instrument.get(instrument_public_id, ()),
            sorted(effective_events.get(instrument_public_id, [])),
            opening_quantities,
            window,
        )
        if minutes:
            demand[instrument_public_id] = minutes
    return demand


def _usable_mark_closes(
    candles: Sequence[PnlTimelineCandleRow],
) -> dict[str, dict[datetime, float]]:
    """Index the closes a carried mark may use, by instrument and close minute.

    The candle read projects every matching source series onto the requesting
    instrument without reducing them, so one minute can hold several rows. Every
    observation of a minute must agree on one positive finite close. Two different
    closes, or a usable close beside an invalid one, make the minute contradictory
    and unusable as a source, whichever order the rows arrive in.

    Args:
        candles: Raw finalized mark candles.

    Returns:
        Unconflicted positive closes keyed by instrument and close minute.
    """
    observed: dict[tuple[str, datetime], float | None] = {}
    for candle in candles:
        key = (candle["instrument_public_id"], candle["open_at"] + timedelta(minutes=1))
        close = candle["close"] if is_positive_finite(candle["close"]) else None
        observed[key] = close if observed.get(key, close) == close else None
    closes: dict[str, dict[datetime, float]] = {}
    for (instrument_public_id, minute), close in observed.items():
        if close is not None:
            closes.setdefault(instrument_public_id, {})[minute] = close
    return closes


async def _load_mark_predecessors(
    repo: Repository,
    ref: InstrumentSymbolRefRow,
    anchor: datetime,
    known: Sequence[PnlTimelineCandleRow],
    as_of: datetime,
) -> list[PnlTimelineCandleRow]:
    """Widen one bounded search behind a leading gap until a usable close appears.

    A window can overlap the chart read, and two reads are not one snapshot. Each
    window is judged together with everything already observed, so a re-read that
    no longer shows a contradiction cannot make that minute usable.

    Args:
        repo: Repository providing the unchanged timeline candle read.
        ref: The one instrument whose gap is being served.
        anchor: First demanded grid minute.
        known: Observations already read for this request.
        as_of: Knowledge horizon threading the candle read.

    Returns:
        Every row read by this search.
    """
    observed: list[PnlTimelineCandleRow] = []
    for lower, upper in read_windows(anchor, MARK_CARRY_READ_STEPS):
        rows = await repo.get_pnl_timeline_candles([ref], lower, upper, as_of)
        observed.extend(rows)
        usable = _usable_mark_closes([*known, *observed]).get(ref["instrument_public_id"], {})
        if any(row["open_at"] + timedelta(minutes=1) in usable for row in rows):
            break
    return observed


def _coarse_gap_intervals(
    demand: Iterable[datetime],
    minutes: Sequence[datetime],
    served: Collection[datetime],
    bound: timedelta,
) -> list[tuple[datetime, datetime]]:
    """Cover the unread bars behind each demanded minute that has no evidence.

    A carried value must come from the latest earlier close. The search therefore
    walks back over the minutes already read until one has evidence of its own,
    also over minutes at which the position was flat and nothing was demanded. An
    interval holds only the opens strictly between two read minutes. What lies
    before the first of them is left to the caller's leading-gap search.

    Args:
        demand: Read minutes without usable evidence.
        minutes: Every minute already read, ascending.
        served: Read minutes that have usable evidence.
        bound: Oldest evidence a demanded minute may use.

    Returns:
        Ascending disjoint inclusive candle-open intervals.
    """
    one_minute = timedelta(minutes=1)
    covered: set[int] = set()
    for minute in sorted(demand):
        index = bisect_left(minutes, minute)
        while index > 0 and index not in covered and minute - minutes[index] < bound:
            covered.add(index)
            index -= 1
            if minutes[index] in served:
                break
    return [
        (
            max(minutes[index - 1], minutes[index] - bound - one_minute),
            minutes[index] - 2 * one_minute,
        )
        for index in sorted(covered)
        if minutes[index] - minutes[index - 1] > one_minute
    ]


async def _load_coarse_mark_gaps(
    repo: Repository,
    request: _MarkCarryRequest,
    demand: Mapping[str, Sequence[datetime]],
    refs_by_instrument: Mapping[str, InstrumentSymbolRefRow],
) -> list[PnlTimelineCandleRow]:
    """Read the latest bar a coarse series skipped where a held endpoint has none.

    A minute series already holds it. Reading it here lets a coarse endpoint carry
    the same latest close, not the previous endpoint's older one. Each gap adds one
    minute at most, so the points bound this read as they bound the first one.

    Args:
        repo: Repository providing the interval candle read.
        request: Chart window, position replay inputs and published minutes.
        demand: Held minutes without a bar, grouped by instrument.
        refs_by_instrument: Trusted reference of every demanded instrument.

    Returns:
        The latest usable bar of each gap, empty for a minute series.
    """
    if request.coarse_minutes is None:
        return []
    closes = _usable_mark_closes(request.candles)
    rows: list[PnlTimelineCandleRow] = []
    for instrument_public_id, minutes in sorted(demand.items()):
        intervals = _coarse_gap_intervals(
            minutes,
            request.coarse_minutes,
            closes.get(instrument_public_id, {}),
            MARK_CARRY_BOUND,
        )
        rows.extend(
            await repo.get_pnl_latest_timeline_candles(
                refs_by_instrument[instrument_public_id], intervals, request.as_of
            )
        )
    return rows


async def _plan_mark_carry(repo: Repository, request: _MarkCarryRequest) -> _MarkCarryPlan:
    """Choose earlier closes for held minutes without a bar of their own.

    At most one search per instrument, of up to three widening reads: the demand
    after the first minute is served by closes already inside the chart window.

    Args:
        repo: Repository providing the unchanged timeline candle read.
        request: Chart window, position replay inputs and trusted references.

    Returns:
        Sources per ``(instrument, minute)`` and the FX minutes they consume.
    """
    demand = _carried_mark_demand(request)
    refs_by_instrument = {ref["instrument_public_id"]: ref for ref in request.refs}
    observations = [
        *request.candles,
        *await _load_coarse_mark_gaps(repo, request, demand, refs_by_instrument),
    ]
    gaps = leading_mark_gaps(demand, _usable_mark_closes(observations))
    for instrument_public_id, anchor in sorted(gaps.items()):
        observations.extend(
            await _load_mark_predecessors(
                repo,
                refs_by_instrument[instrument_public_id],
                anchor,
                observations,
                request.as_of,
            )
        )
    sources = carried_mark_sources(demand, _usable_mark_closes(observations), MARK_CARRY_BOUND)
    fx_requirements: _FxInstrumentRequirements = {}
    for instrument_public_id, minute in sources:
        _add_fx_minute(
            fx_requirements,
            instrument_public_id,
            request.quote_by_instrument[instrument_public_id],
            request.valuation_ccy,
            minute,
        )
    return _MarkCarryPlan(sources, fx_requirements)


def _merge_fx_minutes(
    first: Mapping[FxPairKey, set[datetime]],
    second: Mapping[FxPairKey, set[datetime]],
) -> _FxMinuteRequirements:
    """Merge two pair-minute requirement maps without widening either read.

    Args:
        first: First bounded requirement map.
        second: Second bounded requirement map.

    Returns:
        Unioned exact minutes for request-wide venue resolution and conservative
        event-row interval planning.
    """
    merged: _FxMinuteRequirements = {pair: set(minutes) for pair, minutes in first.items()}
    for pair, minutes in second.items():
        merged.setdefault(pair, set()).update(minutes)
    return merged


def _merge_instrument_fx_minutes(
    first: Mapping[str, _FxMinuteRequirements],
    second: Mapping[str, _FxMinuteRequirements],
) -> _FxInstrumentRequirements:
    """Merge exact-minute requirements while preserving consumer identity.

    Args:
        first: First bounded requirement map grouped by instrument.
        second: Second bounded requirement map grouped by instrument.

    Returns:
        Unioned exact minutes grouped by instrument and pair.
    """
    merged: _FxInstrumentRequirements = {
        instrument_public_id: {pair: set(minutes) for pair, minutes in requirements.items()}
        for instrument_public_id, requirements in first.items()
    }
    for instrument_public_id, requirements in second.items():
        target = merged.setdefault(instrument_public_id, {})
        for pair, minutes in requirements.items():
            target.setdefault(pair, set()).update(minutes)
    return merged


def _collapse_fx_minutes(
    requirements: Mapping[str, _FxMinuteRequirements],
) -> _FxMinuteRequirements:
    """Collapse instrument requirements for bounded repository reads.

    Args:
        requirements: Exact minutes grouped by consuming instrument and pair.

    Returns:
        Unioned exact minutes grouped only by currency pair.
    """
    collapsed: _FxMinuteRequirements = {}
    for instrument_requirements in requirements.values():
        for pair, minutes in instrument_requirements.items():
            collapsed.setdefault(pair, set()).update(minutes)
    return collapsed


def _identity_fx_planes(
    refs: Sequence[InstrumentSymbolRefRow],
    requirements: Mapping[str, _FxMinuteRequirements],
) -> _FxIdentityPlanes:
    """Find canonical held-symbol planes justified by each instrument.

    A trusted held instrument supplies its exact oriented candle plane only when
    that same instrument needs conversion across its own currency legs. The
    plane constrains only that instrument and cannot suppress a peer using the
    same unordered pair.

    Args:
        refs: Trusted held-instrument symbol references.
        requirements: Exact conversion minutes grouped by consuming instrument.

    Returns:
        Canonical oriented source plane keyed by its justifying instrument.
    """
    identities: _FxIdentityPlanes = {}
    for ref in refs:
        instrument_public_id = ref["instrument_public_id"]
        quote_currency = cast(str, ref["quote_currency"])
        pair = currency_pair_key(ref["base_currency"], quote_currency)
        if pair in requirements.get(instrument_public_id, {}):
            identities[instrument_public_id] = (
                ref["base_currency"],
                quote_currency,
                ref["exchange"],
            )
    return identities


def _general_fx_minutes(
    requirements: Mapping[str, _FxMinuteRequirements],
    identity_planes: Mapping[str, PnlFxRatePlane],
) -> _FxMinuteRequirements:
    """Collect minutes whose consumers have no own-pair identity override.

    Identity-only minutes cannot steer the shared plane used by peers. Other
    currency pairs needed by an identity instrument remain general consumers.

    Args:
        requirements: Exact conversion minutes grouped by consuming instrument.
        identity_planes: Canonical plane claims keyed by held instrument.

    Returns:
        General-consumer exact minutes grouped by unordered currency pair.
    """
    general: _FxMinuteRequirements = {}
    for instrument_public_id, instrument_requirements in requirements.items():
        identity_plane = identity_planes.get(instrument_public_id)
        identity_pair = (
            None
            if identity_plane is None
            else currency_pair_key(identity_plane[0], identity_plane[1])
        )
        for pair, minutes in instrument_requirements.items():
            if pair == identity_pair:
                continue
            general.setdefault(pair, set()).update(minutes)
    return general


def _fx_requirement_range(
    requirements: Mapping[FxPairKey, set[datetime]],
) -> tuple[datetime, datetime] | None:
    """Return the bounded candle-open range covering exact rate minutes.

    Args:
        requirements: Exact rate minutes grouped by pair.

    Returns:
        Inclusive candle-open bounds, or ``None`` for no requirements.
    """
    minutes = [minute for pair_minutes in requirements.values() for minute in pair_minutes]
    if not minutes:
        return None
    return min(minutes) - timedelta(minutes=1), max(minutes)


def _oriented_fx_pairs(pairs: Sequence[FxPairKey]) -> list[tuple[str, str]]:
    """Expand unordered pairs into both publication orientations.

    Args:
        pairs: Unordered currency-pair identities.

    Returns:
        Deterministically ordered direct and inverse currency legs.
    """
    oriented: set[tuple[str, str]] = set()
    for first, second in pairs:
        oriented.add((first, second))
        oriented.add((second, first))
    return sorted(oriented)


async def _discover_fx_candidates(
    repo: Repository,
    requirements: Mapping[FxPairKey, set[datetime]],
    as_of: datetime,
    *,
    open_intervals: Sequence[tuple[datetime, datetime]] = (),
    lookback: timedelta = _FX_CARRY_WINDOW,
) -> list[PnlFxRatePlane]:
    """Discover every spot-FX plane with evidence in one bounded rate window.

    Args:
        repo: Repository providing bounded forex-plane discovery.
        requirements: Exact pair minutes in this mark or event window.
        as_of: Knowledge horizon threading the repository read.
        open_intervals: Optional inclusive candle-open intervals shared with the load.
        lookback: How far before the first minute a plane may have published.

    Returns:
        Concrete oriented venue planes with evidence in this window.
    """
    pairs = sorted(requirements)
    bounds = _fx_requirement_range(requirements)
    if not pairs or bounds is None:
        return []
    return await repo.get_pnl_fx_rate_exchanges(
        _oriented_fx_pairs(pairs),
        bounds[0] - lookback,
        bounds[1],
        as_of,
        open_intervals=open_intervals,
    )


def _candidate_planes(
    candidates: Sequence[PnlFxRatePlane],
    identity_planes: Mapping[str, PnlFxRatePlane],
) -> dict[FxPairKey, set[PnlFxRatePlane]]:
    """Combine discovered planes with instrument-owned canonical planes.

    Args:
        candidates: Oriented venue planes discovered across bounded windows.
        identity_planes: Canonical held-symbol planes keyed by instrument.

    Returns:
        Eligible oriented planes grouped by unordered pair.
    """
    planes: dict[FxPairKey, set[PnlFxRatePlane]] = {}
    for candidate in candidates:
        base, quote, _ = candidate
        planes.setdefault(currency_pair_key(base, quote), set()).add(candidate)
    for identity in identity_planes.values():
        base, quote, _ = identity
        planes.setdefault(currency_pair_key(base, quote), set()).add(identity)
    return planes


async def _load_fx_candidate_rows(
    repo: Repository,
    requirements: Mapping[FxPairKey, set[datetime]],
    candidate_planes: Mapping[FxPairKey, set[PnlFxRatePlane]],
    as_of: datetime,
    *,
    open_intervals: Sequence[tuple[datetime, datetime]] = (),
) -> list[PnlFxRateRow]:
    """Load eligible exact oriented planes in one bounded window.

    Args:
        repo: Repository providing exact venue-filtered forex candles.
        requirements: Exact pair minutes in this mark or event window.
        candidate_planes: Eligible discovered and identity planes by pair.
        as_of: Knowledge horizon threading the repository read.
        open_intervals: Precomputed inclusive candle-open intervals shared with
            discovery, including conflict evidence at mark-only minutes.

    Returns:
        Candidate rows used to resolve shared and instrument-owned planes.
    """
    bounds = _fx_requirement_range(requirements)
    if bounds is None:
        return []
    planes: set[PnlFxRatePlane] = set()
    for pair in requirements:
        planes.update(candidate_planes.get(pair, set()))
    if not planes:
        return []
    return await repo.get_pnl_fx_rate_candles(
        sorted(planes),
        bounds[0] - _FX_CARRY_WINDOW,
        bounds[1],
        as_of,
        open_intervals=open_intervals,
    )


def _carry_window_intervals(minutes: Iterable[datetime]) -> Iterator[tuple[datetime, datetime]]:
    """Merge the twenty-minute look-back of ascending minutes into intervals.

    Args:
        minutes: Ascending conversion minutes.

    Yields:
        Disjoint inclusive candle-open intervals, each reaching from the look-back
        of its first minute to its last minute.
    """
    current: tuple[datetime, datetime] | None = None
    for minute in minutes:
        start = minute - _FX_CARRY_WINDOW - timedelta(minutes=1)
        if current is not None and start - current[1] <= timedelta(minutes=1):
            current = (current[0], minute)
            continue
        if current is not None:
            yield current
        current = (start, minute)
    if current is not None:
        yield current


async def _load_mark_fx_rows(
    repo: Repository,
    request: _FxRequest,
    requirements: Mapping[FxPairKey, set[datetime]],
    candidate_planes: Mapping[FxPairKey, set[PnlFxRatePlane]],
) -> list[PnlFxRateRow]:
    """Load the mark window's FX rows, skipping what a coarse series cannot use.

    Plane election counts a minute as covered when the plane published within the
    carry window before it, so those windows hold all the evidence for the published
    minutes. An active shadow context keeps the full range, because it records
    candidate provenance.

    Args:
        repo: Repository providing exact venue-filtered forex candles.
        request: Consumers, published minutes and knowledge horizon.
        requirements: Exact and carried mark minutes grouped by pair.
        candidate_planes: Eligible discovered and identity planes by pair.

    Returns:
        Candidate rows used to resolve shared and instrument-owned planes.
    """
    if request.coarse_minutes is None or current_fx_shadow_context() is not None:
        return await _load_fx_candidate_rows(repo, requirements, candidate_planes, request.as_of)
    planes = {plane for pair in requirements for plane in candidate_planes.get(pair, set())}
    minutes = sorted({minute for pair in requirements.values() for minute in pair})
    if not planes:
        return []
    intervals = tuple(_carry_window_intervals(minutes))
    return await repo.get_pnl_fx_rate_candles(
        sorted(planes), intervals[0][0], intervals[-1][1], request.as_of, open_intervals=intervals
    )


def _event_fx_open_intervals(
    event_requirements: Mapping[FxPairKey, set[datetime]],
    requirements: Mapping[FxPairKey, set[datetime]],
) -> tuple[tuple[datetime, datetime], ...]:
    """Plan event discovery and loading once, including their diagnostic mode.

    No event minutes means neither read needs a selector. Otherwise the same
    conservative union scopes both reads even when discovery finds no plane;
    candidate cardinality cannot change or duplicate this planned mode.

    Args:
        event_requirements: Exact event minutes grouped by pair.
        requirements: Merged causal mark and event minutes grouped by pair.

    Returns:
        Shared sparse intervals, or an empty tuple for the original range.
    """
    if _fx_requirement_range(event_requirements) is None:
        pnl_read_fx_window("no_requirements")
        return ()
    return _sparse_event_fx_intervals(requirements)


@dataclass(frozen=True, slots=True)
class _FxEventSelection:
    """Candle opens the event discovery and load share for one request.

    ``opens`` is ``None`` for the original interval policy, where an empty
    ``intervals`` tuple keeps the complete bounded range. Otherwise it is the
    exact candle-open selection, and an empty tuple selects nothing: it must
    never be mistaken for the dense range. The two selectors are exclusive.

    Attributes:
        intervals: Inclusive candle-open intervals inside the event outer bounds.
        opens: Exact candle opens, or ``None`` when the interval policy applies.
    """

    intervals: tuple[tuple[datetime, datetime], ...] = ()
    opens: tuple[datetime, ...] | None = None

    def __post_init__(self) -> None:
        """Reject an ambiguous selection naming both intervals and exact opens.

        Raises:
            ValueError: If intervals and exact opens are both supplied.
        """
        if self.opens is not None and self.intervals:
            raise ValueError("an FX event read selects intervals or exact opens, not both")


def _event_fx_selection(
    event_requirements: Mapping[FxPairKey, set[datetime]],
    requirements: Mapping[FxPairKey, set[datetime]],
    *,
    exact_minutes: bool,
) -> _FxEventSelection:
    """Plan the event phase's candle opens under the caller's read policy.

    The exact policy keeps the original event outer bounds, the first event
    open less the carry window through the last event minute, and selects only
    the mark and event requirement minutes inside them after the close-to-open
    shift. A mark minute outside those bounds is never fetched by the event
    phase, while a mark-only minute inside them still is, so a cross-read
    conflict stays visible. Without event minutes the event phase stays empty.

    Args:
        event_requirements: Exact event minutes grouped by pair.
        requirements: Merged mark and event minutes grouped by pair.
        exact_minutes: Whether the consumer reads only its required minutes.

    Returns:
        The shared selection for event discovery and loading.
    """
    if not exact_minutes:
        return _FxEventSelection(
            intervals=_event_fx_open_intervals(event_requirements, requirements)
        )
    bounds = _fx_requirement_range(event_requirements)
    if bounds is None:
        pnl_read_fx_window("no_requirements")
        return _FxEventSelection(opens=())
    lower = bounds[0] - _FX_CARRY_WINDOW
    opens = {
        minute - timedelta(minutes=1)
        for pair_minutes in requirements.values()
        for minute in pair_minutes
    }
    return _FxEventSelection(
        opens=tuple(sorted(open_at for open_at in opens if lower <= open_at <= bounds[1]))
    )


async def _discover_event_fx_candidates(
    repo: Repository,
    requirements: Mapping[FxPairKey, set[datetime]],
    as_of: datetime,
    selection: _FxEventSelection,
) -> list[PnlFxRatePlane]:
    """Discover event-phase planes through the selection's interval or exact read.

    Args:
        repo: Repository providing bounded and exact forex-plane discovery.
        requirements: Exact event minutes grouped by pair.
        as_of: Knowledge horizon threading the repository read.
        selection: Candle opens shared with the event load.

    Returns:
        Concrete oriented venue planes with evidence in the selection.
    """
    if selection.opens is None:
        return await _discover_fx_candidates(
            repo, requirements, as_of, open_intervals=selection.intervals
        )
    pairs = sorted(requirements)
    if not pairs or not selection.opens:
        return []
    return await repo.get_pnl_fx_rate_exchanges_at(
        _oriented_fx_pairs(pairs), selection.opens, as_of
    )


async def _load_event_fx_rows(
    repo: Repository,
    requirements: Mapping[FxPairKey, set[datetime]],
    candidate_planes: Mapping[FxPairKey, set[PnlFxRatePlane]],
    as_of: datetime,
    selection: _FxEventSelection,
) -> list[PnlFxRateRow]:
    """Load event-phase rows through the selection's interval or exact read.

    Args:
        repo: Repository providing bounded and exact forex candles.
        requirements: Exact event minutes grouped by pair.
        candidate_planes: Eligible discovered and identity planes by pair.
        as_of: Knowledge horizon threading the repository read.
        selection: Candle opens shared with event discovery.

    Returns:
        Candidate rows in the repository's stable per-minute order.
    """
    if selection.opens is None:
        return await _load_fx_candidate_rows(
            repo, requirements, candidate_planes, as_of, open_intervals=selection.intervals
        )
    planes = {plane for pair in requirements for plane in candidate_planes.get(pair, set())}
    if not planes or not selection.opens:
        return []
    return await repo.get_pnl_fx_rate_candles_at(sorted(planes), selection.opens, as_of)


def _sparse_event_fx_intervals(
    requirements: Mapping[FxPairKey, set[datetime]],
) -> tuple[tuple[datetime, datetime], ...]:
    """Bound sparse event evidence without changing durable shadow input rows.

    Every interval retains the existing twenty-minute carry look-back and its
    closing-bar offset. The global union is deliberately conservative across
    pairs and preserves both mark and event requirements, so a later event read
    still sees conflicts at mark-only minutes without assuming a database
    snapshot. Dense or fragmented requirements keep the original range read, and
    active shadow consumers retain every original candidate-provenance row.

    Args:
        requirements: Exact mark and event conversion minutes grouped by pair.

    Returns:
        At most sixteen disjoint intervals, or an empty tuple for the original read.
    """
    if current_fx_shadow_context() is not None:
        pnl_read_fx_window("shadow_dense")
        return ()
    minutes = sorted({minute for pair_minutes in requirements.values() for minute in pair_minutes})
    intervals = list(islice(_carry_window_intervals(minutes), _FX_SPARSE_EVENT_INTERVAL_LIMIT + 1))
    if len(intervals) > _FX_SPARSE_EVENT_INTERVAL_LIMIT:
        pnl_read_fx_window("interval_limit_dense", intervals)
        return ()
    pnl_read_fx_window("constructed", intervals)
    return tuple(intervals) if len(intervals) > 1 else ()


class _PlaneCoverage(NamedTuple):
    """Requirement minutes one plane serves exactly and by bounded carry.

    ``exact`` always outranks ``carried`` when a plane is chosen, so a venue
    publishing on the minute beats one that only reaches it from earlier.
    ``carry_cost`` totals how far each carried minute had to reach, and breaks
    ties between planes that rescue the same count — otherwise the winner would
    fall through to an alphabetical venue comparison and a mark sixteen minutes
    stale could beat one from two minutes ago.
    """

    exact: set[datetime]
    carried: set[datetime]
    carry_cost: int


def _observed_fx_pairs(rows: Sequence[PnlFxRateRow]) -> frozenset[FxPairKey]:
    """Return unordered currency pairs that have any candidate direct FX evidence."""
    return frozenset(currency_pair_key(row["base"], row["quote"]) for row in rows)


def _plane_observations(
    rows: Sequence[PnlFxRateRow],
) -> dict[PnlFxRatePlane, set[datetime]]:
    """Collect every usable published minute for each plane in the evidence."""
    observed: dict[PnlFxRatePlane, set[datetime]] = {}
    for (base, quote, exchange, minute), close in build_fx_rates(rows).items():
        if is_positive_finite(close):
            observed.setdefault((base, quote, exchange), set()).add(minute)
    return observed


def _carried_minutes_for_plane(
    published: set[datetime],
    required: set[datetime],
    bound: timedelta = _FX_CARRY_WINDOW,
) -> dict[datetime, int]:
    """Return each required minute this plane reaches only by bounded carry.

    A minute already published exactly is excluded, so the two coverage halves
    never double-count the same requirement. One sorted history supports nearest
    predecessor lookups without scanning every publication for each missing minute.

    Args:
        published: Minutes this plane closed a usable bar on.
        required: Conversion minutes the election must serve.
        bound: Oldest publication that may still serve a minute.

    Returns:
        Carried minutes mapped to how many whole minutes each had to reach back.
    """
    if required <= published:
        return {}
    ordered = sorted(published)
    carried: dict[datetime, int] = {}
    for minute in required:
        if minute in published:
            continue
        earliest = minute - bound
        index = bisect_left(ordered, minute)
        if index and ordered[index - 1] >= earliest:
            carried[minute] = int((minute - ordered[index - 1]).total_seconds() // 60)
    return carried


def _covered_fx_minutes_from_observations(
    requirements: Mapping[FxPairKey, set[datetime]],
    observed: Mapping[PnlFxRatePlane, set[datetime]],
    bound: timedelta = _FX_CARRY_WINDOW,
) -> dict[PnlFxRatePlane, _PlaneCoverage]:
    """Collect exact and bounded-carry requirement coverage from observed plane minutes."""
    covered: dict[PnlFxRatePlane, _PlaneCoverage] = {}
    for plane, published in observed.items():
        pair = currency_pair_key(plane[0], plane[1])
        required = requirements.get(pair, set())
        exact = published & required
        distances = _carried_minutes_for_plane(published, required, bound)
        if exact or distances:
            covered[plane] = _PlaneCoverage(
                exact=exact,
                carried=set(distances),
                carry_cost=sum(distances.values()),
            )
    return covered


def _covered_fx_minutes(
    requirements: Mapping[FxPairKey, set[datetime]],
    rows: Sequence[PnlFxRateRow],
    bound: timedelta = _FX_CARRY_WINDOW,
) -> dict[PnlFxRatePlane, _PlaneCoverage]:
    """Collect exact and bounded-carry requirement coverage for each plane.

    Carry coverage is what makes a gapped venue electable at all: a conversion
    minute whose candle is missing leaves every plane at zero exact coverage,
    and without this the pair would be refused instead of carried.
    """
    return _covered_fx_minutes_from_observations(requirements, _plane_observations(rows), bound)


def _plane_rank(
    coverage: _PlaneCoverage | None,
    minutes: set[datetime],
) -> tuple[int, int]:
    """Rank one plane over the requested minutes: exact first, carry second."""
    if coverage is None:
        return (0, 0)
    return len(coverage.exact & minutes), len(coverage.carried & minutes)


def _freshest_carriers(
    finalists: set[PnlFxRatePlane],
    covered: Mapping[PnlFxRatePlane, _PlaneCoverage],
) -> set[PnlFxRatePlane]:
    """Keep the carry-only finalists whose marks reached back the least.

    Applied only where every candidate scored zero exact coverage, so it can
    never demote a plane holding a real mark. Without it the winner falls
    through to an alphabetical venue comparison, which would let a mark near the
    bound beat one from a minute ago purely on the venue's name.

    Args:
        finalists: Planes tied on carried-minute count.
        covered: Coverage record for every candidate plane.

    Returns:
        The subset whose total carry distance is smallest.
    """
    cheapest = min(covered[plane].carry_cost for plane in finalists)
    return {plane for plane in finalists if covered[plane].carry_cost == cheapest}


def _fx_plane_tiebreak(
    plane: PnlFxRatePlane,
    valuation_ccy: str,
    *,
    prefer_walutomat: bool,
) -> tuple[bool, str, bool, PnlFxRatePlane]:
    """Order equally covered planes by venue preference and direct orientation."""
    return (
        prefer_walutomat and plane[2] != "walutomat",
        plane[2],
        plane[1] != valuation_ccy,
        plane,
    )


def _pointwise_fx_venues(
    requirements: Mapping[FxPairKey, set[datetime]],
    rates: FxRateMap,
    valuation_ccy: str,
) -> dict[datetime, dict[FxPairKey, PnlFxRatePlane]]:
    """Elect from usable exact closes at each consumed minute in one pass."""
    resolved: dict[datetime, dict[FxPairKey, PnlFxRatePlane]] = {}
    for (base, quote, exchange, minute), close in rates.items():
        pair = currency_pair_key(base, quote)
        required = requirements.get(pair)
        if required is None or minute not in required or not is_positive_finite(close):
            continue
        plane = (base, quote, exchange)
        at_minute = resolved.setdefault(minute, {})
        previous = at_minute.get(pair)
        prefer_walutomat = "PLN" in pair
        if previous is None or _fx_plane_tiebreak(
            plane, valuation_ccy, prefer_walutomat=prefer_walutomat
        ) < _fx_plane_tiebreak(previous, valuation_ccy, prefer_walutomat=prefer_walutomat):
            at_minute[pair] = plane
    return resolved


def _basket_observed_fx_planes(
    rates: FxRateMap,
) -> dict[FxPairKey, dict[datetime, PnlFxRatePlane]]:
    """Index forex identities loaded for the basket's requested pairs."""
    observed: dict[FxPairKey, dict[datetime, PnlFxRatePlane]] = {}
    for base, quote, exchange, minute in rates:
        pair = currency_pair_key(base, quote)
        plane = (base, quote, exchange)
        pair_planes = observed.setdefault(pair, {})
        previous = pair_planes.get(minute)
        prefer_walutomat = "PLN" in pair
        if previous is None or _fx_plane_tiebreak(
            plane, "USD", prefer_walutomat=prefer_walutomat
        ) < _fx_plane_tiebreak(previous, "USD", prefer_walutomat=prefer_walutomat):
            pair_planes[minute] = plane
    return observed


def _pointwise_basket_fx_venues(
    requirements: Mapping[FxPairKey, set[datetime]], rates: FxRateMap
) -> dict[datetime, dict[FxPairKey, PnlFxRatePlane]]:
    """Keep known forex legs on the fiat path without carrying their rates.

    An exact or recent earlier fiat candle can establish that a currency has a
    forex plane. When all exact rates are missing or unusable, pin only that
    observed identity. The basket's exact lookup still refuses the conversion.
    A future row and the physical chunk's bounds never classify this minute.
    """
    resolved = _pointwise_fx_venues(requirements, rates, "USD")
    for pair, observed in _basket_observed_fx_planes(rates).items():
        observed_minutes = sorted(observed)
        for minute in requirements[pair]:
            if pair in resolved.get(minute, {}):
                continue
            index = bisect_right(observed_minutes, minute)
            if index and observed_minutes[index - 1] > minute - _FX_CARRY_WINDOW:
                resolved.setdefault(minute, {})[pair] = observed[observed_minutes[index - 1]]
    return resolved


def _preferred_fx_plane(
    pair: FxPairKey,
    minutes: set[datetime],
    planes: set[PnlFxRatePlane],
    covered: Mapping[PnlFxRatePlane, _PlaneCoverage],
    valuation_ccy: str,
) -> PnlFxRatePlane | None:
    """Select the coverage, venue, and orientation winner among eligible planes.

    The caller applies the complete-event restriction before this ranking.
    Carry is consulted only when no eligible candidate has any exact mark.
    Otherwise scoring stays exact-count alone. Letting carry count as a tie-break
    among planes that do have exact marks would re-elect settled elections — a
    plane whose sole exact mark sits at the end of the window plus one stale
    mark before it would outscore a rival with a fresh mark mid-window, and
    displace it across venue and orientation. Carry ranking therefore serves only
    the fallback where every eligible candidate scores zero exact coverage.
    """
    if not planes:
        return None
    coverage_by_plane = {plane: _plane_rank(covered.get(plane), minutes) for plane in planes}
    best_exact = max(exact for exact, _ in coverage_by_plane.values())
    scored = {
        plane: exact if best_exact else carried
        for plane, (exact, carried) in coverage_by_plane.items()
    }
    best_coverage = max(scored.values())
    if best_coverage == 0:
        return None
    finalists = {plane for plane, coverage in scored.items() if coverage == best_coverage}
    if not best_exact:
        finalists = _freshest_carriers(finalists, covered)
    prefer_walutomat = best_exact == len(minutes) and "PLN" in pair
    return min(
        finalists,
        key=lambda plane: _fx_plane_tiebreak(
            plane, valuation_ccy, prefer_walutomat=prefer_walutomat
        ),
    )


def _event_complete_fx_planes(
    planes: set[PnlFxRatePlane],
    event_minutes: set[datetime],
    covered: Mapping[PnlFxRatePlane, _PlaneCoverage],
) -> set[PnlFxRatePlane]:
    """Restrict candidates to exact event-complete planes when one exists.

    Carry evidence cannot prove an event minute. Each orientation must prove
    the entire event subset itself, using conflict-checked exact coverage.
    Empty event sets and pairs without a complete plane retain all candidates.
    """
    if not event_minutes:
        return planes
    complete = {
        plane for plane in planes if plane in covered and event_minutes <= covered[plane].exact
    }
    return complete or planes


def _resolve_fx_planes_from_observations(
    requirements: Mapping[FxPairKey, set[datetime]],
    candidate_planes: Mapping[FxPairKey, set[PnlFxRatePlane]],
    observed: Mapping[PnlFxRatePlane, set[datetime]],
    valuation_ccy: str,
    event_requirements: Mapping[FxPairKey, set[datetime]],
) -> dict[FxPairKey, PnlFxRatePlane]:
    """Resolve one oriented shared plane per pair from precomputed plane observations."""
    covered = _covered_fx_minutes_from_observations(requirements, observed)
    resolved: dict[FxPairKey, PnlFxRatePlane] = {}
    for pair, minutes in requirements.items():
        planes = _event_complete_fx_planes(
            candidate_planes.get(pair, set()),
            event_requirements.get(pair, set()),
            covered,
        )
        selected = _preferred_fx_plane(
            pair,
            minutes,
            planes,
            covered,
            valuation_ccy,
        )
        if selected is not None:
            resolved[pair] = selected
        _observe_shared_fx_election(
            pair,
            candidate_planes.get(pair, set()),
            covered,
            event_requirements.get(pair, set()),
            selected,
        )
    return resolved


def _resolve_fx_planes(
    requirements: Mapping[FxPairKey, set[datetime]],
    candidate_planes: Mapping[FxPairKey, set[PnlFxRatePlane]],
    rows: Sequence[PnlFxRateRow],
    valuation_ccy: str,
    event_requirements: Mapping[FxPairKey, set[datetime]],
) -> dict[FxPairKey, PnlFxRatePlane]:
    """Resolve one oriented plane per pair for general conversion consumers.

    If any eligible oriented series proves every general-consumer event minute
    exactly, only those series compete. Within that subset, or the original
    candidates when none is event-complete, the most exact combined minutes win.
    Identity-only requirements have already been excluded so they cannot steer
    a peer's plane. When several complete planes cover a PLN pair, Walutomat is
    preferred. Other ties preserve lexical venue order, then prefer the
    source-to-valuation orientation. Duplicate conflicts on a full plane-minute
    identity do not count as coverage, and zero usable coverage never wins.

    Args:
        requirements: Exact mark and event minutes for general consumers.
        candidate_planes: Eligible discovered or forced planes by pair.
        rows: Candidate candle rows from both bounded reads.
        valuation_ccy: Target currency defining the preferred conversion direction.
        event_requirements: General-consumer flow minutes requiring exact evidence.

    Returns:
        One selected oriented plane for each resolvable unordered pair.
    """
    return _resolve_fx_planes_from_observations(
        requirements,
        candidate_planes,
        _plane_observations(rows),
        valuation_ccy,
        event_requirements,
    )


def _observe_shared_fx_election(
    pair: FxPairKey,
    planes: set[PnlFxRatePlane],
    covered: Mapping[PnlFxRatePlane, _PlaneCoverage],
    events: set[datetime],
    selected: PnlFxRatePlane | None,
) -> None:
    """Observe existing exact coverage without letting diagnostic construction fail work.

    Args:
        pair: Existing unordered conversion pair.
        planes: All eligible candidates before the event-complete restriction.
        covered: Already computed combined exact and carry coverage.
        events: Distinct general-consumer event minutes.
        selected: Unchanged election result.
    """
    if not pnl_fx_diagnostics_active():
        return
    try:
        record_pnl_fx_election(
            pair,
            events,
            {plane: covered[plane].exact if plane in covered else set() for plane in planes},
            selected,
        )
    except Exception:
        return


def _observe_identity_fx_elections(
    events: Mapping[str, _FxMinuteRequirements],
    identities: Mapping[str, PnlFxRatePlane],
    observed: Mapping[PnlFxRatePlane, set[datetime]],
    resolved: Mapping[str, PnlFxRatePlane],
) -> None:
    """Report canonical per-instrument elections from their existing published minutes.

    Args:
        events: Existing distinct event requirements grouped by consumer.
        identities: Canonical plane claims already used for selection.
        observed: Already folded usable exact plane minutes.
        resolved: Unchanged canonical selection results.
    """
    if not pnl_fx_diagnostics_active():
        return
    try:
        for instrument, plane in identities.items():
            pair = currency_pair_key(plane[0], plane[1])
            record_pnl_fx_election(
                pair,
                events.get(instrument, {}).get(pair, set()),
                {plane: observed.get(plane, set())},
                resolved.get(instrument),
                instrument,
            )
    except Exception:
        return


def _resolve_identity_fx_planes_from_observations(
    requirements: Mapping[str, _FxMinuteRequirements],
    identity_planes: Mapping[str, PnlFxRatePlane],
    observed: Mapping[PnlFxRatePlane, set[datetime]],
    event_requirements: Mapping[str, _FxMinuteRequirements] | None = None,
) -> _FxIdentityPlanes:
    """Pin instrument-owned planes using precomputed usable plane observations."""
    resolved: _FxIdentityPlanes = {}
    for instrument_public_id, plane in identity_planes.items():
        pair = currency_pair_key(plane[0], plane[1])
        minutes = requirements.get(instrument_public_id, {}).get(pair, set())
        published = observed.get(plane, set())
        if published & minutes or _carried_minutes_for_plane(published, minutes):
            resolved[instrument_public_id] = plane
    _observe_identity_fx_elections(event_requirements or {}, identity_planes, observed, resolved)
    return resolved


def _resolve_identity_fx_planes(
    requirements: Mapping[str, _FxMinuteRequirements],
    identity_planes: Mapping[str, PnlFxRatePlane],
    rows: Sequence[PnlFxRateRow],
    event_requirements: Mapping[str, _FxMinuteRequirements] | None = None,
) -> _FxIdentityPlanes:
    """Pin instrument-owned planes only after they prove usable coverage.

    Partial positive coverage pins the canonical plane for the instrument's
    whole request so a rival cannot fill later gaps. Coverage counts a minute
    the plane published exactly, or one it reaches by bounded carry from its own
    earlier mark — the canonical plane is the only candidate here, so admitting
    carry can never let a rival or a reverse orientation win, it only decides
    whether this instrument is provable at all. A plane with neither still does
    not pin or enter provenance, and the unresolved identity claim keeps that
    instrument from borrowing the shared plane.

    Args:
        requirements: Exact conversion minutes grouped by consuming instrument.
        identity_planes: Canonical source-plane claims keyed by instrument.
        rows: Candidate candle rows from both bounded reads.
        event_requirements: Event minutes observed without changing identity resolution.

    Returns:
        Canonical planes with nonzero usable coverage keyed by instrument.
    """
    return _resolve_identity_fx_planes_from_observations(
        requirements,
        identity_planes,
        _plane_observations(rows),
        event_requirements,
    )


def _fx_planes_by_instrument(
    requirements: Mapping[str, _FxMinuteRequirements],
    shared_planes: Mapping[FxPairKey, PnlFxRatePlane],
    identity_planes: Mapping[str, PnlFxRatePlane],
    resolved_identity_planes: Mapping[str, PnlFxRatePlane],
) -> _FxPlanesByInstrument:
    """Choose one plane per instrument-pair without cross-consumer borrowing.

    Args:
        requirements: Exact conversion minutes grouped by consuming instrument.
        shared_planes: Coverage-ranked planes for general consumers.
        identity_planes: Canonical source-plane claims keyed by instrument.
        resolved_identity_planes: Identity planes with nonzero usable coverage.

    Returns:
        Selected planes for every instrument and required pair.
    """
    selected: _FxPlanesByInstrument = {}
    for instrument_public_id, instrument_requirements in requirements.items():
        identity_plane = identity_planes.get(instrument_public_id)
        identity_pair = (
            None
            if identity_plane is None
            else currency_pair_key(identity_plane[0], identity_plane[1])
        )
        instrument_planes: dict[FxPairKey, PnlFxRatePlane] = {}
        for pair in instrument_requirements:
            if pair == identity_pair:
                resolved_identity = resolved_identity_planes.get(instrument_public_id)
                if resolved_identity is not None:
                    instrument_planes[pair] = resolved_identity
                continue
            shared_plane = shared_planes.get(pair)
            if shared_plane is not None:
                instrument_planes[pair] = shared_plane
        selected[instrument_public_id] = instrument_planes
    return selected


@dataclass(frozen=True, slots=True)
class _FxRequest:
    """One request's FX consumers, separated by how each minute may vote.

    ``carried_mark_requirements`` widens which minutes are read and which
    consumers receive a plane, yet never votes for a plane on a pair that has an
    exact-consuming minute. Without that separation a carried minute could move
    the election and change the value of a minute that has exact evidence.

    ``ballot_minutes`` restricts the marks that vote in a coarse series to those
    that every granularity of the same window reads. Events always vote. Without it
    the granularity could elect another venue and change a booked fee.
    """

    mark_requirements: Mapping[str, _FxMinuteRequirements]
    event_requirements: Mapping[str, _FxMinuteRequirements]
    identity_planes: Mapping[str, PnlFxRatePlane]
    as_of: datetime
    valuation_ccy: str
    carried_mark_requirements: Mapping[str, _FxMinuteRequirements] = field(default_factory=dict)
    coarse_minutes: tuple[datetime, ...] | None = None
    ballot_minutes: frozenset[datetime] | None = None


@dataclass(frozen=True, slots=True)
class _FxElection:
    """Elected planes plus the evidence a carried read extends."""

    rates: FxRateMap
    planes_by_instrument: _FxPlanesByInstrument
    used_planes: set[tuple[FxPairKey, PnlFxRatePlane]]
    rows: list[PnlFxRateRow]
    candidate_planes: dict[FxPairKey, set[PnlFxRatePlane]]
    requirements: _FxInstrumentRequirements


@dataclass(frozen=True, slots=True)
class _SeriesFxEvidence:
    """Rate book and plane pins one series read converts through."""

    book: FxCarryBook
    planes_by_instrument: _FxPlanesByInstrument
    used_planes: set[tuple[FxPairKey, PnlFxRatePlane]]
    planes_by_instrument_minute: _FxPlanesByInstrumentMinute | None = None
    coverage_by_plane: Mapping[PnlFxRatePlane, set[datetime]] = field(default_factory=dict)
    observed_direct_pairs: frozenset[FxPairKey] = frozenset()

    def venues_at(self, instrument_public_id: str, minute: datetime) -> FxVenueMap:
        """Return the pins applying to an event at its own conversion minute."""
        return _fx_venues_at(
            self.planes_by_instrument,
            self.planes_by_instrument_minute,
            instrument_public_id,
            minute,
        )

    def has_usable_rate(self, plane: PnlFxRatePlane, minute: datetime) -> bool:
        """Return whether ``plane`` carries a positive finite exact close at ``minute``."""
        return is_positive_finite(self.book.exact.get((*plane, minute)))


@dataclass(frozen=True, slots=True)
class _FxMinuteSets:
    """One request's FX minutes, viewed for the different jobs they do.

    Attributes:
        exact: Minutes consumed by an exact mark or an event, by instrument and pair.
        consumers: Who must receive a plane, which also includes carried marks.
        voters: Minutes that decide between planes; a carried mark votes only on
            a pair nobody consumes exactly, and a coarse series only with minutes
            that every granularity shares.
        mark_reads: Mark minutes per pair that bound discovery and candle loading.
    """

    exact: _FxInstrumentRequirements
    consumers: _FxInstrumentRequirements
    voters: _FxInstrumentRequirements
    mark_reads: _FxMinuteRequirements


def _fx_minute_sets(request: _FxRequest) -> _FxMinuteSets:
    """Derive every view of a request's FX minutes that an election needs."""
    carried = request.carried_mark_requirements
    exact = _merge_instrument_fx_minutes(request.mark_requirements, request.event_requirements)
    return _FxMinuteSets(
        exact=exact,
        consumers=_merge_instrument_fx_minutes(exact, carried),
        voters=_ballot_fx_minutes(request, _election_fx_minutes(exact, carried)),
        mark_reads=_collapse_fx_minutes(
            _merge_instrument_fx_minutes(request.mark_requirements, carried)
        ),
    )


def _election_fx_minutes(
    exact: Mapping[str, _FxMinuteRequirements],
    carried: Mapping[str, _FxMinuteRequirements],
) -> _FxInstrumentRequirements:
    """Let carried minutes vote only on pairs that have no exact-consuming minute.

    Args:
        exact: Minutes with exact-mark or event consumers, by instrument and pair.
        carried: Minutes that only carried marks consume.

    Returns:
        Voting minutes by instrument and pair.
    """
    exact_pairs = {pair for requirements in exact.values() for pair in requirements}
    voting: _FxInstrumentRequirements = {
        instrument_public_id: {pair: set(minutes) for pair, minutes in requirements.items()}
        for instrument_public_id, requirements in exact.items()
    }
    for instrument_public_id, requirements in carried.items():
        for pair, minutes in requirements.items():
            if pair not in exact_pairs:
                voting.setdefault(instrument_public_id, {}).setdefault(pair, set()).update(minutes)
    return voting


def _within_ballot(
    requirements: Mapping[str, _FxMinuteRequirements], ballot: frozenset[datetime]
) -> _FxInstrumentRequirements:
    """Keep the required minutes inside the ballot, dropping pairs without any."""
    kept: _FxInstrumentRequirements = {}
    for instrument_public_id, pairs in requirements.items():
        for pair, minutes in pairs.items():
            shared = ballot.intersection(minutes)
            if shared:
                kept.setdefault(instrument_public_id, {})[pair] = set(shared)
    return kept


def _ballot_fx_minutes(
    request: _FxRequest, voters: _FxInstrumentRequirements
) -> _FxInstrumentRequirements:
    """Let a coarse series vote only with minutes that every granularity reads.

    A pair without such a minute has no event and no daily point, so no other
    granularity shares a value with it, and all its own minutes vote.

    Args:
        request: Consumers and the shared minutes, ``None`` for a dense series.
        voters: Voting minutes when every published minute counts.

    Returns:
        Voting minutes by instrument and pair.
    """
    ballot = request.ballot_minutes
    if ballot is None:
        return voters
    shared = _election_fx_minutes(
        _merge_instrument_fx_minutes(
            _within_ballot(request.mark_requirements, ballot), request.event_requirements
        ),
        _within_ballot(request.carried_mark_requirements, ballot),
    )
    decided = {pair for pairs in shared.values() for pair in pairs}
    remaining = {
        instrument_public_id: {
            pair: minutes for pair, minutes in pairs.items() if pair not in decided
        }
        for instrument_public_id, pairs in voters.items()
    }
    return _merge_instrument_fx_minutes(shared, remaining)


@pnl_read_stage("fx")
async def _load_request_fx_rates(
    repo: Repository,
    mark_requirements: Mapping[str, _FxMinuteRequirements],
    event_requirements: Mapping[str, _FxMinuteRequirements],
    identity_planes: Mapping[str, PnlFxRatePlane],
    as_of: datetime,
    valuation_ccy: str,
) -> tuple[
    FxRateMap,
    _FxPlanesByInstrument,
    set[tuple[FxPairKey, PnlFxRatePlane]],
]:
    """Load shared and instrument-owned oriented FX planes for one request.

    Mark and event reads retain their own bounded ranges, so an old opening fill
    never widens the chart-window read. Candidate evidence from both is combined
    before shared and per-instrument resolution, then every unused orientation
    and venue is discarded. Each instrument uses one plane per pair for its
    marks, execution prices, fees, and accruals at every minute.
    Wholly owned requirements read their canonical planes directly. Any general
    consumer retains both discovery calls and their complete phase pairs.
    Non-shadow event discovery and loading share one conservative interval
    union over every causal mark and event minute, inside the unchanged event
    bounds. A plane absent from this evidence and the unchanged mark window
    has zero usable coverage and cannot be elected. Shadow mode retains full
    discovery and row provenance; dense requirements retain the original range.

    Args:
        repo: Repository providing bounded FX plane and candle reads.
        mark_requirements: Mark conversion minutes grouped by instrument.
        event_requirements: Fill and accrual minutes grouped by instrument.
        identity_planes: Canonical held-symbol planes keyed by instrument.
        as_of: Knowledge horizon threading repository reads.
        valuation_ccy: Target currency defining conversion-direction tie-breaks.

    Returns:
        Plane-filtered rates, per-instrument selections, and distinct used planes.
    """
    election = await _elect_fx_planes(
        repo,
        _FxRequest(
            mark_requirements=mark_requirements,
            event_requirements=event_requirements,
            identity_planes=identity_planes,
            as_of=as_of,
            valuation_ccy=valuation_ccy,
        ),
    )
    return election.rates, election.planes_by_instrument, election.used_planes


async def _read_fx_candidate_evidence(
    repo: Repository,
    request: _FxRequest,
    minute_sets: _FxMinuteSets,
    *,
    has_general_consumers: bool,
    exact_event_minutes: bool,
) -> tuple[list[PnlFxRateRow], dict[FxPairKey, set[PnlFxRatePlane]]]:
    """Load the same bounded mark and event evidence for either election policy.

    Both phases always run. ``exact_event_minutes`` is set only by the pointwise
    series consumer, which reads rows at its required minutes alone; its event
    phase then selects those exact minutes inside the unchanged event bounds
    instead of every minute the bounds span. Every other caller keeps the
    original interval or dense event read.

    Args:
        repo: Repository providing bounded FX plane and candle reads.
        request: Consumers and knowledge horizon of this read.
        minute_sets: The request's mark and event minute views.
        has_general_consumers: Whether shared planes must be discovered.
        exact_event_minutes: Whether the event phase reads exact minutes only.

    Returns:
        Mark rows followed by event rows, and candidate planes by pair.
    """
    identity_planes = request.identity_planes
    as_of = request.as_of
    mark_pair_requirements = minute_sets.mark_reads
    event_pair_requirements = _collapse_fx_minutes(request.event_requirements)
    requirements = _merge_fx_minutes(mark_pair_requirements, event_pair_requirements)
    if not requirements:
        return [], {}
    event_selection = _event_fx_selection(
        event_pair_requirements, requirements, exact_minutes=exact_event_minutes
    )
    mark_candidates: list[PnlFxRatePlane] = []
    event_candidates: list[PnlFxRatePlane] = []
    if has_general_consumers:
        with pnl_read_phase("fx_discovery_mark"):
            mark_candidates = await _discover_fx_candidates(
                repo,
                mark_pair_requirements,
                as_of,
            )
        pnl_read_count("fx_mark_candidate_planes", mark_candidates)
        with pnl_read_phase("fx_discovery_event"):
            event_candidates = await _discover_event_fx_candidates(
                repo,
                event_pair_requirements,
                as_of,
                event_selection,
            )
        pnl_read_count("fx_event_candidate_planes", event_candidates)
    candidate_planes = _candidate_planes(
        [*mark_candidates, *event_candidates],
        identity_planes,
    )
    with pnl_read_phase("fx_load_mark"):
        mark_rows = await _load_mark_fx_rows(
            repo,
            request,
            mark_pair_requirements,
            candidate_planes,
        )
    pnl_read_count("fx_mark_rows", mark_rows)
    with pnl_read_phase("fx_load_event"):
        event_rows = await _load_event_fx_rows(
            repo,
            event_pair_requirements,
            candidate_planes,
            as_of,
            event_selection,
        )
    pnl_read_count("fx_event_rows", event_rows)
    rows = [*mark_rows, *event_rows]
    return rows, candidate_planes


async def _elect_fx_planes(repo: Repository, request: _FxRequest) -> _FxElection:
    """Run plane discovery, loading and election for one request.

    Args:
        repo: Repository providing bounded FX plane and candle reads.
        request: Consumers and knowledge horizon of this read.

    Returns:
        Exact rates, per-instrument selections and the evidence behind them.
    """
    event_requirements = request.event_requirements
    identity_planes = request.identity_planes
    as_of = request.as_of
    valuation_ccy = request.valuation_ccy
    minute_sets = _fx_minute_sets(request)
    instrument_requirements = minute_sets.exact
    consumer_requirements = minute_sets.consumers
    if not consumer_requirements:
        return _FxElection({}, {}, set(), [], {}, {})
    general_requirements = _general_fx_minutes(minute_sets.voters, identity_planes)
    general_event_requirements = _general_fx_minutes(event_requirements, identity_planes)
    rows, candidate_planes = await _read_fx_candidate_evidence(
        repo,
        request,
        minute_sets,
        has_general_consumers=bool(general_requirements),
        exact_event_minutes=False,
    )
    with pnl_read_phase("fx_election"):
        shared_planes = _resolve_fx_planes(
            general_requirements,
            candidate_planes,
            rows,
            valuation_ccy,
            general_event_requirements,
        )
        resolved_identity_planes = _resolve_identity_fx_planes(
            consumer_requirements,
            identity_planes,
            rows,
            event_requirements,
        )
    planes_by_instrument = _fx_planes_by_instrument(
        consumer_requirements,
        shared_planes,
        identity_planes,
        resolved_identity_planes,
    )
    used_planes = {
        (pair, plane)
        for instrument_planes in planes_by_instrument.values()
        for pair, plane in instrument_planes.items()
    }
    selected_planes = {plane for _, plane in used_planes}
    selected_rows = [
        row for row in rows if (row["base"], row["quote"], row["exchange"]) in selected_planes
    ]
    pnl_read_count("fx_selected_rows", selected_rows)
    with pnl_read_phase("fx_fold_final"):
        rates = build_fx_rates(selected_rows)
    shadow_context = current_fx_shadow_context()
    if shadow_context is not None:
        shadow_context.collect(
            lambda: [
                *(
                    FxShadowEvaluation(
                        scope_kind="shared_pair",
                        consumer_instrument_public_id=None,
                        pair=pair,
                        target_currency=valuation_ccy,
                        required_minutes=frozenset(minutes),
                        event_minutes=frozenset(general_event_requirements.get(pair, set())),
                        candidate_planes=frozenset(candidate_planes.get(pair, set())),
                        selected_plane=shared_planes.get(pair),
                        requested_knowledge_at=as_of,
                        rows=tuple(rows),
                        authoritative_rates=rates,
                    )
                    for pair, minutes in sorted(general_requirements.items())
                ),
                *(
                    FxShadowEvaluation(
                        scope_kind="instrument_owned",
                        consumer_instrument_public_id=instrument_public_id,
                        pair=pair,
                        target_currency=valuation_ccy,
                        required_minutes=frozenset(minutes),
                        candidate_planes=frozenset({identity_plane}),
                        selected_plane=resolved_identity_planes.get(instrument_public_id),
                        requested_knowledge_at=as_of,
                        rows=tuple(rows),
                        authoritative_rates=rates,
                    )
                    for instrument_public_id, instrument_minutes in sorted(
                        instrument_requirements.items()
                    )
                    if (identity_plane := identity_planes.get(instrument_public_id)) is not None
                    for pair, minutes in sorted(instrument_minutes.items())
                    if pair == currency_pair_key(identity_plane[0], identity_plane[1])
                ),
            ]
        )
    return _FxElection(
        rates=rates,
        planes_by_instrument=planes_by_instrument,
        used_planes=used_planes,
        rows=rows,
        candidate_planes=candidate_planes,
        requirements=consumer_requirements,
    )


@dataclass(slots=True)
class _UnpinnedFxGroup:
    """Consumers of one pair that the exact election could not give a plane."""

    minutes: set[datetime] = field(default_factory=set)
    instruments: set[str] = field(default_factory=set)


type _FxGroupKey = tuple[str | None, FxPairKey]
"""Owning instrument of an identity plane, or ``None`` for a shared pair."""


def _unpinned_fx_groups(
    election: _FxElection,
    identity_planes: Mapping[str, PnlFxRatePlane],
) -> dict[_FxGroupKey, _UnpinnedFxGroup]:
    """Group consumers left without a plane by who may pin it for them."""
    groups: dict[_FxGroupKey, _UnpinnedFxGroup] = {}
    for instrument_public_id, requirements in election.requirements.items():
        owned = identity_planes.get(instrument_public_id)
        owned_pair = None if owned is None else currency_pair_key(owned[0], owned[1])
        for pair, minutes in requirements.items():
            if pair in election.planes_by_instrument.get(instrument_public_id, {}):
                continue
            owner = instrument_public_id if pair == owned_pair else None
            group = groups.setdefault((owner, pair), _UnpinnedFxGroup())
            group.minutes.update(minutes)
            group.instruments.add(instrument_public_id)
    return groups


def _fx_group_candidates(
    key: _FxGroupKey,
    election: _FxElection,
    identity_planes: Mapping[str, PnlFxRatePlane],
) -> set[PnlFxRatePlane]:
    """Return the planes a group may pin, keeping identity claims exclusive."""
    owner, pair = key
    if owner is not None:
        return {identity_planes[owner]}
    return set(election.candidate_planes.get(pair, set()))


@dataclass(slots=True)
class _FxCarryBudget:
    """Searches one request may spend behind FX gaps, across every phase."""

    searched: list[datetime] = field(default_factory=list)
    warned: bool = False

    def spend(self, anchor: datetime) -> bool:
        """Claim one search, or report once that the request has run out.

        Args:
            anchor: First minute of the gap about to be searched.

        Returns:
            ``True`` when the search may run.
        """
        if len(self.searched) < CARRY_ANCHOR_LIMIT:
            self.searched.append(anchor)
            return True
        if not self.warned:
            self.warned = True
            logger.warning(
                "P&L FX carry gaps exceed the read budget: searched={}", CARRY_ANCHOR_LIMIT
            )
        return False


async def _load_fx_predecessors(
    repo: Repository,
    planes_by_anchor: Mapping[datetime, set[PnlFxRatePlane]],
    as_of: datetime,
) -> list[PnlFxRateRow]:
    """Search behind each gap with widening windows until every plane is served.

    Reuses the unchanged bounded candle read, so ownership, denomination and
    knowledge-horizon proof are identical to an in-window row. A plane stops being
    searched at the first window holding a usable close.

    Args:
        repo: Repository providing bounded FX candle reads.
        planes_by_anchor: Planes to search behind each gap's first minute.
        as_of: Knowledge horizon threading the read.

    Returns:
        Every row seen, including conflicting duplicates needed for proof.
    """
    rows: list[PnlFxRateRow] = []
    for anchor, planes in sorted(planes_by_anchor.items()):
        pending = set(planes)
        for lower, upper in read_windows(anchor, FX_CARRY_READ_STEPS):
            found = await repo.get_pnl_fx_rate_candles(sorted(pending), lower, upper, as_of)
            rows.extend(found)
            pending.difference_update(_plane_observations(found))
            if not pending:
                break
    return rows


async def _first_carry_evidence(
    repo: Repository,
    minutes: set[datetime],
    candidates: set[PnlFxRatePlane],
    as_of: datetime,
    budget: _FxCarryBudget,
) -> list[PnlFxRateRow]:
    """Search behind each run of minutes until a candidate shows a usable close.

    An empty search behind the earliest minute says nothing about a later one,
    which may have a rate inside its own bound.

    Args:
        repo: Repository providing bounded FX candle reads.
        minutes: Minutes the unpinned consumers must value.
        candidates: Planes those consumers may pin.
        as_of: Knowledge horizon threading the read.
        budget: Searches this request may still spend.

    Returns:
        Every row seen until the first usable close.
    """
    rows: list[PnlFxRateRow] = []
    for anchor in fx_gap_anchors(minutes, [], set()):
        if not budget.spend(anchor):
            break
        found = await _load_fx_predecessors(repo, {anchor: candidates}, as_of)
        rows.extend(found)
        if _plane_observations(found):
            break
    return rows


def _fx_group_ballots(
    pair: FxPairKey, group: _UnpinnedFxGroup, request: _FxRequest
) -> list[set[datetime]]:
    """Return the minute sets that may pin a group, the preferred one first.

    A coarse series asks the events and shared points first, so that every
    granularity pins the same plane.
    """
    if request.ballot_minutes is None:
        return [group.minutes]
    events = _collapse_fx_minutes(request.event_requirements).get(pair, set())
    shared = group.minutes & (request.ballot_minutes | events)
    return [shared, group.minutes] if shared else [group.minutes]


async def _discover_carry_only_planes(
    repo: Repository, election: _FxElection, request: _FxRequest
) -> None:
    """Find candidate planes for pairs ordinary discovery saw nothing of.

    Ordinary discovery looks only near the required minutes, so a pair with one
    rate per day is discovered again over the whole carry bound. A coarse series
    does so for every pair without a plane: which planes ordinary discovery sees
    depends on the published minutes, and thereby on the granularity.

    Args:
        repo: Repository providing bounded forex-plane discovery.
        election: Exact election, whose candidate map gains the planes found.
        request: Consumers and knowledge horizon of this read.
    """
    undiscovered = {
        key[1]: _fx_group_ballots(key[1], group, request)[0]
        for key, group in _unpinned_fx_groups(election, request.identity_planes).items()
        if key[0] is None
        and (request.ballot_minutes is not None or not election.candidate_planes.get(key[1]))
    }
    discovered = await _discover_fx_candidates(
        repo, undiscovered, request.as_of, lookback=FX_CARRY_BOUND
    )
    for pair, planes in _candidate_planes(discovered, {}).items():
        election.candidate_planes.setdefault(pair, set()).update(planes)


def _first_covered_fx_plane(
    pair: FxPairKey,
    ballots: Sequence[set[datetime]],
    candidates: set[PnlFxRatePlane],
    evidence: Sequence[PnlFxRateRow],
    valuation_ccy: str,
) -> PnlFxRatePlane | None:
    """Return the winner of the first ballot that any candidate can serve."""
    for minutes in ballots:
        covered = _covered_fx_minutes({pair: minutes}, evidence, FX_CARRY_BOUND)
        selected = _preferred_fx_plane(pair, minutes, candidates, covered, valuation_ccy)
        if selected is not None:
            return selected
    return None


async def _pin_carry_only_planes(
    repo: Repository,
    election: _FxElection,
    request: _FxRequest,
    budget: _FxCarryBudget,
) -> list[PnlFxRateRow]:
    """Pin pairs the exact election left empty, using the full FX carry bound.

    Only a pair with no usable evidence near any required minute reaches here, so
    this can never displace a plane elected on exact evidence.

    Args:
        repo: Repository providing bounded FX candle reads.
        election: Exact election, whose plane maps gain the new pins.
        request: Consumers and knowledge horizon of this read.
        budget: Searches this request may still spend.

    Returns:
        Rows read to reach the pins.
    """
    groups = _unpinned_fx_groups(election, request.identity_planes)
    ordered = sorted(groups.items(), key=lambda item: (item[0][0] or "", item[0][1]))
    rows: list[PnlFxRateRow] = []
    for key, group in ordered:
        candidates = _fx_group_candidates(key, election, request.identity_planes)
        if candidates:
            rows.extend(
                await _first_carry_evidence(repo, group.minutes, candidates, request.as_of, budget)
            )
    evidence = [*election.rows, *rows]
    for key, group in ordered:
        _, pair = key
        selected = _first_covered_fx_plane(
            pair,
            _fx_group_ballots(pair, group, request),
            _fx_group_candidates(key, election, request.identity_planes),
            evidence,
            request.valuation_ccy,
        )
        if selected is None:
            continue
        election.used_planes.add((pair, selected))
        for instrument_public_id in group.instruments:
            election.planes_by_instrument.setdefault(instrument_public_id, {})[pair] = selected
    return rows


def _fx_plane_requirements(election: _FxElection) -> dict[PnlFxRatePlane, set[datetime]]:
    """Collect the minutes each pinned plane must value across its consumers."""
    needed: dict[PnlFxRatePlane, set[datetime]] = {}
    for instrument_public_id, requirements in election.requirements.items():
        planes = election.planes_by_instrument.get(instrument_public_id, {})
        for pair, minutes in requirements.items():
            plane = planes.get(pair)
            if plane is not None:
                needed.setdefault(plane, set()).update(minutes)
    return needed


def _published_fx_index(
    rows: Sequence[PnlFxRateRow],
) -> tuple[dict[PnlFxRatePlane, list[datetime]], dict[PnlFxRatePlane, set[datetime]]]:
    """Split loaded closes into usable publications and contradictory minutes."""
    published: dict[PnlFxRatePlane, list[datetime]] = {}
    blocked: dict[PnlFxRatePlane, set[datetime]] = {}
    for (base, quote, exchange, minute), close in build_fx_rates(rows).items():
        if is_positive_finite(close):
            published.setdefault((base, quote, exchange), []).append(minute)
        else:
            blocked.setdefault((base, quote, exchange), set()).add(minute)
    return {plane: sorted(minutes) for plane, minutes in published.items()}, blocked


async def _load_gap_predecessors(
    repo: Repository,
    needed: Mapping[PnlFxRatePlane, set[datetime]],
    rows: Sequence[PnlFxRateRow],
    as_of: datetime,
    budget: _FxCarryBudget,
) -> list[PnlFxRateRow]:
    """Search behind the gaps loaded evidence cannot serve, oldest gap first.

    Gaps are visited in time order because a found close usually serves the next
    gap too, and because a missing old flow rate latches its instrument for every
    later point while a missing recent mark rate withholds only its own minute.

    Args:
        repo: Repository providing bounded FX candle reads.
        needed: Minutes each pinned plane must value.
        rows: Evidence already loaded.
        as_of: Knowledge horizon threading the read.
        budget: Searches this request may still spend.

    Returns:
        The rows found.
    """
    published, blocked = _published_fx_index(rows)
    gaps = sorted(
        (anchor, plane)
        for plane, minutes in needed.items()
        for anchor in fx_gap_anchors(minutes, published.get(plane, []), blocked.get(plane, set()))
    )
    fetched: list[PnlFxRateRow] = []
    for anchor, plane in gaps:
        if carry_serves(published.get(plane, []), anchor):
            continue
        if not budget.spend(anchor):
            return fetched
        found = await _load_fx_predecessors(repo, {anchor: {plane}}, as_of)
        fetched.extend(found)
        newly_published, _ = _published_fx_index(found)
        published[plane] = sorted({*published.get(plane, []), *newly_published.get(plane, [])})
    return fetched


async def _load_coarse_fx_gaps(
    repo: Repository, election: _FxElection, request: _FxRequest
) -> list[PnlFxRateRow]:
    """Read the rates a coarse series skipped where a published minute has none.

    A minute series already holds every rate of its window, so a pair with one
    rate a day carries without a search. A coarse series read only the short carry
    windows. This adds the latest rate between two minutes it read, events included,
    for the elected planes and for every candidate of a pair that has no plane yet.

    Args:
        repo: Repository providing bounded FX candle reads.
        election: Exact election and the evidence behind it.
        request: Published minutes and knowledge horizon.

    Returns:
        The latest usable rate of each gap, empty for a minute series.
    """
    if request.coarse_minutes is None:
        return []
    needed = _fx_plane_requirements(election)
    for key, group in _unpinned_fx_groups(election, request.identity_planes).items():
        for plane in _fx_group_candidates(key, election, request.identity_planes):
            needed.setdefault(plane, set()).update(group.minutes)
    published, blocked = _published_fx_index(election.rows)
    rows: list[PnlFxRateRow] = []
    for plane, minutes in sorted(needed.items()):
        closes = published.get(plane, [])
        served = minutes.intersection(closes)
        served.update(
            minute for minute in minutes if carry_serves(closes, minute, _FX_CARRY_WINDOW)
        )
        demand = minutes - served - blocked.get(plane, set())
        intervals = _coarse_gap_intervals(demand, sorted(minutes), served, FX_CARRY_BOUND)
        rows.extend(await repo.get_pnl_latest_fx_rate_candles(plane, intervals, request.as_of))
    return rows


async def _load_request_fx_book(repo: Repository, request: _FxRequest) -> _SeriesFxEvidence:
    """Elect planes as an exact read would, then add carry evidence for the gaps.

    A healthy request finds no gap and issues no extra query.

    Args:
        repo: Repository providing bounded FX plane and candle reads.
        request: Consumers and knowledge horizon of this read.

    Returns:
        The rate book, per-instrument pins and every plane actually used.
    """
    election = await _elect_fx_planes(repo, request)
    with pnl_read_phase("fx_carry"):
        await _discover_carry_only_planes(repo, election, request)
        election.rows.extend(await _load_coarse_fx_gaps(repo, election, request))
        budget = _FxCarryBudget()
        pinned_rows = await _pin_carry_only_planes(repo, election, request, budget)
        rows = [*election.rows, *pinned_rows]
        gap_rows = await _load_gap_predecessors(
            repo, _fx_plane_requirements(election), rows, request.as_of, budget
        )
    pnl_read_count("fx_carry_anchors", budget.searched)
    pnl_read_count("fx_carry_rows", [*pinned_rows, *gap_rows])
    selected_planes = {plane for _, plane in election.used_planes}
    selected_rows = [
        row
        for row in [*rows, *gap_rows]
        if (row["base"], row["quote"], row["exchange"]) in selected_planes
    ]
    candidate_rows = [*rows, *gap_rows]
    return _SeriesFxEvidence(
        book=build_fx_carry_book(build_fx_rates(selected_rows)),
        planes_by_instrument=election.planes_by_instrument,
        used_planes=election.used_planes,
        coverage_by_plane=_plane_observations(candidate_rows),
        observed_direct_pairs=_observed_fx_pairs(candidate_rows),
    )


def _pointwise_fx_venues_by_instrument(
    requirements: _FxInstrumentRequirements,
    shared: FiatVenuesByMinute,
    identity_planes: Mapping[str, PnlFxRatePlane],
) -> _FxPlanesByInstrumentMinute:
    """Bind each exact consumer to a shared pin or its own mandatory orientation."""
    venues: _FxPlanesByInstrumentMinute = {}
    for instrument, pairs in requirements.items():
        own = identity_planes.get(instrument)
        own_pair = currency_pair_key(own[0], own[1]) if own is not None else None
        for pair, minutes in pairs.items():
            for minute in minutes:
                plane = own if pair == own_pair else shared.get(minute, {}).get(pair)
                if plane is not None:
                    venues.setdefault((instrument, minute), {})[pair] = plane
    return venues


def _series_pointwise_shadow_requirements(
    request: _FxRequest,
    exact: _FxInstrumentRequirements,
    general: _FxMinuteRequirements,
    shared: FiatVenuesByMinute,
) -> Iterable[PointwiseFxShadowRequirement]:
    """Yield the actual independent shared and instrument-owned minute decisions."""
    general_events = _general_fx_minutes(request.event_requirements, request.identity_planes)
    for pair, minutes in sorted(general.items()):
        events = general_events.get(pair, set())
        for minute in sorted(minutes):
            yield PointwiseFxShadowRequirement(
                pair, minute, shared.get(minute, {}).get(pair), is_event=minute in events
            )
    for instrument, plane in sorted(request.identity_planes.items()):
        pair = currency_pair_key(plane[0], plane[1])
        events = request.event_requirements.get(instrument, {}).get(pair, set())
        for minute in sorted(exact.get(instrument, {}).get(pair, set())):
            yield PointwiseFxShadowRequirement(
                pair, minute, plane, owner=instrument, is_event=minute in events
            )


async def _load_pointwise_series_fx(repo: Repository, request: _FxRequest) -> _SeriesFxEvidence:
    """Read FX in batches and choose causal minute pins for exact replay only.

    Every consumer here reads rows only at its required pair minutes: venue
    election skips other minutes, the exact book never carries, and shadow
    evidence groups rows by requirement minute. The event phase therefore reads
    exactly those minutes inside its unchanged bounds, which returns the same
    rows at every consumed minute as the dense read without growing with the
    distance between an old event and the current chunk.

    That equality covers evidence committed before the read begins. Discovery
    and the loads are separate statements with no shared snapshot, here as in
    the dense read, so a row stamped inside the horizon that commits mid-read
    may or may not be seen by either. When a plane's only earlier evidence in
    the event bounds lies at an unconsumed minute, dense discovery finds it and
    exact discovery does not; a required row it gains mid-read is then read as
    if it had committed after the load, a timing the dense read already admits.

    Args:
        repo: Repository providing bounded and exact FX plane and candle reads.
        request: Consumers and knowledge horizon of this read.

    Returns:
        The exact rate book, minute pins and every plane actually used.
    """
    minute_sets = _fx_minute_sets(request)
    general = _general_fx_minutes(minute_sets.exact, request.identity_planes)
    rows, _ = await _read_fx_candidate_evidence(
        repo,
        request,
        minute_sets,
        has_general_consumers=bool(general),
        exact_event_minutes=True,
    )
    rates = build_fx_rates(rows)
    shared = _pointwise_fx_venues(general, rates, request.valuation_ccy)
    venues = _pointwise_fx_venues_by_instrument(minute_sets.exact, shared, request.identity_planes)
    collect_pointwise_fx_shadow(
        lambda: _series_pointwise_shadow_requirements(request, minute_sets.exact, general, shared),
        rows,
        rates,
        request.valuation_ccy,
        request.as_of,
    )
    used_planes = {
        (pair, plane)
        for (_, minute), selections in venues.items()
        for pair, plane in selections.items()
        if is_positive_finite(rates.get((*plane, minute)))
    }
    return _SeriesFxEvidence(
        exact_fx_book(rates),
        {},
        used_planes,
        venues,
        coverage_by_plane=_plane_observations(rows),
        observed_direct_pairs=_observed_fx_pairs(rows),
    )


@pnl_read_stage("fx")
async def _load_series_fx(
    repo: Repository,
    request: _FxRequest,
    *,
    carry_valuation: bool,
    pointwise_exact_fx: bool,
) -> _SeriesFxEvidence:
    """Load one series read's FX evidence under its valuation policy."""
    if carry_valuation:
        return await _load_request_fx_book(repo, request)
    if pointwise_exact_fx:
        return await _load_pointwise_series_fx(repo, request)
    election = await _elect_fx_planes(repo, request)
    return _SeriesFxEvidence(
        exact_fx_book(election.rates),
        election.planes_by_instrument,
        election.used_planes,
        coverage_by_plane=_plane_observations(election.rows),
        observed_direct_pairs=_observed_fx_pairs(election.rows),
    )


def _series_mark_evidence(
    candles: Sequence[PnlTimelineCandleRow],
    valuation: _MarkValuation,
    mark_carry: _MarkCarryPlan,
    anchor_marks: MarkMap,
    *,
    carry_valuation: bool,
) -> tuple[MarkMap, TimelineMarkEvidence]:
    """Assemble one series read's marks and the facts the builder must disclose.

    Args:
        candles: Raw finalized mark candles of the chart window.
        valuation: Currency, rate evidence and instrument plane pins.
        mark_carry: Earlier closes chosen for held minutes without a bar.
        anchor_marks: Persisted activation marks, which always win at t0.
        carry_valuation: Whether this read follows the carried valuation contract.

    Returns:
        The complete mark map and its caller-stamped evidence.
    """
    build = _mark_build_from_candles(candles, valuation)
    _add_carried_marks(build, valuation, mark_carry.sources)
    marks = dict(build.marks)
    marks.update(anchor_marks)
    return marks, TimelineMarkEvidence(
        build.reasons,
        build.carried_inputs,
        widen_unrealized_absorber=carry_valuation,
    )


def _record_carry_timing(points: Sequence[PnlTimelinePoint], *, carry_valuation: bool) -> None:
    """Report how much of a carried series depended on carried inputs."""
    if not carry_valuation:
        return
    carried = [point for point in points if point.carried_inputs]
    pnl_read_count(
        "carried_mark_points",
        [p for p in carried if any(i.role == "mark" for i in p.carried_inputs)],
    )
    pnl_read_count(
        "carried_fx_points",
        [p for p in carried if any(i.role != "mark" for i in p.carried_inputs)],
    )
    pnl_read_max(
        "max_carry_age_minutes", max((p.max_carry_age_minutes or 0 for p in carried), default=0)
    )


def _opening_nonflat_instruments(
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    base_by_instrument: Mapping[str, str],
) -> set[str]:
    """Return instruments with at least one non-flat durable opening shard."""
    quantities: dict[tuple[str, str], float] = {}
    financing: dict[tuple[str, str], SpotPoolFinancing | None] = {}
    exchange_by_pool: dict[tuple[str, str], str] = {}
    for row in execution_rows:
        instrument_public_id = row["instrument_public_id"]
        shard_key = row["shard_key"]
        if not instrument_public_id or not shard_key:
            raise PnlAnchorEvidenceError("opening execution pool identity is missing")
        pool_key = (instrument_public_id, shard_key)
        previous_exchange = exchange_by_pool.setdefault(pool_key, row["exchange"])
        if previous_exchange != row["exchange"]:
            raise PnlAnchorEvidenceError("one opening pool spans multiple exchanges")
        size = row["size"]
        if not math.isfinite(size) or size < 0.0:
            raise PnlAnchorEvidenceError("opening execution size is invalid")
        delta = booked_signed_quantity(
            row["side"],
            size,
            row["fee"],
            row["fee_asset"],
            base_by_instrument[instrument_public_id],
            resolve_position_quantity_unit(row["exchange"]),
        )
        if not math.isfinite(delta):
            raise PnlAnchorEvidenceError("opening execution quantity arithmetic is invalid")
        old_quantity, old_financing = spot_pool_before_fill(
            row["exchange"],
            quantities.get(pool_key, 0.0),
            financing.get(pool_key),
            row.get("spot_financing"),
        )
        try:
            validate_spot_pool_financing(
                row["exchange"],
                old_quantity,
                old_financing,
                row.get("spot_financing"),
            )
            effective_delta = resolve_effective_signed_quantity(
                row["exchange"],
                old_quantity,
                delta,
                spot_financing=row.get("spot_financing"),
            )
        except AmbiguousSpotFinancingError as exc:
            raise PnlAnchorEvidenceError("opening execution spot financing is unproven") from exc
        quantity = old_quantity + effective_delta
        if not math.isfinite(quantity):
            raise PnlAnchorEvidenceError("opening pool quantity arithmetic overflowed")
        if abs(quantity) < FLAT_EPSILON:
            quantity = 0.0
        quantities[pool_key] = quantity
        financing[pool_key] = next_spot_pool_financing(
            row["exchange"],
            quantity,
            old_financing,
            row.get("spot_financing"),
        )
    return {
        instrument_public_id
        for (instrument_public_id, _), quantity in quantities.items()
        if abs(quantity) >= FLAT_EPSILON
    }


def _opening_mark_requirements(
    candles: Sequence[PnlTimelineCandleRow],
    nonflat_instruments: set[str],
    quote_by_instrument: Mapping[str, str],
    valuation_ccy: str,
    t0: datetime,
) -> _FxInstrumentRequirements:
    """Collect exact t0 FX requirements only for surviving opening pools."""
    requirements: _FxInstrumentRequirements = {}
    for candle in candles:
        instrument_public_id = candle["instrument_public_id"]
        if (
            instrument_public_id in nonflat_instruments
            and candle["open_at"] + timedelta(minutes=1) == t0
            and is_positive_finite(candle["close"])
        ):
            _add_fx_minute(
                requirements,
                instrument_public_id,
                quote_by_instrument[instrument_public_id],
                valuation_ccy,
                t0,
            )
    return requirements


def _opening_marks_from_candles(
    candles: Sequence[PnlTimelineCandleRow],
    nonflat_instruments: set[str],
    quote_by_instrument: Mapping[str, str],
    valuation_ccy: str,
    rates: FxRateMap,
    planes_by_instrument: Mapping[str, FxVenueMap],
    t0: datetime,
) -> dict[str, float]:
    """Resolve exactly one positive finite t0 mark per surviving instrument."""
    marks: dict[str, float] = {}
    seen: set[str] = set()
    for candle in candles:
        instrument_public_id = candle["instrument_public_id"]
        if (
            instrument_public_id not in nonflat_instruments
            or candle["open_at"] + timedelta(minutes=1) != t0
        ):
            continue
        if instrument_public_id in seen:
            raise PnlAnchorEvidenceError("opening mark evidence is duplicated")
        seen.add(instrument_public_id)
        if not is_positive_finite(candle["close"]):
            raise PnlAnchorEvidenceError("opening mark evidence is not positive and finite")
        converted = convert_amount(
            candle["close"],
            quote_by_instrument[instrument_public_id],
            valuation_ccy,
            t0,
            rates,
            planes_by_instrument.get(instrument_public_id, {}),
        )
        if not is_positive_finite(converted):
            record_pnl_fx_failure(
                PnlFxFailure(
                    instrument=instrument_public_id,
                    role="mark",
                    event_time=t0,
                    rate_minute=t0,
                    from_currency=quote_by_instrument[instrument_public_id],
                    to_currency=valuation_ccy,
                    causal_order=(t0, 2, instrument_public_id, 0, "", 0),
                ),
                rates,
                planes_by_instrument.get(instrument_public_id, {}),
            )
            raise PnlAnchorEvidenceError("opening mark or FX evidence is unavailable")
        marks[instrument_public_id] = converted
    if set(marks) != nonflat_instruments:
        raise PnlAnchorEvidenceError("opening mark evidence is incomplete")
    return marks


async def _derive_anchor_candidate(
    repo: Repository,
    scope: _AnchorScope,
    execution_prefix: PnlTimelineExecutionPrefix,
) -> PortfolioPnlAnchorRow:
    """Derive one canonical anchor candidate from a single exact ledger prefix."""
    wallet_public_id = scope.wallet_public_id
    mode = cast(Literal["live", "paper"], scope.mode)
    valuation_ccy = scope.valuation_ccy
    activation_time = scope.activation_time
    knowledge_horizon = scope.knowledge_horizon
    prefix = execution_prefix
    fill_gap_reason = await _scope_has_fill_gap(
        repo,
        wallet_public_id,
        mode,
        activation_time,
        prefix,
    )
    if fill_gap_reason is not None:
        raise PnlAnchorEvidenceError("durable fill evidence has a gap at activation")
    execution_rows = prefix["executions"]
    instrument_ids = sorted({row["instrument_public_id"] for row in execution_rows})
    refs = await repo.get_instrument_symbol_refs(instrument_ids, knowledge_horizon)
    trusted_refs, untrusted_reasons = _partition_series_execution_price_refs(
        execution_rows,
        refs,
    )
    trusted_by_instrument = {ref["instrument_public_id"]: ref for ref in trusted_refs}
    if untrusted_reasons or set(trusted_by_instrument) != set(instrument_ids):
        raise PnlAnchorEvidenceError("opening execution price provenance is unproven")
    quote_by_instrument = {
        instrument_public_id: cast(str, ref["quote_currency"])
        for instrument_public_id, ref in trusted_by_instrument.items()
    }
    base_by_instrument = {
        instrument_public_id: ref["base_currency"]
        for instrument_public_id, ref in trusted_by_instrument.items()
    }
    nonflat_instruments = _opening_nonflat_instruments(
        execution_rows,
        base_by_instrument,
    )
    mark_refs = [
        trusted_by_instrument[instrument_public_id]
        for instrument_public_id in sorted(nonflat_instruments)
    ]
    mark_candles = await _load_mark_candles(
        repo,
        mark_refs,
        activation_time,
        activation_time,
        knowledge_horizon,
    )
    event_requirements = _event_fx_minutes(
        execution_rows,
        (),
        _EventFxContext(
            base_by_instrument,
            quote_by_instrument,
            valuation_ccy,
            request_all_conversion_minutes=PNL_ENGINE_OPTIONS_OFF.request_all_conversion_minutes,
        ),
    )
    mark_requirements = _opening_mark_requirements(
        mark_candles,
        nonflat_instruments,
        quote_by_instrument,
        valuation_ccy,
        activation_time,
    )
    all_requirements = _merge_instrument_fx_minutes(
        mark_requirements,
        event_requirements,
    )
    identity_planes = _identity_fx_planes(
        trusted_refs,
        all_requirements,
    )
    rates, planes_by_instrument, _ = await _load_request_fx_rates(
        repo,
        mark_requirements,
        event_requirements,
        identity_planes,
        knowledge_horizon,
        valuation_ccy,
    )
    opening_marks = _opening_marks_from_candles(
        mark_candles,
        nonflat_instruments,
        quote_by_instrument,
        valuation_ccy,
        rates,
        planes_by_instrument,
        activation_time,
    )
    reset_pnl_fx_execution_order()
    executions = [
        _to_timeline_execution(
            row,
            valuation_ccy,
            rates,
            base_asset=base_by_instrument[row["instrument_public_id"]],
            price_currency=quote_by_instrument[row["instrument_public_id"]],
            venues=planes_by_instrument.get(row["instrument_public_id"], {}),
        )
        for row in execution_rows
    ]
    try:
        derivation = derive_timeline_opening(
            executions,
            opening_marks,
            activation_time,
        )
    except ValueError as exc:
        raise PnlAnchorEvidenceError("opening replay or valuation cannot be proven") from exc
    opening_payload, contributions_payload = _anchor_payloads(
        derivation,
        prefix["annulments"],
    )
    public_id = portfolio_pnl_anchor_public_id(
        wallet_public_id,
        mode,
        valuation_ccy,
    )
    return PortfolioPnlAnchorRow(
        public_id=public_id,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=knowledge_horizon,
        wallet_public_id=wallet_public_id,
        mode=mode,
        valuation_ccy=valuation_ccy,
        point_time=activation_time,
        point_kind="anchor",
        epoch_public_id=public_id,
        calc_version=PNL_ANCHOR_CALC_VERSION,
        valuation_status="complete",
        realized_pnl=0.0,
        fee_pnl=0.0,
        accrual_pnl=0.0,
        unrealized_pnl=derivation.raw_opening_unrealized_value,
        external_flow_adjustment=0.0,
        cash_usd=None,
        position_value_usd=None,
        drawdown=None,
        mark_source=PNL_TIMELINE_MARK_SOURCE,
        mark_time=activation_time,
        watermarks_json=_canonical_watermarks(prefix["watermarks"]),
        opening_basket_json=_canonical_anchor_json(opening_payload),
        contributions_json=_canonical_anchor_json(contributions_payload),
    )


def _validated_anchor_scope(scope: _AnchorScope) -> _AnchorScope:
    """Normalize one anchor scope and validate both of its UTC horizons."""
    if scope.mode not in ("live", "paper"):
        raise ValueError("P&L anchor mode must be 'live' or 'paper'")
    wallet_public_id = normalize_portfolio_pnl_wallet_public_id(scope.wallet_public_id)
    valuation_ccy = normalize_portfolio_pnl_valuation_ccy(scope.valuation_ccy)
    if (
        scope.activation_time.utcoffset() != timedelta(0)
        or scope.activation_time.second != 0
        or scope.activation_time.microsecond != 0
    ):
        raise ValueError("P&L anchor activation_time must be a UTC minute")
    if (
        scope.knowledge_horizon.utcoffset() != timedelta(0)
        or scope.activation_time > scope.knowledge_horizon
    ):
        raise ValueError("P&L anchor knowledge_horizon must be UTC and not precede activation")
    return _AnchorScope(
        wallet_public_id=wallet_public_id,
        mode=scope.mode,
        valuation_ccy=valuation_ccy,
        activation_time=scope.activation_time,
        knowledge_horizon=scope.knowledge_horizon,
        requested_horizon=scope.requested_horizon,
        requested_activation_horizon=scope.requested_activation_horizon,
    )


@dataclass(frozen=True, slots=True)
class _ExecutionPrefixRequest:
    """One two-cut prefix load and the intent its horizons were taken with.

    Bundled so the loader keeps a small parameter surface while carrying the
    horizon INTENT that decides the manifest narrowing; passing the cuts without
    it would let a caller silently inherit the conservative default.
    """

    wallet_public_id: str
    mode: str
    request_as_of: datetime | None
    activation_as_of: datetime | None


async def _load_execution_prefix_bundle(
    repo: Repository,
    request: _ExecutionPrefixRequest,
) -> PnlTimelineExecutionPrefixBundle:
    """Load independently proven request and activation cuts in one call."""
    return await repo.get_pnl_timeline_execution_prefix_bundle(
        request.wallet_public_id,
        request.mode,
        request.request_as_of,
        request.activation_as_of,
    )


async def _load_anchor_execution_prefix_bundle(
    repo: Repository,
    scope: _AnchorScope,
) -> PnlTimelineExecutionPrefixBundle:
    """Normalize a failure to prove either exact activation bundle snapshot."""
    try:
        return await _load_execution_prefix_bundle(
            repo,
            _ExecutionPrefixRequest(
                wallet_public_id=scope.wallet_public_id,
                mode=scope.mode,
                request_as_of=scope.requested_horizon,
                activation_as_of=scope.requested_activation_horizon,
            ),
        )
    except Exception as exc:
        raise PnlAnchorEvidenceError("execution prefix cannot be proven at activation") from exc


@pnl_read_stage("prefix")
async def _load_timeline_read_evidence(
    repo: Repository,
    scope: _AnchorScope,
    allow_anchor_creation: bool,
) -> _SeriesReadEvidence:
    """Share one certified request prefix without inventing an activation proof.

    Existing anchors need only the request cut, whose nullable intent reaches
    the certified repository read unchanged. A missing anchor retains the real
    two-cut bundle so an authorized writer can prove its activation independently.
    """
    visible_anchor = await repo.get_portfolio_pnl_anchor(
        scope.wallet_public_id,
        scope.mode,
        scope.valuation_ccy,
        None if allow_anchor_creation else scope.knowledge_horizon,
    )
    if visible_anchor is not None:
        request_prefix = await repo.get_pnl_timeline_execution_prefix(
            scope.wallet_public_id,
            scope.mode,
            scope.requested_horizon,
        )
        return _SeriesReadEvidence(
            visible_anchor=visible_anchor,
            request_prefix=request_prefix,
        )
    activation_bundle = (
        await _load_anchor_execution_prefix_bundle(repo, scope)
        if allow_anchor_creation
        else await _load_execution_prefix_bundle(
            repo,
            _ExecutionPrefixRequest(
                wallet_public_id=scope.wallet_public_id,
                mode=scope.mode,
                request_as_of=scope.requested_horizon,
                activation_as_of=scope.requested_horizon,
            ),
        )
    )
    return _SeriesReadEvidence(
        visible_anchor=None,
        request_prefix=activation_bundle["request"],
        activation_bundle=activation_bundle,
    )


async def _record_anchor_candidate(
    repo: Repository,
    scope: _AnchorScope,
    execution_prefix_bundle: PnlTimelineExecutionPrefixBundle,
) -> _ResolvedPnlAnchor:
    """Derive, record, and fully validate one canonical activation candidate.

    The bundle handed to the writer carries each cut's applied annulment
    manifest as well as its effective rows, so the atomic equality check the
    writer performs under its fence covers correction drift with no separate
    comparison: a repudiation appended between this derivation and the insert
    fails the write exactly as a late execution does. The candidate's opening
    audit records the same corrections, so the permanent anchor states which
    ones its opening folded.

    The scope is re-pinned to the instants the REPOSITORY resolved before
    anything is derived. When no horizon was requested the repository captures
    the present and derives the activation minute from it, so those instants —
    not the service's own clock reading — are the ones the prefixes were
    actually cut at, and an anchor whose ``point_time`` disagreed with the cut
    its opening folded would be describing evidence it does not have.
    """
    scope = replace(
        scope,
        knowledge_horizon=execution_prefix_bundle["request_as_of"],
        activation_time=execution_prefix_bundle["activation_as_of"],
    )
    request_watermarks = execution_prefix_bundle["request"]["watermarks"]
    activation_prefix = execution_prefix_bundle["activation"]
    activation_watermarks = activation_prefix["watermarks"]
    if not _watermarks_are_valid(request_watermarks) or not _watermarks_are_valid(
        activation_watermarks
    ):
        raise PnlAnchorEvidenceError("execution prefix watermarks are not canonical")
    if any(
        exchange not in request_watermarks or request_watermarks[exchange] < activation_watermark
        for exchange, activation_watermark in activation_watermarks.items()
    ):
        raise PnlAnchorEvidenceError(
            "request execution prefix regressed below the activation watermark"
        )
    candidate = await _derive_anchor_candidate(
        repo,
        scope,
        activation_prefix,
    )
    evidence = PortfolioPnlAnchorWriteEvidence(
        wallet_public_id=scope.wallet_public_id,
        mode=cast(Literal["live", "paper"], scope.mode),
        requested_as_of=scope.requested_horizon,
        requested_activation_as_of=scope.requested_activation_horizon,
        execution_prefix_bundle=execution_prefix_bundle,
    )
    try:
        winner = await repo.record_portfolio_pnl_anchor_if_execution_prefix_matches(
            candidate,
            evidence,
        )
    except PnlTimelineAnchorEvidenceMismatchError as exc:
        raise PnlAnchorEvidenceError("execution prefix changed before anchor persistence") from exc
    return _parse_scoped_anchor(
        winner,
        scope.wallet_public_id,
        scope.mode,
        scope.valuation_ccy,
    )


async def ensure_wallet_pnl_anchor(
    repo: Repository,
    wallet_public_id: str,
    mode: str,
    valuation_ccy: str,
    activation_time: datetime,
    knowledge_horizon: datetime,
) -> PortfolioPnlAnchorRow:
    """Return or durably create one exact ledger-derived activation anchor.

    This is the only public fixture-safe writer. Explicit activation is accepted
    only at a UTC minute no later than its UTC knowledge horizon. A concurrent
    creator is resolved by the deterministic scope public id; the returned winner
    is always parsed through the full v2 contract before use.

    Args:
        repo: Repository boundary providing durable evidence and anchor writes.
        wallet_public_id: Canonical UUID identity of the portfolio wallet.
        mode: Portfolio execution mode, either ``live`` or ``paper``.
        valuation_ccy: Three-letter portfolio valuation currency.
        activation_time: Exact UTC minute at which the anchor becomes active.
        knowledge_horizon: UTC evidence horizon available to the derivation.

    Returns:
        The validated persisted anchor row, including a concurrent winner.

    Raises:
        PnlAnchorEvidenceError: If exact durable evidence cannot prove the anchor.
        ValueError: If the requested scope or timestamps are invalid.
    """
    scope = _validated_anchor_scope(
        _AnchorScope(
            wallet_public_id=wallet_public_id,
            mode=mode,
            valuation_ccy=valuation_ccy,
            activation_time=activation_time,
            knowledge_horizon=knowledge_horizon,
            requested_horizon=knowledge_horizon,
            requested_activation_horizon=activation_time,
        )
    )
    existing = await repo.get_portfolio_pnl_anchor(
        scope.wallet_public_id,
        scope.mode,
        scope.valuation_ccy,
        None,
    )
    if existing is not None:
        return _parse_scoped_anchor(
            existing,
            scope.wallet_public_id,
            scope.mode,
            scope.valuation_ccy,
        ).row
    execution_prefix_bundle = await _load_anchor_execution_prefix_bundle(
        repo,
        scope,
    )
    return (await _record_anchor_candidate(repo, scope, execution_prefix_bundle)).row


async def _load_or_create_anchor(
    repo: Repository,
    request: _AnchorLoadRequest,
) -> _AnchorLoadResult:
    """Load or create an anchor while retaining its sealed request prefix."""
    scope = _validated_anchor_scope(request.scope)
    if request.preloaded_evidence is None:
        anchor_as_of = None
        if not request.allow_anchor_creation:
            anchor_as_of = scope.knowledge_horizon
        visible = await repo.get_portfolio_pnl_anchor(
            scope.wallet_public_id,
            scope.mode,
            scope.valuation_ccy,
            anchor_as_of,
        )
    else:
        visible = request.preloaded_evidence.visible_anchor
    execution_prefix = (
        None if request.preloaded_evidence is None else request.preloaded_evidence.request_prefix
    )
    if visible is not None:
        return _AnchorLoadResult(
            scope=scope,
            anchor=_parse_scoped_anchor(
                visible,
                scope.wallet_public_id,
                scope.mode,
                scope.valuation_ccy,
            ),
            execution_prefix=execution_prefix,
        )
    if not request.allow_anchor_creation:
        return _AnchorLoadResult(
            scope=scope,
            anchor=None,
            execution_prefix=execution_prefix,
        )
    execution_prefix_bundle = (
        None if request.preloaded_evidence is None else request.preloaded_evidence.activation_bundle
    )
    if execution_prefix_bundle is None:
        execution_prefix_bundle = await _load_anchor_execution_prefix_bundle(
            repo,
            scope,
        )
    anchor = await _record_anchor_candidate(
        repo,
        scope,
        execution_prefix_bundle,
    )
    return _AnchorLoadResult(
        scope=scope,
        anchor=anchor,
        execution_prefix=execution_prefix_bundle["request"],
    )


def _anchor_covered_annulment_identities(
    anchor: _ResolvedPnlAnchor,
    applied: Sequence[PnlTimelineAppliedAnnulment],
) -> tuple[tuple[str, str, str, str, int], ...]:
    """Project the corrections falling inside one anchor's frozen coverage.

    An anchor's opening is derived from the effective history up to its
    per-exchange watermark; everything above it is replayed live. Only the
    corrections at or below that watermark could have changed the frozen
    numbers, so only those are compared. An exchange the anchor never covered
    contributes a watermark of zero and therefore nothing.

    Args:
        anchor: The persisted anchor whose coverage bounds the comparison.
        applied: The corrections the current certified prefix folded.

    Returns:
        Sorted ``(correction id, target id, digest, exchange, sequence)``
        identities inside the anchor's coverage.
    """
    return tuple(
        sorted(
            _applied_annulment_identity(row)
            for row in applied
            if row["scope_sequence"] <= anchor.watermarks.get(row["exchange"], 0)
        )
    )


def _require_anchor_manifest_unchanged(
    anchor: _ResolvedPnlAnchor,
    applied: Sequence[PnlTimelineAppliedAnnulment],
) -> None:
    """Refuse a series whose anchor no longer matches the manifest it froze.

    The blocker this closes. An anchor's opening economics are computed ONCE,
    from the effective history below its watermark, and then frozen forever;
    the series only ever replays the suffix ABOVE that watermark. So a
    correction that lands later and targets a booking BELOW the watermark
    changes the true opening and nothing in the replay path can notice — the
    suffix is untouched, the watermarks still agree, and the series keeps
    reporting an opening derived from a history the ledger no longer has.

    The anchor already records exactly which corrections its derivation folded
    (v3 opening audit), so the check is a direct equality: the corrections the
    CURRENT certified prefix applies within the anchor's coverage must be the
    same set, by correction id, target id, and canonical row digest. Comparing
    digests as well as ids means a correction re-bound to different row content
    is drift too.

    Resolution is deliberately an operator RE-ACTIVATION, not an automatic
    re-derivation: the anchor is the permanent activation seed for a money
    series, and silently recomputing it would erase the very evidence that the
    numbers changed. Failing closed keeps the divergence visible.

    Args:
        anchor: The persisted anchor backing this series.
        applied: The corrections the current certified prefix folded.

    Raises:
        ExecutionChainError: If the anchor's recorded corrections differ from
            the ones the current manifest applies inside its coverage.
    """
    recorded = tuple(
        sorted(
            (
                payload.public_id,
                payload.target_execution_public_id,
                payload.target_execution_digest,
                payload.exchange,
                payload.scope_sequence,
            )
            for payload in anchor.annulments
        )
    )
    current = _anchor_covered_annulment_identities(anchor, applied)
    if recorded != current:
        raise ExecutionChainError(
            "anchor_manifest_drift: "
            f"anchor_public_id={anchor.row['public_id']} "
            f"recorded={len(recorded)} current={len(current)}"
        )


async def _load_checkpoint_resume_inputs(
    repo: Repository,
    anchor_load: _AnchorLoadResult,
    to_time: datetime,
    options: PnlSeriesReplayOptions,
) -> _SeriesReplayInputs:
    """Load and bound only suffix evidence for a verified checkpoint resume.

    Args:
        repo: Repository providing suffix-only reads.
        anchor_load: Resolved anchor and resuming scope.
        to_time: Inclusive suffix accounting boundary.
        options: Replay options carrying verified resume state.

    Returns:
        Replay inputs carrying the checkpoint cursors and prefix spans.

    Raises:
        _CheckpointResumeFallbackError: When a suffix or deferred row reaches C or t0.
    """
    resume = options.checkpoint_resume
    frozen = options.frozen_execution_watermarks
    assert resume is not None
    assert frozen is not None
    scope = anchor_load.scope
    anchor = cast(_ResolvedPnlAnchor, anchor_load.anchor)
    reference_tip = options.replay_generation_tip or to_time
    try:
        evidence = await load_checkpoint_suffix(
            repo,
            resume,
            PnlCheckpointSuffixBounds(
                generation_watermarks=frozen,
                reference_tip=reference_tip,
                as_of=scope.knowledge_horizon,
                fill_witness_cut=options.frozen_fill_witness_cut,
            ),
        )
    except ExecutionChainError as error:
        raise PnlFrozenReplayEvidenceChangedError(
            "P&L frozen execution and fill witnesses could not be recertified"
        ) from error
    manifest = options.frozen_execution_manifest_digest
    if manifest is not None and _execution_manifest_digest(evidence.annulments) != manifest:
        raise PnlFrozenReplayEvidenceChangedError("P&L frozen execution manifest changed")
    if has_late_resume_execution(resume, evidence.executions, anchor.opening.t0):
        raise _CheckpointResumeFallbackError("checkpoint_late_execution")
    opening = resume_engine_opening(resume)
    replayed, reference = _series_replay_execution_windows(
        evidence.executions,
        to_time,
        reference_tip,
        dict(opening.last_effective_by_pool),
    )
    initial_applied = {
        exchange: sequence
        for exchange, sequence in resume.record.certificate.applied_watermarks_by_exchange.items()
        if sequence > anchor.watermarks.get(exchange, 0)
    }
    carried_pools = tuple(
        (pool.instrument_public_id, pool.shard_key)
        for entry in resume.bundle.engine_state.pool_keys_by_instrument
        for pool in entry.pools
    )
    return _SeriesReplayInputs(
        loaded_execution_rows=evidence.executions,
        replayed_execution_rows=replayed,
        accrual_rows=[row for row in evidence.accruals if row["accrued_at"] <= to_time],
        reference_tip=reference_tip,
        reference_execution_rows=reference,
        reference_accrual_rows=evidence.accruals,
        lineage=_build_execution_lineage(evidence.lineage),
        fill_gap_reason=_fill_gap_reason(options.frozen_has_fill_gap or False),
        late_pre_activation_reason=None,
        applied_annulments=evidence.annulments,
        raw_watermarks=frozen,
        fill_witness_cut=options.frozen_fill_witness_cut,
        initial_last_effective=dict(opening.last_effective_by_pool),
        initial_applied_watermarks=initial_applied,
        carried_price_ref_spans=resume.bundle.price_ref_spans_by_instrument,
        carried_display_spans=resume.bundle.display_activity_spans_by_instrument,
        carried_seen_instruments=resume.bundle.engine_state.seen,
        carried_pool_keys=carried_pools,
        checkpoint_minute=resume.record.certificate.checkpoint_minute,
    )


def _replay_anchor_kraken_spot_pools(
    anchor_kraken_rows: Sequence[PnlTimelineOpeningExecutionRow],
    base_by_instrument: Mapping[str, str],
) -> tuple[dict[_PoolKey, float], dict[_PoolKey, SpotPoolFinancing | None], bool]:
    """Replay Kraken Spot executions inside an anchor watermark under 5A.19 rules."""
    quantities: dict[_PoolKey, float] = {}
    financing: dict[_PoolKey, SpotPoolFinancing | None] = {}
    clamped_any = False
    for row in anchor_kraken_rows:
        instrument_public_id = row["instrument_public_id"]
        pool_key = (instrument_public_id, row["shard_key"])
        old_qty, old_financing = spot_pool_before_fill(
            row["exchange"],
            quantities.get(pool_key, 0.0),
            financing.get(pool_key),
            row.get("spot_financing"),
        )
        raw_delta = booked_signed_quantity(
            row["side"],
            row["size"],
            row["fee"],
            row["fee_asset"],
            base_by_instrument.get(instrument_public_id, ""),
            resolve_position_quantity_unit(row["exchange"]),
        )
        try:
            validate_spot_pool_financing(
                row["exchange"],
                old_qty,
                old_financing,
                row.get("spot_financing"),
            )
            effective_delta = resolve_effective_signed_quantity(
                row["exchange"],
                old_qty,
                raw_delta,
                spot_financing=row.get("spot_financing"),
            )
        except AmbiguousSpotFinancingError as exc:
            raise PnlAnchorEvidenceError(
                "anchor_spot_financing_drift: Kraken Spot executions inside anchor watermark "
                "have unproven or mixed cash/margin financing; operator re-activation required"
            ) from exc
        if effective_delta != raw_delta:
            clamped_any = True
        new_qty = old_qty + effective_delta
        if abs(new_qty) < FLAT_EPSILON:
            new_qty = 0.0
        quantities[pool_key] = new_qty
        financing[pool_key] = next_spot_pool_financing(
            row["exchange"],
            new_qty,
            old_financing,
            row.get("spot_financing"),
        )
    nonflat = {key: qty for key, qty in quantities.items() if abs(qty) >= FLAT_EPSILON}
    return nonflat, financing, clamped_any


async def _validate_anchor_kraken_spot_opening(
    repo: Repository,
    anchor: _ResolvedPnlAnchor,
    prefix_executions: Sequence[PnlTimelineOpeningExecutionRow],
    as_of: datetime,
) -> TimelineOpening:
    """Verify legacy anchor Kraken Spot pools match 5A.19 replay and hydrate financing."""
    annulled_coords = {
        (annulment.exchange, annulment.scope_sequence) for annulment in anchor.annulments
    }
    anchor_kraken_rows = [
        row
        for row in prefix_executions
        if row["exchange"] == "kraken"
        and row["scope_sequence"] <= anchor.watermarks.get(row["exchange"], 0)
        and (row["exchange"], row["scope_sequence"]) not in annulled_coords
    ]
    persisted_kraken = {
        (pool.instrument_public_id, pool.shard_key): pool.position_qty
        for pool in anchor.opening.pools
        if pool.exchange == "kraken" and abs(pool.position_qty) >= FLAT_EPSILON
    }
    persisted_negative = {key: qty for key, qty in persisted_kraken.items() if qty <= -FLAT_EPSILON}
    if not anchor_kraken_rows:
        if persisted_negative:
            raise PnlAnchorEvidenceError(
                "anchor_spot_financing_drift: persisted Kraken Spot short has no proven margin "
                "replay inside anchor watermark; operator re-activation required "
                f"(anchor_public_id={anchor.row['public_id']})"
            )
        return anchor.opening
    fee_instruments = sorted(
        {
            row["instrument_public_id"]
            for row in anchor_kraken_rows
            if not is_exact_zero(row["fee"]) and row["fee_asset"]
        }
    )
    refs = await repo.get_instrument_symbol_refs(fee_instruments, as_of) if fee_instruments else []
    base_by_instrument = {ref["instrument_public_id"]: ref["base_currency"] for ref in refs}
    replayed_nonflat, replayed_financing, clamped_any = _replay_anchor_kraken_spot_pools(
        anchor_kraken_rows,
        base_by_instrument,
    )
    persisted_matches_replayed = persisted_kraken.keys() == replayed_nonflat.keys() and all(
        abs(persisted_kraken[key] - replayed_nonflat[key]) < FLAT_EPSILON
        for key in persisted_kraken
    )
    if (clamped_any and not persisted_matches_replayed) or any(
        abs(replayed_nonflat.get(key, 0.0) - qty) >= FLAT_EPSILON
        or replayed_financing.get(key) != "margin"
        for key, qty in persisted_negative.items()
    ):
        raise PnlAnchorEvidenceError(
            "anchor_spot_financing_drift: persisted opening differs from 5A.19 Kraken Spot "
            "financing replay; operator re-activation required "
            f"(anchor_public_id={anchor.row['public_id']})"
        )
    hydrated_pools = tuple(
        (
            replace(
                pool,
                spot_financing=replayed_financing.get((pool.instrument_public_id, pool.shard_key)),
            )
            if pool.exchange == "kraken"
            else pool
        )
        for pool in anchor.opening.pools
    )
    return replace(anchor.opening, pools=hydrated_pools)


async def _load_series_replay_inputs(
    repo: Repository,
    anchor_load: _AnchorLoadResult,
    to_time: datetime,
    options: PnlSeriesReplayOptions,
) -> _SeriesReplayInputs:
    """Load and bound the post-watermark accounting evidence for one series.

    The anchor load carries the exact horizon and its intent. Resumed chunks
    recertify the execution prefix and reuse the probe's fill-gap assessment.
    """
    scope = anchor_load.scope
    anchor = cast(_ResolvedPnlAnchor, anchor_load.anchor)
    wallet_public_id = scope.wallet_public_id
    mode = scope.mode
    as_of = scope.knowledge_horizon
    if options.checkpoint_resume is not None:
        return await _load_checkpoint_resume_inputs(repo, anchor_load, to_time, options)
    capture_request = options.checkpoint_capture
    if capture_request is not None:
        await capture_request.capture_execution_prefix(
            repo,
            wallet_public_id,
            mode,
            as_of,
        )
    loaded_prefix = await _series_execution_prefix(repo, anchor_load, options)
    frozen_gap = options.frozen_has_fill_gap
    fill_gap_reason = (
        await _scope_has_fill_gap(repo, wallet_public_id, mode, as_of, loaded_prefix)
        if frozen_gap is None
        else _fill_gap_reason(frozen_gap)
    )
    for exchange, anchor_watermark in anchor.watermarks.items():
        if loaded_prefix["watermarks"].get(exchange, 0) < anchor_watermark:
            raise PnlAnchorEvidenceError(
                "current execution prefix regressed below the activation watermark"
            )
    _require_anchor_manifest_unchanged(anchor, loaded_prefix["annulments"])
    validated_opening = await _validate_anchor_kraken_spot_opening(
        repo,
        anchor,
        loaded_prefix["executions"],
        as_of,
    )
    if options.verify_replay_probe and options.frozen_execution_watermarks is None:
        await _verify_replay_probe(repo, scope, loaded_prefix)
    loaded_execution_rows = [
        row
        for row in loaded_prefix["executions"]
        if row["scope_sequence"] > anchor.watermarks.get(row["exchange"], 0)
    ]
    if options.metadata_only:
        return _metadata_only_series_replay_inputs(
            loaded_execution_rows,
            loaded_prefix,
            fill_gap_reason,
            to_time,
        )
    tail = await _load_series_accounting_tail(
        repo,
        anchor_load,
        loaded_execution_rows,
        to_time,
        options,
    )
    return _SeriesReplayInputs(
        loaded_execution_rows=loaded_execution_rows,
        replayed_execution_rows=tail.replayed_execution_rows,
        accrual_rows=tail.accrual_rows,
        reference_tip=tail.reference_tip,
        reference_execution_rows=tail.reference_execution_rows,
        reference_accrual_rows=tail.reference_accrual_rows,
        lineage=tail.lineage,
        fill_gap_reason=fill_gap_reason,
        late_pre_activation_reason=tail.late_pre_activation_reason,
        applied_annulments=tuple(loaded_prefix["annulments"]),
        raw_watermarks=loaded_prefix["watermarks"],
        fill_witness_cut=loaded_prefix.get("fill_witness_cut"),
        validated_opening=validated_opening,
    )


def _metadata_only_series_replay_inputs(
    loaded_execution_rows: list[PnlTimelineOpeningExecutionRow],
    loaded_prefix: PnlTimelineExecutionPrefix,
    fill_gap_reason: PnlIncompletenessReasonEntry | None,
    to_time: datetime,
) -> _SeriesReplayInputs:
    """Package certified prefix evidence without loading lineage or accruals for a probe."""
    return _SeriesReplayInputs(
        loaded_execution_rows=loaded_execution_rows,
        replayed_execution_rows=[],
        accrual_rows=[],
        reference_tip=to_time,
        reference_execution_rows=[],
        reference_accrual_rows=[],
        lineage={},
        fill_gap_reason=fill_gap_reason,
        late_pre_activation_reason=None,
        applied_annulments=tuple(loaded_prefix["annulments"]),
        raw_watermarks=loaded_prefix["watermarks"],
        fill_witness_cut=loaded_prefix.get("fill_witness_cut"),
    )


def _partition_series_market_refs(
    refs: Sequence[InstrumentSymbolRefRow],
    opening_instrument_ids: list[str],
    instrument_ids: list[str],
    replay: _SeriesReplayInputs,
    opening_t0: datetime,
) -> _SeriesMarketRefs:
    """Partition opening and suffix symbol references into trusted quotes and failure reasons."""
    suffix_refs, untrusted_reasons = _partition_series_execution_price_refs(
        replay.reference_execution_rows,
        refs,
        replay.carried_price_ref_spans,
    )
    opening_spans = {
        instrument_public_id: (opening_t0, max(opening_t0, replay.reference_tip))
        for instrument_public_id in opening_instrument_ids
    }
    opening_refs, _ = _partition_series_price_refs(opening_spans, refs)
    trusted_by_instrument = {
        ref["instrument_public_id"]: ref for ref in [*opening_refs, *suffix_refs]
    }
    trusted_refs = [
        trusted_by_instrument[instrument_public_id]
        for instrument_public_id in instrument_ids
        if instrument_public_id in trusted_by_instrument
    ]
    accrual_spans: dict[str, tuple[datetime, datetime]] = {}
    for accrual in replay.accrual_rows:
        accrual_instrument = accrual["instrument_public_id"]
        if accrual_instrument in trusted_by_instrument or accrual_instrument in untrusted_reasons:
            continue
        accrued_at = accrual["accrued_at"]
        existing_span = accrual_spans.get(accrual_instrument)
        accrual_spans[accrual_instrument] = (
            (accrued_at, accrued_at)
            if existing_span is None
            else (min(existing_span[0], accrued_at), max(existing_span[1], accrued_at))
        )
    accrual_anchor_refs, _ = (
        _partition_series_price_refs(accrual_spans, refs) if accrual_spans else ([], {})
    )
    anchor_ref_by_instrument = {
        **trusted_by_instrument,
        **{ref["instrument_public_id"]: ref for ref in accrual_anchor_refs},
    }
    return _SeriesMarketRefs(
        trusted_refs=trusted_refs,
        quote_by_instrument={
            ref["instrument_public_id"]: cast(str, ref["quote_currency"]) for ref in trusted_refs
        },
        base_by_instrument={
            ref["instrument_public_id"]: ref["base_currency"] for ref in trusted_refs
        },
        untrusted_price_reasons_by_instrument={
            instrument_public_id: set(reasons)
            for instrument_public_id, reasons in untrusted_reasons.items()
        },
        anchor_ref_by_instrument=anchor_ref_by_instrument,
    )


async def _series_reference_accruals(
    repo: Repository,
    scope: _AnchorScope,
    opening_t0: datetime,
    reference_tip: datetime,
) -> list[PnlTimelineAccrualRow]:
    """Read and bound accrual references through the generation tip."""
    return [
        row
        for row in await repo.get_accruals_for_pnl(
            scope.wallet_public_id, scope.mode, scope.knowledge_horizon
        )
        if opening_t0 < row["accrued_at"] <= reference_tip
    ]


async def _load_series_accounting_tail(
    repo: Repository,
    anchor_load: _AnchorLoadResult,
    loaded_execution_rows: list[PnlTimelineOpeningExecutionRow],
    to_time: datetime,
    options: PnlSeriesReplayOptions,
) -> _SeriesReplayAccountingTail:
    """Load windowed executions, lineage, and accruals required for full series valuation."""
    scope = anchor_load.scope
    anchor = cast(_ResolvedPnlAnchor, anchor_load.anchor)
    reference_tip = options.replay_generation_tip or to_time
    replayed_execution_rows, reference_execution_rows = _series_replay_execution_windows(
        loaded_execution_rows, to_time, reference_tip
    )
    late_pre_activation_reason = (
        PnlIncompletenessReasonEntry(
            reason="late_pre_activation_execution",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )
        if any(row["timestamp"] <= anchor.opening.t0 for row in loaded_execution_rows)
        else None
    )
    order_public_ids = list(
        dict.fromkeys(row["order_public_id"] for row in replayed_execution_rows)
    )
    capture_request = options.checkpoint_capture
    if capture_request is not None and capture_request.active:
        await capture_request.capture_accrual_prefix(
            repo,
            _AccrualPrefixRequest(
                wallet_public_id=scope.wallet_public_id,
                mode=scope.mode,
                after_exclusive=anchor.opening.t0,
                through=to_time,
                as_of=scope.knowledge_horizon,
            ),
        )
        reference_accrual_rows = await _series_reference_accruals(
            repo,
            scope,
            anchor.opening.t0,
            reference_tip,
        )
        await capture_request.capture_prefix_lineage(
            repo,
            [row["order_public_id"] for row in loaded_execution_rows],
            scope.knowledge_horizon,
        )
        lineage_rows = await repo.get_pnl_timeline_execution_lineage(
            order_public_ids, scope.knowledge_horizon
        )
    else:
        lineage_rows = await repo.get_pnl_timeline_execution_lineage(
            order_public_ids, scope.knowledge_horizon
        )
        reference_accrual_rows = await _series_reference_accruals(
            repo,
            scope,
            anchor.opening.t0,
            reference_tip,
        )
    return _SeriesReplayAccountingTail(
        replayed_execution_rows=replayed_execution_rows,
        accrual_rows=[row for row in reference_accrual_rows if row["accrued_at"] <= to_time],
        reference_tip=reference_tip,
        reference_execution_rows=reference_execution_rows,
        reference_accrual_rows=reference_accrual_rows,
        lineage=_build_execution_lineage(lineage_rows),
        late_pre_activation_reason=late_pre_activation_reason,
    )


def _validate_checkpoint_resume_policy(
    options: PnlSeriesReplayOptions,
) -> None:
    """Require frozen non-probe reads for checkpoint resume.

    A late-fill probe must never run over a resumed suffix: on a resumed read,
    ``earliest_affected_minute`` only sees suffix rows. Rejecting both
    ``previous_replay_as_of`` and ``metadata_only`` ensures late-fill probes
    always inspect the full post-anchor prefix.

    Args:
        options: Replay options carrying optional verified resume state.

    Raises:
        ValueError: When checkpoint resume omits a frozen execution cut, sets
            ``previous_replay_as_of``, or enables ``metadata_only``.
    """
    if options.checkpoint_resume is None:
        return
    if options.frozen_execution_watermarks is None:
        raise ValueError("A P&L checkpoint resume requires a captured raw execution cut")
    if options.previous_replay_as_of is not None:
        raise ValueError("A P&L checkpoint resume does not permit previous_replay_as_of")
    if options.metadata_only:
        raise ValueError("A P&L checkpoint resume does not permit metadata_only")


def _validate_frozen_replay_policy(
    options: PnlSeriesReplayOptions, policy: PnlSeriesReadPolicy, to_time: datetime, as_of: datetime
) -> None:
    """Keep generation admission and resumed evidence reads historically scoped."""
    _validate_checkpoint_resume_policy(options)
    frozen = options.frozen_execution_watermarks
    if frozen is None and options.frozen_execution_manifest_digest is not None:
        raise ValueError("A frozen P&L execution manifest requires its captured raw cut")
    if frozen is None and options.frozen_has_fill_gap is not None:
        raise ValueError("A frozen P&L fill-gap assessment requires its captured raw cut")
    if frozen is None and options.frozen_fill_witness_cut is not None:
        raise ValueError("A frozen P&L fill-witness certificate requires its captured raw cut")
    reference_tip = options.replay_generation_tip
    if options.metadata_only and (
        frozen is not None or reference_tip is not None or options.baseline_watermarks is None
    ):
        raise ValueError(
            "A metadata-only P&L replay probe requires baseline watermarks without a frozen cut"
        )
    if reference_tip is not None:
        if frozen is None:
            raise ValueError("P&L generation references require a captured raw execution cut")
        if not to_time <= reference_tip <= as_of:
            raise ValueError("P&L generation tip must cover the chunk within its knowledge horizon")
    if (frozen is not None or options.verify_replay_probe or options.metadata_only) and (
        policy.allow_anchor_creation or policy.current_truth or policy.current_truth_horizon
    ):
        raise ValueError("A P&L replay probe or frozen cut requires a read-only historical policy")


async def _series_execution_prefix(
    repo: Repository, anchor_load: _AnchorLoadResult, options: PnlSeriesReplayOptions
) -> PnlTimelineExecutionPrefix:
    """Recertify an exact captured cut or use the ordinary preloaded series prefix."""
    frozen = options.frozen_execution_watermarks
    scope = anchor_load.scope
    if frozen is None:
        if options.verify_replay_probe:
            return await _capture_replay_prefix(repo, scope)
        if anchor_load.execution_prefix is not None:
            return anchor_load.execution_prefix
        return await repo.get_pnl_timeline_execution_prefix(
            scope.wallet_public_id, scope.mode, scope.requested_horizon
        )
    expected = dict(frozen)
    witness = options.frozen_fill_witness_cut
    try:
        prefix = await repo.get_pnl_timeline_execution_prefix_at_watermarks(
            scope.wallet_public_id,
            scope.mode,
            expected,
            scope.knowledge_horizon,
            fill_witness_cut=witness,
        )
    except ExecutionChainError as error:
        raise PnlFrozenReplayEvidenceChangedError(
            "P&L frozen execution and fill witnesses could not be recertified"
        ) from error
    if prefix["watermarks"] != expected:
        raise PnlAnchorEvidenceError("P&L frozen execution prefix did not match the captured cut")
    if prefix.get("fill_witness_cut") != witness:
        raise PnlFrozenReplayEvidenceChangedError("P&L frozen fill-witness cut changed")
    manifest = options.frozen_execution_manifest_digest
    if manifest is not None and _execution_manifest_digest(prefix["annulments"]) != manifest:
        raise PnlFrozenReplayEvidenceChangedError("P&L frozen execution manifest changed")
    return prefix


async def _capture_replay_prefix(
    repo: Repository, scope: _AnchorScope
) -> PnlTimelineExecutionPrefix:
    """Capture both the execution prefix and its physical fill witness cut."""
    return await repo.get_pnl_timeline_execution_prefix(
        scope.wallet_public_id, scope.mode, scope.requested_horizon, capture_fill_witness_cut=True
    )


async def _verify_replay_probe(
    repo: Repository, scope: _AnchorScope, original: PnlTimelineExecutionPrefix
) -> None:
    """Reject a probe when its execution evidence changed during its venue witness read."""
    try:
        recertified = await _capture_replay_prefix(repo, scope)
    except ExecutionChainError as error:
        raise PnlFrozenReplayEvidenceChangedError(
            "P&L evidence could not be recertified during replay admission"
        ) from error
    if (
        recertified["watermarks"] != original["watermarks"]
        or recertified.get("fill_witness_cut") != original.get("fill_witness_cut")
        or _execution_manifest_digest(recertified["annulments"])
        != _execution_manifest_digest(original["annulments"])
    ):
        raise PnlFrozenReplayEvidenceChangedError(
            "P&L execution evidence changed during replay admission"
        )


def _series_display_activity_spans(
    opening: TimelineOpening,
    execution_rows: Sequence[PnlTimelineOpeningExecutionRow],
    accrual_rows: Sequence[PnlTimelineAccrualRow],
) -> dict[str, tuple[datetime, datetime]]:
    """Return exact activity bounds used for display-identity proof."""
    activity = [(row["instrument_public_id"], row["timestamp"]) for row in execution_rows]
    activity.extend((pool.instrument_public_id, opening.t0) for pool in opening.pools)
    activity.extend((row["instrument_public_id"], row["accrued_at"]) for row in accrual_rows)
    spans: dict[str, tuple[datetime, datetime]] = {}
    for instrument_public_id, activity_time in activity:
        existing = spans.get(instrument_public_id)
        spans[instrument_public_id] = (
            (activity_time, activity_time)
            if existing is None
            else (
                min(existing[0], activity_time),
                max(existing[1], activity_time),
            )
        )
    return spans


def _sample_point_overlay(sample: PortfolioPnlSampleRow) -> PnlPointEquityOverlay | None:
    """Overlay one complete sample's finite equity trio, or withhold the minute (R4).

    The equity terms are re-checked app-side: a ``complete`` row should carry a
    finite cash/position/drawdown, but a non-finite or out-of-range value fails the
    R4 finiteness predicate and yields no overlay for that minute rather than a
    fabricated number. ``equity`` is ``cash + position_value`` from the SAME stored
    floats, guarded once more so a finite pair that overflows to infinity also
    withholds.
    """
    cash = sample["cash_usd"]
    position_value = sample["position_value_usd"]
    drawdown = sample["drawdown"]
    if (
        cash is None
        or position_value is None
        or drawdown is None
        or not math.isfinite(cash)
        or not math.isfinite(position_value)
        or not math.isfinite(drawdown)
        or not 0.0 <= drawdown <= 1.0
    ):
        return None
    equity = cash + position_value
    if not math.isfinite(equity):
        return None
    return PnlPointEquityOverlay(
        equity=equity,
        cash=cash,
        position_value=position_value,
        drawdown=drawdown,
    )


def _qualified_sample_overlays(
    request: _EquityOverlayRequest,
    samples_by_minute: Mapping[datetime, PortfolioPnlSampleRow],
) -> dict[datetime, PnlPointEquityOverlay]:
    """Validate every complete row's equity trio, logging each malformed one (M1/R4).

    A ``complete`` sample whose equity terms are null, non-finite, out of the
    ``[0, 1]`` drawdown range, or overflow on sum is a data inconsistency: it is
    dropped from the qualified set and logged loudly rather than counted toward the
    coverage disclosure, so a malformed row can never inflate ``sampled`` or the
    minute bounds.
    """
    qualified: dict[datetime, PnlPointEquityOverlay] = {}
    for minute, sample in samples_by_minute.items():
        overlay = _sample_point_overlay(sample)
        if overlay is None:
            logger.error(
                "Dropping malformed complete P&L sample at "
                f"{minute.isoformat()} for wallet {request.wallet_public_id} "
                f"mode {request.mode} epoch {request.epoch_public_id}"
            )
            continue
        qualified[minute] = overlay
    return qualified


def _point_equity_overlays(
    points: Sequence[PnlTimelinePoint],
    qualified_by_minute: Mapping[datetime, PnlPointEquityOverlay],
) -> dict[datetime, PnlPointEquityOverlay]:
    """Select each point its endpoint minute's qualified overlay (endpoint-selection).

    Because a downsampled point's ``point_time`` is its bucket endpoint minute, the
    exact-minute lookup IS endpoint-selection: a bucket whose endpoint minute has no
    qualified sample gets no overlay and the stocks are never aggregated.
    """
    return {
        point.point_time: qualified_by_minute[point.point_time]
        for point in points
        if point.point_time in qualified_by_minute
    }


def _parse_sample_coverage(audit_json: str) -> tuple[str, bool] | None:
    """Parse one sample's coverage block, or ``None`` when its audit is unreadable."""
    try:
        envelope = _SampleAuditEnvelope.model_validate_json(audit_json, strict=True)
    except ValidationError:
        return None
    return envelope.coverage.venue_scope, envelope.coverage.external_flows_adjusted


def _sample_coverage_flags(
    samples: Sequence[PortfolioPnlSampleRow],
) -> tuple[Literal["spot_only"], bool] | None:
    """Fold the samples' coverage blocks into one uniform disclosure, or fail closed.

    Returns the single shared ``(venue_scope, external_flows_adjusted)`` when every
    complete sample agrees and the scope is the supported spot-only v1 scope;
    returns ``None`` when a coverage block is unreadable, the samples disagree, or
    the scope is anything other than ``spot_only`` (R11) so the caller withholds the
    overlay for the whole response.
    """
    disclosures: set[tuple[str, bool]] = set()
    for sample in samples:
        parsed = _parse_sample_coverage(sample["audit_json"])
        if parsed is None:
            return None
        disclosures.add(parsed)
    if len(disclosures) != 1:
        return None
    venue_scope, external_flows_adjusted = next(iter(disclosures))
    if venue_scope != "spot_only":
        return None
    return "spot_only", external_flows_adjusted


def _build_equity_overlay(
    request: _EquityOverlayRequest,
    samples: Sequence[PortfolioPnlSampleRow],
) -> _EquityOverlayResult:
    """Fold the bounded complete-sample read into the response overlay (R4/D13/M1).

    Fail-closed on more than one active sample for a minute or on disagreeing
    coverage blocks: the whole response's overlay is withheld with a loud log. Each
    malformed ``complete`` row is dropped and logged. The disclosure
    (``sampled`` / ``complete_minutes`` / bounds) is computed ONLY from the rows
    that actually produced a point overlay, so a rejected malformed row can never
    inflate it; zero qualified point overlays is reported as unsampled.
    """
    if not samples:
        return _UNSAMPLED_EQUITY_OVERLAY_RESULT
    samples_by_minute: dict[datetime, PortfolioPnlSampleRow] = {}
    for sample in samples:
        if sample["point_time"] in samples_by_minute:
            logger.error(
                "Withholding P&L equity overlay: duplicate active sample at "
                f"{sample['point_time'].isoformat()} for wallet {request.wallet_public_id} "
                f"mode {request.mode} epoch {request.epoch_public_id}"
            )
            return _UNSAMPLED_EQUITY_OVERLAY_RESULT
        samples_by_minute[sample["point_time"]] = sample
    coverage_flags = _sample_coverage_flags(samples)
    if coverage_flags is None:
        logger.error(
            "Withholding P&L equity overlay: sample coverage blocks are unreadable or "
            f"disagree for wallet {request.wallet_public_id} mode {request.mode} "
            f"epoch {request.epoch_public_id}"
        )
        return _UNSAMPLED_EQUITY_OVERLAY_RESULT
    venue_scope, external_flows_adjusted = coverage_flags
    qualified = _qualified_sample_overlays(request, samples_by_minute)
    overlay = _point_equity_overlays(request.points, qualified)
    if not overlay:
        return _UNSAMPLED_EQUITY_OVERLAY_RESULT
    coverage = PnlEquityCoverage(
        sampled=True,
        venue_scope=venue_scope,
        external_flows_adjusted=external_flows_adjusted,
        complete_minutes=len(overlay),
        first_minute=min(overlay),
        last_minute=max(overlay),
        sample_calc_version=PNL_SAMPLE_CALC_VERSION,
        valuation_basis=_USD_VALUATION_BASIS,
        converted_from=None,
        conversion_rate_source=None,
        conversion_withheld_minutes=0,
        drawdown_withheld_reason=None,
    )
    return _EquityOverlayResult(overlay=MappingProxyType(overlay), coverage=coverage)


async def _load_overlay_conversion(
    repo: Repository,
    valuation_ccy: str,
    minutes: frozenset[datetime],
    as_of: datetime,
) -> tuple[FxRateMap, FxVenueMap]:
    """Elect the USD-to-target plane over exactly the overlay's sample minutes.

    The overlay converts a sparse set of endpoint minutes rather than a dense
    grid, so both the requirement AND the candle read name the exact minutes: a
    daily window would otherwise read every minute of the span it covers.

    The election runs under the REQUESTED valuation currency, the same
    orientation preference the curve's own election uses, so one pair resolves
    to one oriented plane across the whole response. Electing under USD instead
    would be defensible in isolation — the samples are USD — but it lets the
    tie-break pick the opposite orientation from the curve's, and two
    independently collected candle series for one pair-minute disagree in the
    last basis points.

    The electorate still differs from the curve's by construction (sample
    minutes versus event and mark minutes), so a venue can differ where
    coverage differs; that is disclosed rather than hidden. Shadow pinning is
    deliberately not collected here: this path serves a read, and reads never
    mint durable proofs.

    Args:
        repo: Repository providing plane discovery and candle reads.
        valuation_ccy: Requested non-USD target currency.
        minutes: Exact overlay minutes needing a proven close.
        as_of: Knowledge horizon threading every considered version.

    Returns:
        The rate map and the pinned oriented plane for the USD pair.
    """
    requirements: dict[FxPairKey, set[datetime]] = {
        currency_pair_key(valuation_ccy, "USD"): set(minutes)
    }
    candidates = await _discover_fx_candidates(repo, requirements, as_of)
    candidate_planes = _candidate_planes(candidates, {})
    planes = sorted(candidate_planes.get(currency_pair_key(valuation_ccy, "USD"), set()))
    rows = await repo.get_pnl_fx_rate_candles_at(planes, sorted(_rate_minute_opens(minutes)), as_of)
    return build_fx_rates(rows), _resolve_fx_planes(
        requirements, candidate_planes, rows, valuation_ccy, {}
    )


def _oriented_plane_label(plane: PnlFxRatePlane) -> str:
    """Name the elected plane the way the rest of the envelope names planes.

    A bare venue string cannot be checked against anything: the same venue
    quotes both orientations of a pair, and the orientation is what decides
    whether a close is multiplied or divided. The label therefore carries the
    oriented pair as well, matching the identity the envelope's FX rate sources
    disclose for every other converted number.

    Args:
        plane: The elected ``(base, quote, exchange)`` plane.

    Returns:
        The oriented plane label.
    """
    base, quote, exchange = plane
    return f"{base}/{quote}@{exchange}"


def _rate_minute_opens(minutes: Iterable[datetime]) -> set[datetime]:
    """Return the candle opens whose closes price these conversion minutes.

    The rate for minute ``M`` is the close of the bar that OPENED at ``M − 1m``,
    so a consumer asking for exact minutes must ask the store for exactly those
    opens.

    Args:
        minutes: Conversion minutes needing a proven close.

    Returns:
        The candle-open minutes backing them.
    """
    return {minute - timedelta(minutes=1) for minute in minutes}


def _converted_point_overlay(
    overlay: PnlPointEquityOverlay,
    minute: datetime,
    valuation_ccy: str,
    rates: FxRateMap,
    venues: FxVenueMap,
) -> PnlPointEquityOverlay | None:
    """Restate one minute's stocks in the target currency, or refuse the minute.

    Only the two independent stocks convert; equity is recomposed from them
    exactly as the USD path composes it from the persisted floats. Converting
    equity separately would divide a sum where the sum of divisions is served,
    and IEEE division does not distribute over addition — the partition would
    disagree with itself in the last bits. Composing instead keeps
    ``equity == cash + position_value`` literally true in both bases.

    The drawdown fraction is deliberately dropped rather than carried: its
    running peak was established in USD, and a fraction of a USD peak is not the
    target-currency drawdown. A leg that cannot be priced, or that overflows,
    refuses the whole minute instead of serving a partly converted pair.

    Args:
        overlay: The USD-denominated stocks of one qualified sample minute.
        minute: The grid minute whose close prices the conversion.
        valuation_ccy: Requested target currency.
        rates: Plane-qualified exact-minute closes.
        venues: Consumer-pinned oriented plane per pair.

    Returns:
        The restated overlay, or ``None`` when the minute cannot be proven.
    """
    converted: list[float] = []
    for amount in (overlay.cash, overlay.position_value):
        if amount is None:
            return None
        value = convert_amount(amount, "USD", valuation_ccy, minute, rates, venues)
        if value is None or not math.isfinite(value):
            return None
        converted.append(value)
    cash, position_value = converted
    equity = cash + position_value
    if not math.isfinite(equity):
        return None
    return PnlPointEquityOverlay(
        equity=equity,
        cash=cash,
        position_value=position_value,
        drawdown=None,
    )


def _convert_equity_overlay(
    result: _EquityOverlayResult,
    valuation_ccy: str,
    rates: FxRateMap,
    venues: FxVenueMap,
) -> _EquityOverlayResult:
    """Restate a USD overlay into the requested currency, minute by minute.

    Minutes without a proven close are dropped and counted, never approximated,
    so a partially convertible window serves the minutes it can prove and
    discloses the rest. An entirely unconvertible window degrades to the
    unsampled disclosure: claiming ``sampled`` while serving no stock would
    misreport coverage.

    Args:
        result: The resolved USD overlay and its disclosure.
        valuation_ccy: Requested target currency.
        rates: Plane-qualified exact-minute closes.
        venues: Consumer-pinned oriented plane per pair.

    Returns:
        The converted overlay result with its conversion disclosure.

    A restatement with no elected plane degrades to the unsampled disclosure even
    when some minute produced a value. ``convert_amount`` short-circuits an exact
    zero to ``0.0`` without consulting a rate, so a drained wallet converts every
    zero-equity minute on a pair that was never priced; serving that would emit a
    sampled coverage naming no plane, which the transport contract refuses ("a
    served converted coverage must name the plane it priced with") and which would
    surface as a 500 rather than an honest gap. Those zero minutes count as
    withheld because a short-circuit is not a proven price.
    """
    converted: dict[datetime, PnlPointEquityOverlay] = {}
    withheld = 0
    for minute, overlay in result.overlay.items():
        restated = _converted_point_overlay(overlay, minute, valuation_ccy, rates, venues)
        if restated is None:
            withheld += 1
            continue
        converted[minute] = restated
    plane = venues.get(currency_pair_key(valuation_ccy, "USD"))
    if not converted or plane is None:
        return _EquityOverlayResult(
            overlay=_EMPTY_EQUITY_OVERLAY_MAP,
            coverage=replace(
                _UNSAMPLED_EQUITY_COVERAGE,
                valuation_basis=valuation_ccy,
                converted_from="USD",
                conversion_withheld_minutes=withheld + len(converted),
            ),
        )
    coverage = replace(
        result.coverage,
        complete_minutes=len(converted),
        first_minute=min(converted),
        last_minute=max(converted),
        valuation_basis=valuation_ccy,
        converted_from="USD",
        conversion_rate_source=None if plane is None else _oriented_plane_label(plane),
        conversion_withheld_minutes=withheld,
        drawdown_withheld_reason="currency_basis_unsupported",
    )
    return _EquityOverlayResult(overlay=MappingProxyType(converted), coverage=coverage)


async def _load_overlay_samples(
    repo: Repository,
    request: _EquityOverlayRequest,
    query: PortfolioPnlSampleQuery,
) -> list[PortfolioPnlSampleRow]:
    """Load the complete samples at the minutes the series publishes.

    Args:
        repo: Repository providing the bounded sample reads.
        request: Requesting scope, window and published points.
        query: Exact sample predicate set.

    Returns:
        Complete samples in ascending minute order.
    """
    window_start = max(request.from_time, request.activation_t0)
    if request.granularity == "1m":
        return await repo.get_portfolio_pnl_samples(
            query, window_start, request.to_time, status="complete"
        )
    return await repo.get_portfolio_pnl_samples_at(
        query,
        [point.point_time for point in request.points if point.point_time >= window_start],
        status="complete",
    )


async def _resolve_equity_overlay(
    repo: Repository,
    request: _EquityOverlayRequest,
) -> _EquityOverlayResult:
    """Load the one bounded complete-sample read and fold it, when eligible (D13/R4).

    Only a current-truth scope is eligible; a historical read withholds the
    overlay without a read. The one sample read applies the exact R4 predicate set
    (active, ``point_kind='sample'``, exact scope, the USD anchor's epoch, the
    exact sample ``calc_version``, ``complete`` status) and withholds the
    outstanding correction suffix. It covers the published minutes only: the whole
    window for a 1m series, the bucket endpoints for a coarser one. The coverage
    disclosure and its fail-closed checks therefore judge exactly the samples the
    response can show.

    Samples exist in USD alone, so the query is always USD-scoped and a non-USD
    request is served by converting the folded overlay at each minute's proven
    close. The epoch must be the USD anchor's for exactly the same reason: the
    predicate set pairs ``valuation_ccy`` with ``epoch_public_id``, so scoping USD
    rows by the requested currency's own anchor epoch matches no stored sample at
    all and strands every non-USD basis permanently unsampled. That epoch is
    derived from the scope rather than read, because an anchor's epoch IS the
    ``uuid5`` identity of its ``wallet|mode|ccy`` scope; a USD request therefore
    derives precisely the epoch it already carries, and when no USD anchor exists
    the derived id simply matches nothing, so the read stays fail-closed rather
    than raising. A currency with no provable plane therefore yields the honest
    unsampled disclosure with its withheld-minute count rather than an error or
    a silently empty overlay.

    Decoupling the epoch from the requested currency also decouples it from that
    currency's activation, so the read's lower bound is clamped to the REQUESTING
    scope's ``t0``. A currency anchored later than USD would otherwise be served
    USD samples reaching back before it was ever activated, and
    ``_point_equity_overlays`` attaches an overlay on minute membership alone —
    the module states the opposite invariant, that "a pre-``t0`` grid point must
    never be valued from the seeded book". The values would be true wallet
    stocks, but the coverage span would claim minutes the scope cannot prove.
    """
    if not request.current_truth:
        return _UNSAMPLED_EQUITY_OVERLAY_RESULT
    query = PortfolioPnlSampleQuery(
        wallet_public_id=request.wallet_public_id,
        mode=request.mode,
        valuation_ccy=_USD_VALUATION_BASIS,
        epoch_public_id=portfolio_pnl_anchor_public_id(
            request.wallet_public_id,
            request.mode,
            _USD_VALUATION_BASIS,
        ),
        calc_version=PNL_SAMPLE_CALC_VERSION,
        require_reconciled=True,
    )
    samples = await _load_overlay_samples(repo, request, query)
    result = _build_equity_overlay(request, samples)
    if request.valuation_ccy == _USD_VALUATION_BASIS or not result.overlay:
        return result
    rates, venues = await _load_overlay_conversion(
        repo,
        request.valuation_ccy,
        frozenset(result.overlay),
        request.as_of,
    )
    return _convert_equity_overlay(result, request.valuation_ccy, rates, venues)


def _series_engine_options(options: PnlSeriesReplayOptions) -> PnlEngineOptions:
    """Select engine options using the snapshotter-only resolver binding rule.

    Only the snapshotter's pointwise read consults the calculation-version resolver.
    Every other read receives the explicit all-False ``PNL_ENGINE_OPTIONS_OFF`` constant.

    Args:
        options: Replay options identifying the snapshotter's pointwise read.

    Returns:
        The resolved pointwise profile or the shared all-off profile.
    """
    return (
        pnl_engine_options_for(_PNL_SAMPLE_CALC_VERSION)
        if options.pointwise_exact_fx
        else PNL_ENGINE_OPTIONS_OFF
    )


def _checkpoint_read_profile_supported(
    options: PnlSeriesReplayOptions,
    policy: PnlSeriesReadPolicy,
) -> bool:
    """Return whether the active read profile is pointwise exact FX without carry."""
    return options.pointwise_exact_fx and not policy.carry_valuation


def _require_resume_verified_horizon(
    resume: PnlCheckpointResume,
    as_of: datetime,
) -> tuple[PnlFxRatePlane, ...]:
    """Require verifier-stamped FX planes and exact horizon agreement on resume.

    Args:
        resume: Checkpoint resume state passed to the timeline read.
        as_of: Replay knowledge horizon used for the series read.

    Returns:
        The verifier-observed event-FX planes for ``as_of``.

    Raises:
        _CheckpointResumeFallbackError: With
            ``"checkpoint_verification_horizon_mismatch"`` when verification
            metadata is absent or belongs to a different horizon.
    """
    if (
        resume.verified_at is None
        or resume.verified_fx_planes is None
        or resume.verified_at != as_of
    ):
        raise _CheckpointResumeFallbackError("checkpoint_verification_horizon_mismatch")
    return resume.verified_fx_planes


def _enforce_checkpoint_resume_read_profile(
    options: PnlSeriesReplayOptions,
    policy: PnlSeriesReadPolicy,
    from_time: datetime,
    as_of: datetime,
) -> None:
    """Fall back softly unless read profile, window, and horizon match resume."""
    resume = options.checkpoint_resume
    if resume is None:
        return
    if not _checkpoint_read_profile_supported(options, policy):
        raise _CheckpointResumeFallbackError("checkpoint_ineligible")
    if (
        from_time.utcoffset() != timedelta(0)
        or from_time.replace(second=0, microsecond=0) <= resume.record.certificate.checkpoint_minute
    ):
        raise _CheckpointResumeFallbackError("checkpoint_ineligible")
    _require_resume_verified_horizon(resume, as_of)


def _activate_checkpoint_capture(
    options: PnlSeriesReplayOptions,
    policy: PnlSeriesReadPolicy,
    to_time: datetime,
) -> PnlCheckpointCaptureRequest | None:
    """Activate and return the optional capture request.

    Args:
        options: Replay options carrying the optional capture request and FX policy.
        policy: Series read policy controlling carry valuation.
        to_time: Requested checkpoint minute C.

    Returns:
        The activated or refused request, or ``None`` when capture was not requested.
    """
    request = options.checkpoint_capture
    if request is not None:
        request.activate(to_time, options.replay_generation_tip)
        if not _checkpoint_read_profile_supported(options, policy):
            request.refuse_read_policy()
    return request


async def _finalize_wallet_pnl_series(
    repo: Repository,
    result: PnlTimelineResult,
    assembly: _SeriesAssembly,
    *,
    public_read: bool,
) -> PnlWalletSeriesResult:
    """Apply public P&L coverage and attach the separately observed equity."""
    request = assembly.overlay_request
    if public_read and request.mode == "live":
        keeper_gap = await first_keeper_pnl_gap(
            repo, request.wallet_public_id, request.activation_t0, request.to_time, request.as_of
        )
        if keeper_gap is not None:
            result = _withhold_series_for_global_reason(
                result,
                PnlIncompletenessReasonEntry("fill_evidence_gap", "untrusted", "global", None),
                from_time=keeper_gap,
            )
    overlay = await _resolve_equity_overlay(repo, request)
    return PnlWalletSeriesResult(
        points=result.points,
        granularity=result.granularity,
        valuation_ccy=result.valuation_ccy,
        rate_sources=assembly.rate_sources,
        replay_metadata=assembly.replay_metadata,
        equity_overlay=overlay.overlay,
        equity_coverage=overlay.coverage,
        applied_annulments=assembly.applied_annulments,
        closing_checkpoint=result.closing_checkpoint,
        closing_checkpoint_refusal=result.closing_checkpoint_refusal,
        checkpoint_write=assembly.checkpoint_write,
        checkpoint_capture_refusal=assembly.checkpoint_capture_refusal,
        checkpoint_resume_fallback=assembly.checkpoint_resume_fallback,
    )


def _series_instrument_ids(
    anchor: _ResolvedPnlAnchor,
    replay: _SeriesReplayInputs,
    grid: _SeriesGrid,
) -> tuple[list[str], list[str], _SeriesGrid]:
    """Derive opening and combined instrument identities and settle the grid.

    Args:
        anchor: Parsed activation anchor with its opening pools.
        replay: Loaded accounting evidence for the requested series.
        grid: Window and valued minutes of the series.

    Returns:
        Opening instrument identities, the combined ordered identities, and the
        grid with the minutes this amount of work allows.
    """
    replayed_execution_rows = replay.replayed_execution_rows
    accrual_rows = replay.accrual_rows
    execution_instrument_ids = list(
        dict.fromkeys(row["instrument_public_id"] for row in replayed_execution_rows)
    )
    opening_instrument_ids = list(
        dict.fromkeys(pool.instrument_public_id for pool in anchor.opening.pools)
    )
    instrument_ids = list(
        dict.fromkeys(
            opening_instrument_ids
            + list(replay.carried_seen_instruments)
            + execution_instrument_ids
            + [row["instrument_public_id"] for row in accrual_rows]
        )
    )
    pool_keys = {(pool.instrument_public_id, pool.shard_key) for pool in anchor.opening.pools}
    pool_keys.update(replay.carried_pool_keys)
    pool_keys.update(
        (row["instrument_public_id"], row["shard_key"]) for row in replayed_execution_rows
    )
    pool_instruments = {instrument_public_id for instrument_public_id, _ in pool_keys}
    accrual_only_instruments = (
        set(replay.carried_seen_instruments) | {row["instrument_public_id"] for row in accrual_rows}
    ) - pool_instruments
    settled = grid.for_work(len(pool_keys) + len(accrual_only_instruments))
    return opening_instrument_ids, instrument_ids, settled


def _with_conversion_fx_minutes(
    event_requirements: _FxInstrumentRequirements,
    replay: _SeriesReplayInputs,
    context: _EventFxContext,
) -> _FxInstrumentRequirements:
    """Add every stateless conversion minute when the calculation version requests it.

    Args:
        event_requirements: Causal requirements from the ordinary or resumed event walk.
        replay: Loaded suffix execution and accrual inputs for the series read.
        context: Proven denominations, valuation currency, and ``5C.6`` flag.

    Returns:
        The unchanged causal requirements or their union with all conversion minutes.
    """
    if not context.request_all_conversion_minutes:
        return event_requirements
    return _merge_instrument_fx_minutes(
        event_requirements,
        _conversion_fx_minutes(
            replay.loaded_execution_rows,
            replay.accrual_rows,
            context,
        ),
    )


def _series_event_fx_minutes(
    trusted_replayed_rows: Sequence[PnlTimelineOpeningExecutionRow],
    replay: _SeriesReplayInputs,
    context: _EventFxContext,
    opening: TimelineOpening,
) -> _FxInstrumentRequirements:
    """Collect causal event FX minutes and, under 5C.6, all conversion minutes.

    Args:
        trusted_replayed_rows: Price-provenance-trusted rows through ``to_time``.
        replay: Loaded suffix execution and accrual inputs for the series read.
        context: Proven denominations, valuation currency, and ``5C.6`` flag.
        opening: Rebased durable shard pools active before the suffix.

    Returns:
        Exact event FX minutes grouped by instrument and unordered currency pair.
    """
    event_requirements = _event_fx_minutes(
        trusted_replayed_rows,
        replay.accrual_rows,
        context,
        opening,
    )
    return _with_conversion_fx_minutes(event_requirements, replay, context)


async def _offload_series_valuation(
    valuation: Callable[[], tuple[PnlTimelineResult, tuple[PnlFxRateSource, ...]]],
) -> tuple[PnlTimelineResult, tuple[PnlFxRateSource, ...]]:
    """Finish a running worker before propagating caller cancellation.

    A worker cannot be stopped by cancelling its async waiter. Waiting for its
    completion keeps request-local FX and timing contexts alive and prevents a
    stopped snapshotter from leaving valuation work behind its service task.

    Args:
        valuation: Synchronous computation over already-loaded evidence only.

    Returns:
        The unchanged valuation and its FX-source identities.

    Raises:
        asyncio.CancelledError: After the worker finishes when its caller stops.
    """
    worker = asyncio.create_task(asyncio.to_thread(valuation))
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(worker)
            break
        except asyncio.CancelledError:
            if worker.cancelled():
                raise
            cancelled = True
        except Exception:
            if cancelled:
                raise asyncio.CancelledError from None
            raise
    if cancelled:
        raise asyncio.CancelledError
    return result


async def _capture_symbol_refs_before_replay(
    repo: Repository,
    options: PnlSeriesReplayOptions,
    instrument_ids: Sequence[str],
    as_of: datetime,
) -> None:
    """Capture engine-seen symbol references immediately before the replay read.

    Args:
        repo: Repository providing symbol references.
        options: Replay options carrying the optional capture request.
        instrument_ids: Engine-seen opening, applied-execution, and accrual instruments.
        as_of: Generation knowledge horizon.
    """
    request = options.checkpoint_capture
    if request is None or not request.active:
        return
    await request.capture_symbol_refs(repo, sorted(set(instrument_ids)), as_of)


async def _capture_event_fx_before_replay(
    repo: Repository,
    options: PnlSeriesReplayOptions,
    event_requirements: Mapping[str, _FxMinuteRequirements],
    as_of: datetime,
) -> None:
    """Capture event-only FX evidence immediately before replay FX loading.

    Args:
        repo: Repository providing FX certificate evidence.
        options: Replay options carrying the optional capture request.
        event_requirements: Exact event-only conversion requirements.
        as_of: Generation knowledge horizon.
    """
    request = options.checkpoint_capture
    if request is not None and request.active:
        await request.capture_event_fx(repo, event_requirements, as_of)


async def _load_wallet_series_fx(
    repo: Repository,
    request: _FxRequest,
    options: PnlSeriesReplayOptions,
    policy: PnlSeriesReadPolicy,
) -> _SeriesFxEvidence:
    """Capture event-FX fingerprints, then load the unchanged replay FX evidence.

    Args:
        repo: Repository providing FX evidence.
        request: Complete merged FX requirement request.
        options: Replay options carrying capture and exactness policies.
        policy: Read policy controlling carried valuation.

    Returns:
        The loaded series FX evidence.
    """
    await _capture_event_fx_before_replay(
        repo,
        options,
        request.event_requirements,
        request.as_of,
    )
    return await _load_series_fx(
        repo,
        request,
        carry_valuation=policy.carry_valuation,
        pointwise_exact_fx=options.pointwise_exact_fx,
    )


def _validate_loaded_event_fx_planes(
    resume: PnlCheckpointResume,
    fx_evidence: _SeriesFxEvidence,
    verified_planes: tuple[PnlFxRatePlane, ...],
) -> None:
    """Detect unexpected prefix event-FX planes already observed during FX loading."""
    certificate = resume.record.certificate
    opens = set(certificate.consumed_fx_open_ats)
    pairs = {currency_pair_key(first, second) for first, second in certificate.consumed_fx_pairs}
    known_planes = set(verified_planes)
    for plane, minutes in fx_evidence.coverage_by_plane.items():
        if plane in known_planes or currency_pair_key(plane[0], plane[1]) not in pairs:
            continue
        if any(minute - timedelta(minutes=1) in opens for minute in minutes):
            raise _CheckpointResumeFallbackError("checkpoint_event_fx_exchanges_changed")


async def _validate_resume_event_fx_candles(
    repo: Repository,
    resume: PnlCheckpointResume | None,
    fx_evidence: _SeriesFxEvidence,
    as_of: datetime,
) -> None:
    """Fall back cold if prefix event-FX candles commit between verify and FX load."""
    if resume is None:
        return
    planes = _require_resume_verified_horizon(resume, as_of)
    certificate = resume.record.certificate
    opens = certificate.consumed_fx_open_ats
    if not opens:
        return
    _validate_loaded_event_fx_planes(resume, fx_evidence, planes)
    total = await repo.get_pnl_event_fx_candle_fingerprint(planes, opens, as_of)
    if total != certificate.event_fx_candles_fingerprint:
        raise _CheckpointResumeFallbackError("checkpoint_event_fx_candles_changed")


@dataclass(frozen=True, slots=True)
class _SeriesFxBaseAnchorInputs:
    """Bounded series state needed to load direct FX plus base-asset anchor books."""

    fx_request: _FxRequest
    replay: _SeriesReplayInputs
    market_refs: _SeriesMarketRefs
    mark_candles: Sequence[PnlTimelineCandleRow]
    from_time: datetime
    to_time: datetime
    options: PnlSeriesReplayOptions
    policy: PnlSeriesReadPolicy


async def _load_series_fx_with_base_anchors(
    repo: Repository,
    inputs: _SeriesFxBaseAnchorInputs,
) -> tuple[_SeriesFxEvidence, _FxInstrumentRequirements, dict[str, InstrumentBaseAnchor]]:
    """Load direct series FX, augmenting quote legs and Leg-1 candles only when needed.

    A coarse series holds bars at its published minutes only, so its Leg-1 closes
    at event minutes are always read separately.
    """
    event_requirements: _FxInstrumentRequirements = {
        instrument_public_id: dict(pairs)
        for instrument_public_id, pairs in inputs.fx_request.event_requirements.items()
    }
    fx_evidence = await _load_and_validate_series_fx(
        repo,
        inputs.fx_request,
        inputs.options,
        inputs.policy,
        inputs.market_refs.trusted_refs,
    )
    existing_requirements = _merge_instrument_fx_minutes(
        inputs.fx_request.mark_requirements,
        event_requirements,
    )
    needed_leg1 = unresolved_base_asset_minutes(
        UnresolvedBaseAssetRequest(
            execution_rows=inputs.replay.replayed_execution_rows,
            accrual_rows=inputs.replay.accrual_rows,
            anchor_ref_by_instrument=inputs.market_refs.anchor_ref_by_instrument,
            valuation_ccy=inputs.fx_request.valuation_ccy,
        ),
        fx_evidence,
    )
    coarse = inputs.fx_request.coarse_minutes is not None
    base_anchors = await load_base_asset_anchor_books(
        repo,
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument=inputs.market_refs.anchor_ref_by_instrument,
            mark_candles=() if coarse else inputs.mark_candles,
            trusted_mark_instruments=frozenset(
                ()
                if coarse
                else (ref["instrument_public_id"] for ref in inputs.market_refs.trusted_refs)
            ),
            mark_from_time=inputs.from_time,
            mark_to_time=inputs.to_time,
            as_of=inputs.fx_request.as_of,
            carry_valuation=inputs.policy.carry_valuation,
        ),
        needed_leg1,
    )
    extra_quote_fx = resolved_leg2_fx_requirements(
        needed_leg1,
        base_anchors,
        existing_requirements,
        inputs.fx_request.valuation_ccy,
    )
    if extra_quote_fx:
        event_requirements = _merge_instrument_fx_minutes(event_requirements, extra_quote_fx)
        fx_evidence = await _load_and_validate_series_fx(
            repo,
            replace(inputs.fx_request, event_requirements=event_requirements),
            inputs.options,
            inputs.policy,
            inputs.market_refs.trusted_refs,
        )
    return fx_evidence, event_requirements, base_anchors


def _merge_series_rate_sources(
    used_planes: Iterable[tuple[FxPairKey, PnlFxRatePlane]],
    used_anchor_sources: Iterable[PnlFxRateSource],
    valuation_ccy: str,
) -> tuple[PnlFxRateSource, ...]:
    """Return canonically ordered unique rate sources across direct FX and base anchors."""
    sources = {
        PnlFxRateSource(
            source_currency=second if first == valuation_ccy else first,
            valuation_currency=valuation_ccy,
            base_currency=base_currency,
            quote_currency=quote_currency,
            exchange=exchange,
        )
        for (first, second), (base_currency, quote_currency, exchange) in used_planes
    } | set(used_anchor_sources)
    return tuple(
        sorted(
            sources,
            key=lambda source: (
                source.source_currency,
                source.valuation_currency,
                source.base_currency,
                source.quote_currency,
                source.exchange,
            ),
        )
    )


def _stamp_base_anchor_mark_evidence(
    converted: TimelineExecution,
    marked: TimelineExecution,
) -> TimelineExecution:
    """Preserve mark-evidence refusal when a Leg-1 instrument candle valued the fee."""
    return (
        replace(marked, conversion_uses_mark_evidence=True)
        if converted.conversion_uses_mark_evidence
        else marked
    )


def _stamp_accrual_base_anchor_mark_evidence(
    converted: TimelineAccrual,
    marked: TimelineAccrual,
) -> TimelineAccrual:
    """Preserve mark-evidence refusal when a Leg-1 instrument candle valued the accrual."""
    return (
        replace(marked, conversion_uses_mark_evidence=True)
        if converted.conversion_uses_mark_evidence
        else marked
    )


@dataclass(frozen=True, slots=True)
class _SeriesEventConversionInputs:
    """Already-loaded series inputs required to value executions and accruals."""

    replay: _SeriesReplayInputs
    market_refs: _SeriesMarketRefs
    fx_evidence: _SeriesFxEvidence
    base_anchors: Mapping[str, InstrumentBaseAnchor]
    event_requirements: _FxInstrumentRequirements
    valuation_ccy: str


def _convert_series_events(
    inputs: _SeriesEventConversionInputs,
) -> tuple[list[TimelineExecution], list[TimelineAccrual], set[PnlFxRateSource]]:
    """Convert loaded executions and accruals while collecting consumed Leg-1 sources."""
    reset_pnl_fx_execution_order()
    used_anchor_sources: set[PnlFxRateSource] = set()
    replayed_exec_ids = {id(row) for row in inputs.replay.replayed_execution_rows}
    executions = [
        _stamp_base_anchor_mark_evidence(
            converted_exec := _convert_timeline_execution(
                row,
                _ExecutionConversionParams(
                    valuation_ccy=inputs.valuation_ccy,
                    rates=inputs.fx_evidence.book,
                    base_asset=inputs.market_refs.base_by_instrument.get(
                        row["instrument_public_id"]
                    ),
                    price_currency=inputs.market_refs.quote_by_instrument.get(
                        row["instrument_public_id"]
                    ),
                    venues=inputs.fx_evidence.venues_at(
                        row["instrument_public_id"], _rate_minute(row["timestamp"])
                    ),
                    base_anchor=(
                        inputs.base_anchors.get(row["instrument_public_id"])
                        if id(row) in replayed_exec_ids
                        else None
                    ),
                    used_anchor_sources=(
                        used_anchor_sources if id(row) in replayed_exec_ids else None
                    ),
                    observed_direct_pairs=inputs.fx_evidence.observed_direct_pairs,
                ),
            ),
            _execution_with_conversion_mark_evidence(
                converted_exec,
                row,
                inputs.market_refs.quote_by_instrument.get(row["instrument_public_id"]),
                inputs.event_requirements,
                inputs.valuation_ccy,
            ),
        )
        for row in inputs.replay.loaded_execution_rows
    ]
    accruals = [
        _stamp_accrual_base_anchor_mark_evidence(
            converted_acc := _convert_timeline_accrual(
                row,
                _AccrualConversionParams(
                    valuation_ccy=inputs.valuation_ccy,
                    rates=inputs.fx_evidence.book,
                    venues=inputs.fx_evidence.venues_at(
                        row["instrument_public_id"], _rate_minute(row["accrued_at"])
                    ),
                    base_anchor=inputs.base_anchors.get(row["instrument_public_id"]),
                    used_anchor_sources=used_anchor_sources,
                    observed_direct_pairs=inputs.fx_evidence.observed_direct_pairs,
                ),
            ),
            _accrual_with_conversion_mark_evidence(
                converted_acc,
                row,
                inputs.event_requirements,
                inputs.valuation_ccy,
            ),
        )
        for row in inputs.replay.accrual_rows
    ]
    return executions, accruals, used_anchor_sources


async def _load_and_validate_series_fx(
    repo: Repository,
    request: _FxRequest,
    options: PnlSeriesReplayOptions,
    policy: PnlSeriesReadPolicy,
    trusted_refs: Sequence[InstrumentSymbolRefRow],
) -> _SeriesFxEvidence:
    """Load series FX evidence and enforce election and candle stability on resume."""
    fx_evidence = await _load_wallet_series_fx(repo, request, options, policy)
    _validate_resume_fx_election(
        options.checkpoint_resume,
        _ResumeFxElectionInputs(
            event_requirements=request.event_requirements,
            mark_requirements=request.mark_requirements,
            fx_evidence=fx_evidence,
            trusted_refs=trusted_refs,
            identity_planes=request.identity_planes,
            valuation_ccy=request.valuation_ccy,
            pointwise_exact_fx=options.pointwise_exact_fx,
        ),
    )
    await _validate_resume_event_fx_candles(
        repo,
        options.checkpoint_resume,
        fx_evidence,
        request.as_of,
    )
    return fx_evidence


def _opening_pool_provenance_lost(
    resume: PnlCheckpointResume,
    market_refs: _SeriesMarketRefs,
    refs: Sequence[InstrumentSymbolRefRow],
    opening_t0: datetime,
) -> bool:
    """Return whether an opening-pool instrument trusted at C lost its ref by the horizon."""
    cutoff = max(opening_t0, resume.record.certificate.checkpoint_minute)
    prefix_spans = {
        pool.instrument_public_id: (opening_t0, cutoff) for pool in resume.bundle.engine_state.pools
    }
    if not prefix_spans:
        return False
    prefix_opening_refs, _ = _partition_series_price_refs(prefix_spans, refs)
    return any(
        ref["instrument_public_id"] not in market_refs.quote_by_instrument
        for ref in prefix_opening_refs
    )


def _validate_resume_price_provenance(
    resume: PnlCheckpointResume | None,
    market_refs: _SeriesMarketRefs,
    refs: Sequence[InstrumentSymbolRefRow],
    opening_t0: datetime,
) -> None:
    """Fall back when suffix or deferred rows invalidate a carried price-reference proof.

    Args:
        resume: Verified checkpoint resume state, or null on an anchor replay.
        market_refs: Current-read trusted quotes and provenance failure reasons.
        refs: Symbol references loaded for the resumed horizon.
        opening_t0: Activation opening boundary.

    Raises:
        _CheckpointResumeFallbackError: With ``"checkpoint_price_provenance_changed"``
            when an instrument carried from the prefix becomes provenance-unproven.
    """
    if resume is None:
        return
    if _opening_pool_provenance_lost(resume, market_refs, refs, opening_t0):
        raise _CheckpointResumeFallbackError("checkpoint_price_provenance_changed")
    captured_untrusted = {
        entry.instrument_public_id: {item.reason for item in entry.reasons}
        for entry in resume.bundle.engine_state.untrusted_reasons_by_instrument
    }
    checked_instruments = {
        pool.instrument_public_id for pool in resume.bundle.engine_state.pools
    } | set(resume.bundle.price_ref_spans_by_instrument)
    for instrument_public_id in checked_instruments:
        reasons = market_refs.untrusted_price_reasons_by_instrument.get(instrument_public_id, ())
        if (
            "execution_price_provenance_unproven" in reasons
            and "execution_price_provenance_unproven"
            not in captured_untrusted.get(instrument_public_id, ())
        ):
            raise _CheckpointResumeFallbackError("checkpoint_price_provenance_changed")


def _series_display_identities(
    replay: _SeriesReplayInputs,
    opening: TimelineOpening,
    refs: Sequence[InstrumentSymbolRefRow],
    *,
    resuming: bool,
) -> tuple[dict[str, tuple[datetime, datetime]], dict[str, tuple[str, str]]]:
    """Compute merged display spans and resolved display identities for one series read.

    Args:
        replay: Loaded series execution and accrual inputs.
        opening: Anchor opening state.
        refs: Suffix and opening symbol reference rows.
        resuming: Whether execution replays from a verified checkpoint resume state.

    Returns:
        Merged activity spans and display symbol identities by instrument ID.
    """
    display_activity_spans = merge_resume_spans(
        replay.carried_display_spans,
        _series_display_activity_spans(
            TimelineOpening(pools=(), t0=opening.t0) if resuming else opening,
            replay.reference_execution_rows,
            replay.reference_accrual_rows,
        ),
    )
    return display_activity_spans, _instrument_display_identities(display_activity_spans, refs)


@pnl_read_stage("series")
async def build_wallet_pnl_series(
    repo: Repository,
    wallet_public_id: str,
    mode: str,
    from_time: datetime,
    to_time: datetime,
    granularity: str,
    as_of: datetime,
    valuation_ccy: str = "USD",
    *,
    policy: PnlSeriesReadPolicy = _DEFAULT_READ_POLICY,
    options: PnlSeriesReplayOptions = _NO_SERIES_REPLAY_OPTIONS,
) -> PnlWalletSeriesResult:
    """Reconstruct one wallet/mode scope's Net-P&L-since-activation series.

    Loads the visible durable activation anchor, captures one exact current
    execution prefix, filters the per-exchange suffix above the frozen
    watermarks, and seeds the shard-aware pure builder from rebased opening
    pools. Historical requests never create an absent anchor and return an
    honest empty series. Durable fill gaps and suffix rows whose timestamp is at
    or before t0 globally withhold the result.

    The Phase-5B observed-equity overlay is disclosed ONLY when
    ``policy.current_truth`` is set — a live current-truth read. That capability
    is independent of ``policy.allow_anchor_creation``: permitting anchor creation
    never, by itself, attaches present-epoch equity (B1), so the snapshotter and
    every historical caller leave ``current_truth`` at its safe-by-default OFF.

    Args:
        repo: Repository providing the scope reads and candle marks.
        wallet_public_id: Wallet scope to reconstruct.
        mode: Trading mode scope (``live``, ``paper``).
        from_time: Inclusive series window start.
        to_time: Inclusive series window end.
        granularity: One of ``'1m'``, ``'5m'``, ``'1h'``, ``'1d'``.
        as_of: Effective knowledge horizon for the execution commit watermark,
            accrual SCD2 versions, and candle SCD2 versions.
        valuation_ccy: Currency the series components are expressed in.
        policy: Anchor-mutation permission (``allow_anchor_creation``) and the
            independent, safe-by-default OFF money-disclosure grant
            (``current_truth``) that alone unlocks the equity overlay. Historical
            routes pass neither capability; the snapshotter permits no overlay.
        options: Optional replay inputs (D3). Its ``preloaded_evidence`` supplies
            the marker endpoint's anchor read and request prefix so neither durable
            boundary read is issued twice; its ``baseline_watermarks`` supplies the
            caller's persisted per-exchange watermark map (R3) so, when the scope
            has a post-activation window, the result carries typed replay metadata.
            The snapshotter supplies a frozen cut to recertify one generation's
            exact physical execution coordinates at the original horizon.

    Returns:
        The built :class:`PnlTimelineResult` at the requested granularity.

    Raises:
        PnlTimelineWorkBudgetError: When the raw minute span, or valued points
            times instruments, is above :data:`PNL_TIMELINE_MAX_WORK_UNITS`.
        PnlFrozenReplayEvidenceChangedError: When a frozen execution cut has a
            different certified annulment manifest.
        ValueError: When granularity is unsupported or the requested policy
            conflicts with a frozen execution cut.
    """
    with pnl_read_phase("series_anchor"):
        _validate_frozen_replay_policy(options, policy, to_time, as_of)
        engine_options = _series_engine_options(options)
        capture_request = _activate_checkpoint_capture(options, policy, to_time)
        wallet_public_id = normalize_portfolio_pnl_wallet_public_id(wallet_public_id)
        grid = _series_grid(from_time, to_time, granularity, policy)
        anchor_load = await _load_or_create_anchor(
            repo,
            _AnchorLoadRequest(
                scope=_AnchorScope(
                    wallet_public_id=wallet_public_id,
                    mode=mode,
                    valuation_ccy=valuation_ccy,
                    activation_time=as_of.replace(second=0, microsecond=0),
                    knowledge_horizon=as_of,
                    requested_horizon=None if policy.current_truth_horizon else as_of,
                    requested_activation_horizon=(
                        None
                        if policy.current_truth_horizon
                        else as_of.replace(second=0, microsecond=0)
                    ),
                ),
                allow_anchor_creation=policy.allow_anchor_creation,
                preloaded_evidence=options.preloaded_evidence,
            ),
        )
        anchor = anchor_load.anchor
        if anchor is None:
            return _empty_pnl_series(granularity, valuation_ccy)
        if to_time < anchor.opening.t0:
            return _preactivation_pnl_series(
                anchor,
                from_time,
                to_time,
                granularity,
                valuation_ccy,
            )
    try:
        _enforce_checkpoint_resume_read_profile(options, policy, from_time, as_of)
        with pnl_read_phase("series_replay"):
            replay = await _load_series_replay_inputs(repo, anchor_load, to_time, options)
            replay_metadata = await _series_replay_metadata(
                repo, anchor_load, replay, options, (from_time, to_time)
            )
            if options.metadata_only:
                return _metadata_only_pnl_series(
                    granularity,
                    valuation_ccy,
                    replay_metadata,
                    replay.applied_annulments,
                )
            opening_instrument_ids, instrument_ids, grid = _series_instrument_ids(
                anchor, replay, grid
            )
        with pnl_read_phase("series_market_data"):
            await _capture_symbol_refs_before_replay(
                repo,
                options,
                instrument_ids,
                as_of,
            )
            refs = (
                await repo.get_instrument_symbol_refs(instrument_ids, as_of)
                if instrument_ids
                else []
            )
            market_refs = _partition_series_market_refs(
                refs,
                opening_instrument_ids,
                instrument_ids,
                replay,
                anchor.opening.t0,
            )
            _validate_resume_price_provenance(
                options.checkpoint_resume,
                market_refs,
                refs,
                anchor.opening.t0,
            )
            mark_candles = await _load_series_mark_candles(
                repo, market_refs.trusted_refs, grid, as_of
            )
        with pnl_read_phase("series_requirements"):
            trusted_replayed_rows = [
                row
                for row in replay.replayed_execution_rows
                if row["instrument_public_id"] in market_refs.quote_by_instrument
            ]
            display_activity_spans, display_identities = _series_display_identities(
                replay,
                anchor.opening,
                refs,
                resuming=replay.checkpoint_minute is not None,
            )
            (
                mark_requirements,
                event_requirements,
                mark_carry,
                identity_planes,
            ) = await _series_requirement_plan(
                repo,
                _SeriesRequirementInput(
                    replay=replay,
                    trusted_replayed_rows=trusted_replayed_rows,
                    mark_request=_MarkCarryRequest(
                        candles=mark_candles,
                        execution_rows=replay.loaded_execution_rows,
                        fx_context=_EventFxContext(
                            base_by_instrument=market_refs.base_by_instrument,
                            quote_by_instrument=market_refs.quote_by_instrument,
                            valuation_ccy=valuation_ccy,
                            request_all_conversion_minutes=(
                                engine_options.request_all_conversion_minutes
                            ),
                        ),
                        base_by_instrument=market_refs.base_by_instrument,
                        quote_by_instrument=market_refs.quote_by_instrument,
                        refs=market_refs.trusted_refs,
                        valuation_ccy=valuation_ccy,
                        from_time=from_time,
                        to_time=to_time,
                        opening=replay.validated_opening or anchor.opening,
                        as_of=as_of,
                        coarse_minutes=grid.coarse_minutes,
                    ),
                    options=options,
                    policy=policy,
                    opening=replay.validated_opening or anchor.opening,
                ),
            )
        fx_evidence, event_requirements, base_anchors = await _load_series_fx_with_base_anchors(
            repo,
            _SeriesFxBaseAnchorInputs(
                fx_request=_FxRequest(
                    mark_requirements=mark_requirements,
                    event_requirements=event_requirements,
                    identity_planes=identity_planes,
                    as_of=as_of,
                    valuation_ccy=valuation_ccy,
                    carried_mark_requirements=mark_carry.fx_requirements,
                    coarse_minutes=grid.coarse_minutes,
                    ballot_minutes=grid.ballot_minutes,
                ),
                replay=replay,
                market_refs=market_refs,
                mark_candles=mark_candles,
                from_time=from_time,
                to_time=to_time,
                options=options,
                policy=policy,
            ),
        )
    except _CheckpointResumeFallbackError as error:
        fallback = await build_wallet_pnl_series(
            repo,
            wallet_public_id,
            mode,
            from_time,
            to_time,
            granularity,
            as_of,
            valuation_ccy,
            policy=policy,
            options=replace(
                options,
                checkpoint_capture=None,
                checkpoint_resume=None,
            ),
        )
        return replace(
            fallback,
            checkpoint_resume_fallback=error.reason,
        )

    global_reasons, engine_opening = _series_valuation_context(
        options.checkpoint_resume,
        replay,
        anchor,
    )

    def value_series() -> tuple[PnlTimelineResult, tuple[PnlFxRateSource, ...]]:
        """Value already-loaded evidence without touching the async repository.

        Returns:
            The unchanged timeline and its disclosed FX-source identities.
        """
        with (
            pnl_read_phase("series_valuation"),
            pnl_fx_conversion_scope(mark_requirements, to_time),
        ):
            marks, mark_evidence = _series_mark_evidence(
                mark_candles,
                _MarkValuation(
                    market_refs.quote_by_instrument,
                    valuation_ccy,
                    fx_evidence.book,
                    fx_evidence.planes_by_instrument,
                    fx_evidence.planes_by_instrument_minute,
                ),
                mark_carry,
                anchor.marks,
                carry_valuation=policy.carry_valuation,
            )
            executions, accruals, used_anchor_sources = _convert_series_events(
                _SeriesEventConversionInputs(
                    replay=replay,
                    market_refs=market_refs,
                    fx_evidence=fx_evidence,
                    base_anchors=base_anchors,
                    event_requirements=event_requirements,
                    valuation_ccy=valuation_ccy,
                )
            )
            window = TimelineWindow(
                from_time=from_time,
                to_time=to_time,
                granularity=granularity,
                valuation_ccy=valuation_ccy,
                recovery_budget_per_point=options.replay_generation_tip is not None,
                capture_checkpoint=(capture_request is not None and capture_request.active),
                compensated_unrealized_fallback=engine_options.compensated_unrealized_fallback,
                public_read=policy.public_read,
            )
            result = _timed_build_pnl_timeline(
                executions,
                accruals,
                marks,
                window,
                opening=engine_opening,
                lineage=replay.lineage,
                untrusted_price_reasons_by_instrument=(
                    market_refs.untrusted_price_reasons_by_instrument
                ),
                mark_evidence=mark_evidence,
            )
            _record_carry_timing(result.points, carry_valuation=policy.carry_valuation)
            for global_reason in global_reasons:
                result = _withhold_series_for_global_reason(
                    result,
                    global_reason,
                    capture_requested=(capture_request is not None and capture_request.active),
                )
            result = _with_instrument_display_identities(
                result,
                display_identities,
            )
            rate_sources = _merge_series_rate_sources(
                fx_evidence.used_planes,
                used_anchor_sources,
                valuation_ccy,
            )
            if options.checkpoint_resume is not None:
                rate_sources = _resume_rate_sources(rate_sources, options.checkpoint_resume)
        return result, rate_sources

    result, rate_sources = (
        await _offload_series_valuation(value_series)
        if options.offload_valuation
        else value_series()
    )
    checkpoint_write, capture_refusal = capture_checkpoint_write(
        PnlCheckpointCaptureFinalization(
            request=capture_request,
            result=result,
            global_reasons=global_reasons,
            event_requirements=event_requirements,
            fx_evidence=fx_evidence,
            valuation_ccy=valuation_ccy,
            reference_execution_rows=replay.reference_execution_rows,
            display_activity_spans=display_activity_spans,
            checkpoint_minute=to_time,
            as_of=as_of,
            timeline_calc_version=PNL_TIMELINE_CALC_VERSION,
            trusted_refs=market_refs.trusted_refs,
            coverage_by_plane=fx_evidence.coverage_by_plane,
        )
    )
    with pnl_read_phase("series_overlay"):
        return await _finalize_wallet_pnl_series(
            repo,
            result,
            _SeriesAssembly(
                rate_sources=rate_sources,
                replay_metadata=replay_metadata,
                applied_annulments=replay.applied_annulments,
                overlay_request=_EquityOverlayRequest(
                    wallet_public_id=wallet_public_id,
                    mode=mode,
                    valuation_ccy=valuation_ccy,
                    epoch_public_id=anchor.row["epoch_public_id"],
                    activation_t0=anchor.opening.t0,
                    from_time=from_time,
                    to_time=to_time,
                    current_truth=policy.current_truth and not global_reasons,
                    as_of=as_of,
                    points=result.points,
                    granularity=granularity,
                ),
                checkpoint_write=checkpoint_write,
                checkpoint_capture_refusal=capture_refusal,
            ),
            public_read=policy.public_read,
        )


def _fill_marker(
    row: PnlTimelineExecutionRow,
    trusted_price_instruments: set[str],
) -> PnlFillMarker:
    """Project one execution row into a fill marker."""
    return PnlFillMarker(
        marker_time=row["timestamp"],
        instrument_public_id=row["instrument_public_id"],
        side=row["side"],
        size=row["size"],
        price=(
            row["price"]
            if row["instrument_public_id"] in trusted_price_instruments
            and is_positive_finite(row["price"])
            else None
        ),
        execution_public_id=row["public_id"],
        order_public_id=row["order_public_id"],
        status=row["status"],
    )


def _signal_marker(
    row: PnlTimelineSignalMarkerRow,
    trusted_price_instruments: set[str],
) -> PnlSignalMarker:
    """Project one signal row without inferring existence from fills alone."""
    outcome: Literal["executed", "no_fill"] = "executed" if row["has_execution"] else "no_fill"
    return PnlSignalMarker(
        marker_time=row["fired_at"],
        instrument_public_id=row["instrument_public_id"],
        side=row["side"],
        strategy_name=row["strategy_name"],
        strength=row["strength"],
        reason=row["reason"],
        price=(
            row["price"]
            if row["instrument_public_id"] in trusted_price_instruments
            and is_positive_finite(row["price"])
            else None
        ),
        signal_public_id=row["public_id"],
        outcome=outcome,
        status=outcome,
    )


def _payload_string(row: PnlTimelineAiDecisionMarkerRow, key: str) -> str | None:
    """Return one event-payload string without coercing arbitrary JSON."""
    value = row["payload"].get(key)
    return value if isinstance(value, str) else None


def _ai_decision_marker(row: PnlTimelineAiDecisionMarkerRow) -> PnlAiDecisionMarker:
    """Project one AI decision, preserving reject and no-fill outcomes."""
    decision = _payload_string(row, "decision")
    if decision == "reject" or row["new_status"] == "resolved_rejected":
        outcome: Literal["executed", "rejected", "no_fill"] = "rejected"
    elif row["has_execution"]:
        outcome = "executed"
    else:
        outcome = "no_fill"
    return PnlAiDecisionMarker(
        marker_time=row["occurred_at"],
        instrument_public_id=row["instrument_public_id"],
        strategy_public_id=row["strategy_public_id"],
        review_public_id=row["review_public_id"],
        event_public_id=row["event_public_id"],
        decision=decision,
        rationale=_payload_string(row, "rationale"),
        outcome=outcome,
        status=row["new_status"],
    )


def _marker_source_public_id(marker: PnlTimelineMarker) -> str:
    """Return the source identity used to break marker-order ties."""
    if isinstance(marker, PnlFillMarker):
        return marker.execution_public_id
    if isinstance(marker, PnlSignalMarker):
        return marker.signal_public_id
    return marker.event_public_id


def _marker_sort_key(marker: PnlTimelineMarker) -> tuple[datetime, str, str]:
    """Build the deterministic chronological marker ordering key."""
    return marker.marker_time, marker.kind, _marker_source_public_id(marker)


@pnl_read_stage("timeline")
async def build_wallet_pnl_timeline(
    repo: Repository,
    wallet_public_id: str,
    mode: str,
    from_time: datetime,
    to_time: datetime,
    granularity: str,
    as_of: datetime,
    valuation_ccy: str = "USD",
    *,
    policy: PnlSeriesReadPolicy = _DEFAULT_READ_POLICY,
) -> PnlWalletTimelineResult:
    """Build a wallet series plus independently sourced decision markers.

    The execution prefix is loaded once and reused by the existing series
    builder. Signals and append-only AI decision events are read independently,
    which retains declined decisions and signals that never reached an order.
    The marker overlay intentionally remains active for a wholly pre-activation
    window and for historical horizons where no anchor was yet visible.
    Therefore the exact prefix remains required in both cases: an unprovable
    prefix refuses the marker endpoint instead of silently omitting fills or
    misclassifying signal outcomes, while the series-only endpoint can still
    return its honest pre-activation or empty result.
    Each independent marker read asks for ``limit + 1`` newest rows. All marker
    kinds are merged by ``(time, kind, source id)``; if the combined set exceeds
    the public cap, only the latest markers remain and ``markers_truncated`` is
    set so the omission is never silent.

    Args:
        repo: Repository providing series inputs and marker reads.
        wallet_public_id: Wallet scope to reconstruct.
        mode: Trading mode scope.
        from_time: Inclusive series and marker window start.
        to_time: Inclusive series and marker window end.
        granularity: Requested P&L point granularity.
        as_of: Effective knowledge horizon shared by the series, signals, and
            AI decision reads.
        valuation_ccy: Currency the series components are expressed in.
        policy: Anchor-mutation permission and the independent, safe-by-default
            OFF ``current_truth`` grant that alone unlocks the equity overlay,
            forwarded unchanged to the series builder.

    Returns:
        The existing P&L series and its capped marker overlay.

    Raises:
        PnlTimelineWorkBudgetError: When the series work budget is exceeded.
        ValueError: When the pure builder rejects the requested window.
    """
    wallet_public_id = normalize_portfolio_pnl_wallet_public_id(wallet_public_id)
    scope = _validated_anchor_scope(
        _AnchorScope(
            wallet_public_id=wallet_public_id,
            mode=mode,
            valuation_ccy=valuation_ccy,
            activation_time=as_of.replace(second=0, microsecond=0),
            knowledge_horizon=as_of,
            requested_horizon=None if policy.current_truth_horizon else as_of,
            requested_activation_horizon=(
                None if policy.current_truth_horizon else as_of.replace(second=0, microsecond=0)
            ),
        )
    )
    preloaded_evidence = await _load_timeline_read_evidence(
        repo,
        scope,
        policy.allow_anchor_creation,
    )
    execution_rows = preloaded_evidence.request_prefix["executions"]
    series = await build_wallet_pnl_series(
        repo,
        wallet_public_id,
        mode,
        from_time,
        to_time,
        granularity,
        as_of,
        valuation_ccy=valuation_ccy,
        policy=policy,
        options=PnlSeriesReplayOptions(preloaded_evidence=preloaded_evidence),
    )
    read_limit = PNL_TIMELINE_MARKER_LIMIT + 1
    signal_rows = await repo.get_pnl_timeline_signals(
        wallet_public_id,
        mode,
        from_time,
        to_time,
        as_of,
        read_limit,
    )
    ai_decision_rows = await repo.get_pnl_timeline_ai_decisions(
        wallet_public_id,
        mode,
        from_time,
        to_time,
        as_of,
        read_limit,
    )
    replayed_execution_rows = [row for row in execution_rows if row["timestamp"] <= to_time]
    marker_instrument_ids = list(
        dict.fromkeys(
            [row["instrument_public_id"] for row in replayed_execution_rows]
            + [row["instrument_public_id"] for row in signal_rows if row["price"] is not None]
        )
    )
    marker_refs = (
        await repo.get_instrument_symbol_refs(marker_instrument_ids, as_of)
        if marker_instrument_ids
        else []
    )
    trusted_execution_refs, _ = _partition_execution_price_refs(
        replayed_execution_rows, marker_refs, valuation_ccy
    )
    trusted_execution_instruments = {ref["instrument_public_id"] for ref in trusted_execution_refs}
    signal_spans: dict[str, tuple[datetime, datetime]] = {}
    for row in signal_rows:
        if row["price"] is None:
            continue
        instrument_public_id = row["instrument_public_id"]
        existing = signal_spans.get(instrument_public_id)
        if existing is None:
            signal_spans[instrument_public_id] = (row["fired_at"], row["fired_at"])
        else:
            signal_spans[instrument_public_id] = (
                min(existing[0], row["fired_at"]),
                max(existing[1], row["fired_at"]),
            )
    trusted_signal_refs, _ = _partition_price_refs(signal_spans, marker_refs, valuation_ccy)
    trusted_signal_instruments = {ref["instrument_public_id"] for ref in trusted_signal_refs}
    markers: list[PnlTimelineMarker] = [
        _fill_marker(row, trusted_execution_instruments)
        for row in execution_rows
        if from_time <= row["timestamp"] <= to_time
    ]
    markers.extend(_signal_marker(row, trusted_signal_instruments) for row in signal_rows)
    markers.extend(_ai_decision_marker(row) for row in ai_decision_rows)
    markers.sort(key=_marker_sort_key)
    markers_truncated = len(markers) > PNL_TIMELINE_MARKER_LIMIT
    if markers_truncated:
        markers = markers[-PNL_TIMELINE_MARKER_LIMIT:]
    return PnlWalletTimelineResult(
        series=series,
        markers=tuple(markers),
        marker_limit=PNL_TIMELINE_MARKER_LIMIT,
        markers_truncated=markers_truncated,
        applied_annulments=tuple(preloaded_evidence.request_prefix["annulments"]),
    )
