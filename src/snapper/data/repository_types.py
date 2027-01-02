"""TypedDict definitions for Repository row contracts.

Write rows (upsert params) and read rows (query return values) are defined
here to keep repository.py focused on logic.  All types are runtime dicts
with compile-time type checking — no Pydantic overhead for trusted internal
data transfer.
"""

from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from typing import Final
from typing import Literal
from typing import NotRequired
from typing import Required
from typing import TypedDict

from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.json_types import JsonObject
from snapper.core.types import AllExchange
from snapper.core.types import OrderExchange
from snapper.data.margin_cash_lineage_types import MarginCashReadAuthority
from snapper.data.margin_cash_refusal import MarginCashCaptureRefusal

TradeIntegrityMonitor = Literal["m1", "m2"]
FxConversionScopeKind = Literal["shared_pair", "instrument_owned"]
FxConversionCompleteness = Literal["complete", "carried", "partial", "refused"]
FxConversionOperation = Literal["direct", "inverse"]


@dataclass(frozen=True, slots=True)
class FxProofBackfillConsumer:
    """One active durable P&L consumer and its sealed execution cut."""

    wallet_public_id: str
    mode: Literal["live", "paper"]
    valuation_ccy: str
    calculation_version: str
    knowledge_at: datetime
    epoch_public_id: str
    epoch_start: datetime
    point_time_cut: datetime
    watermarks: dict[str, int]


class FxConversionCandidatePlane(TypedDict):
    """One normalized plane considered by exact-coverage election."""

    source_exchange: str
    source_instrument_public_id: str
    native_symbol: str
    base: str
    quote: str
    orientation: FxConversionOperation


class FxConversionElectionBaseRow(TypedDict):
    """Columns shared by FX election insert and stored row contracts."""

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    scope_kind: FxConversionScopeKind
    consumer_instrument_public_id: str | None
    source_currency: str
    target_currency: str
    unordered_pair: str
    requested_knowledge_at: datetime
    resolved_knowledge_at: datetime
    election_policy_version: str
    calculation_version: str
    selected_source_exchange: str | None
    selected_source_instrument_public_id: str | None
    selected_native_symbol: str | None
    selected_base: str | None
    selected_quote: str | None
    selected_orientation: FxConversionOperation | None
    completeness_state: FxConversionCompleteness
    refusal_reason_json: str | None


class FxConversionElectionInsertRow(FxConversionElectionBaseRow):
    """Election payload whose canonical digests are repository-derived."""

    required_minutes: tuple[datetime, ...]
    considered_candidate_planes: tuple[FxConversionCandidatePlane, ...]
    event_minutes: NotRequired[tuple[datetime, ...]]


class FxConversionElectionRow(FxConversionElectionBaseRow):
    """Visible election row returned with its temporal interval."""

    known_to: datetime
    requirement_manifest_digest: str
    decision_inputs_digest: str
    refusal_reason_digest: str | None


class FxConversionProofInsertRow(TypedDict):
    """Exact child proof accepted as part of one election transaction."""

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    election_public_id: str
    conversion_minute: datetime
    candle_open_minute: datetime
    carried_minutes: int
    candle_id: int
    candle_public_id: str
    candle_session_id: str
    candle_sequence_id: int
    candle_timestamp: datetime
    candle_known_to: datetime
    raw_close: Decimal
    operation: FxConversionOperation
    conversion_rate: Decimal | None
    source_instrument_public_id: str


class FxConversionProofRow(FxConversionProofInsertRow):
    """Visible proof row returned with its temporal interval."""

    known_to: datetime
    proof_digest: str


class FxConversionArtifactRow(TypedDict):
    """One election and its complete, minute-ordered visible proof set."""

    election: FxConversionElectionRow
    proofs: tuple[FxConversionProofRow, ...]


class FxConversionSuccessfulQuery(TypedDict):
    """Stable coordinates for a latest-visible successful election lookup."""

    scope_kind: FxConversionScopeKind
    consumer_instrument_public_id: str | None
    source_currency: str
    target_currency: str
    unordered_pair: str
    required_minutes: tuple[datetime, ...]
    event_minutes: NotRequired[tuple[datetime, ...]]
    election_policy_version: str
    calculation_version: str


class FxConversionRefusalQuery(FxConversionSuccessfulQuery):
    """Stable coordinates for a visible canonical refusal-audit lookup."""

    refusal_reason_json: str


class TradeIntegrityWorkItemInsertRow(TypedDict):
    """Transactional worklog row emitted by a direct trade mutator."""

    public_id: str
    instrument_public_id: str
    trade_id: str | None
    executed_at: datetime | None
    m1_pending: bool
    m2_pending: bool


@dataclass(frozen=True, slots=True)
class TradeIntegrityFinding:
    """One identity that violates a trade-integrity invariant.

    Attributes:
        monitor: Monitor that found the violation.
        public_id: Logical row identity for M2 findings.
        instrument_public_id: Instrument half of an M1 venue identity.
        trade_id: Venue trade identity for M1 findings.
        expected_executed_at: Execution time carried by the candidate row.
        conflicting_executed_at: Differing execution time found by M1.
        active_count: Bounded active-row count for M2.
    """

    monitor: TradeIntegrityMonitor
    public_id: str | None
    instrument_public_id: str | None
    trade_id: str | None
    expected_executed_at: datetime | None
    conflicting_executed_at: datetime | None
    active_count: int | None


@dataclass(frozen=True, slots=True)
class TradeIntegrityRunResult:
    """Bounded outcome of one durable integrity-monitor pass.

    Attributes:
        monitor: Monitor that ran.
        findings: Violating identities, capped by the repository.
        sweep_rows: Swept trade rows examined.
        worklog_rows: Outstanding restore identities examined.
        cursor_timestamp: Certified bus time on PostgreSQL or current SQLite page time.
        cursor_id: Scanned id on PostgreSQL or SQLite page tie-breaker.
        covered_through: Monotone bus-time watermark covered by committed clean
            sweep pages and completed passes.
        lag_seconds: Distance from the settled horizon to completed coverage.
        lagged: Whether lag breached its threshold or ids wait for a second reading.
        pass_completed: Whether a clean scan reached its certified end.
    """

    monitor: TradeIntegrityMonitor
    findings: tuple[TradeIntegrityFinding, ...]
    sweep_rows: int
    worklog_rows: int
    cursor_timestamp: datetime
    cursor_id: int
    covered_through: datetime
    lag_seconds: int
    lagged: bool
    pass_completed: bool


class CandleUpsertRow(TypedDict, total=False):
    """Full candle row shared by ordinary upserts and guarded reconciliation writers.

    Required keys are always present in caller-constructed dicts.
    Optional keys (public_id, known_to) are auto-generated by the repo
    if absent. ``price_basis`` is optional too: writers that omit it store
    NULL, which is the honest label for a bar written before its venue's
    price convention was named.
    """

    instrument_public_id: str
    open_at: datetime
    timestamp: datetime
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trades: int | None
    source: str
    complete: bool
    price_basis: str | None
    session_id: str
    sequence_id: int
    public_id: str
    known_to: datetime


class CandleVersionRow(CandleUpsertRow):
    """Stored candle columns for a natural-key lookup without ORM identity deduplication.

    Physical ``id`` is provenance, not a globally unique key on partitioned
    deployments. Writers must match it together with the complete natural key,
    original author, public identity and sentinel when closing a version.
    """

    id: int


type CandleArchiveKey = tuple[int, str, datetime, datetime, str, int, str, datetime, str]
"""Candle id, temporal metadata, instrument, open time, and timeframe for an exact purge."""

type CandleArchiveRow = tuple[
    int,
    str,
    datetime,
    datetime,
    str,
    int,
    str,
    datetime,
    str,
    float,
    float,
    float,
    float,
    float,
    float | None,
    int | None,
    str,
    bool,
    str | None,
]
"""Physical id followed by the columns in candle audit CSV order."""


class CandlePredecessor(TypedDict):
    """The exact current candle version a guarded correction was approved to replace.

    A correction compares all three fields with the version it finds under its
    writer fence. The physical ``id`` tells apart a replacement that kept the
    same ``public_id`` and ``timestamp``.
    """

    id: int
    public_id: str
    timestamp: datetime


@dataclass(frozen=True, slots=True)
class RepairSourceVersion:
    """One current 1m version a synthesized repair derived from, as its reader saw it.

    A guarded repair commit compares the set of these with the current 1m
    versions it reads under the writer fence. Any added, removed or revised
    minute, including a revision that kept the public ID and the author time,
    makes the sets differ.
    """

    open_at: datetime
    public_id: str
    timestamp: datetime
    source: str
    complete: bool
    payload: tuple[float | int | None, ...]


class SynthesizedRebuildExpectation(TypedDict):
    """The voted output predecessor and fingerprint of its current minute inputs."""

    predecessor: CandlePredecessor | None
    inputs_sha256: str


@dataclass(frozen=True, slots=True)
class SynthesizedRebuildOutcome:
    """The eligibility or committed result for one higher-timeframe key."""

    status: Literal[
        "insert",
        "replace",
        "inserted",
        "replaced",
        "predecessor_changed",
        "protected_source",
        "history_without_current",
        "not_newer",
        "unchanged",
        "would_lose_observations",
        "inputs_changed",
    ]
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class ClientSample:
    """The count of other PostgreSQL client backends at one observation time."""

    other_client_backends: int
    observed_at: datetime


@dataclass(frozen=True, slots=True)
class SynthesizedRebuildResult:
    """Outcomes by natural key and the optional precommit PostgreSQL sample."""

    outcomes: Mapping[tuple[str, str, datetime], SynthesizedRebuildOutcome]
    sample: ClientSample | None = None


class ShadowCandleUpsertRow(TypedDict, total=False):
    """Row dict for upsert_shadow_candles.

    Required keys are always present in caller-constructed dicts.
    Optional keys (public_id, known_to) are auto-generated by the repo
    if absent.
    """

    instrument_public_id: str
    open_at: datetime
    timestamp: datetime
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trades: int | None
    source: str
    complete: bool
    session_id: str
    sequence_id: int
    public_id: str
    known_to: datetime


class TradeUpsertRow(TypedDict, total=False):
    """Row dict for upsert_trades."""

    instrument_public_id: str
    timestamp: datetime
    price: float
    size: float
    side: str
    trade_id: str | None
    executed_at: Required[datetime]
    session_id: str
    sequence_id: int
    public_id: str


class TickUpsertRow(TypedDict, total=False):
    """Row dict for upsert_ticks."""

    instrument_public_id: str
    timestamp: datetime
    bid: float | None
    ask: float | None
    last: float | None
    volume: float
    session_id: str
    sequence_id: int
    public_id: str


class TickRow(TypedDict):
    """Row dict returned by get_ticks."""

    timestamp: datetime
    bid: float | None
    ask: float | None
    last: float | None
    volume: float
    public_id: str
    session_id: str
    sequence_id: int


class MarketSnapshotUpsertRow(TypedDict, total=False):
    """Row dict for upsert_market_snapshots."""

    instrument_public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    bid: float | None
    bid_volume: float | None
    ask: float | None
    ask_volume: float | None
    last_price: float | None
    volume_24h: float | None
    vwap_24h: float | None
    low_24h: float | None
    high_24h: float | None
    change_24h: float | None
    spread: float | None
    spread_pct: float | None
    public_id: str
    known_to: datetime


class CandleRow(TypedDict):
    """Row dict returned by get_candles."""

    open_at: datetime
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trades: int | None
    source: str
    complete: bool
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class CandleIdentityRow(TypedDict):
    """Natural key and public id of one active candle version."""

    instrument_public_id: str
    timeframe: str
    open_at: datetime
    public_id: str


@dataclass(frozen=True, slots=True)
class CandleWindowQuery:
    """One active-native-symbol candle read with a required positive row cap."""

    native_symbol: str
    timeframe: str
    window_start: datetime
    window_end: datetime
    exchange: AllExchange
    as_of: datetime
    limit: int


class TradeRow(TypedDict):
    """Row dict yielded by iter_trades."""

    timestamp: datetime
    executed_at: datetime
    price: float
    size: float
    side: str
    trade_id: str | None


class MarketSnapshotRow(TypedDict):
    """Row dict returned by get_market_snapshots."""

    ts: datetime
    instrument_public_id: str
    bid: float | None
    bid_volume: float | None
    ask: float | None
    ask_volume: float | None
    last: float | None
    volume: float | None
    vwap: float | None
    low: float | None
    high: float | None


class MarketSnapshotRefreshTargetRow(TypedDict):
    """Current venue identity selected for an explicitly bounded snapshot refresh."""

    instrument_public_id: str
    native_symbol: str
    exchange: str
    base: str
    quote: str
    asset_type: str


class MarketSnapshotFreshnessRow(TypedDict):
    """Current snapshot evidence, retaining requested identities without a row."""

    instrument_public_id: str
    timestamp: datetime | None
    last_price: float | None


class SignalRow(TypedDict):
    """Row dict returned by get_signals."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument: str
    exchange: str
    side: str
    strength: float
    reason: str
    strategy_name: str | None
    price: float | None
    fired_at: datetime
    wallet_public_id: str | None
    operator_public_id: str | None


class OrderInsertRow(TypedDict):
    """Row dict used by insert_order."""

    instrument_public_id: str
    client_order_id: str | None
    exchange_order_id: str | None
    created_at: datetime
    side: str
    order_type: str
    price: float | None
    size: float
    status: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    wallet_public_id: str
    operator_public_id: NotRequired[str | None]
    time_in_force: NotRequired[str | None]
    mode: NotRequired[str]
    leverage: NotRequired[int | None]
    reduce_only: NotRequired[bool]
    post_only: NotRequired[bool]
    plan_public_id: NotRequired[str | None]


class ExecutionInsertRow(TypedDict):
    """Row dict used by insert_execution."""

    order_public_id: str
    timestamp: datetime
    executed_at: NotRequired[datetime | None]
    side: str
    status: str
    price: float
    size: float
    fee: float
    fee_asset: str
    session_id: str
    sequence_id: int
    wallet_public_id: str
    exec_id: NotRequired[str | None]
    trade_id: NotRequired[str | None]
    operator_public_id: NotRequired[str | None]
    liquidity_role: NotRequired[str]
    price_decimal: NotRequired[str | None]
    size_decimal: NotRequired[str | None]
    fee_decimal: NotRequired[str | None]
    counter_amount_decimal: NotRequired[str | None]
    numeric_provenance: NotRequired[str | None]


class OrderRow(TypedDict):
    """Row dict returned by get_orders.

    ``id`` (the integer SCD2 row PK) and ``instrument_public_id`` (the stable
    instrument lineage identity across symbol renames) are populated by
    ``get_active_orders_for_recovery`` so startup recovery threads both into
    ``PendingOrderState``.
    """

    id: NotRequired[int]
    instrument_public_id: NotRequired[str]
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument: str
    exchange: str
    mode: str
    client_order_id: str
    exchange_order_id: str | None
    created_at: datetime
    updated_at: datetime | None
    side: str
    order_type: str
    price: float | None
    size: float
    filled_size: float
    average_price: float | None
    status: str
    time_in_force: str | None
    error: str | None
    leverage: int | None
    reduce_only: bool
    post_only: NotRequired[bool]
    wallet_public_id: str | None
    operator_public_id: str | None
    plan_public_id: str | None


class ExecutionRow(TypedDict):
    """Row dict returned by get_executions."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    trade_id: str | None
    exec_id: NotRequired[str | None]
    exchange_order_id: str | None
    client_order_id: str
    instrument: str
    exchange: str
    side: str
    size: float
    price: float
    fee: float
    fee_asset: str
    status: str
    executed_at: datetime
    wallet_public_id: str | None
    operator_public_id: str | None
    liquidity_role: NotRequired[str]
    price_decimal: NotRequired[str | None]
    size_decimal: NotRequired[str | None]
    fee_decimal: NotRequired[str | None]
    counter_amount_decimal: NotRequired[str | None]
    numeric_provenance: NotRequired[str | None]


class ExecutionEvidenceRow(TypedDict):
    """One ``executions`` row read without joins for the cancel-target repair.

    Returned by ``get_executions_by_order_public_ids``, which applies no
    ``known_to`` filter and joins no order, instrument or symbol, so an
    execution whose lineage is incomplete is still found. Only ``size`` and
    ``fee`` are judged; the price and the decimals are listed for the voters.
    """

    id: int
    order_public_id: str
    status: str
    size: float
    fee: float
    price: float
    exec_id: str | None
    trade_id: str | None
    numeric_provenance: str | None
    price_decimal: str | None
    size_decimal: str | None
    fee_decimal: str | None
    timestamp: datetime


class OrderVersionRow(TypedDict):
    """One SCD2 version of an ``orders`` row, read without joins.

    Returned by ``get_order_versions_by_client_order_id`` for every version of
    every order carrying a client order id, closed versions included, so the
    cancel-target repair can check its full status, order shape, size, fill and
    leverage history and find when the executor first stored ``canceled``.
    """

    id: int
    public_id: str
    instrument_public_id: str
    mode: str
    wallet_public_id: str
    client_order_id: str | None
    exchange_order_id: str | None
    status: str
    order_type: str
    side: str
    size: float
    filled_size: float
    leverage: int | None
    timestamp: datetime
    known_to: datetime


class SpotExecutionWitnessRow(TypedDict):
    """One sealed-prefix execution's scope sequence, venue exec id, and Order.

    Returned by ``get_spot_execution_witness_rows`` for the spot-anchor witness
    join; ``exec_id`` is ``None`` when the venue reported no fill identity, which
    the witness builder treats as unmappable. ``order_public_id`` is the
    execution's immutable Order identity, which the anchor bootstrap resolves
    through its owned-order population to the Order's authoritative venue order
    id, so a decoded exec id can never vouch for an order it does not belong to.
    """

    scope_sequence: int
    exec_id: str | None
    order_public_id: str


type SpotOwnedOrderLineageFactKind = Literal[
    "instrument_absent",
    "instrument_conflicting",
    "instrument_dangling",
    "instrument_multiply_active",
]
"""Why one sentinel-tip Order's Instrument lineage does not resolve.

``instrument_absent``: no Instrument version of any kind carries the Order's
instrument id. ``instrument_dangling``: versions exist but none is at the
sentinel tip. ``instrument_multiply_active``: more than one sentinel-tip
Instrument carries the id. ``instrument_conflicting``: exactly one sentinel-tip
Instrument matches, but its exchange is not a canonical venue key or the
Instrument's versions disagree on the exchange.
"""


class SpotOwnedOrderSourceRow(TypedDict):
    """One sentinel-tip Order with the sentinel-tip Instruments its left join matched.

    ``order_row_id`` is the Order version's physical row id, so two sentinel-tip
    rows sharing one public id stay distinct. ``instrument_exchanges`` holds the
    exchange of every sentinel-tip Instrument the ``LEFT JOIN`` matched: empty
    when none matched, and more than one entry when several did.
    """

    order_row_id: int
    order_public_id: str
    instrument_public_id: str
    exchange_order_id: str | None
    instrument_exchanges: tuple[str, ...]


class SpotOwnedOrderRow(TypedDict):
    """One resolved sentinel-tip Order of the requested exchange.

    ``exchange_order_id`` is verbatim and may be ``None`` or blank; the
    unresolved-submit gate refuses such an Order rather than ignore it.
    """

    order_public_id: str
    exchange_order_id: str | None


class SpotOwnedOrderLineageFact(TypedDict):
    """One sentinel-tip Order whose Instrument lineage does not resolve."""

    order_public_id: str
    instrument_public_id: str
    exchange_order_id: str | None
    fact: SpotOwnedOrderLineageFactKind


class SpotCommandVersionRow(TypedDict):
    """One version, open or closed, of a never-submitted candidate command.

    ``open_ended`` says whether the version's knowledge interval was never
    closed; the repository computes it, because only the repository compares
    with the sentinel. The candidate lists every version so that the
    never-submitted document binds the command's whole history.
    """

    row_id: int
    status: str
    exchange_order_id: str | None
    acked_at: datetime | None
    open_ended: bool


class SpotNeverSubmittedEventRow(TypedDict):
    """One venue event linked to a never-submitted candidate command, from any scope.

    An event is linked when its client order id or venue client id equals the
    command's client order id, or its command public id equals the command's
    public id. ``received_at`` is printed for review and never hashed.
    """

    id: int
    event_type: str
    command_public_id: str | None
    client_order_id: str | None
    exchange_order_id: str | None
    status: str | None
    error: str | None
    received_at: datetime


class SpotNeverSubmittedAudit(TypedDict):
    """Review context of a never-submitted candidate, read from its sentinel-tip version.

    The gate never reads it and the never-submitted document never contains
    it; it exists so that a reviewer can check the command's timing and order
    parameters against the proof, and so that a refusal can be diagnosed.
    """

    created_at: datetime
    dispatched_at: datetime | None
    terminal_at: datetime | None
    attempt_count: int
    last_error: str | None
    instrument: str
    side: str
    order_type: str
    quantity: float
    price: float | None


class SpotNeverSubmittedCandidate(TypedDict):
    """The facts a reviewed never-submitted exclusion rests on, from one snapshot.

    ``versions`` holds every version of the command's public id sorted by row
    id, ``venue_events`` every linked venue event sorted by id, and
    ``order_row_count`` the number of ``orders`` rows of any version, wallet or
    mode that carry the command's client order id.
    """

    versions: tuple[SpotCommandVersionRow, ...]
    venue_events: tuple[SpotNeverSubmittedEventRow, ...]
    order_row_count: int
    audit: SpotNeverSubmittedAudit


class SpotOwnedSubmitCommandRow(TypedDict):
    """One in-scope sentinel-tip ``create`` or ``submit`` trade command.

    ``status`` is the stored text, verbatim, so a value outside the closed
    status enum reaches the gate and refuses there. ``row_id`` is the physical
    id of this sentinel-tip version. ``candidate`` carries the facts of a
    ``failed`` or ``rejected`` command without a venue order id or an
    acknowledgement, and is ``None`` for every other command.
    """

    public_id: str
    status: str
    exchange_order_id: str | None
    row_id: int
    command_type: str
    client_order_id: str
    venue_client_id: str
    wallet_public_id: str
    mode: str
    exchange: str
    acked_at: datetime | None
    candidate: SpotNeverSubmittedCandidate | None


class SpotSubmitCommandRead(TypedDict):
    """The in-scope command read of one owned-population snapshot.

    ``retired_public_ids`` lists, sorted, the public ids that have a version
    matching the scope but no open-ended version matching it: a command whose
    history was closed without a successor in scope, which the sentinel-tip
    read would otherwise drop silently.
    """

    commands: tuple[SpotOwnedSubmitCommandRow, ...]
    retired_public_ids: tuple[str, ...]


class SpotOwnedOrderPopulation(TypedDict):
    """The anchor bootstrap's owned-order population from one database snapshot.

    ``owned_order_ids`` is the owned order set ``S``: every usable venue order
    id of a resolved Order of the requested exchange. ``resolved_orders`` lists
    those Orders, including any whose venue order id is missing.
    ``unresolved_lineage`` holds every Order whose Instrument lineage does not
    resolve, for any exchange of the wallet and mode, and ``blocked_order_ids``
    the usable venue order ids those Orders carry.
    ``other_exchange_unidentified_orders`` holds the public ids of resolved
    Orders of another exchange that carry no usable venue order id: such an
    Order is excluded from ``S``, yet it still refuses the gate, because every
    sentinel-tip Order without a venue order id is unresolved. ``commands``
    lists the in-scope ``create`` and ``submit`` commands. Commands never
    filter or assign Order ownership. ``excluded_command_public_ids`` and
    ``excluded_client_order_ids`` name the commands that a reviewed
    never-submitted exclusion settles, and ``retired_command_public_ids`` the
    in-scope commands without an open-ended version in scope, each of which
    refuses the gate.
    """

    owned_order_ids: frozenset[str]
    resolved_orders: tuple[SpotOwnedOrderRow, ...]
    unresolved_lineage: tuple[SpotOwnedOrderLineageFact, ...]
    blocked_order_ids: frozenset[str]
    other_exchange_unidentified_orders: tuple[str, ...]
    commands: tuple[SpotOwnedSubmitCommandRow, ...]
    excluded_command_public_ids: frozenset[str]
    excluded_client_order_ids: frozenset[str]
    retired_command_public_ids: tuple[str, ...]


class PnlTimelineExecutionRow(TypedDict):
    """One execution projected for the P&L timeline reconstruction.

    Returned by ``get_pnl_timeline_executions`` for a ``(wallet, mode)`` scope,
    ordered by ``(exchange, scope_sequence)`` ascending. ``instrument_public_id``
    is the fill's active Order lineage (the pool key); ``exchange`` and
    ``scope_sequence`` come from the immutable ``Execution`` row and define the
    per-scope accumulation order. An as-of read returns the whole contiguous
    prefix through the per-exchange commit-order watermark, never a row-level
    timestamp slice. ``public_id`` and ``status`` preserve the execution's API
    identity and fill state. ``timestamp`` is the time AXIS the builder grids
    on; ``executed_at`` is the nullable venue domain time, advisory only
    (checklist #2 — never the accumulation key).
    """

    public_id: str
    instrument_public_id: str
    exchange: str
    scope_sequence: int
    order_public_id: str
    side: str
    status: str
    size: float
    price: float
    fee: float
    fee_asset: str
    executed_at: datetime | None
    timestamp: datetime
    exec_id: str | None
    trade_id: str | None
    spot_financing: NotRequired[Literal["spot", "margin", "unknown", "conflict"]]


class PnlTimelineOpeningExecutionRow(PnlTimelineExecutionRow):
    """One exact opening-prefix execution with durable projection lineage."""

    client_order_id: str
    shard_key: str


type ExecutionAnnulmentReason = Literal["unwitnessed_phantom", "unwitnessed_legacy_lineage"]
"""Closed vocabulary of execution-annulment reasons.

Must stay identical to ``snapper.data.models.EXECUTION_ANNULMENT_REASONS`` and
the ``ck_execution_annulments_reason`` CHECK; a regression test pins all three
against each other so a new reason cannot be typed without also being storable.
Each value is documented on ``snapper.data.models.ExecutionAnnulment.reason``."""


class PnlTimelineAppliedAnnulment(TypedDict):
    """One annulment the certification fold PROVED and then applied.

    Emitted only after the manifest row has been bound to an in-prefix
    execution by immutable id, canonical row digest, and scope coordinate, and
    only after the read-time contradictory-witness refusal has passed — so a
    row here is evidence that exactly one raw execution was excluded from
    witness assignment and from economic replay, never a mere manifest listing.

    ``target_execution_digest`` is repeated from the manifest even though the
    fold has just recomputed and compared it: an audit consumer (the anchor
    payload, and the A3 series-level disclosure) must be able to state WHICH
    row content was repudiated without re-reading the ledger. ``correction_time``
    travels with it as display metadata. Historical eligibility instead uses
    ``ExecutionAnnulmentVisibility.observed_at <= as_of``; a current read uses
    committed visibility. The display clock is not the target execution time.
    """

    public_id: str
    target_execution_public_id: str
    target_execution_digest: str
    exchange: str
    scope_sequence: int
    reason: ExecutionAnnulmentReason
    correction_time: datetime


class PnlTimelineFillWitnessCut(TypedDict):
    """Per-shard bounds and exact membership of the fill-lineage candidates."""

    watermarks: dict[str, int]
    digest: str


@dataclass(frozen=True)
class PnlTimelineExecutionSuffixRequest:
    """Exact suffix bounds and deferred coordinates for checkpoint resume."""

    wallet_public_id: str
    mode: str
    cutoff_watermarks: Mapping[str, int]
    generation_watermarks: Mapping[str, int]
    deferred_execution_sequences: Mapping[str, Sequence[int]]
    as_of: datetime
    prefix_has_idless_executions: bool = False
    fill_witness_cut: PnlTimelineFillWitnessCut | None = None


class PnlTimelineExecutionSuffix(TypedDict):
    """Certified effective suffix executions and suffix-applied annulments."""

    executions: list[PnlTimelineOpeningExecutionRow]
    annulments: list[PnlTimelineAppliedAnnulment]


class PnlTimelineExecutionPrefix(TypedDict):
    """Frozen per-exchange watermarks and their EFFECTIVE execution prefixes.

    ``watermarks`` is captured before ``executions`` is read. Each exchange
    watermark ``W`` therefore certifies that the raw immutable scope-sequence
    range ``[1, W]`` was fully present and contiguous — the physical prefix
    proof is taken over every raw row, annulled or not, and is unchanged by
    this manifest. Every returned row also carries its exact durable fill shard
    so independent strategy pools remain distinct during opening replay.

    ``executions`` is then the EFFECTIVE fold input: the proven raw prefix minus
    the rows a correctly bound annulment repudiates. ``annulments`` names
    exactly which repudiations were applied, so the difference between the raw
    ledger and the accounting history is disclosed by the same value that
    caused it and no consumer has to re-derive it. An empty ``annulments`` list
    means ``executions`` IS the raw proven prefix.
    """

    watermarks: dict[str, int]
    executions: list[PnlTimelineOpeningExecutionRow]
    annulments: list[PnlTimelineAppliedAnnulment]
    fill_witness_cut: NotRequired[PnlTimelineFillWitnessCut]


class PnlTimelineExecutionPrefixBundle(TypedDict):
    """One-call request and activation prefixes with independent fill proof.

    ``request`` is the exact identity-validated prefix at the public request
    horizon. ``activation`` is independently captured and identity-validated
    at the lazy anchor cut. Keeping both snapshots explicit prevents callers
    from manufacturing an activation proof by timestamp-pruning a later
    request prefix.

    ``request_as_of`` and ``activation_as_of`` are the instants the repository
    ACTUALLY used, echoed back because either may have been derived internally
    from a captured present rather than supplied. They are the single source of
    those instants for everything downstream — the anchor row's timestamps, and
    the writer's fenced re-read — so no consumer can pair a resolved instant it
    invented with an exemption it claimed.
    """

    request: PnlTimelineExecutionPrefix
    activation: PnlTimelineExecutionPrefix
    request_as_of: datetime
    activation_as_of: datetime


class ExecutionAnnulmentRequest(TypedDict):
    """One operator-authored request to repudiate exactly one execution.

    Every scope field is an ASSERTION about the target that the writer proves
    against the stored row before anything is inserted, never a value copied
    into the manifest on trust. ``expected_execution_digest`` is the canonical
    row digest the operator inspected: it binds the request to one exact row
    CONTENT, so a request prepared against a row that has since been re-read
    differently is refused rather than recorded.

    ``correction_time`` is the operator's DECLARED correction instant — the
    moment they consider the booking repudiated — and is informational audit
    metadata only. It is deliberately NOT the knowledge time any fold keys on:
    it is caller-supplied, so honouring it would let a correction claim to have
    been known before it was written and silently rewrite an already-answered
    historical read. The knowledge instant is the manifest row's ``timestamp``,
    which this request cannot carry because the writer stamps it server-side at
    insert. ``session_id`` and ``sequence_id`` remain caller-supplied: they name
    WHICH operator session authored the act, not WHEN it became true.

    ``annulled_by_user_public_id`` is an OPERATOR ASSERTION, not an
    authentication result. The command surface that builds this request runs on
    the database host with no session, no token and no principal, so nothing
    there can authenticate anybody; the writer's own check is existence, not
    identity — it proves the asserted id resolves to a user row that is present
    and ``is_active``, which catches a typo and a fabricated id and nothing
    more. Whoever can reach that surface can name any active user. The
    attribution is therefore only as strong as the control over the host, and
    the audit weight sits in the reviewed request document plus the evidence
    envelope, never in this field alone.

    ``evidence`` is the free-form diagnosis envelope (a JSON object, no
    duplicate keys, finite numbers) canonicalized before storage.
    """

    target_execution_public_id: str
    expected_execution_digest: str
    wallet_public_id: str
    exchange: str
    mode: Literal["live", "paper"]
    scope_sequence: int
    annulled_by_user_public_id: str
    correction_time: datetime
    reason: ExecutionAnnulmentReason
    evidence: JsonObject
    session_id: str
    sequence_id: int


class ExecutionAnnulmentRow(TypedDict):
    """One persisted annulment-manifest row, as read back.

    ``known_to`` is deliberately absent: manifest rows never close (a CHECK
    pins the open sentinel at insert and the table's own UPDATE trigger makes a
    later close physically impossible), so exposing it would invite a filter
    that implies a lifecycle this plane does not have. ``evidence_json`` is the
    canonical stored text rather than a parsed object so a consumer that
    re-hashes or forwards an audit payload sees the exact persisted bytes.

    ``timestamp`` is the SERVER-stamped instant this correction became known,
    assigned by the writer rather than by the caller, and it is the value every
    knowledge-horizon fold filters on. ``correction_time`` is the operator's
    declared correction instant, disclosed to humans but never load-bearing.
    ``annulled_by_user_public_id`` is the OPERATOR-ASSERTED acting user, proven
    by the writer to resolve to an existing active user and never authenticated
    by the maintenance surface that supplied it.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    target_execution_public_id: str
    target_execution_digest: str
    wallet_public_id: str
    exchange: str
    mode: str
    scope_sequence: int
    annulled_by_user_public_id: str
    correction_time: datetime
    reason: ExecutionAnnulmentReason
    evidence_json: str


class ExecutionAnnulmentVisibilityRow(TypedDict):
    """One persisted observation proving when a correction became durable.

    ``observed_at`` is the value every historical fold compares against its read
    horizon: it was stamped after a reader SAW the committed correction, so it
    provably postdates durability. ``annulment_public_id`` and ``annulment_id``
    name the correction under both spellings of its identity, each under its own
    TOTAL unique index, so one correction has exactly one observation.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    annulment_public_id: str
    annulment_id: int
    observed_at: datetime
    wallet_public_id: str
    exchange: str
    mode: str


type ExecutionAnnulmentVisibilityState = Literal["observed", "pending"]
"""Whether an appended correction already carries its durability observation.

``observed`` means the second transaction of the knowledge protocol committed,
so historical horizons at or after that observation fold the correction.
``pending`` means the correction is durable and current truth already honours
it, while EVERY historical horizon still refuses it — the conservative
direction — until
``SQLAlchemyRepository.observe_execution_annulment_visibility`` completes it.
A pending correction is a real, operator-visible gap, never a benign detail:
it is discovered by ``get_unobserved_execution_annulments`` and closed by the
``snapper annulment complete-visibility`` maintenance command."""


class ExecutionAnnulmentWriteResult(TypedDict):
    """One appended correction together with the state of its knowledge proof.

    The writer cannot return the manifest row alone. Its second transaction may
    fail after the correction is already durable, and the manifest is
    append-only, so there is nothing to roll back and refusing would be a lie —
    but reporting plain success would let a caller treat a historically
    INVISIBLE correction as a finished one. This result therefore makes the two
    outcomes structurally different values: ``visibility_state`` names which
    happened, and ``visibility`` carries the observation exactly when one
    exists. A caller that ignores the state field still cannot mistake the
    two — it no longer receives a bare ``ExecutionAnnulmentRow`` at all.
    """

    annulment: ExecutionAnnulmentRow
    visibility_state: ExecutionAnnulmentVisibilityState
    visibility: ExecutionAnnulmentVisibilityRow | None


class UnwitnessedExecutionRow(TypedDict):
    """One stored execution that no durable ``fill_observed`` row witnesses.

    The read-only operator view of exactly what blocks a scope's certification.
    ``canonical_digest`` is the digest the guarded writer will recompute and
    compare, published here so an operator copies a value the database just
    produced instead of deriving one by hand; it is ``None`` exactly when the
    row's canonical bytes cannot be produced at all, which is itself the answer
    — the writer refuses such a target with ``uncanonicalizable_execution_target``
    and no digest an operator could supply would change that.
    ``annulment_public_id`` names the correction that already stands for the
    row, so an already-corrected execution is visibly no longer blocking rather
    than silently absent.

    ``price``/``size`` are the stored float columns and ``price_decimal``/
    ``size_decimal`` the exact stored decimal text when the row carries it, so
    the phantom shape that motivated the manifest (size 0, price 0, ``exec_id``
    NULL) is legible without a second query.
    """

    public_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    scope_sequence: int
    exec_id: str | None
    price: float
    size: float
    price_decimal: str | None
    size_decimal: str | None
    timestamp: datetime
    canonical_digest: str | None
    annulment_public_id: str | None


type DerivedProjectionPlane = Literal["trade_projection_checkpoints", "positions"]
"""The two derived planes an execution annulment invalidates.

Both are PROJECTIONS rebuilt from the ledger by the trader's normal recovery
path, which is precisely why an SCD2 close is correct for them and forbidden
for the ledger itself. ``execution_plan_checkpoints`` is deliberately absent:
it is control state rather than economic projection, and the adopted design
forbids rebuilding it."""


class DerivedProjectionVersionRow(TypedDict):
    """One SCD2 version of a derived projection row, as the operator sees it.

    ``public_id`` is stable across a projection's versions (the SCD2 idiom
    carries it onto each successor), so it is the identity an operator asserts
    and the writer proves. ``identity`` is the plane's own natural key — the
    ``shard_key`` for a trade projection checkpoint, the instrument identity for
    a position — printed so a listed row is recognizable without a second query.
    ``version_started_at`` is the version's own ``timestamp``; the writer
    refuses to retire a version that STARTED after the correction became known,
    because closing it at the correction instant would invert its interval and
    would mean a live writer is still producing state from the uncorrected
    ledger.
    """

    plane: DerivedProjectionPlane
    public_id: str
    identity: str
    version_started_at: datetime


class ExecutionPlanCheckpointWitnessRow(TypedDict):
    """One ``execution_plan_checkpoints`` row the maintenance writer left alone.

    Reported, never touched. The adopted design excludes plan checkpoints from
    the derived-plane rebuild because they are control state, so the operator's
    postcondition is not "they were rebuilt" but "they are untouched and the
    plans holding them can no longer act". ``plan_is_terminal`` answers the
    second half objectively against
    :data:`snapper.core.types.TERMINAL_EXECUTION_PLAN_STATUSES` rather than
    leaving a status string to be eyeballed.
    """

    public_id: str
    plan_public_id: str
    plan_status: str
    plan_is_terminal: bool


class DerivedProjectionScopeRow(TypedDict):
    """One scope's derived plane, as it stands right now.

    The read-only diagnosis behind ``snapper annulment retire-derived``: which
    corrections are applied (durable AND observed), the knowledge instant a
    retirement would close at, the active rows of both rebuildable planes, and
    the plan checkpoints that must stay untouched. ``retired_at`` is ``None``
    exactly when the scope carries no applied correction, which is itself the
    answer — there is nothing whose consequences need retiring.
    """

    wallet_public_id: str
    mode: str
    applied_annulment_public_ids: list[str]
    retired_at: datetime | None
    trade_projection_checkpoints: list[DerivedProjectionVersionRow]
    positions: list[DerivedProjectionVersionRow]
    execution_plan_checkpoints: list[ExecutionPlanCheckpointWitnessRow]


class DerivedProjectionRetirementRequest(TypedDict):
    """One operator-authored request to retire a scope's derived projections.

    The two expected-id lists are ASSERTIONS, exactly like the annulment
    request's digest: the writer computes the scope's active set itself and
    refuses unless it equals what the operator wrote. A row the operator did not
    list is never retired silently, and a row they listed that is already
    retired is a refusal rather than a second close.
    """

    wallet_public_id: str
    mode: Literal["live", "paper"]
    expected_trade_projection_checkpoint_public_ids: list[str]
    expected_position_public_ids: list[str]


class DerivedProjectionRetirementResult(TypedDict):
    """What one retirement closed, and the scope it left behind.

    ``retired`` names every version this act closed and nothing else.
    ``scope_after`` is the SAME read the operator ran as a preflight, re-taken
    after the commit, so the postconditions a runbook checks — no active
    projection rows remain, the plan checkpoints are still there, their plans
    are terminal — are the writer's own output rather than a follow-up query
    an operator has to compose under pressure.
    """

    wallet_public_id: str
    mode: str
    retired_at: datetime
    applied_annulment_public_ids: list[str]
    retired: list[DerivedProjectionVersionRow]
    scope_after: DerivedProjectionScopeRow


class PortfolioPnlAnchorRow(TypedDict):
    """Persisted activation seed whose unrealized field is raw audit metadata."""

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    wallet_public_id: str
    mode: Literal["live", "paper"]
    valuation_ccy: str
    point_time: datetime
    point_kind: Literal["anchor"]
    epoch_public_id: str
    calc_version: str
    valuation_status: Literal["complete"]
    realized_pnl: float
    fee_pnl: float
    accrual_pnl: float
    unrealized_pnl: float | None
    external_flow_adjustment: float
    cash_usd: float | None
    position_value_usd: float | None
    drawdown: float | None
    mark_source: str | None
    mark_time: datetime | None
    watermarks_json: str | None
    opening_basket_json: str | None
    contributions_json: str | None


class PortfolioPnlAnchorWriteEvidence(TypedDict):
    """Frozen derivation cuts revalidated by the atomic anchor writer.

    The two horizon fields are the caller's ORIGINAL arguments — ``None`` when
    no horizon was requested for that cut, otherwise the exact instant that was.
    The writer's fenced re-read must reproduce the candidate's evidence exactly,
    and the annulment manifest is narrowed differently for a requested horizon
    than for a captured present, so re-reading under the other reading would
    manufacture a spurious evidence mismatch out of nothing.

    The RESOLVED instants are deliberately absent: they live only on
    ``execution_prefix_bundle``, which the repository produced. That is what
    makes an inconsistent pair unrepresentable — there is no second copy of an
    instant for a caller to disagree with, and the writer validates that each
    nullable intent is either ``None`` or exactly the instant the bundle
    reports, so the current-truth reading cannot be claimed for a horizon that
    was in fact named.
    """

    wallet_public_id: str
    mode: Literal["live", "paper"]
    requested_as_of: datetime | None
    requested_activation_as_of: datetime | None
    execution_prefix_bundle: PnlTimelineExecutionPrefixBundle


PNL_SAMPLE_CALC_VERSION = "5C.6"
"""Algorithm version stamped on every persisted Phase-5B sample point.

``5C.6`` adds, for snapshotter samples only, (i) the compensated-total
unrealized fallback (lazy builtin-``sum`` T1 then ``math.fsum`` T2, naive then
compensated attribution buckets using compensated (Neumaier) summation in
allocation order, only where ``5C.5`` withheld
``instrument_reconciliation_failed``; depends on CPython 3.12+ compensated
``sum``, pinned by a test) and (ii) width-independent FX conversion minutes
(requesting every conversion minute from the conversion population and ignoring
the invalid-event mark latch). Earlier rows stay on their version until
recomputed; the public timeline is versioned separately (``5A.18``).

``5C.5`` selects the exact FX venue per valuation or event minute for the
snapshotter. The same minute is therefore independent of replay chunk size.

``5C.4`` uses bounded faithful multi-bucket flow recovery after the historical
passes fail. Its stale-version replay can revisit formerly withheld interior
minutes; only an actual recomputation may restamp a row. Old rows remain on
their original version until that happens. A disabled snapshotter cannot heal
them. A writer-disabled release can honestly leave overlay fields unavailable;
writer activation separately requires bounded replay and safe overlay semantics.

``5C.3`` protects every general-consumer event minute during FX plane election
when an eligible oriented plane proves the full event subset exactly. The
sample writer must recompute earlier elections under that changed contract.

``5C.2`` is a deliberately cosmetic bump: the arithmetic is exactly ``5C.1``'s
after the widened absorber pass. It exists because the always-on writer ticked
under the PRE-widening image and fossilised a three-minute interior gap at the
head of the 2026-08-04 recovery window — a gap neither catch-up (which starts
after the latest active row) nor self-heal (which needs a persisted incomplete
row) can ever revisit. The bump flips ``stale_version`` for every scope, and
the from-``t0 + 1m`` recompute both INSERTS the gap minutes, which now publish,
and re-settles every other row through the settled-sample rule, terminating
once the active tip carries this version.

``5C.1`` marked the exact-accumulation cutover: cumulative flows sum in exact
``2**-1074`` units, allocations conserve by unit residue, and published values
are faithful roundings chosen so the persisted breakdowns re-sum to the
persisted totals. ``5B.2`` rows computed by the drifting ``+=`` accumulators
reproduce value-identical in almost every minute and are restamped through
the settled-sample rule.

Independent of the anchor read gate's frozen ``5A.13`` timeline contract: the
forward-only sample writer carries its own version. A persisted sample is only
read back (peak re-derivation, progress, equity overlay) when its
``calc_version`` matches this exact constant, so a contract change orphans stale
samples instead of silently mixing shapes. Hosted in the cycle-free data-layer
types module so the repository validator can compare against the REAL constant
(never a caller-echoed scope value); ``pnl_timeline_service`` re-exposes it."""


type SampleReasonCode = Literal[
    "missing_mark",
    "missing_fx_rate",
    "basket_stale",
    "basket_missing_venue",
    "basket_payload_invalid",
    "crypto_plane_unpriced",
    "crypto_plane_ambiguous",
    "valuation_overflow",
    "drawdown_unpriceable",
    "cost_basis_unproven",
    "pnl_point_withheld",
    "basket_leg_withheld",
    "fill_gap_evidence",
    "non_finite",
    "future_clock",
    "pnl_untrusted",
    "position_book_unproven",
]
"""Canonical persisted Phase-5B sample reason code (R9) — single source of truth.

Every producer (the tick planner), every validator (the sample writer) and every
consumer (the bounded self-heal selector) reads this one declaration and the two
partition frozensets below. There is deliberately no second copy: a divergent
copy is how a code becomes emittable but unwritable, or writable but silently
unhealable.

The partition is total and disjoint —
``PNL_SAMPLE_RETRYABLE_REASONS | PNL_SAMPLE_FINAL_REASONS`` is exactly the set of
members named above and the two share no member — which is what makes the
runtime deny-list gate below equivalent to an allow-list for every code that
exists at the time the gate runs.

Two standing invariants govern changes to this contract.

**1. Deploy-ordering rule (expand-then-migrate).** The runtime eligibility gate
is a FINAL *deny-list*: a persisted minute is retried unless one of its codes is
a known member of ``PNL_SAMPLE_FINAL_REASONS``. An unrecognised token therefore
reads as NOT final, which is the deliberate forward-compatible default — a newer
writer's code stays healable on an older reader, and refusing to retry would be
permanent whereas retrying is bounded by the self-heal lookback. The consequence
is a hard ordering rule: a new RETRYABLE code may be emitted the moment it is
declared, but a new FINAL code MUST have its deny-list entry deployed to every
reader BEFORE any binary emits it. Emitting first and denying later leaves a
window in which the older reader treats a terminal minute as retryable and spins
on it. The symmetric hazard is a rollback: rolling a reader back past the
release that taught it a FINAL code re-opens that same window.

**2. Healability invariant (V2).** RETRYABLE does not promise that a retry can
succeed; it promises only that the minute MAY be re-attempted. The distinction
is load-bearing because the two evidence planes have different time semantics.
Codes derived from the venue balance observation attempt — today
``basket_stale``, ``basket_missing_venue`` and ``future_clock``, and any future
code read off the same attempt — are computed from evidence selected as-of the
minute, and that attempt set is frozen for a past minute: no later observation
can enter it, so such a minute can never become authoritative however often it
is re-attempted. Codes derived from price evidence (marks, forex rates, crypto
price planes) are read as-of now, so corrected or late-arriving candles do
genuinely heal them. Classify a new code by whether re-attempting the minute is
*honest*, not by whether it will work, and expect basket-attempt codes to
consume retries without converging until a retry budget exists."""

PNL_SAMPLE_RETRYABLE_REASONS: Final[frozenset[SampleReasonCode]] = frozenset(
    {
        "missing_mark",
        "missing_fx_rate",
        "basket_stale",
        "basket_missing_venue",
        "basket_payload_invalid",
        "crypto_plane_unpriced",
        "crypto_plane_ambiguous",
        "valuation_overflow",
        "drawdown_unpriceable",
        "cost_basis_unproven",
        "pnl_point_withheld",
        "basket_leg_withheld",
        "position_book_unproven",
    }
)
"""Canonical retryable reason codes (R9): a self-heal may start at an
``incomplete`` sample carrying only these when its evidence later lands. Typed
against :data:`SampleReasonCode` rather than ``frozenset[str]`` so a member added
here without being declared in the Literal fails type-checking instead of
becoming a code the planner cannot classify."""

PNL_SAMPLE_FINAL_REASONS: Final[frozenset[SampleReasonCode]] = frozenset(
    {"fill_gap_evidence", "non_finite", "future_clock", "pnl_untrusted"}
)
"""Canonical final reason codes (R9): an ``incomplete`` sample carrying any of
these is honest and terminal; self-heal never retries it. This is the set the
runtime deny-list consults, so adding a member here is subject to the
deploy-ordering rule recorded on :data:`SampleReasonCode`."""

PNL_SAMPLE_REASON_CODES: Final[frozenset[SampleReasonCode]] = (
    PNL_SAMPLE_RETRYABLE_REASONS | PNL_SAMPLE_FINAL_REASONS
)
"""Every canonical persisted reason code the sample validator accepts."""

PNL_SAMPLE_NEVER_PERSIST_REASONS: Final[frozenset[SampleReasonCode]] = frozenset({"pnl_untrusted"})
"""A ``pnl_untrusted`` minute writes NO row at all (R1); the validator rejects one
defensively if ever handed it."""

PNL_SAMPLE_DIAGNOSTIC_REQUIRED_KEYS: Final[frozenset[str]] = frozenset(
    {"stage", "cause", "reason_code"}
)
"""Required fields in every incomplete-sample diagnostic record.

``stage`` and ``cause`` deliberately have open vocabularies. The data layer
validates their shape but never membership, allowing upstream taxonomies to grow
without coupling every new diagnostic cause to a data-layer release.
"""

PNL_SAMPLE_MAX_DIAGNOSTIC_RECORDS: Final[int] = 64
"""Maximum diagnostic records carried by one incomplete sample."""


class PortfolioPnlSampleRow(TypedDict):
    """One persisted Phase-5B continuous sample point (write and read shape).

    A ``sample`` sibling of :class:`PortfolioPnlAnchorRow` on the same
    ``portfolio_pnl_points`` table. The single ``valuation_status`` covers BOTH
    the P&L projection and the equity observation plane (decision R1/A4): a
    ``complete`` row carries a finite ``unrealized_pnl``, mark provenance, the USD
    equity trio (``cash_usd`` + ``position_value_usd``) and a ``drawdown`` in
    ``[0, 1]``; an ``incomplete`` row carries ``unrealized_pnl`` NULL, mark
    provenance NULL, the equity trio NULL and ``drawdown`` NULL. The cumulatives
    (``realized_pnl`` / ``fee_pnl`` / ``accrual_pnl``) are always finite and
    epoch-relative; ``external_flow_adjustment`` is ``0.0`` in v1 (external flows
    are unadjusted, decision R10). ``audit_json`` is the sample's provenance
    envelope stored in the ``opening_basket_json`` column: for a ``complete`` row
    it records per-currency valuation provenance and per-exchange observation
    provenance (A3/A5) with no failure reason codes; for an ``incomplete`` row it
    carries the non-empty canonical reason-code list (R9). ``point_kind`` is always
    ``sample`` and a sample's ``point_time`` is strictly after the anchor ``t0``.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    wallet_public_id: str
    mode: Literal["live", "paper"]
    valuation_ccy: str
    point_time: datetime
    point_kind: Literal["sample"]
    epoch_public_id: str
    calc_version: str
    valuation_status: Literal["complete", "incomplete"]
    realized_pnl: float
    fee_pnl: float
    accrual_pnl: float
    external_flow_adjustment: float
    unrealized_pnl: float | None
    cash_usd: float | None
    position_value_usd: float | None
    drawdown: float | None
    mark_source: str | None
    mark_time: datetime | None
    audit_json: str
    watermarks_json: str


class PortfolioPnlSampleBatchResult(TypedDict):
    """Outcome of one ``record_portfolio_pnl_samples`` catch-up chunk.

    Every requested minute lands in exactly one bucket. ``inserted`` are the
    ``point_time`` instants freshly persisted by this call. ``already_present``
    are minutes whose active row was byte-for-byte the value being written
    (winner idempotency — a success skip). ``conflicts`` are minutes whose active
    row differs from the value being written (a correction that must go through
    :meth:`supersede_portfolio_pnl_sample`, never silently overwritten) plus, on
    the defensive IntegrityError rollback path, any requested minute that could
    not be confirmed as an identical winner. All three are ascending, deduplicated
    ``point_time`` tuples.
    """

    inserted: tuple[datetime, ...]
    already_present: tuple[datetime, ...]
    conflicts: tuple[datetime, ...]


class VenueAccountObservationAttemptRow(TypedDict):
    """One append-only venue account-observation attempt, returned AS-IS.

    The temporal basket read
    (:meth:`get_venue_account_observation_attempts_at`) returns the single latest
    attempt per exchange known by a grid minute — including a failed or
    balance-unobserved attempt — so the caller never skips past a later failure to
    an older success. ``attempt_status`` / ``balance_status`` / ``error`` are the
    raw poll outcome; ``balances_json`` and ``balance_observed_at`` are populated
    only when the balance was freshly ``observed`` or ``simulated``. ``timestamp``
    is the observation bus time (the knowledge instant), and ``id`` is the
    immutable row identity used for tie-break determinism and provenance.
    """

    id: int
    public_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    attempt_status: str
    balance_status: str
    position_status: str
    balances_json: str | None
    open_positions_json: str | None
    balance_observed_at: datetime | None
    position_observed_at: datetime | None
    error: str | None
    timestamp: datetime
    session_id: str
    sequence_id: int


class PnlTimelineExecutionLineageRow(TypedDict):
    """One order's candidate initiating lineage for P&L attribution.

    Returned by ``get_pnl_timeline_execution_lineage`` for execution order
    identities. An order with no safely scoped ``create`` or ``submit``
    command is retained with nullable lineage fields. Multiple qualifying
    commands are retained as separate rows so callers can withhold ambiguous
    attribution instead of selecting one candidate.
    """

    order_public_id: str
    source_surface: str | None
    plan_public_id: str | None
    signal_public_id: str | None
    origin: str | None
    strategy_name: str | None


class PnlTimelineSignalMarkerRow(TypedDict):
    """One signal projected for a scoped P&L timeline marker read.

    ``has_execution`` is true only when sentinel-current immutable lineage
    reaches an execution in the per-exchange prefix known at ``as_of``. A false
    value preserves independent signals that never produced a known fill.
    """

    public_id: str
    instrument_public_id: str
    fired_at: datetime
    side: str
    strategy_name: str | None
    strength: float
    reason: str
    price: float | None
    has_execution: bool


class PnlTimelineAiDecisionMarkerRow(TypedDict):
    """One append-only AI decision event projected for a timeline marker.

    The append-only event uses its own ``occurred_at`` horizon. Mutable review
    state contributes immutable identity only, while ``has_execution`` is
    bounded by the per-exchange execution watermark. The payload and transition
    status remain visible when no fill was known, including rejections.
    """

    event_public_id: str
    review_public_id: str
    instrument_public_id: str
    strategy_public_id: str
    occurred_at: datetime
    new_status: str
    payload: JsonObject
    has_execution: bool


class PnlTimelineAccrualRow(TypedDict):
    """One funding accrual projected for the P&L timeline reconstruction.

    Returned by ``get_accruals_for_pnl`` for a ``(wallet, mode)`` scope, ordered
    by ``accrued_at`` ascending. ``amount`` is the NATIVE accrual amount in
    ``amount_asset`` (the notional asset); the API layer converts it into the
    valuation currency before feeding the pure builder's signed ``amount_usd``
    input. A positive amount is a cost to the holder. Rows come from
    ``accrual_ledger`` and, for a live Kraken Spot account, from the rollover
    charges the venue posted (:class:`VenueHoldingCostRow`).
    """

    instrument_public_id: str
    exchange: str
    mode: str
    accrual_type: str
    accrued_at: datetime
    amount: float
    amount_asset: str


class VenueHoldingCostRow(TypedDict):
    """One holding cost a venue posted to a live account, projected for P&L.

    A read-side view of a stored venue posting, such as a Kraken Spot margin
    ``rollover`` ledger row. It is never stored. ``cost`` is signed in ``asset``:
    positive is a charge to the holder, negative a credit. ``accrued_at`` is the
    venue's own time of the posting. ``observed_at`` is the instant the collector
    stored it, which bounds what an earlier knowledge horizon may see.
    ``instrument_public_id`` is ``None`` when no local fill proves which
    instrument the venue charged; such a row is unassigned and is charged to no
    instrument.
    """

    wallet_public_id: str
    exchange: str
    instrument_public_id: str | None
    accrual_type: str
    accrued_at: datetime
    cost: Decimal
    asset: str
    venue_posting_id: str
    observed_at: datetime


class InstrumentSymbolRefRow(TypedDict):
    """One knowledge-time-bounded reference for P&L price-currency proof.

    Returned by ``get_instrument_symbol_refs`` for every historical Instrument
    and Symbol version intersection known at the requested horizon. ``exchange``
    is the canonical candle venue: ``Instrument.source_exchange`` when present,
    otherwise the instrument's own exchange. ``instrument_exchange`` retains
    the instrument's venue for execution-lineage proof. Together,
    ``native_symbol``, ``exchange``, and ``quote_currency`` identify the
    finalized 1m candle series used for marks while ``base_currency`` and
    ``quote_currency`` prove its currency-pair identity. The original
    ``instrument_public_id`` remains the mark-map key. ``valid_from`` and
    ``valid_to`` are the inclusive and exclusive knowledge bounds of the joined
    versions, not independent market-validity timestamps.
    """

    instrument_public_id: str
    native_symbol: str
    exchange: str
    instrument_exchange: str
    base_currency: str
    quote_currency: str | None
    valid_from: datetime
    valid_to: datetime


class PnlTimelineCandleRow(TypedDict):
    """Finalized one-minute candle close projected for P&L marks.

    Returned by ``get_pnl_timeline_candles``. The instrument identity is copied
    from the requested symbol reference, including for PAPER instruments whose
    candle row belongs to a canonical source-venue instrument. Legacy candle
    closes may be null and are rejected by the mark builder.
    """

    instrument_public_id: str
    open_at: datetime
    close: float | None


type PnlFxRatePlane = tuple[str, str, str]
"""One pinned ``(base, quote, exchange)`` spot-FX candle plane."""


class PnlFxRateRow(TypedDict):
    """One finalized one-minute close of a currency pair, for FX conversion.

    Returned by ``get_pnl_fx_rate_candles`` only after every Symbol version known
    at the response horizon agrees on ``base``/``quote``. The close therefore
    reads as "one unit of ``base`` costs ``close`` units of ``quote``" without
    choosing between disputed labels. ``exchange`` identifies one candidate
    venue plane; rows from a rival venue cannot enter the same consumer's
    conversion map.

    ``candle_id`` is the row's immutable internal primary key and
    ``candle_timestamp`` its SCD2 version time; with ``candle_public_id`` they pin
    the exact candle VERSION a conversion consumed, because a candle correction
    reuses ``public_id`` while changing ``close``. Session and sequence preserve
    the temporal author identity. ``candle_known_to`` is provenance observed at
    pin time and never a candle-version join key. ``instrument_public_id`` and
    ``native_symbol`` complete the selected plane provenance.
    """

    base: str
    quote: str
    exchange: str
    open_at: datetime
    close: float
    native_symbol: str
    instrument_public_id: str
    candle_id: int
    candle_public_id: str
    candle_session_id: str
    candle_sequence_id: int
    candle_timestamp: datetime
    candle_known_to: datetime


class PnlCryptoUsdPlaneRow(TypedDict):
    """One finalized crypto→USD candle eligible for Phase-5B basket valuation.

    Returned by ``get_pnl_crypto_usd_plane_candles`` only for a unanimously
    ``spot`` instrument whose author-time spec is venue-certified (non-null
    ``spec_source``) on a real (non-paper) venue, and whose symbol has ``base``
    equal to a requested currency and ``quote`` exactly ``USD`` at the knowledge
    horizon. The funding model plays no part in the proof: it describes position
    economics, not price provenance. ``quote`` is therefore always ``USD``; it is
    projected so a consumer can pin the ``(base, quote, exchange)`` plane identity
    uniformly with the FX plane. ``candle_id`` is the row's immutable primary key and
    ``candle_timestamp`` its SCD2 version time; with ``candle_public_id`` they pin
    the exact candle VERSION, because a candle correction reuses ``public_id``
    while changing ``close``. ``instrument_public_id`` and ``native_symbol``
    complete the price-plane provenance recorded in every sample's audit JSON.
    """

    base: str
    quote: str
    exchange: str
    native_symbol: str
    instrument_public_id: str
    candle_id: int
    candle_public_id: str
    open_at: datetime
    close: float
    candle_timestamp: datetime


class InstrumentSpecObservationSpanRow(TypedDict):
    """One maximal observation span for one exact InstrumentSpec version row."""

    id: int
    instrument_public_id: str
    spec_public_id: str
    spec_timestamp: datetime
    spec_version: str | None
    first_observed_at: datetime
    last_observed_at: datetime
    session_id: str
    sequence_id: int


class PnlVenueOrderMinimumVersionRow(TypedDict):
    """One temporal venue-order-minimum evidence row for Phase-5B.

    Returned by ``get_pnl_spot_order_minimum_window`` without SQL
    deduplication. Each row describes one base- or quote-side view of an
    instrument/spec version known by the requested horizon. ``valid_from`` and
    ``valid_to`` form the half-open interval in which the projected spec version
    is in force, or an explicit complementary interval in which no spec exists.
    Missing or overlapping capability evidence remains visible as
    ``can_trade=None`` so the pure realizability rule can distinguish UNKNOWN
    from an explicit venue capability of ``False``.
    """

    exchange: str
    currency: str
    role: Literal["base", "quote"]
    asset_type: str
    instrument_public_id: str
    symbol_public_id: str
    native_symbol: str
    counter_currency: str | None
    instrument_kind: str | None
    quantity_unit: str | None
    status: str | None
    spec_public_id: str | None
    spec_timestamp: NotRequired[datetime | None]
    spec_source: str | None
    spec_version: str | None
    spec_observed_at: datetime | None
    observation_spans: NotRequired[tuple[InstrumentSpecObservationSpanRow, ...]]
    min_order_size: float | None
    can_trade: bool | None
    identity_conflicted: bool
    minimum_unstable: bool
    valid_from: datetime
    valid_to: datetime


class PnlScopePositionVersionRow(TypedDict):
    """One temporal position version labelling the Phase-5B partition per minute.

    Returned by ``get_pnl_scope_position_inventory_window`` for one
    ``(wallet, mode)`` scope over a chunk knowledge window: every SCD2 ``Position``
    version overlapping the window, joined author-time to its owning instrument,
    symbol and spec, with the version's ``[valid_from, valid_to)`` knowledge
    interval. A pure per-minute resolver picks each grid minute ``M``'s active
    versions (``valid_from <= M < valid_to``), so a position that opened after
    earlier minutes never labels them (A2 causality). ``base_currency`` is the
    symbol base, ``quantity`` the signed size, and ``is_spot_margin`` is ``True``
    UNLESS the author-time spec PROVES a ``spot``, non-``spot_margin_rollover``
    instrument — a missing spec, a non-spot kind, or the spot-margin funding model
    all fail closed to ``True`` (the basket total never depends on positions).
    """

    exchange: str
    base_currency: str
    quantity: float
    is_spot_margin: bool
    valid_from: datetime
    valid_to: datetime


class PositionRow(TypedDict):
    """Row dict returned by get_positions."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument: str
    instrument_public_id: str
    exchange: str
    mode: str
    quantity: float
    average_price: float | None
    unrealized_pnl: float | None
    realized_pnl: float | None
    mark_price: float | None
    marked_at: datetime | None
    mark_as_of: NotRequired[datetime | None]
    mark_stale: NotRequired[bool]
    source_venue_event_id: int | None
    position_cycle_public_id: str | None
    wallet_public_id: str


class PositionProjectionUpsertRow(TypedDict):
    """Upsert params for upsert_position_projection.

    Full-state snapshot of one (instrument, mode, wallet) position
    identity, aggregated across its component TradeService shards. The
    mark trio (``mark_price``/``marked_at``/``unrealized_pnl``) is NULL
    when no usable mark exists — stale-visible, never faked current.
    ``source_venue_event_id`` is the maximum durable venue-event
    watermark consumed into this state (NULL when none is known).
    """

    instrument_public_id: str
    mode: str
    wallet_public_id: str
    quantity: float
    average_price: float | None
    unrealized_pnl: float | None
    realized_pnl: float
    mark_price: float | None
    marked_at: datetime | None
    source_venue_event_id: int | None
    session_id: str
    sequence_id: int
    bus_time: datetime


class VenueAccountAttemptRow(TypedDict):
    """One venue account-observation attempt — the repository input (Phase 3).

    The caller (per-wallet account observer) supplies only the RAW outcome of a
    single poll attempt. The repository derives the coherent roll-up status,
    appends the observation, and materializes the SCD2 state — RETAINING the
    last good balance/position payloads and their true provenance from the
    LOCKED predecessor whenever this attempt did not freshly observe them. The
    caller never supplies the roll-up status, the payload-source id, or the
    retained payload: those cannot be caller-trusted without risking a stale or
    unrelated payload masquerading as fresh truth.

    ``balances_json``/``balance_observed_at`` are the FRESH balance read, set
    ONLY when ``balance_status`` is 'observed' or 'simulated' (else None — the
    repository retains the predecessor's). ``open_positions_json``/
    ``position_observed_at`` likewise, set only when ``position_status`` is
    'observed'. ``authoritative_until`` is the fresh balance's authority window
    (REQUIRED when the balance is freshly observed so the row can expire; None
    otherwise — the repository retains the predecessor's). ``bus_time`` is both
    the observation timestamp and the SCD2 effective time, clamped to
    ``max(bus_time, existing.timestamp)`` (clock-skew defense).
    """

    wallet_public_id: str
    exchange: str
    mode: str
    balance_status: str
    position_status: str
    valuation_status: str
    balances_json: str | None
    open_positions_json: str | None
    balance_observed_at: datetime | None
    position_observed_at: datetime | None
    authoritative_until: datetime | None
    error: str | None
    session_id: str
    sequence_id: int
    bus_time: datetime


class VenueAccountStateRow(TypedDict):
    """Row dict returned by get_venue_account_states (Phase 3).

    The stored ``sync_status`` is the raw attempt outcome; the EFFECTIVE
    read status (stale/clock_error) is derived by the read surface from
    ``balance_observed_at``/``authoritative_until``, never stored.
    """

    wallet_public_id: str
    exchange: str
    mode: str
    sync_status: str
    balance_status: str
    position_status: str
    valuation_status: str
    balances_json: str | None
    open_positions_json: str | None
    balance_observed_at: datetime | None
    position_observed_at: datetime | None
    current_attempt_observation_id: int
    balance_payload_source_observation_id: int | None
    position_payload_source_observation_id: int | None
    authoritative_until: datetime | None
    error: str | None
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class SpotReconciliationAnchorRow(TypedDict):
    """Immutable bootstrap evidence for one live cash account."""

    public_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    venue_account_state_public_id: str
    balance_observation_id: int
    source_watermark_kind: str
    source_watermark: int
    balances_json: str
    first_request_started_at: datetime
    first_request_completed_at: datetime
    second_request_started_at: datetime
    second_request_completed_at: datetime
    boundary_status: str
    inventory_status: str
    margin_status: str
    provenance: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    source_chain_tip: str
    venue_cursor_kind: str
    venue_cursor_scheme: str
    venue_cursor_value: str
    venue_cursor_requested_at: datetime
    venue_cursor_observed_at: datetime
    venue_cursor_confirmed_at: datetime
    source_watermark_requested_at: datetime
    source_watermark_captured_at: datetime


class MarginCashCutRow(TypedDict):
    """Immutable observation and execution boundary for one certified Kraken cash cut."""

    public_id: str
    wallet_public_id: str
    exchange: str
    mode: str
    method_config_public_id: str
    method_config_revision_id: int
    opening_generation_public_id: str
    account_scope: str
    credential_public_id: str
    credential_timestamp: datetime
    venue_account_state_public_id: str
    venue_account_observation_id: int
    terminal_receipt_id: str
    cutoff_text: str
    source_watermark: int
    source_chain_tip: str
    balances_json: str
    is_opening: bool


class MarginCashCertificateRow(TypedDict):
    """Immutable link between two certified cash cuts and one native ledger manifest."""

    public_id: str
    opening_cut_public_id: str
    closing_cut_public_id: str
    method_config_public_id: str
    native_manifest_ref: str
    evaluation_status: Literal["matched", "mismatched"]
    authoritative_until: datetime


class PortfolioReconciliationEvaluationRow(TypedDict):
    """One raw portfolio reconciliation evaluation supplied to the repository.

    The caller supplies only comparison evidence, account provenance, and the
    raw evaluation outcome. The repository derives the full-mismatch streak,
    drift-episode identity and lifecycle, observation lineage, and retained
    current-state detail provenance atomically.
    """

    wallet_public_id: str
    exchange: str
    mode: str
    method: str
    evaluation_status: str
    venue_account_state_public_id: str | None
    venue_account_observation_id: int | None
    account_authoritative_until: datetime | None
    source_watermark_kind: str | None
    source_watermark: int | None
    source_chain_tip: NotRequired[str | None]
    margin_certificate_public_id: NotRequired[str | None]
    anchor_public_id: str | None
    expected_json: str | None
    actual_json: str | None
    difference_json: str | None
    tolerance_json: str | None
    error: str | None
    session_id: str
    sequence_id: int
    bus_time: datetime


class PortfolioReconciliationLineageObservationRow(TypedDict):
    """Observation fields required to validate reconciliation-state lineage."""

    id: int
    wallet_public_id: str
    exchange: str
    mode: str
    method: str
    evaluation_status: str
    venue_account_state_public_id: str | None
    venue_account_observation_id: int | None
    account_authoritative_until: datetime | None
    source_watermark_kind: str | None
    source_watermark: int | None
    source_chain_tip: NotRequired[str | None]
    margin_certificate_public_id: NotRequired[str | None]
    anchor_public_id: str | None
    expected_json: str | None
    actual_json: str | None
    difference_json: str | None
    tolerance_json: str | None
    resulting_full_mismatch_count: int
    drift_episode_public_id: str | None
    error: str | None
    timestamp: datetime
    session_id: str
    sequence_id: int


class PortfolioReconciliationMethodConfigRow(TypedDict):
    """Active operator-authored reconciliation method classification."""

    wallet_public_id: str
    exchange: str
    mode: str
    method: str
    classified_after_observation_id: int | None
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class PortfolioReconciliationStateRow(TypedDict):
    """Sentinel-active reconciliation state returned by the repository."""

    wallet_public_id: str
    exchange: str
    mode: str
    method: str
    current_evaluation_status: str
    current_observation_id: int
    last_full_observation_id: int | None
    last_full_outcome: str | None
    detail_source_observation_id: int | None
    consecutive_full_mismatches: int
    open_drift_episode_public_id: str | None
    anchor_public_id: str | None
    venue_account_state_public_id: str | None
    venue_account_observation_id: int | None
    source_watermark_kind: str | None
    source_watermark: int | None
    source_chain_tip: NotRequired[str | None]
    expected_json: str | None
    actual_json: str | None
    difference_json: str | None
    tolerance_json: str | None
    reconciled_at: datetime | None
    authoritative_until: datetime | None
    error: str | None
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class PortfolioDriftEpisodeRow(TypedDict):
    """Active open portfolio-drift episode projected for read validation."""

    wallet_public_id: str
    exchange: str
    mode: str
    status: str
    opened_at: datetime
    trigger_observation_id: int
    last_observation_id: int
    details_source_observation_id: int
    latest_full_mismatch_count: int
    public_id: str


class PortfolioDriftEpisodeTransitionRow(TypedDict):
    """Portfolio-drift lifecycle version created by one exact evaluation."""

    wallet_public_id: str
    exchange: str
    mode: str
    status: str
    opened_at: datetime
    closed_at: datetime | None
    trigger_observation_id: int
    last_observation_id: int
    latest_full_mismatch_count: int
    resolution_reason: str | None
    public_id: str
    session_id: str
    sequence_id: int


class PortfolioReconciliationReadContextRow(TypedDict):
    """Complete context for one fail-closed account and reconciliation view.

    ``duplicate_active_rows`` invalidates the whole account presentation,
    including its nested reconciliation view, because no selected active row
    can be treated as authoritative when persisted identity truth is
    ambiguous.
    """

    account_state: VenueAccountStateRow
    duplicate_active_rows: bool
    state: PortfolioReconciliationStateRow | None
    observations: list[PortfolioReconciliationLineageObservationRow]
    config: PortfolioReconciliationMethodConfigRow | None
    latest_ordered_observation_id: int | None
    latest_appended_observation_id: int | None
    open_drift_episode: PortfolioDriftEpisodeRow | None
    spot_anchor: SpotReconciliationAnchorRow | None
    margin_authority: NotRequired[MarginCashReadAuthority | None]
    margin_capture_refusal: NotRequired[MarginCashCaptureRefusal]


class SettingRow(TypedDict):
    """Row dict returned by get_settings and get_setting_by_key."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    key: str
    value: str
    category: str
    description: str | None
    updated_by: str | None


class TradeCommandRow(TypedDict):
    """Row dict returned by trade command queries."""

    id: NotRequired[int]
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    command_type: str
    shard_key: str
    exchange: str
    instrument: str
    mode: str
    strategy_id: str
    client_order_id: str
    venue_client_id: str
    idempotency_key: str | None
    side: str
    order_type: str
    quantity: float
    price: float | None
    stop_price: float | None
    leverage: int | None
    reduce_only: bool
    post_only: bool
    status: str
    attempt_count: int
    last_error: str | None
    created_at: datetime
    dispatched_at: datetime | None
    acked_at: datetime | None
    terminal_at: datetime | None
    exchange_order_id: str | None
    supersedes_command_id: str | None
    correlation_id: str
    wallet_public_id: str | None
    operator_public_id: str | None
    user_public_id: str | None
    source_surface: str
    plan_public_id: NotRequired[str | None]
    signal_public_id: NotRequired[str | None]
    ai_review_public_id: NotRequired[str | None]
    submitted_notional_usd: NotRequired[float | None]
    origin: NotRequired[str]
    replay_window_start: NotRequired[datetime | None]
    replay_window_end: NotRequired[datetime | None]


class TradeCommandDispatchUpdate(TypedDict):
    """One row in a bulk DISPATCHED-status SCD2 transition.

    Consumed by
    :py:meth:`~snapper.data.repository.SQLAlchemyRepository.bulk_dispatch_trade_commands`
    to commit N close+insert transitions inside a single session+commit
    instead of paying per-row round-trips on the outbox dispatcher hot
    loop.
    """

    public_id: str
    bus_time: datetime
    session_id: str
    sequence_id: int
    dispatched_at: datetime
    attempt_count: int


class TradeCommandCasOptions(TypedDict, total=False):
    """Optional field overrides for trade-command CAS transitions.

    Passed via ``Unpack`` so :meth:`SQLAlchemyRepository.cas_trade_command_status`
    and :meth:`SQLAlchemyRepository.advance_trade_command_lifecycle` can carry
    an explicit ``attempt_count`` without widening their positional signatures.
    """

    attempt_count: int | None


class UserTradingCapsRow(TypedDict):
    """Active per-user trading-caps row projection.

    Every cap field is nullable — a NULL cap means unbounded for
    that axis. Consumed by
    class:`~snapper.application.trade.caps_enforcer.TradingCapsEnforcer`
    to evaluate submission admissibility.
    """

    public_id: str
    user_public_id: str
    max_order_quantity_per_instrument: JsonObject | None
    max_open_orders: int | None
    max_daily_notional_usd: float | None
    max_cancels_per_minute: int | None


class UserActiveTokenInsertRow(TypedDict):
    """Insert row for ``user_active_tokens``.

    Populated by :meth:`TokenManager.persist_tokens` on every
    successful ``create_tokens()`` so the inventory mirrors every
    outstanding access + refresh JWT. ``token_type`` is the literal
    string ``"access"`` or ``"refresh"``; ``token_hash`` is the
    SHA-256 hex of the full JWT (reversing to raw JWT is not
    supported — only byte-for-byte equality on the hash column is
    used by :meth:`Repository.get_active_token_by_hash`).
    Every field maps 1:1 to a NOT NULL column on
    class:`~snapper.data.models.UserActiveToken` except
    ``revoked_at`` which starts NULL and is flipped by the kill
    switch / refresh-rotation paths.
    """

    public_id: str
    user_public_id: str
    jti: str
    token_hash: str
    token_type: str
    issued_at: datetime
    expires_at: datetime


class UserActiveTokenVerificationRow(TypedDict):
    """Read projection for DB-backed ``verify_token``.

    Returned by :meth:`Repository.get_active_token_by_hash` for the
    per-request validation path. The row combines the non-temporal
    ``user_active_tokens`` lifecycle columns with the
    ``users.is_active`` flag so the verifier can reject tokens owned
    by a deactivated user in a single round-trip instead of issuing
    a second SELECT.
    ``revoked_at IS NOT NULL`` or ``user_is_active is False`` →
    verify fails. Both states are cached in the 30-second LRU to
    keep the hot path O(1).

    ``token_type`` and ``jti`` carry the credential's PURPOSE. The
    signed JWT distinguishes a refresh credential from an access
    credential only by a ``refresh_`` prefix on its ``jti``, and
    nothing on the wire is authenticated as a purpose claim — the
    long-lived delegate tokens minted before purpose was ever
    considered carry no such claim at all. The hash-bound inventory
    row, written by the issuer, is therefore the authority: it says
    what the credential WAS MINTED AS, works identically for tokens
    minted before and after this projection widened, and the signed
    ``jti`` must corroborate it. A verifier that projects lifecycle
    without purpose cannot tell a 30-day refresh credential from a
    15-minute access credential, so both fields are part of the
    minimum a caller needs to decide acceptance.
    """

    user_public_id: str
    revoked_at: datetime | None
    expires_at: datetime
    user_is_active: bool
    token_type: str
    jti: str


class InstrumentSourceResolution(TypedDict):
    """Outcome of the source→paper identity resolution (PnL Phase 1).

    ``valuation_public_id`` is the identity caps and the USD oracle
    should key by — the SOURCE instrument for a mapped paper
    instrument, else the input echoed back. ``is_paper`` and
    ``mapped`` let the caps enforcer distinguish an unmapped paper
    instrument (source-keyed caps must FAIL CLOSED — the configured
    key cannot be found, which must never read as unbounded) from a
    non-paper instrument whose identity is already canonical.
    """

    valuation_public_id: str
    is_paper: bool
    mapped: bool


class InstrumentTickRouteRow(TypedDict):
    """Authoritative active instrument and feed-source binding at a snapshot time.

    Attributes:
        instrument_public_id: Active instrument UUID queried.
        exchange: Execution venue stored on the active ``Instrument`` row.
        source_exchange: Authoritative market-data feed venue for a paper
            instrument, or ``None`` for non-paper or unmapped paper rows.
        native_symbol: Active canonical symbol joined from ``Symbol``.
        source_instrument_public_id: Active source twin instrument UUID for a
            mapped paper instrument (or ``instrument_public_id`` itself for a
            non-paper venue); ``None`` when a paper instrument lacks an active
            source twin at the requested snapshot time.
    """

    instrument_public_id: str
    exchange: str
    source_exchange: str | None
    native_symbol: str
    source_instrument_public_id: str | None


class UserRecentSubmitRow(TypedDict):
    """Row returned by ``get_user_recent_submits`` for notional-cap math.

    Projects only the fields the enforcer needs to compute rolling
    24h USD notional accounting. ``TradeCommand`` stores
    ``instrument`` as the native symbol (e.g., ``"BTC-USD"``) plus
    ``exchange``. Legacy quote evidence uses catalog versions active at
    command creation, never the native spelling or today's FX rate.
    Sum precedence in the enforcer: ``submitted_notional_usd`` (the
    admission-time USD quote snapshotted by the caps enforcer) when
    non-NULL, else legacy ``quantity × price`` only with explicit USD quote
    evidence and a retained price, else skip unpriced protective closes
    (closing children of ``bracket`` / ``trailing_stop`` plans). All other
    unpriced history fails closed.
    """

    instrument: str
    exchange: str
    quantity: float
    price: float | None
    submitted_notional_usd: float | None
    legacy_usd_base_notional_is_proven: NotRequired[bool]
    is_protective_close: NotRequired[bool]


class VenueEventRow(TypedDict):
    """Row dict returned by venue event queries and enriched for projection."""

    id: int
    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    event_type: str
    shard_key: str
    wallet_public_id: NotRequired[str]
    command_public_id: str | None
    exchange: str
    instrument: str
    mode: str
    exchange_order_id: str | None
    client_order_id: str | None
    venue_client_id: str | None
    side: str | None
    status: str | None
    fill_price: float | None
    fill_size: float | None
    cum_fill_size: float | None
    fee: float | None
    fee_asset: str | None
    exec_id: str | None
    trade_id: str | None
    error: str | None
    venue_timestamp: datetime | None
    received_at: datetime
    payload_json: NotRequired[str | None]
    liquidity_role: NotRequired[str]
    paired_group_id: NotRequired[str | None]
    linear_contract_size: NotRequired[Decimal]
    spot_financing: NotRequired[Literal["spot", "margin", "unknown", "conflict"]]


class TradeProjectionCheckpointRow(TypedDict):
    """Row dict returned by checkpoint queries."""

    public_id: str
    shard_key: str
    projection_calc_version: int | None
    position_qty: float
    entry_price: float | None
    position_opened_at: datetime | None
    cash: float
    peak_equity: float
    realized_pnl: float
    turnover: float
    last_venue_event_id: int | None
    last_venue_event_at: datetime | None
    open_command_ids: str | None
    seen_exec_ids: str
    checkpoint_at: datetime
    session_id: str
    wallet_public_id: NotRequired[str]
    operator_public_id: str | None


ORDER_FILL_REPORTED: Final = "order_fill_reported"
"""Venue event for a quantity that the venue reported and nobody booked yet.

Only the restart of an executor reads it. It proves neither a fill nor a final
quantity, so commands, guards and positions ignore it.
"""


class RecordVenueEventParams(TypedDict, total=False):
    """Caller-facing params for _record_venue_event.

    Required keys identify the event. Optional keys carry event-type-specific
    data (fills, errors, etc.). The executor fills envelope fields (shard_key,
    mode, timestamps, session tracking) before persisting.
    """

    event_type: str
    exchange_name: str
    instrument: str
    exchange_order_id: str | None
    client_order_id: str | None
    side: str | None
    status: str | None
    fill_price: float | None
    fill_size: float | None
    cum_fill_size: float | None
    fee: float | None
    fee_asset: str | None
    exec_id: str | None
    trade_id: str | None
    error: str | None
    venue_timestamp: datetime | None
    strategy_tag: str | None
    liquidity_role: str | None
    payload_json: str | None


class TradeCommandInsertRow(TypedDict, total=False):
    """Insert params for insert_trade_command.

    Required keys match the ORM model's NOT NULL columns.
    Optional keys have server-side defaults or are nullable.
    """

    command_type: str
    shard_key: str
    exchange: str
    instrument: str
    mode: str
    strategy_id: str
    client_order_id: str
    venue_client_id: str
    side: str
    order_type: str
    quantity: float
    price: float | None
    stop_price: float | None
    leverage: int | None
    reduce_only: bool
    post_only: bool
    status: str
    created_at: datetime
    correlation_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    idempotency_key: str | None
    supersedes_command_id: str | None
    wallet_public_id: str
    operator_public_id: str | None
    user_public_id: str | None
    plan_public_id: str | None
    exchange_order_id: str | None
    source_surface: str
    signal_public_id: str | None
    ai_review_public_id: str | None
    submitted_notional_usd: float | None
    origin: str
    replay_window_start: datetime | None
    replay_window_end: datetime | None


class VenueEventInsertRow(TypedDict, total=False):
    """Insert params for insert_venue_event.

    Required keys are the mandatory event envelope fields.
    Optional keys correspond to nullable columns or event-type-specific data.
    """

    event_type: str
    shard_key: str
    exchange: str
    instrument: str
    mode: str
    received_at: datetime
    session_id: str
    sequence_id: int
    timestamp: datetime
    command_public_id: str | None
    exchange_order_id: str | None
    client_order_id: str | None
    venue_client_id: str | None
    side: str | None
    status: str | None
    fill_price: float | None
    fill_size: float | None
    cum_fill_size: float | None
    fee: float | None
    fee_asset: str | None
    exec_id: str | None
    trade_id: str | None
    error: str | None
    venue_timestamp: datetime | None
    payload_json: str | None
    wallet_public_id: str
    liquidity_role: str
    paired_group_id: str | None


class PairedExecutionGroupInsertRow(TypedDict, total=False):
    """Insert params for insert_paired_execution_group."""

    public_id: str
    wallet_public_id: str
    operator_public_id: str | None
    strategy_id: str
    policy: str
    expected_leg_count: int
    group_key: str
    status: str
    assembly_deadline: datetime
    fill_deadline: datetime
    failure_reason: str | None
    halted_at: datetime | None
    created_at: datetime
    session_id: str
    sequence_id: int
    timestamp: datetime


class PairedExecutionGroupRow(TypedDict):
    """Row dict returned by paired-execution group queries."""

    id: int
    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    wallet_public_id: str
    operator_public_id: str | None
    strategy_id: str
    policy: str
    expected_leg_count: int
    group_key: str
    status: str
    assembly_deadline: datetime
    fill_deadline: datetime
    failure_reason: str | None
    halted_at: datetime | None
    created_at: datetime


class PairedExecutionLegInsertRow(TypedDict, total=False):
    """Insert params for insert_paired_execution_leg."""

    public_id: str
    group_public_id: str
    leg_index: int
    exchange: str
    mode: str
    instrument: str
    shard_key: str
    side: str
    target_qty: float
    signal_public_id: str
    command_public_id: str | None
    client_order_id: str | None
    exchange_order_id: str | None
    status: str
    filled_signed_qty: float
    compensated_signed_qty: float
    compensation_seq: int
    last_venue_event_id: int | None
    wallet_public_id: str
    operator_public_id: str | None
    created_at: datetime
    session_id: str
    sequence_id: int
    timestamp: datetime


class PairedExecutionLegRow(TypedDict):
    """Row dict returned by paired-execution leg queries."""

    id: int
    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    group_public_id: str
    leg_index: int
    exchange: str
    mode: str
    instrument: str
    shard_key: str
    side: str
    target_qty: float
    signal_public_id: str
    command_public_id: str | None
    client_order_id: str | None
    exchange_order_id: str | None
    status: str
    filled_signed_qty: float
    compensated_signed_qty: float
    compensation_seq: int
    last_venue_event_id: int | None
    wallet_public_id: str
    operator_public_id: str | None
    created_at: datetime


class PairedExecutionHaltInsertRow(TypedDict, total=False):
    """Insert params for insert_paired_execution_halt."""

    public_id: str
    wallet_public_id: str
    operator_public_id: str | None
    strategy_id: str
    mode: str
    group_key: str
    group_public_id: str
    reason: str
    created_at: datetime
    session_id: str
    sequence_id: int
    timestamp: datetime


class PairedExecutionHaltRow(TypedDict):
    """Row dict returned by paired-execution halt queries."""

    id: int
    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    wallet_public_id: str
    operator_public_id: str | None
    strategy_id: str
    mode: str
    group_key: str
    group_public_id: str
    reason: str
    created_at: datetime


class PairedExecutionGroupFieldUpdate(TypedDict, total=False):
    """Mutable group fields applied to a status-transition successor row."""

    failure_reason: str | None
    halted_at: datetime | None


class PairedExecutionLegFieldUpdate(TypedDict, total=False):
    """Mutable leg fields applied to a status-transition successor row."""

    command_public_id: str | None
    client_order_id: str | None
    exchange_order_id: str | None
    filled_signed_qty: float
    compensated_signed_qty: float
    compensation_seq: int
    last_venue_event_id: int | None


class InstrumentSpecRow(TypedDict):
    """Specification read row with optional explicit economic payoff evidence.

    Real repository serializers always emit the nullable monetary fields.
    Optional keys let older fixtures and callers preserve honest absence;
    consumers must refuse monetary interpretation when the tuple is missing.
    """

    instrument_public_id: str
    tick_size: float | None
    lot_size: float | None
    min_order_size: float | None
    max_order_size: float | None
    cost_decimals: int | None
    qty_decimals: int | None
    margin_initial: float | None
    position_limit_long: int | None
    position_limit_short: int | None
    status: str | None
    contract_size: Decimal | None
    quantity_unit: str | None
    native_order_quantity_unit: NotRequired[str | None]
    contract_payoff_model: NotRequired[str | None]
    contract_value_currency: NotRequired[str | None]
    settlement_currency: NotRequired[str | None]
    spec_public_id: NotRequired[str]
    spec_timestamp: NotRequired[datetime]
    spec_source: str | None
    spec_version: str | None
    spec_observed_at: datetime | None
    observation_spans: NotRequired[tuple[InstrumentSpecObservationSpanRow, ...]]
    unit_certified: bool
    expiry_at: datetime | None
    instrument_kind: str | None
    funding_type: str | None
    funding_frequency_hours: int | None
    rollover_rate_long: float | None
    rollover_rate_short: float | None
    max_funding_rate: float | None


class InstrumentValuationMetadataRow(TypedDict):
    """Clock-free active identity and specification for notional valuation."""

    exchange: str
    base: str
    quote: str
    spec: InstrumentSpecRow | None


class PositionDisplayFactRow(TypedDict):
    """Batched spec columns used to classify position dust.

    One row is the active instrument identity plus the spec columns the
    dust classifier needs. Spec columns are null when the instrument has
    no active specification. Observation spans are not part of this read.
    """

    instrument_public_id: str
    exchange: str
    base: str
    quote: str | None
    lot_size: float | None
    tick_size: float | None
    min_order_size: float | None
    contract_size: Decimal | None
    quantity_unit: str | None
    native_order_quantity_unit: str | None
    contract_payoff_model: str | None
    contract_value_currency: str | None
    settlement_currency: str | None
    instrument_kind: str | None


class ActiveCandlePriceRow(TypedDict):
    """Newest active 1m candle close and opening time for an instrument."""

    candle_public_id: str
    instrument_public_id: str
    close: float | None
    open_at: datetime
    timestamp: datetime


class UsdFxCandleCandidateRow(TypedDict):
    """Current forex identity and newest active 1m candle close evidence."""

    candle_public_id: str
    instrument_public_id: str
    exchange: str
    base: str
    quote: str
    close: float | None
    open_at: datetime


class SpotAssetPrecisionEvidenceRow(TypedDict):
    """Active precision evidence for one exact venue asset identity."""

    exchange: str
    asset: str
    balance_decimals: int | None
    balance_source: str | None
    balance_version: str | None
    balance_observed_at: datetime | None
    fee_decimals: int | None
    fee_source: str | None
    fee_version: str | None
    fee_observed_at: datetime | None


class SpotAssetPrecisionEvidenceUpsertRow(TypedDict):
    """SCD2 write payload with independently replaceable evidence planes."""

    exchange: str
    asset: str
    balance_decimals: int | None
    balance_source: str | None
    balance_version: str | None
    balance_observed_at: datetime | None
    fee_decimals: int | None
    fee_source: str | None
    fee_version: str | None
    fee_observed_at: datetime | None
    session_id: str
    sequence_id: int
    timestamp: datetime


@dataclass(frozen=True)
class FuturesReconciliationBundle:
    """One transactionally consistent futures evaluator input bundle.

    ``projection`` follows from the fills that snapper booked. The orders of the futures
    target keeper bypass that path, so ``keeper_rounds`` is a second source of expected
    quantity: its live rounds of this wallet that can hold something and are neither over
    nor overdue.
    """

    projection: list[PositionRow] | None
    instrument_public_ids_by_symbol: dict[str, str]
    specs_by_instrument_public_id: dict[str, InstrumentSpecRow | None]
    error: str | None = None
    keeper_rounds: tuple[KeeperRound, ...] = ()


class SpotReplayExecutionSourceRow(TypedDict):
    """One replay-range execution row projected for the spot evaluator.

    A field-for-field persistence mirror of the evaluator's
    ``SpotReplayExecutionRow`` dataclass, keyed by the per-scope
    ``scope_sequence`` counter; the raw decimal strings and their provenance
    pass through verbatim (they are the exactness evidence, never normalized
    by the DAL).
    """

    scope_sequence: int
    wallet_public_id: str
    exchange: str
    mode: str
    status: str
    instrument_public_id: str
    symbol: str
    base_asset: str
    quote_asset: str
    side: str
    price: float
    size: float
    fee: float
    fee_asset: str
    price_decimal: str | None
    size_decimal: str | None
    fee_decimal: str | None
    counter_amount_decimal: str | None
    numeric_provenance: str | None


class SpotInstrumentIdentitySourceRow(TypedDict):
    """Canonical instrument identity projected for the spot evaluator."""

    instrument_public_id: str
    symbol: str
    base_asset: str
    quote_asset: str


@dataclass(frozen=True)
class SpotReconciliationBundle:
    """One transactionally consistent spot evaluator input bundle.

    Every collection is read inside a single snapshot transaction pinned to the
    capture's ``as_of`` instant; ``range_complete`` is the counted contiguity
    proof over ``(anchor.source_watermark, boundary_watermark]``. ``anchor`` is
    ``None`` for an unanchored account (the evaluator classifies that itself);
    ``error`` names the exact fail-closed reason when the bundle cannot be
    certified, in which case every collection is empty.

    ``replay`` is the EFFECTIVE range: contiguity is counted over the raw rows
    first — so a correction can never make a gap look like a complete range —
    and only then are the bookings the annulment manifest repudiates at
    ``as_of`` dropped from the fold. ``range_complete`` therefore stays a
    statement about the physical ledger, and ``len(replay)`` may legitimately
    be smaller than the counted range.
    """

    anchor: SpotReconciliationAnchorRow | None
    replay: list[SpotReplayExecutionSourceRow]
    instruments_by_public_id: dict[str, SpotInstrumentIdentitySourceRow]
    specs_by_instrument_public_id: dict[str, InstrumentSpecRow | None]
    asset_precisions: dict[str, SpotAssetPrecisionEvidenceRow]
    previously_confirmed_assets: frozenset[str]
    range_complete: bool
    boundary_chain_tip: str | None = None
    error: str | None = None


class InstrumentFrontMonthRow(TypedDict):
    """Repository projection for front-month instrument.

    Joined across multiple temporal tables; API handler mints provenance.
    """

    instrument_public_id: str
    native_symbol: str
    exchange: str
    expiry_at: datetime
    relationship_type: str
    contract_family: str | None


class InstrumentContractRow(TypedDict):
    """Repository projection for futures contract listing.

    Same minted-provenance pattern as InstrumentFrontMonthRow.
    """

    instrument_public_id: str
    native_symbol: str
    exchange: str
    expiry_at: datetime | None
    instrument_kind: str | None
    relationship_type: str
    contract_family: str | None
    is_front_month: bool


class UnderlyingAssetRow(TypedDict):
    """Row dict returned by underlying asset queries."""

    public_id: str
    ticker: str
    name: dict[str, str]
    asset_class: str
    sector: str | None
    description: dict[str, str] | None
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument_count: int


class InstrumentUnderlyingRow(TypedDict):
    """Row dict returned by instrument-underlying mapping queries."""

    public_id: str
    instrument_public_id: str
    underlying_public_id: str
    relationship_type: str
    contract_family: str | None
    native_symbol: str
    exchange: str
    asset_type: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class InstrumentRelatedRow(TypedDict):
    """Row dict returned by Repository.get_related_instruments_for_symbol.

    One instrument that shares an underlying with a UI-selected symbol.
    The ``is_selected`` flag is True for exactly the row that matches the
    (exchange, native_symbol) input so the frontend can render the chip
    with the ``aria-current`` highlight without re-deriving identity.
    """

    instrument_public_id: str
    native_symbol: str
    exchange: str
    relationship_type: str
    contract_family: str | None
    asset_type: str
    is_selected: bool


class CheckpointUpsertRow(TypedDict):
    """Upsert params for upsert_checkpoint.

    All fields are required since checkpoints are full-state snapshots.
    """

    shard_key: str
    projection_calc_version: NotRequired[int]
    position_qty: float
    entry_price: float | None
    position_opened_at: datetime | None
    cash: float
    peak_equity: float
    realized_pnl: float
    turnover: float
    last_venue_event_id: int | None
    last_venue_event_at: datetime | None
    open_command_ids: str | None
    seen_exec_ids: str
    checkpoint_at: datetime
    session_id: str
    sequence_id: int
    bus_time: datetime
    wallet_public_id: str
    operator_public_id: NotRequired[str | None]


class OrderResolutionGuardInsertRow(TypedDict):
    """Guard row staged in the transaction that inserts a live order's command."""

    wallet_public_id: str
    exchange: str
    client_order_id: str
    instrument: str
    side: str
    quantity: float
    opened_at: datetime


class BookedFillInsertRow(TypedDict):
    """Consumer dedupe row written in the transaction that books the fill."""

    wallet_public_id: str
    exchange: str
    client_order_id: str
    exec_key: str
    quantity: float
    shard_key: str
    booked_at: datetime


class ContinuousCandleRow(TypedDict):
    """Row dict for continuous contract candle series.

    Extends the candle concept with contract provenance and
    adjustment metadata for stitched futures series.
    """

    open_at: datetime
    timeframe: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None
    trades: int | None
    source_contract: str
    adjustment_factor: float | None


class FundingRateRow(TypedDict):
    """Row dict returned by funding rate queries."""

    public_id: str
    instrument_public_id: str
    exchange: str
    rate_type: str
    direction: str
    rate: float
    notional_asset: str
    effective_from: datetime
    source: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class FundingRateInsertRow(TypedDict):
    """Insert params for insert_funding_rate.

    All fields are required since each row carries its own provenance
    envelope and exchange-side ``effective_from`` timestamp.
    """

    instrument_public_id: str
    exchange: str
    rate_type: str
    direction: str
    rate: float
    notional_asset: str
    effective_from: datetime
    source: str
    session_id: str
    sequence_id: int
    timestamp: datetime


class AccrualLedgerRow(TypedDict):
    """Row dict returned by accrual ledger queries."""

    public_id: str
    instrument_public_id: str
    mode: str
    accrual_type: str
    accrued_at: datetime
    amount: float
    amount_asset: str
    rate: float
    notional: float
    position_quantity_at_accrual: float
    exchange: str
    timestamp: datetime
    session_id: str
    sequence_id: int


class AccrualRetirementScope(TypedDict):
    """Wallet, instrument and mode whose current accrual versions retire together."""

    wallet_public_id: str
    instrument_public_id: str
    mode: str


class AccrualLedgerInsertRow(TypedDict):
    """Insert params for insert_accrual.

    All fields are required since accruals materialize the periodic
    charge applied to a position and need full provenance.
    ``wallet_public_id`` is mandatory (NOT NULL in the schema);
    ``operator_public_id`` stays optional because strategy-driven
    accruals are not necessarily initiated by a human operator.
    """

    instrument_public_id: str
    mode: str
    accrual_type: str
    accrued_at: datetime
    amount: float
    amount_asset: str
    rate: float
    notional: float
    position_quantity_at_accrual: float
    exchange: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    wallet_public_id: str
    operator_public_id: NotRequired[str | None]


class ScopeGrantRow(TypedDict):
    """Row dict returned by scope grant queries.

    One row per ``wallet_operator_scope_grants`` SCD2 version. ``scope_kind``
    is exactly one of ``"underlying"`` / ``"instrument"``, and exactly one of
    ``underlying_public_id`` / ``instrument_public_id`` is non-NULL — enforced
    at the DB layer by the ``ck_scope_grants_scope_kind_xor`` CHECK constraint.
    """

    public_id: str
    operator_public_id: str
    wallet_public_id: str
    granted_by_user_public_id: str
    scope_kind: str
    underlying_public_id: str | None
    instrument_public_id: str | None
    note: str | None
    timestamp: datetime
    known_to: datetime
    session_id: str
    sequence_id: int


class WalletUserReadGrantRow(TypedDict):
    """Row dict returned by wallet user read-grant queries.

    One row per ``wallet_user_read_grants`` SCD2 version. The read plane is
    keyed on the USER, not on an operator, so several distinct users may hold
    an active grant on the same wallet at once — something the
    instrument-exclusive operator scope-grant plane can never express.

    ``granted_by_user_public_id`` is None for a seed-provisioned grant (no
    human granter). ``known_to`` is carried so a revoked row's projection can
    report the close time it was written with.
    """

    public_id: str
    user_public_id: str
    wallet_public_id: str
    granted_by_user_public_id: str | None
    note: str | None
    timestamp: datetime
    known_to: datetime
    session_id: str
    sequence_id: int


class WalletCredentialRow(TypedDict):
    """Row dict returned by wallet credential queries.

    One row per active ``wallet_credentials`` SCD2 version. The
    ``encrypted_payload`` is the Fernet-encrypted JSON envelope whose
    inner shape depends on ``credential_type`` (see ``WalletCredential``
    docstring). Decryption is the caller's responsibility — the
    repository never returns plaintext to keep accidental logging /
    serialization safe.
    """

    public_id: str
    wallet_public_id: str
    exchange: str
    credential_type: str
    encrypted_payload: str
    label: str | None
    timestamp: datetime
    session_id: str
    sequence_id: int


class OperatorRow(TypedDict):
    """Row dict returned by operator queries.

    One row per active ``operators`` SCD2 version. Used by login flows
    that need to compute the operator set ADMIN users automatically
    receive (every active operator), and by future API endpoints that
    list operators a user can act AS.
    """

    public_id: str
    label: str
    description: str | None
    timestamp: datetime
    session_id: str
    sequence_id: int


class WalletRow(TypedDict):
    """Row dict returned by wallet queries.

    One row per active ``wallets`` SCD2 version. Exposes the label
    description, and paper flag so frontend pickers can
    render the accessible wallet catalogue without a second lookup.
    The encrypted credential payload lives on a separate table
    (``wallet_credentials``) and is never co-returned with WalletRow
    to keep the read surface free of sensitive data.
    """

    public_id: str
    label: str
    description: str | None
    is_paper: bool
    timestamp: datetime
    session_id: str
    sequence_id: int


class UserOperatorMembershipRow(TypedDict):
    """Row dict returned by user-operator membership queries.

    One row per active ``user_operator_memberships`` SCD2 version. Carries
    enough fields for the login flow to derive ``operator_public_ids`` /
    ``primary_operator_public_id`` for ``AuthPrincipal``.
    """

    public_id: str
    user_public_id: str
    operator_public_id: str
    is_primary: bool
    timestamp: datetime
    session_id: str
    sequence_id: int


class DeskMemberRow(TypedDict):
    """Human user joined to one active desk membership."""

    membership_public_id: str
    user_public_id: str
    operator_public_id: str
    username: str
    email: str | None
    role: str
    is_active: bool
    created_at: datetime
    default_language: str | None
    user_timestamp: datetime
    user_session_id: str
    user_sequence_id: int
    is_primary: bool
    attached_at: datetime


@dataclass(frozen=True)
class DeskMembershipAttach:
    """Parameters for one serialized human-viewer desk attachment."""

    username: str
    operator_public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


@dataclass(frozen=True)
class DeskMembershipDetach:
    """Parameters for one serialized human-viewer desk detachment."""

    username: str
    operator_public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int


@dataclass(frozen=True)
class DeskMembershipDetachResult:
    """Committed authority reduction returned by the repository."""

    membership_public_id: str
    user_public_id: str
    username: str
    operator_public_id: str
    detached_at: datetime
    promoted_operator_public_id: str | None


class InstrumentOrderCapabilityRow(TypedDict):
    """Read projection for instrument_order_capabilities queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument_public_id: str
    exchange: str
    supported_order_types: list[str]
    supports_post_only: bool
    supports_reduce_only: bool
    supports_amend_in_place: bool
    supports_native_stop_loss: bool
    supports_native_take_profit: bool
    supports_trailing_stop_client_side: bool
    supports_market_making: bool
    supports_short_selling: bool
    supports_leverage: bool
    max_leverage_long: float
    max_leverage_short: float
    min_notional: float | None
    max_order_size: float | None
    top_of_book_quality: str


class VenueFeeScheduleRow(TypedDict):
    """Read projection for venue_fee_schedules queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    exchange: str
    instrument_public_id: str | None
    fee_tier: str
    maker_bps: float
    taker_bps: float
    min_volume_30d: float | None
    currency: str


class ExecutionPlanRow(TypedDict):
    """Read projection for execution_plans queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    plan_type: str
    created_by_user_id: str | None
    created_by_strategy: str | None
    created_via: str
    instrument_public_id: str
    exchange: str
    mode: str
    shard_key: str
    wallet_public_id: str
    operator_public_id: str | None
    total_quantity: float
    filled_quantity: float
    side: str
    parent_plan_public_id: str | None
    position_cycle_public_id: str | None
    params: JsonObject
    status: str
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    expires_at: datetime | None
    cancel_requested_at: datetime | None
    last_evaluated_at: datetime | None
    last_error: str | None
    idempotency_key: str | None
    cancel_idempotency_key: str | None


class ExecutionPlanInsertRow(TypedDict, total=False):
    """Insert params for insert_execution_plan."""

    plan_type: str
    created_by_user_id: str | None
    created_by_strategy: str | None
    created_via: str
    instrument_public_id: str
    exchange: str
    mode: str
    shard_key: str
    wallet_public_id: str
    operator_public_id: str | None
    total_quantity: float
    side: str
    params: JsonObject
    status: str
    created_at: datetime
    parent_plan_public_id: str | None
    position_cycle_public_id: str | None
    expires_at: datetime | None
    idempotency_key: str | None
    cancel_idempotency_key: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class CancelClaimResult(TypedDict):
    """Discriminated result of :meth:`Repository.claim_execution_plan_cancel`.

    The CAS-style cancel claim returns this structured shape so the
    service layer can dispatch on ``outcome`` without re-reading the
    plan or interpreting raw exceptions.

    ``outcome`` values:

    - ``claimed`` — caller's key was atomically written; ``plan``
      carries the new SCD2 row.
    - ``replay`` — active row already carries the caller's key; the
      caller is an idempotent retry. ``plan`` carries the existing
      row (callers short-circuit without emitting another cancel
      command).
    - ``key_mismatch`` — active row has a DIFFERENT non-null cancel
      idempotency key; caller's key cannot claim this plan.
    - ``in_progress`` — status is ``cancel_requested`` with no caller
      key match; another caller (REST or different MCP key) is in
      flight. ``plan`` carries the active row.
    - ``terminal`` — plan is in a terminal status. ``plan`` carries
      the active row so the caller can surface the final state.
    - ``not_found`` — no active row exists at ``bus_time``.

    ``protective_child_unsent`` means the wallet fence proved the current live
    replacement had not reached the send boundary. The successful claim already
    made the plan terminal and no venue cancel is required.
    """

    outcome: str
    plan: ExecutionPlanRow | None
    protective_child_unsent: NotRequired[bool]


def protective_plan_cancel_child(params: JsonObject) -> str | None:
    """Return the unambiguous single protective child in current or legacy params."""
    children = params.get("child_client_order_ids")
    legacy = params.get("child_client_order_id")
    if children in (None, []):
        return legacy if isinstance(legacy, str) and legacy else None
    if not isinstance(children, list) or len(children) != 1:
        return None
    child = children[0]
    return child if isinstance(child, str) and child and legacy in (None, child) else None


class ExecutionPlanCheckpointRow(TypedDict):
    """Read projection for execution_plan_checkpoints queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    plan_public_id: str
    state: JsonObject
    last_venue_event_id: int
    last_tick_timestamp: datetime | None
    checkpoint_at: datetime


class CreateScopeGrantRequest(TypedDict):
    """Insert params for create_scope_grant.

    See ``WalletOperatorScopeGrant`` for the per-field semantics. Exactly one
    of ``underlying_public_id`` / ``instrument_public_id`` MUST be non-NULL,
    matching the chosen ``scope_kind``. ``note`` is free-form audit text.
    """

    operator_public_id: str
    wallet_public_id: str
    granted_by_user_public_id: str
    scope_kind: str
    underlying_public_id: str | None
    instrument_public_id: str | None
    note: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class CreateWalletUserReadGrantRequest(TypedDict):
    """Insert params for ``grant_wallet_user_read_access``.

    See ``WalletUserReadGrant`` for the per-field semantics. The
    ``(user_public_id, wallet_public_id)`` pair is active-unique, so a second
    live grant on the same pair is rejected rather than stored.
    ``granted_by_user_public_id`` is None only for seed-provisioned grants.
    """

    user_public_id: str
    wallet_public_id: str
    granted_by_user_public_id: str | None
    note: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class ExecutionPlanDecisionInsertRow(TypedDict):
    """Insert params for insert_execution_plan_decision.

    ``source_surface`` threads the audit enum
    (``mcp | rest | strategy | ws``) from the caller all the way to
    the persisted row. The repository used to rely on the column's
    ``server_default="strategy"`` to backfill every insert; that typing
    hole meant
    any future MCP-originated decision path would silently write
    ``"strategy"`` and collapse audit provenance. Marking the field
    required here (and ``total=True``) forces every caller to make
    a deliberate choice.
    """

    plan_public_id: str
    decision_type: str
    decided_at: datetime
    trigger_type: str
    evidence: JsonObject
    emitted_command_public_id: str | None
    new_status: str | None
    reason: str
    decision_importance: str
    source_surface: str
    public_id: NotRequired[str]


class ExecutionPlanDecisionRow(TypedDict):
    """Read projection for execution_plan_decisions queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    plan_public_id: str
    decision_type: str
    decided_at: datetime
    trigger_type: str
    evidence: JsonObject
    emitted_command_public_id: str | None
    new_status: str | None
    reason: str
    decision_importance: str
    source_surface: str


class ExecutionPlanDecisionOutboxInsertRow(TypedDict):
    """Insert params for the durable plan-decision publish outbox."""

    public_id: str
    decision_public_id: str
    plan_public_id: str
    topic: str
    payload_json: str
    status: str
    attempt_count: int
    last_attempt_at: datetime | None
    next_attempt_at: datetime | None
    sent_at: datetime | None
    error_reason: str | None
    created_at: datetime


class ExecutionPlanDecisionOutboxRow(TypedDict):
    """Active row projection for plan-decision outbox drains."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    decision_public_id: str
    plan_public_id: str
    topic: str
    payload_json: str
    status: str
    attempt_count: int
    last_attempt_at: datetime | None
    next_attempt_at: datetime | None
    sent_at: datetime | None
    error_reason: str | None
    created_at: datetime


class PositionCycleScopeRow(TypedDict):
    """Status and trading scope of one position cycle."""

    status: str
    wallet_public_id: str
    operator_public_id: str | None


class PositionCycleRow(TypedDict):
    """Read projection for position_cycles queries.

    Represents one open->close lifetime of a position on a shard. Brackets
    (SL/TP) reference a cycle by its public_id.
    """

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    instrument_public_id: str
    exchange: str
    mode: str
    shard_key: str
    wallet_public_id: str
    operator_public_id: str | None
    direction: str
    max_qty: float
    status: str
    opened_at: datetime
    closed_at: datetime | None
    opening_command_public_id: str | None
    closing_command_public_id: str | None


class PositionCycleInsertRow(TypedDict, total=False):
    """Insert params for insert_position_cycle and flip_position_cycle new-row.

    All fields optional at the TypedDict level; callers decide which are
    required. Cycle rows are typically inserted with status='open' and
    closed_at/closing_command_public_id unset.
    """

    instrument_public_id: str
    exchange: str
    mode: str
    shard_key: str
    wallet_public_id: str
    operator_public_id: str | None
    direction: str
    max_qty: float
    status: str
    opened_at: datetime
    closed_at: datetime | None
    opening_command_public_id: str | None
    closing_command_public_id: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestRunInsertRow(TypedDict, total=False):
    """Insert payload for backtest_runs.

     Adds ``config_hash`` — the caller (API route
    runner, or CLI) computes
    ``compute_fingerprint(config, for_pairing=True)`` and passes the
    resulting hex digest so the auto-pair comparison UI can group
    runs. Hashing happens in the caller, not the repo — ``data/``
    stays layer-pure and does not depend on ``application/``.
    """

    wallet_public_id: str
    operator_public_id: str | None
    strategy_name: str
    strategy_params: dict[str, Any]
    instrument_public_id: str
    exchange: str
    mode: str
    timeframe: str
    start_date: datetime
    end_date: datetime
    initial_cash: float
    status: str
    execution_mode: str
    fill_model: str
    slippage_bps: float
    commission_bps: float
    config_hash: str | None
    target_execution_exchange: OrderExchange | None
    created_by_user_id: str | None
    process_name: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestRunRow(TypedDict):
    """Read projection for backtest_runs queries.

    ``instrument`` is the resolved native symbol (e.g. ``BTC-USD-PERP``)
    populated when the read path joins on ``symbols``. List/detail
    queries set it; mutation paths that return a freshly inserted run
    without the join leave it ``None`` so the caller can fall back to
    ``instrument_public_id``.
    """

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    wallet_public_id: str
    operator_public_id: str | None
    strategy_name: str
    strategy_params: dict[str, Any]
    instrument_public_id: str
    instrument: str | None
    exchange: str
    mode: str
    timeframe: str
    start_date: datetime
    end_date: datetime
    initial_cash: float
    status: str
    execution_mode: str
    fill_model: str
    slippage_bps: float
    commission_bps: float
    config_hash: str | None
    target_execution_exchange: OrderExchange | None
    created_by_user_id: str | None
    started_at: datetime | None
    completed_at: datetime | None
    error: str | None
    process_name: str | None


class BacktestComparisonInsertRow(TypedDict, total=False):
    """Insert payload for backtest_comparisons.

    Pair is expected to be normalised to (min, max) lexically by the
    caller before insert, so (A,B) and (B,A) collapse to the same
    row under the partial unique index.
    """

    wallet_public_id: str
    operator_public_id: str | None
    created_by_user_id: str | None
    run_a_public_id: str
    run_b_public_id: str
    config_hash: str | None
    pairing_mode: str
    anchor_run_public_id: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestComparisonRow(TypedDict):
    """Read projection for backtest_comparisons queries."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    wallet_public_id: str
    operator_public_id: str | None
    created_by_user_id: str | None
    run_a_public_id: str
    run_b_public_id: str
    config_hash: str | None
    pairing_mode: str
    anchor_run_public_id: str | None


class BacktestEventInsertRow(TypedDict):
    """Insert payload for backtest_events."""

    run_public_id: str
    event_type: str
    detail: dict[str, Any]
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestEventRow(TypedDict):
    """Read projection for backtest_events."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    run_public_id: str
    event_type: str
    detail: dict[str, Any]


class BacktestResultInsertRow(TypedDict, total=False):
    """Insert payload for backtest_results.

     Promotes 5 metrics (``sortino_ratio``, ``cagr``
    ``calmar_ratio``, ``expectancy``, ``avg_trade_pnl``) from the
    ``extra_metrics`` JSON blob to typed nullable-float columns, and
    adds 3 new metrics (``max_drawdown_duration_seconds``
    ``exposure_ratio``, ``turnover_ratio``). All 8 fields are
    ``float | None`` — degenerate inputs emit ``None`` plus a
    ``metric_warning`` event (see metrics.py).
    """

    run_public_id: str
    total_trades: int
    winning_trades: int
    losing_trades: int
    total_pnl: float
    max_drawdown: float
    sharpe_ratio: float | None
    win_rate: float | None
    profit_factor: float | None
    final_equity: float
    max_equity: float
    sortino_ratio: float | None
    cagr: float | None
    calmar_ratio: float | None
    expectancy: float | None
    avg_trade_pnl: float | None
    max_drawdown_duration_seconds: float | None
    exposure_ratio: float | None
    turnover_ratio: float | None
    extra_metrics: dict[str, Any]
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestResultRow(TypedDict):
    """Read projection for backtest_results.

     Adds 8 advanced-metric fields. Pre-0005 rows leave
    the 5 promoted fields as ``None`` (with the value still reachable
    via ``extra_metrics``); post-0005 rows populate the typed columns
    and the 5 promoted keys are absent from ``extra_metrics``.
    """

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    run_public_id: str
    total_trades: int
    winning_trades: int
    losing_trades: int
    total_pnl: float
    max_drawdown: float
    sharpe_ratio: float | None
    win_rate: float | None
    profit_factor: float | None
    final_equity: float
    max_equity: float
    sortino_ratio: float | None
    cagr: float | None
    calmar_ratio: float | None
    expectancy: float | None
    avg_trade_pnl: float | None
    max_drawdown_duration_seconds: float | None
    exposure_ratio: float | None
    turnover_ratio: float | None
    extra_metrics: dict[str, Any]


class BacktestSignalInsertRow(TypedDict):
    """Insert payload for backtest_signals.

    ``public_id`` is required and supplied by the engine so the matching
    trade row can carry the same value in ``signal_public_id`` (FK-style
    linkage), enabling parity checks between Direct-DB and ZMQ replay
    engines.
    """

    run_public_id: str
    public_id: str
    signal_time: datetime
    signal_type: str
    instrument: str
    price: float
    indicators: dict[str, Any]
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestSignalRow(TypedDict):
    """Read projection for backtest_signals."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    run_public_id: str
    signal_time: datetime
    signal_type: str
    instrument: str
    price: float
    indicators: dict[str, Any]


class BacktestTradeInsertRow(TypedDict):
    """Insert payload for backtest_trades."""

    run_public_id: str
    executed_at: datetime
    instrument: str
    side: str
    quantity: float
    price: float
    fee: float
    pnl: float | None
    position_after: float
    signal_public_id: str | None
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestTradeRow(TypedDict):
    """Read projection for backtest_trades."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    run_public_id: str
    executed_at: datetime
    instrument: str
    side: str
    quantity: float
    price: float
    fee: float
    pnl: float | None
    position_after: float
    signal_public_id: str | None


class BacktestEquityPointInsertRow(TypedDict):
    """Insert payload for backtest_equity_points."""

    run_public_id: str
    point_time: datetime
    equity: float
    cash: float
    position_value: float
    drawdown: float
    session_id: str
    sequence_id: int
    timestamp: datetime


class BacktestEquityPointRow(TypedDict):
    """Read projection for backtest_equity_points."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    run_public_id: str
    point_time: datetime
    equity: float
    cash: float
    position_value: float
    drawdown: float


class InstrumentDetailRow(TypedDict):
    """Read projection for the capability-aware instrument listing.

    Joins Symbol + SymbolExchangeCapability + Instrument + InstrumentSpec
    at a single temporal snapshot. Consumed by
    ``GET /api/exchanges/{exchange}/instruments/detail``.

    ``instrument_resolved`` distinguishes rows where
    ``instrument_public_id`` is a real ``Instrument.public_id`` (True)
    from rows where it fell back to ``Symbol.public_id`` because no
    Instrument row was synced yet at the query snapshot (False).
    Consumers that persist the identifier MUST gate on
    ``instrument_resolved`` + re-resolve via
    ``Repository.get_instrument_public_id_by_symbol`` at submit time
    before using it as an Instrument reference.
    """

    instrument_public_id: str
    symbol_public_id: str
    symbol: str
    exchange: str
    can_trade: bool
    can_market_data: bool
    instrument_resolved: bool
    instrument_kind: str | None
    expiry_at: datetime | None


class NotificationDeviceUpsertRow(TypedDict, total=False):
    """Row dict for Repository.upsert_notification_device (SCD2).

    Required: user_public_id, device_token, device_id, env,
    registered_at, session_id, sequence_id, timestamp. Optional:
    public_id (auto-generated if absent), platform (defaults "ios"),
    app_version, previews_mode (defaults "private"), last_seen_at,
    known_to (defaults to KNOWN_TO_MAX on insert), token_status
    (defaults to "active"; tombstone successors set by
    ``deactivate_notification_device_scd2`` use "unregistered" or
    "user_unregistered").
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    device_token: str
    device_id: str
    platform: str
    env: str
    app_version: str | None
    previews_mode: str
    registered_at: datetime
    last_seen_at: datetime | None
    token_status: str


class NotificationDeviceRow(TypedDict):
    """Row dict returned by Repository.list_active_notification_devices_for_user.

    Always an active SCD2 row (``known_to = KNOWN_TO_MAX`` AND
    ``token_status = "active"``). Unregistered / user_unregistered
    tombstone rows are excluded from the listing filter but remain
    in the table as historical successors for ``as_of`` queries.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    device_token: str
    device_id: str
    platform: str
    env: str
    app_version: str | None
    previews_mode: str
    registered_at: datetime
    last_seen_at: datetime | None
    token_status: str


class DeviceAlertPrefUpsertRow(TypedDict, total=False):
    """Row dict for Repository.upsert_device_alert_pref (SCD2 write).

    Required: device_public_id, alert_type, session_id, sequence_id,
    timestamp. Optional keys default per ORM column defaults
    (enabled True, min_priority "medium", timezone "UTC"); scope
    columns are NULL for the device-global scope, operator_public_id
    set with wallet NULL for operator scope, both set for wallet scope.
    On an update the existing active row is closed (known_to := now)
    and a new version is inserted.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    device_public_id: str
    alert_type: str
    operator_public_id: str | None
    wallet_public_id: str | None
    enabled: bool
    min_priority: str
    quiet_hours_start_min: int | None
    quiet_hours_end_min: int | None
    mute_until: datetime | None
    timezone: str


class DeviceAlertPrefRow(TypedDict):
    """Row dict returned by Repository.list_device_alert_prefs_for_user.

    Always an active SCD2 row; all fields present (scope columns carry
    explicit None when absent).
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    device_public_id: str
    alert_type: str
    operator_public_id: str | None
    wallet_public_id: str | None
    enabled: bool
    min_priority: str
    quiet_hours_start_min: int | None
    quiet_hours_end_min: int | None
    mute_until: datetime | None
    timezone: str


class UserAlertDefaultUpsertRow(TypedDict, total=False):
    """Row dict for Repository.upsert_user_alert_default (SCD2 write).

    Required: user_public_id, alert_type, session_id, sequence_id,
    timestamp. Optional keys default per ORM column defaults.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    alert_type: str
    enabled: bool
    min_priority: str


class UserAlertDefaultRow(TypedDict):
    """Row dict returned by Repository.list_user_alert_defaults.

    Always an active SCD2 row. Fallback per-(user, alert_type)
    preference consulted when no device-scoped override matches.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    alert_type: str
    enabled: bool
    min_priority: str


class ApnsAdmissionContext(TypedDict):
    """Single-session APNs device, device-pref, and user-default admission state.

    Returned by :meth:`Repository.get_apns_admission_context` so queued APNs
    pre-routing admission and pre-send rechecks inspect active device
    registration, device-scoped prefs filtered to ``device_public_id``, and
    user-level defaults from one database session.
    """

    device: NotificationDeviceRow | None
    device_prefs: list[DeviceAlertPrefRow]
    user_defaults: list[UserAlertDefaultRow]


ApnsAdmissionRefusalCode = Literal["not_queued", "device_inactive", "routing_suppressed"]


@dataclass(frozen=True, slots=True)
class ApnsAdmissionRequest:
    """Parameters and synchronous routing predicate for atomic APNs admission.

    ``admits`` MUST be pure and synchronous (no I/O, no ``await``) because the
    repository invokes it inside the admission transaction while the delivery
    row is locked on PostgreSQL or while SQLite holds its writer lock.
    Quiet-hours evaluation may load timezone data from ``zoneinfo`` on a first
    cache miss and may log a warning for an invalid stored timezone; both are
    synchronous and bounded.
    """

    delivery_public_id: str
    user_public_id: str
    device_public_id: str
    transition_at: datetime
    session_id: str
    sequence_id: int
    admits: Callable[[ApnsAdmissionContext], bool]


@dataclass(frozen=True, slots=True)
class ApnsAdmissionCharge:
    """Committed attempt charge and refreshed APNs device returned on admission."""

    attempt: int
    device: NotificationDeviceRow


@dataclass(frozen=True, slots=True)
class ApnsAdmissionRefusal:
    """Refusal returned when atomic queued APNs admission declines to charge.

    ``attempt_count`` and ``version_id`` record the observed queued
    ``AlertDelivery`` row's attempt counter and SCD2 primary key (``id``) when
    a queued row was inspected (``device_inactive`` or ``routing_suppressed``)
    so terminal refusal writes require that exact SCD2 version and leave any
    newer attempt or schedule rewrite untouched; both are ``None`` for
    ``not_queued``.
    """

    refusal: ApnsAdmissionRefusalCode
    attempt_count: int | None = None
    version_id: int | None = None


type ApnsAdmissionResult = ApnsAdmissionCharge | ApnsAdmissionRefusal


class AlertListCursor(TypedDict):
    """Opaque keyset cursor for ``list_recent_alerts_for_user`` (SCD2-stable).

    Snapshots the anchor row's ``(timestamp, public_id)`` so paging is
    not affected by subsequent SCD2 revisions of the anchor
    alert_event — a public_id-only cursor would let a row's timestamp
    move between page fetches once AlertEvent became temporal.
    Constructed by the route layer from the last row of each page;
    passed verbatim to the next request.
    """

    timestamp: datetime
    public_id: str


class AlertEventInsertRow(TypedDict, total=False):
    """Row dict for Repository.insert_alert_event (temporal/SCD2).

    Required: user_public_id, alert_type, priority, title, body,
    session_id, sequence_id, timestamp. Optional: public_id
    (auto-generated if absent), operator_public_id, wallet_public_id,
    is_safety_critical (defaults False), payload, dedup_key,
    thread_key, source_topic, known_to (defaults KNOWN_TO_MAX at
    insert time).
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    operator_public_id: str | None
    wallet_public_id: str | None
    alert_type: str
    priority: str
    is_safety_critical: bool
    title: str
    body: str
    payload: JsonObject | None
    dedup_key: str | None
    thread_key: str | None
    source_topic: str | None


class AlertEventRow(TypedDict):
    """Row dict for get_alert_event_by_public_id and list_recent_alerts_for_user.

    Always reflects the currently-active SCD2 version
    (``known_to = KNOWN_TO_MAX``).
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    user_public_id: str
    operator_public_id: str | None
    wallet_public_id: str | None
    alert_type: str
    priority: str
    is_safety_critical: bool
    title: str
    body: str
    payload: JsonObject | None
    dedup_key: str | None
    thread_key: str | None
    source_topic: str | None


class AlertDeliveryInsertRow(TypedDict, total=False):
    """Row dict for Repository.insert_alert_delivery (SCD2 insert).

    Required: alert_event_public_id, device_public_id, user_public_id,
    status, created_at, session_id, sequence_id, timestamp. Optional:
    public_id (auto-generated if absent), operator_public_id,
    wallet_public_id (denormalised from the source alert_event at
    queue time for scope-based cancel queries — avoids SCD2-join
    correctness issues), attempt_count (defaults 0),
    last_attempt_at, next_attempt_at (NULL = immediate retry),
    apns_id, error_reason, known_to (defaults KNOWN_TO_MAX on insert).
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    alert_event_public_id: str
    device_public_id: str
    user_public_id: str
    operator_public_id: str | None
    wallet_public_id: str | None
    status: str
    attempt_count: int
    last_attempt_at: datetime | None
    next_attempt_at: datetime | None
    provider: NotRequired[str]
    configuration_id: NotRequired[str | None]
    binding_id: NotRequired[str | None]
    expires_at: NotRequired[datetime | None]
    provider_receipt: NotRequired[str | None]
    apns_id: str | None
    error_reason: str | None
    created_at: datetime


class AlertDeliveryRetryScheduleWrite(TypedDict):
    """Retry schedule and SCD2 write metadata for an existing delivery attempt."""

    public_id: str
    attempt_count: int
    next_attempt_at: datetime | None
    error_reason: str | None
    transition_at: datetime
    session_id: str
    sequence_id: int


@dataclass(frozen=True, slots=True)
class AlertDeliveryAttemptCancelWrite:
    """Guarded cancellation payload pinned to an exact observed SCD2 version."""

    public_id: str
    reason: str
    expected_version_id: int
    expected_attempt_count: int
    transition_at: datetime
    session_id: str
    sequence_id: int


@dataclass(frozen=True, slots=True)
class AlertDeliveryAttemptUnregisterWrite:
    """Guarded unregister payload pinned to an exact observed SCD2 version."""

    public_id: str
    expected_version_id: int
    expected_attempt_count: int
    transition_at: datetime
    session_id: str
    sequence_id: int


class AlertDeliveryRow(TypedDict):
    """Row dict for list_queued_deliveries_all and related delivery reads.

    Always an active SCD2 row. Consumed by sidecar retry loop via
    ``list_deliveries_ready_for_retry`` and by drain-on-startup via
    ``list_queued_deliveries_all``.
    """

    public_id: str
    session_id: str
    sequence_id: int
    timestamp: datetime
    known_to: datetime
    alert_event_public_id: str
    device_public_id: str
    user_public_id: str
    operator_public_id: str | None
    wallet_public_id: str | None
    status: str
    attempt_count: int
    last_attempt_at: datetime | None
    next_attempt_at: datetime | None
    provider: NotRequired[str]
    configuration_id: NotRequired[str | None]
    binding_id: NotRequired[str | None]
    expires_at: NotRequired[datetime | None]
    provider_receipt: NotRequired[str | None]
    apns_id: str | None
    error_reason: str | None
    created_at: datetime


class AiAgentUsageReportRow(TypedDict):
    """Validated append-only model, subscription and runtime report for one agent."""

    agent_public_id: str
    report_public_id: str
    role: Literal["review", "research"]
    observed_at: datetime
    answer_public_id: str | None
    report: JsonObject


class AiDelegateRow(TypedDict):
    """Row dict for :class:`snapper.data.models.AiDelegate`.

    Operational side-table FK to AI_REVIEWER or AI_DELEGATE users;
    holds the admission counter and ``last_seen_at`` for reconnect
    hysteresis.
    """

    public_id: str
    user_public_id: str
    last_seen_at: datetime | None
    active_reviews_count: int
    created_at: datetime
    updated_at: datetime


class AiReviewRow(TypedDict):
    """Row dict for :class:`snapper.data.models.AiReview`.

    Full state machine fields. Mutable status row; audit trail in
    append-only ``ai_review_events``.
    """

    public_id: str
    session_id: str
    sequence_id: int
    user_public_id: str
    operator_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    strategy_public_id: str
    selected_delegate_public_id: str
    responding_delegate_public_id: str | None
    resolution_mode: str | None
    status: str
    signal_envelope: JsonObject
    signal_snapshot_hash: str
    instrument_metadata: JsonObject
    deadline: datetime
    fanout_after: datetime
    decision: str | None
    rationale: str | None
    dispatch_version: int
    counter_decremented_at: datetime | None
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None
    instrument: NotRequired[str | None]


class AiReviewHistoryQuery(TypedDict):
    """Filters and page for the finished AI reviews that one delegate may open.

    ``None`` means no filter. A review created exactly at ``since`` is in the
    range, one created exactly at ``until`` isn't.
    """

    delegate_public_id: str
    since: datetime | None
    until: datetime
    wallet_public_id: str | None
    exchange: str | None
    instrument: str | None
    strategy_public_id: str | None
    status: str | None
    decision: str | None
    limit: int
    offset: int


class AiReviewHistoryRow(TypedDict):
    """One finished AI review without its prompt, its signal and the rationale.

    ``exchange`` and ``instrument`` are ``None`` when the instrument has no
    active version in the catalog.
    """

    public_id: str
    status: str
    decision: str | None
    created_at: datetime
    deadline: datetime
    resolved_at: datetime | None
    wallet_public_id: str
    exchange: str | None
    instrument: str | None
    instrument_public_id: str
    strategy_public_id: str


class AiReviewHistoryPage(TypedDict):
    """One page of finished AI reviews and the number of all that match."""

    reviews: list[AiReviewHistoryRow]
    total_count: int


class AiResearchRoundInsertRow(TypedDict):
    """Server-owned fields for creating one pending AI-research round."""

    public_id: NotRequired[str]
    trigger: str
    created_at: datetime


class AiResearchRoundRow(TypedDict):
    """Current lifecycle projection for an AI-research round."""

    public_id: str
    trigger: str
    status: str
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None


class MarketViewNextEventRow(TypedDict):
    """Typed next-event item stored inside a market view."""

    when_utc: datetime
    name: str
    severity: str


class MarketViewSourceInsertRow(TypedDict):
    """Author-owned source citation fields for market-view insertion."""

    url: str
    title: str
    retrieved_at: datetime


class MarketViewSourceRow(TypedDict):
    """Persisted source citation with a server-generated public identifier."""

    public_id: str
    market_view_public_id: str
    ordinal: int
    url: str
    title: str
    retrieved_at: datetime


class MarketViewInsertRow(TypedDict):
    """Author-owned market-view fields plus trusted research-round lineage."""

    research_round_public_id: str
    as_of: datetime
    valid_until: datetime
    regime: str
    bias: str
    confidence: float
    horizon_hours: int
    key_risks: list[str]
    next_events: list[MarketViewNextEventRow]
    rationale: str


class MarketViewRow(TypedDict):
    """Complete immutable market view with ordered source citations."""

    public_id: str
    research_round_public_id: str
    trigger: str
    status: str
    as_of: datetime
    submitted_at: datetime
    valid_until: datetime
    regime: str
    bias: str
    confidence: float
    horizon_hours: int
    key_risks: list[str]
    next_events: list[MarketViewNextEventRow]
    rationale: str
    sources: list[MarketViewSourceRow]


class AiReviewPositionCycleTransitionRow(TypedDict):
    """One position-cycle lifecycle transition in an aftermath window.

    The transition is derived from the cycle version active at the projection's
    ``as_of`` instant. ``transition`` is ``opened``, ``closed``, or
    ``liquidated``; max-quantity SCD2 revisions do not produce transitions.
    """

    cycle_public_id: str
    transition: str
    occurred_at: datetime
    instrument_public_id: str
    exchange: str
    mode: str
    shard_key: str
    wallet_public_id: str
    operator_public_id: str | None
    direction: str
    max_qty: float
    status_at_as_of: str
    opening_command_public_id: str | None
    closing_command_public_id: str | None


class AiReviewAftermathExecutionRow(TypedDict):
    """One execution with stable order and account-scope lineage."""

    public_id: str
    timestamp: datetime
    session_id: str
    sequence_id: int
    trade_id: str | None
    exec_id: str | None
    order_public_id: str
    instrument_public_id: str
    exchange_order_id: str | None
    client_order_id: str | None
    instrument: str
    exchange: str
    mode: str
    scope_sequence: int
    side: str
    size: float
    price: float
    fee: float
    fee_asset: str
    status: str
    executed_at: datetime
    wallet_public_id: str | None
    operator_public_id: str | None
    liquidity_role: str
    price_decimal: str | None
    size_decimal: str | None
    fee_decimal: str | None
    counter_amount_decimal: str | None
    numeric_provenance: str | None


class AiReviewAftermathRow(TypedDict):
    """Read-only terminal-review aftermath projection at one temporal anchor."""

    review: AiReviewRow
    window_started_at: datetime
    as_of: datetime
    orders: list[OrderRow]
    executions: list[AiReviewAftermathExecutionRow]
    position_cycle_transitions: list[AiReviewPositionCycleTransitionRow]
    current_positions: list[PositionRow]


class AiReviewEventRow(TypedDict):
    """Row dict for :class:`snapper.data.models.AiReviewEvent`.

    Append-only audit log.
    """

    public_id: str
    review_public_id: str
    event_type: str
    actor_delegate_public_id: str | None
    previous_status: str | None
    new_status: str
    payload: JsonObject
    occurred_at: datetime


class AiReviewInsertRow(TypedDict, total=False):
    """Insert payload for :class:`snapper.data.models.AiReview` create.

    Used by ``AiReviewService.create_review``. All non-NULL fields
    required; nullable terminal fields (decision, rationale,
    responding_delegate_public_id, resolution_mode, resolved_at,
    counter_decremented_at) defaulted by service layer.
    """

    public_id: str
    session_id: str
    sequence_id: int
    user_public_id: str
    operator_public_id: str
    wallet_public_id: str
    instrument_public_id: str
    strategy_public_id: str
    selected_delegate_public_id: str
    status: str
    signal_envelope: JsonObject
    signal_snapshot_hash: str
    instrument_metadata: JsonObject
    deadline: datetime
    fanout_after: datetime
    dispatch_version: int
    created_at: datetime
    updated_at: datetime


class AiReviewEventInsertRow(TypedDict, total=False):
    """Insert payload for :class:`snapper.data.models.AiReviewEvent` append."""

    public_id: str
    review_public_id: str
    event_type: str
    actor_delegate_public_id: str | None
    previous_status: str | None
    new_status: str
    payload: JsonObject
    occurred_at: datetime


class AtomicResolveResult(TypedDict, total=False):
    """Return shape for the AI-review terminal-transition primitives.

    Atomic single-transaction UPDATE of ``ai_reviews`` from non-terminal
    to a resolved / timeout / superseded state via
    :meth:`Repository.atomic_resolve_review_with_audit_and_counter`,
    :meth:`Repository.atomic_timeout_review_with_audit_and_counter`, or
    :meth:`Repository.atomic_supersede_review_with_audit_and_counter`. The
    ``previous_status`` is captured BY the primitive's SELECT-FOR-UPDATE
    so the audit-event row records the actual transition the caller won;
    ``selected_delegate_public_id`` + ``dispatch_version`` are surfaced to
    the service layer so the post-commit bus event + external WS frame
    can carry the same identity.

    ``resolution_mode`` is populated ONLY by
    :meth:`Repository.atomic_resolve_review_with_audit_and_counter` —
    derived inside the primitive from locked ``fanout_after`` +
    ``selected_delegate_public_id`` and the resolve timestamp so the
    value published on the post-commit bus event + WS frame matches the
    row and audit facts even before the scanner's status CAS. The
    timeout + supersede primitives
    leave it absent because their ``resolution_mode`` is fixed by the
    transition target (``timeout_no_response`` /
    ``superseded_by_strategy``) and the service does not depend on the
    primitive returning it.
    """

    selected_delegate_public_id: str
    dispatch_version: int
    previous_status: str
    resolution_mode: str


class PendingReviewSummary(TypedDict):
    """Read-only projection of ``ai_reviews`` rows for reaper / scanner ticks.

    The reaper iterates `(public_id, selected_delegate_public_id,
    dispatch_version, deadline, status)` to drive per-row atomic
    timeouts. The offline / fast-path scanners use the same shape minus
    the deadline (offline dispatch is gated by ``fanout_after`` instead).
    The ``GET /api/ai-reviews/pending`` REST surface adds
    ``wallet_public_id`` plus ``instrument`` (resolved native ticker)
    and ``signal_envelope`` (the raw signal payload — ``thesis``,
    ``side``, ``strength``, anchored news) so dashboards / the bridge
    can render the review without a follow-up read. It also carries
    ``instrument_public_id``, so the route can re-check the delegate's
    scope grant for each row. Keeping a single shared TypedDict avoids
    drift between the four callers.
    """

    public_id: str
    selected_delegate_public_id: str
    wallet_public_id: str
    dispatch_version: int
    status: str
    deadline: datetime
    fanout_after: datetime
    instrument: str | None
    signal_envelope: dict[str, Any] | None
    instrument_public_id: NotRequired[str]


class MarketDataCoverageRow(TypedDict):
    """Per-exchange market-data coverage aggregate.

    Returned by :meth:`Repository.get_market_data_coverage`. Each field
    is a count taken over the active (current bitemporal) instruments
    for ``exchange``; see the schema
    :class:`snapper.api.schemas.market_coverage.MarketDataCoverageExchange`
    for the public-facing contract this row maps onto one-for-one.

    Attributes:
        exchange: Exchange identifier (lowercase).
        instruments: Count of active instruments for the exchange.
        fresh_ticks: Count having at least one fresh ``ticks`` row.
        fresh_candles: Count having at least one fresh ``candles`` row.
        gated_off: Count whose current ``can_market_data`` is FALSE.
        dark: Count NOT gated off and WITHOUT any fresh ticks.
    """

    exchange: str
    instruments: int
    fresh_ticks: int
    fresh_candles: int
    gated_off: int
    dark: int


class InstrumentSymbolRow(TypedDict):
    """Active instrument with its native symbol identifiers.

    Returned by :meth:`Repository.list_instrument_symbols`. Consumed by
    the polygon split-repair tooling to map split-event tickers onto
    instruments and archive-cache directories.

    Attributes:
        native_symbol: Native symbol (e.g. ``NFLX``, ``BTC-USD``).
        instrument_public_id: Active instrument public id.
        symbol_public_id: Active symbol public id (archive-symbol map key).
    """

    native_symbol: str
    instrument_public_id: str
    symbol_public_id: str


class MarketDataFreshnessRow(TypedDict):
    """Per-exchange newest-candle freshness aggregate.

    Returned by :meth:`Repository.get_latest_candle_open_at_by_exchange`.
    Consumed by the market-data watchdog to detect whole-exchange
    silence.

    Attributes:
        exchange: Exchange identifier (lowercase).
        latest_open_at: ``open_at`` of the newest ``candles`` row
            across the exchange's active instruments (any timeframe,
            superseded bitemporal rows included — supersession never
            moves the maximum). Aware UTC datetime, or ``None`` when
            the exchange has no candle rows at all.
    """

    exchange: str
    latest_open_at: datetime | None


class LiveCandleEvidence(TypedDict):
    """What an exchange's live trade stream has produced lately.

    Returned by :meth:`Repository.get_live_candle_evidence`. All datetimes are
    aware UTC.

    Attributes:
        latest_open_at: ``open_at`` of the newest 1m candle built from live
            trades in the requested window, or ``None``.
        trade_received_at: When the newest stored trade was received. Read only
            when there is no such candle, otherwise ``None``.
        trade_executed_at: When that trade happened at the venue, or ``None``.
    """

    latest_open_at: datetime | None
    trade_received_at: datetime | None
    trade_executed_at: datetime | None


class InstrumentFeedHealthUpsertRow(TypedDict):
    """Upsert row for :meth:`Repository.upsert_instrument_feed_health`.

    One row per ``(coordinator, exchange, channel, symbol)`` natural key,
    last-write-wins. All datetime fields are wall-clock UTC — the
    publisher converts the tracker's monotonic-clock values before
    building these rows.

    Attributes:
        coordinator: ``coord-<id>`` slug of the owning coordinator.
        exchange: Exchange identifier (lowercase).
        channel: Tracker channel key (e.g. ``ohlc:1m``).
        symbol: Wire-format symbol or product id.
        status: Lifecycle state (``pending`` / ``confirmed`` / ``failed``).
        requested_at: Wall-clock of the current subscribe attempt.
        confirmed_at: Wall-clock of ACK / data confirmation; ``None``
            until confirmed.
        last_seen_data_at: Wall-clock of last market data; ``None``
            until the first datum.
        last_error: Last failure reason; ``None`` when healthy.
        retry_count: Retry attempts already consumed.
        snapshot_at: Wall-clock when the snapshot was flushed.
    """

    coordinator: str
    exchange: str
    channel: str
    symbol: str
    status: str
    requested_at: datetime
    confirmed_at: datetime | None
    last_seen_data_at: datetime | None
    last_error: str | None
    retry_count: int
    snapshot_at: datetime


class InstrumentFeedHealthRow(TypedDict):
    """Read row returned by :meth:`Repository.list_instrument_feed_health`.

    Mirrors :class:`InstrumentFeedHealthUpsertRow` minus the upsert-only
    nature — every column of the current-state row is projected so the
    REST surface can render it without a second lookup.
    """

    coordinator: str
    exchange: str
    channel: str
    symbol: str
    status: str
    requested_at: datetime
    confirmed_at: datetime | None
    last_seen_data_at: datetime | None
    last_error: str | None
    retry_count: int
    snapshot_at: datetime
