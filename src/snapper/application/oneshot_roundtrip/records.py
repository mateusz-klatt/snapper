"""Request and result records for one one-shot round trip."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from snapper.core.partitioning import ShardOwnership


class RoundtripClaimLostError(RuntimeError):
    """Another writer committed the strategy claim first."""


class RoundtripStoreError(RuntimeError):
    """The journal transaction failed and was rolled back."""


class OneshotCredentialRotationError(RuntimeError):
    """The executor's loaded credential no longer matches the journal pin."""


@dataclass(frozen=True)
class PriceSnapshot:
    """Last live price seen by the strategy."""

    price: float
    source_at: datetime
    received_at: datetime
    origin: str
    delayed: bool
    replay_window_start: datetime | None = None
    replay_window_end: datetime | None = None
    venue: str | None = None
    instrument: str | None = None
    ask: float | None = None


@dataclass(frozen=True)
class SignalIds:
    """Identity allocated for one signal before its claim commits."""

    public_id: str
    session_id: str
    sequence_id: int


@dataclass(frozen=True)
class CommandIdentity:
    """Identity allocated for one trade command inside the admission transaction."""

    client_order_id: str
    command_public_id: str
    session_id: str
    sequence_id: int
    created_at: datetime


@dataclass(frozen=True)
class RoundtripRequest:
    """Clock, scope, and signal identity for one strategy poll."""

    strategy_name: str
    exchange: str
    instrument: str
    wallet_public_id: str
    operator_public_id: str
    quantity: Decimal
    cap: Decimal
    price: float | None
    now: datetime
    allow_publish: bool
    signal_ids: Callable[[], SignalIds]
    shard_key: str
    price_source_at: datetime | None = None
    ask_price: float | None = None
    ask_source_at: datetime | None = None


@dataclass(frozen=True)
class PublishedSignal:
    """Envelope that may be published only after its row commits."""

    public_id: str
    session_id: str
    sequence_id: int
    side: str
    strength: float
    reason: str
    price: float
    fired_at: datetime
    exchange: str
    instrument: str
    wallet_public_id: str
    operator_public_id: str
    source_at: datetime
    ask_source_at: datetime | None = None


@dataclass(frozen=True)
class AdvanceResult:
    """Poll outcome.

    Attributes:
        envelope: Signal to publish, set only for a committed unpublished claim.
        phase: Journal phase after the poll.
        outcome: Outcome of a finished round trip.
        open_incident: Reason of a recent incident after the buy was admitted.
            The bought position may still be open, and nothing closes it any more.
        waiting: Why this poll did not claim the buy or the exit that is next.
    """

    envelope: PublishedSignal | None
    phase: str | None
    outcome: str | None
    open_incident: str | None = None
    waiting: str | None = None


@dataclass(frozen=True)
class AdmissionRequest:
    """One routed signal and the engine state observed after the quantity cap."""

    strategy_name: str
    signal_public_id: str
    exchange: str
    instrument: str
    wallet_public_id: str
    operator_public_id: str
    side: str
    strength: float
    origin: str
    quantity: Decimal
    cap: Decimal
    now: datetime
    shard_key: str
    engine_position_qty: float
    engine_in_flight: bool
    engine_pending: str | None
    command_side: str
    reference_price: float | None
    leverage: int | None
    reduce_only: bool
    submitted_notional_usd: float | None
    ownership: ShardOwnership | None
    identity_factory: Callable[[], CommandIdentity]
    exempted_caps: tuple[str, ...] = ()


@dataclass(frozen=True)
class AdmissionResult:
    """Whether the journal owned the signal, and the command id when one was inserted."""

    handled: bool
    client_order_id: str | None
    command_public_id: str | None = None


@dataclass(frozen=True)
class SignalRefusal:
    """Claimed signal identity and incident reason for a post-claim refusal."""

    strategy_name: str
    signal_public_id: str
    wallet_public_id: str
    exchange: str
    instrument: str
    shard_key: str
    reason: str
    ownership: ShardOwnership | None = None
