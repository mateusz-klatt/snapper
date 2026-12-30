"""Strict Pydantic contracts for the owner browser live futures keeper routes."""

from datetime import date
from datetime import datetime
from typing import Annotated
from typing import Literal

from pydantic import BeforeValidator
from pydantic import Field

from snapper.api.schemas.base import StrictBody


def _require_explicit_confirmation(value: object) -> Literal[True]:
    """Require a boolean true before Pydantic checks the literal.

    Python compares booleans and numbers by value, so Pydantic's literal check
    alone also admits JSON numbers equal to one, even in a strict body.

    Args:
        value: Raw confirmation value from the request body.

    Returns:
        The literal boolean true.

    Raises:
        ValueError: The request did not supply the exact boolean true.
    """
    if value is not True:
        raise ValueError("Explicit confirmation requires the boolean true")
    return True


ExplicitConfirmation = Annotated[Literal[True], BeforeValidator(_require_explicit_confirmation)]
UuidText = Annotated[
    str,
    Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
]
KeeperContractName = Literal["BTC-USD-PERP", "ETH-USD-PERP"]
KeeperDirection = Literal["buy", "sell"]
KeeperRequestStatusName = Literal[
    "queued",
    "claimed",
    "venue_unknown",
    "open",
    "closing",
    "closed",
    "expired",
    "refused",
]


class FuturesKeeperBindingView(StrictBody):
    """Verified Kraken Futures wallet, native account, credential, and identity proof binding.

    Attributes:
        wallet_public_id: Local wallet UUID owning the keeper account.
        native_account_id: Verified native Kraken Futures account UID.
        environment: Explicit Kraken Futures environment (``production`` or ``demo``).
        credential_public_id: Pinned active credential UUID.
        credential_timestamp: Exact revision timestamp of the pinned credential.
        identity_proof_public_id: Verified native identity proof UUID.
    """

    wallet_public_id: UuidText
    native_account_id: str
    environment: Literal["production", "demo"]
    credential_public_id: UuidText
    credential_timestamp: datetime
    identity_proof_public_id: UuidText


class FuturesKeeperContractPreview(StrictBody):
    """Allowable sizing, timing, and priority preview for one supported perpetual contract.

    Attributes:
        instrument: Canonical Kraken Futures perpetual contract name.
        configured: Whether a valid target configuration exists for this contract.
        strategy_window_active: Whether the strategy priority reservation is active now.
        next_strategy_reservation_at: Earliest UTC timestamp when the next strategy
            reservation begins strictly after ``server_time``, or None if unconfigured.
        has_open_round: Whether any unfinished live round exists for this contract.
        allowable_directions: Supported manual order sides.
        step_size: Exact minimum contract step size as decimal text.
        max_size: Exact hard per-contract maximum size as decimal text.
        max_notional_usd: Manual opening notional limit checked against the quote.
        max_hold_minutes: Maximum hold duration before automatic reduce-only close.
        max_valid_seconds: Maximum request validity window before pre-send expiry.
        plan_value_usd: Configured target notional cap as decimal text, if configured.
        equity_floor_usd: Configured minimum account equity floor, if configured.
        loss_limit_usd: Configured keeper loss limit, if configured.
        loss_limit_reached: Whether the verified wallet's live result has reached
            ``-loss_limit_usd`` for this contract.
        target_error: Validation detail when the contract target setting is malformed.
    """

    instrument: KeeperContractName
    configured: bool
    strategy_window_active: bool
    next_strategy_reservation_at: datetime | None = None
    has_open_round: bool
    allowable_directions: list[KeeperDirection]
    step_size: str
    max_size: str
    max_notional_usd: str
    max_hold_minutes: int
    max_valid_seconds: int
    plan_value_usd: str | None = None
    equity_floor_usd: str | None = None
    loss_limit_usd: str | None = None
    loss_limit_reached: bool = False
    target_error: str | None = None


class FuturesKeeperRequestView(StrictBody):
    """Safe public projection of one durable ``futures_keeper_requests`` row.

    Attributes:
        public_id: Durable request UUID handle.
        parent_open_public_id: Originating open UUID for ``close`` rows, else None.
        wallet_public_id: Local wallet UUID owning the keeper account.
        native_account_id: Verified Kraken Futures native account UID.
        environment: Explicit venue environment (``production`` or ``demo``).
        credential_public_id: Pinned credential UUID.
        credential_timestamp: Exact revision timestamp of the pinned credential.
        identity_proof_public_id: Retained native identity proof UUID.
        mode: ``live`` or ``dry_run``.
        instrument: Canonical keeper perpetual contract.
        action: ``open`` or ``close``.
        side: Opening direction for ``open`` rows, else None.
        size: Exact contract quantity as decimal text for ``open`` rows, else None.
        reference_price: Exact USD reference price as decimal text, else None.
        reference_price_at: Aware timestamp of ``reference_price``, else None.
        trading_day: Bound trading day, or None before opening binding.
        round_number: Bound positive manual round number, or None before binding.
        status: Current durable lifecycle state.
        refusal_code: Stable machine-readable refusal reason when ``status == 'refused'``.
        created_at: Aware creation timestamp.
        expires_at: Hard opening expiry timestamp for ``open`` rows, else None.
        claimed_at: Aware claim timestamp, or None while ``queued``.
        opened_at: Immutable timestamp when an ``open`` became filled, else None.
        resolved_at: Aware terminal resolution timestamp, or None while active.
    """

    public_id: UuidText
    parent_open_public_id: UuidText | None = None
    wallet_public_id: UuidText
    native_account_id: str
    environment: Literal["production", "demo"]
    credential_public_id: UuidText
    credential_timestamp: datetime
    identity_proof_public_id: UuidText
    mode: Literal["live", "dry_run"]
    instrument: KeeperContractName
    action: Literal["open", "close"]
    side: KeeperDirection | None = None
    size: str | None = None
    reference_price: str | None = None
    reference_price_at: datetime | None = None
    trading_day: date | None = None
    round_number: int | None = None
    status: KeeperRequestStatusName
    refusal_code: str | None = None
    created_at: datetime
    expires_at: datetime | None = None
    claimed_at: datetime | None = None
    opened_at: datetime | None = None
    resolved_at: datetime | None = None


class FuturesKeeperOwnerStateResponse(StrictBody):
    """Owner browser preview and readiness state for live manual futures keeper actions.

    Attributes:
        web_enabled: Whether live browser mutations are enabled (disabled until drill passes).
        switch: Current ``futures_keeper_switch`` setting (``off``, ``dry_run``, or ``on``).
        live_obstacle: Platform-level obstacle preventing live opens, or None.
        binding: Verified live Kraken Futures account binding, or None when unavailable.
        binding_error: Safe failure detail when live binding could not be verified.
        wallet_result_usd: Cumulative realized live keeper result in USD for the
            verified wallet, or None when binding is unavailable.
        contracts: Per-contract sizing, timing, and strategy-priority previews.
        active_requests: Active durable live requests for the verified wallet.
        latest_request: Most recent durable live manual request for the verified
            wallet and environment, or None.
        server_time: Aware UTC server timestamp for preview freshness.
    """

    web_enabled: bool
    switch: Literal["off", "dry_run", "on"]
    live_obstacle: str | None = None
    binding: FuturesKeeperBindingView | None = None
    binding_error: str | None = None
    wallet_result_usd: str | None = None
    contracts: list[FuturesKeeperContractPreview]
    active_requests: list[FuturesKeeperRequestView]
    latest_request: FuturesKeeperRequestView | None = None
    server_time: datetime


class FuturesKeeperLiveOpenBody(StrictBody):
    """Owner-confirmed durable live manual open request bound to a previewed credential.

    Attributes:
        wallet_public_id: Local wallet UUID from the previewed binding.
        credential_public_id: Active credential UUID from the previewed binding.
        credential_timestamp: Aware ISO-8601 credential revision timestamp from preview.
        identity_proof_public_id: Verified native identity proof UUID from preview.
        instrument: Supported Kraken Futures perpetual contract.
        side: Opening direction (``buy`` or ``sell``).
        size: Positive contract quantity as exact decimal text.
        reference_price: Positive USD reference price as exact decimal text.
        reference_price_at: Aware ISO-8601 timestamp of ``reference_price``.
        idempotency_key: Caller idempotency key for safe retries.
        valid_for_seconds: Short opening validity window in seconds (15..300).
        confirmed_real_money: Explicit owner confirmation literal ``True``.
    """

    wallet_public_id: UuidText
    credential_public_id: UuidText
    credential_timestamp: str = Field(min_length=1, max_length=64)
    identity_proof_public_id: UuidText
    instrument: KeeperContractName
    side: KeeperDirection
    size: str = Field(min_length=1, max_length=80)
    reference_price: str = Field(min_length=1, max_length=80)
    reference_price_at: str = Field(min_length=1, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=128)
    valid_for_seconds: int = Field(default=300, ge=15, le=300)
    confirmed_real_money: ExplicitConfirmation


class FuturesKeeperLiveCloseBody(StrictBody):
    """Owner-confirmed scoped live manual close bound to an originating manual open handle.

    Attributes:
        wallet_public_id: Local wallet UUID from the previewed binding.
        credential_public_id: Active credential UUID from the previewed binding.
        credential_timestamp: Aware ISO-8601 credential revision timestamp from preview.
        identity_proof_public_id: Verified native identity proof UUID from preview.
        parent_open_public_id: Originating manual open request UUID to close via ``reduceOnly``.
        idempotency_key: Caller idempotency key for safe retries.
        confirmed_close: Explicit owner confirmation literal ``True``.
    """

    wallet_public_id: UuidText
    credential_public_id: UuidText
    credential_timestamp: str = Field(min_length=1, max_length=64)
    identity_proof_public_id: UuidText
    parent_open_public_id: UuidText
    idempotency_key: str = Field(min_length=1, max_length=128)
    confirmed_close: ExplicitConfirmation


class FuturesKeeperRequestReceiptResponse(StrictBody):
    """Durable manual request receipt returned on 202 acceptance or status poll.

    Attributes:
        request: Safe projection of the committed or polled durable manual request.
    """

    request: FuturesKeeperRequestView
