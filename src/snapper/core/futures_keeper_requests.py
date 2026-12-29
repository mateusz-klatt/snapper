"""Pure contract, validation, and schema invariants for durable futures keeper requests.

Manual open and close requests for the futures target keeper are persisted in
their own table rather than a global wallet-less setting. Every request binds:

- the canonical wallet, verified Kraken Futures native account UID, explicit
  environment (``production`` or ``demo``), exact credential revision, and
  retained native identity proof reference/digest;
- the requesting owner actor and caller-supplied idempotency key;
- for ``open`` requests: contract (``BTC-USD-PERP`` or ``ETH-USD-PERP``),
  direction, step-aligned size within existing notional and contract caps,
  reference price, and short opening expiry;
- for ``close`` requests: an opaque handle referencing the originating ``open``
  request (never a global flatten or raw client-supplied round parameters).

The stable concurrency slot for one Kraken Futures account is
``(environment, native_account_id, mode)`` rather than the identity proof
digest, because the digest includes attempt timestamps and changes across reads
of the same underlying account.
"""

from dataclasses import dataclass
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from typing import Final
from typing import Literal
from typing import cast
from uuid import UUID

from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_VALUE_USD
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.native_account_identity import NativeAccountIdentityProofPayload
from snapper.core.native_account_identity import native_account_identity_digest
from snapper.core.types import TradeSideEnum

type KeeperRequestAction = Literal["open", "close"]
type KeeperRequestEnvironment = Literal["production", "demo"]
type ConclusiveNoExecutionKind = Literal["send_never_invoked", "venue_expired", "venue_refused"]
type KeeperRequestStatus = Literal[
    "queued",
    "claimed",
    "venue_unknown",
    "open",
    "closing",
    "closed",
    "expired",
    "refused",
]

ACTIVE_OPEN_STATUSES: Final[tuple[KeeperRequestStatus, ...]] = (
    "queued",
    "claimed",
    "venue_unknown",
    "open",
    "closing",
)
"""Statuses during which an open request occupies the account's active-open slot."""

ACTIVE_CLOSE_STATUSES: Final[tuple[KeeperRequestStatus, ...]] = (
    "queued",
    "claimed",
    "venue_unknown",
    "closing",
)
"""Statuses during which a child close request occupies its round's active-close slot."""

TERMINAL_REQUEST_STATUSES: Final[frozenset[KeeperRequestStatus]] = frozenset(
    {"closed", "expired", "refused"}
)
"""Final request statuses that can never transition again."""

MAX_REQUEST_KEY_LENGTH: Final[int] = 128
MAX_REFUSAL_CODE_LENGTH: Final[int] = 64
MAX_AMOUNT_TEXT_LENGTH: Final[int] = 80
DEFAULT_OPEN_EXPIRY: Final[timedelta] = TEST_PATIENCE

STRATEGY_CONFLICT_REASON: Final[str] = "strategy_conflict"
OPERATOR_FLAT_REASON: Final[str] = "operator_flat"
KEY_CHANGED_REASON: Final[str] = "key_changed"
"""The executor signs with another key than the one that the request was made with."""

OPENING_UNKNOWN_REASON: Final[str] = "opening_unknown_account_flat"
"""Nobody knows whether Kraken executed the opening order, but nothing is left of it now."""

REQUEST_IDEMPOTENCY_CONFLICT: Final[str] = "request_idempotency_conflict"
REQUEST_ACCOUNT_ACTIVE: Final[str] = "request_account_active"
REQUEST_CLOSE_ALREADY_ACTIVE: Final[str] = "request_close_already_active"
REQUEST_CLOSE_TARGET_NOT_FOUND: Final[str] = "request_close_target_not_found"
REQUEST_CLOSE_TARGET_NOT_OPEN: Final[str] = "request_close_target_not_open"
REQUEST_CLOSE_TARGET_MISMATCH: Final[str] = "request_close_target_mismatch"
REQUEST_INVALID_STATE_TRANSITION: Final[str] = "request_invalid_state_transition"
REQUEST_EXPIRED: Final[str] = "request_expired"
REQUEST_END_UNPROVEN: Final[str] = "request_end_unproven"
REQUEST_INVALID_IDENTITY: Final[str] = "request_invalid_identity"
REQUEST_INVALID_PAYLOAD: Final[str] = "request_invalid_payload"

CK_FKR_ENVIRONMENT: Final[str] = "environment IN ('production', 'demo')"
CK_FKR_MODE: Final[str] = "mode IN ('live', 'dry_run')"
CK_FKR_ACTION: Final[str] = "action IN ('open', 'close')"
CK_FKR_INSTRUMENT: Final[str] = "instrument IN ('BTC-USD-PERP', 'ETH-USD-PERP')"
CK_FKR_STATUS: Final[str] = (
    "status IN ('queued', 'claimed', 'venue_unknown', 'open', 'closing', "
    "'closed', 'expired', 'refused')"
)
CK_FKR_OPEN_SHAPE: Final[str] = (
    "(action <> 'open') OR ("
    "parent_open_public_id IS NULL "
    "AND side IS NOT NULL "
    "AND side IN ('buy', 'sell') "
    "AND size IS NOT NULL "
    "AND reference_price IS NOT NULL "
    "AND reference_price_at IS NOT NULL "
    "AND expires_at IS NOT NULL)"
)
CK_FKR_CLOSE_SHAPE: Final[str] = (
    "(action <> 'close') OR ("
    "parent_open_public_id IS NOT NULL "
    "AND side IS NULL "
    "AND size IS NULL "
    "AND reference_price IS NULL "
    "AND reference_price_at IS NULL "
    "AND expires_at IS NULL)"
)
CK_FKR_CLOSE_NOT_OPEN: Final[str] = "action <> 'close' OR status <> 'open'"
CK_FKR_ROUND_TUPLE: Final[str] = (
    "(trading_day IS NULL AND round_number IS NULL AND first_sent_client_order_id IS NULL) "
    "OR ("
    "trading_day IS NOT NULL "
    "AND round_number IS NOT NULL "
    "AND round_number >= 1 "
    "AND first_sent_client_order_id IS NOT NULL)"
)
CK_FKR_ROUND_REQUIRED: Final[str] = (
    "(action <> 'close' AND status NOT IN ('open', 'closing', 'closed')) "
    "OR ("
    "trading_day IS NOT NULL "
    "AND round_number IS NOT NULL "
    "AND round_number >= 1 "
    "AND first_sent_client_order_id IS NOT NULL)"
)
CK_FKR_CLAIMED_AT: Final[str] = (
    "status IN ('queued', 'expired', 'refused') OR claimed_at IS NOT NULL"
)
CK_FKR_OPENED_AT: Final[str] = (
    "(action = 'close' AND opened_at IS NULL) OR ("
    "action = 'open' AND ("
    "(opened_at IS NULL AND status IN ('queued', 'claimed', 'venue_unknown', 'expired', 'refused')) "
    "OR (opened_at IS NOT NULL AND status IN ('open', 'closing', 'venue_unknown', 'closed'))"
    "))"
)
CK_FKR_RESOLVED_AT: Final[str] = (
    "(status IN ('closed', 'expired', 'refused') AND resolved_at IS NOT NULL) "
    "OR (status NOT IN ('closed', 'expired', 'refused') AND resolved_at IS NULL)"
)
CK_FKR_REFUSAL_CODE: Final[str] = (
    "(status = 'refused' AND refusal_code IS NOT NULL AND length(trim(refusal_code)) > 0) "
    "OR (status <> 'refused' AND refusal_code IS NULL)"
)
CK_FKR_EXPIRY: Final[str] = "expires_at IS NULL OR expires_at > created_at"
CK_FKR_PROOF_DIGEST: Final[str] = "length(identity_proof_digest) = 64"
CK_FKR_IDEMPOTENCY_KEY: Final[str] = "length(trim(idempotency_key)) > 0"


class KeeperRequestStoreError(ValueError):
    """Base error raised when a durable futures keeper request cannot be accepted or moved.

    Attributes:
        code: Stable machine-readable error code safe to surface to callers.
    """

    def __init__(self, code: str, message: str | None = None) -> None:
        """Record the stable error code and optional human-readable detail."""
        super().__init__(message or code)
        self.code = code


class KeeperRequestValidationError(KeeperRequestStoreError):
    """The request payload, identity binding, or contract sizing violates invariants."""


class KeeperRequestConflictError(KeeperRequestStoreError):
    """The request conflicts with idempotency, slot occupancy, close target, or lifecycle."""


def canonical_uuid(raw: str, label: str) -> str:
    """Parse and return lowercase canonical UUID text, raising validation error on junk.

    Args:
        raw: Caller-supplied UUID text.
        label: Field name included in the error message.

    Returns:
        Canonical lowercase dashed UUID string.

    Raises:
        KeeperRequestValidationError: When ``raw`` is not a valid UUID string.
    """
    try:
        return str(UUID(raw))
    except (TypeError, ValueError) as exc:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD, f"Invalid UUID for {label}"
        ) from exc


def require_aware_datetime(value: datetime, label: str) -> datetime:
    """Require a timezone-aware datetime so persistence never invents a zone.

    Args:
        value: Datetime to validate.
        label: Field name included in the error message.

    Returns:
        The validated aware datetime.

    Raises:
        KeeperRequestValidationError: When ``value`` is naive.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD, f"{label} must be timezone-aware"
        )
    return value


def normalize_idempotency_key(raw: str) -> str:
    """Validate and trim a caller idempotency key.

    Args:
        raw: Caller-supplied idempotency key.

    Returns:
        Trimmed non-empty key within :data:`MAX_REQUEST_KEY_LENGTH`.

    Raises:
        KeeperRequestValidationError: When blank or longer than allowed.
    """
    cleaned = raw.strip()
    if not cleaned or len(cleaned) > MAX_REQUEST_KEY_LENGTH:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD,
            f"idempotency_key must be 1..{MAX_REQUEST_KEY_LENGTH} non-blank characters",
        )
    return cleaned


def validate_hex_digest(raw: str, label: str) -> str:
    """Validate a 64-character lowercase hexadecimal SHA-256 digest.

    Args:
        raw: Digest string.
        label: Field name included in the error message.

    Returns:
        Validated lowercase 64-char hex digest.

    Raises:
        KeeperRequestValidationError: When not 64 lowercase hex characters.
    """
    if len(raw) != 64 or any(ch not in "0123456789abcdef" for ch in raw):
        raise KeeperRequestValidationError(
            REQUEST_INVALID_IDENTITY, f"{label} must be a 64-character lowercase SHA-256 hex digest"
        )
    return raw


def canonical_decimal_text(value: Decimal, label: str) -> str:
    """Serialize a positive finite Decimal without trailing zeroes within VARCHAR(80).

    Computes the canonical fixed-point character width from ``Decimal.as_tuple()``
    before constructing any string so extreme exponents fail in O(1) without large
    allocations.

    Args:
        value: Positive finite decimal amount or price.
        label: Field name included in validation errors.

    Returns:
        Fixed-point decimal text guaranteed to fit in ``VARCHAR(80)`` on PostgreSQL.

    Raises:
        KeeperRequestValidationError: When non-finite, non-positive, or longer than 80 chars.
    """
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int) or sign or not any(digits):
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD, f"{label} must be positive and finite"
        )
    last_nz = len(digits)
    while last_nz > 1 and exponent < 0 and digits[last_nz - 1] == 0:
        last_nz -= 1
        exponent += 1
    sig_len = last_nz
    if exponent >= 0:
        width = sig_len + exponent
    elif sig_len + exponent > 0:
        width = sig_len + 1
    else:
        width = 2 + (-exponent)
    if width > MAX_AMOUNT_TEXT_LENGTH:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD,
            f"{label} canonical text exceeds {MAX_AMOUNT_TEXT_LENGTH} characters",
        )
    sig = "".join(str(digit) for digit in digits[:last_nz])
    if exponent >= 0:
        return f"{sig}{'0' * exponent}"
    split = sig_len + exponent
    if split > 0:
        return f"{sig[:split]}.{sig[split:]}"
    return f"0.{'0' * (-split)}{sig}"


@dataclass(frozen=True, slots=True)
class KeeperCredential:
    """The API key that an executor signs with, named without anything secret.

    Attributes:
        environment: Venue environment of the key (``production`` or ``demo``).
        public_id: Public UUID of the wallet credential.
        timestamp: Exact revision of it. A rotated key keeps the UUID and gets a new one.
    """

    environment: KeeperRequestEnvironment
    public_id: str
    timestamp: datetime


@dataclass(frozen=True, slots=True)
class KeeperVerifiedAccount:
    """Verified wallet, native Kraken Futures account, and environment without a DB proof row.

    Used as a read-only venue fallback when the executor proves the loaded key's native
    account directly against Kraken while database proof reads are unavailable. Sufficient
    for reduce-only closing and account scoping; never sufficient for opening new manual
    tests (which require a full :class:`KeeperAccountBinding`).

    Attributes:
        wallet_public_id: Canonical local wallet UUID.
        native_account_id: Canonical Kraken Futures native account UUID.
        environment: Explicit venue environment (``production`` or ``demo``).
    """

    wallet_public_id: str
    native_account_id: str
    environment: KeeperRequestEnvironment

    def __post_init__(self) -> None:
        """Canonicalize UUID fields and enforce explicit environment."""
        object.__setattr__(
            self, "wallet_public_id", canonical_uuid(self.wallet_public_id, "wallet_public_id")
        )
        object.__setattr__(
            self, "native_account_id", canonical_uuid(self.native_account_id, "native_account_id")
        )
        if self.environment not in ("production", "demo"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY, "environment must be production or demo"
            )

    def account_slot(self, mode: KeeperMode) -> KeeperAccountSlot:
        """Build the stable native-account concurrency slot for ``mode``.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            Canonical :class:`KeeperAccountSlot`.
        """
        return KeeperAccountSlot(self.native_account_id, self.environment, mode)


@dataclass(frozen=True, slots=True)
class KeeperAccountBinding:
    """Verified wallet, native Kraken Futures account, environment, and credential binding.

    Attributes:
        wallet_public_id: Canonical local wallet UUID.
        native_account_id: Canonical Kraken Futures native account UUID.
        environment: Explicit venue environment (``production`` or ``demo``).
        credential_public_id: Public UUID of the pinned wallet credential.
        credential_timestamp: Exact revision timestamp of the pinned credential.
        identity_proof_public_id: Public UUID of the retained native identity proof.
        identity_proof_digest: SHA-256 digest of the retained native identity proof.
    """

    wallet_public_id: str
    native_account_id: str
    environment: KeeperRequestEnvironment
    credential_public_id: str
    credential_timestamp: datetime
    identity_proof_public_id: str
    identity_proof_digest: str

    def __post_init__(self) -> None:
        """Canonicalize UUID fields and enforce explicit environment and proof invariants."""
        object.__setattr__(
            self, "wallet_public_id", canonical_uuid(self.wallet_public_id, "wallet_public_id")
        )
        object.__setattr__(
            self, "native_account_id", canonical_uuid(self.native_account_id, "native_account_id")
        )
        if self.environment not in ("production", "demo"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY, "environment must be production or demo"
            )
        object.__setattr__(
            self,
            "credential_public_id",
            canonical_uuid(self.credential_public_id, "credential_public_id"),
        )
        require_aware_datetime(self.credential_timestamp, "credential_timestamp")
        object.__setattr__(
            self,
            "identity_proof_public_id",
            canonical_uuid(self.identity_proof_public_id, "identity_proof_public_id"),
        )
        object.__setattr__(
            self,
            "identity_proof_digest",
            validate_hex_digest(self.identity_proof_digest, "identity_proof_digest"),
        )

    @classmethod
    def from_identity_proof(
        cls,
        proof_public_id: str,
        proof: NativeAccountIdentityProofPayload,
    ) -> KeeperAccountBinding:
        """Build a binding directly from a verified ``NativeAccountIdentityProofPayload``.

        Args:
            proof_public_id: Durable public UUID of the stored identity proof record.
            proof: Verified public native account identity proof payload.

        Returns:
            Canonical :class:`KeeperAccountBinding` referencing the verified account.

        Raises:
            KeeperRequestValidationError: If the proof fails owner agreement or
                does not belong to an authenticated Kraken Futures credential.
        """
        validated = NativeAccountIdentityProofPayload.model_validate(proof)
        if not validated.matches_owner:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY, "Native account identity proof conflicts with owner root"
            )
        selected = validated.observation.client_selection
        environment = cast(KeeperRequestEnvironment, selected.environment)
        credential_public_id = cast(str, selected.credential_public_id)
        credential_timestamp = cast(datetime, selected.credential_timestamp)
        return cls(
            wallet_public_id=selected.wallet_public_id,
            native_account_id=validated.observation.account_uid,
            environment=environment,
            credential_public_id=credential_public_id,
            credential_timestamp=credential_timestamp,
            identity_proof_public_id=proof_public_id,
            identity_proof_digest=native_account_identity_digest(validated),
        )

    @property
    def credential(self) -> KeeperCredential:
        """Return the key that the proof was made with.

        Returns:
            Environment, UUID and exact revision of the key.
        """
        return KeeperCredential(
            self.environment, self.credential_public_id, self.credential_timestamp
        )

    def account_slot(self, mode: KeeperMode) -> KeeperAccountSlot:
        """Return the stable concurrency slot for this account, environment, and mode.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            Canonical :class:`KeeperAccountSlot` shared across alias wallets and
            rotated credentials for the same Kraken Futures account.
        """
        return KeeperAccountSlot(
            native_account_id=self.native_account_id,
            environment=self.environment,
            mode=mode,
        )


@dataclass(frozen=True, slots=True)
class KeeperAccountSlot:
    """Stable concurrency slot for one Kraken Futures native account and mode.

    Attributes:
        native_account_id: Canonical Kraken Futures native account UUID.
        environment: Explicit venue environment (``production`` or ``demo``).
        mode: ``live`` or ``dry_run``.
    """

    native_account_id: str
    environment: KeeperRequestEnvironment
    mode: KeeperMode

    def __post_init__(self) -> None:
        """Canonicalize account UUID and validate explicit environment and mode."""
        object.__setattr__(
            self, "native_account_id", canonical_uuid(self.native_account_id, "native_account_id")
        )
        if self.environment not in ("production", "demo"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_IDENTITY, "environment must be production or demo"
            )
        if self.mode not in ("live", "dry_run"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "mode must be live or dry_run"
            )

    @property
    def lock_key(self) -> str:
        """Return the stable PostgreSQL advisory lock key text for this slot.

        Returns:
            Colon-delimited ``environment:native_account_id:mode`` slot key.
        """
        return f"{self.environment}:{self.native_account_id}:{self.mode}"


@dataclass(frozen=True, slots=True)
class KeeperRoundBinding:
    """Exact manual round identity bound after the opening claim commits its first ``SENT``.

    Attributes:
        trading_day: Trading date of the manual round.
        round_number: Positive manual round number (round 0 belongs to the strategy).
        first_sent_client_order_id: Client order UUID of the round's first opening ``SENT``.
    """

    trading_day: date
    round_number: int
    first_sent_client_order_id: str

    def __post_init__(self) -> None:
        """Require a positive manual round number and canonical client order UUID."""
        if isinstance(self.round_number, bool) or self.round_number < 1:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "Manual keeper round_number must be >= 1"
            )
        object.__setattr__(
            self,
            "first_sent_client_order_id",
            canonical_uuid(self.first_sent_client_order_id, "first_sent_client_order_id"),
        )


@dataclass(frozen=True, slots=True)
class ConclusiveNoExecutionEvidence:
    """Fenced conclusive proof that a bound ``SENT`` request produced zero execution.

    Transport timeouts, missing replies, or unknown venue outcomes are explicitly
    forbidden here and must keep the request in ``venue_unknown``.

    Attributes:
        kind: Conclusive source of zero execution (``send_never_invoked``,
            ``venue_expired``, or ``venue_refused``).
        client_order_id: Exact bound ``first_sent_client_order_id`` being settled.
        reason: Non-blank machine-readable reason (<= 64 chars).
        observed_at: Aware UTC instant when the conclusive negative outcome was proven.
    """

    kind: ConclusiveNoExecutionKind
    client_order_id: str
    reason: str
    observed_at: datetime

    def __post_init__(self) -> None:
        """Validate conclusive evidence kind, client order UUID, reason, and timestamp."""
        if self.kind not in ("send_never_invoked", "venue_expired", "venue_refused"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD,
                "Conclusive no-execution kind must be send_never_invoked, venue_expired, or venue_refused",
            )
        object.__setattr__(
            self, "client_order_id", canonical_uuid(self.client_order_id, "client_order_id")
        )
        cleaned = self.reason.strip()
        if not cleaned or len(cleaned) > MAX_REFUSAL_CODE_LENGTH:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD,
                f"reason must be 1..{MAX_REFUSAL_CODE_LENGTH} non-blank characters",
            )
        object.__setattr__(self, "reason", cleaned)
        require_aware_datetime(self.observed_at, "observed_at")


def validate_open_sizing(instrument: str, size: Decimal, reference_price: Decimal) -> None:
    """Validate contract membership, step alignment, contract cap, and 25 USD ceiling.

    Args:
        instrument: Canonical futures contract name.
        size: Positive requested contract size.
        reference_price: Positive USD reference price at request creation.

    Raises:
        KeeperRequestValidationError: When the contract is unsupported, sizes are
            non-finite or non-positive, step alignment fails, or caps are exceeded.
    """
    contract = KEEPER_CONTRACTS.get(instrument)
    if contract is None:
        raise KeeperRequestValidationError(
            REQUEST_INVALID_PAYLOAD, f"{instrument} is not an allowed keeper contract"
        )
    exact_size = Decimal(canonical_decimal_text(size, "size"))
    exact_price = Decimal(canonical_decimal_text(reference_price, "reference_price"))
    exact_prec = 2 * MAX_AMOUNT_TEXT_LENGTH + 4
    with localcontext(Context(prec=exact_prec)):
        if exact_size % contract.step != 0:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, f"size must align with contract step {contract.step}"
            )
        if exact_size > contract.max_size:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, f"size exceeds contract maximum {contract.max_size}"
            )
        if exact_size * exact_price > MAX_VALUE_USD:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, f"notional exceeds {MAX_VALUE_USD} USD cap"
            )


@dataclass(frozen=True, slots=True)
class NewKeeperOpenRequest:
    """Validated manual futures keeper open request ready for durable enqueue.

    Attributes:
        binding: Verified wallet, native account, environment, credential, and proof.
        requested_by_user_public_id: Canonical UUID of the owner requesting the open.
        mode: ``live`` or ``dry_run``.
        instrument: Canonical keeper contract (``BTC-USD-PERP`` or ``ETH-USD-PERP``).
        side: Opening trade side (``buy`` or ``sell``).
        size: Positive step-aligned contract size within contract and USD caps.
        reference_price: Positive USD reference price verifying the 25 USD cap.
        reference_price_at: Aware timestamp of ``reference_price``.
        idempotency_key: Caller idempotency key unique per actor.
        valid_for: Opening patience window (``0 < valid_for <= TEST_PATIENCE``).
    """

    binding: KeeperAccountBinding
    requested_by_user_public_id: str
    mode: KeeperMode
    instrument: str
    side: TradeSideEnum
    size: Decimal
    reference_price: Decimal
    reference_price_at: datetime
    idempotency_key: str
    valid_for: timedelta = DEFAULT_OPEN_EXPIRY

    def __post_init__(self) -> None:
        """Validate actor, mode, sizing, pricing, idempotency key, and expiry window."""
        object.__setattr__(
            self,
            "requested_by_user_public_id",
            canonical_uuid(self.requested_by_user_public_id, "requested_by_user_public_id"),
        )
        if self.mode not in ("live", "dry_run"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "mode must be live or dry_run"
            )
        validate_open_sizing(self.instrument, self.size, self.reference_price)
        require_aware_datetime(self.reference_price_at, "reference_price_at")
        object.__setattr__(self, "idempotency_key", normalize_idempotency_key(self.idempotency_key))
        if self.valid_for <= timedelta(0) or self.valid_for > TEST_PATIENCE:
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD,
                f"valid_for must be positive and at most {int(TEST_PATIENCE.total_seconds())}s",
            )


@dataclass(frozen=True, slots=True)
class NewKeeperCloseRequest:
    """Validated manual futures keeper close request targeting one originating open.

    The caller supplies only the opaque ``parent_open_public_id`` handle along
    with its verified account binding, actor, mode, and idempotency key; the
    store resolves and verifies the exact contract, trading day, positive round
    number, and first ``SENT`` client order ID from the persisted parent row.

    Attributes:
        binding: Verified wallet, native account, environment, credential, and proof.
        requested_by_user_public_id: Canonical UUID of the owner requesting the close.
        mode: ``live`` or ``dry_run``.
        parent_open_public_id: Opaque UUID handle of the originating ``open`` request.
        idempotency_key: Separate idempotency key for this close request.
    """

    binding: KeeperAccountBinding
    requested_by_user_public_id: str
    mode: KeeperMode
    parent_open_public_id: str
    idempotency_key: str
    allow_operator_override: bool = False

    def __post_init__(self) -> None:
        """Canonicalize UUIDs and validate mode and idempotency key."""
        object.__setattr__(
            self,
            "requested_by_user_public_id",
            canonical_uuid(self.requested_by_user_public_id, "requested_by_user_public_id"),
        )
        if self.mode not in ("live", "dry_run"):
            raise KeeperRequestValidationError(
                REQUEST_INVALID_PAYLOAD, "mode must be live or dry_run"
            )
        object.__setattr__(
            self,
            "parent_open_public_id",
            canonical_uuid(self.parent_open_public_id, "parent_open_public_id"),
        )
        object.__setattr__(self, "idempotency_key", normalize_idempotency_key(self.idempotency_key))
