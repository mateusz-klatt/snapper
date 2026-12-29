"""Unit tests for pure futures keeper durable request contracts and validation."""

from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Literal
from typing import cast
from uuid import uuid7

import pytest

from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import REQUEST_INVALID_PAYLOAD
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionKind
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_keeper_requests import canonical_decimal_text
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_keeper_requests import normalize_idempotency_key
from snapper.core.futures_keeper_requests import require_aware_datetime
from snapper.core.futures_keeper_requests import validate_hex_digest
from snapper.core.futures_keeper_requests import validate_open_sizing
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.native_account_identity import NativeAccountIdentityProofPayload
from snapper.core.native_account_identity import NativeAccountIdentityRootReference
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.native_account_identity import native_account_identity_digest
from snapper.core.native_account_read import NativeAccountReadAttemptPayload
from snapper.core.native_account_read import native_account_read_attempt_digest
from snapper.core.types import TradeSideEnum

_WALLET_A = "01975a8b-3c7d-7000-8000-000000000001"
_WALLET_B = "01975a8b-3c7d-7000-8000-000000000002"
_ACCOUNT = "01975a8b-3c7d-7000-8000-000000000010"
_CRED_A = "01975a8b-3c7d-7000-8000-000000000021"
_CRED_B = "01975a8b-3c7d-7000-8000-000000000022"
_PROOF_A = "01975a8b-3c7d-7000-8000-000000000031"
_PROOF_B = "01975a8b-3c7d-7000-8000-000000000032"
_ACTOR = "01975a8b-3c7d-7000-8000-000000000041"
_NOW = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)


def _identity_proof(
    *,
    wallet_id: str = _WALLET_A,
    credential_id: str = _CRED_A,
    account_uid: str = _ACCOUNT,
    environment: Literal["production", "demo"] = "production",
    owner_root_account: str | None = None,
) -> NativeAccountIdentityProofPayload:
    """Build a valid verified Kraken Futures native account identity proof."""
    origin = (
        "https://futures.kraken.com"
        if environment == "production"
        else "https://demo-futures.kraken.com"
    )
    selection = ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment=environment,
        credential_public_id=credential_id,
        credential_timestamp=_NOW - timedelta(minutes=10),
        public_api_origin=origin,
    )
    attempt = NativeAccountReadAttemptPayload(
        client_selection=selection,
        family_sequence=1,
        started_at=_NOW - timedelta(minutes=2),
    )
    observation = NativeAccountPublicIdentity(
        client_selection=selection,
        account_uid=account_uid,
        general_access="FULL_ACCESS",
        transfer_access="NO_ACCESS",
        request_started_at=_NOW - timedelta(minutes=1),
        observed_at=_NOW,
    )
    owner_root = (
        None
        if owner_root_account is None
        else NativeAccountIdentityRootReference(
            public_id=str(uuid7()),
            content_digest="a" * 64,
            account_uid=owner_root_account,
        )
    )
    return NativeAccountIdentityProofPayload(
        attempt_public_id=str(uuid7()),
        attempt_content_digest=native_account_read_attempt_digest(attempt),
        attempt=attempt,
        observation=observation,
        recorded_at=_NOW,
        owner_root=owner_root,
    )


def test_account_binding_from_identity_proof_and_alias_slot_stability() -> None:
    """Keep one stable slot across alias wallets sharing a Kraken Futures account.

    Given: Two alias wallets with distinct credentials and identity proofs for one account UID.
    When: Both proofs are converted into ``KeeperAccountBinding`` instances.
    Then: Both yield the same stable account slot key while keeping distinct proof digests.
    """
    proof_a = _identity_proof(wallet_id=_WALLET_A, credential_id=_CRED_A)
    proof_b = _identity_proof(wallet_id=_WALLET_B, credential_id=_CRED_B)
    binding_a = KeeperAccountBinding.from_identity_proof(_PROOF_A.upper(), proof_a)
    binding_b = KeeperAccountBinding.from_identity_proof(_PROOF_B, proof_b)

    assert binding_a.wallet_public_id == _WALLET_A
    assert binding_b.wallet_public_id == _WALLET_B
    assert binding_a.identity_proof_public_id == _PROOF_A
    assert binding_a.identity_proof_digest == native_account_identity_digest(proof_a)
    assert binding_a.identity_proof_digest != binding_b.identity_proof_digest
    assert binding_a.account_slot("live") == binding_b.account_slot("live")
    assert binding_a.account_slot("live").lock_key == f"production:{_ACCOUNT}:live"
    assert binding_a.account_slot("dry_run").lock_key == f"production:{_ACCOUNT}:dry_run"

    demo_proof = _identity_proof(environment="demo")
    demo_binding = KeeperAccountBinding.from_identity_proof(_PROOF_A, demo_proof)
    assert demo_binding.environment == "demo"
    assert demo_binding.account_slot("live") != binding_a.account_slot("live")


def test_account_binding_and_slot_validation_errors() -> None:
    """Reject conflicting owner proofs, bad environments, bad digests, and naive instants.

    Given: Invalid identity proofs, unsupported environments, malformed UUIDs, and naive datetimes.
    When: Account bindings, slots, and helper validators evaluate them.
    Then: Every invalid input raises ``KeeperRequestValidationError`` fail-closed.
    """
    conflicting = _identity_proof(owner_root_account=str(uuid7()))
    with pytest.raises(KeeperRequestValidationError) as exc_info:
        KeeperAccountBinding.from_identity_proof(_PROOF_A, conflicting)
    assert exc_info.value.code == REQUEST_INVALID_IDENTITY

    with pytest.raises(KeeperRequestValidationError) as bad_env:
        KeeperAccountBinding(
            wallet_public_id=_WALLET_A,
            native_account_id=_ACCOUNT,
            environment=cast(KeeperRequestEnvironment, "paper"),
            credential_public_id=_CRED_A,
            credential_timestamp=_NOW,
            identity_proof_public_id=_PROOF_A,
            identity_proof_digest="a" * 64,
        )
    assert bad_env.value.code == REQUEST_INVALID_IDENTITY

    with pytest.raises(KeeperRequestValidationError):
        KeeperAccountSlot(_ACCOUNT, cast(KeeperRequestEnvironment, "paper"), "live")
    with pytest.raises(KeeperRequestValidationError):
        KeeperAccountSlot(_ACCOUNT, "production", cast(KeeperMode, "paper"))
    with pytest.raises(KeeperRequestValidationError) as bad_uuid:
        canonical_uuid("not-a-uuid", "wallet_public_id")
    assert bad_uuid.value.code == REQUEST_INVALID_PAYLOAD
    with pytest.raises(KeeperRequestValidationError):
        require_aware_datetime(datetime(2026, 12, 29, 1, 0), "credential_timestamp")
    with pytest.raises(KeeperRequestValidationError):
        validate_hex_digest("A" * 64, "identity_proof_digest")
    with pytest.raises(KeeperRequestValidationError):
        validate_hex_digest("abc", "identity_proof_digest")
    with pytest.raises(KeeperRequestValidationError):
        normalize_idempotency_key("   ")
    with pytest.raises(KeeperRequestValidationError):
        normalize_idempotency_key("x" * 129)
    assert normalize_idempotency_key("  key-1  ") == "key-1"


def test_round_binding_and_open_close_request_validation() -> None:
    """Enforce contract membership, step alignment, caps, positive rounds, and expiry limits.

    Given: Valid and invalid manual open, close, and round-binding payloads.
    When: Request dataclasses and sizing helpers validate them.
    Then: Valid payloads canonicalize cleanly and every invalid payload raises validation error.
    """
    binding = KeeperAccountBinding.from_identity_proof(_PROOF_A, _identity_proof())
    round_binding = KeeperRoundBinding(date(2026, 12, 29), 1, _PROOF_B.upper())
    assert round_binding.first_sent_client_order_id == _PROOF_B

    with pytest.raises(KeeperRequestValidationError):
        KeeperRoundBinding(date(2026, 12, 29), 0, _PROOF_B)
    with pytest.raises(KeeperRequestValidationError):
        KeeperRoundBinding(date(2026, 12, 29), True, _PROOF_B)

    open_req = NewKeeperOpenRequest(
        binding=binding,
        requested_by_user_public_id=_ACTOR.upper(),
        mode="live",
        instrument="BTC-USD-PERP",
        side=TradeSideEnum.BUY,
        size=Decimal("0.0002"),
        reference_price=Decimal("90000"),
        reference_price_at=_NOW,
        idempotency_key="  open-1  ",
    )
    assert open_req.requested_by_user_public_id == _ACTOR
    assert open_req.idempotency_key == "open-1"
    assert open_req.valid_for == TEST_PATIENCE

    close_req = NewKeeperCloseRequest(
        binding=binding,
        requested_by_user_public_id=_ACTOR.upper(),
        mode="live",
        parent_open_public_id=_PROOF_A.upper(),
        idempotency_key=" close-1 ",
    )
    assert close_req.parent_open_public_id == _PROOF_A
    assert close_req.idempotency_key == "close-1"

    with pytest.raises(KeeperRequestValidationError):
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=_ACTOR,
            mode=cast(KeeperMode, "paper"),
            instrument="BTC-USD-PERP",
            side=TradeSideEnum.BUY,
            size=Decimal("0.0001"),
            reference_price=Decimal("90000"),
            reference_price_at=_NOW,
            idempotency_key="k",
        )
    with pytest.raises(KeeperRequestValidationError):
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=_ACTOR,
            mode="live",
            instrument="BTC-USD-PERP",
            side=TradeSideEnum.BUY,
            size=Decimal("0.0001"),
            reference_price=Decimal("90000"),
            reference_price_at=_NOW,
            idempotency_key="k",
            valid_for=timedelta(0),
        )
    with pytest.raises(KeeperRequestValidationError):
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=_ACTOR,
            mode="live",
            instrument="BTC-USD-PERP",
            side=TradeSideEnum.BUY,
            size=Decimal("0.0001"),
            reference_price=Decimal("90000"),
            reference_price_at=_NOW,
            idempotency_key="k",
            valid_for=TEST_PATIENCE + timedelta(seconds=1),
        )
    with pytest.raises(KeeperRequestValidationError):
        NewKeeperCloseRequest(
            binding=binding,
            requested_by_user_public_id=_ACTOR,
            mode=cast(KeeperMode, "paper"),
            parent_open_public_id=_PROOF_A,
            idempotency_key="k",
        )

    for bad_args in (
        ("SOL-USD-PERP", Decimal("1"), Decimal("10")),
        ("BTC-USD-PERP", Decimal("0"), Decimal("90000")),
        ("BTC-USD-PERP", Decimal("NaN"), Decimal("90000")),
        ("BTC-USD-PERP", Decimal("0.0001"), Decimal("0")),
        ("BTC-USD-PERP", Decimal("0.00015"), Decimal("90000")),
        ("BTC-USD-PERP", Decimal("0.0009"), Decimal("10000")),
        ("BTC-USD-PERP", Decimal("0.0004"), Decimal("90000")),
        ("BTC-USD-PERP", Decimal("0.0001"), Decimal("50000." + "1" * 80)),
        ("BTC-USD-PERP", Decimal("0.0001"), Decimal("1e-10000000")),
        ("ETH-USD-PERP", Decimal("0.001"), Decimal("25000." + "0" * 30 + "1")),
    ):
        with pytest.raises(KeeperRequestValidationError):
            validate_open_sizing(*bad_args)
    validate_open_sizing("ETH-USD-PERP", Decimal("0.001"), Decimal("25000"))


def test_canonical_decimal_text_and_conclusive_no_execution_evidence() -> None:
    """Canonicalize bounded decimals and enforce conclusive negative evidence invariants.

    Given: Decimals with trailing zeros or excessive precision, and valid/invalid
        ``ConclusiveNoExecutionEvidence`` values.
    When: ``canonical_decimal_text`` and ``ConclusiveNoExecutionEvidence`` validate them.
    Then: Trailing zeros normalize within VARCHAR(80), excessive precision or non-positive
        decimals fail closed, and only conclusive negative kinds are accepted.
    """
    assert canonical_decimal_text(Decimal("50000." + "0" * 90), "reference_price") == "50000"
    assert canonical_decimal_text(Decimal("1e5"), "reference_price") == "100000"
    assert canonical_decimal_text(Decimal("12.3400"), "reference_price") == "12.34"
    assert canonical_decimal_text(Decimal("0.0001000"), "size") == "0.0001"
    for bad_dec in (
        Decimal("0"),
        Decimal("-1"),
        Decimal("NaN"),
        Decimal("1." + "1" * 80),
        Decimal("1e-10000000"),
        Decimal("1e10000000"),
    ):
        with pytest.raises(KeeperRequestValidationError):
            canonical_decimal_text(bad_dec, "reference_price")

    for kind in ("send_never_invoked", "venue_expired", "venue_refused"):
        evidence = ConclusiveNoExecutionEvidence(
            kind=kind,
            client_order_id=_PROOF_A.upper(),
            reason="  live_halt_latched  ",
            observed_at=_NOW,
        )
        assert evidence.client_order_id == _PROOF_A
        assert evidence.reason == "live_halt_latched"

    with pytest.raises(KeeperRequestValidationError):
        ConclusiveNoExecutionEvidence(
            kind=cast(ConclusiveNoExecutionKind, "transport_timeout"),
            client_order_id=_PROOF_A,
            reason="timeout",
            observed_at=_NOW,
        )
    with pytest.raises(KeeperRequestValidationError):
        ConclusiveNoExecutionEvidence(
            kind="venue_refused",
            client_order_id=_PROOF_A,
            reason="   ",
            observed_at=_NOW,
        )
    with pytest.raises(KeeperRequestValidationError):
        ConclusiveNoExecutionEvidence(
            kind="venue_refused",
            client_order_id=_PROOF_A,
            reason="refused",
            observed_at=datetime(2026, 12, 29, 1, 0),
        )
