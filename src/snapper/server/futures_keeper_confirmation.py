"""Issue and verify short-lived owner consent for exact futures keeper request terms."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from hashlib import sha256
from typing import Final
from typing import Literal
from uuid import UUID
from uuid import uuid7

import jwt
from pydantic import ValidationError

from snapper.api.schemas.base import StrictBody
from snapper.api.schemas.futures_keeper import FuturesKeeperConfirmation
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseTerms
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenTerms
from snapper.api.schemas.futures_keeper import UuidText
from snapper.infrastructure.security.kdf import FUTURES_KEEPER_CONFIRMATION_PURPOSE
from snapper.infrastructure.security.kdf import derive_key

_AUDIENCE: Final[Literal["snapper-owner-futures-keeper"]] = "snapper-owner-futures-keeper"
_VALID_FOR: Final[timedelta] = timedelta(minutes=2)
_CLOCK_MARGIN: Final[timedelta] = timedelta(seconds=30)
"""Extra time before a confirmation counts as over, for a clock step or a slower process."""
_ALGORITHM: Final[str] = "HS256"


class _Claims(StrictBody):
    """Signed actor, action, immutable terms fingerprint and receipt lookup key."""

    aud: Literal["snapper-owner-futures-keeper"]
    jti: UuidText
    sub: UuidText
    exp: int
    terms: str


def _fingerprint(terms: FuturesKeeperLiveOpenTerms | FuturesKeeperLiveCloseTerms) -> str:
    """Bind the concrete action and every field of the terms to a stable fingerprint."""
    action = "open" if isinstance(terms, FuturesKeeperLiveOpenTerms) else "close"
    return sha256(f"{action}:{terms.model_dump_json()}".encode()).hexdigest()


def issue_confirmation(
    secret: str,
    actor: str,
    terms: FuturesKeeperLiveOpenTerms | FuturesKeeperLiveCloseTerms,
    now: datetime,
) -> FuturesKeeperConfirmation:
    """Mint a signed two-minute confirmation and its durable receipt key.

    Args:
        secret: Deployment secret used for purpose-specific signing key derivation.
        actor: Active owner's public identity.
        terms: Exact wallet and opening or closing terms the owner will confirm.
        now: UTC time when the confirmation is issued.

    Returns:
        The short-lived proof, expiry and durable request key.
    """
    claims = _Claims(
        aud=_AUDIENCE,
        jti=str(uuid7()),
        sub=actor,
        exp=int((now + _VALID_FOR).timestamp()),
        terms=_fingerprint(terms),
    )
    proof = jwt.encode(
        claims.model_dump(),
        derive_key(secret, FUTURES_KEEPER_CONFIRMATION_PURPOSE),
        algorithm=_ALGORITHM,
    )
    return FuturesKeeperConfirmation(
        idempotency_key=claims.jti,
        confirmation_proof=proof,
        expires_at=datetime.fromtimestamp(claims.exp, UTC),
    )


def confirmation_expiry(
    secret: str,
    actor: str,
    terms: FuturesKeeperLiveOpenTerms | FuturesKeeperLiveCloseTerms,
    idempotency_key: str,
    proof: str,
) -> datetime | None:
    """Verify the signature, actor, action, key and terms before checking durable state.

    The caller checks the returned expiry under the write lock for new requests.
    Committed receipts can be recovered after expiry.

    Args:
        secret: Deployment secret used for purpose-specific signing key derivation.
        actor: Public identity from the current browser session.
        terms: Exact wallet and opening or closing terms being confirmed.
        idempotency_key: Receipt key supplied with the proof.
        proof: Signed confirmation supplied by the caller.

    Returns:
        The expiry of the matching confirmation, or None when it does not verify.
    """
    try:
        payload = jwt.decode(
            proof,
            derive_key(secret, FUTURES_KEEPER_CONFIRMATION_PURPOSE),
            algorithms=[_ALGORITHM],
            audience=_AUDIENCE,
            options={"verify_exp": False},
        )
        claims = _Claims.model_validate(payload)
    except (jwt.PyJWTError, ValidationError):
        return None
    if (claims.sub, claims.jti, claims.terms) != (
        actor,
        idempotency_key,
        _fingerprint(terms),
    ):
        return None
    return datetime.fromtimestamp(claims.exp, UTC)


def confirmation_has_ended(idempotency_key: str, now: datetime) -> bool:
    """Tell from the key alone whether its confirmation can't be used by any process any more.

    The browser doesn't keep the signed proof, so a later lookup can't show its expiry. But
    the key is a UUIDv7 that is made after the issue time was read. So the time in the key
    plus the validity is never earlier than the signed expiry.

    Args:
        idempotency_key: Receipt key that the server issued with the confirmation.
        now: Current UTC time.

    Returns:
        True once every new write with the key is refused as expired. False before that, and
        for text that isn't a key of this server.
    """
    try:
        key = UUID(idempotency_key)
    except ValueError:
        return False
    if key.version != 7 or str(key) != idempotency_key:
        return False
    issued_at = datetime.fromtimestamp(key.time / 1000, UTC)
    return now >= issued_at + _VALID_FOR + _CLOCK_MARGIN
