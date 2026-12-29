"""Shared physical table constraints and indexes for ``futures_keeper_requests``.

Both the ORM model (:class:`snapper.data.models.FuturesKeeperRequest`) and
Alembic migration ``0095_futures_keeper_requests`` consume these exact
definitions so database guards cannot drift from the model.
"""

from typing import Final

import sqlalchemy as sa

from snapper.core.futures_keeper_requests import CK_FKR_ACTION
from snapper.core.futures_keeper_requests import CK_FKR_CLAIMED_AT
from snapper.core.futures_keeper_requests import CK_FKR_CLOSE_NOT_OPEN
from snapper.core.futures_keeper_requests import CK_FKR_CLOSE_SHAPE
from snapper.core.futures_keeper_requests import CK_FKR_ENVIRONMENT
from snapper.core.futures_keeper_requests import CK_FKR_EXPIRY
from snapper.core.futures_keeper_requests import CK_FKR_IDEMPOTENCY_KEY
from snapper.core.futures_keeper_requests import CK_FKR_INSTRUMENT
from snapper.core.futures_keeper_requests import CK_FKR_MODE
from snapper.core.futures_keeper_requests import CK_FKR_OPEN_SHAPE
from snapper.core.futures_keeper_requests import CK_FKR_OPENED_AT
from snapper.core.futures_keeper_requests import CK_FKR_PROOF_DIGEST
from snapper.core.futures_keeper_requests import CK_FKR_REFUSAL_CODE
from snapper.core.futures_keeper_requests import CK_FKR_RESOLVED_AT
from snapper.core.futures_keeper_requests import CK_FKR_ROUND_REQUIRED
from snapper.core.futures_keeper_requests import CK_FKR_ROUND_TUPLE
from snapper.core.futures_keeper_requests import CK_FKR_STATUS

FUTURES_KEEPER_REQUESTS_TABLE: Final[str] = "futures_keeper_requests"

ACTIVE_OPEN_WHERE_SQL: Final[str] = (
    "action = 'open' AND status IN ('queued', 'claimed', 'venue_unknown', 'open', 'closing')"
)
ACTIVE_CLOSE_WHERE_SQL: Final[str] = (
    "action = 'close' AND status IN ('queued', 'claimed', 'venue_unknown', 'closing')"
)
OPEN_FIRST_SENT_WHERE_SQL: Final[str] = "action = 'open' AND first_sent_client_order_id IS NOT NULL"

FUTURES_KEEPER_REQUEST_CHECKS: Final[dict[str, str]] = {
    "environment": CK_FKR_ENVIRONMENT,
    "mode": CK_FKR_MODE,
    "action": CK_FKR_ACTION,
    "instrument": CK_FKR_INSTRUMENT,
    "status": CK_FKR_STATUS,
    "open_shape": CK_FKR_OPEN_SHAPE,
    "close_shape": CK_FKR_CLOSE_SHAPE,
    "close_not_open": CK_FKR_CLOSE_NOT_OPEN,
    "round_tuple": CK_FKR_ROUND_TUPLE,
    "round_required": CK_FKR_ROUND_REQUIRED,
    "claimed_at": CK_FKR_CLAIMED_AT,
    "opened_at": CK_FKR_OPENED_AT,
    "resolved_at": CK_FKR_RESOLVED_AT,
    "refusal_code": CK_FKR_REFUSAL_CODE,
    "expiry": CK_FKR_EXPIRY,
    "proof_digest": CK_FKR_PROOF_DIGEST,
    "idempotency_key": CK_FKR_IDEMPOTENCY_KEY,
}


def futures_keeper_request_checks() -> tuple[sa.CheckConstraint, ...]:
    """Return every named CHECK constraint for ``futures_keeper_requests``.

    Returns:
        Tuple of named SQLAlchemy :class:`CheckConstraint` guards.
    """
    return tuple(
        sa.CheckConstraint(expr, name=f"ck_{FUTURES_KEEPER_REQUESTS_TABLE}_{name}")
        for name, expr in FUTURES_KEEPER_REQUEST_CHECKS.items()
    )


def futures_keeper_request_indexes() -> tuple[sa.Index, ...]:
    """Return all unique, partial-unique, and lookup indexes for ``futures_keeper_requests``.

    Returns:
        Tuple of SQLAlchemy :class:`Index` definitions matching migration 0095.
    """
    return (
        sa.Index(
            f"uq_{FUTURES_KEEPER_REQUESTS_TABLE}_idempotency",
            "requested_by_user_public_id",
            "idempotency_key",
            unique=True,
        ),
        sa.Index(
            f"uq_{FUTURES_KEEPER_REQUESTS_TABLE}_active_open",
            "native_account_id",
            "environment",
            "mode",
            unique=True,
            postgresql_where=sa.text(ACTIVE_OPEN_WHERE_SQL),
            sqlite_where=sa.text(ACTIVE_OPEN_WHERE_SQL),
        ),
        sa.Index(
            f"uq_{FUTURES_KEEPER_REQUESTS_TABLE}_active_close",
            "parent_open_public_id",
            unique=True,
            postgresql_where=sa.text(ACTIVE_CLOSE_WHERE_SQL),
            sqlite_where=sa.text(ACTIVE_CLOSE_WHERE_SQL),
        ),
        sa.Index(
            f"uq_{FUTURES_KEEPER_REQUESTS_TABLE}_open_first_sent",
            "first_sent_client_order_id",
            unique=True,
            postgresql_where=sa.text(OPEN_FIRST_SENT_WHERE_SQL),
            sqlite_where=sa.text(OPEN_FIRST_SENT_WHERE_SQL),
        ),
        sa.Index(
            f"ix_{FUTURES_KEEPER_REQUESTS_TABLE}_account_status",
            "native_account_id",
            "environment",
            "mode",
            "status",
        ),
        sa.Index(
            f"ix_{FUTURES_KEEPER_REQUESTS_TABLE}_wallet_status",
            "wallet_public_id",
            "mode",
            "status",
        ),
        sa.Index(
            f"ix_{FUTURES_KEEPER_REQUESTS_TABLE}_parent_status",
            "parent_open_public_id",
            "status",
        ),
    )
