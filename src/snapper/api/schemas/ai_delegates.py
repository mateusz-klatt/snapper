"""AI delegate schemas for the REST API.

This module defines request/response schemas for the
``/api/ai-delegates`` CRUD surface. Delegates are
class:`~snapper.auth.domain.roles.UserRole.AI_DELEGATE` users an
operator creates so an MCP-compatible client can authenticate to
Snapper with a scoped bearer token instead of the operator's
primary credentials. Each delegate mints a single long-lived
access JWT bound to the delegate's scope grants.
Envelopes follow the standard Snapper pattern
(:class:`~snapper.api.schemas.base.PayloadRequest` /
class:`~snapper.api.schemas.base.PayloadResponse`) so provenance
fields land on the envelope and the domain body carries only the
caller's intent.
"""

from datetime import datetime
from typing import Literal

from pydantic import Field

from snapper.api.schemas.base import PayloadListResponse
from snapper.api.schemas.base import PayloadRequest
from snapper.api.schemas.base import PayloadResponse
from snapper.api.schemas.base import StrictBody
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject


class DelegateCapsBody(StrictBody):
    """Per-delegate trading safety caps.

    Every field is optional; a ``None`` cap means "inherit the
    Snapper-wide default" per the fallback policy.
    The underlying :class:`~snapper.data.models.UserTradingCaps`
    row is always written at create time (even for all-``None``
    caps) so the ``TradingCapsEnforcer.guard`` surface has
    a row to read + cap history is SCD2-preserved.

    Attributes:
        max_order_quantity_per_instrument: JSON ``{instrument: qty}``
            OR a scalar — passed through unchanged to the
            enforcer.
        max_open_orders: in-flight command cap.
        max_daily_notional_usd: rolling 24h USD-notional cap.
        max_cancels_per_minute: sliding-window cancel cap.
    """

    max_order_quantity_per_instrument: JsonObject | None = Field(
        None, description="JSON dict {instrument_public_id: qty} or null for unbounded"
    )
    max_open_orders: int | None = Field(
        None, ge=0, description="In-flight command cap (null = unbounded)"
    )
    max_daily_notional_usd: float | None = Field(
        None, ge=0.0, description="Rolling 24h USD notional cap (null = unbounded)"
    )
    max_cancels_per_minute: int | None = Field(
        None, ge=0, description="Sliding 60s cancel cap (null = unbounded)"
    )


class DelegateCreateBody(StrictBody):
    """Operator-supplied fields for creating a new AI delegate.

    The operator chooses a human-readable ``label`` that becomes
    the delegate's username (prefixed with ``ai-``). Caps are
    optional — every cap defaulting to the Snapper-wide fallback
     The operator also picks WHICH of their
    authenticated operators the delegate inherits membership
    on — the minted delegate's wallet-scope set equals the
    chosen operator's scope grants. The
    selection MUST sit inside the caller's authenticated operator
    set; omit to default to the caller's
    ``primary_operator_public_id``.

    Attributes:
        label: Non-empty human-readable tag. Normalised to
            ``ai-<label>`` as the username so the delegate is
            listable in the standard user table without an
            auxiliary display-name column.
        caps: Optional per-delegate trading safety caps.
        operator_public_id: Operator the delegate is bound to
            must be in the caller's claim set. ``None`` defers
            to the caller's primary operator so simple callers
            don't need to know their membership set.
        permissions: Optional narrower permission grant for the delegate
            access token. Omission retains the complete AI delegate role
            grant.
    """

    label: str = Field(..., min_length=1, max_length=48, description="Delegate label")
    caps: DelegateCapsBody = Field(
        default_factory=DelegateCapsBody, description="Per-delegate trading caps"
    )
    operator_public_id: str | None = Field(
        None,
        description=(
            "Operator the delegate is bound to — must be in the caller's claim set. "
            "Null defers to the caller's primary operator."
        ),
    )
    permissions: list[Permission] | None = Field(
        None,
        description=(
            "Optional token permission scope. Every value must be granted to the AI delegate role."
        ),
    )


class DelegateCreateRequest(PayloadRequest[Literal["delegate_create_request"], DelegateCreateBody]):
    """Create-delegate request envelope."""

    type: Literal["delegate_create_request"] = "delegate_create_request"


class DelegateRead(StrictBody):
    """Public projection of a delegate used by list/detail reads.

    The ``access_token`` field is NEVER set on list/detail
    responses — only the POST-create response includes it (once,
    in :class:`DelegateCreatedPayload`). Once issued, the token
    lives only in the client (env var / keychain); Snapper never
    re-serves it.

    Attributes:
        public_id: Delegate user's UUID7 public identifier.
        username: Delegate's username (``ai-<label>`` shape).
        label: Human-readable label the operator supplied.
        created_by_user_public_id: Owner operator's public_id.
        created_at: Bus-time when the delegate was minted.
        is_active: Flipped to ``False`` on
            ``POST /api/ai-delegates/{id}/deactivate``.
        caps: Current trading caps (always populated).
        token_expires_at: Expiry of the delegate's latest unrevoked
            personal access token, so clients can warn before the MCP client
            is cut off. A past value means that token has already expired.
            None means no unrevoked access token is recorded: the delegate
            was deactivated, every token was revoked, or it connects only
            through OAuth, whose tokens are not tracked here.
    """

    public_id: str
    username: str
    label: str
    created_by_user_public_id: str
    created_at: datetime
    is_active: bool
    caps: DelegateCapsBody
    token_expires_at: datetime | None = None


class DelegateCreatedPayload(StrictBody):
    """Create-delegate response body — the ONLY place the access token surfaces.

    Returned from ``POST /api/ai-delegates``. The operator must
    copy the access token out of the response within their session;
    the list + detail endpoints deliberately do not re-serve it.

    Attributes:
        delegate: The newly-minted :class:`DelegateRead` projection.
        access_token: Freshly-minted long-lived JWT — operator copies
            into the MCP client config.
        expires_in: Access-token lifetime in seconds (~3 months).
    """

    delegate: DelegateRead
    access_token: str
    expires_in: int


class DelegateResponse(PayloadResponse[Literal["delegate_response"], DelegateRead]):
    """Single delegate read response envelope."""

    type: Literal["delegate_response"] = "delegate_response"


class DelegateCreatedResponse(
    PayloadResponse[Literal["delegate_created_response"], DelegateCreatedPayload]
):
    """POST-create response envelope — one-shot token surface."""

    type: Literal["delegate_created_response"] = "delegate_created_response"


class DelegateListResponse(PayloadListResponse[Literal["delegate_list"], DelegateRead]):
    """List-delegates response envelope."""

    type: Literal["delegate_list"] = "delegate_list"
    active_limit: int | None = Field(None, description="Per-owner limit for the management view")


class DelegateCapsUpdateBody(StrictBody):
    """Body for ``PATCH /api/ai-delegates/{id}``.

    Only the caps fields are mutable post-create. ``label`` and
    ``username`` are immutable after mint (changing them would
    invalidate live tokens without an atomic rotation).

    Attributes:
        caps: Replacement caps — every field replaces the
            corresponding existing cap. Missing fields are treated
            as ``None`` (unbounded).
    """

    caps: DelegateCapsBody


class DelegateCapsUpdateRequest(
    PayloadRequest[Literal["delegate_caps_update_request"], DelegateCapsUpdateBody]
):
    """Update-delegate-caps request envelope."""

    type: Literal["delegate_caps_update_request"] = "delegate_caps_update_request"


class DelegateDeactivateBody(StrictBody):
    """Body for ``POST /api/ai-delegates/{id}/deactivate``.

    Attributes:
        reason: Optional free-text reason recorded in audit logs
            + propagated through ``admin.user_deactivated`` so
            the WS listener's close-reason carries context.
    """

    reason: str | None = Field(None, max_length=120, description="Optional audit reason")


class DelegateDeactivateRequest(
    PayloadRequest[Literal["delegate_deactivate_request"], DelegateDeactivateBody]
):
    """Deactivate-delegate request envelope."""

    type: Literal["delegate_deactivate_request"] = "delegate_deactivate_request"


__all__ = [
    "DelegateCapsBody",
    "DelegateCapsUpdateBody",
    "DelegateCapsUpdateRequest",
    "DelegateCreateBody",
    "DelegateCreateRequest",
    "DelegateCreatedPayload",
    "DelegateCreatedResponse",
    "DelegateDeactivateBody",
    "DelegateDeactivateRequest",
    "DelegateListResponse",
    "DelegateRead",
    "DelegateResponse",
]
