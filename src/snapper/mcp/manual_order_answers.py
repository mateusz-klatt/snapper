"""Answers of the MCP manual-order tool for refusals and for a reused idempotency key.

Every refusal of ``submit_manual_order`` returns the usual envelope with
``success``, ``error_code``, ``message`` and ``details``. ``details.outcome``
says what happened to the order: ``sent``, ``refused_before_sending`` or
``unknown``. An answer says that nothing was sent under a used idempotency
key only when a stored refusal proves it; every answer that can't be proven
that way is ``unknown`` with ``send_again: false``.

A request whose idempotency key already holds a plan never reaches the caps
or the venue again. It gets the stored outcome of the first try:

==========================================  =========================================
First try                                   Answer to an identical retry
==========================================  =========================================
Created an order command                    ``success: true``, ``order_already_submitted``,
                                            the ``command_public_id`` and its status
Refused before sending, plan kept           the refusal code, a new key is needed
Stored, but no order command and no         ``order_outcome_unknown``, do not send again
recorded refusal (in flight, crashed,
timed out, failed for another reason)
==========================================  =========================================

A request whose key holds a plan it can't be matched with gets
``idempotency_key_reused`` with ``outcome: unknown`` and ``send_again:
false``, because the first request with that key may have sent an order:

==========================================  =========================================
Plan that holds the key                     Answer
==========================================  =========================================
The caller's own, with another payload      ``payload_matches: false``; the payload
                                            differs, the first request may have sent
                                            an order, check ``list_orders`` first
Unreadable, another user's, or without a    ``payload_matches: null``; one identical
request digest (every plan stored before    answer that this request can't be
the digest existed)                         matched, check ``list_orders`` first
==========================================  =========================================

Neither answer carries any detail of the stored plan.

The checks of permission, operator and wallet scope, venue, modifiers,
instrument identity and scope, tradability and the instrument specification
run first, in this order, before the key is looked up. When one of them
refuses, the key decides the answer (:func:`early_refusal_result`):

==========================================  =========================================
Key                                         Answer
==========================================  =========================================
No plan                                     the refusal, ``refused_before_sending``
                                            where it says so
The caller's own plan, every access check   the stored outcome, as above
passed before the refusal
Any other plan, or the key can't be read    the refusal's code and reason with
                                            ``outcome: unknown`` and ``send_again:
                                            false``: the first request with this
                                            key may have sent an order
==========================================  =========================================

Messages carry only codes and the caller's own identifiers, never SQL,
stack text or another user's data.
"""

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Final
from typing import cast

from mcp.types import CallToolResult
from mcp.types import TextContent

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonPrimitive
from snapper.data.execution_plan_conflicts import IDEMPOTENCY_KEY_REUSED_ERROR_CODE
from snapper.data.execution_plan_conflicts import StoredKeyPlan
from snapper.mcp.auth import OPERATOR_SCOPE_ERROR_CODE
from snapper.mcp.auth import WALLET_SCOPE_ERROR_CODE
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output

ORDER_ALREADY_SUBMITTED: Final = "order_already_submitted"
ORDER_OUTCOME_UNKNOWN: Final = "order_outcome_unknown"
PERMISSION_DENIED: Final = "permission_denied"

_DIGEST_VERSION: Final = "v1"
_REFUSAL_MARK: Final = "mcp_admission_refused"
_REFUSAL_CODE = re.compile(r"[a-z0-9_]{1,64}")
_STORED_REFUSAL = re.compile(rf"\A{_REFUSAL_MARK}:([a-z0-9_]{{1,64}}): ")
_COMMAND_INSERT_FAILED: Final = "MCP TradeCommand insert failed"
_LAST_ERROR_MAX_LENGTH: Final = 1024
_SCOPE_CODES: Final = (WALLET_SCOPE_ERROR_CODE, OPERATOR_SCOPE_ERROR_CODE)
_FIRST_REQUEST_MAY_HAVE_SENT: Final = (
    "This request sent nothing, but the first request with this idempotency key may have "
    "sent an order. Check list_orders before you use a new key."
)


def request_digest(fields: Mapping[str, JsonPrimitive]) -> str:
    """Return a stable digest of a manual-order request.

    Fields left at ``None`` or ``False`` are omitted, so a new optional tool
    argument with such a default keeps the digests of earlier requests valid.

    Args:
        fields: Request fields by tool argument name, without the idempotency key.

    Returns:
        The versioned SHA-256 digest of the canonical JSON of the set fields.
    """
    material = {
        name: value for name, value in fields.items() if value is not None and value is not False
    }
    canonical = json.dumps(material, sort_keys=True, separators=(",", ":"))
    return f"{_DIGEST_VERSION}:{hashlib.sha256(canonical.encode()).hexdigest()}"


def failed_plan_last_error(exc: Exception) -> str:
    """Return the server-side error text for a plan whose command was not stored.

    A caps refusal is recorded with a fixed prefix and its code, because only
    such a refusal proves that the command transaction rolled back and nothing
    can be sent. Every other failure keeps the plain text, so a later retry
    reports the outcome as unknown.

    Args:
        exc: Exception raised while the order command was stored.

    Returns:
        Text for ``execution_plans.last_error``, clipped to the column length.
    """
    if isinstance(exc, CapsViolationError) and _REFUSAL_CODE.fullmatch(exc.cap_type):
        text = f"{_REFUSAL_MARK}:{exc.cap_type}: {exc}"
    else:
        text = f"{_COMMAND_INSERT_FAILED}: {exc}"
    return text[:_LAST_ERROR_MAX_LENGTH]


def stored_refusal_code(last_error: str | None) -> str | None:
    """Return the refusal code that :func:`failed_plan_last_error` recorded, if any.

    Args:
        last_error: Current ``last_error`` of a plan.

    Returns:
        The caps refusal code, or ``None`` when the text records no refusal.
    """
    if last_error is None:
        return None
    match = _STORED_REFUSAL.match(last_error)
    return None if match is None else match.group(1)


def cap_refusal_result(exc: CapsViolationError, *, key_consumed: bool) -> CallToolResult:
    """Describe a caps refusal of an order that was not sent.

    The free-text ``detail`` of the refusal stays in the server log, because
    it can name internal state.

    Args:
        exc: The refusal.
        key_consumed: Whether a plan with the idempotency key was stored before
            the refusal, so the key can't be used again.

    Returns:
        The failure envelope with the refusal code as ``error_code``.
    """
    if key_consumed:
        tail = "This idempotency key is now used; a new try needs a new idempotency key."
    else:
        tail = "Nothing was stored, so the same idempotency key can be used again."
    return to_call_tool_result(
        success=False,
        error_code=exc.cap_type,
        message=f"The order was refused before sending ({exc.cap_type}). Nothing was sent. {tail}",
        details=sanitize_output(
            {
                "outcome": "refused_before_sending",
                "cap_type": exc.cap_type,
                "attempted": exc.attempted,
                "limit": exc.limit,
                "new_idempotency_key_required": key_consumed,
            }
        ),
    )


def permission_refusal_result(exc: PermissionError) -> CallToolResult:
    """Describe a permission or scope refusal raised before this request stored anything.

    It is the answer only when no plan holds the key; see
    :func:`early_refusal_result`.

    Args:
        exc: The refusal. Its text names only the caller's own role and the
            identifiers the caller sent.

    Returns:
        The failure envelope with the scope code, or ``permission_denied``.
    """
    message = str(exc)
    code = next(
        (scope for scope in _SCOPE_CODES if message.startswith(f"{scope}:")),
        PERMISSION_DENIED,
    )
    return to_call_tool_result(
        success=False,
        error_code=code,
        message=message,
        details=sanitize_output(
            {"outcome": "refused_before_sending", "new_idempotency_key_required": False}
        ),
    )


def key_reused_result(*, payload_matches: bool | None) -> CallToolResult:
    """Describe a request whose key is taken by a plan it can't be matched with.

    This request sent nothing, but the first request with the key may have,
    so the outcome is ``unknown`` and the caller must check ``list_orders``
    before it uses a new key.

    Args:
        payload_matches: ``False`` when the caller's own earlier request with
            this key had another payload, ``None`` when the requests can't be
            compared.

    Returns:
        The ``idempotency_key_reused`` failure envelope.
    """
    if payload_matches is False:
        message = (
            "This idempotency key is already used by a request with a different payload. "
            "This request sent nothing. The first order with this key may be out. Check "
            "list_orders before you use a new key."
        )
    else:
        message = (
            "This idempotency key is already used, and this request can't be matched to the "
            "first one. This request sent nothing, but the first one may have. Check "
            "list_orders before you use a new key."
        )
    return to_call_tool_result(
        success=False,
        error_code=IDEMPOTENCY_KEY_REUSED_ERROR_CODE,
        message=message,
        details={"outcome": "unknown", "payload_matches": payload_matches, "send_again": False},
    )


def stored_key_result(
    plan: StoredKeyPlan | None, *, user_public_id: str, digest: str
) -> CallToolResult:
    """Answer a request whose idempotency key already holds a plan.

    Nothing is sent and nothing is written. See the module docstring for the
    decision table.

    Args:
        plan: The plan holding the key, or ``None`` when it can't be read.
        user_public_id: User of the current request.
        digest: Request digest of the current request.

    Returns:
        The stored outcome of the first try, or ``idempotency_key_reused``.
    """
    if plan is None or plan.created_by_user_id != user_public_id or plan.request_digest is None:
        return key_reused_result(payload_matches=None)
    if plan.request_digest != digest:
        return key_reused_result(payload_matches=False)
    if plan.command_public_id is not None:
        return _sent_result(plan, plan.command_public_id)
    refusal_code = stored_refusal_code(plan.last_error)
    if refusal_code is not None and plan.status == "failed":
        return _refused_result(refusal_code)
    return outcome_unknown_result(plan.plan_public_id, replayed=True)


def early_refusal_result(
    refusal: CallToolResult,
    plan: StoredKeyPlan | None,
    *,
    checked_user_public_id: str | None,
    digest: str,
) -> CallToolResult:
    """Answer a request refused by a check that runs before its key is looked up.

    The checks keep their order. Only the answer depends on the key: the
    refusal proves that nothing was sent under the key only when no plan
    holds it. See the module docstring for the decision table.

    Args:
        refusal: The refusal of this request.
        plan: The plan holding the key, or ``None`` when no plan holds it.
        checked_user_public_id: User of the current request once every access
            check passed before the refusal, ``None`` otherwise.
        digest: Request digest of the current request.

    Returns:
        ``refusal``, the stored outcome of the first try, or the refusal
        with ``outcome: unknown``.
    """
    if plan is None:
        return refusal
    if checked_user_public_id is not None and plan.created_by_user_id == checked_user_public_id:
        return stored_key_result(plan, user_public_id=checked_user_public_id, digest=digest)
    return first_request_may_have_sent_result(refusal)


def first_request_may_have_sent_result(refusal: CallToolResult) -> CallToolResult:
    """Give the reason of a refusal whose key may already have sent an order.

    The answer is the same whether the key's plan is the caller's or not,
    and whether it could be read, so it tells nothing about stored plans.

    Args:
        refusal: The refusal of this request, built by ``to_call_tool_result``.

    Returns:
        The refusal's code and reason with ``outcome: unknown`` and
        ``send_again: false``.
    """
    envelope = cast(JsonObject, json.loads(cast(TextContent, refusal.content[0]).text))
    reason = cast(str, envelope["message"]).rstrip(". ")
    return to_call_tool_result(
        success=False,
        error_code=cast(str, envelope["error_code"]),
        message=f"{reason}. {_FIRST_REQUEST_MAY_HAVE_SENT}",
        details={"outcome": "unknown", "send_again": False},
    )


def _sent_result(plan: StoredKeyPlan, command_public_id: str) -> CallToolResult:
    """Describe a first try that created an order command."""
    details: JsonObject = {
        "outcome": "sent",
        "replayed": True,
        "plan_public_id": plan.plan_public_id,
        "command_public_id": command_public_id,
        "command_status": plan.command_status,
        "source_surface": "mcp",
        "send_again": False,
    }
    return to_call_tool_result(
        success=True,
        error_code=ORDER_ALREADY_SUBMITTED,
        message=(
            "The first try with this idempotency key already created this order, so nothing "
            f"was sent again. Its present status is '{plan.command_status}'. Follow it with "
            "get_order_status; do not send it again."
        ),
        details=sanitize_output(details),
    )


def _refused_result(refusal_code: str) -> CallToolResult:
    """Describe a first try that was refused before sending."""
    return to_call_tool_result(
        success=False,
        error_code=refusal_code,
        message=(
            f"The first try with this idempotency key was refused before sending "
            f"({refusal_code}). Nothing was sent. A new try needs a new idempotency key."
        ),
        details={
            "outcome": "refused_before_sending",
            "replayed": True,
            "refusal_code": refusal_code,
            "new_idempotency_key_required": True,
        },
    )


def outcome_unknown_result(plan_public_id: str, *, replayed: bool) -> CallToolResult:
    """Describe an order whose plan was stored but whose command may or may not exist.

    Args:
        plan_public_id: Public ID of the caller's own plan.
        replayed: ``True`` when answering a retry, ``False`` for the first try.

    Returns:
        The ``order_outcome_unknown`` failure envelope.
    """
    subject = "The first try with this idempotency key" if replayed else "This order"
    return to_call_tool_result(
        success=False,
        error_code=ORDER_OUTCOME_UNKNOWN,
        message=(
            f"{subject} was stored, but whether it was sent is not known. Do not send it "
            "again. Check list_orders before any new try, and use a new idempotency key for it."
        ),
        details=sanitize_output(
            {
                "outcome": "unknown",
                "replayed": replayed,
                "plan_public_id": plan_public_id,
                "send_again": False,
            }
        ),
    )
