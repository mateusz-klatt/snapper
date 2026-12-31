"""Pure answers of the MCP manual-order tool: request digests and stored refusals."""

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.data.execution_plan_conflicts import StoredKeyPlan
from snapper.mcp.manual_order_answers import failed_plan_last_error
from snapper.mcp.manual_order_answers import request_digest
from snapper.mcp.manual_order_answers import stored_key_result
from snapper.mcp.manual_order_answers import stored_refusal_code
from tests.mcp.test_tools import _decode_envelope


def test_request_digest_ignores_unset_fields_and_their_order() -> None:
    """Keep the digest of an identical request stable.

    Given: The same request written in another order, with unset optional
        fields left at ``None`` or ``False``, and a request with another size.
    When: Their digests are taken.
    Then: Identical requests share a versioned digest; another size differs.
    """
    plain = request_digest({"side": "buy", "quantity": 2.0})
    spelled_out = request_digest(
        {"quantity": 2.0, "stop_price": None, "post_only": False, "side": "buy"}
    )

    assert plain == spelled_out
    assert plain.startswith("v1:")
    assert request_digest({"side": "buy", "quantity": 3.0}) != plain


def test_only_a_well_formed_caps_refusal_is_stored_as_a_refusal() -> None:
    """Record a refusal only when the code proves that nothing was stored.

    Given: A caps refusal with a well-formed code, one with a malformed code,
        and a failure that is no refusal at all, with a very long text.
    When: Their plan error texts are built and read back.
    Then: Only the well-formed refusal reads back as a refusal code, and every
        text fits the column.
    """
    refused = failed_plan_last_error(CapsViolationError("max_open_orders", detail="x" * 2000))
    malformed = failed_plan_last_error(CapsViolationError("Not A Code"))
    crashed = failed_plan_last_error(RuntimeError("database gone"))

    assert stored_refusal_code(refused) == "max_open_orders"
    assert len(refused) == 1024
    assert malformed.startswith("MCP TradeCommand insert failed: ")
    assert stored_refusal_code(malformed) is None
    assert crashed == "MCP TradeCommand insert failed: database gone"
    assert stored_refusal_code(crashed) is None
    assert stored_refusal_code(None) is None


def test_recorded_refusal_on_a_plan_that_is_not_failed_is_unknown() -> None:
    """Never call an order refused unless its plan failed.

    Given: A plan with a recorded refusal whose status is not ``failed``.
    When: An identical retry is answered.
    Then: The answer is "unknown, do not send again".
    """
    plan = StoredKeyPlan(
        plan_public_id="plan-1",
        created_by_user_id="user-1",
        status="pending",
        last_error=failed_plan_last_error(CapsViolationError("max_open_orders")),
        request_digest="v1:digest",
        command_public_id=None,
        command_status=None,
    )

    answer = _decode_envelope(stored_key_result(plan, user_public_id="user-1", digest="v1:digest"))

    assert answer["error_code"] == "order_outcome_unknown"
    assert answer["details"]["send_again"] is False
