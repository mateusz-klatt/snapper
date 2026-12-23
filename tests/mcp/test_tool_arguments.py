"""Every MCP tool reads the text ``null`` in an optional argument as a real null."""

from unittest.mock import AsyncMock

import pytest

from snapper.core.json_types import JsonValue
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_tools import _ORDER_ROW_FIXTURE
from tests.mcp.test_tools import _POSITION_ROW_FIXTURE
from tests.mcp.test_tools import _build_server
from tests.mcp.test_tools import _decode_envelope

_NULL_TEXT = " null\n"
_RAW_NUMBERS = {
    "submit_manual_order.quantity",
    "submit_manual_order.price",
    "submit_manual_order.stop_price",
    "submit_manual_order.leverage",
}


def _read_everywhere(text: str) -> tuple[dict[str, JsonValue], set[str], set[str]]:
    """Send one text to every argument of every tool.

    Returns:
        What each argument became, the optional ones and the ones that must be text.
    """
    read: dict[str, JsonValue] = {}
    optional: set[str] = set()
    required_text: set[str] = set()
    for tool in _build_server()._tool_manager.list_tools():
        fields = tool.fn_metadata.arg_model.model_fields
        parsed = tool.fn_metadata.pre_parse_json(dict.fromkeys(fields, text))
        read |= {f"{tool.name}.{name}": value for name, value in parsed.items()}
        optional |= {f"{tool.name}.{name}" for name in fields if fields[name].default is None}
        required_text |= {
            f"{tool.name}.{name}" for name in fields if fields[name].annotation is str
        }
    return read, optional, required_text


def test_text_null_is_null_in_every_optional_argument() -> None:
    """No tool can miss the rule, not even a new one.

    Given: All registered tools.
    When: Every argument is sent as the text ``null``.
    Then: Each optional one is null. Required text and the numbers of a manual order stay as
        they were sent, so their validation refuses them.
    """
    read, optional, required_text = _read_everywhere(_NULL_TEXT)
    assert {"list_positions.exchange", "submit_manual_order.wallet_public_id"} <= optional
    assert {name for name in optional - _RAW_NUMBERS if read[name] is not None} == set()
    assert {name for name in required_text | _RAW_NUMBERS if read[name] != _NULL_TEXT} == set()


def test_other_text_is_left_alone() -> None:
    """Only the exact word is a null.

    Given: All registered tools.
    When: Every argument is sent as a word that only looks like it.
    Then: Nothing is changed.
    """
    read, optional, _ = _read_everywhere("Null")
    assert optional
    assert set(read.values()) == {"Null"}


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["list_positions", "list_orders"])
async def test_text_null_never_hides_anything(tool: str) -> None:
    """A client that writes ``null`` for every filter must not read "nothing is open".

    Given: One open position and one open order.
    When: A list is asked for with the text ``null`` in its filters, and without any filter.
    Then: Both answers are the same and contain the row.
    """
    repo = AsyncMock()
    repo.list_accessible_wallets_for_operators.return_value = [{"public_id": "wallet-1"}]
    repo.get_positions.return_value = [_POSITION_ROW_FIXTURE.copy()]
    repo.get_orders.return_value = [_ORDER_ROW_FIXTURE.copy()]
    repo.get_orders_total_count.return_value = 1
    server = _build_server(repository=repo)
    filters = dict.fromkeys(("wallet_public_id", "exchange", "instrument"), "null")
    answer = _decode_envelope(await call_raw_tool(server, tool, filters))
    assert answer == _decode_envelope(await call_raw_tool(server, tool, {}))
    assert len(answer["details"][tool.removeprefix("list_")]) == 1
    if tool == "list_orders":
        with_text, without = repo.get_orders.await_args_list
        assert with_text.kwargs | {"as_of": None} == without.kwargs | {"as_of": None}
