"""Every MCP tool reads the text ``null`` in an optional argument as a real null."""

from typing import Annotated
from unittest.mock import AsyncMock

import pytest
from mcp.server import MCPServer
from pydantic import Field

from snapper.core.json_types import JsonValue
from snapper.mcp._tool_arguments import ToolMetadata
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


type _OptionalFilter = str | None
type _RequiredFilter = str


def test_annotated_and_aliased_optional_arguments_parse_text_null() -> None:
    """Annotated and PEP 695 type-aliased optional parameters convert ``"null"`` to ``None``.

    Given: An MCP tool using ``Annotated[_OptionalFilter, Field(...)]``, bare ``_OptionalFilter``,
        non-nullable ``_RequiredFilter``, ``str | int`` non-nullable union,
        and a model preserving an ``Annotated[str | None, "doc"]`` field annotation,
    When: ``pre_parse_json`` receives whitespace-padded ``"null"``,
    Then: Nullable ``Annotated`` and ``TypeAliasType`` parameters become ``None``, while
        non-nullable text parameters retain the raw string.
    """
    server = MCPServer("annotated-null-test")

    @server.tool()
    def sample_tool(
        annotated_optional: Annotated[_OptionalFilter, Field(description="nullable")] = None,
        union_of_annotated: Annotated[str, Field(description="inner")] | None = None,
        aliased_optional: _OptionalFilter = None,
        aliased_required: _RequiredFilter = "all",
        non_null_union: str | int = "all",
    ) -> dict[str, str | int | None]:
        return {
            "annotated_optional": annotated_optional,
            "union_of_annotated": union_of_annotated,
            "aliased_optional": aliased_optional,
            "aliased_required": aliased_required,
            "non_null_union": non_null_union,
        }

    tool = server._tool_manager.get_tool("sample_tool")
    assert tool is not None
    metadata = tool.fn_metadata
    wrapped = ToolMetadata(
        arg_model=metadata.arg_model,
        output_schema=metadata.output_schema,
        output_model=metadata.output_model,
        wrap_output=metadata.wrap_output,
    )
    parsed = wrapped.pre_parse_json(
        {
            "annotated_optional": _NULL_TEXT,
            "union_of_annotated": _NULL_TEXT,
            "aliased_optional": _NULL_TEXT,
            "aliased_required": _NULL_TEXT,
            "non_null_union": _NULL_TEXT,
        }
    )
    assert parsed == {
        "annotated_optional": None,
        "union_of_annotated": None,
        "aliased_optional": None,
        "aliased_required": _NULL_TEXT,
        "non_null_union": _NULL_TEXT,
    }
