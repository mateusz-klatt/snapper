"""Read tool arguments the same way with every version of the MCP SDK."""

from types import NoneType
from types import UnionType
from typing import Annotated
from typing import Any
from typing import TypeAliasType
from typing import Union
from typing import get_args
from typing import get_origin

from mcp.server import MCPServer
from mcp.server.mcpserver.utilities.func_metadata import FuncMetadata

_MANUAL_ORDER_TOOL = "submit_manual_order"
_MANUAL_ORDER_NUMERIC_FIELDS = ("quantity", "price", "stop_price", "leverage")


def _allows_none(annotation: object) -> bool:
    """Return whether ``annotation`` admits ``None`` across aliases, ``Annotated``, and unions.

    Args:
        annotation: Field type annotation from a tool argument model.

    Returns:
        True when ``None`` is accepted by ``annotation``.
    """
    if isinstance(annotation, TypeAliasType):
        return _allows_none(annotation.__value__)
    origin = get_origin(annotation)
    if origin is Annotated:
        return _allows_none(get_args(annotation)[0])
    if origin in (Union, UnionType):
        return any(_allows_none(arg) for arg in get_args(annotation))
    return annotation is NoneType


class ToolMetadata(FuncMetadata):
    """Read the text ``null`` in an optional argument as a real null."""

    def pre_parse_json(self, data: dict[str, Any]) -> dict[str, Any]:
        """Prepare raw arguments for the validation that follows.

        AI clients write the text ``null`` for an optional argument they leave
        out. SDK 2.3 turned it into a real null, SDK 2.4 passes the text on.
        Then a filter would match nothing, and the client would read that there
        is no position, or an order would look up ``null`` as the ID of a wallet.

        Args:
            data: Raw arguments supplied to the registered tool.

        Returns:
            SDK-preparsed arguments, with ``None`` for every optional argument
            sent as the text ``null``.
        """
        parsed = super().pre_parse_json(data)
        for name, field in self.arg_model.model_fields.items():
            value = parsed.get(name)
            is_null = isinstance(value, str) and value.strip() == "null"
            if is_null and _allows_none(field.annotation):
                parsed[name] = None
        return parsed


class ManualOrderMetadata(ToolMetadata):
    """Keep the numbers of a manual order as they were sent."""

    def pre_parse_json(self, data: dict[str, Any]) -> dict[str, Any]:
        """Prepare raw arguments, but leave every number to the strict validation.

        Args:
            data: Raw arguments supplied to the registered tool.

        Returns:
            Prepared arguments with the supplied numeric inputs restored.
        """
        parsed = super().pre_parse_json(data)
        for name in _MANUAL_ORDER_NUMERIC_FIELDS:
            if name in data:
                parsed[name] = data[name]
        return parsed


def install_argument_reading(server: MCPServer) -> None:
    """Install the reading above on every tool that is registered so far.

    Args:
        server: MCP server after the registration of all its tools.

    Raises:
        RuntimeError: When the manual-order tool isn't registered yet.
    """
    if server._tool_manager.get_tool(_MANUAL_ORDER_TOOL) is None:
        raise RuntimeError(f"Register {_MANUAL_ORDER_TOOL} before installing argument reading")
    for tool in server._tool_manager.list_tools():
        kind = ManualOrderMetadata if tool.name == _MANUAL_ORDER_TOOL else ToolMetadata
        metadata = tool.fn_metadata
        tool.fn_metadata = kind(
            arg_model=metadata.arg_model,
            output_schema=metadata.output_schema,
            output_model=metadata.output_model,
            wrap_output=metadata.wrap_output,
        )
