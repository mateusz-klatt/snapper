"""Keep manual-order arguments independent of how the MCP SDK reads text."""

from typing import Any

from mcp.server import MCPServer
from mcp.server.mcpserver.utilities.func_metadata import FuncMetadata

_MANUAL_ORDER_NUMERIC_FIELDS = ("quantity", "price", "stop_price", "leverage")
_MANUAL_ORDER_OPTIONAL_IDS = ("wallet_public_id", "operator_public_id", "ai_review_public_id")


class ManualOrderMetadata(FuncMetadata):
    """Read numbers strictly, and the text ``null`` in an optional ID as no ID."""

    def pre_parse_json(self, data: dict[str, Any]) -> dict[str, Any]:
        """Prepare raw arguments for the strict validation that follows.

        AI clients write the text ``null`` for an optional ID they leave out.
        SDK 2.3 turned it into a real null, SDK 2.4 passes the text on, and
        then it would be looked up as the ID of a wallet, an operator or a
        review. Numbers stay exactly as they were sent.

        Args:
            data: Raw arguments supplied to the registered tool.

        Returns:
            SDK-preparsed arguments with the supplied numeric inputs restored
            and every optional ID sent as the text ``null`` set to ``None``.
        """
        parsed = super().pre_parse_json(data)
        for name in _MANUAL_ORDER_NUMERIC_FIELDS:
            if name in data:
                parsed[name] = data[name]
        for name in _MANUAL_ORDER_OPTIONAL_IDS:
            value = parsed.get(name)
            if isinstance(value, str) and value.strip() == "null":
                parsed[name] = None
        return parsed


def preserve_manual_order_numeric_inputs(server: MCPServer) -> None:
    """Install raw numeric handling on only the already-registered manual tool.

    Args:
        server: MCP server after submit_manual_order registration.

    Raises:
        RuntimeError: When registration ordering omitted the manual-order tool.
    """
    tool = server._tool_manager.get_tool("submit_manual_order")
    if tool is None:
        raise RuntimeError("Register submit_manual_order before preserving its numeric inputs")
    metadata = tool.fn_metadata
    tool.fn_metadata = ManualOrderMetadata(
        arg_model=metadata.arg_model,
        output_schema=metadata.output_schema,
        output_model=metadata.output_model,
        wrap_output=metadata.wrap_output,
    )
