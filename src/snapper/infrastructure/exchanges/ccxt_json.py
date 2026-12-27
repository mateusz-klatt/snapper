"""Use CCXT's standard-library JSON behavior for Snapper's REST clients."""

import json


def _encode_json(data: object, params: object = None) -> str:
    """Encode using CCXT's standard-library fallback and method signature.

    Args:
        data: Value to encode as JSON.
        params: Compatibility argument accepted by CCXT's JSON method.

    Returns:
        Compact JSON text.
    """
    return json.dumps(data, separators=(",", ":"))


def with_stdlib_ccxt_json(options: dict[str, object]) -> dict[str, object]:
    """Apply the standard-library codec through CCXT's instance settings.

    CCXT selects orjson at import time if another installed package provides
    it. Set both methods on these clients so inbound and outbound REST data
    keep the same behavior as CCXT without orjson installed.

    Args:
        options: Existing options for the exchange client.

    Returns:
        Exchange options with the standard-library codec methods.
    """
    return {**options, "on_json_response": json.loads, "json": _encode_json}
