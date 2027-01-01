"""Canonical codes for assets in Kraken Spot listings and postings."""

from typing import Final

_KRAKEN_LEGACY_BASE_ALIASES: Final[dict[str, str]] = {
    "XBT": "BTC",
    "XXBT": "BTC",
    "XDG": "DOGE",
    "XXDG": "DOGE",
    "XETH": "ETH",
    "XXRP": "XRP",
    "XLTC": "LTC",
    "XXLM": "XLM",
    "XETC": "ETC",
    "XREP": "REP",
    "XMLN": "MLN",
    "XZEC": "ZEC",
    "XXMR": "XMR",
}


def normalize_kraken_spot_asset(code: str) -> str:
    """Normalize a Kraken Spot asset identifier into its canonical uppercase ticker.

    Args:
        code: Venue or canonical asset identifier.

    Returns:
        Canonical uppercase ticker with Kraken legacy prefixes resolved.
    """
    cleaned = code.strip().upper()
    return _KRAKEN_LEGACY_BASE_ALIASES.get(cleaned, cleaned)
