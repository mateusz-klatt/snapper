"""Decode the venue scope of completed live-halt inventories."""

import json
from dataclasses import dataclass
from typing import Final

from snapper.core.types import ExchangeEnum

LIVE_HALT_INVENTORY_VENUES: Final[frozenset[str]] = frozenset(
    {ExchangeEnum.KRAKEN.value, ExchangeEnum.KRAKEN_FUTURES.value, ExchangeEnum.WALUTOMAT.value}
)
"""Order venues where the live executor can attest to an inventory scan."""

LIVE_HALT_INVENTORY_SCOPE: Final[str] = "wallet_venue"
"""Marker emitted by guards that record completion per wallet and venue."""


@dataclass(frozen=True, slots=True)
class HaltInventoryReceipt:
    """Receipt identity and whether it uses the per-venue writer protocol."""

    wallet_public_id: str
    exchange: str | None
    venue_scoped: bool


def decode_halt_inventory_receipt(
    wallet_public_id: str | None, payload: str | None, *, episode_id: str
) -> HaltInventoryReceipt | None:
    """Return inventory evidence bound to the selected wallet and episode.

    A row with only the wallet in its detail field, or with a matching JSON
    wallet and no exchange field, is historical wallet-level evidence. A valid
    venue on a historical receipt binds it to that venue. The scope marker
    distinguishes receipts written by guards that record every venue separately.

    Args:
        wallet_public_id: Wallet recorded in the control log detail.
        payload: Optional legacy or venue-scoped JSON evidence.
        episode_id: Episode recorded in the control log, which legacy payloads may omit.

    Returns:
        A supported receipt when its scope agrees with the control row, otherwise None.
    """
    if not wallet_public_id:
        return None
    if payload is None:
        return HaltInventoryReceipt(wallet_public_id, None, False)
    try:
        document: object = json.loads(payload)
    except ValueError:
        return None
    if not isinstance(document, dict) or document.get("wallet_public_id") != wallet_public_id:
        return None
    if document.get("episode_id", episode_id) != episode_id:
        return None
    venue_scoped = "inventory_scope" in document
    if venue_scoped and document["inventory_scope"] != LIVE_HALT_INVENTORY_SCOPE:
        return None
    if "exchange" not in document:
        return None if venue_scoped else HaltInventoryReceipt(wallet_public_id, None, False)
    exchange: object = document["exchange"]
    if not isinstance(exchange, str) or exchange not in LIVE_HALT_INVENTORY_VENUES:
        return None
    return HaltInventoryReceipt(wallet_public_id, exchange, venue_scoped)
