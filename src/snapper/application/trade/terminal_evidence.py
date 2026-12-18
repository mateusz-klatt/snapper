"""Match durable order observations consistently during trader and executor recovery."""

from snapper.core.numeric import is_positive_finite
from snapper.data.order_locks import canonical_wallet
from snapper.data.repository_types import OrderRow
from snapper.data.repository_types import VenueEventRow


def scoped_order_events(
    order: OrderRow, events: list[VenueEventRow], shard: str, wallet: str
) -> list[VenueEventRow]:
    """Accept an omitted venue ID only within the dispatched order's exact scope.

    Args:
        order: Active order under recovery.
        events: Lifecycle observations for the client order.
        shard: Full dispatched shard key.
        wallet: Full wallet identity.

    Returns:
        Observations without a conflicting order or owner.
    """
    venue_id = order["exchange_order_id"]
    target_wallet = canonical_wallet(wallet)
    return [
        event
        for event in events
        if event["client_order_id"] == order["client_order_id"]
        and event["shard_key"] == shard
        and canonical_wallet(event.get("wallet_public_id") or "") == target_wallet
        and (
            not venue_id or not event["exchange_order_id"] or event["exchange_order_id"] == venue_id
        )
    ]


def highest_terminal(events: list[VenueEventRow]) -> VenueEventRow | None:
    """Choose the strongest confirmed terminal, preserving an unquantified confirmation.

    Args:
        events: Observations already scoped to a single order.

    Returns:
        The terminal reporting the highest positive cumulative, or None without a terminal.
    """
    return max(
        (
            event
            for event in events
            if event["event_type"] in ("order_terminal", "order_terminal_quantity")
        ),
        key=lambda event: amount if is_positive_finite(amount := event["cum_fill_size"]) else 0.0,
        default=None,
    )
