"""An open order of unknown size in the wallet evidence."""

import json
from decimal import Decimal

import pytest

from snapper.core.json_types import JsonValue
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletUnreadableOrder
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import exit_claims
from snapper.core.live_wallet_risk import uncovered_quantity

_HALF = Decimal("0.5")
_SPOT = WalletOrderTerms("BTC-EUR", "sell", "market", _HALF, None, None)
_MARGIN = WalletOrderTerms("BTC-EUR", "sell", "market", _HALF, None, 2, True)
_DOLLAR = WalletOrderTerms("USD-EUR", "sell", "market", _HALF, None, None)


def _evidence(*unreadable: WalletUnreadableOrder) -> WalletEvidence:
    """Hold one BTC, one dollar and a long BTC position beside a readable ETH sale."""
    sale = WalletOrderTerms("ETH-EUR", "sell", "limit", _HALF, Decimal(100), None)
    return WalletEvidence(
        {"BTC": Decimal(1), "USD": Decimal(1), "ETH": Decimal(1)},
        {"BTC-EUR": WalletMarginSize(long=Decimal(1))},
        (WalletVenueOrder(None, sale, Decimal(0), "SALE"),),
        unreadable_orders=unreadable,
    )


@pytest.mark.parametrize(
    ("instrument", "exit_order", "is_covered"),
    [
        ("BTC-USD", _SPOT, False),
        ("ETH-BTC", _SPOT, False),
        ("ETH-EUR", _SPOT, True),
        (None, _SPOT, False),
        ("BTC-EUR", _MARGIN, False),
        ("BTC-USD", _MARGIN, True),
        (None, _MARGIN, False),
        ("ETH-USD", _DOLLAR, False),
        ("ETH-BTC", _DOLLAR, True),
    ],
)
def test_exit_waits_only_for_an_order_that_can_claim_its_holding(
    instrument: str | None, exit_order: WalletOrderTerms, is_covered: bool
) -> None:
    """An order uses the two currencies or the margin position of its own pair.

    Given: A wallet that covers the exit twice, and an order of unknown size on some pair.
    When: The exit is held against all other claims.
    Then: It is covered in full, or not at all if that order can take from the same holding.
    """
    evidence = _evidence(WalletUnreadableOrder("HAND", "attached order", instrument))
    claims = exit_claims(evidence, [])
    assert uncovered_quantity(evidence, exit_order, claims) == (0 if is_covered else _HALF)


def test_snapshot_keeps_the_names_of_unreadable_orders() -> None:
    """The stored snapshot decides about later orders, so nothing may get lost in it.

    Given: Evidence with a readable order and two unreadable ones, one on an unknown pair.
    When: It goes through its stored form and back.
    Then: It is the same evidence. In the list of all orders each unreadable one is a null, which
        a build from before this change refuses to read.
    """
    evidence = _evidence(
        WalletUnreadableOrder("HAND", "attached order", "ETH-EUR"),
        WalletUnreadableOrder("OTHER", "unknown pair"),
    )
    document = json.loads(json.dumps(evidence.document()))
    assert document["orders"][1:] == [None, None]
    assert WalletEvidence.from_document(document) == evidence


def test_snapshot_from_before_this_change_is_read() -> None:
    """The first start after the update finds snapshots without the new list.

    Given: A stored snapshot that names no unreadable orders.
    When: It is read.
    Then: Its orders are all there is.
    """
    document = _evidence().document()
    del document["unreadable_orders"]
    assert WalletEvidence.from_document(document) == _evidence()


@pytest.mark.parametrize("names", [[], ["one", "two"], "one", None])
def test_snapshot_must_name_each_unreadable_order(names: JsonValue) -> None:
    """Without its name nobody can find the order that blocks the wallet.

    Given: A snapshot with one unreadable order and a list with none, too many or no names.
    When: It is read.
    Then: It is refused, and the wallet counts as unread.
    """
    document = _evidence(WalletUnreadableOrder("HAND", "attached order")).document()
    with pytest.raises(ValueError, match="^Wallet snapshot "):
        WalletEvidence.from_document(document | {"unreadable_orders": names})
