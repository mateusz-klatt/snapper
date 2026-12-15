"""Unit tests for the coverage view of pending live wallet orders."""

from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import exit_claims

_SELL = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal("0.6"), Decimal(100), None)


def _evidence(filled: str) -> WalletEvidence:
    """Hold 0.7 BTC with the sibling listed open at an executed quantity."""
    listed = WalletVenueOrder("sibling", _SELL, Decimal(filled), "O1")
    return WalletEvidence({"BTC": Decimal("0.7")}, {}, (listed,))


def _sent() -> WalletReservation:
    """Return the sibling's reservation after its send claim."""
    send = WalletSend("account", Decimal("0.6"), datetime.now(UTC))
    return WalletReservation("sibling", _SELL, Decimal(60), send=send)


@pytest.mark.parametrize(("filled", "remaining"), [("0", "0.6"), ("0.3", "0.3"), ("0.6", None)])
def test_listed_executions_shrink_the_claim(filled: str, remaining: str | None) -> None:
    """Claim only what a sent reservation may still execute.

    Given: A sent sale of 0.6 that Kraken lists with 0, 0.3 or 0.6 executed.
    When: The coverage view is built.
    Then: It claims the remainder, and nothing once the order is fully executed.
    """
    claims = exit_claims(_evidence(filled), [_sent()])
    assert [claim.quantity for claim in claims] == (
        [] if remaining is None else [Decimal(remaining)]
    )


def test_unsent_reservation_claims_in_full() -> None:
    """Ignore a listing that the reservation does not own.

    Given: A reservation without a send claim and a listed order with its id.
    When: The coverage view is built.
    Then: The reservation claims its whole quantity, beside the listed remainder.
    """
    unsent = WalletReservation("sibling", _SELL, Decimal(60))
    claims = exit_claims(_evidence("0.3"), [unsent])
    assert [claim.quantity for claim in claims] == [Decimal("0.6"), Decimal("0.3")]
