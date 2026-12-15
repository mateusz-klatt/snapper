"""Unit tests for the coverage view of pending live wallet orders."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.core.live_halt_risk import OrderExecution
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletTerminal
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
    claims = exit_claims(_evidence(filled), [_sent()], {})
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
    claims = exit_claims(_evidence("0.3"), [unsent], {})
    assert [claim.quantity for claim in claims] == [Decimal("0.6"), Decimal("0.3")]


@pytest.mark.parametrize(
    ("execution", "claimed"),
    [
        (None, True),
        (OrderExecution(Decimal("0.3"), None), True),
        (OrderExecution(Decimal("0.2"), Decimal("0.3")), True),
        (OrderExecution(Decimal("0.3"), Decimal("0.3")), False),
    ],
)
def test_reported_order_is_released_only_by_complete_durable_evidence(
    execution: OrderExecution | None, claimed: bool
) -> None:
    """Release a reported order's claim only with a fully accounted venue total.

    Given: A sent sale of 0.6 that Kraken reported ended after 0.3 executed.
    When: The coverage view is built with missing, total-less, short or complete evidence.
    Then: Only complete evidence removes its claim of the whole sent quantity.
    """
    terminal = WalletTerminal(datetime.now(UTC), Decimal("0.3"))
    reported = replace(_sent(), terminal=terminal)
    ended = {} if execution is None else {"sibling": execution}
    claims = exit_claims(WalletEvidence({"BTC": Decimal("0.7")}, {}), [reported], ended)
    assert [claim.quantity for claim in claims] == ([Decimal("0.6")] if claimed else [])
