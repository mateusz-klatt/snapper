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
from snapper.core.live_wallet_risk import ended_evidence
from snapper.core.live_wallet_risk import exit_claims
from snapper.core.live_wallet_risk import pending_quantities
from snapper.core.live_wallet_risk import uncovered_quantity

_SELL = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal("0.6"), Decimal(100), None)


def _evidence(filled: str) -> WalletEvidence:
    """Hold 0.7 BTC with the sibling listed open at an executed quantity."""
    listed = WalletVenueOrder("sibling", _SELL, Decimal(filled), "O1")
    return WalletEvidence({"BTC": Decimal("0.7")}, {}, (listed,))


def _sent() -> WalletReservation:
    """Return the sibling's reservation after its send claim."""
    send = WalletSend("account", Decimal("0.6"), datetime.now(UTC))
    return WalletReservation("sibling", _SELL, Decimal(60), send=send)


@pytest.mark.parametrize("filled", ["0", "0.3", "0.6"])
def test_listed_executions_leave_the_full_claim(filled: str) -> None:
    """Keep the full send quantity when Kraken lists any executed quantity.

    Given: A sent sale with an open order listing that shows its executed quantity.
    When: The coverage view is built.
    Then: The reservation claims the full sent quantity.
    """
    claims = exit_claims(_evidence(filled), [_sent()])
    assert claims == [_SELL]


def test_working_post_only_order_counts_once() -> None:
    """Reconcile a working maker order using the terms Kraken reports.

    Given: A sent post-only order and a working report without order flags.
    When: Wallet exposure and exit claims are computed.
    Then: The whole sent quantity counts once, and dispatch still requires post-only.
    """
    terms = replace(_SELL, post_only=True)
    reserved = replace(_sent(), terms=terms)
    evidence = _evidence("0.3")

    assert pending_quantities(evidence, [reserved]) == [(terms, reserved)]
    assert exit_claims(evidence, [reserved]) == [terms]
    assert not terms.covers(_SELL)


def test_unsent_reservation_claims_in_full() -> None:
    """Ignore a listing that the reservation does not own.

    Given: A reservation without a send claim and a listed order with its id.
    When: The coverage view is built.
    Then: The reservation claims its whole quantity, beside the listed remainder.
    """
    unsent = WalletReservation("sibling", _SELL, Decimal(60))
    claims = exit_claims(_evidence("0.3"), [unsent])
    assert claims == [_SELL, replace(_SELL, quantity=Decimal("0.3"))]


_REPORTED_AT = datetime(2026, 1, 5, 12, tzinfo=UTC)


@pytest.mark.parametrize("filled", ["0", "0.3", "0.6"])
@pytest.mark.parametrize("settled", [False, True])
def test_open_reservation_claims_full_quantity_after_terminal_report(
    filled: str, settled: bool
) -> None:
    """Preserve the full claim until the reservation closes.

    Given: A sent reservation with a terminal report that may have settled.
    When: The coverage view is built while the reservation is open.
    Then: The whole sent quantity still claims.
    """
    terminal = WalletTerminal(_REPORTED_AT, Decimal(filled))
    reported = replace(_sent(), terminal=terminal, settled=settled)
    claims = exit_claims(WalletEvidence({"BTC": Decimal("0.7")}, {}), [reported])
    assert claims == [_SELL]


_STEP = Decimal("0.00000001")


@pytest.mark.parametrize(
    ("filled", "executed", "cumulative", "step", "verdict"),
    [
        ("0.3", "0.3", "0.30000000000000004", _STEP, "accounted"),
        ("0.3", "0.3", "0.30000000000000004", None, "disagrees"),
        ("0", "0", "5.551115123125783e-17", _STEP, "accounted"),
        ("0", "0", "5.551115123125783e-17", None, "disagrees"),
        ("0.3", "0.3", "0.30000001", _STEP, "disagrees"),
        ("0.3", "0.2", "0.3", _STEP, "missing"),
        ("0.3", "NaN", "0.3", _STEP, "disagrees"),
        ("0.3", "0.3", "Infinity", _STEP, "disagrees"),
        ("NaN", "0.3", "0.3", _STEP, "disagrees"),
        ("0.3", "0.3", "1e100", _STEP, "disagrees"),
    ],
)
def test_durable_totals_are_compared_on_the_lot_step(
    filled: str, executed: str, cumulative: str, step: Decimal | None, verdict: str
) -> None:
    """Apply the instrument step to finite quantities and withhold contradictory evidence.

    Given: Terminal and durable execution totals, with or without a known lot step.
    When: The settlement check compares those totals.
    Then: The lot step absorbs float noise and invalid amounts read as contradictory.
    """
    terminal = WalletTerminal(_REPORTED_AT, Decimal(filled))
    execution = OrderExecution(Decimal(executed), Decimal(cumulative), step=step)
    assert ended_evidence(terminal, execution) == verdict


@pytest.mark.parametrize("price", [Decimal(100), None], ids=["known-cost", "unknown-cost"])
def test_cash_buy_claims_quote_even_if_it_opens_exposure(price: Decimal | None) -> None:
    """Count a pending BTC buy against the USD used to buy EUR.

    Given: A wallet with USD and a pending BTC-USD buy with known or unknown cost.
    When: The exit proof checks a new EUR-USD buy against the quote balance.
    Then: The sibling is not a reduction, but its quote claim reduces coverage.
    """
    evidence = WalletEvidence({"USD": Decimal(30)}, {})
    sibling = WalletOrderTerms(
        "BTC-USD", "buy", "market" if price is None else "limit", Decimal("0.2"), price, None
    )
    candidate = WalletOrderTerms("EUR-USD", "buy", "limit", Decimal(20), Decimal(1), None)

    assert sibling.reduces is None
    assert uncovered_quantity(evidence, candidate, []) == 0
    assert uncovered_quantity(evidence, candidate, [sibling]) == (20 if price is None else 10)
