"""Unit tests for the coverage view of pending live wallet orders."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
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
    claims = exit_claims(_evidence(filled), [_sent()], {}, None)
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
    claims = exit_claims(_evidence("0.3"), [unsent], {}, None)
    assert [claim.quantity for claim in claims] == [Decimal("0.6"), Decimal("0.3")]


def _execution(executed: str, cumulative: str | None) -> OrderExecution:
    """Build durable execution evidence from decimal strings."""
    return OrderExecution(Decimal(executed), None if cumulative is None else Decimal(cumulative))


_REPORTED_AT = datetime(2026, 1, 5, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    ("filled", "execution", "settled", "observed", "claim"),
    [
        ("0.3", None, True, 1, "0.3"),
        ("0.3", _execution("0.2", "0.3"), True, 1, "0.3"),
        ("0.3", _execution("0.4", "0.4"), True, 1, "0.3"),
        ("0.3", _execution("0.4", None), True, 1, "0.3"),
        ("0.3", _execution("0.3", "0.3"), False, 1, "0.3"),
        ("0.3", _execution("0.3", "0.3"), True, None, "0.3"),
        ("0.3", _execution("0.3", "0.3"), True, 0, "0.3"),
        ("0.3", _execution("0.3", "0.3"), True, 1, None),
        ("0.3", _execution("0.3", None), True, 1, None),
        ("0", None, False, None, None),
        ("0", _execution("0", "0"), False, None, None),
        ("0", _execution("0", "0.1"), False, 1, "0.6"),
        ("0", _execution("0.1", None), False, 1, "0.6"),
    ],
)
def test_reported_order_is_released_only_against_a_snapshot_that_includes_it(
    filled: str,
    execution: OrderExecution | None,
    settled: bool,
    observed: int | None,
    claim: str | None,
) -> None:
    """Release a reported order's claim only once the snapshot must include its executions.

    Given: A sent sale of 0.6 that Kraken reported ended after an executed
        quantity, with missing, short, disagreeing or complete durable events.
    When: The coverage view is built before or after settlement, on a snapshot
        of unknown time, of the report's time, or requested after it.
    Then: An order that executed nothing is released at once. One that
        executed is released only when its identified fills and stated total
        match Kraken's report, it is settled, and the snapshot was requested
        after the report. Until then, matching events limit its claim to
        the executed quantity. Without them it claims the sent quantity
        before settlement and the executed quantity after.
    """
    terminal = WalletTerminal(_REPORTED_AT, Decimal(filled))
    reported = replace(_sent(), terminal=terminal, settled=settled)
    ended = {} if execution is None else {"sibling": execution}
    at = None if observed is None else _REPORTED_AT + timedelta(seconds=observed)
    claims = exit_claims(WalletEvidence({"BTC": Decimal("0.7")}, {}), [reported], ended, at)
    assert [item.quantity for item in claims] == ([] if claim is None else [Decimal(claim)])


_STEP = Decimal("0.00000001")


@pytest.mark.parametrize(
    ("filled", "execution", "claim"),
    [
        ("0.3", OrderExecution(Decimal("0.3"), Decimal("0.30000000000000004"), step=_STEP), None),
        ("0.3", OrderExecution(Decimal("0.3"), Decimal("0.30000000000000004")), "0.3"),
        ("0", OrderExecution(Decimal(0), Decimal("5.551115123125783e-17"), step=_STEP), None),
        ("0", OrderExecution(Decimal(0), Decimal("5.551115123125783e-17")), "0.6"),
        ("0.3", OrderExecution(Decimal("0.3"), Decimal("0.30000001"), step=_STEP), "0.3"),
    ],
)
def test_float_totals_are_compared_on_the_lot_step(
    filled: str, execution: OrderExecution, claim: str | None
) -> None:
    """Compare a cumulative read from a float column on the instrument's quantity step.

    Given: A settled sale that Kraken reported with an exact executed
        quantity, and a durable cumulative that carries float noise or a
        real difference of one step.
    When: The coverage view is built on a later snapshot.
    Then: Noise below the step agrees with Kraken and releases the order.
        Without a known step, or with a whole step apart, it disagrees and
        the order keeps its claim.
    """
    terminal = WalletTerminal(_REPORTED_AT, Decimal(filled))
    reported = replace(_sent(), terminal=terminal, settled=bool(Decimal(filled)))
    at = _REPORTED_AT + timedelta(seconds=1)
    claims = exit_claims(
        WalletEvidence({"BTC": Decimal("0.7")}, {}), [reported], {"sibling": execution}, at
    )
    assert [item.quantity for item in claims] == ([] if claim is None else [Decimal(claim)])
