"""Compare Kraken's raw cut balances with the ordinary account reading that backs it."""

import json
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from decimal import InvalidOperation
from math import isfinite

from snapper.application.portfolio.margin_cash_replay import CashBalance


@dataclass(frozen=True, slots=True)
class _ObservedTotal:
    """Keep exact acct amounts separate from legacy values stored at float precision."""

    amount: Decimal
    exact: bool


class _OrdinaryHoldConflictError(ValueError):
    """The ordinary observation contradicts the capture's zero working-order holds."""


def _read_observed_amount(row: dict[str, object], field: str) -> _ObservedTotal:
    """Read a nonnegative amount with consistent exact and legacy representations."""
    total = row.get(field)
    if type(total) is not int and not isinstance(total, Decimal):
        raise ValueError("Invalid ordinary account balance")
    projected = Decimal(total)
    if not projected.is_finite() or projected < 0 or not isfinite(float(projected)):
        raise ValueError("Invalid ordinary account balance")
    exact = row.get(f"{field}_decimal")
    if exact is None:
        return _ObservedTotal(projected, False)
    if not isinstance(exact, str):
        raise ValueError("Invalid exact ordinary account balance")
    amount = Decimal(exact)
    if not amount.is_finite() or amount < 0 or float(amount) != float(projected):
        raise ValueError("Contradictory ordinary account balances")
    return _ObservedTotal(amount, True)


def _read_observed_total(row: dict[str, object]) -> _ObservedTotal:
    """Require zero used funds and all the observed balance to be available."""
    total = _read_observed_amount(row, "total")
    free = _read_observed_amount(row, "free")
    used = _read_observed_amount(row, "used")
    same = (
        free.amount == total.amount
        if free.exact and total.exact
        else float(free.amount) == float(total.amount)
    )
    if used.amount != 0 or not same:
        raise _OrdinaryHoldConflictError("Ordinary account funds contradict the zero-hold cash cut")
    return total


def _read_observed_inventory(payload: str) -> dict[str, _ObservedTotal]:
    """Read unique normalized currencies without silently accepting malformed rows."""
    rows = json.loads(payload, parse_float=Decimal)
    if not isinstance(rows, list) or not rows:
        raise ValueError("Missing ordinary account inventory")
    balances: dict[str, _ObservedTotal] = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid ordinary account balance row")
        currency = row.get("currency")
        if not isinstance(currency, str) or not currency or currency in balances:
            raise ValueError("Missing or duplicate ordinary account currency")
        balances[currency] = _read_observed_total(row)
    return balances


def _raw_inventory(
    balances: Sequence[CashBalance], currency_codes: Mapping[str, str]
) -> dict[str, Decimal] | None:
    """Use the account reader's currency codes without combining ambiguous nonzero streams."""
    inventory: dict[str, Decimal] = {}
    for balance in balances:
        total = Decimal(balance.total_text)
        if total == 0:
            continue
        currency = currency_codes.get(balance.asset.asset)
        if not currency or currency in inventory:
            return None
        inventory[currency] = total
    return inventory


def check_margin_cash_account_agreement(
    native_balances: Sequence[CashBalance],
    observed_balances_json: str,
    currency_codes: Mapping[str, str],
) -> str | None:
    """Check that the quiet-band reads agree at the precision of the ordinary observation.

    Args:
        native_balances: Validated exact amounts from Kraken BalanceEx.
        observed_balances_json: Balances originally written by Snapper's ordinary account reader.
        currency_codes: Native codes mapped by the same Kraken client used for that reading.

    Returns:
        A stable refusal code on ambiguity or disagreement, or None when both reads agree.
    """
    try:
        ordinary = _read_observed_inventory(observed_balances_json)
        native = _raw_inventory(native_balances, currency_codes)
    except _OrdinaryHoldConflictError:
        return "cash_account_holds_disagree"
    except (ValueError, InvalidOperation):
        return "cash_account_balance_not_comparable"
    if native is None:
        return "cash_account_currency_mapping_unproven"
    for currency in ordinary.keys() | native.keys():
        expected = ordinary.get(currency, _ObservedTotal(Decimal(0), True))
        actual = native.get(currency, Decimal(0))
        equal = (
            actual == expected.amount if expected.exact else float(actual) == float(expected.amount)
        )
        if not equal:
            return "cash_account_native_totals_disagree"
    return None
