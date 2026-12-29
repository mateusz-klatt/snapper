"""Verify raw Kraken balances against their matching ordinary account observation."""

import pytest

from snapper.application.portfolio.margin_cash_account_agreement import (
    check_margin_cash_account_agreement,
)
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance

_EUR = CashAsset("spot", "currency", "ZEUR")
_BTC = CashAsset("spot", "currency", "XXBT")
_CURRENCY_CODES = {"ZEUR": "EUR", "XXBT": "BTC"}
_NOT_COMPARABLE = "cash_account_balance_not_comparable"
_MAPPING_UNPROVEN = "cash_account_currency_mapping_unproven"
_TOTALS_DISAGREE = "cash_account_native_totals_disagree"


@pytest.mark.parametrize(
    ("projection", "reason"),
    (
        (',"total_decimal":"0.123456789012345678"', None),
        (',"total_decimal":"0.123456789012345679"', _TOTALS_DISAGREE),
        (',"total_decimal":null', None),
        ("", None),
    ),
)
def test_exact_amount_retains_digits_beyond_the_legacy_float_projection(
    projection: str, reason: str | None
) -> None:
    """Use recorded exact precision where the ordinary reader provides it.

    Given: Two decimal values that round to the same stored float on the ordinary reader.
    When: The exact Kraken total is compared with matching, different or legacy evidence.
    Then: The exact observation notices the difference and the legacy value round-trips.
    """
    native = (CashBalance(_BTC, "0.123456789012345678"),)
    observed = f'[{{"currency":"BTC","total":0.12345678901234568{projection}}}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == reason


def test_sparse_zero_streams_do_not_require_mapping_or_a_matching_row() -> None:
    """Accept zero balances omitted by either ordinary or native inventory.

    Given: A funded euro balance and sparse, unmatched zero balances in each source.
    When: The agreement check compares the nonzero normalized inventory.
    Then: The known euro total matches, and the empty streams add no ambiguity.
    """
    native = (
        CashBalance(_EUR, "60.0000"),
        CashBalance(_BTC, "0.00000000"),
        CashBalance(CashAsset("spot", "currency", "ZUSD"), "0.0000"),
    )
    observed = '[{"currency":"USDC","total":0},{"currency":"EUR","total":60}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) is None


@pytest.mark.parametrize("mapping", [{"ZEUR": "EUR"}, {"ZEUR": "EUR", "XXBT": "EUR"}])
def test_nonzero_raw_streams_require_distinct_normalized_currency_codes(
    mapping: dict[str, str],
) -> None:
    """Refuse to guess how two nonzero native streams should map to observed currencies.

    Given: Two funded raw assets and an ordinary inventory with their sum in one currency.
    When: A mapping is missing or maps both raw asset codes to the same currency.
    Then: No agreement is accepted from a guessed aggregate.
    """
    native = (CashBalance(_EUR, "10.00"), CashBalance(_BTC, "1.00000000"))
    observed = '[{"currency":"EUR","total":11}]'
    assert check_margin_cash_account_agreement(native, observed, mapping) == _MAPPING_UNPROVEN


@pytest.mark.parametrize(
    "observed",
    (
        '{"currency":"EUR","total":60}',
        "[]",
        "[null]",
        '[{"total":60}]',
        '[{"currency":17,"total":60}]',
        '[{"currency":"","total":60}]',
        '[{"currency":"EUR","total":60},{"currency":"EUR","total":60}]',
        '[{"currency":"EUR"}]',
        '[{"currency":"EUR","total":"60"}]',
        '[{"currency":"EUR","total":true}]',
        '[{"currency":"EUR","total":-1}]',
        '[{"currency":"EUR","total":1e999}]',
        '[{"currency":"EUR","total":NaN}]',
        '[{"currency":"EUR","total":60,"total_decimal":60}]',
        '[{"currency":"EUR","total":60,"total_decimal":"bad decimal"}]',
        '[{"currency":"EUR","total":60,"total_decimal":"NaN"}]',
        '[{"currency":"EUR","total":0,"total_decimal":"-1"}]',
        '[{"currency":"EUR","total":60,"total_decimal":"54.83"}]',
        '[{"currency":"EUR","total":60',
    ),
)
def test_malformed_or_contradictory_normalized_inventory_is_unusable(observed: str) -> None:
    """Distinguish a malformed ordinary account reading from real balance disagreement.

    Given: A valid native balance and an ordinary observation with invalid stored evidence.
    When: The comparison parses the normalized amounts and currency identities.
    Then: It refuses the unreadable inventory without issuing an agreement verdict.
    """
    native = (CashBalance(_EUR, "60.0000"),)
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == _NOT_COMPARABLE


@pytest.mark.parametrize(
    ("native", "observed"),
    (
        ((CashBalance(_EUR, "60.0000"),), '[{"currency":"EUR","total":54.83}]'),
        ((CashBalance(_EUR, "60.0000"),), '[{"currency":"BTC","total":0}]'),
        ((CashBalance(_EUR, "0"),), '[{"currency":"BTC","total":0.0001}]'),
    ),
)
def test_nonzero_amount_differences_in_either_inventory_stop_agreement(
    native: tuple[CashBalance, ...], observed: str
) -> None:
    """Reject a real total difference, including a funded stream absent from its counterpart.

    Given: Valid native and ordinary readings whose nonzero amounts disagree.
    When: The comparison considers currencies from both inventories.
    Then: The result identifies actual balance disagreement.
    """
    assert (
        check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == _TOTALS_DISAGREE
    )


def test_invalid_native_decimal_is_refused() -> None:
    """Refuse a broken native amount before comparing it with an otherwise valid observation.

    Given: An ordinary euro balance and a corrupted raw amount passed to the boundary.
    When: The helper reads the native amount.
    Then: It refuses the inventory without issuing an agreement verdict.
    """
    native = (CashBalance(_EUR, "bad decimal"),)
    observed = '[{"currency":"EUR","total":60}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == _NOT_COMPARABLE
