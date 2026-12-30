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
_HOLDS_DISAGREE = "cash_account_holds_disagree"


def _observed_row(
    currency: str, total: str, *, free: str | None = None, used: str = "0", exact: str = ""
) -> str:
    """Keep numeric JSON spellings while defaulting to an ordinary zero-hold balance."""
    available = total if free is None else free
    return f'{{"currency":"{currency}","total":{total},"free":{available},"used":{used}{exact}}}'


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
    observed = f'[{_observed_row("BTC", "0.12345678901234568", exact=projection)}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == reason


@pytest.mark.parametrize(
    ("free", "used"),
    [("7", "3"), ("9", "0"), ("10", "3")],
    ids=("funds-in-use", "free-below-total", "inconsistent-held-and-free"),
)
def test_observed_used_or_unavailable_funds_contradict_zero_raw_holds(free: str, used: str) -> None:
    """Reject ordinary held funds or a free amount that disagrees with the zero-hold cut.

    Given: The raw balance has a verified zero hold and the ordinary total agrees.
    When: The ordinary free or used amounts contradict the fully available balance.
    Then: The comparison reports hold disagreement.
    """
    native = (CashBalance(_EUR, "10"),)
    observed = f'[{_observed_row("EUR", "10", free=free, used=used)}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == _HOLDS_DISAGREE


@pytest.mark.parametrize(
    ("exact", "reason"),
    (
        (',"free_decimal":"0.123456789012345678","used_decimal":"0.0000"', None),
        (',"total_decimal":"0.123456789012345678","free_decimal":"0.123456789012345678"', None),
        (
            ',"total_decimal":"0.123456789012345678","free_decimal":"0.123456789012345679"',
            _HOLDS_DISAGREE,
        ),
        (',"used_decimal":"1e-1000"', _HOLDS_DISAGREE),
    ),
    ids=(
        "legacy-total-exact-free-and-used",
        "both-exact-agree",
        "both-exact-disagree",
        "exact-hold",
    ),
)
def test_hold_comparison_uses_exact_fields_when_available(exact: str, reason: str | None) -> None:
    """Compare available funds at the precision the ordinary venue reading retains.

    Given: Exact and legacy fields projecting to the same ordinary amounts.
    When: The comparison checks exact free-versus-total consistency and exact used funds.
    Then: Legacy compatibility is preserved and any proven small hold is refused.
    """
    native = (CashBalance(_BTC, "0.123456789012345678"),)
    observed = f'[{_observed_row("BTC", "0.12345678901234568", exact=exact)}]'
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
    observed = f'[{_observed_row("USDC", "0")},{_observed_row("EUR", "60")}]'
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
    observed = f'[{_observed_row("EUR", "11")}]'
    assert check_margin_cash_account_agreement(native, observed, mapping) == _MAPPING_UNPROVEN


@pytest.mark.parametrize(
    "observed",
    (
        pytest.param(_observed_row("EUR", "60"), id="object-root"),
        pytest.param("[]", id="empty-inventory"),
        pytest.param("[null]", id="null-row"),
        pytest.param('[{"total":60,"free":60,"used":0}]', id="missing-currency"),
        pytest.param('[{"currency":17,"total":60,"free":60,"used":0}]', id="numeric-currency"),
        pytest.param(f'[{_observed_row("", "60")}]', id="empty-currency"),
        pytest.param(
            f'[{_observed_row("EUR", "60")},{_observed_row("EUR", "60")}]',
            id="duplicate-currency",
        ),
        pytest.param('[{"currency":"EUR","free":60,"used":0}]', id="missing-total"),
        pytest.param('[{"currency":"EUR","total":60,"used":0}]', id="missing-free"),
        pytest.param('[{"currency":"EUR","total":60,"free":60}]', id="missing-used"),
        pytest.param('[{"currency":"EUR","total":"60","free":60,"used":0}]', id="text-total"),
        pytest.param('[{"currency":"EUR","total":true,"free":60,"used":0}]', id="boolean-total"),
        pytest.param('[{"currency":"EUR","total":60,"free":"60","used":0}]', id="text-free"),
        pytest.param(f'[{_observed_row("EUR", "60", used="true")}]', id="boolean-used"),
        pytest.param(f'[{_observed_row("EUR", "-1")}]', id="negative-total"),
        pytest.param(f'[{_observed_row("EUR", "1e999")}]', id="projected-infinity"),
        pytest.param(f'[{_observed_row("EUR", "NaN")}]', id="projected-nan"),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"total_decimal":60}]',
            id="numeric-exact-total",
        ),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"total_decimal":"bad decimal"}]',
            id="malformed-exact-total",
        ),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"total_decimal":"NaN"}]',
            id="nonfinite-exact-total",
        ),
        pytest.param(
            '[{"currency":"EUR","total":0,"free":0,"used":0,"total_decimal":"-1"}]',
            id="negative-exact-total",
        ),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"total_decimal":"54.83"}]',
            id="inconsistent-exact-total",
        ),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"free_decimal":"59"}]',
            id="inconsistent-exact-free",
        ),
        pytest.param(
            '[{"currency":"EUR","total":60,"free":60,"used":0,"used_decimal":"1"}]',
            id="inconsistent-exact-used",
        ),
        pytest.param('[{"currency":"EUR","total":60', id="truncated-json"),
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
        ((CashBalance(_EUR, "60.0000"),), f'[{_observed_row("EUR", "54.83")}]'),
        ((CashBalance(_EUR, "60.0000"),), f'[{_observed_row("BTC", "0")}]'),
        ((CashBalance(_EUR, "0"),), f'[{_observed_row("BTC", "0.0001")}]'),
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
    observed = f'[{_observed_row("EUR", "60")}]'
    assert check_margin_cash_account_agreement(native, observed, _CURRENCY_CODES) == _NOT_COMPARABLE
