"""Tests for the shared venue-metadata asset_type classification."""

import operator

import pytest

from snapper.application.updaters.symbols.asset_classification import FIAT_CURRENCY_CODES
from snapper.application.updaters.symbols.asset_classification import AssetTypeAuthority
from snapper.application.updaters.symbols.asset_classification import _is_fiat_currency
from snapper.application.updaters.symbols.asset_classification import classify_currency_pair
from snapper.application.updaters.symbols.asset_classification import venue_declared
from snapper.application.updaters.symbols.asset_classification import venue_derived
from snapper.core.types import AssetTypeEnum


def test_venue_declared_carries_declared_authority() -> None:
    """Verify an outright venue statement is ranked DECLARED.

    Given: An asset type read from an explicit venue field,
    When: venue_declared wraps it,
    Then: The classification carries DECLARED authority, the only rank
        allowed to relabel an existing symbol row.
    """
    classification = venue_declared(AssetTypeEnum.EQUITY)
    assert classification.asset_type is AssetTypeEnum.EQUITY
    assert classification.authority is AssetTypeAuthority.DECLARED


def test_venue_derived_carries_derived_authority() -> None:
    """Verify an inferred venue signal is ranked DERIVED.

    Given: An asset type inferred from a venue namespace rather than a field,
    When: venue_derived wraps it,
    Then: The classification carries DERIVED authority and so may create a
        row but never relabel one.
    """
    classification = venue_derived(AssetTypeEnum.INDEX)
    assert classification.asset_type is AssetTypeEnum.INDEX
    assert classification.authority is AssetTypeAuthority.DERIVED


def test_authority_members_are_not_ordered() -> None:
    """Verify the authority type does not pretend to be a rank.

    Given: The AssetTypeAuthority members,
    When: They are compared with an ordering operator,
    Then: TypeError is raised, because the codebase enforces exactly one
        predicate — "is this DECLARED" — and never a rank comparison. A
        member that supported ``<`` would invite arbitration rules the
        implementation does not have.
    """
    with pytest.raises(TypeError):
        operator.lt(AssetTypeAuthority.DERIVED, AssetTypeAuthority.DECLARED)


def test_bolivian_boliviano_is_not_on_the_fiat_allow_list() -> None:
    """Verify BOB stays off the allow-list because the symbol is contested.

    Given: The shared fiat allow-list,
    When: BOB is looked up,
    Then: It is absent. Polygon's ``C:BOBUSD`` is the Bolivian boliviano
        while Kraken's ``BOB-USD`` is a token of the same name, so admitting
        BOB would make the Kraken updater assert that a token is a national
        currency instead of leaving the collision visible.
    """
    assert "BOB" not in FIAT_CURRENCY_CODES


@pytest.mark.parametrize(
    "code,expected",
    [
        ("EUR", True),
        ("eur", True),
        ("PLN", True),
        ("BTC", False),
        ("USDT", False),
    ],
)
def test_is_fiat_currency(code: str, expected: bool) -> None:
    """Verify the national-currency allow-list membership test.

    Given: Normalized currency codes in mixed case,
    When: _is_fiat_currency is called,
    Then: Only allow-listed national currencies report True.
    """
    assert _is_fiat_currency(code) is expected


def test_classify_currency_pair_labels_a_fiat_pair_forex() -> None:
    """Verify a fiat pair is forex at fallback authority.

    Given: EUR-USD, the pair three updaters contend for,
    When: classify_currency_pair is called,
    Then: The pair is forex at FALLBACK authority. This is the exact case the
        shipped Kraken updater labelled crypto, which put it in a permanent
        fight with the Polygon and Walutomat updaters over one SCD2 row.
        FALLBACK is deliberate: the label is deterministic, so it never
        churns, but it is never allowed to overwrite a declared one.
    """
    classification = classify_currency_pair("EUR", "USD")
    assert classification.asset_type is AssetTypeEnum.FOREX
    assert classification.authority is AssetTypeAuthority.FALLBACK


def test_classify_currency_pair_keeps_a_fiat_quoted_crypto_pair_crypto() -> None:
    """Verify a fiat-quoted crypto pair is not swept into forex.

    Given: BTC-USD, whose quote leg alone is a national currency,
    When: classify_currency_pair is called,
    Then: The pair is crypto, because forex requires BOTH legs to be
        national currencies.
    """
    classification = classify_currency_pair("BTC", "USD")
    assert classification.asset_type is AssetTypeEnum.CRYPTO
    assert classification.authority is AssetTypeAuthority.FALLBACK


def test_classify_currency_pair_keeps_a_crypto_quoted_fiat_pair_crypto() -> None:
    """Verify a crypto-quoted fiat pair is not swept into forex either.

    Given: EUR-USDT, whose base leg alone is a national currency,
    When: classify_currency_pair is called,
    Then: The pair is crypto. Together with the fiat-quoted case this pins
        both short-circuit arms of the "both legs" conjunction.
    """
    classification = classify_currency_pair("EUR", "USDT")
    assert classification.asset_type is AssetTypeEnum.CRYPTO
    assert classification.authority is AssetTypeAuthority.FALLBACK


def test_classify_currency_pair_labels_unknown_assets_crypto() -> None:
    """Verify a pair of unknown assets classifies as crypto, stably.

    Given: A pair of assets on neither leg of the currency allow-list,
    When: classify_currency_pair is called,
    Then: The pair is crypto at FALLBACK authority.
    """
    classification = classify_currency_pair("SOL", "USDT")
    assert classification.asset_type is AssetTypeEnum.CRYPTO
    assert classification.authority is AssetTypeAuthority.FALLBACK


def test_classify_currency_pair_labels_a_kraken_token_named_like_a_currency_crypto() -> None:
    """Verify BOB-USD on Kraken classifies as crypto, not forex.

    Given: Kraken's BOB-USD, a token whose ticker collides with the Bolivian
        boliviano that Polygon quotes under the same native symbol,
    When: classify_currency_pair is called,
    Then: The pair is crypto, because BOB is off the allow-list. Polygon
        declares ``fx`` for the same row and wins it, so the row converges
        while the disagreement stays legible in the suppression warning.
    """
    classification = classify_currency_pair("BOB", "USD")
    assert classification.asset_type is AssetTypeEnum.CRYPTO
    assert classification.authority is AssetTypeAuthority.FALLBACK
