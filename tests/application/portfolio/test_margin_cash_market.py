"""Verify that the cash catalog uses only the executor's loaded Kraken metadata."""

from dataclasses import dataclass
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import ccxt
import pytest

from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_market import margin_cash_asset_catalog
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.symbols.mapper import SymbolMapperService


@dataclass
class _Loaded:
    """Public Kraken rows and the matching Snapper instrument aliases."""

    client: KrakenExchangeClient
    currencies: dict[str, dict[str, object]]
    markets: dict[str, dict[str, object]]
    mapper: SymbolMapperService


def _currency(name: str, decimals: int) -> dict[str, object]:
    """Describe only the raw fields Kraken supplies for a currency."""
    return {"aclass": "currency", "altname": name, "decimals": decimals, "display_decimals": 2}


def _pair(base: str, quote: str) -> dict[str, object]:
    """Keep the original Kraken IDs when preparing the public pair data."""
    return {
        "base": base,
        "quote": quote,
        "aclass_base": "currency",
        "aclass_quote": "currency",
        "pair_decimals": 2,
        "lot_decimals": 8,
        "status": "online",
    }


@pytest.fixture
def loaded(monkeypatch: pytest.MonkeyPatch) -> _Loaded:
    """Run the pinned CCXT converter on offline Assets and AssetPairs examples."""
    public = ccxt.kraken()
    monkeypatch.setattr(public, "fetch", MagicMock(side_effect=AssertionError("network call")))
    assets = {
        "ZEUR": _currency("EUR", 4),
        "XXBT": _currency("XBT", 10),
        "XETH": _currency("ETH", 10),
        "EURC": _currency("EURC", 6),
        "XBT.M": _currency("XBT.M", 10),
    }
    pairs = {"XXBTZEUR": _pair("XXBT", "ZEUR"), "XETHZEUR": _pair("XETH", "ZEUR")}
    with (
        patch.object(public, "publicGetAssets", return_value={"error": [], "result": assets}),
        patch.object(public, "publicGetAssetPairs", return_value={"error": [], "result": pairs}),
    ):
        public.load_markets()
    mapper = object.__new__(SymbolMapperService)
    mapper._populate_maps_from_aliases(
        [
            ("ETH-EUR", "kraken", "rest", "XETHZEUR"),
            ("ETH-EUR", "kraken", "ccxt", "ETH/EUR"),
            ("BTC-EUR", "kraken", "rest", "XXBTZEUR"),
            ("BTC-EUR", "kraken", "ccxt", "BTC/EUR"),
            ("FOREIGN", "other", "ccxt", "BTC/EUR"),
        ]
    )
    mapper.kraken_asset_classes = {"ETH-EUR": "currency", "BTC-EUR": "currency"}
    monkeypatch.setattr(SymbolMapperService, "get_instance", lambda: mapper)
    client = MagicMock(spec=KrakenExchangeClient)
    client.get_ccxt_client.return_value = public
    return _Loaded(client, public.currencies, public.markets, mapper)


def test_loaded_metadata_preserves_raw_ids_and_ledger_scales(loaded: _Loaded) -> None:
    """Keep the original Kraken codes, including assets held outside a traded pair.

    Given the executor's public CCXT cache after a cold start,
    When the cash writer takes its own copy of the metadata,
    Then both balances and instrument legs use Kraken's exact codes and decimals.
    """
    catalog = margin_cash_asset_catalog(loaded.client)
    assert catalog is not None
    currency_info = loaded.currencies["EUR"]["info"]
    pair_info = loaded.markets["BTC/EUR"]["info"]
    assert isinstance(currency_info, dict) and isinstance(pair_info, dict)
    currency_info.clear()
    pair_info.clear()
    assert list(catalog.native_assets) == ["EURC", "XBT.M", "XETH", "XXBT", "ZEUR"]
    assert list(catalog.native_pairs) == ["BTC-EUR", "ETH-EUR"]
    assert catalog.native_pairs["BTC-EUR"] == {
        "rest_id": "XXBTZEUR",
        "aclass_base": "currency",
        "base": "XXBT",
        "aclass_quote": "currency",
        "quote": "ZEUR",
    }
    assert catalog.native_assets["XXBT"] == {"aclass": "currency", "altname": "XBT", "decimals": 10}
    balances = read_cash_balances(
        {"ZEUR": {"balance": "1.0123"}, "EURC": {"balance": "0.001234"}}, catalog.native_assets
    )
    assert balances.reason is None
    assert (
        read_cash_balances({"ZEUR": {"balance": "1.01234"}}, catalog.native_assets).reason
        == "balance_scale_mismatch"
    )
    assert (
        read_cash_balances({"EUR": {"balance": "1"}}, catalog.native_assets).reason
        == "unknown_asset"
    )


def test_codes_match_the_connected_clients_balance_parser(loaded: _Loaded) -> None:
    """Derive codes from the normal account reader, including suffixed holdings.

    Given the pinned Kraken client with loaded market metadata,
    When the catalog and a synthetic BalanceEx response pass through that client,
    Then its own parser and the catalog give each raw asset the same balance key.
    """
    public = loaded.client.get_ccxt_client()
    expected = {"EURC": "EURC", "XBT.M": "BTC.M", "XETH": "ETH", "XXBT": "BTC", "ZEUR": "EUR"}
    with patch.object(public, "safe_currency_code", wraps=public.safe_currency_code) as normalize:
        catalog = margin_cash_asset_catalog(loaded.client)
    assert catalog is not None
    assert normalize.call_args_list == [call(asset) for asset in expected]
    assert catalog.normalized_currency_codes == expected
    rows = {
        raw: {"balance": str(index), "hold_trade": "0"}
        for index, raw in enumerate(expected, start=1)
    }
    with patch.object(public, "privatePostBalanceEx", return_value={"error": [], "result": rows}):
        balances = public.fetch_balance()
    assert balances["total"] == {
        catalog.normalized_currency_codes[raw]: float(row["balance"]) for raw, row in rows.items()
    }


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", "krakenfutures"),
        ("markets", None),
        ("currencies", []),
        ("currencies", {}),
        ("currencies_by_id", None),
        ("safe_currency_code", None),
    ],
)
def test_incomplete_or_foreign_cache_cannot_certify(
    loaded: _Loaded, field: str, value: object
) -> None:
    """Do not perform a lazy reload to repair a missing catalog.

    Given an uninitialized or foreign client,
    When the observer needs asset metadata,
    Then it receives no catalog.
    """
    setattr(loaded.client.get_ccxt_client(), field, value)
    assert margin_cash_asset_catalog(loaded.client) is None


def test_ccxt_fallback_cannot_fill_a_missing_raw_id(loaded: _Loaded) -> None:
    """Refuse even a plausible result on a reverse cache miss.

    Given a missing Kraken ID that the client's common currency list still recognizes,
    When the balance decoder could return a plausible symbol,
    Then the missing index entry prevents certification.
    """
    public = loaded.client.get_ccxt_client()
    del public.currencies_by_id["ZEUR"]
    assert public.safe_currency_code("ZEUR") == "EUR"
    assert margin_cash_asset_catalog(loaded.client) is None


@pytest.mark.parametrize("change", [{"id": "XXBT"}, {"code": "BTC"}])
def test_reverse_index_must_describe_the_same_asset(
    loaded: _Loaded, change: dict[str, str]
) -> None:
    """Refuse an alias index taken from a different catalog.

    Given disagreement between the forward and reverse currency indexes,
    When the cash catalog is requested,
    Then the colliding raw ID or balance code prevents a projection.
    """
    public = loaded.client.get_ccxt_client()
    public.currencies_by_id["XETH"] = {**public.currencies_by_id["XETH"], **change}
    assert margin_cash_asset_catalog(loaded.client) is None


@pytest.mark.parametrize("code", [None, "", "BTC", "OTHER"])
def test_disagreement_with_runtime_normalization_refuses_catalog(
    loaded: _Loaded, code: str | None
) -> None:
    """Never merge two raw holdings whose BalanceEx codes collide.

    Given a normalizer that drops or misnames ETH despite valid indexes,
    When the cash comparison requests the catalog,
    Then no alternative mapping is supplied.
    """
    public = loaded.client.get_ccxt_client()
    normalize = public.safe_currency_code
    with patch.object(
        public,
        "safe_currency_code",
        side_effect=lambda raw: code if raw == "XETH" else normalize(raw),
    ):
        assert margin_cash_asset_catalog(loaded.client) is None


@pytest.mark.parametrize(
    "change",
    [
        {"id": None},
        {"code": "OTHER"},
        {"info": None},
        {"info": {**_currency("ETH", 10), "aclass": "tokenized_asset"}},
        {"info": _currency("", 10)},
        {"info": _currency("ETH", True)},
        {"info": {**_currency("ETH", 10), "decimals": None}},
        {"info": _currency("ETH", 63)},
        {"info": _currency("ETH", -1)},
    ],
)
def test_unusable_currency_loses_its_pairs(loaded: _Loaded, change: dict[str, object]) -> None:
    """Require the original asset metadata for each pair.

    Given a malformed currency alongside a complete independent currency pair,
    When the catalog is prepared,
    Then the bad currency and the pair depending on it are unavailable.
    """
    loaded.currencies["ETH"].update(change)
    catalog = margin_cash_asset_catalog(loaded.client)
    assert catalog is not None
    assert "XETH" not in catalog.native_assets
    assert "XETH" not in catalog.normalized_currency_codes
    assert list(catalog.native_pairs) == ["BTC-EUR"]


@pytest.mark.parametrize(
    "change",
    [
        {"spot": False},
        {"type": "future"},
        {"contract": True},
        {"symbol": "ETH/EUR:BTNL"},
        {"id": "DIFFERENT"},
        {"base": "BCH"},
        {"info": {}},
        {"info": None},
        {"info": _pair("ETH", "EUR")},
        {"info": _pair("XETH", "XXBT")},
        {"info": _pair("XXBT", "ZEUR")},
        {"info": {**_pair("XETH", "ZEUR"), "aclass_base": "tokenized_asset"}},
        {"info": {**_pair("XETH", "ZEUR"), "aclass_quote": "unknown"}},
    ],
)
def test_pair_requires_agreement_between_both_public_lists(
    loaded: _Loaded, change: dict[str, object]
) -> None:
    """Discard unsupported products and disagreeing market metadata.

    Given a changed market with the original Snapper aliases,
    When the catalog is rebuilt,
    Then only the complete currency pair survives.
    """
    loaded.markets["ETH/EUR"].update(change)
    catalog = margin_cash_asset_catalog(loaded.client)
    assert catalog is not None
    assert list(catalog.native_pairs) == ["BTC-EUR"]


def test_duplicate_currency_id_cannot_be_chosen_by_iteration_order(loaded: _Loaded) -> None:
    """Do not pick either description of a duplicated raw code.

    Given two currencies claiming the same Kraken ID,
    When the observer builds its catalog,
    Then it refuses the ambiguous source.
    """
    loaded.currencies["BTC"]["id"] = "XETH"
    assert margin_cash_asset_catalog(loaded.client) is None


def test_catalog_requires_current_unambiguous_kraken_aliases(loaded: _Loaded) -> None:
    """Require agreement of Kraken-specific alias maps in both directions.

    Given two symbols whose aliases disagree or are no longer in the active catalog,
    When a pair is looked up,
    Then the cache alone cannot invent a Snapper instrument.
    """
    loaded.mapper.reverse["kraken", "rest"]["XETHZEUR"] = "OTHER"
    del loaded.mapper.forward["kraken", "ccxt"]["BTC-EUR"]
    assert margin_cash_asset_catalog(loaded.client) is None


def test_aliases_must_identify_the_same_currency_pair(loaded: _Loaded) -> None:
    """Keep foreign or misassigned symbols out of the comparison.

    Given matching aliases for a different pair and a tokenized instrument,
    When the executor reads the public cache,
    Then neither instrument can supply a currency pair.
    """
    loaded.mapper._populate_maps_from_aliases(
        [
            ("ETH-USD", "kraken", "rest", "XETHZEUR"),
            ("ETH-USD", "kraken", "ccxt", "ETH/EUR"),
            ("BTC-EUR", "kraken", "rest", "XXBTZEUR"),
            ("BTC-EUR", "kraken", "ccxt", "BTC/EUR"),
        ]
    )
    loaded.mapper.kraken_asset_classes = {"ETH-USD": "currency", "BTC-EUR": "tokenized_asset"}
    assert margin_cash_asset_catalog(loaded.client) is None


def test_tokenized_asset_zero_balance_counts_as_absent_while_nonzero_refuses(
    loaded: _Loaded,
) -> None:
    """Treat a zero balance of a tokenized asset outside the currency catalogue as absent.

    Given: A Kraken public cache including a tokenized asset left out of catalog.native_assets.
    When: BalanceEx reports all-zero fields or a nonzero balance for that tokenized asset.
    Then: The zero row counts as absent while the nonzero row refuses with unknown_asset.

    Args:
        loaded: Offline CCXT Kraken client and symbol-mapper fixture.
    """
    loaded.currencies["TSLAx"] = {
        "id": "TSLAx",
        "code": "TSLAx",
        "info": {
            "aclass": "tokenized_asset",
            "altname": "TSLAx",
            "decimals": 10,
            "display_decimals": 5,
        },
    }
    catalog = margin_cash_asset_catalog(loaded.client)
    assert catalog is not None
    assert "TSLAx" not in catalog.native_assets
    zero_result = read_cash_balances(
        {
            "TSLAx": {"balance": "0.0000000000", "hold_trade": "0.0000000000"},
            "ZEUR": {"balance": "10.0000", "hold_trade": "0.0000"},
        },
        catalog.native_assets,
    )
    assert zero_result.reason is None
    assert zero_result.balances == (CashBalance(CashAsset("spot", "currency", "ZEUR"), "10.0000"),)
    nonzero_result = read_cash_balances(
        {
            "TSLAx": {"balance": "0.0000000001", "hold_trade": "0.0000000000"},
            "ZEUR": {"balance": "10.0000", "hold_trade": "0.0000"},
        },
        catalog.native_assets,
    )
    assert (nonzero_result.reason, nonzero_result.balances) == ("unknown_asset", ())
