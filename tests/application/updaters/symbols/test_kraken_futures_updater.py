"""Tests for Kraken Futures symbol updater."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session
from sqlalchemy.orm import sessionmaker

from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.kraken_futures import KrakenFuturesSymbolUpdaterService
from snapper.application.updaters.symbols.kraken_futures import _build_ccxt_symbol
from snapper.application.updaters.symbols.kraken_futures import _build_native_symbol
from snapper.application.updaters.symbols.kraken_futures import _classify_asset_type
from snapper.application.updaters.symbols.kraken_futures import _extract_expiry
from snapper.application.updaters.symbols.kraken_futures import _normalize_currency
from snapper.application.updaters.symbols.kraken_futures import _parse_expiry_datetime
from snapper.application.updaters.symbols.kraken_futures import _positive_decimal
from snapper.config.app import AppSettings
from snapper.core.types import AliasChannelEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import SymbolMarketDataChannelCapability
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import begin_scd2_write_sync
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesInstrumentSchema


def _make_schema(**overrides: object) -> KrakenFuturesInstrumentSchema:
    """Create a minimal valid instrument schema with overrides."""
    defaults = {
        "symbol": "PF_XBTUSD",
        "type": "futures_vanilla",
        "tickSize": 0.5,
        "contractSize": 1,
        "tradeable": True,
        "isExpired": False,
        "suspended": False,
        "postOnly": False,
        "base": "XBT",
        "quote": "USD",
    }
    defaults.update(overrides)
    return KrakenFuturesInstrumentSchema.model_validate(defaults)


class TestNormalizeCurrency:
    """Tests for _normalize_currency helper."""

    def test_xbt_to_btc(self) -> None:
        """Map XBT to BTC.

        Given: Raw currency 'XBT',
        When: _normalize_currency is called,
        Then: Returns 'BTC'.
        """
        assert _normalize_currency("XBT") == "BTC"

    def test_lowercase_normalized(self) -> None:
        """Uppercase raw currency.

        Given: Raw currency 'eth',
        When: _normalize_currency is called,
        Then: Returns 'ETH'.
        """
        assert _normalize_currency("eth") == "ETH"

    def test_already_normal(self) -> None:
        """Pass through normal currency.

        Given: Raw currency 'USD',
        When: _normalize_currency is called,
        Then: Returns 'USD'.
        """
        assert _normalize_currency("USD") == "USD"


class TestBuildNativeSymbol:
    """Tests for _build_native_symbol metadata-driven mapping."""

    def test_perpetual_linear(self) -> None:
        """Map linear perpetual to BTC-USD-PERP.

        Given: Instrument with type=futures_vanilla, no last_trading_time,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-PERP'.
        """
        schema = _make_schema(symbol="PF_XBTUSD", type="futures_vanilla")
        assert _build_native_symbol(schema) == "BTC-USD-PERP"

    def test_perpetual_inverse(self) -> None:
        """Map inverse perpetual to BTC-USD-PERP-INV.

        Given: Instrument with type=futures_inverse, no last_trading_time,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-PERP-INV'.
        """
        schema = _make_schema(symbol="PI_XBTUSD", type="futures_inverse")
        assert _build_native_symbol(schema) == "BTC-USD-PERP-INV"

    def test_fixed_maturity_linear(self) -> None:
        """Map linear future with expiry.

        Given: Instrument with type=futures_vanilla and last_trading_time,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-250627'.
        """
        schema = _make_schema(
            symbol="FF_XBTUSD_250627",
            type="futures_vanilla",
            lastTradingTime="2025-06-27T16:00:00Z",
        )
        assert _build_native_symbol(schema) == "BTC-USD-250627"

    def test_fixed_maturity_inverse(self) -> None:
        """Map inverse future with expiry.

        Given: Instrument with type=futures_inverse and last_trading_time,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-250627-INV'.
        """
        schema = _make_schema(
            symbol="FI_XBTUSD_250627",
            type="futures_inverse",
            lastTradingTime="2025-06-27T16:00:00Z",
        )
        assert _build_native_symbol(schema) == "BTC-USD-250627-INV"

    def test_reference_rate(self) -> None:
        """Map reference rate symbol.

        Given: Instrument with symbol starting with rr_,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-RR'.
        """
        schema = _make_schema(symbol="rr_xbtusd")
        assert _build_native_symbol(schema) == "BTC-USD-RR"

    def test_index(self) -> None:
        """Map index symbol.

        Given: Instrument with symbol starting with in_,
        When: _build_native_symbol is called,
        Then: Returns 'BTC-USD-IDX'.
        """
        schema = _make_schema(symbol="in_xbtusd")
        assert _build_native_symbol(schema) == "BTC-USD-IDX"

    def test_missing_base_returns_none(self) -> None:
        """Return None when base currency is missing.

        Given: Instrument without base field,
        When: _build_native_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(base=None)
        assert _build_native_symbol(schema) is None

    def test_missing_quote_returns_none(self) -> None:
        """Return None when quote currency is missing.

        Given: Instrument without quote field,
        When: _build_native_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(quote=None)
        assert _build_native_symbol(schema) is None

    def test_unknown_type_without_expiry_returns_none(self) -> None:
        """Return None for unrecognized type without expiry.

        Given: Instrument with unknown type and last_trading_time set but invalid,
        When: _build_native_symbol is called,
        Then: Returns None if expiry cannot be extracted.
        """
        schema = _make_schema(
            symbol="XX_XBTUSD",
            type="unknown_type",
            lastTradingTime="invalid-date",
        )
        assert _build_native_symbol(schema) is None


class TestExtractExpiry:
    """Tests for _extract_expiry helper."""

    def test_valid_iso_date(self) -> None:
        """Extract YYMMDD from ISO 8601 date.

        Given: Instrument with lastTradingTime ISO date,
        When: _extract_expiry is called,
        Then: Returns 'YYMMDD' string.
        """
        schema = _make_schema(lastTradingTime="2025-06-27T16:00:00Z")
        assert _extract_expiry(schema) == "250627"

    def test_no_last_trading_time(self) -> None:
        """Return None when no expiry.

        Given: Instrument without lastTradingTime,
        When: _extract_expiry is called,
        Then: Returns None.
        """
        schema = _make_schema()
        assert _extract_expiry(schema) is None

    def test_invalid_date_returns_none(self) -> None:
        """Return None for invalid date.

        Given: Instrument with invalid lastTradingTime,
        When: _extract_expiry is called,
        Then: Returns None.
        """
        schema = _make_schema(lastTradingTime="not-a-date")
        assert _extract_expiry(schema) is None


class TestParseExpiryDatetime:
    """Tests for _parse_expiry_datetime helper."""

    def test_invalid_date_returns_none(self) -> None:
        """Invalid ISO timestamps are ignored when parsing expiry datetimes."""
        schema = _make_schema(lastTradingTime="not-a-date")

        assert _parse_expiry_datetime(schema) is None


class TestClassifyAssetType:
    """Tests for _classify_asset_type helper."""

    def test_tradfi_returns_index(self) -> None:
        """Classify TradFi product as INDEX.

        Given: Instrument with tradfi=True,
        When: _classify_asset_type is called,
        Then: Returns AssetTypeEnum.INDEX.
        """
        schema = _make_schema(tradfi=True)
        assert _classify_asset_type(schema) == "index"

    def test_crypto_default(self) -> None:
        """Classify non-TradFi product as CRYPTO.

        Given: Instrument with tradfi=False and normal symbol,
        When: _classify_asset_type is called,
        Then: Returns AssetTypeEnum.CRYPTO.
        """
        schema = _make_schema(tradfi=False)
        assert _classify_asset_type(schema) == "crypto"

    def test_reference_rate_returns_index(self) -> None:
        """Classify reference rate as INDEX.

        Given: Instrument with rr_ prefix,
        When: _classify_asset_type is called,
        Then: Returns AssetTypeEnum.INDEX.
        """
        schema = _make_schema(symbol="rr_xbtusd", tradfi=False)
        assert _classify_asset_type(schema) == "index"

    def test_index_product_returns_index(self) -> None:
        """Classify index product as INDEX.

        Given: Instrument with in_ prefix,
        When: _classify_asset_type is called,
        Then: Returns AssetTypeEnum.INDEX.
        """
        schema = _make_schema(symbol="in_xbtusd", tradfi=False)
        assert _classify_asset_type(schema) == "index"


class TestServiceMethods:
    """Tests for KrakenFuturesSymbolUpdaterService class methods."""

    def test_get_setting_key(self) -> None:
        """Verify setting key for Kraken Futures.

        Given: An updater instance,
        When: _get_setting_key is called,
        Then: Returns 'kraken_futures_symbols_last_update'.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        assert updater._get_setting_key() == "kraken_futures_symbols_last_update"

    def test_create_exchange_client(self) -> None:
        """Verify factory creates KrakenFuturesExchangeClient.

        Given: An updater instance,
        When: _create_exchange_client is called,
        Then: Returns KrakenFuturesExchangeClient.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        client = updater._create_exchange_client()
        assert isinstance(client, KrakenFuturesExchangeClient)

    def test_get_default_parameters(self) -> None:
        """Verify default parameters.

        Given: AppSettings mock,
        When: get_default_parameters is called,
        Then: Returns threshold and force keys.
        """
        settings = MagicMock(spec=AppSettings)
        params = KrakenFuturesSymbolUpdaterService.get_default_parameters(settings)
        assert params["update_threshold_hours"] == 6
        assert params["force"] is False


def _mock_sync_session() -> MagicMock:
    """Create a MagicMock conforming to SQLAlchemy Session for unit tests."""
    mock_session = MagicMock(spec=Session)
    mock_session.execute.return_value.scalar_one_or_none.return_value = None
    mock_session.execute.return_value.scalars.return_value.first.return_value = None
    return mock_session


class TestUpdateDatabase:
    """Tests for _update_database method."""

    @pytest.mark.asyncio
    async def test_update_database_processes_valid_instruments(self) -> None:
        """Process valid instruments and persist to database.

        Given: List with one valid perpetual instrument,
        When: _update_database is called,
        Then: Symbol, alias, capability, and instrument rows are created.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-1"),
            patch.object(updater, "_upsert_alias", return_value="created"),
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity"),
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "PF_XBTUSD",
                    "type": "futures_vanilla",
                    "tickSize": 0.5,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                }
            ]
            await updater._update_database(symbols)
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_database_skips_invalid_instruments(self) -> None:
        """Skip instruments that fail validation.

        Given: List with one invalid instrument (missing required fields),
        When: _update_database is called,
        Then: Invalid instrument is skipped, commit still happens.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            await updater._update_database([{"invalid": "data"}])
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_database_skips_unmappable_instruments(self) -> None:
        """Skip instruments without base/quote metadata.

        Given: Instrument with missing base currency,
        When: _update_database is called,
        Then: Instrument is skipped.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "UNKNOWN_PROD",
                    "type": "unknown",
                    "tickSize": 1.0,
                    "contractSize": 1,
                    "tradeable": True,
                }
            ]
            await updater._update_database(symbols)
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_database_raises_on_db_error(self) -> None:
        """Propagate database errors.

        Given: Repository that raises on session access,
        When: _update_database is called,
        Then: Exception propagates.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_repo.get_session.side_effect = RuntimeError("DB down")
        updater.repository = mock_repo

        with pytest.raises(RuntimeError, match="DB down"):
            await updater._update_database([])

    @pytest.mark.asyncio
    async def test_update_database_raises_when_repository_none(self) -> None:
        """Raise RuntimeError when repository is not initialized.

        Given: Updater with repository=None,
        When: _update_database is called,
        Then: Raises RuntimeError.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        assert updater.repository is None
        with pytest.raises(RuntimeError, match="Repository not initialized"):
            await updater._update_database([])

    @pytest.mark.asyncio
    async def test_update_database_upserts_ccxt_alias_when_available(self) -> None:
        """Upsert CCXT alias when _build_ccxt_symbol returns non-None.

        Given: Valid perpetual instrument (linear, has CCXT symbol),
        When: _update_database is called,
        Then: _upsert_alias is called with CCXT channel.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-1"),
            patch.object(updater, "_upsert_alias", return_value="created") as mock_alias,
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity"),
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "PF_XBTUSD",
                    "type": "futures_vanilla",
                    "tickSize": 0.5,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                }
            ]
            await updater._update_database(symbols)
            ccxt_calls = [
                c for c in mock_alias.call_args_list if c.args[3] == AliasChannelEnum.CCXT
            ]
            assert len(ccxt_calls) == 1
            assert ccxt_calls[0].args[4] == "BTC/USD:USD"

    @pytest.mark.asyncio
    async def test_update_database_skips_ccxt_alias_for_reference_rate(self) -> None:
        """Skip CCXT alias when _build_ccxt_symbol returns None.

        Given: Reference rate instrument (rr_ prefix, no CCXT representation),
        When: _update_database is called,
        Then: _upsert_alias is called only for WS channel, not CCXT.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-rr"),
            patch.object(updater, "_upsert_alias", return_value="created") as mock_alias,
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity"),
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "rr_xbtusd",
                    "type": "futures_vanilla",
                    "tickSize": 0.01,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                }
            ]
            await updater._update_database(symbols)
            ccxt_calls = [
                c for c in mock_alias.call_args_list if c.args[3] == AliasChannelEnum.CCXT
            ]
            assert len(ccxt_calls) == 0

    @pytest.mark.asyncio
    async def test_update_database_sets_future_kind_for_dated_contract(self) -> None:
        """Set instrument_kind='future' for dated contracts with valid expiry.

        Given: A dated futures instrument with lastTradingTime,
        When: _update_database is called,
        Then: _revise_instrument_spec is called with kind='future' and parsed expiry.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-1"),
            patch.object(updater, "_upsert_alias", return_value="created"),
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity", return_value="inst-1"),
            patch.object(updater, "_revise_instrument_spec") as mock_spec,
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "FI_XBTUSD_260620",
                    "type": "futures_vanilla",
                    "tickSize": 0.5,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                    "lastTradingTime": "2026-06-20T16:30:00.000Z",
                }
            ]
            await updater._update_database(symbols)
            mock_spec.assert_called_once()
            call_kwargs = mock_spec.call_args
            assert call_kwargs.kwargs["instrument_kind"] == "future"
            assert call_kwargs.kwargs["expiry_at"] is not None

    @pytest.mark.asyncio
    async def test_update_database_sets_funding_fields_for_perpetual(self) -> None:
        """Set funding_type and funding_frequency_hours for perpetuals.

        Given: A perpetual futures instrument (no lastTradingTime),
        When: _update_database is called,
        Then: _revise_instrument_spec receives perpetual_funding fields.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-1"),
            patch.object(updater, "_upsert_alias", return_value="created"),
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity", return_value="inst-1"),
            patch.object(updater, "_revise_instrument_spec") as mock_spec,
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "PF_XBTUSD",
                    "type": "futures_vanilla",
                    "tickSize": 0.5,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                }
            ]
            await updater._update_database(symbols)
            mock_spec.assert_called_once()
            call_kwargs = mock_spec.call_args
            assert call_kwargs.kwargs["instrument_kind"] == "perpetual"
            assert call_kwargs.kwargs["funding_type"] == "perpetual_funding"
            assert call_kwargs.kwargs["funding_frequency_hours"] == 1
            assert call_kwargs.kwargs["max_funding_rate"] == pytest.approx(0.0025)

    @pytest.mark.asyncio
    async def test_update_database_no_funding_fields_for_dated_future(self) -> None:
        """Dated futures do not receive funding fields.

        Given: A dated futures instrument with lastTradingTime,
        When: _update_database is called,
        Then: _revise_instrument_spec does NOT receive funding_type.
        """
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        mock_repo = MagicMock()
        mock_session = _mock_sync_session()
        mock_repo.get_session.return_value.__enter__ = MagicMock(return_value=mock_session)
        mock_repo.get_session.return_value.__exit__ = MagicMock(return_value=False)
        updater.repository = mock_repo

        with (
            patch.object(DatabaseRepository, "acquire_symbol_updater_lock_sync"),
            patch.object(updater, "_upsert_symbol", return_value="pub-id-1"),
            patch.object(updater, "_upsert_alias", return_value="created"),
            patch.object(updater, "_upsert_capability", return_value="created"),
            patch.object(updater, "_ensure_instrument_identity", return_value="inst-1"),
            patch.object(updater, "_revise_instrument_spec") as mock_spec,
            patch.object(updater, "_reconcile_capabilities", return_value=0),
        ):
            symbols = [
                {
                    "symbol": "FI_XBTUSD_260620",
                    "type": "futures_vanilla",
                    "tickSize": 0.5,
                    "contractSize": 1,
                    "tradeable": True,
                    "base": "XBT",
                    "quote": "USD",
                    "lastTradingTime": "2026-06-20T16:30:00.000Z",
                }
            ]
            await updater._update_database(symbols)
            mock_spec.assert_called_once()
            call_kwargs = mock_spec.call_args
            assert call_kwargs.kwargs["funding_type"] is None
            assert call_kwargs.kwargs["funding_frequency_hours"] is None
            assert call_kwargs.kwargs["max_funding_rate"] is None


class TestInstrumentMetadata:
    """Venue metadata extraction and per-instrument certification rules."""

    @pytest.mark.parametrize("value", ("not-a-number", "-1"))
    def test_positive_decimal_rejects_invalid_or_non_positive_values(self, value: str) -> None:
        """Malformed and non-positive catalog numbers fail closed."""
        assert _positive_decimal(value) is None

    @pytest.mark.parametrize(
        ("symbol", "product_type", "last_trading_time", "expected_kind"),
        (
            ("PF_XBTUSD", "futures_vanilla", None, "perpetual"),
            ("PI_XBTUSD", "futures_inverse", None, "perpetual"),
            (
                "FI_XBTUSD_260620",
                "futures_inverse",
                "2026-06-20T16:30:00.000Z",
                "future",
            ),
        ),
    )
    def test_tradeable_contract_families_receive_complete_certified_metadata(
        self,
        symbol: str,
        product_type: str,
        last_trading_time: str | None,
        expected_kind: str,
    ) -> None:
        """Linear, inverse, and dated instruments separate quantity step and multiplier."""
        observed_at = datetime(2026, 7, 14, tzinfo=UTC)
        schema = _make_schema(
            symbol=symbol,
            type=product_type,
            tickSize=0.25,
            contractSize=3.5,
            contractValueTradePrecision=1,
            maxPositionSize=17.0,
            marginLevels=[{"contracts": 10, "initialMargin": 0.02, "maintenanceMargin": 0.01}],
            lastTradingTime=last_trading_time,
        )
        fields = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(schema, observed_at)
        metadata = fields[5]
        assert fields[1] == expected_kind
        assert metadata.tick_size == 0.25
        assert metadata.lot_size == 0.1
        assert metadata.min_order_size == 0.1
        assert metadata.contract_size == Decimal("3.5")
        assert metadata.quantity_unit == "contract_count"
        assert metadata.qty_decimals == 1
        assert metadata.cost_decimals is None
        assert metadata.max_order_size is None
        assert metadata.margin_initial == 0.02
        assert metadata.position_limit_long == 17
        assert metadata.position_limit_short == 17
        assert metadata.status == "active"
        assert metadata.spec_source == "kraken_futures:rest.get_instruments"
        assert metadata.spec_observed_at == observed_at
        assert metadata.unit_certified is True

    @pytest.mark.parametrize(
        "schema",
        (
            _make_schema(symbol="rr_xbtusd", contractValueTradePrecision=0),
            _make_schema(symbol="in_xbtusd", contractValueTradePrecision=0),
            _make_schema(tradeable=False, contractValueTradePrecision=0),
            _make_schema(contractSize=0, contractValueTradePrecision=0),
            _make_schema(tickSize=float("nan"), contractValueTradePrecision=0),
            _make_schema(contractValueTradePrecision=None),
        ),
    )
    def test_reference_inactive_or_incomplete_instrument_never_certifies(
        self,
        schema: KrakenFuturesInstrumentSchema,
    ) -> None:
        """Reference products and incomplete received definitions fail closed."""
        fields = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(
            schema, datetime(2026, 7, 14, tzinfo=UTC)
        )
        assert fields[5].unit_certified is False

    def test_fractional_position_limit_is_not_persisted_as_any_order_limit(self) -> None:
        """A fractional venue position ceiling remains absent from integer limit fields."""
        schema = _make_schema(
            contractSize=2.5,
            contractValueTradePrecision=1,
            maxPositionSize=17.5,
        )
        metadata = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(schema)[5]
        assert metadata.position_limit_long is None
        assert metadata.position_limit_short is None
        assert metadata.max_order_size is None
        assert metadata.cost_decimals is None

    @pytest.mark.parametrize(
        ("precision", "expected_step", "expected_decimals"),
        ((4, 0.0001, 4), (0, 1.0, 0), (-1, 10.0, 0), (-3, 1000.0, 0)),
    )
    def test_signed_precision_certifies_quantity_step_separately_from_multiplier(
        self,
        precision: int,
        expected_step: float,
        expected_decimals: int,
    ) -> None:
        """Persist the signed venue increment independently of its contract multiplier.

        Given: Complete catalog metadata with a multiplier of 2.5,
        When: The updater derives the atomic instrument specification,
        Then: The signed quantity increment is certified without scaling the multiplier.
        """
        schema = _make_schema(contractSize=2.5, contractValueTradePrecision=precision)

        metadata = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(schema)[5]

        assert metadata.lot_size == expected_step
        assert metadata.min_order_size == expected_step
        assert metadata.qty_decimals == expected_decimals
        assert metadata.contract_size == Decimal("2.5")
        assert metadata.unit_certified is True
        assert metadata.spec_version is not None
        assert metadata.spec_version.startswith("s2a-v4:")

    @pytest.mark.parametrize("precision", (None, 309, -309, 10**1000))
    def test_unverified_quantity_precision_has_no_multiplier_fallback(
        self,
        precision: int | None,
    ) -> None:
        """Keep invalid or missing quantity precision incomplete and uncertified.

        Given: A positive contract multiplier without usable quantity precision,
        When: The updater builds metadata,
        Then: Quantity steps and decimals remain absent and certification is refused.
        """
        schema = _make_schema(contractSize=2.5, contractValueTradePrecision=precision)

        metadata = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(schema)[5]

        assert metadata.lot_size is None
        assert metadata.min_order_size is None
        assert metadata.qty_decimals is None
        assert metadata.contract_size == Decimal("2.5")
        assert metadata.unit_certified is False

    def test_quantity_precision_change_revises_metadata_version(self) -> None:
        """Distinguish observations with different venue quantity steps.

        Given: Two catalog definitions with the same contract multiplier,
        When: Their quantity precision changes from hundredths to thousandths,
        Then: The specification versions differ so reconciliation sees the revision.
        """
        before = _make_schema(contractSize=1, contractValueTradePrecision=2)
        after = _make_schema(contractSize=1, contractValueTradePrecision=3)

        before_metadata = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(before)[5]
        after_metadata = KrakenFuturesSymbolUpdaterService._instrument_spec_fields(after)[5]

        assert before_metadata.spec_version != after_metadata.spec_version

    def test_persist_instrument_schema_writes_atomic_metadata_block(self) -> None:
        """The updater wiring persists the complete metadata observation through SCD2."""
        engine = create_engine("sqlite:///:memory:", future=True)
        Base.metadata.create_all(engine)
        updater = KrakenFuturesSymbolUpdaterService()
        observed_at = datetime(2026, 7, 14, tzinfo=UTC)
        schema = _make_schema(
            contractSize=2.5,
            tickSize=0.25,
            contractValueTradePrecision=1,
            maxPositionSize=40.0,
        )
        with sessionmaker(bind=engine, future=True)() as session:
            begin_scd2_write_sync(session)
            symbol_public_id = updater._persist_instrument_schema(session, schema, observed_at)
            session.commit()
            spec = session.execute(select(InstrumentSpec)).scalar_one()
            capability = session.execute(select(SymbolExchangeCapability)).scalar_one()
        assert symbol_public_id is not None
        assert spec.tick_size == 0.25
        assert spec.lot_size == 0.1
        assert spec.min_order_size == 0.1
        assert spec.contract_size == Decimal("2.5")
        assert spec.quantity_unit == "contract_count"
        assert spec.spec_observed_at == observed_at
        assert spec.unit_certified is True
        assert capability.can_trade is False
        engine.dispose()


class TestRuntimeTradeChannelRevalidation:
    """Tests for updater-driven runtime trade-channel reset."""

    def test_close_runtime_trade_channel_capabilities_empty_processed_set(self) -> None:
        """Return zero when no catalog symbols were processed."""
        session = MagicMock()
        closed = KrakenFuturesSymbolUpdaterService._close_runtime_trade_channel_capabilities(
            session,
            set(),
            datetime.now(UTC),
        )
        assert closed == 0
        session.execute.assert_not_called()

    def test_close_runtime_trade_channel_capabilities_handles_missing_rowcount(self) -> None:
        """Non-integer rowcount is treated as zero closed rows."""
        session = MagicMock()
        session.execute.return_value.rowcount = None
        closed = KrakenFuturesSymbolUpdaterService._close_runtime_trade_channel_capabilities(
            session,
            {"11111111-1111-7111-8111-111111111111"},
            datetime.now(UTC),
        )
        assert closed == 0

    def test_close_runtime_trade_channel_capabilities_closes_only_runtime_trade_rows(
        self,
    ) -> None:
        """Close only current runtime-learned trade denials for market-data symbols."""
        engine = create_engine("sqlite:///:memory:", future=True)
        Base.metadata.create_all(engine)
        session_factory = sessionmaker(bind=engine, future=True)
        now = datetime.now(UTC)
        current_symbol = "11111111-1111-7111-8111-111111111111"
        disabled_symbol = "22222222-2222-7222-8222-222222222222"
        unprocessed_symbol = "33333333-3333-7333-8333-333333333333"
        manual_symbol = "66666666-6666-7666-8666-666666666666"
        try:
            with session_factory() as session:
                session.add_all(
                    [
                        SymbolExchangeCapability(
                            symbol_public_id=current_symbol,
                            exchange="kraken_futures",
                            can_market_data=True,
                            can_trade=False,
                            source="updater",
                            reason=None,
                            created_at=now,
                            session_id="44444444-4444-7444-8444-444444444444",
                            sequence_id=1,
                            timestamp=now,
                            known_to=KNOWN_TO_MAX,
                        ),
                        SymbolExchangeCapability(
                            symbol_public_id=disabled_symbol,
                            exchange="kraken_futures",
                            can_market_data=False,
                            can_trade=False,
                            source="updater",
                            reason="delisted",
                            created_at=now,
                            session_id="44444444-4444-7444-8444-444444444444",
                            sequence_id=2,
                            timestamp=now,
                            known_to=KNOWN_TO_MAX,
                        ),
                        SymbolExchangeCapability(
                            symbol_public_id=unprocessed_symbol,
                            exchange="kraken_futures",
                            can_market_data=True,
                            can_trade=False,
                            source="updater",
                            reason=None,
                            created_at=now,
                            session_id="44444444-4444-7444-8444-444444444444",
                            sequence_id=3,
                            timestamp=now,
                            known_to=KNOWN_TO_MAX,
                        ),
                        SymbolExchangeCapability(
                            symbol_public_id=manual_symbol,
                            exchange="kraken_futures",
                            can_market_data=True,
                            can_trade=False,
                            source="updater",
                            reason=None,
                            created_at=now,
                            session_id="44444444-4444-7444-8444-444444444444",
                            sequence_id=4,
                            timestamp=now,
                            known_to=KNOWN_TO_MAX,
                        ),
                    ]
                )
                channel_rows = [
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=current_symbol,
                        exchange="kraken_futures",
                        channel="trade",
                        can_market_data=False,
                        source="kraken_futures_publisher_runtime",
                        reason="learned",
                        created_at=now,
                        session_id="55555555-5555-7555-8555-555555555555",
                        sequence_id=1,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    ),
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=disabled_symbol,
                        exchange="kraken_futures",
                        channel="trade",
                        can_market_data=False,
                        source="kraken_futures_publisher_runtime",
                        reason="learned",
                        created_at=now,
                        session_id="55555555-5555-7555-8555-555555555555",
                        sequence_id=2,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    ),
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=unprocessed_symbol,
                        exchange="kraken_futures",
                        channel="trade",
                        can_market_data=False,
                        source="kraken_futures_publisher_runtime",
                        reason="learned",
                        created_at=now,
                        session_id="55555555-5555-7555-8555-555555555555",
                        sequence_id=3,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    ),
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=current_symbol,
                        exchange="kraken_futures",
                        channel="ticker",
                        can_market_data=False,
                        source="kraken_futures_publisher_runtime",
                        reason="learned",
                        created_at=now,
                        session_id="55555555-5555-7555-8555-555555555555",
                        sequence_id=4,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    ),
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=manual_symbol,
                        exchange="kraken_futures",
                        channel="trade",
                        can_market_data=False,
                        source="manual",
                        reason="operator",
                        created_at=now,
                        session_id="55555555-5555-7555-8555-555555555555",
                        sequence_id=5,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    ),
                ]
                session.add_all(channel_rows)
                session.commit()
                closed = (
                    KrakenFuturesSymbolUpdaterService._close_runtime_trade_channel_capabilities(
                        session,
                        {current_symbol, disabled_symbol, manual_symbol},
                        datetime.now(UTC),
                    )
                )
                session.commit()
                rows = session.execute(
                    select(SymbolMarketDataChannelCapability)
                    .where(SymbolMarketDataChannelCapability.exchange == "kraken_futures")
                    .order_by(SymbolMarketDataChannelCapability.sequence_id)
                ).scalars()
                known_to_by_sequence = {row.sequence_id: row.known_to for row in rows}
            assert closed == 1
            assert known_to_by_sequence[1] != KNOWN_TO_MAX
            assert known_to_by_sequence[2] == KNOWN_TO_MAX
            assert known_to_by_sequence[3] == KNOWN_TO_MAX
            assert known_to_by_sequence[4] == KNOWN_TO_MAX
            assert known_to_by_sequence[5] == KNOWN_TO_MAX
        finally:
            engine.dispose()

    def test_close_runtime_trade_channel_capabilities_preserves_non_runtime_false_row(
        self,
    ) -> None:
        """Do not reopen operator-owned trade channel denials."""
        engine = create_engine("sqlite:///:memory:", future=True)
        Base.metadata.create_all(engine)
        session_factory = sessionmaker(bind=engine, future=True)
        now = datetime.now(UTC)
        symbol_public_id = "77777777-7777-7777-8777-777777777777"
        try:
            with session_factory() as session:
                session.add(
                    SymbolExchangeCapability(
                        symbol_public_id=symbol_public_id,
                        exchange="kraken_futures",
                        can_market_data=True,
                        can_trade=False,
                        source="updater",
                        reason=None,
                        created_at=now,
                        session_id="88888888-8888-7888-8888-888888888888",
                        sequence_id=1,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    )
                )
                session.add(
                    SymbolMarketDataChannelCapability(
                        symbol_public_id=symbol_public_id,
                        exchange="kraken_futures",
                        channel="trade",
                        can_market_data=False,
                        source="operator",
                        reason="disabled by operator",
                        created_at=now,
                        session_id="88888888-8888-7888-8888-888888888888",
                        sequence_id=2,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    )
                )
                session.commit()

                closed = (
                    KrakenFuturesSymbolUpdaterService._close_runtime_trade_channel_capabilities(
                        session,
                        {symbol_public_id},
                        datetime.now(UTC),
                    )
                )
                session.commit()
                row = session.execute(
                    select(SymbolMarketDataChannelCapability).where(
                        SymbolMarketDataChannelCapability.symbol_public_id == symbol_public_id
                    )
                ).scalar_one()
            assert closed == 0
            assert row.known_to == KNOWN_TO_MAX
        finally:
            engine.dispose()


class TestBuildCcxtSymbol:
    """Tests for _build_ccxt_symbol helper."""

    def test_perpetual_linear(self) -> None:
        """Build CCXT symbol for linear perpetual.

        Given: Instrument with base=XBT, quote=USD, type=futures_vanilla,
        When: _build_ccxt_symbol is called,
        Then: Returns 'BTC/USD:USD'.
        """
        schema = _make_schema(base="XBT", quote="USD", type="futures_vanilla")
        assert _build_ccxt_symbol(schema) == "BTC/USD:USD"

    def test_perpetual_inverse(self) -> None:
        """Build CCXT symbol for inverse perpetual.

        Given: Instrument with base=XBT, quote=USD, type=futures_inverse,
        When: _build_ccxt_symbol is called,
        Then: Returns 'BTC/USD:BTC'.
        """
        schema = _make_schema(base="XBT", quote="USD", type="futures_inverse")
        assert _build_ccxt_symbol(schema) == "BTC/USD:BTC"

    def test_reference_rate_returns_none(self) -> None:
        """Return None for reference rate instruments.

        Given: Instrument with rr_ prefix symbol,
        When: _build_ccxt_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(symbol="rr_xbtusd")
        assert _build_ccxt_symbol(schema) is None

    def test_index_returns_none(self) -> None:
        """Return None for index instruments.

        Given: Instrument with in_ prefix symbol,
        When: _build_ccxt_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(symbol="in_xbtusd")
        assert _build_ccxt_symbol(schema) is None

    def test_missing_base_returns_none(self) -> None:
        """Return None when base currency is missing.

        Given: Instrument without base field,
        When: _build_ccxt_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(base=None)
        assert _build_ccxt_symbol(schema) is None

    def test_missing_quote_returns_none(self) -> None:
        """Return None when quote currency is missing.

        Given: Instrument without quote field,
        When: _build_ccxt_symbol is called,
        Then: Returns None.
        """
        schema = _make_schema(quote=None)
        assert _build_ccxt_symbol(schema) is None

    def test_dated_futures_returns_none(self) -> None:
        """Return None for dated (non-perpetual) futures.

        Given: Instrument with last_trading_time set (dated future),
        When: _build_ccxt_symbol is called,
        Then: Returns None (CCXT alias only for perpetuals).
        """
        schema = _make_schema(last_trading_time="2026-06-26T16:00:00Z")
        assert _build_ccxt_symbol(schema) is None


class TestFetchObservedAtOptionB:
    """Verify Kraken Futures captures catalog fetch time before DB write lock."""

    @pytest.mark.asyncio
    async def test_fetch_symbols_captures_fetch_time_for_observation_span(
        self,
        tmp_path: Path,
    ) -> None:
        """Record fetch instant rather than later DB transaction time in observation spans.

        Given: A Kraken Futures catalog fetched at ``fetch_time`` and persisted later at
            ``write_time``.
        When: ``_fetch_symbols`` runs followed by ``_update_database``.
        Then: Both ``InstrumentSpec.spec_observed_at`` and the observation span use
            ``fetch_time``, while ``InstrumentSpec.timestamp`` uses ``write_time``.
        """
        fetch_time = datetime(2026, 11, 21, 10, 0, tzinfo=UTC)
        write_time = fetch_time + timedelta(minutes=7)
        raw = {
            "symbol": "PF_XBTUSD",
            "type": "futures_vanilla",
            "tickSize": 0.5,
            "contractSize": 1,
            "contractValueTradePrecision": 4,
            "tradeable": True,
            "base": "XBT",
            "quote": "USD",
        }

        async def _subscribe() -> object:
            yield raw

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        client.subscribe_instruments = _subscribe
        repo = DatabaseRepository(f"sqlite:///{tmp_path / 'kf-fetch.db'}")
        repo.create_all()
        updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6)
        updater.repository = repo
        try:
            with patch("snapper.application.updaters.symbols.kraken_futures.datetime") as dt_mock:
                dt_mock.now.return_value = fetch_time
                dt_mock.fromisoformat.side_effect = datetime.fromisoformat
                fetched = await updater._fetch_symbols(client)
            assert updater._last_fetch_observed_at == fetch_time
            with patch("snapper.application.updaters.symbols.kraken_futures.datetime") as dt_mock:
                dt_mock.now.return_value = write_time
                dt_mock.fromisoformat.side_effect = datetime.fromisoformat
                await updater._update_database(fetched)
            assert updater._last_fetch_observed_at is None
            with repo.get_session() as session:
                spec = session.execute(select(InstrumentSpec)).scalar_one()
                span = session.execute(select(InstrumentSpecObservationSpan)).scalar_one()
            assert spec.timestamp == write_time
            assert spec.spec_observed_at == fetch_time
            assert span.first_observed_at == fetch_time
            assert span.last_observed_at == fetch_time
        finally:
            repo.engine.dispose()


_SEED_AT = datetime(2026, 11, 21, 10, 0, tzinfo=UTC)
_REFRESH_AT = _SEED_AT + timedelta(hours=7)


def _raw_spec(symbol: str, base: str) -> dict[str, object]:
    """Return complete raw evidence for a linear perpetual contract."""
    return _make_schema(symbol=symbol, base=base, contractValueTradePrecision=4).model_dump(
        by_alias=True
    )


@pytest.fixture
def spec_refresh_catalog(tmp_path: Path) -> Iterator[tuple[DatabaseRepository, dict[str, str]]]:
    """Seed two known contracts and a later independent full catalog timestamp."""
    repo = DatabaseRepository(f"sqlite:///{tmp_path / 'kf-scheduled-refresh.db'}")
    repo.create_all()
    updater = KrakenFuturesSymbolUpdaterService()
    updater.repository = repo
    try:
        with patch(
            "snapper.application.updaters.symbols.kraken_futures.datetime", wraps=datetime
        ) as clock:
            clock.now.return_value = _SEED_AT
            updater._persist_catalog([_raw_spec("PF_XBTUSD", "XBT"), _raw_spec("PF_ETHUSD", "ETH")])
        with repo.get_session() as session:
            mapped = session.execute(
                select(Symbol.native_symbol, Instrument.public_id).join(
                    Instrument, Instrument.symbol_public_id == Symbol.public_id
                )
            )
            ids: dict[str, str] = {row.native_symbol: row.public_id for row in mapped}
            symbol_public_id = session.scalar(
                select(Symbol.public_id).where(Symbol.native_symbol == "BTC-USD-PERP")
            )
            assert symbol_public_id is not None
            session.add(
                Setting(
                    key=updater._get_setting_key(),
                    value=_REFRESH_AT.isoformat(),
                    category="system",
                    timestamp=_SEED_AT,
                    known_to=KNOWN_TO_MAX,
                    session_id="12345678-1234-7234-8234-123456789012",
                    sequence_id=1,
                )
            )
            session.add(
                SymbolMarketDataChannelCapability(
                    symbol_public_id=symbol_public_id,
                    exchange="kraken_futures",
                    channel="trade",
                    can_market_data=False,
                    source="kraken_futures_publisher_runtime",
                    reason="learned",
                    created_at=_SEED_AT,
                    timestamp=_SEED_AT,
                    known_to=KNOWN_TO_MAX,
                    session_id="12345678-1234-7234-8234-123456789012",
                    sequence_id=2,
                )
            )
            session.commit()
        yield repo, ids
    finally:
        repo.engine.dispose()


class TestRefreshKnownSpecs:
    """Verify scheduled metadata updates keep catalog administration separate."""

    @pytest.mark.asyncio
    async def test_updates_only_witnessed_requested_specs(
        self, spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]]
    ) -> None:
        """Refresh paired metadata even when the full catalog marker is recent.

        Given: Two known perpetuals, a recent full marker and a response covering one.
        When: Refreshing both selected instrument IDs through the scheduled entry point.
        Then: Its observation advances while the unseen contract and catalog stay unchanged.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        client = MagicMock(spec=KrakenFuturesExchangeClient)
        client.exchange_name = "kraken_futures"

        async def subscribe() -> AsyncIterator[dict[str, object]]:
            """Return the witnessed BTC contract and an untracked LTC contract."""
            yield _raw_spec("PF_XBTUSD", "XBT")
            yield _raw_spec("PF_LTCUSD", "LTC")

        client.subscribe_instruments = subscribe
        with (
            patch(
                "snapper.application.updaters.symbols.base.DatabaseRepository", return_value=repo
            ),
            patch(
                "snapper.application.updaters.symbols.base.get_settings_service",
                new_callable=AsyncMock,
            ),
            patch(
                "snapper.application.updaters.symbols.base.get_settings_with_service",
                return_value=updater.settings,
            ),
            patch(
                "snapper.application.updaters.symbols.base.ensure_maintenance_egress_pool",
                new_callable=AsyncMock,
            ),
            patch(
                "snapper.application.updaters.symbols.kraken_futures.datetime", wraps=datetime
            ) as clock,
            patch.object(updater, "_create_exchange_client", return_value=client),
            patch.object(updater, "_setup_zmq"),
            patch.object(
                updater, "broadcast_cache_invalidation", new_callable=AsyncMock
            ) as broadcast,
            patch.object(updater, "_persist_catalog") as full_catalog,
        ):
            clock.now.return_value = _REFRESH_AT
            await updater.refresh_known_specs(frozenset(ids.values()))
        full_catalog.assert_not_called()
        broadcast.assert_not_awaited()
        client.connect.assert_awaited_once()
        client.disconnect.assert_awaited_once()
        with repo.get_session() as session:
            observations = session.scalars(select(InstrumentSpecObservationSpan)).all()
            latest = {
                instrument_id: max(
                    span.last_observed_at
                    for span in observations
                    if span.instrument_public_id == instrument_id
                )
                for instrument_id in ids.values()
            }
            assert latest == {ids["BTC-USD-PERP"]: _REFRESH_AT, ids["ETH-USD-PERP"]: _SEED_AT}
            assert set(session.scalars(select(Instrument.public_id))) == set(ids.values())
            aliases = session.scalars(select(SymbolAlias)).all()
            assert len(aliases) == 4
            assert {row.channel for row in aliases} == {"ws", "ccxt"}
            assert all(row.timestamp == _SEED_AT for row in aliases)
            assert all(
                row.timestamp == _SEED_AT
                for row in session.scalars(select(SymbolExchangeCapability))
            )
            denial = session.scalars(select(SymbolMarketDataChannelCapability)).one()
            assert denial.known_to == KNOWN_TO_MAX
            marker = session.scalars(select(Setting)).one()
            assert (marker.timestamp, marker.value) == (_SEED_AT, _REFRESH_AT.isoformat())
        assert updater.repository is None
        assert updater._last_fetch_observed_at is None

    @pytest.mark.asyncio
    async def test_refresh_scope_does_not_leak_after_start_failure(self) -> None:
        """Restore ordinary updater behavior after a failed scheduled fetch.

        Given: A temporary scope and a failure before any metadata is written.
        When: The scoped entry point unwinds.
        Then: The later full update still observes its usual threshold.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        with (
            patch.object(SymbolUpdaterService, "should_update", return_value=False) as threshold,
            patch.object(updater, "start", side_effect=ValueError("fetch failed")) as start,
            pytest.raises(ValueError, match="fetch failed"),
        ):
            await updater.refresh_known_specs(frozenset({"known"}))
        start.assert_awaited_once()
        with patch.object(SymbolUpdaterService, "should_update", return_value=False):
            assert updater.should_update() is False
        threshold.assert_not_called()
        assert updater._last_fetch_observed_at is None

    @pytest.mark.asyncio
    async def test_concurrent_refresh_is_refused_and_empty_scope_is_a_noop(self) -> None:
        """Allow only one temporary scope on an updater instance.

        Given: A refresh holding an instance while its fetch is pending.
        When: An empty request and another nonempty request arrive.
        Then: The empty request returns and the competing refresh fails.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        started = asyncio.Event()
        finish = asyncio.Event()

        async def hold_start() -> None:
            """Hold the first invocation open until the test releases it."""
            assert updater.should_update() is True
            started.set()
            await finish.wait()

        with patch.object(updater, "start", side_effect=hold_start) as start:
            first = asyncio.create_task(updater.refresh_known_specs(frozenset({"first"})))
            await started.wait()
            try:
                await updater.refresh_known_specs(frozenset())
                with pytest.raises(RuntimeError, match="already running"):
                    await updater.refresh_known_specs(frozenset({"second"}))
            finally:
                finish.set()
                await first
        start.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_full_update_still_uses_normal_publisher(self) -> None:
        """Forward non-scheduled writes to the original full update entry point.

        Given: A normal catalog updater without a specification scope.
        When: It writes a fetched catalog.
        Then: The base writer still controls full persistence and publication.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        symbols = [_raw_spec("PF_XBTUSD", "XBT")]
        with patch.object(
            SymbolUpdaterService, "_write_and_publish", new_callable=AsyncMock
        ) as write:
            await updater._write_and_publish(symbols)
        write.assert_awaited_once_with(symbols)

    @pytest.mark.parametrize(
        "symbols",
        [[], [{"symbol": 123}], [{"symbol": "PF_XBTUSD"}], [_raw_spec("PF_XBTUSD", "ETH")]],
    )
    def test_unusable_catalog_does_not_advance_observations(
        self,
        spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]],
        symbols: list[dict[str, object]],
    ) -> None:
        """Fail a metadata pass when the reply does not certify the requested instrument.

        Given: An empty, invalid or mismatched response for a known contract.
        When: The scheduled pass attempts to persist it.
        Then: The attempt fails for the scheduler and the old evidence remains.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        updater.repository = repo
        updater._last_fetch_observed_at = _REFRESH_AT
        with pytest.raises(ValueError, match="no usable requested specifications"):
            updater._persist_known_specs(symbols, frozenset({ids["BTC-USD-PERP"]}))
        with repo.get_session() as session:
            assert set(session.scalars(select(InstrumentSpecObservationSpan.last_observed_at))) == {
                _SEED_AT
            }

    @pytest.mark.parametrize("second_kind", ["valid", "invalid", "conflicting"])
    @pytest.mark.parametrize("reverse", [False, True])
    def test_duplicate_requested_product_fails_closed(
        self,
        spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]],
        second_kind: str,
        reverse: bool,
    ) -> None:
        """Reject duplicate requested aliases before validating either definition.

        Given: A valid row and a valid, invalid or conflicting row with the same alias.
        When: The scheduled pass sees the pair in either order.
        Then: No definition can advance the stored observation.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        updater.repository = repo
        updater._last_fetch_observed_at = _REFRESH_AT
        second = {
            "valid": _raw_spec("PF_XBTUSD", "XBT"),
            "invalid": {"symbol": "PF_XBTUSD"},
            "conflicting": _raw_spec("PF_XBTUSD", "ETH"),
        }[second_kind]
        symbols = [_raw_spec("PF_XBTUSD", "XBT"), second]
        if reverse:
            symbols.reverse()
        with pytest.raises(ValueError, match="duplicate requested specifications"):
            updater._persist_known_specs(symbols, frozenset({ids["BTC-USD-PERP"]}))
        with repo.get_session() as session:
            assert set(session.scalars(select(InstrumentSpecObservationSpan.last_observed_at))) == {
                _SEED_AT
            }

    @pytest.mark.asyncio
    async def test_postgresql_lock_timeout_leaves_refresh_retryable(self) -> None:
        """Set the PG timeout in the writer transaction and release state on failure.

        Given: The shared advisory lock remains held by a competing transaction.
        When: The PostgreSQL session aborts the bounded acquisition.
        Then: The scheduler sees the failure, and the session and refresh scope are closed.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        repo = MagicMock(spec=DatabaseRepository)
        session_context = repo.get_session.return_value
        session = MagicMock(spec=Session)
        session_context.__enter__.return_value = session
        session.info = {}
        session.get_bind.return_value.dialect.name = "postgresql"
        timeout = OperationalError(None, None, OSError("lock timeout"))
        session.execute.side_effect = [None, None, timeout]
        updater.repository = repo

        async def persist() -> None:
            """Enter the writer through the scoped refresh entry point."""
            updater._last_fetch_observed_at = _REFRESH_AT
            updater._persist_known_specs([], frozenset({"known"}))

        with (
            patch.object(updater, "start", side_effect=persist),
            pytest.raises(OperationalError) as error,
        ):
            await updater.refresh_known_specs(frozenset({"known"}))
        assert error.value is timeout
        isolation, duration, lock = session.execute.call_args_list
        assert str(isolation.args[0]) == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        assert "set_config('lock_timeout'" in str(duration.args[0])
        assert "THEN CAST(:timeout AS text)" in str(duration.args[0])
        assert str(duration.args[0]).endswith("END, true)")
        assert duration.args[1] == {"timeout": "1000ms"}
        assert "pg_advisory_xact_lock" in str(lock.args[0])
        session_context.__exit__.assert_called_once()
        session.commit.assert_not_called()
        assert updater._spec_refresh_ids is None
        assert updater._last_fetch_observed_at is None

    def test_incomplete_quantity_fields_do_not_certify_an_active_product(self) -> None:
        """Ignore a tradeable definition missing evidence for its lot size.

        Given: The right product with no contract quantity precision.
        When: The scoped pass checks its proposed observations.
        Then: That product contributes no new evidence.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        raw = _raw_spec("PF_XBTUSD", "XBT")
        raw.pop("contractValueTradePrecision")
        assert not updater._witnessed_known_specs(
            [raw], {"PF_XBTUSD": ("id", "BTC-USD-PERP")}, _REFRESH_AT
        )

    @pytest.mark.parametrize("missing_flag", ["isExpired", "suspended", "postOnly"])
    def test_incomplete_market_flags_do_not_advance_observations(
        self,
        spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]],
        missing_flag: str,
    ) -> None:
        """Keep the original expiry when a Futures spec lacks market status evidence.

        Given: A complete stored contract and a new flexible Futures response with a missing flag.
        When: The scheduled pass attempts to persist the response.
        Then: The scheduler sees a failure and the prior specification keeps its evidence time.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        updater.repository = repo
        updater._last_fetch_observed_at = _REFRESH_AT
        raw = _make_schema(type="flexible_futures", contractValueTradePrecision=4).model_dump(
            by_alias=True
        )
        del raw[missing_flag]

        with pytest.raises(ValueError, match="no usable requested specifications"):
            updater._persist_known_specs([raw], frozenset({ids["BTC-USD-PERP"]}))

        with repo.get_session() as session:
            assert set(session.scalars(select(InstrumentSpecObservationSpan.last_observed_at))) == {
                _SEED_AT
            }

    @pytest.mark.parametrize(
        ("flags", "expected_status"),
        [
            ({"isExpired": True}, "inactive"),
            ({"suspended": True}, "inactive"),
            ({"postOnly": True}, "post_only"),
        ],
    )
    def test_explicit_market_restrictions_remain_usable(
        self, flags: dict[str, bool], expected_status: str
    ) -> None:
        """Accept explicit evidence that a known market is inactive or post-only.

        Given: A known flexible Futures contract with a venue-reported restriction.
        When: The scoped pass checks the product definition.
        Then: The definition can still update the known contract with the restricted status.
        """
        updater = KrakenFuturesSymbolUpdaterService()
        raw = _make_schema(
            type="flexible_futures", contractValueTradePrecision=4, **flags
        ).model_dump(by_alias=True)
        witnessed = updater._witnessed_known_specs(
            [raw], {"PF_XBTUSD": ("id", "BTC-USD-PERP")}, _REFRESH_AT
        )
        assert witnessed["id"].market_status == expected_status

    def test_late_metadata_reply_preserves_a_newer_observation(
        self, spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]]
    ) -> None:
        """Keep the observation written by a catalog updater that finished first.

        Given: A delayed metadata reply that predates the current evidence and differs from it.
        When: Updating the known instrument after that newer observation committed.
        Then: The stored version and observation are preserved.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        updater.repository = repo
        updater._last_fetch_observed_at = _SEED_AT - timedelta(hours=1)
        instrument_id = ids["BTC-USD-PERP"]
        delayed = _raw_spec("PF_XBTUSD", "XBT")
        delayed["tickSize"] = 1.0

        updater._persist_known_specs([delayed], frozenset({instrument_id}))

        with repo.get_session() as session:
            spec = session.scalars(
                select(InstrumentSpec).where(InstrumentSpec.instrument_public_id == instrument_id)
            ).one()
            assert (spec.tick_size, spec.spec_observed_at) == (0.5, _SEED_AT)

    @pytest.mark.parametrize("refreshed_contract_size", [1, 2])
    def test_late_full_catalog_preserves_a_newer_metadata_observation(
        self,
        spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]],
        refreshed_contract_size: int,
    ) -> None:
        """Keep the most recent metadata after a delayed full refresh reaches the writer.

        Given: An older fetched catalog and a metadata pass that committed later evidence first.
        When: The full catalog enters the common writer lock with a conflicting specification.
        Then: Neither a newer version nor a newer span on an unchanged version can be replaced.
        """
        repo, ids = spec_refresh_catalog
        instrument_id = ids["BTC-USD-PERP"]
        delayed = KrakenFuturesSymbolUpdaterService()
        delayed.repository = repo
        delayed._last_fetch_observed_at = _SEED_AT + timedelta(hours=1)
        earlier = _raw_spec("PF_XBTUSD", "XBT")
        earlier["contractSize"] = 3
        newer = KrakenFuturesSymbolUpdaterService()
        newer.repository = repo
        newer._last_fetch_observed_at = _REFRESH_AT
        refreshed = _raw_spec("PF_XBTUSD", "XBT")
        refreshed["contractSize"] = refreshed_contract_size
        newer._persist_known_specs([refreshed], frozenset({instrument_id}))

        delayed._persist_catalog([earlier, _raw_spec("PF_ETHUSD", "ETH")])

        assert delayed._last_update_skipped
        with repo.get_session() as session:
            active = session.scalars(
                select(InstrumentSpec).where(
                    InstrumentSpec.instrument_public_id == instrument_id,
                    InstrumentSpec.known_to == KNOWN_TO_MAX,
                )
            ).one()
            observations = session.scalars(
                select(InstrumentSpecObservationSpan.last_observed_at).where(
                    InstrumentSpecObservationSpan.instrument_public_id == instrument_id
                )
            ).all()
            assert active.contract_size == Decimal(refreshed_contract_size)
            assert max(observations) == _REFRESH_AT
            assert _SEED_AT + timedelta(hours=1) not in observations

    @pytest.mark.asyncio
    @pytest.mark.parametrize("fetch_offset_minutes", [-1, 0, 1])
    async def test_only_newer_full_catalog_can_retire_an_omitted_product(
        self,
        spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]],
        fetch_offset_minutes: int,
    ) -> None:
        """Exclude stale full catalogs from omission handling and publishing.

        Given: A two-product catalog and a metadata pass confirming BTC more recently.
        When: A full catalog that lists only ETH is persisted before returning to the publisher.
        Then: Only a newer fetch can retire BTC, refresh ETH, move the marker and publish.
        """
        repo, ids = spec_refresh_catalog
        newer = KrakenFuturesSymbolUpdaterService()
        newer.repository = repo
        newer._last_fetch_observed_at = _REFRESH_AT
        newer._persist_known_specs(
            [_raw_spec("PF_XBTUSD", "XBT")], frozenset({ids["BTC-USD-PERP"]})
        )
        full = KrakenFuturesSymbolUpdaterService(force=True)
        full.repository = repo
        observed_at = _REFRESH_AT + timedelta(minutes=fetch_offset_minutes)
        full._last_fetch_observed_at = observed_at
        write_time = _REFRESH_AT + timedelta(minutes=30)
        should_skip = fetch_offset_minutes <= 0
        with (
            patch(
                "snapper.application.updaters.symbols.kraken_futures.datetime", wraps=datetime
            ) as clock,
            patch.object(full, "broadcast_cache_invalidation", new_callable=AsyncMock) as publish,
        ):
            clock.now.return_value = write_time
            await full._write_and_publish([_raw_spec("PF_ETHUSD", "ETH")])

        assert full._last_update_skipped is should_skip
        assert publish.await_count == int(not should_skip)
        with repo.get_session() as session:
            btc = session.scalar(
                select(Instrument.symbol_public_id).where(
                    Instrument.public_id == ids["BTC-USD-PERP"]
                )
            )
            channels = set(
                session.scalars(
                    select(SymbolAlias.channel).where(
                        SymbolAlias.symbol_public_id == btc, SymbolAlias.known_to == KNOWN_TO_MAX
                    )
                )
            )
            market_data = session.scalar(
                select(SymbolExchangeCapability.can_market_data).where(
                    SymbolExchangeCapability.symbol_public_id == btc,
                    SymbolExchangeCapability.known_to == KNOWN_TO_MAX,
                )
            )
            eth_evidence = session.scalars(
                select(InstrumentSpecObservationSpan.last_observed_at).where(
                    InstrumentSpecObservationSpan.instrument_public_id == ids["ETH-USD-PERP"]
                )
            ).all()
            marker = session.scalars(select(Setting).where(Setting.known_to == KNOWN_TO_MAX)).one()
            assert channels == ({"ws", "ccxt"} if should_skip else set())
            assert market_data is should_skip
            assert max(eth_evidence) == (_SEED_AT if should_skip else observed_at)
            assert marker.value == (_REFRESH_AT if should_skip else write_time).isoformat()

    def test_spec_requires_a_fetch_observation_before_persisting(
        self, spec_refresh_catalog: tuple[DatabaseRepository, dict[str, str]]
    ) -> None:
        """Refuse to use the database clock as a substitute for fetch time.

        Given: A scheduled write with no recorded source observation.
        When: Persistence is attempted with and without a repository.
        Then: The attempt fails before writing metadata.
        """
        repo, ids = spec_refresh_catalog
        updater = KrakenFuturesSymbolUpdaterService()
        with pytest.raises(RuntimeError, match="no repository or fetch observation"):
            updater._persist_known_specs([], frozenset(ids.values()))
        updater.repository = repo
        with pytest.raises(RuntimeError, match="no repository or fetch observation"):
            updater._persist_known_specs([], frozenset(ids.values()))

    def test_refresh_creates_a_spec_for_an_existing_catalog_identity(self, tmp_path: Path) -> None:
        """Add the first witnessed spec without recreating a known identity.

        Given: A cataloged contract and exchange alias with no stored specification.
        When: A fresh definition arrives for that exact identity.
        Then: A spec appears under the existing ID and no new instrument is created.
        """
        repo = DatabaseRepository(f"sqlite:///{tmp_path / 'kf-fresh-spec.db'}")
        repo.create_all()
        updater = KrakenFuturesSymbolUpdaterService()
        updater.repository = repo
        symbols = [_raw_spec("PF_XBTUSD", "XBT")]
        try:
            with patch.object(updater, "_revise_schema_instrument_spec"):
                updater._persist_catalog(symbols)
            with repo.get_session() as session:
                instrument_id = session.scalars(select(Instrument.public_id)).one()
            updater._last_fetch_observed_at = datetime.now(UTC)
            updater._persist_known_specs(symbols, frozenset({instrument_id}))
            with repo.get_session() as session:
                spec = session.scalars(select(InstrumentSpec)).one()
                assert spec.instrument_public_id == instrument_id
                assert session.scalars(select(Instrument.public_id)).one() == instrument_id
        finally:
            repo.engine.dispose()
