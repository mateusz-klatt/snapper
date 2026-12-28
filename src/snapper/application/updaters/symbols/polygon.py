"""Polygon.io symbol updater service.

Fetches and persists ticker symbols from Polygon.io API (44k+ tickers).
"""

from datetime import UTC
from datetime import datetime
from typing import Any
from typing import cast

from loguru import logger
from sqlalchemy import select
from sqlalchemy.orm import Session

from snapper.application.process_manager.process_parameters import PolygonSymbolUpdaterParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.polygon_cash_profile import PolygonCashProfile
from snapper.application.updaters.symbols.polygon_cash_profile import interpret_polygon_cash_profile
from snapper.application.updaters.symbols.types import PolygonSymbolRecord
from snapper.config.settings import AppSettings
from snapper.core.types import AliasChannelEnum
from snapper.core.types import AssetTypeEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import InstrumentSpec
from snapper.data.models import Symbol
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import InstrumentSpecInput
from snapper.infrastructure.exchanges.implementations.polygon import PolygonExchangeClient


@register_process(
    "polygon_symbol_updater",
    method="start",
    description="Polygon symbol updater",
    priority=11,
    lifecycle=ProcessLifecycleEnum.ONE_SHOT,
    role=ProcessRoleEnum.TASK,
    tags=("maintenance", "symbols", "polygon"),
    parameters_model=PolygonSymbolUpdaterParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class PolygonSymbolUpdaterService(SymbolUpdaterService[PolygonExchangeClient]):
    """Service for updating Polygon symbol mappings from REST API."""

    BATCH_COMMIT_SIZE: int = 1000

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Return default parameters for the Polygon updater service.

        Args:
            settings: Application settings instance.

        Returns:
            Dictionary with default configuration values.
        """
        return {
            "update_threshold_hours": 168,
            "force": False,
            "insert_new": False,
        }

    def __init__(
        self,
        update_threshold_hours: int = 168,
        force: bool = False,
        insert_new: bool = False,
    ) -> None:
        """Initialize the instance.

        Args:
            update_threshold_hours: Hours between updates before refresh is needed.
            force: Whether to force update regardless of threshold.
            insert_new: Whether to insert new symbol mappings not in database.
        """
        super().__init__(update_threshold_hours=update_threshold_hours, force=force)
        self.insert_new = insert_new
        self._polygon_client: PolygonExchangeClient | None = None

    def _create_exchange_client(self) -> PolygonExchangeClient:
        """Create or return cached Polygon exchange client.

        Returns:
            Configured Polygon exchange client instance.
        """
        if self._polygon_client is not None:
            return self._polygon_client
        api_key = self.settings.polygon_api_key
        if not api_key:
            raise ValueError("Polygon API key not configured in settings")
        self._polygon_client = PolygonExchangeClient(
            api_key=api_key,
            symbols_cache_file="data/polygon/reference/symbols.csv",
            cache_ttl_hours=168,
        )
        return self._polygon_client

    def _get_setting_key(self) -> str:
        """Get the settings key for last update timestamp.

        Returns:
            Settings key name for tracking last update time.
        """
        return "polygon_symbols_last_update"

    @staticmethod
    def _split_native_symbol(
        native_symbol: str, symbol_data: PolygonSymbolRecord
    ) -> tuple[str, str | None]:
        """Split a native symbol into base and quote components.

        For pair symbols (containing '-'), splits on the separator.
        For single-ticker symbols, extracts quote from symbol metadata.

        Args:
            native_symbol: Native symbol string.
            symbol_data: Symbol metadata from Polygon API.

        Returns:
            Tuple of (base currency, quote currency or None).
        """
        if "-" in native_symbol:
            base, quote = native_symbol.split("-", 1)
            return base, quote
        currency: str = symbol_data.get("currency_symbol") or symbol_data.get("currency_name", "")
        quote_value: str | None = currency.upper() if currency else None
        return native_symbol, quote_value

    def _determine_polygon_asset_type(self, ticker: str) -> AssetTypeEnum:
        """Determine asset type from Polygon ticker prefix.

        Args:
            ticker: Polygon ticker (e.g., ``X:BTCUSD``, ``C:EURUSD``, ``I:SPX``).

        Returns:
            Asset type string: crypto, forex, index, or equity.
        """
        if ticker.startswith("X:"):
            return AssetTypeEnum.CRYPTO
        if ticker.startswith("C:"):
            return AssetTypeEnum.FOREX
        if ticker.startswith("I:"):
            return AssetTypeEnum.INDEX
        return AssetTypeEnum.EQUITY

    def _upsert_polygon_mapping(
        self,
        session: Any,
        native_symbol: str,
        symbol_data: PolygonSymbolRecord,
        base: str,
        quote: str | None,
        now: datetime,
        stats: dict[str, int],
    ) -> str | None:
        """Insert or update Polygon symbol identity and alias rows.

        When ``insert_new`` is False, only updates aliases for symbols that
        already have a symbol identity row. New symbols are skipped.

        Args:
            session: SQLAlchemy session.
            native_symbol: Native symbol string.
            symbol_data: Exact provider reference record with its ticker.
            base: Base currency code.
            quote: Quote currency code or None.
            now: Current timestamp for created_at/updated_at.
            stats: Mutable stats dict to increment counters.

        Returns:
            The symbol public_id, or None if skipped.
        """
        existing_symbol = session.execute(
            select(Symbol).where(
                Symbol.native_symbol == native_symbol,
                Symbol.timestamp <= now,
                Symbol.known_to > now,
            )
        ).scalar_one_or_none()
        if existing_symbol is None and not self.insert_new:
            stats["skipped"] += 1
            return None
        ticker = symbol_data["ticker"]
        asset_type = self._determine_polygon_asset_type(ticker)
        sid = self._tracker.session_id
        symbol_public_id = self._upsert_symbol(
            session,
            native_symbol,
            base,
            quote,
            asset_type,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("symbols"),
        )
        alias_result = self._upsert_alias(
            session,
            symbol_public_id,
            ExchangeEnum.POLYGON,
            AliasChannelEnum.REST,
            ticker,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("aliases"),
        )
        self._upsert_capability(
            session,
            symbol_public_id,
            ExchangeEnum.POLYGON,
            True,
            False,
            "polygon_updater",
            None,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("capabilities"),
        )
        instrument_public_id = self._ensure_instrument_identity(
            session,
            symbol_public_id,
            ExchangeEnum.POLYGON,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("instruments"),
        )
        self._revise_polygon_profile(
            session,
            instrument_public_id,
            interpret_polygon_cash_profile(symbol_data, base, quote, now),
            now,
        )
        if alias_result == "created":
            stats["inserted"] += 1
        elif alias_result == "updated":
            stats["updated"] += 1
        return symbol_public_id

    def _revise_polygon_profile(
        self,
        session: Session,
        instrument_public_id: str,
        profile: PolygonCashProfile,
        now: datetime,
    ) -> None:
        """Replace the exact source profile under lock and revoke conflicting evidence.

        Args:
            session: Active synchronous catalog transaction.
            instrument_public_id: Exact Polygon source instrument identity.
            profile: Interpretation of the exact record and catalog base/quote.
            now: Current catalog revision time, separate from provider accuracy time.
        """
        resolved_metadata = self._replacement_instrument_metadata(
            profile.metadata,
            instrument_public_id,
        )
        spec = InstrumentSpecInput(
            tick_size=resolved_metadata.tick_size,
            lot_size=resolved_metadata.lot_size,
            min_order_size=resolved_metadata.min_order_size,
            max_order_size=resolved_metadata.max_order_size,
            cost_decimals=resolved_metadata.cost_decimals,
            qty_decimals=resolved_metadata.qty_decimals,
            margin_initial=resolved_metadata.margin_initial,
            position_limit_long=resolved_metadata.position_limit_long,
            position_limit_short=resolved_metadata.position_limit_short,
            status=resolved_metadata.status,
            contract_size=resolved_metadata.contract_size,
            quantity_unit=resolved_metadata.quantity_unit,
            native_order_quantity_unit=resolved_metadata.native_order_quantity_unit,
            contract_payoff_model=resolved_metadata.contract_payoff_model,
            contract_value_currency=resolved_metadata.contract_value_currency,
            settlement_currency=resolved_metadata.settlement_currency,
            spec_source=resolved_metadata.spec_source,
            spec_version=resolved_metadata.spec_version,
            spec_observed_at=resolved_metadata.spec_observed_at,
            unit_certified=resolved_metadata.unit_certified,
            expiry_at=None,
            instrument_kind=profile.instrument_kind,
            funding_type=None,
            funding_frequency_hours=None,
            rollover_rate_long=None,
            rollover_rate_short=None,
            max_funding_rate=None,
        )

        def _resolve_locked(existing: InstrumentSpec | None) -> InstrumentSpecInput | None:
            if existing is None and profile.instrument_kind is None:
                return None
            return spec

        DatabaseRepository.revise_instrument_spec_from_locked_sync(
            session=session,
            instrument_public_id=instrument_public_id,
            provenance=(self._tracker.session_id, self._tracker.next_sequence("specs"), now),
            resolve_spec=_resolve_locked,
            active_only=True,
        )

    def _polygon_sort_key(self, symbol_data: PolygonSymbolRecord) -> str:
        """Return canonical native-symbol sort key for one Polygon record."""
        ticker = symbol_data.get("ticker")
        if not ticker:
            return ""
        return self._match_polygon_to_native(ticker, symbol_data) or ""

    async def _update_database(self, symbols: list[dict[str, Any]]) -> None:
        """Persist the fetched catalog through the shared catalog I/O boundary.

        Args:
            symbols: Raw symbol data received from the exchange.
        """
        await self._run_catalog_io(lambda: self._persist_catalog(symbols))

    def _persist_catalog(self, symbols: list[dict[str, Any]]) -> None:
        """Update database with fetched symbol data.

        Args:
            symbols: List of symbol dictionaries from Polygon API.
        """
        assert self.repository is not None
        records = self._sort_records_by_native_symbol(
            cast(list[PolygonSymbolRecord], symbols),
            self._polygon_sort_key,
        )
        stats = {"updated": 0, "inserted": 0, "skipped": 0}
        now = datetime.now(UTC)
        processed_symbol_public_ids: set[str] = set()
        try:
            with self.repository.get_session() as session:
                if not self._enter_locked_update(session, now):
                    return
                for symbol_data in records:
                    ticker = symbol_data.get("ticker")
                    if not ticker:
                        continue
                    native_symbol = self._match_polygon_to_native(ticker, symbol_data)
                    if not native_symbol:
                        stats["skipped"] += 1
                        continue
                    base, quote = self._split_native_symbol(native_symbol, symbol_data)
                    spid = self._upsert_polygon_mapping(
                        session, native_symbol, symbol_data, base, quote, now, stats
                    )
                    if spid is not None:
                        processed_symbol_public_ids.add(spid)
                    total_processed = stats["updated"] + stats["inserted"]
                    if total_processed % self.BATCH_COMMIT_SIZE == 0 and total_processed > 0:
                        session.flush()
                        logger.info(f"Flushed batch: {stats}")
                deactivated = self._reconcile_capabilities(
                    session,
                    ExchangeEnum.POLYGON,
                    processed_symbol_public_ids,
                    "polygon_updater",
                    now,
                    session_id=self._tracker.session_id,
                    next_sequence_fn=lambda: self._tracker.next_sequence("capabilities"),
                )
                closed_aliases = self._reconcile_aliases(session, ExchangeEnum.POLYGON, now)
                self._finalize_locked_update(session, now)
                session.commit()
                stats["deactivated"] = deactivated
                stats["closed_aliases"] = closed_aliases
                logger.info(f"Polygon update complete: {stats}")
        except Exception as e:
            logger.error(f"Error updating database: {e}")
            raise

    @staticmethod
    def _native_from_currencies(
        base_currency: str | None, quote_currency: str | None
    ) -> str | None:
        """Build native symbol from base and quote currency if both present.

        Args:
            base_currency: Base currency symbol.
            quote_currency: Quote currency symbol.

        Returns:
            Native symbol string or None if either currency is missing.
        """
        if base_currency and quote_currency:
            return f"{base_currency.upper()}-{quote_currency.upper()}"
        return None

    @staticmethod
    def _native_from_crypto_pair(pair: str) -> str | None:
        """Parse crypto pair string (X: prefix removed) into native format.

        Args:
            pair: Ticker string after removing the X: prefix.

        Returns:
            Native symbol or None if pair is too short.
        """
        if len(pair) >= 6:
            return f"{pair[:3].upper()}-{pair[3:6].upper()}"
        return None

    @staticmethod
    def _native_from_forex_pair(pair: str) -> str | None:
        """Parse forex pair string (C: prefix removed) into native format.

        Args:
            pair: Ticker string after removing the C: prefix.

        Returns:
            Native symbol or None if pair length is not exactly 6.
        """
        if len(pair) == 6:
            return f"{pair[:3].upper()}-{pair[3:].upper()}"
        return None

    def _match_polygon_to_native(self, ticker: str, symbol_data: PolygonSymbolRecord) -> str | None:
        """Match Polygon ticker to native symbol format.

        Args:
            ticker: Polygon ticker symbol (e.g., X:BTCUSD, C:EURUSD).
            symbol_data: Symbol metadata from Polygon API.

        Returns:
            Native symbol format or None if no match found.
        """
        base_currency = symbol_data.get("base_currency_symbol")
        quote_currency = symbol_data.get("currency_symbol")
        if ticker.startswith("X:"):
            return self._native_from_currencies(base_currency, quote_currency) or (
                self._native_from_crypto_pair(ticker[2:])
            )
        if ticker.startswith("C:"):
            return self._native_from_currencies(base_currency, quote_currency) or (
                self._native_from_forex_pair(ticker[2:])
            )
        if ticker.startswith("I:"):
            return ticker[2:]
        return ticker
