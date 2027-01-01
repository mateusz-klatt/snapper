"""Kraken Futures symbol updater module.

This module fetches product metadata from the Kraken Futures REST API
and persists symbol mappings, aliases, and exchange capabilities to the
database. Uses metadata-driven mapping (not regex parsing) to construct
native symbols from the ``base``, ``quote``, and ``type`` fields returned
by ``Market.get_instruments()``.

Native symbol format:
    - Perpetual linear:  ``BTC-USD-PERP``
    - Perpetual inverse: ``BTC-USD-PERP-INV``
    - Fixed-maturity linear:  ``BTC-USD-250627``
    - Fixed-maturity inverse: ``BTC-USD-250627-INV``
    - Reference rate:    ``BTC-USD-RR``
    - Index:             ``BTC-USD-IDX``
"""

import hashlib
import json
from collections.abc import Collection
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from typing import Literal
from typing import cast

from loguru import logger
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.orm import Session as SyncSession

from snapper.application.process_manager.process_parameters import SymbolUpdaterParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.stored_catalog import load_stored_catalog
from snapper.application.updaters.symbols.types import InstrumentMetadataInput
from snapper.config.settings import AppSettings
from snapper.core.types import AliasChannelEnum
from snapper.core.types import AssetTypeEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import SymbolMarketDataChannelCapability
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import where_active
from snapper.data.repository import where_open_version
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_instrument
from snapper.infrastructure.exchanges.futures_spec_provenance import FUTURES_SPEC_ETL_VERSION
from snapper.infrastructure.exchanges.futures_spec_provenance import FUTURES_SPEC_SOURCE
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.schemas.kraken_futures import KrakenFuturesInstrumentSchema

_SEQ_KEY_CAPABILITIES = "capabilities"
_RUNTIME_CHANNEL_SOURCE = "kraken_futures_publisher_runtime"
_SPEC_REFRESH_LOCK_TIMEOUT_MS = 1000

_INVERSE_TYPES = frozenset({"futures_inverse"})
_RR_PREFIX = "rr_"
_IN_PREFIX = "in_"

_XBT_TO_BTC = {"XBT": "BTC"}

_CATEGORY_ASSET_TYPES: dict[str, AssetTypeEnum] = {
    "xstocks": AssetTypeEnum.EQUITY,
    "equities": AssetTypeEnum.EQUITY,
    "pre-ipo": AssetTypeEnum.EQUITY,
    "commodities": AssetTypeEnum.COMMODITY,
    "forex": AssetTypeEnum.FOREX,
    "indices": AssetTypeEnum.INDEX,
}


@register_process(
    "kraken_futures_symbol_updater",
    method="start",
    description="Kraken Futures symbol updater",
    priority=15,
    lifecycle=ProcessLifecycleEnum.ONE_SHOT,
    role=ProcessRoleEnum.TASK,
    tags=("maintenance", "symbols", "kraken_futures"),
    parameters_model=SymbolUpdaterParameters,
    enabled=False,
    mode=ProcessModeEnum.THREAD,
)
class KrakenFuturesSymbolUpdaterService(SymbolUpdaterService[KrakenFuturesExchangeClient]):
    """Symbol updater for Kraken Futures exchange.

    Fetches product catalog via ``Market.get_instruments()`` and CCXT
    ``load_markets()``. Constructs native symbols from metadata fields
    (base, quote, type) rather than parsing exchange symbol strings.

    Registered as one-shot task process with 6-hour update threshold.
    """

    def __init__(self, update_threshold_hours: int = 6, force: bool = False) -> None:
        """Initialize the instance.

        Args:
            update_threshold_hours: Hours between updates. Defaults to 6.
            force: If True, bypass the update threshold check.
        """
        super().__init__(update_threshold_hours=update_threshold_hours, force=force)
        self._last_fetch_observed_at: datetime | None = None
        self._spec_refresh_ids: frozenset[str] | None = None

    async def refresh_known_specs(self, instrument_ids: frozenset[str]) -> None:
        """Refresh selected Kraken Futures specifications using fresh REST evidence.

        The scheduler checks freshness before calling. This pass only revises existing
        instrument identities and leaves the full catalog update timestamp untouched.

        Args:
            instrument_ids: Public IDs of the known instruments that need evidence.

        Raises:
            RuntimeError: If a metadata refresh is already running on this instance.
        """
        if not instrument_ids:
            return
        if self._spec_refresh_ids is not None:
            raise RuntimeError("Kraken Futures spec refresh is already running")
        self._spec_refresh_ids = instrument_ids
        try:
            await self.start()
        finally:
            self._spec_refresh_ids = None
            self._last_fetch_observed_at = None

    def should_update(self) -> bool:
        """Use the global threshold only for full catalog runs.

        Returns:
            Whether the full update is due or a scheduler already selected stale specs.
        """
        return self._spec_refresh_ids is not None or super().should_update()

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters.

        Args:
            settings: Application settings.

        Returns:
            Dictionary with update threshold and force flag.
        """
        return {"update_threshold_hours": 6, "force": False}

    def _create_exchange_client(self) -> KrakenFuturesExchangeClient:
        """Create exchange client for fetching instruments.

        Returns:
            KrakenFuturesExchangeClient configured for REST access.
        """
        return KrakenFuturesExchangeClient()

    def _get_setting_key(self) -> str:
        """Return the database setting key for last update timestamp.

        Returns:
            Setting key string for Kraken Futures symbol updater.
        """
        return "kraken_futures_symbols_last_update"

    async def _fetch_symbols(
        self,
        client: KrakenFuturesExchangeClient,
    ) -> list[dict[str, Any]]:
        """Fetch instruments and record catalog fetch time for observation spans."""
        symbols = await super()._fetch_symbols(client)
        self._last_fetch_observed_at = datetime.now(UTC)
        return symbols

    async def _update_database(self, symbols: list[dict[str, Any]]) -> None:
        """Persist the fetched catalog through the shared catalog I/O boundary.

        Args:
            symbols: Raw symbol data received from the exchange.
        """
        await self._run_catalog_io(lambda: self._persist_catalog(symbols))

    async def _write_and_publish(self, symbols: list[dict[str, Any]]) -> None:
        """Publish full catalog changes and keep metadata-only writes separate."""
        instrument_ids = self._spec_refresh_ids
        if instrument_ids is None:
            await super()._write_and_publish(symbols)
            return
        await self._run_catalog_io(lambda: self._persist_known_specs(symbols, instrument_ids))

    def _persist_known_specs(
        self, symbols: list[dict[str, Any]], instrument_ids: frozenset[str]
    ) -> None:
        """Write witnessed definitions under the ordinary catalog transaction lock.

        Bound the PostgreSQL wait so a competing writer lets the scheduler retry.
        Closing the session rolls back a failed attempt and clears the local setting.
        """
        repository = self.repository
        observed_at = self._last_fetch_observed_at
        if repository is None or observed_at is None:
            raise RuntimeError("Kraken Futures spec refresh has no repository or fetch observation")
        with repository.get_session() as session:
            DatabaseRepository.acquire_symbol_updater_lock_sync(
                session, lock_timeout_ms=_SPEC_REFRESH_LOCK_TIMEOUT_MS
            )
            now = datetime.now(UTC)
            targets = self._known_spec_targets(session, instrument_ids, now)
            witnessed = self._witnessed_known_specs(symbols, targets, observed_at)
            if not witnessed:
                raise ValueError(
                    "Kraken Futures catalog supplied no usable requested specifications"
                )
            observations = _stored_spec_observations(session, witnessed.keys())
            for instrument_id, schema in witnessed.items():
                latest = observations.get(instrument_id)
                if latest is None or observed_at > latest:
                    self._revise_schema_instrument_spec(
                        session, instrument_id, schema, now, observed_at
                    )
            session.commit()

    @staticmethod
    def _known_spec_targets(
        session: SyncSession, instrument_ids: frozenset[str], now: datetime
    ) -> dict[str, tuple[str, str]]:
        """Map current WS product identities to a known venue instrument and native symbol."""
        records = session.execute(
            select(SymbolAlias.exchange_symbol, Instrument.public_id, Symbol.native_symbol)
            .select_from(Instrument)
            .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
            .join(SymbolAlias, SymbolAlias.symbol_public_id == Symbol.public_id)
            .where(
                Instrument.public_id.in_(instrument_ids),
                Instrument.exchange == ExchangeEnum.KRAKEN_FUTURES,
                SymbolAlias.exchange == ExchangeEnum.KRAKEN_FUTURES,
                SymbolAlias.channel == AliasChannelEnum.WS,
                *where_active(Instrument, now),
                *where_active(Symbol, now),
                *where_active(SymbolAlias, now),
            )
        )
        return {
            alias: (instrument_id, native_symbol) for alias, instrument_id, native_symbol in records
        }

    def _witnessed_known_specs(
        self,
        symbols: list[dict[str, Any]],
        targets: dict[str, tuple[str, str]],
        observed_at: datetime,
    ) -> dict[str, KrakenFuturesInstrumentSchema]:
        """Keep only complete definitions that agree with the stored product identity."""
        requested: dict[str, tuple[str, dict[str, Any]]] = {}
        for raw in symbols:
            alias = raw.get("symbol")
            if not isinstance(alias, str) or alias not in targets:
                continue
            instrument_id, native_symbol = targets[alias]
            if instrument_id in requested:
                raise ValueError(
                    "Kraken Futures catalog supplied duplicate requested specifications"
                )
            requested[instrument_id] = (native_symbol, raw)
        witnessed: dict[str, KrakenFuturesInstrumentSchema] = {}
        for instrument_id, (native_symbol, raw) in requested.items():
            schema = self._validate_instrument_schema(raw)
            if schema is None or _build_native_symbol(schema) != native_symbol:
                continue
            if schema.market_status == "unknown":
                continue
            if schema.tradeable and not _instrument_metadata(schema, observed_at).unit_certified:
                continue
            witnessed[instrument_id] = schema
        return witnessed

    def _persist_catalog(self, symbols: list[dict[str, Any]]) -> None:
        """Persist Kraken Futures symbol catalog to the database.

        Each tradeable instrument produces one symbol row, one WS alias
        one CCXT alias (if available), and a capability row with
        ``can_trade=False`` and
        ``can_market_data=True``.
        Non-tradeable instruments are skipped.

        A complete catalog can retire products omitted from its receipt, so it
        must be newer than the existing contract observations before any writes.

        Args:
            symbols: List of raw instrument dicts from Kraken Futures API.
        """
        if self.repository is None:
            raise RuntimeError("Repository not initialized")
        created_count = 0
        skipped_count = 0
        try:
            with self.repository.get_session() as session:
                processed_symbol_public_ids: set[str] = set()
                if not self._enter_locked_update(session, datetime.now(UTC)):
                    return
                now = datetime.now(UTC)
                observed_at = self._last_fetch_observed_at or now
                observations = _stored_spec_observations(session)
                if any(latest >= observed_at for latest in observations.values()):
                    self._last_update_skipped = True
                    logger.info(
                        "Skipping Kraken Futures catalog: a contract observation is already "
                        "at least as recent as the fetched catalog"
                    )
                    return
                load_stored_catalog(session, ExchangeEnum.KRAKEN_FUTURES, now)
                validated_schemas: list[KrakenFuturesInstrumentSchema] = []
                for raw_instrument in symbols:
                    validated = self._validate_instrument_schema(raw_instrument)
                    if validated is None:
                        skipped_count += 1
                        continue
                    validated_schemas.append(validated)
                ordered_schemas = self._sort_records_by_native_symbol(
                    validated_schemas,
                    self._futures_native_sort_key,
                )
                for schema in ordered_schemas:
                    symbol_public_id = self._persist_instrument_schema(
                        session,
                        schema,
                        now,
                        observed_at,
                    )
                    if symbol_public_id is None:
                        skipped_count += 1
                        continue

                    processed_symbol_public_ids.add(symbol_public_id)
                    created_count += 1

                deactivated = self._reconcile_capabilities(
                    session,
                    ExchangeEnum.KRAKEN_FUTURES,
                    processed_symbol_public_ids,
                    "kraken_futures_updater",
                    now,
                    session_id=self._tracker.session_id,
                    next_sequence_fn=lambda: self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
                )
                closed_aliases = self._reconcile_aliases(session, ExchangeEnum.KRAKEN_FUTURES, now)
                closed_channel_capabilities = self._close_runtime_trade_channel_capabilities(
                    session,
                    processed_symbol_public_ids,
                    now,
                )
                self._finalize_locked_update(session, now)
                session.commit()
                logger.info(
                    f"Kraken Futures update complete: {created_count} processed, "
                    f"{skipped_count} skipped, {deactivated} deactivated, "
                    f"{closed_aliases} aliases closed, "
                    f"{closed_channel_capabilities} trade channel rows reopened "
                    f"(total: {len(symbols)})"
                )
        except Exception as e:
            logger.error(f"Error updating Kraken Futures database: {e}")
            raise
        finally:
            self._last_fetch_observed_at = None

    @staticmethod
    def _close_runtime_trade_channel_capabilities(
        session: SyncSession,
        active_symbol_public_ids: set[str],
        now: datetime,
    ) -> int:
        """Close runtime-learned trade denials for current market-data symbols."""
        if not active_symbol_public_ids:
            return 0
        active_market_data_symbols = select(SymbolExchangeCapability.symbol_public_id).where(
            SymbolExchangeCapability.exchange == ExchangeEnum.KRAKEN_FUTURES,
            SymbolExchangeCapability.can_market_data.is_(True),
            SymbolExchangeCapability.timestamp <= now,
            SymbolExchangeCapability.known_to > now,
        )
        result = session.execute(
            update(SymbolMarketDataChannelCapability)
            .where(
                SymbolMarketDataChannelCapability.exchange == ExchangeEnum.KRAKEN_FUTURES,
                SymbolMarketDataChannelCapability.channel == "trade",
                SymbolMarketDataChannelCapability.can_market_data.is_(False),
                SymbolMarketDataChannelCapability.source == _RUNTIME_CHANNEL_SOURCE,
                SymbolMarketDataChannelCapability.timestamp <= now,
                SymbolMarketDataChannelCapability.known_to > now,
                SymbolMarketDataChannelCapability.symbol_public_id.in_(active_symbol_public_ids),
                SymbolMarketDataChannelCapability.symbol_public_id.in_(active_market_data_symbols),
            )
            .values(known_to=now)
        )
        rowcount = getattr(result, "rowcount", None)
        closed = rowcount if isinstance(rowcount, int) and rowcount > 0 else 0
        if closed:
            logger.info(
                "Kraken Futures reopened {} runtime trade channel capability row(s)", closed
            )
        return closed

    @classmethod
    def _futures_native_sort_key(cls, schema: KrakenFuturesInstrumentSchema) -> str:
        """Return canonical native-symbol sort key for one validated futures schema."""
        symbol_metadata = cls._resolve_symbol_metadata(schema)
        return symbol_metadata[0] if symbol_metadata is not None else ""

    def _validate_instrument_schema(
        self,
        raw_instrument: dict[str, Any],
    ) -> KrakenFuturesInstrumentSchema | None:
        """Validate one raw Kraken Futures instrument payload."""
        try:
            return KrakenFuturesInstrumentSchema.model_validate(raw_instrument)
        except Exception as exc:
            logger.warning(
                f"Skipping invalid instrument: {raw_instrument.get('symbol', '?')}: {exc}"
            )
            return None

    def _persist_instrument_schema(
        self,
        session: Any,
        schema: KrakenFuturesInstrumentSchema,
        now: datetime,
        observed_at: datetime | None = None,
    ) -> str | None:
        """Persist one validated instrument and return its symbol public ID."""
        symbol_metadata = self._resolve_symbol_metadata(schema)
        if symbol_metadata is None:
            logger.debug(f"Skipping unmappable instrument: {schema.symbol}")
            return None

        native, base, quote, asset_type = symbol_metadata
        symbol_public_id = self._upsert_symbol(
            session,
            native,
            base,
            quote,
            asset_type,
            now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("symbols"),
        )
        self._upsert_symbol_aliases(session, symbol_public_id, schema, now)
        self._upsert_capability(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN_FUTURES,
            True,
            False,
            "kraken_futures_updater",
            None,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
        )
        instrument_public_id = self._ensure_instrument_identity(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN_FUTURES,
            now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("instruments"),
        )
        self._revise_schema_instrument_spec(
            session, instrument_public_id, schema, now, observed_at or now
        )
        return symbol_public_id

    @staticmethod
    def _resolve_symbol_metadata(
        schema: KrakenFuturesInstrumentSchema,
    ) -> tuple[str, str, str, AssetTypeEnum] | None:
        """Resolve the native symbol and normalized identity fields."""
        native = _build_native_symbol(schema)
        if native is None:
            return None
        return (
            native,
            _normalize_currency(schema.base or ""),
            _normalize_currency(schema.quote or ""),
            _classify_asset_type(schema),
        )

    def _upsert_symbol_aliases(
        self,
        session: Any,
        symbol_public_id: str,
        schema: KrakenFuturesInstrumentSchema,
        now: datetime,
    ) -> None:
        """Persist the WS alias and optional CCXT alias for one symbol."""
        self._upsert_alias(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN_FUTURES,
            AliasChannelEnum.WS,
            schema.symbol,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("aliases"),
        )
        ccxt_symbol = _build_ccxt_symbol(schema)
        if ccxt_symbol is None:
            return
        self._upsert_alias(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN_FUTURES,
            AliasChannelEnum.CCXT,
            ccxt_symbol,
            now,
            self._tracker.session_id,
            self._tracker.next_sequence("aliases"),
        )

    def _revise_schema_instrument_spec(
        self,
        session: Any,
        instrument_public_id: str,
        schema: KrakenFuturesInstrumentSchema,
        now: datetime,
        observed_at: datetime,
    ) -> None:
        """Persist instrument spec fields derived from the Kraken catalog."""
        (
            expiry_at,
            kind,
            funding_type,
            funding_frequency_hours,
            max_funding_rate,
            metadata,
        ) = self._instrument_spec_fields(schema, observed_at)
        self._revise_instrument_spec(
            session,
            instrument_public_id,
            now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("specs"),
            expiry_at=expiry_at,
            instrument_kind=kind,
            funding_type=funding_type,
            funding_frequency_hours=funding_frequency_hours,
            max_funding_rate=max_funding_rate,
            metadata=metadata,
        )

    @staticmethod
    def _instrument_spec_fields(
        schema: KrakenFuturesInstrumentSchema,
        observed_at: datetime | None = None,
    ) -> tuple[
        datetime | None,
        str,
        str | None,
        int | None,
        float | None,
        InstrumentMetadataInput,
    ]:
        """Build the instrument spec fields derived from exchange metadata."""
        expiry_at = _parse_expiry_datetime(schema)
        metadata = _instrument_metadata(schema, observed_at or datetime.now(UTC))
        if schema.last_trading_time:
            return expiry_at, "future", None, None, None, metadata
        return expiry_at, "perpetual", "perpetual_funding", 1, 0.0025, metadata


def _stored_spec_observations(
    session: SyncSession, instrument_ids: Collection[str] | None = None
) -> dict[str, datetime]:
    """Read the latest observations of open Futures specs after acquiring the catalog lock."""
    specs = InstrumentSpec
    spans = InstrumentSpecObservationSpan
    latest = (
        select(spans.last_observed_at)
        .where(
            spans.instrument_public_id == specs.instrument_public_id,
            spans.spec_public_id == specs.public_id,
            spans.spec_timestamp == specs.timestamp,
        )
        .order_by(spans.last_observed_at.desc())
        .limit(1)
        .scalar_subquery()
    )
    statement = (
        select(specs.instrument_public_id, specs.spec_observed_at, latest)
        .join(Instrument, Instrument.public_id == specs.instrument_public_id)
        .where(
            Instrument.exchange == ExchangeEnum.KRAKEN_FUTURES,
            where_open_version(Instrument),
            where_open_version(specs),
            specs.spec_observed_at.is_not(None),
        )
    )
    if instrument_ids is not None:
        statement = statement.where(specs.instrument_public_id.in_(instrument_ids))
    return {
        instrument_id: cast(datetime, span or stored)
        for instrument_id, stored, span in session.execute(statement)
    }


def _positive_decimal(value: object) -> Decimal | None:
    """Parse one finite positive catalog number through its string representation."""
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation, ValueError:
        return None
    if not parsed.is_finite() or parsed <= 0:
        return None
    return parsed


def _integral_position_limit(value: object) -> int | None:
    """Return a positive integral position limit without relabeling it as an order limit."""
    parsed = _positive_decimal(value)
    if parsed is None or parsed != parsed.to_integral_value():
        return None
    return int(parsed)


def _optional_decimal_string(value: Decimal | None) -> str | None:
    """Render an optional decimal without changing its precision."""
    return str(value) if value is not None else None


def _optional_decimal_float(value: Decimal | None) -> float | None:
    """Convert an optional validated decimal to its storage float."""
    return float(value) if value is not None else None


def _futures_order_steps(
    schema: KrakenFuturesInstrumentSchema,
) -> tuple[Decimal | None, Decimal | None, int | None]:
    """Resolve verified quantity steps and decimals without a multiplier fallback."""
    try:
        descriptor = parse_kraken_futures_instrument(schema.model_dump(by_alias=True))
        return (
            _positive_decimal(descriptor.qty_increment),
            _positive_decimal(descriptor.qty_min),
            descriptor.qty_precision,
        )
    except InvalidOperation, ValueError:
        return None, None, None


def _contract_payoff_fields(
    schema: KrakenFuturesInstrumentSchema,
) -> tuple[Literal["linear", "inverse"] | None, str | None, str | None]:
    """Resolve contract P&L denomination from explicit venue fields only.

    Flexible futures are quoted in base-asset quantities and currently publish
    a unit multiplier. A different flexible multiplier has no validated unit
    interpretation here, so monetary evidence remains unknown in that case.
    The settlement denomination precedes any account-level profit payout conversion.
    """
    if (
        schema.type not in {"futures_vanilla", "futures_inverse", "flexible_futures"}
        or schema.base is None
        or schema.quote is None
    ):
        return None, None, None
    if schema.type == "flexible_futures" and _positive_decimal(schema.contract_size) != Decimal(1):
        return None, None, None
    base = _normalize_currency(schema.base.strip())
    quote = _normalize_currency(schema.quote.strip())
    if not base or not quote:
        return None, None, None
    if schema.type == "futures_inverse":
        return "inverse", quote, base
    return "linear", base, quote


def _native_order_quantity_unit(
    schema: KrakenFuturesInstrumentSchema,
) -> Literal["base_asset", "contract_count"] | None:
    """Resolve native order units from verified source types without renaming internal units.

    Flexible futures order quantity is denominated in the base asset. Only the
    currently documented unit multiplier is supported. Explicit vanilla and
    inverse definitions use contract quantities; an unknown source type never
    acquires a quantity interpretation from its symbol spelling.
    """
    if schema.type in {"futures_vanilla", "futures_inverse"}:
        return "contract_count"
    if schema.type == "flexible_futures" and _positive_decimal(schema.contract_size) == Decimal(1):
        return "base_asset"
    return None


def _instrument_metadata(
    schema: KrakenFuturesInstrumentSchema,
    observed_at: datetime,
) -> InstrumentMetadataInput:
    """Build one atomic metadata observation from a validated futures definition."""
    tick_decimal = _positive_decimal(schema.tick_size)
    contract_decimal = _positive_decimal(schema.contract_size)
    lot_decimal, min_order_decimal, qty_decimals = _futures_order_steps(schema)
    margin_decimal = None
    if schema.margin_levels:
        margin_decimal = _positive_decimal(schema.margin_levels[0].initial_margin)
    position_limit = _integral_position_limit(schema.max_position_size)
    status = schema.market_status
    payoff_model, contract_currency, settlement_currency = _contract_payoff_fields(schema)
    native_quantity_unit = _native_order_quantity_unit(schema)
    is_reference = schema.symbol.lower().startswith((_RR_PREFIX, _IN_PREFIX))
    complete = all(
        value is not None
        for value in (
            tick_decimal,
            contract_decimal,
            lot_decimal,
            min_order_decimal,
            qty_decimals,
            native_quantity_unit,
        )
    )
    version_payload = {
        "symbol": schema.symbol,
        "type": schema.type,
        "tick_size": _optional_decimal_string(tick_decimal),
        "lot_size": _optional_decimal_string(lot_decimal),
        "min_order_size": _optional_decimal_string(min_order_decimal),
        "contract_size": _optional_decimal_string(contract_decimal),
        "contract_payoff_model": payoff_model,
        "contract_value_currency": contract_currency,
        "settlement_currency": settlement_currency,
        "native_order_quantity_unit": native_quantity_unit,
        "qty_decimals": qty_decimals,
        "margin_initial": _optional_decimal_string(margin_decimal),
        "position_limit": position_limit,
        "status": status,
        "tradeable": schema.tradeable,
        "is_expired": schema.is_expired,
        "suspended": schema.suspended,
        "post_only": schema.post_only,
    }
    content = json.dumps(version_payload, sort_keys=True, separators=(",", ":"))
    version = f"{FUTURES_SPEC_ETL_VERSION}:{hashlib.sha256(content.encode()).hexdigest()}"
    return InstrumentMetadataInput(
        tick_size=_optional_decimal_float(tick_decimal),
        lot_size=_optional_decimal_float(lot_decimal),
        min_order_size=_optional_decimal_float(min_order_decimal),
        max_order_size=None,
        cost_decimals=None,
        qty_decimals=qty_decimals,
        margin_initial=_optional_decimal_float(margin_decimal),
        position_limit_long=position_limit,
        position_limit_short=position_limit,
        status=status,
        contract_size=contract_decimal,
        quantity_unit="contract_count",
        native_order_quantity_unit=native_quantity_unit,
        spec_source=FUTURES_SPEC_SOURCE,
        spec_version=version,
        spec_observed_at=observed_at,
        unit_certified=schema.tradeable and not is_reference and complete,
        contract_payoff_model=payoff_model,
        contract_value_currency=contract_currency,
        settlement_currency=settlement_currency,
    )


def _parse_expiry_datetime(schema: KrakenFuturesInstrumentSchema) -> datetime | None:
    """Parse expiry as full datetime from last_trading_time field.

    Args:
        schema: Validated instrument schema.

    Returns:
        Expiry datetime in UTC, or None for perpetuals.
    """
    ltt = schema.last_trading_time
    if not ltt:
        return None
    try:
        return datetime.fromisoformat(ltt.replace("Z", "+00:00"))
    except ValueError, AttributeError:
        logger.warning(f"Failed to parse last_trading_time '{ltt}' for {schema.symbol}")
        return None


def _normalize_currency(raw: str) -> str:
    """Normalize currency code (e.g., XBT -> BTC).

    Args:
        raw: Raw currency code from exchange metadata.

    Returns:
        Normalized uppercase currency code.
    """
    upper = raw.upper()
    return _XBT_TO_BTC.get(upper, upper)


def _build_native_symbol(schema: KrakenFuturesInstrumentSchema) -> str | None:
    """Build native symbol from instrument metadata.

    Uses the ``base``, ``quote``, ``type``, and ``symbol`` fields to
    construct a Snapper-native symbol. Returns None if metadata is
    insufficient for mapping.

    Args:
        schema: Validated instrument schema.

    Returns:
        Native symbol string, or None if unmappable.
    """
    if not schema.base or not schema.quote:
        return None

    base = _normalize_currency(schema.base)
    quote = _normalize_currency(schema.quote)
    product_type = schema.type

    symbol_lower = schema.symbol.lower()
    if symbol_lower.startswith(_RR_PREFIX):
        return f"{base}-{quote}-RR"
    if symbol_lower.startswith(_IN_PREFIX):
        return f"{base}-{quote}-IDX"

    is_inverse = product_type in _INVERSE_TYPES
    is_perpetual = not schema.last_trading_time

    if is_perpetual:
        suffix = "PERP-INV" if is_inverse else "PERP"
        return f"{base}-{quote}-{suffix}"

    expiry = _extract_expiry(schema)
    if expiry:
        suffix = f"{expiry}-INV" if is_inverse else expiry
        return f"{base}-{quote}-{suffix}"

    return None


def _extract_expiry(schema: KrakenFuturesInstrumentSchema) -> str | None:
    """Extract expiry date string from instrument metadata.

    Uses ``last_trading_time`` field (ISO 8601) to derive a ``YYMMDD``
    expiry suffix.

    Args:
        schema: Validated instrument schema.

    Returns:
        Expiry string in ``YYMMDD`` format, or None if not available.
    """
    ltt = schema.last_trading_time
    if not ltt:
        return None
    try:
        dt = datetime.fromisoformat(ltt.replace("Z", "+00:00"))
        return dt.strftime("%y%m%d")
    except ValueError, AttributeError:
        return None


def _classify_asset_type(schema: KrakenFuturesInstrumentSchema) -> AssetTypeEnum:
    """Classify published product categories while preserving legacy feed semantics.

    Reference-rate and index feeds remain INDEX before product-category mapping.
    Recognized categories override the broad tradfi flag. Missing or unknown
    categories retain the legacy flag-based fallback; no class is inferred from
    an ordinary product ticker, contract type or token suffix. Classification
    establishes neither execution readiness nor legal ownership of an underlying.

    Args:
        schema: Validated instrument schema with the venue's category metadata.

    Returns:
        The mapped catalog asset class or its compatible legacy fallback.
    """
    symbol_lower = schema.symbol.lower()
    if symbol_lower.startswith(_RR_PREFIX) or symbol_lower.startswith(_IN_PREFIX):
        return AssetTypeEnum.INDEX
    category = (schema.category or "").strip().casefold()
    if mapped := _CATEGORY_ASSET_TYPES.get(category):
        return mapped
    return AssetTypeEnum.INDEX if schema.tradfi else AssetTypeEnum.CRYPTO


def _build_ccxt_symbol(schema: KrakenFuturesInstrumentSchema) -> str | None:
    """Build CCXT symbol from instrument metadata.

    Only perpetual futures get a CCXT alias because dated futures
    share the same ``BASE/QUOTE:SETTLE`` format and would collide
    on the unique alias constraint.

    Linear perpetual: BASE/QUOTE:QUOTE (e.g., BTC/USD:USD).
    Inverse perpetual: BASE/QUOTE:BASE (e.g., BTC/USD:BTC).

    Args:
        schema: Validated instrument schema.

    Returns:
        CCXT symbol string, or None for dated futures and non-tradeable products.
    """
    if not schema.base or not schema.quote:
        return None
    if schema.last_trading_time:
        return None
    symbol_lower = schema.symbol.lower()
    if symbol_lower.startswith(_RR_PREFIX) or symbol_lower.startswith(_IN_PREFIX):
        return None
    base = _normalize_currency(schema.base)
    quote = _normalize_currency(schema.quote)
    settle = base if schema.type in _INVERSE_TYPES else quote
    return f"{base}/{quote}:{settle}"
