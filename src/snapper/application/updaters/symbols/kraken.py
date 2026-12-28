"""Kraken symbol updater module.

This module provides symbol updates for Kraken exchange.
It fetches trading pairs via both REST API and WebSocket verification,
including support for tokenized assets.
"""

import asyncio
import hashlib
import inspect
import json
import math
from collections.abc import Mapping
from contextlib import aclosing
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from typing import TypedDict
from typing import cast

from loguru import logger
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session as SyncSession

from snapper.application.portfolio.spot_precision_certification import KRAKEN_INSTRUMENT_SPEC_SOURCE
from snapper.application.portfolio.spot_precision_certification import (
    kraken_instrument_precision_version,
)
from snapper.application.process_manager.process_parameters import SymbolUpdaterParameters
from snapper.application.process_manager.registry import register_process
from snapper.application.updaters.symbols.base import PRESERVE_EXISTING
from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.kraken_alias_transfer import AliasClaims
from snapper.application.updaters.symbols.kraken_alias_transfer import KrakenAliasWrite
from snapper.application.updaters.symbols.kraken_alias_transfer import retire_transferred_alias
from snapper.application.updaters.symbols.stored_catalog import forget_rollover_rates
from snapper.application.updaters.symbols.stored_catalog import load_stored_catalog
from snapper.application.updaters.symbols.stored_catalog import stored_rollover_rates
from snapper.application.updaters.symbols.stored_catalog import upsert_unless_stored
from snapper.application.updaters.symbols.types import InstrumentMetadataInput
from snapper.application.updaters.symbols.types import KrakenSymbolRecord
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import AliasChannelEnum
from snapper.core.types import AssetTypeEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import UpsertResult
from snapper.data.models import FundingRate
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import Scd2UpsertSpec
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_rest_egress import ccxt_proxy_target
from snapper.infrastructure.exchanges.tokenized_spec_provenance import TOKENIZED_MAX_DECIMALS
from snapper.infrastructure.exchanges.tokenized_spec_provenance import TOKENIZED_SPEC_ETL_VERSION
from snapper.infrastructure.exchanges.tokenized_spec_provenance import TOKENIZED_SPEC_SOURCE
from snapper.infrastructure.symbols.mapper import make_native_symbol

_SEQ_KEY_CAPABILITIES = "capabilities"
_SEQ_KEY_FUNDING = "funding_rates"
_TOKENIZED_NOT_READY_REASON = "Tokenized asset requires online status and complete order metadata"
_TOKENIZED_ACCOUNTING_REASON = (
    "Tokenized asset unit and corporate-action rebase accounting is not integrated"
)

_VERIFICATION_BASE_TIMEOUT_SECONDS = 5.0
_VERIFICATION_SECONDS_PER_SYMBOL = 0.010
_VERIFICATION_MAX_TIMEOUT_SECONDS = 30.0
_VERIFICATION_RETRY_BACKOFF_SECONDS = 2.0
_VERIFICATION_THRESHOLD = 0.95

_SPOT_ROLLOVER_RATE_LONG = 0.00025
_SPOT_ROLLOVER_RATE_SHORT = 0.00010
SPOT_ROLLOVER_RATES_EPOCH = datetime(2026, 1, 1, tzinfo=UTC)

_BTNL_WIRE_SUFFIX = ":BTNL"
_BTNL_NATIVE_SUFFIX = "-BTNL"
_BTNL_CAPABILITY_REASON = (
    "Kraken WS relay of Bitnomial spot venue (CFTC-regulated US DCM) — market data "
    "only; direct Bitnomial order route not integrated"
)
_BTNL_DISCOVERY_WINDOW_SECONDS = 90.0

_BTNL_REST_IDENTITY_ENABLED: bool = True
"""Item C4 of the Kraken catalog spec: Bitnomial relays get a Kraken REST alias.

Setting this to False is the reviewed rollback of C4. The next updater run
then closes each Bitnomial product's Kraken REST alias, plain SCD2 close and
nothing else, while its WebSocket alias and market-data capability stay.
"""


class _KrakenPairInfo(TypedDict, total=False):
    """Normalized Kraken REST pair fields used before native-symbol mapping."""

    base: str
    quote: str
    ccxt_symbol: str | None
    asset_class: str
    margin: str
    metadata: InstrumentMetadataInput
    min_notional: float | None
    wsname: str | None


class _KrakenExtractedPair(_KrakenPairInfo):
    """CCXT pair extraction result including its Kraken REST identifier."""

    rest_id: str


def _positive_decimal(value: object) -> Decimal | None:
    """Parse a finite positive venue number without a float-to-Decimal conversion."""
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation, ValueError:
        return None
    if not parsed.is_finite() or parsed <= 0:
        return None
    return parsed


def _precision_decimals(value: object) -> int | None:
    """Derive decimal places from a finite non-negative CCXT precision increment."""
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation, ValueError:
        return None
    if not parsed.is_finite() or parsed < 0:
        return None
    exponent = cast(int, parsed.normalize().as_tuple().exponent)
    return max(0, -exponent)


def _amount_limit(market: dict[str, Any], key: str) -> float | None:
    """Read one positive CCXT amount limit from the external market payload."""
    limits = market.get("limits")
    if not isinstance(limits, dict):
        return None
    amount = limits.get("amount")
    if not isinstance(amount, dict):
        return None
    parsed = _positive_decimal(amount.get(key))
    return float(parsed) if parsed is not None else None


def _spot_metadata(market: dict[str, Any], observed_at: datetime) -> InstrumentMetadataInput:
    """Build the atomic spot metadata block from one CCXT market definition."""
    precision = market.get("precision")
    price_precision = precision.get("price") if isinstance(precision, dict) else None
    amount_precision = precision.get("amount") if isinstance(precision, dict) else None
    cost_precision = precision.get("cost") if isinstance(precision, dict) else None
    tick_decimal = _positive_decimal(price_precision)
    lot_decimal = _positive_decimal(amount_precision)
    min_order_size = _amount_limit(market, "min")
    max_order_size = _amount_limit(market, "max")
    cost_decimals = _precision_decimals(cost_precision)
    qty_decimals = _precision_decimals(amount_precision)
    active = market.get("active")
    status = None
    if active is True:
        status = "active"
    elif active is False:
        status = "inactive"
    version = kraken_instrument_precision_version(
        tick_size=tick_decimal,
        lot_size=lot_decimal,
        min_order_size=min_order_size,
        max_order_size=max_order_size,
        cost_decimals=cost_decimals,
        qty_decimals=qty_decimals,
        status=status,
        quantity_unit="base_asset",
    )
    return InstrumentMetadataInput(
        tick_size=float(tick_decimal) if tick_decimal is not None else None,
        lot_size=float(lot_decimal) if lot_decimal is not None else None,
        min_order_size=min_order_size,
        max_order_size=max_order_size,
        cost_decimals=cost_decimals,
        qty_decimals=qty_decimals,
        margin_initial=None,
        position_limit_long=None,
        position_limit_short=None,
        status=status,
        contract_size=None,
        quantity_unit="base_asset",
        spec_source=KRAKEN_INSTRUMENT_SPEC_SOURCE,
        spec_version=version,
        spec_observed_at=observed_at,
        unit_certified=False,
        native_order_quantity_unit="base_asset",
    )


def _rest_decimal_places(value: object) -> int | None:
    """Accept only bounded integer precision reported by the REST catalog."""
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 0 <= value <= TOKENIZED_MAX_DECIMALS
    ):
        return None
    return value


def _rest_quantum(value: object) -> Decimal | None:
    """Convert an authoritative decimal-place count into its exact increment."""
    precision = _rest_decimal_places(value)
    return Decimal(1).scaleb(-precision) if precision is not None else None


def _rest_positive_number(value: object) -> float | None:
    """Retain only positive catalog values representable in persisted float fields."""
    parsed = _positive_decimal(value)
    if parsed is None:
        return None
    result = float(parsed)
    return result if math.isfinite(result) and result > 0 else None


def _tokenized_metadata(
    pair_data: dict[str, Any], observed_at: datetime
) -> InstrumentMetadataInput:
    """Preserve direct tokenized REST precision without granting unit certification."""
    tick = _rest_positive_number(pair_data.get("tick_size"))
    if "tick_size" not in pair_data:
        tick = _rest_positive_number(_rest_quantum(pair_data.get("pair_decimals")))
    lot = _rest_quantum(pair_data.get("lot_decimals"))
    minimum = _rest_positive_number(pair_data.get("ordermin"))
    cost_decimals = _rest_decimal_places(pair_data.get("cost_decimals"))
    qty_decimals = _rest_decimal_places(pair_data.get("lot_decimals"))
    status = pair_data.get("status")
    status = status if isinstance(status, str) else None
    version_payload = {
        "tick_size": tick,
        "lot_size": str(lot) if lot is not None else None,
        "ordermin": minimum,
        "costmin": _rest_positive_number(pair_data.get("costmin")),
        "cost_decimals": cost_decimals,
        "lot_decimals": qty_decimals,
        "status": status,
    }
    content = json.dumps(version_payload, sort_keys=True, separators=(",", ":"))
    return InstrumentMetadataInput(
        tick_size=tick,
        lot_size=float(lot) if lot is not None else None,
        min_order_size=minimum,
        max_order_size=None,
        cost_decimals=cost_decimals,
        qty_decimals=qty_decimals,
        margin_initial=None,
        position_limit_long=None,
        position_limit_short=None,
        status=status,
        contract_size=None,
        quantity_unit="base_asset",
        spec_source=TOKENIZED_SPEC_SOURCE,
        spec_version=f"{TOKENIZED_SPEC_ETL_VERSION}:{hashlib.sha256(content.encode()).hexdigest()}",
        spec_observed_at=observed_at,
        unit_certified=False,
        native_order_quantity_unit=None,
    )


def _tokenized_precision_complete(record: KrakenSymbolRecord) -> bool:
    """Validate preview precision without certifying token units or rebase accounting."""
    metadata = record.get("metadata")
    if metadata is None or metadata.status != "online":
        return False
    if metadata.spec_source != TOKENIZED_SPEC_SOURCE or metadata.spec_observed_at is None:
        return False
    return all(
        _rest_positive_number(value) is not None
        for value in (
            metadata.tick_size,
            metadata.lot_size,
            metadata.min_order_size,
            record.get("min_notional"),
        )
    ) and all(
        _rest_decimal_places(value) is not None
        for value in (metadata.cost_decimals, metadata.qty_decimals)
    )


def _tokenized_capability_reason(record: KrakenSymbolRecord) -> str | None:
    """Keep token execution frozen until its immutable unit and rebase ledger exists."""
    if record.get("asset_class") != "tokenized_asset":
        return None
    if not _tokenized_precision_complete(record):
        return _TOKENIZED_NOT_READY_REASON
    return _TOKENIZED_ACCOUNTING_REASON


def _rest_catalog_priority(pair: tuple[str, _KrakenPairInfo]) -> tuple[bool, str]:
    """Prefer authoritative direct token metadata, then deterministic REST alias order."""
    metadata = pair[1].get("metadata")
    return metadata is not None and metadata.spec_source == TOKENIZED_SPEC_SOURCE, pair[0]


def _count_alias_result(result: UpsertResult) -> tuple[int, int]:
    """Map one alias write result to ``(created, updated)`` increments.

    A whitelisted transfer (``moved``) counts as an update of the catalog.

    Args:
        result: Outcome of the alias write.

    Returns:
        The created and updated increments.
    """
    if result == "created":
        return 1, 0
    if result in ("updated", "moved"):
        return 0, 1
    return 0, 0


def _tokenized_websocket_symbol(
    pair_info: _KrakenPairInfo, fallback: str, quote: str
) -> str | None:
    """Use an exact catalog WS alias while refusing malformed or contradictory quotes."""
    if "wsname" not in pair_info:
        return fallback
    wsname = pair_info["wsname"]
    if (
        not isinstance(wsname, str)
        or not wsname.isascii()
        or not wsname.isprintable()
        or any(character.isspace() for character in wsname)
    ):
        return None
    parts = wsname.split("/")
    if len(parts) != 2 or not parts[0] or parts[1] != quote:
        return None
    return wsname


@register_process(
    "kraken_symbol_updater",
    method="start",
    description="Kraken symbol updater",
    priority=15,
    lifecycle=ProcessLifecycleEnum.ONE_SHOT,
    role=ProcessRoleEnum.TASK,
    tags=("maintenance", "symbols", "kraken"),
    parameters_model=SymbolUpdaterParameters,
    enabled=True,
    mode=ProcessModeEnum.THREAD,
)
class KrakenSymbolUpdaterService(SymbolUpdaterService[KrakenExchangeClient]):
    """Symbol updater for Kraken exchange.

    Fetches trading pairs from Kraken via:
    - CCXT load_markets() for standard pairs
    - REST API for tokenized assets
    - WebSocket verification for symbol validity

    Registered as one-shot task process with 6-hour update threshold.
    """

    @staticmethod
    def get_default_parameters(settings: AppSettings) -> dict[str, Any]:
        """Get default parameters.

        Args:
            settings: Application settings.

        Returns:
            Default parameters with threshold and force settings.
        """
        return {
            "update_threshold_hours": 6,
            "force": False,
        }

    def __init__(self, update_threshold_hours: int = 6, force: bool = False) -> None:
        """Initialize the Kraken symbol updater.

        Args:
            update_threshold_hours: Hours between updates. Defaults to 6.
            force: Whether to bypass threshold check.
        """
        super().__init__(update_threshold_hours=update_threshold_hours, force=force)
        self._kraken_client: KrakenExchangeClient | None = None
        self._alias_claims = AliasClaims()

    def _create_exchange_client(self, *, fresh: bool = False) -> KrakenExchangeClient:
        """Create a Kraken exchange client, reusing the cached client by default.

        Args:
            fresh: Give a verification retry its own client and instrument queue.

        Returns:
            KrakenExchangeClient instance.
        """
        if not fresh and self._kraken_client is not None:
            return self._kraken_client
        client = KrakenExchangeClient()
        if not fresh:
            self._kraken_client = client
        return client

    def _get_setting_key(self) -> str:
        """Get settings key for last update timestamp.

        Returns:
            Settings key string.
        """
        return "kraken_symbols_last_update"

    @staticmethod
    def _extract_ccxt_market_pair(
        symbol: str,
        market: dict[str, Any],
        observed_at: datetime | None = None,
    ) -> _KrakenExtractedPair | None:
        """Extract base/quote pair info from a single CCXT market entry.

        Args:
            symbol: CCXT symbol string.
            market: CCXT market data dictionary.
            observed_at: Shared UTC catalog observation time, or current UTC when omitted.

        Returns:
            Pair info dict, or None if required fields are missing.
        """
        rest_id = market.get("id", "")
        if not rest_id:
            return None
        info = market.get("info", {})
        base = info.get("base", "") or market.get("base", "")
        quote = info.get("quote", "") or market.get("quote", "")
        if not base or not quote:
            return None
        return {
            "rest_id": rest_id,
            "base": base,
            "quote": quote,
            "ccxt_symbol": symbol,
            "asset_class": "currency",
            "margin": "true" if market.get("margin") else "false",
            "metadata": _spot_metadata(market, observed_at or datetime.now(UTC)),
        }

    @staticmethod
    def _extract_tokenized_pair(
        pair_name: str, pair_data: Any, observed_at: datetime | None = None
    ) -> _KrakenPairInfo | None:
        """Extract base/quote from a tokenized asset pair entry.

        Args:
            pair_name: Kraken REST pair name.
            pair_data: Pair data dictionary from Kraken API.
            observed_at: Shared UTC catalog observation instant.

        Returns:
            Pair info dict, or None if data is invalid.
        """
        if not isinstance(pair_data, dict):
            return None
        token_base: str = pair_data.get("base", "")
        token_quote: str = pair_data.get("quote", "")
        if not token_base or not token_quote:
            return None
        pair: _KrakenPairInfo = {
            "base": token_base,
            "quote": token_quote,
            "ccxt_symbol": None,
            "asset_class": "tokenized_asset",
            "metadata": _tokenized_metadata(pair_data, observed_at or datetime.now(UTC)),
            "min_notional": _rest_positive_number(pair_data.get("costmin")),
        }
        if "wsname" in pair_data:
            wsname = pair_data["wsname"]
            pair["wsname"] = wsname if isinstance(wsname, str) else None
        return pair

    def _collect_ccxt_pairs(
        self,
        markets: dict[str, Any],
        observed_at: datetime | None = None,
    ) -> dict[str, _KrakenPairInfo]:
        """Collect asset pairs from CCXT markets data.

        Args:
            markets: CCXT markets dictionary.
            observed_at: Shared UTC catalog observation time, or current UTC when omitted.

        Returns:
            Dict mapping REST symbol to pair info.
        """
        asset_pairs: dict[str, _KrakenPairInfo] = {}
        observation_time = observed_at or datetime.now(UTC)
        for symbol, market in markets.items():
            pair_info = self._extract_ccxt_market_pair(symbol, market, observation_time)
            if pair_info is not None:
                asset_pairs[pair_info["rest_id"]] = _KrakenPairInfo(
                    base=pair_info["base"],
                    quote=pair_info["quote"],
                    ccxt_symbol=pair_info["ccxt_symbol"],
                    asset_class=pair_info["asset_class"],
                    margin=pair_info["margin"],
                    metadata=pair_info["metadata"],
                )
        logger.debug(f"Loaded {len(asset_pairs)} pairs from CCXT markets")
        return asset_pairs

    def _collect_tokenized_pairs(
        self, tokenized_result: dict[str, Any]
    ) -> dict[str, _KrakenPairInfo]:
        """Collect asset pairs from tokenized assets API response.

        Args:
            tokenized_result: Tokenized assets result dictionary.

        Returns:
            Dict mapping pair name to pair info.
        """
        pairs: dict[str, _KrakenPairInfo] = {}
        observed_at = datetime.now(UTC)
        for pair_name, pair_data in tokenized_result.items():
            token_info = self._extract_tokenized_pair(pair_name, pair_data, observed_at)
            if token_info is not None:
                pairs[pair_name] = token_info
        return pairs

    async def _fetch_ccxt_markets(self) -> tuple[Any, dict[str, Any]]:
        """Read the markets loaded by connect or fetch them through public egress.

        Returns:
            Tuple of (ccxt_client, markets dict).
        """
        client = self._create_exchange_client()
        ccxt_client = client.get_ccxt_client()
        markets = getattr(ccxt_client, "markets", None)
        if isinstance(markets, dict) and markets:
            return ccxt_client, markets
        loaded: dict[str, Any] = await client._dispatch_routed_rest(
            operation="load_markets",
            kind="public_read",
            target=ccxt_proxy_target(ccxt_client),
            sync_call=ccxt_client.load_markets,
        )
        return ccxt_client, loaded

    async def _fetch_tokenized_result(self, ccxt_client: Any) -> dict[str, Any]:
        """Fetch tokenized asset pairs from Kraken REST API.

        Dispatches through public egress in the cached client's bounded REST pool.

        Args:
            ccxt_client: CCXT Kraken client instance.

        Returns:
            Dict of tokenized asset pair data.

        Raises:
            RuntimeError: If response result is not a dict.
        """
        client = self._create_exchange_client()
        tokenized_response: dict[str, Any] = await client._dispatch_routed_rest(
            operation="load_tokenized_asset_pairs",
            kind="public_read",
            target=ccxt_proxy_target(ccxt_client),
            sync_call=lambda: ccxt_client.publicGetAssetPairs({"aclass_base": "tokenized_asset"}),
        )
        tokenized_result: dict[str, Any] = tokenized_response.get("result", {})
        if not isinstance(tokenized_result, dict):
            raise RuntimeError(f"Unexpected tokenized result type: {type(tokenized_result)}")
        return tokenized_result

    async def load_kraken_rest_symbols(self) -> dict[str, _KrakenPairInfo]:
        """Load symbols from CCXT and Kraken REST API.

        Fetches both standard pairs via CCXT and tokenized assets
        via direct REST API call.

        Returns:
            Dict mapping REST symbol to pair info (base, quote, ccxt_symbol).
        """
        logger.info("Loading symbols from CCXT markets + Kraken REST API")
        try:
            ccxt_client, markets = await self._fetch_ccxt_markets()
            asset_pairs = self._collect_ccxt_pairs(markets, datetime.now(UTC))
            tokenized_result = await self._fetch_tokenized_result(ccxt_client)
            asset_pairs.update(self._collect_tokenized_pairs(tokenized_result))
            logger.info(
                f"Loaded {len(asset_pairs)} trading pairs "
                f"({len(markets)} CCXT + {len(tokenized_result)} tokenized)"
            )
            return asset_pairs
        except Exception as e:
            logger.error(f"Error loading Kraken symbols: {e}")
            raise

    def _normalize_currency(self, currency_code: str) -> str:
        """Normalize Kraken currency codes to standard format.

        Kraken uses prefixed codes (ZUSD, XXBT) that need normalization.
        There is no entry for ``ZCHF``: Kraken's fiat franc is ``CHF``, and
        ``ZCHF`` is the Frankencoin token, whose pairs ``ZCHF/USD`` and
        ``ZCHF/CHF`` must keep their own identity.

        Args:
            currency_code: Kraken currency code.

        Returns:
            Normalized currency code (e.g., "XXBT" -> "BTC").
        """
        currency_mapping = {
            "ZUSD": "USD",
            "ZEUR": "EUR",
            "ZGBP": "GBP",
            "ZJPY": "JPY",
            "ZCAD": "CAD",
            "ZAUD": "AUD",
            "XETH": "ETH",
            "XLTC": "LTC",
            "XETC": "ETC",
            "XREP": "REP",
            "XZEC": "ZEC",
            "XMLN": "MLN",
            "XXBT": "BTC",
            "XXDG": "DOGE",
            "XXRP": "XRP",
            "XXLM": "XLM",
            "XXMR": "XMR",
        }
        return currency_mapping.get(currency_code, currency_code)

    async def verify_websocket_symbols(
        self,
        ws_symbols: set[str],
    ) -> tuple[set[str], list[dict[str, str]]]:
        """Verify symbols and discover WS-only instruments via WebSocket v2 API.

        The collection budget grows with the REST catalog so a cold snapshot
        of 1,614 symbols has about 16 seconds to arrive. A floor gives small
        catalogs time to connect and a ceiling bounds each collection.
        A deadline expiry below the coverage threshold for a nonempty catalog
        permits one fresh subscription. Each collection runs until its
        deadline or the stream ends to include WS-only instruments sent later
        in the snapshot.

        Args:
            ws_symbols: Set of REST-derived symbols to verify.

        Returns:
            Tuple of (verified symbols, WS-only instrument dicts).
            A retry error returns the first collection's results so the
            coverage threshold decides whether the update proceeds.

        Raises:
            asyncio.CancelledError: If verification is cancelled.
            Exception: If the first collection raises a non-cancellation
                error, re-raised so callers abort the update instead of
                failing open.
        """
        verified, ws_only, _ = await self._verify_websocket_symbols(ws_symbols)
        return verified, ws_only

    async def _verify_websocket_symbols(
        self, ws_symbols: set[str]
    ) -> tuple[set[str], list[dict[str, str]], bool]:
        """Collect WebSocket verification evidence, retrying once on a short read.

        A non-cancellation error during the first collection is logged and
        re-raised so the caller aborts the update instead of failing open.
        A retry error preserves the first collection's results so the
        coverage threshold check decides whether to abort.

        Args:
            ws_symbols: Set of REST-derived symbols to verify.

        Returns:
            Tuple of (verified symbols, WS-only instrument dicts, whether a
            short read triggered a retry).

        Raises:
            asyncio.CancelledError: If verification is cancelled.
            Exception: If the first collection raises a non-cancellation error.
        """
        expected_count = len(ws_symbols)
        logger.info("Verifying {} symbols against WebSocket v2 API", expected_count)
        timeout = min(
            _VERIFICATION_MAX_TIMEOUT_SECONDS,
            max(
                _VERIFICATION_BASE_TIMEOUT_SECONDS,
                _VERIFICATION_SECONDS_PER_SYMBOL * expected_count,
            ),
        )
        client = self._create_exchange_client()
        verified: set[str] = set()
        try:
            verified, ws_only, timed_out = await self._collect_verified_symbols(
                client, ws_symbols, timeout
            )
        except asyncio.CancelledError:
            logger.info(
                "WebSocket instrument verification cancelled ({}/{}) verified",
                len(verified),
                expected_count,
            )
            raise
        except Exception as exc:
            logger.error(
                "Error verifying symbols via WebSocket ({}): {}",
                type(exc).__name__,
                exc,
            )
            raise
        finally:
            await self._safe_disconnect_ws(client)
        retried = (
            timed_out
            and expected_count > 0
            and len(verified) / expected_count < _VERIFICATION_THRESHOLD
        )
        if retried:
            try:
                verified, ws_only = await self._retry_websocket_verification(
                    ws_symbols, timeout, verified, ws_only
                )
            except Exception as exc:
                logger.warning(
                    "WebSocket verification retry failed ({}): {}; first attempt verified {}/{}",
                    type(exc).__name__,
                    exc,
                    len(verified),
                    expected_count,
                )
        self._log_unverified_symbols(verified, ws_symbols)
        return verified, ws_only, retried

    async def _retry_websocket_verification(
        self,
        ws_symbols: set[str],
        timeout: float,
        first_verified: set[str],
        first_ws_only: list[dict[str, str]],
    ) -> tuple[set[str], list[dict[str, str]]]:
        """Back off once, then merge evidence from a fresh client and queue."""
        await asyncio.sleep(_VERIFICATION_RETRY_BACKOFF_SECONDS)
        retry_client = self._create_exchange_client(fresh=True)
        try:
            retry_verified, retry_ws_only, _ = await self._collect_verified_symbols(
                retry_client, ws_symbols, timeout
            )
        finally:
            await self._safe_disconnect_ws(retry_client)
        verified = first_verified | retry_verified
        instruments: dict[str, dict[str, str]] = {}
        for instrument in (*first_ws_only, *retry_ws_only):
            instruments.setdefault(instrument["symbol"], instrument)
        expected_count = len(ws_symbols)
        logger.warning(
            "WebSocket verification retry: first attempt verified {}/{}, retry verified {}/{}, "
            "combined verified {}/{}",
            len(first_verified),
            expected_count,
            len(retry_verified),
            expected_count,
            len(verified),
            expected_count,
        )
        return verified, list(instruments.values())

    async def _collect_verified_symbols(
        self,
        client: Any,
        ws_symbols: set[str],
        timeout_seconds: float,
    ) -> tuple[set[str], list[dict[str, str]], bool]:
        """Collect verified symbols and WS-only instruments from feed.

        Reads until the deadline or stream end to collect WS-only instruments
        throughout the snapshot.

        Args:
            client: Kraken exchange client.
            ws_symbols: Set of REST-derived WS symbols to verify.
            timeout_seconds: Maximum time to spend collecting.

        Returns:
            Verified REST symbols, WS-only instruments with symbol, base and
            quote, and whether the collection deadline expired.
        """
        verified: set[str] = set()
        ws_only: list[dict[str, str]] = []
        deadline = asyncio.timeout(timeout_seconds)
        upstream_timeout = False
        try:
            async with deadline:
                try:
                    async with aclosing(client.subscribe_instruments(raw=True)) as instruments:
                        async for raw_instrument in instruments:
                            ws_symbol = raw_instrument.get("symbol")
                            if not isinstance(ws_symbol, str):
                                continue
                            if ws_symbol in ws_symbols:
                                verified.add(ws_symbol)
                            else:
                                base = raw_instrument.get("base", "")
                                quote = raw_instrument.get("quote", "")
                                if base and quote:
                                    ws_only.append(
                                        {"symbol": ws_symbol, "base": base, "quote": quote}
                                    )
                except TimeoutError:
                    upstream_timeout = True
                    raise
        except TimeoutError:
            if upstream_timeout or not deadline.expired():
                raise
            verified_count = len(verified)
            expected_count = len(ws_symbols)
            outcome = (
                "window closed"
                if expected_count > 0 and verified_count / expected_count >= _VERIFICATION_THRESHOLD
                else "timeout"
            )
            logger.info(
                "Snapshot collection {} ({:.1f}s): verified {}/{} symbols, "
                "{} WS-only discovered",
                outcome,
                timeout_seconds,
                verified_count,
                expected_count,
                len(ws_only),
            )
        if len(verified) == len(ws_symbols) and ws_symbols:
            logger.info(
                "All {} symbols verified via WebSocket, {} WS-only discovered",
                len(ws_symbols),
                len(ws_only),
            )
        return verified, ws_only, deadline.expired()

    @staticmethod
    async def _safe_disconnect_ws(client: Any) -> None:
        """Safely disconnect WebSocket client if possible.

        Args:
            client: Exchange client that may have a disconnect method.
        """
        disconnect = getattr(client, "disconnect_websocket", None)
        if not callable(disconnect):
            return
        try:
            result = disconnect()
            if inspect.isawaitable(result):
                await result
        except Exception as err:
            logger.debug("Error disconnecting websocket during verification: {}", err)

    @staticmethod
    def _log_unverified_symbols(verified: set[str], expected: set[str]) -> None:
        """Log a warning if some symbols could not be verified.

        Args:
            verified: Set of successfully verified symbols.
            expected: Set of symbols that were expected.
        """
        if len(verified) < len(expected):
            unverified = expected - verified
            logger.warning(
                "Only {}/{} symbols verified via WebSocket. Unverified sample: {}",
                len(verified),
                len(expected),
                list(unverified)[:10],
            )

    _FIAT_CURRENCIES: set[str] = {"USD", "EUR", "GBP", "JPY", "CAD", "AUD", "CHF"}

    @staticmethod
    def _parse_btnl_wire_symbol(wire: str) -> tuple[str, str] | None:
        """Parse a Kraken-relayed Bitnomial spot wire symbol into (base, quote).

        Accepts strings of the form ``<BASE>/<QUOTE>:BTNL`` (the wire
        form Kraken emits on the WS ticker stream as a relay of
        Bitnomial's spot venue — ``BTNL`` is a registered Bitnomial
        trademark, confirmed against the public Bitnomial product
        catalog where ``BTCUSD``, ``ETHUSD``, ``LTCUSD``, ``SUIUSD``,
        ``ZECUSD``, ``AAVEUSD``, and ``PAXGUSD`` are all spot
        products). Returns ``None`` for any input that does not
        match — the conservative allow-list keeps unknown
        product-type suffixes on the warning-rate-limit path
        instead of silently registering them.

        Args:
            wire: Raw symbol string from a Kraken WS ticker frame.

        Returns:
            Tuple of ``(base, quote)`` both upper-cased, or ``None``
            if the symbol does not match the ``<BASE>/<QUOTE>:BTNL``
            shape.
        """
        if not wire.endswith(_BTNL_WIRE_SUFFIX):
            return None
        stem = wire[: -len(_BTNL_WIRE_SUFFIX)]
        if "/" not in stem:
            return None
        base, _, quote = stem.partition("/")
        if not base or not quote:
            return None
        return base.upper(), quote.upper()

    async def discover_btnl_symbols(self) -> dict[str, KrakenSymbolRecord]:
        """Discover Bitnomial spot symbols relayed via Kraken's WS feed.

        Subscribes to the live wildcard ticker stream for
        ``_BTNL_DISCOVERY_WINDOW_SECONDS`` seconds via
        :meth:`KrakenExchangeClient.collect_raw_ticker_symbols` and
        collects every distinct symbol whose wire form ends with
        ``:BTNL`` (a registered Bitnomial trademark). The Bitnomial
        product catalog enumerates these as SPOT products with their
        own venue order books, distinct from Kraken's primary spot
        market — measurement confirmed persistent non-zero offsets
        vs Kraken spot prices, consistent with two separate spot
        venues for the same underlying asset.

        BTNL ticker updates run 5-100× less frequently than Kraken's
        primary spot stream, so the discovery window must be sized
        long enough to observe each pair at least once. Conservative
        allow-list: only ``:BTNL`` suffix; any other colon-suffix is
        ignored so future product types do not land on this persist
        path by accident.

        Returns:
            Dict mapping native symbol (``BTC-USD-BTNL``) to its
            record dict suitable for ``_update_database``.
        """
        logger.info(
            "BTNL discovery: starting {:.0f}s wildcard ticker capture "
            "(updater will appear idle while subscribed)",
            _BTNL_DISCOVERY_WINDOW_SECONDS,
        )
        client = self._create_exchange_client()
        captured = await client.collect_raw_ticker_symbols(_BTNL_DISCOVERY_WINDOW_SECONDS)
        discoveries: dict[str, KrakenSymbolRecord] = {}
        for wire_symbol in captured:
            parsed = self._parse_btnl_wire_symbol(wire_symbol)
            if parsed is None:
                continue
            base, quote = parsed
            native = f"{base}-{quote}{_BTNL_NATIVE_SUFFIX}"
            discoveries[native] = KrakenSymbolRecord(
                native_symbol=native,
                base_currency=base,
                quote_currency=quote,
                asset_class="crypto",
                is_btnl="true",
                kraken_websocket_symbol=wire_symbol,
            )
        logger.info(
            "BTNL discovery: {} native symbols from {} captured frames",
            len(discoveries),
            len(captured),
        )
        return discoveries

    def _resolve_tokenized_asset(
        self, kraken_rest_symbol: str, base: str, quote: str, catalog_token: bool = False
    ) -> tuple[str, str, str, str] | None:
        """Resolve tokenized asset pair into mapping components.

        Args:
            kraken_rest_symbol: Kraken REST pair name.
            base: Raw base currency from exchange.
            quote: Raw quote currency from exchange.
            catalog_token: Whether the direct tokenized catalog attests the product class.

        Returns:
            Tuple of (native_symbol, ws_symbol, base_currency, quote_currency)
            or None if the pair should be skipped.
        """
        if not base.endswith("x") and not catalog_token:
            logger.warning(
                f"Tokenized asset {kraken_rest_symbol} base '{base}' "
                f"does not end with 'x' - skipping"
            )
            return None
        quote_currency = self._normalize_currency(quote)
        if quote_currency not in self._FIAT_CURRENCIES:
            logger.warning(
                f"Tokenized asset {kraken_rest_symbol} has "
                f"unexpected quote '{quote_currency}' - skipping"
            )
            return None
        canonical_base = base.removesuffix("x").upper()
        if quote_currency == "USD":
            return canonical_base, f"{base}/{quote_currency}", canonical_base, quote_currency
        return (
            make_native_symbol(base, quote_currency),
            f"{base}/{quote_currency}",
            base,
            quote_currency,
        )

    def _resolve_standard_pair(self, base: str, quote: str) -> tuple[str, str, str, str]:
        """Resolve standard currency pair into mapping components.

        Args:
            base: Raw base currency from exchange.
            quote: Raw quote currency from exchange.

        Returns:
            Tuple of (native_symbol, ws_symbol, base_currency, quote_currency).
        """
        base_currency = self._normalize_currency(base)
        quote_currency = self._normalize_currency(quote)
        ws_symbol = f"{base_currency}/{quote_currency}"
        native_symbol = make_native_symbol(base_currency, quote_currency)
        return native_symbol, ws_symbol, base_currency, quote_currency

    def _resolve_pair(
        self, kraken_rest_symbol: str, pair_info: _KrakenPairInfo
    ) -> tuple[str, str, str, str] | None:
        """Resolve a single REST pair into mapping components.

        Args:
            kraken_rest_symbol: Kraken REST pair name.
            pair_info: Pair info dictionary with base, quote, asset_class.

        Returns:
            Tuple of (native_symbol, ws_symbol, base_currency, quote_currency)
            or None if the pair should be skipped.
        """
        base = pair_info.get("base", "")
        quote = pair_info.get("quote", "")
        if not base or not quote:
            return None
        asset_class = pair_info.get("asset_class", "currency")
        if asset_class == "tokenized_asset":
            metadata = pair_info.get("metadata")
            catalog_token = metadata is not None and metadata.spec_source == TOKENIZED_SPEC_SOURCE
            resolved = self._resolve_tokenized_asset(kraken_rest_symbol, base, quote, catalog_token)
            if resolved is None:
                return None
            ws_symbol = _tokenized_websocket_symbol(pair_info, resolved[1], resolved[3])
            if ws_symbol is None:
                logger.warning(
                    "Skipping tokenized pair {}: invalid WS alias {!r} for quote {}",
                    kraken_rest_symbol,
                    pair_info.get("wsname"),
                    resolved[3],
                )
                return None
            return resolved[0], ws_symbol, resolved[2], resolved[3]
        return self._resolve_standard_pair(base, quote)

    def _build_mappings_from_rest(
        self, kraken_rest_symbols: dict[str, _KrakenPairInfo]
    ) -> tuple[dict[str, KrakenSymbolRecord], set[str]]:
        """Build symbol data dicts from REST symbol data.

        Args:
            kraken_rest_symbols: Dict mapping REST symbol to pair info.

        Returns:
            Tuple of (mappings dict keyed by native_symbol, ws_symbols_to_verify set).
        """
        mappings: dict[str, KrakenSymbolRecord] = {}
        native_by_ws: dict[str, str] = {}
        ws_symbols_to_verify: set[str] = set()
        for kraken_rest_symbol, pair_info in sorted(
            kraken_rest_symbols.items(), key=_rest_catalog_priority
        ):
            resolved = self._resolve_pair(kraken_rest_symbol, pair_info)
            if resolved is None:
                continue
            native_symbol, ws_symbol, base_currency, quote_currency = resolved
            ws_symbols_to_verify.add(ws_symbol)
            record = KrakenSymbolRecord(
                native_symbol=native_symbol,
                kraken_websocket_symbol=ws_symbol,
                kraken_rest_symbol=kraken_rest_symbol,
                ccxt_symbol=pair_info.get("ccxt_symbol", ""),
                base_currency=base_currency,
                quote_currency=quote_currency,
                asset_class=pair_info.get("asset_class", "currency"),
                margin=pair_info.get("margin", "false"),
            )
            metadata = pair_info.get("metadata")
            if metadata is not None:
                record["metadata"] = metadata
            if "min_notional" in pair_info:
                record["min_notional"] = pair_info["min_notional"]
            mappings.pop(native_by_ws.get(ws_symbol, ""), None)
            native_by_ws[ws_symbol] = native_symbol
            mappings[native_symbol] = record
        return mappings, ws_symbols_to_verify

    @staticmethod
    def _is_tokenized_base(base: str) -> bool:
        """Detect Kraken tokenized asset (xStock) from base currency name.

        Kraken xStock bases end with lowercase ``x`` and have mixed case
        (e.g., ``NVDAx``, ``BTGOx``), while standard crypto bases are
        all-uppercase (``BTC``, ``ETH``).

        Args:
            base: Base currency code from exchange.

        Returns:
            True if the base matches the tokenized asset naming convention.
        """
        return len(base) > 1 and base.endswith("x") and base != base.upper()

    @staticmethod
    def _build_ws_only_mapping(instrument: dict[str, str]) -> KrakenSymbolRecord:
        """Build a mapping dict for a WS-only instrument.

        WS-only instruments have no REST/CCXT representation and are
        marked with ``ws_only=true`` for downstream processing.
        Asset class is inferred from the base currency naming convention:
        mixed-case bases ending in lowercase ``x`` are tokenized assets.

        Args:
            instrument: Dict with keys: symbol, base, quote.

        Returns:
            Mapping dict compatible with ``_update_database``.
        """
        ws_symbol = instrument["symbol"]
        base = instrument["base"]
        quote = instrument["quote"]
        native_symbol = make_native_symbol(base, quote)
        asset_class = (
            "tokenized_asset" if KrakenSymbolUpdaterService._is_tokenized_base(base) else "crypto"
        )
        return KrakenSymbolRecord(
            native_symbol=native_symbol,
            kraken_websocket_symbol=ws_symbol,
            kraken_rest_symbol="",
            ccxt_symbol="",
            base_currency=base,
            quote_currency=quote,
            asset_class=asset_class,
            ws_only="true",
        )

    @staticmethod
    def _verified_tokenized_aliases(
        mappings: dict[str, KrakenSymbolRecord], verified_ws_symbols: set[str]
    ) -> set[str]:
        """Return the verified WebSocket aliases of tokenized REST products.

        Args:
            mappings: REST-derived mappings keyed by native symbol.
            verified_ws_symbols: WebSocket names the instrument snapshot confirmed.

        Returns:
            The exact WebSocket alias strings of tokenized REST products that
            the snapshot verified in this run.
        """
        aliases: set[str] = set()
        for record in mappings.values():
            if record.get("asset_class") != "tokenized_asset" or record.get("ws_only") == "true":
                continue
            websocket_symbol = record.get("kraken_websocket_symbol")
            if isinstance(websocket_symbol, str) and websocket_symbol in verified_ws_symbols:
                aliases.add(websocket_symbol)
        return aliases

    def _is_spv_duplicate(
        self, instrument: dict[str, str], verified_tokenized_aliases: set[str]
    ) -> bool:
        """Tell whether a WebSocket-only instrument is the SPV wire name of a verified token.

        Item C3 of the Kraken catalog spec. Kraken streams each tokenized
        product under two wire names, ``<X>x/USD`` and ``<X>SPV/USD``, carrying
        the same venue trades in two price units. The SPV name is skipped
        only when every part of that observed shape holds: a mixed-case base
        ending in lowercase ``x``, a quote that normalizes to ``USD``, the wire
        name exactly ``<base without the final x>SPV/USD``, and ``<base>/USD``
        verified in this run as the WebSocket alias of a tokenized REST
        product. Every other instrument is kept.

        Args:
            instrument: WebSocket-only instrument with ``symbol``, ``base`` and ``quote``.
            verified_tokenized_aliases: Verified WebSocket aliases of tokenized
                REST products.

        Returns:
            True when the instrument is a duplicate wire name to skip.
        """
        base = instrument["base"]
        return (
            self._is_tokenized_base(base)
            and any(character.isupper() for character in base)
            and self._normalize_currency(instrument["quote"]) == "USD"
            and instrument["symbol"] == f"{base.removesuffix('x')}SPV/USD"
            and f"{base}/USD" in verified_tokenized_aliases
        )

    def _merge_ws_only_instruments(
        self,
        mappings: dict[str, KrakenSymbolRecord],
        ws_only_instruments: list[dict[str, str]],
        verified_ws_symbols: set[str],
    ) -> tuple[int, int]:
        """Add WebSocket-only discoveries to the mappings, skipping SPV duplicate wire names.

        A discovery is added when its native symbol is new, as before.
        Repeated instrument events for one skipped wire name count once.

        Args:
            mappings: Mappings keyed by native symbol, extended in place.
            ws_only_instruments: Instruments the snapshot reported outside the
                REST-derived set.
            verified_ws_symbols: WebSocket names the snapshot confirmed.

        Returns:
            The number of WebSocket-only products added and the number of
            distinct SPV wire names skipped.
        """
        verified_tokenized_aliases = self._verified_tokenized_aliases(mappings, verified_ws_symbols)
        skipped: set[str] = set()
        added = 0
        for instrument in ws_only_instruments:
            if self._is_spv_duplicate(instrument, verified_tokenized_aliases):
                skipped.add(instrument["symbol"])
                continue
            ws_only_mapping = self._build_ws_only_mapping(instrument)
            native = ws_only_mapping["native_symbol"]
            if native not in mappings:
                mappings[native] = ws_only_mapping
                added += 1
        return added, len(skipped)

    async def build_verified_mappings(self) -> tuple[dict[str, KrakenSymbolRecord], bool]:
        """Build verified symbol data from REST and WebSocket data.

        Loads symbols from REST, verifies via WebSocket, discovers WS-only
        symbols, and returns all symbol data dicts.

        Returns:
            Tuple of (mappings dict keyed by native_symbol, success boolean).
        """
        mappings, verification_failure = await self._build_verified_mappings()
        return mappings, verification_failure is None

    async def _build_verified_mappings(self) -> tuple[dict[str, KrakenSymbolRecord], str | None]:
        """Build symbol mappings and return the verification failure detail, if any."""
        try:
            kraken_rest_symbols = await self.load_kraken_rest_symbols()
            logger.info(f"Loaded {len(kraken_rest_symbols)} symbols from REST API")
            mappings, ws_symbols_to_verify = self._build_mappings_from_rest(kraken_rest_symbols)
            verified, ws_only, retried = await self._verify_websocket_symbols(ws_symbols_to_verify)
            verified_count = len(verified)
            expected_count = len(ws_symbols_to_verify)
            verification_rate = verified_count / expected_count if expected_count else 0.0
            verification_failure = None
            if verification_rate < _VERIFICATION_THRESHOLD:
                retry_detail = " after retry" if retried else ""
                verification_failure = (
                    f"coverage {verified_count}/{expected_count} ({verification_rate:.1%}) "
                    f"below {_VERIFICATION_THRESHOLD:.0%}{retry_detail}"
                )
                logger.warning("WebSocket verification {}", verification_failure)
            ws_only_count, spv_skipped = self._merge_ws_only_instruments(
                mappings, ws_only, verified
            )
            logger.info(
                f"Built {len(mappings)} mappings ({ws_only_count} WS-only, "
                f"{spv_skipped} SPV duplicate wire names skipped), "
                f"verification: {verified_count}/{expected_count} ({verification_rate:.1%})"
            )
            return mappings, verification_failure
        except Exception as exc:
            exception_name = type(exc).__name__
            logger.exception("Error building verified mappings ({}): {}", exception_name, exc)
            return {}, f"{exception_name} while building mappings"

    async def _fetch_symbols(self, client: KrakenExchangeClient) -> list[dict[str, Any]]:
        """Fetch and verify symbols from Kraken, then run BTNL discovery.

        Builds verified mappings from REST + WS instrument feed,
        then runs a best-effort wildcard ticker snapshot to discover
        Kraken Bitnomial perpetual (``:BTNL``) symbols that the
        REST/CCXT/instrument paths don't expose. BTNL discovery
        failure is non-fatal — the rest of the update proceeds.

        Args:
            client: Kraken exchange client (unused, mappings built internally).

        Returns:
            List of symbol data dicts including any discovered BTNL
            records flagged with ``is_btnl="true"``.

        Raises:
            RuntimeError: If WebSocket verification fails or no mappings.
        """
        mappings, verification_failure = await self._build_verified_mappings()
        if verification_failure is not None:
            raise RuntimeError(
                f"WebSocket verification failed: {verification_failure} - aborting update"
            )
        if not mappings:
            raise RuntimeError("No mappings generated - aborting update")
        btnl_count = 0
        try:
            btnl_discoveries = await self.discover_btnl_symbols()
        except Exception as btnl_exc:
            logger.warning(
                "BTNL discovery failed (non-fatal, continuing without BTNL pairs): {}",
                btnl_exc,
            )
            btnl_discoveries = {}
        for native, btnl_mapping in btnl_discoveries.items():
            if native not in mappings:
                mappings[native] = btnl_mapping
                btnl_count += 1
        logger.info(f"Fetched and verified {len(mappings)} Kraken symbols ({btnl_count} BTNL)")
        return cast(list[dict[str, Any]], list(mappings.values()))

    def _write_kraken_alias(self, session: SyncSession, write: KrakenAliasWrite) -> UpsertResult:
        """Write one Kraken alias through the run's claims and the whitelisted transfer.

        Every Kraken alias write of the three persist paths comes through
        here. The claim refuses a string that another symbol already
        claimed in this transaction, even when that first write left its row
        unchanged. A string still held by an earlier owner is moved only when
        :data:`KRAKEN_ALIAS_TRANSFERS` lists the move; otherwise the run
        aborts, as the unique index made it do before.

        Args:
            session: The updater transaction's session.
            write: Owner, channel, alias string and transaction time.

        Returns:
            ``moved`` after a whitelisted transfer, otherwise the ordinary
            upsert result.
        """
        self._alias_claims.claim(write)
        moved = retire_transferred_alias(session, write)
        result = self._upsert_alias(
            session,
            write.symbol_public_id,
            ExchangeEnum.KRAKEN,
            write.channel,
            write.exchange_symbol,
            write.now,
            session_id=self._tracker.session_id,
            sequence_id=self._tracker.next_sequence("aliases"),
        )
        return "moved" if moved else result

    def _persist_ws_only_symbol(
        self, session: Any, symbol_data: KrakenSymbolRecord, symbol_public_id: str, now: datetime
    ) -> tuple[int, int]:
        """Persist a WS-only symbol: one WS alias + market-data-only capability.

        Args:
            session: SQLAlchemy session.
            symbol_data: Symbol data dict with ws_only flag.
            symbol_public_id: Public ID of the symbol.
            now: Current UTC timestamp.

        Returns:
            Tuple of (created_count, updated_count) for alias operations.
        """
        created = 0
        updated = 0
        sid = self._tracker.session_id
        ws_symbol = symbol_data.get("kraken_websocket_symbol", "")
        if ws_symbol:
            created, updated = _count_alias_result(
                self._write_kraken_alias(
                    session,
                    KrakenAliasWrite(
                        symbol_public_id,
                        symbol_data["native_symbol"],
                        AliasChannelEnum.WS,
                        ws_symbol,
                        now,
                    ),
                )
            )
        self._upsert_capability(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            True,
            False,
            "kraken_updater",
            "WS-only, not in REST markets",
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
        )
        instrument_public_id = self._ensure_instrument_identity(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("instruments"),
        )
        self._revise_instrument_spec(
            session,
            instrument_public_id,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("specs"),
            instrument_kind="spot",
            funding_type=None,
            funding_frequency_hours=None,
            rollover_rate_long=None,
            rollover_rate_short=None,
        )
        self._deactivate_spot_rollover_rates(session, instrument_public_id, now)
        return created, updated

    def _persist_btnl_symbol(
        self, session: Any, symbol_data: KrakenSymbolRecord, symbol_public_id: str, now: datetime
    ) -> tuple[int, int]:
        """Persist a Kraken WS relay of a Bitnomial spot symbol.

        Routes a BTNL discovery through one WS alias (``BTC/USD:BTNL``
        wire form), a market-data-only capability with
        ``can_trade=False`` and the BTNL gate reason, and an
        InstrumentSpec carrying ``instrument_kind="spot"`` plus
        explicit funding-field clears (no spot-margin rollover, no
        perpetual funding accrual — Bitnomial's catalog confirms BTNL
        symbols on Kraken WS correspond to its SPOT venue products,
        not perpetuals; their only perpetual ``PBUCZ50`` uses a
        different ``base_symbol`` of ``BUC`` and would surface as a
        separate native symbol if ever streamed). Any stale
        spot-margin rollover rows attached to this instrument are
        deactivated for safety.

        The wire string is written twice: as the WS alias and, from item
        C4 of the Kraken catalog spec, as the REST alias, because the
        public OHLC endpoint answers under that name. The REST alias lets
        the candle catchup request closed history; orders stay refused by
        the capability and by the exchange client's Bitnomial check.

        Args:
            session: SQLAlchemy session.
            symbol_data: Symbol data dict with ``is_btnl == "true"``.
            symbol_public_id: Public ID of the symbol.
            now: Current UTC timestamp.

        Returns:
            Tuple of ``(created_count, updated_count)`` for the WS and
            REST alias writes.
        """
        created = 0
        updated = 0
        sid = self._tracker.session_id
        ws_symbol = symbol_data.get("kraken_websocket_symbol", "")
        if ws_symbol:
            channels: tuple[AliasChannelEnum, ...] = (AliasChannelEnum.WS, AliasChannelEnum.REST)
            if not _BTNL_REST_IDENTITY_ENABLED:
                channels = (AliasChannelEnum.WS,)
                self._withdraw_btnl_rest_alias(
                    session,
                    KrakenAliasWrite(
                        symbol_public_id,
                        symbol_data["native_symbol"],
                        AliasChannelEnum.WS,
                        ws_symbol,
                        now,
                    ),
                )
            for channel in channels:
                result = self._write_kraken_alias(
                    session,
                    KrakenAliasWrite(
                        symbol_public_id, symbol_data["native_symbol"], channel, ws_symbol, now
                    ),
                )
                created_step, updated_step = _count_alias_result(result)
                created += created_step
                updated += updated_step
        self._upsert_capability(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            True,
            False,
            "kraken_updater",
            _BTNL_CAPABILITY_REASON,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
        )
        instrument_public_id = self._ensure_instrument_identity(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("instruments"),
        )
        self._revise_instrument_spec(
            session,
            instrument_public_id,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("specs"),
            instrument_kind="spot",
            funding_type=None,
            funding_frequency_hours=None,
            rollover_rate_long=None,
            rollover_rate_short=None,
        )
        self._deactivate_spot_rollover_rates(session, instrument_public_id, now)
        return created, updated

    def _withdraw_btnl_rest_alias(self, session: SyncSession, owner: KrakenAliasWrite) -> None:
        """Close a Bitnomial product's Kraken REST alias, and nothing else.

        The reviewed rollback of item C4 (``_BTNL_REST_IDENTITY_ENABLED``).
        A plain SCD2 close: no successor is written, and the WebSocket alias
        and the market-data capability are left as they are. Each closed
        string is first claimed for its owner, so no other record of the
        same run can take it over.

        Args:
            session: The updater transaction's session.
            owner: The Bitnomial product's WebSocket alias write, giving its
                owner, native symbol and transaction time.
        """
        rest_aliases = session.scalars(
            select(SymbolAlias).where(
                SymbolAlias.symbol_public_id == owner.symbol_public_id,
                SymbolAlias.exchange == ExchangeEnum.KRAKEN,
                SymbolAlias.channel == AliasChannelEnum.REST,
                SymbolAlias.timestamp <= owner.now,
                SymbolAlias.known_to > owner.now,
            )
        ).all()
        for alias in rest_aliases:
            self._alias_claims.claim(
                KrakenAliasWrite(
                    owner.symbol_public_id,
                    owner.native_symbol,
                    AliasChannelEnum.REST,
                    alias.exchange_symbol,
                    owner.now,
                )
            )
            session.execute(
                update(SymbolAlias).where(SymbolAlias.id == alias.id).values(known_to=owner.now)
            )

    def _persist_rest_symbol(
        self, session: Any, symbol_data: KrakenSymbolRecord, symbol_public_id: str, now: datetime
    ) -> tuple[int, int]:
        """Persist a REST symbol: ws/rest/ccxt aliases + full capability.

        Args:
            session: SQLAlchemy session.
            symbol_data: Symbol data dict from REST resolution.
            symbol_public_id: Public ID of the symbol.
            now: Current UTC timestamp.

        Returns:
            Tuple of (created_count, updated_count) for alias operations.
        """
        created = 0
        updated = 0
        sid = self._tracker.session_id
        reason = _tokenized_capability_reason(symbol_data)
        alias_mappings: tuple[tuple[AliasChannelEnum, str], ...] = (
            (AliasChannelEnum.WS, "kraken_websocket_symbol"),
            (AliasChannelEnum.REST, "kraken_rest_symbol"),
            (AliasChannelEnum.CCXT, "ccxt_symbol"),
        )
        for channel, key in alias_mappings:
            exchange_symbol = symbol_data.get(key)
            if not isinstance(exchange_symbol, str) or not exchange_symbol:
                continue
            result = self._write_kraken_alias(
                session,
                KrakenAliasWrite(
                    symbol_public_id, symbol_data["native_symbol"], channel, exchange_symbol, now
                ),
            )
            created_step, updated_step = _count_alias_result(result)
            created += created_step
            updated += updated_step
        self._upsert_capability(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            True,
            reason is None,
            "kraken_updater",
            reason,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
        )
        instrument_public_id = self._ensure_instrument_identity(
            session,
            symbol_public_id,
            ExchangeEnum.KRAKEN,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("instruments"),
        )
        self._persist_tokenized_order_capability(session, symbol_data, instrument_public_id, now)
        is_margin = symbol_data.get("margin") == "true"
        self._revise_instrument_spec(
            session,
            instrument_public_id,
            now,
            session_id=sid,
            sequence_id=self._tracker.next_sequence("specs"),
            instrument_kind="spot",
            funding_type="spot_margin_rollover" if is_margin else None,
            funding_frequency_hours=4 if is_margin else None,
            rollover_rate_long=_SPOT_ROLLOVER_RATE_LONG if is_margin else None,
            rollover_rate_short=_SPOT_ROLLOVER_RATE_SHORT if is_margin else None,
            metadata=symbol_data.get("metadata", PRESERVE_EXISTING),
        )
        if is_margin:
            self._seed_spot_rollover_rates(
                session, instrument_public_id, symbol_data["quote_currency"], now
            )
        else:
            self._deactivate_spot_rollover_rates(session, instrument_public_id, now)
        return created, updated

    def _persist_tokenized_order_capability(
        self,
        session: SyncSession,
        record: KrakenSymbolRecord,
        instrument_public_id: str,
        now: datetime,
    ) -> None:
        """Store client-supported token order features and the reported quote minimum.

        Unsupported margin and short features describe this conservative cash
        execution path, not account eligibility or the venue's complete offer.
        """
        if record.get("asset_class") != "tokenized_asset":
            return
        filters = [
            InstrumentOrderCapability.instrument_public_id == instrument_public_id,
            InstrumentOrderCapability.exchange == ExchangeEnum.KRAKEN,
        ]
        values: JsonObject = {
            "instrument_public_id": instrument_public_id,
            "exchange": ExchangeEnum.KRAKEN,
            "supported_order_types": ["market", "limit", "stop", "stop_limit"],
            "supports_post_only": True,
            "supports_reduce_only": False,
            "supports_amend_in_place": False,
            "supports_native_stop_loss": True,
            "supports_native_take_profit": False,
            "supports_trailing_stop_client_side": True,
            "supports_market_making": False,
            "supports_short_selling": False,
            "supports_leverage": False,
            "max_leverage_long": 1.0,
            "max_leverage_short": 0.0,
            "min_notional": record.get("min_notional"),
            "max_order_size": None,
            "top_of_book_quality": "unknown",
        }

        def _decide(existing: InstrumentOrderCapability | None) -> Mapping[str, object] | None:
            if existing is not None and all(
                getattr(existing, key) == value for key, value in values.items()
            ):
                return None
            return {
                **values,
                "session_id": self._tracker.session_id,
                "sequence_id": self._tracker.next_sequence("order_capabilities"),
            }

        upsert_unless_stored(
            session,
            Scd2UpsertSpec(
                model=InstrumentOrderCapability,
                match_filters=filters,
                bus_time=now,
                decide=_decide,
            ),
            instrument_public_id,
            ExchangeEnum.KRAKEN,
        )

    @staticmethod
    def _preserve_tokenized_alias_owner(
        session: SyncSession, record: KrakenSymbolRecord, now: datetime
    ) -> KrakenSymbolRecord:
        """Keep one existing token product identity and refuse contradictory owners.

        Earlier WS-only products can already own the canonical alias. Adding a
        REST route must retain their public identity. A pre-existing ordinary
        underlying ticker without these aliases is never relabeled as a token.
        """
        if record.get("asset_class") != "tokenized_asset" or record.get("ws_only") == "true":
            return record
        raw_base = record["kraken_websocket_symbol"].partition("/")[0]
        aliases = [record["kraken_websocket_symbol"], record["kraken_rest_symbol"]]
        owners = list(
            session.scalars(
                select(Symbol)
                .join(SymbolAlias, Symbol.public_id == SymbolAlias.symbol_public_id)
                .where(
                    SymbolAlias.exchange == ExchangeEnum.KRAKEN,
                    SymbolAlias.channel.in_((AliasChannelEnum.WS, AliasChannelEnum.REST)),
                    SymbolAlias.exchange_symbol.in_(aliases),
                    SymbolAlias.timestamp <= now,
                    SymbolAlias.known_to > now,
                    Symbol.timestamp <= now,
                    Symbol.known_to > now,
                )
            ).unique()
        )
        if len(owners) > 1:
            raise ValueError(f"Conflicting tokenized alias owners for {record['native_symbol']}")
        if owners:
            owner = owners[0]
            if owner.quote != record["quote_currency"]:
                raise ValueError(
                    f"Conflicting tokenized quote identity for {record['native_symbol']}"
                )
            if owner.base.upper() not in (
                raw_base.upper(),
                raw_base.removesuffix("x").upper(),
                record["base_currency"].upper(),
            ):
                raise ValueError(
                    f"Conflicting tokenized base identity for {record['native_symbol']}"
                )
            return {**record, "native_symbol": owner.native_symbol, "base_currency": owner.base}
        existing = session.scalar(
            select(Symbol).where(
                Symbol.native_symbol == record["native_symbol"],
                Symbol.timestamp <= now,
                Symbol.known_to > now,
            )
        )
        if existing is None:
            return record
        canonical = make_native_symbol(raw_base, record["quote_currency"])
        occupied = session.scalar(
            select(Symbol).where(
                Symbol.native_symbol == canonical,
                Symbol.timestamp <= now,
                Symbol.known_to > now,
            )
        )
        if occupied is not None:
            raise ValueError(f"Conflicting tokenized canonical identity for {canonical}")
        return {
            **record,
            "native_symbol": canonical,
            "base_currency": raw_base,
        }

    @staticmethod
    def _deactivate_spot_rollover_rates(
        session: Any,
        instrument_public_id: str,
        now: datetime,
    ) -> int:
        """Close active FundingRate rows for a pair that is no longer marginable.

        Sets ``known_to = now`` on any active spot_margin_rollover rows
        for this instrument. Returns the count of deactivated rows (0
        when the pair was never marginable).

        Args:
            session: SQLAlchemy sync session.
            instrument_public_id: Public ID of the instrument.
            now: Current UTC timestamp used to close active rows.

        Returns:
            Number of rows deactivated.
        """
        if stored_rollover_rates(session, instrument_public_id) == []:
            return 0
        stmt = select(FundingRate).where(
            FundingRate.instrument_public_id == instrument_public_id,
            FundingRate.exchange == ExchangeEnum.KRAKEN,
            FundingRate.rate_type == "spot_margin_rollover",
            FundingRate.timestamp <= now,
            FundingRate.known_to > now,
        )
        active_rows = session.execute(stmt).scalars().all()
        for row in active_rows:
            row.known_to = now
        if active_rows:
            session.flush()
            logger.debug(
                "Deactivated {} spot rollover rate(s) for {}",
                len(active_rows),
                instrument_public_id,
            )
        return len(active_rows)

    def _seed_spot_rollover_rates(
        self,
        session: Any,
        instrument_public_id: str,
        quote_currency: str,
        now: datetime,
    ) -> None:
        """Seed FundingRate rows for a marginable Kraken Spot pair.

        Inserts one row per direction (long/short) with source
        ``exchange_docs`` and a stable ``effective_from`` epoch so
        re-runs are idempotent (the partial unique index catches
        duplicates, which are silently swallowed via SAVEPOINT).

        Args:
            session: SQLAlchemy sync session.
            instrument_public_id: Public ID of the instrument.
            quote_currency: Quote asset for the notional_asset field.
            now: Current UTC timestamp for the SCD2 temporal envelope.
        """
        sid = self._tracker.session_id
        seeded = {
            stored.direction
            for stored in stored_rollover_rates(session, instrument_public_id) or ()
            if stored.effective_from == SPOT_ROLLOVER_RATES_EPOCH
        }
        for direction, rate in (
            ("long", _SPOT_ROLLOVER_RATE_LONG),
            ("short", _SPOT_ROLLOVER_RATE_SHORT),
        ):
            if direction in seeded:
                continue
            forget_rollover_rates(session, instrument_public_id)
            obj = FundingRate(
                instrument_public_id=instrument_public_id,
                exchange=ExchangeEnum.KRAKEN,
                rate_type="spot_margin_rollover",
                direction=direction,
                rate=rate,
                notional_asset=quote_currency,
                effective_from=SPOT_ROLLOVER_RATES_EPOCH,
                source="exchange_docs",
                session_id=sid,
                sequence_id=self._tracker.next_sequence(_SEQ_KEY_FUNDING),
                timestamp=now,
            )
            try:
                with session.begin_nested():
                    session.add(obj)
                    session.flush()
            except IntegrityError:
                logger.debug(
                    "Spot rollover rate already seeded for {} direction={}",
                    instrument_public_id,
                    direction,
                )

    @classmethod
    def _classify_spot_record(cls, record: KrakenSymbolRecord) -> AssetTypeEnum:
        """Classify resolved currency legs while preserving tokenized equity priority."""
        if record.get("asset_class") == "tokenized_asset":
            return AssetTypeEnum.EQUITY
        if (
            record["base_currency"] in cls._FIAT_CURRENCIES
            and record["quote_currency"] in cls._FIAT_CURRENCIES
        ):
            return AssetTypeEnum.FOREX
        return AssetTypeEnum.CRYPTO

    def _upsert_symbols_sorted(
        self,
        session: SyncSession,
        resolved_records: list[KrakenSymbolRecord],
        now: datetime,
    ) -> dict[str, str]:
        """Upsert Symbol rows in deterministic native_symbol order before alias writes."""
        symbol_ids_by_native: dict[str, str] = {}
        for symbol_data in self._sort_records_by_native_symbol(
            resolved_records,
            lambda symbol_data: symbol_data["native_symbol"],
        ):
            native_symbol = symbol_data["native_symbol"]
            symbol_ids_by_native[native_symbol] = self._upsert_symbol(
                session,
                native_symbol,
                symbol_data["base_currency"],
                symbol_data["quote_currency"],
                self._classify_spot_record(symbol_data),
                now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence("symbols"),
            )
        return symbol_ids_by_native

    async def _update_database(self, symbols: list[dict[str, Any]]) -> None:
        """Persist the fetched catalog through the shared catalog I/O boundary.

        Args:
            symbols: Raw symbol data received from the exchange.
        """
        await self._run_catalog_io(lambda: self._persist_catalog(symbols))

    def _persist_catalog(self, symbols: list[dict[str, Any]]) -> None:
        """Persist symbol catalog and alias rows to the database.

        Each REST symbol produces one symbol row, up to three alias rows
        (kraken ws, kraken rest, kraken ccxt), and a capability row with
        ``can_trade=True``.

        WS-only symbols (``ws_only=true``) produce one symbol row, one WS
        alias, and a capability row with ``can_trade=False`` and a reason
        explaining they are not available via REST.

        The alias claims start empty for each call and are discarded when it
        ends, whether it commits or fails.

        Args:
            symbols: List of symbol data dicts from Kraken.
        """
        assert self.repository is not None, "Repository not initialized"
        records = cast(list[KrakenSymbolRecord], symbols)
        created_count = 0
        updated_count = 0
        ws_only_count = 0
        btnl_count = 0
        self._alias_claims = AliasClaims()
        try:
            with self.repository.get_session() as session:
                processed_symbol_public_ids: set[str] = set()
                if not self._enter_locked_update(session, datetime.now(UTC)):
                    return
                now = datetime.now(UTC)
                load_stored_catalog(session, ExchangeEnum.KRAKEN, now)
                resolved_records = [
                    self._preserve_tokenized_alias_owner(session, raw_symbol_data, now)
                    for raw_symbol_data in records
                ]
                symbol_ids_by_native = self._upsert_symbols_sorted(session, resolved_records, now)
                for symbol_data in resolved_records:
                    symbol_public_id = symbol_ids_by_native[symbol_data["native_symbol"]]
                    processed_symbol_public_ids.add(symbol_public_id)
                    is_btnl = symbol_data.get("is_btnl") == "true"
                    is_ws_only = symbol_data.get("ws_only") == "true"
                    if is_btnl:
                        c, u = self._persist_btnl_symbol(
                            session, symbol_data, symbol_public_id, now
                        )
                        btnl_count += 1
                    elif is_ws_only:
                        c, u = self._persist_ws_only_symbol(
                            session, symbol_data, symbol_public_id, now
                        )
                        ws_only_count += 1
                    else:
                        c, u = self._persist_rest_symbol(
                            session, symbol_data, symbol_public_id, now
                        )
                    created_count += c
                    updated_count += u
                deactivated = self._reconcile_capabilities(
                    session,
                    ExchangeEnum.KRAKEN,
                    processed_symbol_public_ids,
                    "kraken_updater",
                    now,
                    session_id=self._tracker.session_id,
                    next_sequence_fn=lambda: self._tracker.next_sequence(_SEQ_KEY_CAPABILITIES),
                )
                closed_aliases = self._reconcile_aliases(session, ExchangeEnum.KRAKEN, now)
                self._finalize_locked_update(session, now)
                session.commit()
                logger.info(
                    f"Kraken update complete: {created_count} created, "
                    f"{updated_count} updated, {ws_only_count} WS-only, "
                    f"{btnl_count} BTNL, {deactivated} deactivated, "
                    f"{closed_aliases} aliases closed (total: {len(symbols)})"
                )
        except Exception as e:
            logger.error(f"Error updating database: {e}")
            raise
        finally:
            self._alias_claims = AliasClaims()
