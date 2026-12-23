"""Live order testing across all exchanges — capture real API responses.

Places real orders on each exchange using minimum amounts, captures
raw API responses as JSON fixtures for unit test generation.

Scenarios per exchange:
  1. passive_buy   — deep bid (well below market), create → fetch → cancel
  2. passive_sell  — deep ask (well above market), create → fetch → cancel
  3. aggressive_buy — cross the spread, fills immediately
  4. aggressive_sell — cross the spread, fills immediately
  5. cancel_inflight — create passive → immediately cancel

Usage:
    python scripts/test_live_orders.py --allow-live-orders [exchange] [scenario]

    python scripts/test_live_orders.py --allow-live-orders kraken passive_buy

The explicit flag cannot authorize an unguarded live order. The direct
scenarios mint fresh client IDs without durable CREATE admission, so they
cannot place live orders. Only a guarded Kraken command is eligible for
the wallet's final send check.

Output:
    Prints JSON fixtures to stdout, one per scenario. Copy into unit tests.

Correlation ids:
    Every scenario mints ``str(uuid7())``, the same shape every
    production producer mints. Do NOT go back to a scenario-and-clock
    label like ``f"test-{scenario}-{int(time.time())}"``: two concurrent
    invocations of the same scenario against the same venue within one
    second reuse the id, and a venue duplicate-id refusal arrives as a
    plain ``ExchangeError``. Kraken Spot's ccxt path now classifies that
    unclassified shape as ambiguous (#100), so there it verifies against
    venue truth instead of fabricating a rejection — but that is one
    path on one venue. The Walutomat client carries no such
    classification, and neither does Kraken's native submit fallback
    (#103), where an unknown venue error does not raise at all: the SDK
    returns the error payload as the result, the snapshot comes back
    with an empty id, and the executor's falsy-id branch publishes a
    REJECTED plus a sweep-exempting ``order_rejected`` row for an order
    that may be live and resting. That is the exact false-terminal
    hazard this script exists downstream of, and it trades real money.
    A unique id is the cheap barrier that keeps the question from being
    asked at all. A uuid7 also fits Walutomat's 36-character
    ``submitId`` cap exactly, so it must not be prefixed.
"""

import asyncio
import json
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from typing import Any
from uuid import uuid7

from loguru import logger

from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt_admission import require_fenced_venue
from snapper.application.trade.live_halt_admission import require_live_halt_released
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import executable_live_quantity
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.config.credentials import CredentialVersion
from snapper.config.settings import get_bootstrap_settings
from snapper.config.settings import get_settings_service
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_dispatch import DispatchRejectedError
from snapper.data.order_resolution_dispatch import require_dispatch_guard
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerSnapshot
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_pool import initialize_executor_egress
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.infrastructure.symbols.functions import native_to_ccxt

logger.remove()
logger.add(sys.stderr, level="INFO")

DELAY_BETWEEN_SCENARIOS = 2.0
DELAY_AFTER_CREATE = 1.0
_LIVE_ORDERS_FLAG = "--allow-live-orders"
KRAKEN_FUTURES_DEMO_CREDENTIAL_REFUSED = "kraken_futures_demo_credential_refused"
KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED = "kraken_futures_environment_unsupported"


@dataclass(frozen=True)
class LiveOrderProbe:
    """Price and authorize each explicit operator probe before a venue write."""

    repository: Repository
    settings_service: SettingsService
    _unstored_kraken_ids: set[str] = field(default_factory=set, init=False)
    _pending_kraken_ids: dict[str, str] = field(default_factory=dict, init=False)
    """Kraken order IDs that a gate could not store yet. Every gate of this probe retries them."""

    async def require_enabled(self) -> None:
        """Only an enabled, readable live mode admits a probe order."""
        try:
            async with asyncio.timeout(2):
                mode = await self.settings_service.get_setting_fresh("live_trading_mode")
        except Exception as exc:
            raise LiveSubmitRefusalError("live_trading_mode_unavailable") from exc
        if mode != "enabled":
            raise LiveSubmitRefusalError("live_trading_mode_blocks_submit")

    async def submit(
        self,
        exchange: str,
        client: ExchangeClientBase,
        request: ExchangeOrderRequest,
        *,
        credential: CredentialVersion | None = None,
    ) -> ExchangeOrderSnapshot:
        """Use fresh EUR notional, mode and halt latch evidence before submitting this request.

        The released-latch read here is an early refusal only and takes no
        fence. The fence protects admission, not execution: the Kraken gate
        reserves and claims the send in one wallet transaction, and both steps
        prove the order against the latch under the shared latch lock, as for
        an executor order. A stop that commits after the claim does not stop
        the order on the wire. :meth:`_cancel_if_stopped` then cancels it on a
        best-effort basis. An aggressive probe can fill before that cancel
        lands, so a probe sent across a stop may trade.

        Args:
            exchange: Venue selected by the scenario runner.
            client: Connected venue client.
            request: Exact order terms selected for the probe.
            credential: Exact row used to configure a Kraken probe client.

        Returns:
            The venue's response to the admitted order.
        """
        require_fenced_venue(exchange)
        try:
            async with asyncio.timeout(5):
                instrument_id = await self.repository.get_instrument_public_id_by_symbol(
                    request.symbol, exchange, datetime.now(UTC)
                )
        except Exception as exc:
            raise LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) from exc
        terms = LiveOrderTerms(
            exchange,
            instrument_id,
            request.type.value,
            request.amount,
            request.price,
            request.side.value,
        )
        quantity = await executable_live_quantity(self.repository, terms)
        await require_live_order_notional(self.repository, replace(terms, quantity=quantity))
        await self.require_enabled()
        await require_live_halt_released(self.repository)
        prepared = replace(
            request, amount=float(quantity), enforce_notional_bound=exchange == "kraken"
        )
        try:
            placed = await self._submit_kraken(client, prepared, credential)
        except (DispatchGuardUnavailableError, DispatchRejectedError) as exc:
            raise LiveSubmitRefusalError("order_resolution_guard_required") from exc
        except OrderLimitPriceUnconfirmedError as exc:
            raise OrderNotionalWireBoundError(str(exc)) from exc
        await self._cancel_if_stopped(client, placed)
        return placed

    async def _cancel_if_stopped(
        self, client: ExchangeClientBase, placed: ExchangeOrderSnapshot
    ) -> None:
        """Try to cancel a probe order when a stop landed while it was being sent.

        A probe has no order command, so the halt sweep cannot see it. The
        cancel is best effort. An order that already filled, or a cancel that
        fails, is logged, and the stop is still reported. The executor's venue
        check is the second line for a resting order.
        """
        try:
            await require_live_halt_released(self.repository)
        except LiveSubmitRefusalError:
            try:
                await client.cancel_order(placed.id, placed.symbol)
            except Exception as exc:
                logger.critical(
                    "Probe order {} may have traded across a stop: cancel failed ({})",
                    placed.id,
                    type(exc).__name__,
                )
            raise

    async def _submit_kraken(
        self,
        client: ExchangeClientBase,
        request: ExchangeOrderRequest,
        credential: CredentialVersion | None,
    ) -> ExchangeOrderSnapshot:
        """Require the original order admission before even attempting a send claim."""
        gate = self._kraken_gate(client, credential)
        await require_dispatch_guard(
            self.repository,
            GuardKey(gate.credential.wallet_public_id, "kraken", request.client_order_id),
            request.symbol,
            request.side.value,
            request.amount,
        )
        return await gate.submit(
            replace(request, wallet_public_id=gate.credential.wallet_public_id), probe=True
        )

    def _kraken_gate(
        self, client: ExchangeClientBase, credential: CredentialVersion | None
    ) -> KrakenWalletAdmission:
        """Bind this invocation's client to its selected Kraken credential."""
        if (
            credential is None
            or not isinstance(client, KrakenExchangeClient)
            or not isinstance(self.repository, SQLAlchemyRepository)
        ):
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
        return KrakenWalletAdmission(
            self.repository,
            client,
            credential,
            self._record_wallet_issue,
            pending_order_ids=self._pending_kraken_ids,
        )

    def _record_wallet_issue(self, issue: WalletSafetyIssue) -> None:
        """Remember a storage failure so the scenario can finish before it exits non-zero."""
        if issue.client_id is not None:
            self._unstored_kraken_ids.add(issue.client_id)

    async def reconcile_kraken(
        self, client: ExchangeClientBase, credential: CredentialVersion | None, client_id: str
    ) -> None:
        """Settle a probe reservation and report any failure after venue cleanup.

        An order ID that could not be stored at the placement is stored here
        again. Only a second failure is reported.

        Args:
            client: Connected client that placed the order.
            credential: Exact Kraken revision loaded by the probe.
            client_id: Client order ID assigned by this probe.
        """
        gate = self._kraken_gate(client, credential)
        errors: list[str] = []
        try:
            if not await gate.reconcile_probe(client_id):
                errors.append(f"Kraken probe reservation {client_id} is still unresolved")
        except Exception as exc:
            errors.append(f"Kraken probe reservation {client_id} is still unresolved ({exc})")
        if client_id in self._unstored_kraken_ids:
            errors.insert(0, f"Kraken order ID could not be stored for {client_id}")
            self._unstored_kraken_ids.remove(client_id)
        if errors:
            raise RuntimeError(". ".join(errors))


@dataclass
class ProbeSettings:
    """Wallet credentials and the live policy authorized for this invocation."""

    walutomat_api_key: str = ""
    walutomat_private_key: str = ""
    kraken_api_key: str = ""
    kraken_api_secret: str = ""
    kraken_futures_api_key: str = ""
    kraken_futures_api_secret: str = ""
    kraken_futures_environment: object = "production"
    kraken_futures_ambiguous: bool = False
    live_orders: LiveOrderProbe | None = None
    kraken_credential: CredentialVersion | None = None


async def _submit_live_order(
    settings: ProbeSettings,
    exchange: str,
    client: ExchangeClientBase,
    request: ExchangeOrderRequest,
) -> ExchangeOrderSnapshot:
    """Keep direct runner calls closed unless an explicit probe policy is wired."""
    if settings.live_orders is None:
        raise LiveSubmitRefusalError(f"Live order probes require {_LIVE_ORDERS_FLAG}")
    if exchange == "kraken":
        return await settings.live_orders.submit(
            exchange, client, request, credential=settings.kraken_credential
        )
    return await settings.live_orders.submit(exchange, client, request)


@asynccontextmanager
async def _kraken_probe_order(
    settings: ProbeSettings, client: KrakenExchangeClient, request: ExchangeOrderRequest
) -> AsyncIterator[ExchangeOrderSnapshot]:
    """Keep the live client open for cancellation and reservation reconciliation."""
    policy = settings.live_orders
    if policy is None:
        raise LiveSubmitRefusalError(f"Live order probes require {_LIVE_ORDERS_FLAG}")
    placed = await _submit_live_order(settings, "kraken", client, request)
    try:
        yield placed
    finally:
        await policy.reconcile_kraken(client, settings.kraken_credential, request.client_order_id)


async def safe_get_ticker(client: KrakenExchangeClient, symbol: str) -> TickerSnapshot:
    """Retry a Kraken ticker with a missing timestamp through the same routed client.

    Args:
        client: Exchange client instance.
        symbol: Native symbol (e.g., BTC-EUR).

    Returns:
        TickerSnapshot with current bid/ask/last.
    """
    try:
        return await client.get_ticker(symbol)
    except TypeError:
        return await client.get_ticker(symbol, allow_missing_timestamp=True)


def snapshot_to_dict(snap: ExchangeOrderSnapshot) -> dict[str, Any]:
    """Convert ExchangeOrderSnapshot to a JSON-serializable dict.

    Args:
        snap: Order snapshot to convert.

    Returns:
        Dictionary with enum values converted to strings.
    """
    raw = asdict(snap)
    for key, val in raw.items():
        if hasattr(val, "value"):
            raw[key] = val.value
    return raw


def emit(exchange: str, scenario: str, step: str, data: Any) -> None:
    """Print a structured JSON fixture line.

    Args:
        exchange: Exchange name.
        scenario: Test scenario name.
        step: Step within scenario (create/fetch/cancel).
        data: Payload to include in the JSON output.
    """
    print(json.dumps({"exchange": exchange, "scenario": scenario, "step": step, "data": data}))


async def get_settings() -> ProbeSettings:
    """Load decrypted exchange credentials from ``wallet_credentials``.

    Wallet-scoped credentials live in the ``wallet_credentials`` table
    rather than ``AppSettings``. This helper queries every active
    live-money credential row, decrypts the Fernet envelope with the
    master password, and returns typed settings with the
    attribute names (``kraken_api_key`` / ``kraken_api_secret`` /
    etc.) the per-exchange runners downstream expect.

    Returns:
        Probe settings with decrypted venue credentials and the declared
        Kraken Futures environment (empty key strings when the corresponding
        wallet credential row is absent).
    """
    bootstrap = get_bootstrap_settings()
    repository = get_repository(bootstrap.db_url)
    rows = await repository.list_active_wallet_credentials(as_of=datetime.now(UTC))
    encryption = get_encryption_service()
    credentials = ProbeSettings()
    has_kraken_futures = False
    for row in rows:
        if row["credential_type"] == "paper":
            continue
        envelope = json.loads(encryption.decrypt(row["encrypted_payload"]))
        exchange = row["exchange"]
        if exchange == "kraken":
            if credentials.kraken_credential is not None:
                raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
            credentials.kraken_api_key = envelope.get("api_key", "")
            credentials.kraken_api_secret = envelope.get("api_secret", "")
            credentials.kraken_credential = CredentialVersion(
                row["public_id"],
                row["wallet_public_id"],
                exchange,
                row["credential_type"],
                row["timestamp"],
            )
        elif exchange == "kraken_futures":
            if has_kraken_futures:
                credentials.kraken_futures_ambiguous = True
                credentials.kraken_futures_api_key = ""
                credentials.kraken_futures_api_secret = ""
                credentials.kraken_futures_environment = "production"
            else:
                has_kraken_futures = True
                credentials.kraken_futures_api_key = envelope.get("api_key", "")
                credentials.kraken_futures_api_secret = envelope.get("api_secret", "")
                credentials.kraken_futures_environment = envelope.get("environment", "production")
        elif exchange == "walutomat":
            credentials.walutomat_api_key = envelope.get("api_key", "")
            credentials.walutomat_private_key = envelope.get("private_key_pem", "")
    return credentials


async def run_walutomat(settings: ProbeSettings, scenarios: list[str] | None = None) -> None:
    """Test order lifecycle on Walutomat EUR-PLN.

    Walutomat specifics:
    - Only limit orders (no market orders, P2P matching)
    - create_order returns minimal {"success": true, "result": {"orderId": "..."}}
    - cancel_order returns full order details via /orders/close
    - get_order returns full details via /orders?orderId=...
    - Minimum volume: 1.00 EUR (2 decimal places)

    Args:
        settings: Credential namespace returned by :func:`get_settings`.
        scenarios: Optional list of scenarios to run.
    """
    if not settings.walutomat_api_key:
        logger.warning("Walutomat: no API key, skipping")
        return
    all_scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    run = scenarios or all_scenarios
    client = WalutomatExchangeClient(
        api_key=settings.walutomat_api_key,
        private_key_data=settings.walutomat_private_key,
    )
    async with client:
        ticker = await client.get_ticker("EUR-PLN")
        mid = (ticker.bid + ticker.ask) / 2
        logger.info(f"Walutomat EUR-PLN: bid={ticker.bid}, ask={ticker.ask}, mid={mid:.4f}")

        if "passive_buy" in run:
            logger.info("Walutomat: passive_buy — deep bid")
            passive_price = round(ticker.bid * 0.95, 4)
            request = ExchangeOrderRequest(
                symbol="EUR-PLN",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=passive_price,
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "walutomat", client, request)
            emit("walutomat", "passive_buy", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id)
            emit("walutomat", "passive_buy", "fetch", snapshot_to_dict(fetched))

            canceled = await client.cancel_order(snap.id)
            emit("walutomat", "passive_buy", "cancel", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "passive_sell" in run:
            logger.info("Walutomat: passive_sell - deep ask")
            passive_price = round(ticker.ask * 1.05, 4)
            request = ExchangeOrderRequest(
                symbol="EUR-PLN",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=passive_price,
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "walutomat", client, request)
            emit("walutomat", "passive_sell", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id)
            emit("walutomat", "passive_sell", "fetch", snapshot_to_dict(fetched))

            canceled = await client.cancel_order(snap.id)
            emit("walutomat", "passive_sell", "cancel", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_buy" in run:
            logger.info("Walutomat: aggressive_buy — cross spread at ask")
            request = ExchangeOrderRequest(
                symbol="EUR-PLN",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=round(ticker.ask * 1.01, 4),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "walutomat", client, request)
            emit("walutomat", "aggressive_buy", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE * 3)

            fetched = await client.get_order(snap.id)
            emit("walutomat", "aggressive_buy", "fetch", snapshot_to_dict(fetched))
            if fetched.status.value != "closed":
                canceled = await client.cancel_order(snap.id)
                emit("walutomat", "aggressive_buy", "cancel_unfilled", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_sell" in run:
            logger.info("Walutomat: aggressive_sell — cross spread at bid")
            request = ExchangeOrderRequest(
                symbol="EUR-PLN",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=round(ticker.bid * 0.99, 4),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "walutomat", client, request)
            emit("walutomat", "aggressive_sell", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE * 3)

            fetched = await client.get_order(snap.id)
            emit("walutomat", "aggressive_sell", "fetch", snapshot_to_dict(fetched))
            if fetched.status.value != "closed":
                canceled = await client.cancel_order(snap.id)
                emit("walutomat", "aggressive_sell", "cancel_unfilled", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "cancel_inflight" in run:
            logger.info("Walutomat: cancel_inflight — create+cancel immediately")
            request = ExchangeOrderRequest(
                symbol="EUR-PLN",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=1.0,
                price=round(ticker.bid * 0.95, 4),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "walutomat", client, request)
            emit("walutomat", "cancel_inflight", "create", snapshot_to_dict(snap))

            canceled = await client.cancel_order(snap.id)
            emit("walutomat", "cancel_inflight", "cancel", snapshot_to_dict(canceled))


async def run_kraken_spot(settings: ProbeSettings, scenarios: list[str] | None = None) -> None:
    """Test order lifecycle on Kraken Spot BTC-EUR via CCXT path.

    Kraken specifics:
    - CCXT create_order may return status=None → subsequent fetch_order
    - CCXT cancel returns empty → subsequent fetch_order
    - Minimum: 0.0001 BTC
    - post_only via params["postOnly"]

    Args:
        settings: Credential namespace returned by :func:`get_settings`.
        scenarios: Optional list of scenarios to run.
    """
    if not settings.kraken_api_key or not settings.kraken_api_secret:
        logger.warning("Kraken Spot: no API keys, skipping")
        return
    all_scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    run = scenarios or all_scenarios
    client = KrakenExchangeClient(
        api_key=settings.kraken_api_key,
        api_secret=settings.kraken_api_secret,
        repository=None if settings.live_orders is None else settings.live_orders.repository,
    )
    async with client:
        ticker = await safe_get_ticker(client, "BTC-EUR")
        mid = (ticker.bid + ticker.ask) / 2
        logger.info(f"Kraken BTC-EUR: bid={ticker.bid}, ask={ticker.ask}, mid={mid:.2f}")

        if "passive_buy" in run:
            logger.info("Kraken: passive_buy — deep bid, post_only")
            passive_price = round(ticker.bid * 0.90, 1)
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=passive_price,
                client_order_id=str(uuid7()),
                post_only=True,
            )
            async with _kraken_probe_order(settings, client, request) as snap:
                emit("kraken", "passive_buy", "create", snapshot_to_dict(snap))
                await asyncio.sleep(DELAY_AFTER_CREATE)

                fetched = await client.get_order(snap.id, "BTC-EUR")
                emit("kraken", "passive_buy", "fetch", snapshot_to_dict(fetched))

                canceled = await client.cancel_order(snap.id, "BTC-EUR")
                emit("kraken", "passive_buy", "cancel", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "passive_sell" in run:
            logger.info("Kraken: passive_sell — deep ask, post_only")
            passive_price = round(ticker.ask * 1.10, 1)
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=passive_price,
                client_order_id=str(uuid7()),
                post_only=True,
            )
            async with _kraken_probe_order(settings, client, request) as snap:
                emit("kraken", "passive_sell", "create", snapshot_to_dict(snap))
                await asyncio.sleep(DELAY_AFTER_CREATE)

                fetched = await client.get_order(snap.id, "BTC-EUR")
                emit("kraken", "passive_sell", "fetch", snapshot_to_dict(fetched))

                canceled = await client.cancel_order(snap.id, "BTC-EUR")
                emit("kraken", "passive_sell", "cancel", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_buy" in run:
            logger.info("Kraken: aggressive_buy — at ask, immediate fill")
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.ask * 1.005, 1),
                client_order_id=str(uuid7()),
            )
            async with _kraken_probe_order(settings, client, request) as snap:
                emit("kraken", "aggressive_buy", "create", snapshot_to_dict(snap))
                await asyncio.sleep(DELAY_AFTER_CREATE)

                fetched = await client.get_order(snap.id, "BTC-EUR")
                emit("kraken", "aggressive_buy", "fetch", snapshot_to_dict(fetched))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_sell" in run:
            logger.info("Kraken: aggressive_sell — at bid, immediate fill")
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.bid * 0.995, 1),
                client_order_id=str(uuid7()),
            )
            async with _kraken_probe_order(settings, client, request) as snap:
                emit("kraken", "aggressive_sell", "create", snapshot_to_dict(snap))
                await asyncio.sleep(DELAY_AFTER_CREATE)

                fetched = await client.get_order(snap.id, "BTC-EUR")
                emit("kraken", "aggressive_sell", "fetch", snapshot_to_dict(fetched))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "cancel_inflight" in run:
            logger.info("Kraken: cancel_inflight — create+cancel immediately")
            request = ExchangeOrderRequest(
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.bid * 0.90, 1),
                client_order_id=str(uuid7()),
            )
            async with _kraken_probe_order(settings, client, request) as snap:
                emit("kraken", "cancel_inflight", "create", snapshot_to_dict(snap))

                canceled = await client.cancel_order(snap.id, "BTC-EUR")
                emit("kraken", "cancel_inflight", "cancel", snapshot_to_dict(canceled))


def _build_kraken_futures_client(settings: ProbeSettings) -> KrakenFuturesExchangeClient | None:
    """Validate the Kraken Futures credential environment and build a client.

    Refuses ``demo``, non-production, or ambiguous Futures credentials before
    constructing a client or touching any exchange endpoint. Diagnostic tokens
    never include API credentials or wallet identifiers.

    Args:
        settings: Loaded probe credentials for this invocation.

    Returns:
        Configured production client, or None when Futures keys are absent.

    Raises:
        LiveSubmitRefusalError: When multiple Futures credentials are active or
            the declared environment is ``demo`` or otherwise non-production.
    """
    if settings.kraken_futures_ambiguous:
        raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)
    environment = settings.kraken_futures_environment
    if type(environment) is str and environment == "demo":
        raise LiveSubmitRefusalError(KRAKEN_FUTURES_DEMO_CREDENTIAL_REFUSED)
    if type(environment) is not str or environment != "production":
        raise LiveSubmitRefusalError(KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED)
    if not settings.kraken_futures_api_key or not settings.kraken_futures_api_secret:
        logger.warning("Kraken Futures: no API keys, skipping")
        return None
    return KrakenFuturesExchangeClient(
        api_key=settings.kraken_futures_api_key,
        api_secret=settings.kraken_futures_api_secret,
    )


async def run_kraken_futures(settings: ProbeSettings, scenarios: list[str] | None = None) -> None:
    """Test order lifecycle on Kraken Futures BTC-USD-PERP.

    Kraken Futures specifics:
    - SDK-based (not CCXT), Trade.create_order() / cancel_order()
    - cancel returns minimal cancelStatus, need get_order for details
    - Leverage per-instrument (not per-order)
    - reduceOnly flag supported
    - post_only via orderType="post"
    - Minimum: 0.0001 BTC for BTC-USD-PERP (linear perpetual)

    Args:
        settings: Credential namespace returned by :func:`get_settings`.
        scenarios: Optional list of scenarios to run.
    """
    client = _build_kraken_futures_client(settings)
    if client is None:
        return
    all_scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    run = scenarios or all_scenarios
    symbol = "BTC-USD-PERP"
    async with client:

        ccxt_symbol = native_to_ccxt(symbol)
        ticker = await client.get_ticker(ccxt_symbol)
        mid = (ticker.bid + ticker.ask) / 2
        logger.info(f"Kraken Futures {symbol}: bid={ticker.bid}, ask={ticker.ask}, mid={mid:.2f}")

        if "passive_buy" in run:
            logger.info("Futures: passive_buy — deep bid, post_only")
            passive_price = round(ticker.bid * 0.90, 1)
            request = ExchangeOrderRequest(
                symbol=symbol,
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=passive_price,
                client_order_id=str(uuid7()),
                post_only=True,
            )
            snap = await _submit_live_order(settings, "kraken_futures", client, request)
            emit("kraken_futures", "passive_buy", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id, symbol)
            emit("kraken_futures", "passive_buy", "fetch", snapshot_to_dict(fetched))

            canceled = await client.cancel_order(snap.id, symbol)
            emit("kraken_futures", "passive_buy", "cancel", snapshot_to_dict(canceled))

            fetched_after = await client.get_order(snap.id, symbol)
            emit(
                "kraken_futures",
                "passive_buy",
                "fetch_after_cancel",
                snapshot_to_dict(fetched_after),
            )
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "passive_sell" in run:
            logger.info("Futures: passive_sell — deep ask, post_only")
            passive_price = round(ticker.ask * 1.10, 1)
            request = ExchangeOrderRequest(
                symbol=symbol,
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=passive_price,
                client_order_id=str(uuid7()),
                post_only=True,
            )
            snap = await _submit_live_order(settings, "kraken_futures", client, request)
            emit("kraken_futures", "passive_sell", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id, symbol)
            emit("kraken_futures", "passive_sell", "fetch", snapshot_to_dict(fetched))

            canceled = await client.cancel_order(snap.id, symbol)
            emit("kraken_futures", "passive_sell", "cancel", snapshot_to_dict(canceled))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_buy" in run:
            logger.info("Futures: aggressive_buy — at ask, immediate fill")
            request = ExchangeOrderRequest(
                symbol=symbol,
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.ask * 1.005, 1),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "kraken_futures", client, request)
            emit("kraken_futures", "aggressive_buy", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id, symbol)
            emit("kraken_futures", "aggressive_buy", "fetch", snapshot_to_dict(fetched))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "aggressive_sell" in run:
            logger.info("Futures: aggressive_sell — at bid, immediate fill")
            request = ExchangeOrderRequest(
                symbol=symbol,
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.bid * 0.995, 1),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "kraken_futures", client, request)
            emit("kraken_futures", "aggressive_sell", "create", snapshot_to_dict(snap))
            await asyncio.sleep(DELAY_AFTER_CREATE)

            fetched = await client.get_order(snap.id, symbol)
            emit("kraken_futures", "aggressive_sell", "fetch", snapshot_to_dict(fetched))
            await asyncio.sleep(DELAY_BETWEEN_SCENARIOS)

        if "cancel_inflight" in run:
            logger.info("Futures: cancel_inflight — create+cancel immediately")
            request = ExchangeOrderRequest(
                symbol=symbol,
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.0001,
                price=round(ticker.bid * 0.90, 1),
                client_order_id=str(uuid7()),
            )
            snap = await _submit_live_order(settings, "kraken_futures", client, request)
            emit("kraken_futures", "cancel_inflight", "create", snapshot_to_dict(snap))

            canceled = await client.cancel_order(snap.id, symbol)
            emit("kraken_futures", "cancel_inflight", "cancel", snapshot_to_dict(canceled))


EXCHANGE_RUNNERS = {
    "walutomat": run_walutomat,
    "kraken": run_kraken_spot,
    "kraken_futures": run_kraken_futures,
}


async def _run() -> int:
    """Main entry point — parse args and run selected exchanges/scenarios.

    Returns:
        Exit code (0 on success, 1 on error).
    """
    if _LIVE_ORDERS_FLAG not in sys.argv[1:]:
        print(f"Live order probes require {_LIVE_ORDERS_FLAG}")
        return 1
    args = [arg for arg in sys.argv[1:] if arg != _LIVE_ORDERS_FLAG]
    exchange_filter = args[0] if args else None
    scenario_filter = args[1:] if len(args) > 1 else None

    if exchange_filter and exchange_filter not in EXCHANGE_RUNNERS:
        print(f"Unknown exchange: {exchange_filter}")
        print(f"Available: {', '.join(EXCHANGE_RUNNERS)}")
        return 1

    bootstrap = get_bootstrap_settings()
    settings_service = await get_settings_service(bootstrap.db_url, bootstrap.zmq_broker_xsub)
    policy = LiveOrderProbe(get_repository(bootstrap.db_url), settings_service)
    try:
        await policy.require_enabled()
        settings = await get_settings()
    except LiveSubmitRefusalError as exc:
        logger.error("Live order probe refused: {}", exc.refusal_reason)
        return 1
    settings.live_orders = policy
    prefer_vpn = await initialize_executor_egress(settings_service)
    runners = (
        {exchange_filter: EXCHANGE_RUNNERS[exchange_filter]}
        if exchange_filter
        else EXCHANGE_RUNNERS
    )

    exit_code = 0
    for name, runner in runners.items():
        logger.info(f"=== {name.upper()} ===")
        try:
            with executor_egress_scope(
                exchange=name, operation="live_order_probe", prefer_vpn=prefer_vpn
            ):
                await runner(settings, scenario_filter)
        except Exception as exc:
            exit_code = 1
            logger.error(f"{name}: {exc}")
            emit(name, "ERROR", "exception", str(exc))

    return exit_code


def main() -> int:
    """Entry point.

    Returns:
        Exit code (0 on success, 1 on error).
    """
    return asyncio.run(_run())


if __name__ == "__main__":
    raise SystemExit(main())
