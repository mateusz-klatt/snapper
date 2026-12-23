"""Tests for test_live_orders script."""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call as mock_call
from unittest.mock import patch

import ccxt
import pytest

from scripts.test_live_orders import EXCHANGE_RUNNERS
from scripts.test_live_orders import KRAKEN_FUTURES_DEMO_CREDENTIAL_REFUSED
from scripts.test_live_orders import KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED
from scripts.test_live_orders import LiveOrderProbe
from scripts.test_live_orders import ProbeSettings
from scripts.test_live_orders import _kraken_probe_order
from scripts.test_live_orders import _submit_live_order
from scripts.test_live_orders import emit
from scripts.test_live_orders import get_settings
from scripts.test_live_orders import main
from scripts.test_live_orders import run_kraken_futures
from scripts.test_live_orders import run_kraken_spot
from scripts.test_live_orders import run_walutomat
from scripts.test_live_orders import safe_get_ticker
from scripts.test_live_orders import snapshot_to_dict
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.config.credentials import CredentialVersion
from snapper.core.ids import is_uuid7
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerSnapshot
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.infrastructure.network.egress_context import executor_prefers_vpn
from snapper.infrastructure.network.egress_context import resolve_egress_traffic
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from tests.helpers.live_admission import live_halt_row
from tests.helpers.live_admission import sell_limit_mark

LiveRunner = Callable[[ProbeSettings, list[str] | None], Awaitable[None]]


def _make_settings(**overrides: str) -> ProbeSettings:
    """Create mock settings with optional API keys.

    Args:
        **overrides: Key-value pairs to override defaults.

    Returns:
        Credentials and a passthrough policy for scenario transport tests.
    """

    async def transport(
        _exchange: str,
        client: ExchangeClientBase,
        request: ExchangeOrderRequest,
        *,
        credential: CredentialVersion | None = None,
    ) -> ExchangeOrderSnapshot:
        """Forward admitted orders to the scenario's mock client."""
        return await client.create_order(request)

    settings = ProbeSettings(
        live_orders=MagicMock(
            spec=LiveOrderProbe, repository=None, submit=AsyncMock(side_effect=transport)
        )
    )
    for key, value in overrides.items():
        setattr(settings, key, value)
    return settings


def _make_ticker(symbol: str, bid: float, ask: float) -> TickerSnapshot:
    """Create a deterministic ticker snapshot.

    Args:
        symbol: Native exchange symbol.
        bid: Best bid price.
        ask: Best ask price.

    Returns:
        TickerSnapshot with midpoint as last price.
    """
    return TickerSnapshot(symbol=symbol, bid=bid, ask=ask, last=(bid + ask) / 2, timestamp=1.0)


def _make_order_snapshot(
    order_id: str,
    symbol: str,
    side: OrderSideEnum,
    amount: float,
    price: float,
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
) -> ExchangeOrderSnapshot:
    """Create an order snapshot for runner client mocks.

    Args:
        order_id: Exchange order identifier.
        symbol: Native exchange symbol.
        side: Order side.
        amount: Order amount.
        price: Limit price.
        status: Snapshot status.

    Returns:
        ExchangeOrderSnapshot with coherent fill quantities.
    """
    filled = amount if status == ExchangeOrderStatusEnum.CLOSED else 0.0
    remaining = 0.0 if status == ExchangeOrderStatusEnum.CLOSED else amount
    return ExchangeOrderSnapshot(
        id=order_id,
        client_order_id=f"client-{order_id}",
        symbol=symbol,
        side=side,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=amount,
        price=price,
        status=status,
        filled=filled,
        remaining=remaining,
        timestamp=1.0,
    )


def _make_exchange_client(
    ticker: TickerSnapshot,
    create_snaps: list[ExchangeOrderSnapshot],
    get_snaps: list[ExchangeOrderSnapshot],
    cancel_snaps: list[ExchangeOrderSnapshot],
) -> MagicMock:
    """Create an async exchange client double.

    Args:
        ticker: Ticker returned by get_ticker.
        create_snaps: Snapshots returned by create_order in call order.
        get_snaps: Snapshots returned by get_order in call order.
        cancel_snaps: Snapshots returned by cancel_order in call order.

    Returns:
        MagicMock implementing the async client context manager protocol.
    """
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    client.get_ticker = AsyncMock(return_value=ticker)
    client.create_order = AsyncMock(side_effect=create_snaps)
    client.get_order = AsyncMock(side_effect=get_snaps)
    client.cancel_order = AsyncMock(side_effect=cancel_snaps)
    return client


def _json_lines(capsys: pytest.CaptureFixture[str]) -> list[JsonObject]:
    """Parse JSON fixture lines emitted to stdout.

    Args:
        capsys: Pytest capture fixture.

    Returns:
        List of parsed JSON objects.
    """
    output = capsys.readouterr().out.strip()
    return [cast(JsonObject, json.loads(line)) for line in output.splitlines() if line.strip()]


def _line_data(line: JsonObject) -> dict[str, JsonValue]:
    """Return the structured data payload from an emitted fixture.

    Args:
        line: Parsed fixture line.

    Returns:
        Nested fixture data object.
    """
    data = line["data"]
    assert isinstance(data, dict)
    return data


def _created_requests(client: MagicMock) -> list[ExchangeOrderRequest]:
    """Return all ExchangeOrderRequest objects passed to create_order.

    Args:
        client: Mock exchange client.

    Returns:
        Create order requests in await order.
    """
    requests: list[ExchangeOrderRequest] = []
    for call in client.create_order.await_args_list:
        request = call.args[0]
        assert isinstance(request, ExchangeOrderRequest)
        requests.append(request)
    return requests


def _assert_ids_unique_and_well_formed(client: MagicMock, expected_count: int) -> None:
    """Assert every submit in a run carried a distinct, uuid7-shaped id.

    Correlation ids are asserted by shape and distinctness rather than
    by literal value. A repeated id is the collision that turns into a
    venue duplicate-id refusal, which the submit path does not classify
    as ambiguous and which therefore becomes a false REJECTED plus a
    sweep-exempting durable row for a possibly-live order.

    Args:
        client: Mock exchange client the runner submitted through.
        expected_count: Number of submits the run should have made.
    """
    ids = [request.client_order_id for request in _created_requests(client)]
    assert len(ids) == expected_count
    assert all(is_uuid7(value) for value in ids)
    assert len(set(ids)) == expected_count


async def _run_with_client(
    runner: LiveRunner,
    settings: ProbeSettings,
    client_patch_target: str,
    client: MagicMock,
    scenarios: list[str] | None,
) -> MagicMock:
    """Run a live-order runner with a patched exchange client.

    Args:
        runner: Runner coroutine under test.
        settings: Credentials namespace for the runner.
        client_patch_target: Import path to the exchange client constructor.
        client: Mock client returned by the constructor.
        scenarios: Scenario filter passed to the runner.

    Returns:
        Mock constructor created by patch.
    """
    with (
        patch(client_patch_target, return_value=client) as constructor,
        patch("scripts.test_live_orders.asyncio.sleep", new_callable=AsyncMock),
    ):
        await runner(settings, scenarios)
    return constructor


def test_snapshot_to_dict_converts_enums() -> None:
    """Verify snapshot_to_dict converts enums to strings.

    Given: ExchangeOrderSnapshot with enum fields.
    When: snapshot_to_dict is called.
    Then: Enum values are converted to their string representations.
    """
    snap = ExchangeOrderSnapshot(
        id="test-id",
        client_order_id="cli-1",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=0.001,
        price=50000.0,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=0.001,
        timestamp=1234567890.0,
    )
    result = snapshot_to_dict(snap)
    assert result["side"] == "buy"
    assert result["type"] == "limit"
    assert result["status"] == "open"
    assert result["id"] == "test-id"
    assert result["amount"] == 0.001


def test_emit_outputs_json(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify emit prints structured JSON line.

    Given: Exchange, scenario, step, and data parameters.
    When: emit is called.
    Then: Stdout contains valid JSON with all fields.
    """
    emit("kraken", "passive_buy", "create", {"id": "abc"})
    output = capsys.readouterr().out.strip()
    parsed = json.loads(output)
    assert parsed["exchange"] == "kraken"
    assert parsed["scenario"] == "passive_buy"
    assert parsed["step"] == "create"
    assert parsed["data"] == {"id": "abc"}


def test_exchange_runners_has_all_exchanges() -> None:
    """Verify EXCHANGE_RUNNERS maps all live exchanges.

    Given: The EXCHANGE_RUNNERS constant.
    When: Keys are examined.
    Then: walutomat, kraken, kraken_futures all present.
    """
    assert set(EXCHANGE_RUNNERS.keys()) == {"walutomat", "kraken", "kraken_futures"}


@pytest.mark.asyncio
async def test_safe_get_ticker_uses_client_directly() -> None:
    """Verify safe_get_ticker returns client ticker when no error.

    Given: Client whose get_ticker succeeds.
    When: safe_get_ticker is called.
    Then: Returns the client's ticker directly.
    """
    expected = TickerSnapshot(
        symbol="BTC-EUR", bid=50000.0, ask=50001.0, last=50000.5, timestamp=1.0
    )
    client = MagicMock()
    client.get_ticker = AsyncMock(return_value=expected)
    result = await safe_get_ticker(client, "BTC-EUR")
    assert result.bid == 50000.0
    assert result.ask == 50001.0


@pytest.mark.asyncio
async def test_safe_get_ticker_fallback_on_type_error() -> None:
    """Use a routed ticker retry.

    Given: The first call fails while parsing a timestamp.
    When: The probe retries the ticker.
    Then: Both calls use the same ticker API.
    """
    expected = TickerSnapshot(symbol="BTC-EUR", bid=100, ask=101, last=100.5, timestamp=1)
    client = MagicMock()
    client.get_ticker = AsyncMock(side_effect=[TypeError("NoneType / float"), expected])
    assert await safe_get_ticker(client, "BTC-EUR") is expected
    assert client.get_ticker.await_args_list == [
        mock_call("BTC-EUR"),
        mock_call("BTC-EUR", allow_missing_timestamp=True),
    ]


@pytest.mark.asyncio
async def test_safe_get_ticker_fallback_uses_zero_for_missing_timestamp() -> None:
    """Dispatch both ticker attempts through the Spot router.

    Given: A Spot client returning a null timestamp.
    When: The probe retries through the private route.
    Then: The second response uses a zero timestamp.
    """
    client = KrakenExchangeClient()
    payload = {"symbol": "BTC/EUR", "bid": 100, "ask": 101, "last": 100.5, "timestamp": None}
    try:
        with (
            executor_egress_scope(
                exchange="kraken", operation="live_order_probe", prefer_vpn=False
            ),
            patch.object(client._ccxt_client, "fetch_ticker", return_value=payload) as fetch,
        ):
            result = await safe_get_ticker(client, "BTC-EUR")
        assert result.timestamp == 0.0
        assert fetch.call_args_list == [mock_call("BTC/EUR"), mock_call("BTC/EUR")]
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_safe_get_ticker_propagates_retry_failure() -> None:
    """Propagate a route error from the second ticker attempt.

    Given: A timestamp error followed by a routing error.
    When: The probe retries the ticker.
    Then: The routing error propagates.
    """
    client = MagicMock()
    client.get_ticker = AsyncMock(
        side_effect=[TypeError("NoneType / float"), AllRoutesQuarantinedError("route down")]
    )
    with pytest.raises(AllRoutesQuarantinedError, match="route down"):
        await safe_get_ticker(client, "BTC-EUR")


@pytest.mark.asyncio
@pytest.mark.parametrize("multiple_kraken_wallets", [False, True])
async def test_get_settings_decrypts_live_wallet_credentials(multiple_kraken_wallets: bool) -> None:
    """Verify get_settings reads and decrypts live wallet credentials.

    Given: Repository rows for paper, Kraken, Futures, Walutomat, and unknown exchanges.
    When: get_settings loads credentials.
    Then: Live credentials map to the expected settings, or ambiguous Kraken scope refuses.
    """
    rows: list[dict[str, str | datetime]] = [
        {
            "credential_type": "paper",
            "exchange": "kraken",
            "encrypted_payload": "paper",
        },
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken",
            "encrypted_payload": "kraken",
            "public_id": "kraken-credential",
            "wallet_public_id": "kraken-wallet",
            "timestamp": datetime.now(UTC),
        },
        {
            "credential_type": "live",
            "exchange": "kraken_futures",
            "encrypted_payload": "futures",
        },
        {
            "credential_type": "live",
            "exchange": "walutomat",
            "encrypted_payload": "walutomat",
        },
        {
            "credential_type": "live",
            "exchange": "unknown",
            "encrypted_payload": "unknown",
        },
    ]
    if multiple_kraken_wallets:
        rows.insert(2, {**rows[1], "wallet_public_id": "another-wallet"})
    repository = MagicMock()
    repository.list_active_wallet_credentials = AsyncMock(return_value=rows)
    encryption = MagicMock()
    encryption.decrypt = MagicMock(
        side_effect=[
            json.dumps({"api_key": "kraken-key", "api_secret": "kraken-secret"}),
            json.dumps({"api_key": "futures-key", "api_secret": "futures-secret"}),
            json.dumps({"api_key": "wal-key", "private_key_pem": "wal-private"}),
            json.dumps({"api_key": "unused"}),
        ]
    )
    with (
        patch(
            "scripts.test_live_orders.get_bootstrap_settings",
            return_value=SimpleNamespace(db_url="sqlite:///test.db"),
        ),
        patch("scripts.test_live_orders.get_repository", return_value=repository),
        patch("scripts.test_live_orders.get_encryption_service", return_value=encryption),
    ):
        if multiple_kraken_wallets:
            with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
                await get_settings()
            return
        settings = await get_settings()
    assert settings.kraken_api_key == "kraken-key"
    assert settings.kraken_api_secret == "kraken-secret"
    assert settings.kraken_futures_api_key == "futures-key"
    assert settings.kraken_futures_api_secret == "futures-secret"
    assert settings.kraken_futures_environment == "production"
    assert settings.kraken_futures_ambiguous is False
    assert settings.walutomat_api_key == "wal-key"
    assert settings.walutomat_private_key == "wal-private"
    repository.list_active_wallet_credentials.assert_awaited_once()
    assert encryption.decrypt.call_count == 4


@pytest.mark.asyncio
async def test_run_walutomat_skips_without_api_key() -> None:
    """Verify run_walutomat does nothing when no API key configured.

    Given: Settings with empty walutomat_api_key.
    When: run_walutomat is called.
    Then: Returns without error (no orders placed).
    """
    settings = _make_settings()
    await run_walutomat(settings)


@pytest.mark.asyncio
async def test_run_kraken_spot_skips_without_api_key() -> None:
    """Verify run_kraken_spot does nothing when no API keys configured.

    Given: Settings with empty kraken_api_key.
    When: run_kraken_spot is called.
    Then: Returns without error.
    """
    settings = _make_settings()
    await run_kraken_spot(settings)


@pytest.mark.asyncio
async def test_run_kraken_futures_skips_without_api_key() -> None:
    """Verify run_kraken_futures does nothing when no API keys configured.

    Given: Settings with empty kraken_futures_api_key.
    When: run_kraken_futures is called.
    Then: Returns without error.
    """
    settings = _make_settings()
    await run_kraken_futures(settings)


@pytest.mark.asyncio
async def test_run_walutomat_passive_buy(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify run_walutomat creates, fetches, and cancels passive buy.

    Given: Mock Walutomat client with ticker and order operations.
    When: run_walutomat is called for passive_buy scenario.
    Then: Three JSON lines are emitted (create, fetch, cancel).
    """
    mock_snap = ExchangeOrderSnapshot(
        id="test-wal-001",
        client_order_id="cli-1",
        symbol="EUR-PLN",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=4.0,
        status=ExchangeOrderStatusEnum.PENDING,
        filled=0.0,
        remaining=1.0,
        timestamp=1.0,
    )
    mock_client = AsyncMock()
    mock_client.get_ticker = AsyncMock(
        return_value=TickerSnapshot(symbol="EUR-PLN", bid=4.28, ask=4.29, last=4.285, timestamp=1.0)
    )
    mock_client.create_order = AsyncMock(return_value=mock_snap)
    mock_client.get_order = AsyncMock(return_value=mock_snap)
    mock_client.cancel_order = AsyncMock(return_value=mock_snap)
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=None)

    settings = _make_settings(walutomat_api_key="key", walutomat_private_key="pk")
    with (
        patch("scripts.test_live_orders.WalutomatExchangeClient", return_value=mock_client),
        patch("scripts.test_live_orders.asyncio.sleep", new_callable=AsyncMock),
    ):
        await run_walutomat(settings, ["passive_buy"])

    output = capsys.readouterr().out.strip()
    lines = [json.loads(line) for line in output.split("\n") if line.strip()]
    assert len(lines) == 3
    assert lines[0]["step"] == "create"
    assert lines[1]["step"] == "fetch"
    assert lines[2]["step"] == "cancel"


@pytest.mark.parametrize(
    (
        "scenario",
        "expected_side",
        "expected_price",
        "expected_steps",
        "expected_get_count",
        "expected_cancel_count",
    ),
    [
        (
            "passive_buy",
            OrderSideEnum.BUY,
            3.99,
            ("create", "fetch", "cancel"),
            1,
            1,
        ),
        (
            "passive_sell",
            OrderSideEnum.SELL,
            4.515,
            ("create", "fetch", "cancel"),
            1,
            1,
        ),
        (
            "aggressive_buy",
            OrderSideEnum.BUY,
            4.343,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "aggressive_sell",
            OrderSideEnum.SELL,
            4.158,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "cancel_inflight",
            OrderSideEnum.BUY,
            3.99,
            ("create", "cancel"),
            0,
            1,
        ),
    ],
)
@pytest.mark.asyncio
async def test_run_walutomat_scenario_places_expected_order(
    capsys: pytest.CaptureFixture[str],
    scenario: str,
    expected_side: OrderSideEnum,
    expected_price: float,
    expected_steps: tuple[str, ...],
    expected_get_count: int,
    expected_cancel_count: int,
) -> None:
    """Verify each Walutomat scenario uses the expected client calls.

    Given: A mocked Walutomat client and one selected scenario.
    When: run_walutomat executes the scenario.
    Then: The request, subsequent calls, and emitted fixtures match the scenario.

    The correlation id is asserted by SHAPE, not by literal value.
    These scenarios used to label the id with the scenario name and the
    wall-clock second, and the tests pinned the resulting string against
    a frozen clock — which is precisely what made the collision
    invisible: two concurrent runs of the same scenario within one
    second mint the same id, and a venue duplicate-id refusal is a plain
    ExchangeError. Kraken spot now treats that unclassified shape as
    ambiguous (#100) rather than as a rejection, but this Walutomat path
    carries no such classification, so the collision still resolves
    through whatever the venue client decides — a barrier not worth
    leaning on when a unique id removes the question. A uuid7 has no
    such collision mode, and there is no literal left to pin. Uniqueness across a whole run is
    pinned separately by the all-scenarios test.
    """
    symbol = "EUR-PLN"
    amount = 1.0
    created = _make_order_snapshot(
        f"{scenario}-created", symbol, expected_side, amount, expected_price
    )
    fetched_status = (
        ExchangeOrderStatusEnum.CLOSED
        if scenario.startswith("aggressive")
        else ExchangeOrderStatusEnum.OPEN
    )
    get_snaps = [
        _make_order_snapshot(
            f"{scenario}-fetched",
            symbol,
            expected_side,
            amount,
            expected_price,
            fetched_status,
        )
    ] * expected_get_count
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            expected_side,
            amount,
            expected_price,
            ExchangeOrderStatusEnum.CANCELED,
        )
    ] * expected_cancel_count
    client = _make_exchange_client(
        _make_ticker(symbol, 4.2, 4.3),
        [created],
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(walutomat_api_key="key", walutomat_private_key="private")

    constructor = await _run_with_client(
        run_walutomat,
        settings,
        "scripts.test_live_orders.WalutomatExchangeClient",
        client,
        [scenario],
    )

    constructor.assert_called_once_with(api_key="key", private_key_data="private")
    client.get_ticker.assert_awaited_once_with(symbol)
    request = _created_requests(client)[0]
    assert request.symbol == symbol
    assert request.side == expected_side
    assert request.type == ExchangeOrderTypeEnum.LIMIT
    assert request.amount == amount
    assert request.price == expected_price
    assert is_uuid7(request.client_order_id)
    assert client.get_order.await_count == expected_get_count
    assert client.cancel_order.await_count == expected_cancel_count
    if expected_get_count:
        client.get_order.assert_awaited_once_with(created.id)
    if expected_cancel_count:
        client.cancel_order.assert_awaited_once_with(created.id)

    lines = _json_lines(capsys)
    assert [line["step"] for line in lines] == list(expected_steps)
    assert all(line["exchange"] == "walutomat" for line in lines)
    assert all(line["scenario"] == scenario for line in lines)
    create_data = _line_data(lines[0])
    assert create_data["id"] == created.id
    assert create_data["side"] == expected_side.value
    assert create_data["type"] == ExchangeOrderTypeEnum.LIMIT.value


@pytest.mark.asyncio
async def test_run_walutomat_defaults_to_all_scenarios(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify Walutomat runs every scenario when no filter is provided.

    Given: A mocked Walutomat client with enough snapshots for all scenarios.
    When: run_walutomat is called without a scenario filter.
    Then: All creates, fetches, cancels, and unfilled aggressive cancels are emitted.
    """
    symbol = "EUR-PLN"
    scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    sides = {
        "passive_buy": OrderSideEnum.BUY,
        "passive_sell": OrderSideEnum.SELL,
        "aggressive_buy": OrderSideEnum.BUY,
        "aggressive_sell": OrderSideEnum.SELL,
        "cancel_inflight": OrderSideEnum.BUY,
    }
    prices = {
        "passive_buy": 3.99,
        "passive_sell": 4.515,
        "aggressive_buy": 4.343,
        "aggressive_sell": 4.158,
        "cancel_inflight": 3.99,
    }
    create_snaps = [
        _make_order_snapshot(f"{scenario}-created", symbol, sides[scenario], 1.0, prices[scenario])
        for scenario in scenarios
    ]
    get_snaps = [
        _make_order_snapshot(f"{scenario}-fetched", symbol, sides[scenario], 1.0, prices[scenario])
        for scenario in scenarios
        if scenario != "cancel_inflight"
    ]
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            sides[scenario],
            1.0,
            prices[scenario],
            ExchangeOrderStatusEnum.CANCELED,
        )
        for scenario in scenarios
    ]
    client = _make_exchange_client(
        _make_ticker(symbol, 4.2, 4.3),
        create_snaps,
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(walutomat_api_key="key", walutomat_private_key="private")

    await _run_with_client(
        run_walutomat,
        settings,
        "scripts.test_live_orders.WalutomatExchangeClient",
        client,
        None,
    )

    assert client.create_order.await_count == 5
    assert client.get_order.await_count == 4
    assert client.cancel_order.await_count == 5
    _assert_ids_unique_and_well_formed(client, 5)
    lines = _json_lines(capsys)
    assert len(lines) == 14
    assert [line["scenario"] for line in lines if line["step"] == "create"] == scenarios
    assert ("aggressive_buy", "cancel_unfilled") in [
        (line["scenario"], line["step"]) for line in lines
    ]
    assert ("aggressive_sell", "cancel_unfilled") in [
        (line["scenario"], line["step"]) for line in lines
    ]


@pytest.mark.parametrize(
    (
        "scenario",
        "expected_side",
        "expected_price",
        "expected_post_only",
        "expected_steps",
        "expected_get_count",
        "expected_cancel_count",
    ),
    [
        (
            "passive_buy",
            OrderSideEnum.BUY,
            45000.0,
            True,
            ("create", "fetch", "cancel"),
            1,
            1,
        ),
        (
            "passive_sell",
            OrderSideEnum.SELL,
            55110.0,
            True,
            ("create", "fetch", "cancel"),
            1,
            1,
        ),
        (
            "aggressive_buy",
            OrderSideEnum.BUY,
            50350.5,
            False,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "aggressive_sell",
            OrderSideEnum.SELL,
            49750.0,
            False,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "cancel_inflight",
            OrderSideEnum.BUY,
            45000.0,
            False,
            ("create", "cancel"),
            0,
            1,
        ),
    ],
)
@pytest.mark.asyncio
async def test_run_kraken_spot_scenario_places_expected_order(
    capsys: pytest.CaptureFixture[str],
    scenario: str,
    expected_side: OrderSideEnum,
    expected_price: float,
    expected_post_only: bool,
    expected_steps: tuple[str, ...],
    expected_get_count: int,
    expected_cancel_count: int,
) -> None:
    """Verify each Kraken Spot scenario uses the expected client calls.

    Given: A mocked Kraken Spot client and one selected scenario.
    When: run_kraken_spot executes the scenario.
    Then: The request, subsequent calls, and emitted fixtures match the scenario.

    The client_order_id assertion matters twice over: these five
    scenarios used to submit with NO correlation id at all against a
    real Kraken account, the one place either venue-boundary defect
    reached a live venue. It is asserted by SHAPE — see the Walutomat
    sibling for why a literal, scenario-and-clock id was itself a
    collision hazard in a real-money script.
    """
    symbol = "BTC-EUR"
    amount = 0.0001
    created = _make_order_snapshot(
        f"{scenario}-created", symbol, expected_side, amount, expected_price
    )
    get_snaps = [
        _make_order_snapshot(f"{scenario}-fetched", symbol, expected_side, amount, expected_price)
    ] * expected_get_count
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            expected_side,
            amount,
            expected_price,
            ExchangeOrderStatusEnum.CANCELED,
        )
    ] * expected_cancel_count
    client = _make_exchange_client(
        _make_ticker(symbol, 50000.0, 50100.0),
        [created],
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(kraken_api_key="key", kraken_api_secret="secret")

    constructor = await _run_with_client(
        run_kraken_spot,
        settings,
        "scripts.test_live_orders.KrakenExchangeClient",
        client,
        [scenario],
    )

    constructor.assert_called_once_with(api_key="key", api_secret="secret", repository=None)
    client.get_ticker.assert_awaited_once_with(symbol)
    request = _created_requests(client)[0]
    assert request.symbol == symbol
    assert request.side == expected_side
    assert request.type == ExchangeOrderTypeEnum.LIMIT
    assert request.amount == amount
    assert request.price == expected_price
    assert request.post_only is expected_post_only
    assert is_uuid7(request.client_order_id)
    assert client.get_order.await_count == expected_get_count
    assert client.cancel_order.await_count == expected_cancel_count
    assert [call.args for call in client.get_order.await_args_list] == [
        (created.id, symbol)
    ] * expected_get_count
    assert [call.args for call in client.cancel_order.await_args_list] == [
        (created.id, symbol)
    ] * expected_cancel_count

    lines = _json_lines(capsys)
    assert [line["step"] for line in lines] == list(expected_steps)
    assert all(line["exchange"] == "kraken" for line in lines)
    assert all(line["scenario"] == scenario for line in lines)
    create_data = _line_data(lines[0])
    assert create_data["id"] == created.id
    assert create_data["side"] == expected_side.value
    assert create_data["type"] == ExchangeOrderTypeEnum.LIMIT.value


@pytest.mark.asyncio
async def test_run_kraken_spot_defaults_to_all_scenarios(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify Kraken Spot runs every scenario when no filter is provided.

    Given: A mocked Kraken Spot client with enough snapshots for all scenarios.
    When: run_kraken_spot is called without a scenario filter.
    Then: All expected creates, fetches, and cancels are emitted.
    """
    symbol = "BTC-EUR"
    scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    sides = {
        "passive_buy": OrderSideEnum.BUY,
        "passive_sell": OrderSideEnum.SELL,
        "aggressive_buy": OrderSideEnum.BUY,
        "aggressive_sell": OrderSideEnum.SELL,
        "cancel_inflight": OrderSideEnum.BUY,
    }
    prices = {
        "passive_buy": 45000.0,
        "passive_sell": 55110.0,
        "aggressive_buy": 50350.5,
        "aggressive_sell": 49750.0,
        "cancel_inflight": 45000.0,
    }
    create_snaps = [
        _make_order_snapshot(
            f"{scenario}-created", symbol, sides[scenario], 0.0001, prices[scenario]
        )
        for scenario in scenarios
    ]
    get_snaps = [
        _make_order_snapshot(
            f"{scenario}-fetched", symbol, sides[scenario], 0.0001, prices[scenario]
        )
        for scenario in scenarios
        if scenario != "cancel_inflight"
    ]
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            sides[scenario],
            0.0001,
            prices[scenario],
            ExchangeOrderStatusEnum.CANCELED,
        )
        for scenario in ("passive_buy", "passive_sell", "cancel_inflight")
    ]
    client = _make_exchange_client(
        _make_ticker(symbol, 50000.0, 50100.0),
        create_snaps,
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(kraken_api_key="key", kraken_api_secret="secret")

    await _run_with_client(
        run_kraken_spot,
        settings,
        "scripts.test_live_orders.KrakenExchangeClient",
        client,
        None,
    )

    assert client.create_order.await_count == 5
    assert client.get_order.await_count == 4
    assert client.cancel_order.await_count == 3
    _assert_ids_unique_and_well_formed(client, 5)
    lines = _json_lines(capsys)
    assert len(lines) == 12
    assert [line["scenario"] for line in lines if line["step"] == "create"] == scenarios


@pytest.mark.parametrize(
    (
        "scenario",
        "expected_side",
        "expected_price",
        "expected_post_only",
        "expected_steps",
        "expected_get_count",
        "expected_cancel_count",
    ),
    [
        (
            "passive_buy",
            OrderSideEnum.BUY,
            45000.0,
            True,
            ("create", "fetch", "cancel", "fetch_after_cancel"),
            2,
            1,
        ),
        (
            "passive_sell",
            OrderSideEnum.SELL,
            55110.0,
            True,
            ("create", "fetch", "cancel"),
            1,
            1,
        ),
        (
            "aggressive_buy",
            OrderSideEnum.BUY,
            50350.5,
            False,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "aggressive_sell",
            OrderSideEnum.SELL,
            49750.0,
            False,
            ("create", "fetch"),
            1,
            0,
        ),
        (
            "cancel_inflight",
            OrderSideEnum.BUY,
            45000.0,
            False,
            ("create", "cancel"),
            0,
            1,
        ),
    ],
)
@pytest.mark.asyncio
async def test_run_kraken_futures_scenario_places_expected_order(
    capsys: pytest.CaptureFixture[str],
    scenario: str,
    expected_side: OrderSideEnum,
    expected_price: float,
    expected_post_only: bool,
    expected_steps: tuple[str, ...],
    expected_get_count: int,
    expected_cancel_count: int,
) -> None:
    """Verify each Kraken Futures scenario uses the expected client calls.

    Given: A mocked Kraken Futures client and one selected scenario.
    When: run_kraken_futures executes the scenario.
    Then: The request, subsequent calls, and emitted fixtures match the scenario.

    The correlation id is asserted by SHAPE — see the Walutomat sibling
    for why the previous scenario-and-clock literal was itself a
    collision hazard in a real-money script.
    """
    symbol = "BTC-USD-PERP"
    amount = 0.0001
    created = _make_order_snapshot(
        f"{scenario}-created", symbol, expected_side, amount, expected_price
    )
    get_snaps = [
        _make_order_snapshot(
            f"{scenario}-fetched-{index}",
            symbol,
            expected_side,
            amount,
            expected_price,
        )
        for index in range(expected_get_count)
    ]
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            expected_side,
            amount,
            expected_price,
            ExchangeOrderStatusEnum.CANCELED,
        )
    ] * expected_cancel_count
    client = _make_exchange_client(
        _make_ticker(symbol, 50000.0, 50100.0),
        [created],
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(
        kraken_futures_api_key="key",
        kraken_futures_api_secret="secret",
    )

    with patch(
        "scripts.test_live_orders.native_to_ccxt", return_value="PF_XBTUSD"
    ) as convert_symbol:
        constructor = await _run_with_client(
            run_kraken_futures,
            settings,
            "scripts.test_live_orders.KrakenFuturesExchangeClient",
            client,
            [scenario],
        )

    constructor.assert_called_once_with(api_key="key", api_secret="secret")
    convert_symbol.assert_called_once_with(symbol)
    client.get_ticker.assert_awaited_once_with("PF_XBTUSD")
    request = _created_requests(client)[0]
    assert request.symbol == symbol
    assert request.side == expected_side
    assert request.type == ExchangeOrderTypeEnum.LIMIT
    assert request.amount == amount
    assert request.price == expected_price
    assert is_uuid7(request.client_order_id)
    assert request.post_only is expected_post_only
    assert client.get_order.await_count == expected_get_count
    assert client.cancel_order.await_count == expected_cancel_count
    assert [call.args for call in client.get_order.await_args_list] == [
        (created.id, symbol)
    ] * expected_get_count
    assert [call.args for call in client.cancel_order.await_args_list] == [
        (created.id, symbol)
    ] * expected_cancel_count

    lines = _json_lines(capsys)
    assert [line["step"] for line in lines] == list(expected_steps)
    assert all(line["exchange"] == "kraken_futures" for line in lines)
    assert all(line["scenario"] == scenario for line in lines)
    create_data = _line_data(lines[0])
    assert create_data["id"] == created.id
    assert create_data["side"] == expected_side.value
    assert create_data["type"] == ExchangeOrderTypeEnum.LIMIT.value


@pytest.mark.asyncio
async def test_run_kraken_futures_defaults_to_all_scenarios(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify Kraken Futures runs every scenario when no filter is provided.

    Given: A mocked Kraken Futures client with enough snapshots for all scenarios.
    When: run_kraken_futures is called without a scenario filter.
    Then: All expected creates, fetches, cancels, and post-cancel fetch are emitted.
    """
    symbol = "BTC-USD-PERP"
    scenarios = [
        "passive_buy",
        "passive_sell",
        "aggressive_buy",
        "aggressive_sell",
        "cancel_inflight",
    ]
    sides = {
        "passive_buy": OrderSideEnum.BUY,
        "passive_sell": OrderSideEnum.SELL,
        "aggressive_buy": OrderSideEnum.BUY,
        "aggressive_sell": OrderSideEnum.SELL,
        "cancel_inflight": OrderSideEnum.BUY,
    }
    prices = {
        "passive_buy": 45000.0,
        "passive_sell": 55110.0,
        "aggressive_buy": 50350.5,
        "aggressive_sell": 49750.0,
        "cancel_inflight": 45000.0,
    }
    create_snaps = [
        _make_order_snapshot(
            f"{scenario}-created", symbol, sides[scenario], 0.0001, prices[scenario]
        )
        for scenario in scenarios
    ]
    get_snaps = [
        _make_order_snapshot("passive_buy-fetched", symbol, OrderSideEnum.BUY, 0.0001, 45000.0),
        _make_order_snapshot(
            "passive_buy-fetched-after-cancel",
            symbol,
            OrderSideEnum.BUY,
            0.0001,
            45000.0,
            ExchangeOrderStatusEnum.CANCELED,
        ),
        _make_order_snapshot("passive_sell-fetched", symbol, OrderSideEnum.SELL, 0.0001, 55110.0),
        _make_order_snapshot("aggressive_buy-fetched", symbol, OrderSideEnum.BUY, 0.0001, 50350.5),
        _make_order_snapshot(
            "aggressive_sell-fetched",
            symbol,
            OrderSideEnum.SELL,
            0.0001,
            49750.0,
        ),
    ]
    cancel_snaps = [
        _make_order_snapshot(
            f"{scenario}-canceled",
            symbol,
            sides[scenario],
            0.0001,
            prices[scenario],
            ExchangeOrderStatusEnum.CANCELED,
        )
        for scenario in ("passive_buy", "passive_sell", "cancel_inflight")
    ]
    client = _make_exchange_client(
        _make_ticker(symbol, 50000.0, 50100.0),
        create_snaps,
        get_snaps,
        cancel_snaps,
    )
    settings = _make_settings(
        kraken_futures_api_key="key",
        kraken_futures_api_secret="secret",
    )

    with patch("scripts.test_live_orders.native_to_ccxt", return_value="PF_XBTUSD"):
        await _run_with_client(
            run_kraken_futures,
            settings,
            "scripts.test_live_orders.KrakenFuturesExchangeClient",
            client,
            None,
        )

    assert client.create_order.await_count == 5
    assert client.get_order.await_count == 5
    _assert_ids_unique_and_well_formed(client, 5)
    assert client.cancel_order.await_count == 3
    lines = _json_lines(capsys)
    assert len(lines) == 13
    assert [line["scenario"] for line in lines if line["step"] == "create"] == scenarios
    assert ("passive_buy", "fetch_after_cancel") in [
        (line["scenario"], line["step"]) for line in lines
    ]


def test_main_runs_without_keys() -> None:
    """Verify main exits cleanly when no API keys configured.

    Given: Mock settings with no exchange credentials.
    When: main is called.
    Then: Returns 0 without errors.
    """
    mock_settings = _make_settings()
    with (
        patch(
            "scripts.test_live_orders.get_settings",
            new_callable=AsyncMock,
            return_value=mock_settings,
        ),
        patch("sys.argv", ["test_live_orders.py", "--allow-live-orders"]),
        patch(
            "scripts.test_live_orders.get_settings_service",
            new_callable=AsyncMock,
            return_value=MagicMock(
                get_setting=MagicMock(return_value=False),
                get_setting_fresh=AsyncMock(return_value="enabled"),
            ),
        ),
    ):
        result = main()
    assert result == 0


def test_main_unknown_exchange() -> None:
    """Verify main returns 1 for unknown exchange name.

    Given: argv with unknown exchange name.
    When: main is called.
    Then: Returns 1.
    """
    mock_settings = _make_settings()
    with (
        patch(
            "scripts.test_live_orders.get_settings",
            new_callable=AsyncMock,
            return_value=mock_settings,
        ),
        patch("sys.argv", ["test_live_orders.py", "--allow-live-orders", "nonexistent"]),
    ):
        result = main()
    assert result == 1


def test_main_requires_explicit_live_flag_before_bootstrap() -> None:
    """Keep accidental script startup away from credentials and venues.

    Given: A normal invocation without the operator flag.
    When: The script starts.
    Then: It exits nonzero before reading bootstrap settings.
    """
    with (
        patch("sys.argv", ["test_live_orders.py", "kraken", "passive_buy"]),
        patch("scripts.test_live_orders.get_bootstrap_settings") as bootstrap,
    ):
        assert main() == 1
    bootstrap.assert_not_called()


@pytest.mark.parametrize("mode", ["halted", "reduce_only", None])
def test_main_checks_live_mode_before_credentials(mode: str | None) -> None:
    """Block probes while the live interlock is closed.

    Given: The operator flag and a stored mode that does not admit submits.
    When: The script initializes.
    Then: It returns nonzero before loading credentials.
    """
    with (
        patch("sys.argv", ["test_live_orders.py", "--allow-live-orders"]),
        patch("scripts.test_live_orders.get_repository"),
        patch(
            "scripts.test_live_orders.get_settings_service",
            return_value=MagicMock(get_setting_fresh=AsyncMock(return_value=mode)),
        ),
        patch("scripts.test_live_orders.get_settings", new_callable=AsyncMock) as credentials,
    ):
        assert main() == 1
    credentials.assert_not_awaited()


def _probe_request(price: float = 25_000.0) -> ExchangeOrderRequest:
    """Build a live limit with a quantity of one thousandth of a base unit."""
    return ExchangeOrderRequest(
        symbol="BTC-EUR",
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=0.001,
        price=price,
        client_order_id="test-probe",
    )


def _probe_policy(exchange: str = "kraken") -> tuple[LiveOrderProbe, MagicMock, AsyncMock]:
    """Supply current instrument and risk settings for an isolated live probe."""
    repository = MagicMock(
        spec=SQLAlchemyRepository,
        get_instrument_public_id_by_symbol=AsyncMock(return_value="btc-eur"),
        get_instrument_spec=AsyncMock(return_value={"lot_size": 0.00000001}),
        get_active_setting_value=AsyncMock(
            side_effect=lambda key: (LIVE_NOTIONAL_DEFAULTS[key], False)
        ),
        get_active_latest_1m_candle_price=AsyncMock(return_value=sell_limit_mark()),
        get_active_instrument_valuation_metadata=AsyncMock(
            return_value={"exchange": exchange, "base": "BTC", "quote": "EUR", "spec": None}
        ),
    )
    session = repository.session.return_value.__aenter__.return_value
    session.scalars = AsyncMock(
        return_value=MagicMock(all=MagicMock(return_value=[live_halt_row(latched=False)]))
    )
    mode = AsyncMock(return_value="enabled")
    return LiveOrderProbe(repository, MagicMock(get_setting_fresh=mode)), repository, mode


async def test_direct_runner_cannot_submit_without_operator_policy() -> None:
    """Refuse a direct runner call that lacks the CLI permission.

    Given: A probe request without an authorized live policy.
    When: The common runner submit helper is called.
    Then: The client is never consulted.
    """
    client = AsyncMock(spec=ExchangeClientBase)
    with pytest.raises(LiveSubmitRefusalError, match="--allow-live-orders"):
        await _submit_live_order(ProbeSettings(), "kraken", client, _probe_request())
    with pytest.raises(LiveSubmitRefusalError, match="--allow-live-orders"):
        async with _kraken_probe_order(ProbeSettings(), client, _probe_request()):
            pytest.fail("the Kraken spot scenario submitted without a live policy")
    client.create_order.assert_not_awaited()


@pytest.mark.parametrize(
    ("exchange", "reason"),
    [
        ("kraken", "order_resolution_guard_required"),
        ("kraken_futures", "live_halt_unfenced_venue"),
        ("walutomat", "live_halt_unfenced_venue"),
    ],
)
async def test_live_probe_requires_preexisting_durable_admission(
    exchange: str, reason: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Direct scenarios have no durable guard and cannot send a fresh client ID.

    Given: The mode and amount permit the order but the database has no original CREATE.
    When: An operator probe attempts to place it.
    Then: Neither the wallet submit nor a direct venue write is attempted.
    """
    policy, repository, _ = _probe_policy(exchange)
    evidence = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'guards.db'}")
    await evidence.create_all()
    repository.session = evidence.session
    repository.dialect_name = evidence.dialect_name
    client = AsyncMock(spec=KrakenExchangeClient)
    credential = CredentialVersion(
        "revision",
        "00000000-0000-7000-8000-000000000001",
        exchange,
        "api_key_secret",
        datetime.now(UTC),
    )
    submit = AsyncMock()
    monkeypatch.setattr(KrakenWalletAdmission, "submit", submit)
    try:
        with pytest.raises(LiveSubmitRefusalError, match=reason):
            await policy.submit(exchange, client, _probe_request(), credential=credential)
        submit.assert_not_awaited()
        client.create_order.assert_not_awaited()
    finally:
        await evidence.engine.dispose()


async def test_probe_applies_exact_bound_and_fresh_mode_on_each_submit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply the shared live cap and repeat the mode read after pricing.

    Given: A probe at EUR 25, one above the cap, and a later halt.
    When: Each request reaches the common submit policy.
    Then: Only the admitted request reaches the mocked venue.
    """
    exchange = "kraken"
    policy, _, mode = _probe_policy(exchange)
    client = AsyncMock(spec=KrakenExchangeClient)
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    credential = CredentialVersion(
        "credential", "wallet", "kraken", "api_key_secret", datetime.now(UTC)
    )
    monkeypatch.setattr(
        KrakenWalletAdmission, "submit", AsyncMock(side_effect=_probe_transport(client))
    )
    await policy.submit(exchange, client, _probe_request(), credential=credential)
    call = client.create_order.await_args
    assert call is not None
    assert call.args[0].enforce_notional_bound is True
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await policy.submit(exchange, client, _probe_request(25_000.1))
    mode.return_value = "halted"
    with pytest.raises(LiveSubmitRefusalError, match="live_trading_mode_blocks_submit"):
        await policy.submit(exchange, client, _probe_request())
    assert mode.await_count == 2
    client.create_order.assert_awaited_once()


async def test_probe_is_cancelled_when_a_stop_lands_during_its_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close the gap between the probe's latch check and the venue's answer.

    Given: A probe whose send is under way when live trading stops.
    When: The venue accepts the order.
    Then: The probe cancels it at once and reports the stop.
    """
    policy, repository, _ = _probe_policy()
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    scalars = repository.session.return_value.__aenter__.return_value.scalars
    placed = MagicMock(id="venue-1", symbol="BTC-EUR")
    client = AsyncMock(spec=KrakenExchangeClient)
    credential = CredentialVersion(
        "credential", "wallet", "kraken", "api_key_secret", datetime.now(UTC)
    )
    monkeypatch.setattr(
        KrakenWalletAdmission, "submit", AsyncMock(side_effect=_probe_transport(client))
    )

    async def place(_request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Commit the stop while the request is on the wire."""
        scalars.return_value.all.return_value = [live_halt_row(latched=True)]
        return placed

    client.create_order.side_effect = place
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await policy.submit("kraken", client, _probe_request(), credential=credential)
    client.cancel_order.assert_awaited_once_with("venue-1", "BTC-EUR")


async def test_probe_reports_the_stop_when_it_filled_before_the_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Report a stop honestly when the probe filled before its cancel landed.

    Given: An aggressive probe that fills at once while live trading stops.
    When: The best-effort cancel finds no open order.
    Then: The probe still reports the stop, not the cancel failure.
    """
    policy, repository, _ = _probe_policy()
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    scalars = repository.session.return_value.__aenter__.return_value.scalars
    placed = MagicMock(id="venue-1", symbol="BTC-EUR")
    client = AsyncMock(spec=KrakenExchangeClient)
    client.cancel_order.side_effect = ccxt.OrderNotFound("already filled")
    credential = CredentialVersion(
        "credential", "wallet", "kraken", "api_key_secret", datetime.now(UTC)
    )
    monkeypatch.setattr(
        KrakenWalletAdmission, "submit", AsyncMock(side_effect=_probe_transport(client))
    )

    async def place(_request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Fill the order while the stop commits."""
        scalars.return_value.all.return_value = [live_halt_row(latched=True)]
        return placed

    client.create_order.side_effect = place
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await policy.submit("kraken", client, _probe_request(), credential=credential)
    client.cancel_order.assert_awaited_once_with("venue-1", "BTC-EUR")


@pytest.mark.parametrize("missing", ["instrument", "mode", "wire-price", "wallet"])
async def test_probe_refuses_broken_submit_evidence(
    missing: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse unproven instrument, mode, or wire evidence.

    Given: An opted-in probe with an unavailable document or unsafe wire limit.
    When: The script verifies admission for the order.
    Then: It surfaces the relevant stable refusal.
    """
    policy, repository, mode = _probe_policy()
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    client = AsyncMock(spec=KrakenExchangeClient)
    credential = (
        None
        if missing == "wallet"
        else CredentialVersion(
            "credential", "wallet", "kraken", "api_key_secret", datetime.now(UTC)
        )
    )
    monkeypatch.setattr(
        KrakenWalletAdmission, "submit", AsyncMock(side_effect=_probe_transport(client))
    )
    if missing == "instrument":
        repository.get_instrument_public_id_by_symbol.side_effect = TimeoutError
    elif missing == "mode":
        mode.side_effect = TimeoutError
    elif missing == "wire-price":
        client.create_order.side_effect = OrderLimitPriceUnconfirmedError("rounds up")
    code = {
        "mode": "live_trading_mode_unavailable",
        "wallet": LIVE_WALLET_EXPOSURE_UNVERIFIABLE,
    }.get(missing, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    with pytest.raises((LiveSubmitRefusalError, OrderNotionalWireBoundError), match=code):
        await policy.submit("kraken", client, _probe_request(), credential=credential)
    assert client.create_order.await_count == int(missing == "wire-price")


def _probe_transport(client: ExchangeClientBase) -> Callable[..., Awaitable[ExchangeOrderSnapshot]]:
    """Simulate a wallet-admitted order after checking the exact script handoff."""

    async def place(request: ExchangeOrderRequest, *, probe: bool) -> ExchangeOrderSnapshot:
        """Require the probe's wallet identity and separate admission flag."""
        assert probe and request.wallet_public_id == "wallet"
        return await client.create_order(request)

    return place


async def test_probe_reports_a_stale_credential_as_a_submit_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the CLI probe's credential refusal distinct from an accepted order ID failure.

    Given: The probe client loaded a revision that the fenced store refuses.
    When: The probe attempts to submit.
    Then: The caller is told to restart and no accepted placement problem is recorded.
    """
    policy, _, _ = _probe_policy()
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    credential = CredentialVersion(
        "revision",
        "00000000-0000-7000-8000-000000000001",
        "kraken",
        "api_key_secret",
        datetime.now(UTC),
    )
    client = AsyncMock(spec=KrakenExchangeClient)
    client.wallet_wire_quantity = MagicMock(return_value=Decimal("0.001"))
    monkeypatch.setattr(
        LiveWalletStore,
        "open",
        AsyncMock(side_effect=WalletCredentialChangedError("Restart the executor")),
    )
    with pytest.raises(LiveSubmitRefusalError, match="Restart the executor"):
        await policy.submit("kraken", client, _probe_request(), credential=credential)
    client.create_order.assert_not_awaited()
    assert not policy._unstored_kraken_ids


def test_probe_gates_share_the_kept_order_ids() -> None:
    """Let the reconciling gate retry what the placing gate could not store.

    Given: A probe whose placing gate kept a Kraken order ID that it could not store.
    When: The probe builds the gate that reconciles the order.
    Then: That gate sees the kept ID, so its refresh stores it again.
    """
    policy, _, _ = _probe_policy()
    credential = CredentialVersion(
        "revision",
        "00000000-0000-7000-8000-000000000001",
        "kraken",
        "api_key_secret",
        datetime.now(UTC),
    )
    client = AsyncMock(spec=KrakenExchangeClient)
    policy._kraken_gate(client, credential).pending_order_ids["probe"] = "O1"
    assert policy._kraken_gate(client, credential).pending_order_ids == {"probe": "O1"}


def test_main_emits_runner_exceptions(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify main captures runner exceptions as JSON fixtures.

    Given: A selected runner that raises an exception.
    When: main executes the filtered exchange and scenario.
    Then: It emits an ERROR fixture and returns one.
    """

    async def failing_runner(
        settings: ProbeSettings,
        scenarios: list[str] | None = None,
    ) -> None:
        """Raise an exception after verifying forwarded arguments."""
        assert settings.kraken_api_key == "key"
        assert scenarios == ["passive_buy"]
        assert resolve_egress_traffic() == ("kraken", "private")
        assert executor_prefers_vpn()
        raise RuntimeError("boom")

    mock_settings = _make_settings(kraken_api_key="key")
    with (
        patch(
            "scripts.test_live_orders.get_settings",
            new_callable=AsyncMock,
            return_value=mock_settings,
        ),
        patch("scripts.test_live_orders.EXCHANGE_RUNNERS", {"kraken": failing_runner}),
        patch("sys.argv", ["test_live_orders.py", "kraken", "passive_buy", "--allow-live-orders"]),
        patch("scripts.test_live_orders.get_settings_service", new_callable=AsyncMock) as load_db,
        patch(
            "scripts.test_live_orders.initialize_executor_egress",
            new_callable=AsyncMock,
            return_value=True,
        ) as initialize_egress,
    ):
        load_db.return_value.get_setting_fresh = AsyncMock(return_value="enabled")
        result = main()
    initialize_egress.assert_awaited_once_with(load_db.return_value)
    assert result == 1
    lines = _json_lines(capsys)
    assert len(lines) == 1
    assert lines[0]["exchange"] == "kraken"
    assert lines[0]["scenario"] == "ERROR"
    assert lines[0]["step"] == "exception"
    assert lines[0]["data"] == "boom"


@pytest.mark.parametrize("state", ["resolved", "unstored", "unresolved", "failed_read"])
def test_kraken_probe_reports_wallet_result_after_cancel(
    state: str, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report wallet failures after the venue cleanup has already run.

    Given: A probe with a successful or failed reservation reconciliation. In one case its
        order ID can't be stored in the second attempt, which the reconciliation makes.
    When: The script places and cancels that order.
    Then: The cancel happens once, and failures report the client ID and exit non-zero.
    """
    policy, _, _ = _probe_policy()
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    credential = CredentialVersion(
        "fixture", "wallet", "kraken", "api_key_secret", datetime.now(UTC)
    )
    settings = ProbeSettings(
        kraken_api_key="key", kraken_api_secret="fixture", kraken_credential=credential
    )
    snapshot = _make_order_snapshot("O1", "BTC-EUR", OrderSideEnum.BUY, 0.0001, 45_000.0)
    client = _make_exchange_client(
        _make_ticker("BTC-EUR", 50_000.0, 50_000.0), [snapshot], [], [snapshot]
    )
    gate = MagicMock(spec=KrakenWalletAdmission, credential=credential)

    async def reconcile(client_id: str) -> bool:
        """Settle the probe, or fail to store its order ID a second time."""
        if state == "failed_read":
            raise TimeoutError("fixture")
        if state == "unstored":
            policy._record_wallet_issue(WalletSafetyIssue(client_id))
        return state in {"resolved", "unstored"}

    gate.reconcile_probe = AsyncMock(side_effect=reconcile)

    async def place(request: ExchangeOrderRequest, *, probe: bool) -> ExchangeOrderSnapshot:
        """Return the accepted order."""
        assert probe
        await client.create_order(request)
        return snapshot

    gate.submit = AsyncMock(side_effect=place)
    monkeypatch.setattr(
        "scripts.test_live_orders.KrakenExchangeClient", MagicMock(return_value=client)
    )
    monkeypatch.setattr(LiveOrderProbe, "_kraken_gate", MagicMock(return_value=gate))
    monkeypatch.setattr("scripts.test_live_orders.LiveOrderProbe", MagicMock(return_value=policy))
    monkeypatch.setattr("scripts.test_live_orders.get_settings", AsyncMock(return_value=settings))
    monkeypatch.setattr("scripts.test_live_orders.get_settings_service", AsyncMock())
    monkeypatch.setattr(
        "scripts.test_live_orders.initialize_executor_egress", AsyncMock(return_value=False)
    )
    monkeypatch.setattr(
        "sys.argv", ["test_live_orders.py", "kraken", "cancel_inflight", "--allow-live-orders"]
    )
    assert main() == int(state != "resolved")
    client.cancel_order.assert_awaited_once_with("O1", "BTC-EUR")
    client.create_order.assert_awaited_once()
    [request] = _created_requests(client)
    gate.reconcile_probe.assert_awaited_once_with(request.client_order_id)
    if state == "resolved":
        assert [line["step"] for line in _json_lines(capsys)] == ["create", "cancel"]
        return
    [_, _, error] = _json_lines(capsys)
    msg = str(error["data"])
    assert request.client_order_id in msg
    assert ("could not be stored" if state == "unstored" else "still unresolved") in msg


def _permissive_client(bid: float, ask: float) -> MagicMock:
    """Build an exchange client double that answers any call count.

    Unlike ``_make_exchange_client`` this uses ``return_value`` rather
    than a fixed ``side_effect`` list, so one double serves any scenario
    on any venue without the caller having to know how many fetches or
    cancels that scenario performs.

    Args:
        bid: Ticker bid to report.
        ask: Ticker ask to report.

    Returns:
        MagicMock implementing the async client context manager protocol.
    """
    snapshot = _make_order_snapshot("oid-1", "SYM", OrderSideEnum.BUY, 1.0, bid)
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=None)
    client.get_ticker = AsyncMock(return_value=_make_ticker("SYM", bid, ask))
    client.create_order = AsyncMock(return_value=snapshot)
    client.get_order = AsyncMock(return_value=snapshot)
    client.cancel_order = AsyncMock(return_value=snapshot)
    return client


@pytest.mark.parametrize(
    ("runner", "patch_target", "credentials", "bid", "ask"),
    [
        (
            run_walutomat,
            "scripts.test_live_orders.WalutomatExchangeClient",
            {"walutomat_api_key": "key", "walutomat_private_key": "private"},
            4.2,
            4.3,
        ),
        (
            run_kraken_spot,
            "scripts.test_live_orders.KrakenExchangeClient",
            {"kraken_api_key": "key", "kraken_api_secret": "secret"},
            50000.0,
            50100.0,
        ),
        (
            run_kraken_futures,
            "scripts.test_live_orders.KrakenFuturesExchangeClient",
            {"kraken_futures_api_key": "key", "kraken_futures_api_secret": "secret"},
            50000.0,
            50100.0,
        ),
    ],
)
@pytest.mark.asyncio
async def test_repeating_one_scenario_never_reuses_a_correlation_id(
    runner: LiveRunner,
    patch_target: str,
    credentials: dict[str, str],
    bid: float,
    ask: float,
) -> None:
    """Repeating one scenario on one venue mints a fresh id each time.

    Given: One venue runner and one scenario,
    When: The runner is invoked twice in immediate succession,
    Then: Both submits carry uuid7-shaped correlation ids and the two
        ids differ.

    Regression test for the id scheme this replaced. Every scenario
    used to mint ``f"test-{scenario}-{int(time.time())}"``, so this
    exact sequence produced the SAME id twice whenever both runs landed
    in one wall-clock second — and a venue duplicate-id refusal is a
    plain ExchangeError, not a NetworkError. Kraken spot now classifies
    that UNCLASSIFIED error as ambiguous (#100), so it no longer
    fabricates a REJECTED, but the collision is still not free: it costs
    a blocking verification round and, on a venue whose client has no
    such classification, still lands in the executor's generic handler
    as a REJECTED plus a durable order_rejected row that permanently
    exempts the command from the unresolved-dispatched sweep, for an
    order that may be live and resting. In a script that places real
    money orders, minting a unique id is the cheap barrier that keeps
    the question from being asked at all.

    The two assertions guard different regressions and both are needed.
    The SHAPE assertion is what fails against the old scheme: no
    ``test-...-<epoch>`` label is a uuid7, so a revert to any
    clock-derived or scenario-derived label cannot pass. The
    DISTINCTNESS assertion catches the other realistic way to
    reintroduce the collision — hoisting the mint to a module constant,
    a default argument, or a single local reused across submits — which
    would keep the shape valid while restoring the duplicate.
    """
    settings = _make_settings(**credentials)
    ids: list[str] = []
    for _ in range(2):
        client = _permissive_client(bid, ask)
        with patch("scripts.test_live_orders.native_to_ccxt", return_value="PF_XBTUSD"):
            await _run_with_client(runner, settings, patch_target, client, ["aggressive_buy"])
        ids.extend(request.client_order_id for request in _created_requests(client))
    assert len(ids) == 2
    assert all(is_uuid7(value) for value in ids)
    assert len(set(ids)) == 2


@pytest.mark.parametrize("venue", ["walutomat", "kraken_futures"])
async def test_probe_blocks_unfenced_venue(venue: str) -> None:
    """Refuse the probe before sending any live request.

    Given: The selected venue lacks a fenced send claim.
    When: The probe tries to submit.
    Then: It fails with a stable reason before the venue call.
    """
    policy, _, _ = _probe_policy(venue)
    client = AsyncMock(spec=ExchangeClientBase)
    with pytest.raises(LiveSubmitRefusalError, match="live_halt_unfenced_venue"):
        await policy.submit(venue, client, _probe_request())
    client.create_order.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("envelope", "expected_environment"),
    [
        ({"api_key": "futures-key", "api_secret": "futures-secret"}, "production"),
        (
            {"api_key": "futures-key", "api_secret": "futures-secret", "environment": "production"},
            "production",
        ),
        (
            {"api_key": "futures-key", "api_secret": "futures-secret", "environment": "demo"},
            "demo",
        ),
        (
            {"api_key": "futures-key", "api_secret": "futures-secret", "environment": "DEMO"},
            "DEMO",
        ),
        (
            {"api_key": "futures-key", "api_secret": "futures-secret", "environment": None},
            None,
        ),
    ],
)
async def test_get_settings_preserves_kraken_futures_environment(
    envelope: dict[str, object],
    expected_environment: object,
) -> None:
    """Preserve the declared Kraken Futures credential environment when loading settings.

    Given: One active live Kraken Futures wallet credential envelope.
    When: get_settings decrypts the active wallet credentials.
    Then: The declared environment is preserved without raising during loading.
    """
    rows: list[dict[str, str | datetime]] = [
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken_futures",
            "encrypted_payload": "futures",
            "public_id": "futures-cred-1",
            "wallet_public_id": "futures-wallet-1",
            "timestamp": datetime.now(UTC),
        }
    ]
    repository = MagicMock()
    repository.list_active_wallet_credentials = AsyncMock(return_value=rows)
    encryption = MagicMock()
    encryption.decrypt = MagicMock(return_value=json.dumps(envelope))
    with (
        patch(
            "scripts.test_live_orders.get_bootstrap_settings",
            return_value=SimpleNamespace(db_url="sqlite:///test.db"),
        ),
        patch("scripts.test_live_orders.get_repository", return_value=repository),
        patch("scripts.test_live_orders.get_encryption_service", return_value=encryption),
    ):
        settings = await get_settings()
    assert settings.kraken_futures_api_key == "futures-key"
    assert settings.kraken_futures_api_secret == "futures-secret"
    assert settings.kraken_futures_environment == expected_environment
    assert settings.kraken_futures_ambiguous is False


@pytest.mark.asyncio
async def test_get_settings_marks_multiple_kraken_futures_credentials_ambiguous() -> None:
    """Mark multiple active Kraken Futures credentials ambiguous without blocking Spot probes.

    Given: Two active Kraken Futures wallet credentials (one demo, one production) and one Spot row.
    When: get_settings decrypts the active wallet credentials.
    Then: Spot credentials still load cleanly while Futures credentials are cleared and flagged.
    """
    now = datetime.now(UTC)
    rows: list[dict[str, str | datetime]] = [
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken",
            "encrypted_payload": "spot",
            "public_id": "spot-cred-1",
            "wallet_public_id": "spot-wallet-1",
            "timestamp": now,
        },
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken_futures",
            "encrypted_payload": "futures-demo",
            "public_id": "futures-cred-1",
            "wallet_public_id": "futures-wallet-1",
            "timestamp": now,
        },
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken_futures",
            "encrypted_payload": "futures-prod",
            "public_id": "futures-cred-2",
            "wallet_public_id": "futures-wallet-2",
            "timestamp": now,
        },
    ]
    repository = MagicMock()
    repository.list_active_wallet_credentials = AsyncMock(return_value=rows)
    encryption = MagicMock()
    encryption.decrypt = MagicMock(
        side_effect=[
            json.dumps({"api_key": "spot-key", "api_secret": "spot-secret"}),
            json.dumps({"api_key": "demo-key", "api_secret": "demo-secret", "environment": "demo"}),
            json.dumps(
                {"api_key": "prod-key", "api_secret": "prod-secret", "environment": "production"}
            ),
        ]
    )
    with (
        patch(
            "scripts.test_live_orders.get_bootstrap_settings",
            return_value=SimpleNamespace(db_url="sqlite:///test.db"),
        ),
        patch("scripts.test_live_orders.get_repository", return_value=repository),
        patch("scripts.test_live_orders.get_encryption_service", return_value=encryption),
    ):
        settings = await get_settings()
    assert settings.kraken_api_key == "spot-key"
    assert settings.kraken_api_secret == "spot-secret"
    assert settings.kraken_futures_ambiguous is True
    assert settings.kraken_futures_api_key == ""
    assert settings.kraken_futures_api_secret == ""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("environment", "ambiguous", "expected_reason"),
    [
        ("demo", False, KRAKEN_FUTURES_DEMO_CREDENTIAL_REFUSED),
        ("DEMO", False, KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED),
        ("sandbox", False, KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED),
        ("", False, KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED),
        (None, False, KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED),
        (True, False, KRAKEN_FUTURES_ENVIRONMENT_UNSUPPORTED),
        ("production", True, LIVE_WALLET_EXPOSURE_UNVERIFIABLE),
    ],
)
async def test_run_kraken_futures_refuses_demo_or_unsafe_environment_before_client(
    environment: object,
    ambiguous: bool,
    expected_reason: str,
) -> None:
    """Refuse demo, non-production, or ambiguous Futures credentials before client creation.

    Given: Probe settings carrying a demo, unsupported, or ambiguous Futures credential.
    When: run_kraken_futures is invoked.
    Then: It raises a sanitized refusal before constructing the client or checking order admission.
    """
    policy = MagicMock(spec=LiveOrderProbe, submit=AsyncMock())
    settings = ProbeSettings(
        kraken_futures_api_key="demo-key-do-not-leak",
        kraken_futures_api_secret="demo-secret-do-not-leak",
        kraken_futures_environment=environment,
        kraken_futures_ambiguous=ambiguous,
        live_orders=policy,
    )
    with (
        patch("scripts.test_live_orders.KrakenFuturesExchangeClient") as constructor,
        pytest.raises(LiveSubmitRefusalError) as exc_info,
    ):
        await run_kraken_futures(settings, ["passive_buy"])
    assert exc_info.value.refusal_reason == expected_reason
    assert str(exc_info.value) == expected_reason
    assert "demo-key-do-not-leak" not in str(exc_info.value)
    assert "demo-secret-do-not-leak" not in str(exc_info.value)
    constructor.assert_not_called()
    policy.submit.assert_not_awaited()


def test_main_refuses_demo_kraken_futures_envelope_before_client_construction(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse a decrypted demo Kraken Futures envelope end-to-end before constructing any client.

    Given: A synthetic wallet_credentials row for Kraken Futures with environment=demo.
    When: main runs the kraken_futures probe with --allow-live-orders.
    Then: It exits non-zero with a sanitized refusal and never constructs KrakenFuturesExchangeClient.
    """
    sensitive_values = (
        "kf-demo-api-key-999",
        "kf-demo-api-secret-999",
        "wallet-demo-account-999",
        "cred-demo-row-999",
    )
    rows: list[dict[str, str | datetime]] = [
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken_futures",
            "encrypted_payload": "encrypted-demo-envelope",
            "public_id": "cred-demo-row-999",
            "wallet_public_id": "wallet-demo-account-999",
            "timestamp": datetime.now(UTC),
        }
    ]
    repository = MagicMock()
    repository.list_active_wallet_credentials = AsyncMock(return_value=rows)
    encryption = MagicMock()
    encryption.decrypt = MagicMock(
        return_value=json.dumps(
            {
                "api_key": "kf-demo-api-key-999",
                "api_secret": "kf-demo-api-secret-999",
                "environment": "demo",
            }
        )
    )
    settings_service = MagicMock(
        get_setting=MagicMock(return_value=False),
        get_setting_fresh=AsyncMock(return_value="enabled"),
    )
    constructor = MagicMock()
    monkeypatch.setattr(
        "scripts.test_live_orders.get_bootstrap_settings",
        MagicMock(return_value=SimpleNamespace(db_url="sqlite:///test.db", zmq_broker_xsub="")),
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.get_repository", MagicMock(return_value=repository)
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.get_encryption_service", MagicMock(return_value=encryption)
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.get_settings_service", AsyncMock(return_value=settings_service)
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.initialize_executor_egress", AsyncMock(return_value=False)
    )
    monkeypatch.setattr("scripts.test_live_orders.KrakenFuturesExchangeClient", constructor)
    monkeypatch.setattr(
        "sys.argv",
        ["test_live_orders.py", "--allow-live-orders", "kraken_futures", "passive_buy"],
    )

    exit_code = main()
    captured = capsys.readouterr()

    assert exit_code == 1
    constructor.assert_not_called()
    lines = [
        cast(JsonObject, json.loads(line)) for line in captured.out.splitlines() if line.strip()
    ]
    assert lines == [
        {
            "exchange": "kraken_futures",
            "scenario": "ERROR",
            "step": "exception",
            "data": KRAKEN_FUTURES_DEMO_CREDENTIAL_REFUSED,
        }
    ]
    for secret in sensitive_values:
        assert secret not in captured.out
        assert secret not in captured.err


def test_main_spot_only_probe_succeeds_when_demo_kraken_futures_credentials_exist(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow a Spot-only probe when demo Kraken Futures credentials also exist in the wallet store.

    Given: Active live Kraken Spot credentials alongside demo Kraken Futures credentials.
    When: main runs only the kraken Spot probe with --allow-live-orders.
    Then: The Spot probe completes cleanly and KrakenFuturesExchangeClient is never constructed.
    """
    now = datetime.now(UTC)
    credential = CredentialVersion("spot-cred-1", "spot-wallet-1", "kraken", "api_key_secret", now)
    rows: list[dict[str, str | datetime]] = [
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken",
            "encrypted_payload": "encrypted-spot",
            "public_id": "spot-cred-1",
            "wallet_public_id": "spot-wallet-1",
            "timestamp": now,
        },
        {
            "credential_type": "api_key_secret",
            "exchange": "kraken_futures",
            "encrypted_payload": "encrypted-futures-demo",
            "public_id": "futures-demo-cred",
            "wallet_public_id": "futures-demo-wallet",
            "timestamp": now,
        },
    ]
    policy, repository, _ = _probe_policy()
    repository.list_active_wallet_credentials = AsyncMock(return_value=rows)
    encryption = MagicMock()
    encryption.decrypt = MagicMock(
        side_effect=[
            json.dumps({"api_key": "spot-key", "api_secret": "spot-secret"}),
            json.dumps({"api_key": "demo-key", "api_secret": "demo-secret", "environment": "demo"}),
        ]
    )
    snapshot = _make_order_snapshot("O-SPOT-1", "BTC-EUR", OrderSideEnum.BUY, 0.0001, 45_000.0)
    spot_client = _make_exchange_client(
        _make_ticker("BTC-EUR", 50_000.0, 50_000.0), [snapshot], [], [snapshot]
    )
    gate = MagicMock(spec=KrakenWalletAdmission, credential=credential)
    gate.reconcile_probe = AsyncMock(return_value=True)

    async def place(request: ExchangeOrderRequest, *, probe: bool) -> ExchangeOrderSnapshot:
        """Forward the admitted Spot probe request to the mocked Spot client."""
        assert probe
        await spot_client.create_order(request)
        return snapshot

    gate.submit = AsyncMock(side_effect=place)
    futures_constructor = MagicMock()
    monkeypatch.setattr(
        "scripts.test_live_orders.get_bootstrap_settings",
        MagicMock(return_value=SimpleNamespace(db_url="sqlite:///test.db", zmq_broker_xsub="")),
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.get_repository", MagicMock(return_value=repository)
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.get_encryption_service", MagicMock(return_value=encryption)
    )
    monkeypatch.setattr("scripts.test_live_orders.LiveOrderProbe", MagicMock(return_value=policy))
    monkeypatch.setattr("scripts.test_live_orders.get_settings_service", AsyncMock())
    monkeypatch.setattr(
        "scripts.test_live_orders.initialize_executor_egress", AsyncMock(return_value=False)
    )
    monkeypatch.setattr(
        "scripts.test_live_orders.KrakenExchangeClient", MagicMock(return_value=spot_client)
    )
    monkeypatch.setattr("scripts.test_live_orders.KrakenFuturesExchangeClient", futures_constructor)
    monkeypatch.setattr(LiveOrderProbe, "_kraken_gate", MagicMock(return_value=gate))
    monkeypatch.setattr("scripts.test_live_orders.require_dispatch_guard", AsyncMock())
    monkeypatch.setattr(
        "sys.argv", ["test_live_orders.py", "--allow-live-orders", "kraken", "cancel_inflight"]
    )

    assert main() == 0
    futures_constructor.assert_not_called()
    spot_client.create_order.assert_awaited_once()
    spot_client.cancel_order.assert_awaited_once_with("O-SPOT-1", "BTC-EUR")
    assert [line["step"] for line in _json_lines(capsys)] == ["create", "cancel"]


@pytest.mark.asyncio
async def test_run_kraken_futures_production_credentials_still_hit_unfenced_submit_refusal() -> (
    None
):
    """Keep the unfenced-venue submit refusal intact for production Futures credentials.

    Given: Production Kraken Futures credentials paired with a real LiveOrderProbe.
    When: run_kraken_futures attempts to submit a passive buy order.
    Then: Client construction runs, and submission refuses with live_halt_unfenced_venue before create_order.
    """
    policy, _, _ = _probe_policy("kraken_futures")
    client = _permissive_client(50_000.0, 50_100.0)
    settings = ProbeSettings(
        kraken_futures_api_key="prod-key",
        kraken_futures_api_secret="prod-secret",
        kraken_futures_environment="production",
        live_orders=policy,
    )
    with (
        patch("scripts.test_live_orders.native_to_ccxt", return_value="PF_XBTUSD"),
        patch(
            "scripts.test_live_orders.KrakenFuturesExchangeClient", return_value=client
        ) as constructor,
        pytest.raises(LiveSubmitRefusalError, match="live_halt_unfenced_venue"),
    ):
        await run_kraken_futures(settings, ["passive_buy"])
    constructor.assert_called_once_with(api_key="prod-key", api_secret="prod-secret")
    client.create_order.assert_not_awaited()
