"""Unit tests for WalutomatOrderExecutor and its read-only opening history scan."""

from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_CLEAN_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WalutomatHistoryWindowRead
from snapper.application.portfolio.walutomat_venue_scan import WalutomatTimestampedHistoryItem
from snapper.config.app import AppSettings
from snapper.config.credentials import CredentialVersion
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import SpotOwnedOrderPopulation
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryItem
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryTip
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.messaging.executors.base import _PortfolioReconciliationWork
from snapper.messaging.executors.base import _SpotAnchorCursorCapture
from snapper.messaging.executors.walutomat import WalutomatOrderExecutor


@pytest.fixture
def mocked_settings(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Provide mocked AppSettings (no per-exchange credential properties)."""
    settings = SimpleNamespace(
        db_url="sqlite:///:memory:",
        zmq_broker_xpub="tcp://127.0.0.1:5555",
        zmq_broker_xsub="tcp://127.0.0.1:5556",
        master_password="master",
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.base.get_settings",
        lambda: settings,
    )
    return settings


@pytest.fixture
def wallet_credential_envelope() -> SimpleNamespace:
    """Per-wallet credential envelope used by tests below."""
    return SimpleNamespace(
        api_key_value="wallet-walu-public-id",
        private_key_pem_value="-----BEGIN WALLET PEM-----...",
    )


def _sample_clean_population() -> SpotOwnedOrderPopulation:
    """Return a minimal clean owned-order population with one calibrated order."""
    return {
        "owned_order_ids": frozenset({"ord-1"}),
        "resolved_orders": ({"order_public_id": "order-pub-1", "exchange_order_id": "ord-1"},),
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (
            {
                "public_id": "cmd-1",
                "status": "filled",
                "exchange_order_id": "ord-1",
                "row_id": 1,
                "command_type": "create",
                "client_order_id": "sub-1",
                "venue_client_id": "sub-1",
                "wallet_public_id": "019d5a8b3c7d4e5f",
                "mode": "live",
                "exchange": "walutomat",
                "acked_at": datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
                "candidate": None,
            },
        ),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }


def _sample_history_window() -> tuple[VenueAccountHistoryTip, WalutomatHistoryWindowRead]:
    """Return a matching history tip and descending history window read."""
    item = VenueAccountHistoryItem(
        item_id=500,
        operation_type="MARKET_FX",
        operation_amount=Decimal("10.00"),
        balance_after=Decimal("10.00"),
        currency="EUR",
        transaction_id="tx-500",
        ordered_by="API/key",
        order_id="ord-1",
        submit_id="sub-1",
        correcting_entry=False,
    )
    tip = VenueAccountHistoryTip(item_id=500, items=(item,), reached_genesis=True)
    window = WalutomatHistoryWindowRead(
        rows=(
            WalutomatTimestampedHistoryItem(
                item=item,
                occurred_at=datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
            ),
        ),
        newer_rows=(),
        pre_since_rows=(),
        end_item_id=500,
        end_item_found=True,
        reached_before_since=False,
        reached_genesis=True,
        pages_read=1,
    )
    return tip, window


def test_create_exchange_client_uses_injected_credentials(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
    wallet_credential_envelope: SimpleNamespace,
) -> None:
    """Verify exchange client receives credentials from ``self._credentials``.

    Given: A ``WalutomatOrderExecutor`` with an injected
        ``_credentials`` envelope containing ``api_key`` and
        ``private_key_pem``,
    When: ``_create_exchange_client`` is called,
    Then: ``WalutomatExchangeClient`` is constructed with the injected
        credentials.
    """
    created_kwargs: dict[str, Any] = {}

    class _StubClient:
        def __init__(self, **kwargs: Any) -> None:
            created_kwargs.update(kwargs)

    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.WalutomatExchangeClient",
        _StubClient,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.get_repository",
        lambda _: None,
    )
    executor = WalutomatOrderExecutor()
    executor._credentials = {
        "api_key": wallet_credential_envelope.api_key_value,
        "private_key_pem": wallet_credential_envelope.private_key_pem_value,
    }
    create_client = cast(Any, executor)._create_exchange_client
    client = create_client()
    assert isinstance(client, _StubClient)
    assert created_kwargs == {
        "api_key": wallet_credential_envelope.api_key_value,
        "private_key_data": wallet_credential_envelope.private_key_pem_value,
        "repository": None,
    }


def test_create_exchange_client_raises_without_credentials(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """No credentials means fail-fast RuntimeError.

    Given: A ``WalutomatOrderExecutor`` instantiated without a
        wallet_public_id and ``self._credentials`` still ``None``,
    When: ``_create_exchange_client`` is called,
    Then: A ``RuntimeError`` is raised with an actionable message.
    """
    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.get_repository",
        lambda _: None,
    )
    executor = WalutomatOrderExecutor()
    create_client = cast(Any, executor)._create_exchange_client
    with pytest.raises(RuntimeError, match="credentials not resolved"):
        create_client()


def test_get_exchange_name_returns_literal(
    mocked_settings: SimpleNamespace,
) -> None:
    """Verify exchange name returns 'walutomat'.

    Given: A WalutomatOrderExecutor instance,
    When: ``_get_exchange_name`` is called,
    Then: It returns the literal string ``'walutomat'``.
    """
    executor = WalutomatOrderExecutor()
    get_exchange_name = cast(Any, executor)._get_exchange_name
    assert get_exchange_name() == "walutomat"


def test_get_default_parameters_advertises_wallet_public_id(
    mocked_settings: SimpleNamespace,
) -> None:
    """Default kwargs advertises wallet_public_id.

    Given: The WalutomatOrderExecutor class,
    When: ``get_default_parameters`` is called,
    Then: It returns ``{"wallet_public_id": ""}``.
    """
    defaults = WalutomatOrderExecutor.get_default_parameters(cast(AppSettings, SimpleNamespace()))
    assert defaults == {"wallet_public_id": ""}


def test_create_exchange_client_uses_credential_dict_when_wallet_set(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
    wallet_credential_envelope: SimpleNamespace,
) -> None:
    """Per-wallet credentials override AppSettings fallback.

    Given: A WalutomatOrderExecutor with a non-empty wallet_public_id
        and a populated ``self._credentials`` dict (rsa_pem envelope),
    When: ``_create_exchange_client`` is called,
    Then: WalutomatExchangeClient receives the per-wallet api_key and
        ``private_key_pem`` from the credential dict.
    """
    created_kwargs: dict[str, Any] = {}

    class _StubClient:
        def __init__(self, **kwargs: Any) -> None:
            created_kwargs.update(kwargs)

    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.WalutomatExchangeClient",
        _StubClient,
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.get_repository",
        lambda _: None,
    )
    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    cast(Any, executor)._credentials = {
        "api_key": wallet_credential_envelope.api_key_value,
        "private_key_pem": wallet_credential_envelope.private_key_pem_value,
    }
    client = cast(Any, executor)._create_exchange_client()
    assert isinstance(client, _StubClient)
    assert created_kwargs == {
        "api_key": wallet_credential_envelope.api_key_value,
        "private_key_data": wallet_credential_envelope.private_key_pem_value,
        "repository": None,
    }


def test_executor_client_supports_websocket_executions(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """Verify exchange client supports_websocket_executions is True.

    Given: A WalutomatExchangeClient created without credentials,
    When: ``supports_websocket_executions`` is checked,
    Then: It is True (inherited from ExchangeClientBase default).
    """
    client = WalutomatExchangeClient()
    assert client.supports_websocket_executions is True


async def test_run_verified_opening_history_scan_validates_preconditions_and_matches_digests(
    mocked_settings: SimpleNamespace,
) -> None:
    """Verified executor scan checks preconditions and matches two identical runs.

    Given: A WalutomatOrderExecutor without wallet/client, and then wired with a
        stubbed SQLAlchemyRepository, CredentialVersion, and WalutomatExchangeClient,
    When: ``run_opening_history_scan`` and ``run_verified_opening_history_scan`` run,
    Then: Missing preconditions raise ``RuntimeError``, and the wired two-pass
        scan produces matching digests and ``verified_clean=True``.
    """
    no_wallet = WalutomatOrderExecutor()
    with pytest.raises(RuntimeError, match="requires wallet_public_id"):
        await no_wallet.run_opening_history_scan()

    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    with pytest.raises(RuntimeError, match="requires exchange_client"):
        await executor.run_opening_history_scan()

    tip, window = _sample_history_window()
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(return_value=tip)
    client.read_native_balances = AsyncMock(
        return_value=[
            NativeBalanceEntry(
                currency="EUR",
                total=10.0,
                free=10.0,
                used=0.0,
                total_decimal="10.00",
            ),
            NativeBalanceEntry(
                currency="PLN",
                total=0.0,
                free=0.0,
                used=0.0,
                total_decimal=None,
            ),
        ]
    )
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)

    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo
    executor._credential_version = CredentialVersion(
        public_id="cred-pub-1",
        wallet_public_id="019d5a8b3c7d4e5f",
        exchange="walutomat",
        credential_type="rsa_pem",
        timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
    )

    verified = await executor.run_verified_opening_history_scan()
    assert verified.repeat_digest_matched is True
    assert verified.verified_clean is True
    assert verified.first.verdict == WALUTOMAT_CLEAN_VERDICT


async def test_run_opening_history_scan_degrades_individual_read_errors_into_refusals(
    mocked_settings: SimpleNamespace,
) -> None:
    """Sub-read exceptions degrade cleanly into structured scan refusals.

    Given: A WalutomatOrderExecutor whose balance, active-order, and history
        reads raise transport errors while tip reads return ``None``,
    When: ``run_opening_history_scan`` executes,
    Then: The exceptions are caught and translated into named scan refusals.
    """
    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(return_value=None)
    client.read_native_balances = AsyncMock(side_effect=RuntimeError("balances down"))
    client.read_active_orders_for_scan = AsyncMock(side_effect=RuntimeError("active down"))
    client.read_account_history_back_to = AsyncMock(side_effect=RuntimeError("history down"))
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo

    report = await executor.run_opening_history_scan(end_item_id=500)
    assert "venue_balances_unavailable" in report.refusals
    assert "active_orders_incomplete" in report.refusals
    assert "history_gap_or_incomplete" in report.refusals


async def test_maybe_bootstrap_spot_anchor_caches_stable_tip_and_retries_unstable_or_degraded(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """Unanchored bootstrap hook logs one verified scan per tip and contains errors.

    Given: A WalutomatOrderExecutor running ``_maybe_bootstrap_spot_anchor``
        across missing captures, unstable tip advances, clean stable tips,
        already-anchored accounts, and unexpected repository errors,
    When: Each cycle runs,
    Then: Missing/cached/anchored cycles short-circuit, unstable scans do not
        cache the key, stable scans cache the key, and errors are contained.
    """
    monkeypatch.setattr(
        "snapper.messaging.executors.base.ExchangeExecutorService._maybe_bootstrap_spot_anchor",
        AsyncMock(),
    )
    tip, window = _sample_history_window()
    now = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
    capture = _SpotAnchorCursorCapture(tip=tip, requested_at=now, observed_at=now)
    work_without_capture = _PortfolioReconciliationWork(
        state_id=1,
        identity=("019d5a8b3c7d4e5f", "walutomat", "live", "sess-1", 1),
        position_capability=CapabilityStatus.NOT_APPLICABLE,
        boundary=None,
        cursor_capture=None,
        history_capture=None,
    )
    work = _PortfolioReconciliationWork(
        state_id=1,
        identity=("019d5a8b3c7d4e5f", "walutomat", "live", "sess-1", 1),
        position_capability=CapabilityStatus.NOT_APPLICABLE,
        boundary=None,
        cursor_capture=capture,
        history_capture=None,
    )

    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    await executor._maybe_bootstrap_spot_anchor(work_without_capture, now)
    assert executor._last_verified_scan_key is None

    client = MagicMock(spec=WalutomatExchangeClient)
    tip_next = VenueAccountHistoryTip(item_id=501, items=tip.items, reached_genesis=True)
    client.read_account_history_tip = AsyncMock(side_effect=[tip, tip_next, tip, tip])
    client.read_native_balances = AsyncMock(
        return_value=[
            NativeBalanceEntry(
                currency="EUR",
                total=10.0,
                free=10.0,
                used=0.0,
                total_decimal="10.00",
            )
        ]
    )
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)

    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value=None)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo

    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key is None

    client.read_account_history_tip = AsyncMock(return_value=tip)
    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key == (500, None)
    assert client.read_account_history_back_to.await_count == 4

    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert client.read_account_history_back_to.await_count == 4

    executor._last_verified_scan_key = None
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value={"id": 1})
    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key == (500, None)

    executor._last_verified_scan_key = None
    repo.get_spot_reconciliation_anchor = AsyncMock(side_effect=RuntimeError("db temporary"))
    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key is None
