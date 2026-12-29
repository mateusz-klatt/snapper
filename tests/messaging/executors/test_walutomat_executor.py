"""Unit tests for WalutomatOrderExecutor and its read-only opening history scan."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger

from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_CLEAN_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_REFUSED_VERDICT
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
from snapper.messaging.executors.walutomat import _native_balance_snapshots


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


def _native_balance_row(
    currency: str,
    total: str = "10.00",
    free: str | None = None,
    used: str = "0.00",
) -> NativeBalanceEntry:
    """Build a venue-raw NativeBalanceEntry with exact decimal strings."""
    avail = total if free is None else free
    return NativeBalanceEntry(
        currency=currency,
        total=10.0,
        free=10.0,
        used=0.0,
        total_decimal=total,
        free_decimal=avail,
        used_decimal=used,
        numeric_provenance="venue_raw",
    )


def _sample_credential_version() -> CredentialVersion:
    """Return a loaded CredentialVersion for Walutomat executor scan tests."""
    return CredentialVersion(
        public_id="cred-pub-1",
        wallet_public_id="019d5a8b3c7d4e5f",
        exchange="walutomat",
        credential_type="rsa_pem",
        timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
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
    entry = WalutomatTimestampedHistoryItem(
        item=item,
        occurred_at=datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
    )
    tip = VenueAccountHistoryTip(item_id=500, items=(item,), reached_genesis=True)
    window = WalutomatHistoryWindowRead(
        unfiltered_rows=(entry,),
        date_from_rows=(entry,),
        end_item_id=500,
        end_item_found=True,
        reached_before_since=False,
        reached_genesis=True,
        pages_read=2,
        date_from_complete=True,
    )
    return tip, window


def test_native_balance_snapshots_validates_currency_raw_decimals_and_bounds() -> None:
    """Balance snapshot converter rejects bad currencies, missing raw text, units, and NaN.

    Given: Native balance lists containing a lowercase currency, duplicate ``EUR``
        rows, missing exact decimal strings, wrong unit suffixes, ``NaN``, and
        oversized 40-digit amounts,
    When: ``_native_balance_snapshots`` converts each list,
    Then: Each malformed list raises ``ValueError``, and valid split entries convert.
    """
    snapshots = _native_balance_snapshots([_native_balance_row("EUR", "10.00", "6.00", "4.00")])
    assert snapshots["EUR"].total == Decimal("10.00")
    assert snapshots["EUR"].available == Decimal("6.00")
    assert snapshots["EUR"].reserved == Decimal("4.00")

    with pytest.raises(ValueError, match="invalid currency"):
        _native_balance_snapshots([_native_balance_row("eur")])
    with pytest.raises(ValueError, match="duplicate currency"):
        _native_balance_snapshots([_native_balance_row("EUR"), _native_balance_row("EUR")])
    with pytest.raises(ValueError, match="missing exact decimal"):
        _native_balance_snapshots(
            [NativeBalanceEntry(currency="EUR", total=1.0, free=1.0, used=0.0, total_decimal="1")]
        )
    with pytest.raises(ValueError, match="unit does not match"):
        _native_balance_snapshots([_native_balance_row("EUR", total="10.00 PLN")])
    with pytest.raises(ValueError, match="non-finite or out of bounds"):
        _native_balance_snapshots(
            [
                NativeBalanceEntry(
                    currency="EUR",
                    total=1.0,
                    free=1.0,
                    used=0.0,
                    total_decimal="NaN",
                    free_decimal="1",
                    used_decimal="0",
                )
            ]
        )
    with pytest.raises(ValueError, match="non-finite or out of bounds"):
        _native_balance_snapshots([_native_balance_row("EUR", total="1" + ("0" * 39))])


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


async def test_run_verified_opening_history_scan_validates_preconditions_and_identity_guards(
    mocked_settings: SimpleNamespace,
) -> None:
    """Verified executor scan checks preconditions, matches digests, and guards mid-scan swaps.

    Given: A WalutomatOrderExecutor without wallet/client, then wired cleanly,
        then given an off-scope CredentialVersion, and finally experiencing a
        mid-scan client swap between Pass 1 and Pass 2,
    When: ``run_opening_history_scan`` and ``run_verified_opening_history_scan`` run,
    Then: Missing preconditions raise ``RuntimeError``, the clean run verifies,
        and off-scope or mid-scan swapped identity invalidates ``verified_clean``.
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
        return_value=[_native_balance_row("EUR", "10.00"), _native_balance_row("PLN", "0.00")]
    )
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)

    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo
    executor._credential_version = _sample_credential_version()

    verified = await executor.run_verified_opening_history_scan()
    assert verified.repeat_digest_matched is True
    assert verified.both_passes_complete is True
    assert verified.verified_clean is True
    assert verified.first.verdict == WALUTOMAT_CLEAN_VERDICT

    executor._credential_version = CredentialVersion(
        public_id="cred-off-scope",
        wallet_public_id="another-wallet",
        exchange="walutomat",
        credential_type="rsa_pem",
        timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
    )
    off_scope = await executor.run_verified_opening_history_scan()
    assert off_scope.verified_clean is False
    assert off_scope.both_passes_complete is False
    assert "credential_revision_unavailable" in off_scope.first.refusals

    executor._credential_version = _sample_credential_version()
    base_calls = client.read_account_history_back_to.await_count

    async def swap_client_between_passes(limit: int) -> VenueAccountHistoryTip:
        assert limit == 1
        if client.read_account_history_back_to.await_count == base_calls + 1:
            replacement = MagicMock(spec=WalutomatExchangeClient)
            replacement.read_account_history_tip = AsyncMock(return_value=tip)
            replacement.read_native_balances = client.read_native_balances
            replacement.read_active_orders_for_scan = client.read_active_orders_for_scan
            replacement.read_account_history_back_to = client.read_account_history_back_to
            executor.exchange_client = replacement
        return tip

    client.read_account_history_tip = swap_client_between_passes
    swapped = await executor.run_verified_opening_history_scan()
    assert swapped.verified_clean is False
    assert swapped.repeat_digest_matched is False


async def test_run_opening_history_scan_degrades_errors_without_leaking_exception_messages(
    mocked_settings: SimpleNamespace,
) -> None:
    """Verify Finding 10 log safety: degraded reads log only reason and error_type, never raw text.

    Given: A WalutomatOrderExecutor whose balance, active-order, and history
        reads raise exceptions containing sensitive URLs and SQL fragments,
    When: ``run_opening_history_scan`` executes while loguru warnings are captured,
    Then: The exceptions degrade into incomplete-read refusals, each warning logs
        only ``reason=... error_type=...``, and no URL or query text is logged.
    """
    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(
        side_effect=[
            RuntimeError("https://api.walutomat.pl/v2/history?secret=LEAK_TIP_BEFORE"),
            ValueError("https://api.walutomat.pl/v2/history?secret=LEAK_TIP_AFTER"),
        ]
    )
    client.read_native_balances = AsyncMock(
        side_effect=RuntimeError("https://api.walutomat.pl/v2/balances?secret=LEAK_BAL_1")
    )
    client.read_active_orders_for_scan = AsyncMock(
        side_effect=ValueError("https://api.walutomat.pl/v2/orders?secret=LEAK_ORD_2")
    )
    client.read_account_history_back_to = AsyncMock(
        side_effect=RuntimeError("SELECT * FROM trade_commands WHERE key='LEAK_DB_3'")
    )
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo

    captured_logs: list[str] = []
    sink_id = logger.add(lambda message: captured_logs.append(str(message)), level="WARNING")
    try:
        report = await executor.run_opening_history_scan(end_item_id=500)
    finally:
        logger.remove(sink_id)

    assert report.reads_complete is False
    assert "credential_revision_unavailable" in report.refusals
    assert "venue_balances_unavailable" in report.refusals
    assert "active_orders_incomplete" in report.refusals
    assert "history_gap_or_incomplete" in report.refusals
    combined = "\n".join(captured_logs)
    assert "reason=tip_before_read_failed error_type=RuntimeError" in combined
    assert "reason=tip_after_read_failed error_type=ValueError" in combined
    assert "reason=balances_read_failed error_type=RuntimeError" in combined
    assert "reason=active_orders_read_failed error_type=ValueError" in combined
    assert "reason=history_read_failed error_type=RuntimeError" in combined
    assert "LEAK_TIP_BEFORE" not in combined
    assert "LEAK_TIP_AFTER" not in combined
    assert "LEAK_BAL_1" not in combined
    assert "LEAK_ORD_2" not in combined
    assert "LEAK_DB_3" not in combined
    assert "https://" not in combined


async def test_two_pass_scan_refuses_when_final_bracketing_tip_mutates_item_fields(
    mocked_settings: SimpleNamespace,
) -> None:
    """Final bracketing tip carrying same ID with mutated fields invalidates verified_clean.

    Given: A two-pass executor scan where Pass 1 and the first three reads of
        Pass 2 see the clean tip ``500``, while the final ``tip_after`` of Pass 2
        returns the same ID ``500`` with ``correcting_entry=True`` and refused
        ``submit_id='sub-refused-30'``,
    When: ``run_verified_opening_history_scan`` executes,
    Then: Pass 1 is clean, Pass 2 refuses ``history_gap_or_incomplete``,
        ``correcting_entry_present``, and ``refused_or_unsettled_submit_id_on_venue``,
        and ``verified_clean`` is ``False``.
    """
    tip, window = _sample_history_window()
    mutated_tip_item = replace(
        tip.items[0],
        correcting_entry=True,
        submit_id="sub-refused-30",
    )
    mutated_tip = VenueAccountHistoryTip(
        item_id=500,
        items=(mutated_tip_item,),
        reached_genesis=True,
    )
    population = _sample_clean_population()
    refused_cmd = {
        **population["commands"][0],
        "public_id": "cmd-refused-30",
        "row_id": 30,
        "status": "rejected",
        "exchange_order_id": None,
        "client_order_id": "sub-refused-30",
        "venue_client_id": "sub-refused-30",
        "acked_at": None,
        "candidate": {
            "versions": (
                {
                    "row_id": 29,
                    "status": "created",
                    "exchange_order_id": None,
                    "acked_at": None,
                    "open_ended": False,
                },
                {
                    "row_id": 30,
                    "status": "rejected",
                    "exchange_order_id": None,
                    "acked_at": None,
                    "open_ended": True,
                },
            ),
            "venue_events": (
                {
                    "id": 300,
                    "event_type": "order_rejected",
                    "command_public_id": None,
                    "client_order_id": "sub-refused-30",
                    "exchange_order_id": None,
                    "status": None,
                    "error": "order_rejected",
                    "received_at": datetime(2026, 8, 1, 10, 0, tzinfo=UTC),
                },
            ),
            "order_row_count": 0,
            "audit": {
                "created_at": datetime(2026, 8, 1, 10, 0, tzinfo=UTC),
                "dispatched_at": None,
                "terminal_at": None,
                "attempt_count": 1,
                "last_error": "order_rejected",
                "instrument": "EUR-PLN",
                "side": "buy",
                "order_type": "limit",
                "quantity": 10.0,
                "price": 4.30,
            },
        },
    }
    pop_with_refused: SpotOwnedOrderPopulation = {
        **population,
        "commands": (*population["commands"], refused_cmd),
    }

    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    executor._credential_version = _sample_credential_version()
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(side_effect=[tip, tip, tip, mutated_tip])
    client.read_native_balances = AsyncMock(
        return_value=[_native_balance_row("EUR", "10.00"), _native_balance_row("PLN", "0.00")]
    )
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=pop_with_refused)
    executor.exchange_client = client
    executor.repository = repo

    verified = await executor.run_verified_opening_history_scan()
    assert verified.first.verdict == WALUTOMAT_CLEAN_VERDICT
    assert verified.first.refusals == ()
    assert verified.second.verdict == WALUTOMAT_REFUSED_VERDICT
    assert {
        "correcting_entry_present",
        "foreign_or_unknown_submit_id_on_venue",
        "history_gap_or_incomplete",
        "refused_or_unsettled_submit_id_on_venue",
    }.issubset(set(verified.second.refusals))
    assert verified.repeat_digest_matched is False
    assert verified.both_passes_complete is False
    assert verified.verified_clean is False


async def test_identical_double_failure_retries_after_ten_minute_pause_and_then_succeeds(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """Both passes failing in the same way never cache permanently and retry after 10 min.

    Given: A WalutomatOrderExecutor where both passes fail identically with a
        balances network error at ``t=100``, a second observation arrives at
        ``t=699`` (before 10 minutes), and a third arrives at ``t=700`` once
        balances recover on the unchanged tip ``500``,
    When: ``_maybe_bootstrap_spot_anchor`` runs at ``t=100``, ``t=699``, and ``t=700``,
    Then: ``t=100`` leaves ``_last_verified_scan_key`` unset and schedules a
        ``t=700`` cooldown, ``t=699`` skips venue reads, and ``t=700`` succeeds
        and caches the verified clean key.
    """
    monkeypatch.setattr(
        "snapper.messaging.executors.base.ExchangeExecutorService._maybe_bootstrap_spot_anchor",
        AsyncMock(),
    )
    clock = {"mono": 100.0}
    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.time.monotonic",
        lambda: clock["mono"],
    )
    tip, window = _sample_history_window()
    now = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
    work = _PortfolioReconciliationWork(
        state_id=1,
        identity=("019d5a8b3c7d4e5f", "walutomat", "live", "sess-1", 1),
        position_capability=CapabilityStatus.NOT_APPLICABLE,
        boundary=None,
        cursor_capture=_SpotAnchorCursorCapture(tip=tip, requested_at=now, observed_at=now),
        history_capture=None,
    )

    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    executor._credential_version = _sample_credential_version()
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(return_value=tip)
    client.read_native_balances = AsyncMock(side_effect=RuntimeError("transient network failure"))
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value=None)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo

    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key is None
    assert executor._next_opening_scan_retry_at == 700.0
    assert client.read_account_history_back_to.await_count == 2

    clock["mono"] = 699.0
    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert client.read_account_history_back_to.await_count == 2

    clock["mono"] = 700.0
    client.read_native_balances = AsyncMock(return_value=[_native_balance_row("EUR", "10.00")])
    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key == (
        500,
        "cred-pub-1",
        "2026-07-19T00:00:00+00:00",
    )
    assert executor._next_opening_scan_retry_at is None
    assert client.read_account_history_back_to.await_count == 4

    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert client.read_account_history_back_to.await_count == 4


async def test_maybe_bootstrap_spot_anchor_enforces_single_flight(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """Single-flight guard prevents overlapping scans across concurrent ticks.

    Given: A WalutomatOrderExecutor handling missing captures and concurrent
        observations while a scan is already in flight,
    When: ``_maybe_bootstrap_spot_anchor`` runs concurrently,
    Then: Missing captures exit early, concurrent calls skip while
        ``_opening_scan_in_flight`` is True, and the slot clears on finish.
    """
    monkeypatch.setattr(
        "snapper.messaging.executors.base.ExchangeExecutorService._maybe_bootstrap_spot_anchor",
        AsyncMock(),
    )
    tip, window = _sample_history_window()
    now = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
    work_no_capture = _PortfolioReconciliationWork(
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
        cursor_capture=_SpotAnchorCursorCapture(tip=tip, requested_at=now, observed_at=now),
        history_capture=None,
    )

    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    await executor._maybe_bootstrap_spot_anchor(work_no_capture, now)
    assert executor._last_verified_scan_key is None

    executor._credential_version = _sample_credential_version()
    gate = asyncio.Event()
    started = asyncio.Event()
    client = MagicMock(spec=WalutomatExchangeClient)

    async def gated_tip(limit: int) -> VenueAccountHistoryTip:
        assert limit == 1
        started.set()
        await gate.wait()
        return tip

    client.read_account_history_tip = gated_tip
    client.read_native_balances = AsyncMock(return_value=[_native_balance_row("EUR", "10.00")])
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value=None)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    executor.exchange_client = client
    executor.repository = repo

    first_task = asyncio.create_task(executor._maybe_bootstrap_spot_anchor(work, now))
    await started.wait()
    assert executor._opening_scan_in_flight is True
    await executor._maybe_bootstrap_spot_anchor(work, now)
    gate.set()
    await first_task
    assert executor._opening_scan_in_flight is False
    assert client.read_account_history_back_to.await_count == 2


async def test_maybe_bootstrap_spot_anchor_caches_anchor_and_redacts_outer_errors(
    monkeypatch: pytest.MonkeyPatch,
    mocked_settings: SimpleNamespace,
) -> None:
    """Existing anchors cache without scanning, and timeouts/DB errors log redacted reasons.

    Given: A WalutomatOrderExecutor seeing an existing anchor, a database error
        carrying SQL query text, and a per-pass timeout,
    When: ``_maybe_bootstrap_spot_anchor`` runs across each case,
    Then: Existing anchors cache the key, outer exceptions schedule a 10-minute
        pause, and warnings log only ``reason=... error_type=...`` without SQL text.
    """
    monkeypatch.setattr(
        "snapper.messaging.executors.base.ExchangeExecutorService._maybe_bootstrap_spot_anchor",
        AsyncMock(),
    )
    tip, window = _sample_history_window()
    now = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
    work = _PortfolioReconciliationWork(
        state_id=1,
        identity=("019d5a8b3c7d4e5f", "walutomat", "live", "sess-1", 1),
        position_capability=CapabilityStatus.NOT_APPLICABLE,
        boundary=None,
        cursor_capture=_SpotAnchorCursorCapture(tip=tip, requested_at=now, observed_at=now),
        history_capture=None,
    )
    executor = WalutomatOrderExecutor(wallet_public_id="019d5a8b3c7d4e5f")
    executor._credential_version = _sample_credential_version()
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_native_balances = AsyncMock(return_value=[_native_balance_row("EUR", "10.00")])
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value={"id": 1})
    executor.exchange_client = client
    executor.repository = repo

    await executor._maybe_bootstrap_spot_anchor(work, now)
    assert executor._last_verified_scan_key is not None

    executor._last_verified_scan_key = None
    repo.get_spot_reconciliation_anchor = AsyncMock(
        side_effect=RuntimeError("SELECT * FROM anchors WHERE wallet='LEAK_OUTER_4'")
    )
    captured_logs: list[str] = []
    sink_id = logger.add(lambda message: captured_logs.append(str(message)), level="WARNING")
    try:
        await executor._maybe_bootstrap_spot_anchor(work, now)
        executor._next_opening_scan_retry_at = None
        monkeypatch.setattr(
            "snapper.messaging.executors.walutomat._OPENING_SCAN_PASS_TIMEOUT_S", 0.001
        )
        repo.get_spot_reconciliation_anchor = AsyncMock(return_value=None)

        async def slow_tip(limit: int) -> VenueAccountHistoryTip:
            assert limit == 1
            await asyncio.sleep(0.05)
            return tip

        client.read_account_history_tip = slow_tip
        await executor._maybe_bootstrap_spot_anchor(work, now)
    finally:
        logger.remove(sink_id)

    combined = "\n".join(captured_logs)
    assert executor._opening_scan_in_flight is False
    assert executor._next_opening_scan_retry_at is not None
    assert "reason=opening_scan_failed error_type=RuntimeError" in combined
    assert "reason=scan_timeout error_type=TimeoutError" in combined
    assert "LEAK_OUTER_4" not in combined
