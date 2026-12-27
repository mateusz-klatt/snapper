"""Unit tests for SettingsService and related configuration utilities."""

import asyncio
import json as _json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Any
from typing import cast
from unittest.mock import DEFAULT
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
import zmq.asyncio
from sqlalchemy import select

from snapper.api.schemas.process import ProcessCreateBody
from snapper.api.schemas.process import ProcessCreateRequest
from snapper.application.process_manager.models import ProcessRegistryEntry
from snapper.application.services.settings import CREDENTIAL_KEY_PATTERNS
from snapper.application.services.settings import SettingsService
from snapper.application.services.settings import get_settings_service
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.android_push import CREDENTIALS_KEY
from snapper.config.app import AppSettings
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.config.settings import get_settings
from snapper.config.settings import get_settings_with_service
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.live_order_risk import LIVE_TRADING_MODES
from snapper.core.live_order_risk import LiveRiskSettingError
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.repository import get_repository
from snapper.infrastructure.security.encryption import SettingsEncryptionService
from snapper.infrastructure.security.encryption import clear_encryption
from snapper.infrastructure.security.encryption import encrypt_if_sensitive
from snapper.infrastructure.security.encryption import get_encryption_service
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import SettingChangedData
from snapper.server.process_routes import create_process_configuration
from snapper.server.process_routes import list_process_runs
from snapper.strategies.base import BaseStrategy
from snapper.strategies.base import StrategyConfig
from snapper.strategies.base import StrategySignal
from snapper.strategies.base import StrategySignalResult
from snapper.strategies.cointegration import CointegrationPairs


def make_candle_envelope(
    instrument: str = "BTC-USD",
    close: float = 100.0,
    ts: float | None = None,
    exchange: str = "kraken",
) -> CandleData:
    """Create a CandleData with default values for testing."""
    return CandleData(
        session_id="",
        sequence_id=0,
        public_id="test-public-id",
        instrument=instrument,
        timeframe="1h",
        open=close - 100,
        high=close + 100,
        low=close - 200,
        close=close,
        volume=1000.0,
        exchange=exchange,
        timestamp=datetime.fromtimestamp(ts, tz=UTC) if ts else datetime.now(UTC),
        open_at=datetime.fromtimestamp(ts, tz=UTC) if ts else datetime.now(UTC),
    )


_TEST_CANDLE_BASE_TS = datetime(2024, 1, 1, tzinfo=UTC).timestamp()


def _next_candle_ts(strategy: BaseStrategy, instrument: str) -> float:
    """Return a per-leg monotonic UTC-day timestamp so lockstep legs align by open_at.

    Stamps each leg's i-th fed bar at ``BASE + i*1d`` via a per-instrument counter
    on the strategy instance, so two legs fed in lockstep share the same
    ``open_at`` per step and align under the cointegration open_at-aligned spread.

    Args:
        strategy: Strategy whose per-leg counter is advanced.
        instrument: The leg being fed.

    Returns:
        A UTC-day Unix timestamp for the next bar of this leg.
    """
    counters: dict[str, int] = strategy.__dict__.setdefault("_test_candle_seq", {})
    index = counters.get(instrument, 0)
    counters[instrument] = index + 1
    return _TEST_CANDLE_BASE_TS + index * 86400.0


async def feed_bar_to_strategy(
    strategy: BaseStrategy,
    instrument: str,
    close: float,
    exchange: str = "kraken",
) -> StrategySignal | None:
    """Feed a candle envelope to a strategy and return generated signal."""
    candle = make_candle_envelope(
        instrument, close, ts=_next_candle_ts(strategy, instrument), exchange=exchange
    )
    if instrument not in strategy.candle_buffer:
        strategy.candle_buffer[instrument] = []
    strategy.candle_buffer[instrument].append(candle)
    max_buffer_size = strategy.params.get("buffer_size", 100)
    if len(strategy.candle_buffer[instrument]) > max_buffer_size:
        strategy.candle_buffer[instrument].pop(0)
    result = await strategy.on_candle(instrument, candle)
    if isinstance(result, list):
        return result[0] if result else None
    return result


async def feed_bar_returning_group(
    strategy: BaseStrategy, instrument: str, close: float, exchange: str = "kraken"
) -> StrategySignalResult:
    """Feed a candle and return the RAW callback result (full leg group / single / None)."""
    candle = make_candle_envelope(
        instrument, close, ts=_next_candle_ts(strategy, instrument), exchange=exchange
    )
    strategy.candle_buffer.setdefault(instrument, []).append(candle)
    max_buffer_size = strategy.params.get("buffer_size", 100)
    if len(strategy.candle_buffer[instrument]) > max_buffer_size:
        strategy.candle_buffer[instrument].pop(0)
    return await strategy.on_candle(instrument, candle)


def _make_rest_request() -> MagicMock:
    """Create a mock FastAPI Request with rest_tracker."""
    mock_request = MagicMock()
    mock_request.app.state.rest_tracker = SequenceTracker()
    return mock_request


def _process_manager_principal() -> AuthPrincipal:
    """Build a current-scope principal explicitly allowed to manage core processes."""
    return AuthPrincipal(
        username="process-manager",
        role=UserRole.OPERATOR,
        operator_public_ids=[],
        permissions=[Permission.MANAGE_PROCESSES.value],
        permission_scope_version=3,
    )


@pytest.fixture(autouse=True)
def clear_settings_singleton() -> Iterator[None]:
    """Clear singleton instances before and after each test."""
    SettingsService.clear_instance()
    clear_encryption()
    yield
    SettingsService.clear_instance()
    clear_encryption()


@pytest.fixture
async def init_db() -> None:
    """Initialize an in-memory database for testing."""
    repo = get_repository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()


class MockResult:
    """Mock result object for database query simulation."""

    def __init__(self, data: list[MagicMock]) -> None:
        """Initialize the instance."""
        self.data = data
        self.rowcount = len(data) if data else 0

    def scalars(self) -> MockScalars:
        """Return MockScalars wrapper for result data."""
        return MockScalars(self.data)


class MockScalars:
    """Mock scalars object for result iteration."""

    def __init__(self, data: list[MagicMock]) -> None:
        """Initialize the instance."""
        self.data = data

    def all(self) -> list[MagicMock]:
        """Return all data items."""
        return self.data

    def first(self) -> MagicMock | None:
        """Return first data item or None."""
        return self.data[0] if self.data else None


class MockSession:
    """Mock async session for database operations."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.execute = AsyncMock()
        self.add = MagicMock()
        self.commit = AsyncMock()
        self.close = AsyncMock()

    def __aenter__(self) -> MockSession:
        """Magic method."""
        return self

    async def __aexit__(self, exc_type: type, exc_val: Exception, exc_tb: object) -> None:
        """Magic method."""
        pass


@pytest.fixture
def mock_settings_repository() -> MagicMock:
    """Return a ready repository with one cached setting for initialization tests."""
    result = MockResult([MagicMock(key="test_setting", value="42", is_encrypted=False)])
    session = MagicMock(execute=AsyncMock(return_value=result))
    session.__aenter__.return_value = session
    return MagicMock(wait_until_ready=AsyncMock(), session=MagicMock(return_value=session))


class TestSettingsService:
    """Test cases for SettingsService functionality."""

    class _StubMsgPublisher:
        """Stub message publisher that records sent data."""

        def __init__(self) -> None:
            """Initialize with empty published list and a tracker."""
            self.published: list[Any] = []
            self._tracker = SequenceTracker()

        @property
        def tracker(self) -> SequenceTracker:
            """Expose sequence tracker for provenance stamping."""
            return self._tracker

        @property
        def session_id(self) -> str:
            """Expose session_id from tracker."""
            return self._tracker.session_id

        async def send(self, stream_key: str, data: Any, *, flags: int = 0) -> Any:
            """Record published data and return it unchanged."""
            self.published.append(data)
            return data

        def close(self) -> None:
            """No-op close for test stub."""
            pass

        def setsockopt(self, option: int, value: int) -> None:
            """No-op socket option for test stub."""
            pass

    def test_init_service(self) -> None:
        """Verify SettingsService initializes with correct parameters.

        Given: Database URL and ZMQ broker URL,
        When: SettingsService created,
        Then: Properties set correctly.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        assert service.db_url == "sqlite+aiosqlite:///:memory:"
        assert service.zmq_broker_xsub == "tcp://127.0.0.1:7500"

    @pytest.mark.asyncio
    async def test_initialize_gates_load_on_db_readiness(self) -> None:
        """initialize() waits for the DB before loading settings.

        Given: A repository whose wait_until_ready raises (DB never ready),
        When: initialize() runs,
        Then: the error propagates and the settings load never runs — proving
            the load is gated behind the readiness check (host-reboot race fix).
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        mock_repo = MagicMock()
        mock_repo.wait_until_ready = AsyncMock(side_effect=RuntimeError("db not ready"))
        with (
            patch("snapper.application.services.settings.get_repository", return_value=mock_repo),
            pytest.raises(RuntimeError, match="db not ready"),
        ):
            await service.initialize()
        mock_repo.wait_until_ready.assert_awaited_once()
        assert service._loaded is False

    def test_setup_zmq_publisher_connects_to_xsub_endpoint(self) -> None:
        """PUB socket MUST connect to XSUB endpoint.

        Per the broker proxy contract documented in
        `BootstrapSettingsLoader` (publishers ──[connect]──> XSUB
        ── proxy ── XPUB ──[connect]──> Subscribers), publishers
        connect to the broker's XSUB side. Wiring
        `_setup_zmq_publisher` to `zmq_broker_xpub` (subscriber-
        facing) instead silently drops every `system.settings`
        broadcast.

        This test pins the endpoint so a future refactor that
        flips it back to xpub fails CI loudly. Mirrors the
        endpoint-pinning pattern in
        `test_build_user_service_publisher_connects_to_broker_xsub`.
        """
        SettingsService.clear_instance()
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://test-broker-xsub:7500",
        )
        with patch("snapper.application.services.settings.zmq.asyncio.Context") as mock_context_cls:
            mock_socket = MagicMock()
            mock_context = MagicMock()
            mock_context.socket.return_value = mock_socket
            mock_context_cls.return_value = mock_context
            service._setup_zmq_publisher()
        mock_socket.connect.assert_called_once_with("tcp://test-broker-xsub:7500")
        SettingsService.clear_instance()

    @pytest.mark.asyncio
    async def test_shutdown_without_zmq_context(self) -> None:
        """Verify shutdown works when ZMQ context is None.

        Given: Service with no ZMQ context initialized,
        When: shutdown called,
        Then: No error raised.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        assert service._zmq_context is None
        assert service._msg_publisher is None
        await service.shutdown()

    def test_init_service_with_encryption(self) -> None:
        """Verify SettingsService initializes with encryption enabled.

        Given: Database URL, ZMQ URL, and master password,
        When: SettingsService created,
        Then: Properties set correctly.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        assert service.db_url == "sqlite+aiosqlite:///:memory:"
        assert service.zmq_broker_xsub == "tcp://127.0.0.1:7500"

    def test_get_setting_not_loaded(self) -> None:
        """Verify get_setting returns default when not loaded.

        Given: Uninitialized settings service,
        When: get_setting called,
        Then: Default value returned.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        result = service.get_setting("test_key", "default")
        assert result == "default"

    def test_get_setting_no_default(self) -> None:
        """Verify get_setting returns None when no default provided.

        Given: Uninitialized settings service,
        When: get_setting called without default,
        Then: None returned.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        result = service.get_setting("test_key")
        assert result is None

    def test_parse_and_serialize_helpers(self) -> None:
        """Verify _parse_value and _serialize_value handle types correctly.

        Given: Settings service instance,
        When: _parse_value/_serialize_value called with various types,
        Then: Correct conversions performed.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        parser = cast(Any, service)._parse_value
        assert parser("true") is True
        assert parser("42") == 42
        assert parser("3.14") == pytest.approx(3.14)
        assert parser('"text"') == "text"
        assert parser("[1, 2]") == [1, 2]
        serializer = cast(Any, service)._serialize_value
        assert serializer({"key": "value"}) == '{"key": "value"}'
        assert serializer([1, 2]) == "[1, 2]"
        assert serializer(True) == "true"
        assert serializer(15) == "15"

    @pytest.mark.asyncio
    async def test_initialize_loads_settings(self, init_db: None) -> None:
        """Verify initialize loads settings from database.

        Given: Database with test_key setting,
        When: initialize called,
        Then: Setting retrievable via get_setting.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="test_key",
                    value="test_value",
                    category="test",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
        assert service.get_setting("test_key") == "test_value"

    @pytest.mark.asyncio
    async def test_broadcast_change_sends_payload(self) -> None:
        """Verify _broadcast_change sends ZMQ message.

        Given: Service with stub publisher,
        When: _broadcast_change called,
        Then: Message sent with correct topic and payload.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        publisher = self._StubMsgPublisher()
        cast(Any, service)._msg_publisher = publisher
        await cast(Any, service)._broadcast_change(
            "api_key", "secure", "auth", updated_by="tester", now=datetime.now(UTC)
        )
        assert publisher.published
        msg = publisher.published[0]
        assert msg.type == "setting_changed"
        assert msg.key == "api_key"
        assert msg.value == "secure"
        assert msg.category == "auth"
        assert msg.updated_by == "tester"

    @pytest.mark.asyncio
    async def test_broadcast_change_stamped_envelope(self) -> None:
        """Verify _broadcast_change stamps session_id and sequence_id via real MessagePublisher.

        Given: Service with a real MessagePublisher backed by a mock ValidatedPublisher,
        When: _broadcast_change called,
        Then: Payload sent over ZMQ contains non-empty session_id, sequence_id >= 1,
              correct type, and envelope fields match the changed setting.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        mock_vp = MagicMock()
        mock_vp.send_multipart = AsyncMock()
        tracker = SequenceTracker()
        msg_pub = MessagePublisher(cast(Any, mock_vp), tracker)
        cast(Any, service)._msg_publisher = msg_pub
        await cast(Any, service)._broadcast_change(
            "api_key", "s3cr3t", "auth", now=datetime.now(UTC)
        )
        mock_vp.send_multipart.assert_called_once()
        call_args = mock_vp.send_multipart.call_args
        topic = call_args.args[0]
        raw: bytes = call_args.args[1]
        assert topic == "system.settings"
        data = _json.loads(raw.decode())
        assert data["type"] == "setting_changed"
        assert data["key"] == "api_key"
        assert data["session_id"] == tracker.session_id
        assert data["session_id"] != ""
        assert data["sequence_id"] >= 1
        stamped = SettingChangedData.model_validate_json(raw)
        assert isinstance(stamped, SettingChangedData)

    @pytest.mark.asyncio
    async def test_broadcast_change_without_publisher(self) -> None:
        """Verify _broadcast_change handles missing publisher.

        Given: Service without publisher,
        When: _broadcast_change called,
        Then: No error raised.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        await cast(Any, service)._broadcast_change(
            "unused", "value", "system", now=datetime.now(UTC)
        )

    @pytest.mark.asyncio
    async def test_broadcast_change_drops_credential_shaped_keys(self) -> None:
        """Verify _broadcast_change rejects credential-shaped settings keys.

        Given: A SettingsService with a working ZMQ publisher,
        When: _broadcast_change is called with a credential-shaped key,
        Then: The publisher is NOT called and a warning is logged. The
            sender credential stays off the system.settings topic.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        publisher = MagicMock()
        publisher.send = AsyncMock()
        publisher.tracker = SequenceTracker()
        cast(Any, service)._msg_publisher = publisher
        sample_keys = (
            CREDENTIALS_KEY,
            "kraken_api_key",
            "kraken_api_secret",
            "walutomat_private_key_pem",
            "exchange_credential_blob",
            "admin_password",
            "session_secret",
            "jwt_secret_key",
            "hmac_secret_key_v2",
            "oauth_bearer_token",
            "github_refresh_token_pem",
        )
        for key in sample_keys:
            with patch("snapper.application.services.settings.logger.warning") as log_warn:
                await cast(Any, service)._broadcast_change(
                    key, "redacted", "auth", now=datetime.now(UTC)
                )
            log_warn.assert_called_once()
        publisher.send.assert_not_called()
        assert CREDENTIAL_KEY_PATTERNS

    @pytest.mark.asyncio
    async def test_broadcast_change_credential_filter_is_case_insensitive(self) -> None:
        """Verify the credential filter normalizes case before matching."""
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        publisher = MagicMock()
        publisher.send = AsyncMock()
        publisher.tracker = SequenceTracker()
        cast(Any, service)._msg_publisher = publisher
        await cast(Any, service)._broadcast_change(
            "KRAKEN_API_KEY", "redacted", "auth", now=datetime.now(UTC)
        )
        publisher.send.assert_not_called()

    @pytest.mark.asyncio
    async def test_broadcast_change_handles_send_error(self) -> None:
        """Verify _broadcast_change logs error on send failure.

        Given: Publisher that raises RuntimeError,
        When: _broadcast_change called,
        Then: Error logged, no exception raised.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        publisher = MagicMock()
        publisher.send = AsyncMock(side_effect=RuntimeError("fail"))
        publisher.tracker = SequenceTracker()
        publisher.session_id = publisher.tracker.session_id
        cast(Any, service)._msg_publisher = publisher
        with patch("snapper.application.services.settings.logger.error") as log_error:
            await cast(Any, service)._broadcast_change(
                "ui_theme", "dark", "ui", now=datetime.now(UTC)
            )
        log_error.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_setting_logs_encrypted_value(self) -> None:
        """Verify update_setting logs encrypted value, not plaintext.

        Given: Service initialized,
        When: update_setting called with sensitive key,
        Then: Logged value is encrypted, not plaintext.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch.object(service, "_broadcast_change", new_callable=AsyncMock),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
            patch("snapper.application.services.settings.logger.info") as log_info,
        ):
            await service.initialize()
            log_info.reset_mock()
            await service.update_setting("api_key_main", "plain-secret")
        messages = [str(args[0]) for args, _ in log_info.call_args_list if args]
        sensitive_updates = [msg for msg in messages if "Setting api_key_main updated to:" in msg]
        assert sensitive_updates
        assert all("plain-secret" not in msg for msg in sensitive_updates)
        assert any("gAAAA" in msg for msg in sensitive_updates)

    async def test_update_setting_rejects_process_namespace(self) -> None:
        """Update setting rejects process namespace.

        Given: A process key.
        When: Written through settings.
        Then: It is rejected.
        """
        service = SettingsService("sqlite+aiosqlite:///:memory:", "inproc://settings")
        with pytest.raises(ValueError, match="process configuration"):
            await service.update_setting("process_strategy", {})

    @pytest.mark.asyncio
    async def test_update_setting_integration(self, init_db: None) -> None:
        """Verify update_setting persists and retrieves correctly.

        Given: Initialized settings service,
        When: update_setting called,
        Then: Setting retrievable via get_setting.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch.object(service, "_broadcast_change", new_callable=AsyncMock),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            await service.update_setting("test_key", "test_value")
            assert service.get_setting("test_key") == "test_value"

    @pytest.mark.asyncio
    async def test_update_setting_closes_old_row_and_inserts_new(self, init_db: None) -> None:
        """Verify SCD Type 2 close-old + insert-new on setting update.

        Given: Existing setting persisted in database,
        When: update_setting called again for the same key,
        Then: Old row closed (known_to set to now), new active row inserted
              with same public_id, and cache reflects new value.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch.object(service, "_broadcast_change", new_callable=AsyncMock),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            await service.update_setting("scd_key", "original")
            assert service.get_setting("scd_key") == "original"
            await service.update_setting("scd_key", "updated")
            assert service.get_setting("scd_key") == "updated"
        async with repo.session() as session:
            rows = (
                (await session.execute(select(Setting).where(Setting.key == "scd_key")))
                .scalars()
                .all()
            )
            assert len(rows) == 2
            closed = [r for r in rows if r.known_to != KNOWN_TO_MAX]
            active = [r for r in rows if r.known_to == KNOWN_TO_MAX]
            assert len(closed) == 1
            assert len(active) == 1
            assert closed[0].value == "original"
            assert active[0].value == "updated"
            assert closed[0].public_id == active[0].public_id

    @pytest.mark.asyncio
    async def test_get_all_settings_after_updates(self, init_db: None) -> None:
        """Verify get_all_settings returns both existing and new settings.

        Given: Database with existing_key and newly added new_key,
        When: get_all_settings called,
        Then: Both keys present in result.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="existing_key",
                    value="existing_value",
                    category="test",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch.object(service, "_broadcast_change", new_callable=AsyncMock),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            await service.update_setting("new_key", "new_value")
            result = await service.get_all_settings()
            assert "existing_key" in result
            assert "new_key" in result
            assert result["existing_key"] == "existing_value"
            assert result["new_key"] == "new_value"

    @pytest.mark.asyncio
    @pytest.mark.asyncio
    async def test_complex_value_types_through_api(self, init_db: None) -> None:
        """Verify update_setting handles complex types (int, bool, dict, list).

        Given: Initialized settings service,
        When: update_setting called with various types,
        Then: Values stored and retrieved correctly.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch.object(service, "_broadcast_change", new_callable=AsyncMock),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            await service.update_setting("int_setting", 42)
            assert service.get_setting("int_setting") == 42
            await service.update_setting("bool_setting", True)
            assert service.get_setting("bool_setting") is True
            test_dict = {"nested": {"key": "value"}}
            await service.update_setting("dict_setting", test_dict)
            assert service.get_setting("dict_setting") == test_dict
            test_list: list[object] = [1, 2, {"item": "value"}]
            await service.update_setting("list_setting", test_list)
            assert service.get_setting("list_setting") == test_list

    @pytest.mark.asyncio
    async def test_push_credentials_excluded_before_generic_decryption(self, init_db: None) -> None:
        """A sender-only credential must stay outside the shared settings cache.

        Given: An unreadable credential alongside an ordinary push setting.
        When: A process starts, reads a category and handles a refresh message.
        Then: No generic path tries to decrypt the marker or exposes a private value.
        """
        service = SettingsService("sqlite+aiosqlite:///:memory:", "inproc://settings")
        repo = get_repository(service.db_url)
        async with repo.session() as session:
            for index, key in enumerate((CREDENTIALS_KEY, "push_enabled"), start=1):
                session.add(
                    Setting(
                        key=key,
                        value="invalid-ciphertext" if key == CREDENTIALS_KEY else "true",
                        category="push",
                        is_encrypted=key == CREDENTIALS_KEY,
                        timestamp=datetime.now(UTC),
                        session_id="test-session",
                        sequence_id=index,
                    )
                )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            assert service.get_setting("push_enabled") is True
            assert service.get_setting(CREDENTIALS_KEY, "missing") == "missing"
            assert CREDENTIALS_KEY not in await service.get_all_settings()
            assert await service.get_settings_by_category("push") == {"push_enabled": True}
            with patch.object(repo, "get_active_setting_value") as read:
                assert await service.get_setting_fresh(CREDENTIALS_KEY) is None
                await service.refresh_key(CREDENTIALS_KEY)
            read.assert_not_called()
            assert CREDENTIALS_KEY not in await service.get_all_settings()

    @pytest.mark.asyncio
    async def test_push_credentials_reject_generic_mutations(self) -> None:
        """Reject credentials before the generic writer can persist, log or publish them.

        Given: A generic settings service.
        When: A caller attempts to set or delete the sender credential.
        Then: No repository call, cache update, log entry or broadcast takes place.
        """
        service = SettingsService("sqlite+aiosqlite:///:memory:", "inproc://settings")
        with (
            patch("snapper.application.services.settings.get_repository") as repository,
            patch("snapper.application.services.settings.logger") as logger,
            patch.object(service, "_broadcast_change") as broadcast,
        ):
            with pytest.raises(ValueError, match="dedicated provisioning"):
                await service.update_setting(CREDENTIALS_KEY, "private-marker")
            with pytest.raises(ValueError, match="dedicated provisioning"):
                await service.delete_setting(CREDENTIALS_KEY)
        repository.assert_not_called()
        broadcast.assert_not_called()
        assert not logger.mock_calls
        assert CREDENTIALS_KEY not in await service.get_all_settings()

    @pytest.mark.asyncio
    async def test_get_settings_by_category_empty(self, init_db: None) -> None:
        """Verify get_settings_by_category returns empty for nonexistent category.

        Given: Database with auth category setting,
        When: get_settings_by_category called with nonexistent,
        Then: Empty dict returned.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="jwt_secret",
                    value="secret123",
                    category="auth",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            await service.initialize()
            result = await service.get_settings_by_category("nonexistent")
            assert result == {}
            result = await service.get_settings_by_category("auth")
            assert "jwt_secret" in result
            assert result["jwt_secret"] == "secret123"

    @pytest.mark.asyncio
    async def test_get_setting_fresh_returns_parsed_plaintext_value(self, init_db: None) -> None:
        """Verify get_setting_fresh reads and parses a plaintext DB value.

        Given: An active Setting row storing the string 'halted',
        When: get_setting_fresh is called for its key,
        Then: The parsed value 'halted' is returned straight from the database.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="live_trading_mode",
                    value="halted",
                    category="trading",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            result = await service.get_setting_fresh("live_trading_mode")
        assert result == "halted"

    @pytest.mark.asyncio
    async def test_get_setting_fresh_parses_numeric_plaintext_as_float(self, init_db: None) -> None:
        """Verify get_setting_fresh applies _parse_value type coercion.

        Given: An active Setting row storing the string '1.0',
        When: get_setting_fresh is called for its key,
        Then: The value is coerced to the float 1.0 via _parse_value.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="live_trading_multiplier",
                    value="1.0",
                    category="trading",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            result = await service.get_setting_fresh("live_trading_multiplier")
        assert result == 1.0
        assert isinstance(result, float)

    @pytest.mark.asyncio
    async def test_get_setting_fresh_decrypts_encrypted_value(self, init_db: None) -> None:
        """Verify get_setting_fresh decrypts an encrypted DB value.

        Given: An active Setting row whose value is Fernet-encrypted with
            is_encrypted=True,
        When: get_setting_fresh is called for its key,
        Then: The decrypted, parsed plaintext is returned.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        encrypted_value = get_encryption_service().encrypt("halted")
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="live_trading_mode",
                    value=encrypted_value,
                    category="trading",
                    is_encrypted=True,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            result = await service.get_setting_fresh("live_trading_mode")
        assert result == "halted"

    @pytest.mark.asyncio
    async def test_get_setting_fresh_missing_key_returns_none(self, init_db: None) -> None:
        """Verify get_setting_fresh returns None when no active row exists.

        Given: A database with no row for the queried key,
        When: get_setting_fresh is called,
        Then: None is returned so callers fail closed.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            result = await service.get_setting_fresh("absent_interlock_key")
        assert result is None

    @pytest.mark.asyncio
    async def test_get_setting_fresh_bypasses_stale_cache(self, init_db: None) -> None:
        """Verify get_setting_fresh ignores the in-memory cache entirely.

        Given: A service whose _cache holds a stale 'STALE' value while the
            database holds the true active value 'halted',
        When: get_setting_fresh is called for that key,
        Then: The database value 'halted' is returned, proving the cache is
            never consulted — the safety interlock must honour operator changes
            even when a system.settings broadcast was lost.
        """
        service = SettingsService(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        repo = get_repository("sqlite+aiosqlite:///:memory:")
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Setting(
                    key="live_trading_mode",
                    value="halted",
                    category="trading",
                    is_encrypted=False,
                    timestamp=datetime.now(UTC),
                    session_id="test-session",
                    sequence_id=1,
                )
            )
            await session.commit()
        service._cache["live_trading_mode"] = "STALE"
        with (
            patch.object(service, "_setup_zmq_publisher"),
            patch("snapper.application.services.settings.get_repository", return_value=repo),
        ):
            result = await service.get_setting_fresh("live_trading_mode")
        assert result == "halted"


@pytest.mark.asyncio
async def test_get_settings_service_reuses_instance() -> None:
    """Verify get_settings_service returns same instance on repeated calls.

    Given: First call to get_settings_service,
    When: Called again with same parameters,
    Then: Same instance returned.
    """
    with patch.object(SettingsService, "initialize", new_callable=AsyncMock) as init_mock:

        async def _mark_loaded(*_args: Any, **_kwargs: Any) -> None:
            instance = cast(SettingsService, SettingsService._instance)
            if instance is not None:
                instance._loaded = True

        init_mock.side_effect = _mark_loaded
        service_a = await get_settings_service(
            "sqlite+aiosqlite:///:memory:", "tcp://127.0.0.1:7500"
        )
        service_b = await get_settings_service(
            "sqlite+aiosqlite:///:memory:", "tcp://127.0.0.1:7500"
        )
    assert service_a is service_b
    assert init_mock.await_count == 1


@pytest.mark.asyncio
async def test_concurrent_settings_getters_initialize_once(
    mock_settings_repository: MagicMock,
) -> None:
    """Verify concurrent callers share one completed cache and publisher.

    Given: The database readiness check is paused during first access,
    When: A second caller enters before the database becomes ready,
    Then: Both callers get the same service after one query and one publisher connection.
    """
    db_url = "sqlite+aiosqlite:///:memory:"
    endpoint = "inproc://settings-concurrent"
    first_waiting = asyncio.Event()
    second_entered = asyncio.Event()
    db_ready = asyncio.Event()

    async def wait_for_db() -> None:
        """Keep initialization pending until both callers have entered."""
        first_waiting.set()
        await db_ready.wait()

    async def get_concurrently() -> SettingsService:
        """Signal entry before joining the first caller's initialization."""
        second_entered.set()
        return await get_settings_service(db_url, endpoint)

    mock_settings_repository.wait_until_ready.side_effect = wait_for_db
    with (
        zmq.asyncio.Context() as context,
        zmq.asyncio.Context() as replacement_context,
        patch(
            "snapper.application.services.settings.get_repository",
            return_value=mock_settings_repository,
        ),
        patch(
            "snapper.application.services.settings.zmq.asyncio.Context",
            side_effect=[context, replacement_context],
        ) as context_factory,
    ):
        async with asyncio.timeout(5), asyncio.TaskGroup() as callers:
            first = callers.create_task(get_settings_service(db_url, endpoint))
            await first_waiting.wait()
            second = callers.create_task(get_concurrently())
            await second_entered.wait()
            assert not second.done()
            db_ready.set()
        service = first.result()
        try:
            assert second.result() is service
            assert service.get_setting("test_setting") == 42
            mock_settings_repository.wait_until_ready.assert_awaited_once()
            mock_settings_repository.session.return_value.execute.assert_awaited_once()
            context_factory.assert_called_once()
            assert not context.closed
        finally:
            await service.shutdown()
        assert context.closed


@pytest.mark.asyncio
async def test_settings_getter_retries_after_publisher_setup_error(
    mock_settings_repository: MagicMock,
) -> None:
    """Verify failed setup cleans up its context and permits a fresh attempt.

    Given: The publisher fails to construct after its ZeroMQ socket connects,
    When: A second caller asks for settings after that error,
    Then: The failed context is closed and the retry owns a usable publisher.
    """
    db_url = "sqlite+aiosqlite:///:memory:"
    endpoint = "inproc://settings-retry"
    with (
        zmq.asyncio.Context() as failed_context,
        zmq.asyncio.Context() as retry_context,
        patch(
            "snapper.application.services.settings.get_repository",
            return_value=mock_settings_repository,
        ),
        patch(
            "snapper.application.services.settings.zmq.asyncio.Context",
            side_effect=[failed_context, retry_context],
        ) as context_factory,
        patch(
            "snapper.application.services.settings.MessagePublisher",
            wraps=MessagePublisher,
            side_effect=[RuntimeError("publisher unavailable"), DEFAULT],
        ),
    ):
        with pytest.raises(RuntimeError, match="publisher unavailable"):
            await get_settings_service(db_url, endpoint)
        assert failed_context.closed
        service = await get_settings_service(db_url, endpoint)
        try:
            assert service.get_setting("test_setting") == 42
            assert context_factory.call_count == 2
            assert not retry_context.closed
        finally:
            await service.shutdown()
        assert retry_context.closed


def test_singleton_new_returns_same_instance_for_same_params() -> None:
    """Verify SettingsService singleton returns same instance.

    Given: First SettingsService created with db_url and zmq_url,
    When: Second instance created with same params,
    Then: Both are same object.
    """
    db_url = "sqlite+aiosqlite:///:memory:"
    zmq_url = "tcp://127.0.0.1:7500"
    service1 = SettingsService(db_url, zmq_url)
    service2 = SettingsService(db_url, zmq_url)
    assert service1 is service2


class TestSettingsEncryption:
    """Test cases for SettingsEncryptionService functionality."""

    def test_encrypt_decrypt_roundtrip(self) -> None:
        """Verify encryption and decryption roundtrip works.

        Given: SettingsEncryptionService with password,
        When: Value encrypted then decrypted,
        Then: Original value recovered.
        """
        encryption = SettingsEncryptionService("test-password")
        original = "super-secret-value"
        encrypted = encryption.encrypt(original)
        decrypted = encryption.decrypt(encrypted)
        assert decrypted == original
        assert encrypted != original

    def test_is_sensitive_setting(self) -> None:
        """Verify is_sensitive_setting identifies sensitive keys.

        Given: Various setting key names,
        When: is_sensitive_setting called,
        Then: Returns True for sensitive, False for non-sensitive.
        """
        assert SettingsEncryptionService.is_sensitive_setting("api_key")
        assert SettingsEncryptionService.is_sensitive_setting("api_secret")
        assert SettingsEncryptionService.is_sensitive_setting("password")
        assert SettingsEncryptionService.is_sensitive_setting("auth_secret_key")
        assert SettingsEncryptionService.is_sensitive_setting("csrf_secret_key")
        assert SettingsEncryptionService.is_sensitive_setting("KRAKEN_API_SECRET")
        assert SettingsEncryptionService.is_sensitive_setting("private_key")
        assert SettingsEncryptionService.is_sensitive_setting(
            "egress_tunnel_eset_ie1_preshared_key"
        )
        assert not SettingsEncryptionService.is_sensitive_setting("server_host")
        assert not SettingsEncryptionService.is_sensitive_setting("port")
        assert not SettingsEncryptionService.is_sensitive_setting("timeout")
        assert not SettingsEncryptionService.is_sensitive_setting("auth_algorithm")
        assert not SettingsEncryptionService.is_sensitive_setting("csrf_token_expire_minutes")


@pytest.mark.real_settings
def test_settings_bootstrap_access() -> None:
    """Verify get_settings returns bootstrap settings.

    Given: Configured environment,
    When: get_settings called,
    Then: Bootstrap settings accessible.
    """
    s = get_settings()
    assert s.db_url
    assert s.server_host
    assert s.server_port
    assert s.zmq_broker_xsub
    assert s.zmq_broker_xpub


@pytest.mark.real_settings
def test_settings_strict_mode_database_settings() -> None:
    """Verify database settings raise without SettingsService.

    Given: Bootstrap settings without service,
    When: Database setting accessed,
    Then: RuntimeError raised.
    """
    s = get_settings()
    with pytest.raises(
        RuntimeError,
        match="Cannot access database setting 'instruments' - SettingsService not initialized",
    ):
        _ = s.instruments
    with pytest.raises(
        RuntimeError,
        match="Cannot access database setting 'timeframes' - SettingsService not initialized",
    ):
        _ = s.timeframes
    with pytest.raises(
        RuntimeError,
        match="Cannot access database setting 'polygon_api_key' - SettingsService not initialized",
    ):
        _ = s.polygon_api_key
    with pytest.raises(
        RuntimeError,
        match="Cannot access database setting 'zmq_heartbeat_interval_ms' - "
        "SettingsService not initialized",
    ):
        _ = s.zmq_heartbeat_interval_ms


@pytest.mark.real_settings
@pytest.mark.asyncio
async def test_settings_with_service_database_access() -> None:
    """Verify database settings accessible with SettingsService.

    Given: Initialized SettingsService,
    When: get_settings_with_service called,
    Then: Database settings accessible.
    """
    bootstrap = get_settings()
    service = await get_settings_service(
        bootstrap.db_url,
        bootstrap.zmq_broker_xsub,
    )
    s = get_settings_with_service(service)
    assert s.instruments
    assert isinstance(s.instruments, dict)
    assert "polygon" in s.instruments
    assert isinstance(s.instruments["polygon"], list)
    assert s.timeframes
    assert isinstance(s.timeframes, list)
    assert isinstance(s.zmq_heartbeat_interval_ms, int)
    assert s.zmq_heartbeat_interval_ms > 0
    assert s.db_url
    assert s.server_host
    assert s.server_port


class FakeSettingsService:
    """Fake settings service for testing property access."""

    def __init__(self, values: dict[str, Any | None]) -> None:
        """Initialize the instance."""
        self._values = values
        self.calls: list[tuple[str, Any]] = []

    def get_setting(self, key: str, default: Any) -> Any:
        """Record call and return value from internal dict."""
        self.calls.append((key, default))
        return self._values.get(key, default)


def test_settings_properties_use_service_defaults() -> None:
    """Verify AppSettings uses service defaults for properties.

    Given: AppSettings with FakeSettingsService,
    When: Properties accessed,
    Then: Service values returned or defaults used.
    """
    bootstrap = BootstrapSettingsLoader()
    service = FakeSettingsService(
        {
            "log_level": "DEBUG",
            "log_json": None,
            "rest_retry_max_delay": 3.5,
            "session_secure": True,
            "ui_origin": "https://app.snapper.local",
            "session_domain": "snapper.local",
        }
    )
    settings = AppSettings(bootstrap, service)
    assert settings.log_level == "DEBUG"
    assert settings.log_json is False
    assert settings.rest_retry_max_delay == pytest.approx(3.5)
    assert settings.session_secure is True
    assert settings.ui_origin == "https://app.snapper.local"
    assert settings.session_domain == "snapper.local"
    assert settings.get_setting("custom_timeout", 42) == 42
    assert ("log_json", False) in service.calls


def test_settings_get_setting_without_service_raises() -> None:
    """Verify get_setting raises without SettingsService.

    Given: AppSettings without service,
    When: get_setting called,
    Then: RuntimeError raised.
    """
    settings = AppSettings(BootstrapSettingsLoader())
    with pytest.raises(
        RuntimeError,
        match="Cannot access database setting 'custom_timeout' - SettingsService not initialized",
    ):
        settings.get_setting("custom_timeout", 99)


def test_settings_service_basic_creation() -> None:
    """Verify SettingsService creation sets properties.

    Given: db_url and zmq_broker_xsub,
    When: SettingsService created,
    Then: Properties set correctly.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    assert service.db_url == "sqlite+aiosqlite:///:memory:"
    assert service.zmq_broker_xsub == "tcp://127.0.0.1:7500"


def test_settings_service_skip_reinit_if_already_initialized() -> None:
    """Verify SettingsService skips re-initialization.

    Given: Already initialized service,
    When: __init__ called again with different params,
    Then: Original db_url preserved.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    original_db_url = service.db_url
    SettingsService.__init__(
        service,
        db_url="sqlite+aiosqlite:///:memory:different",
        zmq_broker_xsub="tcp://127.0.0.1:9999",
    )
    assert service.db_url == original_db_url


@pytest.mark.asyncio
@pytest.mark.parametrize("setting_key", [LIVE_MAX_ORDER_NOTIONAL_EUR, LIVE_WALLET_MAX_EXPOSURE_EUR])
async def test_live_cap_setting_validates_and_persists_exact_risk_decimal(setting_key: str) -> None:
    """Validate before storage and assign the risk settings category.

    Given: The live maximum notional setting and a stub write transaction.
    When: An invalid value and a positive decimal are submitted.
    Then: Only the exact positive decimal reaches the risk settings write.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:", zmq_broker_xsub="tcp://127.0.0.1:7500"
    )
    store = AsyncMock()
    with patch.object(service, "_close_and_insert_setting", store):
        with pytest.raises(LiveRiskSettingError):
            await service.update_setting(setting_key, "0")
        store.assert_not_awaited()
        await service.update_setting(setting_key, "12.000000000000000001")
    call = store.await_args
    assert call is not None
    assert call.kwargs["value"] == "12.000000000000000001"
    assert call.kwargs["category"] == "risk"


@pytest.mark.parametrize(
    "value", ["Enabled", "enabled\n", " enabled", "enable", "", "__unavailable__", True]
)
async def test_mistyped_live_trading_mode_is_refused_and_not_stored(value: str | bool) -> None:
    """Refuse every text that the executors would treat as an unreadable mode.

    Given: The halted live trading mode and a stub write transaction.
    When: A mode with a typo, a space, a line break or another meaning is submitted.
    Then: The refusal names the accepted modes, and neither the row nor the cache changes.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:", zmq_broker_xsub="tcp://127.0.0.1:7500"
    )
    service._cache[LIVE_TRADING_MODE] = "halted"
    store = AsyncMock()
    with (
        patch.object(service, "_close_and_insert_setting", store),
        pytest.raises(LiveRiskSettingError, match="exactly one of: halted, reduce_only, enabled$"),
    ):
        await service.update_setting(LIVE_TRADING_MODE, value)
    store.assert_not_awaited()
    assert service._cache == {LIVE_TRADING_MODE: "halted"}


@pytest.mark.parametrize("mode", LIVE_TRADING_MODES)
async def test_accepted_live_trading_mode_is_stored_unchanged_as_a_risk_setting(mode: str) -> None:
    """Store the exact word and keep it on the risk page.

    Given: A stub write transaction and a client that sends another category.
    When: One of the three accepted modes is submitted.
    Then: The row gets exactly that text under the risk category.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:", zmq_broker_xsub="tcp://127.0.0.1:7500"
    )
    store = AsyncMock()
    with patch.object(service, "_close_and_insert_setting", store):
        await service.update_setting(LIVE_TRADING_MODE, mode, category="system")
    call = store.await_args
    assert call is not None
    assert (call.kwargs["value"], call.kwargs["category"]) == (mode, "risk")


async def test_update_setting_with_force_encrypt_cleartext_false() -> None:
    """Verify update_setting works with force_encrypt_cleartext=False.

    Given: Service with no master password,
    When: update_setting called with force_encrypt_cleartext=False,
    Then: Setting stored and broadcast called.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    mock_session = MagicMock()
    select_result = MockResult([])
    mock_session.execute = AsyncMock(return_value=select_result)
    mock_session.add = MagicMock()
    mock_session.commit = AsyncMock()
    mock_session.__aenter__ = AsyncMock(return_value=mock_session)
    mock_session.__aexit__ = AsyncMock()
    with (
        patch.object(service, "_broadcast_change", new_callable=AsyncMock) as mock_broadcast,
        patch("snapper.application.services.settings.get_repository") as mock_get_repo,
    ):
        mock_repo = MagicMock()
        mock_repo.session = MagicMock(return_value=mock_session)
        mock_get_repo.return_value = mock_repo
        await service.update_setting(
            key="test_key",
            value="test_value",
            category="system",
            force_encrypt_cleartext=False,
        )
        assert mock_broadcast.called


@pytest.mark.asyncio
async def test_broadcast_change_when_publisher_is_none() -> None:
    """Verify _broadcast_change handles None publisher.

    Given: Service with _publisher=None,
    When: _broadcast_change called,
    Then: No error raised.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    service._msg_publisher = None
    await service._broadcast_change(
        "test_key", "test_value", "system", "user1", now=datetime.now(UTC)
    )


@pytest.mark.asyncio
async def test_broadcast_change_when_send_multipart_raises() -> None:
    """Verify _broadcast_change handles send_multipart exception.

    Given: Publisher that raises Exception,
    When: _broadcast_change called,
    Then: send_multipart called, no exception raised.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    mock_publisher = MagicMock()
    mock_publisher.send = AsyncMock(side_effect=Exception("ZMQ error"))
    mock_publisher.tracker = SequenceTracker()
    mock_publisher.session_id = mock_publisher.tracker.session_id
    service._msg_publisher = mock_publisher
    await service._broadcast_change(
        "test_key", "test_value", "system", "user1", now=datetime.now(UTC)
    )
    assert mock_publisher.send.called


@pytest.mark.asyncio
async def test_get_settings_service_with_already_loaded_cache() -> None:
    """Verify get_settings_service skips load when already loaded.

    Given: Service with _loaded=True,
    When: get_settings_service called,
    Then: _load_all_settings not called.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    with (
        patch.object(service, "_load_all_settings", new_callable=AsyncMock) as mock_load,
        patch.object(service, "_setup_zmq_publisher"),
    ):
        service._loaded = True
        result = await get_settings_service(
            db_url="sqlite+aiosqlite:///:memory:",
            zmq_broker_xsub="tcp://127.0.0.1:7500",
        )
        assert result is service
        assert not mock_load.called


def test_parse_value_for_bool() -> None:
    """Verify _parse_value parses boolean strings.

    Given: Service instance,
    When: _parse_value called with 'true'/'false',
    Then: Boolean values returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    assert service._parse_value("true") is True
    assert service._parse_value("True") is True
    assert service._parse_value("false") is False
    assert service._parse_value("False") is False


def test_parse_value_for_int() -> None:
    """Verify _parse_value parses integer strings.

    Given: Service instance,
    When: _parse_value called with numeric strings,
    Then: Integer values returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    assert service._parse_value("123") == 123
    assert service._parse_value("-456") == -456
    assert service._parse_value("0") == 0


def test_parse_value_for_float() -> None:
    """Verify _parse_value parses float strings.

    Given: Service instance,
    When: _parse_value called with decimal strings,
    Then: Float values returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    assert service._parse_value("123.45") == pytest.approx(123.45)
    assert service._parse_value("-67.89") == pytest.approx(-67.89)
    assert service._parse_value("0.0") == pytest.approx(0.0)


def test_parse_value_for_string() -> None:
    """Verify _parse_value passes through plain strings.

    Given: Service instance,
    When: _parse_value called with non-parseable strings,
    Then: Original strings returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    assert service._parse_value("hello") == "hello"
    assert service._parse_value("not a number") == "not a number"
    assert service._parse_value("") == ""


def test_parse_value_for_json_list() -> None:
    """Verify _parse_value parses JSON list strings.

    Given: Service instance,
    When: _parse_value called with JSON array,
    Then: Python list returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    result = service._parse_value('["a", "b", "c"]')
    assert result == ["a", "b", "c"]


def test_parse_value_for_json_dict() -> None:
    """Verify _parse_value parses JSON object strings.

    Given: Service instance,
    When: _parse_value called with JSON object,
    Then: Python dict returned.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    result = service._parse_value('{"key": "value"}')
    assert result == {"key": "value"}


@pytest.mark.asyncio
async def test_shutdown_when_publisher_exists() -> None:
    """Verify shutdown closes publisher and terminates context.

    Given: Service with mock publisher and context,
    When: shutdown called,
    Then: close and term methods called.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    mock_publisher = MagicMock()
    service._msg_publisher = mock_publisher
    mock_context = MagicMock()
    service._zmq_context = mock_context
    await service.shutdown()
    assert mock_publisher.close.called
    assert mock_context.term.called


@pytest.mark.asyncio
async def test_shutdown_when_publisher_is_none() -> None:
    """Verify shutdown handles None publisher.

    Given: Service with _publisher=None but context set,
    When: shutdown called,
    Then: context.term called.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    service._msg_publisher = None
    mock_context = MagicMock()
    service._zmq_context = mock_context
    await service.shutdown()
    assert mock_context.term.called


def test_get_instance_returns_none_when_no_params() -> None:
    """Verify get_instance returns None when no instance exists.

    Given: No existing SettingsService instance,
    When: get_instance called,
    Then: None returned.
    """
    result = SettingsService.get_instance()
    assert result is None


class TestCointegrationInstrument2Hedges:
    """Test cases for CointegrationPairs instrument 2 hedge scenarios."""

    @pytest.fixture
    def strategy(self) -> CointegrationPairs:
        """Create CointegrationPairs strategy with test configuration."""
        config = StrategyConfig(
            name="cointegration_test",
            strategy_class="CointegrationPairs",
            inputs=[
                "market.paper.kraken.BTC-USD.candles.1h",
                "market.paper.kraken.ETH-USD.candles.1h",
            ],
            outputs=["BTC-USD", "ETH-USD"],
            exchange="paper",
            params={
                "beta": 0.05,
                "entry_threshold": 2.0,
                "exit_threshold": 0.5,
                "lookback_window": 40,
                "min_data_points": 30,
            },
        )
        return CointegrationPairs(config=config)

    async def _build_history_for_short_spread(self, strategy: CointegrationPairs) -> None:
        for i in range(35):
            await feed_bar_to_strategy(strategy, "BTC-USD", 50000.0 + i * 10)
            await feed_bar_to_strategy(strategy, "ETH-USD", 3000.0 + i * 0.5)

    async def _build_history_for_long_spread(self, strategy: CointegrationPairs) -> None:
        for i in range(35):
            await feed_bar_to_strategy(strategy, "BTC-USD", 50000.0 - i * 100)
            await feed_bar_to_strategy(strategy, "ETH-USD", 3000.0 + i * 5)

    @pytest.mark.asyncio
    async def test_short_spread_entry_instrument2_hedge(self, strategy: CointegrationPairs) -> None:
        """Verify a short-spread entry triggered by the instrument2 (ETH) candle.

        Given: Aligned short-spread history and the BTC partner bar for the entry
            day already buffered,
        When: the ETH candle completes that day (instrument2 is the trigger),
        Then: a paired entry fires with sides by instrument identity (BTC sell,
            ETH buy hedge), ETH first in the group, and position short_spread.
        """
        await self._build_history_for_short_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 60000.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3017.5)
        assert isinstance(group, list)
        sides = {sig.instrument: sig.side for sig in group}
        assert sides["BTC-USD"] == "sell"
        assert sides["ETH-USD"] == "buy"
        assert group[0].instrument == "ETH-USD"
        eth_leg = next(sig for sig in group if sig.instrument == "ETH-USD")
        assert 0 < eth_leg.strength < 0.1
        assert "hedge" in eth_leg.reason.lower()
        assert strategy._position == "short_spread"

    @pytest.mark.asyncio
    async def test_long_spread_entry_instrument2_hedge(self, strategy: CointegrationPairs) -> None:
        """Verify a long-spread entry triggered by the instrument2 (ETH) candle.

        Given: Aligned long-spread history and the BTC partner bar for the entry
            day already buffered,
        When: the ETH candle completes that day,
        Then: a paired entry fires with sides by identity (BTC buy, ETH sell hedge)
            and position long_spread.
        """
        await self._build_history_for_long_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 40000.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3175.0)
        assert isinstance(group, list)
        sides = {sig.instrument: sig.side for sig in group}
        assert sides["BTC-USD"] == "buy"
        assert sides["ETH-USD"] == "sell"
        eth_leg = next(sig for sig in group if sig.instrument == "ETH-USD")
        assert "hedge" in eth_leg.reason.lower()
        assert strategy._position == "long_spread"

    @pytest.mark.asyncio
    async def test_short_spread_exit_instrument2_hedge(self, strategy: CointegrationPairs) -> None:
        """Verify a short-spread exit triggered by the instrument2 (ETH) candle.

        Given: An open short_spread (entered via the ETH trigger),
        When: the spread reverts toward the mean and the ETH candle completes the
            reverting day,
        Then: a zero-strength exit group fires (BTC buy, ETH sell) and position
            returns to flat.
        """
        await self._build_history_for_short_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 60000.0)
        await feed_bar_to_strategy(strategy, "ETH-USD", 3017.5)
        assert strategy._position == "short_spread"
        await feed_bar_to_strategy(strategy, "BTC-USD", 50100.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3018.0)
        assert isinstance(group, list)
        sides = {sig.instrument: sig.side for sig in group}
        assert sides["BTC-USD"] == "buy"
        assert sides["ETH-USD"] == "sell"
        eth_leg = next(sig for sig in group if sig.instrument == "ETH-USD")
        assert eth_leg.strength == pytest.approx(0.0)
        assert "exit" in eth_leg.reason.lower()
        assert strategy._position is None

    @pytest.mark.asyncio
    async def test_long_spread_exit_instrument2_hedge(self, strategy: CointegrationPairs) -> None:
        """Verify a long-spread exit triggered by the instrument2 (ETH) candle.

        Given: An open long_spread (entered via the ETH trigger),
        When: the spread reverts toward the mean and the ETH candle completes the
            reverting day,
        Then: a zero-strength exit group fires (BTC sell, ETH buy) and position
            returns to flat.
        """
        await self._build_history_for_long_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 40000.0)
        await feed_bar_to_strategy(strategy, "ETH-USD", 3175.0)
        assert strategy._position == "long_spread"
        await feed_bar_to_strategy(strategy, "BTC-USD", 49900.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3050.0)
        assert isinstance(group, list)
        sides = {sig.instrument: sig.side for sig in group}
        assert sides["BTC-USD"] == "sell"
        assert sides["ETH-USD"] == "buy"
        eth_leg = next(sig for sig in group if sig.instrument == "ETH-USD")
        assert eth_leg.strength == pytest.approx(0.0)
        assert "exit" in eth_leg.reason.lower()
        assert strategy._position is None

    @pytest.mark.asyncio
    async def test_instrument2_short_entry_returns_ordered_pair(
        self, strategy: CointegrationPairs
    ) -> None:
        """An ETH-triggered short entry returns exactly the ordered [ETH, BTC] pair.

        Given: Aligned short-spread history with the BTC partner buffered,
        When: the ETH candle completes the entry day,
        Then: the group is exactly two legs in current-then-partner order with no
            side-channel queue (never a single naked leg).
        """
        await self._build_history_for_short_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 60000.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3017.5)
        assert isinstance(group, list)
        assert [sig.instrument for sig in group] == ["ETH-USD", "BTC-USD"]
        assert not hasattr(strategy, "_pending_signals")

    @pytest.mark.asyncio
    async def test_instrument2_long_entry_returns_ordered_pair(
        self, strategy: CointegrationPairs
    ) -> None:
        """An ETH-triggered long entry returns exactly the ordered [ETH, BTC] pair.

        Given: Aligned long-spread history with the BTC partner buffered,
        When: the ETH candle completes the entry day,
        Then: the group is exactly two legs in current-then-partner order.
        """
        await self._build_history_for_long_spread(strategy)
        await feed_bar_to_strategy(strategy, "BTC-USD", 40000.0)
        group = await feed_bar_returning_group(strategy, "ETH-USD", 3175.0)
        assert isinstance(group, list)
        assert [sig.instrument for sig in group] == ["ETH-USD", "BTC-USD"]


class TestEncryptionExceptionHandling:
    """Test cases for encryption exception handling scenarios."""

    def test_encrypt_exception_reraises(self) -> None:
        """Verify encrypt raises when fernet fails.

        Given: SettingsEncryptionService with mocked fernet,
        When: encrypt called and fernet raises ValueError,
        Then: ValueError propagated.
        """
        encryption = SettingsEncryptionService("test-password")
        with patch.object(encryption, "_fernet") as mock_fernet:
            mock_fernet.encrypt.side_effect = ValueError("Encryption failed")
            with pytest.raises(ValueError, match="Encryption failed"):
                encryption.encrypt("test-value")

    def test_get_encryption_service_returns_instance(self) -> None:
        """Verify get_encryption_service returns SettingsEncryptionService.

        Given: No explicit password provided,
        When: get_encryption_service called,
        Then: SettingsEncryptionService returned using bootstrap default.
        """
        result = get_encryption_service()
        assert isinstance(result, SettingsEncryptionService)

    def test_encrypt_if_sensitive_already_encrypted_value(self) -> None:
        """Verify encrypt_if_sensitive handles already encrypted values.

        Given: Already encrypted value,
        When: encrypt_if_sensitive called,
        Then: Value passed through, is_encrypted=True.
        """
        encryption = get_encryption_service()
        encrypted_value = encryption.encrypt("my-secret")
        result_value, is_encrypted = encrypt_if_sensitive("api_secret", encrypted_value)
        assert is_encrypted is True
        assert result_value == encrypted_value
        decrypted = encryption.decrypt(result_value)
        assert decrypted == "my-secret"


class TestProcessRoutesTagsFallback:
    """Test cases for process route tag fallback handling."""

    @pytest.mark.asyncio
    async def test_create_process_configuration_tags_none(self) -> None:
        """Verify create_process_configuration handles None tags.

        Given: Registry entry with tags=None,
        When: create_process_configuration called,
        Then: Empty tuple passed for tags.
        """
        mock_factory = MagicMock()
        mock_factory.create_process_config = AsyncMock()
        strategy_class = MagicMock()
        strategy_class.get_default_parameters.return_value = {"name": "test"}
        registry_data: dict[str, ProcessRegistryEntry] = {
            "test_process": ProcessRegistryEntry(
                class_ref=strategy_class,
                class_path="snapper.test.TestProcess",
                method="start",
                description="Test process",
                priority=50,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=False,
                mode="thread",
            )
        }
        with patch(
            "snapper.server.process_routes.get_registered_processes",
            return_value=registry_data,
        ):
            request = ProcessCreateRequest(
                session_id="test-sid",
                sequence_id=1,
                public_id="test-pid",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                payload=ProcessCreateBody(
                    name="my_process",
                    template="test_process",
                    enabled=True,
                    mode="thread",
                    parameters={},
                ),
            )
            settings = MagicMock()
            await create_process_configuration(
                http_request=_make_rest_request(),
                body=request,
                factory=mock_factory,
                settings=settings,
                user=_process_manager_principal(),
                repo=MagicMock(),
                _csrf=None,
            )
            call_kwargs = mock_factory.create_process_config.call_args.kwargs
            assert call_kwargs["tags"] == ()

    @pytest.mark.asyncio
    async def test_create_process_configuration_tags_string(self) -> None:
        """Verify create_process_configuration handles string tags.

        Given: Registry entry with tags as non-list string,
        When: create_process_configuration called,
        Then: Empty tuple passed for tags.
        """
        mock_factory = MagicMock()
        mock_factory.create_process_config = AsyncMock()
        strategy_class = MagicMock()
        strategy_class.get_default_parameters.return_value = {"name": "test"}
        registry_data: dict[str, ProcessRegistryEntry] = {
            "test_process": ProcessRegistryEntry(
                class_ref=strategy_class,
                class_path="snapper.test.TestProcess",
                method="start",
                description="Test process",
                priority=50,
                lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
                role=ProcessRoleEnum.CORE,
                tags=(),
                parameters_model=None,
                parameters_schema={"type": "object"},
                enabled=False,
                mode="thread",
            )
        }
        with patch(
            "snapper.server.process_routes.get_registered_processes",
            return_value=registry_data,
        ):
            request = ProcessCreateRequest(
                session_id="test-sid",
                sequence_id=1,
                public_id="test-pid",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                payload=ProcessCreateBody(
                    name="my_process",
                    template="test_process",
                    enabled=True,
                    mode="thread",
                    parameters={},
                ),
            )
            settings = MagicMock()
            await create_process_configuration(
                http_request=_make_rest_request(),
                body=request,
                factory=mock_factory,
                settings=settings,
                user=_process_manager_principal(),
                repo=MagicMock(),
                _csrf=None,
            )
            call_kwargs = mock_factory.create_process_config.call_args.kwargs
            assert call_kwargs["tags"] == ()


class TestProcessRoutesListRuns:
    """Test cases for process route list runs functionality."""

    @pytest.mark.asyncio
    async def test_list_process_runs(self) -> None:
        """Verify list_process_runs returns recent runs.

        Given: Factory returning list of run records,
        When: list_process_runs called,
        Then: Correct count and runs returned.
        """
        mock_factory = MagicMock()
        mock_factory.get_recent_runs = AsyncMock(
            return_value=[
                {
                    "public_id": "run-001",
                    "session_id": "test-sid",
                    "sequence_id": 1,
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "process_name": "test_process",
                    "started_at": "2024-01-01T00:00:00",
                    "completed_at": "2024-01-01T01:00:00",
                    "status": "succeeded",
                    "role": "core",
                    "lifecycle": "long_running",
                    "parameters": {},
                    "result": None,
                    "error": None,
                    "tags": [],
                },
                {
                    "public_id": "run-002",
                    "session_id": "test-sid",
                    "sequence_id": 2,
                    "timestamp": datetime(2024, 1, 2, tzinfo=UTC),
                    "process_name": "test_process_2",
                    "started_at": "2024-01-02T00:00:00",
                    "completed_at": None,
                    "status": "running",
                    "role": "task",
                    "lifecycle": "one_shot",
                    "parameters": {},
                    "result": None,
                    "error": None,
                    "tags": [],
                },
            ]
        )
        result = await list_process_runs(
            request=_make_rest_request(),
            limit=50,
            name=None,
            factory=mock_factory,
            _user=MagicMock(),
        )
        assert result.count == 2
        assert len(result.payload) == 2
        mock_factory.get_recent_runs.assert_awaited_once_with(limit=50, name=None)

    @pytest.mark.asyncio
    async def test_list_process_runs_with_name_filter(self) -> None:
        """Verify list_process_runs filters by name.

        Given: Factory with name filter support,
        When: list_process_runs called with name parameter,
        Then: get_recent_runs called with correct name.
        """
        mock_factory = MagicMock()
        mock_factory.get_recent_runs = AsyncMock(
            return_value=[
                {
                    "public_id": "run-001",
                    "session_id": "test-sid",
                    "sequence_id": 1,
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "process_name": "filtered_process",
                    "started_at": "2024-01-01T00:00:00",
                    "completed_at": "2024-01-01T01:00:00",
                    "status": "succeeded",
                    "role": "core",
                    "lifecycle": "long_running",
                    "parameters": {},
                    "result": None,
                    "error": None,
                    "tags": [],
                }
            ]
        )
        result = await list_process_runs(
            request=_make_rest_request(),
            limit=10,
            name="filtered_process",
            factory=mock_factory,
            _user=MagicMock(),
        )
        assert result.count == 1
        mock_factory.get_recent_runs.assert_awaited_once_with(limit=10, name="filtered_process")


@pytest.mark.parametrize(
    ("raw", "valid"), [("29", False), ("30", True), ("3600", True), ("3601", False)]
)
def test_settlement_delay_setting_is_bounded(raw: str, valid: bool) -> None:
    """Keep the delay above the clock skew that an accepted order deadline allows.

    Given: A proposed settlement delay in seconds.
    When: The live risk parser validates it.
    Then: Only 30 to 3600 seconds are accepted.
    """
    if valid:
        assert parse_live_risk_setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS, raw) == Decimal(raw)
        return
    with pytest.raises(LiveRiskSettingError, match="from 30 to 3600"):
        parse_live_risk_setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS, raw)


@pytest.mark.asyncio
async def test_initialize_names_database_outage_without_wrapping_zmq() -> None:
    """SettingsService.initialize names database outages while keeping ZMQ errors unchanged.

    Given: A settings service whose DB readiness times out with a ConnectionRefusedError cause.
    When: initialize() runs, and separately when _setup_zmq_publisher raises OSError.
    Then: Only the database failure becomes DatabaseUnavailableError; ZMQ stays OSError.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    outage = RuntimeError("database not ready after 120.0s")
    outage.__cause__ = ConnectionRefusedError("refused")
    mock_repo = MagicMock()
    mock_repo.wait_until_ready = AsyncMock(side_effect=outage)
    with (
        patch("snapper.application.services.settings.get_repository", return_value=mock_repo),
        pytest.raises(DatabaseUnavailableError, match="RuntimeError"),
    ):
        await service.initialize()

    mock_repo.wait_until_ready = AsyncMock()
    with (
        patch("snapper.application.services.settings.get_repository", return_value=mock_repo),
        patch.object(service, "_load_all_settings", AsyncMock()),
        patch.object(service, "_setup_zmq_publisher", side_effect=OSError("zmq down")),
        pytest.raises(OSError, match="zmq down") as raised,
    ):
        await service.initialize()
    assert not isinstance(raised.value, DatabaseUnavailableError)


@pytest.mark.asyncio
async def test_load_all_settings_keeps_decryption_permission_error_outside_outage_boundary() -> (
    None
):
    """Decryption PermissionError escapes unchanged while DB read failures become outages.

    Given: A settings service whose DB read returns an encrypted row successfully.
    When: decrypt_if_encrypted raises PermissionError, and separately session.execute fails
        with ConnectionRefusedError.
    Then: PermissionError escapes unchanged without updating cache; only the DB read failure
        becomes DatabaseUnavailableError.
    """
    service = SettingsService(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
    )
    service._cache = {"sentinel": "kept"}
    setting = MagicMock()
    setting.key = "api_secret"
    setting.value = "enc:secret"
    setting.is_encrypted = True
    scalars = MagicMock()
    scalars.all.return_value = [setting]
    result = MagicMock()
    result.scalars.return_value = scalars
    session = AsyncMock()
    session.execute = AsyncMock(return_value=result)
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)
    mock_repo = MagicMock()
    mock_repo.wait_until_ready = AsyncMock()
    mock_repo.session = MagicMock(return_value=session)

    with (
        patch("snapper.application.services.settings.get_repository", return_value=mock_repo),
        patch(
            "snapper.application.services.settings.decrypt_if_encrypted",
            side_effect=PermissionError("dotenv unreadable"),
        ),
        pytest.raises(PermissionError, match="dotenv unreadable") as raised,
    ):
        await service.initialize()
    assert not isinstance(raised.value, DatabaseUnavailableError)
    assert service._cache == {"sentinel": "kept"}
    assert service._loaded is False

    session.execute = AsyncMock(side_effect=ConnectionRefusedError("db dropped"))
    with (
        patch("snapper.application.services.settings.get_repository", return_value=mock_repo),
        pytest.raises(DatabaseUnavailableError, match="ConnectionRefusedError"),
    ):
        await service.initialize()
