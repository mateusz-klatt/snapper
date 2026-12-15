"""Tests for strategies-engine liveness, DB outage recovery, and ZMQ stall recovery (#574)."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
import yaml
import zmq

from snapper.application.process_manager import launcher as launcher_module
from snapper.application.process_manager.launcher import ProcessLauncherService
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.cli import app as app_module
from snapper.config.env_contract import KNOWN_ENV_KEYS
from snapper.config.settings import AppSettings
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.core.types import ProcessRoleEnum
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_HEARTBEAT_IVL_MS
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_HEARTBEAT_TIMEOUT_MS
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_HEARTBEAT_TTL_MS
from snapper.messaging.infrastructure.validated_socket import apply_subscriber_keepalive
from snapper.strategies.base import BaseStrategy
from snapper.strategies.liveness import DEFAULT_LIVENESS_FILE
from snapper.strategies.liveness import DEFAULT_LIVENESS_MAX_AGE_SECONDS
from snapper.strategies.liveness import DEFAULT_STALL_TIMEOUT_SECONDS
from snapper.strategies.liveness import ENV_VARS as STRATEGIES_LIVENESS_ENV_VARS
from snapper.strategies.liveness import LIVENESS_FILE_ENV_VAR
from snapper.strategies.liveness import LIVENESS_MAX_AGE_ENV_VAR
from snapper.strategies.liveness import MIN_LIVENESS_MAX_AGE_SECONDS
from snapper.strategies.liveness import MIN_STALL_TIMEOUT_SECONDS
from snapper.strategies.liveness import STALL_TIMEOUT_ENV_VAR
from snapper.strategies.liveness import StrategiesLivenessSnapshot
from snapper.strategies.liveness import evaluate_liveness_file
from snapper.strategies.liveness import liveness_file_from_env
from snapper.strategies.liveness import liveness_max_age_from_env
from snapper.strategies.liveness import remove_liveness_file
from snapper.strategies.liveness import resolve_liveness_file
from snapper.strategies.liveness import resolve_liveness_max_age
from snapper.strategies.liveness import resolve_stall_timeout
from snapper.strategies.liveness import run_healthcheck
from snapper.strategies.liveness import stall_timeout_from_env
from snapper.strategies.liveness import write_liveness_snapshot
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal

_REPO_ROOT = Path(__file__).resolve().parents[2]


class _NoOpStrategy(BaseStrategy):
    """Minimal concrete strategy for subscriber keepalive and reconnect tests."""

    async def on_tick(self, instrument: str, tick: dict[str, object]) -> list[StrategySignal]:
        """Ignore ticks."""
        del instrument, tick
        return []

    async def on_candle(self, instrument: str, candle: dict[str, object]) -> list[StrategySignal]:
        """Ignore candles."""
        del instrument, candle
        return []

    async def on_trade(self, instrument: str, trade: dict[str, object]) -> list[StrategySignal]:
        """Ignore trades."""
        del instrument, trade
        return []

    def reset(self) -> None:
        """Reset no-op state."""


def _make_strategy(monkeypatch: pytest.MonkeyPatch, name: str) -> _NoOpStrategy:
    """Build a minimal strategy without requiring a seeded symbol catalog DB."""
    monkeypatch.setattr(StrategyConfig, "_validate_output_instruments", lambda self: None)
    monkeypatch.setattr(
        "snapper.messaging.infrastructure.validated_socket.validate_subscription_pattern",
        lambda pattern: (True, ""),
    )
    config = StrategyConfig(
        name=name,
        strategy_class="test.NoOp",
        inputs=["market.kraken.BTC-USD.candles.1h"],
        outputs=["BTC-USD"],
    )
    return _NoOpStrategy(config)


def test_liveness_env_vars_are_registered_in_env_contract() -> None:
    """Register every strategies liveness env var in the shared .env allowlist.

    Given: The exported ENV_VARS set of snapper.strategies.liveness,
    When: Compared against KNOWN_ENV_KEYS in env_contract,
    Then: Every liveness and stall-timeout variable is present.
    """
    assert (
        frozenset({LIVENESS_FILE_ENV_VAR, LIVENESS_MAX_AGE_ENV_VAR, STALL_TIMEOUT_ENV_VAR})
        == STRATEGIES_LIVENESS_ENV_VARS
    )
    assert STRATEGIES_LIVENESS_ENV_VARS.issubset(KNOWN_ENV_KEYS)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(None, DEFAULT_STALL_TIMEOUT_SECONDS, id="unset"),
        pytest.param("", DEFAULT_STALL_TIMEOUT_SECONDS, id="empty"),
        pytest.param("invalid", DEFAULT_STALL_TIMEOUT_SECONDS, id="unparseable"),
        pytest.param("nan", DEFAULT_STALL_TIMEOUT_SECONDS, id="nan"),
        pytest.param("inf", DEFAULT_STALL_TIMEOUT_SECONDS, id="inf"),
        pytest.param("-5", DEFAULT_STALL_TIMEOUT_SECONDS, id="negative"),
        pytest.param("0", 0.0, id="disabled-zero"),
        pytest.param("0.0", 0.0, id="disabled-float-zero"),
        pytest.param("10", MIN_STALL_TIMEOUT_SECONDS, id="floored"),
        pytest.param("420", 420.0, id="above-floor"),
    ],
)
def test_resolve_stall_timeout(raw: str | None, expected: float) -> None:
    """Parse STRATEGY_STALL_TIMEOUT_SECONDS safely across valid and invalid inputs.

    Given: A raw environment variable value,
    When: resolve_stall_timeout parses it,
    Then: Zero disables detection, low positives clamp to the floor, and bad values default.
    """
    assert resolve_stall_timeout(raw) == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(None, DEFAULT_LIVENESS_MAX_AGE_SECONDS, id="unset"),
        pytest.param("not-a-number", DEFAULT_LIVENESS_MAX_AGE_SECONDS, id="unparseable"),
        pytest.param("nan", DEFAULT_LIVENESS_MAX_AGE_SECONDS, id="nan"),
        pytest.param("0", DEFAULT_LIVENESS_MAX_AGE_SECONDS, id="zero"),
        pytest.param("-10", DEFAULT_LIVENESS_MAX_AGE_SECONDS, id="negative"),
        pytest.param("5", MIN_LIVENESS_MAX_AGE_SECONDS, id="floored"),
        pytest.param("90", 90.0, id="above-floor"),
    ],
)
def test_resolve_liveness_max_age(raw: str | None, expected: float) -> None:
    """Parse STRATEGIES_LIVENESS_MAX_AGE_SECONDS with floor and safe fallback.

    Given: A raw max-age environment variable value,
    When: resolve_liveness_max_age parses it,
    Then: Non-positive or invalid values default and low positives clamp to the floor.
    """
    assert resolve_liveness_max_age(raw) == expected


def test_env_readers_and_resolve_liveness_file(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Read liveness file, max age, and stall timeout from environment variables.

    Given: Explicit values set on the process environment,
    When: The environment helper functions are called,
    Then: Each helper returns its parsed value and defaults cleanly when blank.
    """
    custom_path = tmp_path / "custom-liveness.json"
    assert resolve_liveness_file(None) == Path(DEFAULT_LIVENESS_FILE)
    assert resolve_liveness_file("   ") == Path(DEFAULT_LIVENESS_FILE)
    assert resolve_liveness_file(f" {custom_path} ") == custom_path

    monkeypatch.setenv(LIVENESS_FILE_ENV_VAR, str(custom_path))
    monkeypatch.setenv(LIVENESS_MAX_AGE_ENV_VAR, "75")
    monkeypatch.setenv(STALL_TIMEOUT_ENV_VAR, "180")
    assert liveness_file_from_env() == custom_path
    assert liveness_max_age_from_env() == 75.0
    assert stall_timeout_from_env() == 180.0


def test_write_evaluate_and_remove_liveness_snapshot(tmp_path: Path) -> None:
    """Write, validate, degrade, recover, and clean up the liveness snapshot file.

    Given: A liveness file path inside a temporary directory,
    When: Healthy, transient-failure, persistent-failure, and stale snapshots are evaluated,
    Then: Brief transient failures remain healthy, prolonged failures or stalls report
        unhealthy, and remove_liveness_file cleans up without failing if already absent.
    """
    liveness_path = tmp_path / "liveness.json"
    healthy = StrategiesLivenessSnapshot(
        updated_at=1000.0,
        last_summary_ok_at=1000.0,
        summary_ok=True,
        summary_consecutive_failures=0,
        running_strategies=1,
    )
    assert write_liveness_snapshot(liveness_path, healthy) is True
    assert evaluate_liveness_file(liveness_path, max_age_seconds=60.0, now=1010.0)[0] is True

    brief_outage = StrategiesLivenessSnapshot(
        updated_at=1015.0,
        last_summary_ok_at=1000.0,
        summary_ok=False,
        summary_consecutive_failures=2,
        running_strategies=1,
    )
    assert write_liveness_snapshot(liveness_path, brief_outage) is True
    assert evaluate_liveness_file(liveness_path, max_age_seconds=60.0, now=1020.0)[0] is True

    long_outage = StrategiesLivenessSnapshot(
        updated_at=1070.0,
        last_summary_ok_at=1000.0,
        summary_ok=False,
        summary_consecutive_failures=14,
        running_strategies=1,
    )
    assert write_liveness_snapshot(liveness_path, long_outage) is True
    ok_long, reason_long = evaluate_liveness_file(liveness_path, max_age_seconds=60.0, now=1075.0)
    assert ok_long is False
    assert "summary" in reason_long

    never_ok = StrategiesLivenessSnapshot(
        updated_at=1070.0,
        last_summary_ok_at=None,
        summary_ok=False,
        summary_consecutive_failures=3,
        running_strategies=0,
    )
    assert write_liveness_snapshot(liveness_path, never_ok) is True
    ok_never, reason_never = evaluate_liveness_file(liveness_path, max_age_seconds=60.0, now=1075.0)
    assert ok_never is False
    assert "summary" in reason_never

    assert write_liveness_snapshot(liveness_path, healthy) is True
    ok_stale, reason_stale = evaluate_liveness_file(liveness_path, max_age_seconds=60.0, now=1075.0)
    assert ok_stale is False
    assert "stale" in reason_stale

    remove_liveness_file(liveness_path)
    assert not liveness_path.exists()
    remove_liveness_file(liveness_path)


def test_evaluate_liveness_file_rejects_missing_and_malformed_files(tmp_path: Path) -> None:
    """Fail closed when the liveness file is missing, unreadable, or corrupt.

    Given: Missing, non-JSON, non-dict, and wrong-typed liveness files,
    When: evaluate_liveness_file inspects each path,
    Then: Every invalid input evaluates unhealthy with a diagnostic reason.
    """
    missing = tmp_path / "missing.json"
    assert evaluate_liveness_file(missing, max_age_seconds=60.0, now=100.0)[0] is False

    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("{bad json", encoding="utf-8")
    assert evaluate_liveness_file(corrupt, max_age_seconds=60.0, now=100.0)[0] is False

    non_dict = tmp_path / "list.json"
    non_dict.write_text("[]", encoding="utf-8")
    assert evaluate_liveness_file(non_dict, max_age_seconds=60.0, now=100.0)[0] is False

    bad_fields = tmp_path / "bad-fields.json"
    bad_fields.write_text(
        json.dumps({"updated_at": "not-a-float", "summary_ok": True}),
        encoding="utf-8",
    )
    assert evaluate_liveness_file(bad_fields, max_age_seconds=60.0, now=100.0)[0] is False

    bad_last_ok = tmp_path / "bad-last-ok.json"
    bad_last_ok.write_text(
        json.dumps(
            {
                "updated_at": 100.0,
                "last_summary_ok_at": "bad",
                "summary_ok": False,
            }
        ),
        encoding="utf-8",
    )
    assert evaluate_liveness_file(bad_last_ok, max_age_seconds=60.0, now=105.0)[0] is False


def test_write_and_remove_liveness_snapshot_handle_os_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Handle filesystem errors cleanly without crashing the summary loop or teardown.

    Given: A non-existent parent directory for writing and an OSError on unlink,
    When: write_liveness_snapshot and remove_liveness_file run,
    Then: Write returns False cleanly and remove suppresses the OSError.
    """
    missing_dir_path = tmp_path / "no-such-dir" / "liveness.json"
    snapshot = StrategiesLivenessSnapshot(
        updated_at=100.0,
        last_summary_ok_at=100.0,
        summary_ok=True,
        summary_consecutive_failures=0,
        running_strategies=0,
    )
    assert write_liveness_snapshot(missing_dir_path, snapshot) is False

    existing = tmp_path / "stuck.json"
    existing.write_text("{}", encoding="utf-8")

    def _fail_unlink(self: Path, missing_ok: bool = False) -> None:
        del self, missing_ok
        raise OSError("permission denied")

    monkeypatch.setattr(Path, "unlink", _fail_unlink)
    remove_liveness_file(existing)


def test_run_healthcheck_returns_zero_when_fresh_and_one_when_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Return exit code 0 for a fresh snapshot and 1 when missing or unhealthy.

    Given: STRATEGIES_LIVENESS_FILE pointed at a temporary path,
    When: run_healthcheck executes before and after writing a fresh snapshot,
    Then: It returns 1 while missing and 0 once a fresh healthy snapshot is present.
    """
    liveness_path = tmp_path / "hc.json"
    monkeypatch.setenv(LIVENESS_FILE_ENV_VAR, str(liveness_path))
    monkeypatch.setenv(LIVENESS_MAX_AGE_ENV_VAR, "60")
    assert run_healthcheck(now=200.0) == 1

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=195.0,
            last_summary_ok_at=195.0,
            summary_ok=True,
            summary_consecutive_failures=0,
            running_strategies=1,
        ),
    )
    assert run_healthcheck(now=200.0) == 0


def test_compose_enables_strategies_liveness_healthcheck() -> None:
    """Verify docker-compose.yml runs the liveness healthcheck on snapper-strategies.

    Given: The repository docker-compose.yml file,
    When: The snapper-strategies service healthcheck is inspected,
    Then: Healthcheck is enabled (not disabled) and invokes run_healthcheck.
    """
    compose = yaml.safe_load((_REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    healthcheck = compose["services"]["snapper-strategies"]["healthcheck"]
    assert healthcheck.get("disable") is not True
    test_cmd = " ".join(healthcheck["test"])
    assert "snapper.strategies.liveness" in test_cmd
    assert "run_healthcheck" in test_cmd


@pytest.mark.asyncio
async def test_engine_summary_loop_bounds_hang_and_recovers_after_db_outage(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Bound hanging summary ticks, write liveness, and recover after transient DB errors.

    Given: A launcher whose emit_summary_snapshot hangs on tick 1, reports last_summary_ok=False
        on tick 2, raises on tick 3, and succeeds on tick 4,
    When: _engine_summary_loop executes four ticks with a short timeout and liveness path,
    Then: Each failure is bounded without hanging the loop, the liveness file reflects the
        recovery on tick 4, and the loop cancels cleanly.
    """
    liveness_path = tmp_path / "summary-liveness.json"
    attempt = 0

    class FakeLauncher:
        def __init__(self) -> None:
            self.last_summary_ok: bool | None = None
            self.started_processes: dict[str, object] = {"strategy_demo": object()}

        async def emit_summary_snapshot(self) -> None:
            nonlocal attempt
            attempt += 1
            if attempt == 1:
                await asyncio.sleep(1.0)
            if attempt == 2:
                self.last_summary_ok = False
                return
            if attempt == 3:
                raise ConnectionError("Connect call failed 172.17.0.1:5432")
            self.last_summary_ok = True

    sleep_calls = 0
    captured_payload: dict[str, object] | None = None

    async def _fast_sleep(delay: float) -> None:
        nonlocal sleep_calls, captured_payload
        if delay >= 0.5 and attempt == 1 and sleep_calls == 0:
            await asyncio.Event().wait()
        sleep_calls += 1
        if sleep_calls >= 4:
            captured_payload = json.loads(liveness_path.read_text(encoding="utf-8"))
            raise asyncio.CancelledError

    monkeypatch.setattr(app_module, "_SUMMARY_SNAPSHOT_TIMEOUT_SECONDS", 0.02)
    monkeypatch.setattr(app_module, "_SUMMARY_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(app_module.asyncio, "sleep", _fast_sleep)

    launcher = FakeLauncher()
    with pytest.raises(asyncio.CancelledError):
        await app_module._engine_summary_loop(
            cast(ProcessLauncherService, launcher),
            liveness_path=liveness_path,
        )

    assert attempt == 4
    assert captured_payload is not None
    assert captured_payload["summary_ok"] is True
    assert captured_payload["summary_consecutive_failures"] == 0
    assert captured_payload["running_strategies"] == 1
    assert captured_payload["last_summary_ok_at"] is not None
    assert not liveness_path.exists()


@pytest.mark.asyncio
async def test_reconcile_loop_bounds_hang_and_recovers_after_db_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Handle config-fetch timeouts and DB errors cleanly across reconcile passes.

    Given: A launcher whose reconcile_desired_state raises TimeoutError on pass 1,
        raises ConnectionError on pass 2, and succeeds on pass 3,
    When: _reconcile_loop executes three passes,
    Then: Both transient failures are logged without stopping the loop and pass 3 recovers.
    """
    attempt = 0

    class FakeLauncher:
        async def reconcile_desired_state(self) -> None:
            nonlocal attempt
            attempt += 1
            if attempt == 1:
                raise TimeoutError
            if attempt == 2:
                raise ConnectionError("PG restarting")

    passes = 0

    async def _fast_sleep(delay: float) -> None:
        nonlocal passes
        del delay
        passes += 1
        if passes >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(app_module, "_RECONCILE_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(app_module.asyncio, "sleep", _fast_sleep)

    with pytest.raises(asyncio.CancelledError):
        await app_module._reconcile_loop(cast(ProcessLauncherService, FakeLauncher()))

    assert attempt == 3


@pytest.mark.asyncio
async def test_launcher_emit_summary_snapshot_tracks_last_summary_ok(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Track summary broadcast health on ProcessLauncherService across outage and recovery.

    Given: A ProcessLauncherService with a wired publisher whose DB read fails then succeeds,
    When: emit_summary_snapshot runs during the outage and after recovery,
    Then: last_summary_ok flips to False on failure and back to True on recovery.
    """
    settings = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        process_autostart_profile=None,
        coordinator_instance_id=2,
        coordinator_label="strategies",
    )
    launcher = ProcessLauncherService(cast(AppSettings, settings))
    assert launcher.last_summary_ok is None

    tracker = SimpleNamespace(session_id="s1", next_sequence=lambda topic: 1)
    publisher = SimpleNamespace(tracker=tracker, send=AsyncMock())
    launcher.set_msg_publisher(cast(MessagePublisher, publisher))

    monkeypatch.setattr(
        launcher,
        "build_process_summary_items",
        AsyncMock(side_effect=ConnectionError("Connect call failed")),
    )
    await launcher.emit_summary_snapshot()
    assert launcher.last_summary_ok is False

    monkeypatch.setattr(launcher, "build_process_summary_items", AsyncMock(return_value=[]))
    await launcher.emit_summary_snapshot()
    assert launcher.last_summary_ok is True


def test_apply_subscriber_keepalive_sets_heartbeat_and_tcp_keepalive() -> None:
    """Configure ZMTP heartbeats and TCP keepalive on ZMQ subscriber sockets.

    Given: A mock ZMQ socket,
    When: apply_subscriber_keepalive is called,
    Then: HEARTBEAT_IVL, HEARTBEAT_TIMEOUT, HEARTBEAT_TTL, and TCP_KEEPALIVE are set.
    """
    sock = MagicMock()
    apply_subscriber_keepalive(sock)
    sock.setsockopt.assert_any_call(zmq.HEARTBEAT_IVL, SUBSCRIBER_HEARTBEAT_IVL_MS)
    sock.setsockopt.assert_any_call(zmq.HEARTBEAT_TIMEOUT, SUBSCRIBER_HEARTBEAT_TIMEOUT_MS)
    sock.setsockopt.assert_any_call(zmq.HEARTBEAT_TTL, SUBSCRIBER_HEARTBEAT_TTL_MS)
    sock.setsockopt.assert_any_call(zmq.TCP_KEEPALIVE, 1)


@pytest.mark.asyncio
async def test_strategy_listen_loop_reconnects_subscriber_on_stall_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reconnect the ZMQ subscriber in place after silent stall without crashing strategy.

    Given: A market-subscribed strategy with a short stall timeout whose first subscriber
        socket blocks silently and whose replacement socket delivers a frame,
    When: _listen_loop runs,
    Then: The stale subscriber is closed and replaced, the frame on the fresh socket is
        handled, and the strategy stays running until explicitly stopped.
    """
    strategy = _make_strategy(monkeypatch, "stall_test")
    strategy._running = True

    first_sub = MagicMock()
    first_sub.close = MagicMock()
    second_sub = MagicMock()
    second_sub.close = MagicMock()

    async def _hang_forever() -> tuple[str, bytes]:
        await asyncio.Event().wait()
        return ("", b"")

    delivered = asyncio.Event()

    async def _deliver_once() -> tuple[str, bytes]:
        delivered.set()
        strategy._running = False
        return ("system.symbol_aliases", b"{}")

    first_sub.recv_multipart = AsyncMock(side_effect=_hang_forever)
    second_sub.recv_multipart = AsyncMock(side_effect=_deliver_once)
    strategy.subscriber = first_sub

    reconnect_calls = 0

    async def _fake_reconnect() -> None:
        nonlocal reconnect_calls
        reconnect_calls += 1
        strategy.subscriber = second_sub

    monkeypatch.setattr(
        "snapper.strategies.base.stall_timeout_from_env",
        lambda: 0.02,
    )
    monkeypatch.setattr(strategy, "_reconnect_subscriber_socket", _fake_reconnect)
    monkeypatch.setattr(strategy, "_handle_bus_frame", AsyncMock())

    await strategy._listen_loop()

    assert reconnect_calls == 1
    assert delivered.is_set()
    assert strategy.subscriber is second_sub


@pytest.mark.asyncio
async def test_strategy_reconnect_subscriber_socket_rebuilds_and_resubscribes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close stale subscriber socket and open a fresh kept-alive subscribed socket.

    Given: A strategy with an active zmq_context and stale subscriber socket,
    When: _reconnect_subscriber_socket runs,
    Then: The old subscriber is closed, a new SUB socket gets HWM and keepalive options,
        connects to the broker, and re-subscribes to market and system topics.
    """
    strategy = _make_strategy(monkeypatch, "reconnect_test")
    old_sub = MagicMock()
    old_sub.close = MagicMock()
    new_raw_sock = MagicMock()
    fake_ctx = MagicMock()
    fake_ctx.socket = MagicMock(return_value=new_raw_sock)

    strategy.zmq_context = fake_ctx
    strategy.subscriber = old_sub

    await strategy._reconnect_subscriber_socket()

    old_sub.close.assert_called_once()
    fake_ctx.socket.assert_called_once_with(zmq.SUB)
    new_raw_sock.setsockopt.assert_any_call(zmq.HEARTBEAT_IVL, SUBSCRIBER_HEARTBEAT_IVL_MS)
    new_raw_sock.setsockopt.assert_any_call(zmq.TCP_KEEPALIVE, 1)
    new_raw_sock.setsockopt_string.assert_any_call(
        zmq.SUBSCRIBE, "market.kraken.BTC-USD.candles.1h"
    )
    new_raw_sock.setsockopt_string.assert_any_call(zmq.SUBSCRIBE, "system.heartbeats.feed.kraken")
    assert strategy.subscriber is not None
    assert strategy.subscriber is not old_sub


@pytest.mark.asyncio
async def test_strategy_listen_loop_exits_without_reconnecting_when_stopped_during_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exit listen loop cleanly if _running turns False during a stall timeout.

    Given: A market-subscribed strategy whose _running flag is cleared before timeout fires,
    When: recv_multipart times out inside _listen_loop,
    Then: _reconnect_subscriber_socket is not called and _listen_loop returns cleanly.
    """
    strategy = _make_strategy(monkeypatch, "stop_on_timeout")
    strategy._running = True

    sub = MagicMock()

    async def _slow_recv() -> tuple[str, bytes]:
        strategy._running = False
        await asyncio.Event().wait()
        return ("", b"")

    sub.recv_multipart = AsyncMock(side_effect=_slow_recv)
    strategy.subscriber = sub
    reconnect_mock = AsyncMock()
    monkeypatch.setattr("snapper.strategies.base.stall_timeout_from_env", lambda: 0.02)
    monkeypatch.setattr(strategy, "_reconnect_subscriber_socket", reconnect_mock)

    await strategy._listen_loop()

    reconnect_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_engine_summary_loop_without_liveness_path_and_immediate_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Support calling _engine_summary_loop without liveness_path on healthy ticks.

    Given: A healthy launcher and liveness_path omitted,
    When: _engine_summary_loop runs one tick,
    Then: emit_summary_snapshot runs once and the loop sleeps cleanly until cancelled.
    """
    calls = 0

    class HealthyLauncher:
        last_summary_ok: bool | None = True

        async def emit_summary_snapshot(self) -> None:
            nonlocal calls
            calls += 1

    async def _cancel_sleep(delay: float) -> None:
        del delay
        raise asyncio.CancelledError

    monkeypatch.setattr(app_module, "_SUMMARY_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(app_module.asyncio, "sleep", _cancel_sleep)

    with pytest.raises(asyncio.CancelledError):
        await app_module._engine_summary_loop(cast(ProcessLauncherService, HealthyLauncher()))
    assert calls == 1


@pytest.mark.asyncio
async def test_reconcile_loop_immediate_success_without_prior_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep reconcile loop quiet on normal healthy passes with zero prior failures.

    Given: A launcher whose reconcile_desired_state succeeds on the first pass,
    When: _reconcile_loop runs one pass,
    Then: reconcile_desired_state is awaited once and the loop sleeps until cancelled.
    """
    calls = 0

    class HealthyLauncher:
        async def reconcile_desired_state(self) -> None:
            nonlocal calls
            calls += 1

    async def _cancel_sleep(delay: float) -> None:
        del delay
        raise asyncio.CancelledError

    monkeypatch.setattr(app_module, "_RECONCILE_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(app_module.asyncio, "sleep", _cancel_sleep)

    with pytest.raises(asyncio.CancelledError):
        await app_module._reconcile_loop(cast(ProcessLauncherService, HealthyLauncher()))
    assert calls == 1


@pytest.mark.asyncio
async def test_strategy_listen_loop_uses_plain_recv_when_stall_timeout_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip stall timer when STRATEGY_STALL_TIMEOUT_SECONDS is zero.

    Given: A market-subscribed strategy with stall timeout disabled (0.0),
    When: _listen_loop receives one frame,
    Then: It calls recv_multipart directly and handles the frame without reconnecting.
    """
    strategy = _make_strategy(monkeypatch, "disabled_stall")
    strategy._running = True

    async def _deliver() -> tuple[str, bytes]:
        strategy._running = False
        return ("system.symbol_aliases", b"{}")

    sub = MagicMock()
    sub.recv_multipart = AsyncMock(side_effect=_deliver)
    strategy.subscriber = sub
    handle_mock = AsyncMock()
    monkeypatch.setattr("snapper.strategies.base.stall_timeout_from_env", lambda: 0.0)
    monkeypatch.setattr(strategy, "_handle_bus_frame", handle_mock)

    await strategy._listen_loop()

    handle_mock.assert_awaited_once_with("system.symbol_aliases", "{}")


@pytest.mark.asyncio
async def test_strategy_reconnect_subscriber_socket_when_subscriber_was_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Open a fresh subscriber socket even when self.subscriber is currently None.

    Given: A strategy with an active zmq_context and subscriber=None,
    When: _reconnect_subscriber_socket runs,
    Then: It opens and subscribes a fresh ValidatedSubscriber without error.
    """
    strategy = _make_strategy(monkeypatch, "reconnect_none")
    new_raw_sock = MagicMock()
    fake_ctx = MagicMock()
    fake_ctx.socket = MagicMock(return_value=new_raw_sock)
    strategy.zmq_context = fake_ctx
    strategy.subscriber = None

    await strategy._reconnect_subscriber_socket()

    assert strategy.subscriber is not None
    fake_ctx.socket.assert_called_once_with(zmq.SUB)


@pytest.mark.asyncio
async def test_missing_summary_publisher_marks_tick_and_liveness_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Report unhealthy when no summary publisher is attached to ProcessLauncherService.

    Given: A real ProcessLauncherService with no message publisher attached,
    When: _run_summary_tick and _engine_summary_loop run one tick,
    Then: last_summary_ok flips to False, the tick returns False, and evaluate_liveness_file
        reports unhealthy rather than passing silently with zero emissions.
    """
    settings = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        process_autostart_profile=ProcessAutostartProfileEnum.STRATEGY,
        coordinator_instance_id=2,
        coordinator_label="strategies",
    )
    launcher = ProcessLauncherService(cast(AppSettings, settings))

    ok = await app_module._run_summary_tick(launcher)
    assert ok is False
    assert launcher.last_summary_ok is False

    liveness_path = tmp_path / "no-pub.json"
    healthy_during_loop: bool | None = None

    async def _capture_and_cancel(delay: float) -> None:
        nonlocal healthy_during_loop
        del delay
        healthy_during_loop, _ = evaluate_liveness_file(liveness_path, max_age_seconds=60.0)
        raise asyncio.CancelledError

    monkeypatch.setattr(app_module, "_SUMMARY_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(app_module.asyncio, "sleep", _capture_and_cancel)

    with pytest.raises(asyncio.CancelledError):
        await app_module._engine_summary_loop(launcher, liveness_path=liveness_path)

    assert healthy_during_loop is False


@pytest.mark.asyncio
async def test_run_strategies_engine_reports_unhealthy_when_audit_publisher_init_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Report unhealthy end-to-end when strategies-engine audit publisher startup fails.

    Given: _run_strategies_engine where build_audit_publisher raises during startup,
    When: The engine starts its summary loop and emits its first liveness snapshot,
    Then: The snapshot records summary_ok=False with last_summary_ok_at=None and fails
        evaluate_liveness_file.
    """
    liveness_path = tmp_path / "engine-no-pub.json"
    monkeypatch.setenv(LIVENESS_FILE_ENV_VAR, str(liveness_path))

    fake_settings = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        zmq_broker_xpub="",
        process_autostart_profile=ProcessAutostartProfileEnum.ALL,
        coordinator_instance_id=2,
        coordinator_label="strategies",
    )
    fake_settings_service = SimpleNamespace(shutdown=AsyncMock())
    fake_ai_service = SimpleNamespace(
        set_msg_publisher=MagicMock(),
        start_bus_listener=AsyncMock(),
        stop_bus_listener=AsyncMock(),
    )

    monkeypatch.setattr(app_module, "get_settings", lambda: fake_settings)
    monkeypatch.setattr(
        app_module, "get_settings_service", AsyncMock(return_value=fake_settings_service)
    )
    monkeypatch.setattr(app_module, "get_settings_with_service", lambda _svc: fake_settings)
    monkeypatch.setattr(app_module, "discover_processes", lambda: None)
    monkeypatch.setattr(
        app_module,
        "build_audit_publisher",
        MagicMock(side_effect=OSError("broker unreachable")),
    )
    monkeypatch.setattr(app_module, "get_ai_review_service", lambda: fake_ai_service)
    monkeypatch.setattr(
        ProcessLauncherService, "sync_registry_to_database", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(ProcessLauncherService, "start_all_processes", AsyncMock(return_value=None))
    monkeypatch.setattr(ProcessLauncherService, "stop_all_processes", AsyncMock(return_value=None))
    monkeypatch.setattr(app_module, "_SUMMARY_INTERVAL_SECONDS", 0.01)

    observed_health: bool | None = None
    observed_payload: dict[str, object] | None = None

    async def _wait_for_snapshot() -> None:
        nonlocal observed_health, observed_payload
        for _ in range(100):
            if liveness_path.exists():
                observed_payload = json.loads(liveness_path.read_text(encoding="utf-8"))
                observed_health, _ = evaluate_liveness_file(liveness_path, max_age_seconds=60.0)
                return
            await asyncio.sleep(0.01)

    monkeypatch.setattr(app_module, "_await_shutdown_signal", _wait_for_snapshot)

    await app_module._run_strategies_engine()

    assert observed_payload is not None
    assert observed_payload["summary_ok"] is False
    assert observed_payload["last_summary_ok_at"] is None
    assert observed_health is False


@pytest.mark.asyncio
async def test_reconcile_pass_preserves_failure_budget_and_reaches_later_strategies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserve per-config failure budget and prevent starvation of later strategies.

    Given: Two enabled strategy configs where config fetch is slow and the first strategy
        wedges beyond _RECONCILE_ONE_TIMEOUT_S,
    When: _run_reconcile_pass runs,
    Then: The first strategy hits its inner timeout and records a failure against its budget,
        and the second strategy is still reconciled in the same pass.
    """
    settings = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        process_autostart_profile=ProcessAutostartProfileEnum.STRATEGY,
        coordinator_instance_id=2,
        coordinator_label="strategies",
    )
    launcher = ProcessLauncherService(cast(AppSettings, settings))
    wedged = ProcessConfigModel(
        name="strategy_wedged",
        enabled=True,
        mode="thread",
        class_path="snapper.strategies.demo.Demo",
        method="run",
        parameters={},
        role=ProcessRoleEnum.STRATEGY,
    )
    healthy = ProcessConfigModel(
        name="strategy_healthy",
        enabled=True,
        mode="thread",
        class_path="snapper.strategies.demo.Demo",
        method="run",
        parameters={},
        role=ProcessRoleEnum.STRATEGY,
    )

    async def _slow_fetch() -> list[ProcessConfigModel]:
        await asyncio.sleep(0.025)
        return [wedged, healthy]

    reconciled: list[str] = []

    async def _reconcile_one(config: ProcessConfigModel) -> None:
        if config.name == "strategy_wedged":
            await asyncio.Event().wait()
        reconciled.append(config.name)

    monkeypatch.setattr(launcher, "get_process_configs", _slow_fetch)
    monkeypatch.setattr(launcher, "_reconcile_one", _reconcile_one)
    monkeypatch.setattr(launcher_module, "_RECONCILE_CONFIG_FETCH_TIMEOUT_S", 0.06)
    monkeypatch.setattr(launcher_module, "_RECONCILE_ONE_TIMEOUT_S", 0.04)

    ok = await app_module._run_reconcile_pass(launcher)

    assert ok is True
    assert launcher._reconcile_start_failures.get("strategy_wedged") == 1
    assert reconciled == ["strategy_healthy"]


@pytest.mark.asyncio
async def test_reconcile_desired_state_bounds_wedged_config_fetch_and_releases_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound a hanging desired-state DB read and release _reconcile_lock for recovery.

    Given: A ProcessLauncherService whose get_process_configs hangs on pass 1 and
        returns cleanly on pass 2,
    When: _run_reconcile_pass runs twice with a short _RECONCILE_CONFIG_FETCH_TIMEOUT_S,
    Then: Pass 1 returns False after timing out and releases _reconcile_lock, and pass 2
        succeeds cleanly.
    """
    settings = SimpleNamespace(
        db_url="sqlite+aiosqlite:///:memory:",
        zmq_broker_xsub="tcp://127.0.0.1:7500",
        process_autostart_profile=ProcessAutostartProfileEnum.STRATEGY,
        coordinator_instance_id=2,
        coordinator_label="strategies",
    )
    launcher = ProcessLauncherService(cast(AppSettings, settings))
    calls = 0

    async def _flaky_fetch() -> list[ProcessConfigModel]:
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.Event().wait()
        return []

    monkeypatch.setattr(launcher, "get_process_configs", _flaky_fetch)
    monkeypatch.setattr(launcher_module, "_RECONCILE_CONFIG_FETCH_TIMEOUT_S", 0.02)

    assert await app_module._run_reconcile_pass(launcher) is False
    assert launcher._reconcile_lock.locked() is False
    assert await app_module._run_reconcile_pass(launcher) is True
    assert calls == 2
