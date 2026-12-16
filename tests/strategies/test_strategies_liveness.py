"""Tests for strategies-engine liveness, DB outage recovery, and ZMQ keepalive/stall handling."""

import asyncio
import json
import os
import subprocess
import sys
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
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_TCP_KEEPALIVE_CNT
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_TCP_KEEPALIVE_IDLE_S
from snapper.messaging.infrastructure.validated_socket import SUBSCRIBER_TCP_KEEPALIVE_INTVL_S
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

_REPO_ROOT = Path(__file__).resolve().parents[2]


class _NoOpStrategy(BaseStrategy):
    """Minimal concrete strategy for subscriber keepalive and reconnect tests."""

    async def reset(self) -> None:
        """Reset no-op state."""
        return None


def _make_strategy(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    *,
    inputs: list[str] | None = None,
) -> _NoOpStrategy:
    """Build a minimal BaseStrategy without touching the database symbol cache."""
    monkeypatch.setattr(StrategyConfig, "_validate_output_instruments", lambda self: self)
    monkeypatch.setattr(
        "snapper.messaging.infrastructure.validated_socket.validate_subscription_pattern",
        lambda pattern: (True, ""),
    )
    resolved_inputs = inputs or ["market.kraken.BTC-USD.candles.1h"]
    is_paper = any(StrategyConfig._is_paper_or_replay(inp) for inp in resolved_inputs)
    config = StrategyConfig(
        name=name,
        strategy_class="noop",
        inputs=resolved_inputs,
        outputs=["BTC-USD"],
        exchange="paper" if is_paper else "kraken",
        max_order_base_qty=None if is_paper else 0.01,
    )
    return _NoOpStrategy(config)


def test_liveness_env_vars_registered_in_env_contract() -> None:
    """Register every strategies-liveness environment variable in KNOWN_ENV_KEYS.

    Given: The liveness module's ENV_VARS allowlist,
    When: Compared against snapper.config.env_contract.KNOWN_ENV_KEYS,
    Then: All three variables are registered so the env contract test stays green.
    """
    assert {
        LIVENESS_FILE_ENV_VAR,
        LIVENESS_MAX_AGE_ENV_VAR,
        STALL_TIMEOUT_ENV_VAR,
    } == STRATEGIES_LIVENESS_ENV_VARS
    assert STRATEGIES_LIVENESS_ENV_VARS <= KNOWN_ENV_KEYS
    assert DEFAULT_LIVENESS_FILE == "/run/snapper/strategies-liveness.json"
    assert MIN_LIVENESS_MAX_AGE_SECONDS == 30.0


def test_resolve_liveness_file_and_env_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resolve custom liveness file paths and fall back cleanly when unset or blank.

    Given: None, blank, whitespace-padded, and explicit path inputs,
    When: resolve_liveness_file and liveness_file_from_env run,
    Then: Unset/blank values return DEFAULT_LIVENESS_FILE and non-empty values are stripped.
    """
    assert resolve_liveness_file(None) == Path(DEFAULT_LIVENESS_FILE)
    assert resolve_liveness_file("   ") == Path(DEFAULT_LIVENESS_FILE)
    assert resolve_liveness_file("  /var/run/custom.json  ") == Path("/var/run/custom.json")

    monkeypatch.delenv(LIVENESS_FILE_ENV_VAR, raising=False)
    assert liveness_file_from_env() == Path(DEFAULT_LIVENESS_FILE)

    monkeypatch.setenv(LIVENESS_FILE_ENV_VAR, "/var/run/engine-hc.json")
    assert liveness_file_from_env() == Path("/var/run/engine-hc.json")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("bad", DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("0", DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("-10", DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("nan", DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("inf", DEFAULT_LIVENESS_MAX_AGE_SECONDS),
        ("5", MIN_LIVENESS_MAX_AGE_SECONDS),
        ("20", MIN_LIVENESS_MAX_AGE_SECONDS),
        ("90", 90.0),
    ],
)
def test_resolve_liveness_max_age_enforces_30s_floor_and_defaults(
    raw: str | None,
    expected: float,
) -> None:
    """Parse STRATEGIES_LIVENESS_MAX_AGE_SECONDS with a 30s floor and safe default.

    Given: Valid, below-floor, non-positive, non-finite, and malformed env values,
    When: resolve_liveness_max_age parses the value,
    Then: Invalid values fall back to 60s and small positive values clamp to 30s.
    """
    assert resolve_liveness_max_age(raw) == expected


def test_liveness_max_age_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read STRATEGIES_LIVENESS_MAX_AGE_SECONDS from the process environment.

    Given: Process environment with unset and valid values,
    When: liveness_max_age_from_env is called,
    Then: It returns the default when unset and the parsed value when set.
    """
    monkeypatch.delenv(LIVENESS_MAX_AGE_ENV_VAR, raising=False)
    assert liveness_max_age_from_env() == DEFAULT_LIVENESS_MAX_AGE_SECONDS

    monkeypatch.setenv(LIVENESS_MAX_AGE_ENV_VAR, "120")
    assert liveness_max_age_from_env() == 120.0


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, DEFAULT_STALL_TIMEOUT_SECONDS),
        ("not-a-number", DEFAULT_STALL_TIMEOUT_SECONDS),
        ("-5", DEFAULT_STALL_TIMEOUT_SECONDS),
        ("nan", DEFAULT_STALL_TIMEOUT_SECONDS),
        ("inf", DEFAULT_STALL_TIMEOUT_SECONDS),
        ("0", 0.0),
        ("0.0", 0.0),
        ("-0.0", 0.0),
        ("1e-10", MIN_STALL_TIMEOUT_SECONDS),
        ("1e-9", MIN_STALL_TIMEOUT_SECONDS),
        ("1e-8", MIN_STALL_TIMEOUT_SECONDS),
        ("10", MIN_STALL_TIMEOUT_SECONDS),
        ("59", MIN_STALL_TIMEOUT_SECONDS),
        ("60", MIN_STALL_TIMEOUT_SECONDS),
        ("300", 300.0),
        ("600", 600.0),
    ],
)
def test_resolve_stall_timeout_enforces_disable_floor_and_defaults(
    raw: str | None,
    expected: float,
) -> None:
    """Parse STRATEGY_STALL_TIMEOUT_SECONDS with disable, 60s floor, and safe default.

    Given: Zero, below-floor, negative, non-finite, malformed, and valid values,
    When: resolve_stall_timeout parses the value,
    Then: Zero disables (0.0), small positive values clamp to 60s, and invalid values default.
    """
    assert resolve_stall_timeout(raw) == expected


def test_stall_timeout_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read STRATEGY_STALL_TIMEOUT_SECONDS from the process environment.

    Given: Unset and explicitly zero values in the environment,
    When: stall_timeout_from_env is called,
    Then: It returns 300s when unset and 0.0 when disabled.
    """
    monkeypatch.delenv(STALL_TIMEOUT_ENV_VAR, raising=False)
    assert stall_timeout_from_env() == DEFAULT_STALL_TIMEOUT_SECONDS

    monkeypatch.setenv(STALL_TIMEOUT_ENV_VAR, "0")
    assert stall_timeout_from_env() == 0.0


def test_evaluate_liveness_file_healthy_and_transient_pg_outage_after_startup(
    tmp_path: Path,
) -> None:
    """Keep container healthy during healthy ticks and transient external PG outages.

    Given: A fresh healthy snapshot and a subsequent snapshot during an external PG outage
        after healthy startup (publisher attached, loop ticking, live strategies active),
    When: evaluate_liveness_file inspects each snapshot,
    Then: Both evaluate healthy because the engine loop, publisher, and strategies are alive.
    """
    liveness_path = tmp_path / "liveness.json"
    assert write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1000.0,
            last_summary_ok_at=1000.0,
            summary_ok=True,
            publisher_attached=True,
            summary_consecutive_failures=0,
            running_strategies=2,
            max_live_strategy_silence_seconds=12.0,
        ),
    )
    healthy, reason = evaluate_liveness_file(
        liveness_path,
        max_age_seconds=60.0,
        stall_timeout_seconds=300.0,
        now=1010.0,
    )
    assert healthy is True
    assert reason == "ok"

    assert write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1200.0,
            last_summary_ok_at=1000.0,
            summary_ok=False,
            publisher_attached=True,
            summary_consecutive_failures=40,
            running_strategies=2,
            max_live_strategy_silence_seconds=5.0,
        ),
    )
    healthy_pg, reason_pg = evaluate_liveness_file(
        liveness_path,
        max_age_seconds=60.0,
        stall_timeout_seconds=300.0,
        now=1205.0,
    )
    assert healthy_pg is True
    assert reason_pg == "ok"


def test_evaluate_liveness_file_fails_on_stale_missing_publisher_never_ok_and_stalled_strategy(
    tmp_path: Path,
) -> None:
    """Fail unhealthy on missing/stale file, missing publisher, never-ok summary, or stuck strategy.

    Given: Liveness files representing missing file, frozen event loop, missing publisher,
        summary that never succeeded, and a live-market strategy silent beyond stall_timeout,
    When: evaluate_liveness_file evaluates each case,
    Then: Every failure mode returns False with a specific diagnostic reason.
    """
    liveness_path = tmp_path / "liveness.json"
    healthy_missing, reason_missing = evaluate_liveness_file(
        liveness_path, max_age_seconds=60.0, now=1000.0
    )
    assert healthy_missing is False
    assert "unreadable" in reason_missing

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1000.0,
            last_summary_ok_at=1000.0,
            summary_ok=True,
            publisher_attached=True,
            summary_consecutive_failures=0,
            running_strategies=1,
        ),
    )
    healthy_stale, reason_stale = evaluate_liveness_file(
        liveness_path, max_age_seconds=60.0, now=1061.0
    )
    assert healthy_stale is False
    assert "stale" in reason_stale

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1000.0,
            last_summary_ok_at=1000.0,
            summary_ok=True,
            publisher_attached=False,
            summary_consecutive_failures=0,
            running_strategies=1,
        ),
    )
    healthy_no_pub, reason_no_pub = evaluate_liveness_file(
        liveness_path, max_age_seconds=60.0, now=1005.0
    )
    assert healthy_no_pub is False
    assert "publisher unavailable" in reason_no_pub

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1000.0,
            last_summary_ok_at=None,
            summary_ok=False,
            publisher_attached=True,
            summary_consecutive_failures=3,
            running_strategies=1,
        ),
    )
    healthy_never_ok, reason_never_ok = evaluate_liveness_file(
        liveness_path, max_age_seconds=60.0, now=1005.0
    )
    assert healthy_never_ok is False
    assert "never succeeded" in reason_never_ok

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=1000.0,
            last_summary_ok_at=1000.0,
            summary_ok=True,
            publisher_attached=True,
            summary_consecutive_failures=0,
            running_strategies=1,
            max_live_strategy_silence_seconds=360.0,
        ),
    )
    healthy_stalled, reason_stalled = evaluate_liveness_file(
        liveness_path,
        max_age_seconds=60.0,
        stall_timeout_seconds=300.0,
        now=1005.0,
    )
    assert healthy_stalled is False
    assert "live market strategy silent" in reason_stalled

    healthy_disabled, _ = evaluate_liveness_file(
        liveness_path,
        max_age_seconds=60.0,
        stall_timeout_seconds=0.0,
        now=1005.0,
    )
    assert healthy_disabled is True


def test_evaluate_liveness_file_rejects_malformed_json_and_field_types(tmp_path: Path) -> None:
    """Reject corrupt JSON, non-object JSON, and invalid field types in liveness snapshots.

    Given: Liveness files containing broken JSON, a JSON list, non-numeric updated_at,
        non-boolean publisher_attached, invalid last_summary_ok_at, and invalid silence field,
    When: evaluate_liveness_file reads each file,
    Then: Every malformed snapshot evaluates unhealthy.
    """
    cases = [
        ("corrupt.json", "{not-json"),
        ("list.json", "[]"),
        (
            "bad-updated.json",
            json.dumps({"updated_at": True, "summary_ok": True, "publisher_attached": True}),
        ),
        (
            "bad-pub.json",
            json.dumps({"updated_at": 100.0, "summary_ok": True, "publisher_attached": "yes"}),
        ),
        (
            "bad-last-ok.json",
            json.dumps(
                {
                    "updated_at": 100.0,
                    "last_summary_ok_at": "bad",
                    "summary_ok": True,
                    "publisher_attached": True,
                }
            ),
        ),
        (
            "bad-silence.json",
            json.dumps(
                {
                    "updated_at": 100.0,
                    "last_summary_ok_at": 100.0,
                    "summary_ok": True,
                    "publisher_attached": True,
                    "max_live_strategy_silence_seconds": "bad",
                }
            ),
        ),
    ]
    for filename, raw in cases:
        candidate = tmp_path / filename
        candidate.write_text(raw, encoding="utf-8")
        healthy, reason = evaluate_liveness_file(candidate, max_age_seconds=60.0, now=105.0)
        assert healthy is False
        assert "malformed" in reason


def test_write_and_remove_liveness_snapshot_handle_os_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Handle filesystem errors cleanly with optional warning suppression and fail-soft cleanup.

    Given: A non-existent parent directory for writing (with log_error True and False) and
        an OSError on unlink,
    When: write_liveness_snapshot and remove_liveness_file run,
    Then: Writes return False cleanly and remove suppresses the OSError.
    """
    missing_dir_path = tmp_path / "no-such-dir" / "liveness.json"
    snapshot = StrategiesLivenessSnapshot(
        updated_at=100.0,
        last_summary_ok_at=100.0,
        summary_ok=True,
        publisher_attached=True,
        summary_consecutive_failures=0,
        running_strategies=0,
    )
    assert write_liveness_snapshot(missing_dir_path, snapshot, log_error=True) is False
    assert write_liveness_snapshot(missing_dir_path, snapshot, log_error=False) is False

    existing = tmp_path / "stuck.json"
    existing.write_text("{}", encoding="utf-8")

    def _fail_unlink(self: Path, missing_ok: bool = False) -> None:
        del self, missing_ok
        raise OSError("permission denied")

    monkeypatch.setattr(Path, "unlink", _fail_unlink)
    remove_liveness_file(existing)


def test_run_healthcheck_returns_zero_when_fresh_and_prints_reason_when_unhealthy(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Return exit code 0 when healthy and 1 with stderr reason when unhealthy.

    Given: STRATEGIES_LIVENESS_FILE pointed at a temporary path,
    When: run_healthcheck executes before and after writing a fresh healthy snapshot,
    Then: It returns 1 and writes the failure reason to stderr when missing, then returns 0
        with clean stderr once healthy.
    """
    liveness_path = tmp_path / "hc.json"
    monkeypatch.setenv(LIVENESS_FILE_ENV_VAR, str(liveness_path))
    monkeypatch.setenv(LIVENESS_MAX_AGE_ENV_VAR, "60")
    monkeypatch.setenv(STALL_TIMEOUT_ENV_VAR, "300")

    assert run_healthcheck(now=200.0) == 1
    captured_err = capsys.readouterr().err
    assert "unreadable" in captured_err

    write_liveness_snapshot(
        liveness_path,
        StrategiesLivenessSnapshot(
            updated_at=195.0,
            last_summary_ok_at=195.0,
            summary_ok=True,
            publisher_attached=True,
            summary_consecutive_failures=0,
            running_strategies=1,
            max_live_strategy_silence_seconds=4.0,
        ),
    )
    assert run_healthcheck(now=200.0) == 0
    assert capsys.readouterr().err == ""


def test_compose_uses_180s_start_period_start_interval_and_private_tmpfs() -> None:
    """Verify docker-compose.yml configures 180s start_period, 5s start_interval, and /run/snapper tmpfs.

    Given: The repository docker-compose.yml file,
    When: The snapper-strategies service healthcheck and tmpfs mounts are inspected,
    Then: Healthcheck invokes run_healthcheck with 180s start_period and 5s start_interval,
        and mounts a private uid=888 /run/snapper tmpfs.
    """
    compose = yaml.safe_load((_REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    service = compose["services"]["snapper-strategies"]
    healthcheck = service["healthcheck"]
    assert healthcheck.get("disable") is not True
    assert healthcheck["start_period"] == "180s"
    assert healthcheck["start_interval"] == "5s"
    test_cmd = " ".join(healthcheck["test"])
    assert "snapper.strategies.liveness" in test_cmd
    assert "run_healthcheck" in test_cmd
    tmpfs_entries = service.get("tmpfs", [])
    assert any(
        entry.startswith("/run/snapper:") and "uid=888" in entry and "mode=0700" in entry
        for entry in tmpfs_entries
    )


def test_max_live_strategy_silence_filters_paper_and_non_market_strategies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Measure the oldest silence across live-market strategies only.

    Given: A launcher with non-mapping started_processes, then one with a non-strategy object,
        a paper strategy, a non-market strategy, and two live-market strategies with different
        last_data_timestamp values,
    When: _max_live_strategy_silence computes the maximum silence,
    Then: Paper, non-market, and non-strategy entries are ignored and the oldest live strategy's
        silence is returned.
    """
    bad_launcher = SimpleNamespace(started_processes=["not-a-mapping"])
    assert (
        app_module._max_live_strategy_silence(cast(ProcessLauncherService, bad_launcher), 1000.0)
        is None
    )

    paper_strat = _make_strategy(
        monkeypatch, "paper_s", inputs=["market.paper.kraken.BTC-USD.candles.1h"]
    )
    paper_strat.last_data_timestamp = 10.0
    signal_strat = _make_strategy(
        monkeypatch, "signal_s", inputs=["signals.kraken.BTC-USD.upstream"]
    )
    signal_strat.last_data_timestamp = 20.0

    no_live_launcher = SimpleNamespace(
        started_processes={"other": object(), "paper": paper_strat, "signal": signal_strat}
    )
    assert (
        app_module._max_live_strategy_silence(
            cast(ProcessLauncherService, no_live_launcher), 1000.0
        )
        is None
    )

    live_fresh = _make_strategy(monkeypatch, "live_fresh")
    live_fresh.last_data_timestamp = 980.0
    live_older = _make_strategy(monkeypatch, "live_older")
    live_older.last_data_timestamp = 900.0
    live_newest = _make_strategy(monkeypatch, "live_newest")
    live_newest.last_data_timestamp = 995.0

    live_launcher = SimpleNamespace(
        started_processes={
            "fresh": live_fresh,
            "older": live_older,
            "newest": live_newest,
        }
    )
    silence = app_module._max_live_strategy_silence(
        cast(ProcessLauncherService, live_launcher), 1000.0
    )
    assert silence == pytest.approx(100.0)


@pytest.mark.asyncio
async def test_run_summary_tick_rejects_launcher_without_last_summary_ok() -> None:
    """Require explicit last_summary_ok=True rather than defaulting missing attributes healthy.

    Given: A minimal launcher stub whose emit_summary_snapshot succeeds without setting
        last_summary_ok,
    When: _run_summary_tick runs,
    Then: It returns False instead of silently assuming summary emission succeeded.
    """

    class BareLauncher:
        async def emit_summary_snapshot(self) -> None:
            return None

    assert await app_module._run_summary_tick(cast(ProcessLauncherService, BareLauncher())) is False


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
        recovery on tick 4, and the liveness file is removed on clean cancellation.
    """
    liveness_path = tmp_path / "summary-liveness.json"
    attempt = 0

    class FakeLauncher:
        def __init__(self) -> None:
            self.last_summary_ok: bool | None = None
            self.has_msg_publisher: bool = True
            self.started_processes: dict[str, object] = {"strategy_demo": object()}

        async def emit_summary_snapshot(self) -> None:
            nonlocal attempt
            attempt += 1
            if attempt == 1:
                await asyncio.Event().wait()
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
        del delay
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
    assert captured_payload["publisher_attached"] is True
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
async def test_launcher_emit_summary_snapshot_tracks_last_summary_ok_and_has_publisher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Track publisher presence and summary broadcast health on ProcessLauncherService.

    Given: A ProcessLauncherService without a publisher, then wired with a publisher whose
        DB read fails and recovers,
    When: emit_summary_snapshot runs across all three states,
    Then: has_msg_publisher reflects attachment and last_summary_ok tracks broadcast health.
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
    assert launcher.has_msg_publisher is False

    tracker = SimpleNamespace(session_id="s1", next_sequence=lambda topic: 1)
    publisher = SimpleNamespace(tracker=tracker, send=AsyncMock())
    launcher.set_msg_publisher(cast(MessagePublisher, publisher))
    assert launcher.has_msg_publisher is True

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


def test_apply_subscriber_keepalive_sets_bounded_tcp_keepalive_without_zmtp_heartbeats() -> None:
    """Configure bounded OS TCP keepalive and keep ZMTP heartbeats disabled on real SUB sockets.

    Given: A real pyzmq SUB socket,
    When: apply_subscriber_keepalive is called,
    Then: TCP_KEEPALIVE/IDLE/INTVL/CNT are set and HEARTBEAT_IVL stays 0 (disabled) so
        libzmq 4.3.5 cannot hit the _input_stopped assertion under RCVHWM backpressure.
    """
    ctx = zmq.Context()
    sub = ctx.socket(zmq.SUB)
    try:
        apply_subscriber_keepalive(sub)
        assert sub.getsockopt(zmq.TCP_KEEPALIVE) == 1
        assert sub.getsockopt(zmq.TCP_KEEPALIVE_IDLE) == SUBSCRIBER_TCP_KEEPALIVE_IDLE_S
        assert sub.getsockopt(zmq.TCP_KEEPALIVE_INTVL) == SUBSCRIBER_TCP_KEEPALIVE_INTVL_S
        assert sub.getsockopt(zmq.TCP_KEEPALIVE_CNT) == SUBSCRIBER_TCP_KEEPALIVE_CNT
        assert sub.getsockopt(zmq.HEARTBEAT_IVL) == 0
    finally:
        sub.close(linger=0)
        ctx.term()


def test_subscriber_keepalive_survives_real_socket_hwm_stall_and_drain() -> None:
    """Verify a real SUB socket using apply_subscriber_keepalive survives HWM stall and drain.

    Given: A child process flooding a loopback PUB socket into a SUB socket tuned with
        RCVHWM=100 and apply_subscriber_keepalive while the subscriber stalls then drains,
    When: The child process executes the stall-and-drain workload,
    Then: It exits 0 (no libzmq SIGABRT) and drains buffered frames cleanly.
    """
    script = (
        "import asyncio, time, zmq, zmq.asyncio\n"
        "from snapper.messaging.infrastructure.validated_socket import apply_subscriber_keepalive\n"
        "async def main() -> None:\n"
        "    ctx = zmq.asyncio.Context()\n"
        "    pub = ctx.socket(zmq.PUB)\n"
        "    pub.setsockopt(zmq.SNDHWM, 1000)\n"
        "    port = pub.bind_to_random_port('tcp://127.0.0.1')\n"
        "    sub = ctx.socket(zmq.SUB)\n"
        "    sub.setsockopt(zmq.RCVHWM, 100)\n"
        "    sub.setsockopt(zmq.RCVBUF, 4096)\n"
        "    apply_subscriber_keepalive(sub)\n"
        "    sub.setsockopt(zmq.SUBSCRIBE, b'')\n"
        "    sub.connect(f'tcp://127.0.0.1:{port}')\n"
        "    await asyncio.sleep(0.15)\n"
        "    seq = 0\n"
        "    deadline = time.monotonic() + 0.6\n"
        "    while time.monotonic() < deadline:\n"
        "        try:\n"
        "            pub.send(seq.to_bytes(8, 'big') + b'x' * 1024, zmq.NOBLOCK)\n"
        "            seq += 1\n"
        "        except zmq.Again:\n"
        "            pass\n"
        "        time.sleep(0.0005)\n"
        "    got = 0\n"
        "    while True:\n"
        "        try:\n"
        "            await asyncio.wait_for(sub.recv(), timeout=0.25)\n"
        "            got += 1\n"
        "        except TimeoutError:\n"
        "            break\n"
        "    sub.close(linger=0)\n"
        "    pub.close(linger=0)\n"
        "    ctx.term()\n"
        "    assert got > 0, f'expected drained frames, got {got}'\n"
        "asyncio.run(main())\n"
    )
    env = dict(os.environ)
    src_path = str(_REPO_ROOT / "src")
    existing_pypath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{src_path}{os.pathsep}{existing_pypath}" if existing_pypath else src_path
    completed = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert completed.returncode == 0, f"stderr={completed.stderr!r}"


@pytest.mark.asyncio
async def test_strategy_listen_loop_reconnects_empty_subscriber_on_stall_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reconnect an empty live-market ZMQ subscriber in place after silent stall.

    Given: A live market-subscribed strategy with a short stall timeout whose first subscriber
        socket blocks silently with has_pending()=False and whose replacement delivers a frame,
    When: _listen_loop runs,
    Then: The stale subscriber is replaced, the frame on the fresh socket is handled, and the
        strategy stays running until explicitly stopped.
    """
    strategy = _make_strategy(monkeypatch, "stall_test")
    strategy._running = True

    first_sub = MagicMock()
    first_sub.close = MagicMock()
    first_sub.has_pending = MagicMock(return_value=False)
    second_sub = MagicMock()
    second_sub.close = MagicMock()
    second_sub.has_pending = MagicMock(return_value=False)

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

    monkeypatch.setattr("snapper.strategies.base.stall_timeout_from_env", lambda: 0.02)
    monkeypatch.setattr(strategy, "_reconnect_subscriber_socket", _fake_reconnect)
    monkeypatch.setattr(strategy, "_handle_bus_frame", AsyncMock())

    await strategy._listen_loop()

    assert reconnect_calls == 1
    assert delivered.is_set()
    assert strategy.subscriber is second_sub


@pytest.mark.asyncio
async def test_strategy_listen_loop_skips_reconnect_when_pending_frames_exist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Drain queued frames instead of dropping them when a stall timeout races with arrival.

    Given: A live market-subscribed strategy whose first recv_multipart times out while
        subscriber.has_pending() reports buffered frames,
    When: _listen_loop handles the timeout,
    Then: _reconnect_subscriber_socket is not called and the pending frame is received next.
    """
    strategy = _make_strategy(monkeypatch, "pending_frame_test")
    strategy._running = True

    recv_calls = 0

    async def _timeout_then_deliver() -> tuple[str, bytes]:
        nonlocal recv_calls
        recv_calls += 1
        if recv_calls == 1:
            await asyncio.Event().wait()
        strategy._running = False
        return ("system.symbol_aliases", b"{}")

    sub = MagicMock()
    sub.has_pending = MagicMock(return_value=True)
    sub.recv_multipart = AsyncMock(side_effect=_timeout_then_deliver)
    strategy.subscriber = sub

    reconnect_mock = AsyncMock()
    handle_mock = AsyncMock()
    monkeypatch.setattr("snapper.strategies.base.stall_timeout_from_env", lambda: 0.02)
    monkeypatch.setattr(strategy, "_reconnect_subscriber_socket", reconnect_mock)
    monkeypatch.setattr(strategy, "_handle_bus_frame", handle_mock)

    await strategy._listen_loop()

    reconnect_mock.assert_not_awaited()
    handle_mock.assert_awaited_once_with("system.symbol_aliases", "{}")


@pytest.mark.asyncio
async def test_strategy_listen_loop_disables_stall_timer_for_paper_market_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Disable subscriber stall reconnects on paper inputs that only heartbeat during replay.

    Given: A strategy subscribed to market.paper.kraken.* inputs with a very short stall timeout,
    When: _listen_loop receives a frame slower than that stall timeout,
    Then: No stall reconnect runs and the frame is handled cleanly.
    """
    strategy = _make_strategy(
        monkeypatch,
        "paper_no_stall",
        inputs=["market.paper.kraken.BTC-USD.candles.1h"],
    )
    strategy._running = True

    async def _slow_deliver() -> tuple[str, bytes]:
        await asyncio.sleep(0.03)
        strategy._running = False
        return ("system.replay.start", b"{}")

    sub = MagicMock()
    sub.has_pending = MagicMock(return_value=False)
    sub.recv_multipart = AsyncMock(side_effect=_slow_deliver)
    strategy.subscriber = sub

    reconnect_mock = AsyncMock()
    handle_mock = AsyncMock()
    monkeypatch.setattr("snapper.strategies.base.stall_timeout_from_env", lambda: 0.01)
    monkeypatch.setattr(strategy, "_reconnect_subscriber_socket", reconnect_mock)
    monkeypatch.setattr(strategy, "_handle_bus_frame", handle_mock)

    await strategy._listen_loop()

    reconnect_mock.assert_not_awaited()
    handle_mock.assert_awaited_once_with("system.replay.start", "{}")


@pytest.mark.asyncio
async def test_strategy_listen_loop_disables_stall_timer_for_non_market_inputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Disable subscriber stall reconnects when a strategy has no market.* inputs.

    Given: A strategy subscribed only to upstream signals.* topics,
    When: _listen_loop receives one frame,
    Then: It does not call stall_timeout_from_env or reconnect.
    """
    strategy = _make_strategy(
        monkeypatch,
        "signal_only",
        inputs=["signals.kraken.BTC-USD.upstream"],
    )
    strategy._running = True

    async def _deliver() -> tuple[str, bytes]:
        strategy._running = False
        return ("system.symbol_aliases", b"{}")

    sub = MagicMock()
    sub.has_pending = MagicMock(return_value=False)
    sub.recv_multipart = AsyncMock(side_effect=_deliver)
    strategy.subscriber = sub
    handle_mock = AsyncMock()
    monkeypatch.setattr(strategy, "_handle_bus_frame", handle_mock)

    await strategy._listen_loop()

    handle_mock.assert_awaited_once_with("system.symbol_aliases", "{}")


@pytest.mark.asyncio
async def test_strategy_reconnect_subscriber_socket_rebuilds_and_resubscribes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close the old subscriber, apply TCP keepalive, and replay all subscriptions.

    Given: A strategy with an existing mock subscriber and ZMQ context,
    When: _reconnect_subscriber_socket runs,
    Then: The old subscriber is closed, a new SUB socket receives bounded TCP keepalive
        options, connects to the broker, and re-subscribes to market and system topics.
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
    new_raw_sock.setsockopt.assert_any_call(zmq.TCP_KEEPALIVE, 1)
    new_raw_sock.setsockopt.assert_any_call(zmq.TCP_KEEPALIVE_IDLE, SUBSCRIBER_TCP_KEEPALIVE_IDLE_S)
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

    Given: A live market-subscribed strategy whose _running flag is cleared before timeout fires,
    When: recv_multipart times out inside _listen_loop,
    Then: _reconnect_subscriber_socket is not called and _listen_loop returns cleanly.
    """
    strategy = _make_strategy(monkeypatch, "stop_on_timeout")
    strategy._running = True

    sub = MagicMock()
    sub.has_pending = MagicMock(return_value=False)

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

    Given: A live market-subscribed strategy with stall timeout disabled (0.0),
    When: _listen_loop receives one frame,
    Then: It calls recv_multipart directly and handles the frame without reconnecting.
    """
    strategy = _make_strategy(monkeypatch, "disabled_stall")
    strategy._running = True

    async def _deliver() -> tuple[str, bytes]:
        strategy._running = False
        return ("system.symbol_aliases", b"{}")

    sub = MagicMock()
    sub.has_pending = MagicMock(return_value=False)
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
    assert launcher.has_msg_publisher is False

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
    Then: The snapshot records publisher_attached=False, summary_ok=False, and
        last_summary_ok_at=None, failing evaluate_liveness_file.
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
    assert observed_payload["publisher_attached"] is False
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
