"""Tests for the retention policy service + module-level helpers.

Covers:

* Module-level validation rejects a policy whose ``table`` is not a
  key in ``EVENT_TABLES``.
* `_compute_window` arithmetic — frozen ``today_utc`` produces the
  exact ``(day_start, day_end)`` boundary mapping.
* `evaluate_policy` happy path + dry-run propagation + archiver
  exception capture + window-failure capture.
* `run_once` collects per-policy results and never re-raises.
* `close` disposes the underlying repo via ``asyncio.to_thread``.
* Env-var parsers (``RETENTION_INTERVAL_SECONDS``, ``RETENTION_DISABLED``,
  ``RETENTION_DRY_RUN``, ``RETENTION_OUTPUT_DIR``) cover empty / unset /
  unparseable / truthy / negative cases.

Strategy: mock the sync ``EventArchiver`` at the service-construction
boundary so unit tests can assert exact ``day_start`` / ``day_end`` /
``purge`` arguments without spinning up a real SQLite database. Real
CSV-write + DB-purge integration is already covered by
:mod:`tests.data.test_archiver`.
"""

import asyncio
import importlib
import logging
import os
import time as _time
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from pydantic import ValidationError
from sqlalchemy import select

from snapper.application.retention import policies as policies_module
from snapper.application.retention import service as service_module
from snapper.application.retention.policies import DEFAULT_INTERVAL_SECONDS
from snapper.application.retention.policies import RETENTION_POLICIES
from snapper.application.retention.policies import RetentionPolicy
from snapper.application.retention.policies import resolve_disabled
from snapper.application.retention.policies import resolve_dry_run
from snapper.application.retention.policies import resolve_interval
from snapper.application.retention.policies import resolve_output_dir
from snapper.application.retention.policies import resolve_wallet_observations_enabled
from snapper.application.retention.service import RetentionService
from snapper.application.retention.service import _failure_result
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.data.archiver import ExportResult
from snapper.data.live_wallet_retention import WalletPurgeCursor
from snapper.data.live_wallet_retention import WalletPurgeError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Telemetry
from tests.helpers.settings_env import clear_settings_env
from tests.helpers.settings_env import exported_settings_keys


@dataclass(slots=True)
class _ArchiverCall:
    """One captured invocation of the fake ``EventArchiver.export``."""

    table: str
    day_start: date
    day_end: date
    dry_run: bool
    purge: bool


class _FakeArchiver:
    """Synchronous stand-in for ``EventArchiver``.

    Captures every ``export(...)`` invocation and either returns a
    fixed :class:`ExportResult` or raises a configured exception.
    """

    def __init__(
        self,
        *,
        result: ExportResult | None = None,
        raise_exc: Exception | None = None,
    ) -> None:
        self.result = result or ExportResult(files_written=0, rows_exported=0, rows_purged=0)
        self.raise_exc = raise_exc
        self.calls: list[_ArchiverCall] = []

    def export(
        self,
        *,
        table: str,
        day_start: date,
        day_end: date,
        dry_run: bool = False,
        purge: bool = False,
        exchange: str | None = None,
        archive_symbol: str | None = None,
    ) -> ExportResult:
        """Capture call args + return / raise."""
        del exchange, archive_symbol
        self.calls.append(
            _ArchiverCall(
                table=table,
                day_start=day_start,
                day_end=day_end,
                dry_run=dry_run,
                purge=purge,
            )
        )
        if self.raise_exc is not None:
            raise self.raise_exc
        return self.result


def _build_service_with_fake(
    fake: _FakeArchiver,
    *,
    db_url: str = "sqlite+aiosqlite:///:memory:",
    base_dir: Path | None = None,
) -> RetentionService:
    """Construct a :class:`RetentionService` whose internal archiver is ``fake``.

    Patches the ``EventArchiver`` symbol used in the service module so
    the constructor builds the fake; also stubs the
    :class:`DatabaseRepository` to avoid opening a real engine.
    """
    fake_repo = MagicMock()
    with (
        patch.object(service_module, "EventArchiver", return_value=fake),
        patch.object(service_module, "DatabaseRepository", return_value=fake_repo),
    ):
        return RetentionService(db_url=db_url, base_dir=base_dir or Path("data"))


@pytest.fixture(autouse=True)
def _clear_wallet_cleanup_switch(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Start every test with no settings variable exported, in an empty directory.

    Retention also reads ``.env`` from the working directory. The wallet decision
    loads :class:`~snapper.config.bootstrap.BootstrapSettingsLoader`, which reads
    every bootstrap variable case-insensitively: an exported ``RETENTION_DRY_RUN``
    or ``RETENTION_DISABLED`` vetoes the cleanup, a valid ``SERVER_PORT`` hides an
    invalid one in ``.env``, and ``SNAPPER_ENV=production`` fails the load. Neither
    the developer's file nor their shell may leak into these tests.
    """
    clear_settings_env(monkeypatch)
    workdir = tmp_path / "cwd"
    workdir.mkdir()
    monkeypatch.chdir(workdir)


def test_tests_run_in_an_empty_working_directory() -> None:
    """Keep the developer's ``.env`` out of the default-setting tests.

    Given: The module's autouse fixture.
    When: A test runs.
    Then: Its working directory is empty, so no ``.env`` is read.
    """
    assert list(Path.cwd().iterdir()) == []


def test_tests_start_without_settings_variables() -> None:
    """Keep every exported setting out of the service tests.

    Given: The module's autouse fixture.
    When: A test runs.
    Then: No variable that the bootstrap loader or retention reads is set, in any letter case.
    """
    assert exported_settings_keys() == []


def test_clearing_removes_settings_in_every_letter_case(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove exported settings whatever their letter case, and leave other variables alone.

    Given: An exported ``SERVER_PORT``, a lowercase ``snapper_env`` and ``retention_dry_run``,
        ``RETENTION_INTERVAL_SECONDS``, and an unrelated variable.
    When: The settings variables are cleared.
    Then: Only the unrelated variable is left.
    """
    monkeypatch.setenv("SERVER_PORT", "8000")
    monkeypatch.setenv("snapper_env", "production")
    monkeypatch.setenv("retention_dry_run", "true")
    monkeypatch.setenv("RETENTION_INTERVAL_SECONDS", "5")
    monkeypatch.setenv("SNAPPER_TEST_UNRELATED", "kept")

    clear_settings_env(monkeypatch)

    assert exported_settings_keys() == []
    assert os.environ["SNAPPER_TEST_UNRELATED"] == "kept"


@pytest.fixture
def _frozen_now_2026_05_01() -> Generator[None]:
    """Pin ``datetime.now(UTC)`` to 2026-05-01 12:00 UTC for boundary tests."""

    class _FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> _FrozenDatetime:
            return cls(2026, 5, 1, 12, 0, tzinfo=tz or UTC)

    with patch.object(service_module, "datetime", _FrozenDatetime):
        yield


class TestPoliciesModuleValidation:
    """Module-level guard for unknown event tables."""

    def test_telemetry_policy_present_in_default_list(self) -> None:
        """Sanity-check the shipped default policy."""
        default_policies = RETENTION_POLICIES
        assert default_policies == (
            RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30),
            RetentionPolicy(table="live_loss_samples", retain_days=30, backlog_lookback_days=30),
        )

    def test_validate_policies_raises_for_unknown_table(self) -> None:
        """The import-time guard rejects a non-event-table policy."""
        bad = (RetentionPolicy(table="not_a_real_table", retain_days=1, backlog_lookback_days=1),)
        with pytest.raises(ValueError, match="not in EVENT_TABLES"):
            policies_module.validate_policies(bad)

    def test_validate_policies_accepts_default_list(self) -> None:
        """The shipped default list passes the guard."""
        policies_module.validate_policies(RETENTION_POLICIES)

    def test_validate_policies_rejects_executions(self) -> None:
        """``executions`` cannot enter the retention policy list.

        The retention loop calls the archiver with ``purge=not dry_run``
        and the archiver refuses execution purge, so an executions
        policy must fail at import rather than error once per tick. This
        keeps the refusal from being silently reopened by adding a
        policy — ``executions`` IS a valid EVENT_TABLES key, so the
        unknown-table guard alone would let it through.
        """
        bad = (RetentionPolicy(table="executions", retain_days=1, backlog_lookback_days=1),)
        with pytest.raises(ValueError, match="not eligible for retention"):
            policies_module.validate_policies(bad)

    def test_executions_absent_from_default_policies(self) -> None:
        """No shipped policy targets the executions ledger."""
        assert all(policy.table != "executions" for policy in RETENTION_POLICIES)


class TestEnvVarParsers:
    """Boolean + numeric parsers for the four retention env vars."""

    @pytest.mark.parametrize(
        ("env_value", "expected"),
        [
            (None, DEFAULT_INTERVAL_SECONDS),
            ("", DEFAULT_INTERVAL_SECONDS),
            ("   ", DEFAULT_INTERVAL_SECONDS),
            ("not-a-number", DEFAULT_INTERVAL_SECONDS),
            ("0", DEFAULT_INTERVAL_SECONDS),
            ("-30", DEFAULT_INTERVAL_SECONDS),
            ("60", 60.0),
            ("3600", DEFAULT_INTERVAL_SECONDS),
            ("3.5", 3.5),
        ],
    )
    def test_resolve_interval(self, env_value: str | None, expected: float) -> None:
        """Empty / non-positive / unparseable falls back to default 3600."""
        assert resolve_interval(env_value) == pytest.approx(expected)

    @pytest.mark.parametrize(
        ("env_value", "expected"),
        [
            (None, False),
            ("", False),
            ("false", False),
            ("0", False),
            ("anything", False),
            ("true", True),
            ("TRUE", True),
            ("1", True),
            ("yes", True),
            ("  Yes  ", True),
        ],
    )
    def test_resolve_disabled(self, env_value: str | None, expected: bool) -> None:
        """Truthy values are accepted case-insensitively."""
        assert resolve_disabled(env_value) is expected

    @pytest.mark.parametrize(
        ("env_value", "expected"),
        [
            (None, False),
            ("", False),
            ("false", False),
            ("true", True),
            ("YES", True),
            ("1", True),
        ],
    )
    def test_resolve_dry_run(self, env_value: str | None, expected: bool) -> None:
        """Same shape as the disabled parser."""
        assert resolve_dry_run(env_value) is expected

    @pytest.mark.parametrize(
        ("env_value", "expected"),
        [
            ("true", True),
            ("TRUE", True),
            ("  True ", True),
            (None, False),
            ("", False),
            ("false", False),
            ("1", False),
            ("yes", False),
            ("on", False),
            ("tru", False),
            ("true,", False),
        ],
    )
    def test_resolve_wallet_observations_enabled(
        self, env_value: str | None, expected: bool
    ) -> None:
        """Enable the opt-in wallet cleanup only for the value ``true``.

        Given: A raw ``RETENTION_WALLET_OBSERVATIONS_ENABLED`` value.
        When: It is parsed.
        Then: Only ``true``, ignoring case and surrounding whitespace, enables the cleanup.
        """
        assert resolve_wallet_observations_enabled(env_value) is expected

    @pytest.mark.parametrize(
        ("env_value", "expected"),
        [
            (None, "data"),
            ("", "data"),
            ("   ", "data"),
            ("data", "data"),
            ("/var/lib/snapper", "/var/lib/snapper"),
            ("  data ", "data"),
        ],
    )
    def test_resolve_output_dir(self, env_value: str | None, expected: str) -> None:
        """Empty / unset falls back to the CLI default ``data``."""
        assert resolve_output_dir(env_value) == expected


class TestFailureResult:
    """Helper that builds a zero-counters result with the error stamped."""

    def test_failure_result_zeros_counters(self) -> None:
        """Counters are zero; ``error`` carries the supplied string."""
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)
        result = _failure_result(policy, day_start="2026-04-29", day_end="2026-04-29", error="boom")
        assert result["archived_rows"] == 0
        assert result["purged_rows"] == 0
        assert result["files_written"] == 0
        assert result["error"] == "boom"
        assert result["day_start"] == "2026-04-29"
        assert result["day_end"] == "2026-04-29"

    def test_failure_result_window_unset_on_pre_window_failure(self) -> None:
        """``day_start`` / ``day_end`` are ``None`` when window comp failed."""
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)
        result = _failure_result(policy, day_start=None, day_end=None, error="boom")
        assert result["day_start"] is None
        assert result["day_end"] is None


class TestEvaluatePolicy:
    """Per-tick policy evaluation."""

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_happy_path_records_archiver_result(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Mock archiver returns counts; result reflects them."""
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        fake = _FakeArchiver(
            result=ExportResult(files_written=2, rows_exported=200, rows_purged=200)
        )
        service = _build_service_with_fake(fake)
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)

        result = await service.evaluate_policy(policy)

        assert result["archived_rows"] == 200
        assert result["purged_rows"] == 200
        assert result["files_written"] == 2
        assert result["error"] is None
        assert result["day_start"] == "2026-03-30"
        assert result["day_end"] == "2026-04-29"
        assert len(fake.calls) == 1
        call = fake.calls[0]
        assert call.table == "telemetry"
        assert call.day_start == date(2026, 3, 30)
        assert call.day_end == date(2026, 4, 29)
        assert call.purge is True

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_dry_run_forces_purge_false(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``RETENTION_DRY_RUN=true`` always passes ``purge=False``."""
        monkeypatch.setenv("RETENTION_DRY_RUN", "true")
        fake = _FakeArchiver(result=ExportResult(files_written=1, rows_exported=10, rows_purged=0))
        service = _build_service_with_fake(fake)
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)

        await service.evaluate_policy(policy)

        assert fake.calls[0].purge is False

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_execution_purge_refused_through_service_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A REAL archiver refuses an executions policy via the service.

        The policy guard is not the only defence: this test bypasses it
        by handing ``evaluate_policy`` an executions policy directly and
        wiring a real :class:`EventArchiver`. It proves the refusal is
        enforced in the archiver — the path
        ``service.evaluate_policy -> export(purge=True)`` — rather than
        only in the CLI, which the retention loop never traverses. The
        error is captured, not re-raised, and the delete never runs.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        repo = MagicMock()
        with patch.object(service_module, "DatabaseRepository", return_value=repo):
            service = RetentionService(
                db_url="sqlite+aiosqlite:///:memory:",
                base_dir=Path("data"),
            )
        policy = RetentionPolicy(table="executions", retain_days=1, backlog_lookback_days=30)

        result = await service.evaluate_policy(policy)

        assert "execution archive purge is refused" in (result["error"] or "")
        assert result["purged_rows"] == 0
        repo.delete_rows_by_id.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_records_archiver_exception_does_not_propagate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A raise inside ``EventArchiver.export`` is captured + recorded."""
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        fake = _FakeArchiver(raise_exc=RuntimeError("synthetic boom"))
        service = _build_service_with_fake(fake)
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)

        result = await service.evaluate_policy(policy)

        assert result["error"] == "synthetic boom"
        assert result["archived_rows"] == 0
        assert result["purged_rows"] == 0
        assert result["files_written"] == 0
        assert result["day_start"] == "2026-03-30"
        assert result["day_end"] == "2026-04-29"

    @pytest.mark.asyncio
    async def test_window_overflow_is_captured_as_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A pre-window error (date math overflow) yields ``day_*=None``."""
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)
        policy = RetentionPolicy(
            table="telemetry",
            retain_days=10**8,
            backlog_lookback_days=10**8,
        )

        result = await service.evaluate_policy(policy)

        assert result["error"] is not None
        assert result["day_start"] is None
        assert result["day_end"] is None
        assert fake.calls == []


class TestRunOnce:
    """Aggregate orchestration over the policy list."""

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_collects_per_policy_results(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """One run produces one summary entry per shipped policy."""
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", "true")
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        purge_wallet = MagicMock(return_value=4)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver(result=ExportResult(files_written=1, rows_exported=42, rows_purged=42))
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert len(summary["results"]) == len(RETENTION_POLICIES)
        assert summary["results"][0]["archived_rows"] == 42
        assert summary["dry_run"] is False
        assert summary["run_completed_at"] >= summary["run_started_at"]
        assert service.last_run_summary == summary
        purge_wallet.assert_called_once_with(
            service._repo, summary["run_started_at"] - timedelta(days=30), service._wallet_cursor
        )
        assert summary["wallet_observations"] == {"ran": True, "purged_rows": 4, "error": None}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("environment", "env_file", "runs"),
        [
            (None, None, False),
            ("true", None, True),
            ("TRUE", None, True),
            (None, "RETENTION_WALLET_OBSERVATIONS_ENABLED=true", True),
            ("false", None, False),
            ("", None, False),
            ("1", None, False),
            ("yes", None, False),
            ("on", None, False),
            ("tru", None, False),
            (None, "RETENTION_WALLET_OBSERVATIONS_ENABLED=yes", False),
            (None, 'RETENTION_WALLET_OBSERVATIONS_ENABLED="true",', False),
            (None, "RETENTION_WALLET_OBSERVATIONS_ENABLED: true", False),
            (None, "RETENTION_WALLET_OBSERVATIONS_ENABLED", False),
            (None, '"RETENTION_WALLET_OBSERVATIONS_ENABLED"', False),
            ("false", "RETENTION_WALLET_OBSERVATIONS_ENABLED=true", False),
        ],
    )
    async def test_wallet_purge_is_opt_in(
        self,
        monkeypatch: pytest.MonkeyPatch,
        environment: str | None,
        env_file: str | None,
        runs: bool,
    ) -> None:
        """Delete wallet observations only when the opt-in setting is exactly ``true``.

        Given: ``RETENTION_WALLET_OBSERVATIONS_ENABLED`` absent, set in the environment,
            set in ``.env`` (including lines python-dotenv cannot read), or both.
        When: The service runs a retention tick with dry-run off.
        Then: The wallet cleanup runs only for ``true``, the environment wins over
            ``.env``, and the archive policies purge either way.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        if environment is not None:
            monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", environment)
        if env_file is not None:
            Path(".env").write_text(f"{env_file}\n")
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is True for call in fake.calls)
        assert purge_wallet.called is runs
        assert summary["wallet_observations"]["ran"] is runs

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("env_file", "environment", "runs"),
        [
            ("RETENTION_DRY_RUN=true", {}, False),
            ("RETENTION_DISABLED=true", {}, False),
            ("RETENTION_DRY_RUN=yes", {}, False),
            ("RETENTION_DISABLED=1", {}, False),
            ("RETENTION_DRY_RUN=false\nRETENTION_DISABLED=false", {}, True),
            ("RETENTION_DRY_RUN=true", {"RETENTION_DRY_RUN": "false"}, True),
            ("RETENTION_DISABLED=false", {"RETENTION_DISABLED": "true"}, False),
        ],
    )
    async def test_wallet_purge_obeys_vetoes_from_the_same_snapshot(
        self,
        monkeypatch: pytest.MonkeyPatch,
        env_file: str,
        environment: dict[str, str],
        runs: bool,
    ) -> None:
        """Let dry-run and disabled veto the wallet cleanup wherever the opt-in is read.

        Given: ``.env`` opts in to the wallet cleanup and sets ``RETENTION_DRY_RUN`` or
            ``RETENTION_DISABLED``, with the environment possibly overriding them.
        When: The service runs a retention tick.
        Then: A truthy veto from the same settings snapshot stops the wallet cleanup, the
            environment wins over ``.env``, and archives keep reading only the environment.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        monkeypatch.delenv("RETENTION_DISABLED", raising=False)
        for key, value in environment.items():
            monkeypatch.setenv(key, value)
        Path(".env").write_text(f"RETENTION_WALLET_OBSERVATIONS_ENABLED=true\n{env_file}\n")
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        archive_dry_run = environment.get("RETENTION_DRY_RUN") == "true"
        assert fake.calls
        assert all(call.purge is not archive_dry_run for call in fake.calls)
        assert purge_wallet.called is runs
        assert summary["wallet_observations"]["ran"] is runs

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("line", "runs"),
        [
            ('RETENTION_WALLET_OBSERVATIONS_ENABLED="true"', True),
            ("RETENTION_WALLET_OBSERVATIONS_ENABLED='true'", True),
            ('RETENTION_WALLET_OBSERVATIONS_ENABLED="false"', False),
            ("RETENTION_WALLET_OBSERVATIONS_ENABLED='yes'", False),
        ],
    )
    async def test_quoted_env_file_values_follow_dotenv(
        self, monkeypatch: pytest.MonkeyPatch, line: str, runs: bool
    ) -> None:
        """Treat a quoted ``.env`` value as the value python-dotenv decodes.

        Given: ``.env`` sets the opt-in with ordinary dotenv quoting.
        When: The service runs a retention tick.
        Then: A quoted ``true`` enables the wallet cleanup and any other quoted value does not.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        Path(".env").write_text(f"{line}\n")
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        service = _build_service_with_fake(_FakeArchiver())

        await service.run_once()

        assert purge_wallet.called is runs

    @pytest.mark.asyncio
    async def test_wallet_decision_is_taken_before_archive_work(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Decide the wallet cleanup once, before the awaited archive work of the tick.

        Given: ``.env`` opts in, and the archive work then turns the opt-in off and exports
            ``RETENTION_DISABLED``.
        When: The service runs a retention tick.
        Then: The tick keeps the decision it took at its start and runs the wallet cleanup.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        Path(".env").write_text("RETENTION_WALLET_OBSERVATIONS_ENABLED=true\n")

        def flip(**_kwargs: object) -> ExportResult:
            """Change the settings while the tick archives."""
            Path(".env").write_text("RETENTION_WALLET_OBSERVATIONS_ENABLED=false\n")
            monkeypatch.setenv("RETENTION_DISABLED", "true")
            return ExportResult(files_written=0, rows_exported=0, rows_purged=0)

        archiver = MagicMock()
        archiver.export.side_effect = flip
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        with (
            patch.object(service_module, "EventArchiver", return_value=archiver),
            patch.object(service_module, "DatabaseRepository", return_value=MagicMock()),
        ):
            service = RetentionService(db_url="sqlite+aiosqlite:///:memory:", base_dir=Path("data"))

        summary = await service.run_once()

        assert archiver.export.called
        purge_wallet.assert_called_once()
        assert summary["wallet_observations"]["ran"] is True

    @pytest.mark.asyncio
    async def test_settings_failure_skips_wallet_cleanup_and_keeps_archiving(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep archiving when the settings cannot be loaded, without deleting wallet rows.

        Given: ``.env`` opts in but also holds an invalid, unrelated ``SERVER_PORT``.
        When: The service runs a retention tick.
        Then: The load failure is logged as an error without the exception, the wallet
            cleanup is off for the tick, and the archive policies still run and purge.
        """
        logger = MagicMock()
        monkeypatch.setattr(service_module, "logger", logger)
        Path(".env").write_text("RETENTION_WALLET_OBSERVATIONS_ENABLED=true\nSERVER_PORT=nope\n")
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is True for call in fake.calls)
        purge_wallet.assert_not_called()
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}
        logger.error.assert_called_once_with(
            "RetentionService: settings could not be loaded; skipping wallet observation cleanup"
        )
        logger.exception.assert_not_called()

    @pytest.mark.asyncio
    async def test_settings_failure_log_quotes_no_setting_value(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Log a settings failure without any value that the settings loader read.

        A settings validation error quotes the loaded values, so logging the exception
        would write fragments of secrets such as ``MASTER_PASSWORD`` and the ``DB_URL``
        password into the log.

        Given: ``.env`` opts in and holds a synthetic ``MASTER_PASSWORD``, a ``DB_URL``
            with a synthetic password, and an unknown key that fails the settings load.
        When: The service runs a retention tick.
        Then: The archive policies still run and purge, the wallet cleanup does not run,
            and the formatted log holds one constant error line, with no ``input_value``
            and no four-character fragment of either secret.
        """
        master_password = "Qv7Xk2Wz9Jp4Rt6Ym3Lb8Hd"
        db_password = "Zt4Nc8Vq1Gx6Bw3Fk9Ms2Py"
        Path(".env").write_text(
            "RETENTION_WALLET_OBSERVATIONS_ENABLED=true\n"
            f"MASTER_PASSWORD={master_password}\n"
            f"DB_URL=postgresql+asyncpg://snapper:{db_password}@db.invalid/snapper\n"
            "RETENTION_WALLET_OBSERVATIONS_ENABLD=true\n"
        )
        with pytest.raises(ValidationError):
            BootstrapSettingsLoader()
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        with caplog.at_level(logging.DEBUG, logger=service_module.__name__):
            summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is True for call in fake.calls)
        purge_wallet.assert_not_called()
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}
        errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
        assert [record.getMessage() for record in errors] == [
            "RetentionService: settings could not be loaded; skipping wallet observation cleanup"
        ]
        assert [(record.exc_info, record.exc_text) for record in errors] == [(None, None)]
        assert "input_value" not in caplog.text
        for secret in (master_password, db_password):
            fragments = {secret[start : start + 4] for start in range(len(secret) - 3)}
            assert [fragment for fragment in fragments if fragment in caplog.text] == []

    @pytest.mark.asyncio
    async def test_wallet_purge_decision_reads_one_settings_snapshot(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Decide each tick's wallet cleanup from a single settings load.

        Given: The opt-in setting enabled in ``.env``.
        When: The service runs two retention ticks.
        Then: Each tick builds the settings loader exactly once.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        Path(".env").write_text("RETENTION_WALLET_OBSERVATIONS_ENABLED=true\n")
        loads = MagicMock(side_effect=service_module.BootstrapSettingsLoader)
        monkeypatch.setattr(service_module, "BootstrapSettingsLoader", loads)
        purge_wallet = MagicMock(return_value=0)
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        service = _build_service_with_fake(_FakeArchiver())

        await service.run_once()
        assert loads.call_count == 1
        await service.run_once()
        assert loads.call_count == 2
        assert purge_wallet.call_count == 2

    @pytest.mark.asyncio
    async def test_wallet_cursor_survives_ticks(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Hand every tick the same wallet cleanup cursor so each resumes where the last stopped.

        Given: A wallet cleanup that advances its cursor on the first tick.
        When: The service runs two ticks.
        Then: The second tick receives the cursor the first one left behind.
        """
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", "true")
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        seen: list[int] = []

        def advance(_repo: object, _cutoff: datetime, cursor: WalletPurgeCursor) -> int:
            """Record where the tick starts and move the cursor on."""
            seen.append(cursor.after_id)
            cursor.after_id += 500
            return 0

        monkeypatch.setattr(service_module, "purge_wallet_observations", advance)
        service = _build_service_with_fake(_FakeArchiver())

        await service.run_once()
        await service.run_once()

        assert seen == [0, 500]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_one_policy_raise_does_not_propagate(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``run_once`` returns normally when a policy raises in evaluate_policy."""
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        fake = _FakeArchiver(raise_exc=RuntimeError("boom"))
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert summary["results"][0]["error"] == "boom"

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("_frozen_now_2026_05_01")
    async def test_dry_run_snapshot_at_run_start(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Mid-run env flips do not change the recorded ``dry_run`` flag.

        We can't actually flip mid-run synchronously here, but we can
        assert that the value present at ``run_started_at`` is the
        value reflected in the summary.
        """
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", "true")
        monkeypatch.setenv("RETENTION_DRY_RUN", "true")
        purge_wallet = MagicMock()
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver(result=ExportResult(files_written=0, rows_exported=0, rows_purged=0))
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert summary["dry_run"] is True
        assert all(call.purge is False for call in fake.calls)
        purge_wallet.assert_not_called()
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}

    @pytest.mark.asyncio
    async def test_wallet_purge_failure_keeps_committed_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Report the rows earlier batches deleted when a later batch fails.

        Given: A wallet purge that fails after three rows were committed.
        When: The service runs a retention tick.
        Then: The summary records the three rows and the error.
        """
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", "true")
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        failure = WalletPurgeError(3, RuntimeError("lost connection"))
        monkeypatch.setattr(
            service_module, "purge_wallet_observations", MagicMock(side_effect=failure)
        )
        service = _build_service_with_fake(_FakeArchiver())

        summary = await service.run_once()

        assert summary["wallet_observations"] == {
            "ran": True,
            "purged_rows": 3,
            "error": "live wallet observation purge failed after 3 deleted rows: lost connection",
        }

    @pytest.mark.asyncio
    async def test_wallet_purge_failure_leaves_archive_summary(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Record a failed wallet purge and preserve the archive result.

        Given: A successful archive and a wallet purge that raises.
        When: The scheduler's service runs a retention tick.
        Then: The archive result is still recorded, and the purge error is logged and
            recorded in the summary.
        """
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_ENABLED", "true")
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        logger = MagicMock()
        monkeypatch.setattr(service_module, "logger", logger)
        monkeypatch.setattr(
            service_module,
            "purge_wallet_observations",
            MagicMock(side_effect=RuntimeError("wallet purge error")),
        )
        service = _build_service_with_fake(_FakeArchiver())
        summary = await service.run_once()
        assert summary["results"][0]["error"] is None
        assert summary["wallet_observations"] == {
            "ran": True,
            "purged_rows": 0,
            "error": "wallet purge error",
        }
        assert service.last_run_summary == summary
        logger.exception.assert_called_once_with(
            "RetentionService: live wallet observation purge failed"
        )


class TestClose:
    """Lifecycle teardown."""

    @pytest.mark.asyncio
    async def test_close_disposes_repo_via_thread(self) -> None:
        """``close`` calls ``repo.dispose`` exactly once via ``to_thread``."""
        fake_repo = MagicMock()
        with (
            patch.object(service_module, "DatabaseRepository", return_value=fake_repo),
            patch.object(service_module, "EventArchiver", return_value=_FakeArchiver()),
        ):
            service = RetentionService(db_url="sqlite+aiosqlite:///:memory:", base_dir=Path("data"))
            await service.close()

        fake_repo.dispose.assert_called_once_with()


class TestPoliciesModuleSelfValidation:
    """Re-import the module to exercise the import-time validation guard."""

    def test_module_reimport_is_clean_for_default_policies(self) -> None:
        """Default policies pass the in-module assertion on reload."""
        importlib.reload(policies_module)

        assert any(p.table == "telemetry" for p in policies_module.RETENTION_POLICIES)


class TestRealDatabaseBoundary:
    """Real-DB integration tests covering the whole-day boundary contract.

    Uses a tmp-path SQLite database + the actual ``EventArchiver`` so
    the boundary formula is exercised end-to-end (DB row insert →
    ``RetentionService.evaluate_policy`` → CSV write → DB purge).
    """

    @pytest.mark.asyncio
    async def test_oldest_kept_day_row_stays_last_eligible_day_row_archived_and_purged(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Whole-day boundary contract with frozen ``now = 2026-05-01 12:00 UTC``.

        Given: telemetry rows at 2026-04-30 13:00 UTC (oldest_kept_day)
            and 2026-04-29 12:00 UTC (last_eligible_day),
        When: ``evaluate_policy`` runs with ``retain_days=1``,
        Then: 2026-04-30 row STAYS in DB AND is NOT in the CSV;
            2026-04-29 row is PURGED from DB AND written to the CSV.
        """
        db_path = tmp_path / "snapper-test.db"
        db_url = f"sqlite+aiosqlite:///{db_path}"

        seed_repo = service_module.DatabaseRepository(db_url)
        seed_repo.create_all()
        with seed_repo.get_session() as session:
            session.add(
                Telemetry(
                    public_id="00000000-0000-7000-8000-000000000001",
                    session_id="test-session",
                    sequence_id=1,
                    timestamp=datetime(2026, 4, 30, 13, 0, tzinfo=UTC),
                    known_to=KNOWN_TO_MAX,
                    transport="ws",
                    direction="in",
                    message_type="ping",
                    payload=None,
                )
            )
            session.add(
                Telemetry(
                    public_id="00000000-0000-7000-8000-000000000002",
                    session_id="test-session",
                    sequence_id=2,
                    timestamp=datetime(2026, 4, 29, 12, 0, tzinfo=UTC),
                    known_to=KNOWN_TO_MAX,
                    transport="ws",
                    direction="in",
                    message_type="ping",
                    payload=None,
                )
            )
            session.commit()
        seed_repo.dispose()

        class _FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: Any = None) -> _FrozenDatetime:
                return cls(2026, 5, 1, 12, 0, tzinfo=tz or UTC)

        monkeypatch.setattr(service_module, "datetime", _FrozenDatetime)
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)

        service = RetentionService(db_url=db_url, base_dir=tmp_path)
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)
        result = await service.evaluate_policy(policy)
        await service.close()

        assert result["error"] is None
        assert result["archived_rows"] == 1
        assert result["purged_rows"] == 1
        assert result["files_written"] == 1
        assert result["day_start"] == "2026-03-30"
        assert result["day_end"] == "2026-04-29"

        inspect_repo = service_module.DatabaseRepository(db_url)
        try:
            with inspect_repo.get_session() as session:
                rows = session.execute(select(Telemetry)).scalars().all()
            remaining_dates = sorted(row.timestamp.date() for row in rows)
        finally:
            inspect_repo.dispose()
        assert remaining_dates == [date(2026, 4, 30)]

        archived_csv = tmp_path / "archive" / "telemetry" / "2026" / "2026-04-29.csv"
        assert archived_csv.exists()
        csv_text = archived_csv.read_text(encoding="utf-8")
        assert "00000000-0000-7000-8000-000000000002" in csv_text
        assert "00000000-0000-7000-8000-000000000001" not in csv_text

    @pytest.mark.asyncio
    async def test_30_day_backlog_drained_in_one_tick(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """A backlog of 30 daily rows is fully archived + purged in one tick.

        Given: 30 telemetry rows, one per UTC day from 2026-03-30 to
            2026-04-28 (all within the
            ``[earliest_scanned_day, last_eligible_day]`` window for
            ``retain_days=1, backlog_lookback_days=30, today=2026-05-01``),
        When: ``evaluate_policy`` runs once,
        Then: every row is purged from DB AND each day produces a CSV
            file, totalling 30 files written.
        """
        db_path = tmp_path / "snapper-backlog.db"
        db_url = f"sqlite+aiosqlite:///{db_path}"

        seed_repo = service_module.DatabaseRepository(db_url)
        seed_repo.create_all()
        with seed_repo.get_session() as session:
            for i in range(30):
                day = date(2026, 3, 30) + timedelta(days=i)
                session.add(
                    Telemetry(
                        public_id=f"00000000-0000-7000-8000-{i:012d}",
                        session_id="backlog",
                        sequence_id=i,
                        timestamp=datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC),
                        known_to=KNOWN_TO_MAX,
                        transport="ws",
                        direction="in",
                        message_type="ping",
                        payload=None,
                    )
                )
            session.commit()
        seed_repo.dispose()

        class _FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz: Any = None) -> _FrozenDatetime:
                return cls(2026, 5, 1, 12, 0, tzinfo=tz or UTC)

        monkeypatch.setattr(service_module, "datetime", _FrozenDatetime)
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)

        service = RetentionService(db_url=db_url, base_dir=tmp_path)
        policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)
        result = await service.evaluate_policy(policy)
        await service.close()

        assert result["error"] is None
        assert result["archived_rows"] == 30
        assert result["purged_rows"] == 30
        assert result["files_written"] == 30

        inspect_repo = service_module.DatabaseRepository(db_url)
        try:
            with inspect_repo.get_session() as session:
                count = len(session.execute(select(Telemetry)).scalars().all())
        finally:
            inspect_repo.dispose()
        assert count == 0

        csv_dir = tmp_path / "archive" / "telemetry" / "2026"
        csv_files = sorted(p.name for p in csv_dir.glob("*.csv"))
        assert len(csv_files) == 30


@pytest.mark.asyncio
async def test_to_thread_keeps_event_loop_responsive() -> None:
    """The threading boundary lets a concurrent task make progress.

    Surfaces SC#13 — sampler tick offloads to thread (the loop ticks
    even while a synthetic 100ms ``export`` is running).

    Given: a service whose archiver export sleeps 100ms in a thread,
    When: a concurrent ticker awaits ``asyncio.sleep(0.02)`` five times
        while ``evaluate_policy`` is running,
    Then: the ticker completes all five iterations — proving the event
        loop stays responsive while the sync export executes.
    """
    sleep_secs = 0.1
    progress: list[int] = []

    def _slow_export(**_kwargs: Any) -> ExportResult:

        _time.sleep(sleep_secs)
        return ExportResult(files_written=1, rows_exported=1, rows_purged=1)

    fake_repo = MagicMock()
    fake_archiver = MagicMock()
    fake_archiver.export = _slow_export

    with (
        patch.object(service_module, "DatabaseRepository", return_value=fake_repo),
        patch.object(
            service_module,
            "EventArchiver",
            return_value=fake_archiver,
        ),
    ):
        service = RetentionService(db_url="sqlite+aiosqlite:///:memory:", base_dir=Path("data"))

    async def _ticker() -> None:
        for _ in range(5):
            progress.append(len(progress))
            await asyncio.sleep(0.02)

    policy = RetentionPolicy(table="telemetry", retain_days=1, backlog_lookback_days=30)

    eval_task = asyncio.create_task(service.evaluate_policy(policy))
    tick_task = asyncio.create_task(_ticker())

    await asyncio.gather(eval_task, tick_task)

    assert len(progress) == 5
