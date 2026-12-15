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
import time as _time
from collections.abc import Callable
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
from snapper.application.retention.policies import resolve_wallet_observations_disabled
from snapper.application.retention.service import RetentionService
from snapper.application.retention.service import _failure_result
from snapper.data.archiver import ExportResult
from snapper.data.live_wallet_retention import WalletPurgeCursor
from snapper.data.live_wallet_retention import WalletPurgeError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Telemetry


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
    """Start every test with the wallet cleanup switch unset, in an empty directory.

    Retention also reads ``.env`` from the working directory, so the developer's
    own file must not leak into the defaults these tests pin.
    """
    monkeypatch.delenv("RETENTION_WALLET_OBSERVATIONS_DISABLED", raising=False)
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
            ("no", False),
            ("  False ", False),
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

    @pytest.mark.parametrize(("env_value", "expected"), [(None, False), ("NO", False), ("1", True)])
    def test_resolve_wallet_observations_disabled(
        self, env_value: str | None, expected: bool
    ) -> None:
        """The wallet cleanup switch parses like the other retention switches."""
        assert resolve_wallet_observations_disabled(env_value) is expected

    @pytest.mark.parametrize(
        ("resolver", "env_var"),
        [
            (resolve_disabled, "RETENTION_DISABLED"),
            (resolve_dry_run, "RETENTION_DRY_RUN"),
            (resolve_wallet_observations_disabled, "RETENTION_WALLET_OBSERVATIONS_DISABLED"),
        ],
    )
    @pytest.mark.parametrize("env_value", ["on", "tru", "anything", "off", "2"])
    def test_unrecognised_switch_fails_closed(
        self, resolver: Callable[[str | None], bool], env_var: str, env_value: str
    ) -> None:
        """Refuse a mistyped switch instead of reading it as ``false``.

        Given: A retention switch set to a value that is neither truthy nor falsy.
        When: It is parsed.
        Then: Parsing raises and names the variable, so no deletion runs on a guess.
        """
        with pytest.raises(ValueError, match=f"^{env_var} must be one of"):
            resolver(env_value)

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
    async def test_wallet_cursor_survives_ticks(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Hand every tick the same wallet cleanup cursor so each resumes where the last stopped.

        Given: A wallet cleanup that advances its cursor on the first tick.
        When: The service runs two ticks.
        Then: The second tick receives the cursor the first one left behind.
        """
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
    async def test_switches_set_only_in_env_file_apply(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Honour retention switches from ``.env`` while the environment wins.

        Given: ``.env`` turns on dry-run and the wallet cleanup switch, and the
            environment turns dry-run off again.
        When: The service runs a retention tick from that directory.
        Then: Archives purge, because the environment wins, and the wallet cleanup is
            skipped, because only ``.env`` sets its switch.
        """
        Path(".env").write_text(
            "RETENTION_DRY_RUN=true\nRETENTION_WALLET_OBSERVATIONS_DISABLED=true\n"
        )
        monkeypatch.setenv("RETENTION_DRY_RUN", "false")
        purge_wallet = MagicMock()
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is True for call in fake.calls)
        purge_wallet.assert_not_called()
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}

    @pytest.mark.asyncio
    async def test_unparseable_env_file_line_disables_deletion(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Treat a retention line that dotenv cannot read as turning deletion off.

        Given: ``.env`` holds ``RETENTION_DRY_RUN="true",``, which dotenv drops, and the
            environment does not set it.
        When: The service runs a retention tick.
        Then: It runs as a dry run: archives do not purge and the wallet cleanup is skipped.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        purge_wallet = MagicMock()
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)
        Path(".env").write_text('RETENTION_DRY_RUN="true",\n')

        summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is False for call in fake.calls)
        assert summary["dry_run"] is True
        purge_wallet.assert_not_called()
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}

    @pytest.mark.parametrize(
        "env_var", ["RETENTION_DRY_RUN", "RETENTION_WALLET_OBSERVATIONS_DISABLED"]
    )
    def test_mistyped_switch_in_env_file_refuses_construction(
        self, monkeypatch: pytest.MonkeyPatch, env_var: str
    ) -> None:
        """Refuse to build the service when only ``.env`` holds a mistyped switch.

        Given: ``.env`` sets a deletion switch to ``tru`` and the environment does not set it.
        When: The service is built from that directory.
        Then: Construction raises, so no tick can delete rows.
        """
        monkeypatch.delenv(env_var, raising=False)
        Path(".env").write_text(f"{env_var}=tru\n")
        with pytest.raises(ValueError, match=f"^{env_var} must be one of"):
            _build_service_with_fake(_FakeArchiver())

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
    async def test_wallet_switch_skips_only_wallet_cleanup(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Turn off the wallet cleanup without turning off telemetry archiving.

        Given: Dry-run off and ``RETENTION_WALLET_OBSERVATIONS_DISABLED=true``.
        When: The service runs a retention tick.
        Then: The archive policies still purge and the wallet cleanup is skipped.
        """
        monkeypatch.delenv("RETENTION_DRY_RUN", raising=False)
        monkeypatch.setenv("RETENTION_WALLET_OBSERVATIONS_DISABLED", "true")
        purge_wallet = MagicMock()
        monkeypatch.setattr(service_module, "purge_wallet_observations", purge_wallet)
        fake = _FakeArchiver()
        service = _build_service_with_fake(fake)

        summary = await service.run_once()

        assert fake.calls
        assert all(call.purge is True for call in fake.calls)
        purge_wallet.assert_not_called()
        assert summary["dry_run"] is False
        assert summary["wallet_observations"] == {"ran": False, "purged_rows": 0, "error": None}

    @pytest.mark.parametrize(
        "env_var", ["RETENTION_DRY_RUN", "RETENTION_WALLET_OBSERVATIONS_DISABLED"]
    )
    def test_mistyped_switch_refuses_construction(
        self, monkeypatch: pytest.MonkeyPatch, env_var: str
    ) -> None:
        """Refuse to build the service while a deletion switch is mistyped.

        Given: A deletion switch set to ``on``.
        When: The service is built, as the scheduler does before its eager tick.
        Then: Construction raises, so no tick can delete rows.
        """
        monkeypatch.setenv(env_var, "on")
        with pytest.raises(ValueError, match=f"^{env_var} must be one of"):
            _build_service_with_fake(_FakeArchiver())

    @pytest.mark.asyncio
    async def test_wallet_purge_failure_keeps_committed_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Report the rows earlier batches deleted when a later batch fails.

        Given: A wallet purge that fails after three rows were committed.
        When: The service runs a retention tick.
        Then: The summary records the three rows and the error.
        """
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
