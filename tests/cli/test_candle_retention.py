"""Contracts for the operator-facing candle retention CLI."""

from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy import select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError
from typer.testing import CliRunner

from snapper.application.retention.candle_policies import BATCH_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import DISABLED_ENV_VAR
from snapper.application.retention.candle_policies import MAX_LEAVES_ENV_VAR
from snapper.application.retention.candle_policies import MAX_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import MAX_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import MIN_ROOT_FREE_GIB_ENV_VAR
from snapper.application.retention.candle_policies import CandlePlane
from snapper.application.retention.candle_policies import CandlePlanePolicy
from snapper.application.retention.candle_policies import CandleRetentionMechanism
from snapper.cli import candle_retention as cli
from snapper.cli.app import app as root_app
from snapper.data.candle_retention import CandleLeafPlan
from snapper.data.candle_retention import CandleRetentionError
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol

_WRITE_TS = datetime(2026, 8, 27, tzinfo=UTC)
_ANCHOR = "2026-08-27"
_GIB = 1024**3

runner = CliRunner()


def _build_database(tmp_path: Path) -> Engine:
    """Create a SQLite database holding one stale crypto flat bar."""
    engine = create_engine(f"sqlite:///{tmp_path / 'cli-retention.db'}", future=True)
    Base.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(
            Symbol.__table__.insert(),
            [
                dict(
                    public_id="sym-btc",
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    session_id="test",
                    sequence_id=1,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                    created_at=_WRITE_TS,
                )
            ],
        )
        connection.execute(
            Instrument.__table__.insert(),
            [
                dict(
                    public_id="inst-btc",
                    symbol_public_id="sym-btc",
                    exchange="kraken",
                    session_id="test",
                    sequence_id=2,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                )
            ],
        )
        connection.execute(
            Candle.__table__.insert(),
            [
                dict(
                    public_id="stale-flat",
                    instrument_public_id="inst-btc",
                    open_at=datetime(2026, 1, 1, tzinfo=UTC),
                    timeframe="1m",
                    open=1.0,
                    high=1.0,
                    low=1.0,
                    close=1.0,
                    volume=0.0,
                    vwap=1.0,
                    trades=0,
                    source="synthesized",
                    complete=True,
                    session_id="test",
                    sequence_id=3,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                )
            ],
        )
    return engine


def _surviving(engine: Engine) -> list[str]:
    """Return every surviving candle public id."""
    with engine.connect() as connection:
        return sorted(connection.execute(select(Candle.public_id)).scalars().all())


def _insert_extra_stale_flats(engine: Engine, count: int) -> None:
    """Add further stale crypto flat bars to the CLI fixture database."""
    with engine.begin() as connection:
        connection.execute(
            Candle.__table__.insert(),
            [
                dict(
                    public_id=f"stale-extra-{index}",
                    instrument_public_id="inst-btc",
                    open_at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=index + 1),
                    timeframe="1m",
                    open=1.0,
                    high=1.0,
                    low=1.0,
                    close=1.0,
                    volume=0.0,
                    vwap=1.0,
                    trades=0,
                    source="synthesized",
                    complete=True,
                    session_id="test",
                    sequence_id=100 + index,
                    timestamp=_WRITE_TS,
                    known_to=KNOWN_TO_MAX,
                )
                for index in range(count)
            ],
        )


@pytest.fixture
def cli_engine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Engine:
    """Wire the CLI's host engine to a throwaway SQLite database."""
    engine = _build_database(tmp_path)
    monkeypatch.setattr(cli, "_host_engine", lambda: engine)
    for name in (DISABLED_ENV_VAR, BATCH_ROWS_ENV_VAR, MAX_ROWS_ENV_VAR, MAX_LEAVES_ENV_VAR):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv(MIN_ROOT_FREE_GIB_ENV_VAR, raising=False)
    return engine


def _leaf_plan(
    *,
    truncated: bool = False,
    undated_partitions: tuple[str, ...] = (),
    applied: bool = False,
) -> CandleLeafPlan:
    """Build one rendered leaf plan for a CLI output assertion."""
    return CandleLeafPlan(
        cutoff_day=date(2024, 8, 28),
        days=(date(2024, 1, 1),),
        statements=("ALTER TABLE candles DETACH PARTITION candles_d20240101",),
        applied=applied,
        truncated=truncated,
        undated_partitions=undated_partitions,
    )


def _future_anchor() -> str:
    """Return a UTC anchor string the real clock has not reached yet."""
    return (datetime.now(UTC).date() + timedelta(days=1)).isoformat()


def _fake_usage(free_gib: float) -> SimpleNamespace:
    """Build a ``shutil.disk_usage`` stand-in with the given free space."""
    return SimpleNamespace(total=1000 * _GIB, used=(1000 - free_gib) * _GIB, free=free_gib * _GIB)


class TestPlanCommand:
    """The read-only planning command."""

    def test_reports_every_plane_and_never_deletes(self, cli_engine: Engine) -> None:
        """Both flat planes report a count; the real plane reports its mechanism."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(200)):
            result = runner.invoke(cli.candle_retention_app, ["plan", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert "flat_forex: retain=120d cutoff=2026-04-29 eligible=0" in result.output
        assert "flat_other: retain=7d cutoff=2026-08-20 eligible=1" in result.output
        assert "real: retain=730d cutoff=2024-08-27 eligible=leaf-detach" in result.output
        assert _surviving(cli_engine) == ["stale-flat"]

    def test_defaults_the_anchor_to_today(self, cli_engine: Engine) -> None:
        """Omitting --today anchors on the current UTC date."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(200)):
            result = runner.invoke(cli.candle_retention_app, ["plan"])
        assert result.exit_code == 0
        assert "anchor:" in result.output

    def test_a_bad_anchor_exits_nonzero(self, cli_engine: Engine) -> None:
        """An unparseable --today is an operator error, not a silent default."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(200)):
            result = runner.invoke(cli.candle_retention_app, ["plan", "--today", "not-a-date"])
        assert result.exit_code == 1

    def test_a_future_anchor_exits_nonzero(self, cli_engine: Engine) -> None:
        """Even the read-only command refuses a future anchor.

        Its output is what an operator reads before running ``--apply``,
        so a plan computed against a lying date is worse than no plan.
        """
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(200)):
            result = runner.invoke(cli.candle_retention_app, ["plan", "--today", _future_anchor()])
        assert result.exit_code == 1
        assert "future anchor" in result.output

    def test_a_past_anchor_is_accepted(self, cli_engine: Engine) -> None:
        """Replaying against an earlier date can only retain more, so it runs."""
        past = (datetime.now(UTC).date() - timedelta(days=30)).isoformat()
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(200)):
            result = runner.invoke(cli.candle_retention_app, ["plan", "--today", past])
        assert result.exit_code == 0
        assert f"anchor: {past}" in result.output


class TestSweepCommand:
    """The bounded flat-bar sweep."""

    def test_dry_run_is_the_default(self, cli_engine: Engine) -> None:
        """Without --apply nothing is deleted."""
        result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert "mode: dry-run" in result.output
        assert "budget exhausted: no" in result.output
        assert _surviving(cli_engine) == ["stale-flat"]

    def test_apply_deletes_the_stale_flat_bar(self, cli_engine: Engine) -> None:
        """--apply performs the physical delete and says so."""
        result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR, "--apply"])
        assert result.exit_code == 0
        assert "mode: applied" in result.output
        assert "flat_other: retain=7d cutoff=2026-08-20 eligible=1 deleted=1" in result.output
        assert _surviving(cli_engine) == []

    def test_the_kill_switch_refuses_a_mutation(
        self, cli_engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """CANDLE_RETENTION_DISABLED parks every applied run."""
        monkeypatch.setenv(DISABLED_ENV_VAR, "true")
        result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR, "--apply"])
        assert result.exit_code == 1
        assert _surviving(cli_engine) == ["stale-flat"]

    def test_the_kill_switch_still_allows_a_dry_run(
        self, cli_engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Planning stays available while mutations are parked."""
        monkeypatch.setenv(DISABLED_ENV_VAR, "1")
        result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR])
        assert result.exit_code == 0

    def test_env_bounds_are_honoured(
        self, cli_engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The batch and ceiling env vars reach the engine."""
        monkeypatch.setenv(BATCH_ROWS_ENV_VAR, "1")
        monkeypatch.setenv(MAX_ROWS_ENV_VAR, "1")
        result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR, "--apply"])
        assert result.exit_code == 0
        assert _surviving(cli_engine) == []

    def test_a_zero_bound_exits_nonzero(self, cli_engine: Engine) -> None:
        """An explicit zero bound is refused rather than silently defaulted."""
        result = runner.invoke(
            cli.candle_retention_app, ["sweep", "--today", _ANCHOR, "--batch-rows", "0"]
        )
        assert result.exit_code == 1

    def test_a_ceiling_at_the_backlog_reports_no_breach(self, cli_engine: Engine) -> None:
        """--max-rows equal to the backlog clears it without a breach."""
        result = runner.invoke(
            cli.candle_retention_app,
            ["sweep", "--today", _ANCHOR, "--max-rows", "1", "--batch-rows", "1", "--apply"],
        )
        assert result.exit_code == 0
        assert "budget exhausted: no" in result.output
        assert _surviving(cli_engine) == []

    def test_a_ceiling_below_the_backlog_reports_the_breach(self, cli_engine: Engine) -> None:
        """--max-rows under the backlog says so, so a cron can alarm on it.

        The fixture holds exactly one eligible row, so a ceiling of one
        is NOT a breach. Only a ceiling the plan actually exceeds is, and
        that is the state an operator needs to see: it means the nightly
        ceiling sits below the daily production rate and the backlog
        grows every night.
        """
        _insert_extra_stale_flats(cli_engine, count=2)
        result = runner.invoke(
            cli.candle_retention_app,
            ["sweep", "--today", _ANCHOR, "--max-rows", "1", "--batch-rows", "1"],
        )
        assert result.exit_code == 0
        assert "budget exhausted: YES" in result.output
        assert len(_surviving(cli_engine)) == 3

    def test_a_batch_above_the_parameter_ceiling_exits_nonzero(self, cli_engine: Engine) -> None:
        """An oversized batch refuses instead of failing mid-run."""
        result = runner.invoke(
            cli.candle_retention_app,
            [
                "sweep",
                "--today",
                _ANCHOR,
                "--batch-rows",
                str(MAX_SWEEP_BATCH_ROWS + 1),
                "--apply",
            ],
        )
        assert result.exit_code == 1
        assert f"must not exceed {MAX_SWEEP_BATCH_ROWS}" in result.output
        assert _surviving(cli_engine) == ["stale-flat"]

    def test_a_future_anchor_exits_nonzero_without_deleting(self, cli_engine: Engine) -> None:
        """--today ahead of the clock is refused, not obeyed.

        With --apply this is the single most destructive typo the command
        accepts: every cutoff moves forward by the amount the anchor
        lies, so a year-ahead date sweeps the entire flat corpus.
        """
        result = runner.invoke(
            cli.candle_retention_app,
            ["sweep", "--today", _future_anchor(), "--apply"],
        )
        assert result.exit_code == 1
        assert "future anchor" in result.output
        assert _surviving(cli_engine) == ["stale-flat"]

    def test_a_database_failure_is_reported_not_raised(self, cli_engine: Engine) -> None:
        """A driver error exits nonzero instead of printing a traceback.

        The runbook promises a refused connection "looks like nothing to
        do". It only does so if SQLAlchemy's own error class is caught.
        """
        failure = OperationalError("SELECT 1", {}, Exception("connection refused"))
        with patch.object(cli, "sweep_flat_candles", side_effect=failure):
            result = runner.invoke(cli.candle_retention_app, ["sweep", "--today", _ANCHOR])
        assert result.exit_code == 1
        assert "connection refused" in result.output


class TestDetachExpiredCommand:
    """The real-bar leaf tier."""

    def test_sqlite_is_refused(self, cli_engine: Engine) -> None:
        """Without PostgreSQL there is no leaf to detach."""
        result = runner.invoke(cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR])
        assert result.exit_code == 1
        assert "PostgreSQL" in result.output

    def test_the_kill_switch_refuses_a_mutation(
        self, cli_engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """CANDLE_RETENTION_DISABLED parks the DDL too."""
        monkeypatch.setenv(DISABLED_ENV_VAR, "yes")
        result = runner.invoke(
            cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR, "--apply"]
        )
        assert result.exit_code == 1
        assert DISABLED_ENV_VAR in result.output

    def test_renders_a_planned_detach(self, cli_engine: Engine) -> None:
        """A dry run prints the exact DDL the lifecycle module planned."""
        with patch.object(cli, "plan_expired_leaves", return_value=_leaf_plan()):
            result = runner.invoke(cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert "mode: dry-run" in result.output
        assert "expired leaves: 1" in result.output
        assert "candles_d20240101" in result.output
        assert "truncated" not in result.output
        assert "never expires" not in result.output

    def test_renders_an_applied_detach(self, cli_engine: Engine) -> None:
        """An applied run reports the executed DDL."""
        with patch.object(cli, "plan_expired_leaves", return_value=_leaf_plan(applied=True)):
            result = runner.invoke(
                cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR, "--apply"]
            )
        assert result.exit_code == 0
        assert "mode: applied" in result.output

    def test_a_truncated_pass_tells_the_operator_to_run_again(self, cli_engine: Engine) -> None:
        """A ceiling-bounded pass must not read as a completed backlog."""
        with patch.object(cli, "plan_expired_leaves", return_value=_leaf_plan(truncated=True)):
            result = runner.invoke(cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert "truncated: YES" in result.output

    def test_children_that_can_never_expire_are_named(self, cli_engine: Engine) -> None:
        """The 730-day horizon does not reach ``candles_legacy``, and it says so."""
        plan = _leaf_plan(undated_partitions=("candles_default", "candles_legacy"))
        with patch.object(cli, "plan_expired_leaves", return_value=plan):
            result = runner.invoke(cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert "never expires by this command: candles_default, candles_legacy" in result.output

    def test_the_leaf_ceiling_reaches_the_engine(self, cli_engine: Engine) -> None:
        """--max-leaves overrides the env default on the way through."""
        with patch.object(cli, "plan_expired_leaves", return_value=_leaf_plan()) as plan_mock:
            result = runner.invoke(
                cli.candle_retention_app,
                ["detach-expired", "--today", _ANCHOR, "--max-leaves", "3"],
            )
        assert result.exit_code == 0
        assert plan_mock.call_args.args[3] == 3

    def test_the_env_leaf_ceiling_is_honoured(
        self, cli_engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """CANDLE_RETENTION_MAX_LEAVES_PER_RUN reaches the engine too."""
        monkeypatch.setenv(MAX_LEAVES_ENV_VAR, "5")
        with patch.object(cli, "plan_expired_leaves", return_value=_leaf_plan()) as plan_mock:
            result = runner.invoke(cli.candle_retention_app, ["detach-expired", "--today", _ANCHOR])
        assert result.exit_code == 0
        assert plan_mock.call_args.args[3] == 5

    def test_a_future_anchor_exits_nonzero(self, cli_engine: Engine) -> None:
        """The DDL tier refuses a future --today before touching the catalog."""
        with patch.object(cli, "plan_expired_leaves") as plan_mock:
            result = runner.invoke(
                cli.candle_retention_app,
                ["detach-expired", "--today", _future_anchor(), "--apply"],
            )
        assert result.exit_code == 1
        assert "future anchor" in result.output
        assert plan_mock.call_count == 0


class TestFreeSpaceCommand:
    """The root free-space alarm."""

    def test_above_the_floor_exits_zero(self) -> None:
        """Healthy free space reports and succeeds."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(120)):
            result = runner.invoke(cli.candle_retention_app, ["free-space"])
        assert result.exit_code == 0
        assert "floor 50 GiB" in result.output

    def test_below_the_floor_exits_nonzero(self) -> None:
        """A breach exits nonzero so a cron wrapper cannot miss it."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(12)):
            result = runner.invoke(cli.candle_retention_app, ["free-space"])
        assert result.exit_code == 1
        assert "below the 50 GiB floor" in result.output

    def test_an_unreadable_mount_is_reported_not_alarmed(self) -> None:
        """An unreadable root reports unknown rather than a false alarm."""

        def raise_oserror(path: str) -> SimpleNamespace:
            """Simulate an unreadable mount point."""
            raise OSError("unreadable")

        with patch.object(cli.shutil, "disk_usage", raise_oserror):
            result = runner.invoke(cli.candle_retention_app, ["free-space"])
        assert result.exit_code == 0
        assert "root free: unknown" in result.output

    def test_an_explicit_floor_overrides_the_default(self) -> None:
        """--min-free-gib wins over the env default."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(30)):
            result = runner.invoke(cli.candle_retention_app, ["free-space", "--min-free-gib", "20"])
        assert result.exit_code == 0
        assert "floor 20 GiB" in result.output

    def test_the_env_floor_is_honoured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """CANDLE_RETENTION_MIN_ROOT_FREE_GIB moves the alarm point."""
        monkeypatch.setenv(MIN_ROOT_FREE_GIB_ENV_VAR, "300")
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(120)):
            result = runner.invoke(cli.candle_retention_app, ["free-space"])
        assert result.exit_code == 1
        assert "floor 300 GiB" in result.output

    @pytest.mark.parametrize("floor", ["0", "-5"])
    def test_a_non_positive_floor_override_is_refused(self, floor: str) -> None:
        """A flag typo must not be able to silence the disk alarm.

        The env path already falls back on a non-positive value, so
        without this refusal ``--min-free-gib 0`` would be the one way to
        make a full root filesystem exit zero — and it would read as a
        perfectly healthy cron line.
        """
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(1)):
            result = runner.invoke(
                cli.candle_retention_app, ["free-space", "--min-free-gib", floor]
            )
        assert result.exit_code == 1
        assert "min_free_gib must be positive" in result.output

    def test_a_non_positive_floor_is_refused_by_plan_too(self, cli_engine: Engine) -> None:
        """The same flag on the planning command refuses identically."""
        with patch.object(cli.shutil, "disk_usage", lambda path: _fake_usage(1)):
            result = runner.invoke(
                cli.candle_retention_app,
                ["plan", "--today", _ANCHOR, "--min-free-gib", "0"],
            )
        assert result.exit_code == 1
        assert "min_free_gib must be positive" in result.output


class TestHelpers:
    """Small helpers whose failure modes never surface through a command."""

    def test_leaf_policy_refuses_a_row_only_configuration(self) -> None:
        """A policy set without a leaf plane is a programming error."""
        policies = (
            CandlePlanePolicy(
                plane=CandlePlane.FLAT_OTHER,
                retain_days=7,
                mechanism=CandleRetentionMechanism.ROW_DELETE,
            ),
        )
        with pytest.raises(CandleRetentionError, match="leaf-detach"):
            cli._leaf_policy(policies)

    def test_disposing_no_engine_is_a_no_op(self) -> None:
        """An early refusal leaves no engine to dispose."""
        cli._dispose_engine(None)


class TestRootAppRegistration:
    """The command group must be reachable from the shipped CLI."""

    def test_candle_retention_is_registered(self) -> None:
        """``snapper candle-retention`` resolves on the root app."""
        result = runner.invoke(root_app, ["candle-retention", "--help"])
        assert result.exit_code == 0
        assert "detach-expired" in result.output
