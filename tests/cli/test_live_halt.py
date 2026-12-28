"""Verify the operator stop command output and exit status."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.application.trade.live_halt_sweep import CancelOutcome
from snapper.application.trade.live_halt_sweep import LiveHaltCancelResult
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.cli import live_halt
from snapper.cli.app import app
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.data.repository import SQLAlchemyRepository

_ARGS = ["stop-live-trading", "--operator", "desk", "--reason", "Manual stop"]


_STATE = LiveHaltState(
    latched=True,
    episode_id="episode-id",
    reason="Manual stop",
    actor_kind="operator",
    actor="desk",
    latched_at=datetime.now(UTC),
    changed_at=datetime.now(UTC),
)


@pytest.mark.parametrize(
    ("outcome", "exit_code"),
    [("requested", 0), ("pending", 0), ("failed", 1), ("unrequested", 1)],
)
def test_cli_reports_each_cancel_and_its_status(
    outcome: CancelOutcome, exit_code: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Show the stop and each cancel, and fail only when a cancel needs attention.

    Given: A committed latch whose cancel is new, in flight, refused or missing.
    When: An operator invokes the CLI stop.
    Then: A cancel in flight is no error, while a refused or missing one is.
    """
    row = LiveHaltCancelResult(
        target_command_public_id="target",
        client_order_id="client-id",
        exchange="kraken",
        instrument="BTC-EUR",
        target_status="accepted",
        cancel_command_public_id="cancel-id",
        cancel_status=None,
        cancel_error=None,
        attempt=1,
        outcome=outcome,
    )
    report = LiveHaltSweepReport(_STATE, False, (row,))
    repository, cleanup = _patch_cli_dependencies(monkeypatch, AsyncMock(return_value=report))
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == exit_code
    assert "Live halt latched (episode episode-id)" in result.output
    assert f"kraken client-id: {outcome}" in result.output
    assert "database=snapper_test" in result.output
    assert "fake-secret" not in result.output
    repository.assert_called_once()
    cleanup.assert_awaited_once()


@pytest.mark.parametrize(
    ("error", "report", "message"),
    [
        (LiveHaltRequestError("invalid", "Bad input"), None, "invalid: Bad input"),
        (RuntimeError("fake-secret"), None, "Could not commit live halt: RuntimeError"),
        (
            None,
            LiveHaltSweepReport(_STATE, False, (), "RuntimeError"),
            "the cancel sweep failed: RuntimeError",
        ),
    ],
)
def test_cli_nonzero_on_refusal_or_sweep_failure(
    error: Exception | None,
    report: LiveHaltSweepReport | None,
    message: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return a safe nonzero exit on a failed request or a failed sweep.

    Given: Validation, database, or cancellation fails.
    When: The operator issues a stop.
    Then: The CLI explains the failure and releases the repository.
    """
    _, cleanup = _patch_cli_dependencies(
        monkeypatch, AsyncMock(return_value=report, side_effect=error)
    )
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == 1
    assert message in result.output
    assert "fake-secret" not in result.output
    cleanup.assert_awaited_once()


def _patch_cli_dependencies(
    monkeypatch: pytest.MonkeyPatch, commit: AsyncMock
) -> tuple[MagicMock, AsyncMock]:
    """Inject a fake live configuration and intercept the CLI write and cleanup."""
    db_url = "postgresql+asyncpg://test:fake-secret@localhost/snapper_test"
    bootstrap = MagicMock(spec=BootstrapSettingsLoader, db_url=db_url)
    repository = MagicMock(return_value=MagicMock(spec=SQLAlchemyRepository))
    cleanup = AsyncMock()
    monkeypatch.setattr(live_halt, "get_bootstrap_settings", lambda: bootstrap)
    monkeypatch.setattr(live_halt, "get_repository", repository)
    monkeypatch.setattr(live_halt, "commit_stop", commit)
    monkeypatch.setattr(live_halt, "dispose_repositories", cleanup)
    return repository, cleanup


def test_cli_reports_flat_position_projection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Show an explicit flat result to the operator.

    Given: The live projection read succeeded with no open positions.
    When: The operator runs the stop command.
    Then: The command distinguishes a flat account from a failed read.
    """
    report = LiveHaltSweepReport(_STATE, False, (), protection=HaltProtection("known", (), ()))
    _patch_cli_dependencies(monkeypatch, AsyncMock(return_value=report))
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == 0
    assert "Open positions: none" in result.output
    assert "Open positions: unknown" not in result.output
    assert "could not be read" not in result.output


def test_cli_says_when_details_could_not_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explain an unknown outcome that only comes from a failed read.

    Given: A committed stop whose details could not be read.
    When: The operator runs the stop command.
    Then: The command succeeds and says that the stop is set and some details are missing.
    """
    report = LiveHaltSweepReport(_STATE, False, (), protection=IncompleteHaltProtection())
    _patch_cli_dependencies(monkeypatch, AsyncMock(return_value=report))
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == 0
    assert "Some details could not be read. The stop itself is set." in result.output
    assert "Open positions: unknown" in result.output


def test_cli_shows_confirmed_protection_and_positions(monkeypatch: pytest.MonkeyPatch) -> None:
    """Print the protection and position details from the stop.

    Given: A halt report with confirmed protective cancels and an open position.
    When: The operator runs the stop command.
    Then: The output identifies each cancelled order and the position side and quantity.
    """
    protection = HaltProtection(
        "known",
        (
            HaltProtectiveCancel(
                "wallet", "kraken", "BTC-EUR", None, "venue-id", "stop-loss", True
            ),
            HaltProtectiveCancel(
                "wallet", "kraken", "BTC-EUR", "profit", "id", "take-profit", False
            ),
        ),
        (HaltOpenPosition("wallet", "BTC-EUR", "long", 2.5),),
    )
    report = LiveHaltSweepReport(_STATE, False, (), protection=protection)
    _patch_cli_dependencies(monkeypatch, AsyncMock(return_value=report))
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == 0
    assert "stop-loss reduce-only (venue-id)" in result.output
    assert "take-profit (profit)" in result.output
    assert "Open position: wallet BTC-EUR long 2.5" in result.output
