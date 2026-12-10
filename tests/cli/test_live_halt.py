"""Verify the operator stop command output and exit status."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from snapper.application.trade.live_halt import LiveHaltCancelResult
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltSweepReport
from snapper.cli import live_halt
from snapper.cli.app import app
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.data.repository import SQLAlchemyRepository

_ARGS = ["stop-live-trading", "--operator", "desk", "--reason", "Manual stop"]


@pytest.mark.parametrize("outcome", ["requested", "failed"])
def test_cli_reports_each_cancel_and_its_status(
    outcome: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Show the durable stop and the cancellation result through the real CLI entry point.

    Given: A committed latch with a cancellation request or failure.
    When: An operator invokes the CLI stop.
    Then: The command reports the database, latch and cancel, and flags the failure.
    """
    row = LiveHaltCancelResult(
        target_command_public_id="target",
        client_order_id="client-id",
        exchange="kraken",
        instrument="BTC-EUR",
        target_status="accepted",
        cancel_command_public_id="cancel-id",
        cancel_status="created" if outcome == "requested" else "failed",
        cancel_error=None,
        attempt=1,
        outcome="requested" if outcome == "requested" else "failed",
    )
    report = LiveHaltSweepReport(LiveHaltState(True, "latch-id"), False, (row,))
    repository, cleanup = _patch_cli_dependencies(monkeypatch, AsyncMock(return_value=report))
    result = CliRunner().invoke(app, _ARGS)
    assert result.exit_code == int(outcome == "failed")
    assert "Live halt latched (latch-id)" in result.output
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
            LiveHaltSweepReport(LiveHaltState(True), False, (), "RuntimeError"),
            "Cancel sweep failed: RuntimeError",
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
    monkeypatch.setattr(live_halt, "commit_live_halt_write", commit)
    monkeypatch.setattr(live_halt, "dispose_repositories", cleanup)
    return repository, cleanup
