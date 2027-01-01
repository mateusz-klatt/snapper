"""Verify the interactive paper setup command without opening a database."""

from unittest.mock import Mock

import pytest
from sqlalchemy.exc import SQLAlchemyError
from typer.testing import CliRunner

from snapper.cli import app as cli

_PASSWORD = "Synthetic-Paper-42!"
_CONFIRMED = f"{_PASSWORD}\n{_PASSWORD}\n"


@pytest.fixture
def setup_paper(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Record setup calls at the boundary between the CLI and the database."""
    setup = Mock(return_value=None)
    monkeypatch.setattr(cli, "run_paper_setup", setup)
    return setup


def test_init_paper_forwards_confirmed_password_once(setup_paper: Mock) -> None:
    """Pass the operator's confirmed password to paper setup.

    Given two matching interactive entries.
    When the operator invokes init-paper.
    Then setup receives the password once and neither prompt echoes it.
    """
    result = CliRunner().invoke(cli.app, ["init-paper"], input=_CONFIRMED)

    assert result.exit_code == 0
    setup_paper.assert_called_once_with(_PASSWORD)
    assert "Live trading is halted" in result.stdout
    assert _PASSWORD not in result.stdout + result.stderr


@pytest.mark.parametrize("confirmation", ["", f"{_PASSWORD}\n", f"{_PASSWORD}\nOther-Entry-53!\n"])
def test_init_paper_requires_matching_input(setup_paper: Mock, confirmation: str) -> None:
    """Prevent initialization without a confirmed password.

    Given missing, incomplete or mismatched interactive input.
    When the input stream ends.
    Then the command fails without exposing either entry or calling setup.
    """
    result = CliRunner().invoke(cli.app, ["init-paper"], input=confirmation, catch_exceptions=False)

    assert result.exit_code == 1
    setup_paper.assert_not_called()
    for entry in confirmation.splitlines():
        assert entry not in result.stdout + result.stderr


@pytest.mark.parametrize("args", [["--password", "example"], ["example"]])
def test_init_paper_rejects_plaintext_arguments(setup_paper: Mock, args: list[str]) -> None:
    """Keep passwords out of the command's supported arguments.

    Given a value passed by flag or as a positional argument.
    When the command parses its arguments.
    Then parsing fails before setup can start.
    """
    result = CliRunner().invoke(cli.app, ["init-paper", *args], input=_CONFIRMED)

    assert result.exit_code == 2
    setup_paper.assert_not_called()


@pytest.mark.parametrize("reason", ["Database already initialized", "Password too short"])
def test_init_paper_reports_setup_refusal(setup_paper: Mock, reason: str) -> None:
    """Explain a refused setup without disclosing the supplied password.

    Given a setup service that rejects the database state or password.
    When the operator confirms the password.
    Then the CLI reports the reason and exits with status one.
    """
    setup_paper.side_effect = ValueError(reason)

    result = CliRunner().invoke(cli.app, ["init-paper"], input=_CONFIRMED, catch_exceptions=False)

    assert result.exit_code == 1
    setup_paper.assert_called_once_with(_PASSWORD)
    assert reason in result.stderr
    assert _PASSWORD not in result.stdout + result.stderr


def test_init_paper_redacts_database_errors(setup_paper: Mock) -> None:
    """Keep database credentials private while explaining the recovery step.

    Given a database error containing a synthetic connection password.
    When the operator confirms the admin password.
    Then the CLI suggests db-init and exits with status one without exposing either secret.
    """
    database_password = "Synthetic-Database-97!"
    setup_paper.side_effect = SQLAlchemyError(
        f"Connection failed with password={database_password}"
    )

    result = CliRunner().invoke(cli.app, ["init-paper"], input=_CONFIRMED, catch_exceptions=False)

    assert result.exit_code == 1
    setup_paper.assert_called_once_with(_PASSWORD)
    assert "db-init" in result.stderr
    assert database_password not in result.stdout + result.stderr
    assert _PASSWORD not in result.stdout + result.stderr
