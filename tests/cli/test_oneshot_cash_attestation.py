"""Operator CLI coverage for the Kraken cash attestation."""

from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from click.testing import Result
from sqlalchemy.exc import SQLAlchemyError
from typer.testing import CliRunner

from snapper.application.oneshot_roundtrip.cash_attestation import CashAttestationRefusedError
from snapper.cli import oneshot_cash_attestation
from snapper.cli.app import app

_WALLET = "00000000-0000-7000-8000-000000000001"
_CREDENTIAL = "00000000-0000-7000-8000-000000000a02"
_STAMP = "2026-11-30T12:00:00+00:00"
_CONFIRM = "--confirm-margin-and-borrow-disabled"


def _invoke(stamp: str, *arguments: str) -> Result:
    """Run the registered command for the test wallet and expected revision."""
    return CliRunner().invoke(
        app,
        [
            "oneshot-attest-cash",
            "--wallet",
            _WALLET,
            "--credential",
            _CREDENTIAL.upper(),
            "--credential-timestamp",
            stamp,
            *arguments,
        ],
    )


@pytest.fixture
def writer(monkeypatch: pytest.MonkeyPatch) -> tuple[AsyncMock, MagicMock]:
    """Replace the configured database and the attestation service."""
    write = AsyncMock()
    repository = MagicMock(engine=MagicMock(dispose=AsyncMock()))
    monkeypatch.setattr(oneshot_cash_attestation, "attest_cash_credential", write)
    monkeypatch.setattr(
        oneshot_cash_attestation, "configured_repository", lambda *_args, **_kwargs: repository
    )
    monkeypatch.setattr(
        oneshot_cash_attestation,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url="postgresql+asyncpg://user:example@local/snapper"),
    )
    return write, repository


@pytest.mark.parametrize(
    ("stamp", "arguments", "reason"),
    [
        (_STAMP, (), _CONFIRM),
        ("bad-time", (_CONFIRM,), "explicit offset"),
        ("2026-11-30T12:00:00", (_CONFIRM,), "explicit offset"),
    ],
)
def test_refuses_missing_confirmation_or_unqualified_revision(
    writer: tuple[AsyncMock, MagicMock], stamp: str, arguments: tuple[str, ...], reason: str
) -> None:
    """Require a confirmed review and an explicitly offset revision timestamp.

    Given: An unconfirmed attestation or an unusable credential timestamp.
    When: The configured CLI is invoked.
    Then: It refuses before calling the attestation writer.
    """
    result = _invoke(stamp, *arguments)
    assert result.exit_code == 1
    assert reason in result.stderr
    writer[0].assert_not_awaited()


def test_records_expected_revision_and_names_target(writer: tuple[AsyncMock, MagicMock]) -> None:
    """Write the canonical revision and show a credential-free receipt.

    Given: A configured database, a credential revision, and operator confirmation.
    When: The attestation command runs.
    Then: It writes canonical public IDs, prints the target identity, and closes the pool.
    """
    result = _invoke(_STAMP, _CONFIRM)
    write, repository = writer
    assert result.exit_code == 0, result.output
    assert "host=local database=snapper" in result.stdout
    assert "example" not in result.output
    assert "attestation recorded" in result.stdout
    write.assert_awaited_once()
    assert write.await_args is not None
    actual_repo, wallet, revision, now = write.await_args.args
    assert actual_repo is repository
    assert wallet == _WALLET
    assert revision == (_CREDENTIAL, datetime.fromisoformat(_STAMP))
    assert now.tzinfo is UTC
    repository.engine.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (CashAttestationRefusedError("revision is not loaded"), "revision is not loaded"),
        (SQLAlchemyError("private diagnostic"), "could not be written"),
    ],
)
def test_write_failures_preserve_refusal_and_close_repository(
    writer: tuple[AsyncMock, MagicMock], failure: ValueError | SQLAlchemyError, message: str
) -> None:
    """Exit with a bounded diagnostic and close the connection pool.

    Given: A configured writer that refuses the revision or encounters a database error.
    When: The operator confirms the attestation.
    Then: The CLI exits with a safe diagnostic and closes the pool.
    """
    write, repository = writer
    write.side_effect = failure
    result = _invoke(_STAMP, _CONFIRM)
    assert result.exit_code == 1
    assert message in result.stderr
    assert "private diagnostic" not in result.output
    repository.engine.dispose.assert_awaited_once()
