"""Operator CLI tests for the two-witness Kraken Spot loan receipt."""

import json
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
import typer
from click.testing import Result
from sqlalchemy.exc import SQLAlchemyError
from typer.testing import CliRunner

from snapper.cli import kraken_spot_loan_witness
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness

_WALLET = "00000000-0000-7000-8000-000000000001"
_CREDENTIAL = "00000000-0000-7000-8000-000000000a02"
_BASELINE = "00000000-0000-7000-8000-000000000a03"
_REVISION_STAMP = "2026-12-29T12:00:00Z"
_FIRST_STAMP = "2026-12-29T13:00:00.123456Z"
_SECOND_STAMP = "2026-12-29T13:01:00+00:00"
_ACCOUNT_HASH = "b" * 64
_CONFIRM = "--confirm-record-observation"


def _receipt() -> JsonObject:
    """Provide two different witnesses, with fields that must never appear in output."""
    return {
        "account_hash": _ACCOUNT_HASH,
        "witnesses": [
            {
                "witness_name": "Witness One",
                "witness_ref": "private/first",
                "observed_at": _FIRST_STAMP,
                "flexline_loans_absent": True,
                "onchain_loans_absent": True,
                "snapshot_digest": "a" * 64,
            },
            {
                "witness_name": "Witness Two",
                "witness_ref": "private/second",
                "observed_at": _SECOND_STAMP,
                "flexline_loans_absent": True,
                "onchain_loans_absent": True,
                "snapshot_digest": "c" * 64,
            },
        ],
    }


def _invoke(path: Path, *flags: str, revision_stamp: str = _REVISION_STAMP) -> Result:
    """Invoke the command with the configured repository replaced by the fixture."""
    app = typer.Typer()
    app.command()(kraken_spot_loan_witness.record_kraken_spot_loan_witness)
    return CliRunner().invoke(
        app,
        [
            "--wallet",
            _WALLET,
            "--credential",
            _CREDENTIAL.upper(),
            "--credential-timestamp",
            revision_stamp,
            "--evidence",
            str(path),
            *flags,
        ],
    )


def _inspect(revision_stamp: str = _REVISION_STAMP) -> Result:
    """Run the read-only CLI with no write authorization or evidence file."""
    app = typer.Typer()
    app.command()(kraken_spot_loan_witness.inspect_kraken_spot_loan_account)
    return CliRunner().invoke(
        app,
        [
            "--wallet",
            _WALLET,
            "--credential",
            _CREDENTIAL.upper(),
            "--credential-timestamp",
            revision_stamp,
        ],
    )


@pytest.fixture
def repository(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Avoid database connections during CLI tests and verify pool disposal."""
    repo = MagicMock(
        engine=MagicMock(dispose=AsyncMock()),
        record_kraken_spot_loan_witnesses=AsyncMock(return_value=_BASELINE.upper()),
        inspect_kraken_spot_loan_scope=AsyncMock(
            return_value=(_ACCOUNT_HASH, datetime.fromisoformat("2026-12-29T14:01:00+01:00"))
        ),
    )
    factory = MagicMock(return_value=repo)
    monkeypatch.setattr(kraken_spot_loan_witness, "configured_repository", factory)
    monkeypatch.setattr(
        kraken_spot_loan_witness,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url="postgresql+asyncpg://user:sample-private@local/snapper"),
    )
    return repo


def test_writes_exact_witnesses_and_prints_only_public_uuid(
    repository: MagicMock, tmp_path: Path
) -> None:
    """Pass only typed observations and the explicit revision to the configured repository."""
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(_receipt()), encoding="utf-8")
    result = _invoke(path, _CONFIRM)
    assert result.exit_code == 0, result.output
    assert result.stdout == f"{_BASELINE}\n"
    assert result.stderr == ""
    call = repository.record_kraken_spot_loan_witnesses.await_args
    assert call.args == (
        _WALLET,
        (_CREDENTIAL, datetime.fromisoformat(_REVISION_STAMP)),
        (
            MarginCashLoanWitness(
                witness_name="Witness One",
                witness_ref="private/first",
                account_hash=_ACCOUNT_HASH,
                observed_at=datetime.fromisoformat(_FIRST_STAMP),
                flexline_loans_absent=True,
                onchain_loans_absent=True,
                snapshot_digest="a" * 64,
            ),
            MarginCashLoanWitness(
                witness_name="Witness Two",
                witness_ref="private/second",
                account_hash=_ACCOUNT_HASH,
                observed_at=datetime.fromisoformat(_SECOND_STAMP),
                flexline_loans_absent=True,
                onchain_loans_absent=True,
                snapshot_digest="c" * 64,
            ),
        ),
    )
    assert call.kwargs["now"].tzinfo is UTC
    repository.record_kraken_spot_loan_witnesses.assert_awaited_once()
    repository.engine.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    ("flags", "revision_stamp", "reason"),
    [
        ((), _REVISION_STAMP, "Pass --confirm-record-observation"),
        ((_CONFIRM,), "2026-12-29T12:00:00", "timestamp in UTC"),
        ((_CONFIRM,), "2026-02-31T12:00:00Z", "timestamp in UTC"),
    ],
)
def test_refuses_unconfirmed_write_and_invalid_credential_time(
    repository: MagicMock, tmp_path: Path, flags: tuple[str, ...], revision_stamp: str, reason: str
) -> None:
    """Refuse before loading any credential, opening a connection, or attempting a write."""
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(_receipt()), encoding="utf-8")
    result = _invoke(path, *flags, revision_stamp=revision_stamp)
    assert result.exit_code == 1
    assert reason in result.stderr
    assert result.stdout == ""
    repository.record_kraken_spot_loan_witnesses.assert_not_awaited()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("witness_ref", "private/second"),
        ("witness_ref", "https://name:password@local/private"),
        ("witness_name", "Witness Two"),
        ("witness_name", "AA00 0000 0000 0000"),
        ("witness_name", 42),
        ("account", "AA00 0000 0000 0000"),
        ("snapshot_digest", "c" * 64),
        ("snapshot_digest", "F" * 64),
        ("flexline_loans_absent", False),
        ("onchain_loans_absent", 1),
        ("observed_at", "2026-12-29T13:00:00-03:00"),
    ],
)
def test_refuses_invalid_or_nonindependent_witness(
    repository: MagicMock, tmp_path: Path, field: str, value: JsonValue
) -> None:
    """Require both confirmations, valid digests, UTC timestamps, and independent identities."""
    path = tmp_path / "receipt.json"
    receipt = _receipt()
    witnesses = receipt["witnesses"]
    assert isinstance(witnesses, list) and isinstance(witnesses[0], dict)
    witnesses[0][field] = value
    path.write_text(json.dumps(receipt), encoding="utf-8")
    result = _invoke(path, _CONFIRM)
    assert result.exit_code == 1
    assert result.stderr == "Invalid Kraken Spot loan witness receipt.\n"
    assert result.stdout == ""
    repository.record_kraken_spot_loan_witnesses.assert_not_awaited()


@pytest.mark.parametrize(
    "raw",
    [
        b"\x89PNG\r\n\x1a\n",
        b"{ invalid json",
        b" " * 8193,
        b"[]",
        b'{"account_hash":"private","account_hash":"duplicate","witnesses":[]}',
        b'{"account_hash":"AA00 0000 0000 0000","witnesses":[]}',
        b'{"account_hash":"' + b"f" * 64 + b'","witnesses":[]}',
        b'{"account_hash":"' + b"f" * 64 + b'","witnesses":[null,null]}',
    ],
)
def test_refuses_invalid_receipt_without_echoing_file(
    repository: MagicMock, tmp_path: Path, raw: bytes
) -> None:
    """Refuse image bytes, oversized receipts, invalid JSON, and wrong root shape."""
    path = tmp_path / "receipt.json"
    path.write_bytes(raw)
    result = _invoke(path, _CONFIRM)
    assert result.exit_code == 1
    assert result.stderr == "Invalid Kraken Spot loan witness receipt.\n"
    assert result.stdout == ""
    repository.record_kraken_spot_loan_witnesses.assert_not_awaited()


@pytest.mark.parametrize(
    "error",
    [
        ValueError("private account"),
        RuntimeError("private receipt"),
        SQLAlchemyError("private SQL"),
    ],
)
def test_refuses_repository_failure_without_echoing_private_details(
    repository: MagicMock, tmp_path: Path, error: Exception
) -> None:
    """Report a generic refusal and dispose the connection pool on any expected write failure."""
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(_receipt()), encoding="utf-8")
    repository.record_kraken_spot_loan_witnesses.side_effect = error
    result = _invoke(path, _CONFIRM)
    assert result.exit_code == 1
    assert result.stdout == ""
    assert (
        result.stderr
        == "The Kraken Spot loan witness receipt could not be recorded for the configured account.\n"
    )
    repository.engine.dispose.assert_awaited_once()


def test_inspect_prints_only_digest_and_utc_receipt(repository: MagicMock) -> None:
    """Verify the credential scope and canonical UTC output without performing any write."""
    result = _inspect()
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "account_hash": _ACCOUNT_HASH,
        "receipt_at": _SECOND_STAMP,
    }
    assert result.stderr == ""
    call = repository.inspect_kraken_spot_loan_scope.await_args
    assert call.args == (_WALLET, (_CREDENTIAL, datetime.fromisoformat(_REVISION_STAMP)))
    assert call.kwargs["now"].tzinfo is UTC
    repository.inspect_kraken_spot_loan_scope.assert_awaited_once()
    repository.record_kraken_spot_loan_witnesses.assert_not_awaited()
    repository.engine.dispose.assert_awaited_once()


def test_inspect_refuses_naive_credential_timestamp_before_using_repository(
    repository: MagicMock,
) -> None:
    """Require the exact expected credential timestamp to be an explicit UTC instant."""
    result = _inspect("2026-12-29T12:00:00")
    assert result.exit_code == 1
    assert result.stdout == ""
    assert "timestamp in UTC" in result.stderr
    repository.inspect_kraken_spot_loan_scope.assert_not_awaited()
    repository.engine.dispose.assert_not_awaited()


@pytest.mark.parametrize(
    "answer",
    [
        ("AA00 0000 0000 0000", datetime.fromisoformat(_SECOND_STAMP)),
        (_ACCOUNT_HASH.upper(), datetime.fromisoformat(_SECOND_STAMP)),
        (None, datetime.fromisoformat(_SECOND_STAMP)),
        (_ACCOUNT_HASH, "private text"),
        (_ACCOUNT_HASH, datetime(2026, 12, 29, 13, 1)),
        None,
    ],
)
def test_inspect_refuses_noncanonical_results(repository: MagicMock, answer: object) -> None:
    """Ensure malformed repository results cannot print an account ID or unknown timestamp."""
    repository.inspect_kraken_spot_loan_scope.return_value = answer
    result = _inspect()
    assert result.exit_code == 1
    assert result.stdout == ""
    assert (
        result.stderr
        == "The Kraken Spot loan account could not be inspected for the configured credential.\n"
    )
    repository.engine.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    "error", [RuntimeError("private account details"), SQLAlchemyError("private SQL details")]
)
def test_inspect_redacts_repository_failures(repository: MagicMock, error: Exception) -> None:
    """Report one safe refusal and close the pool when the configured read fails."""
    repository.inspect_kraken_spot_loan_scope.side_effect = error
    result = _inspect()
    assert result.exit_code == 1
    assert result.stdout == ""
    assert (
        result.stderr
        == "The Kraken Spot loan account could not be inspected for the configured credential.\n"
    )
    repository.engine.dispose.assert_awaited_once()
