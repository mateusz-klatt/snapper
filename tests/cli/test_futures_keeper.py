"""Exercise the commands for the futures target keeper against an isolated SQLite file."""

import asyncio
import json
import re
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import UUID
from uuid import uuid7

import pytest
from typer.testing import CliRunner

from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.services.settings import SettingsService
from snapper.cli import futures_keeper
from snapper.cli.app import app
from snapper.core.json_types import JsonObject
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.models import User
from snapper.data.repository import SQLAlchemyRepository

_FLAT = ["futures-keeper", "flat", "--instrument", "ETH-USD-PERP", "--mode", "dry_run"]
_TEST = ["futures-keeper", "test-target", "--instrument", "ETH-USD-PERP", "--side", "buy"]
_TRIP_TIMESTAMP = "2026-12-30T09:00:00+00:00"
_RESET = ["futures-keeper", "reset-loss"]
_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"


async def _prepare(url: str) -> None:
    """Create an empty database with an administrator and two users that may not steer."""
    repository = SQLAlchemyRepository(url)
    try:
        await repository.create_all()
        now = datetime.now(UTC)
        async with repository.session() as session:
            for role in ("admin", "ai_delegate", "unknown"):
                session.add(
                    User(
                        username=role,
                        password_hash="unused",
                        role=role,
                        created_at=now,
                        timestamp=now,
                        session_id=str(uuid7()),
                        sequence_id=1,
                    )
                )
            await session.commit()
    finally:
        await repository.engine.dispose()


@pytest.fixture(autouse=True)
def database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Point the commands at a fresh database."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'keeper.db').as_posix()}"
    asyncio.run(_prepare(url))
    bootstrap = MagicMock(db_url=url, zmq_broker_xsub="tcp://127.0.0.1:9")
    monkeypatch.setattr(futures_keeper, "get_bootstrap_settings", lambda: bootstrap)
    SettingsService.clear_instance()
    yield url
    SettingsService.clear_instance()


def _status() -> JsonObject:
    """Read the status, showing why the command failed if it did (snapper#1109)."""
    result = CliRunner().invoke(app, ["futures-keeper", "status"])
    assert result.exit_code == 0, (result.stderr, result.exception)
    return cast(JsonObject, json.loads(result.stdout))


def test_status_prints_json_only_on_stdout() -> None:
    """Show the state of a platform without any setting.

    Given: A database in which nobody has set up the keeper.
    When: An operator asks for the status.
    Then: Stdout is one JSON document with the switch off, and stderr names the database.
    """
    result = CliRunner().invoke(app, ["futures-keeper", "status"])
    assert result.exit_code == 0
    shown = json.loads(result.stdout)
    assert shown["switch"] == "off"
    assert shown["live_obstacle"] == "the switch is off"
    assert shown["contracts"] == []
    assert shown["loss_guard"]["scope"] == "wallet_and_mode"
    assert shown["loss_guard"]["currency"] == "USD"
    assert shown["loss_guard"]["funding_included"] is False
    assert "Target database dialect=sqlite" in result.stderr


def test_flat_stores_the_request() -> None:
    """Pass the request on, also when nothing is open.

    Given: No position.
    When: An administrator asks for none.
    Then: The command says so, and the next status shows who asked for what.
    """
    result = CliRunner().invoke(app, [*_FLAT, "--operator", " admin "])
    assert (result.exit_code, result.stdout) == (0, "Nothing was open.\n")
    request = _status()["last_rehearsal"]
    assert isinstance(request, dict)
    assert (request["mode"], request["side"], request["size"]) == ("dry_run", None, None)
    assert str(UUID(str(request["asked_by"]))) == request["asked_by"]


@pytest.mark.parametrize("operator", ["ai_delegate", "unknown", "nobody"])
def test_only_an_administrator_may_ask(operator: str) -> None:
    """Refuse everybody who may not reset the live halt.

    Given: A delegate, a user with an unknown role, and a name that doesn't exist.
    When: One of them asks for no position.
    Then: The command fails and stores nothing.
    """
    result = CliRunner().invoke(app, [*_FLAT, "--operator", operator])
    assert result.exit_code == 1
    assert "must be an active administrator" in result.stderr
    assert _status()["last_request"] is None
    assert _status()["last_rehearsal"] is None


@pytest.mark.parametrize("mode", ["live", "dry_run"])
def test_reset_loss_audits_the_one_requested_scope(
    mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pass only the canonical requested scope and the resolved administrator.

    Given: The authenticated admin supplies one wallet, mode, and reason.
    When: The CLI dispatches an explicit reset.
    Then: The desk receives one scoped call with the admin public ID and trimmed reason.
    """
    reset = AsyncMock(return_value="Loss guard reset.")
    monkeypatch.setattr(KeeperDesk, "reset_loss", reset)
    result = CliRunner().invoke(
        app,
        [
            *_RESET,
            "--wallet",
            _WALLET.upper(),
            "--mode",
            mode,
            "--operator",
            " admin ",
            "--reason",
            "  verified flat  ",
            "--expected-trip",
            _TRIP_TIMESTAMP,
        ],
    )
    assert (result.exit_code, result.stdout) == (0, "Loss guard reset.\n")
    call = reset.await_args
    assert call is not None
    wallet, passed_mode, request = call.args
    assert (wallet, passed_mode) == (_WALLET, mode)
    assert request.reason == "verified flat"
    assert request.expected_trip_at == datetime.fromisoformat(_TRIP_TIMESTAMP)
    operator = request.operator_public_id
    assert str(UUID(operator)) == operator
    assert "Target database dialect=sqlite" in result.stderr


@pytest.mark.parametrize("operator", ["ai_delegate", "unknown", "nobody"])
def test_reset_loss_requires_existing_authorized_admin(
    operator: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a reset request from an unauthorized identity.

    Given: An unknown operator, an AI delegate, or a stale unsupported role.
    When: The caller requests a keeper loss reset.
    Then: The permission check rejects the command before the desk acts.
    """
    reset = AsyncMock()
    monkeypatch.setattr(KeeperDesk, "reset_loss", reset)
    result = CliRunner().invoke(
        app,
        [
            *_RESET,
            "--wallet",
            _WALLET,
            "--mode",
            "live",
            "--operator",
            operator,
            "--reason",
            "verified flat",
            "--expected-trip",
            _TRIP_TIMESTAMP,
        ],
    )
    assert result.exit_code == 1
    assert "must be an active administrator" in result.stderr
    reset.assert_not_awaited()


def _plain_error(text: str) -> str:
    """Strip ANSI styling and join lines wrapped inside Rich's error panel."""
    unstyled = re.sub(r"\x1b\[[0-9;]*m", "", text)
    return " ".join(unstyled.replace("│", "").split())


@pytest.mark.parametrize(
    ("wallet", "mode", "reason", "message"),
    [
        ("bad-wallet", "live", "verified", "valid UUID"),
        (_WALLET, "off", "verified", "mode must be live or dry_run"),
        (_WALLET, "live", "  ", "nonempty reset reason is required"),
    ],
)
def test_invalid_reset_scope_is_refused_before_opening_database(
    wallet: str, mode: str, reason: str, message: str
) -> None:
    """Validate the scope and audit reason before reading the configured database.

    Given: An invalid wallet UUID, mode, or blank reason.
    When: The CLI receives a reset command.
    Then: It refuses the request before a database connection is used.
    """
    result = CliRunner().invoke(
        app,
        [*_RESET, "--wallet", wallet, "--mode", mode, "--operator", "admin", "--reason", reason],
    )
    assert result.exit_code != 0
    error = _plain_error(result.stderr)
    assert message.strip() in error
    assert "Target database" not in error


@pytest.mark.parametrize(("flags", "mode"), [([], "dry_run"), (["--confirm-real-money"], "live")])
def test_test_is_only_played_without_the_confirmation(
    flags: list[str], mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send real orders only if the operator says so.

    Given: The same test with and without the confirmation.
    When: An administrator asks for it.
    Then: Only the confirmed one is live.
    """
    asked: list[KeeperRequest] = []

    async def start_test(self: KeeperDesk, request: KeeperRequest) -> str:
        """Remember the request."""
        asked.append(request)
        return "The test holds"

    monkeypatch.setattr(KeeperDesk, "start_test", start_test)
    result = CliRunner().invoke(app, [*_TEST, "--size", "0.005", "--operator", "admin", *flags])
    assert (result.exit_code, result.stdout) == (0, "The test holds\n")
    [request] = asked
    assert (request.mode, request.side, str(request.size)) == (mode, TradeSideEnum.BUY, "0.005")


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        ([*_TEST, "--size", "much", "--operator", "admin"], "valid decimal"),
        ([*_TEST, "--size", "-1", "--operator", "admin"], "greater than 0"),
        ([*_TEST, "--size", "NaN", "--operator", "admin"], "refused: "),
        ([*_TEST[:-1], "up", "--size", "1", "--operator", "admin"], "refused: "),
        ([*_FLAT[:-1], "on", "--operator", "admin"], "refused: "),
        ([*_FLAT[:3], "DOGE", *_FLAT[4:], "--operator", "admin"], "not a contract"),
    ],
)
def test_request_that_the_loop_cannot_read_is_refused(arguments: list[str], message: str) -> None:
    """Refuse a request that the loop would only report as a wrong setting.

    Given: A size, a side, a mode or a contract that doesn't exist.
    When: An operator asks for it.
    Then: The command fails before it touches the database.
    """
    result = CliRunner().invoke(app, arguments)
    assert result.exit_code == 1
    error = _plain_error(result.stderr)
    assert message.strip() in error
    assert "Target database" not in error


def test_test_that_cannot_begin_fails() -> None:
    """Return an error status when the loop would not begin the test.

    Given: A platform whose switch is off.
    When: An administrator asks for a test.
    Then: The command fails and names what is missing.
    """
    result = CliRunner().invoke(app, [*_TEST, "--size", "0.005", "--operator", "admin"])
    assert result.exit_code == 1
    assert "Nothing was asked for: the switch is off" in result.stderr


def test_unexpected_error_shows_no_details(monkeypatch: pytest.MonkeyPatch) -> None:
    """Name only the kind of an error, because its text can hold anything.

    Given: A database that fails.
    When: An operator asks for the status.
    Then: The command fails without the text of the error.
    """

    async def fail(self: SettingsService, key: str) -> None:
        """Fail with a text that must not be shown."""
        raise RuntimeError(f"fake-secret {key} {FUTURES_KEEPER_REQUEST}")

    monkeypatch.setattr(SettingsService, "get_setting_fresh", fail)
    result = CliRunner().invoke(app, ["futures-keeper", "status"])
    assert result.exit_code == 1
    assert "Could not complete the futures keeper command: RuntimeError" in result.stderr
    assert "fake-secret" not in result.output


def test_reset_names_a_trip_and_explicit_finished_round(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass the loss trip and accepted round from status into one audited command.

    Given: An operator naming the trip timestamp and a finished round UUID.
    When: The CLI sends the reset to the keeper desk.
    Then: The desk receives those exact targets with the operator's reason.
    """
    round_id = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
    reset = AsyncMock(return_value="Loss guard reset.")
    monkeypatch.setattr(KeeperDesk, "reset_loss", reset)
    result = CliRunner().invoke(
        app,
        [
            *_RESET,
            "--wallet",
            _WALLET,
            "--mode",
            "live",
            "--operator",
            "admin",
            "--reason",
            "Reviewed Kraken history",
            "--expected-trip",
            _TRIP_TIMESTAMP,
            "--accept-round",
            round_id,
        ],
    )
    assert result.exit_code == 0
    call = reset.await_args
    assert call is not None
    request = call.args[2]
    assert isinstance(request, KeeperLossResetRequest)
    assert request.expected_trip_at == datetime.fromisoformat(_TRIP_TIMESTAMP)
    assert request.accept_unknown_rounds == (round_id,)


@pytest.mark.parametrize(
    ("targets", "message"),
    [
        ([], "name the active trip"),
        (["--expected-trip", "not-a-trip"], "use the ISO timestamp"),
        (["--expected-trip", _WALLET], "use the ISO timestamp"),
        (["--accept-round", _TRIP_TIMESTAMP], "Invalid value for '--accept-round'"),
        (["--expected-trip", "2026-12-30T09:00:00"], "must include its timezone"),
        (
            ["--expected-trip", _TRIP_TIMESTAMP, "--expected-trip", _TRIP_TIMESTAMP],
            "only one expected trip",
        ),
    ],
)
def test_reset_refuses_missing_or_ambiguous_targets(targets: list[str], message: str) -> None:
    """Check that the reset always names valid and unambiguous evidence.

    Given: A missing, malformed, naive or repeated trip target.
    When: The operator submits the reset command.
    Then: The CLI refuses before connecting to the database.
    """
    result = CliRunner().invoke(
        app,
        [
            *_RESET,
            "--wallet",
            _WALLET,
            "--mode",
            "live",
            "--operator",
            "admin",
            "--reason",
            "Reviewed Kraken history",
            *targets,
        ],
    )
    assert result.exit_code != 0
    error = _plain_error(result.stderr)
    assert message.strip() in error
    assert "Target database" not in error


def test_live_cli_forwards_idempotency_key_and_reference_price(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pass explicit idempotency key and USD reference price through to ``KeeperDesk``.

    Given:
        Live ``test-target`` and ``flat`` CLI invocations with explicit idempotency keys
        and a positive USD reference price, plus invalid reference-price / flag inputs.
    When:
        The Typer CLI parses and dispatches each command.
    Then:
        Valid arguments reach ``KeeperDesk`` intact and invalid flags fail before DB access.
    """
    seen_open: list[tuple[str | None, object]] = []
    seen_close: list[str | None] = []

    async def start_test(
        self: KeeperDesk,
        request: KeeperRequest,
        *,
        idempotency_key: str | None = None,
        reference_price: object = None,
    ) -> str:
        """Capture forwarded live open arguments."""
        seen_open.append((idempotency_key, reference_price))
        return "The test holds"

    async def close(
        self: KeeperDesk, request: KeeperRequest, *, idempotency_key: str | None = None
    ) -> str:
        """Capture forwarded live close arguments."""
        seen_close.append(idempotency_key)
        return "The position is closed."

    monkeypatch.setattr(KeeperDesk, "start_test", start_test)
    monkeypatch.setattr(KeeperDesk, "close", close)
    ok_open = CliRunner().invoke(
        app,
        [
            *_TEST,
            "--size",
            "0.005",
            "--operator",
            "admin",
            "--confirm-real-money",
            "--idempotency-key",
            "open-key-1",
            "--reference-price",
            "2000.5",
        ],
    )
    assert (ok_open.exit_code, ok_open.stdout) == (0, "The test holds\n")
    assert seen_open == [("open-key-1", seen_open[0][1])]
    assert str(seen_open[0][1]) == "2000.5"

    ok_close = CliRunner().invoke(
        app,
        [
            "futures-keeper",
            "flat",
            "--instrument",
            "ETH-USD-PERP",
            "--mode",
            "live",
            "--operator",
            "admin",
            "--idempotency-key",
            "close-key-1",
        ],
    )
    assert (ok_close.exit_code, ok_close.stdout) == (0, "The position is closed.\n")
    assert seen_close == ["close-key-1"]

    for bad_args, expected in (
        (
            [*_TEST, "--size", "0.005", "--operator", "admin", "--reference-price", "abc"],
            "valid decimal",
        ),
        (
            [*_TEST, "--size", "0.005", "--operator", "admin", "--reference-price", "0"],
            "greater than 0",
        ),
        (
            [*_TEST, "--size", "0.005", "--operator", "admin", "--reference-price", "NaN"],
            "greater than 0",
        ),
        (["futures-keeper", "test-target", "--unknown-flag"], "refused: "),
        (
            [
                *_TEST,
                "--size",
                "0.005",
                "--operator",
                "admin",
                "--confirm-real-money",
                "--idempotency-key",
                "",
            ],
            "non-blank",
        ),
        (
            [
                *_TEST,
                "--size",
                "0.005",
                "--operator",
                "admin",
                "--confirm-real-money",
                "--idempotency-key",
                "   ",
            ],
            "non-blank",
        ),
        (
            [
                "futures-keeper",
                "flat",
                "--instrument",
                "ETH-USD-PERP",
                "--mode",
                "live",
                "--operator",
                "admin",
                "--idempotency-key",
                "",
            ],
            "non-blank",
        ),
        (
            [
                "futures-keeper",
                "flat",
                "--instrument",
                "ETH-USD-PERP",
                "--mode",
                "live",
                "--operator",
                "admin",
                "--idempotency-key",
                "   ",
            ],
            "non-blank",
        ),
    ):
        bad = CliRunner().invoke(app, bad_args)
        assert bad.exit_code == 1
        error = _plain_error(bad.stderr)
        assert expected.strip() in error
        assert "Target database" not in error


def test_live_cli_omitted_idempotency_key_calls_desk_without_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow omitting ``--idempotency-key`` on live open and flat commands.

    Given:
        Live ``test-target`` and ``flat`` CLI commands with ``--idempotency-key`` omitted.
    When:
        The Typer CLI parses and dispatches both commands.
    Then:
        Both commands succeed and forward ``None`` as the optional idempotency key.
    """
    seen_open: list[str | None] = []
    seen_close: list[str | None] = []

    async def start_test(self: KeeperDesk, request: KeeperRequest) -> str:
        """Record an unkeyed live test-target call."""
        assert request.mode == "live"
        seen_open.append(None)
        return "The test holds"

    async def close(self: KeeperDesk, request: KeeperRequest) -> str:
        """Record an unkeyed live flat call."""
        assert request.mode == "live"
        seen_close.append(None)
        return "The position is closed."

    monkeypatch.setattr(KeeperDesk, "start_test", start_test)
    monkeypatch.setattr(KeeperDesk, "close", close)

    open_res = CliRunner().invoke(
        app, [*_TEST, "--size", "0.005", "--operator", "admin", "--confirm-real-money"]
    )
    assert (open_res.exit_code, open_res.stdout) == (0, "The test holds\n")
    assert seen_open == [None]

    close_res = CliRunner().invoke(
        app,
        [
            "futures-keeper",
            "flat",
            "--instrument",
            "ETH-USD-PERP",
            "--mode",
            "live",
            "--operator",
            "admin",
        ],
    )
    assert (close_res.exit_code, close_res.stdout) == (0, "The position is closed.\n")
    assert seen_close == [None]
