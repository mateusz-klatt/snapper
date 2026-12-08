"""Tests for ``snapper caps-set``.

The command is the operator path for a human user's trading caps. These
tests pin the temporal close-and-insert, the refusals, the dry run, and
the control-row audit. They also pin that passwords and emails never
reach stdout or stderr.
"""

import asyncio
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from click.testing import Result
from sqlalchemy import select
from typer.testing import CliRunner

import snapper.cli.caps_set as caps_set_module
from snapper.auth.domain.roles import UserRole
from snapper.cli.app import app
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.models import is_open_ended_version
from snapper.data.repository import SQLAlchemyRepository

SECRET_HASH = "caps-set-do-not-print-hash"
"""Password hash that must never appear in command output or the audit payload."""

SECRET_EMAIL = "caps-secret@example.com"
"""Email that must never appear in command output or the audit payload."""

USER_ID = "00000000-0000-7000-8000-0000000000a1"
USERNAME = "ada"
DELEGATE_ID = "00000000-0000-7000-8000-0000000000d1"
INSTRUMENT_ID = "00000000-0000-7000-8000-0000000000b1"
CAPS_ID = "00000000-0000-7000-8000-00000000c001"
OPERATOR = "ops-lead"
SESSION_ID = "00000000-0000-7000-8000-0000000000e1"
SEED_AT = datetime(2026, 1, 1, tzinfo=UTC)
FUTURE_AT = datetime(2099, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class _Seed:
    """Optional rows inserted before a command.

    Attributes:
        public_id: User public id.
        username: Username.
        role: Stored role value.
        instrument: Whether to insert the active instrument used by quantity caps.
        write_caps: Whether to insert an active caps row.
        open_orders: Active open-order cap.
        notional: Active notional cap.
        cancels: Active cancel cap.
        quantity: Active quantity cap.
        caps_at: Timestamp of the active cap version.
        user_known_to: End of knowledge for the first user version.
        user_is_active: Whether the user account is enabled.
        add_user_successor: Whether to add an open human successor at the first version's end.
        instrument_at: Timestamp of the instrument version.
        instrument_known_to: End of knowledge for the instrument version.
    """

    public_id: str = USER_ID
    username: str = USERNAME
    role: str = UserRole.OPERATOR.value
    instrument: bool = False
    write_caps: bool = False
    open_orders: int | None = None
    notional: Decimal | None = None
    cancels: int | None = None
    quantity: dict[str, str] | str | None = None
    caps_at: datetime = SEED_AT
    user_known_to: datetime = KNOWN_TO_MAX
    user_is_active: bool = True
    add_user_successor: bool = False
    instrument_at: datetime = SEED_AT
    instrument_known_to: datetime = KNOWN_TO_MAX


@dataclass(frozen=True)
class _CapsRow:
    """One stored caps version, detached from the session.

    Attributes:
        public_id: Stable caps identity.
        open_orders: In-flight cap.
        notional: Cent-precision notional text, or None.
        cancels: Cancel cap.
        quantity: Quantity map, or None.
        open_ended: Whether ``known_to`` is still the open sentinel.
        known_to: Knowledge end.
        timestamp: Version start.
    """

    public_id: str
    open_orders: int | None
    notional: str | None
    cancels: int | None
    quantity: object
    open_ended: bool
    known_to: datetime
    timestamp: datetime


@dataclass(frozen=True)
class _Audit:
    """One control-row audit, detached from the session.

    Attributes:
        transport: Control transport.
        message_type: Control message type.
        outcome: Control outcome.
        payload: Raw payload text.
    """

    transport: str
    message_type: str
    outcome: str
    payload: str


def _url(path: Path) -> str:
    """Build a file-backed SQLite URL.

    Args:
        path: Database file path. It does not need to exist yet.

    Returns:
        A SQLAlchemy aiosqlite URL.
    """
    return "sqlite+aiosqlite:///" + path.resolve().as_posix()


def _text(result: Result) -> str:
    """Join both streams and reject leaked secrets.

    Args:
        result: CLI result.

    Returns:
        Combined stdout and stderr.
    """
    combined = f"{result.stdout}{result.stderr or ''}"
    assert SECRET_HASH not in combined
    assert SECRET_EMAIL not in combined
    return combined


def _money(value: object) -> str | None:
    """Normalize a stored notional to cent text.

    Args:
        value: Column value.

    Returns:
        Quantized text, or None.
    """
    if value is None:
        return None
    return format(Decimal(str(value)).quantize(Decimal("0.01")), "f")


def _user_version(
    seed: _Seed, timestamp: datetime, known_to: datetime, sequence_id: int, role: str
) -> User:
    """Build a temporal user fixture with the given bounds and role."""
    return User(
        public_id=seed.public_id,
        session_id=SESSION_ID,
        sequence_id=sequence_id,
        timestamp=timestamp,
        known_to=known_to,
        username=seed.username,
        email=SECRET_EMAIL,
        password_hash=SECRET_HASH,
        role=role,
        is_active=seed.user_is_active,
        created_at=SEED_AT,
    )


async def _insert(url: str, seed: _Seed | None) -> None:
    """Create the schema and insert the optional seed.

    Args:
        url: Database URL.
        seed: Rows to insert. None creates an empty schema.
    """
    repository = SQLAlchemyRepository(url)
    try:
        await repository.create_all()
        if seed is None:
            return
        async with repository.session() as session:
            session.add(_user_version(seed, SEED_AT, seed.user_known_to, 1, seed.role))
            if seed.add_user_successor:
                session.add(
                    _user_version(
                        seed, seed.user_known_to, KNOWN_TO_MAX, 2, UserRole.OPERATOR.value
                    )
                )
            if seed.instrument:
                session.add(
                    Instrument(
                        public_id=INSTRUMENT_ID,
                        session_id=SESSION_ID,
                        sequence_id=1,
                        timestamp=seed.instrument_at,
                        known_to=seed.instrument_known_to,
                        symbol_public_id="00000000-0000-7000-8000-0000000000f1",
                        exchange="kraken",
                        requires_ai_review=False,
                    )
                )
            if seed.write_caps:
                session.add(
                    UserTradingCaps(
                        public_id=CAPS_ID,
                        session_id=SESSION_ID,
                        sequence_id=1,
                        timestamp=seed.caps_at,
                        known_to=KNOWN_TO_MAX,
                        user_public_id=seed.public_id,
                        max_order_quantity_per_instrument=seed.quantity,
                        max_open_orders=seed.open_orders,
                        max_daily_notional_usd=seed.notional,
                        max_cancels_per_minute=seed.cancels,
                    )
                )
            await session.commit()
    finally:
        await repository.engine.dispose()


async def _load(url: str) -> tuple[tuple[_CapsRow, ...], tuple[_Audit, ...]]:
    """Read caps versions and audit rows.

    Args:
        url: Database URL.

    Returns:
        Caps versions in id order, then control audits in id order.
    """
    repository = SQLAlchemyRepository(url)
    try:
        async with repository.session() as session:
            caps = (
                (await session.execute(select(UserTradingCaps).order_by(UserTradingCaps.id)))
                .scalars()
                .all()
            )
            audits = (await session.execute(select(Control).order_by(Control.id))).scalars().all()
            cap_rows = tuple(
                _CapsRow(
                    public_id=row.public_id,
                    open_orders=row.max_open_orders,
                    notional=_money(row.max_daily_notional_usd),
                    cancels=row.max_cancels_per_minute,
                    quantity=row.max_order_quantity_per_instrument,
                    open_ended=is_open_ended_version(row.known_to),
                    known_to=row.known_to,
                    timestamp=row.timestamp,
                )
                for row in caps
            )
            audit_rows = tuple(
                _Audit(
                    transport=row.transport,
                    message_type=row.message_type,
                    outcome=row.outcome,
                    payload=row.payload or "",
                )
                for row in audits
            )
            return cap_rows, audit_rows
    finally:
        await repository.engine.dispose()


def _prepare(url: str, seed: _Seed | None) -> None:
    """Insert the seed on a fresh database.

    Args:
        url: Database URL.
        seed: Rows to insert.
    """
    asyncio.run(_insert(url, seed))


def _stored(url: str) -> tuple[tuple[_CapsRow, ...], tuple[_Audit, ...]]:
    """Return the caps versions and audits currently stored.

    Args:
        url: Database URL.

    Returns:
        Caps versions and control audits.
    """
    return asyncio.run(_load(url))


def _invoke(monkeypatch: pytest.MonkeyPatch, url: str, args: Sequence[str]) -> Result:
    """Run the command against one database file.

    Args:
        monkeypatch: Fixture used to point the command at ``url``.
        url: Database URL.
        args: Argument tail after ``caps-set``.

    Returns:
        The CLI result.
    """
    monkeypatch.setattr(
        caps_set_module,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=url),
    )
    return CliRunner().invoke(app, ["caps-set", *args])


def test_help_lists_the_cap_flags() -> None:
    """Help describes the operator flags.

    Given a request for help,
    When the command parses it,
    Then it exits 0 and names the dry-run flag.
    """
    result = CliRunner().invoke(app, ["caps-set", "--help"])
    assert result.exit_code == 0
    assert "--dry-run" in result.stdout
    assert "--max-order-qty" in result.stdout


def test_missing_arguments_are_refused() -> None:
    """A bare invocation is a usage refusal.

    Given no flags,
    When the command parses them,
    Then it exits 1 and names the refusal.
    """
    result = CliRunner().invoke(app, ["caps-set"])
    assert result.exit_code == 1
    assert "refused:" in _text(result)


@pytest.mark.parametrize(
    "args",
    [
        ["--user", "ada", "--operator", "ops", "--max-open-orders", "0"],
        ["--user", "ada", "--operator", "ops", "--max-open-orders", "-2"],
        ["--user", "ada", "--operator", "ops", "--max-open-orders", "abc"],
        ["--user", "ada", "--operator", "ops", "--max-cancels-per-minute", "0"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "0"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "-1"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "nope"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "NaN"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "Infinity"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "0.004"],
        ["--user", "ada", "--operator", "ops", "--max-order-qty", "nope"],
        ["--user", "ada", "--operator", "ops", "--max-order-qty", "=1"],
        ["--user", "ada", "--operator", "ops", "--max-order-qty", "inst="],
        ["--user", "ada", "--operator", "ops", "--max-order-qty", f"{INSTRUMENT_ID}=0"],
        ["--user", "ada", "--operator", "ops", "--max-order-qty", f"{INSTRUMENT_ID}=-1"],
        [
            "--user",
            "ada",
            "--operator",
            "ops",
            "--max-order-qty",
            f"{INSTRUMENT_ID}=1",
            "--max-order-qty",
            f"{INSTRUMENT_ID.upper()}=2",
        ],
        ["--user", "ada", "--operator", "ops", "--max-open-orders", "2147483648"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "1e100"],
        ["--user", "ada", "--operator", "ops", "--max-daily-notional-usd", "9999999999999999.995"],
        ["--user", "   ", "--operator", "ops", "--max-open-orders", "1"],
        ["--user", "ada", "--operator", "   ", "--max-open-orders", "1"],
    ],
)
def test_refuses_invalid_values(args: list[str]) -> None:
    """Invalid flags are refused before the database is opened.

    Given a non-positive, malformed, duplicate, or blank flag,
    When the command parses it,
    Then it exits 1 with a refusal and prints no secret.
    """
    result = CliRunner().invoke(app, ["caps-set", *args])
    text = _text(result)
    assert result.exit_code == 1
    assert "refused:" in text


@pytest.mark.parametrize(
    "role", [UserRole.ADMIN, UserRole.AUDITOR, UserRole.OPERATOR, UserRole.VIEWER]
)
def test_creates_caps_when_no_row_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: UserRole
) -> None:
    """The first caps version is inserted for a username.

    Given an active human user and no caps row,
    When the operator sets an open-order cap by username,
    Then one open caps version stores that cap and the other axes stay unbounded.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(role=role.value))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USERNAME, "--operator", OPERATOR, "--max-open-orders", "3"],
    )
    text = _text(result)
    caps, audits = _stored(url)
    assert result.exit_code == 0
    assert f"user={USER_ID}" in text
    assert "action=created" in text
    assert len(caps) == 1
    assert caps[0].open_ended is True
    assert caps[0].open_orders == 3
    assert caps[0].notional is None
    assert caps[0].cancels is None
    assert caps[0].quantity is None
    assert len(audits) == 1


def test_replaces_active_row_and_closes_the_previous(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A new version closes the active row and keeps omitted caps.

    Given an active caps row with a notional and a quantity,
    When the operator changes the open-order and cancel caps by public id,
    Then the old version is closed, the new version is active, and the public id is kept.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(
        url,
        _Seed(
            instrument=True,
            write_caps=True,
            open_orders=2,
            notional=Decimal("10.00"),
            quantity={INSTRUMENT_ID: "1.5"},
        ),
    )
    result = _invoke(
        monkeypatch,
        url,
        [
            "--user",
            USER_ID,
            "--operator",
            OPERATOR,
            "--max-open-orders",
            "5",
            "--max-cancels-per-minute",
            "4",
        ],
    )
    text = _text(result)
    caps, audits = _stored(url)
    assert result.exit_code == 0
    assert "action=replaced" in text
    assert len(caps) == 2
    closed, active = caps
    assert closed.public_id == CAPS_ID
    assert active.public_id == CAPS_ID
    assert closed.open_ended is False
    assert active.open_ended is True
    assert closed.known_to == active.timestamp
    assert closed.open_orders == 2
    assert closed.notional == "10.00"
    assert closed.quantity == {INSTRUMENT_ID: "1.5"}
    assert active.open_orders == 5
    assert active.cancels == 4
    assert active.notional == "10.00"
    assert active.quantity == {INSTRUMENT_ID: "1.5"}
    assert len(audits) == 1
    audit = json.loads(audits[0].payload)
    assert audit["old"] == {
        "max_order_quantity_per_instrument": {INSTRUMENT_ID: "1.5"},
        "max_open_orders": 2,
        "max_daily_notional_usd": "10.00",
        "max_cancels_per_minute": None,
    }
    assert audit["new"] == {**audit["old"], "max_open_orders": 5, "max_cancels_per_minute": 4}


def test_sets_notional_on_its_own(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A notional flag alone is a sufficient submit cap.

    Given a human user with no caps row,
    When the operator sets only the notional cap,
    Then the stored cap is quantized to cents.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed())
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USERNAME, "--operator", OPERATOR, "--max-daily-notional-usd", "  10.50  "],
    )
    caps, _audits = _stored(url)
    assert result.exit_code == 0
    assert len(caps) == 1
    assert caps[0].notional == "10.50"
    assert caps[0].open_orders is None


def test_sets_a_quantity_map(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A quantity flag replaces the map when the instrument exists.

    Given a human user and an active instrument,
    When the operator sets one instrument quantity,
    Then the active row stores that decimal string.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(instrument=True))
    result = _invoke(
        monkeypatch,
        url,
        [
            "--user",
            USERNAME,
            "--operator",
            OPERATOR,
            "--max-order-qty",
            f"  {INSTRUMENT_ID}  =  1.50 ",
        ],
    )
    caps, _audits = _stored(url)
    assert result.exit_code == 0
    assert len(caps) == 1
    assert caps[0].quantity == {INSTRUMENT_ID: "1.50"}


@pytest.mark.parametrize(
    "args",
    [
        ["--user", USERNAME, "--operator", OPERATOR],
        ["--user", USERNAME, "--operator", OPERATOR, "--max-cancels-per-minute", "3"],
    ],
)
def test_refuses_when_every_submit_cap_would_be_null(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    """No submit cap, including a cancel cap alone, is refused.

    Given a human user with no caps row,
    When the operator passes no submit cap,
    Then nothing is written.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed())
    result = _invoke(monkeypatch, url, args)
    caps, audits = _stored(url)
    assert result.exit_code == 1
    assert "must be set" in _text(result)
    assert caps == ()
    assert audits == ()


@pytest.mark.parametrize("key", ["missing-user", USER_ID])
def test_refuses_unknown_user(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str) -> None:
    """An unknown user is refused.

    Given an empty user table,
    When the operator names a missing user,
    Then the command exits 1 and writes nothing.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, None)
    result = _invoke(
        monkeypatch,
        url,
        ["--user", key, "--operator", OPERATOR, "--max-open-orders", "1"],
    )
    caps, audits = _stored(url)
    assert result.exit_code == 1
    assert "unknown user" in _text(result)
    assert caps == ()
    assert audits == ()


@pytest.mark.parametrize(
    "role", [UserRole.AI_DELEGATE, UserRole.AI_REVIEWER, UserRole.AI_RESEARCHER, "unmapped"]
)
def test_refuses_a_principal_without_account_state_access(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    """AI and unrecognized principals cannot use human caps management.

    Given an active user without account-state read access,
    When the operator tries to set that principal's caps,
    Then the command refuses and writes no caps row.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(
        url,
        _Seed(
            public_id=DELEGATE_ID,
            username="out-of-scope-user",
            role=role,
        ),
    )
    result = _invoke(
        monkeypatch,
        url,
        ["--user", DELEGATE_ID, "--operator", OPERATOR, "--max-open-orders", "1"],
    )
    text = _text(result)
    caps, audits = _stored(url)
    assert result.exit_code == 1
    assert "human users only" in text
    assert "provisioning" in text
    assert caps == ()
    assert audits == ()


def test_refuses_an_unknown_instrument(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A quantity key must be an active instrument.

    Given a human user and no instrument,
    When the operator sets a quantity for a missing instrument,
    Then the command refuses and writes nothing.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed())
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USERNAME, "--operator", OPERATOR, "--max-order-qty", f"{DELEGATE_ID}=1"],
    )
    caps, audits = _stored(url)
    assert result.exit_code == 1
    assert "unknown instrument" in _text(result)
    assert caps == ()
    assert audits == ()


def test_dry_run_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Dry-run prints the diff and leaves the database unchanged.

    Given an active open-order cap,
    When the operator previews a higher cap,
    Then the output shows the diff and both the caps row and the audit stay unchanged.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(write_caps=True, open_orders=2))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-open-orders", "9", "--dry-run"],
    )
    text = _text(result)
    caps, audits = _stored(url)
    assert result.exit_code == 0
    assert "action=dry-run" in text
    assert "max_open_orders: 2 -> 9" in text
    assert len(caps) == 1
    assert caps[0].open_ended is True
    assert caps[0].open_orders == 2
    assert audits == ()


def test_writes_an_audit_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The control row records the operator, the user, and both cap versions.

    Given a human user with no caps row,
    When the operator sets an open-order cap,
    Then one caps-set control row stores the old null and the new cap, and no secret.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed())
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USERNAME, "--operator", OPERATOR, "--max-open-orders", "3"],
    )
    _audits_text = _text(result)
    _caps, audits = _stored(url)
    assert result.exit_code == 0
    assert len(audits) == 1
    audit = audits[0]
    assert audit.transport == "cli"
    assert audit.message_type == "caps-set"
    assert audit.outcome == "ok"
    payload = cast(dict[str, object], json.loads(audit.payload))
    assert payload["operator"] == OPERATOR
    assert payload["user_public_id"] == USER_ID
    assert payload["username"] == USERNAME
    assert payload["old"] is None
    new = cast(dict[str, object], payload["new"])
    assert new["max_open_orders"] == 3
    assert SECRET_HASH not in audit.payload
    assert SECRET_EMAIL not in audit.payload
    assert SECRET_HASH not in _audits_text


def test_unexpected_failure_does_not_print_the_exception_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unexpected failures name the class only.

    Given the writer raises a runtime error whose text contains a password,
    When the command handles it,
    Then stderr names RuntimeError and omits that text.
    """

    async def _boom(*_args: object, **_kwargs: object) -> None:
        """Raise an error whose text must stay off the console."""
        raise RuntimeError("postgres://user:secret-password@db/snapper")

    monkeypatch.setattr(
        caps_set_module,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url="sqlite+aiosqlite:///:memory:"),
    )
    monkeypatch.setattr(caps_set_module, "get_repository", lambda _url: MagicMock())
    monkeypatch.setattr(caps_set_module, "dispose_repositories", AsyncMock())
    monkeypatch.setattr(caps_set_module, "_apply", _boom)
    result = CliRunner().invoke(
        app,
        ["caps-set", "--user", "ada", "--operator", "ops", "--max-open-orders", "1"],
    )
    text = _text(result)
    assert result.exit_code == 1
    assert "failed: RuntimeError" in text
    assert "secret-password" not in text


def test_preserves_legacy_scalar_quantity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An omitted quantity retains the legacy scalar submit cap.

    Given an active caps row with a scalar quantity,
    When the operator changes the cancel cap,
    Then the successor retains the scalar quantity.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(write_caps=True, quantity="1.5"))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-cancels-per-minute", "4"],
    )
    caps, _audits = _stored(url)
    assert result.exit_code == 0
    assert len(caps) == 2
    assert caps[1].quantity == "1.5"


def test_invalid_integer_does_not_echo_input() -> None:
    """An invalid option value is redacted.

    Given a credential accidentally passed as an integer option,
    When the command refuses the invocation,
    Then the credential is absent from both streams.
    """
    secret = "secret-that-must-not-echo"
    result = CliRunner().invoke(
        app, ["caps-set", "--user", USERNAME, "--operator", OPERATOR, "--max-open-orders", secret]
    )
    assert result.exit_code == 1
    assert secret not in _text(result)


def test_rolls_back_caps_when_audit_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A failure while writing the audit rolls back the cap change.

    Given an active caps row,
    When generating the audit fails after the close-and-insert,
    Then the previous version remains active and no audit is stored.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(write_caps=True, open_orders=2))
    before = _stored(url)
    monkeypatch.setattr(caps_set_module, "_audit_payload", MagicMock(side_effect=RuntimeError))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-open-orders", "5"],
    )
    assert result.exit_code == 1
    assert "failed: RuntimeError" in _text(result)
    assert _stored(url) == before


def test_refuses_a_malformed_stored_instrument(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Malformed stored keys are refused before reaching the UUID bind.

    Given an active caps row with an invalid instrument identifier,
    When the operator changes the cancel cap,
    Then the command refuses and the stored rows are unchanged.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(write_caps=True, quantity={"invalid-id": "1.5"}))
    before = _stored(url)
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-cancels-per-minute", "4"],
    )
    assert result.exit_code == 1
    assert "unknown instrument" in _text(result)
    assert _stored(url) == before


def test_uses_the_open_version_when_the_clock_is_skewed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The open version supplies the old values even when it is dated ahead.

    Given an open caps version timestamped ahead of the operator clock,
    When the operator adds a cancel cap,
    Then the submit cap is preserved and the audit records the old version.
    """
    url = _url(tmp_path / "caps.db")
    ahead = datetime(2099, 1, 1, tzinfo=UTC)
    _prepare(url, _Seed(write_caps=True, open_orders=2, caps_at=ahead))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-cancels-per-minute", "4"],
    )
    caps, audits = _stored(url)
    assert result.exit_code == 0
    assert len(caps) == 2
    assert caps[0].known_to == caps[1].timestamp == ahead
    assert caps[1].open_orders == 2
    assert json.loads(audits[0].payload)["old"]["max_open_orders"] == 2


def test_refuses_a_user_version_already_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A closed user version cannot authorize a caps change.

    Given an as-of user version with a finite knowledge end,
    When the operator targets the version,
    Then the command requires a current user and writes nothing.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(user_known_to=datetime(2099, 1, 1, tzinfo=UTC)))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-open-orders", "4"],
    )
    assert result.exit_code == 1
    assert "unknown user" in _text(result)
    assert _stored(url) == ((), ())


@pytest.mark.parametrize("key", [USER_ID, USERNAME])
def test_uses_future_dated_open_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    """Use the open human successor through either lookup key.

    Given a closed delegate version overlapping now and an open future-dated human successor,
    When the operator sets the user's open-order cap,
    Then the command creates and audits the cap for the open human user.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(
        url,
        _Seed(role=UserRole.AI_DELEGATE.value, user_known_to=FUTURE_AT, add_user_successor=True),
    )
    result = _invoke(
        monkeypatch,
        url,
        ["--user", key, "--operator", OPERATOR, "--max-open-orders", "4"],
    )
    assert result.exit_code == 0, _text(result)
    caps, audits = _stored(url)
    assert len(caps) == len(audits) == 1
    assert caps[0].open_orders == 4
    assert json.loads(audits[0].payload)["user_public_id"] == USER_ID


def test_refuses_an_inactive_open_user(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An open user version must belong to an enabled account.

    Given an inactive user with an open version,
    When the operator sets that user's cap,
    Then the command refuses and writes nothing.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(user_is_active=False))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-open-orders", "4"],
    )
    assert result.exit_code == 1
    assert "unknown user" in _text(result)
    assert _stored(url) == ((), ())


def test_accepts_a_future_dated_open_instrument(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Validate an open instrument even when its timestamp is ahead of now.

    Given an instrument with only a future-dated open version,
    When the operator sets a quantity cap for it,
    Then the command stores that quantity cap.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(instrument=True, instrument_at=FUTURE_AT))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-order-qty", f"{INSTRUMENT_ID}=1.5"],
    )
    assert result.exit_code == 0, _text(result)
    caps, audits = _stored(url)
    assert len(caps) == len(audits) == 1
    assert caps[0].quantity == {INSTRUMENT_ID: "1.5"}


def test_refuses_a_closed_instrument(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A closed version cannot satisfy instrument validation.

    Given an instrument with only a closed version that overlaps now,
    When the operator sets a quantity cap for it,
    Then the command refuses and writes nothing.
    """
    url = _url(tmp_path / "caps.db")
    _prepare(url, _Seed(instrument=True, instrument_known_to=FUTURE_AT))
    result = _invoke(
        monkeypatch,
        url,
        ["--user", USER_ID, "--operator", OPERATOR, "--max-order-qty", f"{INSTRUMENT_ID}=1.5"],
    )
    assert result.exit_code == 1
    assert "unknown instrument" in _text(result)
    assert _stored(url) == ((), ())
