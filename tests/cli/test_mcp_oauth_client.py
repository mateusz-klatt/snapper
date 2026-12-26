"""Integration tests for the MCP OAuth client provisioning CLI."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import NoReturn
from uuid import uuid7

import bcrypt
import pytest
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from typer.testing import CliRunner

import snapper.cli.mcp_oauth as mcp_oauth_cli
import snapper.mcp.oauth.client_provisioning as provisioning
from snapper.auth.tokens import hash_token
from snapper.cli.app import app
from snapper.data.models import Base
from snapper.data.models import Control
from snapper.data.models import OAuthAuthorizationCode
from snapper.data.models import OAuthClient
from snapper.data.models import OAuthGrant
from snapper.data.models import OAuthRefreshToken
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp.oauth.scopes import OFFLINE_ACCESS
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import SNAPPER_RESEARCH_WRITE
from snapper.mcp.oauth.scopes import SNAPPER_REVIEW_WRITE
from snapper.mcp.oauth.scopes import SNAPPER_TRADE
from snapper.mcp.oauth.store import MCPOAuthStore
from snapper.mcp.oauth.transaction import OAuthTransaction
from snapper.mcp.oauth.transaction import OAuthTransactionConflictError

_REDIRECT_URI = "https://chatgpt.com/connector/oauth/callback"


async def _create_database(database_url: str) -> None:
    """Create and close one isolated CLI database."""
    repository = SQLAlchemyRepository(database_url)
    await repository.create_all()
    await repository.engine.dispose()


async def _load_client(database_url: str, client_id: str) -> OAuthClient | None:
    """Load and detach one provisioned row from an isolated CLI database."""
    repository = SQLAlchemyRepository(database_url)
    row = await MCPOAuthStore(repository).get_client(client_id)
    await repository.engine.dispose()
    return row


@pytest.fixture
def runner() -> CliRunner:
    """Provide an isolated Typer runner."""
    return CliRunner()


def test_cli_prints_secret_once_after_durable_hash_only_write(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """Verify the CLI reveals one credential only after hash-only persistence.

    Given: A migrated isolated database and valid provisioning options.
    When: The operator invokes the MCP OAuth provisioning command.
    Then: One JSON secret is printed and only its bcrypt hash exists in SQLite.
    """
    database_path = tmp_path / "oauth-cli.db"
    database_url = f"sqlite+aiosqlite:///{database_path}"
    asyncio.run(_create_database(database_url))
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=True),
    )

    def _token_urlsafe(byte_count: int) -> str:
        return {32: "cli-client-id", 48: "cli-secret-value"}[byte_count]

    monkeypatch.setattr(provisioning, "token_urlsafe", _token_urlsafe)
    result = runner.invoke(
        app,
        [
            "mcp-oauth",
            "provision-client",
            "--name",
            "Private ChatGPT",
            "--redirect-uri",
            _REDIRECT_URI,
        ],
    )

    assert result.exit_code == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload == {
        "allowed_scopes": [SNAPPER_READ, OFFLINE_ACCESS],
        "client_id": "snapper-mcp-cli-client-id",
        "client_name": "Private ChatGPT",
        "client_secret": "cli-secret-value",
        "redirect_uris": [_REDIRECT_URI],
        "token_endpoint_auth_method": "client_secret_basic",
    }
    assert result.stdout.count("cli-secret-value") == 1
    assert "cli-secret-value" not in result.stderr
    row = asyncio.run(_load_client(database_url, payload["client_id"]))
    assert row is not None
    assert bcrypt.checkpw(payload["client_secret"].encode(), row.client_secret_hash.encode())
    assert payload["client_secret"].encode() not in database_path.read_bytes()


def test_cli_refuses_duplicate_without_printing_second_secret(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """Verify a CLI collision refuses without revealing the failed secret.

    Given: A client already stored under the deterministically generated identifier.
    When: The operator invokes the same provisioning command again.
    Then: The command exits one and emits no raw credential on either output stream.
    """
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'oauth-cli-duplicate.db'}"
    asyncio.run(_create_database(database_url))
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=True),
    )

    def _token_urlsafe(byte_count: int) -> str:
        return {32: "duplicate-client", 48: "duplicate-secret"}[byte_count]

    monkeypatch.setattr(provisioning, "token_urlsafe", _token_urlsafe)
    arguments = [
        "mcp-oauth",
        "provision-client",
        "--name",
        "Private ChatGPT",
        "--redirect-uri",
        _REDIRECT_URI,
    ]
    first = runner.invoke(app, arguments)
    second = runner.invoke(app, arguments)

    assert first.exit_code == 0
    assert second.exit_code == 1
    assert second.stdout == ""
    assert "already exists" in second.stderr
    assert "duplicate-secret" not in second.stderr


@pytest.mark.parametrize(
    ("scope", "error_message"),
    [
        ("snapper.admin", "Unknown OAuth scope: snapper.admin"),
        (SNAPPER_TRADE, "snapper.read is required for OAuth clients"),
        (SNAPPER_REVIEW_WRITE, "snapper.read is required for OAuth clients"),
        (SNAPPER_RESEARCH_WRITE, "snapper.read is required for OAuth clients"),
    ],
)
def test_cli_rejects_unavailable_scope_before_opening_database(
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
    scope: str,
    error_message: str,
) -> None:
    """Verify unknown and snapper.read-less scopes fail before database construction.

    Given: An unknown scope or a write scope requested without snapper.read.
    When: The operator invokes client provisioning.
    Then: The command exits one without constructing a repository or gaining authority.
    """
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(
            db_url="sqlite+aiosqlite:///unused.db", mcp_chatgpt_read_only=False
        ),
    )
    opened = False

    def _unexpected_repository(_database_url: str) -> NoReturn:
        nonlocal opened
        opened = True
        raise AssertionError("repository must not open for invalid metadata")

    monkeypatch.setattr(mcp_oauth_cli, "get_repository", _unexpected_repository)
    result = runner.invoke(
        app,
        [
            "mcp-oauth",
            "provision-client",
            "--name",
            "Private ChatGPT",
            "--redirect-uri",
            _REDIRECT_URI,
            "--scope",
            scope,
        ],
    )

    assert result.exit_code == 1
    assert error_message in result.stderr
    assert opened is False


def test_cli_refuses_write_scope_when_read_only_enabled(
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """Verify write scopes fail before DB open while MCP_CHATGPT_READ_ONLY is true.

    Given: ``mcp_chatgpt_read_only=True``.
    When: An operator requests ``snapper.trade``.
    Then: Both ``provision-client`` and ``set-client-scopes`` exit 1 before DB open.
    """
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url="sqlite+aiosqlite:///unused.db", mcp_chatgpt_read_only=True),
    )
    for cmd in (
        [
            "mcp-oauth",
            "provision-client",
            "--name",
            "ChatGPT",
            "--redirect-uri",
            _REDIRECT_URI,
            "--scope",
            SNAPPER_READ,
            "--scope",
            SNAPPER_TRADE,
        ],
        [
            "mcp-oauth",
            "set-client-scopes",
            "--client-id",
            "client-1",
            "--operator",
            "mateusz",
            "--scope",
            SNAPPER_READ,
            "--scope",
            SNAPPER_TRADE,
        ],
    ):
        result = runner.invoke(app, cmd)
        assert result.exit_code == 1
        assert "MCP_CHATGPT_READ_ONLY=false" in result.stderr


async def _load_audit_rows(
    database_url: str, message_type: str = mcp_oauth_cli.SET_CLIENT_SCOPES_MESSAGE_TYPE
) -> list[Control]:
    """Load CLI audit rows of one command from an isolated CLI database."""
    repository = SQLAlchemyRepository(database_url)
    async with repository.session() as session:
        rows = list(
            (await session.execute(select(Control).where(Control.message_type == message_type)))
            .scalars()
            .all()
        )
    await repository.engine.dispose()
    return rows


def test_set_client_scopes_dry_run_commits_and_audits_and_narrows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """Verify ``set-client-scopes`` supports dry-run, audited widening, and read-only narrowing.

    Given: A provisioned read-only client in an isolated SQLite database.
    When: Dry-run widens, real run widens with ``MCP_CHATGPT_READ_ONLY=false``, and real run
        narrows back with ``MCP_CHATGPT_READ_ONLY=true``.
    Then: Dry-run commits nothing, widening preserves the secret hash and writes one audit row,
        and narrowing succeeds even while ``MCP_CHATGPT_READ_ONLY=true``.
    """
    database_path = tmp_path / "oauth-scopes-cli.db"
    database_url = f"sqlite+aiosqlite:///{database_path}"
    asyncio.run(_create_database(database_url))

    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=False),
    )
    created = runner.invoke(
        app,
        [
            "mcp-oauth",
            "provision-client",
            "--name",
            "ChatGPT",
            "--redirect-uri",
            _REDIRECT_URI,
        ],
    )
    assert created.exit_code == 0
    payload = json.loads(created.stdout)
    client_id = str(payload["client_id"])
    original_row = asyncio.run(_load_client(database_url, client_id))
    assert original_row is not None
    original_hash = original_row.client_secret_hash

    widen_args = [
        "mcp-oauth",
        "set-client-scopes",
        "--client-id",
        client_id,
        "--operator",
        "mateusz",
        "--scope",
        SNAPPER_READ,
        "--scope",
        OFFLINE_ACCESS,
        "--scope",
        SNAPPER_TRADE,
    ]
    dry = runner.invoke(app, [*widen_args, "--dry-run"])
    assert dry.exit_code == 0
    assert "action=dry-run" in dry.stdout
    after_dry = asyncio.run(_load_client(database_url, client_id))
    assert after_dry is not None
    assert after_dry.allowed_scopes == [SNAPPER_READ, OFFLINE_ACCESS]
    assert asyncio.run(_load_audit_rows(database_url)) == []

    applied = runner.invoke(app, widen_args)
    assert applied.exit_code == 0
    assert "action=changed" in applied.stdout
    widened = asyncio.run(_load_client(database_url, client_id))
    assert widened is not None
    assert widened.allowed_scopes == [SNAPPER_READ, OFFLINE_ACCESS, SNAPPER_TRADE]
    assert widened.client_secret_hash == original_hash
    audit = asyncio.run(_load_audit_rows(database_url))
    assert len(audit) == 1
    assert audit[0].transport == "cli"
    assert audit[0].payload is not None
    audit_doc = json.loads(audit[0].payload)
    assert audit_doc["operator"] == "mateusz"
    assert audit_doc["old"] == [SNAPPER_READ, OFFLINE_ACCESS]
    assert audit_doc["new"] == [SNAPPER_READ, OFFLINE_ACCESS, SNAPPER_TRADE]

    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=True),
    )
    narrowed = runner.invoke(
        app,
        [
            "mcp-oauth",
            "set-client-scopes",
            "--client-id",
            client_id,
            "--operator",
            "mateusz",
            "--scope",
            SNAPPER_READ,
            "--scope",
            OFFLINE_ACCESS,
        ],
    )
    assert narrowed.exit_code == 0
    after_narrow = asyncio.run(_load_client(database_url, client_id))
    assert after_narrow is not None
    assert after_narrow.allowed_scopes == [SNAPPER_READ, OFFLINE_ACCESS]
    assert len(asyncio.run(_load_audit_rows(database_url))) == 2

    missing = runner.invoke(
        app,
        [
            "mcp-oauth",
            "set-client-scopes",
            "--client-id",
            "missing-client",
            "--operator",
            "mateusz",
            "--scope",
            SNAPPER_READ,
        ],
    )
    assert missing.exit_code == 1
    assert "no active OAuth client" in missing.stderr

    blank_op = runner.invoke(
        app,
        [
            "mcp-oauth",
            "set-client-scopes",
            "--client-id",
            client_id,
            "--operator",
            "   ",
            "--scope",
            SNAPPER_READ,
        ],
    )
    assert blank_op.exit_code == 1
    assert "--operator must not be empty" in blank_op.stderr


async def _seed_grant_and_refresh(
    database_url: str,
    *,
    client_id: str,
    grant_id: str,
    refresh_id: str,
    scopes: list[str],
) -> None:
    """Seed one active OAuth grant and refresh token for scope-removal tests."""
    repository = SQLAlchemyRepository(database_url)
    now = datetime.now(UTC)
    async with repository.session() as session:
        session.add(
            OAuthGrant(
                public_id=grant_id,
                owner_user_public_id=str(uuid7()),
                delegate_user_public_id=str(uuid7()),
                client_id=client_id,
                resource="https://snapper.ch/api/mcp",
                scopes=scopes,
                operator_public_id=str(uuid7()),
                created_at=now,
            )
        )
        session.add(
            OAuthRefreshToken(
                public_id=refresh_id,
                token_hash=hash_token(f"raw-{refresh_id}"),
                family_public_id=str(uuid7()),
                grant_public_id=grant_id,
                scopes=scopes,
                created_at=now,
                expires_at=now + timedelta(days=30),
            )
        )
        await session.commit()
    await repository.engine.dispose()


async def _load_grant_and_refresh_state(
    database_url: str, grant_id: str, refresh_id: str
) -> tuple[bool, bool]:
    """Return ``(grant_revoked, refresh_revoked)`` booleans."""
    repository = SQLAlchemyRepository(database_url)
    async with repository.session() as session:
        grant = (
            await session.execute(select(OAuthGrant).where(OAuthGrant.public_id == grant_id))
        ).scalar_one()
        refresh = (
            await session.execute(
                select(OAuthRefreshToken).where(OAuthRefreshToken.public_id == refresh_id)
            )
        ).scalar_one()
    await repository.engine.dispose()
    return grant.revoked_at is not None, refresh.revoked_at is not None


def test_set_client_scopes_revokes_affected_grants_and_blocks_restore_reactivation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """Removing a scope atomically revokes affected grants; restoring it does not revive them.

    Given: A client with ``snapper.trade`` and an active grant + refresh token holding it.
    When: Dry-run removes ``snapper.trade``, real run removes it, then a later run restores it.
    Then: Dry-run leaves grant/refresh active; real removal revokes both and records the grant
        ID in the audit row; restoring ``snapper.trade`` leaves both revoked.
    """
    database_path = tmp_path / "oauth-revoke-cli.db"
    database_url = f"sqlite+aiosqlite:///{database_path}"
    asyncio.run(_create_database(database_url))
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=False),
    )
    created = runner.invoke(
        app,
        [
            "mcp-oauth",
            "provision-client",
            "--name",
            "ChatGPT",
            "--redirect-uri",
            _REDIRECT_URI,
            "--scope",
            SNAPPER_READ,
            "--scope",
            OFFLINE_ACCESS,
            "--scope",
            SNAPPER_TRADE,
        ],
    )
    assert created.exit_code == 0
    client_id = str(json.loads(created.stdout)["client_id"])
    grant_id = str(uuid7())
    refresh_id = str(uuid7())
    asyncio.run(
        _seed_grant_and_refresh(
            database_url,
            client_id=client_id,
            grant_id=grant_id,
            refresh_id=refresh_id,
            scopes=[SNAPPER_READ, OFFLINE_ACCESS, SNAPPER_TRADE],
        )
    )

    narrow_args = [
        "mcp-oauth",
        "set-client-scopes",
        "--client-id",
        client_id,
        "--operator",
        "mateusz",
        "--scope",
        SNAPPER_READ,
        "--scope",
        OFFLINE_ACCESS,
    ]
    dry = runner.invoke(app, [*narrow_args, "--dry-run"])
    assert dry.exit_code == 0
    assert "revoked_grants=1" in dry.stdout
    assert asyncio.run(_load_grant_and_refresh_state(database_url, grant_id, refresh_id)) == (
        False,
        False,
    )

    removed = runner.invoke(app, narrow_args)
    assert removed.exit_code == 0
    assert "revoked_grants=1" in removed.stdout
    assert asyncio.run(_load_grant_and_refresh_state(database_url, grant_id, refresh_id)) == (
        True,
        True,
    )
    audit = asyncio.run(_load_audit_rows(database_url))
    assert len(audit) == 1
    assert audit[0].payload is not None
    assert json.loads(audit[0].payload)["revoked_grant_ids"] == [grant_id]

    restored = runner.invoke(app, [*narrow_args, "--scope", SNAPPER_TRADE])
    assert restored.exit_code == 0
    assert "revoked_grants=0" in restored.stdout
    assert asyncio.run(_load_grant_and_refresh_state(database_url, grant_id, refresh_id)) == (
        True,
        True,
    )


_CREATED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
_TARGET_CLIENT = "client-target"
_OTHER_CLIENT = "client-other"
_SQLITE_PREFIX = "sqlite+aiosqlite:///"
_MARKER = "marker-secret"
_UNCONFIRMED = "The outcome is unknown. Run list-clients to check the current status."


async def _seed_rows(database_url: str, *rows: Base) -> None:
    """Commit prepared rows to an isolated CLI database."""
    repository = SQLAlchemyRepository(database_url)
    async with repository.session() as session:
        session.add_all(rows)
        await session.commit()
    await repository.engine.dispose()


def _client_row(client_id: str, *, is_active: bool = True, age_days: int = 0) -> OAuthClient:
    """Build one registration whose stored secret hash is recognizable in output."""
    return OAuthClient(
        client_id=client_id,
        client_secret_hash=f"secret-hash-{client_id}",
        client_name=f"Assistant {client_id}",
        redirect_uris=[_REDIRECT_URI],
        token_endpoint_auth_method="client_secret_post",
        allowed_scopes=[SNAPPER_READ, OFFLINE_ACCESS],
        is_active=is_active,
        created_at=_CREATED_AT - timedelta(days=age_days),
    )


def _code_row(grant_id: str, raw_code: str, consumed_at: datetime | None) -> OAuthAuthorizationCode:
    """Build one unexpired authorization code bound to a grant."""
    now = datetime.now(UTC)
    return OAuthAuthorizationCode(
        code_hash=hash_token(raw_code),
        grant_public_id=grant_id,
        redirect_uri=_REDIRECT_URI,
        code_challenge="challenge",
        code_challenge_method="S256",
        redirect_uri_provided_explicitly=True,
        scopes=[SNAPPER_READ],
        created_at=now,
        expires_at=now + timedelta(minutes=5),
        consumed_at=consumed_at,
    )


def _refresh_row(grant_id: str, raw_token: str, used_at: datetime | None) -> OAuthRefreshToken:
    """Build one refresh token of a grant."""
    return OAuthRefreshToken(
        token_hash=hash_token(raw_token),
        family_public_id=str(uuid7()),
        grant_public_id=grant_id,
        scopes=[SNAPPER_READ],
        created_at=_CREATED_AT,
        expires_at=_CREATED_AT + timedelta(days=30),
        used_at=used_at,
    )


def _seed_connection(database_url: str, client_id: str) -> tuple[str, str]:
    """Seed one live grant with a refresh token and return both identifiers."""
    grant_id, refresh_id = str(uuid7()), str(uuid7())
    asyncio.run(
        _seed_grant_and_refresh(
            database_url,
            client_id=client_id,
            grant_id=grant_id,
            refresh_id=refresh_id,
            scopes=[SNAPPER_READ, OFFLINE_ACCESS],
        )
    )
    return grant_id, refresh_id


async def _consume_code(database_url: str, raw_code: str, client_id: str) -> bool:
    """Try the real code exchange step and return whether it consumed the code."""
    repository = SQLAlchemyRepository(database_url)
    consumed = await MCPOAuthStore(repository).consume_authorization_code(
        raw_code, client_id=client_id, consumed_at=datetime.now(UTC)
    )
    await repository.engine.dispose()
    return consumed is not None


def _select_database(monkeypatch: pytest.MonkeyPatch, database_url: str) -> None:
    """Point the CLI bootstrap settings at one database."""
    monkeypatch.setattr(
        mcp_oauth_cli,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=database_url, mcp_chatgpt_read_only=True),
    )


@pytest.fixture
def retirement_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """Provide an empty migrated database selected by the CLI bootstrap settings."""
    database_url = f"{_SQLITE_PREFIX}{tmp_path / 'oauth-retire-cli.db'}"
    asyncio.run(_create_database(database_url))
    _select_database(monkeypatch, database_url)
    return database_url


def _deactivate_args(client_id: str, operator: str = " mateusz ") -> list[str]:
    """Build one ``deactivate-client`` command line."""
    return ["mcp-oauth", "deactivate-client", "--client-id", client_id, "--operator", operator]


def _apply_args(runner: CliRunner, client_id: str) -> list[str]:
    """Preview a deactivation and build the command line that applies that plan."""
    preview = runner.invoke(app, [*_deactivate_args(client_id), "--dry-run"])
    assert preview.exit_code == 0, preview.stderr
    fields = dict(line.split("=", 1) for line in preview.stdout.splitlines() if "=" in line)
    return [*_deactivate_args(client_id), "--expected-digest", fields["plan_digest"]]


async def _revoke_grant(database_url: str, grant_id: str) -> None:
    """Revoke one grant the way a concurrent OAuth request does."""
    repository = SQLAlchemyRepository(database_url)
    assert await MCPOAuthStore(repository).revoke_grant(grant_id, datetime.now(UTC))
    await repository.engine.dispose()


def _leaky_database_error() -> OperationalError:
    """Build a database error whose statement, values, and cause carry a marker."""
    return OperationalError(
        f"SELECT {_MARKER}", {"token": _MARKER}, Exception(f"host {_MARKER} refused")
    )


def _load_deactivation_audit(database_url: str) -> list[Control]:
    """Load the audit rows written by ``deactivate-client``."""
    return asyncio.run(_load_audit_rows(database_url, mcp_oauth_cli.DEACTIVATE_CLIENT_MESSAGE_TYPE))


def test_list_clients_reports_an_empty_registry(
    retirement_database: str, runner: CliRunner
) -> None:
    """An empty registry is reported instead of printing nothing.

    Given: A database without registered clients.
    When: The operator lists clients.
    Then: The command succeeds and says that there are none.
    """
    assert retirement_database
    result = runner.invoke(app, ["mcp-oauth", "list-clients"])

    assert result.exit_code == 0, result.stderr
    assert result.stdout == "no registered OAuth clients\n"


def test_list_clients_prints_only_the_agreed_fields(
    retirement_database: str, runner: CliRunner
) -> None:
    """The listing counts live grants once and finds the last issued token.

    Given: An older client with one live grant holding two used refresh tokens and a code
        consumed between them, a revoked grant whose code was consumed last, and a newer
        inactive client that never received a token.
    When: The operator lists clients.
    Then: Exactly the agreed fields are printed, oldest client first, with no secret,
        hash, or grant identifier.
    """
    live_grant, _ = _seed_connection(retirement_database, _TARGET_CLIENT)
    revoked_grant = str(uuid7())
    last_issued = _CREATED_AT + timedelta(hours=3)
    asyncio.run(
        _seed_rows(
            retirement_database,
            _client_row(_OTHER_CLIENT, is_active=False),
            _client_row(_TARGET_CLIENT, age_days=1),
            OAuthGrant(
                public_id=revoked_grant,
                owner_user_public_id=str(uuid7()),
                delegate_user_public_id=str(uuid7()),
                client_id=_TARGET_CLIENT,
                resource="https://snapper.ch/api/mcp",
                scopes=[SNAPPER_READ],
                operator_public_id=str(uuid7()),
                created_at=_CREATED_AT,
                revoked_at=_CREATED_AT,
            ),
            _refresh_row(live_grant, "raw-first", _CREATED_AT),
            _refresh_row(live_grant, "raw-second", _CREATED_AT + timedelta(hours=2)),
            _code_row(live_grant, "raw-code", _CREATED_AT + timedelta(hours=1)),
            _code_row(revoked_grant, "raw-last-code", last_issued),
        )
    )

    result = runner.invoke(app, ["mcp-oauth", "list-clients"])

    assert result.exit_code == 0, result.stderr
    assert result.stdout.splitlines() == [
        (
            f'client_id={_TARGET_CLIENT} name="Assistant {_TARGET_CLIENT}" active=yes '
            f"auth_method=client_secret_post created=2026-01-01T03:04:05+00:00 live_grants=1 "
            f"last_token_issued={last_issued.isoformat()}"
        ),
        (
            f'client_id={_OTHER_CLIENT} name="Assistant {_OTHER_CLIENT}" active=no '
            "auth_method=client_secret_post created=2026-01-02T03:04:05+00:00 live_grants=0 "
            "last_token_issued=never"
        ),
    ]
    assert result.stderr == ""


def test_list_clients_takes_the_last_refresh_when_it_is_newer(
    retirement_database: str, runner: CliRunner
) -> None:
    """A refresh after the code exchange moves the last issue time.

    Given: A client whose refresh token was used after its code was consumed.
    When: The operator lists clients.
    Then: The refresh time is reported as the last issued token.
    """
    grant_id, _ = _seed_connection(retirement_database, _TARGET_CLIENT)
    refreshed_at = _CREATED_AT + timedelta(hours=5)
    asyncio.run(
        _seed_rows(
            retirement_database,
            _client_row(_TARGET_CLIENT),
            _code_row(grant_id, "raw-code", _CREATED_AT),
            _refresh_row(grant_id, "raw-used", refreshed_at),
        )
    )

    result = runner.invoke(app, ["mcp-oauth", "list-clients"])

    assert result.exit_code == 0, result.stderr
    assert result.stdout.endswith(f"live_grants=1 last_token_issued={refreshed_at.isoformat()}\n")


def test_deactivate_client_retires_only_its_target_once(
    retirement_database: str, runner: CliRunner
) -> None:
    """Deactivation revokes one client's access, audits it, and is idempotent.

    Given: Two clients, each with a live grant, refresh token, and unused code; the target
        has a second grant.
    When: The operator runs a dry run, the real command with its digest, and then repeats
        the command with the used digest, without a digest, and as a dry run.
    Then: The dry run changes nothing and prints a reproducible digest, the real run retires
        only the target with one audit row, each repeat reports no action, and no output
        carries a secret or grant identifier.
    """
    asyncio.run(
        _seed_rows(retirement_database, _client_row(_TARGET_CLIENT), _client_row(_OTHER_CLIENT))
    )
    targets = [_seed_connection(retirement_database, _TARGET_CLIENT) for _ in range(2)]
    other = _seed_connection(retirement_database, _OTHER_CLIENT)
    asyncio.run(
        _seed_rows(
            retirement_database,
            _code_row(targets[0][0], "raw-target-code", None),
            _code_row(other[0], "raw-other-code", None),
        )
    )
    arguments = _deactivate_args(_TARGET_CLIENT)
    grant_list = ",".join(f'"{grant}"' for grant in sorted(grant for grant, _ in targets))
    database_path = json.dumps(
        str(Path(retirement_database.removeprefix(_SQLITE_PREFIX)).resolve())
    )
    plan = (
        f'{{"client_id":"{_TARGET_CLIENT}","is_active":true,"live_grant_ids":[{grant_list}],'
        f'"operator":"mateusz","target_database":{{"dialect":"sqlite","path":{database_path}}},'
        '"version":2}'
    )
    digest = hashlib.sha256(plan.encode()).hexdigest()

    dry = runner.invoke(app, [*arguments, "--dry-run"])
    assert dry.exit_code == 0, dry.stderr
    assert dry.stdout.startswith(
        f"client_id={_TARGET_CLIENT} action=dry-run\nrevoked_grants=2\nplan_digest={digest}\n"
    )
    applying = _apply_args(runner, _TARGET_CLIENT)
    assert applying[-1] == digest
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is not None
    for target in targets:
        state = asyncio.run(_load_grant_and_refresh_state(retirement_database, *target))
        assert state == (False, False)
    assert _load_deactivation_audit(retirement_database) == []

    applied = runner.invoke(app, applying)
    assert applied.exit_code == 0, applied.stderr
    assert f"client_id={_TARGET_CLIENT} action=deactivated\nrevoked_grants=2\n" in applied.stdout
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is None
    for target in targets:
        state = asyncio.run(_load_grant_and_refresh_state(retirement_database, *target))
        assert state == (True, True)

    repeats = [
        runner.invoke(app, args) for args in (applying, arguments, [*arguments, "--dry-run"])
    ]
    for repeat in repeats:
        assert repeat.exit_code == 0, repeat.stderr
        assert f"client_id={_TARGET_CLIENT} action=none\nrevoked_grants=0\n" in repeat.stdout

    audit = _load_deactivation_audit(retirement_database)
    assert len(audit) == 1
    assert (audit[0].transport, audit[0].outcome) == ("cli", "ok")
    assert audit[0].payload is not None
    document = json.loads(audit[0].payload)
    assert sorted(document.pop("revoked_grant_ids")) == sorted(grant for grant, _ in targets)
    assert document == {
        "client_id": _TARGET_CLIENT,
        "client_name": f"Assistant {_TARGET_CLIENT}",
        "operator": "mateusz",
    }

    assert asyncio.run(_load_client(retirement_database, _OTHER_CLIENT)) is not None
    assert asyncio.run(_load_grant_and_refresh_state(retirement_database, *other)) == (False, False)
    assert not asyncio.run(_consume_code(retirement_database, "raw-target-code", _TARGET_CLIENT))
    assert asyncio.run(_consume_code(retirement_database, "raw-other-code", _OTHER_CLIENT))

    output = "".join(run.stdout + run.stderr for run in (dry, applied, *repeats))
    refresh_hashes = [hash_token(f"raw-{refresh}") for _, refresh in targets]
    private = [value for target in targets for value in target] + refresh_hashes
    assert not [value for value in ("secret-hash", "raw-", *private) if value in output]


@pytest.mark.parametrize(
    ("client_id", "operator", "message"),
    [
        ("client-missing", "mateusz", "no registered OAuth client matches --client-id"),
        (_TARGET_CLIENT, "   ", "--operator must not be empty"),
    ],
)
def test_deactivate_client_refuses_unknown_client_and_blank_operator(
    retirement_database: str,
    runner: CliRunner,
    client_id: str,
    operator: str,
    message: str,
) -> None:
    """A refused invocation changes nothing and does not repeat the given identifier.

    Given: One active client.
    When: The operator names an unknown client or leaves the operator name blank.
    Then: The command exits one with a short refusal and writes no change or audit row.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))

    result = runner.invoke(app, _deactivate_args(client_id, operator))

    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr == f"refused: {message}\n"
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is not None
    assert _load_deactivation_audit(retirement_database) == []


@pytest.mark.parametrize("concurrent_revocation", [False, True], ids=["owner-change", "grant-gone"])
def test_deactivate_client_rolls_back_on_concurrent_change(
    retirement_database: str,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
    concurrent_revocation: bool,
) -> None:
    """A concurrent change prevents attribution of someone else's revocation.

    Given: The second grant loses its owner lock or another transaction revokes it.
    When: The operator deactivates the client, and then again without the conflict.
    Then: The first run is refused with everything still live, and the second succeeds.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))
    targets = [_seed_connection(retirement_database, _TARGET_CLIENT) for _ in range(2)]
    applying = _apply_args(runner, _TARGET_CLIENT)
    revoke_grant = OAuthTransaction.revoke_grant
    revoked: list[str] = []

    async def _conflict_on_second(tx: OAuthTransaction, grant_id: str, now: datetime) -> bool:
        if revoked:
            if concurrent_revocation:
                return False
            raise OAuthTransactionConflictError("owner version closed")
        revoked.append(grant_id)
        return await revoke_grant(tx, grant_id, now)

    with monkeypatch.context() as patch:
        patch.setattr(OAuthTransaction, "revoke_grant", _conflict_on_second)
        refused = runner.invoke(app, applying)

    assert len(revoked) == 1
    assert refused.exit_code == 1
    assert refused.stdout == ""
    assert "nothing was committed" in refused.stderr
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is not None
    for target in targets:
        state = asyncio.run(_load_grant_and_refresh_state(retirement_database, *target))
        assert state == (False, False)
    assert _load_deactivation_audit(retirement_database) == []

    retried = runner.invoke(app, applying)
    assert retried.exit_code == 0, retried.stderr
    assert "action=deactivated\nrevoked_grants=2\n" in retried.stdout


def test_deactivate_client_commits_nothing_without_its_audit_row(
    retirement_database: str,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """The deactivation and its audit row are committed together or not at all.

    Given: A client with a live grant and an audit row that cannot be built.
    When: The operator deactivates the client.
    Then: The command fails without the error text, and the client, grant, and refresh
        token stay live.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))
    target = _seed_connection(retirement_database, _TARGET_CLIENT)
    applying = _apply_args(runner, _TARGET_CLIENT)

    def _broken_audit(_message_type: str, _payload: str, _now: datetime) -> NoReturn:
        raise RuntimeError(_MARKER)

    monkeypatch.setattr(mcp_oauth_cli, "_audit_row", _broken_audit)
    result = runner.invoke(app, applying)

    assert result.exit_code == 1
    assert result.stderr == f"Operation failed (RuntimeError). {_UNCONFIRMED}\n"
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is not None
    state = asyncio.run(_load_grant_and_refresh_state(retirement_database, *target))
    assert state == (False, False)
    assert _load_deactivation_audit(retirement_database) == []


@pytest.mark.parametrize("change", ["missing", "wrong", "operator", "new-grant", "replaced-grant"])
def test_deactivate_client_refuses_a_plan_that_was_not_previewed(
    retirement_database: str, runner: CliRunner, change: str
) -> None:
    """Only the exact previewed plan can be committed.

    Given: A previewed client whose digest is then left out or altered, or whose operator or
        live grants change before the real command.
    When: The operator runs the real command, and then again with a fresh preview.
    Then: The first run is refused before any write or audit row and reveals neither the
        current digest nor a grant identifier, and the freshly previewed run succeeds.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))
    targets = [_seed_connection(retirement_database, _TARGET_CLIENT) for _ in range(2)]
    applying = _apply_args(runner, _TARGET_CLIENT)
    message = "--expected-digest does not match the current plan. Run --dry-run again"
    if change == "missing":
        applying = _deactivate_args(_TARGET_CLIENT)
        message = "--expected-digest is required. Run --dry-run and pass its plan_digest"
    elif change == "wrong":
        applying = [*applying[:-1], "0" * 64]
    elif change == "operator":
        applying = [*_deactivate_args(_TARGET_CLIENT, "someone-else"), *applying[-2:]]
    else:
        if change == "replaced-grant":
            asyncio.run(_revoke_grant(retirement_database, targets.pop()[0]))
        targets.append(_seed_connection(retirement_database, _TARGET_CLIENT))

    refused = runner.invoke(app, applying)

    assert refused.exit_code == 1
    assert refused.stdout == ""
    assert refused.stderr == f"refused: {message}\n"
    assert asyncio.run(_load_client(retirement_database, _TARGET_CLIENT)) is not None
    for target in targets:
        state = asyncio.run(_load_grant_and_refresh_state(retirement_database, *target))
        assert state == (False, False)
    assert _load_deactivation_audit(retirement_database) == []

    applied = runner.invoke(app, _apply_args(runner, _TARGET_CLIENT))
    assert applied.exit_code == 0, applied.stderr
    assert f"action=deactivated\nrevoked_grants={len(targets)}\n" in applied.stdout


def test_deactivate_client_refuses_the_plan_of_a_database_copy(
    tmp_path: Path,
    retirement_database: str,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """A plan previewed on one database is not valid on an identical copy.

    Given: A client with a live grant in one database and in an exact copy of it.
    When: The operator previews each database and swaps the two digests.
    Then: Each database refuses the other plan without a change and accepts its own.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))
    grant = _seed_connection(retirement_database, _TARGET_CLIENT)
    copy_path = tmp_path / "oauth-retire-copy.db"
    with (
        closing(sqlite3.connect(retirement_database.removeprefix(_SQLITE_PREFIX))) as source,
        closing(sqlite3.connect(copy_path)) as target,
    ):
        source.backup(target)
    copy_database = f"{_SQLITE_PREFIX}{copy_path}"
    original_plan = _apply_args(runner, _TARGET_CLIENT)
    _select_database(monkeypatch, copy_database)
    copy_plan = _apply_args(runner, _TARGET_CLIENT)

    for database_url, own_plan, other_plan in (
        (copy_database, copy_plan, original_plan),
        (retirement_database, original_plan, copy_plan),
    ):
        _select_database(monkeypatch, database_url)
        refused = runner.invoke(app, other_plan)
        assert refused.exit_code == 1
        assert refused.stdout == ""
        assert "--expected-digest does not match the current plan" in refused.stderr
        assert asyncio.run(_load_client(database_url, _TARGET_CLIENT)) is not None
        assert asyncio.run(_load_grant_and_refresh_state(database_url, *grant)) == (False, False)
        assert _load_deactivation_audit(database_url) == []

        applied = runner.invoke(app, own_plan)
        assert applied.exit_code == 0, applied.stderr
        assert "action=deactivated\nrevoked_grants=1\n" in applied.stdout


@pytest.mark.parametrize("mode", [["--dry-run"], ["--expected-digest", "0" * 64]])
def test_deactivate_client_refuses_an_unsupported_database_url(
    monkeypatch: pytest.MonkeyPatch, runner: CliRunner, mode: list[str]
) -> None:
    """A URL that does not name one exact database is refused before it is opened.

    Given: A PostgreSQL URL with a password and no port.
    When: The operator previews or applies a deactivation.
    Then: The command explains what the URL needs, shows no part of it, and opens nothing.
    """
    opened: list[str] = []
    _select_database(monkeypatch, f"postgresql+asyncpg://user:{_MARKER}@db.internal/snapper")
    monkeypatch.setattr(mcp_oauth_cli, "get_repository", opened.append)

    result = runner.invoke(app, [*_deactivate_args(_TARGET_CLIENT), *mode])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert result.stderr == (
        "refused: a PostgreSQL target URL must name one host, a port from 1 to 65535 "
        "and its database\n"
    )
    assert opened == []


@pytest.mark.parametrize(
    "arguments",
    [
        ["mcp-oauth", "list-clients"],
        [*_deactivate_args(_TARGET_CLIENT), "--dry-run"],
        [*_deactivate_args(_TARGET_CLIENT), "--expected-digest", "0" * 64],
    ],
    ids=["list", "preview", "apply"],
)
@pytest.mark.parametrize(
    "error",
    [_leaky_database_error(), ConnectionRefusedError(f"Connect call failed ('{_MARKER}', 5432)")],
    ids=["sqlalchemy", "socket"],
)
def test_retirement_commands_hide_database_error_details(
    retirement_database: str,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
    arguments: list[str],
    error: Exception,
) -> None:
    """A database failure shows its class and never its text.

    Given: A database error that carries SQL, bound values, and connection details, or a
        raw socket error that names the host.
    When: The operator runs either command.
    Then: The command exits one, prints only the error class, and points to ``list-clients``.
    """
    assert retirement_database

    async def _fail(_session: AsyncSession, *_args: object, **_kwargs: object) -> NoReturn:
        raise error

    monkeypatch.setattr(AsyncSession, "execute", _fail)
    result = runner.invoke(app, arguments)

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.stdout == ""
    assert result.stderr == f"Operation failed ({type(error).__name__}). {_UNCONFIRMED}\n"


def test_deactivate_client_leaves_an_ambiguous_commit_open(
    retirement_database: str,
    monkeypatch: pytest.MonkeyPatch,
    runner: CliRunner,
) -> None:
    """A commit whose reply is lost is not reported as rolled back.

    Given: A commit that reaches the database before the connection fails.
    When: The operator deactivates the client, reads the status, and repeats the command.
    Then: The failure leaves the outcome open without error details, the listing shows the
        inactive client, and the repeat reports no action and adds no audit row.
    """
    asyncio.run(_seed_rows(retirement_database, _client_row(_TARGET_CLIENT)))
    _seed_connection(retirement_database, _TARGET_CLIENT)
    applying = _apply_args(runner, _TARGET_CLIENT)
    commit = AsyncSession.commit

    async def _commit_then_fail(session: AsyncSession) -> NoReturn:
        await commit(session)
        raise _leaky_database_error()

    with monkeypatch.context() as patch:
        patch.setattr(AsyncSession, "commit", _commit_then_fail)
        failed = runner.invoke(app, applying)

    assert failed.exit_code == 1
    assert failed.stdout == ""
    assert failed.stderr == f"Operation failed (OperationalError). {_UNCONFIRMED}\n"

    listed = runner.invoke(app, ["mcp-oauth", "list-clients"])
    assert " active=no " in listed.stdout
    assert " live_grants=0 " in listed.stdout
    repeated = runner.invoke(app, applying)
    assert repeated.exit_code == 0, repeated.stderr
    assert f"client_id={_TARGET_CLIENT} action=none\nrevoked_grants=0\n" in repeated.stdout
    assert len(_load_deactivation_audit(retirement_database)) == 1
