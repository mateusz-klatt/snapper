"""Integration tests for the MCP OAuth client provisioning CLI."""

import asyncio
import json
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
from typer.testing import CliRunner

import snapper.cli.mcp_oauth as mcp_oauth_cli
import snapper.mcp.oauth.client_provisioning as provisioning
from snapper.auth.tokens import hash_token
from snapper.cli.app import app
from snapper.data.models import Control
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


async def _load_audit_rows(database_url: str) -> list[Control]:
    """Load CLI scope-change audit rows from an isolated CLI database."""
    repository = SQLAlchemyRepository(database_url)
    async with repository.session() as session:
        rows = list(
            (
                await session.execute(
                    select(Control).where(
                        Control.message_type == mcp_oauth_cli.SET_CLIENT_SCOPES_MESSAGE_TYPE
                    )
                )
            )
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
