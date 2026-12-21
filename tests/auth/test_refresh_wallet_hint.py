"""Tests for refresh-token desk-scope and wallet-hint validation.

Covers ``_apply_wallet_hint`` (role-branched membership validation,
ignoring invisible wallet hints with fallback to the still-visible
carried claim or ``None``, INFO logging with public identifiers only,
``clear_active_wallet``, ``model_copy`` projection, and re-validation of
the claim carried across a hint-less refresh) and the
``RefreshTokenPayload`` field/model validators. It also proves refresh
rotation can shrink, but never widen, the authenticated desk scope.
"""

from collections.abc import AsyncGenerator
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock

import bcrypt
import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from fastapi.testclient import TestClient
from httpx import ASGITransport
from httpx import AsyncClient
from loguru import logger
from pydantic import ValidationError
from sqlalchemy import update

from snapper.api.auth.services.ws_token_service import WsTokenService
from snapper.api.auth.services.ws_token_service import compute_sid_hash
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.routes import _apply_wallet_hint
from snapper.auth.routes import _constrain_refresh_memberships
from snapper.auth.routes import router
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.requests import RefreshTokenPayload
from snapper.auth.schemas.responses import LoginResponse
from snapper.auth.schemas.responses import RefreshData
from snapper.auth.schemas.responses import RefreshResponse
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.schemas.tokens import TokenPair
from snapper.auth.schemas.user import UserProfile
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import TOKEN_TYPE_REFRESH
from snapper.auth.tokens import TokenManager
from snapper.auth.user_service import UserService
from snapper.core.json_types import JsonObject
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import User
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CreateWalletUserReadGrantRequest
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_repository_dependency

_OWN_WALLET = "01948f94-0001-7a00-8000-000000000001"
_SECOND_OWN_WALLET = "01948f94-0001-7a00-8000-000000000002"
_HIDDEN_WALLET = "01948f94-0001-7a00-8000-0000000000fe"
_FOREIGN_WALLET = "01948f94-0001-7a00-8000-0000000000ff"
_DB_USER_ID = "01948f94-0001-7a00-8000-000000000010"
_DB_PASSWORD = "synthetic-refresh-password"
_NOW = datetime(2026, 1, 1, tzinfo=UTC)


@contextmanager
def _capture_info_logs() -> Generator[list[str]]:
    """Capture INFO+ loguru lines formatted as ``LEVEL|message``.

    Yields:
        Mutable list appended with each captured loguru line while active.
    """
    captured: list[str] = []

    def _sink(message: str) -> None:
        """Append one rendered loguru line to the capture list.

        Args:
            message: Formatted loguru log record line.
        """
        captured.append(message.rstrip("\n"))

    handler_id = logger.add(_sink, level="INFO", format="{level.name}|{message}")
    try:
        yield captured
    finally:
        logger.remove(handler_id)


def _envelope(type_name: str, payload: JsonObject) -> JsonObject:
    """Wrap a request payload in the standard REST provenance envelope.

    Args:
        type_name: Envelope payload type discriminator.
        payload: Domain body fields.

    Returns:
        JSON-ready envelope dictionary.
    """
    return {
        "type": type_name,
        "session_id": "test-session",
        "sequence_id": 1,
        "public_id": "01948f94-0001-7a00-8000-000000000099",
        "timestamp": datetime.now(UTC).isoformat(),
        "payload": payload,
    }


def _wallet_hint_body(wallet_public_id: str) -> JsonObject:
    """Build a refresh request body carrying one wallet hint.

    Args:
        wallet_public_id: Wallet UUID7 hint to include in the payload.

    Returns:
        JSON-ready ``RefreshTokenRequest`` body.
    """
    return _envelope("refresh_token_request", {"active_wallet_public_id": wallet_public_id})


@pytest.fixture
async def real_auth_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[SQLAlchemyRepository]:
    """Provide an isolated SQLite repository with an active viewer account.

    Yields:
        Initialized ``SQLAlchemyRepository`` wired into ``UserService``.
    """
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()
    password_hash = bcrypt.hashpw(_DB_PASSWORD.encode(), bcrypt.gensalt(rounds=4)).decode()
    async with repo.session() as session:
        session.add(
            User(
                public_id=_DB_USER_ID,
                session_id="seed-session",
                sequence_id=1,
                timestamp=_NOW,
                known_to=KNOWN_TO_MAX,
                username="refresh-viewer-user",
                password_hash=password_hash,
                role=UserRole.VIEWER.value,
                is_active=True,
                created_at=_NOW,
            )
        )
        await session.commit()
    monkeypatch.setattr("snapper.auth.user_service.get_repository", Mock(return_value=repo))
    UserService.clear_instance()
    TokenManager.clear_instance()
    yield repo
    UserService.clear_instance()
    TokenManager.clear_instance()
    await repo.engine.dispose()


def _real_auth_app(repository: SQLAlchemyRepository) -> FastAPI:
    """Mount the auth router against a real SQLAlchemyRepository.

    Args:
        repository: Repository dependency to override onto the FastAPI app.

    Returns:
        Configured FastAPI app for real-DB refresh tests.
    """
    app = FastAPI()
    app.state.settings = SimpleNamespace(session_secure=False, session_same_site="lax")
    app.state.rest_tracker = SequenceTracker()
    app.include_router(router)
    app.dependency_overrides[get_repository_dependency] = lambda: repository
    return app


async def _seed_two_read_wallets(repo: SQLAlchemyRepository) -> tuple[str, str]:
    """Create two active wallets and grant ``_DB_USER_ID`` read access to both.

    Args:
        repo: Real SQLite repository used by the integration test.

    Returns:
        Pair of ``(wallet_a_public_id, wallet_b_public_id)``.
    """
    wallet_a = await repo.create_wallet(
        label="wallet-a",
        description=None,
        is_paper=True,
        session_id="seed-session",
        sequence_id=1,
        timestamp=_NOW,
    )
    wallet_b = await repo.create_wallet(
        label="wallet-b",
        description=None,
        is_paper=False,
        session_id="seed-session",
        sequence_id=2,
        timestamp=_NOW,
    )
    for seq, wallet_row in enumerate((wallet_a, wallet_b), start=3):
        await repo.grant_wallet_user_read_access(
            CreateWalletUserReadGrantRequest(
                user_public_id=_DB_USER_ID,
                wallet_public_id=wallet_row["public_id"],
                granted_by_user_public_id=None,
                note=None,
                session_id="seed-session",
                sequence_id=seq,
                timestamp=_NOW,
            )
        )
    return wallet_a["public_id"], wallet_b["public_id"]


async def _login_for_refresh_token(client: AsyncClient) -> str:
    """Authenticate ``refresh-viewer-user`` and return its refresh JWT.

    Args:
        client: HTTP test client bound to the real-DB FastAPI app.

    Returns:
        Fresh refresh JWT from ``POST /auth/login?return_tokens=true``.
    """
    response = await client.post(
        "/auth/login?return_tokens=true",
        json=_envelope(
            "login_request",
            {"username": "refresh-viewer-user", "password": _DB_PASSWORD},
        ),
    )
    assert response.status_code == 200
    token = LoginResponse.model_validate_json(response.text).payload.refresh_token
    assert token is not None
    return token


async def _refresh_with_hint(
    client: AsyncClient,
    refresh_token: str,
    wallet_public_id: str,
) -> tuple[RefreshData, list[str]]:
    """Call ``POST /auth/refresh?return_tokens=true`` and capture INFO logs.

    Args:
        client: HTTP test client bound to the real-DB FastAPI app.
        refresh_token: Refresh JWT presented in ``Authorization: Bearer``.
        wallet_public_id: Hint value sent in ``RefreshTokenRequest``.

    Returns:
        Validated ``RefreshData`` payload and captured INFO log lines.
    """
    with _capture_info_logs() as logs:
        response = await client.post(
            "/auth/refresh?return_tokens=true",
            headers={"authorization": f"Bearer {refresh_token}"},
            json=_wallet_hint_body(wallet_public_id),
        )
    assert response.status_code == 200
    return RefreshResponse.model_validate_json(response.text).payload, logs


async def _assert_minted_wallet_scope(
    payload: RefreshData,
    repo: SQLAlchemyRepository,
    expected_wallet: str | None,
) -> None:
    """Assert user profile, access/refresh JWTs, and ws_token agree on wallet scope.

    Args:
        payload: Validated ``RefreshData`` returned by ``POST /auth/refresh``.
        repo: Real SQLite repository backing ``verify_token_with_db``.
        expected_wallet: Expected minted wallet public ID, or ``None``.
    """
    assert payload.user.active_wallet_public_id == expected_wallet
    assert payload.access_token is not None
    assert payload.refresh_token is not None
    manager = TokenManager.get_instance()
    for token, token_type in (
        (payload.access_token, TOKEN_TYPE_ACCESS),
        (payload.refresh_token, TOKEN_TYPE_REFRESH),
    ):
        verified = await manager.verify_token_with_db(token, repo, expected_token_type=token_type)
        assert verified is not None
        assert verified.active_wallet_public_id == expected_wallet
    access_claims = manager.verify_token(payload.access_token)
    assert access_claims is not None
    ticket = WsTokenService.get_instance().verify_and_consume(
        payload.ws_token,
        expected_sub="refresh-viewer-user",
        expected_sid_hash=compute_sid_hash(access_claims.sid),
    )
    assert ticket.active_wallet_public_id == expected_wallet


def _principal(
    role: UserRole = UserRole.OPERATOR,
    active_wallet: str | None = None,
    operator_public_ids: list[str] | None = None,
    operator_membership_public_ids: dict[str, str] | None = None,
) -> AuthPrincipal:
    """Build an AuthPrincipal fixture."""
    return AuthPrincipal(
        username="u",
        role=role,
        active_wallet_public_id=active_wallet,
        operator_public_ids=["op-1"] if operator_public_ids is None else operator_public_ids,
        operator_membership_public_ids=operator_membership_public_ids or {},
    )


def _repo(
    rows: list[dict[str, str]] | None = None, admin_rows: list[dict[str, str]] | None = None
) -> MagicMock:
    """Build a Repository mock returning configured wallet rows."""
    repo = MagicMock()
    repo.list_active_wallets = AsyncMock(return_value=admin_rows or [])
    repo.list_readable_wallets_for_user = AsyncMock(return_value=rows or [])
    return repo


def _claims(
    operator_public_ids: list[str],
    primary_operator_public_id: str,
    operator_membership_public_ids: dict[str, str] | None = None,
) -> TokenClaims:
    """Build verified refresh claims with one carried desk scope."""
    return TokenClaims(
        sub="user-1",
        username="u",
        role=UserRole.OPERATOR,
        exp=2_000_000_000,
        iat=1_900_000_000,
        jti="refresh_scope-test",
        sid="session-1",
        user_public_id="user-1",
        operator_public_ids=operator_public_ids,
        operator_membership_public_ids=operator_membership_public_ids or {},
        primary_operator_public_id=primary_operator_public_id,
    )


@contextmanager
def _refresh_client(
    monkeypatch: pytest.MonkeyPatch, claims: TokenClaims
) -> Generator[tuple[TestClient, MagicMock, MagicMock]]:
    """Exercise the real refresh pipeline against verified claims and live identity."""
    repo = _repo(
        rows=[{"public_id": _OWN_WALLET}],
        admin_rows=[{"public_id": _OWN_WALLET}, {"public_id": _FOREIGN_WALLET}],
    )
    user = UserProfile(
        session_id="test-session",
        sequence_id=1,
        public_id=claims.sub,
        timestamp=datetime.now(UTC),
        username=claims.username,
        role=claims.role,
        created_at=datetime.now(UTC),
    )
    service = MagicMock()
    service.get_user_by_id = AsyncMock(return_value=user)
    service.build_auth_principal = AsyncMock(
        return_value=AuthPrincipal(
            username=claims.username, role=claims.role, user_public_id=claims.sub
        )
    )
    pair = TokenPair(access_token="new-access", refresh_token="new-refresh", expires_in=300)
    manager = MagicMock()
    manager.verify_token_with_db = AsyncMock(return_value=claims)
    manager.create_tokens.return_value = pair
    manager.rotate_tokens = AsyncMock(return_value=pair)
    monkeypatch.setattr("snapper.auth.routes.get_user_service", lambda: service)
    monkeypatch.setattr("snapper.auth.routes.get_token_manager", lambda: manager)
    app = FastAPI()
    app.state.settings = SimpleNamespace(session_secure=False, session_same_site="lax")
    app.state.rest_tracker = SequenceTracker()
    app.include_router(router)
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    with TestClient(app) as client:
        client.cookies.set("refresh_token", "verified-refresh")
        yield client, repo, manager


class TestRefreshGraceWinnerWalletHTTP:
    """The grace-window loser must not replay a winner wallet it can no longer see."""

    @staticmethod
    def _adopt_winner(manager: MagicMock, claims: TokenClaims, wallet: str) -> None:
        """Make rotation return a concurrent winner pair scoped to ``wallet``."""
        winner = TokenPair(
            access_token="winner-access", refresh_token="winner-refresh", expires_in=300
        )
        manager.rotate_tokens = AsyncMock(return_value=winner)
        manager.verify_token.return_value = claims.model_copy(
            update={"jti": "access_winner", "active_wallet_public_id": wallet}
        )

    def test_revoked_winner_wallet_requires_sign_in(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A revoked read grant is not carried through the cached winner pair.

        Given: A refresh whose rotation lost the race to a winner pair scoped
            to a wallet the caller's read plane no longer returns,
        When: ``POST /auth/refresh`` is called with no body,
        Then: 401 asks for a fresh sign-in, no cookies or WS ticket are
            issued, and the refusal is logged at INFO.
        """
        claims = _claims(["op-1"], "op-1")
        with (
            _capture_info_logs() as logs,
            _refresh_client(monkeypatch, claims) as (client, _repo_mock, manager),
        ):
            self._adopt_winner(manager, claims, _FOREIGN_WALLET)
            response = client.post("/auth/refresh")

        assert response.status_code == 401
        assert response.json()["detail"] == "Session authority changed; sign in again"
        assert "set-cookie" not in response.headers
        manager.blacklist_token.assert_not_called()
        assert any(
            line.startswith("INFO|refresh: refused grace replay of invisible wallet")
            and _FOREIGN_WALLET in line
            for line in logs
        )

    def test_visible_winner_wallet_is_adopted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A still-visible winner wallet is replayed into the WS ticket.

        Given: A refresh whose rotation lost the race to a winner pair scoped
            to a wallet the caller can still read,
        When: ``POST /auth/refresh`` is called with no body,
        Then: 200 returns the winner pair and both the profile and the WS
            ticket carry the winner's wallet.
        """
        claims = _claims(["op-1"], "op-1")
        with _refresh_client(monkeypatch, claims) as (client, _repo_mock, manager):
            self._adopt_winner(manager, claims, _OWN_WALLET)
            response = client.post("/auth/refresh")

        assert response.status_code == 200
        assert response.cookies["access_token"] == "winner-access"
        assert response.json()["payload"]["user"]["active_wallet_public_id"] == _OWN_WALLET
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert ticket.active_wallet_public_id == _OWN_WALLET

    def test_winner_without_wallet_skips_the_lookup(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An unscoped winner costs no visibility query.

        Given: A refresh whose rotation lost the race to a winner pair with
            no wallet claim, and no carried wallet on the refresh token,
        When: ``POST /auth/refresh`` is called with no body,
        Then: 200 is returned and no wallet lookup runs.
        """
        claims = _claims(["op-1"], "op-1")
        with _refresh_client(monkeypatch, claims) as (client, repo_mock, manager):
            winner = TokenPair(
                access_token="winner-access", refresh_token="winner-refresh", expires_in=300
            )
            manager.rotate_tokens = AsyncMock(return_value=winner)
            manager.verify_token.return_value = claims.model_copy(
                update={"jti": "access_winner", "active_wallet_public_id": None}
            )
            response = client.post("/auth/refresh")

        assert response.status_code == 200
        repo_mock.list_readable_wallets_for_user.assert_not_called()
        repo_mock.list_active_wallets.assert_not_called()


class TestRefreshPermissionScopeHTTP:
    """Wallet validation and successor minting must share the signed permission scope."""

    @pytest.mark.parametrize("scope_version", [None, 1, 2, 3, 4])
    def test_narrowed_auditor_ignores_foreign_wallet_hint(
        self, monkeypatch: pytest.MonkeyPatch, scope_version: int | None
    ) -> None:
        """Rebuilding a live auditor must not restore global reads when ignoring a hint.

        Given: A narrowed auditor refresh token with no carried wallet and a
            foreign wallet hint outside the caller's read-plane visibility,
        When: ``POST /auth/refresh`` is called across each scope version,
        Then: 200 is returned with ``active_wallet_public_id=None`` minted
            everywhere, global wallet listing stays unused, and the INFO
            ignored-hint log line is emitted.
        """
        claims = _claims([], "").model_copy(
            update={
                "username": "secret-auditor-login",
                "role": UserRole.AUDITOR,
                "permissions": [Permission.READ_BACKTESTS.value],
                "permission_scope_version": scope_version,
            }
        )
        with (
            _capture_info_logs() as logs,
            _refresh_client(monkeypatch, claims) as (client, repo, manager),
        ):
            response = client.post(
                "/auth/refresh",
                json={
                    "type": "refresh_token_request",
                    "session_id": "test-session",
                    "sequence_id": 1,
                    "public_id": "test-request",
                    "timestamp": datetime.now(UTC).isoformat(),
                    "payload": {"active_wallet_public_id": _FOREIGN_WALLET},
                },
            )

        assert response.status_code == 200
        profile = response.json()["payload"]["user"]
        assert profile["active_wallet_public_id"] is None
        assert profile["operator_public_ids"] == []
        assert profile["effective_permissions"] == [Permission.READ_BACKTESTS.value]
        assert manager.create_tokens.call_args.kwargs["permissions"] == {Permission.READ_BACKTESTS}
        principal = manager.create_tokens.call_args.args[0]
        assert principal.active_wallet_public_id is None
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert ticket.active_wallet_public_id is None
        repo.list_active_wallets.assert_not_awaited()
        repo.list_readable_wallets_for_user.assert_awaited_once()
        manager.rotate_tokens.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and _FOREIGN_WALLET in line
            and claims.sub in line
            and claims.username not in line
            for line in logs
        )

    @pytest.mark.parametrize("scope_version", [None, 1, 2, 3, 4])
    def test_narrowed_auditor_drops_carried_foreign_wallet_without_widening(
        self, monkeypatch: pytest.MonkeyPatch, scope_version: int | None
    ) -> None:
        """Both explicit and unversioned scopes survive rotation after the hint is dropped."""
        claims = _claims([], "").model_copy(
            update={
                "role": UserRole.AUDITOR,
                "permissions": [Permission.READ_BACKTESTS.value],
                "permission_scope_version": scope_version,
                "active_wallet_public_id": _FOREIGN_WALLET,
            }
        )
        with _refresh_client(monkeypatch, claims) as (client, repo, manager):
            response = client.post("/auth/refresh")

        assert response.status_code == 200
        profile = response.json()["payload"]["user"]
        assert profile["active_wallet_public_id"] is None
        assert profile["operator_public_ids"] == []
        assert profile["effective_permissions"] == [Permission.READ_BACKTESTS.value]
        assert manager.create_tokens.call_args.kwargs["permissions"] == {Permission.READ_BACKTESTS}
        principal = manager.create_tokens.call_args.args[0]
        assert principal.permissions == claims.permissions
        assert principal.permission_scope_version == scope_version
        assert principal.active_wallet_public_id is None
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert ticket.active_wallet_public_id is None
        assert ticket.permissions == [Permission.READ_BACKTESTS.value]
        assert ticket.permission_scope_version == PERMISSION_SCOPE_VERSION
        repo.list_active_wallets.assert_not_awaited()
        repo.list_readable_wallets_for_user.assert_awaited_once()

    @pytest.mark.parametrize("scope_version", [None, 1, 2, 3, 4])
    def test_legacy_scope_grant_read_is_explicit_in_current_successor(
        self, monkeypatch: pytest.MonkeyPatch, scope_version: int | None
    ) -> None:
        """Migration carries authenticated legacy reads into v4 without widening v4 tokens."""
        claims = _claims([], "").model_copy(
            update={
                "role": UserRole.VIEWER,
                "permissions": [Permission.READ_BACKTESTS.value],
                "permission_scope_version": scope_version,
            }
        )
        with _refresh_client(monkeypatch, claims) as (client, _repo_mock, manager):
            response = client.post("/auth/refresh")

        assert response.status_code == 200
        expected = {Permission.READ_BACKTESTS.value}
        if scope_version != 4:
            expected |= {Permission.READ_SCOPE_GRANTS.value, Permission.MANAGE_SELF_ACCOUNT.value}
        assert manager.create_tokens.call_args.kwargs["permissions"] == expected
        assert set(response.json()["payload"]["user"]["effective_permissions"]) == expected
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert set(ticket.permissions or []) == expected
        assert ticket.permission_scope_version == PERMISSION_SCOPE_VERSION


class TestRefreshWalletHintHTTP:
    """HTTP-level coverage for lenient refresh wallet-hint fallback."""

    def test_foreign_wallet_hint_returns_200_with_none_scope_and_logs_info(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A foreign wallet hint on refresh returns 200 with None scope.

        Given: An operator refresh token with no carried wallet and one readable
            wallet, while the refresh body supplies a foreign wallet hint,
        When: ``POST /auth/refresh`` runs,
        Then: 200 is returned instead of 404, the minted principal, ws_token,
            and response user profile carry ``active_wallet_public_id=None``,
            and the INFO log line records only public identifiers.
        """
        claims = _claims(["op-1"], "op-1").model_copy(update={"username": "secret-operator-login"})
        with (
            _capture_info_logs() as logs,
            _refresh_client(monkeypatch, claims) as (client, repo, manager),
        ):
            response = client.post("/auth/refresh", json=_wallet_hint_body(_FOREIGN_WALLET))

        assert response.status_code == 200
        assert response.json()["payload"]["user"]["active_wallet_public_id"] is None
        principal = manager.create_tokens.call_args.args[0]
        assert principal.active_wallet_public_id is None
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert ticket.active_wallet_public_id is None
        repo.list_readable_wallets_for_user.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and claims.sub in line
            and _FOREIGN_WALLET in line
            and claims.username not in line
            for line in logs
        )

    def test_invisible_hint_keeps_still_visible_carried_wallet(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An invisible hint preserves a still-readable carried wallet.

        Given: A refresh token carrying ``_OWN_WALLET`` (still readable) and
            a request body hinting ``_FOREIGN_WALLET`` (outside visibility),
        When: ``POST /auth/refresh`` runs,
        Then: 200 is returned, the minted principal, ws_token, and response
            user profile all retain ``_OWN_WALLET``, the wallet lookup runs
            once, and the INFO ignored-hint log line is emitted.
        """
        claims = _claims(["op-1"], "op-1").model_copy(
            update={
                "username": "secret-operator-login",
                "active_wallet_public_id": _OWN_WALLET,
            }
        )
        with (
            _capture_info_logs() as logs,
            _refresh_client(monkeypatch, claims) as (client, repo, manager),
        ):
            response = client.post("/auth/refresh", json=_wallet_hint_body(_FOREIGN_WALLET))

        assert response.status_code == 200
        assert response.json()["payload"]["user"]["active_wallet_public_id"] == _OWN_WALLET
        principal = manager.create_tokens.call_args.args[0]
        assert principal.active_wallet_public_id == _OWN_WALLET
        ticket = WsTokenService.get_instance().verify_and_consume(
            response.json()["payload"]["ws_token"],
            expected_sub=claims.username,
            expected_sid_hash=compute_sid_hash(claims.sid),
        )
        assert ticket.active_wallet_public_id == _OWN_WALLET
        repo.list_readable_wallets_for_user.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and claims.sub in line
            and _FOREIGN_WALLET in line
            and claims.username not in line
            for line in logs
        )

    async def test_deleted_wallet_and_visible_switch_end_to_end(
        self, real_auth_repository: SQLAlchemyRepository
    ) -> None:
        """Visible hints switch normally while deleted/hidden hints fall back safely.

        Given: A logged-in user granted read access to two active wallets,
        When: They switch to wallet A, wallet A is later closed (deleted/hidden),
            they refresh carrying wallet A and hinting wallet A, and then switch
            to still-visible wallet B,
        Then: The visible switch sets wallet A everywhere, the refresh with the
            now-deleted wallet returns 200 with ``None`` minted into access,
            refresh, ws_token, and user profile plus the INFO log line, and the
            subsequent visible hint switches to wallet B without an ignore log.
        """
        wallet_a, wallet_b = await _seed_two_read_wallets(real_auth_repository)
        app = _real_auth_app(real_auth_repository)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as (
            client
        ):
            initial_refresh = await _login_for_refresh_token(client)
            switched, switch_logs = await _refresh_with_hint(client, initial_refresh, wallet_a)
            await _assert_minted_wallet_scope(switched, real_auth_repository, wallet_a)
            assert not any("refresh: ignored invisible wallet hint" in line for line in switch_logs)
            assert switched.refresh_token is not None

            async with real_auth_repository.session() as session:
                await session.execute(
                    update(Wallet)
                    .where(Wallet.public_id == wallet_a)
                    .values(known_to=datetime.now(UTC) - timedelta(seconds=1))
                )
                await session.commit()

            fallback, deleted_logs = await _refresh_with_hint(
                client, switched.refresh_token, wallet_a
            )
            await _assert_minted_wallet_scope(fallback, real_auth_repository, None)
            assert any(
                line.startswith("INFO|refresh: ignored invisible wallet hint")
                and _DB_USER_ID in line
                and wallet_a in line
                and "refresh-viewer-user" not in line
                for line in deleted_logs
            )
            assert fallback.refresh_token is not None

            switched_b, switch_b_logs = await _refresh_with_hint(
                client, fallback.refresh_token, wallet_b
            )
            await _assert_minted_wallet_scope(switched_b, real_auth_repository, wallet_b)
            assert not any(
                "refresh: ignored invisible wallet hint" in line for line in switch_b_logs
            )

    async def test_revoked_grant_hint_keeps_other_visible_carried_wallet(
        self, real_auth_repository: SQLAlchemyRepository
    ) -> None:
        """An invisible hint after grant revocation preserves a visible carried wallet.

        Given: A logged-in user with active read grants on wallets A and B,
            whose session already carries wallet A,
        When: Wallet B's read grant is revoked and the client refreshes with
            hint wallet B,
        Then: 200 is returned with wallet A retained in the minted tokens,
            ws_token, and response user profile, plus the INFO log line.
        """
        wallet_a, wallet_b = await _seed_two_read_wallets(real_auth_repository)
        app = _real_auth_app(real_auth_repository)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://localhost") as (
            client
        ):
            initial_refresh = await _login_for_refresh_token(client)
            selected_a, _ = await _refresh_with_hint(client, initial_refresh, wallet_a)
            assert selected_a.refresh_token is not None

            await real_auth_repository.revoke_wallet_user_read_grant(
                _DB_USER_ID, wallet_b, datetime.now(UTC)
            )

            refreshed, logs = await _refresh_with_hint(client, selected_a.refresh_token, wallet_b)
            await _assert_minted_wallet_scope(refreshed, real_auth_repository, wallet_a)
            assert any(
                line.startswith("INFO|refresh: ignored invisible wallet hint")
                and _DB_USER_ID in line
                and wallet_b in line
                and "refresh-viewer-user" not in line
                for line in logs
            )


class TestConstrainRefreshMemberships:
    """Refresh rotation preserves the existing session's desk ceiling."""

    def test_live_role_promotion_requires_explicit_login(self) -> None:
        """Refresh cannot turn an OPERATOR session into global ADMIN authority.

        Given: An OPERATOR refresh token and a principal rebuilt after the
            account was promoted to ADMIN in the database.
        When: Refresh authority is constrained.
        Then: Rotation fails with 401 so only explicit login can acquire the
            new role and its structural impersonation permission.
        """
        principal = _principal(role=UserRole.ADMIN)
        claims = _claims(["op-1"], "op-1")

        with pytest.raises(HTTPException) as exc_info:
            _constrain_refresh_memberships(principal, claims)

        assert exc_info.value.status_code == 401
        assert exc_info.value.detail == "Session authority changed; sign in again"

    def test_new_database_membership_does_not_widen_the_session(self) -> None:
        """A newly attached desk remains unavailable until explicit login.

        Given: A live principal rebuilt with both the old and newly attached desks,
            while the verified refresh token carries only the old desk.
        When: The refresh membership scope is constrained.
        Then: Only the old desk and its primary marker survive rotation.
        """
        principal = _principal(
            operator_public_ids=["desk-old", "desk-new"],
            operator_membership_public_ids={
                "desk-old": "membership-old-current",
                "desk-new": "membership-new-current",
            },
        )
        result = _constrain_refresh_memberships(
            principal,
            _claims(["desk-old"], "desk-old"),
        )
        assert result.operator_public_ids == ["desk-old"]
        assert result.operator_membership_public_ids == {"desk-old": "membership-old-current"}
        assert result.primary_operator_public_id == "desk-old"

    def test_replaced_membership_generation_does_not_resurrect_the_session(self) -> None:
        """A versioned refresh token cannot adopt a post-detach membership row.

        Given: A refresh token bound to an old membership generation and a
            live principal rebuilt after detach and re-attachment to the same desk.
        When: Refresh authority is constrained.
        Then: The desk, generation, and primary marker are all removed rather
            than upgrading the existing session to the new grant.
        """
        principal = _principal(
            operator_public_ids=["desk"],
            operator_membership_public_ids={"desk": "membership-new"},
        )
        result = _constrain_refresh_memberships(
            principal,
            _claims(
                ["desk"],
                "desk",
                {"desk": "membership-old"},
            ),
        )

        assert result.operator_public_ids == []
        assert result.operator_membership_public_ids == {}
        assert result.primary_operator_public_id == ""

    def test_removed_membership_and_primary_are_not_carried_forward(self) -> None:
        """Refresh may narrow stale claims and clears an unauthorized primary.

        Given: Claims carrying one removed primary desk and one surviving desk.
        When: The database-backed principal contains only the survivor.
        Then: The removed desk disappears and the stale primary becomes empty.
        """
        principal = _principal(
            operator_public_ids=["desk-surviving"],
            operator_membership_public_ids={"desk-surviving": "membership-surviving-current"},
        )
        result = _constrain_refresh_memberships(
            principal,
            _claims(["desk-removed", "desk-surviving"], "desk-removed"),
        )
        assert result.operator_public_ids == ["desk-surviving"]
        assert result.operator_membership_public_ids == {
            "desk-surviving": "membership-surviving-current"
        }
        assert result.primary_operator_public_id == ""


class TestRefreshTokenPayloadValidators:
    """Coverage for the field + model validators on RefreshTokenPayload."""

    def test_empty_payload_default_constructible(self) -> None:
        """Default-construct succeeds — used by empty-body sentinel path.

        Given: No fields supplied,
        When: RefreshTokenPayload() is invoked,
        Then: Both fields hold their defaults (None / False).
        """
        payload = RefreshTokenPayload()
        assert payload.active_wallet_public_id is None
        assert payload.clear_active_wallet is False

    def test_clear_only_payload_valid(self) -> None:
        """clear_active_wallet alone is valid (mints null claim).

        Given: clear_active_wallet=True without an explicit wallet,
        When: RefreshTokenPayload validates,
        Then: The instance reports clear_active_wallet True.
        """
        payload = RefreshTokenPayload(clear_active_wallet=True)
        assert payload.clear_active_wallet is True

    def test_valid_uuid7_payload(self) -> None:
        """Canonical UUID7 wallet hint passes the field validator.

        Given: A UUID7-shaped wallet hint,
        When: RefreshTokenPayload validates,
        Then: The hint is preserved verbatim.
        """
        payload = RefreshTokenPayload(active_wallet_public_id=_OWN_WALLET)
        assert payload.active_wallet_public_id == _OWN_WALLET

    def test_malformed_uuid7_rejected(self) -> None:
        """Non-UUID7 hint raises before any DB lookup runs.

        Given: A non-UUID7 wallet hint,
        When: RefreshTokenPayload validates,
        Then: ValidationError is raised mentioning UUID7.
        """
        with pytest.raises(ValidationError, match="UUID7"):
            RefreshTokenPayload(active_wallet_public_id="not-a-uuid")

    def test_mutually_exclusive_fields_rejected(self) -> None:
        """active_wallet + clear_active_wallet together → ValidationError.

        Given: Both fields set,
        When: RefreshTokenPayload validates,
        Then: ValidationError is raised about exclusivity.
        """
        with pytest.raises(ValidationError, match="mutually exclusive"):
            RefreshTokenPayload(
                active_wallet_public_id=_OWN_WALLET,
                clear_active_wallet=True,
            )


class TestApplyWalletHint:
    """Coverage for the role-branched membership validator.

    Two paths reach the same plane: the hint supplied on this request,
    and the claim carried from the previous one. The second exists
    because the claim is minted once and then travels on every refresh,
    so mint-time validation alone left a revoked read grant live for as
    long as the client kept refreshing.
    """

    @pytest.mark.asyncio
    async def test_no_hint_preserves_a_still_readable_claim(self) -> None:
        """Empty payload preserves the existing claim byte-identically.

        Given: A payload with no fields set and a carried claim the
            caller can still see,
        When: _apply_wallet_hint runs,
        Then: The original principal is returned unchanged, so the
            common refresh keeps the user's wallet selection.
        """
        principal = _principal(active_wallet=_OWN_WALLET)
        payload = RefreshTokenPayload()
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result is principal
        repo.list_readable_wallets_for_user.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_hint_drops_a_claim_that_is_no_longer_readable(self) -> None:
        """A revoked read grant stops being carried across refreshes.

        Given: A payload with no fields set and a carried claim naming a
            wallet the READ plane no longer returns (the personal
            ``wallet_user_read_grants`` row was revoked),
        When: _apply_wallet_hint runs,
        Then: The claim is dropped to None rather than re-minted. Mint
            time used to be the ONLY validation the claim ever got, and
            the documented zero-body callers refresh forever, so without
            this the revocation would never take effect on any surface
            reading the claim.
        """
        principal = _principal(active_wallet=_OWN_WALLET)
        payload = RefreshTokenPayload()
        repo = _repo(rows=[])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None
        repo.list_readable_wallets_for_user.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_no_hint_and_no_claim_skips_the_lookup(self) -> None:
        """Nothing to re-validate costs no query.

        Given: A payload with no fields set and no carried claim,
        When: _apply_wallet_hint runs,
        Then: The principal is returned unchanged and neither wallet
            lookup is issued, so the re-validation adds no query to the
            "All wallets" refresh.
        """
        principal = _principal(active_wallet=None)
        payload = RefreshTokenPayload()
        repo = _repo()
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result is principal
        repo.list_active_wallets.assert_not_called()
        repo.list_readable_wallets_for_user.assert_not_called()

    @pytest.mark.asyncio
    async def test_admin_carried_claim_re_validates_against_active_wallets(self) -> None:
        """The carried-claim check uses the same role branch as the hint.

        Given: An ADMIN principal carrying a claim, and a repository
            whose ``list_active_wallets`` no longer returns it,
        When: _apply_wallet_hint runs with an empty payload,
        Then: The claim is dropped via the global-scope branch, and the
            operator-scoped lookup is never consulted — pinning that
            both paths share ``_readable_wallet_ids``.
        """
        principal = _principal(role=UserRole.ADMIN, active_wallet=_OWN_WALLET)
        payload = RefreshTokenPayload()
        repo = _repo(admin_rows=[])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None
        repo.list_active_wallets.assert_awaited_once()
        repo.list_readable_wallets_for_user.assert_not_called()

    @pytest.mark.asyncio
    async def test_clear_active_wallet_sets_claim_to_none(self) -> None:
        """clear_active_wallet projects the claim to None.

        Given: clear_active_wallet=True on the payload,
        When: _apply_wallet_hint runs,
        Then: The returned principal has active_wallet_public_id=None.
        """
        principal = _principal(active_wallet=_OWN_WALLET)
        payload = RefreshTokenPayload(clear_active_wallet=True)
        repo = _repo()
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None

    @pytest.mark.asyncio
    async def test_admin_uses_list_active_wallets(self) -> None:
        """ADMIN role calls list_active_wallets, not the operator-scoped variant.

        Given: An ADMIN principal hinting at a wallet,
        When: _apply_wallet_hint runs,
        Then: list_active_wallets is queried, not list_accessible_*.
        """
        principal = _principal(role=UserRole.ADMIN, active_wallet=None)
        payload = RefreshTokenPayload(active_wallet_public_id=_OWN_WALLET)
        repo = _repo(admin_rows=[{"public_id": _OWN_WALLET}])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id == _OWN_WALLET
        repo.list_active_wallets.assert_awaited_once()
        repo.list_readable_wallets_for_user.assert_not_called()

    @pytest.mark.asyncio
    async def test_non_admin_uses_readable_wallets(self) -> None:
        """Non-admin role calls list_readable_wallets_for_user.

        Given: An OPERATOR principal hinting at a readable wallet,
        When: _apply_wallet_hint runs,
        Then: The read-plane query runs, carrying the caller's user id
            and operator set, and the hint applies.
        """
        principal = _principal(role=UserRole.OPERATOR)
        payload = RefreshTokenPayload(active_wallet_public_id=_OWN_WALLET)
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id == _OWN_WALLET
        repo.list_readable_wallets_for_user.assert_awaited_once()
        call = repo.list_readable_wallets_for_user.await_args
        assert call.args[0] == principal.user_public_id
        assert call.args[1] == ["op-1"]
        repo.list_active_wallets.assert_not_called()

    @pytest.mark.asyncio
    async def test_read_granted_wallet_hint_survives_zero_memberships(self) -> None:
        """A membership-less user may restore a read-granted wallet hint.

        Given: A VIEWER with an EMPTY operator set whose only visibility
            of the hinted wallet is a personal read grant,
        When: _apply_wallet_hint runs,
        Then: The hint applies instead of being ignored, and the read-plane
            query was asked with the empty operator list.
        """
        principal = _principal(role=UserRole.VIEWER, operator_public_ids=[])
        payload = RefreshTokenPayload(active_wallet_public_id=_OWN_WALLET)
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id == _OWN_WALLET
        call = repo.list_readable_wallets_for_user.await_args
        assert call.args[1] == []

    @pytest.mark.asyncio
    async def test_foreign_wallet_hint_is_ignored_and_falls_back_to_none(self) -> None:
        """Hinted wallet outside caller scope is ignored with INFO log.

        Given: A non-admin principal with no carried wallet hinting at a
            wallet they cannot read,
        When: ``_apply_wallet_hint`` runs,
        Then: No 404 is raised, ``active_wallet_public_id`` stays ``None``,
            and the INFO log line records only public identifiers.
        """
        principal = _principal(role=UserRole.OPERATOR).model_copy(
            update={
                "username": "secret-unit-login",
                "user_public_id": "user-public-1",
            }
        )
        payload = RefreshTokenPayload(active_wallet_public_id=_FOREIGN_WALLET)
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        with _capture_info_logs() as logs:
            result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None
        repo.list_readable_wallets_for_user.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and "user-public-1" in line
            and _FOREIGN_WALLET in line
            and principal.username not in line
            for line in logs
        )

    @pytest.mark.asyncio
    async def test_invisible_hint_preserves_still_readable_carried_wallet(self) -> None:
        """An invisible hint keeps a still-readable carried wallet claim.

        Given: A principal carrying ``_OWN_WALLET`` (readable) and a payload
            hinting at ``_FOREIGN_WALLET`` (outside visibility),
        When: ``_apply_wallet_hint`` runs,
        Then: The carried wallet is preserved on the returned principal and
            the visibility lookup runs once.
        """
        principal = _principal(role=UserRole.OPERATOR, active_wallet=_OWN_WALLET).model_copy(
            update={"user_public_id": "user-public-2"}
        )
        payload = RefreshTokenPayload(active_wallet_public_id=_FOREIGN_WALLET)
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        with _capture_info_logs() as logs:
            result = await _apply_wallet_hint(payload, principal, repo)
        assert result is principal
        assert result.active_wallet_public_id == _OWN_WALLET
        repo.list_readable_wallets_for_user.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and "user-public-2" in line
            and _FOREIGN_WALLET in line
            for line in logs
        )

    @pytest.mark.asyncio
    async def test_invisible_hint_drops_unreadable_carried_wallet_to_none(self) -> None:
        """Both an invisible hint and an unreadable carried wallet fall back to None.

        Given: A principal carrying ``_HIDDEN_WALLET`` (no longer readable) and
            a payload hinting at ``_HIDDEN_WALLET``,
        When: ``_apply_wallet_hint`` runs,
        Then: ``active_wallet_public_id`` falls back to ``None`` rather than
            re-minting an unreadable scope, and the INFO log is emitted.
        """
        principal = _principal(role=UserRole.OPERATOR, active_wallet=_HIDDEN_WALLET).model_copy(
            update={"user_public_id": "user-public-3"}
        )
        payload = RefreshTokenPayload(active_wallet_public_id=_HIDDEN_WALLET)
        repo = _repo(rows=[{"public_id": _OWN_WALLET}])
        with _capture_info_logs() as logs:
            result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None
        repo.list_readable_wallets_for_user.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and "user-public-3" in line
            and _HIDDEN_WALLET in line
            for line in logs
        )

    @pytest.mark.asyncio
    async def test_admin_hidden_or_deleted_wallet_hint_is_ignored(self) -> None:
        """ADMIN hinting at an inactive/deleted wallet falls back without 404.

        Given: An ADMIN principal hinting at a wallet absent from
            ``list_active_wallets`` (deleted or archived),
        When: ``_apply_wallet_hint`` runs,
        Then: ``active_wallet_public_id`` falls back to ``None`` and the INFO
            log line is emitted regardless of role.
        """
        principal = _principal(role=UserRole.ADMIN).model_copy(
            update={"user_public_id": "admin-public-1"}
        )
        payload = RefreshTokenPayload(active_wallet_public_id=_OWN_WALLET)
        repo = _repo(admin_rows=[])
        with _capture_info_logs() as logs:
            result = await _apply_wallet_hint(payload, principal, repo)
        assert result.active_wallet_public_id is None
        repo.list_active_wallets.assert_awaited_once()
        assert any(
            line.startswith("INFO|refresh: ignored invisible wallet hint")
            and "admin-public-1" in line
            and _OWN_WALLET in line
            for line in logs
        )
