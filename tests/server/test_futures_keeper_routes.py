"""Verify the owner browser REST routes for the live futures keeper."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from threading import Event
from typing import Final
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import UUID
from uuid import uuid7

import anyio
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import Response
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

import snapper.data.futures_keeper_request_store as request_store
import snapper.server.futures_keeper_confirmation as confirmations
import snapper.server.futures_keeper_routes as routes
from snapper.api.schemas.futures_keeper import FuturesKeeperConfirmation
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveCloseTerms
from snapper.api.schemas.futures_keeper import FuturesKeeperLiveOpenTerms
from snapper.application.futures_keeper import database
from snapper.application.futures_keeper import loop as keeper_loop
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_OWNER_WEB_ENABLED
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import is_owner_web_enabled
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import latch_live_halt
from snapper.auth.dependencies import get_csrf_manager
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import ORDER_PAUSE
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper_venue import MANUAL_DISPATCH_REFUSED
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperDispatchCheck
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import record_close_binding_status
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import User
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.native_account_identity_store import retain_native_account_identity
from snapper.data.native_account_read_store import begin_native_account_read
from snapper.data.repository import SQLAlchemyRepository
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency
from snapper.server.futures_keeper_confirmation import issue_confirmation
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.helpers.live_halt import SYSTEM_ACTOR

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
_UNHURRIED: Final[float] = 300.0
"""Time limit in seconds that no test reaches, because pytest ends a hanging one much earlier."""
_THREAD_PATIENCE: Final[float] = 30.0
"""Longest wait in seconds for another thread of the same test."""


class _RouteFakeSettings(FakeSettings):
    """Fake settings adapter supporting synchronous ``get_setting`` for CSRF origin checks."""

    def get_setting(self, key: str, default: object = None) -> object:
        """Return cached test setting value or default."""
        return self.values.get(key, default)


@dataclass
class _Harness:
    """Isolated SQLite repo, verified binding, owner user, fake settings, and TestClient."""

    repo: SQLAlchemyRepository
    settings: _RouteFakeSettings
    app: FastAPI
    client: TestClient
    owner_id: str
    binding: KeeperAccountBinding
    now: datetime
    verify_mock: AsyncMock
    csrf_token: str
    intents: dict[str, FuturesKeeperConfirmation] = field(default_factory=dict)

    def signed_body(
        self,
        terms: FuturesKeeperLiveOpenTerms | FuturesKeeperLiveCloseTerms,
        fields: JsonObject,
        key: JsonValue,
    ) -> JsonObject:
        """Sign fixture terms so each test can isolate the route behavior it exercises."""
        name = str(key)
        intent = self.intents.get(name)
        if intent is None:
            intent = issue_confirmation(
                routes._confirmation_secret(), self.owner_id, terms, self.now
            )
            self.intents[name] = intent
        return fields | {
            "idempotency_key": intent.idempotency_key,
            "confirmation_proof": intent.confirmation_proof,
        }

    def recover(self, key: JsonValue, wallet: str | None = None) -> Response:
        """Read an existing receipt using the original wallet and exact key."""
        return self.client.get(
            "/api/futures-keeper/live/requests/by-idempotency-key",
            params={"wallet_public_id": wallet or self.binding.wallet_public_id},
            headers={"Idempotency-Key": str(key)},
        )

    def cookie_headers(self) -> dict[str, str]:
        """Return valid owner browser cookie and CSRF headers for POST calls."""
        return {"X-CSRF-Token": self.csrf_token, "Origin": "http://localhost:3000"}

    def open_body(self, **overrides: JsonValue) -> JsonObject:
        """Build a valid preview-pinned live open request body."""
        key = overrides.pop("idempotency_key", str(uuid7()))
        confirmed = overrides.pop("confirmed_real_money", True)
        base: JsonObject = {
            "wallet_public_id": self.binding.wallet_public_id,
            "credential_public_id": self.binding.credential_public_id,
            "credential_timestamp": self.binding.credential_timestamp.isoformat(),
            "identity_proof_public_id": self.binding.identity_proof_public_id,
            "instrument": ETH,
            "side": "buy",
            "size": "0.005",
            "reference_price": "3000",
            "reference_price_at": self.now.isoformat(),
            "valid_for_seconds": 120,
        } | overrides
        return self.signed_body(
            FuturesKeeperLiveOpenTerms.model_validate(base),
            base | {"confirmed_real_money": confirmed},
            key,
        )

    def close_body(self, parent_id: str, **overrides: JsonValue) -> JsonObject:
        """Build a signed reduce-only close request for an exact parent."""
        key = overrides.pop("idempotency_key", str(uuid7()))
        base: JsonObject = {
            "wallet_public_id": self.binding.wallet_public_id,
            "parent_open_public_id": parent_id,
        } | overrides
        return self.signed_body(
            FuturesKeeperLiveCloseTerms.model_validate(base), base | {"confirmed_close": True}, key
        )


def _claims(
    user_public_id: str,
    *,
    role: UserRole = UserRole.ADMIN,
    permissions: list[str] | None = None,
) -> TokenClaims:
    """Build valid access-token claims for browser session tests."""
    epoch = int(datetime.now(UTC).timestamp())
    return TokenClaims(
        sub=user_public_id,
        username="owner",
        role=role,
        permissions=permissions,
        permission_scope_version=4,
        exp=epoch + 900,
        iat=epoch,
        jti=str(uuid7()),
        sid=str(uuid7()),
        user_public_id=user_public_id,
    )


async def _seed_owner_and_binding(
    repo: SQLAlchemyRepository,
) -> tuple[str, KeeperAccountBinding, datetime]:
    """Create one active human admin user, one live futures wallet, and a verified identity proof."""
    owner_id, wallet_id, cred_id = str(uuid7()), str(uuid7()), str(uuid7())
    now_utc = datetime.now(UTC)
    cred_ts = now_utc - timedelta(hours=1)
    sid = str(uuid7())
    async with repo.session() as session:
        session.add_all(
            [
                User(
                    public_id=owner_id,
                    session_id=sid,
                    sequence_id=1,
                    timestamp=cred_ts,
                    username="owner",
                    password_hash="fixture-only",
                    role=UserRole.ADMIN.value,
                    is_active=True,
                    created_at=cred_ts,
                ),
                Wallet(
                    public_id=wallet_id,
                    session_id=sid,
                    sequence_id=2,
                    timestamp=cred_ts,
                    label=f"futures-live-{wallet_id}",
                    is_paper=False,
                ),
                WalletCredential(
                    public_id=cred_id,
                    session_id=sid,
                    sequence_id=3,
                    timestamp=cred_ts,
                    wallet_public_id=wallet_id,
                    exchange="kraken_futures",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture-only",
                ),
            ]
        )
        await session.commit()

    selection = ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment="production",
        credential_public_id=cred_id,
        credential_timestamp=cred_ts,
        public_api_origin="https://futures.kraken.com",
    )
    attempt_id, proof_id, account_uid = str(uuid7()), str(uuid7()), str(uuid7())
    attempt = await begin_native_account_read(
        repo,
        selection,
        ExecutionEvidenceIdentity(public_id=attempt_id, session_id=sid, sequence_id=4),
    )
    bound = await retain_native_account_identity(
        repo,
        attempt_id,
        NativeAccountPublicIdentity(
            client_selection=selection,
            account_uid=account_uid,
            general_access="FULL_ACCESS",
            transfer_access="NO_ACCESS",
            request_started_at=attempt.payload.started_at,
            observed_at=attempt.payload.started_at,
        ),
        ExecutionEvidenceIdentity(public_id=proof_id, session_id=sid, sequence_id=5),
    )
    binding = KeeperAccountBinding.from_identity_proof(bound.public_id, bound.payload)
    return owner_id, binding, datetime(2026, 12, 16, 11, 0, tzinfo=UTC)


@pytest.fixture
async def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Harness]:
    """Provide an isolated FastAPI app mounting ``futures_keeper_routes`` with real SQLite.

    The time limits for the database are out of reach here, so a busy machine can't turn an
    answer into a 503. A test that needs such a limit sets its own.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'routes.db').as_posix()}")
    await repo.create_all()
    owner_id, binding, fixed_now = await _seed_owner_and_binding(repo)
    settings = _RouteFakeSettings()
    settings.values |= {
        LIVE_TRADING_MODE: "enabled",
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
        FUTURES_KEEPER_OWNER_WEB_ENABLED: True,
    }
    app = FastAPI()
    app.state.settings_service = settings
    app.include_router(routes.router, prefix="/api")
    app.dependency_overrides[get_repository_dependency] = lambda: repo

    verify_mock = AsyncMock(return_value=_claims(owner_id))
    fake_manager = AsyncMock()
    fake_manager.verify_token_with_db = verify_mock
    monkeypatch.setattr(routes, "get_token_manager", lambda: fake_manager)

    state = _Harness(
        repo=repo,
        settings=settings,
        app=app,
        client=TestClient(app),
        owner_id=owner_id,
        binding=binding,
        now=fixed_now,
        verify_mock=verify_mock,
        csrf_token=get_csrf_manager().generate_token(),
    )
    monkeypatch.setattr(routes, "_clock", lambda: state.now)
    state.client.cookies.set("access_token", "valid-owner-cookie")
    state.client.cookies.set("csrf_token", state.csrf_token)
    try:
        with pytest.MonkeyPatch.context() as steady:
            steady.setattr(routes, "_confirmation_secret", lambda: "fixture-keeper-signing-key")
            steady.setattr(database, "DATABASE_PATIENCE", _UNHURRIED)
            steady.setattr(keeper_loop, "LOSS_GUARD_PATIENCE", _UNHURRIED)
            steady.setattr(keeper_loop, "OPENING_RECHECK_PATIENCE", _UNHURRIED)
            yield state
    finally:
        state.client.close()
        await repo.engine.dispose()


def test_auth_rejects_bearer_before_auth_cookies_delegates_non_owners_and_csrf(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Enforce owner browser-session-only auth, reject Bearer before auth, and enforce CSRF.

    Given: Requests carrying Authorization Bearer headers, missing/invalid cookies, delegates,
        inactive, demoted, or unknown-role users, non-owner roles, downscoped admin tokens,
        or missing CSRF.
    When: Each request hits ``GET /state`` or ``POST /open``.
    Then: Bearer is rejected with 403 before token verification runs; missing/invalid cookies
        return 401; delegates, inactive/demoted users, non-owners, and missing CSRF return 403.
    """
    resp_bearer = harness.client.get(
        "/api/futures-keeper/live/state", headers={"Authorization": "Bearer any-token"}
    )
    assert resp_bearer.status_code == 403
    assert resp_bearer.json()["detail"]["error_code"] == "bearer_forbidden"
    for path, payload in (
        ("/api/futures-keeper/live/open", harness.open_body()),
        ("/api/futures-keeper/live/close", harness.close_body(str(uuid7()))),
    ):
        for header_value in ("Bearer any-token", "Basic Zm9vOmJhcg=="):
            resp_post_auth = harness.client.post(
                path, json=payload, headers={"Authorization": header_value}
            )
            assert resp_post_auth.status_code == 403
            assert resp_post_auth.json()["detail"]["error_code"] == "bearer_forbidden"
    assert harness.verify_mock.call_count == 0

    no_cookie_client = TestClient(harness.app)
    assert no_cookie_client.get("/api/futures-keeper/live/state").status_code == 401
    no_cookie_client.close()

    harness.verify_mock.return_value = None
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 401

    harness.verify_mock.return_value = _claims("")
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 403

    harness.verify_mock.return_value = _claims(harness.owner_id)
    monkeypatch.setattr(
        harness.repo,
        "get_ai_delegate_by_user_public_id",
        AsyncMock(return_value={"public_id": "d"}),
    )
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 403
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    for role in (
        UserRole.OPERATOR,
        UserRole.VIEWER,
        UserRole.AUDITOR,
        UserRole.AI_DELEGATE,
        UserRole.AI_REVIEWER,
        UserRole.AI_RESEARCHER,
    ):
        harness.verify_mock.return_value = _claims(harness.owner_id, role=role)
        assert harness.client.get("/api/futures-keeper/live/state").status_code == 403

    harness.verify_mock.return_value = _claims(
        harness.owner_id, role=UserRole.ADMIN, permissions=[Permission.READ_ORDERS.value]
    )
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 403

    harness.verify_mock.return_value = _claims(str(uuid7()), role=UserRole.ADMIN)
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 403

    harness.verify_mock.return_value = _claims(harness.owner_id, role=UserRole.ADMIN)
    resp_no_csrf = harness.client.post("/api/futures-keeper/live/open", json=harness.open_body())
    assert resp_no_csrf.status_code == 403

    async def update_current_user(role_value: str, active: bool) -> None:
        """Update the admin user row directly in SQLite."""
        async with harness.repo.session() as session:
            await session.execute(
                update(User)
                .where(User.public_id == harness.owner_id, User.known_to == KNOWN_TO_MAX)
                .values(role=role_value, is_active=active)
            )
            await session.commit()

    for role_value, active in (
        (UserRole.OPERATOR.value, True),
        ("unknown-role", True),
        (UserRole.ADMIN.value, False),
    ):
        anyio.run(update_current_user, role_value, active)
        denied = harness.client.get("/api/futures-keeper/live/state")
        assert denied.status_code == 403
        assert denied.json()["detail"] == "Active human owner user required"


def test_disabled_by_default_gate_and_state_preview(
    harness: _Harness,
) -> None:
    """Keep mutations disabled unless literal True and project state preview safely.

    Given: Absent, False, string, and integer values for ``futures_keeper_owner_web_enabled``,
        plus malformed target settings and missing binding states.
    When: ``GET /state``, ``POST /open``, and ``POST /close`` execute.
    Then: Non-literal-True flags disable mutations with 403 ``owner_web_disabled`` while
        ``GET /state`` still reports readiness, verified binding, and contract previews.
    """
    for raw in (None, False, "true", 1):
        assert is_owner_web_enabled(raw) is False
        harness.settings.values[FUTURES_KEEPER_OWNER_WEB_ENABLED] = raw
        state = harness.client.get("/api/futures-keeper/live/state")
        assert state.status_code == 200
        assert state.headers["Cache-Control"] == "private, no-store"
        body = state.json()
        assert body["web_enabled"] is False
        assert body["binding"]["wallet_public_id"] == harness.binding.wallet_public_id
        assert len(body["contracts"]) == 2
        blocked = harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        )
        assert blocked.status_code == 403
        assert blocked.json()["detail"]["error_code"] == "owner_web_disabled"

    harness.settings.values[FUTURES_KEEPER_TARGETS] = {ETH: {**TARGET, "value_usd": "bad"}}
    bad_target_state = harness.client.get(
        "/api/futures-keeper/live/state", params={"wallet_public_id": str(uuid7())}
    )
    assert bad_target_state.status_code == 200
    parsed = bad_target_state.json()
    assert parsed["binding"] is None
    assert parsed["binding_error"] is not None
    assert parsed["wallet_result_usd"] is None
    assert parsed["latest_request"] is None
    eth_preview = next(item for item in parsed["contracts"] if item["instrument"] == ETH)
    assert eth_preview["configured"] is False
    assert eth_preview["loss_limit_reached"] is False
    assert eth_preview["target_error"] is not None


def test_open_replay_and_active_slot_conflicts(harness: _Harness) -> None:
    """Commit open with 202, replay idempotently past price age, and refuse competing opens.

    Given: Enabled owner browser routes and verified live binding.
    When: Owner posts confirmed open, replays the same idempotency key after reference price
        ages past 5 minutes while expiry remains live, and submits mismatched or competing opens.
    Then: Initial open and replay return 202 with the same handle while mismatch and competing
        active opens return 409, and ``GET /state`` reports the active and latest request.
    """
    payload = harness.open_body(
        idempotency_key="idemp-open-1",
        reference_price_at=(harness.now - timedelta(minutes=4, seconds=50)).isoformat(),
    )
    created = harness.client.post(
        "/api/futures-keeper/live/open", json=payload, headers=harness.cookie_headers()
    )
    assert created.status_code == 202
    req_id = created.json()["request"]["public_id"]
    assert created.json()["request"]["status"] == "queued"

    harness.now += timedelta(seconds=30)
    replayed = harness.client.post(
        "/api/futures-keeper/live/open",
        json=payload,
        headers=harness.cookie_headers(),
    )
    assert replayed.status_code == 202
    assert replayed.json()["request"]["public_id"] == req_id
    assert replayed.json()["request"]["status"] == "queued"
    harness.now -= timedelta(seconds=30)

    mismatch_ttl = harness.client.post(
        "/api/futures-keeper/live/open",
        json=payload | {"valid_for_seconds": 60},
        headers=harness.cookie_headers(),
    )
    assert mismatch_ttl.status_code == 409

    mismatch = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(idempotency_key="idemp-open-1", side="sell"),
        headers=harness.cookie_headers(),
    )
    assert mismatch.status_code == 409

    competing = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(idempotency_key="idemp-open-2"),
        headers=harness.cookie_headers(),
    )
    assert competing.status_code == 409
    assert competing.json()["detail"]["request"]["public_id"] == req_id

    state_active = harness.client.get("/api/futures-keeper/live/state")
    assert state_active.status_code == 200
    assert len(state_active.json()["active_requests"]) == 1
    assert state_active.json()["latest_request"]["public_id"] == req_id


class _LedgerVenue(FakeKraken):
    """Verify live submissions against committed keeper records before the synthetic fill."""

    def __init__(self, tables: KeeperTables, clock: FakeClock) -> None:
        """Use a real durable ledger for the fake venue's sending assertion."""
        super().__init__(FakeTables(), clock)
        self.ledger = tables
        self.before_dispatch: Callable[[], Awaitable[None]] | None = None
        self.guard_decisions: list[bool] = []

    async def send(
        self,
        record: KeeperRecord,
        *,
        evidence: OpeningEvidence | None = None,
    ) -> KeeperAnswer:
        """Read the actual ledger and then execute the order at the synthetic venue."""
        rows = await self.ledger.load("live")
        self.tables.records = rows.get(record.order.scope, [])
        return await super().send(record, evidence=evidence)

    async def send_guarded(
        self,
        record: KeeperRecord,
        authorize: KeeperDispatchCheck,
        *,
        evidence: OpeningEvidence | None,
    ) -> KeeperAnswer:
        """Authorize each simulated handoff before allowing the venue to execute it."""
        if self.before_dispatch is not None:
            await self.before_dispatch()
        current = await authorize()
        self.guard_decisions.append(current)
        if not current:
            return KeeperAnswer(None, MANUAL_DISPATCH_REFUSED)
        return await self.send(record, evidence=evidence)


def _selection(binding: KeeperAccountBinding) -> ExecutionClientSelection:
    """Describe the exact loaded executor credential for the synthetic venue."""
    return ExecutionClientSelection(
        wallet_public_id=binding.wallet_public_id,
        exchange="kraken_futures",
        mode="live",
        environment=binding.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp,
        public_api_origin=(
            "https://futures.kraken.com"
            if binding.environment == "production"
            else "https://demo-futures.kraken.com"
        ),
    )


def _assert_unknown_browser_replay(
    harness: _Harness, request_id: str, original_body: JsonObject
) -> None:
    """Verify retrying the original intent returns the same committed unknown receipt."""
    replay = harness.recover(original_body["idempotency_key"])
    assert replay.status_code == 200
    assert replay.json()["request"]["public_id"] == request_id
    assert replay.json()["request"]["status"] == "venue_unknown"


@pytest.mark.parametrize("lost_answer", [False, True])
def test_browser_receipt_through_keeper_fill_and_reduce_only_close(
    harness: _Harness, lost_answer: bool
) -> None:
    """Follow authenticated browser requests through the real keeper and durable receipts.

    Given: The owner, loaded credential, SQLite ledger, and a synthetic venue are ready.
    When: The browser opens, polls the fill or recovers a lost reply, then closes after STOP.
    Then: The venue sees one prior-bound opening and one exact-size reduce-only close.
    """
    binding = harness.binding
    tables = KeeperTables(harness.repo, harness.settings, selection=_selection(binding))
    clock = FakeClock(harness.now)

    venue = _LedgerVenue(tables, clock)
    venue.problem = NO_REPLY if lost_answer else None
    keeper = FuturesTargetKeeper(tables, venue, binding.wallet_public_id, clock)

    async def pass_and_advance(elapsed: timedelta) -> None:
        """Advance the shared deterministic clock and let the keeper process its orders."""
        clock.now += elapsed
        harness.now = clock.now
        await keeper.make_pass()

    async def stop() -> None:
        """Persist STOP through the actual wallet halt store."""
        async with harness.repo.session() as session:
            await latch_live_halt(session, "halt before browser close", SYSTEM_ACTOR)
            await session.commit()

    def recover_lost_answer(request_id: str, original_body: JsonObject) -> None:
        """Witness one unknown receipt, then let its previously executed fill arrive."""
        venue.failures.add("read_fills")
        anyio.run(pass_and_advance, timedelta(seconds=25))
        _assert_unknown_browser_replay(harness, request_id, original_body)
        venue.problem = None
        venue.failures.remove("read_fills")
        anyio.run(pass_and_advance, ORDER_PAUSE)

    open_body = harness.open_body(idempotency_key="browser-round-open")
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=open_body, headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    open_id = opening.json()["request"]["public_id"]
    anyio.run(pass_and_advance, timedelta(seconds=2))
    if lost_answer:
        recover_lost_answer(open_id, open_body)
    polled = harness.client.get(f"/api/futures-keeper/live/requests/{open_id}")
    assert polled.status_code == 200 and polled.json()["request"]["status"] == "open"
    assert venue.sizes[ETH] == Decimal("0.005")

    anyio.run(stop)
    harness.settings.values[FUTURES_KEEPER_OWNER_WEB_ENABLED] = False
    closing = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(open_id, idempotency_key="browser-round-close"),
        headers=harness.cookie_headers(),
    )
    assert closing.status_code == 202
    close_id = closing.json()["request"]["public_id"]
    anyio.run(pass_and_advance, ORDER_PAUSE)
    anyio.run(pass_and_advance, ORDER_PAUSE)
    anyio.run(pass_and_advance, SETTLE_TIME)

    [sent_open, sent_close] = venue.sent
    assert not venue.forbidden and venue.sizes[ETH] == 0
    assert sent_close.order.purpose == "close"
    assert (sent_close.order.trading_day, sent_close.order.round_number) == (
        sent_open.order.trading_day,
        sent_open.order.round_number,
    )
    assert sent_close.size == sent_open.size == Decimal("0.005")
    for request_id in (open_id, close_id):
        receipt = harness.client.get(f"/api/futures-keeper/live/requests/{request_id}")
        assert receipt.status_code == 200 and receipt.json()["request"]["status"] == "closed"


def test_close_under_halt_idempotent_replay_and_status_poll(harness: _Harness) -> None:
    """Allow scoped close under live halt, replay idempotently, and poll live request status.

    Given: One open live manual request and an active live trading halt.
    When: Owner submits scoped close, replays it, submits mismatched/duplicate closes, and
        polls ``GET /requests/{id}`` for live, dry-run, missing, and invalid UUID handles.
    Then: Close and exact replay return 202, mismatched/duplicate closes return 409, live
        poll returns 200, dry-run and unknown UUIDs return 404, and invalid UUID returns 422.
    """
    created = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(idempotency_key="idemp-open-close-test"),
        headers=harness.cookie_headers(),
    )
    assert created.status_code == 202
    req_id = created.json()["request"]["public_id"]

    async def mark_open_and_halt() -> None:
        """Transition the open request to open and latch the live halt."""
        async with harness.repo.session() as session:
            await claim_next_request(session, harness.binding.account_slot("live"), now=harness.now)
            await bind_open_round(
                session,
                req_id,
                KeeperRoundBinding(harness.now.date(), 10, str(uuid7())),
                now=harness.now,
            )
            await mark_request_open(session, req_id, now=harness.now)
            await session.commit()
        async with harness.repo.session() as session:
            await latch_live_halt(session, "halt before close", SYSTEM_ACTOR)
            await session.commit()

    anyio.run(mark_open_and_halt)

    closed_resp = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(req_id, idempotency_key="idemp-close-1"),
        headers=harness.cookie_headers(),
    )
    assert closed_resp.status_code == 202
    close_id = closed_resp.json()["request"]["public_id"]
    assert closed_resp.json()["request"]["parent_open_public_id"] == req_id

    replayed_close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(req_id, idempotency_key="idemp-close-1"),
        headers=harness.cookie_headers(),
    )
    assert replayed_close.status_code == 202
    assert replayed_close.json()["request"]["public_id"] == close_id

    mismatch_close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(str(uuid7()), idempotency_key="idemp-close-1"),
        headers=harness.cookie_headers(),
    )
    assert mismatch_close.status_code == 409

    dup_close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(req_id, idempotency_key="idemp-close-2"),
        headers=harness.cookie_headers(),
    )
    assert dup_close.status_code == 409
    assert dup_close.json()["detail"]["request"]["public_id"] == close_id

    polled = harness.client.get(f"/api/futures-keeper/live/requests/{close_id}")
    assert polled.status_code == 200
    assert polled.json()["request"]["public_id"] == close_id

    async def seed_dry_run_request() -> str:
        """Store one dry-run open row to verify live status polling hides non-live rows."""
        async with harness.repo.session() as session:
            row = await enqueue_open_request(
                session,
                NewKeeperOpenRequest(
                    binding=harness.binding,
                    requested_by_user_public_id=harness.owner_id,
                    mode="dry_run",
                    instrument=ETH,
                    side=BUY,
                    size=Decimal("0.005"),
                    reference_price=Decimal("3000"),
                    reference_price_at=harness.now,
                    idempotency_key="dry-run-hidden",
                    valid_for=timedelta(seconds=120),
                ),
                now=harness.now,
            )
            await session.commit()
            return row.public_id

    dry_run_id = anyio.run(seed_dry_run_request)
    assert harness.client.get(f"/api/futures-keeper/live/requests/{dry_run_id}").status_code == 404
    assert harness.client.get(f"/api/futures-keeper/live/requests/{uuid7()}").status_code == 404
    assert harness.client.get("/api/futures-keeper/live/requests/not-a-uuid").status_code == 422


def _add_owner(harness: _Harness) -> str:
    """Add a second active admin owner without another binding and return its identity."""
    other_owner_id = str(uuid7())

    async def insert_other_owner() -> None:
        """Store the owner in one transaction."""
        async with harness.repo.session() as session:
            session.add(
                User(
                    public_id=other_owner_id,
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=harness.now,
                    username="other-owner",
                    password_hash="fixture-only",
                    role=UserRole.ADMIN.value,
                    is_active=True,
                    created_at=harness.now,
                )
            )
            await session.commit()

    anyio.run(insert_other_owner)
    return other_owner_id


def test_state_and_status_hide_another_owners_request(harness: _Harness) -> None:
    """Keep another owner's durable request out of the state and status responses.

    Given: Two active owners and one live request for the first owner.
    When: The second owner reads state and polls the first owner's exact request UUID.
    Then: The shared binding remains visible, the request is absent from state, and polling
        returns the same 404 as an unknown UUID.
    """
    payload = harness.open_body()
    created = harness.client.post(
        "/api/futures-keeper/live/open", json=payload, headers=harness.cookie_headers()
    )
    assert created.status_code == 202
    request_path = f"/api/futures-keeper/live/requests/{created.json()['request']['public_id']}"
    assert harness.client.get(request_path).status_code == 200

    harness.verify_mock.return_value = _claims(_add_owner(harness))
    response = harness.client.get("/api/futures-keeper/live/state")
    assert response.status_code == 200
    state = response.json()
    assert state["binding"]["wallet_public_id"] == harness.binding.wallet_public_id
    assert state["active_requests"] == []
    assert state["latest_request"] is None
    hidden = harness.client.get(request_path)
    unknown = harness.client.get(f"/api/futures-keeper/live/requests/{uuid7()}")
    assert hidden.status_code == unknown.status_code == 404
    assert hidden.json() == unknown.json()
    assert harness.recover(payload["idempotency_key"]).json() == unknown.json()
    stale_owner = harness.client.post(
        "/api/futures-keeper/live/open", json=payload, headers=harness.cookie_headers()
    )
    assert stale_owner.status_code == 409
    assert stale_owner.json()["detail"]["error_code"] == "confirmation_invalid"
    terms = FuturesKeeperLiveOpenTerms.model_validate(
        {
            key: value
            for key, value in payload.items()
            if key in FuturesKeeperLiveOpenTerms.model_fields
        }
    )
    issued = harness.client.post(
        "/api/futures-keeper/live/open/confirmation",
        json=terms.model_dump(),
        headers=harness.cookie_headers(),
    )
    assert issued.status_code == 200
    conflict = harness.client.post(
        "/api/futures-keeper/live/open",
        json=terms.model_dump() | _confirm_fields(issued, "confirmed_real_money"),
        headers=harness.cookie_headers(),
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["error_code"] == "request_account_active"
    assert "request" not in conflict.json()["detail"]


def test_open_readiness_conflicts_stale_binding_and_validation_errors(harness: _Harness) -> None:
    """Return 409 for every readiness or binding refusal and 422 for malformed wire values.

    Given: Stale binding fields, bad timestamps/decimals, stale reference price, strategy window,
        switch off, live trading disabled, live halt, bad/missing target, and loss limit reached.
    When: ``POST /open`` and ``POST /close`` execute for each condition.
    Then: Malformed payloads return 422 and every operational refusal returns 409 with exact code.
    """
    for bad_body in (
        harness.open_body(credential_timestamp="not-a-date"),
        harness.open_body(credential_timestamp="2026-12-16T10:00:00"),
        harness.open_body(size="not-decimal"),
        harness.open_body(size="NaN"),
        harness.open_body(reference_price="Infinity"),
        harness.open_body(confirmed_real_money=False),
    ):
        resp = harness.client.post(
            "/api/futures-keeper/live/open", json=bad_body, headers=harness.cookie_headers()
        )
        assert resp.status_code == 422

    stale_price = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(reference_price_at=(harness.now - timedelta(minutes=6)).isoformat()),
        headers=harness.cookie_headers(),
    )
    assert stale_price.status_code == 409
    assert stale_price.json()["detail"]["error_code"] == "stale_reference_price"

    over_cap = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(size="0.01", reference_price="3000"),
        headers=harness.cookie_headers(),
    )
    assert over_cap.status_code == 409
    assert over_cap.json()["detail"]["error_code"] == "request_invalid_payload"

    stale_bind = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(credential_public_id=str(uuid7())),
        headers=harness.cookie_headers(),
    )
    assert stale_bind.status_code == 409
    assert stale_bind.json()["detail"]["error_code"] == "binding_stale"

    unknown_wallet = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(str(uuid7()), wallet_public_id=str(uuid7())),
        headers=harness.cookie_headers(),
    )
    assert unknown_wallet.status_code == 404

    harness.settings.values[FUTURES_KEEPER_SWITCH] = "off"
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == "switch_off"
    )
    harness.settings.values[FUTURES_KEEPER_SWITCH] = "on"

    harness.settings.values[LIVE_TRADING_MODE] = "halted"
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == "live_trading_disabled"
    )
    harness.settings.values[LIVE_TRADING_MODE] = "enabled"

    harness.settings.values[FUTURES_KEEPER_TARGETS] = {ETH: {**TARGET, "value_usd": "bad"}}
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == "bad_settings"
    )
    harness.settings.values[FUTURES_KEEPER_TARGETS] = {}
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == "bad_settings"
    )
    harness.settings.values[FUTURES_KEEPER_TARGETS] = {ETH: TARGET}

    harness.now = datetime(2026, 12, 16, 8, 30, tzinfo=UTC)
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == STRATEGY_CONFLICT_REASON
    )
    harness.now = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)

    async def seed_loss() -> None:
        """Persist one finished BTC loss round exceeding the 15 USD loss limit."""
        tables = KeeperTables(harness.repo, harness.settings)
        scope = KeeperScope(harness.binding.wallet_public_id, "live", BTC)
        o_open = KeeperOrder(scope, harness.now.date(), 0, "open", 1)
        o_close = KeeperOrder(scope, harness.now.date(), 0, "close", 1)
        open_px = Decimal("3000")
        close_px = Decimal("1000")
        await tables.save(
            [
                KeeperRecord(o_open, SENT, BUY, LOT, harness.now, open_px, ends_at=harness.now),
                KeeperRecord(o_open, ACCEPTED, BUY, LOT, harness.now, open_px),
                KeeperRecord(o_close, SENT, SELL, LOT, harness.now, close_px),
                KeeperRecord(o_close, ACCEPTED, SELL, LOT, harness.now, close_px),
                KeeperRecord(o_open, FINISHED, BUY, Decimal(0), harness.now),
            ]
        )

    anyio.run(seed_loss)
    loss_state = harness.client.get("/api/futures-keeper/live/state").json()
    assert Decimal(loss_state["wallet_result_usd"]) <= Decimal("-15")
    eth_loss_preview = next(item for item in loss_state["contracts"] if item["instrument"] == ETH)
    assert eth_loss_preview["loss_limit_reached"] is True
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == "loss_limit_reached"
    )

    async def latch_stop() -> None:
        """Latch live halt."""
        async with harness.repo.session() as session:
            await latch_live_halt(session, "stop", SYSTEM_ACTOR)
            await session.commit()

    anyio.run(latch_stop)
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).json()["detail"]["error_code"]
        == LIVE_HALT_LATCHED
    )


@pytest.mark.parametrize(
    ("condition", "wallet_result", "expected_code"),
    [
        ("reset", Decimal("-20"), None),
        ("trip", Decimal(0), "loss_limit_reached"),
        ("account_mismatch", Decimal(0), "loss_account_mismatch"),
        ("foreign", Decimal(0), "loss_foreign_position"),
        ("unknown", Decimal(0), "loss_result_unknown"),
        ("fallback_cap", Decimal("-8"), "loss_limit_reached"),
        ("sibling_cap", Decimal("-5"), "loss_limit_reached"),
        ("bad_sibling", Decimal(0), "bad_settings"),
    ],
)
def test_state_and_open_share_the_wallet_loss_guard(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
    condition: str,
    wallet_result: Decimal,
    expected_code: str | None,
) -> None:
    """Use durable wallet risk for browser readiness and keep cumulative results visible.

    Given: A verified wallet with a scoped loss state, or an applicable wallet-wide ceiling.
    When: The owner reads readiness, requests confirmation, and submits signed opening terms.
    Then: The routes agree on the block and the preview retains the cumulative realized result.
    """
    now = harness.now
    wallet = harness.binding.wallet_public_id
    trip = KeeperLossTrip(wallet, "live", now, Decimal("-20"), Decimal("8"), "a" * 64)
    states = {
        "reset": KeeperLossState(None, reset_at=now, baseline_usd=wallet_result),
        "trip": KeeperLossState(trip),
        "account_mismatch": KeeperLossState(None, unknown_since=now, account_mismatch=True),
        "foreign": KeeperLossState(None, foreign_position_since=now),
        "unknown": KeeperLossState(None, unknown_since=now),
    }
    read_loss = AsyncMock(return_value=states.get(condition, KeeperLossState(None)))
    monkeypatch.setattr(KeeperTables, "read_loss_state", read_loss)
    rate = Decimal("1.10") if condition == "sibling_cap" else None
    monkeypatch.setattr(KeeperTables, "read_loss_usd_rate", AsyncMock(return_value=rate))
    monkeypatch.setattr(routes, "_wallet_live_result", lambda _records, _wallet: wallet_result)
    if condition in {"sibling_cap", "bad_sibling"}:
        harness.settings.values[FUTURES_KEEPER_TARGETS] = {
            ETH: TARGET,
            BTC: {**TARGET, "loss_limit_usd": "5" if condition == "sibling_cap" else "bad"},
        }

    state_response = harness.client.get("/api/futures-keeper/live/state")
    assert state_response.status_code == 200
    state = state_response.json()
    assert Decimal(state["wallet_result_usd"]) == wallet_result
    assert (state["live_obstacle"] is None) is (expected_code is None)
    assert state["live_obstacle_code"] == expected_code
    eth = next(preview for preview in state["contracts"] if preview["instrument"] == ETH)
    assert eth["loss_limit_reached"] is (expected_code == "loss_limit_reached")

    body = harness.open_body()
    terms = {
        key: value for key, value in body.items() if key in FuturesKeeperLiveOpenTerms.model_fields
    }
    path = "/api/futures-keeper/live/open"
    headers = harness.cookie_headers()
    confirmation = harness.client.post(f"{path}/confirmation", json=terms, headers=headers)
    submitted = harness.client.post(path, json=body, headers=headers)
    if condition != "bad_sibling":
        assert read_loss.await_count == 3
        read_loss.assert_awaited_with(wallet, "live")
    if expected_code is None:
        assert confirmation.status_code == 200 and submitted.status_code == 202
    else:
        for response in (confirmation, submitted):
            assert response.status_code == 409
            assert response.json()["detail"]["error_code"] == expected_code
        assert harness.client.get("/api/futures-keeper/live/state").json()["active_requests"] == []


@pytest.mark.parametrize("lookup", ["read_loss_state", "read_loss_usd_rate"])
def test_unreadable_loss_guard_blocks_openings_but_shows_the_open_request(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, lookup: str
) -> None:
    """Refuse a new opening without hiding the request that the owner may have to close.

    Given: An accepted opening, and a loss guard or a rate that can't be read.
    When: The owner reads the state and submits another opening.
    Then: The state names the obstacle and still has the request, and the opening is refused.
    """
    path = "/api/futures-keeper/live/open"
    first = harness.client.post(path, json=harness.open_body(), headers=harness.cookie_headers())
    assert first.status_code == 202
    monkeypatch.setattr(KeeperTables, lookup, AsyncMock(side_effect=TimeoutError("db")))

    state = harness.client.get("/api/futures-keeper/live/state")
    assert state.status_code == 200
    assert state.json()["live_obstacle_code"] == "loss_result_unknown"
    assert [row["public_id"] for row in state.json()["active_requests"]] == [
        first.json()["request"]["public_id"]
    ]
    refused = harness.client.post(path, json=harness.open_body(), headers=harness.cookie_headers())
    assert refused.status_code == 503
    assert refused.json()["detail"]["error_code"] == "request_outcome_unknown"


@pytest.mark.parametrize(
    ("obstacle", "code", "answer"),
    [
        ("stop", LIVE_HALT_LATCHED, (409, LIVE_HALT_LATCHED)),
        ("switch", "switch_off", (409, "switch_off")),
        ("trading", "live_trading_disabled", (409, "live_trading_disabled")),
        ("unreadable", "instructions_unreadable", (503, "request_outcome_unknown")),
    ],
)
def test_state_names_the_platform_obstacle_of_an_opening(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
    obstacle: str,
    code: str,
    answer: tuple[int, str],
) -> None:
    """Give the browser a stable code for the obstacle that an opening would meet.

    Given: The stop, the switch, the trading mode or an unreadable input blocks openings.
    When: The owner reads the state and submits an opening.
    Then: The state names the code, and the opening isn't accepted.
    """

    async def latch_stop() -> None:
        """Latch the live stop."""
        async with harness.repo.session() as session:
            await latch_live_halt(session, "stop", SYSTEM_ACTOR)
            await session.commit()

    if obstacle == "stop":
        anyio.run(latch_stop)
    elif obstacle == "switch":
        harness.settings.values[FUTURES_KEEPER_SWITCH] = "off"
    elif obstacle == "trading":
        harness.settings.values[LIVE_TRADING_MODE] = "halted"
    else:
        monkeypatch.setattr(
            KeeperTables, "_read_durable_flat_cutoffs", AsyncMock(side_effect=TimeoutError("db"))
        )

    state = harness.client.get("/api/futures-keeper/live/state").json()
    assert state["live_obstacle_code"] == code and state["live_obstacle"]
    submitted = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert (submitted.status_code, submitted.json()["detail"]["error_code"]) == answer
    assert harness.client.get("/api/futures-keeper/live/state").json()["active_requests"] == []


def test_uncertain_database_and_missing_settings_service_return_503(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return HTTP 503 without claiming refusal whenever settings or database reads/writes fail.

    Given: Missing ``settings_service`` or ``TimeoutError`` on settings, binding, idempotency,
        readiness, enqueue, active list, and status queries.
    When: Each owner endpoint executes.
    Then: Every failure returns HTTP 503 with structured ``error_code`` and never claims refusal.
    """
    harness.app.state.settings_service = None
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 503
    harness.app.state.settings_service = harness.settings

    monkeypatch.setattr(
        harness.settings, "get_setting_fresh", AsyncMock(side_effect=TimeoutError("db"))
    )
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 503
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(
        KeeperTables, "resolve_live_binding", AsyncMock(side_effect=TimeoutError("db"))
    )
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 503
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(
        KeeperTables, "list_active_live_requests", AsyncMock(side_effect=TimeoutError("db"))
    )
    assert harness.client.get("/api/futures-keeper/live/state").status_code == 503
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(
        KeeperTables,
        "find_live_request_by_idempotency_key",
        AsyncMock(side_effect=TimeoutError("db")),
    )
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    assert (
        harness.client.post(
            "/api/futures-keeper/live/close",
            json=harness.close_body(str(uuid7())),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(
        KeeperTables, "read_instructions", AsyncMock(side_effect=TimeoutError("db"))
    )
    assert (
        harness.client.post(
            "/api/futures-keeper/live/open",
            json=harness.open_body(),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(
        KeeperTables, "enqueue_live_open", AsyncMock(side_effect=TimeoutError("db"))
    )
    resp_open_503 = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(),
        headers=harness.cookie_headers(),
    )
    assert resp_open_503.status_code == 503
    assert resp_open_503.json()["detail"]["error_code"] == "request_outcome_unknown"
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(KeeperTables, "get_live_request", AsyncMock(side_effect=TimeoutError("db")))
    assert (
        harness.client.post(
            "/api/futures-keeper/live/close",
            json=harness.close_body(str(uuid7())),
            headers=harness.cookie_headers(),
        ).status_code
        == 503
    )
    monkeypatch.undo()
    monkeypatch.setattr(
        routes, "get_token_manager", lambda: AsyncMock(verify_token_with_db=harness.verify_mock)
    )
    monkeypatch.setattr(routes, "_clock", lambda: harness.now)

    monkeypatch.setattr(KeeperTables, "get_live_request", AsyncMock(side_effect=TimeoutError("db")))
    assert harness.client.get(f"/api/futures-keeper/live/requests/{uuid7()}").status_code == 503


def test_app_mounts_futures_keeper_routes_and_clock_is_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mount all four owner routes on ``create_app()`` with valid OpenAPI and UTC clock.

    Given: The real FastAPI app factory and the module's default clock helper.
    When: ``create_app()`` builds routes and OpenAPI, and ``routes._clock()`` is called.
    Then: Every live owner route is registered under ``/api/futures-keeper/live`` and the
        default clock returns a timezone-aware UTC timestamp.
    """
    monkeypatch.setattr(routes, "get_settings", lambda: MagicMock(master_password="fixture-secret"))
    assert routes._confirmation_secret() == "fixture-secret"
    app = create_app()
    schema = app.openapi()
    paths = schema["paths"]
    assert "/api/futures-keeper/live/state" in paths
    assert "/api/futures-keeper/live/open" in paths
    assert "/api/futures-keeper/live/close" in paths
    assert "/api/futures-keeper/live/open/confirmation" in paths
    assert "/api/futures-keeper/live/close/confirmation" in paths
    assert "/api/futures-keeper/live/requests/by-idempotency-key" in paths
    assert "/api/futures-keeper/live/requests/{request_public_id}" in paths
    now = routes._clock()
    assert now.tzinfo is UTC


def _confirm_fields(issued: Response, field_name: str) -> JsonObject:
    """Copy the proof and UUID returned by the real confirmation route."""
    intent = FuturesKeeperConfirmation.model_validate_json(issued.content)
    return {
        "idempotency_key": intent.idempotency_key,
        "confirmation_proof": intent.confirmation_proof,
        field_name: True,
    }


def test_confirmation_expiry_is_rechecked_after_account_lock(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject expired unused consent even if it was valid before lock acquisition.

    Given: The owner received real signed terms before the two-minute expiry.
    When: The confirmation waits for the account and wallet locks past expiry.
    Then: The write refuses and the exact recovery read shows no accepted receipt.
    """
    payload = harness.open_body()
    terms = {
        key: value
        for key, value in payload.items()
        if key in FuturesKeeperLiveOpenTerms.model_fields
    }
    path = "/api/futures-keeper/live/open"
    issued = harness.client.post(
        f"{path}/confirmation", json=terms, headers=harness.cookie_headers()
    )
    assert issued.status_code == 200 and issued.headers["Cache-Control"] == "private, no-store"
    submitted = terms | _confirm_fields(issued, "confirmed_real_money")
    invalid = harness.client.post(
        path, json=submitted | {"size": "0.007"}, headers=harness.cookie_headers()
    )
    assert invalid.status_code == 409
    assert invalid.json()["detail"]["error_code"] == "confirmation_invalid"
    origin = harness.client.post(
        path,
        json=submitted,
        headers=harness.cookie_headers() | {"Origin": "https://other.invalid"},
    )
    assert origin.status_code == 403
    tampered = harness.client.post(
        path, json=submitted | {"confirmation_proof": "bad-token"}, headers=harness.cookie_headers()
    )
    assert tampered.status_code == 409
    assert tampered.json()["detail"]["error_code"] == "confirmation_invalid"
    original = request_store._lock_account_and_wallet

    async def acquire(session: AsyncSession, slot: KeeperAccountSlot, wallet: str) -> None:
        """Advance the clock only after the actual durable enqueue locks are acquired."""
        await original(session, slot, wallet)
        harness.now += timedelta(minutes=2)

    monkeypatch.setattr(request_store, "_lock_account_and_wallet", acquire)
    response = harness.client.post(path, json=submitted, headers=harness.cookie_headers())
    assert response.status_code == 409
    assert response.json()["detail"]["error_code"] == "confirmation_expired"
    assert harness.recover(submitted["idempotency_key"]).status_code == 404


def test_recover_exact_receipt_after_confirmation_expires_and_web_switch_is_off(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recover a committed opening without rerunning readiness, proof or enqueue.

    Given: An accepted opening whose response may have been lost.
    When: The owner checks the original exact key after the feature and proof expire.
    Then: Recovery returns the same private receipt and wrong scopes share an uncached 404.
    """
    payload = harness.open_body()
    path = "/api/futures-keeper/live/open"
    created = harness.client.post(path, json=payload, headers=harness.cookie_headers())
    assert created.status_code == 202
    harness.now += timedelta(minutes=3)
    harness.settings.values[FUTURES_KEEPER_OWNER_WEB_ENABLED] = False
    key = payload["idempotency_key"]
    for method in (
        "read_instructions",
        "resolve_live_binding",
        "enqueue_live_open",
        "enqueue_live_close",
    ):
        monkeypatch.setattr(KeeperTables, method, AsyncMock(side_effect=AssertionError(method)))
    recovered = harness.recover(key)
    assert recovered.status_code == 200
    assert recovered.headers["Cache-Control"] == "private, no-store"
    assert recovered.json() == created.json()
    for wrong_wallet, wrong_key in (
        (str(uuid7()), key),
        (None, f" {key}"),
        (None, str(uuid7())),
    ):
        missing = harness.recover(wrong_key, wrong_wallet)
        assert missing.status_code == 404
        assert missing.headers["Cache-Control"] == "private, no-store"


def _confirmation_end(key: JsonValue) -> datetime:
    """Return the first moment at which no process can accept a key any more."""
    issued_at = datetime.fromtimestamp(UUID(str(key)).time / 1000, UTC)
    return issued_at + timedelta(minutes=2, seconds=30)


def _open_through_keeper(harness: _Harness) -> str:
    """Fill one browser opening at the synthetic venue and return its request."""
    clock = FakeClock(harness.now)
    tables = KeeperTables(harness.repo, harness.settings, selection=_selection(harness.binding))
    venue = _LedgerVenue(tables, clock)
    keeper = FuturesTargetKeeper(tables, venue, harness.binding.wallet_public_id, clock)
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    anyio.run(keeper.make_pass)
    return str(opening.json()["request"]["public_id"])


@pytest.mark.parametrize(
    ("action", "late_code"), [("open", "stale_reference_price"), ("close", "confirmation_expired")]
)
def test_lost_submission_is_denied_only_once_it_cannot_be_accepted(
    harness: _Harness, action: str, late_code: str
) -> None:
    """Give a final answer about a lost submission only after its confirmation has ended.

    Given: The owner has a confirmation, but the submission didn't reach the server.
    When: The owner asks for its key just before and just after the confirmation has ended.
    Then: The early answer leaves it open, the late one is final, and a late submission is refused.
    """
    parent = _open_through_keeper(harness) if action == "close" else None
    body = harness.open_body() if parent is None else harness.close_body(parent)
    end = _confirmation_end(body["idempotency_key"])
    active = harness.client.get("/api/futures-keeper/live/state").json()["active_requests"]

    harness.now = end - timedelta(microseconds=1)
    early = harness.recover(body["idempotency_key"])
    assert early.status_code == 404
    assert early.json() == {"detail": "Live futures keeper request not found"}

    harness.now = end
    final = harness.recover(body["idempotency_key"])
    assert final.status_code == 410
    assert final.json()["detail"]["error_code"] == "request_never_accepted"
    assert final.headers["Cache-Control"] == "private, no-store"

    late = harness.client.post(
        f"/api/futures-keeper/live/{action}", json=body, headers=harness.cookie_headers()
    )
    assert late.status_code == 409 and late.json()["detail"]["error_code"] == late_code
    assert harness.client.get("/api/futures-keeper/live/state").json()["active_requests"] == active
    assert harness.recover(body["idempotency_key"]).status_code == 410


@pytest.mark.parametrize("asker", ["wallet", "owner"])
def test_key_of_an_accepted_request_is_never_denied(harness: _Harness, asker: str) -> None:
    """Don't deny an accepted request to an asker who may not see it.

    Given: An accepted opening, and a lookup with another wallet or in another owner's session.
    When: The lookup comes after the confirmation has ended.
    Then: The answer is the plain 404 of an unknown request, so the asker stays careful.
    """
    body = harness.open_body()
    accepted = harness.client.post(
        "/api/futures-keeper/live/open", json=body, headers=harness.cookie_headers()
    )
    assert accepted.status_code == 202, accepted.text
    harness.now = _confirmation_end(body["idempotency_key"])
    if asker == "owner":
        harness.verify_mock.return_value = _claims(_add_owner(harness))
    hidden = harness.recover(body["idempotency_key"], str(uuid7()) if asker == "wallet" else None)
    assert hidden.status_code == 404
    assert hidden.headers["Cache-Control"] == "private, no-store"


def test_recovery_waits_for_a_submission_that_is_still_committing(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return the receipt of a slow submission instead of a premature denial.

    Given: A submission has passed its last expiry check but hasn't committed.
    When: The owner asks for its key after the confirmation has ended.
    Then: The answer waits for the commit and is the receipt.
    """
    body = harness.open_body()
    checked, release = Event(), Event()
    original = KeeperTables._verify_new_owner_request

    async def verify_slowly(
        tables: KeeperTables,
        session: AsyncSession,
        request: NewKeeperOpenRequest,
        expires_at: datetime,
        clock: Callable[[], datetime],
    ) -> None:
        """Keep the transaction open after the last check until the test lets it go on."""
        await original(tables, session, request, expires_at, clock)
        checked.set()
        assert await asyncio.to_thread(release.wait, _THREAD_PATIENCE)

    monkeypatch.setattr(KeeperTables, "_verify_new_owner_request", verify_slowly)
    with ThreadPoolExecutor(max_workers=2) as browser:
        submission = browser.submit(
            harness.client.post,
            "/api/futures-keeper/live/open",
            json=body,
            headers=harness.cookie_headers(),
        )
        assert checked.wait(_THREAD_PATIENCE)
        harness.now = _confirmation_end(body["idempotency_key"])
        lookup = browser.submit(harness.recover, body["idempotency_key"])
        with pytest.raises(TimeoutError):
            lookup.result(timeout=0.5)
        release.set()
        accepted = submission.result(timeout=_THREAD_PATIENCE)
        recovered = lookup.result(timeout=_THREAD_PATIENCE)
    assert accepted.status_code == 202
    assert recovered.status_code == 200
    assert recovered.json() == accepted.json()


def test_submission_that_took_too_long_can_be_repeated_with_its_key(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave nothing behind when the database is too slow for an opening.

    Given: A submission that holds the write lock of a database that stops answering.
    When: Its time limit ends it, then the browser looks for the key and submits it again.
    Then: The outcome is unknown, the lookup denies nothing, and the repetition is accepted.
    """
    path = "/api/futures-keeper/live/open"
    body = harness.open_body()
    enqueue = KeeperTables.enqueue_live_open

    async def never_answer(session: AsyncSession) -> LiveHaltState:
        """Keep the write transaction open until the time limit cancels it."""
        assert session.in_transaction()
        answer: asyncio.Future[LiveHaltState] = asyncio.get_running_loop().create_future()
        return await answer

    async def enqueue_too_slowly(
        tables: KeeperTables,
        request: NewKeeperOpenRequest,
        *,
        expires_at: datetime,
        clock: Callable[[], datetime],
    ) -> LiveManualRequest:
        """Give a short limit to this call alone, which has to run into it on any machine."""
        with pytest.MonkeyPatch.context() as stalled:
            stalled.setattr(database, "DATABASE_PATIENCE", 0.05)
            stalled.setattr(database, "read_fenced_live_halt", never_answer)
            return await enqueue(tables, request, expires_at=expires_at, clock=clock)

    with monkeypatch.context() as patched:
        patched.setattr(KeeperTables, "enqueue_live_open", enqueue_too_slowly)
        late = harness.client.post(path, json=body, headers=harness.cookie_headers())
    assert late.status_code == 503
    assert late.json()["detail"]["error_code"] == "request_outcome_unknown"
    assert "TimeoutError" in late.json()["detail"]["message"]
    assert harness.recover(body["idempotency_key"]).status_code == 404

    repeated = harness.client.post(path, json=body, headers=harness.cookie_headers())
    assert repeated.status_code == 202, repeated.text
    assert harness.recover(body["idempotency_key"]).json() == repeated.json()


def test_unreadable_key_lookup_keeps_the_outcome_unknown(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deny nothing when the locked read fails.

    Given: A lost submission whose confirmation has ended.
    When: The database doesn't answer the lookup under the lock of the key.
    Then: The route answers 503 and leaves the outcome unknown.
    """
    body = harness.open_body()
    harness.now = _confirmation_end(body["idempotency_key"])
    monkeypatch.setattr(
        KeeperTables, "idempotency_key_is_unused", AsyncMock(side_effect=TimeoutError("db"))
    )
    answer = harness.recover(body["idempotency_key"])
    assert answer.status_code == 503
    assert answer.json()["detail"]["error_code"] == "request_outcome_unknown"


async def _rotate_credential(
    harness: _Harness,
    account_id: str,
    environment: Literal["production", "demo"],
    *,
    prove: bool = True,
) -> ExecutionClientSelection:
    """Rotate a fixture credential and optionally bind the evidence for the loaded client."""
    wallet = harness.binding.wallet_public_id
    credential, session_id = str(uuid7()), str(uuid7())
    now = datetime.now(UTC)
    async with harness.repo.session() as session:
        await session.execute(
            update(WalletCredential)
            .where(
                WalletCredential.wallet_public_id == wallet,
                WalletCredential.known_to == KNOWN_TO_MAX,
            )
            .values(known_to=now)
        )
        session.add(
            WalletCredential(
                public_id=credential,
                session_id=session_id,
                sequence_id=1,
                timestamp=now,
                wallet_public_id=wallet,
                exchange="kraken_futures",
                credential_type="api_key_secret",
                encrypted_payload="fixture-only",
            )
        )
        await session.commit()
    selection = _selection(
        replace(
            harness.binding,
            native_account_id=account_id,
            environment=environment,
            credential_public_id=credential,
            credential_timestamp=now,
        )
    )
    if prove:
        attempt_id = str(uuid7())
        attempt = await begin_native_account_read(
            harness.repo,
            selection,
            ExecutionEvidenceIdentity(public_id=attempt_id, session_id=session_id, sequence_id=2),
        )
        await retain_native_account_identity(
            harness.repo,
            attempt_id,
            NativeAccountPublicIdentity(
                client_selection=selection,
                account_uid=account_id,
                general_access="FULL_ACCESS",
                transfer_access="NO_ACCESS",
                request_started_at=attempt.payload.started_at,
                observed_at=attempt.payload.started_at,
            ),
            ExecutionEvidenceIdentity(public_id=str(uuid7()), session_id=session_id, sequence_id=3),
        )
    return selection


@pytest.mark.parametrize("rotation", ["same", "other_account", "other_environment", "unproved"])
def test_scoped_close_survives_restart_only_on_original_account(
    harness: _Harness, rotation: str
) -> None:
    """Retain the parent open and its recovery state while binding is missing or different.

    Given: A committed opening and close, followed by replacement of the loaded key.
    When: The reused and restarted keepers observe a position with the new key.
    Then: Only proven same-account rotation can send the exact reduce-only close.
    """
    binding = harness.binding
    clock = FakeClock(harness.now)
    original_tables = KeeperTables(harness.repo, harness.settings, selection=_selection(binding))
    venue = _LedgerVenue(original_tables, clock)
    keeper = FuturesTargetKeeper(original_tables, venue, binding.wallet_public_id, clock)
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    open_id = opening.json()["request"]["public_id"]
    anyio.run(keeper.make_pass)
    assert venue.sizes[ETH] > 0
    close_terms = {"wallet_public_id": binding.wallet_public_id, "parent_open_public_id": open_id}

    harness.settings.values[FUTURES_KEEPER_OWNER_WEB_ENABLED] = False
    issued = harness.client.post(
        "/api/futures-keeper/live/close/confirmation",
        json=close_terms,
        headers=harness.cookie_headers(),
    )
    assert issued.status_code == 200
    close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=close_terms | _confirm_fields(issued, "confirmed_close"),
        headers=harness.cookie_headers(),
    )
    assert close.status_code == 202

    async def rotate() -> ExecutionClientSelection:
        """Install the requested synthetic credential and evidence."""
        return await _rotate_credential(
            harness,
            str(uuid7()) if rotation == "other_account" else binding.native_account_id,
            "demo" if rotation == "other_environment" else "production",
            prove=rotation != "unproved",
        )

    selected = anyio.run(rotate)
    clock.now += ORDER_PAUSE * 2
    anyio.run(keeper.make_pass)
    assert [record.order.purpose for record in venue.sent] == ["open"]
    state = harness.client.get("/api/futures-keeper/live/state").json()
    assert {row["public_id"] for row in state["active_requests"]} == {
        open_id,
        close.json()["request"]["public_id"],
    }
    assert any(row["close_blocked"] for row in state["active_requests"])
    if rotation == "unproved":
        assert state["binding"] is None

    if rotation != "same":
        denied = harness.client.post(
            "/api/futures-keeper/live/close/confirmation",
            json=close_terms,
            headers=harness.cookie_headers(),
        )
        expected = (
            "request_invalid_identity"
            if rotation in ("unproved", "other_account")
            else "request_close_target_mismatch"
        )
        assert denied.status_code == 409 and denied.json()["detail"]["error_code"] == expected

    reloaded = KeeperTables(harness.repo, harness.settings, selection=selected)
    venue.ledger = reloaded
    restarted = FuturesTargetKeeper(reloaded, venue, binding.wallet_public_id, clock)
    anyio.run(restarted.make_pass)
    if rotation == "same":
        assert [record.order.purpose for record in venue.sent] == ["open", "close"]
        assert venue.sizes[ETH] == 0
    else:
        assert [record.order.purpose for record in venue.sent] == ["open"]
        assert venue.sizes[ETH] > 0


@pytest.mark.parametrize("web_enabled", [True, False])
def test_close_is_accepted_after_a_proven_credential_rotation(
    harness: _Harness, web_enabled: bool
) -> None:
    """Let the owner close an open round that was opened with an earlier credential.

    Given: A filled browser opening, then a verified new credential of the same account.
    When: The owner first asks for the close after the rotation, with openings on or off.
    Then: The close is accepted, and the restarted keeper reduces the position to zero.
    """
    binding = harness.binding
    clock = FakeClock(harness.now)
    tables = KeeperTables(harness.repo, harness.settings, selection=_selection(binding))
    venue = _LedgerVenue(tables, clock)
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    anyio.run(FuturesTargetKeeper(tables, venue, binding.wallet_public_id, clock).make_pass)
    assert venue.sizes[ETH] > 0

    async def rotate() -> ExecutionClientSelection:
        """Install a verified new credential of the same account."""
        return await _rotate_credential(harness, binding.native_account_id, "production")

    rotated = KeeperTables(harness.repo, harness.settings, selection=anyio.run(rotate))
    harness.settings.values[FUTURES_KEEPER_OWNER_WEB_ENABLED] = web_enabled
    terms = {
        "wallet_public_id": binding.wallet_public_id,
        "parent_open_public_id": opening.json()["request"]["public_id"],
    }
    issued = harness.client.post(
        "/api/futures-keeper/live/close/confirmation", json=terms, headers=harness.cookie_headers()
    )
    close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=terms | _confirm_fields(issued, "confirmed_close"),
        headers=harness.cookie_headers(),
    )
    assert close.status_code == 202

    clock.now += ORDER_PAUSE * 2
    venue.ledger = rotated
    anyio.run(FuturesTargetKeeper(rotated, venue, binding.wallet_public_id, clock).make_pass)
    assert [record.order.purpose for record in venue.sent] == ["open", "close"]
    assert venue.sizes[ETH] == 0


@pytest.mark.parametrize(
    ("account_mismatch", "code"),
    [(False, "loss_result_unknown"), (True, "loss_account_mismatch")],
    ids=["unknown", "account"],
)
def test_close_leaves_while_a_stored_loss_flag_blocks_openings(
    harness: _Harness, account_mismatch: bool, code: str
) -> None:
    """Close a position although the stored loss guard refuses every opening.

    Given: A filled browser opening, and then a stored unknown loss or wrong account.
    When: The owner closes, and the flag is stored again after a restarted keeper has prepared
        the order.
    Then: The state refuses openings, and the venue still gets the reduce-only close.
    """
    binding = harness.binding
    clock = FakeClock(harness.now)
    tables = KeeperTables(harness.repo, harness.settings, selection=_selection(binding))
    venue = _LedgerVenue(tables, clock)
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    anyio.run(FuturesTargetKeeper(tables, venue, binding.wallet_public_id, clock).make_pass)
    assert venue.sizes[ETH] > 0

    async def store_flag() -> None:
        """Say as another loop of this wallet that nobody knows its loss."""
        await KeeperTables(harness.repo, harness.settings).set_loss_unknown(
            binding.wallet_public_id, "live", clock.now, account_mismatch=account_mismatch
        )

    anyio.run(store_flag)
    state = harness.client.get("/api/futures-keeper/live/state").json()
    assert state["live_obstacle_code"] == code
    close = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(opening.json()["request"]["public_id"]),
        headers=harness.cookie_headers(),
    )
    assert close.status_code == 202

    clock.now += ORDER_PAUSE * 2
    venue.before_dispatch = store_flag
    anyio.run(FuturesTargetKeeper(tables, venue, binding.wallet_public_id, clock).make_pass)
    assert venue.guard_decisions == [True, True]
    assert [record.order.purpose for record in venue.sent] == ["open", "close"]
    assert venue.sizes[ETH] == 0


@pytest.mark.parametrize(
    "other", ["wallet", "exchange", "mode", "environment", "credential", "account"]
)
def test_close_needs_the_loaded_client_of_its_own_opening(harness: _Harness, other: str) -> None:
    """Refuse a close as soon as one part of the loaded client belongs to something else.

    Given: A filled browser opening, and the loaded client that opened it.
    When: The last check runs for that client, and then with a single part of it exchanged.
    Then: Only the unchanged client may close.
    """
    binding = harness.binding
    selection = _selection(binding)
    tables = KeeperTables(harness.repo, harness.settings, selection=selection)
    _open_through_keeper(harness)
    instructions = anyio.run(tables.read_instructions)
    request = instructions.active_manual_request(KeeperScope(binding.wallet_public_id, "live", ETH))
    assert request is not None
    assert anyio.run(tables.manual_close_is_current, request)

    if other == "account":
        request = replace(request, native_account_id=str(uuid7()))
    else:
        part = {
            "wallet": {"wallet_public_id": str(uuid7())},
            "exchange": {"exchange": "kraken"},
            "mode": {"mode": "paper"},
            "environment": {"environment": "demo"},
            "credential": {"credential_public_id": str(uuid7())},
        }[other]
        tables = KeeperTables(
            harness.repo, harness.settings, selection=selection.model_copy(update=part)
        )
    assert not anyio.run(tables.manual_close_is_current, request)


@pytest.mark.parametrize(
    "change",
    [
        "keeper",
        "mode",
        "trading",
        "stop",
        "owner",
        "web",
        "flat",
        "credential",
        "loss_unknown",
        "loss_account",
    ],
)
def test_browser_open_revalidates_current_authority_after_claim(
    harness: _Harness,
    change: str,
) -> None:
    """Stop a claimed opening when an operator or owner setting changes before delivery.

    Given: A valid browser opening has committed its claim to the journal.
    When: A fresh setting or mode, the stop, a newer operator flat, a deactivation, another
        credential or a stored flag of the loss guard arrives before the send.
    Then: The guarded venue receives no opening.
    """
    clock = FakeClock(harness.now)
    tables = KeeperTables(harness.repo, harness.settings, selection=_selection(harness.binding))
    venue = _LedgerVenue(tables, clock)

    async def invalidate() -> None:
        """Apply the change after the journaled claim and before guarded dispatch."""
        if change == "owner":
            async with harness.repo.session() as session:
                await session.execute(
                    update(User).where(User.public_id == harness.owner_id).values(is_active=False)
                )
                await session.commit()
        elif change == "stop":
            async with harness.repo.session() as session:
                await latch_live_halt(session, "test stop", SYSTEM_ACTOR)
                await session.commit()
        elif change == "credential":
            await _rotate_credential(harness, harness.binding.native_account_id, "production")
        elif change in {"loss_unknown", "loss_account"}:
            await KeeperTables(harness.repo, harness.settings).set_loss_unknown(
                harness.binding.wallet_public_id,
                "live",
                clock.now,
                account_mismatch=change == "loss_account",
            )
        elif change == "flat":
            clock.now += timedelta(seconds=1)
            harness.settings.values[FUTURES_KEEPER_REQUEST] = KeeperRequest(
                instrument=ETH,
                mode="live",
                side=None,
                size=None,
                asked_by=harness.owner_id,
                asked_at=clock.now,
            ).document
        else:
            setting, value = {
                "keeper": (FUTURES_KEEPER_SWITCH, "off"),
                "mode": (FUTURES_KEEPER_SWITCH, "dry_run"),
                "trading": (LIVE_TRADING_MODE, "halted"),
                "web": (FUTURES_KEEPER_OWNER_WEB_ENABLED, False),
            }[change]
            harness.settings.values[setting] = value

    venue.before_dispatch = invalidate
    opening = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert opening.status_code == 202
    keeper = FuturesTargetKeeper(tables, venue, harness.binding.wallet_public_id, clock)
    anyio.run(keeper.make_pass)
    assert venue.guard_decisions == [False]
    assert venue.sent == []
    journal = anyio.run(tables.load, "live")
    assert any(row.event == SENT for records in journal.values() for row in records)


def test_independent_browser_tabs_share_the_native_account_slot(harness: _Harness) -> None:
    """Serialize separately confirmed openings submitted by two browser tabs.

    Given: Two server-issued unused proofs for the same owner, terms and native account.
    When: Two browser submissions start concurrently using their separate keys.
    Then: One request commits and the conflict returns the owner's exact active receipt.
    """
    path = "/api/futures-keeper/live/open"
    terms = {
        key: value
        for key, value in harness.open_body().items()
        if key in FuturesKeeperLiveOpenTerms.model_fields
    }
    submissions = [
        terms
        | _confirm_fields(
            harness.client.post(
                f"{path}/confirmation", json=terms, headers=harness.cookie_headers()
            ),
            "confirmed_real_money",
        )
        for _ in range(2)
    ]
    assert submissions[0]["idempotency_key"] != submissions[1]["idempotency_key"]
    ready = Barrier(2, timeout=_THREAD_PATIENCE)

    def commit(body: JsonObject) -> Response:
        """Synchronize independent browser submissions at the request boundary."""
        ready.wait()
        return harness.client.post(path, json=body, headers=harness.cookie_headers())

    with ThreadPoolExecutor(max_workers=2) as browser:
        accepted, rejected = sorted(
            browser.map(commit, submissions), key=lambda response: response.status_code
        )
    assert accepted.status_code == 202
    assert rejected.status_code == 409
    assert rejected.json()["detail"]["request"] == accepted.json()["request"]


@pytest.mark.parametrize("change", ["halt", "owner", "proof"])
def test_enqueue_refuses_authority_changed_after_route_admission(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """Check durable admission after a previously verified condition changes.

    Given: The authenticated owner has signed valid terms and passed route readiness.
    When: STOP, the owner, or the identity proof changes before the insert.
    Then: The admission transaction refuses and no receipt is created.
    """
    body = harness.open_body()
    original = KeeperTables.enqueue_live_open

    async def enqueue(
        tables: KeeperTables,
        request: NewKeeperOpenRequest,
        *,
        expires_at: datetime,
        clock: Callable[[], datetime],
    ) -> LiveManualRequest:
        """Change one proof or permission immediately before opening the write transaction."""
        if change == "proof":
            altered = replace(harness.binding, identity_proof_public_id=str(uuid7()))
            monkeypatch.setattr(tables, "_resolve_live_binding", AsyncMock(return_value=altered))
        else:
            async with harness.repo.session() as session:
                if change == "halt":
                    await latch_live_halt(session, "test change at enqueue", SYSTEM_ACTOR)
                else:
                    await session.execute(
                        update(User)
                        .where(User.public_id == harness.owner_id)
                        .values(is_active=False)
                    )
                await session.commit()
        return await original(tables, request, expires_at=expires_at, clock=clock)

    monkeypatch.setattr(KeeperTables, "enqueue_live_open", enqueue)
    refused = harness.client.post(
        "/api/futures-keeper/live/open", json=body, headers=harness.cookie_headers()
    )
    expected = {
        "halt": LIVE_HALT_LATCHED,
        "owner": "owner_inactive",
        "proof": "request_invalid_identity",
    }
    assert refused.status_code == 409
    assert refused.json()["detail"]["error_code"] == expected[change]
    harness.verify_mock.return_value = _claims(harness.owner_id)
    if change != "owner":
        assert harness.recover(body["idempotency_key"]).status_code == 404


def test_open_and_close_replays_reject_signed_key_collisions(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original immutable request if the confirmation issuer repeats a UUID.

    Given: An accepted opening and a signer forced to reuse its receipt UUID.
    When: The exact owner receives new consent for changed opening terms or a close.
    Then: Both confirmations fail against the original durable payload.
    """
    body = harness.open_body()
    accepted = harness.client.post(
        "/api/futures-keeper/live/open", json=body, headers=harness.cookie_headers()
    )
    assert accepted.status_code == 202
    open_id = accepted.json()["request"]["public_id"]
    assert isinstance(body["idempotency_key"], str)
    repeated = UUID(body["idempotency_key"])
    monkeypatch.setattr(confirmations, "uuid7", lambda: repeated)
    changed = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(size="0.006"),
        headers=harness.cookie_headers(),
    )
    assert changed.status_code == 409
    assert changed.json()["detail"]["error_code"] == "request_idempotency_conflict"
    closed = harness.client.post(
        "/api/futures-keeper/live/close",
        json=harness.close_body(open_id),
        headers=harness.cookie_headers(),
    )
    assert closed.status_code == 409
    assert closed.json()["detail"]["error_code"] == "request_idempotency_conflict"


@pytest.mark.parametrize("winner_price", [Decimal("3000"), Decimal("3001")])
def test_locked_open_replay_checks_the_winners_exact_signed_terms(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, winner_price: Decimal
) -> None:
    """Recheck a same-key row committed after the route's initial lookup.

    Given: The signed opening initially has no receipt.
    When: A competing opening with the same key commits just before the SQLite writer runs.
    Then: The receipt is returned only if the winner's quote matches the signed terms.
    """
    enqueue = KeeperTables.enqueue_live_open

    async def commit_winner(
        tables: KeeperTables,
        request: NewKeeperOpenRequest,
        *,
        expires_at: datetime,
        clock: Callable[[], datetime],
    ) -> LiveManualRequest:
        """Let a real competing transaction win, then call the original locked writer."""
        winner = await enqueue(
            tables,
            replace(request, reference_price=winner_price),
            expires_at=expires_at,
            clock=clock,
        )
        replay = await enqueue(tables, request, expires_at=expires_at, clock=clock)
        assert replay.public_id == winner.public_id and replay.reference_price == winner_price
        return replay

    monkeypatch.setattr(KeeperTables, "enqueue_live_open", commit_winner)
    body = harness.open_body(reference_price="3000")
    response = harness.client.post(
        "/api/futures-keeper/live/open", json=body, headers=harness.cookie_headers()
    )
    receipt = harness.recover(body["idempotency_key"])
    assert receipt.status_code == 200
    stored = receipt.json()["request"]
    assert Decimal(stored["reference_price"]) == winner_price
    if winner_price == Decimal("3000"):
        assert response.status_code == 202
        assert response.json()["request"]["public_id"] == stored["public_id"]
    else:
        assert response.status_code == 409
        assert response.json()["detail"]["error_code"] == "request_idempotency_conflict"


def test_owner_read_and_confirmation_refusals_are_scoped(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep close confirmation and receipt errors distinct from new opening readiness.

    Given: One queued opening and temporarily unavailable settings or receipt queries.
    When: The owner tries to close the queued open, open another wallet, or recover the receipt.
    Then: Precondition errors are scoped, and unavailable reads report 503.
    """
    body = harness.open_body()
    receipt = harness.client.post(
        "/api/futures-keeper/live/open", json=body, headers=harness.cookie_headers()
    )
    assert receipt.status_code == 202
    name = receipt.json()["request"]["public_id"]
    close_terms = {
        "wallet_public_id": harness.binding.wallet_public_id,
        "parent_open_public_id": name,
    }
    close_path = "/api/futures-keeper/live/close/confirmation"
    pending = harness.client.post(close_path, json=close_terms, headers=harness.cookie_headers())
    assert pending.status_code == 409
    assert pending.json()["detail"]["error_code"] == "request_close_target_not_open"
    unknown = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(wallet_public_id=str(uuid7())),
        headers=harness.cookie_headers(),
    )
    assert (
        unknown.status_code == 409
        and unknown.json()["detail"]["error_code"] == "request_invalid_identity"
    )
    monkeypatch.setattr(
        KeeperTables,
        "read_instructions",
        AsyncMock(return_value=KeeperInstructions("on", None, None, None, input_unreadable=True)),
    )
    incomplete = harness.client.post(
        "/api/futures-keeper/live/open", json=harness.open_body(), headers=harness.cookie_headers()
    )
    assert incomplete.status_code == 503
    monkeypatch.setattr(KeeperTables, "get_live_request", AsyncMock(side_effect=TimeoutError("db")))
    assert (
        harness.client.post(
            close_path, json=close_terms, headers=harness.cookie_headers()
        ).status_code
        == 503
    )
    monkeypatch.setattr(
        KeeperTables,
        "find_live_request_by_idempotency_key",
        AsyncMock(side_effect=TimeoutError("db")),
    )
    assert harness.recover(body["idempotency_key"]).status_code == 503


def test_browser_tables_refuse_wrong_modes_and_missing_executor_selection(
    harness: _Harness,
) -> None:
    """Keep live owner operations pinned even for direct callers of the application service.

    Given: Browser service methods invoked outside their normal route boundary.
    When: They receive a rehearsal opening, an operator override or no executor selection.
    Then: Both writes refuse and the missing credential cannot authorize a close.
    """
    tables = KeeperTables(harness.repo, harness.settings)
    candidate = NewKeeperOpenRequest(
        harness.binding,
        harness.owner_id,
        "dry_run",
        ETH,
        BUY,
        Decimal("0.005"),
        Decimal(3000),
        harness.now,
        "dry-run-mode",
    )
    closing = NewKeeperCloseRequest(
        harness.binding,
        harness.owner_id,
        "live",
        str(uuid7()),
        "override",
        allow_operator_override=True,
    )

    async def run() -> None:
        """Invoke browser-only service methods under their actual transaction provider."""
        with pytest.raises(KeeperRequestValidationError, match="A live open"):
            await tables.enqueue_live_open(candidate, expires_at=harness.now, clock=routes._clock)
        with pytest.raises(KeeperRequestValidationError, match="An owned live close"):
            await tables.enqueue_live_close(closing, expires_at=harness.now, clock=routes._clock)

    async def selection() -> None:
        """Retain a live request and verify inactive transitions cannot write blocked status."""
        opening = await tables.enqueue_manual_open(
            KeeperRequest(
                instrument=ETH,
                mode="live",
                side=BUY,
                size=Decimal("0.005"),
                asked_at=harness.now,
                asked_by=harness.owner_id,
            ),
            idempotency_key="selection-missing",
            reference_price=Decimal(3000),
            now=harness.now,
        )
        assert not await tables.manual_close_is_current(opening)
        invalid = replace(
            opening,
            action="close",
            round_number=0,
            trading_day=harness.now.date(),
            first_sent_client_order_id=str(uuid7()),
        )
        assert invalid.to_keeper_request() is None
        public = await tables.get_live_request(
            opening.public_id, actor_user_public_id=harness.owner_id
        )
        assert public is not None
        different = replace(
            closing, binding=replace(harness.binding, native_account_id=str(uuid7()))
        )
        assert not routes._same_active_receipt(public, different)
        step = KeeperRecord(
            KeeperOrder(
                KeeperScope(harness.binding.wallet_public_id, "live", ETH),
                harness.now.date(),
                8,
                "open",
                1,
            ),
            SENT,
            BUY,
            Decimal("0.005"),
            harness.now,
            Decimal(3000),
        )
        assert not await tables.browser_open_is_current(opening, step)
        async with harness.repo.session() as session:
            await mark_request_refused(session, opening.public_id, "test_refusal")
            await record_close_binding_status(session, opening.public_id, blocked=False)
            await session.commit()
        row = await tables.get_live_request(
            opening.public_id, actor_user_public_id=harness.owner_id
        )
        assert row is not None and row.close_blocked and row.status == "refused"

    anyio.run(run)
    anyio.run(selection)


async def test_live_manual_transport_requires_per_attempt_authorization(harness: _Harness) -> None:
    """Refuse an attempted send through a venue without per-attempt authorization support.

    Given: A live manual order and a venue that supports only ordinary sending.
    When: The keeper tries to dispatch the guarded order.
    Then: The keeper reports a local expiry and never calls the unguarded send.
    """
    venue = MagicMock(spec=KeeperVenue)
    tables = KeeperTables(harness.repo, harness.settings)
    clock = FakeClock(harness.now)
    keeper = FuturesTargetKeeper(tables, venue, harness.binding.wallet_public_id, clock)
    scope = KeeperScope(harness.binding.wallet_public_id, "live", ETH)
    close = KeeperRecord(
        KeeperOrder(scope, harness.now.date(), 8, "close", 1),
        SENT,
        SELL,
        Decimal("0.005"),
        harness.now,
    )

    async def authorize() -> bool:
        """Object if a venue without guard support attempts to check permission."""
        raise AssertionError("This venue cannot authorize each attempt")

    result = await keeper._venue_send(venue, close, None, authorize)

    assert result.record is not None and result.record.event == "expired"
    assert result.problem == MANUAL_DISPATCH_REFUSED
    venue.send.assert_not_called()
