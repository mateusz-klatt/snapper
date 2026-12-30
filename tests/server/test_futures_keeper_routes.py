"""Verify #1150 Part 3 owner browser REST routes for the live futures keeper."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import anyio
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import update

import snapper.server.futures_keeper_routes as routes
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LoadedKeeperCredential
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_OWNER_WEB_ENABLED
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import is_owner_web_enabled
from snapper.application.trade.live_halt import latch_live_halt
from snapper.auth.dependencies import get_csrf_manager
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.config.credentials import CredentialVersion
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import ORDER_PAUSE
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import ManualDispatchCheck
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import User
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.native_account_identity_store import retain_native_account_identity
from snapper.data.native_account_read_store import begin_native_account_read
from snapper.data.repository import SQLAlchemyRepository
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency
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

    def cookie_headers(self) -> dict[str, str]:
        """Return valid owner browser cookie and CSRF headers for POST calls."""
        return {"X-CSRF-Token": self.csrf_token}

    def open_body(self, **overrides: JsonValue) -> JsonObject:
        """Build a valid preview-pinned live open request body."""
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
            "idempotency_key": f"open-{uuid7()}",
            "valid_for_seconds": 120,
            "confirmed_real_money": True,
        }
        return base | overrides

    def close_body(self, parent_id: str, **overrides: JsonValue) -> JsonObject:
        """Build a valid preview-pinned live close request body."""
        base: JsonObject = {
            "wallet_public_id": self.binding.wallet_public_id,
            "credential_public_id": self.binding.credential_public_id,
            "credential_timestamp": self.binding.credential_timestamp.isoformat(),
            "identity_proof_public_id": self.binding.identity_proof_public_id,
            "parent_open_public_id": parent_id,
            "idempotency_key": f"close-{uuid7()}",
            "confirmed_close": True,
        }
        return base | overrides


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
    """Provide an isolated FastAPI app mounting ``futures_keeper_routes`` with real SQLite."""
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
        body = state.json()
        assert body["web_enabled"] is False
        assert body["binding"]["wallet_public_id"] == harness.binding.wallet_public_id
        assert len(body["contracts"]) == 2
        for path, payload in (
            ("/api/futures-keeper/live/open", harness.open_body()),
            ("/api/futures-keeper/live/close", harness.close_body(str(uuid7()))),
        ):
            blocked = harness.client.post(path, json=payload, headers=harness.cookie_headers())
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
        json=payload
        | {
            "identity_proof_public_id": str(uuid7()),
            "reference_price": "3010",
            "reference_price_at": harness.now.isoformat(),
        },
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

    async def send(
        self,
        record: KeeperRecord,
        *,
        expires_at: datetime | None = None,
        may_dispatch: ManualDispatchCheck | None = None,
    ) -> KeeperAnswer:
        """Read the actual ledger and then execute the order at the synthetic venue."""
        rows = await self.ledger.load("live")
        self.tables.records = rows.get(record.order.scope, [])
        return await super().send(record, expires_at=expires_at, may_dispatch=may_dispatch)


def _assert_unknown_browser_replay(
    harness: _Harness, request_id: str, original_body: JsonObject
) -> None:
    """Verify retrying the original intent returns the same committed unknown receipt."""
    replay = harness.client.post(
        "/api/futures-keeper/live/open", json=original_body, headers=harness.cookie_headers()
    )
    assert replay.status_code == 202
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
    tables = KeeperTables(harness.repo, harness.settings)
    binding = harness.binding
    loaded = LoadedKeeperCredential(
        CredentialVersion(
            public_id=binding.credential_public_id,
            wallet_public_id=binding.wallet_public_id,
            exchange="kraken_futures",
            credential_type="api_key_secret",
            timestamp=binding.credential_timestamp,
        ),
        binding.environment,
    )
    clock = FakeClock(harness.now)

    venue = _LedgerVenue(tables, clock)
    venue.problem = NO_REPLY if lost_answer else None
    keeper = FuturesTargetKeeper(
        tables, venue, binding.wallet_public_id, clock, loaded_credential=loaded
    )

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
        json=harness.close_body(
            req_id, idempotency_key="idemp-close-1", identity_proof_public_id=str(uuid7())
        ),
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


def test_state_and_status_hide_another_owners_request(harness: _Harness) -> None:
    """Keep another owner's durable request out of the state and status responses.

    Given: Two active owners and one live request for the first owner.
    When: The second owner reads state and polls the first owner's exact request UUID.
    Then: The shared binding remains visible, the request is absent from state, and polling
        returns the same 404 as an unknown UUID.
    """
    created = harness.client.post(
        "/api/futures-keeper/live/open",
        json=harness.open_body(),
        headers=harness.cookie_headers(),
    )
    assert created.status_code == 202
    request_path = f"/api/futures-keeper/live/requests/{created.json()['request']['public_id']}"
    assert harness.client.get(request_path).status_code == 200

    other_owner_id = str(uuid7())

    async def insert_other_owner() -> None:
        """Add a second active admin owner without creating another binding."""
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
    harness.verify_mock.return_value = _claims(other_owner_id)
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
    assert unknown_wallet.status_code == 409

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

    monkeypatch.setattr(
        KeeperTables, "enqueue_live_close", AsyncMock(side_effect=TimeoutError("db"))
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

    monkeypatch.setattr(KeeperTables, "get_live_request", AsyncMock(side_effect=TimeoutError("db")))
    assert harness.client.get(f"/api/futures-keeper/live/requests/{uuid7()}").status_code == 503


def test_app_mounts_futures_keeper_routes_and_clock_is_utc() -> None:
    """Mount all four owner routes on ``create_app()`` with valid OpenAPI and UTC clock.

    Given: The real FastAPI app factory and the module's default clock helper.
    When: ``create_app()`` builds routes and OpenAPI, and ``routes._clock()`` is called.
    Then: Every live owner route is registered under ``/api/futures-keeper/live`` and the
        default clock returns a timezone-aware UTC timestamp.
    """
    app = create_app()
    schema = app.openapi()
    paths = schema["paths"]
    assert "/api/futures-keeper/live/state" in paths
    assert "/api/futures-keeper/live/open" in paths
    assert "/api/futures-keeper/live/close" in paths
    assert "/api/futures-keeper/live/requests/{request_public_id}" in paths
    now = routes._clock()
    assert now.tzinfo is UTC
