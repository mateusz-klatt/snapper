"""Only the owner turns a proposal into an order, and never into two."""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from inspect import Signature
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import anyio
import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy import update

import snapper.application.trade.execution_products as product_policy
import snapper.server.order_proposal_routes as routes
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.json_types import JsonObject
from snapper.core.order_proposal import NewProposal
from snapper.core.order_proposal import ProposedOrder
from snapper.core.order_proposal import Proposer
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ExecutionPlan
from snapper.data.models import OAuthGrant
from snapper.data.models import OrderProposal
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.order_proposal_store import CONFIRMATION_LEASE
from snapper.data.order_proposal_store import Outcome
from snapper.data.order_proposal_store import _plain
from snapper.data.order_proposal_store import claim_proposal
from snapper.data.order_proposal_store import settle_claim
from snapper.data.order_proposal_store import store_proposal
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp.oauth.scopes import SNAPPER_PROPOSE
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.dependencies import get_caps_enforcer_dependency
from snapper.server.dependencies import get_repository_dependency
from tests.mcp.test_manual_order_capability import _accounting_repository

_NO_LIMITS: JsonObject = {
    "max_order_quantity_per_instrument": None,
    "max_open_orders": None,
    "max_daily_notional_usd": None,
    "max_cancels_per_minute": None,
}


@dataclass(frozen=True, slots=True)
class _Desk:
    """An owner in the web app, a real store and a stubbed market."""

    client: TestClient
    repo: AsyncMock
    store: SQLAlchemyRepository
    pricing: AsyncMock
    new: NewProposal

    def propose(self, **terms: str | float) -> str:
        """Store a waiting proposal and return its ID."""

        async def act() -> str:
            """Store it in its own transaction."""
            order = replace(self.new.order, **terms)
            async with self.store.session() as session:
                fresh = replace(self.new, order=order, idempotency_key=str(uuid7()))
                public_id = (await store_proposal(session, fresh)).public_id
                await session.commit()
            return public_id

        return anyio.run(act)

    def decide(self, public_id: str, what: str = "confirm") -> tuple[int, JsonObject]:
        """Decide as the owner and return the status code with the payload or the error."""
        answer = self.client.post(f"/api/order-proposals/{public_id}/{what}")
        body = cast(JsonObject, answer.json())
        return answer.status_code, cast(JsonObject, body.get("payload") or body["detail"])

    def listed(self) -> list[JsonObject]:
        """Return what the owner sees."""
        answer = self.client.get("/api/order-proposals")
        assert answer.status_code == 200, answer.text
        return cast(list[JsonObject], answer.json()["payload"])

    def plans(self) -> list[tuple[str, str | None]]:
        """Return ID and idempotency key of every plan."""

        async def act() -> list[tuple[str, str | None]]:
            """Read the newest version of each."""
            async with self.store.session() as session:
                rows = await session.scalars(
                    select(ExecutionPlan).where(ExecutionPlan.known_to == KNOWN_TO_MAX)
                )
                return [(row.public_id, row.idempotency_key) for row in rows]

        return anyio.run(act)

    def change(self, model: type[OAuthGrant | OrderProposal | User], **values: object) -> None:
        """Change every row of a table, as time or somebody else would."""

        async def act() -> None:
            """Write in its own transaction."""
            async with self.store.session() as session:
                await session.execute(update(model).values(**values))
                await session.commit()

        anyio.run(act)


@pytest.fixture
def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Desk]:
    """Provide an owner whose assistant may propose, and a paper wallet without limits."""
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    monkeypatch.setattr("snapper.server.order_routes.require_tradable", AsyncMock())
    store = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'desk.db'}")
    owner, assistant = str(uuid7()), str(uuid7())
    now = datetime.now(UTC)

    async def prepare() -> None:
        """Create the tables, the assistant and its grant."""
        await store.create_all()
        async with store.session() as session:
            session.add(
                User(
                    public_id=assistant,
                    username="assistant",
                    password_hash="x",
                    role=UserRole.AI_DELEGATE.value,
                    created_at=now,
                    session_id="s",
                    sequence_id=1,
                    timestamp=now,
                )
            )
            session.add(
                OAuthGrant(
                    owner_user_public_id=owner,
                    delegate_user_public_id=assistant,
                    client_id="client",
                    resource="https://snapper.test/api/mcp",
                    scopes=[SNAPPER_PROPOSE],
                    operator_public_id=str(uuid7()),
                    created_at=now,
                )
            )
            await session.commit()

    anyio.run(prepare)
    repo = _accounting_repository("paper")
    repo.session = store.session
    for name in ("insert_execution_plan", "update_execution_plan_status", "get_execution_plan"):
        setattr(repo, name, getattr(store, name))
    repo.get_user_trading_caps.return_value = _NO_LIMITS
    repo.count_user_open_commands.return_value = 0
    repo.get_user_recent_submits.return_value = []
    repo.insert_trade_command = AsyncMock(side_effect=store.insert_trade_command)
    pricing = AsyncMock(return_value=Decimal("300"))
    caps = TradingCapsEnforcer(repo, MagicMock(spec=USDConverter, to_usd=pricing))
    app = FastAPI()
    app.state.rest_tracker = SequenceTracker()
    app.include_router(routes.router, prefix="/api")
    person = AuthPrincipal(
        username="owner",
        role=UserRole.OPERATOR,
        user_public_id=owner,
        operator_public_ids=["op-1"],
    )
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = lambda: person
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    app.dependency_overrides[get_caps_enforcer_dependency] = lambda: caps
    order = ProposedOrder(
        wallet_public_id="wallet-1",
        exchange="paper",
        instrument="BTC-USD",
        instrument_public_id="inst-1",
        mode="paper",
        side="buy",
        order_type="limit",
        quantity=2.0,
        price=150.0,
    )
    new = NewProposal(
        order=order,
        proposer=Proposer(assistant, "client"),
        owner_user_public_id=owner,
        idempotency_key="",
        reason="Breakout",
        reference_price=150.0,
        reference_price_at=now,
        valid_for=timedelta(hours=1),
    )
    yield _Desk(TestClient(app), repo, store, pricing, new)
    anyio.run(store.engine.dispose)


def test_order_proposals_head_does_not_settle_expired_proposals(desk: _Desk) -> None:
    """Keep a HEAD request from advancing the state of a waiting proposal.

    Given: The owner whose assistant has a waiting proposal past its expiry.
    When: The owner sends HEAD to the proposal list and then reads the list with GET.
    Then: HEAD receives an empty 405 and leaves settlement to GET.
    """
    public_id = desk.propose()
    expired_at = datetime.now(UTC) - timedelta(minutes=1)
    created_at = expired_at - desk.new.valid_for
    desk.change(
        OrderProposal, created_at=created_at, expires_at=expired_at, reference_price_at=created_at
    )

    async def stored_status() -> str:
        """Read the proposal directly without triggering settlement."""
        async with desk.store.session() as session:
            query = select(OrderProposal.status).where(OrderProposal.public_id == public_id)
            return (await session.execute(query)).scalar_one()

    response = desk.client.head("/api/order-proposals")

    assert response.status_code == 405
    assert response.headers["allow"] == "GET"
    assert response.content == b""
    assert anyio.run(stored_status) == "waiting"
    assert desk.listed()[0]["status"] == "expired"


def test_the_owner_confirms_and_one_order_is_made(desk: _Desk) -> None:
    """Make exactly the proposed order, once.

    Given: A waiting proposal that the owner sees with both prices.
    When: The owner confirms it twice.
    Then: One plan carries its ID as key, the command has its terms, and the second time
        is refused.
    """
    public_id = desk.propose()
    (shown,) = desk.listed()
    assert (shown["reference_price_usd"], shown["price_now_usd"]) == (150.0, 150.0)

    code, done = desk.decide(public_id)
    again, refused = desk.decide(public_id)

    ((plan, key),) = desk.plans()
    assert (code, done["status"], done["plan_public_id"], key) == (
        200,
        "confirmed",
        plan,
        public_id,
    )
    (command,) = (call.args[0] for call in desk.repo.insert_trade_command.await_args_list)
    terms = ("instrument", "mode", "side", "order_type", "quantity", "price", "wallet_public_id")
    assert {name: command[name] for name in terms} == {
        name: getattr(desk.new.order, name) for name in terms
    }
    assert (again, refused["error_code"]) == (409, "proposal_not_waiting")
    assert desk.listed()[0]["price_now_usd"] is None


def test_the_owner_says_no(desk: _Desk) -> None:
    """Let nobody confirm what the owner rejected.

    Given: A waiting proposal.
    When: The owner rejects it, then rejects and confirms it again, and an unknown one.
    Then: It is rejected once, the rest is refused, and no plan exists.
    """
    public_id = desk.propose()

    assert desk.decide(public_id, "reject")[1]["status"] == "rejected"
    assert desk.decide("x", "confirm")[0] == 422
    for proposal, what in (
        (public_id, "reject"),
        (public_id, "confirm"),
        (str(uuid7()), "confirm"),
    ):
        assert desk.decide(proposal, what)[0] == 409
    assert desk.plans() == []


@pytest.mark.parametrize(
    ("terms", "now", "limits", "code"),
    [
        ({"mode": "live"}, ("300", "inst-1"), {}, "proposal_live_not_supported"),
        ({}, ("300", "inst-2"), {}, "instrument_identity_mismatch"),
        ({}, ("303.02", "inst-1"), {}, "proposal_price_moved"),
        ({}, ("296.98", "inst-1"), {}, "proposal_price_moved"),
        ({}, ("303", "inst-1"), {"max_daily_notional_usd": 299.0}, "max_daily_notional_usd"),
        ({"order_type": "market"}, ("300", "inst-1"), {}, "order_refused"),
    ],
)
def test_a_check_at_the_confirmation_ends_the_proposal(
    desk: _Desk,
    terms: dict[str, str],
    now: tuple[str, str],
    limits: JsonObject,
    code: str,
) -> None:
    """Check the world of now, not the one of the proposal.

    Given: A live order, another instrument, a price that moved, a limit of the owner, or
        terms that don't fit together.
    When: The owner confirms.
    Then: The proposal ends with the reason, and no plan exists.
    """
    public_id = desk.propose(**terms)
    desk.pricing.return_value = Decimal(now[0])
    desk.repo.get_instrument_public_id_by_symbol.return_value = now[1]
    desk.repo.get_user_trading_caps.return_value = {**_NO_LIMITS, **limits}

    status, done = desk.decide(public_id)

    assert (status, done["status"], done["refusal_code"]) == (200, "refused", code)
    assert desk.plans() == []


def test_the_grant_counts_at_the_confirmation(desk: _Desk) -> None:
    """Take no order from an assistant that lost its rights.

    Given: Proposals of an assistant whose grant lost the scope, was revoked, or whose user
        is not active any more.
    When: The owner confirms them.
    Then: Each ends as refused.
    """
    changes: list[tuple[type[OAuthGrant | User], dict[str, object], dict[str, object]]] = [
        (OAuthGrant, {"scopes": []}, {"scopes": [SNAPPER_PROPOSE]}),
        (OAuthGrant, {"revoked_at": datetime.now(UTC)}, {"revoked_at": None}),
        (User, {"is_active": False}, {"is_active": True}),
    ]
    for model, lost, back in changes:
        public_id = desk.propose()
        desk.change(model, **lost)
        assert desk.decide(public_id)[1]["refusal_code"] == "proposal_grant_ended"
        desk.change(model, **back)
    assert desk.plans() == []


def test_without_a_price_or_a_database_the_owner_can_try_again(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """End a proposal only for a reason that lasts.

    Given: No price, and then a server error before the plan is stored.
    When: The owner confirms each time, and once more when all is well.
    Then: The proposal waits again after both, and the last time makes the order.
    """
    public_id = desk.propose()
    desk.pricing.side_effect = PriceUnavailableError("source-inst-1", "no_price", "none")
    assert desk.decide(public_id) == (503, {"error_code": "proposal_try_again"})
    desk.pricing.side_effect = None
    with monkeypatch.context() as broken:
        failing = AsyncMock(side_effect=HTTPException(status_code=500, detail="x"))
        broken.setattr(routes, "create_order", failing)
        status_code, uncertain = desk.decide(public_id)
        assert (status_code, uncertain["status"]) == (200, "confirming")
    desk.change(OrderProposal, claimed_at=datetime.now(UTC) - CONFIRMATION_LEASE)
    assert desk.listed()[0]["status"] == "waiting"

    assert desk.decide(public_id)[1]["status"] == "confirmed"
    assert len(desk.plans()) == 1


def test_an_answer_lost_after_the_plan_counts_as_an_order(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Look for the plan before saying that nothing happened.

    Given: A confirmation that breaks right after the order was made.
    When: The outcome is stored.
    Then: The proposal is confirmed with that plan.
    """
    real = cast(Callable[..., Awaitable[object]], routes.create_order)

    async def lost(*args: object) -> None:
        """Make the order and lose the answer."""
        await real(*args)
        raise ConnectionError("lost")

    monkeypatch.setattr(routes, "create_order", lost)

    _, done = desk.decide(public_id := desk.propose())

    assert (done["status"], done["plan_public_id"]) == ("confirming", None)
    desk.change(OrderProposal, claimed_at=datetime.now(UTC) - CONFIRMATION_LEASE)
    (listed,) = desk.listed()
    assert (listed["proposal_public_id"], listed["status"], listed["plan_public_id"]) == (
        public_id,
        "confirmed",
        desk.plans()[0][0],
    )


@pytest.mark.parametrize("has_plan", [True, False])
def test_a_crash_during_the_confirmation_is_settled_later(desk: _Desk, has_plan: bool) -> None:
    """Keep the proposal closed while it is confirmed, and finish it after a crash.

    Given: A confirmation that stopped before its outcome was stored, with or without a plan.
    When: The owner tries at once, and again after the lease.
    Then: At once it is refused. Later it is confirmed with the plan, or can be confirmed. The
        outcome of the lost confirmation comes too late and changes nothing.
    """
    public_id = desk.propose()

    async def crash() -> OrderProposal:
        """Reserve the proposal and store at most the plan."""
        async with desk.store.session() as session:
            claimed = await claim_proposal(session, public_id, desk.new.owner_user_public_id)
            await session.commit()
        assert claimed is not None
        return claimed

    claimed = anyio.run(crash)
    assert desk.decide(public_id)[0] == 409
    assert desk.decide(public_id, "reject")[0] == 409
    if has_plan:
        _make_plan(desk, public_id)
    desk.change(OrderProposal, claimed_at=datetime.now(UTC) - CONFIRMATION_LEASE)

    assert desk.listed()[0]["status"] == ("confirmed" if has_plan else "waiting")
    if not has_plan:
        assert desk.decide(public_id)[1]["status"] == "confirmed"
    assert len(desk.plans()) == 1

    async def settle() -> str:
        """Store the outcome of the lost confirmation."""
        async with desk.store.session() as session:
            return (await settle_claim(session, claimed, Outcome(refusal_code="late"))).status

    assert anyio.run(settle) == "confirmed"


def _make_plan(desk: _Desk, public_id: str, *, with_command: bool = True) -> None:
    """Store the plan of a proposal through a confirmation of another one."""

    async def act() -> None:
        """Give the plan the key of the crashed proposal, optionally dropping its command."""
        async with desk.store.session() as session:
            await session.execute(update(ExecutionPlan).values(idempotency_key=public_id))
            if not with_command:
                await session.execute(update(TradeCommand).values(command_type="cancel"))
            await session.commit()

    other = desk.propose()
    assert desk.decide(other)[1]["status"] == "confirmed"
    anyio.run(act)


def test_only_a_person_in_the_web_app_decides(desk: _Desk) -> None:
    """Keep every assistant and every token away.

    Given: The owner's own bearer token, a delegate, a viewer and another operator.
    When: Each lists, confirms and rejects.
    Then: Nobody decides anything, and the other operator doesn't even see it.
    """
    public_id = desk.propose()
    app = cast(FastAPI, desk.client.app)
    path = f"/api/order-proposals/{public_id}"
    bearer = {"Authorization": "Bearer token"}
    assert desk.client.get("/api/order-proposals", headers=bearer).status_code == 403
    for what in ("confirm", "reject"):
        assert desk.client.post(f"{path}/{what}", headers=bearer).status_code == 403
    owner = desk.new.owner_user_public_id
    for role, delegate in (
        (UserRole.OPERATOR, "delegate-1"),
        (UserRole.VIEWER, None),
        (UserRole.AI_DELEGATE, None),
    ):
        caller = AuthPrincipal(
            username="x", role=role, user_public_id=owner, delegate_public_id=delegate
        )
        app.dependency_overrides[require_authentication] = MagicMock(
            return_value=caller, __signature__=Signature()
        )
        assert desk.decide(public_id)[0] == 403
    other = AuthPrincipal(username="y", role=UserRole.ADMIN, user_public_id=str(uuid7()))
    app.dependency_overrides[require_authentication] = lambda: other
    assert desk.listed() == []
    assert (desk.decide(public_id)[0], desk.decide(public_id, "reject")[0]) == (409, 409)
    assert desk.plans() == []


def test_timeout_shorter_than_lease_stays_confirming(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Timeout leaves outcome open as confirming and sits well below the lease.

    Given: A confirmation whose create_order call exceeds _ORDER_TIMEOUT_SECONDS.
    When: The owner confirms.
    Then: The timeout is shorter than CONFIRMATION_LEASE and the proposal stays confirming.
    """
    assert timedelta(seconds=routes._ORDER_TIMEOUT_SECONDS) < CONFIRMATION_LEASE
    monkeypatch.setattr(routes, "_ORDER_TIMEOUT_SECONDS", 0.05)

    async def slow(*_args: object) -> None:
        """Sleep past the shortened confirmation timeout."""
        await anyio.sleep(0.5)

    monkeypatch.setattr(routes, "create_order", slow)
    status_code, done = desk.decide(desk.propose())
    assert (status_code, done["status"]) == (200, "confirming")


def test_plan_without_owner_create_command_is_refused(desk: _Desk) -> None:
    """A plan carrying the proposal key without the owner's create command refuses cleanly.

    Given: A confirmation that crashed with a plan present but no matching create command.
    When: The confirmation lease expires and the owner lists proposals.
    Then: The proposal ends as refused with order_not_made.
    """
    public_id = desk.propose()

    async def crash() -> None:
        """Claim the proposal without settling it."""
        async with desk.store.session() as session:
            await claim_proposal(session, public_id, desk.new.owner_user_public_id)
            await session.commit()

    anyio.run(crash)
    _make_plan(desk, public_id, with_command=False)
    desk.change(OrderProposal, claimed_at=datetime.now(UTC) - CONFIRMATION_LEASE)
    (listed,) = [row for row in desk.listed() if row["proposal_public_id"] == public_id]
    assert (listed["status"], listed["refusal_code"]) == ("refused", "order_not_made")


def test_create_order_409_reconciles_against_database(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """HTTP 409 from create_order consults the database rather than blindly confirming.

    Given: create_order raises HTTP 409 with no stored plan.
    When: The owner confirms.
    Then: The proposal returns to waiting instead of falsely confirming.
    """
    monkeypatch.setattr(
        routes,
        "create_order",
        AsyncMock(side_effect=HTTPException(status_code=409, detail="duplicate")),
    )
    public_id = desk.propose()
    status_code, done = desk.decide(public_id)
    assert (status_code, done["status"], done["plan_public_id"]) == (200, "waiting", None)


def test_waiting_proposal_survives_many_decided_and_reason_is_flattened(desk: _Desk) -> None:
    """Open proposals stay at the top of the list and control characters are stripped.

    Given: A waiting proposal with line breaks and bidi characters, followed by 55 rejected ones.
    When: The owner lists proposals.
    Then: The waiting proposal is still included and its reason is single-line plain text.
    """
    assert _plain("a\nb\u202ec\u2028d\u2029e\tf") == "a b c d e f"
    waiting_id = desk.propose()
    for _ in range(55):
        desk.decide(desk.propose(), "reject")
    rows = desk.listed()
    assert len(rows) == 50
    assert rows[0]["proposal_public_id"] == waiting_id
    assert rows[0]["status"] == "waiting"


def test_invalid_command_terms_refuse_and_passing_create_order_refusal_retries(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse malformed order terms cleanly and release proposals on transient price errors.

    Given: One proposal whose leverage overflows OrderLeverage, and one whose create_order
        raises a transient price_unavailable HTTPException.
    When: The owner confirms each proposal.
    Then: The invalid-terms proposal ends as refused with order_refused, while the transient
        price refusal answers HTTP 503 and returns the proposal to waiting.
    """
    bad_id = desk.propose()
    desk.change(OrderProposal, leverage=2_147_483_648)
    bad_code, bad_done = desk.decide(bad_id)
    assert (bad_code, bad_done["status"], bad_done["refusal_code"]) == (
        200,
        "refused",
        "order_refused",
    )

    retry_id = desk.propose()
    monkeypatch.setattr(
        routes,
        "create_order",
        AsyncMock(
            side_effect=HTTPException(
                status_code=422,
                detail={"error_code": "price_unavailable"},
            )
        ),
    )
    retry_code, retry_body = desk.decide(retry_id)
    assert (retry_code, retry_body) == (503, {"error_code": "proposal_try_again"})
    (listed,) = [row for row in desk.listed() if row["proposal_public_id"] == retry_id]
    assert listed["status"] == "waiting"
