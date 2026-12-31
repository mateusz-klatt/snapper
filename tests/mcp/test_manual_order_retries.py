"""Retries of MCP manual orders with the same idempotency key never send a second order.

The plans and order commands live in a real SQLite store, so the unique key,
the current revision of a plan and a restart are real. Every other read comes
from a paper fixture. A simulated venue stands in for the adapter: like the
executor, it receives each stored order command once and never reaches a
real venue. The command row is the only way an order reaches an adapter, so
an order that never got a command was never sent.
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from mcp.server import MCPServer
from sqlalchemy import select

import snapper.application.trade.execution_products as product_policy
import snapper.mcp.tools as mcp_tools
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.execution_modifiers import ModifierRefusal
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.auth.domain.roles import UserRole
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_UNFENCED_VENUE
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.data.models import ExecutionPlan
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from tests.mcp.raw_dispatch import call_raw_tool
from tests.mcp.test_manual_order_capability import _accounting_repository
from tests.mcp.test_order_preview import _NO_LIMITS
from tests.mcp.test_order_preview import _ORDER
from tests.mcp.test_order_preview import _charge
from tests.mcp.test_order_preview import _pricing
from tests.mcp.test_tools import _build_server
from tests.mcp.test_tools import _decode_envelope
from tests.mcp.test_tools import _make_claims

_USER = "01960000-0000-7000-8000-0000000000a1"
_OTHER_USER = "01960000-0000-7000-8000-0000000000a2"
_KEY = "retry-key-1"
_INTERNALS = ("SELECT", "INSERT", "Traceback", "UNIQUE", "sqlite", "venue timed out")
_UNMATCHED: JsonObject = {
    "success": False,
    "error_code": "idempotency_key_reused",
    "message": (
        "This idempotency key is already used, and this request can't be matched to the "
        "first one. This request sent nothing, but the first one may have. Check list_orders "
        "before you use a new key."
    ),
    "details": {"outcome": "unknown", "payload_matches": None, "send_again": False},
}
_FIRST_MAY_HAVE_SENT = (
    "This request sent nothing, but the first request with this idempotency key may have "
    "sent an order. Check list_orders before you use a new key."
)
_PROVEN_NOT_SENT = ("not_sent", "Nothing was sent", "refused before sending", "refused_before")
_STALE_SPEC = ModifierRefusal(
    error_code="tokenized_order_metadata_unavailable",
    message="Complete current tokenized sizing and order capabilities could not be resolved.",
    details={"exchange": "paper", "symbol": "BTC-USD"},
)


class _SimulatedVenue:
    """Adapter stand-in that records each order it is asked to place."""

    def __init__(self) -> None:
        """Start without any placed order."""
        self.placed: list[str] = []

    async def place(self, client_order_id: str) -> None:
        """Record an order instead of sending it anywhere.

        Args:
            client_order_id: Client order ID of the stored command.
        """
        self.placed.append(client_order_id)


@dataclass
class _Desk:
    """A paper desk: fixture reads, a real SQLite store and a simulated venue."""

    path: Path
    store: SQLAlchemyRepository
    repo: AsyncMock
    venue: _SimulatedVenue = field(default_factory=_SimulatedVenue)
    dispatched: set[str] = field(default_factory=set)

    def wire(self, store: SQLAlchemyRepository) -> None:
        """Route every plan and command access of the fixture to ``store``."""
        self.store = store
        self.repo.session = store.session
        self.repo.insert_execution_plan.side_effect = store.insert_execution_plan
        self.repo.update_execution_plan_status.side_effect = store.update_execution_plan_status
        self.repo.insert_trade_command.side_effect = store.insert_trade_command

    async def restart(self) -> None:
        """Drop the store connection and open the same database again."""
        await self.store.engine.dispose()
        self.wire(SQLAlchemyRepository(f"sqlite+aiosqlite:///{self.path}"))

    def server(self, *, role: UserRole = UserRole.OPERATOR, user: str = _USER) -> MCPServer:
        """Build an MCP server with its own caps enforcer, as one process has."""
        enforcer = TradingCapsEnforcer(cast(Repository, self.repo), cast(USDConverter, _pricing()))
        return _build_server(self.repo, enforcer, _make_claims(role=role, user_public_id=user))

    async def commands(self) -> list[tuple[str, str, str]]:
        """Return public ID, client order ID and status of every current command."""
        async with self.store.session() as session:
            rows = (
                await session.execute(
                    select(
                        TradeCommand.public_id, TradeCommand.client_order_id, TradeCommand.status
                    ).where(where_current_revision(TradeCommand.known_to))
                )
            ).all()
        return [(row.public_id, row.client_order_id, row.status) for row in rows]

    async def plans(self) -> list[tuple[str, str | None]]:
        """Return status and last error of every current plan."""
        async with self.store.session() as session:
            rows = (
                await session.execute(
                    select(ExecutionPlan.status, ExecutionPlan.last_error).where(
                        where_current_revision(ExecutionPlan.known_to)
                    )
                )
            ).all()
        return [(row.status, row.last_error) for row in rows]

    async def dispatch(self) -> list[str]:
        """Hand every stored order command to the venue once, as the executor does.

        Returns:
            Every order the venue has placed so far.
        """
        for public_id, client_order_id, _status in await self.commands():
            if public_id not in self.dispatched:
                self.dispatched.add(public_id)
                await self.venue.place(client_order_id)
        return self.venue.placed


@pytest_asyncio.fixture
async def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Desk]:
    """Provide a paper desk without trading limits over a fresh SQLite store."""
    monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: True)
    monkeypatch.setattr(product_policy, "native_to_kraken_asset_class", lambda _: "currency")
    _charge(monkeypatch, 0.008)
    path = tmp_path / "desk.db"
    store = SQLAlchemyRepository(f"sqlite+aiosqlite:///{path}")
    await store.create_all()
    repo = _accounting_repository("paper")
    repo.get_user_trading_caps.return_value = _NO_LIMITS
    repo.count_user_open_commands.return_value = 0
    repo.get_user_recent_submits.return_value = []
    paper_desk = _Desk(path=path, store=store, repo=repo)
    paper_desk.wire(store)
    try:
        yield paper_desk
    finally:
        await paper_desk.store.engine.dispose()


async def _submit(server: MCPServer, **changes: str | float) -> JsonObject:
    """Send the fixture order with the shared key and return the answer as JSON."""
    result = await call_raw_tool(
        server, "submit_manual_order", {**_ORDER, "idempotency_key": _KEY, **changes}
    )
    if isinstance(result, dict):
        return cast(JsonObject, result)
    return cast(JsonObject, _decode_envelope(result))


def _details(answer: JsonObject) -> JsonObject:
    """Return the ``details`` object of an envelope."""
    return cast(JsonObject, answer["details"])


def _assert_not_proven_unsent(answer: JsonObject) -> None:
    """Fail when an answer says that nothing was sent under its key."""
    text = str(answer)
    for claim in _PROVEN_NOT_SENT:
        assert claim not in text
    assert "new_idempotency_key_required" not in text


async def _assert_retry_sent_nothing(desk: _Desk, before: list[tuple[str, str, str]]) -> None:
    """Fail when a retry stored a command, so that the adapter got more than the first orders.

    Args:
        desk: The desk of the test.
        before: Every command that existed before the retry.
    """
    assert await desk.commands() == before
    assert await desk.dispatch() == [client_order_id for _id, client_order_id, _s in before]


async def _forget_request_digest(desk: _Desk) -> None:
    """Drop the request digest of every stored plan, as a plan stored before this release."""
    async with desk.store.session() as session:
        for plan in (await session.execute(select(ExecutionPlan))).scalars():
            plan.params = {
                name: value for name, value in plan.params.items() if name != "request_digest"
            }
        await session.commit()


def _assert_no_internals(answer: JsonObject) -> None:
    """Fail when an answer carries database, stack or exception text."""
    text = str(answer)
    for marker in _INTERNALS:
        assert marker not in text


async def test_retry_after_a_sent_order_returns_it_without_sending_again(desk: _Desk) -> None:
    """Return the first order when its retry arrives.

    Given: An order that was stored and handed to the venue.
    When: The same order is sent again with the same key.
    Then: The answer names the stored command and its state, and the venue
        has still placed exactly one order.
    """
    server = desk.server()
    first = await _submit(server)
    assert len(await desk.dispatch()) == 1

    retry = await _submit(server)

    assert (retry["success"], retry["error_code"]) == (True, "order_already_submitted")
    assert _details(retry)["command_public_id"] == first["command_public_id"]
    assert _details(retry)["plan_public_id"] == first["plan_public_id"]
    assert _details(retry)["command_status"] == "created"
    assert _details(retry)["send_again"] is False
    assert len(await desk.commands()) == 1
    assert len(await desk.dispatch()) == 1


async def test_retry_after_a_restart_reads_the_stored_order(desk: _Desk) -> None:
    """Answer from the database, not from memory.

    Given: An order that was stored before the server and its store restarted.
    When: The same order is sent again with the same key to a new server.
    Then: The answer names the stored command and nothing new is sent.
    """
    first = await _submit(desk.server())
    await desk.dispatch()
    await desk.restart()

    retry = await _submit(desk.server())

    assert retry["error_code"] == "order_already_submitted"
    assert _details(retry)["command_public_id"] == first["command_public_id"]
    assert len(await desk.commands()) == 1
    assert len(await desk.dispatch()) == 1


async def test_retry_after_a_fill_reports_the_fill(desk: _Desk) -> None:
    """Report the present state of a filled order.

    Given: An order that was sent and has been filled.
    When: The same order is sent again with the same key.
    Then: The answer says it is filled, and nothing new is sent.
    """
    first = await _submit(desk.server())
    await desk.dispatch()
    await desk.store.update_trade_command_status(
        public_id=cast(str, first["command_public_id"]),
        new_status="filled",
        bus_time=datetime.now(UTC),
        session_id="venue-session",
        sequence_id=1,
    )

    retry = await _submit(desk.server())

    assert retry["error_code"] == "order_already_submitted"
    assert _details(retry)["command_status"] == "filled"
    assert "filled" in cast(str, retry["message"])
    assert len(await desk.dispatch()) == 1


async def test_parallel_retries_in_one_process_store_one_order(desk: _Desk) -> None:
    """Store one order when two identical requests race in one process.

    Given: One server.
    When: The same order is sent twice at once with the same key.
    Then: One answer is the new order, the other names it, and the venue
        places one order.
    """
    server = desk.server()

    answers = await asyncio.gather(_submit(server), _submit(server))

    accepted = [answer for answer in answers if "command_public_id" in answer]
    replayed = [answer for answer in answers if "command_public_id" not in answer]
    assert len(accepted) == len(replayed) == 1
    assert replayed[0]["error_code"] == "order_already_submitted"
    assert _details(replayed[0])["command_public_id"] == accepted[0]["command_public_id"]
    assert len(await desk.commands()) == 1
    assert len(await desk.dispatch()) == 1


async def test_parallel_retry_in_another_process_while_the_first_is_in_flight(
    desk: _Desk,
) -> None:
    """Never send while the first try's command is still being written.

    Given: Two servers with their own caps enforcers, as two processes, and a
        first request held between its plan and its command.
    When: The same order reaches the second server, then the first finishes,
        then the order is sent again.
    Then: The second server answers "unknown, do not send again", the first
        stores its order, the last retry names it, and the venue places one.
    """
    entered = asyncio.Event()
    release = asyncio.Event()

    async def held_insert(row: TradeCommandInsertRow, **kwargs: None) -> tuple[int, str]:
        """Hold the first command insert until the race has been observed."""
        entered.set()
        await release.wait()
        return await desk.store.insert_trade_command(row, **kwargs)

    desk.repo.insert_trade_command.side_effect = held_insert
    first_server = desk.server()
    second_server = desk.server()
    first = asyncio.create_task(_submit(first_server))
    await entered.wait()

    racing = await _submit(second_server)
    release.set()
    accepted = await first
    retry = await _submit(second_server)

    assert (racing["success"], racing["error_code"]) == (False, "order_outcome_unknown")
    assert _details(racing)["send_again"] is False
    assert _details(racing)["replayed"] is True
    assert "Do not send it again" in cast(str, racing["message"])
    assert retry["error_code"] == "order_already_submitted"
    assert _details(retry)["command_public_id"] == accepted["command_public_id"]
    assert desk.repo.insert_trade_command.await_count == 1
    assert len(await desk.dispatch()) == 1


async def test_retry_after_a_timeout_that_stored_the_order(desk: _Desk) -> None:
    """Treat a lost reply as unknown, and find the order on the retry.

    Given: A command insert that commits and then times out.
    When: The order is sent, then sent again with the same key.
    Then: The first answer is "unknown, do not send again"; the retry names
        the stored command; the venue places one order.
    """

    async def committed_then_timed_out(
        row: TradeCommandInsertRow, **kwargs: None
    ) -> tuple[int, str]:
        """Commit the command and lose the reply."""
        await desk.store.insert_trade_command(row, **kwargs)
        raise TimeoutError("venue timed out")

    desk.repo.insert_trade_command.side_effect = committed_then_timed_out
    server = desk.server()

    first = await _submit(server)
    retry = await _submit(server)

    assert (first["success"], first["error_code"]) == (False, "order_outcome_unknown")
    assert _details(first)["replayed"] is False
    assert _details(first)["send_again"] is False
    _assert_no_internals(first)
    assert retry["error_code"] == "order_already_submitted"
    assert _details(retry)["command_public_id"] == (await desk.commands())[0][0]
    assert desk.repo.insert_trade_command.await_count == 1
    assert len(await desk.dispatch()) == 1


async def test_retry_after_a_timeout_before_the_order_was_stored(desk: _Desk) -> None:
    """Keep saying "unknown" when no command exists and no refusal was recorded.

    Given: A command insert that times out before anything is committed.
    When: The order is sent, then sent again with the same key.
    Then: Both answers are "unknown, do not send again", no command exists,
        and the adapter was never called.
    """
    desk.repo.insert_trade_command.side_effect = TimeoutError("venue timed out")
    server = desk.server()

    first = await _submit(server)
    retry = await _submit(server)

    assert first["error_code"] == retry["error_code"] == "order_outcome_unknown"
    assert _details(retry)["replayed"] is True
    _assert_no_internals(retry)
    assert await desk.plans() == [("failed", "MCP TradeCommand insert failed: venue timed out")]
    assert desk.repo.insert_trade_command.await_count == 1
    assert await desk.commands() == []
    assert await desk.dispatch() == []


async def test_financing_conflict_refusal_and_its_retry(desk: _Desk) -> None:
    """Tell a refused order apart from an unknown one, also on its retry.

    Given: A wallet whose cash and margin holdings conflict, refused while
        the command is written.
    When: The order is sent, then sent again with the same key.
    Then: Both answers name the refusal and say a new key is needed; no
        command exists and the adapter was never called.
    """
    desk.repo.insert_trade_command.side_effect = LiveSubmitRefusalError(
        LIVE_SPOT_FINANCING_CONFLICT, "internal holding detail"
    )
    server = desk.server()

    first = await _submit(server)
    retry = await _submit(server)

    assert (first["success"], first["error_code"]) == (False, LIVE_SPOT_FINANCING_CONFLICT)
    assert _details(first)["outcome"] == "refused_before_sending"
    assert _details(first)["new_idempotency_key_required"] is True
    assert (retry["success"], retry["error_code"]) == (False, LIVE_SPOT_FINANCING_CONFLICT)
    assert _details(retry) == {
        "outcome": "refused_before_sending",
        "replayed": True,
        "refusal_code": LIVE_SPOT_FINANCING_CONFLICT,
        "new_idempotency_key_required": True,
    }
    assert "new idempotency key" in cast(str, retry["message"])
    for answer in (first, retry):
        _assert_no_internals(answer)
        assert "internal holding detail" not in str(answer)
    assert desk.repo.insert_trade_command.await_count == 1
    assert await desk.commands() == []
    assert await desk.dispatch() == []


async def test_same_key_with_another_payload_is_refused(desk: _Desk) -> None:
    """Refuse another order under a used key, and say why.

    Given: An order that was stored and sent.
    When: Another quantity is sent with the same key.
    Then: The answer is ``idempotency_key_reused`` saying the payload differs
        and that the first order may be out, never that nothing was sent for
        the key, and the venue still placed one order.
    """
    server = desk.server()
    first = await _submit(server)
    await desk.dispatch()

    other = await _submit(server, quantity=3.0)

    assert (other["success"], other["error_code"]) == (False, "idempotency_key_reused")
    assert _details(other) == {"outcome": "unknown", "payload_matches": False, "send_again": False}
    assert "different payload" in cast(str, other["message"])
    assert "This request sent nothing. The first order with this key may be out." in cast(
        str, other["message"]
    )
    _assert_not_proven_unsent(other)
    assert cast(str, first["command_public_id"]) not in str(other)
    assert len(await desk.commands()) == 1
    assert len(await desk.dispatch()) == 1


async def test_missing_grant_is_refused_before_anything_is_stored(desk: _Desk) -> None:
    """Refuse a login without the right to trade as an envelope.

    Given: A login that may read but not create orders.
    When: It sends an order.
    Then: The answer is ``permission_denied``, nothing is stored and the
        adapter was never called.
    """
    answer = await _submit(desk.server(role=UserRole.VIEWER))

    assert (answer["success"], answer["error_code"]) == (False, "permission_denied")
    assert _details(answer) == {
        "outcome": "refused_before_sending",
        "new_idempotency_key_required": False,
    }
    desk.repo.insert_execution_plan.assert_not_awaited()
    assert await desk.plans() == []
    assert await desk.dispatch() == []


async def test_wallet_out_of_scope_is_refused_before_anything_is_stored(desk: _Desk) -> None:
    """Refuse a wallet outside the login's scope as an envelope.

    Given: A login whose operators can't reach the order's wallet.
    When: It sends an order.
    Then: The answer is ``wallet_out_of_scope``, nothing is stored and the
        adapter was never called.
    """
    desk.repo.list_accessible_wallets_for_operators.return_value = [{"public_id": "wallet-2"}]

    answer = await _submit(desk.server())

    assert (answer["success"], answer["error_code"]) == (False, "wallet_out_of_scope")
    desk.repo.insert_execution_plan.assert_not_awaited()
    assert await desk.dispatch() == []


@pytest.mark.parametrize("code", [LIVE_HALT_LATCHED, LIVE_HALT_UNFENCED_VENUE])
async def test_stop_refuses_before_anything_is_stored(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Refuse an order under STOP before its plan, and keep the key free.

    Given: The caps guard refuses every new order with a halt code.
    When: An order is sent, then sent again with the same key.
    Then: Both answers name the halt code and say the key is still free;
        nothing is stored and the adapter was never called.
    """
    monkeypatch.setattr(
        TradingCapsEnforcer, "_evaluate_caps", AsyncMock(side_effect=CapsViolationError(code))
    )
    server = desk.server()

    answers = [await _submit(server), await _submit(server)]

    for answer in answers:
        assert (answer["success"], answer["error_code"]) == (False, code)
        assert _details(answer)["new_idempotency_key_required"] is False
        _assert_no_internals(answer)
    desk.repo.insert_execution_plan.assert_not_awaited()
    assert await desk.plans() == []
    assert await desk.dispatch() == []


async def test_stop_after_a_sent_order_still_returns_that_order(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return the stored order on a retry, even when STOP now refuses new ones.

    Given: An order that was stored and sent, and then STOP.
    When: The same order is sent again with the same key.
    Then: The answer names the stored order rather than a refusal, and the
        venue still placed one order.
    """
    server = desk.server()
    first = await _submit(server)
    await desk.dispatch()
    monkeypatch.setattr(
        TradingCapsEnforcer,
        "_evaluate_caps",
        AsyncMock(side_effect=CapsViolationError(LIVE_HALT_LATCHED)),
    )

    retry = await _submit(server)

    assert retry["error_code"] == "order_already_submitted"
    assert _details(retry)["command_public_id"] == first["command_public_id"]
    assert desk.repo.insert_execution_plan.await_count == 1
    assert len(await desk.dispatch()) == 1


async def test_own_plan_without_digest_with_a_stored_order_is_unknown(desk: _Desk) -> None:
    """Never tell a retry of an order stored before this release that nothing was sent.

    Given: The caller's own order, stored with its command, whose plan has no
        request digest, as every plan stored before this release.
    When: The same order is sent again with the same key.
    Then: The answer is ``unknown`` with ``send_again: false``, never
        ``not_sent``, and the adapter gets no second order.
    """
    server = desk.server()
    first = await _submit(server)
    await _forget_request_digest(desk)
    before = await desk.commands()

    answer = await _submit(server)

    assert answer == _UNMATCHED
    _assert_not_proven_unsent(answer)
    assert cast(str, first["plan_public_id"]) not in str(answer)
    await _assert_retry_sent_nothing(desk, before)


async def test_unreadable_plan_is_unknown(desk: _Desk, monkeypatch: pytest.MonkeyPatch) -> None:
    """Answer ``unknown`` when the plan holding the key can't be read.

    Given: An order that was stored, and a key lookup that finds no plan.
    When: The same order is sent again with the same key.
    Then: The answer is the same ``unknown`` answer, and the adapter gets no
        second order.
    """
    server = desk.server()
    await _submit(server)
    before = await desk.commands()
    monkeypatch.setattr(mcp_tools, "load_stored_key_plan", AsyncMock(return_value=None))

    answer = await _submit(server)

    assert answer == _UNMATCHED
    _assert_not_proven_unsent(answer)
    await _assert_retry_sent_nothing(desk, before)


async def test_key_of_another_user_gets_the_identical_answer(desk: _Desk) -> None:
    """Answer a key of another user exactly as an unmatched plan of one's own.

    Given: Another user's stored order with the same key.
    When: The caller sends the same order with that key.
    Then: The answer is identical to the other unmatched answers, names no
        detail of the other user's plan, and the adapter gets no second order.
    """
    other = await _submit(desk.server(user=_OTHER_USER))
    before = await desk.commands()

    answer = await _submit(desk.server())

    assert answer == _UNMATCHED
    assert _OTHER_USER not in str(answer)
    assert cast(str, other["plan_public_id"]) not in str(answer)
    assert cast(str, other["command_public_id"]) not in str(answer)
    await _assert_retry_sent_nothing(desk, before)


@pytest.mark.parametrize("revoked", ["grant", "wallet"])
async def test_revoked_access_after_a_stored_order_is_unknown(desk: _Desk, revoked: str) -> None:
    """Never answer ``refused before sending`` for a key whose order was stored.

    Given: An order that was stored, then the login lost its grant to trade
        or its wallet.
    When: The same order is sent again with the same key.
    Then: The answer gives the refusal's reason with ``unknown`` and
        ``send_again: false``, says the first request may have sent an order,
        tells nothing about the stored plan, and the adapter gets no second
        order.
    """
    first = await _submit(desk.server())
    before = await desk.commands()
    role = UserRole.OPERATOR
    if revoked == "grant":
        role = UserRole.VIEWER
    else:
        desk.repo.list_accessible_wallets_for_operators.return_value = [{"public_id": "wallet-2"}]

    answer = await _submit(desk.server(role=role))

    code = "permission_denied" if revoked == "grant" else "wallet_out_of_scope"
    assert (answer["success"], answer["error_code"]) == (False, code)
    assert _details(answer) == {"outcome": "unknown", "send_again": False}
    assert cast(str, answer["message"]).endswith(_FIRST_MAY_HAVE_SENT)
    _assert_not_proven_unsent(answer)
    for stored in (first["plan_public_id"], first["command_public_id"], "created"):
        assert cast(str, stored) not in str(answer)
    await _assert_retry_sent_nothing(desk, before)


@pytest.mark.parametrize("refusal", ["stale_specification", "market_data_only"])
async def test_refusal_after_the_access_checks_returns_the_stored_order(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    """Return the stored order when a later check refuses its retry.

    Given: An order that was stored, then its instrument specification went
        stale or its market stopped being tradable.
    When: The same order is sent again with the same key.
    Then: The answer is the stored order, not a refusal, never says that
        nothing was sent, and the adapter gets no second order.
    """
    first = await _submit(desk.server())
    before = await desk.commands()
    if refusal == "stale_specification":
        monkeypatch.setattr(
            mcp_tools, "manual_order_execution_refusal", AsyncMock(return_value=_STALE_SPEC)
        )
    else:
        monkeypatch.setattr(mcp_tools, "is_tradeable", lambda _symbol, _exchange: False)

    answer = await _submit(desk.server())

    assert (answer["success"], answer["error_code"]) == (True, "order_already_submitted")
    assert _details(answer)["command_public_id"] == first["command_public_id"]
    assert _details(answer)["send_again"] is False
    _assert_not_proven_unsent(answer)
    await _assert_retry_sent_nothing(desk, before)


async def test_stale_specification_on_a_key_of_another_user_is_unknown(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give a stale specification with ``unknown`` when the key is another user's.

    Given: Another user's stored order with the same key, then a stale
        instrument specification.
    When: The caller sends the same order with that key.
    Then: The answer gives the refusal's code with ``unknown``, nothing of the
        other user's plan, and the adapter gets no second order.
    """
    other = await _submit(desk.server(user=_OTHER_USER))
    before = await desk.commands()
    monkeypatch.setattr(
        mcp_tools, "manual_order_execution_refusal", AsyncMock(return_value=_STALE_SPEC)
    )

    answer = await _submit(desk.server())

    assert (answer["success"], answer["error_code"]) == (False, _STALE_SPEC.error_code)
    assert _details(answer) == {"outcome": "unknown", "send_again": False}
    assert answer["message"] == f"{_STALE_SPEC.message.rstrip('.')}. {_FIRST_MAY_HAVE_SENT}"
    assert cast(str, other["plan_public_id"]) not in str(answer)
    await _assert_retry_sent_nothing(desk, before)


@pytest.mark.parametrize("refusal", ["grant", "stale_specification"])
async def test_early_refusal_without_a_plan_is_refused_before_sending(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    """Keep the refusal when no plan holds the key.

    Given: No plan with the key, and a login without the grant to trade or a
        stale instrument specification.
    When: An order is sent.
    Then: The answer is the refusal as before, nothing is stored and the
        adapter was never called.
    """
    role = UserRole.OPERATOR
    if refusal == "grant":
        role = UserRole.VIEWER
    else:
        monkeypatch.setattr(
            mcp_tools, "manual_order_execution_refusal", AsyncMock(return_value=_STALE_SPEC)
        )

    answer = await _submit(desk.server(role=role))

    if refusal == "grant":
        assert answer["error_code"] == "permission_denied"
        assert _details(answer) == {
            "outcome": "refused_before_sending",
            "new_idempotency_key_required": False,
        }
    else:
        assert answer["error_code"] == _STALE_SPEC.error_code
        assert answer["message"] == _STALE_SPEC.message
    assert await desk.plans() == []
    assert await desk.dispatch() == []


async def test_refusal_without_a_repository_is_unknown(desk: _Desk) -> None:
    """Answer ``unknown`` when the key can't be looked up at all.

    Given: A server whose repository is not ready, and a login without the
        grant to trade.
    When: An order is sent.
    Then: The answer gives the refusal's reason with ``unknown``, and the
        adapter was never called.
    """
    server = _build_server(None, None, _make_claims(role=UserRole.VIEWER, user_public_id=_USER))

    answer = await _submit(server)

    assert (answer["success"], answer["error_code"]) == (False, "permission_denied")
    assert _details(answer) == {"outcome": "unknown", "send_again": False}
    assert cast(str, answer["message"]).endswith(_FIRST_MAY_HAVE_SENT)
    assert await desk.dispatch() == []
