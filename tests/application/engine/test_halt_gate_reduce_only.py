"""Tests for the reduce-only fold in the recovery-certification halt.

The halt refuses every submitted order while recovered projections are
uncertified. Trailing stops and brackets are SOFTWARE plans in this
system: a threshold breach emits an ordinary ``reduce_only`` market
command down the same outbox path a strategy entry takes, so the halt
used to disable position protection as a side effect. These tests pin
the fold that lets exposure-reducing commands through, the loudness the
release must carry, and the unchanged refusal for everything else.

The load-bearing pins are the ones on WHICH commands earn the release.
The release is justified by a venue-side clamp, so it is admissible only
where that clamp actually binds — which is two conditions, our client
forwarding the flag AND the venue having a position kind to bind it to.
A gate that checked only the first would release an unbounded market
order on Kraken spot cash, sized from the projection that was just
contradicted, while logging that the venue had clamped it.
"""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC
from datetime import datetime
from typing import Any
from typing import NamedTuple
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger

from snapper.application.engine import trader as trader_module
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.engine.uncertified_release import RELEASE_ALERT_PRIORITY
from snapper.application.engine.uncertified_release import RELEASE_ALERT_TYPE
from snapper.application.engine.uncertified_release import RELEASE_DEDUP_PREFIX
from snapper.application.engine.uncertified_release import RELEASE_THREAD_KEY
from snapper.application.plans.bracket import BracketEvaluator
from snapper.application.plans.evaluator import PlanEvaluator
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.application.trade.execution_modifiers import modifier_refusal
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import TickData

NOW = datetime(2026, 8, 27, tzinfo=UTC)
ADMIN = "admin-public-id"


class _Venue(NamedTuple):
    """The venue and margin shape a reduce-only clamp depends on.

    These two travel together because neither answers the question
    alone: the clamp binds only where our client forwards the flag AND
    the venue has a position kind to bind it to. Splitting them into
    separate knobs is what let a gate believe a Kraken spot cash order
    was clamped.

    Attributes:
        exchange: Resolved execution venue for the command.
        leverage: Requested margin leverage. ``None`` is the DEFAULT
            engine configuration and the guard scanner's protective
            flatten, so it is the widest production shape rather than a
            corner case.
    """

    exchange: str
    leverage: int | None


FUTURES = _Venue("kraken_futures", 5)
FUTURES_CASH = _Venue("kraken_futures", None)
KRAKEN_MARGIN = _Venue("kraken", 5)
KRAKEN_CASH = _Venue("kraken", None)


def _make_command(
    *,
    reduce_only: bool,
    command_type: str = "create",
    attributed: bool = True,
    exchange_order_id: str | None = None,
    venue: _Venue = FUTURES,
) -> TradeCommandRow:
    """Build a complete TradeCommandRow for the outbox dispatch path.

    Args:
        reduce_only: Whether the command asserts the venue reduce clamp.
        command_type: Durable command type (``create`` / ``cancel``).
        attributed: Whether the row names its emitting plan and wallet.
        exchange_order_id: Resolved venue order id, when already known.
        venue: Execution venue paired with its margin shape.

    Returns:
        A row carrying every key the dispatch path reads.
    """
    row: dict[str, Any] = {
        "public_id": "cmd-protective-1",
        "timestamp": NOW,
        "session_id": "session-1",
        "sequence_id": 7,
        "command_type": command_type,
        "shard_key": "kraken_futures.PF_BTCUSD.live.w0123456789abc",
        "exchange": venue.exchange,
        "instrument": "PF_BTCUSD",
        "mode": "live",
        "strategy_id": "trailing_stop",
        "client_order_id": "cid-protective-1",
        "venue_client_id": "cid-protective-1",
        "idempotency_key": "plan-1:0",
        "side": "sell",
        "order_type": "market",
        "quantity": 1.5,
        "price": None,
        "stop_price": None,
        "leverage": venue.leverage,
        "reduce_only": reduce_only,
        "post_only": False,
        "status": "created",
        "attempt_count": 0,
        "last_error": None,
        "created_at": NOW,
        "dispatched_at": None,
        "acked_at": None,
        "terminal_at": None,
        "exchange_order_id": exchange_order_id,
        "supersedes_command_id": None,
        "correlation_id": "plan-1",
        "wallet_public_id": "wallet-1" if attributed else None,
        "operator_public_id": "operator-1",
        "user_public_id": None,
        "source_surface": "strategy",
        "plan_public_id": "plan-1" if attributed else None,
    }
    return cast(TradeCommandRow, row)


class _Stack(NamedTuple):
    """A coordinator under test together with its mocked collaborators.

    Attributes:
        coordinator: The coordinator whose dispatch path is exercised.
        publisher: Mock standing in for the ZMQ message publisher.
        repository: Mock standing in for the durable repository.
        events: Ordered names of the side effects that actually ran, so
            a test can pin that the protective close reaches the bus
            BEFORE any alert bookkeeping touches the database.
    """

    coordinator: TraderCoordinator
    publisher: AsyncMock
    repository: MagicMock
    events: list[str]


def _make_coordinator(
    *,
    uncertified: bool,
    recipients: list[str] | None = None,
    inserted_id: str | None = "alert-1",
    lookup_delay_s: float = 0.0,
) -> _Stack:
    """Build a coordinator wired for outbox dispatch only.

    Args:
        uncertified: Whether recovery certification is marked failed.
        recipients: Admin ids returned by the recipient lookup.
        inserted_id: Alert id returned by the dedup-guarded insert, or
            None to simulate an already-recorded release.
        lookup_delay_s: Seconds the recipient lookup stalls before
            answering, standing in for the hung database that the halt
            has just failed to certify.

    Returns:
        The coordinator paired with its publisher and repository mocks.
    """
    coord = TraderCoordinator.__new__(TraderCoordinator)
    events: list[str] = []
    admins = [ADMIN] if recipients is None else recipients

    async def _send(topic: str, payload: object) -> None:
        events.append("publish")

    async def _lookup(permission: str) -> list[str]:
        events.append("alert_lookup")
        if lookup_delay_s:
            await asyncio.sleep(lookup_delay_s)
        return admins

    async def _insert(row: AlertEventInsertRow) -> str | None:
        events.append("alert_insert")
        return inserted_id

    publisher = AsyncMock()
    publisher.send = AsyncMock(side_effect=_send)
    coord.msg_publisher = publisher
    coord._order_shard_keys = {}
    coord._recovery_certification_failed = uncertified
    coord._tracker = SequenceTracker()
    repository = MagicMock(spec=SQLAlchemyRepository)
    repository.list_users_with_permission = AsyncMock(side_effect=_lookup)
    repository.insert_alert_event_if_dedup_absent = AsyncMock(side_effect=_insert)
    coord.repository = repository
    return _Stack(coordinator=coord, publisher=publisher, repository=repository, events=events)


@contextmanager
def _log_sink() -> Iterator[list[tuple[str, str]]]:
    """Collect WARNING-and-above loguru records emitted inside the block.

    Records carry their level so a test can pin not just THAT something
    was reported but at what volume: the difference between an ERROR and
    a WARNING here is the difference between an operator's alarm channel
    being meaningful and being trained into noise.

    Yields:
        The list of ``(level name, formatted message)`` pairs captured.
    """
    records: list[tuple[str, str]] = []
    sink_id = logger.add(
        lambda message: records.append((message.record["level"].name, str(message))),
        level="WARNING",
    )
    try:
        yield records
    finally:
        logger.remove(sink_id)


def _at(records: list[tuple[str, str]], level: str) -> str:
    """Join every captured message logged at one level.

    Args:
        records: Captured ``(level, message)`` pairs.
        level: Level name to select.

    Returns:
        The selected messages joined by newlines, empty when none match.
    """
    return "\n".join(message for name, message in records if name == level)


@pytest.mark.asyncio
async def test_halt_releases_reduce_only_command_to_the_publisher() -> None:
    """An exposure-reducing command survives the certification halt.

    Given: A coordinator whose recovery certification failed,
    When: The outbox dispatches a reduce_only close command,
    Then: The order request is published with its reduce clamp intact.
    """
    stack = _make_coordinator(uncertified=True)
    cmd = _make_command(reduce_only=True)
    await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_awaited_once()
    published = stack.publisher.send.await_args.args[1]
    assert isinstance(published, OrderRequestData)
    assert published.reduce_only is True
    assert published.client_order_id == "cid-protective-1"
    assert stack.coordinator._order_shard_keys == {
        "cid-protective-1": "kraken_futures.PF_BTCUSD.live.w0123456789abc"
    }


@pytest.mark.asyncio
async def test_halt_still_refuses_an_exposure_increasing_command() -> None:
    """A command without the reduce clamp is refused exactly as before.

    Given: A coordinator whose recovery certification failed,
    When: The outbox dispatches a command that could open exposure,
    Then: Dispatch raises and nothing reaches the publisher.
    """
    stack = _make_coordinator(uncertified=True)
    cmd = _make_command(reduce_only=False)
    with (
        _log_sink() as records,
        pytest.raises(RuntimeError, match="recovery certification failed"),
    ):
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_not_awaited()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    assert "global order execution remains halted" in _at(records, "ERROR")


@pytest.mark.asyncio
async def test_release_logs_at_error_with_the_full_command_identity() -> None:
    """The release is announced at ERROR, not INFO, with every identifier.

    Given: A coordinator whose recovery certification failed,
    When: A reduce_only close is released,
    Then: One ERROR record names the release and locates the command.
    """
    stack = _make_coordinator(uncertified=True)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    captured = _at(records, "ERROR")
    assert "RELEASING" in captured
    assert "FAILED recovery certification" in captured
    assert "exposure-reducing" in captured
    assert "could not certify that position" in captured
    assert "command=cmd-protective-1" in captured
    assert "client_order_id=cid-protective-1" in captured
    assert "shard=kraken_futures.PF_BTCUSD.live.w0123456789abc" in captured
    assert "plan=plan-1" in captured
    assert "wallet=wallet-1" in captured
    assert "quantity=1.5" in captured


@pytest.mark.asyncio
async def test_release_emits_a_safety_critical_alert_event() -> None:
    """The release also lands as a durable safety-critical alert row.

    Given: A coordinator whose recovery certification failed and one
        admin holding read:system_status,
    When: A reduce_only close is released,
    Then: A deduped, safety-critical alert row carries the release.
    """
    stack = _make_coordinator(uncertified=True)
    await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    stack.repository.list_users_with_permission.assert_awaited_once_with("read:system_status")
    stack.repository.insert_alert_event_if_dedup_absent.assert_awaited_once()
    row = cast(
        AlertEventInsertRow,
        stack.repository.insert_alert_event_if_dedup_absent.await_args.args[0],
    )
    assert row["user_public_id"] == ADMIN
    assert row["alert_type"] == RELEASE_ALERT_TYPE
    assert row["priority"] == RELEASE_ALERT_PRIORITY
    assert row["is_safety_critical"] is True
    assert row["dedup_key"] == f"{RELEASE_DEDUP_PREFIX}.cmd-protective-1"
    assert row["thread_key"] == RELEASE_THREAD_KEY
    assert row["wallet_public_id"] == "wallet-1"
    assert row["operator_public_id"] == "operator-1"
    assert "Recovery certification FAILED" in row["body"]
    assert "reduce-only close was released anyway" in row["body"]
    assert "PF_BTCUSD" in row["body"]
    payload = row["payload"]
    assert payload is not None
    assert payload["reason"] == "recovery_certification_failed"
    assert payload["command_public_id"] == "cmd-protective-1"
    assert payload["plan_public_id"] == "plan-1"
    assert payload["reduce_only"] is True
    assert payload["quantity"] == 1.5


@pytest.mark.asyncio
async def test_release_publishes_before_it_touches_the_alert_database() -> None:
    """Alert bookkeeping never sits between the close and the bus.

    The outbox publish loop is serial and applies no deadline, and the
    database is the subsystem that just failed to certify, so a lookup
    ahead of the send would delay the protective close and stall every
    command queued behind it.

    Given: A halted coordinator releasing a protective close,
    When: The outbox dispatches it,
    Then: The publish happens strictly before any alert database call.
    """
    stack = _make_coordinator(uncertified=True)
    await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    assert stack.events == ["publish", "alert_lookup", "alert_insert"]


@pytest.mark.asyncio
async def test_release_is_not_delayed_by_a_hung_alert_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hung alert write is abandoned; the close is already gone.

    A caught exception was never the dangerous failure mode here — an
    unbounded await was, because nothing on this path imposes a deadline
    and the dispatch TTL would expire the following closes.

    Given: A recipient lookup that never answers in time,
    When: A protective close is released during the halt,
    Then: The close is published and the abandoned trace is an ERROR.
    """
    monkeypatch.setattr(trader_module, "RELEASE_ALERT_TIMEOUT_S", 0.01)
    stack = _make_coordinator(uncertified=True, lookup_delay_s=5.0)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    stack.publisher.send.assert_awaited_once()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    captured = _at(records, "ERROR")
    assert "could not record the uncertified release" in captured
    assert "the close was already published" in captured


@pytest.mark.asyncio
async def test_release_survives_a_broken_alert_channel() -> None:
    """A failing alert channel can never turn a release back into a refusal.

    Given: A repository whose recipient lookup raises,
    When: A reduce_only close is released during the halt,
    Then: The close is still published and the failure is logged at ERROR.
    """
    stack = _make_coordinator(uncertified=True)
    stack.repository.list_users_with_permission = AsyncMock(side_effect=RuntimeError("db down"))
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    stack.publisher.send.assert_awaited_once()
    captured = _at(records, "ERROR")
    assert "could not record the uncertified release" in captured
    assert "the ERROR log above is its only trace" in captured


@pytest.mark.asyncio
async def test_release_reports_an_empty_recipient_set() -> None:
    """A release nobody can receive is itself an ERROR, not silence.

    Given: No user holds read:system_status,
    When: A reduce_only close is released during the halt,
    Then: The close is published and the unreachable trace is an ERROR
        that names the missing permission rather than guessing.
    """
    stack = _make_coordinator(uncertified=True, recipients=[])
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True))
    stack.publisher.send.assert_awaited_once()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    captured = _at(records, "ERROR")
    assert "reached NO alert recipient" in captured
    assert "nobody holds read:system_status" in captured


@pytest.mark.asyncio
async def test_release_reports_an_already_recorded_command_as_a_dedup() -> None:
    """A redispatch is reported as a dedup, not as an unreachable alert.

    A recipient existed and an earlier dispatch already wrote the trace,
    so the operator can see it. Reporting that at ERROR as if the alert
    had reached nobody would be false and would train the ERROR channel
    into noise.

    Given: The dedup identity for this command already exists,
    When: The same reduce_only close is dispatched again,
    Then: The outcome is a WARNING naming the redispatch, not an ERROR.
    """
    stack = _make_coordinator(uncertified=True, inserted_id=None)
    cmd = _make_command(reduce_only=True, attributed=False)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_awaited_once()
    row = cast(
        AlertEventInsertRow,
        stack.repository.insert_alert_event_if_dedup_absent.await_args.args[0],
    )
    assert row["wallet_public_id"] is None
    released = _at(records, "ERROR")
    assert "plan=-" in released
    assert "wallet=-" in released
    assert "reached NO alert recipient" not in released
    deduped = _at(records, "WARNING")
    assert "was already recorded" in deduped
    assert "1 recipient(s)" in deduped


@pytest.mark.asyncio
@pytest.mark.parametrize("reduce_only", [True, False])
async def test_certified_dispatch_is_untouched(reduce_only: bool) -> None:
    """Outside the halt neither command kind changes behaviour.

    Given: A coordinator whose recovery certification holds,
    When: The outbox dispatches either command kind,
    Then: It publishes silently with no alert and no ERROR record.
    """
    stack = _make_coordinator(uncertified=False)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=reduce_only))
    stack.publisher.send.assert_awaited_once()
    published = stack.publisher.send.await_args.args[1]
    assert isinstance(published, OrderRequestData)
    assert published.reduce_only is reduce_only
    stack.repository.list_users_with_permission.assert_not_awaited()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    assert records == []


@pytest.mark.asyncio
@pytest.mark.parametrize("venue_order_id", ["venue-order-9", None])
async def test_halt_state_cancel_is_dispatched_and_traced(venue_order_id: str | None) -> None:
    """Cancels stay admissible in the halt, and are traced without alarm.

    The overwhelmingly common halt-state cancel withdraws a resting
    ENTRY, which REDUCES risk. Only a cancel aimed at a resting
    protective order is dangerous, and this path cannot tell which it
    is: a cancel row carries its own ``reduce_only=False`` regardless of
    its target. So the trace is a WARNING that says so, and the ERROR
    channel is left meaning something.

    Given: A coordinator whose recovery certification failed,
    When: The outbox dispatches a cancel command,
    Then: The cancel is published and traced at WARNING, never ERROR.
    """
    stack = _make_coordinator(uncertified=True)
    stack.repository.get_exchange_order_id_for_client_order_id = AsyncMock(return_value=None)
    cmd = _make_command(reduce_only=False, command_type="cancel", exchange_order_id=venue_order_id)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_awaited_once()
    assert isinstance(stack.publisher.send.await_args.args[1], OrderCancelData)
    assert _at(records, "ERROR") == ""
    captured = _at(records, "WARNING")
    assert "cancels stay admissible" in captured
    assert "nothing replaces it" in captured
    assert "NOT resolved here" in captured
    assert f"exchange_order_id={venue_order_id or '-'}" in captured


@pytest.mark.asyncio
async def test_certified_cancel_is_not_traced() -> None:
    """A cancel outside the halt keeps its previous silence.

    Given: A coordinator whose recovery certification holds,
    When: The outbox dispatches a cancel command,
    Then: It publishes with no WARNING or ERROR record at all.
    """
    stack = _make_coordinator(uncertified=False)
    cmd = _make_command(reduce_only=False, command_type="cancel", exchange_order_id="venue-9")
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_awaited_once()
    assert records == []


def _armed_plan(plan_type: str, params: dict[str, Any]) -> dict[str, Any]:
    """Build an armed plan row for the given evaluator.

    Args:
        plan_type: Plan discriminator stored on the row.
        params: Evaluator-specific parameter block.

    Returns:
        A plan row dict shaped like ``ExecutionPlanRow``.
    """
    return {
        "public_id": "plan-1",
        "timestamp": NOW,
        "session_id": "session-1",
        "sequence_id": 1,
        "plan_type": plan_type,
        "created_by_user_id": None,
        "created_by_strategy": None,
        "created_via": "api",
        "instrument_public_id": "inst-btc",
        "exchange": "kraken_futures",
        "mode": "live",
        "shard_key": "kraken_futures.PF_BTCUSD.live.w0123456789abc",
        "wallet_public_id": "wallet-1",
        "operator_public_id": "operator-1",
        "total_quantity": 1.5,
        "filled_quantity": 0.0,
        "side": "buy",
        "parent_plan_public_id": None,
        "position_cycle_public_id": "cycle-1",
        "params": params,
        "status": "armed",
        "created_at": NOW,
        "started_at": None,
        "completed_at": None,
        "expires_at": None,
        "cancel_requested_at": None,
        "last_evaluated_at": None,
        "last_error": None,
        "idempotency_key": None,
    }


def _tick(last: float) -> TickData:
    """Build a tick carrying one last price.

    Args:
        last: Last traded price on the tick.

    Returns:
        The tick frame the evaluators consume.
    """
    return TickData(
        public_id="tick-1",
        timestamp=NOW,
        session_id="session-1",
        sequence_id=1,
        instrument="PF_BTCUSD",
        exchange="kraken_futures",
        volume=10.0,
        last=last,
    )


def _command_row_from_plan_command(
    plan: dict[str, Any], command: dict[str, Any]
) -> TradeCommandRow:
    """Project an evaluator command onto a durable trade command row.

    Mirrors the field mapping in
    :meth:`snapper.application.plans.service.PlanExecutorService._dispatch_commands`
    so the dispatch path under test receives exactly the row a real plan
    fire would hand it.

    Args:
        plan: The plan row that fired.
        command: The command dict the evaluator emitted.

    Returns:
        The durable row the outbox would dispatch.
    """
    row = cast(dict[str, Any], _make_command(reduce_only=bool(command.get("reduce_only", False))))
    row["command_type"] = str(command.get("command_type", "create"))
    row["shard_key"] = plan["shard_key"]
    row["exchange"] = plan["exchange"]
    row["instrument"] = str(command["instrument"])
    row["mode"] = plan["mode"]
    row["strategy_id"] = plan["plan_type"]
    row["side"] = str(command["side"])
    row["order_type"] = str(command.get("order_type", "market"))
    row["quantity"] = float(command["quantity"])
    row["price"] = command.get("price")
    row["leverage"] = command.get("leverage")
    row["correlation_id"] = plan["public_id"]
    row["plan_public_id"] = plan["public_id"]
    row["wallet_public_id"] = plan["wallet_public_id"]
    row["operator_public_id"] = plan["operator_public_id"]
    return cast(TradeCommandRow, row)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("evaluator", "plan_type", "params", "prices", "reason"),
    [
        (
            TrailingStopEvaluator(),
            "trailing_stop",
            {
                "trailing_pct": 5.0,
                "min_lock_pct": 0.0,
                "entry_price": 100.0,
                "native_instrument": "PF_BTCUSD",
                "leverage": 5,
            },
            [120.0, 113.0],
            "trailing_stop_hit",
        ),
        (
            BracketEvaluator(),
            "bracket",
            {
                "sl_price": 95.0,
                "tp_price": 130.0,
                "native_instrument": "PF_BTCUSD",
                "leverage": 5,
            },
            [94.0],
            "sl_hit",
        ),
    ],
    ids=["trailing_stop", "bracket"],
)
async def test_protective_plan_fire_closes_the_position_during_the_halt(
    evaluator: PlanEvaluator,
    plan_type: str,
    params: dict[str, Any],
    prices: list[float],
    reason: str,
) -> None:
    """A protective plan firing mid-halt reaches the venue, not an exception.

    This is the money-losing scenario the halt created: both protective
    plans are software, so their close travels the ordinary submit path
    and used to be refused with the position still open.

    Given: An armed protective plan and a coordinator in the halt,
    When: The real evaluator breaches its threshold and the emitted
        command is dispatched by the outbox,
    Then: A reduce_only close is published instead of raising.
    """
    plan = _armed_plan(plan_type, params)
    plan_row = cast(Any, plan)
    commands: list[dict[str, Any]] = []
    for price in prices:
        commands = [
            cast(dict[str, Any], command)
            for command in await evaluator.on_tick(plan_row, _tick(price))
        ]
    assert len(commands) == 1
    assert commands[0]["reduce_only"] is True
    assert commands[0]["reason"] == reason
    stack = _make_coordinator(uncertified=True)
    await stack.coordinator._outbox_publish(_command_row_from_plan_command(plan, commands[0]))
    stack.publisher.send.assert_awaited_once()
    published = stack.publisher.send.await_args.args[1]
    assert isinstance(published, OrderRequestData)
    assert published.reduce_only is True
    assert published.side == "sell"
    assert published.quantity == 1.5
    stack.repository.insert_alert_event_if_dedup_absent.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("exchange", ["walutomat", "paper"])
async def test_halt_refuses_a_reduce_only_clamp_the_venue_never_receives(
    exchange: str,
) -> None:
    """An assertion our own client drops cannot buy the release.

    On these venues our client never forwards the flag, so the order
    would reach the venue unbounded and a 'close' sized from a
    contradicted projection could open opposite exposure instead of
    removing it. Paper is included deliberately: ``modifier_refusal``
    lets paper through as a DISCLOSING venue, which is right for a human
    rehearsing a workflow and wrong as a bound, so the halt gate must
    not inherit that leniency.

    ``kraken_equities`` also drops the flag but is absent here on
    purpose: it never reaches the gate at all, because
    ``order_request_from_command`` is built first and
    ``OrderRequestData.exchange`` is a Literal that excludes it. That is
    pre-existing behaviour, unrelated to this gate, and asserting on it
    here would pin an exception the gate does not raise.

    Given: A halted coordinator and a venue whose client drops the flag,
    When: The outbox dispatches a reduce_only command for it,
    Then: The command is refused and the inert clamp is named as why.
    """
    stack = _make_coordinator(uncertified=True)
    cmd = _make_command(reduce_only=True, venue=_Venue(exchange, 5))
    with (
        _log_sink() as records,
        pytest.raises(RuntimeError, match="recovery certification failed"),
    ):
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_not_awaited()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    captured = _at(records, "ERROR")
    assert "assertion is INERT" in captured
    assert "never puts the clamp on the wire" in captured
    assert "can OPEN opposite exposure" in captured


@pytest.mark.asyncio
async def test_halt_refuses_a_kraken_spot_cash_close_whose_clamp_binds_to_nothing() -> None:
    """Kraken spot forwards the clamp but a CASH order has none to bind.

    This is the widest production shape, not a corner: the default
    engine configuration carries ``leverage=None`` and the guard
    scanner's protective flatten sets no leverage at all. Kraken spot
    binds reduce-only to a MARGIN position, so the venue would execute
    an ordinary market order bounded only by quote balance. Sized from a
    contradicted projection that says "short" when the book is long,
    that INCREASES exposure — the exact outcome the gate exists to
    prevent, reached through the venue our client does forward the flag
    to.

    Given: A halted coordinator and a Kraken spot cash reduce_only close,
    When: The outbox dispatches it,
    Then: It is refused, and the refusal names the missing margin
        position rather than blaming our client for dropping the flag.
    """
    stack = _make_coordinator(uncertified=True)
    cmd = _make_command(reduce_only=True, venue=KRAKEN_CASH)
    with (
        _log_sink() as records,
        pytest.raises(RuntimeError, match="recovery certification failed"),
    ):
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_not_awaited()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    captured = _at(records, "ERROR")
    assert "binds it to a MARGIN position" in captured
    assert "carries no leverage" in captured
    assert "assertion is INERT" in captured
    assert "never puts the clamp on the wire" not in captured


@pytest.mark.asyncio
async def test_halt_gate_is_never_looser_than_the_manual_submit_surface() -> None:
    """The gate must not release what REST and MCP refuse outright.

    An order refused for a human on ``/api/orders`` and released for a
    plan through the outbox would be the worst possible split, and it is
    the split that existed: for ``kraken`` / ``market`` / no leverage the
    manual surface answers ``reduce_only_requires_margin`` while the gate
    admitted the release.

    Given: The exact parameters the manual surface refuses over the clamp,
    When: The outbox dispatches that command during a halt,
    Then: The gate refuses it too.
    """
    refusal = modifier_refusal(
        "kraken", order_type="market", leverage=None, post_only=False, reduce_only=True
    )
    assert refusal is not None
    assert refusal.error_code == "reduce_only_requires_margin"
    stack = _make_coordinator(uncertified=True)
    with pytest.raises(RuntimeError, match="recovery certification failed"):
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True, venue=KRAKEN_CASH))
    stack.publisher.send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "venue",
    [KRAKEN_MARGIN, FUTURES_CASH, FUTURES],
    ids=["kraken_margin", "futures_cash", "futures_with_inert_leverage"],
)
async def test_halt_releases_every_close_whose_clamp_actually_binds(venue: _Venue) -> None:
    """A binding clamp earns the release regardless of other modifiers.

    ``futures_with_inert_leverage`` is the case that forbids implementing
    this gate as ``modifier_refusal(...) is None``: for Kraken Futures
    with a leverage value the manual surface refuses over
    ``leverage_not_an_order_parameter``, an answer about a DIFFERENT
    modifier. The reduce-only clamp binds there perfectly, so borrowing
    that refusal would block a protective close for a reason unrelated to
    the bound this gate depends on.

    Given: A halted coordinator and a close whose clamp binds,
    When: The outbox dispatches it,
    Then: It is released with the clamp intact.
    """
    stack = _make_coordinator(uncertified=True)
    await stack.coordinator._outbox_publish(_make_command(reduce_only=True, venue=venue))
    stack.publisher.send.assert_awaited_once()
    published = stack.publisher.send.await_args.args[1]
    assert isinstance(published, OrderRequestData)
    assert published.reduce_only is True
    stack.repository.insert_alert_event_if_dedup_absent.assert_awaited_once()


@pytest.mark.asyncio
async def test_halt_refuses_a_reduce_only_command_type_it_has_not_reasoned_about() -> None:
    """Only create/submit can earn the release; anything else is refused.

    No producer inserts a ``replace`` row today, so this pins the
    DEFAULT rather than a live path: a command type added later inherits
    refusal instead of silently inheriting an exemption nobody reasoned
    about, which is the same fail-closed default
    ``HONOURED_MANUAL_ORDER_FLAGS`` uses for an unlisted venue.

    Given: A halted coordinator and a reduce_only command of an
        unrecognised type,
    When: The outbox dispatches it,
    Then: It is refused by the ordinary halt, not released.
    """
    stack = _make_coordinator(uncertified=True)
    cmd = _make_command(reduce_only=True, command_type="replace")
    with (
        _log_sink() as records,
        pytest.raises(RuntimeError, match="recovery certification failed"),
    ):
        await stack.coordinator._outbox_publish(cmd)
    stack.publisher.send.assert_not_awaited()
    stack.repository.insert_alert_event_if_dedup_absent.assert_not_awaited()
    assert "global order execution remains halted" in _at(records, "ERROR")


@pytest.mark.asyncio
async def test_only_create_and_submit_claim_a_shard_key() -> None:
    """A non-create command type publishes without claiming a shard key.

    One predicate decides both shard-key ownership and eligibility for
    the halt release, so this pins its FALSE arm outside the halt. The
    two must stay the same predicate: a command type allowed to claim a
    shard key but not to submit under it, or the reverse, is a silent
    divergence nobody would see until a halt.

    Given: A certified coordinator and a command of a non-create type,
    When: The outbox dispatches it,
    Then: It publishes and no shard key is registered for it.
    """
    stack = _make_coordinator(uncertified=False)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(
            _make_command(reduce_only=False, command_type="replace")
        )
    stack.publisher.send.assert_awaited_once()
    assert stack.coordinator._order_shard_keys == {}
    assert records == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "venue",
    [_Venue("walutomat", 5), KRAKEN_CASH],
    ids=["clamp_not_forwarded", "clamp_binds_to_nothing"],
)
async def test_inert_clamp_outside_the_halt_changes_nothing(venue: _Venue) -> None:
    """Outside the halt an inert-clamp venue keeps publishing as before.

    Given: A certified coordinator and a command whose clamp is inert,
    When: The outbox dispatches a reduce_only command for it,
    Then: It publishes silently, exactly as it did before this gate.
    """
    stack = _make_coordinator(uncertified=False)
    with _log_sink() as records:
        await stack.coordinator._outbox_publish(_make_command(reduce_only=True, venue=venue))
    stack.publisher.send.assert_awaited_once()
    assert records == []
