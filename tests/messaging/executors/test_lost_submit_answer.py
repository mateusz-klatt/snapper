"""Keep an order whose submit was answered late or never (snapper#927, #961)."""

import asyncio
import time
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.core.types import ORDER_STATUS_REASON_ROW_CONFLICT
from snapper.core.types import ORDER_STATUS_REASON_VENUE_LOOKUP
from snapper.core.types import OrderEventEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from tests.messaging.executors.test_executor_base import MergedDummyExecutor
from tests.messaging.executors.test_executor_base import _orphan_trade
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_base import settled_statuses
from tests.messaging.executors.test_executor_reconciliation import _given_command_material
from tests.messaging.executors.test_executor_reconciliation import _make_cmd_row
from tests.messaging.executors.test_executor_reconciliation import _make_order_snapshot
from tests.messaging.executors.test_executor_reconciliation import _make_sweep_executor
from tests.messaging.executors.test_executor_reconciliation import _submit_command


@pytest.mark.parametrize(
    ("venue_id", "age_s", "kept"),
    [
        (None, 121.0, True),
        (None, 301.0, False),
        ("ex-2", 100.0, False),
        ("ex-1", 1000.0, True),
    ],
    ids=["still-waits", "waits-too-long", "other-order", "about-to-be-booked"],
)
def test_early_fill_is_kept_while_a_submit_waits_for_its_answer(
    venue_id: str | None, age_s: float, kept: bool
) -> None:
    """Keep the report of a fill until its order can be known.

    Given: A fill for an unknown order and one submit, with or without a venue order id.
    When: Expired reports are cleaned up.
    Then: The fill outlives the usual five seconds only while the submit waits, up to five
        minutes, or once the submit turns out to be its order.
    """
    executor = MergedDummyExecutor()
    pending = PendingOrderState(request=make_order(), exchange_order_id=venue_id)
    executor.pending_orders["c1"] = pending
    fill = _orphan_trade("ex-1", "f1", cum_qty=0.1, last_qty=0.1, price=1.0)
    executor.orphaned_executions["ex-1"] = [(fill, time.monotonic() - age_s)]
    executor._cleanup_expired_orphans()
    assert ("ex-1" in executor.orphaned_executions) is kept


@pytest.mark.parametrize("answer", ["found-again", "older-listing", "no-answer"])
async def test_lookup_stops_once_another_one_has_adopted_the_order(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    """Let only one of two overlapping lookups settle an order.

    Given: A lookup that is still waiting when another one adopts the order.
    When: Its own answer arrives with the order or without it, or never arrives.
    Then: It ends as settled and neither accepts nor rejects the order again.
    """
    executor = _make_sweep_executor()
    executor._reject_verified_absent_order = AsyncMock()
    monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0))
    pending = PendingOrderState(request=make_order(), submit_ambiguous=True)
    executor.pending_orders[pending.request.client_order_id] = pending

    async def look(client_order_id: str, symbol: str) -> ExchangeOrderSnapshot | None:
        """Answer after the other lookup has adopted the order."""
        pending.exchange_order_id = "ex-1"
        if answer == "no-answer":
            raise TimeoutError
        return _make_order_snapshot() if answer == "found-again" else None

    executor.exchange_client.find_order_by_client_id = AsyncMock(side_effect=look)
    assert await executor._verify_ambiguous_submit(pending.request, pending, None) is True
    executor._adopt_found_order.assert_not_awaited()
    executor._reject_verified_absent_order.assert_not_awaited()


@pytest.mark.parametrize(
    ("wait_s", "answered", "rejected"),
    [(60.0, False, False), (0.0, False, True), (60.0, True, True)],
    ids=["may-still-accept", "keeps-nothing-waiting", "has-answered"],
)
async def test_unknown_order_is_not_rejected_while_the_venue_may_still_accept_it(
    monkeypatch: pytest.MonkeyPatch, wait_s: float, answered: bool, rejected: bool
) -> None:
    """Report an order as unknown, not as rejected, until the venue can't accept it any more.

    Given: A failed submit of an order that the venue doesn't know.
    When: The lookups right after it have ended.
    Then: The order stays parked and is reported as unknown while the venue may still
        accept it. It's rejected at once if the venue keeps no request waiting, or if it
        has answered.
    """
    executor = _make_sweep_executor()
    monkeypatch.setattr(type(executor), "LATE_ACCEPTANCE_S", wait_s)
    for name in ("RESPONSE_LOST", "VENUE_ANSWERED"):
        monkeypatch.setattr(executor_base, f"_AMBIGUOUS_VERIFY_DELAYS_{name}_S", (0.0, 0.0, 0.0))
    executor.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
    executor._reject_verified_absent_order = AsyncMock(return_value=True)
    executor._record_submit_unknown = AsyncMock()
    executor._publish_unknown_until_confirmed = AsyncMock()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    await executor._handle_ambiguous_submit(
        order,
        AmbiguousOrderSubmitError("cid-1", "BTC-USD", "no answer", venue_answered=answered),
    )
    assert executor._reject_verified_absent_order.await_count == int(rejected)
    assert executor._publish_unknown_until_confirmed.await_count == int(not rejected)
    assert executor.pending_orders["cid-1"].submit_ambiguous


@pytest.mark.parametrize(
    ("age_s", "wait_s", "found", "outcome"),
    [
        (31.0, 60.0, False, "stays-dispatched"),
        (100.0, 60.0, False, "stays-dispatched"),
        (106.0, 60.0, False, "rejected"),
        (7200.0, 60.0, False, "rejected"),
        (31.0, 0.0, False, "rejected"),
        (31.0, 60.0, True, "adopted"),
    ],
)
async def test_one_absence_rejects_an_old_order_only_if_it_cannot_be_on_its_way(
    monkeypatch: pytest.MonkeyPatch, age_s: float, wait_s: float, found: bool, outcome: str
) -> None:
    """Leave a stale order to the reconciliation while an earlier process may have sent it.

    Given: An order older than the dispatch TTL of 30 seconds that comes again after a
        restart, and a venue that may accept a request for some time.
    When: The executor asks the venue once.
    Then: "Not there" rejects the order only after that time and one lookup, also after an
        outage of hours. Before, it stays dispatched. A found order is always adopted.
    """
    executor = _make_sweep_executor()
    monkeypatch.setattr(type(executor), "LATE_ACCEPTANCE_S", wait_s)
    executor.exchange_client.find_order_by_client_id = AsyncMock(
        return_value=_make_order_snapshot() if found else None
    )
    order = make_order(signaled_at=datetime.now(UTC) - timedelta(seconds=age_s))
    assert await executor._reject_if_stale(order)
    executor.exchange_client.find_order_by_client_id.assert_awaited_once()
    assert executor._publish_order_status.await_count == int(outcome == "rejected")
    assert executor._record_venue_event.await_count == int(outcome == "rejected")
    assert executor._adopt_found_order.await_count == int(outcome == "adopted")


async def test_reconciliation_ends_a_stale_order_that_the_gate_left_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Hand a stale order from the gate over to the reconciliation without losing it.

    Given: A stale order that the venue doesn't know but may still accept.
    When: The gate leaves it, and the reconciliation then asks twice.
    Then: Nothing tracks the order in between, and the second later absence rejects it.
    """
    executor = _make_sweep_executor()
    monkeypatch.setattr(type(executor), "LATE_ACCEPTANCE_S", 60.0)
    executor.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
    command = _submit_command()
    _given_command_material(executor.repository, command)
    order = make_order(
        client_order_id=command["client_order_id"],
        signaled_at=datetime.now(UTC) - timedelta(seconds=31),
    )
    assert await executor._reject_if_stale(order)
    assert order.client_order_id not in executor.pending_orders
    executor.repository.get_unresolved_dispatched_commands.return_value = [command]
    await executor._verify_unresolved_dispatched(set())
    executor._publish_order_status.assert_not_awaited()
    await executor._verify_unresolved_dispatched(set())
    executor._publish_order_status.assert_awaited_once()


@pytest.mark.parametrize("sent", [True, False], ids=["sent", "not-sent"])
@pytest.mark.parametrize("settled", [True, False], ids=["settled", "unsettled"])
async def test_engine_hears_of_a_lost_answer_before_the_first_lookup(
    monkeypatch: pytest.MonkeyPatch, sent: bool, settled: bool
) -> None:
    """Tell the engine at once, and alert the owner only if the lookups fail.

    Given: A lost answer, and lookups that settle the order or don't.
    When: The executor handles the lost answer.
    Then: A marked ``unknown`` goes out before the first lookup, and lookups run even if it
        can't be sent. The unmarked one, which alerts, follows only for an unsettled order.
    """
    executor = _make_sweep_executor()
    executor._publish_order_status = AsyncMock(side_effect=[sent, True])

    async def look(*_args: object) -> bool:
        """Settle the order or not, after the early event."""
        executor._publish_order_status.assert_awaited_once()
        return settled

    executor._verify_ambiguous_submit = AsyncMock(side_effect=look)
    order = make_order()
    await executor._handle_ambiguous_submit(
        order, AmbiguousOrderSubmitError(order.client_order_id, "BTC-USD", "no answer")
    )
    executor._verify_ambiguous_submit.assert_awaited_once()
    reasons = [call.kwargs.get("reason") for call in executor._publish_order_status.await_args_list]
    assert reasons == [ORDER_STATUS_REASON_VENUE_LOOKUP] + [None] * int(not settled)
    assert settled_statuses(executor) == ["unknown"] * int(not settled)


@pytest.mark.parametrize("found", [True, False, None], ids=["found", "absent", "unreachable"])
async def test_order_is_settled_after_a_crash_between_the_early_event_and_the_lookup(
    found: bool | None,
) -> None:
    """Settle an order whose executor died right after the early event.

    Given: An early ``unknown`` and a process that ends during the first lookup.
    When: A new executor reconciles twice.
    Then: The order is adopted or rejected. If the venue can't be reached, an unmarked
        ``unknown`` alerts the owner, so the engine's guard is not held in silence.
    """
    command = _submit_command()
    dying = _make_sweep_executor()
    dying._verify_ambiguous_submit = AsyncMock(side_effect=asyncio.CancelledError)
    order = make_order(client_order_id=command["client_order_id"])
    with pytest.raises(asyncio.CancelledError):
        await dying._handle_ambiguous_submit(
            order, AmbiguousOrderSubmitError(order.client_order_id, "BTC-USD", "no answer")
        )
    dying._record_venue_event.assert_not_awaited()

    executor = _make_sweep_executor()
    _given_command_material(executor.repository, command)
    executor.repository.get_unresolved_dispatched_commands.return_value = [command]
    executor.exchange_client.find_order_by_client_id = AsyncMock(
        return_value=_make_order_snapshot() if found else None,
        side_effect=RuntimeError("unreachable") if found is None else None,
    )
    await executor._verify_unresolved_dispatched(set())
    if not found:
        await executor._verify_unresolved_dispatched(set())
    assert executor._adopt_found_order.await_count == int(found is True)
    statuses = {True: [], False: ["rejected"], None: ["unknown"]}
    assert settled_statuses(executor) == statuses[found]


def test_kraken_spot_waits_for_its_deadline_and_a_wrong_clock() -> None:
    """Pin how long an order that Kraken doesn't know may still show up.

    Given: Every live spot order carries a deadline of 30 seconds, and the clocks may
        differ by up to 30 seconds.
    When: The waiting time of the Kraken executor is read.
    Then: It is one minute, and a venue that defines nothing waits for nothing.
    """
    assert KrakenOrderExecutor.LATE_ACCEPTANCE_S == 60.0
    assert MergedDummyExecutor.LATE_ACCEPTANCE_S == 0.0


async def test_lookup_counts_only_if_it_starts_after_the_last_possible_acceptance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ask twice more after the time in which the venue may still accept the order.

    Given: A parked order, and a lookup that starts within that time and ends after it.
    When: The next round of lookups runs and the venue doesn't know the order.
    Then: That lookup proves nothing, and only two later ones reject the order.
    """
    executor = _make_sweep_executor()
    executor._ambiguous_verify_delays = MagicMock(return_value=(0.0, 0.0, 0.0))
    executor._reject_verified_absent_order = AsyncMock(return_value=True)
    clock = MagicMock(monotonic=MagicMock(return_value=100.0))
    monkeypatch.setattr(executor_base, "time", clock)
    pending = PendingOrderState(request=make_order(), submit_ambiguous=True, acceptable_until=101.0)
    executor.pending_orders[pending.request.client_order_id] = pending

    async def look(client_order_id: str, symbol: str) -> None:
        """Find nothing, and answer after the time is over."""
        clock.monotonic.return_value = 102.0

    lookup = AsyncMock(side_effect=look)
    executor.exchange_client.find_order_by_client_id = lookup
    assert await executor._verify_ambiguous_submit(pending.request, pending, None) is True
    assert lookup.await_count == 3
    executor._reject_verified_absent_order.assert_awaited_once()


async def test_order_that_has_already_ended_is_stored_as_open() -> None:
    """Store a finished order as open until its fill is booked.

    Given: A dispatched command without an order row, whose order the venue has closed.
    When: The recovery stores the missing row.
    Then: The row starts as open, and the venue's report stays as it was.
    """
    executor = _make_sweep_executor()
    closed = _make_order_snapshot(filled=1.0, status=ExchangeOrderStatusEnum.CLOSED)
    executor.exchange_client.find_order_by_client_id = AsyncMock(return_value=closed)
    await executor._verify_one_dispatched_command(_make_cmd_row())
    stored = executor.exchange_client._log_order_to_db.await_args.args[1]
    assert stored.status == ExchangeOrderStatusEnum.OPEN and stored.id == closed.id
    assert closed.status == ExchangeOrderStatusEnum.CLOSED


@pytest.mark.parametrize("known_row", [None, 5], ids=["no-row", "row-exists"])
async def test_adoption_writes_only_a_missing_order_row(known_row: int | None) -> None:
    """Write the order row on adoption unless the tracked order already has one.

    Given: An open order found at the venue, tracked with or without its row.
    When: The order is adopted.
    Then: The row is written once at most, and before the acceptance is published.
    """
    executor = MergedDummyExecutor()
    steps: list[str] = []

    async def record_row(*_: object) -> bool:
        """Record row repair and allow adoption to proceed."""
        steps.append("row")
        return True

    executor._repair_adopted_order_row = AsyncMock(side_effect=record_row)
    executor._finalize_accepted_submit = AsyncMock(
        side_effect=lambda *_, **__: steps.append("accepted")
    )
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, db_order_id=known_row)
    assert await executor._adopt_found_order(order, pending, _make_order_snapshot()) is True
    assert steps == (["row", "accepted"] if known_row is None else ["accepted"])


async def test_order_adopted_meanwhile_is_not_reported_as_unknown() -> None:
    """Send no alarm about an order that another lookup has just accepted.

    Given: A lost answer whose own lookups have found nothing.
    When: Another lookup adopts the order while the unknown state is being stored.
    Then: The order isn't published as unknown.
    """
    executor = MergedDummyExecutor()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order)
    executor.pending_orders["cid-1"] = pending
    executor._verify_ambiguous_submit = AsyncMock(return_value=False)
    executor._publish_unknown_until_confirmed = AsyncMock()

    async def store(*_: object) -> None:
        """Store the unknown state while the other lookup adopts the order."""
        pending.exchange_order_id = "ex-1"

    executor._record_submit_unknown = AsyncMock(side_effect=store)
    await executor._handle_ambiguous_submit(
        order, AmbiguousOrderSubmitError("cid-1", "BTC-USD", "answer lost")
    )
    executor._record_submit_unknown.assert_awaited_once()
    executor._publish_unknown_until_confirmed.assert_not_awaited()


async def test_adoption_waits_while_the_booked_fills_cannot_be_read() -> None:
    """Don't adopt an order as unfilled when it may have booked fills.

    Given: An order whose row exists already, and a database that can't return its fills.
    When: The order is adopted.
    Then: Nothing is accepted, and the next lookup starts from the beginning.
    """
    executor = MergedDummyExecutor()
    executor._finalize_accepted_submit = AsyncMock()
    executor._seed_adoption_watermarks = AsyncMock(return_value=False)
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, submit_ambiguous=True)

    async def bind(*_: object) -> bool:
        """Bind the row that exists already, while the order isn't open to reconciliation."""
        assert pending.exchange_order_id is None
        pending.db_order_id = 5
        pending.order_public_id = "ord-pub-1"
        pending.published_total_record = 1.0
        return True

    executor._repair_adopted_order_row = AsyncMock(side_effect=bind)
    assert await executor._adopt_found_order(order, pending, _make_order_snapshot()) is False
    executor._finalize_accepted_submit.assert_not_awaited()
    assert pending.submit_ambiguous is True
    assert (
        pending.exchange_order_id,
        pending.db_order_id,
        pending.order_public_id,
        pending.published_total_record,
    ) == (None, None, None, None)


@pytest.mark.parametrize(
    ("existing_venue_id", "existing_status", "repaired_id"),
    [
        ("ex-other", "open", 7),
        ("ex-1", "filled", 7),
        ("", "open", None),
    ],
    ids=["mismatched-venue-id", "terminal-row-vs-open-venue", "venue-id-repair-failed"],
)
async def test_adoption_stops_when_row_repair_refuses_contradicting_row(
    existing_venue_id: str, existing_status: str, repaired_id: int | None
) -> None:
    """Refuse adoption when an existing orders row contradicts the venue snapshot.

    Given: An active SQLAlchemy-backed executor whose existing orders row has a
        different usable venue ID, is terminal while the venue reports open, or
        cannot repair a missing venue ID.
    When: _adopt_found_order runs for that order.
    Then: Adoption returns False, resets pending state, and never publishes ACCEPTED.
    """
    executor = _make_sweep_executor()
    executor._adopt_found_order = type(executor)._adopt_found_order.__get__(
        executor, type(executor)
    )
    executor.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(5, "ord-pub-1", existing_venue_id, 0.0, existing_status, None)
    )
    executor._repair_order_row_venue_id = AsyncMock(return_value=repaired_id)
    executor._finalize_accepted_submit = AsyncMock()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    snapshot = _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)

    assert await executor._adopt_found_order(order, pending, snapshot) is False
    executor._finalize_accepted_submit.assert_not_awaited()
    assert pending.submit_ambiguous is True
    assert (
        pending.exchange_order_id,
        pending.db_order_id,
        pending.order_public_id,
        pending.published_total_record,
    ) == (None, None, None, None)


@pytest.mark.parametrize("earlier_round", [False, True], ids=["first-round", "second-round"])
async def test_adoption_waits_while_the_row_cannot_be_read(earlier_round: bool) -> None:
    """Never adopt at zero fills when the row and its fills are unreadable.

    Given: An order whose row has 0.5 booked, in a database outage that either
        starts before the first round or while that round reads the fills.
    When: _adopt_found_order runs.
    Then: Every round waits, and nothing is bound or accepted.
    """
    executor = _make_sweep_executor()
    executor._adopt_found_order = type(executor)._adopt_found_order.__get__(
        executor, type(executor)
    )
    outage = RuntimeError("db down")
    executor.repository.get_order_identity_for_client_order_id = AsyncMock(
        side_effect=(
            [(5, "ord-pub-1", "ex-1", 0.5, "open", None), outage] if earlier_round else outage
        )
    )
    executor.repository.get_executions_for_order = AsyncMock(side_effect=outage)
    if earlier_round:
        executor._seed_adoption_watermarks = AsyncMock(return_value=False)
    executor._finalize_accepted_submit = AsyncMock()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, submit_ambiguous=True)
    snapshot = _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)

    for _ in range(1 + earlier_round):
        assert await executor._adopt_found_order(order, pending, snapshot) is False

    executor._finalize_accepted_submit.assert_not_awaited()
    executor.exchange_client._log_order_to_db.assert_not_awaited()
    assert pending.submit_ambiguous is True
    assert pending.adoption_refused is False
    assert (pending.db_order_id, pending.published_total_record) == (None, None)


async def test_adoption_proceeds_when_the_first_row_cannot_be_written() -> None:
    """An order that has no row has no booked fills either.

    Given: A lookup that finds no row, and a failing write of the first one.
    When: _adopt_found_order runs.
    Then: The order is adopted without a row.
    """
    executor = _make_sweep_executor()
    executor._adopt_found_order = type(executor)._adopt_found_order.__get__(
        executor, type(executor)
    )
    executor.exchange_client._log_order_to_db = AsyncMock(side_effect=RuntimeError("db down"))
    executor._finalize_accepted_submit = AsyncMock()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD")
    pending = PendingOrderState(request=order, submit_ambiguous=True)

    assert (
        await executor._adopt_found_order(
            order, pending, _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)
        )
        is True
    )
    executor._finalize_accepted_submit.assert_awaited_once()
    assert pending.db_order_id is None


async def test_refused_ghost_alerts_once_from_the_second_cycle() -> None:
    """Report an open order that contradicts our row, but not a listing that lags.

    Given: An open venue order whose row names another venue order, and a first
        send of the alert that fails.
    When: The ghost sweep runs four times.
    Then: The first cycle is silent, the second and third send, the fourth is silent.
    """
    executor = _make_sweep_executor()
    executor.repository.get_active_create_command_by_client_order_id = AsyncMock(
        return_value=_make_cmd_row()
    )
    executor.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(5, "ord-pub-1", "ex-other", 0.0, "open", None)
    )
    executor._publish_order_status = AsyncMock(side_effect=[False, True])
    sent = []

    for _ in range(4):
        await executor._adopt_ghost_orders([_make_order_snapshot()], set(), set())
        sent.append(executor._publish_order_status.await_count)

    assert sent == [0, 1, 2, 2]
    assert executor._publish_order_status.await_args.kwargs == {
        "reason": ORDER_STATUS_REASON_ROW_CONFLICT
    }
    assert executor.pending_orders == {}


async def test_refused_ghosts_are_forgotten_beyond_the_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The memory of refused orders stays small.

    Given: Room for one refused order.
    When: Two orders are refused.
    Then: Only the newer one is remembered.
    """
    monkeypatch.setattr(executor_base, "_GHOST_FOREIGN_WARNED_MAX", 1)
    executor = _make_sweep_executor()
    for cid in ("cid-1", "cid-2"):
        await executor._report_refused_ghost(make_order(client_order_id=cid))
    assert list(executor._refused_ghosts) == ["cid-2"]


async def test_dispatched_contradicting_row_refusal_reports_unknown_once() -> None:
    """Alert the owner once when a dispatched snapshot's DB row contradicts Kraken.

    Given: An unresolved dispatched command whose existing orders row holds a different
        usable venue order ID than Kraken's open snapshot.
    When: _adopt_dispatched_snapshot runs twice on consecutive reconciliation cycles.
    Then: The order is never added to pending_orders or adopted, and UNKNOWN is
        published once and not repeated on the second round.
    """
    executor = _make_sweep_executor()
    executor.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(5, "ord-pub-1", "ex-other", 0.0, "open", None)
    )
    executor._adopt_found_order = AsyncMock()
    executor._publish_order_status = AsyncMock(return_value=True)
    cmd = _make_cmd_row(created_at=datetime.now(UTC))
    order = make_order(client_order_id=cmd["client_order_id"], instrument=cmd["instrument"])
    snapshot = _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)

    await executor._adopt_dispatched_snapshot(cmd, order, snapshot, order.client_order_id, "kraken")
    await executor._adopt_dispatched_snapshot(cmd, order, snapshot, order.client_order_id, "kraken")

    assert order.client_order_id not in executor.pending_orders
    executor._adopt_found_order.assert_not_awaited()
    executor._publish_order_status.assert_awaited_once_with(
        order, OrderEventEnum.UNKNOWN, reason=ORDER_STATUS_REASON_ROW_CONFLICT
    )


async def test_refused_ghost_and_dispatched_conflict_alert_after_generic_unknown() -> None:
    """Emit ROW_CONFLICT once even after a generic dispatched UNKNOWN for the same cid.

    Given: Two orders that already published a generic dispatched ``UNKNOWN``
        (present in ``_dispatched_unknown_published``), where the first is
        refused repeatedly by ``_adopt_ghost_orders`` and the second hits
        ``pending.adoption_refused`` in ``_adopt_dispatched_snapshot``.
    When: Reconciliation processes each order across consecutive cycles.
    Then: Neither path is suppressed by ``_dispatched_unknown_published``; each
        publishes ``ORDER_STATUS_REASON_ROW_CONFLICT`` exactly once.
    """
    ghost_exec = _make_sweep_executor()
    ghost_cmd = _make_cmd_row()
    ghost_cid = ghost_cmd["client_order_id"]
    ghost_exec._dispatched_unknown_published.add(ghost_cid)
    ghost_exec.repository.get_active_create_command_by_client_order_id = AsyncMock(
        return_value=ghost_cmd
    )
    ghost_exec.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(5, "ord-pub-g", "ex-other", 0.0, "open", None)
    )
    ghost_exec._publish_order_status = AsyncMock(return_value=True)
    snap = _make_order_snapshot()

    counts = []
    for _ in range(3):
        await ghost_exec._adopt_ghost_orders([snap], set(), set())
        counts.append(ghost_exec._publish_order_status.await_count)
    assert counts == [0, 1, 1]
    assert ghost_exec._publish_order_status.await_args.kwargs == {
        "reason": ORDER_STATUS_REASON_ROW_CONFLICT
    }

    disp_exec = _make_sweep_executor()
    cmd = _make_cmd_row(created_at=datetime.now(UTC))
    order = make_order(client_order_id=cmd["client_order_id"], instrument=cmd["instrument"])
    disp_exec._dispatched_unknown_published.add(order.client_order_id)
    disp_exec.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(6, "ord-pub-d", "ex-other", 0.0, "open", None)
    )
    disp_exec._adopt_found_order = AsyncMock()
    disp_exec._publish_order_status = AsyncMock(return_value=True)
    disp_snap = _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)

    await disp_exec._adopt_dispatched_snapshot(
        cmd, order, disp_snap, order.client_order_id, "kraken"
    )
    await disp_exec._adopt_dispatched_snapshot(
        cmd, order, disp_snap, order.client_order_id, "kraken"
    )
    assert disp_exec._refused_ghosts[order.client_order_id] is True
    disp_exec._publish_order_status.assert_awaited_once_with(
        order, OrderEventEnum.UNKNOWN, reason=ORDER_STATUS_REASON_ROW_CONFLICT
    )


async def test_second_lookup_leaves_an_order_alone_that_the_first_one_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never accept an order after another lookup has rejected and forgotten it.

    Given: The lookup after a lost answer is running, and the venue doesn't list the order yet.
    When: The reconciliation starts its own lookup, and the first one rejects the order.
    Then: The reconciliation passes over the order while it is looked up, and a second
        lookup that waited asks nothing and accepts nothing.
    """
    executor = _make_sweep_executor()
    monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0))
    asked, answer = asyncio.Event(), asyncio.Event()

    async def look(client_order_id: str, symbol: str) -> None:
        """Hold the first answer back until the second lookup has started."""
        asked.set()
        await answer.wait()

    lookup = AsyncMock(side_effect=look)
    executor.exchange_client.find_order_by_client_id = lookup
    pending = PendingOrderState(request=make_order(), submit_ambiguous=True)
    executor.pending_orders[pending.request.client_order_id] = pending
    executor._refuse_inconsistent_command_material = AsyncMock(return_value=False)
    executor._publish_order_status = AsyncMock(return_value=True)
    async with asyncio.TaskGroup() as tasks:
        first = tasks.create_task(executor._verify_ambiguous_submit(pending.request, pending, None))
        await asked.wait()
        await executor._resolve_ambiguous_reconciliation_batch("kraken")
        second = tasks.create_task(
            executor._verify_ambiguous_submit(pending.request, pending, None)
        )
        await asyncio.sleep(0)
        answer.set()
    assert first.result() is True and second.result() is True
    assert lookup.await_count == 2
    assert settled_statuses(executor) == [OrderEventEnum.REJECTED]
    executor._adopt_found_order.assert_not_awaited()
    assert not executor.pending_orders


async def test_early_fill_is_booked_before_a_cancel_that_arrives_during_the_acceptance() -> None:
    """Keep the trade ID and the fee of a fill that came before the submit was answered.

    Given: A buffered early fill, and a cancel report that arrives while the acceptance
        of the order is being stored.
    When: The order is accepted.
    Then: The fill is booked first, with its own trade ID, and the cancel comes after it.
    """
    executor = MergedDummyExecutor()
    order = make_order(client_order_id="cid-1")
    executor.pending_orders["cid-1"] = PendingOrderState(request=order, exchange_order_id="ex-1")
    fill = _orphan_trade("ex-1", "t-1", cum_qty=0.4, last_qty=0.4, price=1.0)
    cancel = replace(
        fill,
        exec_type="canceled",
        exec_id=None,
        last_qty=None,
        order_status=ExchangeOrderStatusEnum.CANCELED,
    )
    executor.orphaned_executions["ex-1"] = [(fill, time.monotonic())]
    booked: list[ExecutionUpdate] = []
    reports: list[asyncio.Task[None]] = []

    async def book(execution: ExecutionUpdate, *_: object) -> None:
        """Remember the order in which the reports are applied."""
        booked.append(execution)

    async def store(_: object) -> None:
        """Let the cancel report arrive before the acceptance is stored."""
        if not reports:
            reports.append(asyncio.create_task(executor._process_execution(cancel)))
            await asyncio.sleep(0.01)

    with (
        patch.object(executor, "_record_venue_event", store),
        patch.object(executor, "_publish_order_status", AsyncMock(return_value=True)),
        patch.object(executor, "_apply_correlated_execution", book),
    ):
        await executor._finalize_accepted_submit(order, "ex-1")
        await asyncio.gather(*reports)
    assert booked == [fill, cancel]
    assert not executor.orphaned_executions


async def test_dispatched_unreadable_row_defers_without_alert() -> None:
    """Defer a dispatched snapshot silently when its orders row cannot be read.

    Given: An unresolved dispatched command whose orders-row lookup fails transiently.
    When: _adopt_dispatched_snapshot runs for the open venue snapshot.
    Then: The order is not added to pending_orders, _adopt_found_order is skipped, and
        no UNKNOWN row-conflict alert is published.
    """
    executor = _make_sweep_executor()
    executor.repository.get_order_identity_for_client_order_id = AsyncMock(
        side_effect=RuntimeError("db read failed")
    )
    executor._adopt_found_order = AsyncMock()
    executor._publish_order_status = AsyncMock(return_value=True)
    cmd = _make_cmd_row(created_at=datetime.now(UTC))
    order = make_order(client_order_id=cmd["client_order_id"], instrument=cmd["instrument"])
    snapshot = _make_order_snapshot(status=ExchangeOrderStatusEnum.OPEN)

    await executor._adopt_dispatched_snapshot(cmd, order, snapshot, order.client_order_id, "kraken")

    assert order.client_order_id not in executor.pending_orders
    executor._adopt_found_order.assert_not_awaited()
    executor._publish_order_status.assert_not_awaited()
