"""A command the trader refuses until a restart says so in its stored error."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.engine.trader import TraderCoordinator
from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.schemas.data import OrderData
from tests.application.engine import test_manual_fill_owner as fixtures

coordinator = fixtures.coordinator

ALL_ORDERS = (
    "the trader could not verify its recorded positions and refuses all orders until a restart"
)
UNASSIGNED_FILL = (
    "a fill on this market could not be assigned, "
    "so the trader refuses its orders until a restart"
)
ONE_MARKET = (
    "the trader could not verify its recorded position on this market "
    "and refuses its orders until a restart"
)
REFUSALS = [("global", ALL_ORDERS), ("fill", UNASSIGNED_FILL), ("shard", ONE_MARKET)]


def _refuse(coord: TraderCoordinator, cmd: TradeCommandRow, scope: str) -> None:
    """Put the trader into one of its three refusals."""
    if scope == "global":
        coord._recovery_certification_failed = True
    elif scope == "fill":
        coord._unowned_fill_scopes.add((cmd["exchange"], cmd["instrument"]))
    else:
        parsed = parse_shard_key(cmd["shard_key"])
        assert parsed is not None
        coord._failed_recovery_shard_prefixes.add(parsed[:4])


def _outbox(coord: TraderCoordinator, cmd: TradeCommandRow) -> tuple[OutboxDispatcher, AsyncMock]:
    """Serve one paper command to a dispatcher wired like the one of the trader."""
    cas = AsyncMock(return_value=True)
    repository = MagicMock(
        get_undispatched_commands=AsyncMock(side_effect=[[cmd], []]),
        require_consistent_trade_command_material=AsyncMock(),
        has_order_submit_evidence=AsyncMock(return_value=False),
        cas_trade_command_status=cas,
    )
    outbox = OutboxDispatcher(
        repository=repository,
        publish_fn=coord._outbox_publish,
        dispatch_ttl_s=30.0,
        expire_fn=coord._on_command_expired,
    )
    outbox.explain_refusals_with(coord._command_refusal)
    return outbox, cas


@pytest.mark.parametrize(("scope", "cause"), REFUSALS)
async def test_a_refused_order_names_the_cause(
    coordinator: tuple[TraderCoordinator, MagicMock], scope: str, cause: str
) -> None:
    """The stored error says why the trader refuses the order.

    Given: A trader that refuses all orders or those of one market.
    When: The outbox tries to send a fresh order there.
    Then: Nothing is published, the order stays queued and its error names the cause.
    """
    coord, publisher = coordinator
    cmd = fixtures._command(exchange="paper")
    cmd["created_at"] = datetime.now(UTC)
    _refuse(coord, cmd, scope)
    outbox, cas = _outbox(coord, cmd)

    await outbox._dispatch_batch()

    publisher.send.assert_not_awaited()
    assert cas.await_args is not None
    stored = cas.await_args.kwargs
    assert stored["new_status"] == TradeCommandStatusEnum.CREATED
    assert stored["last_error"] == f"dispatch failed: {cause}"


@pytest.mark.parametrize(("scope", "cause"), REFUSALS)
async def test_a_refused_order_that_expires_keeps_the_cause(
    coordinator: tuple[TraderCoordinator, MagicMock], scope: str, cause: str
) -> None:
    """The cause survives the expiry, also for an order that was never tried.

    Given: A refused order older than the time limit.
    When: The outbox expires it.
    Then: The stored error and the published status start as before and end with the cause.
    """
    coord, publisher = coordinator
    cmd = fixtures._command(exchange="paper")
    cmd["created_at"] = datetime.now(UTC) - timedelta(seconds=90)
    _refuse(coord, cmd, scope)
    outbox, cas = _outbox(coord, cmd)

    await outbox._dispatch_batch()

    assert cas.await_args is not None
    stored = cas.await_args.kwargs
    assert stored["new_status"] == TradeCommandStatusEnum.EXPIRED
    assert stored["last_error"].startswith("expired by outbox dispatch TTL (age ")
    assert stored["last_error"].endswith(f": {cause}")
    published = publisher.send.await_args.args[1]
    assert isinstance(published, OrderData)
    assert published.reason == f"expired by outbox dispatch TTL: {cause}"


async def test_an_order_that_fails_for_another_reason_gets_no_cause(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """A trader that refuses nothing adds nothing.

    Given: A trader that accepts orders and a message bus that fails.
    When: The outbox tries to send an order.
    Then: The stored error is the plain one.
    """
    coord, publisher = coordinator
    publisher.send.side_effect = OSError("bus down")
    cmd = fixtures._command(exchange="paper")
    cmd["created_at"] = datetime.now(UTC)
    outbox, cas = _outbox(coord, cmd)

    await outbox._dispatch_batch()

    publisher.send.assert_awaited_once()
    assert cas.await_args is not None
    assert cas.await_args.kwargs["last_error"] == "dispatch failed"


async def test_an_order_that_waited_behind_a_refused_one_expires_with_the_cause(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """An order that was never tried still says why nothing was sent.

    Given: A trader that refuses all orders, and an old order behind one that backs off.
    When: The outbox expires the old order without trying to send it.
    Then: Its stored error ends with the cause.
    """
    coord, publisher = coordinator
    cmd = fixtures._command(exchange="paper")
    cmd["created_at"] = datetime.now(UTC) - timedelta(seconds=90)
    _refuse(coord, cmd, "global")
    outbox, cas = _outbox(coord, cmd)

    await outbox._handle_expire_only(cmd)

    assert cas.await_args is not None
    assert cas.await_args.kwargs["new_status"] == TradeCommandStatusEnum.EXPIRED
    assert cas.await_args.kwargs["last_error"].endswith(f": {ALL_ORDERS}")
    assert publisher.send.await_args.args[1].status == "expired"


@pytest.mark.parametrize("scope", ["fill", "shard"])
def test_a_refusal_of_one_market_is_not_named_for_another(
    coordinator: tuple[TraderCoordinator, MagicMock], scope: str
) -> None:
    """Only the refused market gets the cause.

    Given: A trader that refuses the orders of one market.
    When: The cause for an order on another market is asked.
    Then: There is none.
    """
    coord, _publisher = coordinator
    _refuse(coord, fixtures._command(), scope)

    assert coord._command_refusal(fixtures._command(instrument="BTC/EUR")) is None


def test_a_cancel_is_never_said_to_be_refused(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Cancels still work while the trader refuses orders, so they get no such cause.

    Given: A trader that refuses all orders.
    When: The cause for a cancel is asked.
    Then: There is none.
    """
    coord, _publisher = coordinator
    cmd = fixtures._command()
    cmd["command_type"] = "cancel"
    coord._recovery_certification_failed = True

    assert coord._command_refusal(cmd) is None
