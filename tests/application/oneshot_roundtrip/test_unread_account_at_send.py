"""An exit whose account can't be read right before the send is checked again."""

from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import timedelta

import ccxt.async_support as ccxt
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_wallet_reconciliation
from snapper.core.live_wallet_risk import WalletSpotTotals
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors import kraken as executor_kraken
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.test_engine import _commands
from tests.application.oneshot_roundtrip.test_executor_roundtrip import _RoundTrip
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import _bought
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import closing_fact
from tests.application.trade.test_live_wallet_admission import _Clock


async def _sell_command(repo: SQLAlchemyRepository) -> tuple[TradeCommand, list[VenueEvent]]:
    """Return the only sell command and everything that was recorded about it."""
    async with repo.session() as session:
        [command] = await session.scalars(
            select(TradeCommand).where(
                TradeCommand.side == "sell", TradeCommand.known_to == KNOWN_TO_MAX
            )
        )
        events = await session.scalars(
            select(VenueEvent).where(VenueEvent.client_order_id == command.client_order_id)
        )
        return command, list(events)


async def _run_held_check(run: _RoundTrip) -> None:
    """Let the executor make the one check that it has put off."""
    [held] = run.executor._live_halt_retry_tasks
    await held


def _fail_once(
    read: Callable[[], Awaitable[WalletSpotTotals]],
) -> Callable[[], Awaitable[WalletSpotTotals]]:
    """Make the first account read fail and let the later ones through."""
    failures = iter([ccxt.NetworkError("no answer")])

    async def unreliable() -> WalletSpotTotals:
        """Answer every read except the first."""
        for failure in failures:
            raise failure
        return await read()

    return unreliable


async def test_exit_is_sent_once_after_a_failed_account_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sell with the same command when only one account read failed.

    Given: A proven long, and Kraken doesn't answer one account read of the send claim.
    When: The executor checks the exit again.
    Then: The exit goes out once and closes the round trip. Nothing refused it.
    """
    run, strategy = await _bought(repo, monkeypatch)
    monkeypatch.setattr(
        run.venue.client, "read_wallet_spot_totals", _fail_once(run.venue.spot_totals)
    )
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 1

    await _run_held_check(run)
    assert len(run.venue.orders) == 2
    await run.venue.fill(1, "0.00006", "0.00006")
    await run.reconciler._reconcile_cycle()
    await run.observe_venue()
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.outcome == "success"
    assert await _commands(repo) == 2
    _, events = await _sell_command(repo)
    assert {event.event_type for event in events} == {"order_accepted", "fill_observed"}


async def test_exit_that_got_too_old_during_the_read_is_not_sent(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hand an exit back whose dispatch TTL ended while its account was read.

    Given: A proven long. The first account read of the send claim fails, and the second
        one ends after the dispatch TTL of the exit.
    When: The executor checks the exit again until it gives up.
    Then: Nothing goes to Kraken, the exit ends as never sent, and the round trip is
        ready for a new one.
    """
    run, strategy = await _bought(repo, monkeypatch)
    monkeypatch.setattr(run.executor.settings, "trade_command_dispatch_ttl_s", 30.0)
    monkeypatch.setattr(_Clock, "offset", timedelta(0))
    for module in (live_wallet_reconciliation, executor_base, executor_kraken):
        monkeypatch.setattr(module, "datetime", _Clock)
    read = _fail_once(run.venue.spot_totals)

    async def slow_read() -> WalletSpotTotals:
        """Fail once, and answer the next time after more than the dispatch TTL."""
        totals = await read()
        _Clock.offset += timedelta(seconds=31)
        return totals

    monkeypatch.setattr(run.venue.client, "read_wallet_spot_totals", slow_read)
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    await _run_held_check(run)
    await _run_held_check(run)

    assert not run.executor._live_halt_retry_tasks
    assert len(run.venue.orders) == 1
    command, events = await _sell_command(repo)
    assert [event.event_type for event in events] == ["order_rejected"]
    closed = await closing_fact(repo, command.client_order_id)
    assert closed is not None and closed.detail == {"basis": "never_sent"}
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    released = await journal(repo)
    assert released is not None and released.phase == "buy_filled"


async def test_exit_whose_claim_may_be_stored_is_not_sent_again(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hold an exit for good when the answer to its send claim is lost.

    Given: A proven long, and a database that stores the send claim of the exit and
        then drops the connection.
    When: The executor checks the exit again.
    Then: It finds the claim and stops. Nothing goes to Kraken and nothing is recorded,
        because the claim leaves the outcome to reconciliation.
    """
    run, strategy = await _bought(repo, monkeypatch)
    await strategy._poll_once()
    command, _ = await _sell_command(repo)
    writer = repo.live_wallet_writer

    @asynccontextmanager
    async def dropping_writer(wallet_id: str) -> AsyncIterator[AsyncSession]:
        """Drop the connection right after the commit that stores the send claim."""
        async with writer(wallet_id) as session:
            commit = session.commit

            async def commit_without_answer() -> None:
                """Commit, and report a failure when the claim is in."""
                await commit()
                if await LiveWalletStore(session, WALLET).has_send_claim(command.client_order_id):
                    raise ConnectionError("connection lost")

            monkeypatch.setattr(session, "commit", commit_without_answer)
            yield session

    monkeypatch.setattr(repo, "live_wallet_writer", dropping_writer)
    await run.outbox._dispatch_batch()
    await _run_held_check(run)

    assert not run.executor._live_halt_retry_tasks
    assert command.client_order_id not in run.executor.pending_orders
    assert len(run.venue.orders) == 1
    held, events = await _sell_command(repo)
    assert (held.status, events) == ("dispatched", [])
