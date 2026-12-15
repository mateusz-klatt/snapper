"""One-shot commands commit their order-resolution guard in the journal transaction."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import func
from sqlalchemy import select

from snapper.application.engine.service import TradingEngineService
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.data.models import OrderResolutionGuard as GuardRow
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.engine.live_strategy_fixtures import live_order_policy
from tests.application.engine.live_strategy_fixtures import wire_live_order_backend
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import command_identity
from tests.application.oneshot_roundtrip.support import request


async def _counts(repository: SQLAlchemyRepository) -> tuple[int, int]:
    """Count trade commands and guard rows."""
    async with repository.session() as session:
        commands = await session.scalar(select(func.count()).select_from(TradeCommand))
        guards = await session.scalar(select(func.count()).select_from(GuardRow))
    return int(commands or 0), int(guards or 0)


async def test_buy_command_commits_with_its_guard(repo: SQLAlchemyRepository) -> None:
    """The admitted one-shot buy and its guard row commit together.

    Given: a claimed one-shot live buy,
    When: the journal commits the command,
    Then: one guard row exists for the command's client order id.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.client_order_id is not None
    async with repo.session() as session:
        row = await session.scalar(select(GuardRow))
    assert row is not None
    assert (row.client_order_id, row.wallet_public_id, row.instrument, row.side) == (
        admitted.client_order_id,
        WALLET,
        INSTRUMENT,
        "buy",
    )


async def _seed_guard(repo: SQLAlchemyRepository, cid: str, *, released: bool) -> None:
    """Commit one guard row on the one-shot scope, optionally already released."""
    now = datetime.now(UTC)
    async with repo.session() as session:
        session.add(
            GuardRow(
                wallet_public_id=WALLET,
                exchange=EXCHANGE,
                client_order_id=cid,
                generation=0,
                instrument=INSTRUMENT,
                side="buy",
                quantity=1.0,
                opened_at=now,
            )
        )
        if released:
            await session.flush()
            open_guards = await list_open_guards(session)
            await release_by_owner(session, open_guards, ("operator", "test"), now)
        await session.commit()


async def _polled(repo: SQLAlchemyRepository) -> list[str]:
    """Return what the outbox poller would dispatch now."""
    page = await repo.get_undispatched_commands(as_of=datetime.now(UTC), limit=10)
    return [command["client_order_id"] for command in page]


async def test_failed_guard_write_commits_no_command(repo: SQLAlchemyRepository) -> None:
    """A guard row that cannot be written leaves no command for notify or polling.

    Given: a claimed buy whose guard row collides with a released guard of the
        same client order id,
    When: the journal admits the command,
    Then: the store error is raised, neither a command nor a second guard
        commits, and the outbox poller finds nothing to dispatch.
    """
    identity = command_identity(1)
    await _seed_guard(repo, identity.client_order_id, released=True)
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    guarded = replace(admission(claimed.envelope.public_id), identity_factory=lambda: identity)
    with pytest.raises(RoundtripStoreError):
        await admit_oneshot(repo, guarded)
    assert await _counts(repo) == (0, 1)
    assert await _polled(repo) == []


async def test_unresolved_scope_refuses_oneshot_buy(repo: SQLAlchemyRepository) -> None:
    """A one-shot buy on a scope with an unresolved order is refused in the journal.

    Given: an open guard for another order on the one-shot's wallet and instrument,
    When: the journal admits a one-shot buy,
    Then: the leg is handled as an incident with the order-resolution code and
        no command exists for notify or polling.
    """
    await _seed_guard(repo, "cid-open", released=False)
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.handled is True
    assert admitted.command_public_id is None
    assert await _counts(repo) == (0, 1)
    assert await _polled(repo) == []


async def test_failed_admission_never_notifies_outbox(monkeypatch: pytest.MonkeyPatch) -> None:
    """When the journal transaction fails, the outbox is not woken and nothing is mirrored.

    Given: a live engine with a guard whose one-shot admission store fails,
    When: the one-shot order dispatches,
    Then: no dispatch is returned, the outbox is not notified and no guard is mirrored.
    """
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    engine = TradingEngineService(
        INSTRUMENT, cast(Any, socket), exchange="kraken", wallet_public_id=WALLET
    )
    wire_live_order_backend(engine)
    engine._caps_enforcer = None
    guard = OrderResolutionGuard(MagicMock())
    engine.order_resolution = guard
    monkeypatch.setattr(engine, "_quote_oneshot_notional", AsyncMock(return_value=10.0))
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.admit_oneshot",
        AsyncMock(side_effect=RoundtripStoreError("IntegrityError")),
    )
    monkeypatch.setattr(engine, "refuse_claimed_oneshot_signal", AsyncMock())
    result = await engine._dispatch_oneshot_order(
        "buy", 0.25, 100.0, {"policy": live_order_policy()}
    )
    assert result is None
    assert engine._outbox is not None
    cast(MagicMock, engine._outbox.notify).assert_not_called()
    assert guard.unresolved_orders() == []
