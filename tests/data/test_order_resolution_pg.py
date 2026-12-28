"""Opt-in PostgreSQL witnesses for fill admission, booking and lock order.

Skips unless ``PNL_TEST_POSTGRES_URL`` names a PostgreSQL server; each run
creates and drops its own database.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from datetime import timedelta
from typing import Final
from uuid import uuid4

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data import repository as repository_module
from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.order_locks import begin_order_transaction
from snapper.data.order_locks import lock_orders
from snapper.data.order_locks import lock_wallet_fence
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import CredentialNotFoundError
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine import test_order_resolution_live_fill_alias as alias_fixtures
from tests.application.engine import test_order_resolution_trader as trader_fixtures
from tests.data.test_order_resolution_rotation import _credential
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key

_PARK_SECONDS: Final = 0.5
_WAIT_SECONDS: Final = 10.0


def _pg_url() -> str:
    """Return the asyncpg URL from ``PNL_TEST_POSTGRES_URL`` or skip."""
    raw = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
    if not raw:
        pytest.skip("PNL_TEST_POSTGRES_URL is not set; skipping the PostgreSQL witness")
    parsed = make_url(raw)
    assert parsed.get_backend_name() == "postgresql"
    return parsed.set(drivername="postgresql+asyncpg").render_as_string(hide_password=False)


@pytest.fixture
async def pg_repository() -> AsyncIterator[SQLAlchemyRepository]:
    """Provision a disposable PostgreSQL database with the schema."""
    base = _pg_url()
    name = f"order_resolution_{uuid4().hex}"
    maintenance = SQLAlchemyRepository(base)
    created = False
    repository: SQLAlchemyRepository | None = None
    try:
        async with maintenance.engine.connect() as conn:
            admin = await conn.execution_options(isolation_level="AUTOCOMMIT")
            await admin.exec_driver_sql(f'CREATE DATABASE "{name}"')
            created = True
        repository = SQLAlchemyRepository(
            make_url(base).set(database=name).render_as_string(hide_password=False)
        )
        await repository.create_all()
        yield repository
    finally:
        if repository is not None:
            await repository.engine.dispose()
        if created:
            async with maintenance.engine.connect() as conn:
                admin = await conn.execution_options(isolation_level="AUTOCOMMIT")
                await admin.exec_driver_sql(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await maintenance.engine.dispose()


async def test_pg_unique_key_rejects_duplicate_booking_in_checkpoint_transaction(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """PostgreSQL refuses a second booking and rolls its checkpoint back.

    Given: one fill booked with a checkpoint on PostgreSQL,
    When: a second checkpoint books the same execution,
    Then: IntegrityError is raised and only the first checkpoint and fill exist.
    """
    await pg_repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "T1", 1.0)]
    )
    with pytest.raises(IntegrityError):
        await pg_repository.upsert_checkpoint(
            checkpoint_row(2, position=2.0), booked_fills=[booked_row("cid-1", "T1", 1.0)]
        )
    async with pg_repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 1
        positions = (await session.scalars(select(TradeProjectionCheckpoint.position_qty))).all()
        assert positions == [0.0]


def _pg_alias_observation(shard_key: str, sequence: int) -> VenueEventInsertRow:
    """Produce observations for two distinct orders sharing one native trade ID."""
    return {
        "event_type": "fill_observed",
        "shard_key": shard_key,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "client_order_id": f"cid-{sequence}",
        "exchange_order_id": f"order-{sequence}",
        "exec_id": f"E{sequence}",
        "trade_id": "T1",
        "side": "buy",
        "status": "filled",
        "fill_size": 1.0,
        "cum_fill_size": 1.0,
        "fill_price": 100.0,
        "fee": 0.0,
        "fee_asset": "USD",
        "venue_timestamp": NOW,
        "timestamp": NOW,
        "received_at": NOW,
        "session_id": SESSION,
        "sequence_id": sequence,
    }


def _pg_alias_publication(sequence: int) -> ExecutionData:
    """Publish the first order by execution ID and the second by its trade alias."""
    return trader_fixtures.fill("E1" if sequence == 1 else "T1").model_copy(
        update={
            "client_order_id": f"cid-{sequence}",
            "exchange_order_id": f"order-{sequence}",
            "public_id": str(uuid4()),
            "sequence_id": sequence,
        }
    )


@pytest.mark.parametrize("both_committed", [True, False], ids=["both-visible", "staggered"])
async def test_pg_concurrent_cross_order_alias_claims_cannot_both_book(
    pg_repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, both_committed: bool
) -> None:
    """Exercise durable alias admission with separate workers and transactions.

    Given: Two fresh coordinators and observations linking different orders to one trade ID.
    When: Both observations commit before publication, or the second write stays uncommitted
        until the first fill is booked and checkpointed.
    Then: Both workers hold in the first case, and only the first order books in the second.
    """
    first, first_engine = alias_fixtures._wire_live_handler(monkeypatch, pg_repository)
    second, second_engine = alias_fixtures._wire_live_handler(monkeypatch, pg_repository)
    shard_key = first_engine._shard_key
    assert second_engine._shard_key == shard_key
    first_committed = asyncio.Event()
    first_processed = asyncio.Event()
    second_flushed = asyncio.Event()
    second_committed = asyncio.Event()

    async def publish_first() -> None:
        """Commit its observation and process only when the chosen write is visible."""
        async with pg_repository.session() as session, session.begin():
            await pg_repository.insert_venue_event_in_transaction(
                session, _pg_alias_observation(shard_key, 1)
            )
        first_committed.set()
        if both_committed:
            await second_committed.wait()
            with pytest.raises(ValueError, match="live fill aliases conflict"):
                await first._handle_execution_fill(alias_fixtures._TOPIC, _pg_alias_publication(1))
        else:
            await second_flushed.wait()
            await first._handle_execution_fill(alias_fixtures._TOPIC, _pg_alias_publication(1))
        first_processed.set()

    async def publish_second() -> None:
        """Publish the conflicting trade alias only after its observation commits."""
        await first_committed.wait()
        async with pg_repository.session() as session, session.begin():
            await pg_repository.insert_venue_event_in_transaction(
                session, _pg_alias_observation(shard_key, 2)
            )
            second_flushed.set()
            if not both_committed:
                await first_processed.wait()
        second_committed.set()
        with pytest.raises(ValueError, match="live fill aliases conflict"):
            await second._handle_execution_fill(alias_fixtures._TOPIC, _pg_alias_publication(2))

    async with asyncio.timeout(_WAIT_SECONDS), asyncio.TaskGroup() as tasks:
        tasks.create_task(publish_first())
        tasks.create_task(publish_second())

    first_quantity = 0.0 if both_committed else 1.0
    assert first._recovery_certification_failed is both_committed
    assert second._recovery_certification_failed
    assert first_engine.position_qty == first.trade_service.get_position(shard_key).position_qty
    assert first_engine.position_qty == first_quantity
    assert second_engine.position_qty == second.trade_service.get_position(shard_key).position_qty
    assert second_engine.position_qty == 0.0
    assert first._unbooked_fills == second._unbooked_fills == {}
    async with pg_repository.session() as session:
        bookings = await session.execute(
            select(OrderBookedFill.client_order_id, OrderBookedFill.exec_key)
        )
        assert bookings.all() == ([] if both_committed else [("cid-1", "E1")])
        positions = await session.scalars(select(TradeProjectionCheckpoint.position_qty))
        assert positions.all() == ([] if both_committed else [1.0])


async def test_pg_proof_releases_under_advisory_lock(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """Proof runs under the PostgreSQL advisory lock and releases a booked order.

    Given: a guarded order fully filled at the venue and fully booked,
    When: proof runs on PostgreSQL,
    Then: the guard is released.
    """
    store = OrderResolutionStore(pg_repository)
    await store.open_guard(guard_row())
    await add_event(
        pg_repository,
        "fill_observed",
        status="filled",
        trade_id="T1",
        fill_size=1.0,
        cum_fill_size=1.0,
    )
    await pg_repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "T1", 1.0)]
    )
    proof = await store.prove_and_release(GuardKey(WALLET, "kraken", "cid-1"), NOW)
    assert proof.outcome == "released"


def _terminal_row(wallet: str) -> VenueEventInsertRow:
    """Build the canceled order_terminal of the guarded order, with a cumulative."""
    return VenueEventInsertRow(
        event_type="order_terminal",
        shard_key="kraken.BTC-USD.live",
        exchange="kraken",
        instrument="BTC-USD",
        mode="live",
        received_at=NOW,
        session_id=str(uuid4()),
        sequence_id=1,
        timestamp=NOW,
        client_order_id="cid-1",
        exchange_order_id="O-1",
        status="canceled",
        cum_fill_size=0.0,
        wallet_public_id=wallet,
        liquidity_role="unknown",
    )


async def _waits_while_held(
    repository: SQLAlchemyRepository, *, fence: bool, cids: list[str], writer: Awaitable[object]
) -> object:
    """Hold the documented locks in one transaction and show the writer waits on them.

    Returns:
        The writer's result once the holder committed.
    """
    async with repository.session() as holder:
        await begin_order_transaction(holder, "postgresql", WALLET, cids, fence=fence)
        task = asyncio.ensure_future(writer)
        await asyncio.sleep(_PARK_SECONDS)
        assert not task.done()
        await holder.commit()
    return await asyncio.wait_for(task, timeout=_WAIT_SECONDS)


async def test_pg_terminal_write_waits_for_the_order_lock(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """The order_terminal record-once insert takes the same order lock as proof.

    Given: a transaction holding the order lock of a guarded order, as proof does,
    When: the executor records the order's terminal with the wallet in another spelling,
    Then: the insert waits until the holder commits, then records the row.
    """
    writer = pg_repository.insert_order_terminal_once(_terminal_row(WALLET.upper()))

    assert await _waits_while_held(pg_repository, fence=False, cids=["cid-1"], writer=writer)


async def test_pg_proof_waits_for_a_terminal_write(pg_repository: SQLAlchemyRepository) -> None:
    """Proof waits for the order lock a terminal writer or reset holds, then reads its result.

    Given: an open guard and a transaction holding the order's lock,
    When: proof runs,
    Then: it waits until the holder commits.
    """
    store = OrderResolutionStore(pg_repository)
    await store.open_guard(guard_row())
    writer = store.prove_and_release(GuardKey(WALLET, "kraken", "cid-1"), NOW)

    proof = await _waits_while_held(pg_repository, fence=False, cids=["cid-1"], writer=writer)

    assert isinstance(proof, ResolutionProof)


async def test_pg_late_fill_reopen_waits_for_the_wallet_fence(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """The late-fill reopen takes the wallet fence a live CREATE admission holds.

    Given: a released guard and a transaction holding only the wallet's
        execution fence, as an admission does,
    When: a late fill reopens the guard,
    Then: the reopen waits until the admission commits, then opens generation 1.
    """
    store = OrderResolutionStore(pg_repository)
    await store.open_guard(guard_row())
    async with pg_repository.session() as session:
        await release_by_owner(session, await list_open_guards(session), ("op", "test"), NOW)
        await session.commit()
    writer = store.reopen_after_late_fill(GuardKey(WALLET, "kraken", "cid-1"), NOW)

    reopened = await _waits_while_held(pg_repository, fence=True, cids=[], writer=writer)

    assert reopened == GuardKey(WALLET, "kraken", "cid-1", 1)


def _late_fill_row() -> VenueEventInsertRow:
    """Build new execution evidence for the same live order as the zero terminal."""
    later = NOW + timedelta(seconds=1)
    return {
        **_terminal_row(WALLET),
        "event_type": "fill_observed",
        "status": "partial",
        "side": "buy",
        "exec_id": "late-1",
        "fill_size": 0.25,
        "cum_fill_size": 0.25,
        "fill_price": 100.0,
        "received_at": later,
        "timestamp": later,
    }


async def _wait_for_writers(holder: AsyncSession, expected: int) -> None:
    """Observe the competing writers queued on the holder's advisory lock.

    The holder takes just one lock. Wait for PostgreSQL to confirm each arrival
    before starting the next writer, so scheduling cannot reverse the two writes.
    """
    query = text(
        "SELECT count(*) FROM pg_locks AS held JOIN pg_locks AS waiting "
        "USING (locktype, database, classid, objid, objsubid) "
        "WHERE held.pid = pg_backend_pid() AND held.locktype = 'advisory' "
        "AND held.granted AND NOT waiting.granted"
    )
    while await holder.scalar(query) != expected:
        await asyncio.sleep(0.01)


async def _assert_atomic_reopen(
    repository: SQLAlchemyRepository, event_id: int, release_kind: str
) -> None:
    """Check that the original release survives and one transaction wrote both new rows."""
    store = OrderResolutionStore(repository)
    assert [guard.key for guard in await store.list_open()] == [key(generation=1)]
    async with repository.session() as session:
        releases = await session.execute(
            select(OrderResolutionFact.generation, OrderResolutionFact.kind).where(
                OrderResolutionFact.fact == "released"
            )
        )
        assert releases.all() == [(0, release_kind)]
        assert await session.scalar(
            text(
                "SELECT (SELECT xmin FROM venue_events WHERE id = :event_id "
                "AND event_type = 'fill_observed' AND exec_id = 'late-1') "
                "= (SELECT xmin FROM order_resolution_guards WHERE generation = 1)"
            ),
            {"event_id": event_id},
        )


async def test_pg_fill_before_proof_prevents_stale_release(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """A proof queued behind a fill must read the new evidence after its lock wait.

    Given: an open guard and a canceled terminal reporting zero executed,
    When: a new unbooked fill and then proof queue behind the same order lock,
    Then: proof sees the fill and generation zero remains open without a release.
    """
    store = OrderResolutionStore(pg_repository)
    await store.open_guard(guard_row())
    assert await pg_repository.insert_order_terminal_once(_terminal_row(WALLET))
    async with asyncio.timeout(_WAIT_SECONDS), pg_repository.session() as holder:
        await begin_order_transaction(holder, "postgresql", WALLET, ["cid-1"])
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(pg_repository.insert_venue_event(_late_fill_row()))
            await _wait_for_writers(holder, 1)
            proof = tasks.create_task(store.prove_and_release(key(), NOW + timedelta(seconds=2)))
            await _wait_for_writers(holder, 2)
            await holder.commit()
    assert not proof.result().released
    assert proof.result().venue_cum == 0.25
    assert [guard.key for guard in await store.list_open()] == [key()]


async def test_pg_fill_after_proof_reopens_in_same_transaction(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """Proof may commit first, but the waiting fill must reopen the released guard.

    Given: the same open guard and zero terminal,
    When: proof queues first and the live fill writer queues second,
    Then: proof releases generation zero and the fill commits with generation one.
    """
    store = OrderResolutionStore(pg_repository)
    await store.open_guard(guard_row())
    assert await pg_repository.insert_order_terminal_once(_terminal_row(WALLET))
    async with asyncio.timeout(_WAIT_SECONDS), pg_repository.session() as holder:
        await begin_order_transaction(holder, "postgresql", WALLET, ["cid-1"])
        async with asyncio.TaskGroup() as tasks:
            proof = tasks.create_task(store.prove_and_release(key(), NOW))
            await _wait_for_writers(holder, 1)
            fill = tasks.create_task(pg_repository.insert_venue_event(_late_fill_row()))
            await _wait_for_writers(holder, 2)
            await holder.commit()
    assert proof.result().outcome == "released"
    await _assert_atomic_reopen(pg_repository, fill.result(), "proof")


async def test_pg_fill_after_owner_reset_reopens_in_same_transaction(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """A fill waiting on the wallet fence must respect a committed owner reset.

    Given: an open guard and an owner holding just the wallet fence,
    When: the live fill waits and the owner locks the order and releases the guard,
    Then: the owner audit survives and the fill commits with generation one.
    """
    await OrderResolutionStore(pg_repository).open_guard(guard_row())
    async with asyncio.timeout(_WAIT_SECONDS), pg_repository.session() as owner:
        await begin_order_transaction(owner, "postgresql", WALLET, [], fence=True)
        async with asyncio.TaskGroup() as tasks:
            fill = tasks.create_task(pg_repository.insert_venue_event(_late_fill_row()))
            await _wait_for_writers(owner, 1)
            await lock_orders(owner, "postgresql", WALLET, ["cid-1"])
            await release_by_owner(owner, await list_open_guards(owner), ("op", "reviewed"), NOW)
            await owner.commit()
    await _assert_atomic_reopen(pg_repository, fill.result(), "owner_reset")


@pytest.mark.parametrize("exchange", ["kraken", "kraken_futures"])
async def test_pg_rotation_rechecks_the_current_revision_after_waiting_for_the_wallet(
    pg_repository: SQLAlchemyRepository, exchange: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A competing credential rotation can commit between wallet lookup and fencing.

    Given: One request has resolved the wallet but has yet to take its execution fence.
    When: A second connection rotates the same credential before the first can proceed.
    Then: The first request observes the closed revision without deadlock or duplicate insert.
    """
    original = await _credential(pg_repository, WALLET, 1, exchange=exchange)
    earlier = original["timestamp"] + timedelta(seconds=1)
    later = earlier + timedelta(seconds=1)
    parked = asyncio.Event()
    resume = asyncio.Event()

    async def park_first(session: AsyncSession, dialect: str, wallet_public_id: str) -> None:
        """Pause the first request before acquiring the real wallet fence."""
        assert wallet_public_id == WALLET
        if not parked.is_set():
            parked.set()
            await resume.wait()
        await lock_wallet_fence(session, dialect, wallet_public_id)

    async def rotate_first() -> None:
        """Request the old revision at an instant when it was still active."""
        with pytest.raises(CredentialNotFoundError):
            await pg_repository.rotate_wallet_credential(
                original["public_id"], "stale", None, SESSION, 2, earlier
            )

    monkeypatch.setattr(repository_module, "lock_wallet_fence", park_first)
    async with asyncio.timeout(_WAIT_SECONDS), asyncio.TaskGroup() as tasks:
        tasks.create_task(rotate_first())
        await parked.wait()
        winner = await pg_repository.rotate_wallet_credential(
            original["public_id"], "winner", None, SESSION, 3, later
        )
        resume.set()
    current = await pg_repository.get_active_credential(exchange, WALLET, winner["timestamp"])
    assert current is not None and current["public_id"] == winner["public_id"]


async def test_pg_order_locks_follow_one_order_without_deadlock(
    pg_repository: SQLAlchemyRepository,
) -> None:
    """Two writers locking overlapping orders in the documented order never deadlock.

    Given: one transaction holding the fence and the locks of cid-a and cid-b,
    When: a second transaction asks for cid-b and cid-a in the opposite order,
    Then: it waits, takes both in ascending order once the first commits, and finishes.
    """

    async def second() -> bool:
        """Lock both orders in the documented order and commit."""
        async with pg_repository.session() as session:
            await begin_order_transaction(
                session, "postgresql", WALLET, ["cid-b", "cid-a"], fence=True
            )
            await session.commit()
        return True

    assert await _waits_while_held(
        pg_repository, fence=True, cids=["cid-a", "cid-b"], writer=second()
    )
