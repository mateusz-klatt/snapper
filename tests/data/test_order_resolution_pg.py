"""Opt-in PostgreSQL witness of the booked-fill unique key and the guard lock.

Skips unless ``PNL_TEST_POSTGRES_URL`` names a PostgreSQL server; each run
creates and drops its own database.
"""

import os
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from snapper.data.models import OrderBookedFill
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import guard_row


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
        pg_repository, "fill_observed", status="filled", fill_size=1.0, cum_fill_size=1.0
    )
    await pg_repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "T1", 1.0)]
    )
    proof = await store.prove_and_release(GuardKey(WALLET, "kraken", "cid-1"), NOW)
    assert proof.outcome == "released"
