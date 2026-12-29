"""Exercise the Kraken receipt cursor pin in a private PostgreSQL schema."""

import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.data.models import Base
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import write_ledger_pass
from tests.application.portfolio.test_kraken_margin_ledger_observer import _PASS
from tests.application.portfolio.test_kraken_margin_ledger_observer import _WALLET
from tests.application.portfolio.test_kraken_margin_ledger_observer import _page
from tests.application.portfolio.test_kraken_margin_ledger_observer import _Reader
from tests.application.portfolio.test_kraken_margin_ledger_observer import _Repo
from tests.application.portfolio.test_kraken_margin_ledger_observer import _request


@pytest.fixture
async def ledger_engine() -> AsyncIterator[AsyncEngine]:
    """Create only the three ledger tables in a fresh schema on the opted-in database."""
    try:
        url = make_url(os.environ.get("PNL_TEST_POSTGRES_URL", "").strip())
    except (ArgumentError, ValueError):
        pytest.skip("Set PNL_TEST_POSTGRES_URL to a scratch PostgreSQL database")
    if url.get_backend_name() != "postgresql":
        pytest.skip("PNL_TEST_POSTGRES_URL requires a PostgreSQL backend")
    schema = f"margin_receipt_{uuid4().hex}"
    engine = create_async_engine(
        url.set(drivername="postgresql+asyncpg"),
        execution_options={"schema_translate_map": {None: schema}},
        connect_args={"server_settings": {"search_path": schema, "lock_timeout": "1s"}},
    )
    tables = [
        Base.metadata.tables[model.__tablename__]
        for model in (VenueLedgerCursor, VenueLedgerEntry, VenueLedgerWindowObservation)
    ]
    try:
        async with engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
            await connection.run_sync(Base.metadata.create_all, tables=tables, checkfirst=False)
        try:
            yield engine
        finally:
            async with engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


async def _pin(session: AsyncSession, receipt: MarginLedgerPass) -> NativeWindowProof:
    """Request the same cursor lock a verdict writer holds through commit."""
    return await load_margin_receipt_proof(
        session, _WALLET, receipt, settle_margin_seconds=Decimal(60), pin=True
    )


async def test_receipt_pin_blocks_publication_until_commit(ledger_engine: AsyncEngine) -> None:
    """Verify that publication and certification serialize on the same cursor row.

    Given: Two successive terminal windows and one committed cursor.
    When: An independent publisher attempts to advance that cursor during certification.
    Then: PostgreSQL blocks the writer until release and only the later proof stays current.
    """
    repo = _Repo("margin_ledger_replay")
    request = _request(repo, _Reader([_page(), _page()]))
    first = await run_kraken_margin_ledger_observation(request)
    second = await run_kraken_margin_ledger_observation(
        replace(request, pass_started_at=_PASS + timedelta(minutes=4))
    )
    assert first is not None and second is not None
    initial, advance = repo.commits
    async with AsyncSession(ledger_engine) as owner, AsyncSession(ledger_engine) as publisher:
        async with publisher.begin():
            await write_ledger_pass(publisher, "postgresql", *initial)
        async with owner.begin():
            assert (await _pin(owner, first)).certified
            owner_pid = await owner.scalar(text("SELECT pg_backend_pid()"))
            async with publisher.begin():
                assert await publisher.scalar(text("SELECT pg_backend_pid()")) != owner_pid
                await publisher.execute(text("SET LOCAL lock_timeout = '250ms'"))
                with pytest.raises(DBAPIError) as blocked:
                    await write_ledger_pass(publisher, "postgresql", *advance)
                assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"
                assert VenueLedgerCursor.__tablename__ in (blocked.value.statement or "")
                await publisher.rollback()
            assert (
                await owner.scalar(select(VenueLedgerCursor.observation_id)) == first.observation_id
            )
            assert await owner.get(VenueLedgerWindowObservation, second.observation_id) is None
        async with publisher.begin():
            await write_ledger_pass(publisher, "postgresql", *advance)
        async with owner.begin():
            stale = await _pin(owner, first)
            assert not stale.certified and stale.reason == "stale_ledger_receipt"
            fresh = await _pin(owner, second)
            assert fresh.certified and fresh.terminal_observation_id == second.observation_id
