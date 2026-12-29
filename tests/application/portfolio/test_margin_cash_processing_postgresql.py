"""Run the Kraken cash writer and authority reader on opt-in scratch PostgreSQL."""

import os
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid4
from uuid import uuid7

import pytest
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy.engine import Dialect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.repository import SQLAlchemyRepository
from tests.application.portfolio import test_margin_cash_processing_integration as integration
from tests.data.test_margin_cash_verdict_store import _seed_scope


@pytest.fixture
async def postgres_run() -> AsyncIterator[integration._Run]:
    """Install the real tables and triggers in one private schema.

    Yields:
        The shared A/B integration scenario backed by an actual PostgreSQL repository.
    """
    try:
        url = make_url(os.environ.get("PNL_TEST_POSTGRES_URL", "").strip())
    except (ArgumentError, ValueError):
        pytest.skip("Set PNL_TEST_POSTGRES_URL to a scratch PostgreSQL database")
    if url.get_backend_name() != "postgresql":
        pytest.skip("PNL_TEST_POSTGRES_URL requires a PostgreSQL backend")
    schema = f"margin_cash_{uuid4().hex}"
    url = url.set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(
        url.render_as_string(hide_password=False), application_name=schema, caller_disposes=True
    )
    repository.engine.update_execution_options(schema_translate_map={None: schema})

    @event.listens_for(repository.engine.sync_engine, "do_connect")
    def isolate_search_path(
        dialect: Dialect,
        connection: ConnectionPoolEntry,
        args: list[object],
        parameters: dict[str, object],
    ) -> None:
        """Resolve unqualified trigger DDL inside the same private schema."""
        parameters["server_settings"] = {
            "application_name": schema,
            "search_path": schema,
            "timezone": "UTC",
        }

    try:
        async with repository.engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
            assert await connection.scalar(text("SELECT current_schema()")) == schema
        try:
            await repository.create_all()
            origin = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=270)
            async with repository.session() as session, session.begin():
                scope = await _seed_scope(session, origin)
                baseline_id = await integration._baseline(session, scope, origin)
            yield integration._Run(repository, scope, origin, baseline_id, str(uuid7()))
        finally:
            async with repository.engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True))
    finally:
        await repository.engine.dispose()


async def test_two_postgresql_cycles_match_then_demote_on_contradiction(
    postgres_run: integration._Run,
) -> None:
    """Exercise the full cash writer and read authority on PostgreSQL.

    Given: Two compatible raw cash captures and continuous native terminal receipts.
    When: Both captures are processed and the next ordinary account observation disagrees.
    Then: PostgreSQL retains the matched certificate and revokes its current read authority.
    """
    run = postgres_run
    wallet = run.scope.wallet_public_id
    assert run.repository.dialect_name == "postgresql"
    first = await integration._record_cycle(run, integration._Cycle(1, 90, 0, 105))
    assert await integration._process(
        run, first.receipt, first.pending.public_id, 1
    ) == MarginCashProcessingResult("opening_recorded")
    await integration._assert_opening(run, first)

    last = await integration._record_cycle(run, integration._Cycle(2, 180, 105, 195), first)
    matched = await integration._process(run, last.receipt, last.pending.public_id, 2)
    assert matched.status == "matched", matched.reason
    await integration._assert_closing_evidence(run, first, last)
    (before,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    assert build_portfolio_reconciliation_view(before, datetime.now(UTC)).is_authoritative

    later = integration._Cycle(3, 262, 0, 0, observed_total="12.5000")
    read_at = run.origin + timedelta(seconds=later.account_read)
    async with run.repository.session() as session, session.begin():
        await integration._store_ordinary_account(
            session, later.attempt, read_at, later.observed_total, last
        )

    (after,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    view = build_portfolio_reconciliation_view(after, datetime.now(UTC))
    assert after["state"] is not None and after["state"]["current_evaluation_status"] == "matched"
    assert not view.is_authoritative
    assert view.effective_status == "incomplete"
    assert view.error == "margin_cash_authority_unavailable"
