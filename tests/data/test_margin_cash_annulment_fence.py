"""Exercise the correction fence shared by Kraken cash openings and verdicts."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import PropertyMock
from unittest.mock import patch

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.repository import SQLAlchemyRepository
from tests.application.portfolio import test_margin_cash_processing_integration as integration
from tests.application.portfolio import test_margin_cash_processing_postgresql as postgres
from tests.data import test_margin_cash_verdict_store as fixtures

cash_verdict = fixtures.verdict
cash_postgres = postgres.postgres_run


async def test_cash_prefix_locks_the_annulment_scope_before_reading_any_fill(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Fail closed before folding the execution chain if a correction holds the scope.

    Given: The cash writer already holds the wallet fence.
    When: PostgreSQL cannot grant its correction lock.
    Then: The exact live Spot key is requested first and the watermark is never read.
    """
    repo = cash_verdict.repository
    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = TimeoutError
    with (
        patch.object(
            SQLAlchemyRepository,
            "dialect_name",
            new_callable=PropertyMock,
            return_value="postgresql",
        ),
        pytest.raises(TimeoutError),
    ):
        await repo._require_margin_cash_execution_prefix(session, cash_verdict.opening, None)
    session.execute.assert_awaited_once()
    sql, parameters = session.execute.await_args.args
    assert "pg_advisory_xact_lock(hashtext('execution_annulment'), hashtext(:scope))" in str(sql)
    assert parameters == {"scope": f"{cash_verdict.pending.scope.wallet_public_id}|kraken|live"}
    session.scalar.assert_not_awaited()


async def test_certification_serializes_only_same_scope_corrections_until_commit(
    cash_postgres: integration._Run,
) -> None:
    """Witness transaction-scoped exclusion on two independent PostgreSQL connections.

    Given: A verified Kraken opening with an empty execution prefix.
    When: Its wallet writer validates the prefix and another session requests correction locks.
    Then: Only a correction of the covered live Spot scope must wait until commit.
    """
    run = cash_postgres
    repo = run.repository
    wallet = run.scope.wallet_public_id
    async with repo.session() as seed, seed.begin():
        opening, _, _ = await fixtures._seed_candidates(
            seed, run.scope, datetime.now(UTC), closing_watermark=0
        )
    attempt = text(
        "SELECT pg_try_advisory_xact_lock(hashtext('execution_annulment'), hashtext(:scope))"
    )
    target = {"scope": f"{wallet}|kraken|live"}
    other = {"scope": f"{wallet}|kraken_futures|live"}
    async with repo.live_wallet_writer(wallet) as writer, repo.session() as observer:
        await repo._require_margin_cash_execution_prefix(writer, opening, None)
        assert await observer.scalar(attempt, other) is True
        assert await observer.scalar(attempt, target) is False
        await writer.commit()
        assert await observer.scalar(attempt, target) is True
