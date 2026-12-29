"""Persistence tests for authenticated AI agent usage reports."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from importlib import import_module
from pathlib import Path
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations

from snapper.data.models import AiAgentUsageReport
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AiAgentUsageReportRow

_NOW = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create and dispose one isolated SQLite database."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ai-agent-usage.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _report() -> AiAgentUsageReportRow:
    """Build a recent standalone model reading from one authenticated review agent."""
    return {
        "agent_public_id": str(uuid7()),
        "report_public_id": str(uuid7()),
        "role": "review",
        "observed_at": _NOW,
        "answer_public_id": None,
        "report": {"model": "gpt-6-luna", "windows": []},
    }


@pytest.mark.asyncio
async def test_two_concurrent_retries_persist_one_original_report(
    repository: SQLAlchemyRepository,
) -> None:
    """Retrying the same report is atomic and never replaces the accepted data."""
    original = _report()
    results = await asyncio.gather(
        repository.insert_ai_agent_usage_report(original),
        repository.insert_ai_agent_usage_report(original),
    )
    assert sorted(results) == [False, True]
    replacement: AiAgentUsageReportRow = {**original, "report": {"model": "different"}}
    assert not await repository.insert_ai_agent_usage_report(replacement)

    other_agent: AiAgentUsageReportRow = {**replacement, "agent_public_id": str(uuid7())}
    assert await repository.insert_ai_agent_usage_report(other_agent)
    assert await repository.list_ai_agent_usage_reports(since=_NOW, until=_NOW, limit=10) == [
        other_agent,
        original,
    ]


@pytest.mark.asyncio
async def test_recent_reports_are_bounded_and_use_utc_order(
    repository: SQLAlchemyRepository,
) -> None:
    """Inclusive UTC bounds apply before limiting observations across agent roles."""
    old: AiAgentUsageReportRow = {**_report(), "observed_at": _NOW - timedelta(seconds=1)}
    at_cutoff = _report()
    until = _NOW + timedelta(minutes=10)
    newest: AiAgentUsageReportRow = {
        **_report(),
        "role": "research",
        "observed_at": until.astimezone(timezone(timedelta(hours=2))),
    }
    future: AiAgentUsageReportRow = {**_report(), "observed_at": _NOW + timedelta(days=2)}
    for reading in (old, newest, at_cutoff, future):
        assert await repository.insert_ai_agent_usage_report(reading)

    result = await repository.list_ai_agent_usage_reports(since=_NOW, until=until, limit=1)
    assert result == [newest]
    assert result[0]["observed_at"].tzinfo == UTC
    assert await repository.list_ai_agent_usage_reports(since=_NOW, until=until, limit=20) == [
        newest,
        at_cutoff,
    ]
    assert await repository.list_ai_agent_usage_reports(since=_NOW, until=until, limit=0) == []
    assert (
        await repository.list_ai_agent_usage_reports(
            since=_NOW - timedelta(days=2), until=_NOW - timedelta(days=1), limit=20
        )
        == []
    )


@pytest.mark.asyncio
async def test_answer_metadata_keeps_first_persisted_role_specific_report(
    repository: SQLAlchemyRepository,
) -> None:
    """Review and research answer lookups retain the first linked report for each role."""
    first: AiAgentUsageReportRow = {**_report(), "answer_public_id": str(uuid7())}
    answer_id = first["answer_public_id"]
    assert answer_id is not None
    older_observation: AiAgentUsageReportRow = {
        **_report(),
        "agent_public_id": first["agent_public_id"],
        "answer_public_id": answer_id,
        "observed_at": _NOW - timedelta(minutes=1),
    }
    research: AiAgentUsageReportRow = {
        **_report(),
        "answer_public_id": answer_id,
        "role": "research",
    }
    for reading in (first, older_observation, research):
        assert await repository.insert_ai_agent_usage_report(reading)

    assert await repository.get_ai_agent_usage_report_for_answer("review", answer_id) == first
    assert await repository.get_ai_agent_usage_report_for_answer("research", answer_id) == research
    assert await repository.get_ai_agent_usage_report_for_answer("review", str(uuid7())) is None


@pytest.mark.asyncio
async def test_report_ingest_requires_native_conflict_target(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unsupported backend cannot replace atomic idempotence with a read-before-write."""
    monkeypatch.setattr(SQLAlchemyRepository, "dialect_name", "unsupported")
    with pytest.raises(NotImplementedError, match="SQLite or PostgreSQL"):
        await repository.insert_ai_agent_usage_report(_report())


def test_usage_report_migration_matches_model_indexes_and_downgrades(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use Alembic operations directly while the preceding migration is on another branch."""
    migration = import_module("snapper.data.migrations.versions.0094_ai_agent_usage_reports")
    engine = sa.create_engine("sqlite://")
    try:
        with engine.begin() as conn:
            monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(conn)))
            migration.upgrade()
            table = AiAgentUsageReport.__table__
            inspector = sa.inspect(conn)
            assert {column["name"] for column in inspector.get_columns(table.name)} == set(
                table.columns.keys()
            )
            assert {index["name"] for index in inspector.get_indexes(table.name)} == {
                index.name for index in table.indexes
            }
            assert inspector.get_unique_constraints(table.name) == [
                {
                    "name": "uq_ai_agent_usage_reports_agent_report",
                    "column_names": ["agent_public_id", "report_public_id"],
                }
            ]
            migration.downgrade()
            assert not sa.inspect(conn).has_table(table.name)
    finally:
        engine.dispose()
