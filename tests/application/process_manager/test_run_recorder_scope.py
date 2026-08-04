"""Desk-scoped process-run recorder query coverage."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
import sqlalchemy as sa

from snapper.application.process_manager.run_recorder import ProcessRunRecorder
from snapper.config.app import AppSettings
from snapper.core.types import ProcessRoleEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ProcessRun
from snapper.data.repository import dispose_repositories

_SESSION_ID = "0000face-0000-7000-8000-0000000000d1"
_WALLET_ID = "0000face-0000-7000-8000-0000000000e1"


def _run_row(
    public_id: str,
    process_name: str,
    operator_public_id: str | None,
    started_at: datetime,
    *,
    role: ProcessRoleEnum | str = ProcessRoleEnum.STRATEGY,
) -> dict[str, object]:
    """Build one active strategy-run row for a recorder query."""
    return {
        "public_id": public_id,
        "process_name": process_name,
        "operator_public_id": operator_public_id,
        "wallet_public_id": _WALLET_ID,
        "role": role.value if isinstance(role, ProcessRoleEnum) else role,
        "lifecycle": "long_running",
        "status": "succeeded",
        "parameters": None,
        "result": None,
        "error": None,
        "tags": [],
        "started_at": started_at,
        "completed_at": started_at + timedelta(minutes=1),
        "session_id": _SESSION_ID,
        "sequence_id": 1,
        "timestamp": started_at,
        "known_to": KNOWN_TO_MAX,
    }


@pytest.mark.asyncio
async def test_desk_scope_filters_before_process_run_limit(tmp_path: Path) -> None:
    """A newer foreign run cannot displace an older local run from LIMIT 1.

    Given: Durable core, local, foreign, ownerless, and malformed-role runs.
    When: Recent runs are queried with local, core-only, and global scopes.
    Then: Scope filtering precedes LIMIT and immutable provenance is returned.
    """
    db_path = tmp_path / "runs.db"
    sync_engine = sa.create_engine(f"sqlite:///{db_path}")
    ProcessRun.__table__.create(sync_engine)
    now = datetime(2026, 8, 2, 12, tzinfo=UTC)
    with sync_engine.begin() as connection:
        connection.execute(
            ProcessRun.__table__.insert(),
            [
                _run_row(
                    "0000face-0000-7000-8000-0000000000a5",
                    "malformed_local_role",
                    "0000face-0000-7000-8000-0000000000b1",
                    now + timedelta(minutes=2),
                    role="unknown",
                ),
                _run_row(
                    "0000face-0000-7000-8000-0000000000a4",
                    "strategy_legacy_ownerless",
                    None,
                    now + timedelta(minutes=1),
                ),
                _run_row(
                    "0000face-0000-7000-8000-0000000000a1",
                    "strategy_foreign_newer",
                    "0000face-0000-7000-8000-0000000000b2",
                    now,
                ),
                _run_row(
                    "0000face-0000-7000-8000-0000000000a2",
                    "strategy_local_older",
                    "0000face-0000-7000-8000-0000000000b1",
                    now - timedelta(hours=1),
                ),
                _run_row(
                    "0000face-0000-7000-8000-0000000000a3",
                    "zmq_broker",
                    None,
                    now - timedelta(hours=2),
                    role=ProcessRoleEnum.CORE,
                ),
            ],
        )
    sync_engine.dispose()

    settings = cast(
        AppSettings,
        SimpleNamespace(db_url=f"sqlite+aiosqlite:///{db_path}"),
    )
    recorder = ProcessRunRecorder(settings)
    try:
        runs = await recorder.get_recent_runs(
            strategy_operator_public_ids=["0000face-0000-7000-8000-0000000000b1"],
            limit=1,
        )
        core_runs = await recorder.get_recent_runs(
            strategy_operator_public_ids=[],
            limit=1,
        )
        global_runs = await recorder.get_recent_runs(
            strategy_operator_public_ids=None,
            limit=1,
        )
    finally:
        await dispose_repositories()

    assert [run["process_name"] for run in runs] == ["strategy_local_older"]
    assert runs[0]["operator_public_id"] == "0000face-0000-7000-8000-0000000000b1"
    assert runs[0]["wallet_public_id"] == _WALLET_ID
    assert [run["process_name"] for run in core_runs] == ["zmq_broker"]
    assert [run["process_name"] for run in global_runs] == ["malformed_local_role"]
