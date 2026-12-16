"""Shared repository fixture for one-shot round-trip tests."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from snapper.application.oneshot_roundtrip import workflow as oneshot_workflow
from snapper.application.trade import live_halt_admission
from snapper.data.repository import SQLAlchemyRepository
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import seed
from tests.helpers.db import create_test_repo

REAL_UTC_NOW = oneshot_workflow.utc_now


@pytest.fixture(autouse=True)
def freeze_oneshot_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep admission deadlines on the fixture clock."""
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)


@pytest.fixture(autouse=True)
def relax_halt_read_bound(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a slow test host from turning a halt latch read into a refusal.

    These tests exercise the round trip on a real SQLite file, not the two
    second production bound. ``test_hung_latch_read_is_refused_at_the_bound``
    in the halt admission tests covers that bound.
    """
    monkeypatch.setattr(live_halt_admission, "_ADMISSION_TIMEOUT_SECONDS", 60.0)


@pytest.fixture
async def repo(tmp_path: Path, db_template_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Yield a seeded repository and dispose it."""
    repository = await create_test_repo(tmp_path, db_template_path)
    await seed(repository)
    try:
        yield repository
    finally:
        await repository.engine.dispose()
