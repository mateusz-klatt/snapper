"""Shared repository fixture for one-shot round-trip tests."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from snapper.data.repository import SQLAlchemyRepository
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import seed
from tests.helpers.db import create_test_repo


@pytest.fixture(autouse=True)
def freeze_oneshot_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep admission deadlines on the fixture clock."""
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)


@pytest.fixture
async def repo(tmp_path: Path, db_template_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Yield a seeded repository and dispose it."""
    repository = await create_test_repo(tmp_path, db_template_path)
    await seed(repository)
    try:
        yield repository
    finally:
        await repository.engine.dispose()
