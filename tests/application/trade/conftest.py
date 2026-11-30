"""Fixtures shared by trade application tests."""

from collections.abc import Iterator

import pytest

from tests.helpers.fast_real_sqlite import fast_real_sqlite_scope


@pytest.fixture
def fast_real_sqlite(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Keep a real SQLite publication test inside the suite timeout.

    Args:
        monkeypatch: Restores readers and the aiosqlite worker after the test.

    Yields:
        None. The test still uses its real SQLite file and publication path.
    """
    with fast_real_sqlite_scope(monkeypatch):
        yield
