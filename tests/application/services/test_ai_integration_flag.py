"""Tests for the AI integration gate and its settings-service wiring."""

import asyncio
from collections.abc import Iterator
from pathlib import Path

import pytest

from snapper.application.services import ai_integration_flag
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.ai_integration_flag import CACHE_SECONDS
from snapper.application.services.ai_integration_flag import AiIntegrationFlag
from snapper.application.services.ai_integration_flag import ai_integration_enabled
from snapper.application.services.settings import SettingsService
from snapper.data.repository import SQLAlchemyRepository

_ON: tuple[str, bool] = ("true", False)
_OFF: tuple[str, bool] = ("false", False)


class _Rows:
    """Settings table stand-in that counts reads and can fail or block."""

    def __init__(self, row: tuple[str, bool] | None) -> None:
        """Start with one stored row and no failure."""
        self.row = row
        self.error: Exception | None = None
        self.reads = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()

    async def read(self, key: str) -> tuple[str, bool] | None:
        """Return the row seen when the read began, once released."""
        assert key == AI_INTEGRATION_FLAG_KEY
        self.reads += 1
        row = self.row
        self.started.set()
        await self.release.wait()
        if self.error is not None:
            raise self.error
        return row


class _Clock:
    """Manually advanced monotonic clock."""

    def __init__(self) -> None:
        """Start at an arbitrary instant."""
        self.now = 100.0

    def __call__(self) -> float:
        """Return the current instant."""
        return self.now


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (None, True),
        (_ON, True),
        (_OFF, False),
        (("TRUE", False), False),
        ((" true ", False), False),
        (("1", False), False),
        (("", False), False),
        (("true", True), False),
    ],
)
async def test_only_a_missing_row_or_exact_true_opens_the_gate(
    row: tuple[str, bool] | None, expected: bool
) -> None:
    """The stored text is compared exactly.

    Given: One possible state of the settings row.
    When: The gate is asked.
    Then: It opens only for no row or an unencrypted ``true``.
    """
    assert await AiIntegrationFlag(_Rows(row).read).enabled() is expected


@pytest.mark.asyncio
async def test_answer_is_reused_until_the_window_ends() -> None:
    """A change made by another process is seen when the cached answer expires.

    Given: An open gate whose row is then changed elsewhere.
    When: The gate is asked just before and exactly at the end of the window.
    Then: The first answer is the cached one and the second is fresh.
    """
    rows, clock = _Rows(_ON), _Clock()
    flag = AiIntegrationFlag(rows.read, clock)
    assert await flag.enabled() is True
    rows.row = _OFF
    clock.now += CACHE_SECONDS - 0.5
    assert await flag.enabled() is True
    assert rows.reads == 1
    clock.now += 0.5
    assert await flag.enabled() is False
    assert rows.reads == 2


@pytest.mark.asyncio
async def test_failed_refresh_closes_an_open_gate_for_one_window() -> None:
    """An unreadable database closes the gate and is not asked on every request.

    Given: A gate that was open and a database that now fails.
    When: The gate is asked twice in one window, then after the database recovers.
    Then: It is closed after one failed read and opens again in the next window.
    """
    rows, clock = _Rows(_ON), _Clock()
    flag = AiIntegrationFlag(rows.read, clock)
    assert await flag.enabled() is True
    rows.error = ConnectionError("database is down")
    clock.now += CACHE_SECONDS
    assert [await flag.enabled(), await flag.enabled()] == [False, False]
    assert rows.reads == 2
    rows.error = None
    clock.now += CACHE_SECONDS
    assert await flag.enabled() is True


@pytest.mark.asyncio
async def test_slow_read_closes_the_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """A read that never finishes is cut off and refused.

    Given: A database that does not answer and a very short time limit.
    When: The gate is asked.
    Then: It answers closed.
    """
    monkeypatch.setattr(ai_integration_flag, "READ_TIMEOUT_SECONDS", 0.01)
    rows = _Rows(_ON)
    rows.release.clear()
    assert await AiIntegrationFlag(rows.read).enabled() is False


@pytest.mark.asyncio
async def test_concurrent_requests_share_one_read() -> None:
    """Requests arriving during a refresh wait for it.

    Given: A read in progress.
    When: More requests ask the gate before it finishes.
    Then: All get its answer and the database was read once.
    """
    rows = _Rows(_ON)
    rows.release.clear()
    flag = AiIntegrationFlag(rows.read)
    waiting = [asyncio.create_task(flag.enabled()) for _ in range(5)]
    await rows.started.wait()
    rows.release.set()
    assert await asyncio.gather(*waiting) == [True] * 5
    assert rows.reads == 1


@pytest.mark.asyncio
async def test_invalidation_during_a_read_is_not_overwritten() -> None:
    """A disable is not hidden by an older read that finishes after it.

    Given: A read that has already seen ``true``.
    When: The flag is turned off and the cache dropped before the read ends.
    Then: The next request reads again and finds the gate closed.
    """
    rows = _Rows(_ON)
    rows.release.clear()
    flag = AiIntegrationFlag(rows.read)
    early = asyncio.create_task(flag.enabled())
    await rows.started.wait()
    rows.row = _OFF
    flag.invalidate()
    rows.release.set()
    assert await early is True
    assert await flag.enabled() is False


@pytest.mark.asyncio
async def test_missing_settings_service_is_closed() -> None:
    """Startup is a refusal.

    Given: No settings service yet.
    When: The gate is asked.
    Then: It answers closed.
    """
    assert await ai_integration_enabled(None) is False


@pytest.fixture
def _fresh_settings_singleton() -> Iterator[None]:
    """Keep the settings singleton from leaking between tests."""
    SettingsService.clear_instance()
    yield
    SettingsService.clear_instance()


@pytest.mark.asyncio
@pytest.mark.usefixtures("_fresh_settings_singleton")
async def test_text_false_written_through_the_service_applies_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Turning the flag off and on as the settings API does needs no restart.

    Given: A real settings table without the flag, so the gate is open.
    When: The service stores the text ``false``, then another setting, then ``true``.
    Then: The gate closes at once, stays closed, and opens again.
    """
    db_url = f"sqlite+aiosqlite:///{(tmp_path / 'flag.db').as_posix()}"
    repository = SQLAlchemyRepository(db_url)
    await repository.create_all()
    monkeypatch.setattr(
        "snapper.application.services.settings.get_repository", lambda _url: repository
    )
    service = SettingsService(db_url, "tcp://127.0.0.1:1")
    assert await ai_integration_enabled(service) is True
    await service.update_setting(AI_INTEGRATION_FLAG_KEY, "false")
    assert await ai_integration_enabled(service) is False
    await service.update_setting("ui_origin", "http://localhost")
    assert await ai_integration_enabled(service) is False
    await service.update_setting(AI_INTEGRATION_FLAG_KEY, "true")
    assert await ai_integration_enabled(service) is True
