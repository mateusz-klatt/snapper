"""A deleted setting stops being used in every running process."""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from snapper.application.services import settings as settings_module
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.settings import SettingsService
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_open_setting
from snapper.data.repository import get_repository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.schemas.data import SettingChangedData

_BROKER = "tcp://127.0.0.1:7500"


class _Bus:
    """Collects the settings messages one process sends."""

    def __init__(self, service: SettingsService) -> None:
        """Replace the socket of a service and keep what it sends."""
        self._socket = MagicMock(spec=ValidatedPublisher)
        self._socket.send_multipart = AsyncMock()
        service._msg_publisher = MessagePublisher(self._socket, SequenceTracker())

    @property
    def messages(self) -> list[SettingChangedData]:
        """Return the sent messages, parsed the way a subscriber parses them."""
        return [
            SettingChangedData.model_validate_json(call.args[1])
            for call in self._socket.send_multipart.await_args_list
        ]


def _process(db_url: str) -> SettingsService:
    """Build the settings service of one more process on the same database."""
    SettingsService.clear_instance()
    return SettingsService(db_url=db_url, zmq_broker_xsub=_BROKER)


@pytest.fixture
async def db_url(tmp_path: Path) -> str:
    """Create an empty database shared by the processes of a test."""
    url = f"sqlite+aiosqlite:///{tmp_path / 'settings.db'}"
    await get_repository(url).create_all()
    return url


async def _open_versions(db_url: str, key: str) -> list[Setting]:
    """Read the open versions of a key."""
    async with get_repository(db_url).session() as session:
        rows = await session.scalars(
            select(Setting).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
        )
        return list(rows)


@pytest.mark.parametrize("key", ["egress_pool", "egress_tunnel_1_private_key"])
async def test_deleted_setting_disappears_from_both_processes(db_url: str, key: str) -> None:
    """Deleting a setting ends its use here at once and elsewhere on the message.

    Given: Two processes that both cache a stored setting, also a credential-shaped one.
    When: One process deletes it and the other handles the message.
    Then: Neither serves the value, and the message carries no value.
    """
    other = _process(db_url)
    await other.initialize()
    service = _process(db_url)
    await service.initialize()
    await service.update_setting(key, "old", force_encrypt_cleartext=False)
    await other.refresh_key(key)
    assert other.get_setting(key) == "old"
    bus = _Bus(service)

    assert await service.delete_setting(key, updated_by="admin")

    assert service.get_setting(key, "gone") == "gone"
    assert await _open_versions(db_url, key) == []
    [message] = bus.messages
    assert (message.key, message.value, message.updated_by) == (key, "", "admin")
    await other.refresh_key(message.key)
    assert other.get_setting(key, "gone") == "gone"
    await service.shutdown()
    await other.shutdown()


async def test_unknown_key_sends_nothing(db_url: str) -> None:
    """Deleting a key that has no open version reports it and tells nobody.

    Given: A database without the key.
    When: The key is deleted.
    Then: The service reports that nothing was deleted and sends no message.
    """
    service = _process(db_url)
    bus = _Bus(service)
    assert not await service.delete_setting("absent")
    assert bus.messages == []


async def test_failed_delete_leaves_cache_and_row_alone(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delete that fails in the database changes neither the cache nor other processes.

    Given: A stored and cached setting.
    When: The database refuses the write.
    Then: The error surfaces, the value stays in use and no message is sent.
    """
    service = _process(db_url)
    await service.initialize()
    await service.update_setting("ui_theme", "dark")
    bus = _Bus(service)
    failure = OperationalError("close", {}, Exception("locked"))
    monkeypatch.setattr(settings_module, "close_open_setting", AsyncMock(side_effect=failure))

    with pytest.raises(OperationalError):
        await service.delete_setting("ui_theme")

    assert service.get_setting("ui_theme") == "dark"
    assert len(await _open_versions(db_url, "ui_theme")) == 1
    assert bus.messages == []
    await service.shutdown()


async def test_failed_refresh_keeps_the_last_known_value(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database failure must not look like a deleted setting.

    Given: A cached setting that routes traffic through the egress pool.
    When: Reading it again fails.
    Then: The error surfaces and the value stays, instead of the reader's default.
    """
    service = _process(db_url)
    service._cache["executor_egress_via_vpn_pool"] = True
    failure = OperationalError("read", {}, Exception("down"))
    monkeypatch.setattr(service, "_read_active_row", AsyncMock(side_effect=failure))
    with pytest.raises(OperationalError):
        await service.refresh_key("executor_egress_via_vpn_pool")
    assert service._cache["executor_egress_via_vpn_pool"] is True


async def test_slow_refresh_gives_the_loop_back(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database that doesn't answer can't hold the loop that also takes orders.

    Given: A cached setting and a read that never returns.
    When: A message names the setting.
    Then: The refresh ends at its time limit, the value stays and the lock is free again.
    """
    service = _process(db_url)
    service._cache["ui_theme"] = "dark"

    async def never_answers(_key: str) -> None:
        """Wait like a database that has stopped answering."""
        await asyncio.Event().wait()

    with monkeypatch.context() as slow:
        slow.setattr(settings_module, "REFRESH_TIMEOUT_SECONDS", 0.01)
        slow.setattr(service, "_read_active_row", never_answers)
        with pytest.raises(TimeoutError):
            await service.refresh_key("ui_theme")
    assert service._cache["ui_theme"] == "dark"
    await service.refresh_key("ui_theme")
    assert "ui_theme" not in service._cache


async def test_delete_keeps_a_value_stored_right_after_it(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A new value that another request stores after the delete stays in use.

    Given: A delete that has closed the old version.
    When: Another request stores the key again before the cache is updated.
    Then: The new value is served.
    """
    service = _process(db_url)
    await service.initialize()
    await service.update_setting("ui_theme", "dark")
    refresh = service.refresh_key

    async def store_then_refresh(key: str) -> None:
        """Let the other request win the gap after the commit."""
        await service.update_setting(key, "light")
        await refresh(key)

    monkeypatch.setattr(service, "refresh_key", store_then_refresh)
    assert await service.delete_setting("ui_theme")
    assert service.get_setting("ui_theme") == "light"
    await service.shutdown()


async def test_delete_drops_the_value_when_it_cannot_be_read_again(
    db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A committed delete never leaves the old value in use.

    Given: A stored setting and a database that fails right after the commit.
    When: The setting is deleted.
    Then: The delete succeeds, the value is gone and the message is sent.
    """
    service = _process(db_url)
    await service.initialize()
    await service.update_setting("ui_theme", "dark")
    bus = _Bus(service)
    failure = OperationalError("read", {}, Exception("down"))
    monkeypatch.setattr(service, "_read_active_row", AsyncMock(side_effect=failure))
    assert await service.delete_setting("ui_theme")
    assert service.get_setting("ui_theme", "gone") == "gone"
    assert [message.key for message in bus.messages] == ["ui_theme"]
    await service.shutdown()


async def test_refresh_decrypts_what_an_update_message_sends_encrypted(db_url: str) -> None:
    """Another process uses the plain value of a setting that is stored encrypted.

    Given: One process stores a sensitive setting.
    When: Another process handles the message, which carries the encrypted text.
    Then: It caches the decrypted value and not the text in the message.
    """
    service = _process(db_url)
    await service.initialize()
    bus = _Bus(service)
    await service.update_setting("api_key", "plain")
    [message] = bus.messages
    assert message.value != "plain"
    other = _process(db_url)
    await other.refresh_key(message.key)
    assert other._cache["api_key"] == "plain"
    await service.shutdown()


async def test_deleting_the_ai_flag_drops_its_cached_answer(db_url: str) -> None:
    """The AI gate returns to its documented default as soon as its row is deleted.

    Given: A stored row that closes the gate, and the gate's cached answer.
    When: The row is deleted.
    Then: The next question is answered from the database and opens the gate.
    """
    service = _process(db_url)
    await service.initialize()
    await service.update_setting(AI_INTEGRATION_FLAG_KEY, "false")
    assert not await service.ai_integration_enabled()
    assert await service.delete_setting(AI_INTEGRATION_FLAG_KEY)
    assert await service.ai_integration_enabled()
    await service.shutdown()


async def test_a_version_from_a_faster_clock_closes_at_its_own_start(db_url: str) -> None:
    """Closing never ends a version before it began.

    Given: An open version that started after the closing time.
    When: The setting is closed.
    Then: The version ends at its own start.
    """
    service = _process(db_url)
    await service.initialize()
    await service.update_setting("ui_theme", "dark")
    [row] = await _open_versions(db_url, "ui_theme")
    async with get_repository(db_url).session() as session:
        await begin_scd2_write(session)
        early = datetime.now(UTC) - timedelta(hours=1)
        assert await close_open_setting(session, "ui_theme", early) == "system"
        await session.commit()
        closed = await session.get_one(Setting, row.id, populate_existing=True)
        assert closed.known_to == row.timestamp
    await service.shutdown()


async def test_a_replacement_during_the_lock_wait_is_closed() -> None:
    """A concurrent replacement is found by the second read.

    Given: The first locked read comes back empty because a writer replaced the row.
    When: The setting is closed.
    Then: The new version is closed and not reported as missing.
    """
    start = datetime(2026, 12, 18, tzinfo=UTC)
    successor = Setting(key="ui_theme", value="light", category="ui", timestamp=start)
    session = MagicMock()
    session.scalar = AsyncMock(side_effect=[None, successor])
    end = start + timedelta(seconds=1)
    assert await close_open_setting(session, "ui_theme", end) == "ui"
    assert successor.known_to == end
