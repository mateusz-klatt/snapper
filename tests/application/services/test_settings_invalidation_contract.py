"""Real-database pins for the ``system.settings`` invalidation contract.

Round 4 changes the topic's contract: EVERY frame — update and delete
alike — is a pure INVALIDATION signal. A consumer uses only the frame's
``key``, evicts it, and re-reads the committed active row. No consumer
may write a frame's ``value`` into its cache.

That single rule is what removes the need for a monotonic revision on
the wire. The reviewer's counter-example is pinned here verbatim: a
delete commits, then an update commits and is emitted, then the DELAYED
delete frame finally arrives. A value-carrying (or blindly popping)
consumer ends with the key absent and its readers silently on defaults;
an invalidating consumer re-reads and sees the active row that is
actually committed.

Also pins the two new ``SettingsService`` primitives the contract rests
on — :meth:`~snapper.application.services.settings.SettingsService.get_setting_raw_fresh`
(the canonical, unparsed interlock read) and
:meth:`~snapper.application.services.settings.SettingsService.refresh_key`
(evict-then-re-read) — against a real SQLite database.
"""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pytest
import pytest_asyncio

from snapper.application.services.settings import SettingsService
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import SettingChangedData
from snapper.strategies.system_events import SystemMessageRouter

_TEST_XSUB = "inproc://settings-invalidation-contract"
_KEY = "risk_max_leverage"


class _CapturingPublisher:
    """Stand-in for ``MessagePublisher`` that records published frames.

    Records the exact bytes ``publish_to`` produces so a test can replay
    a frame into a consumer later — including out of order.
    """

    def __init__(self) -> None:
        """Start with a real tracker and an empty frame log."""
        self.tracker = SequenceTracker()
        self.frames: list[tuple[str, bytes]] = []

    async def send(self, topic: str, data: SettingChangedData) -> None:
        """Record the serialized frame instead of touching a socket."""
        self.frames.append((topic, data.publish_to(topic)))


@pytest_asyncio.fixture
async def service(tmp_path: Path) -> AsyncIterator[SettingsService]:
    """Return a real settings service over a real empty database."""
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'settings_contract.db'}"
    repository = SQLAlchemyRepository(db_url)
    await repository.create_all()
    SettingsService.clear_instance()
    instance = SettingsService(db_url, _TEST_XSUB)
    instance._loaded = True
    yield instance
    SettingsService.clear_instance()
    await repository.engine.dispose()


async def _seed(service: SettingsService, key: str, raw: str, *, encrypted: bool = False) -> None:
    """Insert one active settings row holding the raw string ``raw``."""
    repository = SQLAlchemyRepository(service.db_url)
    async with repository.session() as session:
        session.add(
            Setting(
                key=key,
                value=raw,
                category="risk",
                description=None,
                is_encrypted=encrypted,
                updated_by="tester",
                timestamp=datetime.now(UTC),
                session_id="seed-session",
                sequence_id=1,
            )
        )
        await session.commit()


async def _active_row_count(service: SettingsService, key: str) -> int:
    """Count the currently-open SCD2 versions for ``key``."""
    repository = SQLAlchemyRepository(service.db_url)
    async with repository.session() as session:
        rows = await session.execute(
            Setting.__table__.select().where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
        )
        return len(rows.fetchall())


class TestGetSettingRawFresh:
    """The canonical unparsed read used by security interlocks."""

    @pytest.mark.asyncio
    async def test_returns_the_exact_stored_bytes(self, service: SettingsService) -> None:
        """No trimming, no case folding, no JSON parsing.

        ``' true '`` is stored and ``' true '`` comes back — the whole
        point, since ``_parse_value`` would have turned it into the
        boolean ``True``.
        """
        await _seed(service, _KEY, " true ")
        assert await service.get_setting_raw_fresh(_KEY) == " true "
        assert await service.get_setting_fresh(_KEY) is True

    @pytest.mark.asyncio
    async def test_absent_row_returns_none(self, service: SettingsService) -> None:
        """No active row → ``None``, the fail-closed sentinel."""
        assert await service.get_setting_raw_fresh("never_written") is None

    @pytest.mark.asyncio
    async def test_encrypted_row_returns_none_without_decrypting(
        self,
        service: SettingsService,
    ) -> None:
        """An encrypted row is refused rather than decrypted.

        An interlock flag has no legitimate reason to be encrypted, and
        the ciphertext must never be compared against a canonical
        marker, so the read fails closed.
        """
        await _seed(service, _KEY, "ciphertext-blob", encrypted=True)
        assert await service.get_setting_raw_fresh(_KEY) is None

    @pytest.mark.asyncio
    async def test_bypasses_the_process_local_cache_entirely(
        self,
        service: SettingsService,
    ) -> None:
        """A poisoned cache cannot influence the read.

        Multi-worker fail-stale pin: the interlock read must reflect the
        committed row in every worker, not whatever that worker last
        cached.
        """
        await _seed(service, _KEY, "false")
        service._cache[_KEY] = "true"
        assert await service.get_setting_raw_fresh(_KEY) == "false"


class TestInvalidateAndRefresh:
    """``invalidate_key`` evicts; ``refresh_key`` evicts then re-reads."""

    def test_invalidate_key_removes_the_entry(self, service: SettingsService) -> None:
        """The public eviction primitive drops the cached value."""
        service._cache[_KEY] = 1.0
        service.invalidate_key(_KEY)
        assert _KEY not in service._cache

    def test_invalidate_key_is_a_noop_for_an_absent_key(
        self,
        service: SettingsService,
    ) -> None:
        """Evicting what was never cached must not raise."""
        service.invalidate_key("never_cached")
        assert "never_cached" not in service._cache

    @pytest.mark.asyncio
    async def test_refresh_key_replaces_a_stale_value_with_the_committed_row(
        self,
        service: SettingsService,
    ) -> None:
        """A stale cache entry is replaced by what the database holds."""
        await _seed(service, _KEY, "3.0")
        service._cache[_KEY] = 1.0
        assert await service.refresh_key(_KEY) == 3.0
        assert service._cache[_KEY] == 3.0

    @pytest.mark.asyncio
    async def test_refresh_key_leaves_the_key_absent_when_the_row_is_gone(
        self,
        service: SettingsService,
    ) -> None:
        """A deleted setting falls back to the reader's default.

        Eviction happens before the read, so a concurrently-arriving
        stale value cannot be reinstated after the eviction.
        """
        service._cache[_KEY] = 1.0
        assert await service.refresh_key(_KEY) is None
        assert _KEY not in service._cache


class TestDelayedDeleteFrameCannotUndoALaterUpdate:
    """The reviewer's reorder counter-example, end to end on a real DB."""

    @pytest.mark.asyncio
    async def test_delayed_delete_frame_leaves_the_committed_value_in_place(
        self,
        service: SettingsService,
    ) -> None:
        """Delete commits, update commits + emits, delete frame arrives late.

        Sequence, in commit order:

            1. ``delete_setting`` closes the active row and emits frame D.
            2. ``update_setting`` inserts a NEW active row holding 3.0
               and emits frame U.
            3. U reaches the consumer (cache converges on 3.0).
            4. D — delayed on the bus — finally reaches the consumer.

        Because both frames are pure invalidation, step 4 re-reads the
        committed state and finds the active row from step 2. The
        previous contract branched on ``deleted`` and popped the key,
        leaving every reader on its default for a setting that is very
        much still configured — for a risk limit, silently the wrong
        number.
        """
        await _seed(service, _KEY, "1.0")
        publisher = _CapturingPublisher()
        service._msg_publisher = cast(MessagePublisher, publisher)

        assert await service.delete_setting(_KEY, updated_by="admin") is True
        await service.update_setting(_KEY, 3.0, category="risk", updated_by="admin")

        topics = [topic for topic, _ in publisher.frames]
        assert topics == ["system.settings", "system.settings"]
        delete_frame = SettingChangedData.from_json(publisher.frames[0][1].decode())
        update_frame = SettingChangedData.from_json(publisher.frames[1][1].decode())
        assert delete_frame.deleted is True
        assert update_frame.deleted is False
        assert await _active_row_count(service, _KEY) == 1

        router = SystemMessageRouter(SimpleNamespace(name="reorder-probe"))
        service._cache.clear()

        await router.handle_settings_update(update_frame)
        assert service._cache[_KEY] == 3.0

        await router.handle_settings_update(delete_frame)
        assert service._cache[_KEY] == 3.0
        assert service.get_setting(_KEY, default=1.5) == 3.0

    @pytest.mark.asyncio
    async def test_a_real_delete_still_clears_the_cache_on_the_next_frame(
        self,
        service: SettingsService,
    ) -> None:
        """Invalidation is not "ignore deletes".

        When the delete IS the latest committed state, the same
        invalidating handler leaves the key absent and readers fall back
        to their defaults — so the contract does not trade a stale
        remnant for a stuck one.
        """
        await _seed(service, _KEY, "1.0")
        publisher = _CapturingPublisher()
        service._msg_publisher = cast(MessagePublisher, publisher)
        assert await service.delete_setting(_KEY, updated_by="admin") is True
        delete_frame = SettingChangedData.from_json(publisher.frames[0][1].decode())

        service._cache[_KEY] = 1.0
        router = SystemMessageRouter(SimpleNamespace(name="reorder-probe"))
        await router.handle_settings_update(delete_frame)
        assert _KEY not in service._cache
        assert service.get_setting(_KEY, default=1.5) == 1.5

    @pytest.mark.asyncio
    async def test_duplicate_frames_are_idempotent(
        self,
        service: SettingsService,
    ) -> None:
        """Replaying the same frame converges on the same committed state."""
        await _seed(service, _KEY, "2.0")
        frame = SettingChangedData(
            public_id="pid",
            timestamp=datetime.now(UTC),
            session_id="sid",
            sequence_id=1,
            key=_KEY,
            value="ignored-by-contract",
            category="risk",
        )
        router = SystemMessageRouter(SimpleNamespace(name="reorder-probe"))
        await router.handle_settings_update(frame)
        await router.handle_settings_update(frame)
        assert service._cache[_KEY] == 2.0
