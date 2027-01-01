"""Exercise the Futures contract evidence refresh schedule and shutdown."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.services.settings import SettingsService
from snapper.application.updaters.symbols import futures_refresh as refresh
from snapper.config.app import AppSettings
from snapper.core.json_types import JsonValue
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.data.repository import Repository


class _Case:
    """An enabled Futures publisher with independently controllable evidence."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Install deterministic reads and an updater with no venue access."""
        self.repo = AsyncMock(spec=Repository)
        self.repo.get_instrument_public_id_by_symbol.return_value = "configured"
        self.settings = MagicMock(spec=AppSettings)
        self.settings.instruments = {"kraken_futures": ["BTC-USD-PERP"]}
        self.settings.server_api_only = False
        self.settings.coordinator_instance_id = 0
        self.settings.process_autostart_profile = ProcessAutostartProfileEnum.API
        self.service = AsyncMock(spec=SettingsService)
        self.service.get_setting_fresh.return_value = None
        self.scope = AsyncMock(return_value=(False, frozenset({"held"})))
        self.catalog = AsyncMock(return_value=frozenset({"known"}))
        self.times = AsyncMock()
        self.updater = MagicMock()
        self.updater.return_value.refresh_known_specs = AsyncMock()
        self.acquired = True
        self.lease_checks = 0
        monkeypatch.setattr(refresh, "futures_refresh_scope", self.scope)
        monkeypatch.setattr(refresh, "known_futures_spec_ids", self.catalog)
        monkeypatch.setattr(refresh, "futures_spec_observation_times", self.times)
        monkeypatch.setattr(refresh, "futures_spec_refresh_lease", self.lease)
        monkeypatch.setattr(refresh, "KrakenFuturesSymbolUpdaterService", self.updater)

    @asynccontextmanager
    async def lease(self, _repository: Repository) -> AsyncIterator[bool]:
        """Record each scheduler lease attempt without a production database."""
        self.lease_checks += 1
        yield self.acquired

    async def cycle(self) -> None:
        """Run one refresh check with the configured evidence."""
        await refresh._refresh_cycle(self.repo, self.settings, self.service)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (None, frozenset({"BTC-USD-PERP"})),
        ([], frozenset()),
        ({"enabled": False}, frozenset()),
        ({"parameters": {"symbols": ["ETH-USD-PERP", "", 1]}}, frozenset({"ETH-USD-PERP"})),
    ],
)
def test_refresh_scope_respects_publisher_config(
    monkeypatch: pytest.MonkeyPatch, config: JsonValue, expected: frozenset[str]
) -> None:
    """Use a valid enabled feed scope and fall back to app symbols if needed.

    Given: The Futures publisher may be enabled, absent, disabled, or malformed.
    When: The scheduler reads its contract scope.
    Then: Only enabled valid configurations contribute symbols.
    """
    case = _Case(monkeypatch)
    assert refresh._feed_symbols(config, case.settings) == expected


async def test_refresh_updates_overdue_specs_without_restarting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refresh an open Futures contract even when it is outside the feed allowlist.

    Given: One fresh configured contract and an open contract last seen seven hours ago.
    When: The periodic check observes both and the public updater succeeds.
    Then: The scheduler refreshes only the due contract and checks its new evidence.
    """
    case = _Case(monkeypatch)
    now = datetime.now(UTC)
    case.times.side_effect = [{"configured": now, "held": now - timedelta(hours=7)}, {"held": now}]

    await case.cycle()

    case.updater.assert_called_once_with(update_threshold_hours=6, force=False)
    case.updater.return_value.refresh_known_specs.assert_awaited_once_with(frozenset({"held"}))
    assert case.times.await_args_list[0].args[1] == frozenset({"configured", "held"})
    assert case.times.await_args_list[1].args[1] == frozenset({"held"})


async def test_refresh_keeps_omitted_contract_due(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report incomplete data after a partial exchange response.

    Given: A wildcard feed and a live credential need two known Futures contracts.
    When: A refresh leaves a required observation absent.
    Then: The normal retry path sees a failure and the missing contract retains its age.
    """
    case = _Case(monkeypatch)
    case.scope.return_value = True, frozenset()
    case.service.get_setting_fresh.return_value = {"parameters": {"symbols": ["*"]}}
    case.times.side_effect = [{}, {"known": datetime.now(UTC)}]

    with pytest.raises(RuntimeError, match="still incomplete"):
        await case.cycle()

    case.catalog.assert_awaited_once_with(case.repo)
    assert case.repo.get_instrument_public_id_by_symbol.await_count == 2
    case.updater.return_value.refresh_known_specs.assert_awaited_once_with(
        frozenset({"known", "configured"})
    )


async def test_refresh_skips_inactive_venue_and_busy_replica(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Avoid unnecessary public requests and concurrent scheduler updates.

    Given: First no live wallet, held position, or enabled publisher, then a busy replica.
    When: The periodic task checks repeatedly.
    Then: Disabled venues skip the lease and a held lease skips the updater.
    """
    case = _Case(monkeypatch)
    case.scope.return_value = False, frozenset()
    case.service.get_setting_fresh.return_value = {"enabled": False}
    await case.cycle()
    assert case.lease_checks == 0

    case.acquired = False
    case.service.get_setting_fresh.return_value = None
    await case.cycle()
    assert case.lease_checks == 1
    case.updater.assert_not_called()


async def test_refresh_skips_empty_default_wildcard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the default wildcard quiet until there are Futures contracts to track.

    Given: A new installation with a wildcard feed and no Futures contracts or live use.
    When: The scheduler checks the catalog.
    Then: It returns without looking up observations, fetching specs, or logging a warning.
    """
    case = _Case(monkeypatch)
    case.scope.return_value = False, frozenset()
    case.settings.instruments = {"kraken_futures": ["*"]}
    case.catalog.return_value = frozenset()
    log = MagicMock()
    monkeypatch.setattr(refresh, "logger", log)

    await case.cycle()

    case.catalog.assert_awaited_once_with(case.repo)
    case.repo.get_instrument_public_id_by_symbol.assert_not_awaited()
    case.times.assert_not_awaited()
    case.updater.assert_not_called()
    log.warning.assert_not_called()


@pytest.mark.parametrize("live", [False, True])
async def test_refresh_does_not_invent_missing_instrument(
    monkeypatch: pytest.MonkeyPatch, live: bool
) -> None:
    """Retry when a configured or live Futures contract identity is unavailable.

    Given: An explicitly configured symbol or a live Futures wallet with an empty wildcard catalog.
    When: The metadata-only refresher checks the configuration.
    Then: It marks the attempt incomplete without writing any spec.
    """
    case = _Case(monkeypatch)
    case.scope.return_value = live, frozenset()
    if live:
        case.settings.instruments = {"kraken_futures": ["*"]}
        case.catalog.return_value = frozenset()
    case.repo.get_instrument_public_id_by_symbol.return_value = None
    case.times.return_value = {}
    with pytest.raises(RuntimeError, match="still incomplete"):
        await case.cycle()
    case.updater.assert_not_called()


async def test_refresh_leaves_fresh_spec_untouched(monkeypatch: pytest.MonkeyPatch) -> None:
    """Use the effective evidence time rather than refreshing unconditionally.

    Given: The held and configured Futures contracts both have current observations.
    When: The scheduler checks on startup.
    Then: There is no request to the venue.
    """
    case = _Case(monkeypatch)
    now = datetime.now(UTC)
    case.times.return_value = {"configured": now, "held": now}
    await case.cycle()
    case.updater.assert_not_called()


async def test_scheduler_retries_after_failure_and_cancels_on_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use the retry and regular intervals without blocking server shutdown.

    Given: The first scheduled check fails, the second succeeds, and the next sleep can block.
    When: The lifespan yields and then exits.
    Then: Delay changes from 15 minutes to one hour, and the task is canceled and joined.
    """
    case = _Case(monkeypatch)
    cycle = AsyncMock(side_effect=[RuntimeError("feed unavailable"), None])
    monkeypatch.setattr(refresh, "_refresh_cycle", cycle)
    sleeping, canceled = asyncio.Event(), asyncio.Event()
    delays = []

    async def sleep(delay: int) -> None:
        """Observe schedule delays and hold the regular sleep until cancellation."""
        delays.append(delay)
        if delay == 3600:
            sleeping.set()
            try:
                await asyncio.Future[None]()
            finally:
                canceled.set()

    monkeypatch.setattr(refresh, "asyncio", MagicMock(wraps=asyncio, sleep=sleep))
    async with refresh.futures_spec_refresh_lifespan(case.repo, case.settings, case.service):
        await sleeping.wait()
    assert delays == [900, 3600]
    assert canceled.is_set()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("server_api_only", True),
        ("coordinator_instance_id", 1),
        ("process_autostart_profile", ProcessAutostartProfileEnum.FEED),
    ],
)
async def test_refresh_only_starts_on_the_live_api_coordinator(
    monkeypatch: pytest.MonkeyPatch, field: str, value: object
) -> None:
    """Leave API-only and worker installations free from refresh activity.

    Given: An application running outside the normal API coordinator profile.
    When: Entering and leaving its lifespan.
    Then: No refresh task is started.
    """
    case = _Case(monkeypatch)
    setattr(case.settings, field, value)
    cycle = AsyncMock()
    monkeypatch.setattr(refresh, "_keep_futures_specs_fresh", cycle)
    async with refresh.futures_spec_refresh_lifespan(case.repo, case.settings, case.service):
        pass
    cycle.assert_not_called()
