"""Keep the Kraken contract evidence used by Futures reconciliation recent."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from loguru import logger

from snapper.application.services.settings import SettingsService
from snapper.application.updaters.symbols.kraken_futures import KrakenFuturesSymbolUpdaterService
from snapper.config.app import AppSettings
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.json_types import JsonValue
from snapper.core.process_config import PROCESS_CONFIG_PREFIX
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.data.futures_spec_refresh import futures_refresh_scope
from snapper.data.futures_spec_refresh import futures_spec_observation_times
from snapper.data.futures_spec_refresh import futures_spec_refresh_lease
from snapper.data.futures_spec_refresh import known_futures_spec_ids
from snapper.data.repository import Repository

_FEED_SETTING: Final = f"{PROCESS_CONFIG_PREFIX}kraken_futures_feed_publisher"
_REFRESH_AGE: Final = timedelta(hours=6)
_WARN_AGE: Final = timedelta(hours=9)
_CHECK_SECONDS: Final = 3600
_RETRY_SECONDS: Final = 900
_TIMEOUT_SECONDS: Final = 120


def _feed_symbols(feed: JsonValue, settings: AppSettings) -> frozenset[str]:
    """Resolve an enabled publisher's configured symbol scope."""
    if feed is not None and (not isinstance(feed, dict) or feed.get("enabled", True) is not True):
        return frozenset()
    params = feed.get("parameters") if isinstance(feed, dict) else None
    symbols = params.get("symbols") if isinstance(params, dict) else None
    if isinstance(symbols, list):
        return frozenset(symbol for symbol in symbols if isinstance(symbol, str) and symbol)
    return frozenset(settings.instruments.get(ExchangeEnum.KRAKEN_FUTURES, ()))


async def _instrument_ids(
    repository: Repository, symbols: frozenset[str], held: frozenset[str], now: datetime
) -> tuple[frozenset[str], int]:
    """Resolve configured contracts while retaining positions outside the feed allowlist."""
    ids = set(held)
    if "*" in symbols:
        ids.update(await known_futures_spec_ids(repository))
    missing = 0
    for symbol in sorted(symbols - {"*"}):
        instrument_id = await repository.get_instrument_public_id_by_symbol(
            symbol, ExchangeEnum.KRAKEN_FUTURES, now
        )
        if instrument_id is None:
            missing += 1
        else:
            ids.add(instrument_id)
    return frozenset(ids), missing


def _overdue(
    ids: frozenset[str], observed: dict[str, datetime | None], now: datetime, age: timedelta
) -> frozenset[str]:
    """Require a recent effective observation for each contract independently."""
    return frozenset(
        instrument_id
        for instrument_id in ids
        if (stamp := observed.get(instrument_id)) is None or not now - age < stamp <= now
    )


async def _refresh_cycle(
    repository: Repository, settings: AppSettings, settings_service: SettingsService
) -> None:
    """Refresh only due contracts and fail the attempt if any evidence remains missing."""
    live, held = await futures_refresh_scope(repository)
    feed = await settings_service.get_setting_fresh(_FEED_SETTING)
    symbols = _feed_symbols(feed, settings)
    if live:
        symbols = symbols.union(KEEPER_CONTRACTS)
    if not (symbols or held):
        return

    async with futures_spec_refresh_lease(repository) as acquired:
        if not acquired:
            return
        now = datetime.now(UTC)
        ids, unresolved = await _instrument_ids(repository, symbols, held, now)
        if not (ids or unresolved):
            return
        observed = await futures_spec_observation_times(repository, ids)
        due = _overdue(ids, observed, now, _REFRESH_AGE)
        if late := _overdue(ids, observed, now, _WARN_AGE):
            logger.warning("Kraken Futures spec observations overdue for {} contracts", len(late))
        if due:
            updater = KrakenFuturesSymbolUpdaterService(update_threshold_hours=6, force=False)
            await updater.refresh_known_specs(due)
            fresh_times = await futures_spec_observation_times(repository, due)
            unresolved += len(_overdue(due, fresh_times, datetime.now(UTC), _REFRESH_AGE))
        if unresolved:
            logger.warning(
                "Kraken Futures spec refresh incomplete: {} known contracts, {} still unresolved",
                len(ids),
                unresolved,
            )
            raise RuntimeError("Kraken Futures contract evidence is still incomplete")


async def _keep_futures_specs_fresh(
    repository: Repository, settings: AppSettings, settings_service: SettingsService
) -> None:
    """Check immediately, then sleep for the normal or retry interval."""
    while True:
        delay = _CHECK_SECONDS
        try:
            async with asyncio.timeout(_TIMEOUT_SECONDS):
                await _refresh_cycle(repository, settings, settings_service)
        except Exception as exc:
            logger.warning("Kraken Futures spec refresh failed; will retry: {}", type(exc).__name__)
            delay = _RETRY_SECONDS
        await asyncio.sleep(delay)


@asynccontextmanager
async def futures_spec_refresh_lifespan(
    repository: Repository, settings: AppSettings, settings_service: SettingsService
) -> AsyncIterator[None]:
    """Own the due Futures refresh task for the API coordinator's lifespan.

    Args:
        repository: Application repository used to read scope and observation times.
        settings: API process profile and fallback feed configuration.
        settings_service: Settings reader for the latest Futures feed scope.

    Yields:
        Control while the API is serving, with the refresh task active only on its owner.
    """
    if (
        settings.server_api_only
        or settings.coordinator_instance_id != 0
        or settings.process_autostart_profile
        not in (ProcessAutostartProfileEnum.ALL, ProcessAutostartProfileEnum.API)
    ):
        yield
        return
    task = asyncio.create_task(
        _keep_futures_specs_fresh(repository, settings, settings_service),
        name="kraken-futures-spec-refresh",
    )
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
