"""Claim both legs through the real Kraken connector at its real request spacing."""

import asyncio
import base64
import contextlib
import time
from collections.abc import Iterator
from datetime import datetime
from datetime import timedelta
from typing import Final

import ccxt
import pytest

from snapper.application.oneshot_roundtrip import venue
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade import live_loss_account
from snapper.application.trade.live_loss_account import READ_DEADLINE
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import read_account
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.test_venue import _filled_buy
from tests.application.oneshot_roundtrip.test_venue import _forget_buy_probe
from tests.application.oneshot_roundtrip.test_venue import _loaded_revision

_SPEED: Final = 20
"""Every pause and time limit in this module is this many times shorter than in production."""
_ROUND_TRIP_S: Final = 0.15


def _ledger_entry(asset: str, amount: str, fee: str) -> JsonObject:
    """Return one side of the buy as Kraken books it."""
    return {
        "refid": "trade",
        "type": "trade",
        "subtype": "",
        "aclass": "currency",
        "time": 1.0,
        "asset": asset,
        "amount": amount,
        "fee": fee,
        "balance": "1",
    }


_ANSWERS: Final[dict[str, JsonObject]] = {
    "OpenOrders": {"open": {}},
    "OpenPositions": {},
    "Balance": {"ZEUR": "100.0000", "XXBT": "0.0000600000"},
    "TradeBalance": dict.fromkeys(("eb", "tb", "m", "n", "c", "v", "e", "mf"), "0.0000"),
    "QueryOrders": {
        "venue-buy": {
            "status": "closed",
            "vol": "0.00006000",
            "vol_exec": "0.00006000",
            "trades": ["trade"],
        }
    },
    "QueryTrades": {
        "trade": {"ordertxid": "venue-buy", "vol": "0.00006000", "ledgers": ["base", "quote"]}
    },
    "QueryLedgers": {
        "base": _ledger_entry("XXBT", "0.00006000", "0"),
        "quote": _ledger_entry("ZEUR", "-5.0000", "0.0400"),
    },
}


class _Clock:
    """Fixture time that starts with the test and runs as fast as its pauses are short."""

    def __init__(self) -> None:
        """Start at the fixture instant after the buy was proven."""
        self._loop = asyncio.get_running_loop()
        self._started = self._loop.time()

    def __call__(self) -> datetime:
        """Return the current fixture time."""
        return NOW + timedelta(seconds=6 + (self._loop.time() - self._started) * _SPEED)

    async def sleep(self, seconds: float) -> None:
        """Pause for a production interval."""
        await asyncio.sleep(max(0.0, seconds) / _SPEED)


@pytest.fixture
def connector(monkeypatch: pytest.MonkeyPatch) -> Iterator[KrakenExchangeClient]:
    """Yield the real connector with its own spacing, sped up, and a faked HTTP exchange."""

    def answer(self: ccxt.Exchange, url: str, *_: object) -> JsonObject:
        """Answer one signed private request after a short round trip."""
        del self
        time.sleep(_ROUND_TRIP_S / _SPEED)
        return {"error": [], "result": _ANSWERS[url.rsplit("/", 1)[1]]}

    monkeypatch.setattr(ccxt.Exchange, "fetch", answer)
    for module, name in (
        (venue, "_ACCOUNT_READ_LIMIT"),
        (venue, "_FEE_READ_LIMIT"),
        (live_loss_account, "_PAUSE_SECONDS"),
    ):
        monkeypatch.setattr(module, name, getattr(module, name) / _SPEED)
    client = KrakenExchangeClient("key", base64.b64encode(b"secret").decode())
    client._get_ledger_ccxt_client().rateLimit /= _SPEED
    yield client
    client._shutdown_rest_pool()


async def _sample_losses(client: KrakenExchangeClient, clock: _Clock) -> None:
    """Read the account every 20 seconds within 15 seconds, as the loss guard does."""
    while True:
        started = clock()
        deadline = asyncio.get_running_loop().time() + READ_DEADLINE.total_seconds() / _SPEED
        with contextlib.suppress(TimeoutError):
            await read_account(client, PatientReader(client.private_rest_busy, deadline))
        await clock.sleep(20 - (clock() - started).total_seconds())


async def _collect_evidence(
    repo: SQLAlchemyRepository,
    client: KrakenExchangeClient,
    revision: CredentialVersion,
    clock: _Clock,
) -> None:
    """Refresh the private evidence every second, as the executor does."""
    while True:
        await refresh_venue_evidence(repo, client, revision, clock())
        await clock.sleep(1)


async def _claim_within(
    seconds: int,
    repo: SQLAlchemyRepository,
    client: KrakenExchangeClient,
    revision: CredentialVersion,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Poll every second beside the other readers and require the next claim in time."""
    clock = _Clock()
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", clock)
    readers = [
        asyncio.create_task(_sample_losses(client, clock)),
        asyncio.create_task(_collect_evidence(repo, client, revision, clock)),
    ]
    try:
        async with asyncio.timeout(seconds / _SPEED):
            while (
                result := await advance_oneshot(repo, request(Poll(now=clock())))
            ).envelope is None:
                assert result.outcome is None, result.open_incident
                await clock.sleep(1)
    finally:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)


async def test_buy_is_claimed_beside_the_loss_guard(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The entry gets its account read although another reader shares the connection.

    Given: A scope that is ready to buy but has no private account read yet, and
        a loss guard that reads the same account all the time.
    When: The strategy polls and the executor answers through the real connector.
    Then: The buy is claimed within a minute.
    """
    await _forget_buy_probe(repo)
    await _claim_within(60, repo, connector, await _loaded_revision(repo), monkeypatch)


async def test_sell_is_claimed_well_before_its_deadline(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The exit proves its fees and the account long before the exit deadline.

    Given: A filled buy without any private evidence, and a loss guard that
        reads the same account all the time.
    When: The executor verifies the fees and reads the account through the real
        connector, three seconds between two requests.
    Then: The sell is claimed within two of its three minutes.
    """
    leg = await _filled_buy(repo)
    await _claim_within(120, repo, connector, leg.revision, monkeypatch)
