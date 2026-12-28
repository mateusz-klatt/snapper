"""Share the real Kraken connector between a run and the loss guard.

Its requests keep their real spacing and Kraken's lowest limit on requests.
"""

import asyncio
import base64
import contextlib
import itertools
import time
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from typing import Final

import ccxt
import pytest

from snapper.application.oneshot_roundtrip import venue
from snapper.application.oneshot_roundtrip import workflow
from snapper.application.oneshot_roundtrip.records import AdvanceResult
from snapper.application.oneshot_roundtrip.venue import keep_venue_evidence
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade import live_loss_account
from snapper.application.trade.live_loss_account import READ_DEADLINE
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import read_account
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_loss_risk import SAMPLE_INTERVAL
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.test_venue import _filled_buy
from tests.application.oneshot_roundtrip.test_venue import _forget_buy_probe
from tests.application.oneshot_roundtrip.test_venue import _loaded_revision

_SPEED: Final = 20
"""Every pause and time limit in this module is this many times shorter than in production.

Only the longest wait for a loss sample keeps its length, so a slow test machine
can't let a second round of one-shot reads go first.
"""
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
        (venue, "_LOOP_PAUSE"),
        (venue, "_ACCOUNT_READ_LIMIT"),
        (venue, "_FEE_READ_LIMIT"),
        (live_loss_account, "_PAUSE_SECONDS"),
    ):
        monkeypatch.setattr(module, name, getattr(module, name) / _SPEED)
    client = KrakenExchangeClient("key", base64.b64encode(b"secret").decode())
    client._get_ledger_ccxt_client().rateLimit /= _SPEED
    limit = replace(STARTER, fall_per_second=STARTER.fall_per_second * _SPEED)
    client._call_counter = KrakenCallCounter(limit)
    yield client
    client._shutdown_rest_pool()


class _Run:
    """The strategy's poll beside the two readers of the executor's private connection.

    Attributes:
        finished: Rounds of one-shot reads and complete loss samples, in order.
    """

    def __init__(
        self, repo: SQLAlchemyRepository, client: KrakenExchangeClient, revision: CredentialVersion
    ) -> None:
        """Start the fixture clock and share one connection."""
        self.finished: list[str] = []
        self._clock = _Clock()
        self._repo, self._client, self._revision = repo, client, revision

    async def poll(self, stop: Callable[[AdvanceResult], bool], seconds: int) -> None:
        """Poll every second until a condition holds, and check the order of the reads.

        Args:
            stop: Whether the result of a poll ends the run.
            seconds: Longest time for it, in production seconds.
        """
        async with self._readers(), asyncio.timeout(seconds / _SPEED):
            while not stop(
                result := await advance_oneshot(self._repo, request(Poll(now=self._clock())))
            ):
                assert result.outcome is None, result.open_incident
                await self._clock.sleep(1)
        assert ("round", "round") not in itertools.pairwise(self.finished)

    @contextlib.asynccontextmanager
    async def _readers(self) -> AsyncIterator[None]:
        """Read losses and evidence beside the enclosed block."""
        samples = self.finished.count
        readers = [
            asyncio.create_task(self._sample_losses()),
            asyncio.create_task(
                keep_venue_evidence(self._refresh, lambda: samples("sample"), lambda: True)
            ),
        ]
        try:
            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(workflow, "utc_now", self._clock)
                yield
        finally:
            for reader in readers:
                reader.cancel()
            await asyncio.gather(*readers, return_exceptions=True)

    async def _refresh(self) -> bool:
        """Look for due evidence and note a round of reads."""
        now = self._clock()
        asked = await refresh_venue_evidence(self._repo, self._client, self._revision, now)
        if asked:
            self.finished.append("round")
        return asked

    async def _sample_losses(self) -> None:
        """Read the account every 20 seconds within 15 seconds, as the loss guard does."""
        while True:
            started = self._clock()
            deadline = asyncio.get_running_loop().time() + READ_DEADLINE.total_seconds() / _SPEED
            reader = PatientReader(self._client.private_rest_busy, deadline)
            with contextlib.suppress(TimeoutError):
                await read_account(self._client, reader)
                self.finished.append("sample")
            await self._clock.sleep((SAMPLE_INTERVAL - (self._clock() - started)).total_seconds())


def _is_claimed(result: AdvanceResult) -> bool:
    """Return whether a poll committed a leg."""
    return result.envelope is not None


async def test_buy_is_claimed_beside_the_loss_guard(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient
) -> None:
    """The entry gets its account read although another reader shares the connection.

    Given: A scope that is ready to buy but has no private account read yet, and
        a loss guard that reads the same account all the time.
    When: The strategy polls and the executor answers through the real connector.
    Then: The buy is claimed within two minutes.
    """
    await _forget_buy_probe(repo)
    await _Run(repo, connector, await _loaded_revision(repo)).poll(_is_claimed, 120)


async def test_sell_is_claimed_well_before_its_deadline(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient
) -> None:
    """The exit proves its fees and the account long before the exit deadline.

    Given: A filled buy without any private evidence, and a loss guard that
        reads the same account all the time.
    When: The executor verifies the fees, lets the loss guard read, and then
        reads the account, three seconds between two requests.
    Then: The sell is claimed within three of its ten minutes.
    """
    leg = await _filled_buy(repo)
    await _Run(repo, connector, leg.revision).poll(_is_claimed, 180)


async def test_blocked_buy_leaves_the_loss_guard_its_samples(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run that waits to buy reads the account again only after the loss guard did.

    Entries stop on the whole wallet when the guard has no sample for two minutes.

    Given: A margin position that was opened outside Snapper blocks the buy, and
        every poll of the strategy asks for a new account read.
    When: The executor has read the account three times.
    Then: No buy is claimed, and the loss guard has a sample between any two reads.
    """
    foreign = {"pair": "XETHZEUR", "type": "buy", "vol": "0.10000000", "vol_closed": "0"}
    monkeypatch.setitem(_ANSWERS, "OpenPositions", {"foreign": foreign})
    await _forget_buy_probe(repo)
    run = _Run(repo, connector, await _loaded_revision(repo))
    await run.poll(lambda _: run.finished.count("round") == 3, 240)
    assert await journal(repo) is None


async def test_exit_without_fee_postings_leaves_the_loss_guard_its_samples(
    repo: SQLAlchemyRepository, connector: KrakenExchangeClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An exit that waits for its fee postings takes turns with the loss guard.

    Given: A filled buy whose ledger entries Kraken does not show yet.
    When: The executor has looked for them three times.
    Then: No sell is claimed, and the loss guard has a sample between any two looks.
    """
    monkeypatch.setitem(_ANSWERS, "QueryLedgers", {})
    leg = await _filled_buy(repo)
    run = _Run(repo, connector, leg.revision)
    await run.poll(lambda _: run.finished.count("round") == 3, 240)
    row = await journal(repo)
    assert row is not None and row.phase == "buy_filled"
