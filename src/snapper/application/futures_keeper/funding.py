"""Read the funding of the keeper's live rounds from Kraken, apart from the loop.

Kraken books the funding of an open position at every full hour. Shortly after it this task
reads the account log again, for every round that was open. The first full hour after the end
of a round brings its last reading, because nothing can follow after that.

The loop doesn't know this task, and no order waits for it. It has its own connection, its
own time limits and its own table, and it only reads at Kraken. If it fails, a number comes
later, and nothing else happens.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Protocol

from loguru import logger

from snapper.application.futures_keeper.database import DATABASE_PATIENCE
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import read_rounds
from snapper.data.futures_keeper_funding_store import load_round_fundings
from snapper.data.futures_keeper_funding_store import store_round_funding
from snapper.data.futures_target_keeper_store import KeeperRepository
from snapper.data.futures_target_keeper_store import load_wallet_records
from snapper.infrastructure.exchanges.kraken_futures_funding_log import BOOKING_DELAY
from snapper.infrastructure.exchanges.kraken_futures_funding_log import full_hour_from
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import HistoryAccessDeniedError
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import read_round_funding

PAUSE: Final[float] = 60.0
"""Seconds between two passes. One pass reads one round, so Kraken's history budget lasts."""

READ_FOR: Final[timedelta] = timedelta(days=14)
"""How long after its end a round is still read. What is missing then stays missing."""

LONGEST_ROUND: Final[timedelta] = timedelta(days=14)
"""The journal is found by the day on which a round began, which can be so long before its end."""

RETRY_AFTER: Final[timedelta] = timedelta(minutes=10)
"""Wait after a failed reading. It doubles with every further failure, five times at most."""

_HOUR: Final[timedelta] = timedelta(hours=1)
_MAX_DOUBLINGS: Final[int] = 5


class FundingSource(Protocol):
    """Whoever can read the funding of one round."""

    async def __call__(self, round_: KeeperRound, now: datetime) -> RoundFunding | None:
        """Read what Kraken has booked for a round so far.

        Args:
            round_: The live round.
            now: Our clock before the first request.

        Returns:
            The reading, or None when nothing could be read.
        """
        ...


@dataclass(frozen=True, slots=True)
class KrakenFundingSource:
    """Reads the account log with the key of the running executor.

    Attributes:
        credential: The executor's key and its environment.
        read_account: Returns the account that the executor proved at its start, or None.
    """

    credential: KrakenHistoryCredential
    read_account: Callable[[], Awaitable[str | None]]

    async def __call__(self, round_: KeeperRound, now: datetime) -> RoundFunding | None:
        """Read what Kraken has booked for a round so far.

        Args:
            round_: The live round.
            now: Our clock before the first request.

        Returns:
            The reading, or None when nothing could be read or the account isn't proven yet.
        """
        account = await self.read_account()
        if account is None:
            logger.info("Futures funding: the executor hasn't proved its Kraken account yet")
            return None
        return await read_round_funding(round_, account, self.credential, now)


def next_reading(round_: KeeperRound, stored: RoundFunding | None) -> datetime | None:
    """Return when the funding of a round has to be read next.

    An open round is read after every full hour. A finished one is read after the first full
    hour that follows its end. If something is still missing then, the waits grow, because a
    late booking becomes less and less likely.

    Args:
        round_: The live round.
        stored: Its last proven reading, or None without one.

    Returns:
        The time, which can be long ago, or None when nothing is left to read.
    """
    if stored is not None and stored.verdict.status == "complete":
        return None
    if not any(state.executed for state in round_.openings):
        return None
    finished = round_.finished_at
    last = round_.openings[0].sent_at if stored is None else stored.observed_at
    if finished is None or last < full_hour_from(finished) + BOOKING_DELAY:
        return full_hour_from(last) + BOOKING_DELAY
    return last + max(_HOUR, last - finished)


class KeeperFundingReader:
    """Keeps the funding of one wallet's live rounds up to date."""

    def __init__(
        self,
        repository: KeeperRepository,
        wallet_public_id: str,
        source: FundingSource,
        clock: Callable[[], datetime],
    ) -> None:
        """Remember where to read and write.

        Args:
            repository: Database of the keeper's journal and of the readings.
            wallet_public_id: Wallet of the futures account.
            source: Reads one round at Kraken.
            clock: Our clock.
        """
        self._repository = repository
        self._wallet = wallet_public_id
        self._source = source
        self._clock = clock
        self._failures: dict[str, tuple[int, datetime]] = {}
        self._end = asyncio.Event()

    async def run(self) -> None:
        """Make one pass after the other until the task is cancelled or :meth:`stop` is called.

        No error leaves this method, because it would end the executor as well.
        """
        while not self._end.is_set():
            try:
                await self.make_pass()
            except Exception as error:
                logger.warning("Futures funding: a pass failed: {}", type(error).__name__)
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(PAUSE):
                    await self._end.wait()

    def stop(self) -> None:
        """End the task after the current pass."""
        self._end.set()

    async def make_pass(self) -> None:
        """Read the one round that has waited longest, if any is due."""
        now = self._clock()
        async with asyncio.timeout(DATABASE_PATIENCE):
            since = (now - READ_FOR - LONGEST_ROUND).date()
            records = await load_wallet_records(self._repository, [self._wallet], since, "live")
            rounds = {
                item.first.client_order_id: item
                for scope, listed in records.items()
                if scope.instrument in KEEPER_CONTRACTS
                for item in read_rounds(listed)
            }
            stored = await load_round_fundings(self._repository, rounds)
        due = self._due(rounds, stored, now)
        if due is None:
            return
        try:
            is_stored = await self._read(rounds[due], stored.get(due), now)
        except Exception as error:
            logger.warning("Futures funding: round {} failed: {}", due, type(error).__name__)
            is_stored = False
        if is_stored:
            self._failures.pop(due, None)
        else:
            count = self._failures.get(due, (0, now))[0]
            wait = RETRY_AFTER * 2 ** min(count, _MAX_DOUBLINGS)
            self._failures[due] = (count + 1, self._clock() + wait)

    def _due(
        self,
        rounds: Mapping[str, KeeperRound],
        stored: Mapping[str, RoundFunding],
        now: datetime,
    ) -> str | None:
        """Return the round that has waited longest, or None if none has to be read now."""
        found: list[tuple[datetime, str]] = []
        for round_id, round_ in rounds.items():
            moment = next_reading(round_, stored.get(round_id))
            finished = round_.finished_at
            if moment is None or (finished is not None and now - finished > READ_FOR):
                continue
            failure = self._failures.get(round_id)
            if moment <= now and (failure is None or failure[1] <= now):
                found.append((moment, round_id))
        return min(found)[1] if found else None

    async def _read(self, round_: KeeperRound, earlier: RoundFunding | None, now: datetime) -> bool:
        """Read one round and store what is proven. Return False if nothing was."""
        round_id = round_.first.client_order_id
        try:
            reading = await self._source(round_, now)
        except HistoryAccessDeniedError:
            logger.warning("Futures funding: Kraken refuses this key to read the account history")
            return False
        if reading is None:
            return False
        verdict = reading.verdict
        logger.info("Futures funding: round {} is {} {}", round_id, verdict.status, verdict.reason)
        if earlier is not None and not reading.may_replace(earlier):
            logger.warning("Futures funding: round {} keeps what was proven before", round_id)
            return False
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await store_round_funding(self._repository, reading, earlier)
