"""Bounded lock-timeout retry for historical candle batch writes.

Historical writers (the Polygon CSV loader and the synthesized candle
backfill) run as host cron jobs next to the live feed and the partition
maintenance jobs. Their batch upserts can lose a PostgreSQL lock race and fail
with SQLSTATE ``55P03`` (``lock_not_available``), which aborted the whole run.

``upsert_candles_with_lock_retry`` retries only that failure, only while the
connection is intact, and only for batches written in a transaction owned by
``Repository.upsert_candles`` (called without a session), so a failed attempt
is rolled back before the next one. Every other failure, and the last lock
timeout, propagates unchanged.

Each backoff is jittered to between half and one and a half times its nominal
delay, so concurrent writers that lose the same lock race do not retry in
lockstep. The bounds keep the worst-case total wait under three seconds.
"""

from asyncio import sleep
from random import random

from sqlalchemy.exc import DBAPIError

from snapper.data.repository import Repository
from snapper.data.repository_types import CandleUpsertRow

CANDLE_LOCK_RETRY_DELAYS_S = (0.25, 0.5, 1.0)
CANDLE_LOCK_RETRY_JITTER = 0.5
LOCK_NOT_AVAILABLE_SQLSTATE = "55P03"


def is_retryable_lock_timeout(error: DBAPIError) -> bool:
    """Return whether a database error is a lock timeout safe to retry.

    Args:
        error: Wrapped driver error raised by the repository.

    Returns:
        ``True`` when the driver reported ``55P03`` on a still-valid connection.
    """
    if error.connection_invalidated:
        return False
    return getattr(error.orig, "sqlstate", None) == LOCK_NOT_AVAILABLE_SQLSTATE


async def upsert_candles_with_lock_retry(
    repository: Repository, batch: list[CandleUpsertRow]
) -> int:
    """Retry a rolled-back candle lock timeout in a fresh owned transaction.

    The repository annotates rows while writing. Give each attempt its own
    copies so an abandoned transaction cannot change the next attempt's input.

    Args:
        repository: Repository providing one owned transaction per attempt.
        batch: Original batch with stable candle and provenance fields.

    Returns:
        The number of rows acknowledged by the committed attempt.

    Raises:
        DBAPIError: The failure is ineligible for retry or persists after backoff.
    """
    delays = iter(CANDLE_LOCK_RETRY_DELAYS_S)
    while True:
        try:
            return await repository.upsert_candles([row.copy() for row in batch])
        except DBAPIError as error:
            if not is_retryable_lock_timeout(error):
                raise
            delay = next(delays, None)
            if delay is None:
                raise
        await sleep(jittered_delay(delay))


def jittered_delay(delay: float) -> float:
    """Spread a nominal backoff uniformly around its value.

    Args:
        delay: Nominal backoff in seconds.

    Returns:
        A delay in ``[delay * (1 - jitter), delay * (1 + jitter))``.
    """
    return delay * (1 + CANDLE_LOCK_RETRY_JITTER * (2 * random() - 1))
