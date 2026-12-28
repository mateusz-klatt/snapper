"""Estimate how full Kraken's call counter is for one Spot API key.

Kraken keeps a counter for each API key. A private request adds points, and the
counter falls all the time. Above its maximum Kraken refuses the key for a few
seconds. Orders and cancels have a limit of their own and add nothing here.

The numbers depend on the account's level. Kraken describes them on two pages,
which disagreed on 28 December 2026:

- https://docs.kraken.com/exchange/guides/rest/ratelimits lists the levels
  starter (maximum 15, minus 0.33 a second), intermediate (20, minus 0.5) and
  pro (20, minus 1). A request for the account history adds 2 points.
- https://support.kraken.com/articles/206548367-what-are-the-api-rate-limits-
  lists two levels, with the numbers of intermediate and pro. A request for the
  account history adds 4 points.

Every other read adds 1 point on both pages. For a confirmed level Snapper uses
the 4 points. Until somebody has confirmed one for the wallet, nobody knows which
page is right, so the estimate has to be enough for the lowest level of both. It
uses the starter limits with 3 points for the history. That is more than the
first page says. If the second page is right, the real counter stays below four
thirds of the estimate, because it also falls faster. So it reaches at most 16 of
its 20 points. A Kraken with the starter limits and 4 points would refuse some
reads, but neither page describes that.

The estimate knows only the requests of its own client. The token requests of
private WebSockets, other processes with the same key and operator scripts are
missing. A few points stay free for them, which guarantees nothing. When Kraken
refuses a request because of too many calls, the estimate takes the counter as
full, so the next reads wait.
"""

from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from time import monotonic
from types import MappingProxyType
from typing import Final

from kraken.exceptions import KrakenApiLimitExceededError
from loguru import logger

ACCOUNT_READING: Final[int] = 3
"""Points of one account reading: open orders, balances and margin positions."""

_UNCOUNTED: Final[int] = 3
"""Points that stay free for requests outside the estimate."""

_ROUNDING: Final[float] = 1e-6

_HISTORY_OPERATIONS: Final[frozenset[str]] = frozenset(
    {
        "privatePostLedgers",
        "privatePostClosedOrders",
        "find_order_by_client_id_closed",
        "native_find_order_by_client_id_closed",
    }
)


@dataclass(frozen=True, slots=True)
class CallLimit:
    """What Kraken allows one API key.

    Attributes:
        maximum: Points above which Kraken refuses the key.
        fall_per_second: Points that the counter loses each second.
        history_points: What a request for the account history adds.
    """

    maximum: float
    fall_per_second: float
    history_points: int

    @property
    def order_ceiling(self) -> float:
        """Return the highest estimate that a read for an order may leave behind.

        Returns:
            Points.
        """
        return self.maximum - _UNCOUNTED

    @property
    def read_ceiling(self) -> float:
        """Return the highest estimate that any other read may leave behind.

        The account reading for an order therefore always finds room.

        Returns:
            Points.
        """
        return self.order_ceiling - ACCOUNT_READING

    def points(self, operation: str) -> int:
        """Return what one private read adds to the counter.

        Args:
            operation: Operation name of the Kraken client.

        Returns:
            Points of the read.
        """
        return self.history_points if operation in _HISTORY_OPERATIONS else 1


STARTER: Final[CallLimit] = CallLimit(maximum=15, fall_per_second=0.33, history_points=3)
_CONFIRMED: Final[Mapping[str, CallLimit]] = MappingProxyType(
    {
        "intermediate": CallLimit(maximum=20, fall_per_second=0.5, history_points=4),
        "pro": CallLimit(maximum=20, fall_per_second=1, history_points=4),
    }
)


def call_limit(level: str | None) -> CallLimit:
    """Return the limits of an account.

    Args:
        level: Confirmed Kraken level of the account, or None if nobody has confirmed one.

    Returns:
        Its limits, or careful ones for the lowest level when the level is unknown.
    """
    limit = _CONFIRMED.get(level or "")
    if limit is None and level not in (None, "starter"):
        logger.warning("Kraken API level {!r} is not known, counting as starter", level)
    return limit or STARTER


def is_call_limit_refusal(error: BaseException | None) -> bool:
    """Tell whether Kraken refused a request because the counter was full.

    Kraken refuses too many orders on one pair with ``EOrder:Rate limit
    exceeded``. That limit is a different one.

    Args:
        error: Outcome of the request, if it failed.

    Returns:
        Whether the counter was the reason.
    """
    return isinstance(error, KrakenApiLimitExceededError) or (
        error is not None and "EAPI:Rate limit exceeded" in str(error)
    )


class KrakenCallCounter:
    """The estimated counter of one API key, used from one event loop."""

    def __init__(self, limit: CallLimit, clock: Callable[[], float] = monotonic) -> None:
        """Start as full as the background reads of an earlier process may have left it.

        Args:
            limit: What Kraken allows the key.
            clock: Monotonic time in seconds.
        """
        self.limit = limit
        self._clock = clock
        self._level = limit.read_ceiling
        self._updated = clock()

    @property
    def level(self) -> float:
        """Return the present estimate.

        Returns:
            Points, never below zero.
        """
        now = self._clock()
        fallen = (now - self._updated) * self.limit.fall_per_second
        self._level = max(0.0, self._level - fallen)
        self._updated = now
        return self._level

    def seconds_until_room(self, points: int, ceiling: float) -> float:
        """Return how long the counter has to fall until a request fits below a ceiling.

        Args:
            points: What the request adds. A request without points always fits.
            ceiling: Highest estimate allowed after it.

        Returns:
            Seconds to wait, zero when the request fits now.
        """
        excess = self.level + points - ceiling
        return excess / self.limit.fall_per_second if points and excess > _ROUNDING else 0.0

    def add(self, points: int) -> None:
        """Count a request that goes out now.

        Args:
            points: What it adds.
        """
        self._level = self.level + points

    def fill(self) -> None:
        """Take the counter as full, because Kraken just said so."""
        self._level = max(self.level, self.limit.maximum)
