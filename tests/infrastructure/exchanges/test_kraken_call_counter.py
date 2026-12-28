"""Check the estimate of Kraken's call counter against the limits that Kraken documents."""

import ccxt
import pytest
from kraken.exceptions import KrakenApiLimitExceededError
from loguru import logger

from snapper.infrastructure.exchanges import kraken_call_counter
from snapper.infrastructure.exchanges.kraken_call_counter import ACCOUNT_READING
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import CallLimit
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from snapper.infrastructure.exchanges.kraken_call_counter import call_limit
from snapper.infrastructure.exchanges.kraken_call_counter import is_call_limit_refusal

_LOWEST = STARTER
"""The real limits. The test suite replaces the name in its module, not this value."""


class _Clock:
    """Monotonic time that a test moves by hand."""

    def __init__(self) -> None:
        """Start somewhere above zero, as a real monotonic clock does."""
        self.now = 1000.0

    def __call__(self) -> float:
        """Return the present time in seconds."""
        return self.now


@pytest.fixture
def clock() -> _Clock:
    """Provide a clock that stands still."""
    return _Clock()


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        ("intermediate", CallLimit(maximum=20, fall_per_second=0.5, history_points=4)),
        ("pro", CallLimit(maximum=20, fall_per_second=1, history_points=4)),
    ],
)
def test_confirmed_levels_have_the_limits_that_kraken_names(
    level: str, expected: CallLimit
) -> None:
    """Use the higher of the two documented history costs for a confirmed level.

    Given: One of the two levels that both Kraken pages describe.
    When: Its limits are looked up.
    Then: Maximum and fall agree with both pages, and a history request costs 4 points.
    """
    assert call_limit(level) == expected


@pytest.mark.parametrize(("level", "warnings"), [(None, 0), ("starter", 0), ("Pro", 1), ("", 1)])
def test_unconfirmed_level_counts_as_the_lowest(
    monkeypatch: pytest.MonkeyPatch, level: str | None, warnings: int
) -> None:
    """Use limits that are enough for the lowest level while nobody has confirmed one.

    Given: No level, the lowest level by its name, or a text that names no level.
    When: The limits are looked up.
    Then: They are those of the lowest level, and only the text without a meaning is reported.
    """
    monkeypatch.setattr(kraken_call_counter, "STARTER", _LOWEST)
    messages: list[str] = []
    sink = logger.add(messages.append, format="{message}")
    try:
        assert call_limit(level) == CallLimit(15, 0.33, 3)
    finally:
        logger.remove(sink)
    assert len(messages) == warnings


@pytest.mark.parametrize(
    ("operation", "points"),
    [
        ("privatePostOpenOrders", 1),
        ("privatePostBalance", 1),
        ("find_order_by_client_id_open", 1),
        ("find_order_by_client_id_closed", 3),
        ("native_find_order_by_client_id_closed", 3),
        ("privatePostClosedOrders", 3),
        ("privatePostLedgers", 3),
    ],
)
def test_history_requests_cost_more(operation: str, points: int) -> None:
    """Charge the reads of the account history more than any other read.

    Given: The operation names of the Kraken client.
    When: Their points are looked up at the lowest level.
    Then: Ledger and closed orders cost 3 points, every other read costs 1.
    """
    assert _LOWEST.points(operation) == points


@pytest.mark.parametrize(
    ("level", "kraken"),
    [
        ("starter", CallLimit(15, 0.33, 2)),
        ("starter", CallLimit(20, 0.5, 4)),
        ("intermediate", CallLimit(20, 0.5, 2)),
        ("intermediate", CallLimit(20, 0.5, 4)),
        ("pro", CallLimit(20, 1, 2)),
        ("pro", CallLimit(20, 1, 4)),
    ],
)
@pytest.mark.parametrize(
    "series",
    [
        ("privatePostLedgers",),
        ("find_order_by_client_id_open", "find_order_by_client_id_closed"),
        ("privatePostBalance", "privatePostTradeBalance", "privatePostLedgers"),
    ],
)
def test_estimate_is_enough_for_both_pages_of_kraken(
    monkeypatch: pytest.MonkeyPatch,
    clock: _Clock,
    level: str,
    kraken: CallLimit,
    series: tuple[str, ...],
) -> None:
    """Keep the real counter below its maximum, whichever page of Kraken is right.

    Given: Kraken's own counter as its developer guide (2 points for the history) or its
        support page (4 points) describes it. The support page starts at the second level.
    When: A thousand requests go out as early as the estimate allows, with a long rest before
        every hundredth one. An order reads the account after every seventh one.
    Then: The three points for requests that nobody counts stay free the whole time.
    """
    monkeypatch.setattr(kraken_call_counter, "STARTER", _LOWEST)
    limit = call_limit(level)
    counter = KrakenCallCounter(limit, clock)
    real = 0.0

    def send(operation: str, ceiling: float, rest: float = 0) -> None:
        """Wait as the client does, and let Kraken count the request."""
        nonlocal real
        clock.now += rest
        wait = counter.seconds_until_room(limit.points(operation), ceiling)
        clock.now += wait
        counter.add(limit.points(operation))
        real = max(0.0, real - (rest + wait) * kraken.fall_per_second)
        real += kraken.points(operation)
        assert real <= kraken.maximum - 3 + 1e-6

    for number in range(1000):
        rest = 600 if number % 100 == 0 else 0
        send(series[number % len(series)], limit.read_ceiling, rest)
        if number % 7 == 0:
            for _ in range(ACCOUNT_READING):
                send("privatePostOpenOrders", limit.order_ceiling)


def test_background_reads_leave_room_for_one_account_reading() -> None:
    """Keep points free for an order, and a few more for requests that nobody counts.

    Given: The limits of the lowest level.
    When: The two ceilings are compared.
    Then: Three uncounted points lie above an order's ceiling, and one account reading fits
        between the ceiling of other reads and that of an order.
    """
    assert _LOWEST.order_ceiling == 12
    assert _LOWEST.order_ceiling - _LOWEST.read_ceiling == ACCOUNT_READING


def test_counter_starts_as_full_as_a_restart_may_leave_it(clock: _Clock) -> None:
    """Assume that an earlier process has just used all points of the background reads.

    Given: A new counter, and a Kraken counter that kept its value over the restart.
    When: An order's reads and a background read look for room at once.
    Then: The order's reads fit, and the background read waits three seconds.
    """
    counter = KrakenCallCounter(_LOWEST, clock)
    assert counter.level == _LOWEST.read_ceiling
    assert counter.seconds_until_room(ACCOUNT_READING, _LOWEST.order_ceiling) == 0
    assert counter.seconds_until_room(1, _LOWEST.read_ceiling) == pytest.approx(1 / 0.33)


def test_counter_falls_with_time_and_never_below_zero(clock: _Clock) -> None:
    """Follow the counter down as Kraken does.

    Given: A counter at nine points that loses a third of a point each second.
    When: Ten seconds pass, and then ten minutes.
    Then: It has lost 3.3 points, and later it stands at zero.
    """
    counter = KrakenCallCounter(_LOWEST, clock)
    clock.now += 10
    assert counter.level == pytest.approx(9 - 3.3)
    clock.now += 600
    assert counter.level == 0


def test_request_fits_after_exactly_the_announced_wait(clock: _Clock) -> None:
    """Announce a wait that is long enough, so that nobody has to wait twice.

    Given: A counter so full that a request has to wait.
    When: Exactly the announced time passes.
    Then: The request fits, and once it is counted the counter stands at its ceiling.
    """
    counter = KrakenCallCounter(_LOWEST, clock)
    clock.now += counter.seconds_until_room(2, _LOWEST.read_ceiling)
    assert counter.seconds_until_room(2, _LOWEST.read_ceiling) == 0
    counter.add(2)
    assert counter.level == pytest.approx(_LOWEST.read_ceiling)


def test_refusal_fills_the_counter_but_never_stops_an_order(clock: _Clock) -> None:
    """Believe Kraken when it refuses a request, except for requests that cost nothing.

    Given: A counter that the estimate takes for empty.
    When: Kraken refuses a request twice because of too many calls.
    Then: Reads wait until there is room again, and an order still goes out at once.
    """
    counter = KrakenCallCounter(_LOWEST, clock)
    clock.now += 600
    counter.fill()
    counter.fill()
    assert counter.level == _LOWEST.maximum
    assert counter.seconds_until_room(1, _LOWEST.order_ceiling) == pytest.approx(4 / 0.33)
    assert counter.seconds_until_room(0, _LOWEST.order_ceiling) == 0


@pytest.mark.parametrize(
    ("error", "refused"),
    [
        (None, False),
        (TimeoutError("slow"), False),
        (ccxt.DDoSProtection('kraken {"error":["EAPI:Rate limit exceeded"]}'), True),
        (KrakenApiLimitExceededError("EAPI:Rate limit exceeded"), True),
        (ccxt.DDoSProtection('kraken {"error":["EOrder:Rate limit exceeded"]}'), False),
    ],
)
def test_only_the_call_counter_counts_as_a_refusal(
    error: BaseException | None, refused: bool
) -> None:
    """Tell the call counter from the separate limit on orders.

    Given: No error, another error, or a refusal in the words of either limit.
    When: The outcome of a request is classified.
    Then: Only the full call counter counts, whichever library reported it.
    """
    assert is_call_limit_refusal(error) is refused
