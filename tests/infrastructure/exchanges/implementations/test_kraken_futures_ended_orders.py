"""Time limit of a futures order, and what is known of one that Kraken no longer lists (#975)."""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import UUID

import pytest

from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)

type _Row = dict[str, object]

_MADE_AT = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
_CLIENT_ID = str(UUID(int=(int(_MADE_AT.timestamp() * 1000) << 80) | (7 << 76) | (2 << 62) | 1))
_NOT_FOUND: _Row = {"status": "notFound", "order": {}}
_MODULE = "snapper.infrastructure.exchanges.implementations.kraken_futures"


@pytest.fixture(autouse=True)
def _symbols() -> Iterator[None]:
    """Name the contracts without a database."""
    names = {"PF_XBTUSD": "BTC-USD-PERP", "PF_ETHUSD": "ETH-USD-PERP"}
    with (
        patch(f"{_MODULE}.kraken_futures_ws_to_native", side_effect=names.__getitem__),
        patch(f"{_MODULE}.native_to_kraken_futures_ws", return_value="PF_XBTUSD"),
    ):
        yield


def _client(
    *, listed: list[_Row] | None = None, fills: object = None, answer: _Row | None = None
) -> tuple[KrakenFuturesExchangeClient, MagicMock]:
    """Return a client together with the Kraken library that it asks."""
    client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    library = MagicMock()
    library.get_orders_status.return_value = {"orders": listed or []}
    library.get_fills.return_value = {"fills": [] if fills is None else fills}
    library.create_order.return_value = {"sendStatus": answer}
    client._trade_client = library
    return client, library


def _fill(number: int = 1, *, at: datetime | None = None, **changes: object) -> _Row:
    """Return a row of Kraken's list of fills, five seconds after the order by default."""
    time = at or _MADE_AT + timedelta(seconds=5)
    row: _Row = {
        "fill_id": f"fill-{number}",
        "order_id": "venue-1",
        "cliOrdId": _CLIENT_ID,
        "symbol": "PF_XBTUSD",
        "side": "sell",
        "size": 0.5,
        "price": 65000.0,
        "fillTime": time.isoformat(),
        "fillType": "taker",
    }
    return row | changes


def _others(count: int, oldest: datetime | None) -> list[_Row]:
    """Return fills of other orders, newest first, the last one at ``oldest``."""
    if oldest is None:
        return [
            _fill(number, order_id="other", cliOrdId="other", fillTime="?")
            for number in range(count)
        ]
    return [
        _fill(number, at=oldest + timedelta(minutes=number), order_id="other", cliOrdId="other")
        for number in reversed(range(count))
    ]


def _request(*, reduce_only: bool = False) -> ExchangeOrderRequest:
    """Return a market order."""
    return ExchangeOrderRequest(
        symbol="BTC-USD-PERP",
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=1.0,
        client_order_id=_CLIENT_ID,
        reduce_only=reduce_only,
    )


async def test_order_that_can_open_a_position_expires_after_thirty_seconds() -> None:
    """Give Kraken thirty seconds to accept an order that can open a position.

    Given: A market order that isn't reduce-only.
    When: It's sent.
    Then: It carries the time after which Kraken has to refuse it, in UTC.
    """
    client, library = _client(answer={"order_id": "venue-1", "status": "placed"})
    before = datetime.now(UTC)
    await client.create_order(_request())
    limit = library.create_order.call_args.kwargs["processBefore"]
    assert limit.endswith("Z")
    sent = datetime.fromisoformat(limit) - timedelta(seconds=30)
    assert before <= sent <= datetime.now(UTC)


async def test_closing_order_never_expires() -> None:
    """Send a closing order without a time limit.

    Given: A reduce-only order.
    When: It's sent.
    Then: It has no time limit, so a wrong clock can't keep the position open.
    """
    client, library = _client(answer={"order_id": "venue-1", "status": "placed"})
    await client.create_order(_request(reduce_only=True))
    sent = library.create_order.call_args.kwargs
    assert sent["reduceOnly"] is True
    assert "processBefore" not in sent


async def test_order_that_reached_kraken_too_late_is_refused() -> None:
    """Treat an expired order as refused, not as unknown.

    Given: Kraken's answer that it would process the order only after the time limit.
    When: The order is sent.
    Then: It counts as definitively refused.
    """
    client, _ = _client(answer={"order_id": "venue-1", "status": "wouldProcessAfterSpecifiedTime"})
    with pytest.raises(RuntimeError, match="definitively refused"):
        await client.create_order(_request())


@pytest.mark.parametrize("listed", [[], [_NOT_FOUND]], ids=["empty", "not-found"])
async def test_filled_order_is_still_found_after_kraken_stops_listing_it(
    listed: list[_Row],
) -> None:
    """Find an executed order by its fills.

    Given: An order that Kraken no longer lists, and its two fills among others.
    When: The order is looked up by its client ID.
    Then: It's found with what was filled, but not as finished, because the fills don't say
        how large it was.
    """
    client, library = _client(
        listed=listed, fills=[_fill(2, size=0.25), _fill(1), *_others(3, _MADE_AT)]
    )
    found = await client.find_order_by_client_id(_CLIENT_ID, "BTC-USD-PERP")
    assert found is not None
    assert (found.id, found.client_order_id, found.symbol) == (
        "venue-1",
        _CLIENT_ID,
        "BTC-USD-PERP",
    )
    assert (found.side, found.status) == (OrderSideEnum.SELL, ExchangeOrderStatusEnum.OPEN)
    assert (found.filled, found.amount, found.amount_is_order_size) == (0.75, 0.75, False)
    assert found.price is None and found.filled_reported
    library.get_orders_status.assert_called_once_with(cliOrdIds=[_CLIENT_ID])


@pytest.mark.parametrize(
    ("client_id", "count", "age_s", "known"),
    [
        (_CLIENT_ID, 99, -60, True),
        (_CLIENT_ID, 100, 30, True),
        (_CLIENT_ID, 100, 29, False),
        (_CLIENT_ID, 100, None, False),
        ("signal-1", 99, 30, True),
        ("signal-1", 100, 30, False),
        ("0a5d1c1e-6f0b-4c43-9a53-0f6f3b1f7a10", 100, 30, False),
    ],
    ids=["all-fills", "old-enough", "too-new", "no-times", "short-list", "foreign-id", "uuid-4"],
)
async def test_order_counts_as_absent_only_if_its_fills_would_be_in_the_list(
    client_id: str, count: int, age_s: int | None, known: bool
) -> None:
    """Believe that nothing was executed only if the list of fills reaches back far enough.

    Given: An order that Kraken doesn't list, and a list of fills of other orders.
    When: The order is looked up by its client ID.
    Then: It's absent if the list has every fill of the account, or starts at least thirty
        seconds before the order was made. Otherwise the lookup fails.
    """
    oldest = None if age_s is None else _MADE_AT - timedelta(seconds=age_s)
    client, _ = _client(fills=_others(count, oldest))
    if known:
        assert await client.find_order_by_client_id(client_id) is None
        return
    with pytest.raises(RuntimeError, match="reach back"):
        await client.find_order_by_client_id(client_id)


@pytest.mark.parametrize(
    ("fills", "message"),
    [
        ("none", "without a usable list"),
        ([_fill(), "row"], "without a usable list"),
        ([_fill(fill_id=None)], "false match"),
        ([_fill(1), _fill(2, order_id="venue-2")], "false match"),
        ([_fill(symbol="PF_ETHUSD")], "false match"),
        ([_fill(order_id=None)], "false match"),
        ([_fill(order_id=" ")], "false match"),
    ],
    ids=["no-list", "no-row", "no-fill-id", "two-orders", "other-contract", "no-order", "blank"],
)
async def test_unusable_fills_are_no_answer(fills: object, message: str) -> None:
    """Fail the lookup instead of guessing.

    Given: An order that Kraken doesn't list, and fills that can't be read or don't fit it.
    When: The order is looked up by its client ID.
    Then: The lookup fails, so nobody takes the order as absent.
    """
    client, _ = _client(fills=fills)
    with pytest.raises(RuntimeError, match=message):
        await client.find_order_by_client_id(_CLIENT_ID, "BTC-USD-PERP")


async def _read_at(
    client: KrakenFuturesExchangeClient, seconds: float
) -> ExchangeOrderSnapshot | None:
    """Read the order for 1.0 at a time of our own clock, or return None if it isn't found."""
    with patch(f"{_MODULE}.time.monotonic", return_value=1000.0 + seconds):
        try:
            return await client.get_order("venue-1", expected_amount=1.0)
        except ValueError as error:
            assert "not found" in str(error)
            return None


async def _end_of(fills: list[_Row]) -> ExchangeOrderSnapshot | None:
    """Read an order that Kraken doesn't list, twice within a minute, and return the last answer."""
    client, _ = _client(listed=[_NOT_FOUND], fills=fills)
    await _read_at(client, 0)
    return await _read_at(client, 60)


@pytest.mark.parametrize(
    ("sizes", "status", "remaining"),
    [
        ((0.5, 0.5), ExchangeOrderStatusEnum.CLOSED, 0.0),
        ((0.5, 0.25), ExchangeOrderStatusEnum.CANCELED, 0.25),
    ],
    ids=["filled", "part"],
)
async def test_unlisted_order_ends_with_its_fills(
    sizes: tuple[float, float], status: ExchangeOrderStatusEnum, remaining: float
) -> None:
    """Read the end of an order from its fills.

    Given: An order for 1.0 that Kraken no longer lists, with fills that are days old.
    When: The order is read by Kraken's own ID.
    Then: It's filled if the fills cover it. Otherwise it was cancelled with that part.
    """
    ended = await _end_of([_fill(number, size=size) for number, size in enumerate(sizes)])
    assert ended is not None
    assert (ended.status, ended.filled, ended.remaining) == (status, sum(sizes), remaining)
    assert (ended.amount, ended.amount_is_order_size, ended.filled_reported) == (1.0, True, True)


@pytest.mark.parametrize(
    "fills",
    [
        [],
        [_fill(1), *_others(99, _MADE_AT + timedelta(seconds=1))],
    ],
    ids=["no-fill", "short-memory"],
)
async def test_unlisted_order_stays_unknown_while_its_end_is_not_proven(fills: list[_Row]) -> None:
    """Don't guess how an order ended.

    Given: An order that Kraken doesn't list. It has no fill, or only a part was filled and
        the list doesn't reach back to the order.
    When: The order is read by Kraken's own ID, and again a minute later.
    Then: It isn't found, as before.
    """
    assert await _end_of(fills) is None


async def test_part_is_the_end_only_after_a_minute_without_a_new_fill() -> None:
    """Give Kraken a minute to show the last fill before a part counts as the end.

    Given: An order that Kraken doesn't list, with one old fill for half of its size.
    When: It's read several times.
    Then: It's cancelled with that half once a read a minute ago found the same, and stays so.
    """
    client, _ = _client(listed=[_NOT_FOUND], fills=[_fill()])
    assert [await _read_at(client, seconds) for seconds in (0, 59.9)] == [None, None]
    for seconds in (60, 61):
        ended = await _read_at(client, seconds)
        assert ended is not None
        assert (ended.status, ended.filled) == (ExchangeOrderStatusEnum.CANCELED, 0.5)


async def test_fill_that_shows_up_late_completes_the_order() -> None:
    """Don't call an order cancelled while its last fill is on its way (#1008).

    Given: An order that Kraken no longer lists, whose first half was filled long ago. Kraken's
        list of fills doesn't have the second half yet.
    When: It's read before and after the second half shows up.
    Then: It's never cancelled, and it ends as filled.
    """
    client, library = _client(listed=[_NOT_FOUND], fills=[_fill(1)])
    assert await _read_at(client, 0) is None
    library.get_fills.return_value = {"fills": [_fill(2), _fill(1)]}
    ended = await _read_at(client, 30)
    assert ended is not None
    assert (ended.status, ended.filled) == (ExchangeOrderStatusEnum.CLOSED, 1.0)


async def test_new_fill_starts_the_minute_again() -> None:
    """Count the minute from the read that first found the newest fill.

    Given: An order that Kraken doesn't list, and a fill that shows up after 50 seconds.
    When: It's read until a minute after that fill.
    Then: It's cancelled with both fills, and not before.
    """
    client, library = _client(listed=[_NOT_FOUND], fills=[_fill(1, size=0.25)])
    assert await _read_at(client, 0) is None
    library.get_fills.return_value = {"fills": [_fill(2, size=0.25), _fill(1, size=0.25)]}
    assert [await _read_at(client, seconds) for seconds in (50, 109)] == [None, None]
    ended = await _read_at(client, 110)
    assert ended is not None
    assert (ended.status, ended.filled) == (ExchangeOrderStatusEnum.CANCELED, 0.5)


@pytest.mark.parametrize("read_in", ["status", "open-orders"])
async def test_order_that_is_listed_again_starts_the_minute_again(read_in: str) -> None:
    """Forget that an order was missing once Kraken lists it.

    Given: A partly filled order that Kraken listed late, after one read without it.
    When: It's seen by its own ID or, as in reconciliation, only among the open orders of
        another contract than the one asked for, and disappears ten minutes later.
    Then: The minute counts from then, not from the first read.
    """
    client, library = _client(listed=[_NOT_FOUND], fills=[_fill()])
    client._user_client = library
    assert await _read_at(client, 0) is None
    order: _Row = {
        "orderId": "venue-1",
        "cliOrdId": _CLIENT_ID,
        "symbol": "PF_XBTUSD",
        "side": "sell",
        "type": "lmt",
        "quantity": 1.0,
        "filled": 0.5,
        "limitPrice": 65000.0,
        "timestamp": _MADE_AT.isoformat(),
    }
    if read_in == "status":
        entry: _Row = {"status": "ENTERED_BOOK", "order": order}
        library.get_orders_status.return_value = {"orders": [entry]}
        listed = await _read_at(client, 100)
        assert listed is not None
        assert listed.status == ExchangeOrderStatusEnum.OPEN
        library.get_orders_status.return_value = {"orders": [_NOT_FOUND]}
    else:
        library.get_open_orders.return_value = {"openOrders": [order | {"order_id": "venue-1"}]}
        assert await client.get_orders(symbol="ETH-USD-PERP") == []
    assert [await _read_at(client, seconds) for seconds in (600, 659)] == [None, None]
    ended = await _read_at(client, 660)
    assert ended is not None
    assert ended.status == ExchangeOrderStatusEnum.CANCELED


async def test_fills_are_not_asked_when_the_size_of_the_order_is_unknown() -> None:
    """Leave the fills alone if they couldn't prove anything.

    Given: An order that Kraken doesn't list, and a caller that doesn't know its size.
    When: The order is read by Kraken's own ID.
    Then: It isn't found, and no second request is made.
    """
    client, library = _client(fills=[_fill()])
    with pytest.raises(ValueError, match="not found"):
        await client.get_order("venue-1")
    library.get_fills.assert_not_called()
