"""Exercise the authenticated Kraken Spot consolidation proof with synthetic native rows."""

from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookupOperation
from snapper.infrastructure.exchanges.kraken_spot_consolidation import read_kraken_spot_trade_groups
from snapper.infrastructure.exchanges.kraken_spot_consolidation import (
    read_kraken_spot_trade_order_id,
)

_ORDER = "order"
_TIME = Decimal("1798833900.123456001")
_PARTS = ("part-a", "part-b")


class _Venue:
    """Respond to exact trade and order queries without a live exchange."""

    def __init__(self) -> None:
        self.true: list[str] = ["group"]
        self.false: list[str] = list(_PARTS)
        self.executed = "0.00200000"
        self.order_override: dict[str, object] = {}
        self.rows: dict[str, dict[str, object]] = {
            "part-a": _trade(1, "0.00198428", "3.03579", "0.02489", "1.51790"),
            "part-b": _trade(2, "0.00001572", "0.02406", "0.00020", "0.01203"),
            "group": _trade(0, "0.00200000", "3.05985", "0.02509", "1.52993")
            | {"ledgers": ["ledger-1"]},
        }
        self.calls: list[tuple[KrakenPrivateLookupOperation, dict[str, object]]] = []

    async def read(
        self, operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Record the precise request and return only the venue keys it requested."""
        self.calls.append((operation, params))
        if operation == "QueryOrders":
            assert params["txid"] == _ORDER and params["trades"] is True
            consolidated = params["consolidate_taker"] is True
            return {
                _ORDER: {
                    "status": "open",
                    "vol_exec": self.executed,
                    "cost": "3.05985",
                    "fee": "0.02509",
                    "trades": self.true if consolidated else self.false,
                    **(self.order_override if consolidated else {}),
                }
            }
        assert operation == "QueryTrades" and params["ledgers"] is True
        keys = str(params["txid"]).split(",")
        return {key: self.rows[key] for key in keys if key in self.rows}


def _trade(number: int, vol: str, cost: str, fee: str, margin: str) -> dict[str, object]:
    """Build one native trade with separate lexical monetary amounts."""
    return {
        "trade_id": number,
        "ordertxid": _ORDER,
        "postxid": "position",
        "pair": "SOLEUR",
        "type": "buy",
        "time": _TIME,
        "vol": vol,
        "cost": cost,
        "fee": fee,
        "margin": margin,
        "price": "1530.000",
        "leverage": 2,
        "maker": False,
        "aclass": "forex",
        "ordertype": "market",
        "tradeordertype": "market",
        "misc": "",
    }


@pytest.mark.parametrize("leverage", [0, 2])
async def test_native_groups_preserve_exact_member_values_and_ledger_ids(leverage: int) -> None:
    """Keep cash and margin postings distinct through the native request path.

    Args:
        leverage: The native leverage multiplier of the fixture.

    Given: The individual fill amounts from a cash or margin order.
    When: Both private order views and exact trade rows are read.
    Then: The group retains every member, the native scale and its ledger IDs.
    """
    venue = _Venue()
    venue.rows["part-a"]["trade_id"] = "1"
    if leverage == 0:
        venue.executed = "0.00006000"
        venue.rows["part-a"].update(
            vol="0.00005937", cost="2.76414", fee="0.02211", margin="0.00000", leverage=0
        )
        venue.rows["part-b"].update(
            vol="0.00000063", cost="0.02933", fee="0.00023", margin="0.00000", leverage=0
        )
        venue.rows["group"].update(
            vol="0.00006000",
            cost="2.79347",
            fee="0.02234",
            margin="0.00000",
            leverage=0,
            ledgers=["ledger-base", "ledger-quote"],
        )
    groups = await read_kraken_spot_trade_groups(venue.read, _ORDER)
    assert groups is not None
    (group,) = groups
    assert (group.order_id, group.aggregate_trade_id, group.pair, group.side) == (
        _ORDER,
        "group",
        "SOLEUR",
        "buy",
    )
    assert group.leverage == leverage
    assert group.time == _TIME
    assert group.position_id == "position"
    assert group.ledger_ids == (("ledger-base", "ledger-quote") if leverage == 0 else ("ledger-1",))
    assert tuple(member.trade_id for member in group.members) == _PARTS
    assert tuple(member.trade_number for member in group.members) == (1, 2)
    assert tuple(str(member.margin) for member in group.members) == (
        ("0.00000", "0.00000") if leverage == 0 else ("1.51790", "0.01203")
    )
    assert venue.calls == [
        ("QueryOrders", {"txid": _ORDER, "trades": True, "consolidate_taker": False}),
        ("QueryOrders", {"txid": _ORDER, "trades": True, "consolidate_taker": True}),
        ("QueryTrades", {"txid": "part-a,part-b,group", "ledgers": True}),
    ]


async def test_unique_full_partition_uses_more_than_microseconds() -> None:
    """Resolve distinct full times and leave an ordinary trade alone.

    Given: Two split groups within one microsecond and one ordinary fill.
    When: Native trade membership is collected.
    Then: Each group keeps its own fills and the ordinary fill is independent.
    """
    venue = _Venue()
    more = Decimal("1798833900.123456002")
    venue.rows["part-c"] = venue.rows["part-a"] | {"trade_id": 3, "time": more}
    venue.rows["part-d"] = venue.rows["part-b"] | {"trade_id": 4, "time": more}
    venue.rows["group-b"] = venue.rows["group"] | {"time": more, "ledgers": ["ledger-2"]}
    venue.rows["single"] = venue.rows["part-a"] | {
        "trade_id": 5,
        "vol": "0.00100000",
        "ledgers": ["ledger-3"],
    }
    venue.false.extend(("part-c", "part-d", "single"))
    venue.true.extend(("group-b", "single"))
    venue.executed = "0.00500000"
    groups = await read_kraken_spot_trade_groups(venue.read, _ORDER)
    assert groups is not None
    assert [group.aggregate_trade_id for group in groups] == ["group", "group-b"]
    assert [group.time for group in groups] == [_TIME, more]
    assert [tuple(member.trade_id for member in group.members) for group in groups] == [
        _PARTS,
        ("part-c", "part-d"),
    ]


@pytest.mark.parametrize(
    ("trade_id", "field", "value"),
    [
        ("part-a", "time", Decimal("1798833900.123456002")),
        ("part-a", "time", 1798833900.123456),
        ("part-a", "postxid", "other-position"),
        ("part-a", "pair", "SOLUSD"),
        ("part-a", "type", "sell"),
        ("part-a", "type", "hold"),
        ("part-a", "maker", True),
        ("part-a", "maker", "false"),
        ("part-a", "ordertxid", "other-order"),
        ("part-a", "trade_id", 0),
        ("part-a", "trade_id", 2),
        ("part-a", "trade_id", "-1"),
        ("part-a", "ledgers", []),
        ("part-a", "ledgers", ["unexpected-ledger"]),
        ("part-a", "leverage", 0),
        ("part-a", "vol", "0"),
        ("part-a", "vol", "NaN"),
        ("part-a", "vol", "1e-200"),
        ("part-a", "price", "0"),
        ("group", "trade_id", 3),
        ("group", "ledgers", ["repeat", "repeat"]),
        ("group", "ledgers", ["part-a"]),
        ("group", "vol", "0.00200001"),
        ("group", "cost", "3.05986"),
        ("group", "fee", "0.02510"),
        ("group", "margin", "1.52994"),
    ],
)
async def test_invalid_or_conflicting_native_evidence_is_incomplete(
    trade_id: str, field: str, value: object
) -> None:
    """Reject trade identity, precision, attribution and total conflicts.

    Args:
        trade_id: The native trade row to alter.
        field: The native field to replace.
        value: The replacement value that invalidates the proof.

    Given: A split order with one conflicting native trade field.
    When: The resolver checks both order views and native trades.
    Then: No consolidation is proved.
    """
    venue = _Venue()
    venue.rows[trade_id][field] = value
    assert await read_kraken_spot_trade_groups(venue.read, _ORDER) is None


@pytest.mark.parametrize(
    "conflict", ["aggregate", "ledger", "extra", "missing", "volume", "member"]
)
async def test_ambiguous_or_unaccounted_native_partition_is_incomplete(conflict: str) -> None:
    """Reject ambiguous partitions and incomplete identity sets.

    Args:
        conflict: The kind of contradictory evidence injected in the fixture.

    Given: An order with competing groups or unaccounted identifiers.
    When: The resolver checks whether the fills have one complete partition.
    Then: The order cannot prove any consolidated group.
    """
    venue = _Venue()
    if conflict in ("aggregate", "ledger"):
        stamp = _TIME if conflict == "aggregate" else Decimal("1798833901")
        ledger = "ledger-2" if conflict == "aggregate" else "ledger-1"
        venue.rows["part-c"] = venue.rows["part-a"] | {"trade_id": 3, "time": stamp}
        venue.rows["part-d"] = venue.rows["part-b"] | {"trade_id": 4, "time": stamp}
        venue.rows["group-b"] = venue.rows["group"] | {"time": stamp, "ledgers": [ledger]}
        venue.false.extend(("part-c", "part-d"))
        venue.true.append("group-b")
        venue.executed = "0.00400000"
    elif conflict == "extra":
        venue.false.append("part-a")
    elif conflict == "missing":
        del venue.rows["part-b"]
    elif conflict == "volume":
        venue.executed = "0.00300000"
    else:
        venue.true.append("part-a")
    assert await read_kraken_spot_trade_groups(venue.read, _ORDER) is None


@pytest.mark.parametrize(
    "reply",
    [
        {"another-order": {}},
        {_ORDER: []},
        {_ORDER: {"vol_exec": "0"}},
    ],
    ids=("other-order", "non-object", "unfilled"),
)
async def test_invalid_order_view_stops_before_querying_trades(reply: dict[str, object]) -> None:
    """Require the requested order's object and a positive executed quantity.

    Given: The first order response does not prove any execution on the requested order.
    When: The resolver tries to build the full native membership proof.
    Then: It refuses before looking up the order's other view or any trades.
    """
    read = AsyncMock(return_value=reply)
    assert await read_kraken_spot_trade_groups(read, _ORDER) is None
    read.assert_awaited_once_with(
        "QueryOrders", {"txid": _ORDER, "trades": True, "consolidate_taker": False}
    )


@pytest.mark.parametrize(("field", "value"), [("vol_exec", "0.003"), ("fee", "0.02")])
async def test_disagreeing_order_snapshots_stop_before_trade_lookup(field: str, value: str) -> None:
    """Require matching execution snapshots for a partially open order.

    Args:
        field: The order field that differs between the two views.
        value: The conflicting value in the consolidated view.

    Given: An open order whose two views disagree about execution.
    When: The resolver reads both views.
    Then: It returns incomplete before looking up any trades.
    """
    venue = _Venue()
    venue.order_override = {field: value}
    assert await read_kraken_spot_trade_groups(venue.read, _ORDER) is None
    assert [operation for operation, _ in venue.calls] == ["QueryOrders", "QueryOrders"]


async def test_ordinary_trades_keep_their_own_ids_and_reads_are_bounded() -> None:
    """Keep ordinary fills independent and batch their native trade queries.

    Given: Twenty-one individually posted, unconsolidated fills.
    When: The resolver reads the exact native trade keys.
    Then: No group is inferred and both batches stay within the venue limit.
    """
    venue = _Venue()
    venue.true = [f"trade-{index}" for index in range(21)]
    venue.false = list(venue.true)
    venue.rows = {
        trade_id: _trade(index + 1, "0.001", "1", "0", "0") | {"ledgers": [f"ledger-{index}"]}
        for index, trade_id in enumerate(venue.true)
    }
    venue.executed = "0.021"
    assert await read_kraken_spot_trade_groups(venue.read, _ORDER) == ()
    trade_calls = [params for operation, params in venue.calls if operation == "QueryTrades"]
    assert [len(str(params["txid"]).split(",")) for params in trade_calls] == [20, 1]


async def test_an_extra_querytrades_response_row_is_not_evidence() -> None:
    """Refuse an unsolicited trade alongside all requested native keys.

    Given: A trade lookup with all requested records and an extra key.
    When: The resolver validates the returned trade IDs.
    Then: It refuses the group evidence.
    """
    venue = _Venue()

    async def read(
        operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Simulate an unrelated trade inserted into an otherwise usable response."""
        result = await venue.read(operation, params)
        if operation == "QueryTrades":
            result["unrelated-trade"] = venue.rows["part-a"]
        return result

    assert await read_kraken_spot_trade_groups(read, _ORDER) is None


async def test_order_lookup_uses_only_the_exact_authenticated_trade_key() -> None:
    """Derive one order ID from its exact native trade row.

    Given: One exact trade record, then a response with an unrelated record.
    When: The order lookup checks the native response keys.
    Then: Only the single exact record proves an order ID.
    """
    read = AsyncMock(return_value={"trade": {"ordertxid": _ORDER}})
    assert await read_kraken_spot_trade_order_id(read, "trade") == _ORDER
    read.assert_awaited_once_with("QueryTrades", {"txid": "trade", "ledgers": True})
    read.return_value["unrelated"] = {"ordertxid": _ORDER}
    assert await read_kraken_spot_trade_order_id(read, "trade") is None
    assert await read_kraken_spot_trade_order_id(read, "trade,unrelated") is None
