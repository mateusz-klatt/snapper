"""A Kraken account that answers private reads with the venue's own raw shapes."""

from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from decimal import ROUND_DOWN
from decimal import Decimal
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.core.json_types import JsonObject
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient

ACCOUNT_A = "AA11 N84G WOW6 WQ7Z"
ACCOUNT_B = "AA22 N84G WOW6 WQ7Z"


@dataclass
class KrakenAccount:
    """Mutable venue truth behind a real adapter. Only HTTP is replaced."""

    iban: object = ACCOUNT_A
    open: dict[str, JsonObject] = field(default_factory=dict)
    closed: dict[str, JsonObject] = field(default_factory=dict)
    balances: dict[str, str] = field(default_factory=dict)
    positions: dict[str, JsonObject] = field(default_factory=dict)
    failing: set[str] = field(default_factory=set)
    calls: list[str] = field(default_factory=list)
    create_order: AsyncMock = field(
        default_factory=lambda: AsyncMock(return_value=SimpleNamespace(id="OACCEPTED"))
    )
    executions: Callable[[JsonObject, str], None] | None = None
    """Stores the durable fill events of an order that finishes with an execution."""

    async def answer(
        self, operation: str, params: dict[str, object], *, queue: bool = True
    ) -> dict[str, object]:
        """Answer one private endpoint, applying the documented client ID filter.

        Args:
            operation: Kraken endpoint name.
            params: Request parameters.
            queue: Whether the caller waits for a busy connection. This one never is.

        Returns:
            The raw ``result`` object.
        """
        self.calls.append(operation)
        if operation in self.failing:
            raise TimeoutError(operation)
        if operation == "GetApiKeyInfo":
            return {"iban": self.iban}
        if operation == "Balance":
            return dict(self.balances)
        if operation == "OpenPositions":
            return dict(self.positions)
        orders = self.open if operation == "OpenOrders" else self.closed
        wanted = params.get("cl_ord_id")
        rows = {
            txid: row
            for txid, row in orders.items()
            if wanted is None or row.get("cl_ord_id") == wanted
        }
        if operation == "OpenOrders":
            return {"open": rows}
        return {"closed": rows, "count": len(rows)}

    def client(self, monkeypatch: pytest.MonkeyPatch) -> KrakenExchangeClient:
        """Build a real adapter for this account with a new API key.

        Args:
            monkeypatch: Replaces HTTP and the market catalog.

        Returns:
            The adapter under test.
        """
        client = KrakenExchangeClient("fixture-key", "fixture-secret")
        monkeypatch.setattr(client, "_read_oneshot_private_result", self.answer)
        monkeypatch.setattr(client, "create_order", self.create_order)
        monkeypatch.setattr(client, "_resolve_oneshot_open_order_pair", _native_pair)
        monkeypatch.setattr(
            client._ccxt_client, "amount_to_precision", MagicMock(side_effect=_truncate)
        )
        return client

    def accept(self, request: ExchangeOrderRequest, filled: str = "0") -> str:
        """Put an order on the book.

        Args:
            request: Order the venue received.
            filled: Executed base quantity so far.

        Returns:
            Venue transaction ID.
        """
        txid = f"O{len(self.open) + len(self.closed) + 1}"
        self.open[txid] = raw_order(request, filled)
        return txid

    def finish(
        self, txid: str, filled: str | None, status: str = "closed", *, record: bool = True
    ) -> None:
        """Move an order to the closed set with the executed quantity Kraken states.

        Args:
            txid: Venue transaction ID.
            filled: Executed quantity, or None when Kraken leaves it out.
            status: Terminal status.
            record: Whether the executor also stored the matching fill event,
                as it does for every execution it observes.
        """
        row = self.open.pop(txid) | {"status": status}
        row.pop("vol_exec")
        self.closed[txid] = row if filled is None else row | {"vol_exec": filled}
        if record and self.executions is not None and filled is not None and Decimal(filled):
            self.executions(row, filled)

    def sent(self) -> ExchangeOrderRequest:
        """Return the last request handed to the transport.

        Returns:
            The exact request, including its deadline.
        """
        assert self.create_order.await_args is not None
        return cast(ExchangeOrderRequest, self.create_order.await_args.args[0])


def raw_order(request: ExchangeOrderRequest, filled: str = "0") -> JsonObject:
    """Describe a request the way Kraken lists it.

    Args:
        request: Order to describe.
        filled: Executed base quantity.

    Returns:
        A raw OpenOrders row.
    """
    descr: JsonObject = {
        "pair": request.symbol,
        "type": request.side.value,
        "ordertype": request.type.value,
        "price": str(request.price or 0),
        "leverage": "none" if request.leverage is None else f"{request.leverage}:1",
    }
    return {
        "cl_ord_id": request.client_order_id,
        "status": "open",
        "oflags": "fciq",
        "vol": str(request.amount),
        "vol_exec": filled,
        "descr": descr,
    }


def raw_order_by_hand(request: ExchangeOrderRequest) -> JsonObject:
    """Describe an order that a person placed on Kraken's page with a close order attached.

    Args:
        request: Order to describe.

    Returns:
        A raw OpenOrders row without a client ID that Snapper can't read.
    """
    row = raw_order(request)
    descr = row["descr"]
    assert isinstance(descr, dict)
    attached: JsonObject = descr | {"close": "close position @ stop loss 90.0"}
    return row | {"cl_ord_id": None, "descr": attached}


def margin_position(side: str, volume: str, *, closed: str = "0") -> JsonObject:
    """Describe a BTC-EUR margin position the way Kraken lists it.

    Args:
        side: ``buy`` for a long or ``sell`` for a short.
        volume: Opened base quantity.
        closed: Closed base quantity.

    Returns:
        A raw OpenPositions row.
    """
    return {
        "ordertxid": "OPENING",
        "pair": "BTC-EUR",
        "type": side,
        "vol": volume,
        "vol_closed": closed,
    }


def _native_pair(raw: str) -> str | None:
    """Accept the pairs the fixtures list in native form."""
    return raw if "-" in raw else None


def _truncate(_symbol: str, amount: float) -> str:
    """Truncate to five decimals as a Kraken market with that lot precision."""
    return str(Decimal(str(amount)).quantize(Decimal("0.00001"), rounding=ROUND_DOWN))
