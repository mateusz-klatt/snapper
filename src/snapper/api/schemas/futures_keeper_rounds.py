"""Response of the read-only list of futures keeper rounds."""

from datetime import date
from datetime import datetime
from typing import Literal

from pydantic import Field

from snapper.api.schemas.base import PayloadListResponse
from snapper.api.schemas.base import StrictBody


class FuturesKeeperRound(StrictBody):
    """One round of the futures target keeper. Read only: it is no order that can be canceled.

    The keeper sends its own market orders on Kraken Futures and keeps its own journal, so a
    round has no trade command and no row in ``GET /api/orders``. Amounts are exact decimal
    text, prices and money in USD. ``None`` means that the journal doesn't know the value.

    Attributes:
        source: Always ``futures_keeper``.
        cancelable: Always false. ``cancel_order`` and the cancel routes can't reach a round.
        exchange: Always ``kraken_futures``.
        round_public_id: Client order ID of the first opening order, which names the round.
        wallet_public_id: Wallet of the futures account.
        mode: ``live`` with real money, ``dry_run`` for a rehearsal that sends nothing.
        instrument: Contract, for example ``BTC-USD-PERP``.
        trading_day: Day on which the round began, in the zone of the keeper plan.
        round_number: 0 for the strategy, or the number of a test by hand.
        initiator: ``strategy`` for round 0, ``operator`` for a test that an operator started.
        side: Side of the position.
        size: Size that the first opening order asked for.
        opened_size: Size that the opening orders certainly executed.
        closed_size: Size that the closing orders certainly executed.
        held_size: Size that is certainly still held, as far as the journal knows.
        entry_price: Average price of the executed openings.
        exit_price: Average price of the executed closings.
        fee_usd: Execution fees so far.
        fee_source: ``recorded``, ``estimated`` (assumed taker fee) or ``none``.
        result_usd: Profit after fees, without funding.
        funding_usd: Funding that Kraken has booked so far, above zero when received.
        funding_status: ``complete``, ``partial``, ``unassigned``, ``unknown`` or ``none``.
        result_with_funding_usd: Profit after fees and funding, once both are final.
        outcome: ``in_progress``, ``closed``, ``unknown`` or ``not_opened``.
        opened_at: When the first opening order was sent.
        ends_at: When the position had to be closed at the latest.
        last_order_at: When the newest order of the round was sent.
        finished_at: When the keeper recorded that nothing is left.
        updated_at: Time of the newest record of the round.
        opening_orders: Number of opening orders.
        closing_orders: Number of closing orders.
        is_overdue: Whether the round is still open 15 minutes after its end.
    """

    source: Literal["futures_keeper"] = Field(
        default="futures_keeper", description="Always futures_keeper: an order of the futures loop"
    )
    cancelable: Literal[False] = Field(
        default=False, description="Always false: a futures loop round can't be canceled here"
    )
    exchange: Literal["kraken_futures"] = Field(default="kraken_futures")
    round_public_id: str
    wallet_public_id: str
    mode: Literal["live", "dry_run"]
    instrument: str
    trading_day: date
    round_number: int
    initiator: Literal["strategy", "operator"] = Field(
        description="strategy for round 0 of a day, operator for a test started by hand"
    )
    side: Literal["buy", "sell"]
    size: str = Field(description="Size that the first opening order asked for")
    opened_size: str
    closed_size: str
    held_size: str
    entry_price: str | None = Field(description="Average opening price in USD, null without one")
    exit_price: str | None = Field(description="Average closing price in USD, null without one")
    fee_usd: str
    fee_source: Literal["recorded", "estimated", "none"] = Field(
        description="estimated while at least one execution carries the assumed taker fee"
    )
    result_usd: str | None = Field(
        description="Profit after fees without funding, null while open or unknown"
    )
    funding_usd: str | None = Field(
        description="Funding booked by Kraken so far, above zero when received, null if unknown"
    )
    funding_status: Literal["complete", "partial", "unassigned", "unknown", "none"] = Field(
        description=(
            "partial while the round is open or a booking can be missing, unassigned when "
            "somebody else traded the contract, unknown before the first reading, none for a "
            "rehearsal or a round that never opened"
        )
    )
    result_with_funding_usd: str | None = Field(
        description="Profit after fees and funding, null until the funding is complete"
    )
    outcome: Literal["in_progress", "closed", "unknown", "not_opened"]
    opened_at: datetime
    ends_at: datetime
    last_order_at: datetime
    finished_at: datetime | None
    updated_at: datetime
    opening_orders: int
    closing_orders: int
    is_overdue: bool


class FuturesKeeperRoundListResponse(
    PayloadListResponse[Literal["futures_keeper_round_list"], FuturesKeeperRound]
):
    """Rounds of the futures target keeper, the newest opening first."""

    type: Literal["futures_keeper_round_list"] = "futures_keeper_round_list"
