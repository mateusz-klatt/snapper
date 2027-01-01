"""Read-only view of the rounds of the futures target keeper, for the order pages.

The keeper keeps its own journal and creates no trade commands, so its orders are not in
``orders`` and ``list_orders`` doesn't show them. This module turns the journal into one row
per round. It never writes, and it changes nothing in the loop, its limits or its journal.

Round 0 of a trading day follows the strategy. Every other round is a test that an operator
started by hand, see :mod:`snapper.core.futures_target_keeper`. That is the only thing that
tells who started a round, so ``initiator`` follows from the round number alone.

What the journal doesn't know stays unknown. A round that is still open has no result. A
finished round whose executions don't add up has no result either. Until Kraken names the
fee of a fill, the keeper assumes its usual taker fee, and ``fee_source`` says so.

Funding isn't in the journal. It comes from Kraken's account log through
:mod:`snapper.data.futures_keeper_funding_store`, and ``funding_status`` says how much of it is
known. ``result_usd`` never contains it, ``result_with_funding_usd`` does.
"""

from collections.abc import Collection
from collections.abc import Iterable
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import replace
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import Literal

from snapper.core.futures_keeper_funding import FundingStatus
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperOrderState
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_funding_store import load_round_fundings
from snapper.data.futures_target_keeper_store import KeeperRepository
from snapper.data.futures_target_keeper_store import load_wallet_records

type RoundInitiator = Literal["strategy", "operator"]
type RoundOutcome = Literal["in_progress", "closed", "unknown", "not_opened"]
type FeeSource = Literal["recorded", "estimated", "none"]

_NOTHING: Final[Decimal] = Decimal(0)


@dataclass(frozen=True, slots=True)
class KeeperRoundQuery:
    """Which rounds to show.

    Attributes:
        wallet_public_ids: Wallets the caller may read, or None for every wallet.
        now: Time of the read.
        days: How many days back a round may have begun.
        limit: Largest number of rounds, newest first.
        mode: ``live`` or ``dry_run``, or None for both.
    """

    wallet_public_ids: Collection[str] | None
    now: datetime
    days: int
    limit: int
    mode: KeeperMode | None = None


@dataclass(frozen=True, slots=True)
class KeeperRoundView:
    """One round of the futures target keeper, as its journal tells it.

    Amounts are exact decimal text. Prices and the result are in USD.

    Attributes:
        round_public_id: Client order ID of the first opening order, which names the round.
        wallet_public_id: Wallet of the futures account.
        mode: ``live`` with real money, or ``dry_run`` for a rehearsal that sends nothing.
        instrument: Contract, for example ``BTC-USD-PERP``.
        trading_day: Day on which the round began, in the zone of the keeper plan.
        round_number: 0 for the strategy, or the number of a test by hand.
        initiator: ``strategy`` for round 0, ``operator`` for a test by hand.
        side: Side of the position, the side of its opening order.
        size: Size that the first opening order asked for.
        opened_size: Size that the opening orders certainly executed.
        closed_size: Size that the closing orders certainly executed.
        held_size: Size that is certainly still held, as far as the journal knows.
        entry_price: Average price of the executed openings, or None without one.
        exit_price: Average price of the executed closings, or None without one.
        fee_usd: Execution fees of the round so far.
        fee_source: ``recorded`` when Kraken named every fee, ``estimated`` when at least one
            execution still carries the assumed taker fee, ``none`` without executions.
        result_usd: Profit after fees, without funding. None while the round is open or when
            its executions don't add up.
        funding_usd: Funding that Kraken has booked so far, above zero when we received it.
            None before the first reading and when it can't be given to this round alone.
        funding_status: ``complete``, ``partial`` while the round is open or a booking can
            still be missing, ``unassigned`` when somebody else traded the contract,
            ``unknown`` before the first reading, ``none`` for a rehearsal and for a round
            that never opened.
        result_with_funding_usd: ``result_usd`` plus ``funding_usd``. None until the round is
            closed and its funding is complete.
        outcome: ``in_progress`` until the keeper records its end, ``closed`` with a known
            result, ``unknown`` when it ended without one, ``not_opened`` when no opening
            order executed anything.
        opened_at: When the first opening order was sent.
        ends_at: When the position had to be closed at the latest.
        last_order_at: When the newest order of the round was sent.
        finished_at: When the keeper recorded that nothing is left, or None.
        updated_at: Time of the newest record of the round.
        opening_orders: Number of opening orders.
        closing_orders: Number of closing orders.
        is_overdue: Whether the round is still open 15 minutes after its end.
    """

    round_public_id: str
    wallet_public_id: str
    mode: KeeperMode
    instrument: str
    trading_day: date
    round_number: int
    initiator: RoundInitiator
    side: Literal["buy", "sell"]
    size: str
    opened_size: str
    closed_size: str
    held_size: str
    entry_price: str | None
    exit_price: str | None
    fee_usd: str
    fee_source: FeeSource
    result_usd: str | None
    funding_usd: str | None
    funding_status: FundingStatus
    result_with_funding_usd: str | None
    outcome: RoundOutcome
    opened_at: datetime
    ends_at: datetime
    last_order_at: datetime
    finished_at: datetime | None
    updated_at: datetime
    opening_orders: int
    closing_orders: int
    is_overdue: bool


def _text(value: Decimal) -> str:
    """Write an amount without an exponent, and zero without a sign."""
    return format(value if value else _NOTHING, "f")


def _average(states: Iterable[KeeperOrderState]) -> tuple[Decimal, Decimal | None]:
    """Return the executed size of some orders and their average price, None without one."""
    items = tuple(states)
    executed = sum((state.executed for state in items), _NOTHING)
    if not executed:
        return _NOTHING, None
    return executed, sum((state.value_usd for state in items), _NOTHING) / executed


def _order_fee_source(events: Mapping[str, KeeperRecord]) -> FeeSource:
    """Tell where the fee of one order comes from.

    The keeper counts the fills when they cover at least Kraken's answer, else the answer.
    The same choice decides here which executions carry the fee.
    """
    fills = [record for name, record in events.items() if name.startswith(FILL_PREFIX)]
    answers = [events[ACCEPTED]] if ACCEPTED in events else []
    filled = sum((record.size for record in fills), _NOTHING)
    answered = sum((record.size for record in answers), _NOTHING)
    counted = fills if filled >= answered else answers
    if not counted:
        return "none"
    return "estimated" if any(record.fee is None for record in counted) else "recorded"


def _fee_source(sources: Iterable[FeeSource]) -> FeeSource:
    """Combine the fee sources of the orders of one round."""
    found = set(sources)
    if "estimated" in found:
        return "estimated"
    return "recorded" if "recorded" in found else "none"


def _outcome(item: KeeperRound) -> tuple[RoundOutcome, Decimal | None]:
    """Return how the round ended and its result, when the journal proves one."""
    if not item.is_over:
        return "in_progress", None
    if item.finished_at is None:
        return "not_opened", item.result_usd
    if item.has_unknown_result:
        return "unknown", None
    return "closed", item.result_usd


def _has_funding(scope: KeeperScope, outcome: RoundOutcome) -> bool:
    """Tell whether Kraken can have booked funding. A rehearsal never reaches Kraken."""
    return scope.mode == "live" and outcome != "not_opened"


def describe_round(
    scope: KeeperScope,
    item: KeeperRound,
    events: Mapping[KeeperOrder, Mapping[str, KeeperRecord]],
    now: datetime,
) -> KeeperRoundView:
    """Describe one round for display.

    Args:
        scope: Wallet, mode and contract of the round.
        item: The round as :func:`read_rounds` built it.
        events: The records of every order of the contract, by order and event.
        now: Time of the read.

    Returns:
        The round in plain values.
    """
    orders = (*item.openings, *item.closings)
    opened, entry = _average(item.openings)
    closed, exit_ = _average(item.closings)
    outcome, result = _outcome(item)
    first = item.first
    return KeeperRoundView(
        round_public_id=first.client_order_id,
        wallet_public_id=scope.wallet_public_id,
        mode=scope.mode,
        instrument=scope.instrument,
        trading_day=first.trading_day,
        round_number=first.round_number,
        initiator="strategy" if first.round_number == 0 else "operator",
        side="buy" if item.side == TradeSideEnum.BUY else "sell",
        size=_text(item.openings[0].size),
        opened_size=_text(opened),
        closed_size=_text(closed),
        held_size=_text(item.held),
        entry_price=None if entry is None else _text(entry),
        exit_price=None if exit_ is None else _text(exit_),
        fee_usd=_text(item.fees_usd),
        fee_source=_fee_source(_order_fee_source(events[state.order]) for state in orders),
        result_usd=None if result is None else _text(result),
        funding_usd=None,
        funding_status="unknown" if _has_funding(scope, outcome) else "none",
        result_with_funding_usd=None,
        outcome=outcome,
        opened_at=item.openings[0].sent_at,
        ends_at=item.ends_at,
        last_order_at=item.last_sent_at,
        finished_at=item.finished_at,
        updated_at=max(
            record.happened_at for state in orders for record in events[state.order].values()
        ),
        opening_orders=len(item.openings),
        closing_orders=len(item.closings),
        is_overdue=item.is_overdue(now),
    )


def add_funding(row: KeeperRoundView, reading: RoundFunding | None) -> KeeperRoundView:
    """Add what Kraken's account log proved about the funding of a round.

    Args:
        row: The round as its journal tells it.
        reading: The stored reading of this round, or None without one.

    Returns:
        The round with its funding. Nothing changes without a reading.
    """
    if reading is None or row.funding_status == "none":
        return row
    status, funding, result = reading.verdict.status, reading.verdict.funding_usd, row.result_usd
    with_funding = None
    if status == "complete" and funding is not None and result is not None:
        with_funding = _text(Decimal(result) + funding)
    return replace(
        row,
        funding_usd=None if funding is None else _text(funding),
        funding_status=status,
        result_with_funding_usd=with_funding,
    )


def describe_rounds(
    records: Mapping[KeeperScope, Iterable[KeeperRecord]], now: datetime
) -> list[KeeperRoundView]:
    """Describe every round of some contracts, newest first.

    Args:
        records: Records per wallet, mode and contract.
        now: Time of the read.

    Returns:
        One row per round, the newest opening first.
    """
    found: list[KeeperRoundView] = []
    for scope, scoped in records.items():
        events: dict[KeeperOrder, dict[str, KeeperRecord]] = {}
        listed = tuple(scoped)
        for record in listed:
            events.setdefault(record.order, {}).setdefault(record.event, record)
        found.extend(describe_round(scope, item, events, now) for item in read_rounds(listed))
    return sorted(found, key=lambda row: (row.opened_at, row.round_public_id), reverse=True)


async def list_keeper_rounds(
    repository: KeeperRepository, query: KeeperRoundQuery
) -> list[KeeperRoundView]:
    """Read the newest rounds of some wallets. Nothing is written.

    Args:
        repository: Database of the keeper journal.
        query: Wallets, time window, mode and limit.

    Returns:
        At most ``query.limit`` rounds, newest first.
    """
    since = (query.now - timedelta(days=query.days)).date()
    records = await load_wallet_records(repository, query.wallet_public_ids, since, query.mode)
    rows = describe_rounds(records, query.now)[: query.limit]
    readings = await load_round_fundings(repository, [row.round_public_id for row in rows])
    return [add_funding(row, readings.get(row.round_public_id)) for row in rows]
