"""Put the postings of a Kraken account into the order in which they happened.

Kraken lists the newest posting first and gives several postings the same time: the
fills of one order, or a conversion and the fee that it pays for. The order of a reply
proves nothing for these, and neither does the ledger ID. The running balance does.
Every posting carries the balance of its asset after it, so it can only follow the
posting that left the balance from which it started.

Two postings of one asset at one time fit in a single order, unless both moved nothing.
For more of them several orders can fit, for example when a balance returns to the same
value in between. All of these orders use the same postings, start from the same balance
and end with the same one. The cash comparison looks at nothing else, so it doesn't
depend on the choice. The asset code and the ledger ID settle it, only so that the same
postings always come back in the same order. They say nothing about time.

The order holds for each asset on its own. Two trades of one moment can come in one order
for their euros and in the other one for their coins, so nobody may conclude from it which
trade was first.

This module only sorts. It can't tell whether a posting is missing. The comparison still
checks every single balance.
"""

import re
from collections import Counter
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Context
from decimal import Decimal
from decimal import localcontext

from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_NUMBER = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_MAX_TEXT = 64
_PRECISION = 160


@dataclass(frozen=True)
class _Step:
    """One posting as a step from the balance before it to the balance after it."""

    row: VenueLedgerEntryRecord
    before: Decimal
    after: Decimal


def _is_number(text: str) -> bool:
    """Accept a plain decimal text that is no longer than a stored field."""
    return isinstance(text, str) and len(text) <= _MAX_TEXT and _NUMBER.fullmatch(text) is not None


def _ledger_id(row: VenueLedgerEntryRecord) -> str:
    """Name a posting, to settle a choice that the balances leave open."""
    return row.venue_ledger_id


def _step(row: VenueLedgerEntryRecord) -> _Step:
    """Work out from which balance a posting started."""
    after = Decimal(row.balance_text)
    return _Step(row, after - Decimal(row.amount_text) + Decimal(row.fee_text), after)


def _first_balance(steps: list[_Step], known: Decimal) -> Decimal:
    """Find the balance from which the postings of one time started.

    That is the known balance, if a posting starts there. Otherwise it is the balance
    that more postings leave than reach. If there is none, the postings return to where
    they started, and the first one decides.
    """
    leaving = Counter(step.before for step in steps)
    if known in leaving:
        return known
    reaching = Counter(step.after for step in steps)
    return next(
        (balance for balance, count in leaving.items() if count > reaching[balance]),
        steps[0].before,
    )


def _chained(steps: list[_Step], known: Decimal) -> list[_Step]:
    """Walk from balance to balance until every posting of one asset and time is used.

    A walk that ends early is continued from the last balance that a waiting posting
    leaves, and its postings go in there. Postings that no walk reaches come last.
    """
    waiting: dict[Decimal, list[_Step]] = {}
    for step in reversed(steps):
        waiting.setdefault(step.before, []).append(step)
    ended: list[_Step] = []
    walk: list[_Step] = []
    balance = _first_balance(steps, known)
    while waiting.get(balance) or walk:
        if waiting.get(balance):
            walk.append(waiting[balance].pop())
            balance = walk[-1].after
        else:
            ended.append(walk.pop())
            balance = ended[-1].before
    ended.reverse()
    return ended + [step for left in waiting.values() for step in reversed(left)]


def order_postings(
    rows: Sequence[VenueLedgerEntryRecord], opening: Mapping[str, str]
) -> tuple[VenueLedgerEntryRecord, ...]:
    """Sort postings by time, and those of one time by the running balance of their asset.

    Args:
        rows: Postings of one account in any order, each of them once.
        opening: Total of each raw asset before the first of these postings. An asset
            without a total here had none.

    Returns:
        The same postings in an order that doesn't depend on the given one. Where a number
        can't be read, they come back as they were given. Where the balances of one time
        don't fit together, no order is right, and the comparison refuses them.
    """
    texts = [
        text
        for row in rows
        for text in (row.ledger_time_text, row.amount_text, row.fee_text, row.balance_text)
    ]
    if not all(map(_is_number, (*opening.values(), *texts))):
        return tuple(rows)
    ordered: list[VenueLedgerEntryRecord] = []
    balances = {asset: Decimal(total) for asset, total in opening.items()}
    with localcontext(Context(prec=_PRECISION)):
        moments: dict[Decimal, dict[str, list[_Step]]] = {}
        for row in sorted(rows, key=_ledger_id):
            moment = moments.setdefault(Decimal(row.ledger_time_text), {})
            moment.setdefault(row.asset, []).append(_step(row))
        for _, moment in sorted(moments.items()):
            for asset, steps in sorted(moment.items()):
                chain = _chained(steps, balances.get(asset, Decimal(0)))
                balances[asset] = chain[-1].after
                ordered.extend(step.row for step in chain)
    return tuple(ordered)
