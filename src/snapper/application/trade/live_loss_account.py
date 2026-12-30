"""Read what a live Kraken account is worth without getting in the way of its orders.

The two equity readings come from Kraken's public Spot REST documentation
(read in December 2026):

- ``TradeBalance`` (https://docs.kraken.com/api/docs/rest-api/get-trade-balance)
  defines ``eb`` as "Equivalent balance (combined balance of all currencies)"
  and ``n`` as "Unrealized net profit/loss of open spot margin positions". Both
  are valued in the requested ``asset``. ``eb`` + ``n`` is Kraken's reading. The
  documented equity ``e`` is not used, because it starts from ``tb``, which
  covers only the currencies that count as margin collateral.
- ``Balance`` (https://docs.kraken.com/api/docs/rest-api/get-account-balance)
  returns "all cash balances, net of pending withdrawals". Amounts held by open
  orders stay in it, so each unit counts once. Snapper's reading is that sum at
  its own marks, plus ``n``.

A sample reads ``Balance``, ``TradeBalance`` and ``Balance`` again. Every spot
fill, margin fee and margin close changes a balance, so equal balances around
the middle call prove that all three describe one moment.

``Ledgers`` (https://docs.kraken.com/api-reference/account-data/get-ledgers-info)
returns up to 50 entries per page, newest first. The cursor for the same
window determines advancement and completion, including after a short page.

The private calls share one nonce lock with order traffic. A read is skipped
while an order is in flight or the lock is taken, and tried again until the
sample's deadline.
"""

import asyncio
from collections import Counter
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import Protocol

from loguru import logger

from snapper.core.candle_price import candle_mark
from snapper.core.candle_price import mark_is_stale
from snapper.core.live_loss_risk import CLOCK_SKEW
from snapper.core.live_loss_risk import LEDGER_OVERLAP
from snapper.core.live_loss_risk import AssetMark
from snapper.core.live_loss_risk import LedgerBalance
from snapper.core.live_loss_risk import is_earn_move
from snapper.core.live_loss_risk import is_funding
from snapper.core.live_loss_risk import ledger_cut
from snapper.core.live_loss_risk import move_reconciled
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.core.live_wallet_risk import spot_valuation_asset
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.implementations.kraken import loss_guard_reads
from snapper.infrastructure.exchanges.implementations.kraken import turn_sleep
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

READ_DEADLINE: Final[timedelta] = timedelta(seconds=30)
"""Longest wait for the equity reads of one sample, including pauses and retakes."""
LEDGER_READ_DEADLINE: Final[timedelta] = timedelta(seconds=20)
"""Longest wait for one ledger walk pass after the equity read completes."""

_PAIRED_TYPES: Final = frozenset({"trade", "collateralconversion"})
_PAUSE_SECONDS: Final[float] = 0.25
_LEDGER_PAGES_PER_PASS: Final[int] = 3
"""Three pages cost 6 points of Kraken's call counter. A longer walk resumes later."""


class KrakenAccountReader(Protocol):
    """The private reads of the executor's own Kraken client."""

    async def read_wallet_account_id(self) -> str:
        """Read the identity of the account behind the key.

        Returns:
            Account identity.
        """
        ...

    async def read_account_balances(self) -> dict[str, Decimal]:
        """Read every balance, including EUR.

        Returns:
            Units by canonical asset.
        """
        ...

    async def read_eur_trade_balance(self) -> KrakenTradeBalance:
        """Read TradeBalance valued in EUR.

        Returns:
            Evidence fields in EUR.
        """
        ...

    async def read_venue_ledger_cursor_page(
        self, start: int, end: int, cursor: str | None
    ) -> KrakenLedgerCursorPage:
        """Read one cursor page of Ledgers, newest first.

        Args:
            start: Window start in epoch seconds.
            end: Window end in epoch seconds.
            cursor: Previous page's continuation token, or None for the first page.

        Returns:
            Entries and an optional next token for the same bounds.
        """
        ...

    def ledger_asset(self, asset: str) -> str:
        """Decode a ledger asset code like a balance asset code.

        Args:
            asset: Kraken asset code.

        Returns:
            Canonical asset code.
        """
        ...


@dataclass(frozen=True, slots=True)
class AccountReading:
    """One consistent view of the account.

    Attributes:
        balances: Units by canonical asset, including EUR.
        kraken_eur: Kraken's equity, ``eb`` + ``n``.
        unrealized_eur: Unrealized P&L of the open margin positions, ``n``.
        margin_open: Whether Kraken reports any margin position.
    """

    balances: dict[str, Decimal]
    kraken_eur: Decimal
    unrealized_eur: Decimal
    margin_open: bool


@dataclass(frozen=True, slots=True)
class LedgerReference:
    """The valid sample an Earn move is proven against.

    Attributes:
        read_between: Earliest and latest time of its balance read.
        balances: Its balances.
        seen_debits: Earn debits that some walk had read by its commit.
    """

    read_between: tuple[datetime, datetime]
    balances: dict[str, Decimal]
    seen_debits: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class LedgerPass:
    """What one ledger pass returned.

    Attributes:
        started_at: When the walk this pass belongs to began.
        entries: Every entry the walk has read so far, with canonical assets.
        complete: Whether the walk reached the end of its window.
    """

    started_at: datetime
    entries: tuple[KrakenLedgerEntry, ...]
    complete: bool

    def funding(self) -> dict[str, KrakenLedgerEntry]:
        """Include Earn credits until their matching debits are proven.

        Returns:
            Candidate entries by venue ledger ID, even during an incomplete walk.
        """
        return {entry.venue_ledger_id: entry for entry in self.entries if _funding_candidate(entry)}

    def earn_debits(self) -> list[str]:
        """List the Earn debits read so far, which no later credit may pair with.

        Returns:
            Venue ledger IDs, sorted.
        """
        return sorted(
            entry.venue_ledger_id
            for entry in self.entries
            if is_earn_move(entry.ledger_type, entry.subtype) and Decimal(entry.amount) < 0
        )

    def balances(self) -> list[LedgerBalance]:
        """Project entries onto the same Spot balances bracketed by the account read.

        Kraken's derivatives-prefixed postings can report collateral wallet balances.
        Keep the postings available for funding review and exclude their balances from
        Spot and Earn proofs.

        Returns:
            One balance per applicable entry.
        """
        return [
            _balance(entry)
            for entry in self.entries
            if not entry.ledger_type.startswith("derivatives")
        ]

    def internal_credits(
        self, reference: LedgerReference, current: dict[str, Decimal], marks: dict[str, AssetMark]
    ) -> set[str]:
        """Exempt only paired Earn legs posted after the reference balances were read.

        A posting already contained in those balances could otherwise pair
        with a later credit and count that credit as profit. The reference is
        found by its balances in the ledger, see
        :func:`snapper.core.live_loss_risk.ledger_cut`, so neither the time
        spent reading nor clock skew moves it. A debit that a walk had read by
        the reference's commit never pairs. Neither does a leg that shares
        its time with another posting inside the read bounds, because the
        cut cannot tell on which side of the balance read it lies.

        Args:
            reference: Valid sample the move is proven against.
            current: Balances being sampled.
            marks: Prices for the rounding tolerance.

        Returns:
            Credit ledger IDs covered by a matching debit in this walk.
        """
        if not self.complete:
            return set()
        low, high = (Decimal(str(moment.timestamp())) for moment in reference.read_between)
        previous = reference.balances
        spot_balances = tuple(self.balances())
        cut = ledger_cut(spot_balances, previous, marks, (low, high))
        if cut is None:
            return set()
        times = Counter(entry.ledger_time for entry in spot_balances)
        tied = {moment for moment, count in times.items() if count > 1 and low <= moment <= high}
        window = [entry for entry in self.entries if Decimal(entry.ledger_time) > cut]
        groups: dict[str, list[KrakenLedgerEntry]] = {}
        for entry in window:
            if entry.refid and is_earn_move(entry.ledger_type, entry.subtype):
                groups.setdefault(entry.refid, []).append(entry)
        balances = tuple(entry for entry in spot_balances if entry.ledger_time > cut)
        internal = set()
        for pair in groups.values():
            if len(pair) != 2 or {Decimal(entry.ledger_time) for entry in pair} & tied:
                continue
            debit, credit = sorted(pair, key=lambda entry: Decimal(entry.amount))
            if debit.venue_ledger_id in reference.seen_debits:
                continue
            if _matching_move(debit, credit) and move_reconciled(
                balances, (_balance(debit), _balance(credit)), previous, current, marks
            ):
                internal.add(credit.venue_ledger_id)
        return internal


def _funding_candidate(entry: KrakenLedgerEntry) -> bool:
    """A missing reference cannot prove that a purchase or conversion paid for a credit."""
    unlinked = entry.ledger_type in _PAIRED_TYPES and not entry.refid
    move = is_earn_move(entry.ledger_type, entry.subtype)
    return is_funding(entry.ledger_type, entry.subtype) or (
        (unlinked or move) and Decimal(entry.amount) > 0
    )


def _balance(entry: KrakenLedgerEntry) -> LedgerBalance:
    """Trace trades and collateral conversions directly. Earn credits are checked separately."""
    linked = entry.ledger_type in _PAIRED_TYPES
    return LedgerBalance(
        entry.asset,
        Decimal(entry.ledger_time),
        Decimal(entry.balance),
        Decimal(entry.amount) - Decimal(entry.fee),
        (entry.refid or None) if linked else None,
    )


def _matching_move(debit: KrakenLedgerEntry, credit: KrakenLedgerEntry) -> bool:
    """One debit must pay for exactly one credit of the same underlying asset."""
    return (
        Decimal(credit.amount) > 0
        and Decimal(debit.amount) == Decimal(credit.amount).copy_negate()
        and debit.asset != credit.asset
        and _spot_asset(debit.asset) == _spot_asset(credit.asset)
    )


def _spot_asset(asset: str) -> str:
    """Map Kraken Earn balances to their spot price without merging postings."""
    return spot_valuation_asset(asset)


class SplitReadingError(RuntimeError):
    """The account changed between the calls of one reading."""


@dataclass(frozen=True)
class PatientReader:
    """Run private reads only while no order needs the connection.

    Attributes:
        busy: Whether an order or another private call is in flight.
        deadline: When to give up, in the event loop's clock.
    """

    busy: Callable[[], bool]
    deadline: float

    async def read[ResultT](self, call: Callable[[], Awaitable[ResultT]]) -> ResultT:
        """Wait for a free moment, then run one read.

        Args:
            call: One private venue read.

        Returns:
            Its result.

        Raises:
            TimeoutError: When waiting for the connection or reading exceeds the budget.
        """
        loop = asyncio.get_running_loop()
        async with asyncio.timeout_at(self.deadline):
            while loop.time() < self.deadline:
                if not self.busy():
                    try:
                        with loss_guard_reads():
                            return await call()
                    except PrivateRestBusyError:
                        logger.debug("Live loss read yields to another private call")
                await turn_sleep(_PAUSE_SECONDS)
        raise TimeoutError("Kraken private read budget exhausted")


async def read_account(client: KrakenAccountReader, reader: PatientReader) -> AccountReading:
    """Read the account twice around its valuation, and once more if it moved.

    Args:
        client: The executor's Kraken client.
        reader: Policy that yields to order traffic.

    Returns:
        One consistent reading.

    Raises:
        SplitReadingError: When a fill or a margin close split the retake too.
    """
    try:
        return await _read_once(client, reader)
    except SplitReadingError:
        return await _read_once(client, reader)


async def _read_once(client: KrakenAccountReader, reader: PatientReader) -> AccountReading:
    """Take one bracketed reading."""
    with loss_guard_reads(bracket=True):
        before = await reader.read(client.read_account_balances)
        trade = await reader.read(client.read_eur_trade_balance)
        after = await reader.read(client.read_account_balances)
    if _held(before) != _held(after):
        raise SplitReadingError("Kraken balances changed during the reading")
    unrealized = Decimal(trade.n)
    return AccountReading(
        _held(after),
        Decimal(trade.eb) + unrealized,
        unrealized,
        any(Decimal(value) != 0 for value in (trade.m, trade.n, trade.c, trade.v)),
    )


def _held(balances: dict[str, Decimal]) -> dict[str, Decimal]:
    """Drop empty balances, which Kraken may list or omit."""
    return {asset: amount for asset, amount in balances.items() if amount}


@dataclass
class LedgerWalker:
    """Page through the account ledger, resuming a long walk on the next pass.

    Every continuation request uses the bounds frozen at the start of the walk.
    """

    client: KrakenAccountReader
    _walk: _Walk | None = field(default=None, init=False)

    @property
    def active(self) -> bool:
        """Return whether the next sample must resume an unfinished walk.

        Returns:
            Whether the walk still has pages to read.
        """
        return self._walk is not None

    async def advance(self, reader: PatientReader, through: datetime) -> LedgerPass:
        """Read up to three pages.

        Return already observed funding even if a later page fails. Only a
        completed walk may advance the cursor or explain a balance increase.
        A timeout retains the cursor. Other failures restart the walk from the
        same boundary so a rejected continuation cannot stall future reads.

        Args:
            reader: Policy that yields to order traffic.
            through: End of the last complete read.

        Returns:
            The entries read so far and whether the window is complete.
        """
        walk = self._walk
        if walk is None:
            walk = self._walk = _Walk(datetime.now(UTC), through - LEDGER_OVERLAP)
        try:
            for _ in range(_LEDGER_PAGES_PER_PASS):
                if await walk.next_page(self.client, reader):
                    self._walk = None
                    return walk.result(complete=True)
        except Exception as exc:
            if not isinstance(exc, TimeoutError):
                self._walk = None
            logger.warning("Live loss ledger read failed: {}", type(exc).__name__)
        return walk.result(complete=False)


@dataclass
class _Walk:
    """Progress through one frozen ledger window."""

    started_at: datetime
    start: datetime
    cursor: str | None = None
    cursors: set[str] = field(default_factory=set)
    entries: dict[str, KrakenLedgerEntry] = field(default_factory=dict)

    async def next_page(self, client: KrakenAccountReader, reader: PatientReader) -> bool:
        """Read one page and return whether it was the last one."""
        start, end = int(self.start.timestamp()), int((self.started_at + CLOCK_SKEW).timestamp())
        page = await reader.read(
            lambda: client.read_venue_ledger_cursor_page(start, end, self.cursor)
        )
        entries: dict[str, KrakenLedgerEntry] = {}
        for entry in page.entries:
            if not start < Decimal(entry.ledger_time) <= end:
                raise ValueError("Kraken live loss ledger entry fell outside the requested window")
            key = entry.venue_ledger_id
            canonical = replace(entry, asset=client.ledger_asset(entry.asset))
            previous = entries.get(key, self.entries.get(key))
            if previous is not None and previous != canonical:
                raise ValueError("Kraken live loss ledger entry changed during the walk")
            entries[key] = canonical
        self.entries.update(entries)
        next_cursor = page.next_cursor
        if next_cursor is None:
            return True
        if next_cursor in self.cursors:
            raise ValueError("Kraken live loss ledger cursor repeated")
        self.cursors.add(next_cursor)
        self.cursor = next_cursor
        return False

    def result(self, *, complete: bool) -> LedgerPass:
        """Return everything read so far."""
        return LedgerPass(self.started_at, tuple(self.entries.values()), complete)


async def read_marks(
    repository: Repository, wallet_id: str, assets: set[str]
) -> dict[str, AssetMark]:
    """Price assets at the lowest current EUR mark.

    An asset is priced by its EUR pair, and by its USD pair through every known
    EUR/USD rate. Fresh marks win over stale ones, and the lowest fresh one
    counts, so the equity is never overstated by the choice of a pair.

    Args:
        repository: Market and instrument evidence.
        wallet_id: Wallet whose instrument catalog applies.
        assets: Canonical assets to price.

    Returns:
        A mark for every asset that has ever been priced.
    """
    bases = {asset: _spot_asset(asset) for asset in assets - {SETTLEMENT_CURRENCY}}
    marks = await _spot_marks(repository, wallet_id, set(bases.values()) - {SETTLEMENT_CURRENCY})
    marks[SETTLEMENT_CURRENCY] = AssetMark(Decimal(1))
    return {asset: marks[base] for asset, base in bases.items() if base in marks}


async def _spot_marks(
    repository: Repository, wallet_id: str, wanted: set[str]
) -> dict[str, AssetMark]:
    """Share spot prices across Earn balances without merging their ledger histories."""
    if not wanted:
        return {}
    async with repository.session() as session:
        catalog = await LiveWalletStore(session, wallet_id).instruments()
    now = datetime.now(UTC)
    dollar = await _dollar_marks(repository, now)
    found: dict[str, list[AssetMark]] = {asset: [] for asset in wanted}
    if "USD" in wanted:
        found["USD"] = dollar
    for instrument_id, _, base, quote in catalog:
        if base not in wanted:
            continue
        candle = await repository.get_active_latest_1m_candle_price(instrument_id)
        mark = None if candle is None else _candle(candle["close"], candle["open_at"], now)
        if mark is None:
            continue
        if quote == SETTLEMENT_CURRENCY:
            found[base].append(mark)
        else:
            found[base] += [
                AssetMark(mark.price_eur * rate.price_eur, mark.stale or rate.stale)
                for rate in dollar
            ]
    return {asset: _lowest(marks) for asset, marks in found.items() if marks}


async def _dollar_marks(repository: Repository, now: datetime) -> list[AssetMark]:
    """Price one USD in EUR from every available pair."""
    marks: list[AssetMark] = []
    for row in await repository.get_active_usd_fx_candle_candidates(SETTLEMENT_CURRENCY):
        mark = _candle(row["close"], row["open_at"], now)
        if mark is None or {row["base"], row["quote"]} != {"USD", SETTLEMENT_CURRENCY}:
            continue
        rate = mark.price_eur if row["base"] == "USD" else 1 / mark.price_eur
        marks.append(AssetMark(rate, mark.stale))
    return marks


def _candle(close: float | None, open_at: datetime, now: datetime) -> AssetMark | None:
    """Read a candle close as a mark, or None when it is no price at all."""
    mark = candle_mark(close, open_at, now)
    return (
        None
        if mark is None
        else AssetMark(Decimal(str(mark[0])), bool(mark_is_stale(mark[1], now)))
    )


def _lowest(marks: list[AssetMark]) -> AssetMark:
    """Choose the lowest fresh mark, or the lowest stale one without any."""
    return min(marks, key=lambda mark: (mark.stale, mark.price_eur))
