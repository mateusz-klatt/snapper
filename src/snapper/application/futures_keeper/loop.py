"""The loop of the futures target keeper.

Every pass reads the instructions and Kraken, asks the rules in
:mod:`snapper.core.futures_target_keeper` for the next step of each contract and carries it
out. The rules decide when to open and when to close. The loop keeps the promises that the
rules can't keep themselves:

- An opening order leaves only after its record is committed, and only if nobody else has a
  round open by then.
- Live manual open and close requests come from the durable ``futures_keeper_requests`` table
  and never from the retired ``futures_keeper_request`` setting.
- A closing order leaves even if the database is away. Its records are stored later.
- Kraken is asked for the fills of every order without an answer before the next step.
- A test by hand runs only with the key that its request was made with, and its position is
  touched only with a key of the same account. The key in memory counts for that, not the
  one that the database has by now.
- A request ends only on a stored fact about exactly its own order.
- What can't be read is unknown and never zero. An error with one contract doesn't keep the
  loop from closing the position in the other one.

Three things are known and accepted:

- An opening order whose record was stored just before the stop was set can still reach
  Kraken. It counts as an order on its way, and the stop finds it in the records.
- A closing order without an answer is followed by another one with a new ID. All closing
  orders are reduce-only, so a second one can't open anything.
- Nothing here protects two loops at the same time, or two accounts in one wallet, from each
  other. Production runs exactly one loop for one wallet with one account.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

from loguru import logger

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.manual_sync import ActiveManualPlan
from snapper.application.futures_keeper.manual_sync import ManualSyncContext
from snapper.application.futures_keeper.manual_sync import hard_wait_refusal_code
from snapper.application.futures_keeper.manual_sync import record_open_send_outcome
from snapper.application.futures_keeper.manual_sync import strategy_conflict_reason
from snapper.application.futures_keeper.manual_sync import sync_live_manual_requests
from snapper.application.futures_keeper.rehearsal import RehearsalVenue
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_live_exits
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionKind
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_target_keeper import BLIND_LOOKS
from snapper.core.futures_target_keeper import CLOSE_DEADLINE
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import UNREAD
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import find_troubles
from snapper.core.futures_target_keeper import is_unsettled_close
from snapper.core.futures_target_keeper import parse_close_deadline
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.futures_target_keeper import with_close_deadline
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum

BUSY_PAUSE: Final[float] = 15.0
"""Seconds between two passes while the switch is on or something is open."""

IDLE_PAUSE: Final[float] = 60.0
"""Seconds between two passes while there is nothing to do."""

CALL_PATIENCE: Final[float] = 45.0
"""Seconds after which the loop stops waiting for any call.

A connection that hangs must not keep the loop from closing the other positions.
"""

_DUE_CLOSE_REQUEST_PATIENCE: Final[float] = 1.0
"""Short bound for optional active-request reads ahead of a due manual close."""

_CLOCK_SKEW_MAX_AGE: Final[timedelta] = timedelta(minutes=5)
"""Maximum age of a cached Kraken server-clock offset used to bound closing orders."""

BAD_SETTINGS: Final[str] = "bad_settings"
"""A setting for this contract isn't valid, so nothing is opened.

That is also true for the last request. Whoever wrote it may have wanted to close everything.
"""

RECORDS_UNSAVED: Final[str] = "records_unsaved"
"""The database doesn't have all records yet. Another process may see an old state."""

RECORDS_UNREAD: Final[str] = "records_unread"
"""The records can't be read. The loop goes on with those that it remembers."""

LOSS_LIMIT_REACHED: Final[str] = "loss_limit_reached"
"""The keeper has lost as much as it may, so nothing is opened any more."""

KRAKEN_UNREADABLE: Final[str] = "kraken_unreadable"
"""Kraken's position could not be read several times in a row."""

ACCOUNT_UNPROVEN: Final[str] = "account_unproven"
"""Nobody has proven that an open test by hand is in the account of the loaded key.

Whatever this key shows or sends could be about another account. So nothing is read for the
contract, and nothing is sent.
"""

ROUND_UNKNOWN: Final[str] = "round_unknown"
"""A request names a round that the records don't have, so nobody knows how it ended."""

STEP_FAILED: Final[str] = "step_failed"
"""The loop met an error that it doesn't know."""

_NOTHING: Final[Decimal] = Decimal(0)
_NO_INSTRUCTIONS: Final[KeeperInstructions] = KeeperInstructions("off", None, None, None)


@dataclass(frozen=True, slots=True)
class KeeperStatus:
    """What the last pass did with one contract.

    Attributes:
        scope: Wallet, mode and contract.
        looked_at: When the pass looked at it.
        note: What was done, or what the keeper waits for.
        troubles: Stable codes of everything that a person has to know, or nothing.
        size: Own position as far as the records know, below zero for a short one.
        result_usd: Result after fees of all rounds in this mode that are over.
    """

    scope: KeeperScope
    looked_at: datetime
    note: str
    troubles: tuple[str, ...]
    size: Decimal
    result_usd: Decimal


@dataclass(frozen=True, slots=True)
class _Brief:
    """What the settings say about one contract, and whether they are valid."""

    target: KeeperTarget | None
    request: KeeperRequest | None
    is_wrong: bool
    live_exits: tuple[LiveExitIntent, ...] = ()

    @property
    def plan(self) -> KeeperPlan | None:
        """Return the plan, or None without a valid target."""
        return None if self.target is None else self.target.plan


@dataclass(frozen=True, slots=True)
class _StepContext:
    """Per-contract instructions, strategy wish, and durable manual plan for ``_carry_out``."""

    instructions: KeeperInstructions
    brief: _Brief
    signal: KeeperWish | None
    manual: ActiveManualPlan


@dataclass(slots=True)
class _Book:
    """What the loop remembers about one contract in one mode.

    Attributes:
        scope: Wallet, mode and contract.
        stored: Records that the database has.
        unsaved: Records that it doesn't have yet.
        shown: Size in the last look, or None after a look that showed nothing.
        repeats: Looks in a row that showed this size.
        blind_looks: Looks in a row that showed nothing.
    """

    scope: KeeperScope
    stored: list[KeeperRecord] = field(default_factory=list)
    unsaved: list[KeeperRecord] = field(default_factory=list)
    shown: Decimal | None = None
    repeats: int = 0
    blind_looks: int = 0

    @property
    def rounds(self) -> tuple[KeeperRound, ...]:
        """Return everything that the keeper has done with the contract."""
        return read_rounds([*self.stored, *self.unsaved])

    @property
    def ended(self) -> frozenset[str]:
        """Return the first orders of all rounds whose end the database has."""
        ends = (record.order for record in self.stored if record.event == FINISHED)
        return frozenset(order.client_order_id for order in ends)

    @property
    def held(self) -> Decimal:
        """Return the own position, below zero for a short one."""
        parts = (
            item.held if item.side == TradeSideEnum.BUY else -item.held
            for item in self.rounds
            if not item.is_over
        )
        return sum(parts, _NOTHING)

    @property
    def is_done(self) -> bool:
        """Report whether nothing is open and everything is stored."""
        return not self.unsaved and all(item.is_over for item in self.rounds)

    def see(self, position: KeeperPosition | None) -> KeeperPosition | None:
        """Count how often Kraken has shown the same position, or nothing at all."""
        if position is None:
            self.shown = None
            self.blind_looks += 1
            return None
        self.repeats = self.repeats + 1 if position.size == self.shown else 1
        self.shown = position.size
        self.blind_looks = 0
        return replace(position, repeats=self.repeats)


@dataclass(frozen=True, slots=True)
class _Tests:
    """The tests by hand with real money, and the account that the loaded key belongs to.

    Attributes:
        requests: Active requests of the wallet, or None if nobody could read them yet.
        key: Proven full DB binding of the loaded key, or None while unavailable.
        flat_times: Latest live close click time per contract, or None if never read yet.
        account: Proven account identity of the loaded key (from DB proof or direct venue
            key check), sufficient for reduce-only closing and scoped exit checks.
    """

    requests: tuple[LiveManualRequest, ...] | None = ()
    key: KeeperAccountBinding | None = None
    flat_times: Mapping[str, datetime] | None = field(default_factory=dict)
    account: KeeperAccountBinding | KeeperVerifiedAccount | None = None

    def find_obstacle(self, book: _Book) -> str | None:
        """Say why the open test of a contract must not be touched, or return None.

        If the request table could not be read yet after a restart, closing an open round
        still proceeds from the stored records and Kraken as on master.
        """
        if not self.requests:
            return None
        proven = self.account if self.account is not None else self.key
        is_here = all(
            item.is_on(proven)
            for item in self.requests
            if item.instrument == book.scope.instrument
            and item.first_sent_client_order_id is not None
        )
        return None if is_here else "the open test is not proven to be in this account"


def _merge_flat_times(
    current: dict[str, datetime] | None, updates: Mapping[str, datetime]
) -> dict[str, datetime]:
    """Merge newer live close timestamps per contract without forgetting earlier ones."""
    merged = dict(current or {})
    for instrument, asked_at in updates.items():
        prev = merged.get(instrument)
        if prev is None or asked_at > prev:
            merged[instrument] = asked_at
    return merged


def _signal_after_live_flat(
    scope: KeeperScope,
    rounds: Sequence[KeeperRound],
    signal: KeeperWish | None,
    tests: _Tests,
) -> KeeperWish | None:
    """Ignore live strategy signals decided at or before the latest durable ``flat`` click.

    Matches master's ``settings.choose_wish`` protection so a hanging manual close cannot
    arrive late and reduce a strategy position opened on a pre-``flat`` signal. When
    ``flat_times`` has never been read since startup, withhold opening signals until the
    table responds while never delaying any exit.
    """
    if scope.mode != "live" or signal is None:
        return signal
    if tests.flat_times is None:
        if signal.side is not None and all(item.is_over for item in rounds):
            return None
        return signal
    flat_at = tests.flat_times.get(scope.instrument)
    if flat_at is not None and signal.decided_at <= flat_at:
        return KeeperWish(None, flat_at, "an operator asked for no position")
    return signal


@dataclass(slots=True)
class _Desk:
    """One mode with its venue and its books.

    Attributes:
        mode: ``live`` or ``dry_run``.
        venue: Where the orders of this mode go.
        books: One book per contract.
        is_known: Whether the records have been read since the start.
        is_current: Whether the last try to read them worked.
        is_stopped: Whether no order may leave any more until somebody restarts the loop.
            The switch is turned off as well, and that is all a restart remembers. If the
            database never took it, a restarted loop goes on with the old switch. It can't
            open anything without that database either.
    """

    mode: KeeperMode
    venue: KeeperVenue
    books: dict[str, _Book]
    is_known: bool = False
    is_current: bool = False
    is_stopped: bool = False

    @property
    def result_usd(self) -> Decimal:
        """Return the result of all rounds of all contracts that are over."""
        return sum((total_result(book.rounds) for book in self.books.values()), _NOTHING)


async def _ask[T](what: str, call: Awaitable[T], *, patience: float = CALL_PATIENCE) -> T | None:
    """Wait for an answer, or log what went wrong and return None.

    The text of a venue error is safe to write down. Other errors can quote amounts, so only
    their type is logged.
    """
    try:
        async with asyncio.timeout(patience):
            return await call
    except Exception as error:
        detail = str(error) if isinstance(error, KeeperVenueError) else type(error).__name__
        logger.warning("Futures keeper: {} failed: {}", what, detail)
        return None


def _read_brief(instructions: KeeperInstructions, scope: KeeperScope) -> _Brief:
    """Read the settings of one contract. A wrong one counts as missing.

    No error may leave this function, whatever is written in the settings. Otherwise an open
    position would not be closed at its end.
    """
    target, request, is_wrong = None, None, False
    live_exits: tuple[LiveExitIntent, ...] = ()
    try:
        target = read_target(instructions.targets, scope)
    except Exception as error:
        logger.warning("Futures keeper: the target of {} is wrong: {}", scope.instrument, error)
        is_wrong = True
    try:
        request = read_request(instructions.request_for(scope.mode), scope)
    except Exception as error:
        logger.warning("Futures keeper: the last request is wrong: {}", error)
        is_wrong = True
    try:
        live_exits = read_live_exits(instructions.live_exits, scope)
    except Exception as error:
        logger.warning("Futures keeper: the live exit intent is wrong: {}", error)
        is_wrong = True
    return _Brief(target, request, is_wrong, live_exits)


def _account_key(
    account: KeeperAccountBinding | KeeperVerifiedAccount,
) -> tuple[str, str, str]:
    """Return the stable ``(wallet, native_account, environment)`` scoping key."""
    return (account.wallet_public_id, account.native_account_id, account.environment)


def _has_due_round(book: _Book, now: datetime, *, strategy_only: bool) -> bool:
    """Report whether ``book`` holds an open round whose scheduled exit time has arrived."""
    for item in book.rounds:
        if item.is_over or now < item.ends_at:
            continue
        if strategy_only and item.first.round_number != 0:
            continue
        return True
    return False


def _live_exit_matches_account(
    live_exit: LiveExitIntent,
    account: KeeperAccountBinding | KeeperVerifiedAccount | None,
) -> bool:
    """Return True only when ``account`` positively proves ``live_exit``'s account and env."""
    return account is not None and _account_key(account) == (
        live_exit.wallet_public_id,
        live_exit.native_account_id,
        live_exit.environment,
    )


def _matching_live_exit(
    live_exits: Sequence[LiveExitIntent],
    account: KeeperAccountBinding | KeeperVerifiedAccount | None,
) -> LiveExitIntent | None:
    """Return the newest live exit intent matching ``account``'s exact wallet, UID, and env."""
    if account is None:
        return None
    matches = [item for item in live_exits if _live_exit_matches_account(item, account)]
    return matches[-1] if matches else None


def _live_exit_wish(
    scope: KeeperScope,
    rounds: Sequence[KeeperRound],
    live_exits: Sequence[LiveExitIntent],
    account: KeeperAccountBinding | KeeperVerifiedAccount | None,
) -> KeeperWish | None:
    """Return a round-scoped close wish only when ``account`` proves the exit's account."""
    live_exit = _matching_live_exit(live_exits, account)
    if live_exit is None:
        return None
    matched = next((item for item in rounds if live_exit.matches_round(scope, item)), None)
    if matched is None:
        return None
    return KeeperWish(None, live_exit.asked_at, live_exit.reason, matched.first.round_number)


def _name_problems(statuses: Sequence[KeeperStatus], has_database: bool) -> tuple[str, ...]:
    """Say what went wrong in a pass, without any amount."""
    found = [
        f"{status.scope.instrument} ({status.scope.mode}): {', '.join(status.troubles)}"
        for status in statuses
        if status.troubles
    ]
    return tuple(found if has_database else ["the database doesn't answer", *found])


def _unanswered(rounds: Sequence[KeeperRound], now: datetime) -> list[KeeperOrder]:
    """Return orders without an answer in open/recent rounds plus any unsettled closing order."""
    return [
        state.order
        for item in rounds
        for state in (*item.openings, *item.closings)
        if state.outcome is None
        and (
            item.finished_at is None
            or now - item.finished_at < NEWS_TIME
            or (state.order.purpose == "close" and is_unsettled_close(state))
        )
    ]


def _unanswered_closings(rounds: Sequence[KeeperRound]) -> list[KeeperRecord]:
    """Return closing ``SENT`` records across all rounds whose remainder is still unsettled."""
    return [
        KeeperRecord(state.order, SENT, state.side, state.size, state.sent_at, reason=state.reason)
        for item in rounds
        for state in item.closings
        if is_unsettled_close(state)
    ]


class FuturesTargetKeeper:
    """Holds what the paper strategies decided, one small position per contract."""

    def __init__(
        self,
        tables: KeeperTables,
        kraken: KeeperVenue,
        wallet_public_id: str,
        clock: Callable[[], datetime],
        *,
        credential: KeeperCredential | KeeperAccountBinding | None,
    ) -> None:
        """Remember where everything comes from. Nothing is read before the first pass.

        Args:
            tables: Settings, signals, records, and durable manual requests.
            kraken: The real venue.
            wallet_public_id: Wallet with the futures account.
            clock: Returns the current time.
            credential: Environment and revision of the key that the venue signs with (or its
                pre-verified :class:`KeeperAccountBinding` handed over at startup so a rotated
                key of the same account never delays a due close when proof reads are down),
                or None if nobody knows them. Then no test by hand runs.
        """
        self._tables = tables
        self._clock = clock
        self._wallet_public_id = wallet_public_id
        if isinstance(credential, KeeperAccountBinding):
            self._credential: KeeperCredential | None = credential.credential
            self._key: KeeperAccountBinding | None = credential
            self._account: KeeperAccountBinding | KeeperVerifiedAccount | None = credential
        else:
            self._credential = credential
            self._key = None
            self._account = None
        self._requests: tuple[LiveManualRequest, ...] | None = None
        self._flat_times: dict[tuple[str, str, str], dict[str, datetime]] = {}
        self._venue_clock_skew: tuple[timedelta, datetime] | None = None
        venues: dict[KeeperMode, KeeperVenue] = {
            "live": kraken,
            "dry_run": RehearsalVenue(kraken, self._played_position),
        }
        self._desks = {
            mode: _Desk(
                mode,
                venue,
                {
                    name: _Book(KeeperScope(wallet_public_id, mode, name))
                    for name in KEEPER_CONTRACTS
                },
            )
            for mode, venue in venues.items()
        }
        self._end = asyncio.Event()
        self.statuses: tuple[KeeperStatus, ...] = ()
        """What the last pass did with every contract that it looked at."""
        self.problems: tuple[str, ...] = ()
        """What a person has to know about the last pass. It never names an amount."""
        self.passed_at = clock()
        """When the last pass ended, or when the loop was made if there was none."""

    def _played_position(self, instrument: str) -> Decimal:
        """Return the position that the rehearsal holds in a contract."""
        return self._desks["dry_run"].books[instrument].held

    def knows(self, client_order_id: str | None) -> bool:
        """Report whether an order at Kraken belongs to the keeper.

        The loop remembers every order before it sends it, also without the database.

        Args:
            client_order_id: The ID that Kraken got with the order, or None without one.

        Returns:
            True if the keeper has a record of this live order.
        """
        return any(
            record.order.client_order_id == client_order_id
            for book in self._desks["live"].books.values()
            for record in (*book.stored, *book.unsaved)
        )

    async def run(self) -> None:
        """Make one pass after the other until the task is cancelled or :meth:`stop` is called."""
        while not self._end.is_set():
            is_busy = await self.make_pass()
            await self._rest(BUSY_PAUSE if is_busy else IDLE_PAUSE)

    def stop(self) -> None:
        """End the loop after the current pass. No opening order leaves from now on.

        A successor for the same wallet may start right away, and it takes over the position.
        """
        self._end.set()

    async def _rest(self, seconds: float) -> None:
        """Wait for the next pass, but not longer than until the loop has to end."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(seconds):
                await self._end.wait()

    async def make_pass(self) -> bool:
        """Look at every contract once and do what the rules say.

        Returns:
            True if the next pass has to come soon: the switch is on, something is open or
            not stored yet, a manual request is active, or the database didn't answer.
        """
        answer = await _ask("reading the settings", self._tables.read_instructions())
        instructions = _NO_INSTRUCTIONS if answer is None else answer
        if instructions.switch != "off" and any(desk.is_stopped for desk in self._desks.values()):
            await self._turn_off()
        statuses: list[KeeperStatus] = []
        for desk in self._desks.values():
            statuses.extend(await self._visit(desk, instructions))
        self.statuses = tuple(statuses)
        has_database = answer is not None and all(desk.is_known for desk in self._desks.values())
        self.problems = _name_problems(statuses, has_database)
        self.passed_at = self._clock()
        return bool(statuses) or not has_database

    async def _visit(self, desk: _Desk, instructions: KeeperInstructions) -> list[KeeperStatus]:
        """Handle all contracts of a mode, prioritizing due scheduled closes ahead of lookups."""
        await self._load(desk)
        if not desk.is_known:
            return []
        if desk.mode != "live":
            is_done = all(book.is_done for book in desk.books.values())
            if is_done and not instructions.allows(desk.mode):
                return []
            return [
                await self._handle(desk, book, instructions, _Tests())
                for book in desk.books.values()
            ]
        return await self._visit_live(desk, instructions)

    async def _visit_live(
        self, desk: _Desk, instructions: KeeperInstructions
    ) -> list[KeeperStatus]:
        """Dispatch due scheduled closes immediately, then run manual/cutoff sync for the rest."""
        now = self._clock()
        by_name: dict[str, KeeperStatus] = {}
        due_strategy = [
            book for book in desk.books.values() if _has_due_round(book, now, strategy_only=True)
        ]
        for book in due_strategy:
            by_name[book.scope.instrument] = await self._handle(
                desk,
                book,
                instructions,
                _Tests(requests=(), key=self._key, flat_times=None, account=self._account),
            )
        due_manual = [
            book
            for book in desk.books.values()
            if book.scope.instrument not in by_name
            and _has_due_round(book, now, strategy_only=False)
        ]
        if due_manual:
            due_tests = await self._read_due_manual_tests()
            for book in due_manual:
                by_name[book.scope.instrument] = await self._handle(
                    desk, book, instructions, due_tests
                )
        remaining = [book for book in desk.books.values() if book.scope.instrument not in by_name]
        if not remaining:
            return [by_name[name] for name in desk.books if name in by_name]
        remaining_idle = all(book.is_done for book in remaining) and not instructions.allows("live")
        tests = await self._read_tests(
            read_requests=not due_manual,
            read_flats=not remaining_idle,
        )
        is_done = all(book.is_done for book in desk.books.values())
        if not by_name and is_done and not instructions.allows("live") and not tests.requests:
            return []
        for book in remaining:
            by_name[book.scope.instrument] = await self._handle(desk, book, instructions, tests)
        return [by_name[name] for name in desk.books if name in by_name]

    async def _read_due_manual_tests(self) -> _Tests:
        """Read only bounded active requests and missing account proof for a due manual close."""
        found = await _ask(
            "reading manual requests",
            self._tables.list_active_live_requests(self._wallet_public_id),
            patience=_DUE_CLOSE_REQUEST_PATIENCE,
        )
        if found is not None:
            self._requests = found
        if self._account is None and self._credential is not None:
            await self._resolve_loaded_account(patience=_DUE_CLOSE_REQUEST_PATIENCE)
        proven = self._proven_account()
        cached_flats = None if proven is None else self._flat_times.get(_account_key(proven))
        return _Tests(self._requests, self._key, cached_flats, self._account)

    def _proven_account(self) -> KeeperAccountBinding | KeeperVerifiedAccount | None:
        """Return the loaded key's verified account identity when known."""
        return self._account if self._account is not None else self._key

    async def _resolve_loaded_account(self, *, patience: float = CALL_PATIENCE) -> None:
        """Resolve the loaded key's binding from DB proof or direct venue verification."""
        if self._key is None and self._credential is not None:
            self._key = await _ask(
                "reading the account of the loaded key",
                self._tables.resolve_loaded_binding(self._wallet_public_id, self._credential),
                patience=patience,
            )
            if self._key is not None:
                self._account = self._key
        if self._account is None and self._credential is not None:
            uid = await _ask(
                "verifying the loaded key account at Kraken",
                self._desks["live"].venue.read_account_uid(),
                patience=patience,
            )
            if uid is not None:
                self._account = KeeperVerifiedAccount(
                    self._wallet_public_id, uid, self._credential.environment
                )

    async def _read_tests(self, *, read_requests: bool = True, read_flats: bool = True) -> _Tests:
        """Read active manual requests, account-scoped close timestamps, and key account.

        The loop remembers all three scoped to the verified ``(wallet, native_account,
        environment)`` so switching accounts or environments never leaks an earlier cutoff.
        """
        if read_requests:
            found = await _ask(
                "reading manual requests",
                self._tables.list_active_live_requests(self._wallet_public_id),
            )
            if found is not None:
                self._requests = found
        await self._resolve_loaded_account()
        proven = self._proven_account()
        scoped_flats: dict[str, datetime] | None = None
        if proven is not None:
            acct_key = _account_key(proven)
            if read_flats:
                closes = await _ask(
                    "reading latest manual closes",
                    self._tables.latest_live_close_times(
                        self._wallet_public_id,
                        native_account_id=proven.native_account_id,
                        environment=proven.environment,
                    ),
                )
                if closes is not None:
                    self._flat_times[acct_key] = _merge_flat_times(
                        self._flat_times.get(acct_key), closes
                    )
            active_closes = {
                item.instrument: item.created_at
                for item in self._requests or ()
                if item.action == "close" and item.is_on(proven)
            }
            if active_closes:
                self._flat_times[acct_key] = _merge_flat_times(
                    self._flat_times.get(acct_key), active_closes
                )
            scoped_flats = self._flat_times.get(acct_key)
        return _Tests(self._requests, self._key, scoped_flats, self._account)

    async def _load(self, desk: _Desk) -> bool:
        """Read the records of a mode, so that the loop also knows what another one did.

        Without an answer the loop goes on with what it remembers.
        """
        found = await _ask("reading the records", self._tables.load(desk.mode))
        desk.is_current = found is not None
        if found is None:
            return False
        for book in desk.books.values():
            book.stored = found.get(book.scope, [])
        desk.is_known = True
        return True

    async def _handle(
        self,
        desk: _Desk,
        book: _Book,
        instructions: KeeperInstructions,
        tests: _Tests,
    ) -> KeeperStatus:
        """Make one step with one contract. An error ends this step and not the pass."""
        try:
            return await self._make_step(desk, book, instructions, tests)
        except Exception:
            logger.exception("Futures keeper: the step for {} failed", book.scope.instrument)
            return KeeperStatus(
                book.scope,
                self._clock(),
                "the step failed",
                (STEP_FAILED,),
                book.held,
                desk.result_usd,
            )

    async def _make_step(
        self,
        desk: _Desk,
        book: _Book,
        instructions: KeeperInstructions,
        tests: _Tests,
    ) -> KeeperStatus:
        """Look at one contract, ask the rules and carry out their answer."""
        obstacle = tests.find_obstacle(book)
        if obstacle is not None:
            return await self._hold(desk, book, obstacle)
        brief = _read_brief(instructions, book.scope)
        rounds, look, signal, manual = await self._look(desk, book, instructions, brief, tests)
        step = decide(brief.plan, rounds, look)
        if step == UNREAD and look.position is not None:
            reading = desk.venue.read_account(book.scope.instrument)
            account = await _ask("reading the account", reading)
            look = replace(look, now=self._clock(), account=account)
            step = decide(brief.plan, rounds, look)
        if isinstance(step, KeeperRecord) and desk.is_stopped:
            step = KeeperWait("the keeper has stopped, because Kraken ignored reduce-only")
        if isinstance(step, KeeperWait) and manual.pending_open is not None:
            refusal = hard_wait_refusal_code(step.reason)
            if refusal is not None:
                await _ask(
                    "refusing manual open",
                    self._tables.mark_live_refused(
                        manual.pending_open.public_id, refusal, now=look.now
                    ),
                )
        if isinstance(step, KeeperRecord):
            await self._carry_out(
                desk, book, step, _StepContext(instructions, brief, signal, manual), look
            )
        limit = None if brief.plan is None else -brief.plan.loss_limit_usd
        own = (
            (brief.is_wrong, BAD_SETTINGS),
            (desk.is_stopped, REDUCE_ONLY_IGNORED),
            (bool(book.unsaved), RECORDS_UNSAVED),
            (not desk.is_current, RECORDS_UNREAD),
            (limit is not None and look.result_usd <= limit, LOSS_LIMIT_REACHED),
            (book.blind_looks >= BLIND_LOOKS, KRAKEN_UNREADABLE),
            (manual.is_lost, ROUND_UNKNOWN),
        )
        troubles = (*find_troubles(rounds, look), *(code for is_true, code in own if is_true))
        return KeeperStatus(book.scope, look.now, step.reason, troubles, book.held, desk.result_usd)

    async def _hold(self, desk: _Desk, book: _Book, obstacle: str) -> KeeperStatus:
        """Leave a contract alone, and only write down what the database doesn't have yet."""
        await self._store(book, [])
        now, result = self._clock(), desk.result_usd
        return KeeperStatus(book.scope, now, obstacle, (ACCOUNT_UNPROVEN,), book.held, result)

    async def _look(
        self,
        desk: _Desk,
        book: _Book,
        instructions: KeeperInstructions,
        brief: _Brief,
        tests: _Tests,
    ) -> tuple[tuple[KeeperRound, ...], KeeperLook, KeeperWish | None, ActiveManualPlan]:
        """Read everything except the account, which only an opening order needs."""
        signal = None
        if brief.target is not None:
            reading = self._tables.read_wish(brief.target, self._clock())
            signal = await _ask("reading the signal", reading)
        await self._collect_fills(desk, book)
        shown = await _ask("reading the position", desk.venue.read_position(book.scope.instrument))
        position = book.see(shown)
        if position is not None and desk.mode == "live":
            self._venue_clock_skew = (position.server_time - position.read_at, position.read_at)
        now, rounds = self._clock(), book.rounds
        proven = tests.account if tests.account is not None else tests.key
        effective_tests = self._apply_live_exit_cutoff(book.scope, brief.live_exits, proven, tests)
        flat_cutoff = (
            None
            if effective_tests.flat_times is None
            else effective_tests.flat_times.get(book.scope.instrument)
        )
        manual = ActiveManualPlan()
        if tests.requests:
            sync_ctx = ManualSyncContext(
                scope=book.scope,
                target=brief.target,
                is_wrong=brief.is_wrong,
                rounds=rounds,
                signal=signal,
                instructions=instructions,
                result_usd=desk.result_usd,
                now=now,
                key=tests.key,
                ended=book.ended,
                flat_cutoff=flat_cutoff,
            )
            synced = await _ask(
                "reconciling manual requests",
                sync_live_manual_requests(self._tables, tests.requests, sync_ctx),
            )
            if synced is not None:
                manual = synced
        wish = self._select_wish(
            book.scope,
            rounds,
            _StepContext(instructions, brief, signal, manual),
            effective_tests,
            now,
        )
        look = KeeperLook(
            now=now,
            wish=wish,
            obstacle=(
                "a setting is wrong" if brief.is_wrong else instructions.obstacle_for(desk.mode)
            ),
            result_usd=desk.result_usd,
            position=position,
            blind_looks=book.blind_looks,
        )
        return rounds, look, signal, manual

    def _select_wish(
        self,
        scope: KeeperScope,
        rounds: tuple[KeeperRound, ...],
        ctx: _StepContext,
        tests: _Tests,
        now: datetime,
    ) -> KeeperWish | None:
        """Choose the effective wish, prioritizing verified matching exits over stale holds."""
        proven = tests.account if tests.account is not None else tests.key
        effective_tests = self._apply_live_exit_cutoff(scope, ctx.brief.live_exits, proven, tests)
        exit_wish = _live_exit_wish(scope, rounds, ctx.brief.live_exits, proven)
        if ctx.manual.override_strategy:
            if ctx.manual.wish is not None:
                return ctx.manual.wish
            return exit_wish if exit_wish is not None and not ctx.manual.is_lost else None
        if exit_wish is not None:
            return exit_wish
        effective_signal = _signal_after_live_flat(scope, rounds, ctx.signal, effective_tests)
        return choose_wish(rounds, ctx.brief.request, effective_signal, now)

    def _apply_live_exit_cutoff(
        self,
        scope: KeeperScope,
        live_exits: Sequence[LiveExitIntent],
        proven: KeeperAccountBinding | KeeperVerifiedAccount | None,
        tests: _Tests,
    ) -> _Tests:
        """Merge account-verified exit cutoffs or withhold opens while account is unproven."""
        if not live_exits:
            return tests
        matched = _matching_live_exit(live_exits, proven)
        if proven is not None and matched is not None:
            acct_key = _account_key(proven)
            self._flat_times[acct_key] = _merge_flat_times(
                self._flat_times.get(acct_key), {scope.instrument: matched.asked_at}
            )
            return replace(tests, flat_times=self._flat_times[acct_key])
        return replace(tests, flat_times=None) if proven is None else tests

    async def _collect_fills(self, desk: _Desk, book: _Book) -> None:
        """Reconcile unsettled closings status-first per order, then read remaining fills."""
        for sent in _unanswered_closings(book.rounds):
            reconciled = await _ask(
                "reconciling an unanswered closing order",
                desk.venue.reconcile_closings([sent]),
            )
            known = {(record.order, record.event) for record in (*book.stored, *book.unsaved)}
            extra = [rec for rec in reconciled or () if (rec.order, rec.event) not in known]
            await self._store(book, extra)
        wanted = _unanswered(book.rounds, self._clock())
        fills = await _ask("reading the fills", desk.venue.read_fills(wanted)) if wanted else None
        known = {(record.order, record.event) for record in (*book.stored, *book.unsaved)}
        news = [fill for fill in fills or () if (fill.order, fill.event) not in known]
        await self._store(book, news)

    async def _store(self, book: _Book, news: Sequence[KeeperRecord]) -> None:
        """Remember records, and write down everything that the database doesn't have yet."""
        book.unsaved.extend(news)
        if not book.unsaved:
            return
        if await _ask("storing records", self._tables.save(book.unsaved)) is not None:
            book.stored.extend(book.unsaved)
            book.unsaved.clear()

    def _close_deadline(self, book: _Book, step: KeeperRecord, look: KeeperLook) -> datetime | None:
        """Derive a venue-clock-safe closing ``processBefore`` deadline, or None for recovery.

        Uses the freshest Kraken ``serverTime`` (or a recent observed skew) so a slow
        executor clock never emits an already-expired deadline. Falls back to an unbounded
        reduce-only close when no trustworthy venue clock estimate exists or after an earlier
        closing attempt on the same round expired.
        """
        current_round = next(
            (
                item
                for item in book.rounds
                if (item.first.trading_day, item.first.round_number)
                == (step.order.trading_day, step.order.round_number)
            ),
            None,
        )
        if (
            current_round is not None
            and current_round.closings
            and current_round.closings[-1].outcome == EXPIRED
        ):
            return None
        if look.position is not None:
            venue_now = max(step.happened_at, look.position.server_time)
            return venue_now + CLOSE_DEADLINE
        if (
            self._venue_clock_skew is not None
            and step.happened_at - self._venue_clock_skew[1] <= _CLOCK_SKEW_MAX_AGE
        ):
            skew = self._venue_clock_skew[0]
            venue_now = max(step.happened_at, step.happened_at + skew)
            return venue_now + CLOSE_DEADLINE
        return None

    def _send_deadline(
        self, desk: _Desk, is_opening: bool, step: KeeperRecord, ctx: _StepContext
    ) -> datetime | None:
        """Return the effective venue deadline for a live opening or closing order."""
        if not is_opening:
            return parse_close_deadline(step.reason) if desk.mode == "live" else None
        if ctx.manual.expires_at is None:
            return None
        assert ctx.brief.target is not None
        return min(
            ctx.manual.expires_at,
            next_strategy_reservation_start(ctx.brief.target, self._clock()),
        )

    def _stamp_step(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        is_opening: bool,
        look: KeeperLook,
    ) -> KeeperRecord:
        """Attach a venue-clock-safe ``processBefore`` deadline to a live closing ``SENT``."""
        if not is_opening and step.event != FINISHED and desk.mode == "live":
            close_deadline = self._close_deadline(book, step, look)
            if close_deadline is not None:
                return replace(step, reason=with_close_deadline(step.reason, close_deadline))
        return step

    async def _carry_out(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        ctx: _StepContext,
        look: KeeperLook,
    ) -> None:
        """Store the record of a step, update durable manual state, and send its order."""
        manual = ctx.manual
        is_opening = step.event != FINISHED and step.order.purpose == "open"
        if is_opening and not await self._may_open(desk, book, step, ctx):
            return
        step = self._stamp_step(desk, book, step, is_opening, look)
        if not is_opening:
            await self._store(book, [step])
        if step.event == FINISHED:
            await self._mark_manual_finished(step, manual)
            return
        if not is_opening:
            await self._mark_manual_closing(step, manual)
        expires_at = self._send_deadline(desk, is_opening, step, ctx)
        send_call = (
            desk.venue.send(step, expires_at=expires_at)
            if expires_at is not None
            else desk.venue.send(step)
        )
        answer = await _ask("sending an order", send_call)
        if answer is None:
            answer = KeeperAnswer(None, NO_REPLY)
        if answer.record is not None:
            await self._store(book, [answer.record])
        if is_opening and manual.pending_open is not None:
            await _ask(
                "recording manual open outcome",
                record_open_send_outcome(
                    self._tables, manual.pending_open, step, answer, self._clock()
                ),
            )
        elif not is_opening and answer.record is None:
            await self._mark_manual_close_unknown(step, manual)
        if answer.problem == REDUCE_ONLY_IGNORED:
            desk.is_stopped = True
            await self._turn_off()

    async def _mark_manual_closing(self, step: KeeperRecord, manual: ActiveManualPlan) -> None:
        """Transition a manual close child or auto-closing open parent into ``closing``."""
        close_req, open_req = manual.close_of(step.order), manual.open_of(step.order)
        if (
            close_req is not None
            and close_req.status == "claimed"
            and (open_req is None or open_req.status in ("open", "venue_unknown", "claimed"))
        ):
            await _ask(
                "marking manual close closing", self._tables.mark_live_closing(close_req.public_id)
            )
            return
        if open_req is not None and open_req.status == "open":
            await _ask(
                "marking manual open closing", self._tables.mark_live_closing(open_req.public_id)
            )

    async def _mark_manual_close_unknown(
        self, step: KeeperRecord, manual: ActiveManualPlan
    ) -> None:
        """Mark an active close child or auto-closing open parent ``venue_unknown`` on no reply."""
        close_req, open_req = manual.close_of(step.order), manual.open_of(step.order)
        if close_req is not None:
            await _ask(
                "marking manual close unknown",
                self._tables.mark_live_venue_unknown(close_req.public_id),
            )
            return
        if open_req is not None:
            await _ask(
                "marking manual open unknown",
                self._tables.mark_live_venue_unknown(open_req.public_id),
            )

    async def _mark_manual_finished(self, step: KeeperRecord, manual: ActiveManualPlan) -> None:
        """Mark a finished manual close child or opened parent terminally ``closed``.

        The database refuses that until it has the end of the round. If this fails, a later
        pass finds the stored end and does the same, also after a restart.
        """
        close_req, open_req = manual.close_of(step.order), manual.open_of(step.order)
        now = self._clock()
        if close_req is not None:
            await _ask(
                "marking manual close closed",
                self._tables.mark_live_closed(close_req.public_id, now=now),
            )
            return
        if open_req is not None and open_req.opened_at is not None:
            await _ask(
                "marking manual open closed",
                self._tables.mark_live_closed(open_req.public_id, now=now),
            )

    async def _turn_off(self) -> None:
        """Set the switch to off. If that fails, the next pass tries it again."""
        await _ask("turning the switch off", self._tables.turn_off())

    async def _may_open(
        self, desk: _Desk, book: _Book, step: KeeperRecord, ctx: _StepContext
    ) -> bool:
        """Commit the record of an opening order and report whether the order may leave.

        If nobody knows whether the record is stored, or if it was stored before, the order
        stays here. The next pass reads what the database says. If the record is new, no
        other loop can send the order. So when it doesn't leave, it has certainly expired.

        The settings are read again as well. Somebody may have set the stop, turned the switch
        off or asked for something in this mode since the pass began.
        """
        manual_open = ctx.manual.pending_open if desk.mode == "live" else None
        if manual_open is not None:
            conflict = strategy_conflict_reason(ctx.brief.target, book.rounds, self._clock())
            if conflict is not None:
                await _ask(
                    "refusing manual open on strategy conflict",
                    self._tables.mark_live_refused(
                        manual_open.public_id, STRATEGY_CONFLICT_REASON, now=self._clock()
                    ),
                )
                return False
        if desk.mode == "live":
            decided_at = (
                manual_open.created_at
                if manual_open is not None
                else (ctx.signal.decided_at if ctx.signal is not None else None)
            )
            claim_call = (
                self._tables.claim_live_opening(
                    step,
                    manual_request_id=manual_open.public_id,
                    key=self._key,
                    now=self._clock,
                    decided_at=decided_at,
                )
                if manual_open is not None
                else self._tables.claim_live_opening(
                    step,
                    key=self._proven_account(),
                    decided_at=decided_at,
                )
            )
            claimed = await _ask("claiming a live opening order", claim_call)
        else:
            claimed = (
                await _ask("storing a rehearsal opening order", self._tables.save([step])) == 1
            )
        if not claimed:
            return False
        book.stored.append(step)
        own = (step.order.trading_day, step.order.round_number)
        is_alone = await self._load(desk) and all(
            item.is_over or (item.first.trading_day, item.first.round_number) == own
            for item in book.rounds
        )
        newest = await _ask("reading the settings again", self._tables.read_instructions())
        flat_clear = await self._live_flat_clear_at_fence(desk, book, newest, ctx)
        now = self._clock()
        is_same = newest is not None and (
            newest.seen_by(desk.mode) == ctx.instructions.seen_by(desk.mode)
        )
        is_wanted = is_same and flat_clear and not self._end.is_set()
        within_expiry = (
            manual_open is None
            or manual_open.expires_at is None
            or now.astimezone(UTC) < manual_open.expires_at
        )
        strategy_clear = True
        if manual_open is not None:
            assert ctx.brief.target is not None
            strategy_clear = not is_strategy_window_active(ctx.brief.target, now)
        if (
            is_alone
            and is_wanted
            and within_expiry
            and strategy_clear
            and now - step.happened_at <= SEND_WINDOW
        ):
            return True
        dropped = KeeperRecord(
            step.order, EXPIRED, step.side, _NOTHING, now, reason="the order did not leave"
        )
        await self._store(book, [dropped])
        if manual_open is not None:
            drop_kind: ConclusiveNoExecutionKind = (
                "venue_expired" if not within_expiry else "send_never_invoked"
            )
            drop_reason = (
                "live_halt_latched"
                if newest is not None and newest.obstacle == "the stop is set"
                else (
                    OPERATOR_FLAT_REASON
                    if not flat_clear
                    else (
                        STRATEGY_CONFLICT_REASON
                        if (not is_alone or not strategy_clear)
                        else "order_dropped_before_send"
                    )
                )
            )
            await _ask(
                "settling dropped manual open",
                self._tables.settle_live_open_no_execution(
                    manual_open.public_id,
                    ConclusiveNoExecutionEvidence(
                        kind=drop_kind,
                        client_order_id=step.order.client_order_id,
                        reason=drop_reason,
                        observed_at=now,
                    ),
                    now=now,
                ),
            )
        return False

    async def _live_flat_clear_at_fence(
        self,
        desk: _Desk,
        book: _Book,
        newest: KeeperInstructions | None,
        ctx: _StepContext,
    ) -> bool:
        """Re-check account-scoped live flat cutoffs at the final send fence."""
        if desk.mode != "live" or newest is None:
            return True
        decided_at = (
            ctx.manual.pending_open.created_at
            if ctx.manual.pending_open is not None
            else (ctx.signal.decided_at if ctx.signal is not None else None)
        )
        if decided_at is None:
            return True
        proven = self._proven_account()
        if proven is None:
            return False
        closes = await _ask(
            "rechecking manual closes",
            self._tables.latest_live_close_times(
                self._wallet_public_id,
                native_account_id=proven.native_account_id,
                environment=proven.environment,
            ),
        )
        if closes is None:
            return False
        flat_at = closes.get(book.scope.instrument)
        if flat_at is not None and decided_at <= flat_at:
            return False
        refreshed = await _ask("rechecking live exit settings", self._tables.read_instructions())
        if refreshed is None:
            return False
        return self._exit_intent_allows_time(book.scope, refreshed, decided_at, proven)

    def _exit_intent_allows_time(
        self,
        scope: KeeperScope,
        newest: KeeperInstructions,
        decided_at: datetime,
        proven: KeeperAccountBinding | KeeperVerifiedAccount,
    ) -> bool:
        """Verify no matching ``LiveExitIntent`` supersedes ``decided_at``."""
        newest_exit = _matching_live_exit(_read_brief(newest, scope).live_exits, proven)
        if newest_exit is None:
            return True
        return decided_at > newest_exit.asked_at
