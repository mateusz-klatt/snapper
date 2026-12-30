"""The loop of the futures target keeper.

Every pass reads the instructions and Kraken, asks the rules in
:mod:`snapper.core.futures_target_keeper` for the next step of each contract and carries it
out. The rules decide when to open and when to close. The loop keeps the promises that the
rules can't keep themselves:

- An opening order leaves only after its record is committed, and only if nobody else has a
  round open by then.
- A closing order leaves even if the database is away. Its records are stored later.
- Kraken is asked for the fills of every order without an answer before the next step.
- What can't be read is unknown and never zero. An error with one contract doesn't keep the
  loop from closing the position in the other one.
"""

import asyncio
import contextlib
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

from loguru import logger

from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.rehearsal import RehearsalVenue
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_loss import KeeperLossLeg
from snapper.core.futures_keeper_loss import marked_keeper_result
from snapper.core.futures_target_keeper import BLIND_LOOKS
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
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
from snapper.core.futures_target_keeper import fresh_keeper_timestamp
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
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

MARK_PATIENCE: Final[float] = 2.0

BAD_SETTINGS: Final[str] = "bad_settings"
"""A setting for this contract isn't valid, so nothing is opened.

That is also true for the last request. Whoever wrote it may have wanted to close everything.
"""

RECORDS_UNSAVED: Final[str] = "records_unsaved"
"""The database doesn't have all records yet. Another process may see an old state."""

RECORDS_UNREAD: Final[str] = "records_unread"
"""The records can't be read. The loop goes on with those that it remembers."""

LOSS_LIMIT_REACHED: Final[str] = "loss_limit_reached"
"""The wallet-mode loss guard has tripped and requests closure of its open rounds."""

LOSS_RESULT_UNREADABLE: Final[str] = "loss_result_unreadable"
"""The keeper has been unable to establish its aggregate loss."""

LOSS_FX_FALLBACK: Final[str] = "loss_fx_fallback"
"""The loss guard uses its USD fallback because no fresh EUR/USD rate is available."""

LOSS_RESULT_NOTICE_AFTER: Final[timedelta] = timedelta(minutes=5)
"""Delay before paging when a held position's aggregate risk remains unknown."""

OWNER_LOSS_EUR: Final[Decimal] = Decimal(10)
OWNER_LOSS_FALLBACK_USD: Final[Decimal] = Decimal(10)

KRAKEN_UNREADABLE: Final[str] = "kraken_unreadable"
"""Kraken's position could not be read several times in a row."""

STEP_FAILED: Final[str] = "step_failed"
"""The loop met an error that it doesn't know."""

_NOTHING: Final[Decimal] = Decimal(0)
_LOSS_CLOSE_REASON: Final[str] = "the futures loss guard has tripped"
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
        result_usd: Marked keeper result after fees when known, otherwise the finished result.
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

    @property
    def plan(self) -> KeeperPlan | None:
        """Return the plan, or None without a valid target."""
        return None if self.target is None else self.target.plan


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


@dataclass(slots=True)
class _Desk:
    """One mode with its venue and its books.

    Attributes:
        mode: ``live`` or ``dry_run``.
        venue: Where the orders of this mode go.
        books: One book per contract.
        wallet_public_id: Wallet whose risk and orders belong to the desk.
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
    wallet_public_id: str
    is_known: bool = False
    is_current: bool = False
    is_stopped: bool = False
    loss_trip: KeeperLossTrip | None = None
    loss_trip_stored: bool = False
    loss_state_known: bool = False
    loss_reset_at: datetime | None = None
    loss_baseline_usd: Decimal = _NOTHING
    configured_loss_limit: Decimal | None = None
    loss_limit: Decimal | None = None
    loss_fx_fallback: bool = False
    marked_result: Decimal | None = None
    loss_breaches: int = 0
    loss_checked_at: datetime | None = None
    loss_unreadable_since: datetime | None = None
    stored_loss_unreadable_since: datetime | None = None

    @property
    def result_usd(self) -> Decimal:
        """Return the result of all rounds of all contracts that are over."""
        return sum((total_result(book.rounds) for book in self.books.values()), _NOTHING)

    @property
    def loss_obstacle(self) -> str | None:
        """Return the common risk obstacle for every new opening in this desk."""
        if self.loss_trip is not None:
            return _LOSS_CLOSE_REASON
        if not self.loss_state_known or self.marked_result is None or self.loss_limit is None:
            return "the futures loss result is unknown"
        if self.loss_breaches:
            return "the futures loss limit awaits confirmation"
        return None


@dataclass(frozen=True, slots=True)
class _PreparedBook:
    """A contract's settings, signal and reconciled ledger before the wallet look."""

    book: _Book
    brief: _Brief
    signal: KeeperWish | None


@dataclass(frozen=True, slots=True)
class _ObservedBook:
    """A contract's current records and observations before any order leaves."""

    book: _Book
    brief: _Brief
    rounds: tuple[KeeperRound, ...]
    look: KeeperLook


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
    return _Brief(target, request, is_wrong)


def _name_problems(statuses: Sequence[KeeperStatus], has_database: bool) -> tuple[str, ...]:
    """Say what went wrong in a pass, without any amount."""
    found = [
        f"{status.scope.instrument} ({status.scope.mode}): {', '.join(status.troubles)}"
        for status in statuses
        if status.troubles
    ]
    return tuple(found if has_database else ["the database doesn't answer", *found])


def _unanswered(rounds: Sequence[KeeperRound], now: datetime) -> list[KeeperOrder]:
    """Return the orders of open and recent rounds that Kraken gave no answer to."""
    return [
        state.order
        for item in rounds
        if item.finished_at is None or now - item.finished_at < NEWS_TIME
        for state in (*item.openings, *item.closings)
        if state.outcome is None
    ]


class FuturesTargetKeeper:
    """Holds what the paper strategies decided, one small position per contract."""

    def __init__(
        self,
        tables: KeeperTables,
        kraken: KeeperVenue,
        wallet_public_id: str,
        clock: Callable[[], datetime],
    ) -> None:
        """Remember where everything comes from. Nothing is read before the first pass.

        Args:
            tables: Settings, signals and records.
            kraken: The real venue.
            wallet_public_id: Wallet with the futures account.
            clock: Returns the current time.
        """
        self._tables = tables
        self._clock = clock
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
                wallet_public_id,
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
            not stored yet, or the database didn't answer.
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
        return not has_database or any(
            instructions.allows(desk.mode) or not all(book.is_done for book in desk.books.values())
            for desk in self._desks.values()
        )

    async def _visit(self, desk: _Desk, instructions: KeeperInstructions) -> list[KeeperStatus]:
        """Handle all contracts of a mode, unless it is off and nothing is left to do."""
        await self._load(desk)
        if not desk.is_known:
            return []
        await self._read_loss_state(desk)
        if all(book.is_done for book in desk.books.values()) and not instructions.allows(desk.mode):
            desk.loss_unreadable_since = None
            await self._remember_unknown_loss(desk)
            await self._remember_loss_trip(desk, instructions)
            return self._finished_loss_status(desk)
        prepared = [
            await self._prepare_book(desk, book, instructions) for book in desk.books.values()
        ]
        rate = (
            await _ask(
                "reading the stored EUR/USD rate", self._tables.read_loss_usd_rate(self._clock())
            )
            if not desk.loss_trip_stored
            else None
        )
        positions = await _ask("reading the position", desk.venue.read_positions(tuple(desk.books)))
        observed = await asyncio.gather(
            *(self._observe_book(desk, item, positions, instructions) for item in prepared)
        )
        self._assess_loss(desk, observed, rate)
        await self._remember_loss_trip(desk, instructions)
        statuses = [
            item if isinstance(item, KeeperStatus) else await self._handle(desk, item, instructions)
            for item in observed
        ]
        await self._remember_unknown_loss(desk)
        return statuses

    async def _read_loss_state(self, desk: _Desk) -> None:
        """Read the scoped latch without clearing a trip already known in memory."""
        state = await _ask(
            "reading the keeper loss guard",
            self._tables.read_loss_state(desk.wallet_public_id, desk.mode),
        )
        desk.loss_state_known = state is not None
        if state is None:
            return
        if state.reset_at != desk.loss_reset_at:
            desk.loss_reset_at = state.reset_at
            desk.loss_trip = None
            desk.loss_trip_stored = False
            desk.marked_result = None
            desk.loss_breaches = 0
            desk.loss_checked_at = None
        desk.loss_baseline_usd = state.baseline_usd
        desk.stored_loss_unreadable_since = state.unknown_since
        if state.unknown_since is not None:
            desk.loss_unreadable_since = min(
                desk.loss_unreadable_since or state.unknown_since, state.unknown_since
            )
        if state.trip is not None:
            desk.loss_trip = state.trip
            desk.loss_trip_stored = True

    def _finished_loss_status(self, desk: _Desk) -> list[KeeperStatus]:
        """Leave the loss alert visible after the switch is off and all rounds are closed."""
        if desk.loss_trip is None:
            return []
        return [
            KeeperStatus(
                book.scope,
                self._clock(),
                "the futures loss guard remains latched",
                (LOSS_LIMIT_REACHED,),
                book.held,
                desk.result_usd,
            )
            for book in desk.books.values()
        ]

    async def _prepare_book(
        self, desk: _Desk, book: _Book, instructions: KeeperInstructions
    ) -> _PreparedBook | KeeperStatus:
        """Gather wishes and known fills for one contract before the shared position snapshot."""
        try:
            brief = _read_brief(instructions, book.scope)
            signal = None
            if brief.target is not None:
                reading = self._tables.read_wish(brief.target, self._clock())
                signal = await _ask("reading the signal", reading)
            await self._collect_fills(desk, book)
            return _PreparedBook(book, brief, signal)
        except Exception:
            return self._failed_step(desk, book)

    async def _observe_book(
        self,
        desk: _Desk,
        prepared: _PreparedBook | KeeperStatus,
        positions: dict[str, KeeperPosition | None] | None,
        instructions: KeeperInstructions,
    ) -> _ObservedBook | KeeperStatus:
        """Bind one contract to the shared wallet look without blocking sibling closes on failure."""
        if isinstance(prepared, KeeperStatus):
            return prepared
        shown = None if positions is None else positions.get(prepared.book.scope.instrument)
        try:
            return await self._look(desk, prepared, shown, instructions)
        except Exception:
            return self._failed_step(desk, prepared.book)

    def _assess_loss(
        self,
        desk: _Desk,
        observed: Sequence[_ObservedBook | KeeperStatus],
        usd_per_euro: Decimal | None,
    ) -> None:
        """Compute the common result and require two consecutive breaches before tripping."""
        books = [item for item in observed if isinstance(item, _ObservedBook)]
        limits = [item.brief.plan.loss_limit_usd for item in books if item.brief.plan is not None]
        if limits and min(limits) != desk.configured_loss_limit:
            desk.configured_loss_limit = min(limits)
            desk.loss_breaches = 0
            desk.loss_checked_at = None
        now = self._clock()
        owner_ceiling = (
            OWNER_LOSS_FALLBACK_USD if usd_per_euro is None else OWNER_LOSS_EUR * usd_per_euro
        )
        desk.loss_fx_fallback = usd_per_euro is None and not desk.loss_trip_stored
        limit = (
            min(desk.configured_loss_limit or owner_ceiling, owner_ceiling)
            if desk.loss_trip is None
            else desk.loss_trip.limit_usd
        )
        desk.loss_limit = limit
        legs = [KeeperLossLeg(item.rounds, item.look.position) for item in books]
        absolute_result = (
            marked_keeper_result(legs, now)
            if desk.is_current and desk.loss_state_known and len(books) == len(observed)
            else None
        )
        self._record_loss_evidence(desk, now, absolute_result, limit)

    def _record_loss_evidence(
        self, desk: _Desk, now: datetime, absolute_result: Decimal | None, limit: Decimal
    ) -> None:
        """Track missing evidence and count distinct, consecutive marked breaches."""
        result = None if absolute_result is None else absolute_result - desk.loss_baseline_usd
        desk.marked_result = result
        if result is None:
            if any(book.held for book in desk.books.values()):
                desk.loss_unreadable_since = desk.loss_unreadable_since or now
            else:
                desk.loss_unreadable_since = None
            desk.loss_breaches = 0
            desk.loss_checked_at = None
            return
        desk.loss_unreadable_since = None
        if desk.loss_checked_at is not None and now <= desk.loss_checked_at:
            return
        desk.loss_checked_at = now
        desk.loss_breaches = desk.loss_breaches + 1 if result <= -limit else 0
        if desk.loss_breaches == 2 and desk.loss_trip is None:
            desk.loss_trip = KeeperLossTrip(desk.wallet_public_id, desk.mode, now, result, limit)
            logger.warning("Futures keeper loss guard tripped in {} mode", desk.mode)

    async def _remember_unknown_loss(self, desk: _Desk) -> None:
        """Persist unknown-risk onset or its recovery for the existing notifier."""
        since = desk.loss_unreadable_since
        if desk.mode != "live" or since == desk.stored_loss_unreadable_since:
            return
        if since is None and not desk.loss_state_known:
            return
        await _ask(
            "storing the keeper's unknown loss episode",
            self._tables.set_loss_unknown(desk.wallet_public_id, desk.mode, since),
        )

    async def _remember_loss_trip(self, desk: _Desk, instructions: KeeperInstructions) -> None:
        """Persist a confirmed trip and switch off live openings, retrying after an outage."""
        trip = desk.loss_trip
        if trip is None:
            return
        if not desk.loss_trip_stored:
            saved = await _ask(
                "storing the keeper loss trip",
                self._tables.trip_loss(trip, observed_reset_at=desk.loss_reset_at),
            )
            if saved is None:
                return
            trip = desk.loss_trip = saved
            desk.loss_trip_stored = True
        if desk.mode == "live" and instructions.switch == "on":
            await _ask("turning the switch off after a loss", self._tables.turn_off_for_loss(trip))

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
        self, desk: _Desk, observed: _ObservedBook, instructions: KeeperInstructions
    ) -> KeeperStatus:
        """Make one step with one contract. An error ends this step and not the pass."""
        try:
            return await self._make_step(desk, observed, instructions)
        except Exception:
            return self._failed_step(desk, observed.book)

    def _failed_step(self, desk: _Desk, book: _Book) -> KeeperStatus:
        """Report a contract failure without re-reading its possibly invalid records."""
        logger.exception("Futures keeper: the step for {} failed", book.scope.instrument)
        result = _NOTHING if desk.marked_result is None else desk.marked_result
        return KeeperStatus(
            book.scope, self._clock(), "the step failed", (STEP_FAILED,), _NOTHING, result
        )

    async def _make_step(
        self, desk: _Desk, observed: _ObservedBook, instructions: KeeperInstructions
    ) -> KeeperStatus:
        """Ask the contract rules using the already evaluated wallet-wide loss guard."""
        book, brief, rounds = observed.book, observed.brief, observed.rounds
        result = desk.result_usd if desk.marked_result is None else desk.marked_result
        look = replace(
            observed.look,
            now=self._clock(),
            obstacle=observed.look.obstacle
            or (desk.loss_obstacle if observed.look.position is not None else None),
            result_usd=result,
            force_close_reason=_LOSS_CLOSE_REASON if desk.loss_trip_stored else None,
        )
        step = decide(brief.plan, rounds, look)
        if step == UNREAD and look.position is not None:
            reading = desk.venue.read_account(book.scope.instrument)
            account = await _ask("reading the account", reading)
            look = replace(look, now=self._clock(), account=account)
            step = decide(brief.plan, rounds, look)
        if isinstance(step, KeeperRecord) and desk.is_stopped:
            step = KeeperWait("the keeper has stopped, because Kraken ignored reduce-only")
        if isinstance(step, KeeperRecord):
            trip, position = desk.loss_trip, look.position
            if (
                trip is not None
                and position is not None
                and look.force_close_reason is not None
                and step.event == SENT
                and step.order.purpose == "close"
                and step.reason == _LOSS_CLOSE_REASON
            ):
                await self._carry_out_loss_close(desk, book, step, trip, position)
            else:
                await self._carry_out(desk, book, step, instructions)
        own = (
            (brief.is_wrong, BAD_SETTINGS),
            (desk.is_stopped, REDUCE_ONLY_IGNORED),
            (bool(book.unsaved), RECORDS_UNSAVED),
            (not desk.is_current, RECORDS_UNREAD),
            (desk.loss_trip is not None or bool(desk.loss_breaches), LOSS_LIMIT_REACHED),
            (desk.loss_fx_fallback and bool(book.held), LOSS_FX_FALLBACK),
            (
                desk.is_current
                and book.blind_looks < BLIND_LOOKS
                and desk.loss_unreadable_since is not None
                and look.now - desk.loss_unreadable_since >= LOSS_RESULT_NOTICE_AFTER,
                LOSS_RESULT_UNREADABLE,
            ),
            (book.blind_looks >= BLIND_LOOKS, KRAKEN_UNREADABLE),
        )
        troubles = (*find_troubles(rounds, look), *(code for is_true, code in own if is_true))
        return KeeperStatus(book.scope, look.now, step.reason, troubles, book.held, result)

    async def _look(
        self,
        desk: _Desk,
        prepared: _PreparedBook,
        shown: KeeperPosition | None,
        instructions: KeeperInstructions,
    ) -> _ObservedBook:
        """Read the contract and collect a fresh mark when its position did not carry one."""
        book, brief = prepared.book, prepared.brief
        position = book.see(shown)
        if (
            position is not None
            and book.held
            and (
                position.mark_price is None
                or position.mark_at is None
                or not fresh_keeper_timestamp(position.mark_at, self._clock(), MAX_PRICE_AGE)
            )
        ):
            mark = await _ask(
                "reading the mark price",
                desk.venue.read_mark(book.scope.instrument),
                patience=MARK_PATIENCE,
            )
            if mark is not None:
                position = replace(position, mark_price=mark[0], mark_at=mark[1])
        now, rounds = self._clock(), book.rounds
        look = KeeperLook(
            now=now,
            wish=choose_wish(rounds, brief.request, prepared.signal, now),
            obstacle=(
                "a setting is wrong" if brief.is_wrong else instructions.obstacle_for(desk.mode)
            ),
            result_usd=desk.result_usd,
            position=position,
            blind_looks=book.blind_looks,
        )
        return _ObservedBook(book, brief, rounds, look)

    async def _collect_fills(self, desk: _Desk, book: _Book) -> None:
        """Look for the executions of orders without an answer, and store what is missing."""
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

    async def _carry_out(
        self, desk: _Desk, book: _Book, step: KeeperRecord, instructions: KeeperInstructions
    ) -> None:
        """Store the record of a step and send its order, if it has one."""
        is_opening = step.event != FINISHED and step.order.purpose == "open"
        if is_opening and not await self._may_open(desk, book, step, instructions):
            return
        if not is_opening:
            await self._store(book, [step])
        if step.event == FINISHED:
            return
        await self._finish_send(desk, book, desk.venue.send(step))

    async def _carry_out_loss_close(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        trip: KeeperLossTrip,
        position: KeeperPosition,
    ) -> None:
        """Claim the loss-only reduction under its active trip and bound its dispatch."""
        claimed = await _ask(
            "claiming a keeper loss close", self._tables.claim_loss_close(trip, step)
        )
        if not claimed:
            return
        book.stored.append(step)
        expires_at = position.read_at + MAX_LOOK_AGE
        now = self._clock()
        if now > expires_at:
            expired = KeeperRecord(
                step.order,
                EXPIRED,
                step.side,
                _NOTHING,
                now,
                reason="the loss position look expired",
            )
            await self._store(book, [expired])
            return
        await self._finish_send(desk, book, desk.venue.send(step, send_before=expires_at))

    async def _finish_send(
        self, desk: _Desk, book: _Book, sending: Awaitable[KeeperAnswer]
    ) -> None:
        """Record the venue response and handle a violated reduce-only instruction."""
        answer = await _ask("sending an order", sending)
        if answer is None:
            answer = KeeperAnswer(None, NO_REPLY)
        if answer.record is not None:
            await self._store(book, [answer.record])
        if answer.problem == REDUCE_ONLY_IGNORED:
            desk.is_stopped = True
            await self._turn_off()

    async def _turn_off(self) -> None:
        """Set the switch to off. If that fails, the next pass tries it again."""
        await _ask("turning the switch off", self._tables.turn_off())

    async def _may_open(
        self, desk: _Desk, book: _Book, step: KeeperRecord, instructions: KeeperInstructions
    ) -> bool:
        """Commit the record of an opening order and report whether the order may leave.

        If nobody knows whether the record is stored, or if it was stored before, the order
        stays here. The next pass reads what the database says. If the record is new, no
        other loop can send the order. So when it doesn't leave, it has certainly expired.

        The settings are read again as well. Somebody may have set the stop, turned the switch
        off or asked for something in this mode since the pass began.
        """
        claim = (
            self._tables.claim_live_opening
            if desk.mode == "live"
            else self._tables.claim_rehearsal_opening
        )
        claimed = await _ask("claiming a keeper opening order", claim(step))
        if not claimed:
            return False
        book.stored.append(step)
        own = (step.order.trading_day, step.order.round_number)
        is_alone = await self._load(desk) and all(
            item.is_over or (item.first.trading_day, item.first.round_number) == own
            for item in book.rounds
        )
        newest = await _ask("reading the settings again", self._tables.read_instructions())
        await self._read_loss_state(desk)
        now = self._clock()
        is_same = newest is not None and (
            newest.seen_by(desk.mode) == instructions.seen_by(desk.mode)
        )
        is_wanted = is_same and desk.loss_obstacle is None and not self._end.is_set()
        if is_alone and is_wanted and now - step.happened_at <= SEND_WINDOW:
            return True
        dropped = KeeperRecord(
            step.order, EXPIRED, step.side, _NOTHING, now, reason="the order did not leave"
        )
        await self._store(book, [dropped])
        return False
