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
from decimal import Decimal
from typing import Final

from loguru import logger

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LoadedKeeperCredential
from snapper.application.futures_keeper.rehearsal import RehearsalVenue
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_target_keeper import BLIND_LOOKS
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SEND_WINDOW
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
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import find_troubles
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


@dataclass(frozen=True, slots=True)
class _ManualDispatch:
    """Durable request handle and the latest time its opening may leave."""

    public_id: str
    expires_at: datetime | None


def _manual_dispatch(
    instructions: KeeperInstructions,
    scope: KeeperScope,
    target: KeeperTarget | None,
    *,
    enforce_reservation: bool,
) -> _ManualDispatch | None:
    """Keep the original request expiry and strategy priority bound for a live open."""
    manual = instructions.active_manual_request(scope)
    if manual is None or manual.action != "open":
        return None
    expiry = manual.expires_at
    if enforce_reservation:
        if target is None or expiry is None or is_strategy_window_active(target, manual.asked_at):
            return None
        expiry = min(expiry, next_strategy_reservation_start(target, manual.asked_at))
    return _ManualDispatch(manual.public_id, expiry)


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


async def _ask[T](what: str, call: Awaitable[T]) -> T | None:
    """Wait for an answer, or log what went wrong and return None.

    The text of a venue error is safe to write down. Other errors can quote amounts, so only
    their type is logged.
    """
    try:
        async with asyncio.timeout(CALL_PATIENCE):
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
    manual = instructions.active_manual_request(scope)
    manual_req = None if manual is None else manual.to_keeper_request()
    setting_req: KeeperRequest | None = None
    try:
        parsed = read_request(instructions.request_for(scope.mode), scope)
        if scope.mode == "dry_run" or (parsed is not None and parsed.side is None):
            setting_req = parsed
    except Exception as error:
        logger.warning("Futures keeper: the last request is wrong: {}", error)
        if scope.mode == "dry_run" or manual_req is None:
            is_wrong = True
    if scope.mode == "dry_run" or (
        setting_req is not None
        and (manual_req is None or setting_req.asked_at >= manual_req.asked_at)
    ):
        request = setting_req
    else:
        request = manual_req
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
        *,
        loaded_credential: LoadedKeeperCredential | None = None,
    ) -> None:
        """Remember where everything comes from. Nothing is read before the first pass.

        Args:
            tables: Settings, signals and records.
            kraken: The real venue.
            wallet_public_id: Wallet with the futures account.
            clock: Returns the current time.
            loaded_credential: Exact credential context when constructed by the live executor.
        """
        self._tables = tables
        self._clock = clock
        self._loaded_credential = loaded_credential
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
        return bool(statuses) or not has_database

    async def _visit(self, desk: _Desk, instructions: KeeperInstructions) -> list[KeeperStatus]:
        """Handle all contracts of a mode, unless it is off and nothing is left to do."""
        await self._load(desk)
        is_done = all(book.is_done for book in desk.books.values())
        has_manual = desk.mode == "live" and bool(instructions.manual_requests)
        if not desk.is_known or (is_done and not instructions.allows(desk.mode) and not has_manual):
            return []
        return [await self._handle(desk, book, instructions) for book in desk.books.values()]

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
        self, desk: _Desk, book: _Book, instructions: KeeperInstructions
    ) -> KeeperStatus:
        """Make one step with one contract. An error ends this step and not the pass."""
        try:
            return await self._make_step(desk, book, instructions)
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
        self, desk: _Desk, book: _Book, instructions: KeeperInstructions
    ) -> KeeperStatus:
        """Look at one contract, ask the rules and carry out their answer."""
        brief = _read_brief(instructions, book.scope)
        rounds, look = await self._look(desk, book, instructions, brief)
        step = decide(brief.plan, rounds, look)
        if step == UNREAD and look.position is not None:
            reading = desk.venue.read_account(book.scope.instrument)
            account = await _ask("reading the account", reading)
            look = replace(look, now=self._clock(), account=account)
            step = decide(brief.plan, rounds, look)
        if isinstance(step, KeeperRecord) and desk.is_stopped:
            step = KeeperWait("the keeper has stopped, because Kraken ignored reduce-only")
        if isinstance(step, KeeperRecord):
            await self._carry_out(desk, book, step, instructions, brief.target)
        if desk.mode == "live" and instructions.active_manual_request(book.scope) is not None:
            await _ask(
                "syncing manual requests",
                self._tables.sync_manual_requests(book.scope, book.rounds, self._clock()),
            )
        limit = None if brief.plan is None else -brief.plan.loss_limit_usd
        own = (
            (brief.is_wrong, BAD_SETTINGS),
            (desk.is_stopped, REDUCE_ONLY_IGNORED),
            (bool(book.unsaved), RECORDS_UNSAVED),
            (not desk.is_current, RECORDS_UNREAD),
            (limit is not None and look.result_usd <= limit, LOSS_LIMIT_REACHED),
            (book.blind_looks >= BLIND_LOOKS, KRAKEN_UNREADABLE),
        )
        troubles = (*find_troubles(rounds, look), *(code for is_true, code in own if is_true))
        return KeeperStatus(book.scope, look.now, step.reason, troubles, book.held, desk.result_usd)

    async def _look(
        self, desk: _Desk, book: _Book, instructions: KeeperInstructions, brief: _Brief
    ) -> tuple[tuple[KeeperRound, ...], KeeperLook]:
        """Read everything except the account, which only an opening order needs."""
        signal = None
        if brief.target is not None:
            reading = self._tables.read_wish(brief.target, self._clock())
            signal = await _ask("reading the signal", reading)
        await self._collect_fills(desk, book)
        shown = await _ask("reading the position", desk.venue.read_position(book.scope.instrument))
        position = book.see(shown)
        now, rounds = self._clock(), book.rounds
        look = KeeperLook(
            now=now,
            wish=choose_wish(rounds, brief.request, signal, now),
            obstacle=(
                "a setting is wrong" if brief.is_wrong else instructions.obstacle_for(desk.mode)
            ),
            result_usd=desk.result_usd,
            position=position,
            blind_looks=book.blind_looks,
        )
        return rounds, look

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
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        target: KeeperTarget | None,
    ) -> None:
        """Store the record of a step and send its order, if it has one."""
        is_opening = step.event != FINISHED and step.order.purpose == "open"
        is_live_manual = is_opening and desk.mode == "live" and step.order.round_number > 0
        manual = None
        if is_live_manual:
            manual = _manual_dispatch(
                instructions,
                book.scope,
                target,
                enforce_reservation=self._loaded_credential is not None,
            )
            if self._loaded_credential is not None and manual is None:
                return
        if is_opening and not await self._may_open(desk, book, step, instructions, manual):
            return
        if not is_opening:
            await self._store(book, [step])
        if step.event == FINISHED:
            return
        sending = (
            desk.venue.send(step)
            if manual is None or self._loaded_credential is None
            else self._send_manual_open(desk.venue, step, manual)
        )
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
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        manual: _ManualDispatch | None,
    ) -> bool:
        """Commit the record of an opening order and report whether the order may leave.

        If nobody knows whether the record is stored, or if it was stored before, the order
        stays here. The next pass reads what the database says. If the record is new, no
        other loop can send the order. So when it doesn't leave, it has certainly expired.

        The settings are read again as well. Somebody may have set the stop, turned the switch
        off or asked for something in this mode since the pass began.
        """
        if desk.mode == "live":
            claimed = await _ask("claiming a live opening order", self._claim_open(step, manual))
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
        now = self._clock()
        is_same = newest is not None and (
            newest.seen_by(desk.mode) == instructions.seen_by(desk.mode)
        )
        manual_expired = (
            manual is not None and manual.expires_at is not None and now >= manual.expires_at
        )
        is_wanted = is_same and not self._end.is_set() and not manual_expired
        if (
            is_alone
            and is_wanted
            and now - step.happened_at <= SEND_WINDOW
            and await self._manual_open_still_current(step, manual)
        ):
            return True
        dropped = KeeperRecord(
            step.order,
            EXPIRED,
            step.side,
            _NOTHING,
            self._clock(),
            reason="the order did not leave",
        )
        await self._store(book, [dropped])
        return False

    def _claim_open(self, step: KeeperRecord, manual: _ManualDispatch | None) -> Awaitable[bool]:
        """Claim a live opening with its actual credential context when available."""
        if manual is not None and self._loaded_credential is not None:
            return self._tables.claim_live_opening(
                step,
                manual_request_id=manual.public_id,
                claim_clock=self._clock,
                loaded_credential=self._loaded_credential,
            )
        return self._tables.claim_live_opening(
            step,
            manual_request_id=None if manual is None else manual.public_id,
            claim_clock=self._clock,
        )

    async def _send_manual_open(
        self, venue: KeeperVenue, step: KeeperRecord, manual: _ManualDispatch
    ) -> KeeperAnswer:
        """Send a claimed manual opening only while its authority remains current."""

        async def may_dispatch() -> bool:
            """Check the exact claim, credential, STOP and time after routing."""
            return await self._manual_open_still_current(step, manual)

        return await venue.send(step, expires_at=manual.expires_at, may_dispatch=may_dispatch)

    async def _manual_open_still_current(
        self, step: KeeperRecord, manual: _ManualDispatch | None
    ) -> bool:
        """Recheck the loaded credential and expiry after the durable claim."""
        if manual is None or self._loaded_credential is None:
            return True
        current = await _ask(
            "rechecking the manual opening credential",
            self._tables.manual_open_is_current(
                step,
                manual_request_id=manual.public_id,
                loaded_credential=self._loaded_credential,
            ),
        )
        now = self._clock()
        return (
            current is True
            and not self._end.is_set()
            and manual.expires_at is not None
            and now < manual.expires_at
            and now - step.happened_at <= SEND_WINDOW
        )
