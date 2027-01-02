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
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from functools import partial
from typing import Final
from typing import cast

from loguru import logger

from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.rehearsal import RehearsalVenue
from snapper.application.futures_keeper.settings import OWNER_REFERENCE_MAX_AGE
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import next_strategy_reservation_start
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_CODE
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_REASON
from snapper.core.futures_keeper_loss import KeeperLossLeg
from snapper.core.futures_keeper_loss import keeper_foreign_position
from snapper.core.futures_keeper_loss import keeper_loss_limit
from snapper.core.futures_keeper_loss import keeper_open_losses
from snapper.core.futures_keeper_loss import marked_keeper_result
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import BLIND_LOOKS
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import OPENING_EVIDENCE_EXPIRED
from snapper.core.futures_target_keeper import OPENING_JOURNAL_CHANGED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import UNREAD
from snapper.core.futures_target_keeper import KeeperAccount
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
from snapper.core.futures_target_keeper import current_keeper_position
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import find_troubles
from snapper.core.futures_target_keeper import fresh_keeper_timestamp
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.futures_target_keeper_venue import MANUAL_DISPATCH_REFUSED
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperDispatchCheck
from snapper.core.futures_target_keeper_venue import KeeperGuardedVenue
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.futures_target_keeper_venue import KeeperWalletPositionReader
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
from snapper.data.futures_keeper_loss_store import KeeperLossState

BUSY_PAUSE: Final[float] = 15.0
"""Seconds between two passes while the switch is on or something is open."""

IDLE_PAUSE: Final[float] = 60.0
"""Seconds between two passes while there is nothing to do."""

CALL_PATIENCE: Final[float] = 45.0
"""Seconds after which the loop stops waiting for any call.

A connection that hangs must not keep the loop from closing the other positions.
"""

MARK_PATIENCE: Final[float] = 2.0
LOSS_GUARD_PATIENCE: Final[float] = 5.0
OPENING_RECHECK_PATIENCE: Final[float] = 5.0

BAD_SETTINGS: Final[str] = "bad_settings"
"""A setting for this contract isn't valid, so nothing is opened.

That is also true for the last request. Whoever wrote it may have wanted to close everything.
"""

RECORDS_UNSAVED: Final[str] = "records_unsaved"
"""The database doesn't have all records yet. Another process may see an old state."""

RECORDS_UNREAD: Final[str] = "records_unread"
"""The records can't be read. The loop goes on with those that it remembers."""

LOSS_LIMIT_REACHED: Final[str] = "loss_limit_reached"
"""The wallet-mode loss guard has tripped and blocks openings."""

LOSS_RESULT_UNREADABLE: Final[str] = "loss_result_unreadable"
"""The keeper has been unable to establish its aggregate loss."""

LOSS_FX_FALLBACK: Final[str] = "loss_fx_fallback"
"""The loss guard uses its USD fallback because no fresh EUR/USD rate is available."""

LOSS_RESULT_NOTICE_AFTER: Final[timedelta] = timedelta(minutes=5)
"""Delay before paging when a held position's aggregate risk remains unknown."""

LOSS_CONFIRMATION_WINDOW: Final[timedelta] = timedelta(minutes=2)
LOSS_ACCOUNT_MISMATCH: Final[str] = "loss_account_mismatch"
LOSS_GUARD_FAILED: Final[str] = "loss_guard_failed"
LOSS_GUARD_TIMEOUT: Final[str] = "loss_guard_timeout"

KRAKEN_UNREADABLE: Final[str] = "kraken_unreadable"
"""Kraken's position could not be read several times in a row."""

STEP_FAILED: Final[str] = "step_failed"
"""The loop met an error that it doesn't know."""

_NOTHING: Final[Decimal] = Decimal(0)
_BROWSER_OPEN_REASON: Final[str] = "owner browser manual opening"
_OPENING_NOT_SENT: Final[str] = "the order did not leave"
_LOSS_TRIP_REASON: Final[str] = "the futures loss guard has tripped"
_NO_INSTRUCTIONS: Final[KeeperInstructions] = KeeperInstructions("off", None, None, None)


@dataclass(frozen=True, slots=True)
class KeeperStatus:
    """What the last pass did with one contract.

    Attributes:
        scope: Wallet, mode and contract.
        looked_at: When the pass looked at it.
        note: What was done, or what the keeper waits for.
        troubles: Stable codes of everything that a person has to know, or nothing.
        size: Last known own position, below zero for a short one, or None without evidence.
        result_usd: Marked or finished keeper result after fees, or None when unavailable.
    """

    scope: KeeperScope
    looked_at: datetime
    note: str
    troubles: tuple[str, ...]
    size: Decimal | None
    result_usd: Decimal | None


@dataclass(frozen=True, slots=True)
class _Brief:
    """What the settings say about one contract, and whether they are valid."""

    target: KeeperTarget | None
    request: KeeperRequest | None
    is_wrong: bool
    earlier_flat: KeeperRequest | None = None
    flat_cutoff: datetime | None = None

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
        other_contract_repeats: Looks in a row with fresh exposure outside the tracked contracts.
        blind_looks: Looks in a row that showed nothing.
    """

    scope: KeeperScope
    stored: list[KeeperRecord] = field(default_factory=list)
    unsaved: list[KeeperRecord] = field(default_factory=list)
    shown: Decimal | None = None
    repeats: int = 0
    other_contract_repeats: int = 0
    blind_looks: int = 0
    last_held: Decimal | None = None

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
        self.last_held = sum(parts, _NOTHING)
        return self.last_held

    @property
    def is_done(self) -> bool:
        """Report whether nothing is open and everything is stored."""
        return not self.unsaved and all(item.is_over for item in self.rounds)

    def see(self, position: KeeperPosition | None, now: datetime) -> KeeperPosition | None:
        """Count how often Kraken has shown the same position, or nothing at all."""
        other_present = (
            position is not None
            and position.other_contract_present
            and current_keeper_position(position, now)
        )
        self.other_contract_repeats = self.other_contract_repeats + 1 if other_present else 0
        if position is None:
            self.shown = None
            self.blind_looks += 1
            return None
        self.repeats = self.repeats + 1 if position.size == self.shown else 1
        self.shown = position.size
        self.blind_looks = 0
        return replace(
            position, repeats=self.repeats, other_contract_repeats=self.other_contract_repeats
        )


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
    guard_trouble: str | None = None
    loss_trip: KeeperLossTrip | None = None
    loss_trip_stored: bool = False
    loss_state_known: bool = False
    loss_reset_at: datetime | None = None
    loss_baseline_usd: Decimal = _NOTHING
    configured_loss_limit: Decimal | None = None
    loss_limit: Decimal | None = None
    loss_fx_fallback: bool = False
    marked_result: Decimal | None = None
    first_loss_breach_at: datetime | None = None
    account_digest: str | None = None
    bound_account_digest: str | None = None
    account_mismatch: bool = False
    stored_account_mismatch: bool = False
    opening_paused: bool = False
    position_read_at: datetime | None = None
    mark_read_at: datetime | None = None
    valued_records: frozenset[KeeperRecord] = frozenset()
    valued_sizes: dict[str, Decimal] = field(default_factory=dict)
    loss_unreadable_since: datetime | None = None
    stored_loss_unreadable_since: datetime | None = None
    foreign_position_since: datetime | None = None
    stored_foreign_position_since: datetime | None = None

    @property
    def result_usd(self) -> Decimal:
        """Return the result of all rounds of all contracts that are over."""
        return sum((total_result(book.rounds) for book in self.books.values()), _NOTHING)

    @property
    def loss_obstacle(self) -> str | None:
        """Return the common risk obstacle for every new opening in this desk."""
        if self.foreign_position_since is not None:
            return FOREIGN_POSITION_REASON
        if self.account_mismatch:
            return "the futures account does not match the loss guard"
        if self.loss_trip is not None:
            return _LOSS_TRIP_REASON
        if (
            not self.loss_state_known
            or self.account_digest is None
            or self.marked_result is None
            or self.loss_limit is None
        ):
            return "the futures loss result is unknown"
        if self.first_loss_breach_at is not None:
            return "the futures loss limit awaits confirmation"
        return None


@dataclass(frozen=True, slots=True)
class _ObservedBook:
    """A contract's current records and observations before any order leaves."""

    book: _Book
    brief: _Brief
    rounds: tuple[KeeperRound, ...]
    records: frozenset[KeeperRecord]
    look: KeeperLook
    step: KeeperRecord | KeeperWait


@dataclass(slots=True)
class _DatabaseAnswer:
    """Track whether a database call failed anywhere in the current pass."""

    failed: bool = False


async def _ask[T](
    what: str,
    call: Awaitable[T],
    *,
    patience: float = CALL_PATIENCE,
    database: _DatabaseAnswer | None = None,
) -> T | None:
    """Wait for an answer, or log what went wrong and return None.

    The text of a venue error is safe to write down. Other errors can quote amounts, so only
    their type is logged.
    """
    try:
        async with asyncio.timeout(patience):
            return await call
    except Exception as error:
        if database is not None:
            database.failed = True
        detail = str(error) if isinstance(error, KeeperVenueError) else type(error).__name__
        logger.warning("Futures keeper: {} failed: {}", what, detail)
        return None


def _read_brief(
    instructions: KeeperInstructions, scope: KeeperScope, close: ManualKeeperRequest | None
) -> _Brief:
    """Read the settings of one contract. A wrong one counts as missing.

    No error may leave this function, whatever is written in the settings. Otherwise an open
    position would not be closed at its end.
    """
    target, is_wrong = None, instructions.input_unreadable
    try:
        target = read_target(instructions.targets, scope)
    except Exception as error:
        logger.warning(
            "Futures keeper: the target of {} is wrong: {}. Remove the entry or set it to null",
            scope.instrument,
            error,
        )
        is_wrong = True
    manual = instructions.active_manual_request(scope)
    if manual is not None and manual.action == "close":
        manual = close
    manual_req = None if manual is None else manual.to_keeper_request()
    setting_req: KeeperRequest | None = None
    try:
        parsed = read_request(instructions.request_for(scope.mode), scope)
        if scope.mode == "dry_run" or (parsed is not None and parsed.side is None):
            setting_req = parsed
    except Exception as error:
        logger.warning("Futures keeper: the last request is wrong: {}", error)
        is_wrong = True
    if scope.mode == "dry_run":
        return _Brief(target, setting_req, is_wrong)
    cutoff = _live_flat_cutoff(setting_req, instructions.flat_cutoffs.get(scope))
    if setting_req is not None and (
        manual_req is None or setting_req.asked_at >= manual_req.asked_at
    ):
        return _Brief(target, setting_req, is_wrong, flat_cutoff=cutoff)
    earlier_flat = setting_req if manual_req is not None and manual_req.side is not None else None
    return _Brief(target, manual_req, is_wrong, earlier_flat, cutoff)


def _live_flat_cutoff(setting: KeeperRequest | None, durable: datetime | None) -> datetime | None:
    """Keep the newest strategy cutoff independently of the selected manual request."""
    if setting is None or setting.ends_round is not None:
        return durable
    return setting.asked_at if durable is None else max(setting.asked_at, durable)


def _wish_for(
    brief: _Brief, rounds: Sequence[KeeperRound], signal: KeeperWish | None, now: datetime
) -> KeeperWish | None:
    """Retain applicable flats and suppress openings on stale strategy decisions."""
    request, flat = brief.request, brief.earlier_flat
    if flat is not None and any(
        not item.is_over and item.openings[0].sent_at <= flat.asked_at for item in rounds
    ):
        request = flat
    wish = choose_wish(rounds, request, signal, now)
    if (
        wish is signal
        and signal is not None
        and brief.flat_cutoff is not None
        and signal.decided_at <= brief.flat_cutoff
        and all(item.is_over for item in rounds)
    ):
        return None
    return wish


def _durable_close(instructions: KeeperInstructions, book: _Book) -> ManualKeeperRequest | None:
    """Choose the durable row that owns the next close of the first unfinished round.

    The active close child goes before the browser opening it belongs to, because the owner
    polls the child, and its row has to show a refused account. Without a child the browser
    opening owns the automatic close.
    """
    if book.scope.mode != "live":
        return None
    for opening in (item.first for item in book.rounds if not item.is_over):
        rows = [
            row
            for row in instructions.manual_requests
            if (row.wallet_public_id, row.instrument, row.first_sent_client_order_id)
            == (book.scope.wallet_public_id, book.scope.instrument, opening.client_order_id)
        ]
        parent = next(
            (row for row in rows if row.action == "open" and row.status in ACTIVE_OPEN_STATUSES),
            None,
        )
        close = next((row for row in rows if _closes_round(row, parent, opening)), None)
        if close is not None:
            return close
        if parent is not None and parent.browser_open:
            return parent
    return None


def _closes_round(
    row: ManualKeeperRequest, parent: ManualKeeperRequest | None, opening: KeeperOrder
) -> bool:
    """Accept only an active close of this exact round and of its opening's own account.

    The row of the opening is missing when it is damaged. Its close still counts then, because
    it carries the round and the account that it got from the opening when it was accepted.
    """
    exact = (opening.trading_day, opening.round_number)
    if row.action != "close" or row.status not in ACTIVE_CLOSE_STATUSES:
        return False
    if (row.trading_day, row.round_number) != exact:
        return False
    return parent is None or (
        (parent.trading_day, parent.round_number) == exact
        and (row.parent_open_public_id, row.native_account_id, row.environment)
        == (parent.public_id, parent.native_account_id, parent.environment)
    )


def _mark_browser_open(step: KeeperRecord, instructions: KeeperInstructions) -> KeeperRecord:
    """Retain the browser origin in the journal when request reads may become unavailable."""
    if step.order.round_number == 0:
        return step
    manual = instructions.active_manual_request(step.order.scope)
    return (
        replace(step, reason=_BROWSER_OPEN_REASON)
        if manual is not None and manual.browser_open
        else step
    )


def _manual_open_is_current(manual: ManualKeeperRequest | None, now: datetime) -> bool:
    """Keep the original manual deadline even after the opening record has been claimed."""
    return manual is None or manual.expires_at is None or now < manual.expires_at


def _name_problems(statuses: Sequence[KeeperStatus], has_database: bool) -> tuple[str, ...]:
    """Say what went wrong in a pass, without any amount."""
    found = [
        f"{status.scope.instrument} ({status.scope.mode}): {', '.join(_trouble_name(code) for code in status.troubles)}"
        for status in statuses
        if status.troubles
    ]
    return tuple(found if has_database else ["the database doesn't answer", *found])


def _trouble_name(code: str) -> str:
    """Explain the outside position directly in the executor heartbeat."""
    if code == FOREIGN_POSITION_CODE:
        return f"{code} ({FOREIGN_POSITION_REASON})"
    if code == BAD_SETTINGS:
        return f"{code} (remove an invalid target entry or set it to null)"
    return code


def _unanswered(rounds: Sequence[KeeperRound], now: datetime) -> list[KeeperOrder]:
    """Return the orders of open and recent rounds that Kraken gave no answer to."""
    return [
        state.order
        for item in rounds
        if item.finished_at is None or now - item.finished_at < NEWS_TIME
        for state in (*item.openings, *item.closings)
        if state.outcome is None
    ]


def _loss_plan_known(item: _ObservedBook) -> bool:
    """An invalid target or held contract without a plan makes the aggregate unusable."""
    position = item.look.position
    held = any(round_.held for round_ in item.rounds if not round_.is_over) or bool(
        position and position.size
    )
    return not item.brief.is_wrong and (not held or item.brief.plan is not None)


def _position_clocks(legs: Sequence[KeeperLossLeg]) -> tuple[datetime | None, datetime | None]:
    """Keep the oldest position read and the oldest mark used to value a held position."""
    positions = [leg.position for leg in legs if leg.position is not None]
    return (
        min((position.read_at for position in positions), default=None),
        min((p.mark_at for p in positions if p.size and p.mark_at is not None), default=None),
    )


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
        self._first_pass = asyncio.Event()
        self._database_answer = _DatabaseAnswer()
        self._guard_deadline = 0.0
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
        self._first_pass.set()

    @property
    def has_made_a_pass(self) -> bool:
        """Report whether a pass has looked at everything that could be overdue to close.

        Returns:
            True from the end of the first complete pass, and after a stop.
        """
        return self._first_pass.is_set()

    async def wait_for_first_pass(self, patience: float) -> bool:
        """Wait until the first complete pass is over, the patience is, or the loop has to end.

        A pass begins with the closes that are due. So whoever waits here normally doesn't
        go before a close that became overdue while the executor was away. A pass that
        couldn't read what it needs for a close doesn't count. That is best effort: nobody
        waits longer than the patience.

        Args:
            patience: Most seconds to wait.

        Returns:
            False if the loop has to end. Whoever waited must not begin anything then.
        """
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(patience):
                await self._first_pass.wait()
        return not self._end.is_set()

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
        self._pass_started_at = self._clock()
        self._database_answer.failed = False
        answer = await _ask(
            "reading the settings", self._tables.read_instructions(), database=self._database_answer
        )
        instructions = _NO_INSTRUCTIONS if answer is None else answer
        if instructions.switch != "off" and any(desk.is_stopped for desk in self._desks.values()):
            await self._turn_off()
        first = [await self._visit(desk, instructions) for desk in self._desks.values()]
        visits = [
            observed if observed is not None else await self._flat_wallet_visit(desk, instructions)
            for desk, observed in zip(self._desks.values(), first, strict=True)
        ]
        await self._finish_guards(visits, instructions)
        statuses: list[KeeperStatus] = []
        for desk, observed in zip(self._desks.values(), visits, strict=True):
            statuses.extend(await self._finish_openings(desk, observed, instructions))
        await self._sync_manual_requests(instructions)
        self.statuses = tuple(statuses)
        has_database = answer is not None and all(desk.is_known for desk in self._desks.values())
        if has_database and self._could_close(visits):
            self._first_pass.set()
        self.problems = _name_problems(statuses, has_database)
        self.passed_at = self._clock()
        return not has_database or any(
            instructions.allows(desk.mode) or not all(book.is_done for book in desk.books.values())
            for desk in self._desks.values()
        )

    def _could_close(self, visits: Sequence[Sequence[_ObservedBook | KeeperStatus]]) -> bool:
        """Report whether the pass saw the position of every open live round.

        Without it nothing was closed, and the next pass comes only after a pause.
        """
        return all(
            isinstance(item, _ObservedBook)
            and (item.look.position is not None or all(entry.is_over for entry in item.rounds))
            for desk, observed in zip(self._desks.values(), visits, strict=True)
            if desk.mode == "live"
            for item in observed
        )

    async def _sync_manual_requests(self, instructions: KeeperInstructions) -> None:
        """Reconcile durable statuses after both modes have processed their closes."""
        for book in self._desks["live"].books.values():
            if instructions.active_manual_request(book.scope) is not None:
                await _ask(
                    "syncing manual requests",
                    self._tables.sync_manual_requests(book.scope, book.rounds, self._clock()),
                )

    async def _visit(
        self, desk: _Desk, instructions: KeeperInstructions
    ) -> list[_ObservedBook | KeeperStatus] | None:
        """Run master’s per-contract closing decisions before doing any loss work."""
        desk.opening_paused = False
        desk.guard_trouble = None
        desk.marked_result = None
        desk.position_read_at = desk.mark_read_at = None
        await self._load(desk)
        is_done = all(book.is_done for book in desk.books.values())
        if not desk.is_known or (is_done and not instructions.allows(desk.mode)):
            return []
        if desk.mode == "live" and is_done and isinstance(desk.venue, KeeperWalletPositionReader):
            return None
        return [await self._observe_book(desk, book, instructions) for book in desk.books.values()]

    async def _flat_wallet_visit(
        self, desk: _Desk, instructions: KeeperInstructions
    ) -> list[_ObservedBook | KeeperStatus]:
        """Sample a flat live journal with one venue call after ordinary closes have run."""
        reader = cast(KeeperWalletPositionReader, desk.venue)
        positions = await _ask("reading wallet positions", reader.read_positions())
        return [
            await self._observe_book(desk, book, instructions, positions or {})
            for book in desk.books.values()
        ]

    async def _finish_guards(
        self,
        visits: Sequence[Sequence[_ObservedBook | KeeperStatus]],
        instructions: KeeperInstructions,
    ) -> None:
        """Share one deadline across both modes and leave further opening work fail closed."""
        self._guard_deadline = asyncio.get_running_loop().time() + LOSS_GUARD_PATIENCE
        try:
            async with asyncio.timeout_at(self._guard_deadline):
                for desk, observed in zip(self._desks.values(), visits, strict=True):
                    await self._finish_guard(desk, observed, instructions)
        except TimeoutError:
            for desk in self._desks.values():
                self._guard_unavailable(desk, LOSS_GUARD_TIMEOUT)

    async def _finish_guard(
        self,
        desk: _Desk,
        observed: Sequence[_ObservedBook | KeeperStatus],
        instructions: KeeperInstructions,
    ) -> None:
        """Keep a failed guard from ending the pass or admitting an opening."""
        if not desk.is_known:
            return
        if self._database_answer.failed:
            self._guard_unavailable(desk, None)
            return
        try:
            await self._finish_visit(desk, observed, instructions)
        except Exception as error:
            logger.warning("Futures keeper: loss guard failed: {}", type(error).__name__)
            self._guard_unavailable(desk, LOSS_GUARD_FAILED)

    def _guard_unavailable(self, desk: _Desk, trouble: str | None) -> None:
        """Discard opening evidence and retain any breach and the first unknown time."""
        desk.guard_trouble = trouble
        desk.loss_state_known = False
        desk.marked_result = None
        desk.loss_unreadable_since = desk.loss_unreadable_since or self._clock()

    async def _ask_guard_database[T](self, what: str, call: Callable[[], Awaitable[T]]) -> T | None:
        """Skip database work after a failure or after the pass exhausts the guard budget."""
        remaining = self._guard_deadline - asyncio.get_running_loop().time()
        if self._database_answer.failed or remaining <= 0:
            return None
        return await _ask(what, call(), patience=remaining, database=self._database_answer)

    async def _finish_visit(
        self,
        desk: _Desk,
        observed: Sequence[_ObservedBook | KeeperStatus],
        instructions: KeeperInstructions,
    ) -> None:
        """Finish risk accounting and persistence before evaluating any opening."""
        state = await self._ask_guard_database(
            "reading the keeper loss guard",
            lambda: self._tables.read_loss_state(desk.wallet_public_id, desk.mode),
        )
        self._apply_loss_state(desk, state)
        desk.account_digest = await self._ask_guard_database(
            "reading the futures account identity", self._tables.read_account_digest
        )
        if self._database_answer.failed:
            self._guard_unavailable(desk, None)
            return
        desk.account_mismatch = (
            desk.account_digest is not None
            and desk.bound_account_digest is not None
            and desk.bound_account_digest != desk.account_digest
        )
        if observed:
            await self._observe_foreign_position(desk, observed)
            rate = await self._read_loss_rate(desk)
            marked = [
                item if isinstance(item, KeeperStatus) else await self._marked_book(desk, item)
                for item in observed
            ]
            fallback = await self._read_round_loss(desk, marked)
            self._assess_loss(desk, marked, rate, fallback)
        else:
            await self._read_round_loss(desk, ())
            desk.loss_unreadable_since = (
                (desk.loss_unreadable_since or self._clock()) if desk.account_mismatch else None
            )
        await self._remember_loss_trip(desk, instructions)
        await self._remember_unknown_loss(desk)

    async def _read_loss_rate(self, desk: _Desk) -> Decimal | None:
        """Read the rate only for a scope whose limit is still being evaluated."""
        if desk.loss_trip_stored:
            return None
        return await self._ask_guard_database(
            "reading the stored EUR/USD rate",
            lambda: self._tables.read_loss_usd_rate(self._clock()),
        )

    async def _finish_openings(
        self,
        desk: _Desk,
        observed: Sequence[_ObservedBook | KeeperStatus],
        instructions: KeeperInstructions,
    ) -> list[KeeperStatus]:
        """Finish ordinary opening decisions only on evidence collected within budget."""
        if not observed:
            return self._finished_loss_status(desk)
        return [
            (
                item
                if isinstance(item, KeeperStatus)
                else await self._handle_opening(desk, item, instructions)
            )
            for item in observed
        ]

    def _apply_loss_state(self, desk: _Desk, state: KeeperLossState | None) -> None:
        """Apply the durable guard state while retaining evidence observed during an outage."""
        desk.loss_state_known = state is not None
        if state is None:
            return
        if state.reset_at != desk.loss_reset_at:
            desk.loss_reset_at = state.reset_at
            desk.loss_trip = None
            desk.loss_trip_stored = False
            desk.marked_result = None
            desk.first_loss_breach_at = None
            desk.loss_unreadable_since = None
        if (
            state.foreign_position_since is not None
            or desk.stored_foreign_position_since is not None
        ):
            desk.foreign_position_since = state.foreign_position_since
        desk.stored_foreign_position_since = state.foreign_position_since
        desk.loss_baseline_usd = state.baseline_usd
        desk.bound_account_digest = state.account_digest
        desk.stored_account_mismatch = state.account_mismatch
        desk.stored_loss_unreadable_since = state.unknown_since
        if state.unknown_since is not None and state.account_mismatch == desk.account_mismatch:
            desk.loss_unreadable_since = min(
                desk.loss_unreadable_since or state.unknown_since, state.unknown_since
            )
        if state.trip is not None:
            desk.loss_trip = state.trip
            desk.loss_trip_stored = True

    async def _observe_foreign_position(
        self, desk: _Desk, observed: Sequence[_ObservedBook | KeeperStatus]
    ) -> None:
        """Keep a live outside-position episode until every position is attributable."""
        if desk.mode != "live" or desk.account_mismatch:
            return
        now = self._clock()
        exposures = [
            (
                keeper_foreign_position(
                    KeeperLossLeg(item.rounds, item.look.position),
                    now,
                    just_finished=isinstance(item.step, KeeperRecord)
                    and item.step.event == FINISHED,
                ),
                item.look.position.read_at,
            )
            for item in observed
            if isinstance(item, _ObservedBook) and item.look.position is not None
        ]
        since = desk.foreign_position_since
        if any(outside is True for outside, _ in exposures):
            desk.foreign_position_since = since or now
        elif (
            since is not None
            and len(exposures) == len(observed)
            and all(outside is False and read_at >= since for outside, read_at in exposures)
        ):
            now = min(read_at for _, read_at in exposures)
            desk.foreign_position_since = None
        since = desk.foreign_position_since
        if since != desk.stored_foreign_position_since:
            saved = await self._ask_guard_database(
                "storing the outside position episode",
                lambda: self._tables.set_foreign_position(
                    desk.wallet_public_id, since or now, present=since is not None
                ),
            )
            if saved:
                desk.stored_foreign_position_since = since

    def _finished_loss_status(self, desk: _Desk) -> list[KeeperStatus]:
        """Keep guard trouble visible even while the mode is idle."""
        troubles = self._loss_troubles(desk)
        if not troubles:
            return []
        note = desk.loss_obstacle or "the futures loss result is unknown"
        return [
            KeeperStatus(book.scope, self._clock(), note, troubles, book.last_held, None)
            for book in desk.books.values()
        ]

    @staticmethod
    def _loss_troubles(desk: _Desk) -> tuple[str, ...]:
        """Report known outside exposure and other guard execution failures."""
        return tuple(
            trouble
            for trouble in (
                (
                    LOSS_LIMIT_REACHED
                    if desk.loss_trip is not None or desk.first_loss_breach_at is not None
                    else None
                ),
                LOSS_ACCOUNT_MISMATCH if desk.account_mismatch else None,
                FOREIGN_POSITION_CODE if desk.foreign_position_since is not None else None,
                desk.guard_trouble,
            )
            if trouble is not None
        )

    async def _observe_book(
        self,
        desk: _Desk,
        book: _Book,
        instructions: KeeperInstructions,
        positions: dict[str, KeeperPosition] | None = None,
    ) -> _ObservedBook | KeeperStatus:
        """Read the contract and carry out any ordinary closing or completion step."""
        try:
            close = _durable_close(instructions, book)
            brief = _read_brief(instructions, book.scope, close)
            if not await self._close_observation_allowed(book, close):
                return self._close_account_unavailable(desk, book)
            rounds, look = await self._look(desk, book, instructions, brief, positions)
            records = frozenset((*book.stored, *book.unsaved))
            step = decide(brief.plan, rounds, look)
            if isinstance(step, KeeperRecord):
                if desk.is_stopped:
                    step = KeeperWait("the keeper has stopped, because Kraken ignored reduce-only")
                else:
                    await self._store(book, [step])
                    if step.event != FINISHED:
                        await self._send_close(desk, book, step, close)
            return _ObservedBook(book, brief, rounds, records, look, step)
        except Exception:
            desk.opening_paused = True
            return self._failed_step(desk, book)

    async def _close_observation_allowed(
        self, book: _Book, close: ManualKeeperRequest | None
    ) -> bool:
        """Keep durable rounds visible when the account or request cannot be verified."""
        if close is not None:
            return await self._tables.manual_close_is_current(close)
        if book.scope.mode != "live":
            return True
        first = {item.first for item in book.rounds if not item.is_over}
        return not any(
            row.order in first and row.event == SENT and row.reason == _BROWSER_OPEN_REASON
            for row in (*book.stored, *book.unsaved)
        )

    def _close_account_unavailable(self, desk: _Desk, book: _Book) -> KeeperStatus:
        """Keep the durable round intact until the original account is available again."""
        desk.opening_paused = True
        return KeeperStatus(
            book.scope,
            self._clock(),
            "restore a verified credential for the opening's original account and environment",
            (MANUAL_DISPATCH_REFUSED,),
            book.held,
            desk.marked_result,
        )

    async def _send_close(
        self, desk: _Desk, book: _Book, step: KeeperRecord, close: ManualKeeperRequest | None
    ) -> None:
        """Reverify the durable opening's account before every transport attempt."""
        authorize = None if close is None else partial(self._tables.manual_close_is_current, close)
        await self._send(desk, book, step, authorize=authorize)

    async def _marked_book(self, desk: _Desk, observed: _ObservedBook) -> _ObservedBook:
        """Fill in a missing mark for loss accounting after the ordinary closes have run."""
        look = observed.look
        position = look.position
        if position is None or not position.size:
            return observed
        if (
            position.mark_price is not None
            and position.mark_at is not None
            and fresh_keeper_timestamp(position.mark_at, self._clock(), MAX_PRICE_AGE)
        ):
            return observed
        mark = await _ask(
            "reading the mark price",
            desk.venue.read_mark(observed.book.scope.instrument),
            patience=MARK_PATIENCE,
        )
        if mark is None:
            return observed
        position = replace(position, mark_price=mark[0], mark_at=mark[1])
        return replace(observed, look=replace(look, position=position))

    async def _read_round_loss(
        self, desk: _Desk, observed: Sequence[_ObservedBook | KeeperStatus]
    ) -> dict[str, Decimal] | None:
        """Save proven open losses and name finished rounds with missing results."""
        digest = desk.account_digest
        if digest is None or desk.account_mismatch or not desk.loss_state_known:
            return None
        now = self._clock()
        open_losses = {}
        for item in observed:
            if isinstance(item, _ObservedBook):
                leg = KeeperLossLeg(item.rounds, item.look.position)
                open_losses.update(keeper_open_losses(leg, now))
        round_groups = (
            (item.rounds for item in observed if isinstance(item, _ObservedBook))
            if observed
            else (book.rounds for book in desk.books.values())
        )
        unknown = tuple(
            item.first.client_order_id
            for rounds in round_groups
            for item in rounds
            if item.has_unknown_result
        )
        evidence = KeeperLossObservation(
            desk.wallet_public_id, desk.mode, digest, now, open_losses, unknown
        )
        return await self._ask_guard_database(
            "recording futures round loss evidence",
            lambda: self._tables.record_loss_rounds(evidence),
        )

    def _assess_loss(
        self,
        desk: _Desk,
        observed: Sequence[_ObservedBook | KeeperStatus],
        usd_per_euro: Decimal | None,
        fallback: Mapping[str, Decimal] | None,
    ) -> None:
        """Value the joint evidence, refusing invalid plans or incomplete contract reads."""
        books = [item for item in observed if isinstance(item, _ObservedBook)]
        complete = len(books) == len(observed) and all(_loss_plan_known(item) for item in books)
        limits = [item.brief.plan.loss_limit_usd for item in books if item.brief.plan is not None]
        configured = min(limits, default=None)
        if complete and configured != desk.configured_loss_limit:
            desk.configured_loss_limit = configured
            desk.first_loss_breach_at = None
        if desk.configured_loss_limit is not None:
            limits.append(desk.configured_loss_limit)
        limit = keeper_loss_limit(limits, usd_per_euro)
        desk.loss_fx_fallback = usd_per_euro is None and not desk.loss_trip_stored
        desk.loss_limit = limit if desk.loss_trip is None else desk.loss_trip.limit_usd
        now = self._clock()
        legs = [KeeperLossLeg(item.rounds, item.look.position) for item in books]
        result = (
            marked_keeper_result(legs, now, fallback)
            if complete
            and desk.is_current
            and fallback is not None
            and desk.foreign_position_since is None
            else None
        )
        desk.position_read_at, desk.mark_read_at = _position_clocks(legs)
        desk.valued_records = frozenset(record for item in books for record in item.records)
        desk.valued_sizes = {
            item.book.scope.instrument: item.look.position.size
            for item in books
            if item.look.position is not None
        }
        self._record_loss_evidence(desk, now, result)

    def _record_loss_evidence(
        self, desk: _Desk, now: datetime, absolute_result: Decimal | None
    ) -> None:
        """Confirm two distinct breaches within two minutes, across intervening failed reads."""
        result = None if absolute_result is None else absolute_result - desk.loss_baseline_usd
        desk.marked_result = result
        if result is None:
            desk.loss_unreadable_since = desk.loss_unreadable_since or now
            return
        desk.loss_unreadable_since = None
        limit, digest = desk.loss_limit, desk.account_digest
        if limit is None or digest is None or desk.loss_trip is not None:
            return
        if result > -limit:
            desk.first_loss_breach_at = None
            return
        first = desk.first_loss_breach_at
        if first is None or not fresh_keeper_timestamp(first, now, LOSS_CONFIRMATION_WINDOW):
            desk.first_loss_breach_at = now
        elif first < now:
            desk.loss_trip = KeeperLossTrip(
                desk.wallet_public_id, desk.mode, now, result, limit, digest
            )
            logger.warning("Futures keeper loss guard tripped in {} mode", desk.mode)

    async def _remember_unknown_loss(self, desk: _Desk) -> None:
        """Persist unknown-risk onset or its recovery for the existing notifier."""
        since = desk.loss_unreadable_since
        if desk.foreign_position_since is not None and not desk.account_mismatch:
            since = None
        if (
            since == desk.stored_loss_unreadable_since
            and desk.account_mismatch == desk.stored_account_mismatch
        ):
            return
        await self._ask_guard_database(
            "storing the keeper's unknown loss episode",
            lambda: self._tables.set_loss_unknown(
                desk.wallet_public_id, desk.mode, since, account_mismatch=desk.account_mismatch
            ),
        )

    async def _remember_loss_trip(self, desk: _Desk, instructions: KeeperInstructions) -> None:
        """Persist a confirmed trip and switch off live openings, retrying after an outage."""
        trip = desk.loss_trip
        if trip is None:
            return
        if not desk.loss_trip_stored:
            saved = await self._ask_guard_database(
                "storing the keeper loss trip",
                partial(self._tables.trip_loss, trip, observed_reset_at=desk.loss_reset_at),
            )
            if saved is None:
                return
            trip = desk.loss_trip = saved
            desk.loss_trip_stored = True
        if desk.mode == "live" and instructions.switch == "on":
            await self._ask_guard_database(
                "turning the switch off after a loss", lambda: self._tables.turn_off_for_loss(trip)
            )

    async def _load(self, desk: _Desk) -> bool:
        """Read the records of a mode, so that the loop also knows what another one did.

        Without an answer the loop goes on with what it remembers.
        """
        found = await _ask(
            "reading the records", self._tables.load(desk.mode), database=self._database_answer
        )
        desk.is_current = found is not None
        if found is None:
            return False
        for book in desk.books.values():
            book.stored = found.get(book.scope, [])
        desk.is_known = True
        return True

    async def _handle_opening(
        self, desk: _Desk, observed: _ObservedBook, instructions: KeeperInstructions
    ) -> KeeperStatus:
        """Finish a contract's opening decision and report its status."""
        try:
            step = observed.step
            if step == UNREAD and observed.look.position is not None:
                step = await self._open_step(desk, observed, instructions)
            return self._status(desk, observed, step)
        except Exception:
            desk.opening_paused = True
            return self._failed_step(desk, observed.book)

    def _failed_step(self, desk: _Desk, book: _Book) -> KeeperStatus:
        """Report a contract failure using the readable journal or last known size."""
        logger.exception("Futures keeper: the step for {} failed", book.scope.instrument)
        size = book.last_held
        with contextlib.suppress(Exception):
            size = book.held
        return KeeperStatus(
            book.scope,
            self._clock(),
            "the step failed",
            (STEP_FAILED,),
            size,
            desk.marked_result,
        )

    async def _open_step(
        self, desk: _Desk, observed: _ObservedBook, instructions: KeeperInstructions
    ) -> KeeperRecord | KeeperWait:
        """Admit an opening only against the wallet-wide look and a fresh account read."""
        obstacle = desk.loss_obstacle
        if self._database_answer.failed or any(
            scope.guard_trouble is not None for scope in self._desks.values()
        ):
            return KeeperWait("the futures loss result is unknown")
        if obstacle is not None:
            now = self._clock()
            if self._position_age_expired(desk, now):
                self._opening_evidence(desk, None).log(now, "evidence expired before decision")
            return KeeperWait(obstacle)
        if desk.opening_paused:
            return KeeperWait("the futures account needs a fresh observation")
        book = observed.book
        account = await _ask("reading the account", desk.venue.read_account(book.scope.instrument))
        if account is None:
            desk.opening_paused = True
            return UNREAD
        look = await self._read_opening_look(desk, observed, account)
        now = look.now
        evidence = self._opening_evidence(desk, account)
        if (
            self._position_age_expired(desk, now)
            or not fresh_keeper_timestamp(account.read_at, now, MAX_LOOK_AGE)
            or not fresh_keeper_timestamp(account.price_at, now, MAX_PRICE_AGE)
        ):
            desk.opening_paused = True
            desk.marked_result = None
            evidence.log(now, "evidence expired before decision")
            return KeeperWait("the futures account needs a fresh observation")
        step = decide(observed.brief.plan, observed.rounds, look)
        if isinstance(step, KeeperRecord):
            if desk.is_stopped:
                return KeeperWait("the keeper has stopped, because Kraken ignored reduce-only")
            step = _mark_browser_open(step, instructions)
            if await self._may_open(desk, book, step, instructions, evidence):
                await self._send_open(desk, observed, step, instructions, evidence)
        return step

    async def _send_open(
        self,
        desk: _Desk,
        observed: _ObservedBook,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        evidence: OpeningEvidence,
    ) -> None:
        """Carry the request deadline and final owner gate through the egress fallback."""
        book = observed.book
        manual = (
            instructions.active_manual_request(book.scope) if step.order.round_number > 0 else None
        )
        authorize = None
        if manual is not None and manual.browser_open:
            authorize = partial(self._browser_open_at_dispatch, desk, step, instructions, manual)
            target = observed.brief.target
            assert target is not None and manual.reference_price_at is not None
            reservation = next_strategy_reservation_start(target, self._clock())
            evidence = replace(
                evidence,
                request_expires_at=min(
                    reservation,
                    manual.expires_at or reservation,
                    manual.reference_price_at + OWNER_REFERENCE_MAX_AGE,
                ),
            )
        await self._send(
            desk,
            book,
            step,
            evidence=evidence if desk.mode == "live" else None,
            authorize=authorize,
        )

    async def _browser_open_at_dispatch(
        self,
        desk: _Desk,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        manual: ManualKeeperRequest,
    ) -> bool:
        """Repeat readiness, journal, loss and account checks immediately before egress."""
        target = read_target(instructions.targets, step.order.scope)
        return (
            target is not None
            and not is_strategy_window_active(target, self._clock())
            and await self._opening_refusal(desk, step, instructions, manual) is None
            and await self._tables.browser_open_is_current(manual, step)
        )

    async def _read_opening_look(
        self, desk: _Desk, observed: _ObservedBook, account: KeeperAccount
    ) -> KeeperLook:
        """Refresh aging wallet positions once before making an opening decision."""
        position = observed.look.position
        if self._position_age_expired(desk, self._clock()):
            updated = await self._refresh_opening_position(desk, observed.book)
            if updated is not None:
                position = updated
        result = desk.result_usd if desk.marked_result is None else desk.marked_result
        return replace(
            observed.look, now=self._clock(), account=account, result_usd=result, position=position
        )

    async def _refresh_opening_position(self, desk: _Desk, book: _Book) -> KeeperPosition | None:
        """Renew unchanged sizes for admission while retaining the clocks of the valued marks."""
        reader = desk.venue
        if not isinstance(reader, KeeperWalletPositionReader):
            return None
        positions = await _ask("refreshing wallet positions for opening", reader.read_positions())
        now = self._clock()
        if (
            positions is None
            or positions.keys() != desk.valued_sizes.keys()
            or any(
                position.size != desk.valued_sizes[instrument]
                or position.other_contract_present
                or position.other_contract_unreadable
                or not current_keeper_position(position, now)
                for instrument, position in positions.items()
            )
        ):
            return None
        desk.position_read_at = min(position.read_at for position in positions.values())
        return positions[book.scope.instrument]

    def _status(
        self, desk: _Desk, observed: _ObservedBook, step: KeeperRecord | KeeperWait
    ) -> KeeperStatus:
        """Project the decision and common guard into the contract status."""
        book, brief, rounds, look = observed.book, observed.brief, observed.rounds, observed.look
        look = replace(look, now=self._clock())
        own = (
            (brief.is_wrong, BAD_SETTINGS),
            (desk.is_stopped, REDUCE_ONLY_IGNORED),
            (bool(book.unsaved), RECORDS_UNSAVED),
            (not desk.is_current, RECORDS_UNREAD),
            (desk.loss_fx_fallback and bool(book.held), LOSS_FX_FALLBACK),
            (
                desk.is_current
                and desk.foreign_position_since is None
                and desk.loss_unreadable_since is not None
                and look.now - desk.loss_unreadable_since >= LOSS_RESULT_NOTICE_AFTER,
                LOSS_RESULT_UNREADABLE,
            ),
            (book.blind_looks >= BLIND_LOOKS, KRAKEN_UNREADABLE),
        )
        troubles = (*find_troubles(rounds, look), *(code for is_true, code in own if is_true))
        troubles = (*troubles, *self._loss_troubles(desk))
        return KeeperStatus(
            book.scope, look.now, step.reason, troubles, book.held, desk.marked_result
        )

    async def _look(
        self,
        desk: _Desk,
        book: _Book,
        instructions: KeeperInstructions,
        brief: _Brief,
        positions: dict[str, KeeperPosition] | None,
    ) -> tuple[tuple[KeeperRound, ...], KeeperLook]:
        """Read everything except the account, which only an opening order needs."""
        signal = None
        if brief.target is not None:
            reading = self._tables.read_wish(brief.target, self._clock())
            signal = await _ask("reading the signal", reading, database=self._database_answer)
        await self._collect_fills(desk, book)
        shown = (
            await _ask("reading the position", desk.venue.read_position(book.scope.instrument))
            if positions is None
            else positions.get(book.scope.instrument)
        )
        now = self._clock()
        position = book.see(shown, now)
        rounds = book.rounds
        look = KeeperLook(
            now=now,
            wish=_wish_for(brief, rounds, signal, now),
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
        saved = await _ask(
            "storing records", self._tables.save(book.unsaved), database=self._database_answer
        )
        if saved is not None:
            book.stored.extend(book.unsaved)
            book.unsaved.clear()

    async def _send(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        *,
        evidence: OpeningEvidence | None = None,
        authorize: KeeperDispatchCheck | None = None,
    ) -> None:
        """Send the ordinary order and invalidate opening evidence when it may have changed."""
        sending = self._venue_send(desk.venue, step, evidence, authorize)
        answer = await _ask("sending an order", sending)
        if answer is None:
            answer = KeeperAnswer(None, NO_REPLY)
        if (
            step.order.purpose == "close"
            or answer.record is None
            or answer.record.event == ACCEPTED
        ):
            desk.opening_paused = True
        if answer.record is not None:
            await self._store(book, [answer.record])
        if answer.problem == REDUCE_ONLY_IGNORED:
            desk.is_stopped = True
            await self._turn_off()

    async def _venue_send(
        self,
        venue: KeeperVenue,
        step: KeeperRecord,
        evidence: OpeningEvidence | None,
        authorize: KeeperDispatchCheck | None,
    ) -> KeeperAnswer:
        """Select guarded transport for durable authority and preserve ordinary venue calls."""
        if authorize is not None:
            if isinstance(venue, KeeperGuardedVenue):
                return await venue.send_guarded(step, authorize, evidence=evidence)
            refused = KeeperRecord(
                step.order,
                EXPIRED,
                step.side,
                _NOTHING,
                self._clock(),
                reason=MANUAL_DISPATCH_REFUSED,
            )
            return KeeperAnswer(refused, MANUAL_DISPATCH_REFUSED)
        return await (venue.send(step) if evidence is None else venue.send(step, evidence=evidence))

    @staticmethod
    def _position_age_expired(desk: _Desk, now: datetime) -> bool:
        """Check the oldest wallet position at the opening decision."""
        return desk.position_read_at is not None and now - desk.position_read_at > MAX_LOOK_AGE

    def _opening_evidence(self, desk: _Desk, account: KeeperAccount | None) -> OpeningEvidence:
        """Capture the clocks for dispatch or for a decision stopped before the account read."""
        return OpeningEvidence(
            self._pass_started_at,
            desk.position_read_at,
            desk.mark_read_at,
            None if account is None else account.read_at,
            None if account is None else account.ticker_read_at or account.price_at,
            None if account is None else account.price_at,
        )

    async def _turn_off(self) -> None:
        """Set the switch to off. If that fails, the next pass tries it again."""
        await _ask(
            "turning the switch off", self._tables.turn_off(), database=self._database_answer
        )

    async def _may_open(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        evidence: OpeningEvidence,
    ) -> bool:
        """Commit the record of an opening order and report whether the order may leave.

        If nobody knows whether the record is stored, or if it was stored before, the order
        stays here. The next pass reads what the database says. If the record is new, no
        other loop can send the order. So when it doesn't leave, it has certainly expired.

        The settings are read again as well. Somebody may have set the stop, turned the switch
        off or asked for something in this mode since the pass began.
        """
        manual = (
            instructions.active_manual_request(book.scope)
            if desk.mode == "live" and step.order.round_number > 0
            else None
        )
        claimed = await _ask(
            "claiming a keeper opening order",
            self._opening_claim(step, manual),
            database=self._database_answer,
        )
        if not claimed:
            desk.opening_paused = True
            return False
        book.stored.append(step)
        try:
            async with asyncio.timeout(OPENING_RECHECK_PATIENCE):
                refusal = await self._opening_refusal(desk, step, instructions, manual)
                if refusal is None:
                    if self._clock() <= evidence.valid_until:
                        return True
                    self._expire_opening(desk, book, step, evidence=evidence)
                else:
                    self._expire_opening(desk, book, step, reason=refusal)
                await self._store(book, ())
        except TimeoutError:
            self._database_answer.failed = True
            if not desk.opening_paused:
                self._expire_opening(desk, book, step)
        return False

    async def _opening_claim(self, step: KeeperRecord, manual: ManualKeeperRequest | None) -> bool:
        """Use the scoped opening fences and bind the request when opening a live test."""
        if step.order.scope.mode == "dry_run":
            return await self._tables.claim_rehearsal_opening(step)
        if manual is None:
            return await self._tables.claim_live_opening(step)
        return await self._tables.claim_live_opening(
            step, manual_request_id=manual.public_id, claim_clock=self._clock
        )

    async def _opening_refusal(
        self,
        desk: _Desk,
        step: KeeperRecord,
        instructions: KeeperInstructions,
        manual: ManualKeeperRequest | None,
    ) -> str | None:
        """Recheck the journal, settings and loss guard within the post-claim deadline."""
        if not await self._load(desk):
            return _OPENING_NOT_SENT
        current = frozenset(
            record for book in desk.books.values() for record in (*book.stored, *book.unsaved)
        )
        if current != desk.valued_records | {step}:
            return OPENING_JOURNAL_CHANGED
        newest = await _ask(
            "reading the settings again",
            self._tables.read_instructions(),
            database=self._database_answer,
        )
        if newest is None or newest.seen_by(desk.mode) != instructions.seen_by(desk.mode):
            return _OPENING_NOT_SENT
        state = await _ask(
            "reading the keeper loss guard after the opening claim",
            self._tables.read_loss_state(desk.wallet_public_id, desk.mode),
            database=self._database_answer,
        )
        self._apply_loss_state(desk, state)
        return (
            None
            if state is not None
            and not state.blocks_openings
            and desk.bound_account_digest in (None, desk.account_digest)
            and desk.loss_obstacle is None
            and not self._end.is_set()
            and _manual_open_is_current(manual, self._clock())
            else _OPENING_NOT_SENT
        )

    def _expire_opening(
        self,
        desk: _Desk,
        book: _Book,
        step: KeeperRecord,
        *,
        evidence: OpeningEvidence | None = None,
        reason: str = _OPENING_NOT_SENT,
    ) -> None:
        """Queue the expired claim for persistence, even if revalidation ran out of time."""
        desk.opening_paused = True
        now = self._clock()
        if evidence is not None:
            evidence.log(now, "evidence expired after claim")
            reason = OPENING_EVIDENCE_EXPIRED
        book.unsaved.append(
            KeeperRecord(
                step.order,
                EXPIRED,
                step.side,
                _NOTHING,
                now,
                reason=reason,
            )
        )
