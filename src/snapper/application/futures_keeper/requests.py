"""What an operator can ask the futures target keeper for, and what became of it.

The loop runs in another process. An operator reaches it only through the settings with the
last request for each mode, and the loop answers only with its records. So everything here
writes the request, reads the records and says in words what they mean. Nothing here talks to Kraken.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from uuid import UUID

from snapper.application.futures_keeper.database import KeeperLossResetError
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import is_ending
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_REASON
from snapper.core.futures_keeper_loss import keeper_loss_limit
from snapper.core.futures_target_keeper import ALARM_AFTER
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import TEST_DURATION
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest

KEEPER_MODES: Final[tuple[KeeperMode, ...]] = ("live", "dry_run")
POLL_SECONDS: Final[float] = 5.0
"""Pause between two looks at the records."""
ANSWER_PATIENCE: Final[timedelta] = TEST_PATIENCE + timedelta(seconds=30)
"""How long an operator waits. The loop drops a test that hasn't started by then."""

_ANY_WALLET: Final[str] = str(UUID(int=0))
"""The settings name no wallet, so reading them needs none."""

_LONGEST_TEST: Final[timedelta] = TEST_PATIENCE + TEST_DURATION + ALARM_AFTER
"""Time from the request for a test until nothing of it can be left."""


class KeeperRequestError(Exception):
    """The request makes no sense now, or the loop didn't do what was asked.

    The text names no amount and no secret, so it can be shown.
    """


class KeeperRequestUnknownError(KeeperRequestError):
    """The database gave no answer, so nobody knows whether the request is stored."""


@dataclass(frozen=True, slots=True)
class KeeperState:
    """Settings and records at one moment.

    Attributes:
        instructions: What the settings and the platform say.
        rounds: Everything that the loop has done, per wallet, mode and contract.
    """

    instructions: KeeperInstructions
    rounds: dict[KeeperScope, tuple[KeeperRound, ...]]

    def of(self, mode: KeeperMode, instrument: str) -> tuple[KeeperRound, ...]:
        """Return the rounds of one contract in one mode.

        Args:
            mode: ``live`` or ``dry_run``.
            instrument: Canonical name of the contract.

        Returns:
            The rounds of all wallets. There should be only one with the loop.
        """
        return tuple(
            item
            for scope, rounds in self.rounds.items()
            if (scope.mode, scope.instrument) == (mode, instrument)
            for item in rounds
        )

    def result_usd(self, wallet_public_id: str, mode: KeeperMode) -> Decimal:
        """Return the historical result of finished rounds in one wallet and mode.

        Args:
            wallet_public_id: Exact keeper wallet whose result is requested.
            mode: ``live`` or ``dry_run``.

        Returns:
            USD after execution fees, excluding funding.
        """
        own = (
            rounds
            for scope, rounds in self.rounds.items()
            if (scope.wallet_public_id, scope.mode) == (wallet_public_id, mode)
        )
        return sum(map(total_result, own), Decimal(0))


def _settings_scope(mode: KeeperMode, instrument: str) -> KeeperScope:
    """Return a scope that is only good for reading the settings."""
    return KeeperScope(_ANY_WALLET, mode, instrument)


def _describe_target(instructions: KeeperInstructions, instrument: str) -> JsonObject | None:
    """Return the target of a contract, what is wrong with it, or None without one."""
    try:
        target = read_target(instructions.targets, _settings_scope("live", instrument))
    except ValueError as error:
        return {"error": f"{error}. Remove the target entry or set it to null."}
    if target is None:
        return None
    plan = target.plan
    return {
        "strategy_name": target.strategy_name,
        "value_usd": str(plan.value_usd),
        "zone": str(plan.zone),
        "open_from": str(plan.open_from),
        "open_until": str(plan.open_until),
        "close_at": str(plan.close_at),
        "equity_floor_usd": str(plan.equity_floor_usd),
        "loss_limit_usd": str(plan.loss_limit_usd),
    }


def _describe_round(item: KeeperRound, now: datetime) -> JsonObject:
    """Return an open round in words that JSON knows."""
    return {
        "round_number": item.first.round_number,
        "is_test": item.first.round_number > 0,
        "side": item.side,
        "held": str(item.held),
        "possible": str(item.possible),
        "sent_at": item.openings[0].sent_at.isoformat(),
        "ends_at": item.ends_at.isoformat(),
        "is_overdue": item.is_overdue(now),
        "closing_orders": len(item.closings),
    }


def _describe_contract(
    scope: KeeperScope, rounds: tuple[KeeperRound, ...], now: datetime
) -> JsonObject:
    """Return what the loop has done in one contract, without naming the wallet."""
    return {
        "mode": scope.mode,
        "instrument": scope.instrument,
        "open": [_describe_round(item, now) for item in rounds if not item.is_over],
        "rounds": len(rounds),
        "result_usd": str(total_result(rounds)),
    }


def _describe_targets(instructions: KeeperInstructions) -> JsonObject:
    """Return the target of every contract that the keeper knows."""
    return {name: _describe_target(instructions, name) for name in KEEPER_CONTRACTS}


def describe(state: KeeperState, now: datetime) -> JsonObject:
    """Return everything that the settings and records say.

    Args:
        state: Settings and records.
        now: Current time.

    Returns:
        The switch, the obstacle, the targets, the last request for each mode as it is
        stored, and one entry per wallet, mode and contract that the loop has ever traded.
    """
    instructions = state.instructions
    return {
        "switch": instructions.switch,
        "live_obstacle": instructions.obstacle_for("live"),
        "targets": _describe_targets(instructions),
        "last_request": instructions.request,
        "last_rehearsal": instructions.request_for("dry_run"),
        "loss_guard": {
            "scope": "wallet_and_mode",
            "currency": "USD",
            "funding_included": False,
            "contract_result_basis": "finished keeper rounds after execution fees",
            "guard_evidence": "settled executions and venue marks with estimated closing fees",
        },
        "contracts": [
            {
                "wallet_public_id": scope.wallet_public_id,
                **_describe_contract(scope, rounds, now),
            }
            for scope, rounds in state.rounds.items()
        ],
    }


def describe_rehearsals(state: KeeperState, now: datetime) -> JsonObject:
    """Return only what the settings and records say about rehearsals.

    This is for a reader who may play tests but was not allowed to see the account. So it has
    no request with real money, no live round or result, no wallet, and it doesn't tell
    whether the keeper trades with real money.

    Args:
        state: Settings and records.
        now: Current time.

    Returns:
        Whether the switch is on ``dry_run``, the targets, the last rehearsal as it is stored,
        and one entry per contract that the loop has ever played.
    """
    instructions = state.instructions
    return {
        "is_rehearsing": instructions.allows("dry_run"),
        "targets": _describe_targets(instructions),
        "last_rehearsal": instructions.request_for("dry_run"),
        "contracts": [
            _describe_contract(scope, rounds, now)
            for scope, rounds in state.rounds.items()
            if scope.mode == "dry_run"
        ],
    }


def _opened_before(rounds: Iterable[KeeperRound], moment: datetime) -> list[KeeperRound]:
    """Return the open rounds that a request to close from this moment is about."""
    return [item for item in rounds if not item.is_over and item.openings[0].sent_at <= moment]


def _count_open(rounds: Iterable[KeeperRound]) -> int:
    """Count the rounds that aren't over."""
    return sum(not item.is_over for item in rounds)


def _last_request(state: KeeperState, mode: KeeperMode) -> KeeperRequest | None:
    """Return the stored request for a mode, or None without a valid one."""
    raw = state.instructions.request_for(mode)
    try:
        found = [read_request(raw, _settings_scope(mode, name)) for name in KEEPER_CONTRACTS]
    except ValueError:
        return None
    return next((request for request in found if request is not None), None)


def _waiting_request(state: KeeperState, mode: KeeperMode, now: datetime) -> KeeperRequest | None:
    """Return the stored request for a mode if the loop hasn't done it yet, or None."""
    request = _last_request(state, mode)
    if request is None:
        return None
    rounds = state.of(mode, request.instrument)
    if request.ends_round is not None:
        return request if is_ending(rounds, request) else None
    if request.side is None:
        return request if _opened_before(rounds, request.asked_at) else None
    has_begun = any(item.openings[0].sent_at >= request.asked_at for item in rounds)
    is_late = now - request.asked_at >= TEST_PATIENCE
    return None if has_begun or is_late else request


def _find_ban(state: KeeperState, now: datetime) -> str | None:
    """Return why a rehearsal that an operator ended must stay the last request, or None.

    A request to close everything also silences what the strategy wanted before it. That
    counts until the strategy may not open any more on that day.
    """
    request = _last_request(state, "dry_run")
    if request is None or request.side is not None or request.ends_round is not None:
        return None
    try:
        scope = _settings_scope("dry_run", request.instrument)
        target = read_target(state.instructions.targets, scope)
    except ValueError:
        return None
    if target is None:
        return None
    plan = target.plan
    day = request.asked_at.astimezone(plan.zone).date()
    if now >= plan.moment(day, plan.open_until):
        return None
    return f"the {_name(request)} still holds the strategy back"


def _unknown(error: Exception) -> KeeperRequestUnknownError:
    """Say that a write has no answer."""
    return KeeperRequestUnknownError(
        f"Nobody knows whether the request is stored ({type(error).__name__}). "
        "Look at status before you ask again"
    )


def _name(request: KeeperRequest) -> str:
    """Name a request for an operator."""
    what = "request to close" if request.side is None else "test of"
    return f"{what} {request.instrument} ({request.mode})"


@dataclass(frozen=True, slots=True)
class KeeperDesk:
    """Passes the requests of an operator on and waits for what the loop makes of them.

    Attributes:
        tables: Settings and records.
        clock: Returns the current time.
        sleep: Waits for a number of seconds.
        say: Shows one line to the operator.
    """

    tables: KeeperTables
    clock: Callable[[], datetime]
    sleep: Callable[[float], Awaitable[None]]
    say: Callable[[str], None] = field(repr=False)

    async def read(self) -> KeeperState:
        """Read the settings and the records of both modes.

        Returns:
            What they say right now.
        """
        instructions = await self.tables.read_instructions()
        rounds = {
            scope: read_rounds(records)
            for mode in KEEPER_MODES
            for scope, records in (await self.tables.load(mode)).items()
        }
        return KeeperState(instructions, rounds)

    async def loss_status(self, state: KeeperState) -> list[JsonValue]:
        """Show the trip timestamps and unknown round IDs needed for an audited reset.

        Args:
            state: Current keeper ledger and settings.

        Returns:
            Public loss scope information for each discovered wallet and mode.
        """
        wallets = set(await self.tables.active_keeper_wallets(self.clock()))
        wallets.update(scope.wallet_public_id for scope in state.rounds)
        scopes: list[JsonValue] = [
            await self._loss_status_for(state, wallet, mode)
            for wallet in sorted(wallets)
            for mode in KEEPER_MODES
        ]
        return scopes

    async def _loss_status_for(
        self, state: KeeperState, wallet: str, mode: KeeperMode
    ) -> JsonObject:
        """Project one wallet and mode without exposing the account binding."""
        loss = await self.tables.read_loss_state(wallet, mode)
        return {
            "wallet_public_id": wallet,
            "mode": mode,
            "active_trip_at": None if loss.trip is None else loss.trip.tripped_at.isoformat(),
            "account_mismatch": loss.account_mismatch,
            "foreign_position_since": (
                None
                if loss.foreign_position_since is None
                else loss.foreign_position_since.isoformat()
            ),
            "unknown_rounds": [
                item.first.client_order_id
                for scope, rounds in state.rounds.items()
                if (scope.wallet_public_id, scope.mode) == (wallet, mode)
                for item in rounds
                if item.has_unknown_result
            ],
        }

    async def reset_loss(
        self, wallet_public_id: str, mode: KeeperMode, request: KeeperLossResetRequest
    ) -> str:
        """Audit a reset of one wallet and mode, using the settled ledger baseline.

        Args:
            wallet_public_id: Canonical public ID of the keeper wallet.
            mode: Exact mode being reset.
            request: Exact trip, optional finished rounds, actor and audit reason.

        Returns:
            Confirmation of the reset scope and its baseline.

        Raises:
            KeeperRequestError: If the reset is refused by the keeper database.
        """
        try:
            reset = await self.tables.reset_loss(
                wallet_public_id,
                mode,
                request,
                now=self.clock(),
            )
        except KeeperLossResetError as error:
            raise KeeperRequestError(f"Reset refused: {error}") from error
        return (
            f"Loss guard reset for wallet {reset.wallet_public_id} ({reset.mode}) "
            f"at {reset.reset_at.isoformat()}. Mode is disabled. "
            f"The baseline of {reset.baseline_usd} USD excludes funding."
        )

    async def _ask(self, request: KeeperRequest) -> KeeperRequest:
        """Store a request with the time of this moment, and return it.

        The loop closes what was opened before that time, so the time must not be older than
        the last look at the records.
        """
        stamped = request.model_copy(update={"asked_at": self.clock()})
        try:
            await self.tables.save_request(stamped)
        except Exception as error:
            raise _unknown(error) from error
        return stamped

    async def _look(self, request: KeeperRequest) -> tuple[KeeperRound, ...] | None:
        """Read the rounds of a contract, or return None if the database doesn't answer.

        The request is stored already, so one failed look must not end the command.
        """
        try:
            return (await self.read()).of(request.mode, request.instrument)
        except Exception as error:
            self.say(f"The records can't be read ({type(error).__name__}). Trying again.")
            return None

    async def start_test(self, request: KeeperRequest) -> str:
        """Ask for a test by hand and wait until it has begun or can't begin any more.

        Args:
            request: The test, with a side and a size.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The loop can't start the test, or it didn't.
        """
        state = await self.read()
        obstacle = await self._find_obstacle(state, request)
        if obstacle is not None:
            raise KeeperRequestError(f"Nothing was asked for: {obstacle}")
        request = await self._ask(request)
        self.say("The test is asked for. It begins within five minutes or not at all.")
        news = "the loop has not begun it. See status and the health of the futures executor"
        while self.clock() - request.asked_at < ANSWER_PATIENCE:
            await self.sleep(POLL_SECONDS)
            rounds = await self._look(request) or ()
            begun = [item for item in rounds if item.openings[0].sent_at >= request.asked_at]
            for item in begun:
                if item.first.round_number != request.round_number:
                    raise KeeperRequestError(
                        "The test is dropped: the strategy opened a position first"
                    )
                if item.held:
                    return (
                        f"The test holds {item.held} {request.instrument} ({item.side}). "
                        f"It ends by itself at {item.ends_at.isoformat()}."
                    )
                last = item.openings[-1]
                news = f"its opening order got the answer {last.outcome or 'none so far'}"
        raise KeeperRequestError(f"The test holds nothing: {news}")

    async def close(self, request: KeeperRequest) -> str:
        """Ask for no position in a contract and wait until the loop has none.

        Args:
            request: The request, without a side and a size.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The position isn't closed in time.
        """
        waiting = _waiting_request(await self.read(), request.mode, self.clock())
        if waiting is not None:
            self.say(f"This replaces the {_name(waiting)}, which the loop has not finished.")
        request = await self._ask(request)
        started_at, had_position = request.asked_at, False
        while self.clock() - started_at < ANSWER_PATIENCE:
            rounds = await self._look(request)
            is_open = rounds is not None and any(not item.is_over for item in rounds)
            if rounds is not None and not is_open:
                return "The position is closed." if had_position else "Nothing was open."
            if is_open and not had_position:
                self.say("Waiting until the loop has closed the position, about two minutes.")
                had_position = True
            if rounds and len(_opened_before(rounds, request.asked_at)) < _count_open(rounds):
                request = await self._ask(request)
            await self.sleep(POLL_SECONDS)
        raise KeeperRequestError(
            "Nobody knows whether the position is closed. Look at Kraken, at status and at the "
            "health of the futures executor"
        )

    async def hand_in_test(self, request: KeeperRequest) -> KeeperRequest:
        """Ask for a rehearsal without waiting for it, and only if it disturbs nobody.

        The mode is always ``dry_run``, whatever the request says.

        Args:
            request: The test, with a side and a size.

        Returns:
            The request as it is stored.

        Raises:
            KeeperRequestError: Nothing was asked for, or nobody knows
                (:class:`KeeperRequestUnknownError`).
        """
        request = request.model_copy(update={"asked_at": self.clock(), "mode": "dry_run"})
        state = await self.read()
        obstacle = await self._find_obstacle(state, request) or _find_strategy_time(state, request)
        return await self._hand_in(request, state, obstacle)

    async def hand_in_end(self, request: KeeperRequest) -> KeeperRequest:
        """Ask for the end of a played test without waiting for it.

        The request names the one round that it ends. So the strategy is heard as before, and
        nothing else is closed. The mode is always ``dry_run``, whatever the request says.

        Args:
            request: The request, without a side and a size.

        Returns:
            The request as it is stored.

        Raises:
            KeeperRequestError: Nothing was asked for, or nobody knows
                (:class:`KeeperRequestUnknownError`).
        """
        state = await self.read()
        rounds = [item for item in state.of("dry_run", request.instrument) if not item.is_over]
        number = max((item.first.round_number for item in rounds), default=None)
        obstacle = "nothing is open" if number is None else None
        if number == 0:
            obstacle = "the position belongs to the strategy"
        change = {"asked_at": self.clock(), "mode": "dry_run", "ends_round": number}
        return await self._hand_in(request.model_copy(update=change), state, obstacle)

    async def _hand_in(
        self, request: KeeperRequest, state: KeeperState, obstacle: str | None
    ) -> KeeperRequest:
        """Store a request unless something speaks against it or somebody was faster."""
        waiting = _waiting_request(state, "dry_run", self.clock())
        if waiting is not None:
            obstacle = f"the loop still has the {_name(waiting)}"
        obstacle = obstacle or _find_ban(state, self.clock())
        if obstacle is not None:
            raise KeeperRequestError(f"Nothing was asked for: {obstacle}")
        try:
            is_stored = await self.tables.replace_rehearsal(request, state.instructions.rehearsal)
        except Exception as error:
            raise _unknown(error) from error
        if not is_stored:
            raise KeeperRequestError("Nothing was asked for: another request arrived first")
        return request

    async def _find_obstacle(self, state: KeeperState, request: KeeperRequest) -> str | None:
        """Check the active wallets before handing in a mode-global test."""
        instructions, mode = state.instructions, request.mode
        try:
            target = read_target(instructions.targets, _settings_scope(mode, request.instrument))
        except ValueError as error:
            return f"the target is wrong: {error}. Remove the entry or set it to null"
        waiting = _waiting_request(state, mode, self.clock())
        if waiting is not None:
            return f"the loop still has the {_name(waiting)}"
        if obstacle := instructions.obstacle_for(mode):
            return obstacle
        if target is None:
            return "the contract has no target"
        wallets = await self.tables.active_keeper_wallets(self.clock())
        first_obstacle = None
        for wallet in wallets:
            wallet_obstacle = await self._wallet_obstacle(state, request, wallet)
            if wallet_obstacle is None:
                return None
            first_obstacle = first_obstacle or wallet_obstacle
        return first_obstacle

    async def _wallet_obstacle(
        self, state: KeeperState, request: KeeperRequest, wallet: str
    ) -> str | None:
        """Apply the existing test precheck to just one eligible keeper wallet."""
        mode = request.mode
        scope = KeeperScope(wallet, mode, request.instrument)
        if any(not item.is_over for item in state.rounds.get(scope, ())):
            return "the loop already has a position in this contract"
        try:
            loss = await self.tables.read_loss_state(wallet, mode)
            rate = await self.tables.read_loss_usd_rate(self.clock())
            limits = _configured_keeper_limits(state.instructions, mode)
        except Exception:
            return "the wallet's loss guard could not be read"
        if loss.foreign_position_since is not None:
            return FOREIGN_POSITION_REASON
        result = state.result_usd(wallet, mode) - loss.baseline_usd
        if loss.trip is not None or result <= -keeper_loss_limit(limits, rate):
            return "the loss limit is reached"
        if loss.unknown_since is not None:
            return "the wallet's loss result is unknown"
        return None


def _configured_keeper_limits(instructions: KeeperInstructions, mode: KeeperMode) -> list[Decimal]:
    """Collect every valid configured contract's loss limit for test admission."""
    return [
        target.plan.loss_limit_usd
        for instrument in KEEPER_CONTRACTS
        if (target := read_target(instructions.targets, _settings_scope(mode, instrument)))
        is not None
    ]


def _find_strategy_time(state: KeeperState, request: KeeperRequest) -> str | None:
    """Return why a test could keep the strategy from opening, or None.

    The strategy isn't heard while a test is open. So the time covers a late begin, the test
    itself and its closing. After that an open round raises an alarm. It is counted in UTC,
    because on the day of a clock change the local times are an hour nearer or further.
    """
    scope = _settings_scope(request.mode, request.instrument)
    target = read_target(state.instructions.targets, scope)
    assert target is not None
    plan, now = target.plan, request.asked_at
    today = now.astimezone(plan.zone).date()
    for day in (today, today + timedelta(days=1)):
        starts_at = plan.moment(day, plan.open_from).astimezone(UTC)
        ends_at = plan.moment(day, plan.open_until)
        if starts_at - _LONGEST_TEST < now < ends_at:
            return "the strategy may open a position before the test is over"
    return None
