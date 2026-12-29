"""What an operator can ask the futures target keeper for, and what became of it.

The loop runs in another process. Live manual requests go through the durable
``futures_keeper_requests`` table with verified account binding and scoped close
handles; ``dry_run`` rehearsals continue to use ``futures_keeper_rehearsal``.
Nothing here talks to Kraken.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from uuid import UUID
from uuid import uuid7

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveFlatOutcome
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.settings import LONGEST_MANUAL_TEST
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import is_ending
from snapper.application.futures_keeper.settings import is_strategy_window_active
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestStoreError
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_keeper_requests import canonical_uuid
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrderState
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import parse_close_deadline
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import total_result
from snapper.core.json_types import JsonObject

KEEPER_MODES: Final[tuple[KeeperMode, ...]] = ("live", "dry_run")
POLL_SECONDS: Final[float] = 5.0
"""Pause between two looks at the records."""
ANSWER_PATIENCE: Final[timedelta] = TEST_PATIENCE + timedelta(seconds=30)
"""How long an operator waits. The loop drops a test that hasn't started by then."""

_ANY_WALLET: Final[str] = str(UUID(int=0))
"""The settings name no wallet, so reading them needs none."""

_LONGEST_TEST: Final[timedelta] = LONGEST_MANUAL_TEST
"""Time from the request for a test until nothing of it can be left."""


class KeeperRequestError(Exception):
    """The request makes no sense now, or the loop didn't do what was asked.

    The text names no amount and no secret, so it can be shown.
    """


class KeeperRequestUnknownError(KeeperRequestError):
    """The database gave no answer, so nobody knows whether the request is stored."""


@dataclass(frozen=True, slots=True)
class KeeperState:
    """Settings, records, and latest durable live manual request at one moment.

    Attributes:
        instructions: What the settings and the platform say.
        rounds: Everything that the loop has done, per wallet, mode and contract.
        latest_live_request: Newest durable live manual request, or None.
    """

    instructions: KeeperInstructions
    rounds: dict[KeeperScope, tuple[KeeperRound, ...]]
    latest_live_request: LiveManualRequest | None = None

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

    def result_usd(self, mode: KeeperMode) -> Decimal:
        """Return the result of a mode over all contracts, which the loss limit looks at.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            USD after fees.
        """
        own = (rounds for scope, rounds in self.rounds.items() if scope.mode == mode)
        return sum(map(total_result, own), Decimal(0))


def _settings_scope(mode: KeeperMode, instrument: str) -> KeeperScope:
    """Return a scope that is only good for reading the settings."""
    return KeeperScope(_ANY_WALLET, mode, instrument)


def _describe_target(instructions: KeeperInstructions, instrument: str) -> JsonObject | None:
    """Return the target of a contract, what is wrong with it, or None without one."""
    try:
        target = read_target(instructions.targets, _settings_scope("live", instrument))
    except ValueError as error:
        return {"error": str(error)}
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
    """Return everything that the settings, durable requests, and records say.

    Args:
        state: Settings, records, and latest durable live request.
        now: Current time.

    Returns:
        The switch, the obstacle, the targets, the newest durable live request,
        the last rehearsal as stored, and one entry per traded contract.
    """
    instructions = state.instructions
    return {
        "switch": instructions.switch,
        "live_obstacle": instructions.obstacle_for("live"),
        "targets": _describe_targets(instructions),
        "last_request": (
            None
            if state.latest_live_request is None
            else state.latest_live_request.to_status_dict()
        ),
        "last_rehearsal": instructions.request_for("dry_run"),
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
    """Return the stored rehearsal request for ``dry_run``, or None."""
    raw = state.instructions.request_for(mode)
    try:
        found = [read_request(raw, _settings_scope(mode, name)) for name in KEEPER_CONTRACTS]
    except ValueError:
        return None
    return next((request for request in found if request is not None), None)


def _waiting_request(state: KeeperState, mode: KeeperMode, now: datetime) -> KeeperRequest | None:
    """Return the stored rehearsal request if the loop hasn't done it yet, or None."""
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


def _is_it(named: str | None, stored: str | None) -> bool:
    """Report whether an operator named the stored ID, or named none."""
    return named is None or canonical_uuid(named, "the ID") == stored


def _name(request: KeeperRequest) -> str:
    """Name a request for an operator."""
    what = "request to close" if request.side is None else "test of"
    return f"{what} {request.instrument} ({request.mode})"


@dataclass(frozen=True, slots=True)
class KeeperDesk:
    """Passes the requests of an operator on and waits for what the loop makes of them.

    Attributes:
        tables: Settings, records, and durable live manual request store.
        clock: Returns the current time.
        sleep: Waits for a number of seconds.
        say: Shows one line to the operator.
    """

    tables: KeeperTables
    clock: Callable[[], datetime]
    sleep: Callable[[float], Awaitable[None]]
    say: Callable[[str], None] = field(repr=False)

    async def read(self) -> KeeperState:
        """Read the settings, records of both modes, and latest durable live request.

        Returns:
            What they say right now.
        """
        instructions = await self.tables.read_instructions()
        rounds = {
            scope: read_rounds(records)
            for mode in KEEPER_MODES
            for scope, records in (await self.tables.load(mode)).items()
        }
        latest_live = await self.tables.latest_live_request()
        return KeeperState(instructions, rounds, latest_live)

    async def _ask(self, request: KeeperRequest) -> KeeperRequest:
        """Store a rehearsal request with the time of this moment, and return it."""
        stamped = request.model_copy(update={"asked_at": self.clock()})
        try:
            await self.tables.save_request(stamped)
        except Exception as error:
            raise _unknown(error) from error
        return stamped

    async def _look(self, request: KeeperRequest) -> tuple[KeeperRound, ...] | None:
        """Read the rounds of a contract, or return None if the database doesn't answer."""
        try:
            return (await self.read()).of(request.mode, request.instrument)
        except Exception as error:
            self.say(f"The records can't be read ({type(error).__name__}). Trying again.")
            return None

    async def _look_rounds(
        self, mode: KeeperMode, instrument: str
    ) -> tuple[KeeperRound, ...] | None:
        """Read rounds directly from ``futures_keeper_records`` without touching requests."""
        try:
            loaded = await self.tables.load(mode)
        except Exception as error:
            self.say(f"The records can't be read ({type(error).__name__}). Trying again.")
            return None
        return tuple(
            item
            for scope, records in loaded.items()
            if scope.instrument == instrument
            for item in read_rounds(records)
        )

    async def _look_live_request(self, public_id: str) -> LiveManualRequest | None:
        """Read one durable live request, reporting transient DB errors without aborting."""
        try:
            return await self.tables.get_live_request(public_id)
        except Exception as error:
            self.say(f"The request can't be read ({type(error).__name__}). Trying again.")
            return None

    async def start_test(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None = None,
        reference_price: Decimal | None = None,
        idempotency_key: str | None = None,
    ) -> str:
        """Ask for a test by hand and wait until it has begun or can't begin any more.

        Args:
            request: The test, with a side and a size.
            wallet_public_id: Optional target wallet UUID for live mode.
            reference_price: Positive USD reference price required for live mode.
            idempotency_key: Optional caller idempotency key for live mode.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The loop can't start the test, or it didn't.
        """
        if request.mode == "live":
            return await self._start_live_test(
                request,
                wallet_public_id=wallet_public_id,
                reference_price=reference_price,
                idempotency_key=idempotency_key,
            )
        state = await self.read()
        obstacle = self._find_obstacle(state, request)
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

    async def _find_first(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None,
        request_id: str | None,
        idempotency_key: str | None,
    ) -> LiveManualRequest | None:
        """Find what the operator has asked for with the same key before, or return None.

        This comes before every other check. Otherwise a repeated command would meet its own
        first request as an obstacle, and nobody would learn what became of that one.
        """
        if idempotency_key is None:
            return None
        first = await self.tables.find_live_request_by_idempotency_key(
            request.asked_by, idempotency_key
        )
        if first is None:
            return None
        asked = (request.instrument, request.side, request.size)
        try:
            is_same = (
                (first.instrument, first.side, first.size) == asked
                and _is_it(wallet_public_id, first.wallet_public_id)
                and _is_it(request_id, first.parent_open_public_id)
            )
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        if not is_same:
            raise KeeperRequestError(
                "Nothing was asked for: this idempotency key belongs to a different request"
            )
        self.say(f"This key has the request {first.public_id} already. Nothing new is asked for.")
        return first

    async def _start_live_test(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None,
        reference_price: Decimal | None,
        idempotency_key: str | None,
    ) -> str:
        """Enqueue a durable live manual open request and wait for the keeper outcome."""
        stamped = request.model_copy(update={"asked_at": self.clock()})
        first = await self._find_first(
            stamped,
            wallet_public_id=wallet_public_id,
            request_id=None,
            idempotency_key=idempotency_key,
        )
        if first is not None:
            return await self._wait_live_open(first.public_id, stamped)
        state = await self.read()
        obstacle = self._find_obstacle(state, stamped) or _find_strategy_time(state, stamped)
        if obstacle is not None:
            raise KeeperRequestError(f"Nothing was asked for: {obstacle}")
        if reference_price is None:
            raise KeeperRequestError(
                "Nothing was asked for: pass --reference-price for a live test"
            )
        assert stamped.side is not None and stamped.size is not None
        try:
            binding = await self.tables.resolve_live_binding(wallet_public_id=wallet_public_id)
            open_req = NewKeeperOpenRequest(
                binding=binding,
                requested_by_user_public_id=stamped.asked_by,
                mode="live",
                instrument=stamped.instrument,
                side=stamped.side,
                size=stamped.size,
                reference_price=reference_price,
                reference_price_at=self.clock(),
                idempotency_key=idempotency_key or str(uuid7()),
            )
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        try:
            stored = await self.tables.enqueue_live_open(open_req, now=self.clock())
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        except Exception as error:
            raise _unknown(error) from error
        self.say(
            f"The test is asked for (request {stored.public_id}). "
            "It begins within five minutes or not at all."
        )
        return await self._wait_live_open(stored.public_id, stamped)

    async def _wait_live_open(self, request_id: str, stamped: KeeperRequest) -> str:
        """Poll a durable live manual open request until filled or terminally resolved."""
        started_at = self.clock()
        while self.clock() - started_at < ANSWER_PATIENCE:
            await self.sleep(POLL_SECONDS)
            current = await self._look_live_request(request_id)
            if current is None:
                continue
            outcome = await self._interpret_live_open_status(current, stamped)
            if outcome is not None:
                return outcome
        raise KeeperRequestError(
            "The test holds nothing: the loop has not begun it. "
            "See status and the health of the futures executor"
        )

    async def _interpret_live_open_status(
        self, current: LiveManualRequest, stamped: KeeperRequest
    ) -> str | None:
        """Translate a durable open status into a return message, refusal error, or wait."""
        if current.status == "open":
            rounds = await self._look(stamped) or ()
            bound = next(
                (
                    item
                    for item in rounds
                    if item.first.round_number == current.round_number and item.held
                ),
                None,
            )
            if bound is not None:
                return (
                    f"The test holds {bound.held} {stamped.instrument} ({bound.side}). "
                    f"It ends by itself at {bound.ends_at.isoformat()}."
                )
            return f"The test is open (request {current.public_id})."
        if current.status == "refused" and current.refusal_code == OPENING_UNKNOWN_REASON:
            raise KeeperRequestError(
                "Nobody knows whether Kraken executed the opening order. "
                "The account holds nothing of it any more"
            )
        if current.status == "refused":
            raise KeeperRequestError(f"The test is refused: {current.refusal_code}")
        if current.status == "expired":
            raise KeeperRequestError("The test expired before it opened")
        if current.status == "venue_unknown":
            raise KeeperRequestError(
                "The test outcome is unknown at Kraken; check status before retrying"
            )
        if current.status == "closed":
            return "The test is already closed."
        return None

    async def close(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
        request_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> str:
        """Ask for no position in a contract and wait until the loop has none.

        Args:
            request: The request, without a side and a size.
            wallet_public_id: Optional target wallet UUID for live mode.
            environment: Optional explicit venue environment for live mode.
            request_id: Optional originating manual open UUID for live mode.
            idempotency_key: Optional caller idempotency key for live mode.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The position isn't closed in time.
        """
        if request.mode == "live":
            return await self._close_live_round(
                request,
                wallet_public_id=wallet_public_id,
                environment=environment,
                request_id=request_id,
                idempotency_key=idempotency_key,
            )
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

    async def _resolve_live_exit_account(
        self,
        *,
        wallet_public_id: str | None,
        environment: KeeperRequestEnvironment | None,
        request_id: str | None,
    ) -> tuple[KeeperAccountBinding | None, KeeperAccountBinding | KeeperVerifiedAccount]:
        """Resolve active-credential proof first, then direct venue verification, then stored fallback.

        Never routes ``flat`` to a retained proof from another environment when the wallet
        switched credentials before storing a proof for the active environment.
        """
        try:
            exact = await self.tables.resolve_live_binding(
                wallet_public_id=wallet_public_id, environment=environment
            )
            return exact, exact
        except Exception as exact_error:
            if request_id is None:
                running = await self.tables.resolve_live_running_account(
                    wallet_public_id=wallet_public_id, environment=environment
                )
                if running is not None:
                    same_env = await self._stored_binding_for_running_account(running)
                    return same_env, running
            resolved_env = environment
            if request_id is not None and resolved_env is None:
                named = await self.tables.get_live_request(request_id)
                if named is not None:
                    resolved_env = named.environment
            try:
                stored = await self.tables.resolve_live_exit_binding(
                    wallet_public_id=wallet_public_id, environment=resolved_env
                )
                return stored, stored
            except KeeperRequestStoreError as error:
                raise KeeperRequestError(f"Nothing was asked for: {error}") from error
            except Exception as error:
                if isinstance(exact_error, KeeperRequestStoreError):
                    raise KeeperRequestError(f"Nothing was asked for: {exact_error}") from error
                raise _unknown(error) from error

    async def _stored_binding_for_running_account(
        self, running: KeeperVerifiedAccount
    ) -> KeeperAccountBinding | None:
        """Return a stored proof strictly matching ``running``'s account and environment, if any."""
        try:
            candidate = await self.tables.resolve_live_exit_binding(
                wallet_public_id=running.wallet_public_id, environment=running.environment
            )
        except Exception:
            return None
        if candidate.native_account_id != running.native_account_id:
            return None
        return candidate

    async def _find_live_close_first(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None,
        request_id: str | None,
        idempotency_key: str | None,
    ) -> LiveManualRequest | None:
        """Look up a prior keyed request-table close without blocking strategy fallback on outage."""
        if idempotency_key is None:
            return None
        try:
            return await self._find_first(
                request,
                wallet_public_id=wallet_public_id,
                request_id=request_id,
                idempotency_key=idempotency_key,
            )
        except KeeperRequestError:
            raise
        except Exception:
            if request_id is not None:
                raise
            return None

    async def _replay_live_flat(
        self,
        request: KeeperRequest,
        replay: LiveExitIntent,
        *,
        wallet_public_id: str | None,
        environment: KeeperRequestEnvironment | None,
        request_id: str | None,
    ) -> str:
        """Validate and replay a previously persisted keyed strategy or cutoff-only live flat."""
        try:
            same_wallet = _is_it(wallet_public_id, replay.wallet_public_id)
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        same_env = environment is None or environment == replay.environment
        if (
            replay.instrument != request.instrument
            or not same_wallet
            or not same_env
            or request_id is not None
        ):
            raise KeeperRequestError(
                "Nothing was asked for: this idempotency key belongs to a different request"
            )
        self.say("This key already recorded a live flat request. Replaying its original target.")
        if replay.trading_day is None or replay.first_sent_client_order_id is None:
            account = KeeperVerifiedAccount(
                replay.wallet_public_id, replay.native_account_id, replay.environment
            )
            await self._refuse_unsent_manual_opens(request, account, replay.asked_at)
            return "Nothing was open."
        loaded = await self.tables.load("live")
        target = next(
            (
                item
                for scope, records in loaded.items()
                if scope.wallet_public_id == replay.wallet_public_id
                and scope.instrument == replay.instrument
                for item in read_rounds(records)
                if item.first.client_order_id == replay.first_sent_client_order_id
            ),
            None,
        )
        if target is None or target.is_over:
            return "The position is closed."
        try:
            await self.tables.save_live_exit(replay)
        except Exception as error:
            raise _unknown(error) from error
        return await self._wait_live_round_exit(request, target)

    async def _resolve_named_open(self, request: KeeperRequest, request_id: str) -> str:
        """Validate an explicit ``--request-id`` names a manual open for ``request.instrument``."""
        named = await self.tables.get_live_request(request_id)
        if named is None or named.action != "open":
            raise KeeperRequestError("Nothing was asked for: no test has this request ID")
        if named.instrument != request.instrument:
            raise KeeperRequestError(
                f"Nothing was asked for: this request ID is a test of {named.instrument}"
            )
        return named.public_id

    async def _refuse_unsent_manual_opens(
        self,
        request: KeeperRequest,
        account: KeeperAccountBinding | KeeperVerifiedAccount,
        cutoff_at: datetime,
    ) -> None:
        """Refuse any older unsent queued or unbound-claimed manual opens on ``account``."""
        try:
            active = await self.tables.list_active_live_requests(
                account.wallet_public_id, account.environment
            )
        except Exception:
            return
        for item in active:
            if (
                item.action != "open"
                or item.instrument != request.instrument
                or not item.is_on(account)
                or item.first_sent_client_order_id is not None
                or item.created_at > cutoff_at
            ):
                continue
            try:
                await self.tables.mark_live_refused(
                    item.public_id, OPERATOR_FLAT_REASON, now=cutoff_at
                )
            except (KeeperRequestConflictError, Exception):
                continue

    async def _finish_live_flat_outcome(
        self,
        request: KeeperRequest,
        outcome: LiveFlatOutcome,
        *,
        wallet_public_id: str | None,
        environment: KeeperRequestEnvironment | None,
        request_id: str | None,
    ) -> str:
        """Interpret one atomically committed live ``flat`` outcome."""
        if outcome.kind == "replay":
            assert outcome.intent is not None
            return await self._replay_live_flat(
                request,
                outcome.intent,
                wallet_public_id=wallet_public_id,
                environment=environment,
                request_id=request_id,
            )
        if outcome.kind == "cutoff":
            return "Nothing was open."
        if outcome.kind == "round_exit":
            assert outcome.target_round is not None
            return await self._wait_live_round_exit(request, outcome.target_round)
        assert outcome.close_request is not None
        return await self._wait_live_close(outcome.close_request.public_id)

    async def _close_live_round(
        self,
        request: KeeperRequest,
        *,
        wallet_public_id: str | None,
        environment: KeeperRequestEnvironment | None,
        request_id: str | None,
        idempotency_key: str | None,
    ) -> str:
        """Close one live manual handle or wallet- and round-scoped open live round."""
        first = await self._find_live_close_first(
            request,
            wallet_public_id=wallet_public_id,
            request_id=request_id,
            idempotency_key=idempotency_key,
        )
        if first is not None:
            await self._repair_live_exit_fallback(first)
            return await self._wait_live_close(first.public_id)
        if idempotency_key is not None:
            stored_replay = await self.tables.find_live_flat_replay(
                request.asked_by, idempotency_key
            )
            if stored_replay is not None:
                return await self._replay_live_flat(
                    request,
                    stored_replay,
                    wallet_public_id=wallet_public_id,
                    environment=environment,
                    request_id=request_id,
                )
        binding, account = await self._resolve_live_exit_account(
            wallet_public_id=wallet_public_id,
            environment=environment,
            request_id=request_id,
        )
        if request_id is None:
            try:
                outcome = await self.tables.commit_live_flat(
                    request,
                    account,
                    binding,
                    now=self.clock(),
                    idempotency_key=idempotency_key,
                )
            except KeeperRequestStoreError as error:
                raise KeeperRequestError(f"Nothing was asked for: {error}") from error
            except Exception as error:
                raise _unknown(error) from error
            return await self._finish_live_flat_outcome(
                request,
                outcome,
                wallet_public_id=wallet_public_id,
                environment=environment,
                request_id=request_id,
            )
        try:
            target = await self._resolve_named_open(request, request_id)
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        assert binding is not None
        try:
            close_req = NewKeeperCloseRequest(
                binding=binding,
                requested_by_user_public_id=request.asked_by,
                mode="live",
                parent_open_public_id=target,
                idempotency_key=idempotency_key or str(uuid7()),
                allow_operator_override=True,
            )
            stored = await self.tables.enqueue_live_close(close_req, now=self.clock())
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        except Exception as error:
            raise _unknown(error) from error
        return await self._wait_live_close(stored.public_id)

    @staticmethod
    def _find_live_closing_state(
        loaded: dict[KeeperScope, list[KeeperRecord]],
        client_order_id: str,
        wallet_public_id: str | None,
    ) -> tuple[KeeperScope, KeeperOrderState] | None:
        """Locate one live closing order state by client order ID across loaded rounds."""
        for scope, records in loaded.items():
            if wallet_public_id is not None and not _is_it(
                wallet_public_id, scope.wallet_public_id
            ):
                continue
            for item in read_rounds(records):
                for state in item.closings:
                    if state.order.client_order_id == client_order_id:
                        return scope, state
        return None

    async def settle_legacy_close(
        self,
        client_order_id: str,
        operator: str,
        evidence_note: str,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> str:
        """Authoritatively settle one legacy master-era closing order proven absent at Kraken.

        Only permits unbounded legacy closing ``SENT`` records (``parse_close_deadline`` is
        None) with no existing terminal outcome or fill, and requires live Kraken verification
        confirming absence across ``orders/status``, ``openorders``, and ``fills``.

        Args:
            client_order_id: Client order UUID of the legacy closing ``SENT`` record.
            operator: Admin or owner recording the cutover recovery.
            evidence_note: Short non-empty audit note describing the operator check.
            wallet_public_id: Optional target wallet UUID filter.
            environment: Optional explicit venue environment filter.

        Returns:
            Confirmation message naming the settled order.

        Raises:
            KeeperRequestError: When the order is missing, bounded, already answered, or
                Kraken does not authoritatively confirm absence.
        """
        note = evidence_note.strip()
        if not note:
            raise KeeperRequestError("Nothing was settled: provide a non-empty evidence note")
        loaded = await self.tables.load("live")
        found = self._find_live_closing_state(loaded, client_order_id, wallet_public_id)
        if found is None:
            raise KeeperRequestError("Nothing was settled: no live closing order has this ID")
        matched_scope, matched_state = found
        if matched_state.outcome is not None or matched_state.executed > 0:
            raise KeeperRequestError(
                "Nothing was settled: this closing order already has execution or terminal evidence"
            )
        if parse_close_deadline(matched_state.reason) is not None:
            raise KeeperRequestError(
                "Nothing was settled: bounded closing orders reconcile automatically after deadline"
            )
        is_absent, verified_at = await self.tables.verify_legacy_close_absent(
            client_order_id,
            matched_scope.instrument,
            wallet_public_id=matched_scope.wallet_public_id,
            environment=environment,
        )
        if not is_absent or verified_at is None:
            raise KeeperRequestError(
                "Nothing was settled: Kraken did not authoritatively confirm the order is absent"
            )
        record = KeeperRecord(
            matched_state.order,
            EXPIRED,
            matched_state.side,
            Decimal(0),
            verified_at,
            reason=f"legacy close verified absent by {operator}: {note[:120]}",
        )
        await self.tables.save([record])
        return f"Settled legacy closing order {client_order_id} as expired."

    async def _repair_live_exit_fallback(self, first: LiveManualRequest) -> None:
        """Re-stage an active child close's fallback exit intent under locked merge."""
        if (
            first.action == "close"
            and first.status in ACTIVE_CLOSE_STATUSES
            and first.trading_day is not None
            and first.round_number is not None
            and first.first_sent_client_order_id is not None
        ):
            await self.tables.save_live_exit(
                LiveExitIntent(
                    wallet_public_id=first.wallet_public_id,
                    native_account_id=first.native_account_id,
                    environment=first.environment,
                    instrument=first.instrument,
                    trading_day=first.trading_day,
                    round_number=first.round_number,
                    first_sent_client_order_id=first.first_sent_client_order_id,
                    asked_at=first.created_at,
                    asked_by=first.requested_by_user_public_id,
                )
            )

    async def _wait_live_round_exit(self, request: KeeperRequest, target: KeeperRound) -> str:
        """Poll records until one scoped strategy or pre-cutover manual round finishes."""
        self.say("Waiting until the loop has closed the position, about two minutes.")
        started_at = self.clock()
        target_cid = target.first.client_order_id
        while self.clock() - started_at < ANSWER_PATIENCE:
            await self.sleep(POLL_SECONDS)
            rounds = await self._look_rounds("live", request.instrument)
            if rounds is None:
                continue
            still_open = any(
                not item.is_over and item.first.client_order_id == target_cid for item in rounds
            )
            if not still_open:
                return "The position is closed."
        raise KeeperRequestError(
            "Nobody knows whether the position is closed. Look at Kraken, at status and at the "
            "health of the futures executor"
        )

    async def _wait_live_close(self, request_id: str) -> str:
        """Poll a durable live close request until the loop has closed the position."""
        self.say("Waiting until the loop has closed the position, about two minutes.")
        started_at = self.clock()
        while self.clock() - started_at < ANSWER_PATIENCE:
            await self.sleep(POLL_SECONDS)
            current = await self._look_live_request(request_id)
            if current is None:
                continue
            if current.status == "closed":
                return "The position is closed."
            if current.status == "refused":
                raise KeeperRequestError(f"The close request was refused: {current.refusal_code}")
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
        obstacle = self._find_obstacle(state, request) or _find_strategy_time(state, request)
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

    def _find_obstacle(self, state: KeeperState, request: KeeperRequest) -> str | None:
        """Return why the loop would not begin a test now, as far as the database knows."""
        instructions, mode = state.instructions, request.mode
        try:
            target = read_target(instructions.targets, _settings_scope(mode, request.instrument))
        except ValueError as error:
            return f"the target is wrong: {error}"
        waiting = _waiting_request(state, mode, self.clock())
        if waiting is not None:
            return f"the loop still has the {_name(waiting)}"
        if any(not item.is_over for item in state.of(mode, request.instrument)):
            return "the loop already has a position in this contract"
        return instructions.obstacle_for(mode) or _obstacle_of(target, state.result_usd(mode))


def _find_strategy_time(state: KeeperState, request: KeeperRequest) -> str | None:
    """Return why a test could keep the strategy from opening, or None.

    The strategy isn't heard while a test is open. So the time covers a late begin, the test
    itself and its closing. After that an open round raises an alarm. It is counted in UTC,
    because on the day of a clock change the local times are an hour nearer or further.
    """
    scope = _settings_scope(request.mode, request.instrument)
    target = read_target(state.instructions.targets, scope)
    assert target is not None
    if is_strategy_window_active(target, request.asked_at):
        return "the strategy may open a position before the test is over"
    return None


def _obstacle_of(target: KeeperTarget | None, result_usd: Decimal) -> str | None:
    """Return why the plan allows no test, or None."""
    if target is None:
        return "the contract has no target"
    if result_usd <= -target.plan.loss_limit_usd:
        return "the loss limit is reached"
    return None
