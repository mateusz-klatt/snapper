"""What an operator can ask the futures target keeper for, and what became of it.

The loop runs in another process. An operator reaches it only through the settings with the
last request for each mode, and the loop answers only with its records. So everything here
writes the request, reads the records and says in words what they mean. Nothing here talks to Kraken.
"""

from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from uuid import UUID
from uuid import uuid7

from snapper.application.futures_keeper.database import KeeperLossResetError
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.application.futures_keeper.settings import is_ending
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_CODE
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_REASON
from snapper.core.futures_keeper_loss import KeeperLossObstacle
from snapper.core.futures_keeper_loss import keeper_loss_limit
from snapper.core.futures_keeper_requests import KeeperRequestStoreError
from snapper.core.futures_keeper_requests import normalize_idempotency_key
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
from snapper.data.futures_keeper_loss_store import KeeperLossState

KEEPER_MODES: Final[tuple[KeeperMode, ...]] = ("live", "dry_run")
POLL_SECONDS: Final[float] = 5.0
"""Pause between two looks at the records."""
ANSWER_PATIENCE: Final[timedelta] = TEST_PATIENCE + timedelta(seconds=30)
"""How long an operator waits. The loop drops a test that hasn't started by then."""

_ANY_WALLET: Final[str] = str(UUID(int=0))
"""The settings name no wallet, so reading them needs none."""

_LONGEST_TEST: Final[timedelta] = TEST_PATIENCE + TEST_DURATION + ALARM_AFTER
"""Time from the request for a test until nothing of it can be left."""

_LOSS_OBSTACLES: Final[dict[KeeperLossObstacle, str]] = {
    "loss_foreign_position": FOREIGN_POSITION_REASON,
    "loss_account_mismatch": "the wallet's loss guard belongs to a different account",
    "loss_limit_reached": "the loss limit is reached",
    "loss_result_unknown": "the wallet's loss result is unknown",
}
"""What an operator reads about each obstacle of the stored loss guard."""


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
        "manual_requests": [row.describe() for row in instructions.manual_requests],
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


def _waiting_request(
    state: KeeperState,
    mode: KeeperMode,
    now: datetime,
    *,
    instrument: str | None = None,
    skip_own_manual: bool = False,
) -> KeeperRequest | None:
    """Return the stored request for a mode if the loop hasn't done it yet, or None."""
    if mode == "live" and not skip_own_manual:
        for row in state.instructions.manual_requests:
            if instrument is not None and row.instrument != instrument:
                continue
            projected = row.to_keeper_request()
            if projected is not None and (
                row.action == "close" or row.expires_at is None or now < row.expires_at
            ):
                return projected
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


def _durable_open_reply(instrument: str, status: str) -> str:
    """Format the fallback reply for an open, closing, or closed durable manual row."""
    if status == "closed":
        return "The test is already closed."
    if status == "closing":
        return "The test is closing."
    return f"The test holds a position in {instrument}."


def _durable_rejection_error(manual: ManualKeeperRequest) -> KeeperRequestError:
    """Build the confirmed non-exposure error for a refused or expired manual row."""
    if manual.status == "expired":
        return KeeperRequestError("The test holds nothing: its request expired")
    if manual.refusal_code == "strategy_conflict":
        return KeeperRequestError("The test is dropped: the strategy opened a position first")
    return KeeperRequestError(
        f"The test holds nothing: refused ({manual.refusal_code or 'refused'})"
    )


def _begun_rounds(rounds: tuple[KeeperRound, ...] | None, asked_at: datetime) -> list[KeeperRound]:
    """Return rounds whose first opening order was sent at or after ``asked_at``."""
    if rounds is None:
        return []
    return [item for item in rounds if item.openings[0].sent_at >= asked_at]


def _inspect_begun_rounds(
    request: KeeperRequest,
    begun: list[KeeperRound],
    news: str,
    has_unanswered: bool,
) -> tuple[str | None, str, bool]:
    """Inspect rounds opened since ``request.asked_at`` for fill, conflict, or outcome."""
    for item in begun:
        if item.first.round_number != request.round_number:
            raise KeeperRequestError("The test is dropped: the strategy opened a position first")
        if item.held:
            reply = (
                f"The test holds {item.held} {request.instrument} ({item.side}). "
                f"It ends by itself at {item.ends_at.isoformat()}."
            )
            return reply, news, has_unanswered
        last = item.openings[-1]
        has_unanswered = last.outcome is None
        news = f"its opening order got the answer {last.outcome or 'none so far'}"
    return None, news, has_unanswered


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
        """Store a request with the current timestamp, and return it.

        The loop closes what was opened before that time, so the time must not be older than
        the last look at the records.
        """
        stamped = request.model_copy(update={"asked_at": self.clock()})
        try:
            await self.tables.save_request(stamped)
        except Exception as error:
            raise _unknown(error) from error
        return stamped

    async def _ask_if_newer(self, request: KeeperRequest, *, asked_at: datetime) -> KeeperRequest:
        """Atomically store a live flat request only when no equal-or-newer setting exists."""
        stamped = request.model_copy(update={"asked_at": asked_at})
        try:
            await self.tables.save_request_if_newer(stamped)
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

    async def _look_manual(self, public_id: str) -> ManualKeeperRequest | None:
        """Read one durable manual request row, tolerating transient database failures."""
        try:
            return await self.tables.get_manual_request(public_id)
        except Exception:
            return None

    async def start_test(
        self,
        request: KeeperRequest,
        *,
        idempotency_key: str | None = None,
        reference_price: Decimal | None = None,
    ) -> str:
        """Ask for a test by hand and wait until it has begun or can't begin any more.

        Live tests are stored in ``futures_keeper_requests`` rather than the
        ``futures_keeper_request`` setting; ``dry_run`` rehearsals continue to
        use ``futures_keeper_rehearsal``.

        Args:
            request: The test, with a side and a size.
            idempotency_key: Optional caller idempotency key for live tests.
            reference_price: Optional USD reference price for live tests.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The loop can't start the test, or it didn't.
        """
        if request.mode == "live":
            return await self._start_live_test(
                request,
                idempotency_key=idempotency_key,
                reference_price=reference_price,
            )
        state = await self.read()
        obstacle = await self._find_obstacle(state, request)
        if obstacle is not None:
            raise KeeperRequestError(f"Nothing was asked for: {obstacle}")
        request = await self._ask(request)
        return await self._wait_for_test(request, manual_id=None)

    async def _start_live_test(
        self,
        request: KeeperRequest,
        *,
        idempotency_key: str | None,
        reference_price: Decimal | None,
    ) -> str:
        """Store or replay a durable live test in ``futures_keeper_requests`` and wait."""
        if idempotency_key is None:
            key = str(uuid7())
            existing = None
        else:
            try:
                key = normalize_idempotency_key(idempotency_key)
            except KeeperRequestStoreError as error:
                raise KeeperRequestError(f"Nothing was asked for: {error}") from error
            existing = await self.tables.find_manual_request(request.asked_by, key)
        if existing is None:
            state = await self.read()
            obstacle = await self._find_obstacle(state, request)
            if obstacle is not None:
                raise KeeperRequestError(f"Nothing was asked for: {obstacle}")
        now = self.clock()
        stamped = request.model_copy(update={"asked_at": now})
        try:
            manual = await self.tables.enqueue_manual_open(
                stamped,
                idempotency_key=key,
                reference_price=reference_price,
                now=now,
            )
        except KeeperRequestStoreError as error:
            raise KeeperRequestError(f"Nothing was asked for: {error}") from error
        except Exception as error:
            raise _unknown(error) from error
        immediate = await self._answer_existing_manual_open(stamped, manual)
        if immediate is not None:
            return immediate
        tracked = stamped.model_copy(update={"asked_at": manual.asked_at})
        return await self._wait_for_test(tracked, manual_id=manual.public_id)

    async def _answer_existing_manual_open(
        self, request: KeeperRequest, manual: ManualKeeperRequest
    ) -> str | None:
        """Answer directly from durable status when a replayed open is already resolved or open."""
        if manual.status == "closed":
            return _durable_open_reply(request.instrument, manual.status)
        if manual.status in ("expired", "refused"):
            raise _durable_rejection_error(manual)
        if manual.status == "venue_unknown":
            raise KeeperRequestUnknownError(
                "Nobody knows whether the test holds a position (venue_unknown). "
                "Look at Kraken and status before you ask again"
            )
        if manual.status in ("open", "closing"):
            matched = await self._find_manual_round(request, manual)
            if matched is not None and matched.held:
                if manual.status == "closing":
                    return (
                        f"The test holds {matched.held} {request.instrument} ({matched.side}) "
                        "and is closing."
                    )
                return (
                    f"The test holds {matched.held} {request.instrument} ({matched.side}). "
                    f"It ends by itself at {matched.ends_at.isoformat()}."
                )
            return _durable_open_reply(request.instrument, manual.status)
        if (
            manual.status == "claimed"
            and manual.first_sent_client_order_id is not None
            and self.clock() - manual.asked_at >= ANSWER_PATIENCE
        ):
            raise KeeperRequestUnknownError(
                "Nobody knows whether the test holds a position (claimed). "
                "Look at Kraken and status before you ask again"
            )
        return None

    async def _find_manual_round(
        self, request: KeeperRequest, manual: ManualKeeperRequest
    ) -> KeeperRound | None:
        """Find the keeper round bound to ``manual``, or None if unread."""
        rounds = await self._look(request) or ()
        if manual.first_sent_client_order_id is not None:
            return next(
                (
                    item
                    for item in rounds
                    if item.openings[0].order.client_order_id == manual.first_sent_client_order_id
                ),
                None,
            )
        return next(
            (
                item
                for item in rounds
                if item.first.round_number == manual.round_number
                and item.openings[0].sent_at >= manual.asked_at
            ),
            None,
        )

    async def _wait_for_test(self, request: KeeperRequest, *, manual_id: str | None) -> str:
        """Wait until the requested test opens, fails, or exhausts its patience."""
        self.say("The test is asked for. It begins within five minutes or not at all.")
        news = "the loop has not begun it. See status and the health of the futures executor"
        has_unanswered = False
        reads_unavailable = False
        durable_unknown = False
        while self.clock() - request.asked_at < ANSWER_PATIENCE:
            await self.sleep(POLL_SECONDS)
            rounds = await self._look(request)
            reads_unavailable = rounds is None
            begun = _begun_rounds(rounds, request.asked_at)
            reply, news, has_unanswered = _inspect_begun_rounds(
                request, begun, news, has_unanswered
            )
            if reply is not None:
                return reply
            if manual_id is not None:
                reply, durable_unknown = await self._check_waiting_manual_status(
                    request, manual_id, has_begun=bool(begun)
                )
                if reply is not None:
                    return reply
        if has_unanswered:
            raise KeeperRequestUnknownError(
                f"Nobody knows whether the test holds a position: {news}. "
                "Look at Kraken and status before you ask again"
            )
        if reads_unavailable or durable_unknown:
            raise KeeperRequestUnknownError(
                "Nobody knows whether the test holds a position: the latest records could not "
                "be read before the deadline. Look at Kraken and status before you ask again"
            )
        raise KeeperRequestError(f"The test holds nothing: {news}")

    async def _check_waiting_manual_status(
        self, request: KeeperRequest, manual_id: str, *, has_begun: bool
    ) -> tuple[str | None, bool]:
        """Resolve confirmed or unknown durable status while waiting on a live manual open."""
        refreshed = await self._look_manual(manual_id)
        if refreshed is None:
            return None, True
        if refreshed.status == "venue_unknown":
            raise KeeperRequestUnknownError(
                "Nobody knows whether the test holds a position: its opening order got the "
                "answer none so far (venue_unknown). Look at Kraken and status before you ask again"
            )
        if refreshed.status in ("open", "closing", "closed"):
            return _durable_open_reply(request.instrument, refreshed.status), False
        if not has_begun and refreshed.status in ("refused", "expired"):
            raise _durable_rejection_error(refreshed)
        return None, refreshed.status == "claimed"

    async def close(self, request: KeeperRequest, *, idempotency_key: str | None = None) -> str:
        """Ask for no position in a contract and wait until the loop has none.

        For ``live`` contracts with an active manual open row in
        ``futures_keeper_requests``, cancels any waiting test or enqueues a
        durable child close before storing the live ``flat`` request in
        ``futures_keeper_request`` so any open strategy position is closed and
        older strategy signals remain suppressed. Replaying an already-closed
        keyed close returns immediately without disturbing newer positions.

        Args:
            request: The request, without a side and a size.
            idempotency_key: Optional caller idempotency key for a durable live close.

        Returns:
            What the loop did.

        Raises:
            KeeperRequestError: The position isn't closed in time.
        """
        fixed_asked_at: datetime | None = None
        own_manual_close = False
        if request.mode == "live":
            done_reply, fixed_asked_at, own_manual_close = await self._prepare_live_manual_close(
                request, idempotency_key=idempotency_key
            )
            if done_reply is not None:
                return done_reply
        request = await self._store_close_request(
            request,
            fixed_asked_at=fixed_asked_at,
            own_manual_close=own_manual_close,
        )
        started_at, had_position = self.clock(), False
        while self.clock() - started_at < ANSWER_PATIENCE:
            rounds = await self._look(request)
            is_open = rounds is not None and any(not item.is_over for item in rounds)
            if rounds is not None and not is_open:
                return "The position is closed." if had_position else "Nothing was open."
            if is_open and not had_position:
                self.say("Waiting until the loop has closed the position, about two minutes.")
                had_position = True
            if (
                fixed_asked_at is None
                and rounds
                and len(_opened_before(rounds, request.asked_at)) < _count_open(rounds)
            ):
                request = await self._ask(request)
            await self.sleep(POLL_SECONDS)
        raise KeeperRequestError(
            "Nobody knows whether the position is closed. Look at Kraken, at status and at the "
            "health of the futures executor"
        )

    async def _prepare_live_manual_close(
        self, request: KeeperRequest, *, idempotency_key: str | None
    ) -> tuple[str | None, datetime | None, bool]:
        """Handle durable manual live close state before storing the live flat request."""
        try:
            manual = await self.tables.enqueue_manual_close(
                request.instrument,
                request.asked_by,
                idempotency_key=idempotency_key,
                now=self.clock(),
            )
        except Exception as error:
            if idempotency_key is None:
                reason = (
                    error.code
                    if isinstance(error, KeeperRequestStoreError)
                    else type(error).__name__
                )
                self.say(f"Durable close request unavailable ({reason}). Storing ordinary flat.")
                return None, None, False
            if isinstance(error, KeeperRequestStoreError):
                raise KeeperRequestError(
                    f"Nothing was asked for: {error}. "
                    "Retry flat without --idempotency-key to use the ordinary reduce-only path."
                ) from error
            raise _unknown(error) from error
        if manual is None:
            return None, None, False
        if manual.action == "close" and manual.status == "closed":
            return "The position is closed.", None, True
        if manual.action == "open" and manual.status == "refused":
            self.say("The waiting test was cancelled before any order left.")
            return None, None, False
        if manual.action == "close":
            return None, (manual.asked_at if idempotency_key is not None else None), True
        return None, None, False

    async def _store_close_request(
        self,
        request: KeeperRequest,
        *,
        fixed_asked_at: datetime | None,
        own_manual_close: bool,
    ) -> KeeperRequest:
        """Store the flat request, using an atomic monotonic write guard for keyed retries."""
        try:
            state = await self.read()
            waiting = _waiting_request(
                state,
                request.mode,
                self.clock(),
                instrument=request.instrument,
                skip_own_manual=own_manual_close,
            )
            stored_live = _last_request(state, "live")
        except Exception as error:
            self.say(f"The previous request couldn't be checked ({type(error).__name__}).")
            waiting, stored_live = None, None
        if fixed_asked_at is None:
            if waiting is not None:
                self.say(f"This replaces the {_name(waiting)}, which the loop has not finished.")
            return await self._ask(request)
        if waiting is not None and (stored_live is None or stored_live.asked_at < fixed_asked_at):
            self.say(f"This replaces the {_name(waiting)}, which the loop has not finished.")
        return await self._ask_if_newer(request, asked_at=fixed_asked_at)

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
            limits = configured_keeper_limits(state.instructions, mode)
        except Exception:
            return "the wallet's loss guard could not be read"
        obstacle = keeper_realized_loss_obstacle(loss, state.result_usd(wallet, mode), limits, rate)
        return None if obstacle is None else _LOSS_OBSTACLES[obstacle]


def keeper_realized_loss_obstacle(
    loss: KeeperLossState,
    realized_usd: Decimal,
    configured_limits: Sequence[Decimal],
    usd_per_euro: Decimal | None,
) -> KeeperLossObstacle | None:
    """Apply the durable wallet loss guard to a settled result before the loop.

    The live loop additionally checks fresh venue positions and marked exposure
    before dispatch. These prechecks share what can be verified from durable
    wallet state and the settled round history.

    Args:
        loss: Current durable risk state for the selected wallet and mode.
        realized_usd: Cumulative result of the wallet's settled rounds.
        configured_limits: Configured per-contract USD ceilings for the mode.
        usd_per_euro: USD per EUR for the owner cap, or None for its fallback.

    Returns:
        A stable refusal code, or None when the settled precheck permits admission.
    """
    if loss.foreign_position_since is not None:
        return FOREIGN_POSITION_CODE
    if loss.account_mismatch:
        return "loss_account_mismatch"
    settled_result = realized_usd - loss.baseline_usd
    if loss.trip is not None or settled_result <= -keeper_loss_limit(
        configured_limits, usd_per_euro
    ):
        return "loss_limit_reached"
    if loss.unknown_since is not None:
        return "loss_result_unknown"
    return None


def configured_keeper_limits(instructions: KeeperInstructions, mode: KeeperMode) -> list[Decimal]:
    """Collect the loss limit of every configured contract of a mode.

    Args:
        instructions: Current keeper settings.
        mode: ``live`` or ``dry_run``.

    Returns:
        The configured USD limits, one per contract with a target.

    Raises:
        ValueError: A target isn't valid. Nothing may be opened then, whatever the contract.
    """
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
