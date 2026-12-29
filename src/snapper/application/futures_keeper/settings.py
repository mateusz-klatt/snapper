"""Settings of the futures target keeper.

Three settings steer the keeper, while live manual open/close requests live in
the durable ``futures_keeper_requests`` table:

- ``futures_keeper_switch``: ``off``, ``dry_run`` or ``on``. Everything else counts as off.
- ``futures_keeper_targets``: which strategy each contract follows, how much and when. It is
  one JSON object with a :class:`KeeperTargetSetting` per contract.
- ``futures_keeper_rehearsal``: the last rehearsal request for ``dry_run``, as one
  :class:`KeeperRequest`. It is apart so a rehearsal never delays real money.
- ``futures_keeper_request``: retired legacy key blocked for direct writes; ignored in live mode.

A missing or wrong value never opens a position, and it never keeps one open: a round knows
its own end.
"""

import json
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import Literal
from typing import Self
from zoneinfo import ZoneInfo
from zoneinfo import ZoneInfoNotFoundError

from pydantic import AwareDatetime
from pydantic import BaseModel
from pydantic import ConfigDict
from pydantic import Field
from pydantic import model_validator

from snapper.core.futures_target_keeper import ALARM_AFTER
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import TEST_DURATION
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum

type KeeperSwitch = Literal["off", "dry_run", "on"]

FUTURES_KEEPER_SWITCH: Final[str] = "futures_keeper_switch"
FUTURES_KEEPER_TARGETS: Final[str] = "futures_keeper_targets"
FUTURES_KEEPER_REQUEST: Final[str] = "futures_keeper_request"
FUTURES_KEEPER_REHEARSAL: Final[str] = "futures_keeper_rehearsal"
FUTURES_KEEPER_LIVE_EXIT: Final[str] = "futures_keeper_live_exit"
LIVE_EXIT_REPLAY_PREFIX: Final[str] = "key:"
"""Prefix distinguishing keyed live ``flat`` idempotency replay records from active exits."""


def live_exit_storage_key(
    wallet_public_id: str, native_account_id: str, environment: str, instrument: str
) -> str:
    """Return the account- and environment-scoped storage key for one live exit entry.

    Args:
        wallet_public_id: Canonical local wallet UUID.
        native_account_id: Verified Kraken Futures native account UUID.
        environment: Venue environment (``production`` or ``demo``).
        instrument: Canonical keeper perpetual contract.

    Returns:
        Composite key isolating live exit cutoffs across accounts and environments.
    """
    return f"{wallet_public_id}|{native_account_id}|{environment}|{instrument}"


def live_exit_replay_key(asked_by: str, idempotency_key: str) -> str:
    """Return the durable replay key for one operator's keyed live ``flat`` call.

    Args:
        asked_by: Operator identifier who issued the command.
        idempotency_key: Caller-supplied idempotency key.

    Returns:
        Prefixed key stored alongside active exit intents in ``futures_keeper_live_exit``.
    """
    return f"{LIVE_EXIT_REPLAY_PREFIX}{asked_by}|{idempotency_key}"


LONGEST_MANUAL_TEST: Final[timedelta] = TEST_PATIENCE + TEST_DURATION + ALARM_AFTER
"""Time from a manual open request until nothing of it can remain before a strategy window."""

_STRICT: Final[ConfigDict] = ConfigDict(
    extra="forbid", strict=True, frozen=True, hide_input_in_errors=True
)
"""Accept only what is written down here. The errors don't quote amounts, so they can be logged."""


class KeeperTargetSetting(BaseModel):
    """What the keeper may do with one contract, as an administrator writes it.

    Attributes:
        strategy_name: Name under which the paper strategy stores its signals.
        value_usd: Wanted value of the position.
        zone: Name of the time zone of the three times.
        open_from: First moment of the day for an opening order.
        open_until: End of the time for opening orders.
        close_at: Moment from which the position is closed.
        equity_floor_usd: Value of the futures account that an opening order needs.
        loss_limit_usd: Own loss after which nothing is opened any more.
    """

    model_config = _STRICT

    strategy_name: str = Field(min_length=1, max_length=64)
    value_usd: Decimal
    zone: str = Field(min_length=1, max_length=64)
    open_from: time
    open_until: time
    close_at: time
    equity_floor_usd: Decimal
    loss_limit_usd: Decimal


@dataclass(frozen=True, slots=True)
class KeeperTarget:
    """The strategy that a contract follows, and the plan for it."""

    strategy_name: str
    plan: KeeperPlan


class KeeperRequest(BaseModel):
    """The last thing that an operator asked for.

    Attributes:
        instrument: Canonical name of the contract.
        mode: ``live`` or ``dry_run``.
        side: Side of a test by hand, or None to close whatever the keeper holds.
        size: Size of the test. The plan can only lower it.
        asked_at: When the operator asked.
        asked_by: Who asked, for the records.
        ends_round: Number of the one test to close, or None to close everything. The
            strategy is heard as if nobody had asked.
    """

    model_config = _STRICT

    instrument: str
    mode: KeeperMode
    side: TradeSideEnum | None
    size: Decimal | None = Field(gt=0)
    asked_at: AwareDatetime
    asked_by: str = Field(min_length=1, max_length=64)
    ends_round: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _is_complete(self) -> Self:
        """Refuse an unknown contract, and a test without a size.

        Raises:
            ValueError: The contract isn't one of the keeper's, or only one of side and size
                is given, or the end of a test comes with a new one.
        """
        if self.instrument not in KEEPER_CONTRACTS:
            raise ValueError(f"{self.instrument} is not a contract of the target keeper")
        if (self.side is None) != (self.size is None):
            raise ValueError("a test needs a side and a size, and closing needs neither")
        if self.ends_round is not None and self.side is not None:
            raise ValueError("a request can't end one test and start another")
        return self

    @property
    def document(self) -> JsonObject:
        """Return the form in which the request is stored.

        Returns:
            Every field, but ``ends_round`` only if it is set. So an older version can still
            read a request of an operator.
        """
        left_out = {"ends_round"} if self.ends_round is None else None
        return self.model_dump(mode="json", exclude=left_out)

    @property
    def round_number(self) -> int:
        """Return the number of the round that a test starts.

        Returns:
            The second of the day at which the operator asked, counted from 1. Number 0
            belongs to the strategy.
        """
        moment = self.asked_at
        return 1 + moment.hour * 3600 + moment.minute * 60 + moment.second

    @property
    def reason(self) -> str:
        """Return what the records say about the request.

        Returns:
            Who asked for what.
        """
        return f"{self.asked_by} asked for {'no position' if self.side is None else 'a test'}"


class LiveExitIntent(BaseModel):
    """Account-scoped reduce-only early exit intent or flat cutoff persisted in settings.

    Allows ``flat`` to close live strategy rounds, pre-cutover manual rounds without a
    durable request handle, and durable manual rounds after a restart even while
    ``list_active_live_requests`` is unavailable, as well as persisting an account- and
    environment-scoped flat cutoff when nothing is open yet so older strategy signals
    cannot open immediately afterward.

    Attributes:
        wallet_public_id: Local wallet UUID owning the keeper account.
        native_account_id: Verified Kraken Futures native account UID.
        environment: Explicit venue environment (``production`` or ``demo``).
        instrument: Canonical keeper perpetual contract.
        trading_day: Trading day of the exact target round, or None for cutoff-only flat.
        round_number: Exact round number (``0`` for strategy, positive for manual), or None.
        first_sent_client_order_id: Exact opening ``SENT`` client order ID, or None.
        asked_at: Aware UTC timestamp when the operator asked to flatten.
        asked_by: Operator identifier for the records.
    """

    model_config = _STRICT

    wallet_public_id: str = Field(min_length=1, max_length=64)
    native_account_id: str = Field(min_length=1, max_length=128)
    environment: Literal["production", "demo"]
    instrument: str
    trading_day: date | None = None
    round_number: int | None = Field(default=None, ge=0)
    first_sent_client_order_id: str | None = Field(default=None, min_length=1, max_length=64)
    asked_at: AwareDatetime
    asked_by: str = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def _is_valid_contract(self) -> Self:
        """Refuse an unknown contract or partially specified round target."""
        if self.instrument not in KEEPER_CONTRACTS:
            raise ValueError(f"{self.instrument} is not a contract of the target keeper")
        round_fields = (self.trading_day, self.round_number, self.first_sent_client_order_id)
        if any(value is None for value in round_fields) and any(
            value is not None for value in round_fields
        ):
            raise ValueError(
                "a live exit intent must specify all round fields or omit all three for a cutoff"
            )
        return self

    @property
    def document(self) -> JsonObject:
        """Return the JSON representation stored under ``futures_keeper_live_exit``.

        Returns:
            JSON-serializable dict for persistence in the settings table.
        """
        return self.model_dump(mode="json")

    @property
    def storage_key(self) -> str:
        """Return the composite account-, environment-, and contract-scoped storage key.

        Returns:
            Key isolating this exit intent from other accounts and environments.
        """
        return live_exit_storage_key(
            self.wallet_public_id, self.native_account_id, self.environment, self.instrument
        )

    @property
    def reason(self) -> str:
        """Return the record note naming the operator who asked for no position.

        Returns:
            Human-readable close note attributed to ``asked_by``.
        """
        return f"{self.asked_by} asked for no position"

    def matches_round(self, scope: KeeperScope, current: KeeperRound) -> bool:
        """Return True iff this intent applies to open round ``current`` for ``scope``.

        Round-scoped intents match only the exact day, round number, and opening CID.
        Cutoff-only intents (written when ``flat`` ran before an opening ``SENT`` became
        visible) match any open round whose opening ``SENT`` arrived at or before ``asked_at``.

        Args:
            scope: Wallet, mode, and contract of the keeper book.
            current: Candidate round from the keeper's records.

        Returns:
            True when wallet, contract, and round target (or cutoff time) match.
        """
        if (
            current.is_over
            or scope.mode != "live"
            or self.wallet_public_id != scope.wallet_public_id
            or self.instrument != scope.instrument
        ):
            return False
        if self.trading_day is None:
            return current.openings[0].sent_at <= self.asked_at
        return (
            current.first.trading_day == self.trading_day
            and current.first.round_number == self.round_number
            and current.first.client_order_id == self.first_sent_client_order_id
        )


def is_legacy_live_close(raw: JsonValue) -> bool:
    """Return True when ``raw`` is a pre-cutover close-only live ``futures_keeper_request``.

    Args:
        raw: Unvalidated JSON value read from ``futures_keeper_request``.

    Returns:
        True only for a live close-only object with explicit ``side: null``.
    """
    return (
        isinstance(raw, dict)
        and raw.get("mode") == "live"
        and "side" in raw
        and raw["side"] is None
    )


def is_legacy_rehearsal_request(raw: JsonValue) -> bool:
    """Return True when ``raw`` is a pre-cutover ``dry_run`` ``futures_keeper_request``.

    Args:
        raw: Unvalidated JSON value read from ``futures_keeper_request``.

    Returns:
        True only for a ``dry_run`` object carried over for ``request_for("dry_run")``.
    """
    return isinstance(raw, dict) and raw.get("mode") == "dry_run"


@dataclass(frozen=True, slots=True)
class KeeperInstructions:
    """What the settings and the platform say right now.

    Attributes:
        switch: The switch.
        targets: The setting with the targets, not checked yet.
        request: Legacy close-only live request carried across cutover, or legacy rehearsal.
        obstacle: Why the platform allows no live opening order, or None.
        rehearsal: The setting with the last request for ``dry_run``, not checked yet.
        live_exits: Per-contract account-bound early exit intents, not checked yet.
    """

    switch: KeeperSwitch
    targets: JsonValue
    request: JsonValue
    obstacle: str | None
    rehearsal: JsonValue = None
    live_exits: JsonValue = None

    def request_for(self, mode: KeeperMode) -> JsonValue:
        """Return the active setting-backed request for a mode.

        Live opens never come from ``futures_keeper_request``; only a pre-cutover
        close-only live ``flat`` (``side is None``) carries across upgrade. Older
        rehearsal rows stored under ``request`` still count for ``dry_run`` until
        replaced in ``rehearsal``.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            The close-only live carryover or rehearsal request, not checked yet, or None.
        """
        if mode == "live":
            return self.request if is_legacy_live_close(self.request) else None
        if self.rehearsal is not None:
            return self.rehearsal
        return self.request if is_legacy_rehearsal_request(self.request) else None

    def seen_by(self, mode: KeeperMode) -> Self:
        """Leave out the request settings that a mode doesn't look at.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            Instructions that are equal as long as nothing changes for the mode.
        """
        if mode == "live":
            return replace(
                self,
                request=self.request_for("live"),
                rehearsal=None,
                live_exits=self.live_exits,
            )
        return replace(self, request=None, rehearsal=self.request_for("dry_run"), live_exits=None)

    def allows(self, mode: KeeperMode) -> bool:
        """Report whether the switch lets the keeper open positions in a mode.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            True for the one mode that the switch names.
        """
        return self.switch == ("on" if mode == "live" else "dry_run")

    def obstacle_for(self, mode: KeeperMode) -> str | None:
        """Return why nothing may be opened in a mode.

        A rehearsal sends nothing, so it needs neither the trading mode nor the stop.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            The reason, or None if nothing speaks against it.
        """
        if not self.allows(mode):
            return "the switch is off"
        return self.obstacle if mode == "live" else None


def read_switch(raw: JsonValue) -> KeeperSwitch:
    """Read the switch.

    Args:
        raw: Value of the setting, or None if it doesn't exist.

    Returns:
        The switch. Anything that isn't exactly ``dry_run`` or ``on`` is off.
    """
    if raw == "on":
        return "on"
    return "dry_run" if raw == "dry_run" else "off"


def read_target(raw: JsonValue, scope: KeeperScope) -> KeeperTarget | None:
    """Read what the keeper may do with one contract.

    Args:
        raw: Value of the setting with all targets, or None if it doesn't exist.
        scope: Wallet, mode and contract.

    Returns:
        The target, or None if the setting doesn't name the contract.

    Raises:
        ValueError: The setting isn't valid.
    """
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"{FUTURES_KEEPER_TARGETS} must be an object with one entry per contract")
    entry = raw.get(scope.instrument)
    if entry is None:
        return None
    setting = KeeperTargetSetting.model_validate_json(json.dumps(entry))
    times = (setting.open_from, setting.open_until, setting.close_at)
    if any(clock.tzinfo is not None for clock in times):
        raise ValueError("the times must not have a zone of their own")
    try:
        zone = ZoneInfo(setting.zone)
    except (ZoneInfoNotFoundError, OSError) as error:
        raise ValueError(f"{setting.zone} is not a time zone") from error
    plan = KeeperPlan(
        scope, setting.value_usd, zone, *times, setting.equity_floor_usd, setting.loss_limit_usd
    )
    return KeeperTarget(setting.strategy_name, plan)


def read_request(raw: JsonValue, scope: KeeperScope) -> KeeperRequest | None:
    """Read what an operator wants from one contract.

    Args:
        raw: Value of the setting, or None if nobody has asked for anything.
        scope: Wallet, mode and contract.

    Returns:
        The request, or None if there is none for this mode and contract.

    Raises:
        ValueError: The setting isn't valid.
    """
    if raw is None:
        return None
    request = KeeperRequest.model_validate_json(json.dumps(raw))
    is_meant = (request.instrument, request.mode) == (scope.instrument, scope.mode)
    return request if is_meant else None


def read_live_exits(raw: JsonValue, scope: KeeperScope) -> tuple[LiveExitIntent, ...]:
    """Read all account- and round-scoped early live exit intents for one contract.

    Accepts both composite ``wallet|native_account|environment|instrument`` keys and legacy
    instrument-only keys, while ignoring keyed ``flat`` replay entries.

    Args:
        raw: Value of ``futures_keeper_live_exit``, or None if absent.
        scope: Wallet, mode, and contract.

    Returns:
        Matching :class:`LiveExitIntent` tuple ordered oldest ``asked_at`` first.

    Raises:
        ValueError: A matching contract entry is malformed.
    """
    if scope.mode != "live" or raw is None:
        return ()
    if not isinstance(raw, dict):
        raise ValueError(
            f"{FUTURES_KEEPER_LIVE_EXIT} must be an object with one entry per contract"
        )
    suffix = f"|{scope.instrument}"
    matches: list[LiveExitIntent] = []
    for key, entry in raw.items():
        if key.startswith(LIVE_EXIT_REPLAY_PREFIX):
            continue
        if key != scope.instrument and not key.endswith(suffix):
            continue
        intent = LiveExitIntent.model_validate_json(json.dumps(entry))
        if (intent.wallet_public_id, intent.instrument) == (
            scope.wallet_public_id,
            scope.instrument,
        ):
            matches.append(intent)
    matches.sort(key=lambda item: item.asked_at)
    return tuple(matches)


def read_live_exit(raw: JsonValue, scope: KeeperScope) -> LiveExitIntent | None:
    """Read the newest account- and round-scoped early live exit intent for one contract.

    Args:
        raw: Value of ``futures_keeper_live_exit``, or None if absent.
        scope: Wallet, mode, and contract.

    Returns:
        Newest matching :class:`LiveExitIntent`, or None if absent or for another wallet/mode.

    Raises:
        ValueError: The setting isn't valid.
    """
    matches = read_live_exits(raw, scope)
    return matches[-1] if matches else None


def read_live_flat_replay(
    raw: JsonValue, asked_by: str, idempotency_key: str
) -> LiveExitIntent | None:
    """Read a previously stored keyed live ``flat`` replay record, if any.

    Args:
        raw: Value of ``futures_keeper_live_exit``, or None if absent.
        asked_by: Operator identifier who issued the keyed command.
        idempotency_key: Caller-supplied idempotency key.

    Returns:
        Stored :class:`LiveExitIntent` replay record, or None when absent.
    """
    if not isinstance(raw, dict):
        return None
    entry = raw.get(live_exit_replay_key(asked_by, idempotency_key))
    if entry is None:
        return None
    return LiveExitIntent.model_validate_json(json.dumps(entry))


def is_ending(rounds: Iterable[KeeperRound], request: KeeperRequest) -> bool:
    """Report whether the one test that a request ends is still open.

    Args:
        rounds: Everything the keeper has done with the contract.
        request: A request with the number of a test.

    Returns:
        True as long as that round isn't over. A round that began after the request is
        another one, even with the same number.
    """
    return any(
        item.first.round_number == request.ends_round
        and item.openings[0].sent_at <= request.asked_at
        for item in rounds
        if not item.is_over
    )


def is_strategy_window_active(target: KeeperTarget, now: datetime) -> bool:
    """Return True when a manual test starting at ``now`` could overlap the strategy window.

    Uses UTC differences across today and tomorrow in the target's timezone so DST
    transitions never shorten the buffer before ``open_from``.

    Args:
        target: Contract strategy plan.
        now: Current aware timestamp.

    Returns:
        True when ``now`` falls inside ``(open_from - LONGEST_MANUAL_TEST, open_until)``.
    """
    plan = target.plan
    now_utc = now.astimezone(UTC)
    today = now_utc.astimezone(plan.zone).date()
    for day in (today, today + timedelta(days=1)):
        starts_at = plan.moment(day, plan.open_from).astimezone(UTC)
        ends_at = plan.moment(day, plan.open_until).astimezone(UTC)
        if starts_at - LONGEST_MANUAL_TEST < now_utc < ends_at:
            return True
    return False


def next_strategy_reservation_start(target: KeeperTarget, now: datetime) -> datetime:
    """Return the earliest UTC strategy reservation start strictly after ``now``.

    Used to clamp an admissible live manual open's venue deadline so an in-flight
    request cannot execute at Kraken after the strategy reservation begins.

    Args:
        target: Validated contract target with plan timezone and opening schedule.
        now: Current aware timestamp.

    Returns:
        Earliest UTC ``open_from - LONGEST_MANUAL_TEST`` strictly greater than ``now``.
    """
    plan = target.plan
    now_utc = now.astimezone(UTC)
    day = now_utc.astimezone(plan.zone).date()
    boundary = plan.moment(day, plan.open_from).astimezone(UTC) - LONGEST_MANUAL_TEST
    while boundary <= now_utc:
        day += timedelta(days=1)
        boundary = plan.moment(day, plan.open_from).astimezone(UTC) - LONGEST_MANUAL_TEST
    return boundary


def choose_wish(
    rounds: Sequence[KeeperRound],
    request: KeeperRequest | None,
    strategy: KeeperWish | None,
    now: datetime,
) -> KeeperWish | None:
    """Decide whether the operator or the strategy is heard.

    A request to close ends every round that was opened before it. It also replaces what the
    strategy wanted until then, so that a second opening order can't follow. The strategy is
    heard again once it decides anew. A test by hand starts when nothing is open, and then
    the strategy isn't heard until it is over. A request to end one test closes only that
    round. In all other cases the strategy decides.

    Args:
        rounds: Everything the keeper has done with the contract.
        request: The operator's last request for it.
        strategy: What the strategy wants.
        now: Current time.

    Returns:
        The wish that counts, or None if nobody wants to change anything.
    """
    if request is not None and request.ends_round is not None:
        if is_ending(rounds, request):
            return KeeperWish(None, request.asked_at, request.reason, request.ends_round)
        request = None
    if request is not None and request.side is None:
        is_older = strategy is not None and strategy.decided_at <= request.asked_at
        strategy = KeeperWish(None, request.asked_at, request.reason) if is_older else strategy
    current = next((item for item in rounds if not item.is_over), None)
    if current is not None:
        opened_at, number = current.openings[0].sent_at, current.first.round_number
        if request is not None and request.side is None and opened_at <= request.asked_at:
            return KeeperWish(None, request.asked_at, request.reason, number)
        return strategy if number == 0 else None
    if request is None or request.side is None or now - request.asked_at >= TEST_PATIENCE:
        return strategy
    if any(item.openings[0].sent_at >= request.asked_at for item in rounds):
        return strategy
    return KeeperWish(
        request.side, request.asked_at, request.reason, request.round_number, request.size
    )
