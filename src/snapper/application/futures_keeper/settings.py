"""Settings of the futures target keeper.

Four settings steer the keeper:

- ``futures_keeper_switch``: ``off``, ``dry_run`` or ``on``. Everything else counts as off.
- ``futures_keeper_targets``: which strategy each contract follows, how much and when. It is
  one JSON object with a :class:`KeeperTargetSetting` per contract.
- ``futures_keeper_request``: the last live ``flat`` (no-position) request from an operator,
  as one :class:`KeeperRequest`. Live manual opening tests (and durable keyed closes) are
  stored in the ``futures_keeper_requests`` table instead; any legacy live test stored in
  ``futures_keeper_request`` is ignored.
- ``futures_keeper_rehearsal``: the same for the mode ``dry_run``. It is apart, so that a
  rehearsal never replaces or delays anything with real money.

A missing or wrong value never opens a position, and it never keeps one open: a round knows
its own end.
"""

import json
from collections.abc import Iterable
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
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

from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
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
type ManualRequestAction = Literal["open", "close"]

FUTURES_KEEPER_SWITCH: Final[str] = "futures_keeper_switch"
FUTURES_KEEPER_TARGETS: Final[str] = "futures_keeper_targets"
FUTURES_KEEPER_REQUEST: Final[str] = "futures_keeper_request"
FUTURES_KEEPER_REHEARSAL: Final[str] = "futures_keeper_rehearsal"

OWNER_REFERENCE_MAX_AGE: Final[timedelta] = timedelta(minutes=5)
FUTURES_KEEPER_OWNER_WEB_ENABLED: Final[str] = "futures_keeper_owner_web_enabled"
LONGEST_MANUAL_TEST: Final[timedelta] = TEST_PATIENCE + TEST_DURATION + ALARM_AFTER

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


class BoundKeeperCloseRequest(KeeperRequest):
    """Internal projection of a durable close against its exact parent opening.

    Attributes:
        binding: The parent round identity persisted before its first opening send.
    """

    binding: KeeperRoundBinding = Field(exclude=True)


@dataclass(frozen=True, slots=True)
class ManualKeeperRequest:
    """Durable manual live request row from ``futures_keeper_requests``."""

    public_id: str
    parent_open_public_id: str | None
    wallet_public_id: str
    instrument: str
    action: ManualRequestAction
    status: str
    side: TradeSideEnum | None
    size: Decimal | None
    asked_at: datetime
    asked_by: str
    expires_at: datetime | None
    round_number: int | None
    first_sent_client_order_id: str | None
    refusal_code: str | None = None
    trading_day: date | None = None
    native_account_id: str | None = None
    environment: KeeperRequestEnvironment | None = None
    browser_open: bool = False
    close_blocked: bool = False
    reference_price_at: datetime | None = None

    def to_keeper_request(self) -> KeeperRequest | None:
        """Project an actionable durable row to a :class:`KeeperRequest` for ``choose_wish``.

        Returns:
            A :class:`KeeperRequest` for an active close or unbound open, or None once
            an open has already bound a ``SENT`` order or entered ``open``/``closing``.
        """
        if self.action == "close":
            if (
                self.round_number is None
                or self.trading_day is None
                or self.first_sent_client_order_id is None
            ):
                return None
            try:
                binding = KeeperRoundBinding(
                    self.trading_day, self.round_number, self.first_sent_client_order_id
                )
            except KeeperRequestValidationError:
                return None
            return BoundKeeperCloseRequest(
                instrument=self.instrument,
                mode="live",
                side=None,
                size=None,
                asked_at=self.asked_at,
                asked_by=self.asked_by,
                ends_round=self.round_number,
                binding=binding,
            )
        if self.first_sent_client_order_id is not None or self.status not in ("queued", "claimed"):
            return None
        return KeeperRequest(
            instrument=self.instrument,
            mode="live",
            side=self.side,
            size=self.size,
            asked_at=self.asked_at,
            asked_by=self.asked_by,
        )

    def describe(self) -> JsonObject:
        """Render the durable request as a JSON-serializable summary.

        Returns:
            Plain JSON object with immutable request terms and lifecycle state.
        """
        return {
            "public_id": self.public_id,
            "parent_open_public_id": self.parent_open_public_id,
            "wallet_public_id": self.wallet_public_id,
            "instrument": self.instrument,
            "action": self.action,
            "status": self.status,
            "side": None if self.side is None else self.side.value,
            "size": None if self.size is None else str(self.size),
            "asked_at": self.asked_at.isoformat(),
            "asked_by": self.asked_by,
            "expires_at": None if self.expires_at is None else self.expires_at.isoformat(),
            "round_number": self.round_number,
            "refusal_code": self.refusal_code,
        }


@dataclass(frozen=True, slots=True)
class KeeperInstructions:
    """What the settings and the platform say right now.

    Attributes:
        switch: The switch.
        targets: The setting with the targets, not checked yet.
        request: The setting with the last request, not checked yet.
        obstacle: Why the platform allows no live opening order, or None.
        rehearsal: The setting with the last request for ``dry_run``, not checked yet.
        manual_requests: Active durable live manual requests from ``futures_keeper_requests``.
        input_unreadable: At least one keeper setting or manual request could not be read.
        flat_cutoffs: Newest durable flat or queued-test cancellation by live scope.
    """

    switch: KeeperSwitch
    targets: JsonValue
    request: JsonValue
    obstacle: str | None
    rehearsal: JsonValue = None
    manual_requests: tuple[ManualKeeperRequest, ...] = ()
    input_unreadable: bool = False
    flat_cutoffs: dict[KeeperScope, datetime] = field(default_factory=dict)

    def request_for(self, mode: KeeperMode) -> JsonValue:
        """Return the last request for a mode as it is stored.

        Older versions stored rehearsals together with real money. Such a request still counts
        until the first one is stored in the new place.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            The request, not checked yet, or None if nobody has asked for anything.
        """
        if mode == "live" or self.rehearsal is not None:
            return self.request if mode == "live" else self.rehearsal
        is_old = isinstance(self.request, dict) and self.request.get("mode") == "dry_run"
        return self.request if is_old else None

    def active_manual_request(self, scope: KeeperScope) -> ManualKeeperRequest | None:
        """Return the highest-priority active durable manual request for ``scope``.

        Args:
            scope: Wallet, mode and contract.

        Returns:
            An active ``close`` child if present, else an active ``open`` row, else None.
        """
        if scope.mode != "live":
            return None
        matching = [
            row
            for row in self.manual_requests
            if row.wallet_public_id == scope.wallet_public_id and row.instrument == scope.instrument
        ]
        closing = next((row for row in matching if row.action == "close"), None)
        if closing is not None:
            return closing
        return next((row for row in matching if row.action == "open"), None)

    def seen_by(self, mode: KeeperMode) -> Self:
        """Leave out the request that a mode doesn't look at.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            Instructions that are equal as long as nothing changes for the mode.
        """
        if mode == "live":
            stable = tuple(
                replace(
                    row,
                    status="active",
                    round_number=None,
                    trading_day=None,
                    first_sent_client_order_id=None,
                )
                for row in self.manual_requests
            )
            return replace(self, rehearsal=None, manual_requests=stable)
        return replace(
            self,
            request=None,
            rehearsal=self.request_for("dry_run"),
            manual_requests=(),
            flat_cutoffs={},
        )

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
        if self.input_unreadable:
            return "the keeper instructions could not be read in full"
        return self.obstacle if mode == "live" else None


def is_owner_web_enabled(raw: JsonValue) -> bool:
    """Return whether the owner browser mutation flag is explicitly enabled.

    Args:
        raw: Fresh setting value for the owner browser mutation flag.

    Returns:
        True only for the literal boolean True.
    """
    return raw is True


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


def is_ending(rounds: Iterable[KeeperRound], request: KeeperRequest) -> bool:
    """Report whether the one test that a request ends is still open.

    Args:
        rounds: Everything the keeper has done with the contract.
        request: A request with the number of a test.

    Returns:
        True as long as that round isn't over. A round that began after the request is
        another one, even with the same number.
    """
    return _closing_round(rounds, request) is not None


def _closing_round(rounds: Iterable[KeeperRound], request: KeeperRequest) -> KeeperRound | None:
    """Select the unfinished round targeted by an exact close or a legacy numbered close."""
    eligible = (
        item for item in rounds if not item.is_over and item.openings[0].sent_at <= request.asked_at
    )
    if isinstance(request, BoundKeeperCloseRequest):
        binding = request.binding
        return next(
            (
                item
                for item in eligible
                if item.first.trading_day == binding.trading_day
                and item.first.round_number == binding.round_number
                and item.first.client_order_id == binding.first_sent_client_order_id
            ),
            None,
        )
    return next((item for item in eligible if item.first.round_number == request.ends_round), None)


def is_strategy_window_active(target: KeeperTarget, now: datetime) -> bool:
    """Report whether a manual test now could overlap a strategy opening.

    Compare times in UTC so daylight saving does not shorten the buffer. The
    reservation includes its start and ends at the strategy opening cutoff.

    Args:
        target: Contract strategy plan.
        now: Current aware timestamp.

    Returns:
        True when now falls inside the reservation through the opening cutoff.
    """
    plan = target.plan
    now_utc = now.astimezone(UTC)
    today = now_utc.astimezone(plan.zone).date()
    for day in (today, today + timedelta(days=1)):
        starts_at = plan.moment(day, plan.open_from).astimezone(UTC)
        ends_at = plan.moment(day, plan.open_until).astimezone(UTC)
        if starts_at - LONGEST_MANUAL_TEST <= now_utc < ends_at:
            return True
    return False


def next_strategy_reservation_start(target: KeeperTarget, now: datetime) -> datetime:
    """Return the earliest UTC strategy reservation that starts after now.

    Args:
        target: Contract strategy plan.
        now: Current aware timestamp.

    Returns:
        Earliest strategy reservation start strictly after now.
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
        closing = _closing_round(rounds, request)
        if closing is not None:
            opening = closing.first if isinstance(request, BoundKeeperCloseRequest) else None
            return KeeperWish(
                None, request.asked_at, request.reason, request.ends_round, close_opening=opening
            )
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
