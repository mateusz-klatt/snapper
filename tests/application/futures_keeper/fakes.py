"""A database, a Kraken and a clock for the tests of the futures target keeper's loop."""

from collections.abc import Callable
from collections.abc import Collection
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import override
from uuid import UUID
from uuid import uuid7
from zoneinfo import ZoneInfo

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.application.services.settings import SettingsService
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import normalize_idempotency_key
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import MANUAL_DISPATCH_REFUSED
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperDispatchCheck
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip

WALLET: Final = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
ZONE: Final = ZoneInfo("Europe/Berlin")
MIDNIGHT: Final = datetime(2026, 12, 16, tzinfo=ZONE).astimezone(UTC)
ETH: Final = "ETH-USD-PERP"
BTC: Final = "BTC-USD-PERP"
PRICE: Final = Decimal(1600)
LOT: Final = Decimal("0.015")
NOTHING: Final = Decimal(0)
TARGET: Final[JsonObject] = {
    "strategy_name": "example",
    "value_usd": "25",
    "zone": "Europe/Berlin",
    "open_from": "09:00",
    "open_until": "10:00",
    "close_at": "15:00",
    "equity_floor_usd": "50",
    "loss_limit_usd": "20",
}


def at(clock: str) -> datetime:
    """Return a moment of the day on which every test plays."""
    hour, minute, *second = (int(part) for part in clock.split(":"))
    return MIDNIGHT + timedelta(hours=hour, minutes=minute, seconds=sum(second))


def scope_of(instrument: str = ETH, mode: KeeperMode = "live") -> KeeperScope:
    """Return the scope of the only wallet."""
    return KeeperScope(WALLET, mode, instrument)


ACCOUNT_DIGEST = "1" * 64


@dataclass(slots=True)
class FakeClock:
    """A clock that stands still until a test moves it."""

    now: datetime = MIDNIGHT

    def __call__(self) -> datetime:
        """Return the time that the test has set."""
        return self.now

    def move_to(self, clock: str) -> None:
        """Set the time of the day."""
        self.now = at(clock)


class FakeSettings(SettingsService):
    """Settings in memory that remember who changed them."""

    def __new__(cls) -> FakeSettings:
        """Bypass the singleton of the real service."""
        return object.__new__(cls)

    def __init__(self) -> None:
        """Start without any setting and without a connection to anything."""
        self.values: dict[str, JsonValue] = {}
        self.writers: dict[str, str | None] = {}

    async def get_setting_fresh(self, key: str) -> JsonValue:
        """Return the stored value, or None. The cache isn't available here."""
        return self.values.get(key)

    @override
    async def update_setting(
        self,
        key: str,
        value: JsonValue,
        category: str = "system",
        description: str | None = None,
        updated_by: str | None = None,
        force_encrypt_cleartext: bool = True,
    ) -> None:
        """Store a value and its writer."""
        self.values[key] = value
        self.writers[key] = updated_by

    @override
    async def save_futures_keeper_request_if_newer(self, value: JsonValue, updated_by: str) -> bool:
        """Store the live request only when no stored request has an equal or newer ``asked_at``."""
        stored = self.values.get(FUTURES_KEEPER_REQUEST)
        if (
            isinstance(stored, dict)
            and isinstance(value, dict)
            and isinstance(stored.get("asked_at"), str)
            and isinstance(value.get("asked_at"), str)
            and datetime.fromisoformat(stored["asked_at"]).astimezone(UTC)
            >= datetime.fromisoformat(value["asked_at"]).astimezone(UTC)
        ):
            return False
        self.values[FUTURES_KEEPER_REQUEST] = value
        self.writers[FUTURES_KEEPER_REQUEST] = updated_by
        return True


class FakeTables(KeeperTables):
    """The database side in memory.

    Attributes:
        instructions: What the settings say.
        signal: What the strategy has decided.
        records: The table.
        failures: Names of the methods that fail right now.
        stop_latched: The stop at the live send claim, independent of the earlier instructions.
        loss_trips: First loss trip for each wallet and mode.
        loss_unknown_since: Start of an unreadable loss episode for each wallet and mode.
        loss_usd_rate: Synthetic USD per EUR for guard tests.
        active_wallets: Wallets with active futures keeper credentials.
    """

    def __init__(self) -> None:
        """Start with the switch on and one target, for ETH."""
        self.instructions = KeeperInstructions("on", {ETH: TARGET}, None, None)
        self.signal: KeeperWish | None = None
        self.records: list[KeeperRecord] = []
        self.failures: set[str] = set()
        self.stop_latched = False
        self.is_turned_off = False
        self.loss_trips: dict[tuple[str, KeeperMode], KeeperLossTrip] = {}
        self.loss_account_mismatch: set[tuple[str, KeeperMode]] = set()
        self.account_digest: str | None = ACCOUNT_DIGEST
        self.round_losses: dict[str, Decimal] = {}
        self.unknown_loss_rounds: set[str] = set()
        self.foreign_positions: dict[str, datetime] = {}
        self.loss_unknown_since: dict[tuple[str, KeeperMode], datetime] = {}
        self.loss_usd_rate: Decimal | None = Decimal(10)
        self.active_wallets: tuple[str, ...] = (WALLET,)
        self.manual_requests: dict[str, ManualKeeperRequest] = {}
        self.manual_keys: dict[tuple[str, str], str] = {}

    def _active_manual_rows(self) -> tuple[ManualKeeperRequest, ...]:
        """Return active live manual requests ordered oldest first."""
        rows = [
            row
            for row in self.manual_requests.values()
            if (row.action == "open" and row.status in ACTIVE_OPEN_STATUSES)
            or (row.action == "close" and row.status in ACTIVE_CLOSE_STATUSES)
        ]
        return tuple(sorted(rows, key=lambda row: (row.asked_at, row.public_id)))

    def answer(self, method: str) -> None:
        """Fail if the test wants this method to fail."""
        if method in self.failures:
            raise TimeoutError(method)

    async def read_instructions(self) -> KeeperInstructions:
        """Return what the test has set."""
        self.answer("read_instructions")
        if self.manual_requests:
            return replace(self.instructions, manual_requests=self._active_manual_rows())
        return self.instructions

    @override
    async def manual_close_is_current(self, request: ManualKeeperRequest) -> bool:
        """Treat the fake venue as the same account while the fake row is still active."""
        self.answer("manual_close_is_current")
        return request.public_id in self.manual_requests

    @override
    async def active_keeper_wallets(self, now: datetime) -> tuple[str, ...]:
        """Return the configured wallet list unless its lookup fails."""
        self.answer("active_keeper_wallets")
        return self.active_wallets

    async def read_wish(self, target: KeeperTarget, now: datetime) -> KeeperWish | None:
        """Return the signal of the strategy in the target."""
        self.answer("read_wish")
        assert target.strategy_name == "example"
        return self.signal

    async def load(self, mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Return the records of a mode."""
        self.answer("load")
        found: dict[KeeperScope, list[KeeperRecord]] = {}
        for record in self.records:
            if record.order.scope.mode == mode:
                found.setdefault(record.order.scope, []).append(record)
        return found

    async def save(self, records: Sequence[KeeperRecord]) -> int:
        """Store what is new."""
        self.answer("save")
        known = {(record.order, record.event) for record in self.records}
        news = [record for record in records if (record.order, record.event) not in known]
        self.records.extend(news)
        return len(news)

    @override
    async def claim_live_opening(
        self,
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        claim_clock: Callable[[], datetime] | None = None,
    ) -> bool:
        """Store the opening record only if the stop and manual binding allow it."""
        scope = record.order.scope
        if (scope.mode, record.order.purpose, record.event) != ("live", "open", SENT):
            raise ValueError("A live opening claim needs its sent record")
        if (
            self.stop_latched
            or (scope.wallet_public_id, "live") in self.loss_trips
            or scope.wallet_public_id in self.foreign_positions
        ):
            return False
        if manual_request_id is not None:
            row = self.manual_requests.get(manual_request_id)
            effective_now = record.happened_at if claim_clock is None else claim_clock()
            if (
                row is None
                or row.action != "open"
                or row.status not in ("queued", "claimed")
                or (
                    row.first_sent_client_order_id is not None
                    and row.first_sent_client_order_id != record.order.client_order_id
                )
                or (row.expires_at is not None and effective_now >= row.expires_at)
            ):
                return False
            self.manual_requests[row.public_id] = replace(
                row,
                status="claimed",
                round_number=record.order.round_number,
                trading_day=record.order.trading_day,
                first_sent_client_order_id=record.order.client_order_id,
            )
        return await self.save([record]) == 1

    def _sync_bound_manual(
        self,
        open_row: ManualKeeperRequest,
        close_row: ManualKeeperRequest | None,
        matched: KeeperRound,
        now: datetime,
    ) -> None:
        """Advance one bound in-memory manual open (and optional close child) from round facts."""
        has_opened = (
            matched.held > 0
            or any(state.outcome == ACCEPTED for state in matched.openings)
            or any(state.executed > 0 for state in matched.closings)
        )
        if has_opened:
            new_status = (
                "closed" if matched.is_over else ("closing" if matched.closings else "open")
            )
            self.manual_requests[open_row.public_id] = replace(open_row, status=new_status)
            if close_row is not None:
                close_status = (
                    "closed" if matched.is_over else ("closing" if matched.closings else "claimed")
                )
                self.manual_requests[close_row.public_id] = replace(close_row, status=close_status)
            return
        if matched.is_over:
            outcome = matched.openings[0].outcome
            if outcome in (EXPIRED, None):
                self.manual_requests[open_row.public_id] = replace(open_row, status="expired")
            else:
                self.manual_requests[open_row.public_id] = replace(
                    open_row, status="refused", refusal_code=f"venue_{outcome}"
                )
        elif (
            matched.openings[0].outcome is None
            and open_row.status == "claimed"
            and now - matched.openings[0].sent_at > SEND_WINDOW
        ):
            self.manual_requests[open_row.public_id] = replace(open_row, status="venue_unknown")

    @override
    async def sync_manual_requests(
        self, scope: KeeperScope, rounds: Sequence[KeeperRound], now: datetime
    ) -> None:
        """Advance in-memory manual request rows from the current round facts."""
        self.answer("sync_manual_requests")
        active = [
            row
            for row in self._active_manual_rows()
            if row.wallet_public_id == scope.wallet_public_id and row.instrument == scope.instrument
        ]
        open_row = next((row for row in active if row.action == "open"), None)
        if open_row is None:
            return
        close_row = next(
            (
                row
                for row in active
                if row.action == "close" and row.parent_open_public_id == open_row.public_id
            ),
            None,
        )
        if open_row.first_sent_client_order_id is None:
            if open_row.expires_at is not None and now >= open_row.expires_at:
                self.manual_requests[open_row.public_id] = replace(open_row, status="expired")
            elif any(
                item.first.round_number == 0
                and (not item.is_over or item.openings[0].sent_at >= open_row.asked_at)
                for item in rounds
            ):
                self.manual_requests[open_row.public_id] = replace(
                    open_row, status="refused", refusal_code=STRATEGY_CONFLICT_REASON
                )
            return
        matched = next(
            (
                item
                for item in rounds
                if item.openings[0].order.client_order_id == open_row.first_sent_client_order_id
            ),
            None,
        )
        if matched is not None:
            self._sync_bound_manual(open_row, close_row, matched, now)

    @override
    async def find_manual_request(
        self, actor_user_public_id: str, idempotency_key: str
    ) -> ManualKeeperRequest | None:
        """Look up one in-memory manual request by ``(actor, idempotency_key)``."""
        self.answer("find_manual_request")
        public_id = self.manual_keys.get((actor_user_public_id, idempotency_key))
        return None if public_id is None else self.manual_requests.get(public_id)

    @override
    async def get_manual_request(self, public_id: str) -> ManualKeeperRequest | None:
        """Fetch one in-memory manual request by UUID."""
        self.answer("get_manual_request")
        return self.manual_requests.get(public_id)

    @override
    async def enqueue_manual_open(
        self,
        request: KeeperRequest,
        *,
        idempotency_key: str,
        reference_price: Decimal | None,
        now: datetime,
    ) -> ManualKeeperRequest:
        """Store one in-memory live manual open request or return its idempotent replay."""
        self.answer("save_request")
        self.answer("enqueue_manual_open")
        key = normalize_idempotency_key(idempotency_key)
        for row in list(self.manual_requests.values()):
            if (
                row.action == "open"
                and row.status == "queued"
                and row.expires_at is not None
                and now >= row.expires_at
            ):
                self.manual_requests[row.public_id] = replace(row, status="expired")
        existing_id = self.manual_keys.get((request.asked_by, key))
        if existing_id is not None:
            existing = self.manual_requests[existing_id]
            if (
                existing.action == "open"
                and existing.instrument == request.instrument
                and existing.side == request.side
                and existing.size == request.size
            ):
                return existing
            raise KeeperRequestConflictError(REQUEST_IDEMPOTENCY_CONFLICT)
        if any(row.action == "open" for row in self._active_manual_rows()):
            raise KeeperRequestConflictError(REQUEST_ACCOUNT_ACTIVE)
        row = ManualKeeperRequest(
            public_id=str(uuid7()),
            parent_open_public_id=None,
            wallet_public_id=WALLET,
            instrument=request.instrument,
            action="open",
            status="queued",
            side=request.side,
            size=request.size,
            asked_at=now,
            asked_by=request.asked_by,
            expires_at=now + TEST_PATIENCE,
            round_number=None,
            first_sent_client_order_id=None,
        )
        self.manual_requests[row.public_id] = row
        self.manual_keys[(request.asked_by, key)] = row.public_id
        return row

    def _handle_fake_open_close(
        self,
        open_row: ManualKeeperRequest,
        asked_by: str,
        *,
        idempotency_key: str | None,
        now: datetime,
    ) -> ManualKeeperRequest | None:
        """Apply close/cancel semantics to an active in-memory manual open row."""
        if open_row.status == "queued":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_OPEN)
            refused = replace(open_row, status="refused", refusal_code="operator_cancelled")
            self.manual_requests[open_row.public_id] = refused
            return refused
        if open_row.status == "closing":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_OPEN)
            return open_row
        if open_row.status != "open":
            if idempotency_key is not None:
                raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_OPEN)
            return None
        if any(
            row.action == "close" and row.parent_open_public_id == open_row.public_id
            for row in self._active_manual_rows()
        ):
            if idempotency_key is None:
                return None
            raise KeeperRequestConflictError(REQUEST_CLOSE_ALREADY_ACTIVE)
        key = str(uuid7()) if idempotency_key is None else idempotency_key
        row = ManualKeeperRequest(
            public_id=str(uuid7()),
            parent_open_public_id=open_row.public_id,
            wallet_public_id=open_row.wallet_public_id,
            instrument=open_row.instrument,
            action="close",
            status="queued",
            side=None,
            size=None,
            asked_at=now,
            asked_by=asked_by,
            expires_at=None,
            round_number=open_row.round_number,
            trading_day=open_row.trading_day,
            first_sent_client_order_id=open_row.first_sent_client_order_id,
        )
        self.manual_requests[row.public_id] = row
        self.manual_keys[(asked_by, key)] = row.public_id
        return row

    @override
    async def enqueue_manual_close(
        self,
        instrument: str,
        asked_by: str,
        *,
        idempotency_key: str | None,
        now: datetime,
    ) -> ManualKeeperRequest | None:
        """Store one in-memory live manual close child for an active manual open."""
        self.answer("save_request")
        self.answer("enqueue_manual_close")
        key = None if idempotency_key is None else normalize_idempotency_key(idempotency_key)
        if key is not None:
            existing_id = self.manual_keys.get((asked_by, key))
            if existing_id is not None:
                existing = self.manual_requests[existing_id]
                if existing.action == "close" and existing.instrument == instrument:
                    return existing
                raise KeeperRequestConflictError(REQUEST_IDEMPOTENCY_CONFLICT)
        open_row = next(
            (
                row
                for row in self._active_manual_rows()
                if row.action == "open" and row.instrument == instrument
            ),
            None,
        )
        if open_row is None:
            if key is not None:
                raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_FOUND)
            return None
        return self._handle_fake_open_close(open_row, asked_by, idempotency_key=key, now=now)

    @override
    async def claim_rehearsal_opening(self, record: KeeperRecord) -> bool:
        """Store a rehearsal opening only while its scoped stop is clear."""
        return await self._claim_opening(record, "dry_run")

    async def _claim_opening(self, record: KeeperRecord, mode: KeeperMode) -> bool:
        """Model the opening claim across the same wallet and mode as the loss trip."""
        scope = record.order.scope
        if (scope.mode, record.order.purpose, record.event) != (mode, "open", SENT):
            raise ValueError(f"A {mode} opening claim needs its sent record")
        if mode == "live" and self.stop_latched:
            return False
        return (scope.wallet_public_id, mode) not in self.loss_trips and await self.save(
            [record]
        ) == 1

    @override
    async def read_loss_state(self, wallet_public_id: str, mode: KeeperMode) -> KeeperLossState:
        """Return the scoped trip, unless the loss-state read fails."""
        self.answer("read_loss_state")
        key = str(UUID(wallet_public_id)), mode
        trip = self.loss_trips.get(key)
        return KeeperLossState(
            trip,
            unknown_since=self.loss_unknown_since.get(key),
            last_trip_at=trip.tripped_at if trip is not None else None,
            account_digest=trip.account_digest if trip is not None else None,
            account_mismatch=key in self.loss_account_mismatch,
            foreign_position_since=self.foreign_positions.get(key[0]) if mode == "live" else None,
        )

    @override
    async def read_account_digest(self) -> str | None:
        """Return synthetic account identity unless its read fails."""
        self.answer("read_account_digest")
        return self.account_digest

    @override
    async def record_loss_rounds(self, observation: KeeperLossObservation) -> dict[str, Decimal]:
        """Retain the newest open loss and surface missing outcomes to the fake tests."""
        self.answer("record_loss_rounds")
        self.round_losses.update(observation.open_losses)
        self.unknown_loss_rounds.update(observation.unknown_rounds)
        return {
            round_id: self.round_losses[round_id]
            for round_id in observation.unknown_rounds
            if round_id in self.round_losses
        }

    @override
    async def read_loss_usd_rate(self, now: datetime) -> Decimal | None:
        """Return a synthetic conversion unless the test simulates unavailable FX."""
        self.answer("read_loss_usd_rate")
        return self.loss_usd_rate

    @override
    async def set_foreign_position(
        self, wallet_public_id: str, observed_at: datetime, *, present: bool
    ) -> bool:
        """Keep the original start time until an attributable snapshot clears it."""
        self.answer("set_foreign_position")
        if present:
            self.foreign_positions.setdefault(wallet_public_id, observed_at)
        else:
            self.foreign_positions.pop(wallet_public_id, None)
        return True

    @override
    async def set_loss_unknown(
        self,
        wallet_public_id: str,
        mode: KeeperMode,
        since: datetime | None,
        *,
        account_mismatch: bool = False,
    ) -> bool:
        """Start or clear a scoped unreadable episode without changing its original start."""
        self.answer("set_loss_unknown")
        key = str(UUID(wallet_public_id)), mode
        old = self.loss_unknown_since.get(key)
        previous_mismatch = key in self.loss_account_mismatch
        if account_mismatch:
            self.loss_account_mismatch.add(key)
        else:
            self.loss_account_mismatch.discard(key)
        if since is None:
            self.loss_unknown_since.pop(key, None)
        elif previous_mismatch != account_mismatch:
            self.loss_unknown_since[key] = since
        else:
            self.loss_unknown_since.setdefault(key, since)
        return old != self.loss_unknown_since.get(key)

    @override
    async def trip_loss(
        self, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
    ) -> KeeperLossTrip:
        """Retain the first trip, unless writing the trip fails."""
        self.answer("trip_loss")
        return self.loss_trips.setdefault((trip.wallet_public_id, trip.mode), trip)

    async def turn_off_for_loss(self, trip: KeeperLossTrip) -> bool:
        """Turn off live trading only while this trip is the current one."""
        if (
            not self.instructions.allows(trip.mode)
            or self.loss_trips.get((trip.wallet_public_id, trip.mode)) != trip
        ):
            return False
        await self.turn_off()
        return True

    async def save_request(self, request: KeeperRequest) -> None:
        """Store the request of an operator in the instructions."""
        self.answer("save_request")
        if request.mode == "live":
            self.instructions = replace(self.instructions, request=request.document)
        else:
            self.instructions = replace(self.instructions, rehearsal=request.document)

    @override
    async def save_request_if_newer(self, request: KeeperRequest) -> bool:
        """Store a live request only when no equal-or-newer live request is stored."""
        self.answer("save_request")
        stored = self.instructions.request
        if (
            isinstance(stored, dict)
            and isinstance(stored.get("asked_at"), str)
            and datetime.fromisoformat(stored["asked_at"]).astimezone(UTC) >= request.asked_at
        ):
            return False
        self.instructions = replace(self.instructions, request=request.document)
        return True

    async def replace_rehearsal(self, request: KeeperRequest, expected: JsonValue) -> bool:
        """Store a rehearsal unless another one arrived since it was read."""
        self.answer("replace_rehearsal")
        if self.instructions.rehearsal != expected:
            return False
        await self.save_request(request)
        return True

    async def turn_off(self) -> None:
        """Remember that the switch was turned off."""
        self.answer("turn_off")
        self.is_turned_off = True


class FakeKraken:
    """A Kraken that executes every order at one price.

    Attributes:
        sizes: Positions, below zero for short ones.
        marks: Latest venue mark for each contract, independent of the execution price.
        sent: Orders that arrived.
        forbidden: Orders that should never have arrived. The loop catches every error of
            its venue, so an exception here would look like a lost reply. Every test has to
            check this list instead.
        accounts_read: How often the account was read.
        marks_read: How often a public ticker mark was read.
        asked: Orders whose fills were asked for.
        fills: List of fills. Only orders without an answer get into it.
        failures: Names of the methods that fail right now.
        problem: Problem that comes with the answers, or None. ``NO_REPLY`` means that the
            order is executed but its answer gets lost.
    """

    def __init__(self, tables: FakeTables, clock: FakeClock) -> None:
        """Start without a position."""
        self.tables, self.clock = tables, clock
        self.sizes = {ETH: NOTHING, BTC: NOTHING}
        self.marks: dict[str, Decimal | None] = {ETH: PRICE, BTC: PRICE}
        self.sent: list[KeeperRecord] = []
        self.forbidden: list[KeeperRecord] = []
        self.accounts_read = 0
        self.marks_read = 0
        self.asked: list[list[KeeperOrder]] = []
        self.fills: list[KeeperRecord] = []
        self.failures: set[str] = set()
        self.problem: str | None = None

    def answer(self, method: str) -> None:
        """Fail if the test wants this method to fail."""
        if method in self.failures:
            raise KeeperVenueError(f"{method} has no reply")

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Return the position of a contract."""
        self.answer("read_position")
        now = self.clock()
        mark = self.marks.get(instrument)
        return KeeperPosition(
            self.sizes[instrument],
            now,
            now,
            1,
            mark_price=mark,
            mark_at=now if mark is not None else None,
        )

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Return an account that allows an opening order."""
        self.accounts_read += 1
        self.answer("read_account")
        now = self.clock()
        return KeeperAccount(now, 0, Decimal(60), PRICE, now)

    async def read_mark(self, instrument: str) -> tuple[Decimal, datetime] | None:
        """Read a configured public mark without touching account reads."""
        self.marks_read += 1
        self.answer("read_mark")
        mark = self.marks.get(instrument)
        if mark is None or not mark.is_finite() or mark <= NOTHING:
            return None
        return mark, self.clock()

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Return the known fills of some orders."""
        self.answer("read_fills")
        self.asked.append(list(orders))
        return tuple(fill for fill in self.fills if fill.order in orders)

    async def send(
        self, record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Execute an order. The record of an opening order has to be stored already."""
        is_stored = record.order.purpose == "close" or record in self.tables.records
        if record.event != SENT or not is_stored:
            self.forbidden.append(record)
        self.sent.append(record)
        if "send" in self.failures:
            raise RuntimeError("a mistake in the venue")
        size = self._execute(record)
        event = ACCEPTED if size else EMPTY
        answer = KeeperRecord(record.order, event, record.side, size, self.clock(), PRICE)
        if self.problem != NO_REPLY:
            return KeeperAnswer(answer, self.problem)
        name = f"{FILL_PREFIX}{len(self.fills)}"
        if size:
            self.fills.append(
                KeeperRecord(record.order, name, record.side, size, self.clock(), PRICE)
            )
        return KeeperAnswer(None, NO_REPLY)

    async def send_guarded(
        self,
        record: KeeperRecord,
        authorize: KeeperDispatchCheck,
        *,
        evidence: OpeningEvidence | None,
    ) -> KeeperAnswer:
        """Allow the simulated send only once the transport guard has accepted it."""
        if not await authorize():
            return KeeperAnswer(None, MANUAL_DISPATCH_REFUSED)
        return await self.send(record, evidence=evidence)

    def _execute(self, record: KeeperRecord) -> Decimal:
        """Change the position and return by how much. Closing orders only reduce it."""
        instrument, size = record.order.scope.instrument, record.size
        sign = 1 if record.side == TradeSideEnum.BUY else -1
        if record.order.purpose == "close":
            size = min(size, max(NOTHING, -sign * self.sizes[instrument]))
        self.sizes[instrument] += sign * size
        return size
