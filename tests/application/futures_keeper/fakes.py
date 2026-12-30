"""A database, a Kraken and a clock for the tests of the futures target keeper's loop."""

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
from zoneinfo import ZoneInfo

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.services.settings import SettingsService
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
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

    def answer(self, method: str) -> None:
        """Fail if the test wants this method to fail."""
        if method in self.failures:
            raise TimeoutError(method)

    async def read_instructions(self) -> KeeperInstructions:
        """Return what the test has set."""
        self.answer("read_instructions")
        return self.instructions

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
    async def claim_live_opening(self, record: KeeperRecord) -> bool:
        """Store a live opening only while the global and scoped stops are clear."""
        return await self._claim_opening(record, "live")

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

    def _execute(self, record: KeeperRecord) -> Decimal:
        """Change the position and return by how much. Closing orders only reduce it."""
        instrument, size = record.order.scope.instrument, record.size
        sign = 1 if record.side == TradeSideEnum.BUY else -1
        if record.order.purpose == "close":
            size = min(size, max(NOTHING, -sign * self.sizes[instrument]))
        self.sizes[instrument] += sign * size
        return size
