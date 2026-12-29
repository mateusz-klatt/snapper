"""A database, a Kraken and a clock for the tests of the futures target keeper's loop."""

import json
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
from uuid import uuid7
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveFlatOutcome
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_LIVE_EXIT
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import live_exit_replay_key
from snapper.application.futures_keeper.settings import read_live_exits
from snapper.application.futures_keeper.settings import read_live_flat_replay
from snapper.application.services.settings import SettingsService
from snapper.core.futures_keeper_requests import ACTIVE_CLOSE_STATUSES
from snapper.core.futures_keeper_requests import ACTIVE_OPEN_STATUSES
from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
from snapper.core.futures_keeper_requests import REQUEST_END_UNPROVEN
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import REQUEST_INVALID_STATE_TRANSITION
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import CLOSE_DEADLINE
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import KeeperNow

WALLET: Final = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
NATIVE_ACCOUNT: Final = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
CREDENTIAL: Final = "01975a8b-3c7d-7000-8000-cccccccccccc"
IDENTITY_PROOF: Final = "01975a8b-3c7d-7000-8000-dddddddddddd"
OWNER_ACTOR: Final = "01975a8b-3c7d-7000-8000-eeeeeeeeeeee"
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


def default_live_binding() -> KeeperAccountBinding:
    """Return a synthetic verified Kraken Futures production account binding for tests."""
    return KeeperAccountBinding(
        wallet_public_id=WALLET,
        native_account_id=NATIVE_ACCOUNT,
        environment="production",
        credential_public_id=CREDENTIAL,
        credential_timestamp=MIDNIGHT - timedelta(hours=1),
        identity_proof_public_id=IDENTITY_PROOF,
        identity_proof_digest="a" * 64,
    )


LOADED: Final = default_live_binding().credential
"""The key that the loop of a test signs with."""


def at(clock: str) -> datetime:
    """Return a moment of the day on which every test plays."""
    hour, minute, *second = (int(part) for part in clock.split(":"))
    return MIDNIGHT + timedelta(hours=hour, minutes=minute, seconds=sum(second))


def scope_of(instrument: str = ETH, mode: KeeperMode = "live") -> KeeperScope:
    """Return the scope of the only wallet."""
    return KeeperScope(WALLET, mode, instrument)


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
    async def stage_futures_keeper_live_exit(
        self,
        session: AsyncSession,
        storage_key: str,
        intent: JsonObject,
        updated_by: str,
        *,
        now: datetime,
        legacy_instrument_key: str | None = None,
        replay_key: str | None = None,
    ) -> tuple[JsonObject, str]:
        """Prepare the merged exit mapping in memory without publishing before commit."""
        _ = (session, updated_by, now, legacy_instrument_key)
        existing = self.values.get(FUTURES_KEEPER_LIVE_EXIT)
        mapping: JsonObject = dict(existing) if isinstance(existing, dict) else {}
        if replay_key is not None and replay_key in mapping:
            return mapping, json.dumps(mapping)
        if replay_key is not None:
            mapping[replay_key] = intent
        mapping[storage_key] = intent
        return mapping, json.dumps(mapping)

    @override
    async def publish_staged_setting(
        self,
        key: str,
        value: JsonValue,
        serialized: str,
        updated_by: str,
        *,
        now: datetime,
    ) -> None:
        """Publish the staged setting after the caller's database commit succeeds."""
        _ = (serialized, now)
        self.values[key] = value
        self.writers[key] = updated_by


class FakeTables(KeeperTables):
    """The database side in memory.

    Attributes:
        instructions: What the settings say.
        signal: What the strategy has decided.
        records: The keeper journal table.
        manual_requests: Durable live manual open/close rows keyed by UUID.
        live_binding: Active verified Kraken Futures account binding.
        proofs: What Kraken has said about the keys of the wallet, one entry per key.
        failures: Names of the methods that fail right now.
        stop_latched: The stop at the live send claim, independent of earlier instructions.
    """

    def __init__(self) -> None:
        """Start with the switch on and one target, for ETH."""
        self.instructions = KeeperInstructions("on", {ETH: TARGET}, None, None)
        self.signal: KeeperWish | None = None
        self.records: list[KeeperRecord] = []
        self.manual_requests: dict[str, LiveManualRequest] = {}
        self.live_binding = default_live_binding()
        self.exit_binding: KeeperAccountBinding | None = None
        self.running_account: KeeperVerifiedAccount | None = None
        self.legacy_close_absent: tuple[bool, datetime | None] = (False, None)
        self.proofs = [default_live_binding()]
        self.failures: set[str] = set()
        self.stop_latched = False
        self.is_turned_off = False

    def answer(self, method: str) -> None:
        """Fail if the test wants this method to fail."""
        if method in self.failures:
            raise TimeoutError(method)

    async def read_instructions(self) -> KeeperInstructions:
        """Return what the test has set."""
        self.answer("read_instructions")
        return self.instructions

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

    def _fake_flat_blocks(
        self,
        scope: KeeperScope,
        key: KeeperAccountBinding | KeeperVerifiedAccount | None,
        decided_at: datetime | None,
    ) -> bool:
        """Report whether an in-memory live exit intent supersedes ``decided_at``."""
        if decided_at is None or key is None:
            return False
        try:
            exits = read_live_exits(self.instructions.live_exits, scope)
        except ValueError:
            return True
        decided_utc = decided_at.astimezone(UTC)
        return any(
            (item.wallet_public_id, item.native_account_id, item.environment)
            == (key.wallet_public_id, key.native_account_id, key.environment)
            and decided_utc <= item.asked_at.astimezone(UTC)
            for item in exits
        )

    @override
    async def claim_live_opening(
        self,
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        key: KeeperAccountBinding | KeeperVerifiedAccount | None = None,
        now: KeeperNow | None = None,
        decided_at: datetime | None = None,
    ) -> bool:
        """Store the opening record and optional manual round binding if the stop lets it through."""
        if self.stop_latched:
            return False
        effective_decided = decided_at
        if manual_request_id is not None and effective_decided is None:
            existing_req = self.manual_requests.get(manual_request_id)
            if existing_req is not None:
                effective_decided = existing_req.created_at
        if self._fake_flat_blocks(record.order.scope, key, effective_decided):
            if manual_request_id is not None and manual_request_id in self.manual_requests:
                moment = now() if callable(now) else now
                check_now = (moment or datetime.now(UTC)).astimezone(UTC)
                self.manual_requests[manual_request_id] = replace(
                    self.manual_requests[manual_request_id],
                    status="refused",
                    refusal_code=OPERATOR_FLAT_REASON,
                    resolved_at=check_now,
                )
            return False
        if manual_request_id is None:
            return await self.save([record]) == 1
        row = self.manual_requests.get(manual_request_id)
        if (
            row is None
            or row.status != "claimed"
            or not isinstance(key, KeeperAccountBinding)
            or not row.is_made_with(key)
        ):
            return False
        moment = now() if callable(now) else now
        check_now = (moment or datetime.now(UTC)).astimezone(UTC)
        if row.expires_at is not None and check_now >= row.expires_at:
            self.manual_requests[manual_request_id] = replace(
                row, status="expired", resolved_at=check_now
            )
            return False
        if await self.save([record]) != 1:
            return False
        self.manual_requests[manual_request_id] = replace(
            row,
            trading_day=record.order.trading_day,
            round_number=record.order.round_number,
            first_sent_client_order_id=record.order.client_order_id,
        )
        return True

    @override
    async def save_live_exit(
        self, intent: LiveExitIntent, *, idempotency_key: str | None = None
    ) -> LiveExitIntent:
        """Store an account- and round-scoped early live exit intent in instructions."""
        self.answer("save_live_exit")
        existing = self.instructions.live_exits
        mapping: JsonObject = dict(existing) if isinstance(existing, dict) else {}
        replay_key = (
            None
            if idempotency_key is None
            else live_exit_replay_key(intent.asked_by, idempotency_key)
        )
        if replay_key is not None and replay_key in mapping:
            replayed = read_live_flat_replay(mapping, intent.asked_by, idempotency_key or "")
            assert replayed is not None
            return replayed
        if replay_key is not None:
            mapping[replay_key] = intent.document
        mapping[intent.storage_key] = intent.document
        self.instructions = replace(self.instructions, live_exits=mapping)
        return intent

    @override
    async def find_live_flat_replay(
        self, asked_by: str, idempotency_key: str
    ) -> LiveExitIntent | None:
        """Return a stored keyed live flat replay record from in-memory instructions."""
        self.answer("find_live_flat_replay")
        return read_live_flat_replay(self.instructions.live_exits, asked_by, idempotency_key)

    @override
    async def commit_live_flat(
        self,
        request: KeeperRequest,
        account: KeeperAccountBinding | KeeperVerifiedAccount,
        binding: KeeperAccountBinding | None,
        *,
        now: datetime,
        idempotency_key: str | None = None,
    ) -> LiveFlatOutcome:
        """Atomically select any open live target or store a cutoff in memory."""
        self.answer("commit_live_flat")
        if idempotency_key is not None:
            existing = read_live_flat_replay(
                self.instructions.live_exits, request.asked_by, idempotency_key
            )
            if existing is not None:
                return LiveFlatOutcome(kind="replay", intent=existing)
        loaded = await self.load("live")
        open_rounds = [
            item
            for scope, records in loaded.items()
            if scope.instrument == request.instrument
            and scope.wallet_public_id == account.wallet_public_id
            for item in read_rounds(records)
            if not item.is_over
        ]
        active: tuple[LiveManualRequest, ...] = ()
        if binding is not None:
            try:
                active = await self.list_active_live_requests(
                    account.wallet_public_id, account.environment
                )
            except Exception:
                active = ()
        sent_cids = {item.openings[0].order.client_order_id for item in open_rounds}
        bound_open = next(
            (
                item
                for item in active
                if item.action == "open"
                and item.instrument == request.instrument
                and item.is_on(account)
                and item.first_sent_client_order_id is not None
                and (
                    item.status in ("open", "closing", "venue_unknown")
                    or (item.status == "claimed" and item.first_sent_client_order_id in sent_cids)
                )
            ),
            None,
        )
        if bound_open is not None and binding is not None:
            close_req = NewKeeperCloseRequest(
                binding=binding,
                requested_by_user_public_id=request.asked_by,
                mode="live",
                parent_open_public_id=bound_open.public_id,
                idempotency_key=idempotency_key or str(uuid7()),
                allow_operator_override=True,
            )
            stored = await self.enqueue_live_close(close_req, now=now)
            return LiveFlatOutcome(kind="manual_close", close_request=stored)
        if open_rounds:
            target = open_rounds[0]
            intent = LiveExitIntent(
                wallet_public_id=account.wallet_public_id,
                native_account_id=account.native_account_id,
                environment=account.environment,
                instrument=request.instrument,
                trading_day=target.first.trading_day,
                round_number=target.first.round_number,
                first_sent_client_order_id=target.first.client_order_id,
                asked_at=now,
                asked_by=request.asked_by,
            )
            await self.save_live_exit(intent, idempotency_key=idempotency_key)
            return LiveFlatOutcome(kind="round_exit", intent=intent, target_round=target)
        cutoff = LiveExitIntent(
            wallet_public_id=account.wallet_public_id,
            native_account_id=account.native_account_id,
            environment=account.environment,
            instrument=request.instrument,
            asked_at=now,
            asked_by=request.asked_by,
        )
        await self.save_live_exit(cutoff, idempotency_key=idempotency_key)
        for item in active:
            if (
                item.action == "open"
                and item.instrument == request.instrument
                and item.is_on(account)
                and item.first_sent_client_order_id is None
                and item.created_at <= now
            ):
                try:
                    await self.mark_live_refused(item.public_id, OPERATOR_FLAT_REASON, now=now)
                except Exception:
                    continue
        return LiveFlatOutcome(kind="cutoff", intent=cutoff)

    @override
    async def verify_legacy_close_absent(
        self,
        client_order_id: str,
        instrument: str,
        *,
        wallet_public_id: str,
        environment: KeeperRequestEnvironment | None = None,
    ) -> tuple[bool, datetime | None]:
        """Return configured synthetic legacy-close verification outcome."""
        _ = (client_order_id, instrument, wallet_public_id, environment)
        self.answer("verify_legacy_close_absent")
        return self.legacy_close_absent

    async def save_request(self, request: KeeperRequest) -> None:
        """Store a rehearsal request in instructions."""
        self.answer("save_request")
        if request.mode == "live":
            raise ValueError("Live manual keeper requests must use the durable request store")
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

    @override
    async def resolve_live_binding(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperAccountBinding:
        """Return the configured synthetic binding."""
        self.answer("resolve_live_binding")
        return self.live_binding

    @override
    async def resolve_live_exit_binding(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperAccountBinding:
        """Return the configured exit binding (falling back to ``live_binding``)."""
        self.answer("resolve_live_exit_binding")
        return self.exit_binding if self.exit_binding is not None else self.live_binding

    @override
    async def resolve_live_running_account(
        self,
        *,
        wallet_public_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> KeeperVerifiedAccount | None:
        """Return the configured verified running account when set by a test."""
        self.answer("resolve_live_running_account")
        account = self.running_account
        if account is None:
            return None
        if wallet_public_id is not None and account.wallet_public_id != wallet_public_id:
            return None
        if environment is not None and account.environment != environment:
            return None
        return account

    @override
    async def resolve_loaded_binding(
        self, wallet_public_id: str, credential: KeeperCredential
    ) -> KeeperAccountBinding:
        """Return the account of a key, if there is a proof for exactly this one."""
        self.answer("resolve_loaded_binding")
        for proof in self.proofs:
            if (proof.wallet_public_id, proof.credential) == (wallet_public_id, credential):
                return proof
        raise KeeperRequestValidationError(REQUEST_INVALID_IDENTITY)

    @override
    async def enqueue_live_open(
        self, request: NewKeeperOpenRequest, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Store one in-memory live manual open request."""
        self.answer("enqueue_live_open")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        slot = request.binding.account_slot(request.mode)
        for existing in self.manual_requests.values():
            if (
                existing.slot == slot
                and existing.action == "open"
                and existing.status == "queued"
                and existing.expires_at is not None
                and existing.expires_at <= current
            ):
                self.manual_requests[existing.public_id] = replace(
                    existing, status="expired", resolved_at=current
                )
        for existing in self.manual_requests.values():
            if (
                existing.requested_by_user_public_id == request.requested_by_user_public_id
                and existing.idempotency_key == request.idempotency_key
            ):
                return existing
        if any(
            row.slot == slot and row.action == "open" and row.status in ACTIVE_OPEN_STATUSES
            for row in self.manual_requests.values()
        ):
            raise KeeperRequestConflictError(REQUEST_ACCOUNT_ACTIVE)
        row = LiveManualRequest(
            public_id=str(uuid7()),
            parent_open_public_id=None,
            wallet_public_id=request.binding.wallet_public_id,
            native_account_id=request.binding.native_account_id,
            environment=request.binding.environment,
            credential_public_id=request.binding.credential_public_id,
            credential_timestamp=request.binding.credential_timestamp,
            identity_proof_public_id=request.binding.identity_proof_public_id,
            identity_proof_digest=request.binding.identity_proof_digest,
            requested_by_user_public_id=request.requested_by_user_public_id,
            mode=request.mode,
            instrument=request.instrument,
            action="open",
            idempotency_key=request.idempotency_key,
            side=request.side,
            size=request.size,
            reference_price=request.reference_price,
            reference_price_at=request.reference_price_at,
            trading_day=None,
            round_number=None,
            first_sent_client_order_id=None,
            status="queued",
            refusal_code=None,
            created_at=current,
            expires_at=current + request.valid_for,
            claimed_at=None,
            opened_at=None,
            resolved_at=None,
        )
        self.manual_requests[row.public_id] = row
        return row

    @override
    async def enqueue_live_close(
        self, request: NewKeeperCloseRequest, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Store one in-memory live child close request."""
        self.answer("enqueue_live_close")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        parent = self.manual_requests.get(request.parent_open_public_id)
        if parent is None or parent.action != "open":
            raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_FOUND)
        has_sent = any(
            record.order.client_order_id == parent.first_sent_client_order_id
            and record.order.purpose == "open"
            and record.event == SENT
            for record in self.records
        )
        if (
            parent.status not in ("open", "venue_unknown", "claimed")
            or parent.first_sent_client_order_id is None
            or (parent.status == "claimed" and not has_sent)
        ):
            raise KeeperRequestConflictError(REQUEST_CLOSE_TARGET_NOT_OPEN)
        if any(
            row.parent_open_public_id == parent.public_id
            and row.action == "close"
            and row.status in ACTIVE_CLOSE_STATUSES
            for row in self.manual_requests.values()
        ):
            raise KeeperRequestConflictError(REQUEST_CLOSE_ALREADY_ACTIVE)
        row = LiveManualRequest(
            public_id=str(uuid7()),
            parent_open_public_id=parent.public_id,
            wallet_public_id=parent.wallet_public_id,
            native_account_id=parent.native_account_id,
            environment=parent.environment,
            credential_public_id=request.binding.credential_public_id,
            credential_timestamp=request.binding.credential_timestamp,
            identity_proof_public_id=request.binding.identity_proof_public_id,
            identity_proof_digest=request.binding.identity_proof_digest,
            requested_by_user_public_id=request.requested_by_user_public_id,
            mode=parent.mode,
            instrument=parent.instrument,
            action="close",
            idempotency_key=request.idempotency_key,
            side=None,
            size=None,
            reference_price=None,
            reference_price_at=None,
            trading_day=parent.trading_day,
            round_number=parent.round_number,
            first_sent_client_order_id=parent.first_sent_client_order_id,
            status="queued",
            refusal_code=None,
            created_at=current,
            expires_at=None,
            claimed_at=None,
            opened_at=None,
            resolved_at=None,
        )
        self.manual_requests[row.public_id] = row
        assert (
            row.trading_day is not None
            and row.round_number is not None
            and row.first_sent_client_order_id is not None
        )
        await self.save_live_exit(
            LiveExitIntent(
                wallet_public_id=row.wallet_public_id,
                native_account_id=row.native_account_id,
                environment=row.environment,
                instrument=row.instrument,
                trading_day=row.trading_day,
                round_number=row.round_number,
                first_sent_client_order_id=row.first_sent_client_order_id,
                asked_at=row.created_at,
                asked_by=row.requested_by_user_public_id,
            ),
            idempotency_key=row.idempotency_key,
        )
        return row

    @override
    async def get_live_request(self, public_id: str) -> LiveManualRequest | None:
        """Return one in-memory live manual request."""
        self.answer("get_live_request")
        return self.manual_requests.get(public_id)

    @override
    async def find_live_request_by_idempotency_key(
        self, requested_by_user_public_id: str, idempotency_key: str
    ) -> LiveManualRequest | None:
        """Return what an operator has asked for with this key."""
        self.answer("find_live_request_by_idempotency_key")
        wanted = (requested_by_user_public_id, idempotency_key)
        for row in self.manual_requests.values():
            if (row.requested_by_user_public_id, row.idempotency_key) == wanted:
                return row
        return None

    @override
    async def latest_live_request(self) -> LiveManualRequest | None:
        """Return the newest in-memory live manual request."""
        self.answer("latest_live_request")
        live = [row for row in self.manual_requests.values() if row.mode == "live"]
        if not live:
            return None
        return max(live, key=lambda row: (row.created_at, row.public_id))

    @override
    async def list_active_live_requests(
        self, wallet_public_id: str, environment: KeeperRequestEnvironment | None = None
    ) -> tuple[LiveManualRequest, ...]:
        """Return active in-memory live manual requests for ``wallet_public_id``."""
        self.answer("list_active_live_requests")
        active = [
            row
            for row in self.manual_requests.values()
            if row.wallet_public_id == wallet_public_id
            and environment in (None, row.environment)
            and row.mode == "live"
            and (
                (row.action == "open" and row.status in ACTIVE_OPEN_STATUSES)
                or (row.action == "close" and row.status in ACTIVE_CLOSE_STATUSES)
            )
        ]
        return tuple(sorted(active, key=lambda row: (row.created_at, row.public_id)))

    @override
    async def latest_live_close_times(
        self,
        wallet_public_id: str,
        *,
        native_account_id: str | None = None,
        environment: KeeperRequestEnvironment | None = None,
    ) -> dict[str, datetime]:
        """Return latest non-refused in-memory live close timestamp per contract."""
        self.answer("latest_live_close_times")
        latest: dict[str, datetime] = {}
        for row in self.manual_requests.values():
            if (
                row.wallet_public_id == wallet_public_id
                and native_account_id in (None, row.native_account_id)
                and environment in (None, row.environment)
                and row.mode == "live"
                and row.action == "close"
                and row.status not in ("refused", "expired")
            ):
                prev = latest.get(row.instrument)
                if prev is None or row.created_at > prev:
                    latest[row.instrument] = row.created_at
        return latest

    @override
    async def claim_live_request(
        self,
        slot: KeeperAccountSlot,
        wallet_public_id: str,
        *,
        now: datetime | None = None,
    ) -> LiveManualRequest | None:
        """Claim the oldest queued request matching ``slot`` and ``wallet_public_id``."""
        self.answer("claim_live_request")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        queued = sorted(
            (
                row
                for row in self.manual_requests.values()
                if row.slot == slot
                and row.wallet_public_id == wallet_public_id
                and row.status == "queued"
            ),
            key=lambda row: (row.created_at, row.public_id),
        )
        if not queued:
            return None
        claimed = replace(queued[0], status="claimed", claimed_at=current)
        self.manual_requests[claimed.public_id] = claimed
        return claimed

    @override
    async def mark_live_open(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Transition a bound manual open to ``open``."""
        self.answer("mark_live_open")
        row = self.manual_requests[public_id]
        current = (now or datetime.now(UTC)).astimezone(UTC)
        updated = replace(row, status="open", opened_at=row.opened_at or current)
        self.manual_requests[public_id] = updated
        return updated

    @override
    async def mark_live_closing(self, public_id: str) -> LiveManualRequest:
        """Transition a manual close (and parent) or open parent to ``closing``."""
        self.answer("mark_live_closing")
        row = self.manual_requests[public_id]
        updated = replace(row, status="closing")
        self.manual_requests[public_id] = updated
        if row.action == "close" and row.parent_open_public_id is not None:
            parent = self.manual_requests[row.parent_open_public_id]
            if parent.opened_at is not None:
                self.manual_requests[parent.public_id] = replace(parent, status="closing")
        return updated

    @override
    async def mark_live_venue_unknown(self, public_id: str) -> LiveManualRequest:
        """Transition an in-flight manual request to ``venue_unknown``."""
        self.answer("mark_live_venue_unknown")
        updated = replace(self.manual_requests[public_id], status="venue_unknown")
        self.manual_requests[public_id] = updated
        return updated

    @override
    async def mark_live_closed(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Transition a manual close (and parent) or open parent to ``closed``."""
        self.answer("mark_live_closed")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        row = self.manual_requests[public_id]
        self.require_stored_end(row)
        updated = replace(row, status="closed", resolved_at=current)
        self.manual_requests[public_id] = updated
        if row.action == "close" and row.parent_open_public_id is not None:
            parent = self.manual_requests[row.parent_open_public_id]
            if parent.opened_at is not None:
                self.manual_requests[parent.public_id] = replace(
                    parent, status="closed", resolved_at=current
                )
            else:
                self.manual_requests[parent.public_id] = replace(
                    parent,
                    status="refused",
                    refusal_code=OPENING_UNKNOWN_REASON,
                    resolved_at=current,
                )
        elif row.action == "open":
            for child in list(self.manual_requests.values()):
                if (
                    child.parent_open_public_id == row.public_id
                    and child.status in ACTIVE_CLOSE_STATUSES
                ):
                    self.manual_requests[child.public_id] = replace(
                        child,
                        status="closed",
                        claimed_at=child.claimed_at or current,
                        resolved_at=current,
                    )
        return updated

    def require_stored_end(self, row: LiveManualRequest) -> None:
        """Refuse to end a request as long as nobody has stored the end of its round."""
        ends = (record.order for record in self.records if record.event == FINISHED)
        if row.first_sent_client_order_id not in {order.client_order_id for order in ends}:
            raise KeeperRequestConflictError(REQUEST_END_UNPROVEN)

    @override
    async def mark_live_refused(
        self, public_id: str, refusal_code: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Transition a pre-send manual request to ``refused``."""
        self.answer("mark_live_refused")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        updated = replace(
            self.manual_requests[public_id],
            status="refused",
            refusal_code=refusal_code,
            resolved_at=current,
        )
        self.manual_requests[public_id] = updated
        return updated

    @override
    async def mark_live_expired(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """Transition an overdue unbound manual open to ``expired``."""
        self.answer("mark_live_expired")
        current = (now or datetime.now(UTC)).astimezone(UTC)
        updated = replace(
            self.manual_requests[public_id],
            status="expired",
            resolved_at=current,
        )
        self.manual_requests[public_id] = updated
        return updated

    @override
    async def settle_live_open_no_execution(
        self,
        public_id: str,
        evidence: ConclusiveNoExecutionEvidence,
        *,
        now: datetime | None = None,
    ) -> LiveManualRequest:
        """Settle a bound open request with conclusive negative evidence."""
        self.answer("settle_live_open_no_execution")
        row = self.manual_requests[public_id]
        if row.action != "open" or row.first_sent_client_order_id != evidence.client_order_id:
            raise KeeperRequestConflictError(REQUEST_INVALID_STATE_TRANSITION)
        current = (now or datetime.now(UTC)).astimezone(UTC)
        updated = replace(
            row,
            status="expired" if evidence.kind == "venue_expired" else "refused",
            refusal_code=None if evidence.kind == "venue_expired" else evidence.reason,
            resolved_at=current,
        )
        self.manual_requests[public_id] = updated
        self._close_active_children(row.public_id, current)
        return updated

    @override
    async def settle_live_unknown_opening(
        self, public_id: str, *, now: datetime | None = None
    ) -> LiveManualRequest:
        """End a request whose opening order never got an answer."""
        self.answer("settle_live_unknown_opening")
        row = self.manual_requests[public_id]
        self.require_stored_end(row)
        if row.status not in ("claimed", "venue_unknown") or row.opened_at is not None:
            raise KeeperRequestConflictError(REQUEST_INVALID_STATE_TRANSITION)
        current = (now or datetime.now(UTC)).astimezone(UTC)
        updated = replace(
            row,
            status="refused",
            refusal_code=OPENING_UNKNOWN_REASON,
            resolved_at=current,
        )
        self.manual_requests[public_id] = updated
        self._close_active_children(row.public_id, current)
        return updated

    def _close_active_children(self, parent_id: str, current: datetime) -> None:
        """Close active child close requests once their parent open settles."""
        for child in list(self.manual_requests.values()):
            if (
                child.parent_open_public_id == parent_id
                and child.action == "close"
                and child.status in ACTIVE_CLOSE_STATUSES
            ):
                self.manual_requests[child.public_id] = replace(
                    child,
                    status="closed",
                    claimed_at=child.claimed_at or current,
                    resolved_at=current,
                )


class ProvenTables(KeeperTables):
    """The real tables, with a key whose account counts as proven."""

    @override
    async def resolve_loaded_binding(
        self, wallet_public_id: str, credential: KeeperCredential
    ) -> KeeperAccountBinding:
        """Return the account of the only key, as if Kraken had confirmed it."""
        assert credential == LOADED
        return replace(default_live_binding(), wallet_public_id=wallet_public_id)


class FakeKraken:
    """A Kraken that executes every order at one price.

    Attributes:
        sizes: Positions, below zero for short ones.
        sent: Orders that arrived.
        sent_deadlines: Request expiries passed with each sent order.
        forbidden: Orders that should never have arrived. The loop catches every error of
            its venue, so an exception here would look like a lost reply. Every test has to
            check this list instead.
        accounts_read: How often the account was read.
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
        self.sent: list[KeeperRecord] = []
        self.sent_deadlines: list[datetime | None] = []
        self.forbidden: list[KeeperRecord] = []
        self.accounts_read = 0
        self.asked: list[list[KeeperOrder]] = []
        self.fills: list[KeeperRecord] = []
        self.failures: set[str] = set()
        self.problem: str | None = None
        self.delay_no_reply: bool = False
        self.account_uid: str | None = None

    def answer(self, method: str) -> None:
        """Fail if the test wants this method to fail."""
        if method in self.failures:
            raise KeeperVenueError(f"{method} has no reply")

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Return the position of a contract."""
        self.answer("read_position")
        return KeeperPosition(self.sizes[instrument], self.clock(), self.clock(), 1)

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Return an account that allows an opening order."""
        self.accounts_read += 1
        self.answer("read_account")
        return KeeperAccount(self.clock(), 0, Decimal(60), PRICE, self.clock())

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Return the known fills of some orders."""
        self.answer("read_fills")
        self.asked.append(list(orders))
        return tuple(fill for fill in self.fills if fill.order in orders)

    async def reconcile_closings(
        self, closings: Collection[KeeperRecord]
    ) -> tuple[KeeperRecord, ...]:
        """Reconcile unanswered closing orders once past ``CLOSE_DEADLINE``."""
        self.answer("reconcile_closings")
        settled: list[KeeperRecord] = []
        for sent in closings:
            matched = [fill for fill in self.fills if fill.order == sent.order]
            if matched:
                settled.extend(matched)
            elif self.clock() > sent.happened_at + CLOSE_DEADLINE:
                settled.append(
                    KeeperRecord(
                        sent.order,
                        EXPIRED,
                        sent.side,
                        NOTHING,
                        self.clock(),
                        reason="not_found_after_deadline",
                    )
                )
        return tuple(settled)

    async def read_account_uid(self) -> str:
        """Return the simulated Kraken native account UID when configured for the test."""
        self.answer("read_account_uid")
        if self.account_uid is None:
            raise KeeperVenueError("read_account_uid not configured")
        return self.account_uid

    async def send(
        self, record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Execute an order. The record of an opening order has to be stored already."""
        is_stored = record.order.purpose == "close" or record in self.tables.records
        if record.event != SENT or not is_stored:
            self.forbidden.append(record)
        self.sent.append(record)
        self.sent_deadlines.append(expires_at)
        if "send" in self.failures:
            raise RuntimeError("a mistake in the venue")
        if self.problem == NO_REPLY and self.delay_no_reply:
            return KeeperAnswer(None, NO_REPLY)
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
