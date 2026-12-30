"""The database side of the futures target keeper.

Every call ends after a few seconds. A database that hangs must not keep the loop from
closing a position in time.
"""

import asyncio
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from uuid import UUID
from uuid import uuid7

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import read_switch
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import stored_usd_fx_rate
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import total_result
from snapper.core.json_types import JsonValue
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossReset
from snapper.data.futures_keeper_loss_store import KeeperLossResetError
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_loss_store import insert_keeper_loss_trip
from snapper.data.futures_keeper_loss_store import lock_keeper_loss_scope
from snapper.data.futures_keeper_loss_store import read_keeper_loss_state
from snapper.data.futures_keeper_loss_store import store_keeper_loss_reset
from snapper.data.futures_keeper_loss_store import write_keeper_loss_unknown
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.futures_target_keeper_store import load_keeper_scope_rounds
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import Setting
from snapper.data.repository import Repository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from snapper.data.repository import where_open_setting

__all__ = [
    "DATABASE_PATIENCE",
    "KeeperLossReset",
    "KeeperLossResetError",
    "KeeperLossState",
    "KeeperLossTrip",
    "KeeperTables",
]

DATABASE_PATIENCE: Final[float] = 5.0
"""Longest wait in seconds for one of the calls below."""


async def _lock_keeper_switch(session: AsyncSession) -> Setting | None:
    """Lock the active setting version while the scoped decision is made."""
    query = select(Setting).where(*where_open_setting(FUTURES_KEEPER_SWITCH)).with_for_update()
    return await session.scalar(query)


async def _require_loss_reset_switch_off(session: AsyncSession, mode: KeeperMode) -> None:
    """Hold the active switch version while verifying that the selected mode is off."""
    row = await _lock_keeper_switch(session)
    if row is None or row.is_encrypted or row.value not in {"off", "on", "dry_run"}:
        raise KeeperLossResetError(
            "Set the keeper switch explicitly before resetting the loss guard"
        )
    if row.value == ("on" if mode == "live" else "dry_run"):
        raise KeeperLossResetError(
            "Switch the selected keeper mode off before resetting its loss guard"
        )


def _settled_for_loss_reset(item: KeeperRound, mode: KeeperMode, now: datetime) -> bool:
    """Require resolved rounds and no uncertain live orders for the realized baseline."""
    if not item.is_over or item.held or item.has_unknown_result:
        return False
    if item.finished_at is not None and item.finished_at > now:
        return False
    return mode == "dry_run" or all(
        state.outcome is not None or state.executed == state.size
        for state in (*item.openings, *item.closings)
    )


class KeeperTables:
    """Reads and writes everything that the loop needs from the database.

    Every method raises whatever goes wrong, and ``TimeoutError`` when it takes too long.
    """

    def __init__(self, repository: Repository, settings: SettingsService) -> None:
        """Remember where to read and write.

        Args:
            repository: Database of signals, records and the stop.
            settings: Settings, always read from the database and never from the cache.
        """
        self._repository = repository
        self._settings = settings

    async def read_instructions(self) -> KeeperInstructions:
        """Read the settings of the keeper, the trading mode and the stop.

        Returns:
            What they say right now.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            fresh = self._settings.get_setting_fresh
            return KeeperInstructions(
                switch=read_switch(await fresh(FUTURES_KEEPER_SWITCH)),
                targets=await fresh(FUTURES_KEEPER_TARGETS),
                request=await fresh(FUTURES_KEEPER_REQUEST),
                obstacle=await self._read_obstacle(),
                rehearsal=await fresh(FUTURES_KEEPER_REHEARSAL),
            )

    async def _read_obstacle(self) -> str | None:
        """Return why the platform allows no live opening order."""
        if await self._settings.get_setting_fresh(LIVE_TRADING_MODE) != "enabled":
            return "live trading is not enabled"
        async with self._repository.session() as session:
            stop = await read_live_halt(session)
        return "the stop is set" if stop.latched else None

    async def read_wish(self, target: KeeperTarget, now: datetime) -> KeeperWish | None:
        """Read what the strategy wants today.

        Args:
            target: Strategy and plan of the contract.
            now: Current time.

        Returns:
            Its newest signal since the start of the opening time, or None without one.
        """
        plan = target.plan
        today = now.astimezone(plan.zone).date()
        async with asyncio.timeout(DATABASE_PATIENCE):
            signals = await self._repository.get_signals(
                since=plan.moment(today, plan.open_from).astimezone(UTC),
                limit=1,
                as_of=now,
                instrument=plan.scope.instrument,
                strategy=target.strategy_name,
                exchange=ExchangeEnum.PAPER,
            )
        if not signals:
            return None
        [signal] = signals
        side = TradeSideEnum(signal["side"]) if signal["strength"] > 0 else None
        return KeeperWish(side, signal["fired_at"], signal["reason"])

    async def load(self, mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Read all records of one mode.

        Args:
            mode: ``live`` or ``dry_run``.

        Returns:
            The records per wallet and contract, oldest first.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await load_records(self._repository, mode)

    async def save(self, records: Sequence[KeeperRecord]) -> int:
        """Store records and commit.

        Args:
            records: Records to store, at least one.

        Returns:
            How many of them were new.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await store_records(self._repository, records)

    async def read_loss_usd_rate(self, now: datetime) -> Decimal | None:
        """Read a usable stored EUR/USD rate, without opening a market-data connection.

        Args:
            now: Time at which the keeper needs the USD rate.

        Returns:
            USD per EUR, or None when expected evidence is unavailable.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            try:
                return await stored_usd_fx_rate(self._repository, "EUR", now)
            except PriceUnavailableError:
                return None

    async def active_keeper_wallets(self, now: datetime) -> tuple[str, ...]:
        """Read identities with active Kraken Futures credentials.

        Args:
            now: Credential active-version read time.

        Returns:
            Sorted distinct wallet IDs eligible for a futures keeper process.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            credentials = await self._repository.list_active_wallet_credentials(now)
        return tuple(
            sorted(
                {
                    row["wallet_public_id"]
                    for row in credentials
                    if row["exchange"] == ExchangeEnum.KRAKEN_FUTURES
                }
            )
        )

    async def read_loss_state(self, wallet_public_id: str, mode: KeeperMode) -> KeeperLossState:
        """Read the actual loss trip, distinguishing a clear scope from an unreadable one.

        Args:
            wallet_public_id: The wallet whose loss budget applies.
            mode: Keeper mode, either live or dry run.

        Returns:
            The scoped trip, or an explicit clear state from a successful read.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            return await read_keeper_loss_state(session, wallet_public_id, mode)

    async def trip_loss(
        self, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
    ) -> KeeperLossTrip:
        """Keep the first scoped loss trip without changing any switch.

        Args:
            trip: The loss threshold crossing observed by the keeper.
            observed_reset_at: Reset that established the baseline used for the loss observations.

        Returns:
            The first trip recorded for the wallet and mode.

        Raises:
            KeeperLossResetError: If a new trip uses a baseline superseded by a reset.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, trip.wallet_public_id, trip.mode)
            stored = await insert_keeper_loss_trip(
                session, trip, observed_reset_at=observed_reset_at
            )
            await session.commit()
        return stored

    async def reset_loss(
        self,
        wallet_public_id: str,
        mode: KeeperMode,
        *,
        operator_public_id: str,
        reason: str,
        now: datetime,
    ) -> KeeperLossReset:
        """Reset a stopped, fully settled keeper scope and record its current baseline.

        Args:
            wallet_public_id: The wallet whose loss budget is to restart.
            mode: Keeper mode, either live or dry run.
            operator_public_id: Identity already authorized by the operator entry point.
            reason: Explicit reason to retain for the audit.
            now: Time of the reset.

        Returns:
            The audited reset, including the settled realized baseline.

        Raises:
            KeeperLossResetError: If the reset lacks authority evidence or the scope is not safe.
        """
        reason = reason.strip()
        if not reason or now.utcoffset() is None:
            raise KeeperLossResetError("A keeper loss reset requires a reason and an aware clock")
        try:
            wallet = str(UUID(wallet_public_id))
            operator = str(UUID(operator_public_id))
        except ValueError as exc:
            raise KeeperLossResetError(
                "A keeper loss reset requires valid wallet and operator IDs"
            ) from exc
        reset_at = now.astimezone(UTC)
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, wallet, mode)
            await _require_loss_reset_switch_off(session, mode)
            state = await read_keeper_loss_state(session, wallet, mode)
            trip = state.trip
            if trip is None:
                raise KeeperLossResetError("The selected keeper scope has no active loss trip")
            if reset_at <= trip.tripped_at:
                raise KeeperLossResetError(
                    "The reset clock must be later than the keeper loss trip"
                )
            rounds = await load_keeper_scope_rounds(session, wallet, mode)
            if not all(_settled_for_loss_reset(item, mode, reset_at) for item in rounds):
                raise KeeperLossResetError(
                    "The keeper scope still has an unresolved round or order"
                )
            reset = KeeperLossReset(
                wallet, mode, trip.tripped_at, reset_at, operator, reason, total_result(rounds)
            )
            await store_keeper_loss_reset(session, reset)
            await session.commit()
        return reset

    async def set_loss_unknown(
        self, wallet_public_id: str, mode: KeeperMode, since: datetime | None
    ) -> bool:
        """Persist the first unreadable-risk observation or clear it after recovery.

        Args:
            wallet_public_id: The wallet whose loss result is being observed.
            mode: Keeper mode, either live or dry run.
            since: First unreadable observation, or None after a verified recovery.

        Returns:
            Whether the persisted interval actually changed.
        """
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, wallet_public_id, mode)
            changed = await write_keeper_loss_unknown(session, wallet_public_id, mode, since)
            await session.commit()
        return changed

    async def turn_off_for_loss(self, trip: KeeperLossTrip) -> bool:
        """Switch off live mode only while the exact live trip is still active.

        Args:
            trip: Loss episode that asks to turn live mode off.

        Returns:
            Whether the transaction switched live mode off.
        """
        if trip.mode != "live":
            return False
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, trip.wallet_public_id, trip.mode)
            state = await read_keeper_loss_state(session, trip.wallet_public_id, trip.mode)
            if state.trip != trip:
                return False
            switch = await _lock_keeper_switch(session)
            if switch is None or switch.is_encrypted or switch.value != "on":
                return False
            await close_and_insert(
                session,
                Setting,
                [Setting.key == FUTURES_KEEPER_SWITCH],
                {
                    "key": FUTURES_KEEPER_SWITCH,
                    "value": "off",
                    "category": switch.category,
                    "description": switch.description,
                    "is_encrypted": False,
                    "updated_by": "futures_keeper",
                    "session_id": str(uuid7()),
                    "sequence_id": 1,
                },
                datetime.now(UTC),
            )
            await session.commit()
            return True

    async def claim_loss_close(self, trip: KeeperLossTrip, record: KeeperRecord) -> bool:
        """Journal one loss-driven close while its authorizing trip is still active.

        Args:
            trip: Loss episode that authorizes the close.
            record: Sent record for a reduce-only close in the same wallet and mode.

        Returns:
            Whether a new close claim was committed.

        Raises:
            ValueError: If the record is outside the trip's scope or is no sent close.
        """
        scope = record.order.scope
        if (
            scope.wallet_public_id != trip.wallet_public_id
            or scope.mode != trip.mode
            or record.order.purpose != "close"
            or record.event != SENT
        ):
            raise ValueError("A loss close claim needs a sent close in the trip's wallet and mode")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            await lock_keeper_loss_scope(session, trip.wallet_public_id, trip.mode)
            state = await read_keeper_loss_state(session, trip.wallet_public_id, trip.mode)
            if state.trip != trip:
                return False
            inserted = await insert_keeper_records(session, [record])
            await session.commit()
        return inserted == 1

    async def claim_live_opening(self, record: KeeperRecord) -> bool:
        """Commit a live opening while holding both the global and scoped stops steady.

        Args:
            record: The live opening order's sent record.

        Returns:
            Whether the transaction committed a new order claim.
        """
        return await self._claim_opening(record, "live")

    async def claim_rehearsal_opening(self, record: KeeperRecord) -> bool:
        """Commit a rehearsal opening while holding the scoped stop steady.

        Args:
            record: The dry-run opening order's sent record.

        Returns:
            Whether the transaction committed a new order claim.
        """
        return await self._claim_opening(record, "dry_run")

    async def _claim_opening(self, record: KeeperRecord, mode: KeeperMode) -> bool:
        """Serialize opening against a loss trip without fencing closes.

        Args:
            record: The opening order's sent record.
            mode: The mode admitted by the caller.

        Returns:
            Whether the transaction committed a new order claim.

        Raises:
            ValueError: If the record is outside the requested opening path.
        """
        scope = record.order.scope
        if (scope.mode, record.order.purpose, record.event) != (mode, "open", SENT):
            raise ValueError(f"A {mode} opening claim needs its sent record")
        async with asyncio.timeout(DATABASE_PATIENCE), self._repository.session() as session:
            await begin_scd2_write(session)
            if mode == "live" and (await read_fenced_live_halt(session)).latched:
                return False
            await lock_keeper_loss_scope(session, scope.wallet_public_id, mode)
            loss = await read_keeper_loss_state(session, scope.wallet_public_id, mode)
            if loss.trip is not None:
                return False
            inserted = await insert_keeper_records(session, [record])
            await session.commit()
        return inserted == 1

    async def save_request(self, request: KeeperRequest) -> None:
        """Store what an operator asks for. It replaces the last request for the same mode.

        Args:
            request: The new request.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            await self._settings.update_setting(
                FUTURES_KEEPER_REQUEST if request.mode == "live" else FUTURES_KEEPER_REHEARSAL,
                request.document,
                updated_by=request.asked_by,
            )

    async def replace_rehearsal(self, request: KeeperRequest, expected: JsonValue) -> bool:
        """Store a request for a rehearsal, unless another one arrived in the meantime.

        This never touches a request with real money.

        Args:
            request: The new request.
            expected: The request that the caller has seen, as it is stored, or None.

        Returns:
            False if the stored request is another one. Then nothing changes.
        """
        async with asyncio.timeout(DATABASE_PATIENCE):
            return await self._settings.replace_futures_keeper_rehearsal(
                request.document, expected, updated_by=request.asked_by
            )

    async def turn_off(self) -> None:
        """Set the switch to off, so that nothing is opened any more, also after a restart."""
        async with asyncio.timeout(DATABASE_PATIENCE):
            await self._settings.update_setting(
                FUTURES_KEEPER_SWITCH, "off", updated_by="futures_keeper"
            )
