"""Tests for paired-execution repository data access.

The repository layer owns the SCD2 close-and-insert semantics for the
paired-execution guard. These tests exercise inserts, active reads,
compare-and-swap transitions, and halt clearing against an in-memory
aiosqlite database.
"""

import asyncio
import math
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.portfolio.fill_booking import UnusableFillAmountError
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import PairedExecutionGroupStatusEnum
from snapper.core.types import PairedExecutionLegStatusEnum
from snapper.core.types import PairedExecutionPolicyEnum
from snapper.core.types import PairedFillProjection
from snapper.core.types import PairedGroupTerminalizeOutcome
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import PairedExecutionGroup
from snapper.data.models import PairedExecutionHalt
from snapper.data.models import PairedExecutionLeg
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_store import UNUSABLE_FILL_AMOUNTS
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import PairedLegOrderScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _paired_wallet_filter
from snapper.data.repository import where_active
from snapper.data.repository_types import PairedExecutionGroupInsertRow
from snapper.data.repository_types import PairedExecutionHaltInsertRow
from snapper.data.repository_types import PairedExecutionLegInsertRow
from snapper.data.repository_types import TradeCommandDispatchUpdate
from snapper.data.repository_types import TradeCommandRow

pytestmark = pytest.mark.timeout(60)

_T0 = datetime(2026, 6, 8, 12, 0, tzinfo=UTC)
_T1 = _T0 + timedelta(seconds=1)
_T2 = _T0 + timedelta(seconds=2)
_T3 = _T0 + timedelta(seconds=3)
_WALLET_ID = "00000000-0000-0000-0000-000000000001"
_OPERATOR_ID = "00000000-0000-0000-0000-000000000002"
_SESSION_ID = "00000000-0000-0000-0000-000000000003"
_NEXT_SESSION_ID = "00000000-0000-0000-0000-000000000004"
_STRATEGY_ID = "pairs-alpha"
_GROUP_KEY = "kraken:BTC-USD:live|kraken:ETH-USD:live"
_OTHER_GROUP_KEY = "kraken:ADA-USD:live|kraken:SOL-USD:live"


@pytest.fixture
async def _repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a fresh in-memory repository."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _pid(slot: int) -> str:
    """Return a deterministic UUID-shaped public id."""
    return f"00000000-0000-0000-0000-{slot:012d}"


def _group_insert_row(
    *,
    public_id: str | None = None,
    wallet_public_id: str = _WALLET_ID,
    operator_public_id: str | None = _OPERATOR_ID,
    strategy_id: str = _STRATEGY_ID,
    policy: str = PairedExecutionPolicyEnum.SIMULTANEOUS.value,
    expected_leg_count: int = 2,
    group_key: str = _GROUP_KEY,
    status: str = PairedExecutionGroupStatusEnum.ASSEMBLING.value,
    assembly_deadline: datetime = _T1,
    fill_deadline: datetime = _T2,
    failure_reason: str | None = None,
    halted_at: datetime | None = None,
    created_at: datetime = _T0,
    sequence_id: int = 1,
    timestamp: datetime = _T0,
) -> PairedExecutionGroupInsertRow:
    """Build a paired-execution group insert row."""
    row = PairedExecutionGroupInsertRow(
        wallet_public_id=wallet_public_id,
        operator_public_id=operator_public_id,
        strategy_id=strategy_id,
        policy=policy,
        expected_leg_count=expected_leg_count,
        group_key=group_key,
        status=status,
        assembly_deadline=assembly_deadline,
        fill_deadline=fill_deadline,
        failure_reason=failure_reason,
        halted_at=halted_at,
        created_at=created_at,
        session_id=_SESSION_ID,
        sequence_id=sequence_id,
        timestamp=timestamp,
    )
    if public_id is not None:
        row["public_id"] = public_id
    return row


def _leg_insert_row(
    *,
    public_id: str | None = None,
    group_public_id: str = "00000000-0000-0000-0000-000000000100",
    leg_index: int = 0,
    exchange: str = "kraken",
    mode: str = "live",
    instrument: str = "BTC-USD",
    shard_key: str = "kraken:BTC-USD:live",
    side: str = "buy",
    target_qty: float = 1.5,
    signal_public_id: str = "00000000-0000-0000-0000-000000000900",
    command_public_id: str | None = None,
    client_order_id: str | None = None,
    exchange_order_id: str | None = None,
    status: str = PairedExecutionLegStatusEnum.PENDING.value,
    filled_signed_qty: float = 0.0,
    compensated_signed_qty: float = 0.0,
    compensation_seq: int = 0,
    last_venue_event_id: int | None = None,
    wallet_public_id: str = _WALLET_ID,
    operator_public_id: str | None = _OPERATOR_ID,
    created_at: datetime = _T0,
    sequence_id: int = 1,
    timestamp: datetime = _T0,
) -> PairedExecutionLegInsertRow:
    """Build a paired-execution leg insert row."""
    row = PairedExecutionLegInsertRow(
        group_public_id=group_public_id,
        leg_index=leg_index,
        exchange=exchange,
        mode=mode,
        instrument=instrument,
        shard_key=shard_key,
        side=side,
        target_qty=target_qty,
        signal_public_id=signal_public_id,
        command_public_id=command_public_id,
        client_order_id=client_order_id,
        exchange_order_id=exchange_order_id,
        status=status,
        filled_signed_qty=filled_signed_qty,
        compensated_signed_qty=compensated_signed_qty,
        compensation_seq=compensation_seq,
        last_venue_event_id=last_venue_event_id,
        wallet_public_id=wallet_public_id,
        operator_public_id=operator_public_id,
        created_at=created_at,
        session_id=_SESSION_ID,
        sequence_id=sequence_id,
        timestamp=timestamp,
    )
    if public_id is not None:
        row["public_id"] = public_id
    return row


def _halt_insert_row(
    *,
    public_id: str | None = None,
    wallet_public_id: str = _WALLET_ID,
    operator_public_id: str | None = _OPERATOR_ID,
    strategy_id: str = _STRATEGY_ID,
    mode: str = "live",
    group_key: str = _GROUP_KEY,
    group_public_id: str = "00000000-0000-0000-0000-000000000100",
    reason: str = "paired group broken",
    created_at: datetime = _T0,
    sequence_id: int = 1,
    timestamp: datetime = _T0,
) -> PairedExecutionHaltInsertRow:
    """Build a paired-execution halt insert row."""
    row = PairedExecutionHaltInsertRow(
        wallet_public_id=wallet_public_id,
        operator_public_id=operator_public_id,
        strategy_id=strategy_id,
        mode=mode,
        group_key=group_key,
        group_public_id=group_public_id,
        reason=reason,
        created_at=created_at,
        session_id=_SESSION_ID,
        sequence_id=sequence_id,
        timestamp=timestamp,
    )
    if public_id is not None:
        row["public_id"] = public_id
    return row


async def _group_versions(
    repo: SQLAlchemyRepository,
    public_id: str,
) -> list[PairedExecutionGroup]:
    """Return all SCD2 versions for one paired-execution group."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionGroup)
            .where(PairedExecutionGroup.public_id == public_id)
            .order_by(PairedExecutionGroup.id)
        )
        return list(result.scalars().all())


async def _leg_versions(
    repo: SQLAlchemyRepository,
    public_id: str,
) -> list[PairedExecutionLeg]:
    """Return all SCD2 versions for one paired-execution leg."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionLeg)
            .where(PairedExecutionLeg.public_id == public_id)
            .order_by(PairedExecutionLeg.id)
        )
        return list(result.scalars().all())


async def _halt_versions(
    repo: SQLAlchemyRepository,
    public_id: str,
) -> list[PairedExecutionHalt]:
    """Return all SCD2 versions for one paired-execution halt."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionHalt)
            .where(PairedExecutionHalt.public_id == public_id)
            .order_by(PairedExecutionHalt.id)
        )
        return list(result.scalars().all())


async def _active_group_versions(
    repo: SQLAlchemyRepository,
    public_id: str,
    as_of: datetime,
) -> list[PairedExecutionGroup]:
    """Return active SCD2 group versions for one public id at a point in time."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionGroup).where(
                PairedExecutionGroup.public_id == public_id,
                *where_active(PairedExecutionGroup, as_of),
            )
        )
        return list(result.scalars().all())


async def _active_leg_versions(
    repo: SQLAlchemyRepository,
    public_id: str,
    as_of: datetime,
) -> list[PairedExecutionLeg]:
    """Return active SCD2 leg versions for one public id at a point in time."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionLeg).where(
                PairedExecutionLeg.public_id == public_id,
                *where_active(PairedExecutionLeg, as_of),
            )
        )
        return list(result.scalars().all())


async def _active_halts(
    repo: SQLAlchemyRepository,
    as_of: datetime,
) -> list[PairedExecutionHalt]:
    """Return all active SCD2 halt versions at a point in time."""
    async with repo.session() as session:
        result = await session.execute(
            select(PairedExecutionHalt).where(*where_active(PairedExecutionHalt, as_of))
        )
        return list(result.scalars().all())


@pytest.mark.asyncio
async def test_insert_and_read_methods_round_trip_filter_and_order(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given inserted guard rows, when read APIs run, then they filter and order them."""
    group_a = _pid(100)
    group_b = _pid(200)
    group_c = _pid(300)
    leg_a_1 = _pid(401)
    leg_a_0 = _pid(400)
    leg_b_0 = _pid(500)
    halt_id = _pid(600)
    returned_group = await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_b,
            status=PairedExecutionGroupStatusEnum.ARMED.value,
            created_at=_T1,
        )
    )
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_a,
            status=PairedExecutionGroupStatusEnum.ARMED.value,
            created_at=_T0,
        )
    )
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_c,
            group_key=_OTHER_GROUP_KEY,
            status=PairedExecutionGroupStatusEnum.COMPLETED.value,
            created_at=_T2,
        )
    )
    returned_leg = await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_a_1,
            group_public_id=group_a,
            leg_index=1,
            instrument="ETH-USD",
            shard_key="kraken:ETH-USD:live",
            side="sell",
            target_qty=2.5,
            signal_public_id=_pid(901),
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_a_0,
            group_public_id=group_a,
            leg_index=0,
            instrument="BTC-USD",
            shard_key="kraken:BTC-USD:live",
            signal_public_id=_pid(902),
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_b_0,
            group_public_id=group_b,
            leg_index=0,
            instrument="BTC-USD",
            shard_key="kraken:BTC-USD:live",
            signal_public_id=_pid(903),
        )
    )
    returned_halt = await _repo.insert_paired_execution_halt(
        _halt_insert_row(public_id=halt_id, group_public_id=group_a)
    )

    group = await _repo.get_paired_execution_group(group_a, _T2)
    absent_group = await _repo.get_paired_execution_group(_pid(999), _T2)
    group_legs = await _repo.get_paired_execution_legs(group_a, _T2)
    absent_group_legs = await _repo.get_paired_execution_legs(_pid(999), _T2)
    shard_legs = await _repo.list_active_paired_execution_legs_for_shards(
        ["kraken:BTC-USD:live"],
        _T2,
    )
    empty_shard_legs = await _repo.list_active_paired_execution_legs_for_shards([], _T2)
    armed_groups = await _repo.list_active_paired_execution_groups(
        [PairedExecutionGroupStatusEnum.ARMED.value],
        _T2,
    )
    broken_groups = await _repo.list_active_paired_execution_groups(
        [PairedExecutionGroupStatusEnum.BROKEN.value],
        _T2,
    )
    empty_status_groups = await _repo.list_active_paired_execution_groups([], _T2)
    halt = await _repo.get_active_paired_execution_halt(
        _WALLET_ID,
        _STRATEGY_ID,
        _GROUP_KEY,
    )
    absent_halt = await _repo.get_active_paired_execution_halt(
        _WALLET_ID,
        _STRATEGY_ID,
        _OTHER_GROUP_KEY,
    )

    assert returned_group == group_b
    assert returned_leg == leg_a_1
    assert returned_halt == halt_id
    assert group is not None
    assert group["public_id"] == group_a
    assert group["known_to"] == KNOWN_TO_MAX
    assert group["status"] == PairedExecutionGroupStatusEnum.ARMED.value
    assert absent_group is None
    assert [leg["public_id"] for leg in group_legs] == [leg_a_0, leg_a_1]
    assert absent_group_legs == []
    assert [leg["public_id"] for leg in shard_legs] == [leg_a_0, leg_b_0]
    assert empty_shard_legs == []
    assert [group_row["public_id"] for group_row in armed_groups] == [group_a, group_b]
    assert broken_groups == []
    assert empty_status_groups == []
    assert halt is not None
    assert halt["public_id"] == halt_id
    assert halt["reason"] == "paired group broken"
    assert absent_halt is None


@pytest.mark.asyncio
async def test_group_cas_returns_false_when_row_missing(_repo: SQLAlchemyRepository) -> None:
    """Given no matching group, when CAS runs, then it returns False."""
    applied = await _repo.cas_paired_execution_group_status(
        _pid(101),
        PairedExecutionGroupStatusEnum.ASSEMBLING.value,
        PairedExecutionGroupStatusEnum.ARMED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )

    assert applied is False
    assert await _group_versions(_repo, _pid(101)) == []


@pytest.mark.asyncio
async def test_group_cas_returns_false_when_status_mismatches(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an active group in a different state, when CAS runs, then it is a no-op."""
    public_id = _pid(102)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=public_id,
            status=PairedExecutionGroupStatusEnum.ASSEMBLING.value,
        )
    )

    applied = await _repo.cas_paired_execution_group_status(
        public_id,
        PairedExecutionGroupStatusEnum.ARMED.value,
        PairedExecutionGroupStatusEnum.BROKEN.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    versions = await _group_versions(_repo, public_id)

    assert applied is False
    assert len(versions) == 1
    assert versions[0].status == PairedExecutionGroupStatusEnum.ASSEMBLING.value
    assert versions[0].known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_group_cas_success_applies_updates_and_closes_old_version(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an expected active group, when CAS has updates, then SCD2 advances."""
    public_id = _pid(103)
    await _repo.insert_paired_execution_group(_group_insert_row(public_id=public_id))

    applied = await _repo.cas_paired_execution_group_status(
        public_id,
        PairedExecutionGroupStatusEnum.ASSEMBLING.value,
        PairedExecutionGroupStatusEnum.BROKEN.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        {"failure_reason": "leg rejected", "halted_at": _T1},
    )
    versions = await _group_versions(_repo, public_id)
    active_versions = await _active_group_versions(_repo, public_id, _T2)
    projected = await _repo.get_paired_execution_group(public_id, _T2)

    assert applied is True
    assert len(versions) == 2
    assert versions[0].public_id == public_id
    assert versions[0].known_to == _T1
    assert versions[1].public_id == public_id
    assert versions[1].known_to == KNOWN_TO_MAX
    assert len(active_versions) == 1
    assert active_versions[0].id == versions[1].id
    assert projected is not None
    assert projected["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert projected["failure_reason"] == "leg rejected"
    assert projected["halted_at"] == _T1
    assert projected["session_id"] == _NEXT_SESSION_ID
    assert projected["sequence_id"] == 2
    assert projected["timestamp"] == _T1


@pytest.mark.asyncio
async def test_group_cas_success_without_updates_carries_fields(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an expected group, when CAS has no updates, then mutable fields carry forward."""
    public_id = _pid(104)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=public_id,
            status=PairedExecutionGroupStatusEnum.BROKEN.value,
            failure_reason="existing failure",
            halted_at=_T1,
        )
    )

    applied = await _repo.cas_paired_execution_group_status(
        public_id,
        PairedExecutionGroupStatusEnum.BROKEN.value,
        PairedExecutionGroupStatusEnum.COMPENSATING.value,
        _T2,
        _NEXT_SESSION_ID,
        3,
        None,
    )
    projected = await _repo.get_paired_execution_group(public_id, _T3)

    assert applied is True
    assert projected is not None
    assert projected["status"] == PairedExecutionGroupStatusEnum.COMPENSATING.value
    assert projected["failure_reason"] == "existing failure"
    assert projected["halted_at"] == _T1


@pytest.mark.asyncio
async def test_leg_cas_returns_false_when_row_missing(_repo: SQLAlchemyRepository) -> None:
    """Given no matching leg, when CAS runs, then it returns False."""
    applied = await _repo.cas_paired_execution_leg_status(
        _pid(201),
        PairedExecutionLegStatusEnum.PENDING.value,
        PairedExecutionLegStatusEnum.ARMED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )

    assert applied is False
    assert await _leg_versions(_repo, _pid(201)) == []


@pytest.mark.asyncio
async def test_leg_cas_returns_false_when_status_mismatches(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an active leg in a different state, when CAS runs, then it is a no-op."""
    public_id = _pid(202)
    await _repo.insert_paired_execution_leg(_leg_insert_row(public_id=public_id))

    applied = await _repo.cas_paired_execution_leg_status(
        public_id,
        PairedExecutionLegStatusEnum.ARMED.value,
        PairedExecutionLegStatusEnum.WORKING.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    versions = await _leg_versions(_repo, public_id)

    assert applied is False
    assert len(versions) == 1
    assert versions[0].status == PairedExecutionLegStatusEnum.PENDING.value
    assert versions[0].known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_leg_cas_success_applies_updates_and_closes_old_version(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an expected active leg, when CAS has updates, then SCD2 advances."""
    public_id = _pid(203)
    await _repo.insert_paired_execution_leg(_leg_insert_row(public_id=public_id))

    applied = await _repo.cas_paired_execution_leg_status(
        public_id,
        PairedExecutionLegStatusEnum.PENDING.value,
        PairedExecutionLegStatusEnum.WORKING.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        {
            "command_public_id": _pid(700),
            "client_order_id": "client-1",
            "exchange_order_id": "exchange-1",
            "filled_signed_qty": 1.25,
            "compensated_signed_qty": 0.25,
            "compensation_seq": 1,
            "last_venue_event_id": 42,
        },
    )
    versions = await _leg_versions(_repo, public_id)
    active_versions = await _active_leg_versions(_repo, public_id, _T2)
    projected = await _repo.get_paired_execution_legs(
        "00000000-0000-0000-0000-000000000100",
        _T2,
    )

    assert applied is True
    assert len(versions) == 2
    assert versions[0].public_id == public_id
    assert versions[0].known_to == _T1
    assert versions[1].public_id == public_id
    assert versions[1].known_to == KNOWN_TO_MAX
    assert len(active_versions) == 1
    assert active_versions[0].id == versions[1].id
    assert len(projected) == 1
    assert projected[0]["status"] == PairedExecutionLegStatusEnum.WORKING.value
    assert projected[0]["command_public_id"] == _pid(700)
    assert projected[0]["client_order_id"] == "client-1"
    assert projected[0]["exchange_order_id"] == "exchange-1"
    assert projected[0]["filled_signed_qty"] == 1.25
    assert projected[0]["compensated_signed_qty"] == 0.25
    assert projected[0]["compensation_seq"] == 1
    assert projected[0]["last_venue_event_id"] == 42
    assert projected[0]["session_id"] == _NEXT_SESSION_ID
    assert projected[0]["sequence_id"] == 2
    assert projected[0]["timestamp"] == _T1


@pytest.mark.asyncio
async def test_leg_cas_success_without_updates_carries_fields(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given an expected leg, when CAS has no updates, then mutable fields carry forward."""
    public_id = _pid(204)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=public_id,
            status=PairedExecutionLegStatusEnum.WORKING.value,
            command_public_id=_pid(701),
            client_order_id="client-existing",
            exchange_order_id="exchange-existing",
            filled_signed_qty=2.0,
            compensated_signed_qty=0.5,
            compensation_seq=3,
            last_venue_event_id=77,
        )
    )

    applied = await _repo.cas_paired_execution_leg_status(
        public_id,
        PairedExecutionLegStatusEnum.WORKING.value,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        _T2,
        _NEXT_SESSION_ID,
        3,
        None,
    )
    projected = await _repo.get_paired_execution_legs(
        "00000000-0000-0000-0000-000000000100",
        _T3,
    )

    assert applied is True
    assert len(projected) == 1
    assert projected[0]["status"] == PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value
    assert projected[0]["command_public_id"] == _pid(701)
    assert projected[0]["client_order_id"] == "client-existing"
    assert projected[0]["exchange_order_id"] == "exchange-existing"
    assert projected[0]["filled_signed_qty"] == 2.0
    assert projected[0]["compensated_signed_qty"] == 0.5
    assert projected[0]["compensation_seq"] == 3
    assert projected[0]["last_venue_event_id"] == 77


@pytest.mark.asyncio
async def test_clear_halt_closes_present_row_and_absent_is_false(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given active and missing halts, when clear runs, then only the active halt closes."""
    public_id = _pid(301)
    await _repo.insert_paired_execution_halt(_halt_insert_row(public_id=public_id))

    absent_applied = await _repo.clear_paired_execution_halt(_pid(302), _T1)
    present_applied = await _repo.clear_paired_execution_halt(public_id, _T1)
    active_halt = await _repo.get_active_paired_execution_halt(
        _WALLET_ID,
        _STRATEGY_ID,
        _GROUP_KEY,
    )
    versions = await _halt_versions(_repo, public_id)

    assert absent_applied is False
    assert present_applied is True
    assert active_halt is None
    assert len(versions) == 1
    assert versions[0].known_to == _T1


@pytest.mark.asyncio
async def test_group_cas_rejects_unknown_update_fields(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given a forbidden update key, when group CAS runs, then it raises before any write.

    A dynamic caller passing a typo or a forbidden SCD2 column (here
    ``status``) must be rejected; the active version stays untouched.
    """
    public_id = _pid(206)
    await _repo.insert_paired_execution_group(_group_insert_row(public_id=public_id))
    bad_update: dict[str, object] = {"status": "armed"}

    with pytest.raises(ValueError, match="unknown paired-execution group update fields"):
        await _repo.cas_paired_execution_group_status(
            public_id,
            PairedExecutionGroupStatusEnum.ASSEMBLING.value,
            PairedExecutionGroupStatusEnum.ARMED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
            bad_update,
        )

    active = await _active_group_versions(_repo, public_id, _T2)
    versions = await _group_versions(_repo, public_id)
    assert len(active) == 1
    assert active[0].status == PairedExecutionGroupStatusEnum.ASSEMBLING.value
    assert len(versions) == 1
    assert versions[0].known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_leg_cas_rejects_unknown_update_fields(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given a typo update key, when leg CAS runs, then it raises before any write.

    A mistyped field (``filled_signed_quantity``) must not silently become a
    non-persisted attribute; the active version stays untouched.
    """
    public_id = _pid(207)
    await _repo.insert_paired_execution_leg(_leg_insert_row(public_id=public_id))
    bad_update: dict[str, object] = {"filled_signed_quantity": 1.0}

    with pytest.raises(ValueError, match="unknown paired-execution leg update fields"):
        await _repo.cas_paired_execution_leg_status(
            public_id,
            PairedExecutionLegStatusEnum.PENDING.value,
            PairedExecutionLegStatusEnum.WORKING.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
            bad_update,
        )

    active = await _active_leg_versions(_repo, public_id, _T2)
    versions = await _leg_versions(_repo, public_id)
    assert len(active) == 1
    assert active[0].status == PairedExecutionLegStatusEnum.PENDING.value
    assert active[0].filled_signed_qty == 0.0
    assert len(versions) == 1
    assert versions[0].known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_leg_cas_carries_every_non_status_column(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given a fully-populated leg, when CAS changes only status, then all other columns carry.

    Introspects the ORM columns so a future leg column added without a
    matching carry-forward assignment is caught here rather than silently
    reset on every status transition.
    """
    public_id = _pid(208)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=public_id,
            command_public_id=_pid(702),
            client_order_id="client-cf",
            exchange_order_id="exchange-cf",
            filled_signed_qty=3.5,
            compensated_signed_qty=1.5,
            compensation_seq=4,
            last_venue_event_id=99,
        )
    )
    before = (await _active_leg_versions(_repo, public_id, _T0))[0]
    carried = {
        column.name: getattr(before, column.name) for column in PairedExecutionLeg.__table__.columns
    }

    applied = await _repo.cas_paired_execution_leg_status(
        public_id,
        PairedExecutionLegStatusEnum.PENDING.value,
        PairedExecutionLegStatusEnum.BROKEN.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        None,
    )
    after = (await _active_leg_versions(_repo, public_id, _T2))[0]

    assert applied is True
    advanced = {"id", "known_to", "session_id", "sequence_id", "timestamp", "status"}
    for column in PairedExecutionLeg.__table__.columns:
        if column.name in advanced:
            continue
        assert getattr(after, column.name) == carried[column.name], column.name
    assert after.status == PairedExecutionLegStatusEnum.BROKEN.value


@pytest.mark.asyncio
async def test_group_cas_carries_every_non_status_column(
    _repo: SQLAlchemyRepository,
) -> None:
    """Given a populated group, when CAS changes only status, then all other columns carry.

    Mirror of the leg carry-forward guard: a future group column added
    without a matching carry-forward assignment is caught here rather than
    silently reset on every status transition.
    """
    public_id = _pid(209)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=public_id,
            status=PairedExecutionGroupStatusEnum.BROKEN.value,
            failure_reason="leg rejected",
            halted_at=_T0,
        )
    )
    before = (await _active_group_versions(_repo, public_id, _T0))[0]
    carried = {
        column.name: getattr(before, column.name)
        for column in PairedExecutionGroup.__table__.columns
    }

    applied = await _repo.cas_paired_execution_group_status(
        public_id,
        PairedExecutionGroupStatusEnum.BROKEN.value,
        PairedExecutionGroupStatusEnum.COMPENSATING.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        None,
    )
    after = (await _active_group_versions(_repo, public_id, _T2))[0]

    assert applied is True
    advanced = {"id", "known_to", "session_id", "sequence_id", "timestamp", "status"}
    for column in PairedExecutionGroup.__table__.columns:
        if column.name in advanced:
            continue
        assert getattr(after, column.name) == carried[column.name], column.name
    assert after.status == PairedExecutionGroupStatusEnum.COMPENSATING.value


async def _insert_created_command(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    correlation_id: str,
    supersedes_command_id: str | None = None,
    creation: tuple[datetime, str, str] = (_T0, "BTC-USD", _WALLET_ID),
) -> None:
    """Insert a guarded 'created' submit command with an explicit public_id.

    Inserts the ORM row directly (rather than via ``insert_trade_command``)
    so the outbox-gate tests can pin the command's ``public_id`` and bind a
    paired-execution leg to it. ``creation`` sets its timestamp, instrument and wallet.
    """
    now, instrument, wallet_id = creation
    async with repo.session() as session:
        session.add(
            OrderResolutionGuard(
                wallet_public_id=wallet_id,
                exchange="kraken",
                client_order_id=public_id,
                instrument=instrument,
                side="buy",
                quantity=1.0,
                opened_at=now,
            )
        )
        session.add(
            TradeCommand(
                public_id=public_id,
                command_type="submit",
                shard_key=f"kraken.{instrument}.live",
                exchange="kraken",
                instrument=instrument,
                mode="live",
                strategy_id="engine",
                client_order_id=public_id,
                venue_client_id=public_id,
                side="buy",
                order_type="market",
                quantity=1.0,
                price=None,
                status="created",
                created_at=now,
                correlation_id=correlation_id,
                supersedes_command_id=supersedes_command_id,
                wallet_public_id=wallet_id,
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=now,
            )
        )
        await session.commit()


async def _seed_two_leg_group(
    repo: SQLAlchemyRepository,
    *,
    group_public_id: str,
    status: str = PairedExecutionGroupStatusEnum.ASSEMBLING.value,
    assembly_deadline: datetime = _T2,
    leg0_instrument: str = "BTC-USD",
    leg1_instrument: str = "ETH-USD",
    leg0_command: str | None = "cmd-0",
    leg1_command: str | None = "cmd-1",
    leg0_index: int = 0,
    leg1_index: int = 1,
) -> None:
    """Seed an assembling 2-leg group with its two legs (BTC + ETH by default)."""
    await repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_public_id,
            status=status,
            assembly_deadline=assembly_deadline,
        )
    )
    await repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(200),
            group_public_id=group_public_id,
            leg_index=leg0_index,
            instrument=leg0_instrument,
            shard_key=f"kraken:{leg0_instrument}:live",
            command_public_id=leg0_command,
        )
    )
    await repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(201),
            group_public_id=group_public_id,
            leg_index=leg1_index,
            instrument=leg1_instrument,
            shard_key=f"kraken:{leg1_instrument}:live",
            command_public_id=leg1_command,
        )
    )


@pytest.mark.asyncio
async def test_ensure_group_creates_then_skips_active_duplicate(
    _repo: SQLAlchemyRepository,
) -> None:
    """ensure_paired_execution_group is idempotent on the active public_id.

    Given: no active group for a public_id,
    When: ensure is called twice for the same public_id,
    Then: the first call creates it (True) and the second loses the
        active-unique race (False), leaving exactly one active group.
    """
    group_id = _pid(100)
    assert await _repo.ensure_paired_execution_group(_group_insert_row(public_id=group_id)) is True
    assert await _repo.ensure_paired_execution_group(_group_insert_row(public_id=group_id)) is False
    active = await _active_group_versions(_repo, group_id, _T0)
    assert len(active) == 1


@pytest.mark.asyncio
async def test_try_arm_succeeds_when_leg_set_complete(_repo: SQLAlchemyRepository) -> None:
    """A complete, command-bearing, key-matching leg set arms the group.

    Given: an assembling group whose two active legs (BTC + ETH) each
        carry a command and whose tokens match group_key,
    When: try_arm is called before the assembly deadline,
    Then: it returns True and the active group transitions to armed.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id)
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is True
    )
    armed = await _repo.get_paired_execution_group(group_id, _T2)
    assert armed is not None
    assert armed["status"] == PairedExecutionGroupStatusEnum.ARMED.value


@pytest.mark.asyncio
async def test_try_arm_false_when_group_missing(_repo: SQLAlchemyRepository) -> None:
    """Arming a non-existent group returns False."""
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(_pid(999), _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_when_not_assembling(_repo: SQLAlchemyRepository) -> None:
    """A group that is not assembling cannot be armed again."""
    group_id = _pid(100)
    await _seed_two_leg_group(
        _repo, group_public_id=group_id, status=PairedExecutionGroupStatusEnum.ARMED.value
    )
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_after_assembly_deadline(_repo: SQLAlchemyRepository) -> None:
    """A complete group past its assembly deadline does not arm."""
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id, assembly_deadline=_T0)
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_when_leg_count_incomplete(_repo: SQLAlchemyRepository) -> None:
    """A group missing a sibling leg never arms (no naked dispatch)."""
    group_id = _pid(100)
    await _repo.insert_paired_execution_group(_group_insert_row(public_id=group_id))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(public_id=_pid(200), group_public_id=group_id, command_public_id="cmd-0")
    )
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_when_indices_not_contiguous(_repo: SQLAlchemyRepository) -> None:
    """A leg set with a gap in indices never arms even at the right count."""
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id, leg1_index=2)
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_when_a_leg_has_no_command(_repo: SQLAlchemyRepository) -> None:
    """A leg without a durable command blocks arming (atomic pair release)."""
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id, leg1_command=None)
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_false_when_leg_set_key_mismatches(_repo: SQLAlchemyRepository) -> None:
    """A wrong leg set (two same-instrument legs) never arms a BTC+ETH group.

    Defends the count-only-arming hole: two BTC legs at indices 0 and 1
    each carry a command and number exactly expected_leg_count, but their
    canonical key is BTC|BTC which does not equal the group's BTC|ETH
    group_key, so the group cannot arm with the ETH sibling absent.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id, leg1_instrument="BTC-USD")
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is False
    )


@pytest.mark.asyncio
async def test_try_arm_counts_future_stamped_extra_leg(_repo: SQLAlchemyRepository) -> None:
    """Arming validates the entire committed leg set.

    Given: A group expecting two legs with a third current leg stamped ahead.
    When: A slower coordinator attempts to arm based on the registered legs.
    Then: The extra leg invalidates the set and arming fails closed.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id, assembly_deadline=_T3)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(202),
            group_public_id=group_id,
            leg_index=2,
            command_public_id=_pid(302),
            timestamp=_T2,
        )
    )
    assert not await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T1, _NEXT_SESSION_ID, 2
    )


@pytest.mark.asyncio
async def test_outbox_releases_current_armed_pair_ahead_of_poll_clock(
    _repo: SQLAlchemyRepository,
) -> None:
    """Use the committed group and leg versions even when both are stamped ahead.

    Given: An assembling pair and two commands already visible to the poller.
    When: A second leg is registered ahead of the poll clock and arming succeeds.
    Then: The transition time includes the last leg and both commands are eligible.
    """
    group_id = _pid(100)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=group_id, assembly_deadline=_T2)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(group_public_id=group_id, command_public_id=_pid(300))
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            group_public_id=group_id,
            leg_index=1,
            instrument="ETH-USD",
            shard_key="kraken:ETH-USD:live",
            command_public_id=_pid(301),
            timestamp=_T2,
        )
    )
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(301), correlation_id=group_id)
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T1, _NEXT_SESSION_ID, 2
    )
    versions = await _group_versions(_repo, group_id)
    assert versions[0].known_to == versions[1].timestamp == _T2
    rows = await _repo.get_undispatched_commands(as_of=_T1)
    assert [row["public_id"] for row in rows] == [_pid(300), _pid(301)]


async def _seed_pair_across_sweep(
    repo: SQLAlchemyRepository, *, shift_seconds: int = 0, early_at: datetime = _T0
) -> tuple[str, str, str, str, str]:
    """Interleave the held pair with other wallets on the same legacy FIFO shards."""
    group_id = _pid(100)
    early, late, standalone, tail = (_pid(slot) for slot in range(300, 304))
    shift = timedelta(seconds=shift_seconds)
    await _seed_two_leg_group(repo, group_public_id=group_id, leg0_command=early, leg1_command=late)
    await _insert_created_command(
        repo, public_id=early, correlation_id=group_id, creation=(early_at, "BTC-USD", _WALLET_ID)
    )
    await _insert_created_command(
        repo, public_id=late, correlation_id=group_id, creation=(_T2 + shift, "ETH-USD", _WALLET_ID)
    )
    await _insert_created_command(
        repo,
        public_id=standalone,
        correlation_id=_pid(400),
        creation=(_T1 + shift, "BTC-USD", _pid(500)),
    )
    await _insert_created_command(
        repo, public_id=tail, correlation_id=_pid(401), creation=(_T3 + shift, "BTC-USD", _pid(501))
    )
    return group_id, early, late, standalone, tail


@pytest.mark.asyncio
@pytest.mark.parametrize("instance_count", [1, 2])
@pytest.mark.parametrize("notify", [False, True])
async def test_outbox_releases_both_newly_armed_legs_during_capped_sweep(
    _repo: SQLAlchemyRepository, instance_count: int, notify: bool
) -> None:
    """Keep the shared dispatch window when arming makes older legs visible.

    Given: Two held legs on different shards straddling a capped sweep cursor,
    When: The pair arms between polls, with or without a local notification,
    Then: The older leg dispatches promptly and the tail still makes progress.
    """
    group_id, early, late, standalone, tail = await _seed_pair_across_sweep(_repo)
    publish = AsyncMock()
    dispatchers = [
        OutboxDispatcher(
            repository=_repo,
            publish_fn=publish,
            ownership=ShardOwnership(instance_id, instance_count),
            batch_size=2,
            max_scan_rows=1,
        )
        for instance_id in reversed(range(instance_count))
    ]
    await dispatchers[0]._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [standalone]
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T2, _NEXT_SESSION_ID, 2
    )
    for dispatcher in dispatchers:
        if notify:
            dispatcher.notify()
        await dispatcher._dispatch_batch()
    expected = [standalone, early] if instance_count == 1 else [standalone, early, late]
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == expected
    for _ in range(2):
        for dispatcher in dispatchers:
            await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [
        standalone,
        early,
        late,
        tail,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("leg_precedes_failure", [True, False])
async def test_outbox_shard_failure_only_defers_later_commands(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, leg_precedes_failure: bool
) -> None:
    """A known shard failure defers only later commands in key order.

    Given: A held pair and a retryable command on its older leg's shard,
    When: The standalone command fails during a capped scan and the pair arms,
    Then: The leg publishes only if it precedes the failure, and the tail
        on that shard stays deferred in either case.
    """
    early_at = _T0 if leg_precedes_failure else _T1 + timedelta(milliseconds=250)
    group_id, early, late, standalone, _ = await _seed_pair_across_sweep(_repo, early_at=early_at)
    progress = _pid(305)
    if not leg_precedes_failure:
        await _insert_created_command(
            _repo,
            public_id=progress,
            correlation_id=_pid(403),
            creation=(_T1 + timedelta(milliseconds=500), "ETH-USD", _pid(502)),
        )
    monkeypatch.setattr("snapper.application.trade.outbox._RETRY_BACKOFF_BASE_S", 60.0)
    monkeypatch.setattr("snapper.application.trade.outbox._RETRY_BACKOFF_TTL_CAP_S", 60.0)

    async def _publish(command: TradeCommandRow) -> None:
        if command["public_id"] == standalone:
            raise RuntimeError("standalone publish failed")

    publish = AsyncMock(side_effect=_publish)
    dispatcher = OutboxDispatcher(
        repository=_repo,
        publish_fn=publish,
        ownership=ShardOwnership(0, 1),
        batch_size=2,
        max_scan_rows=1,
    )
    await dispatcher._dispatch_batch()
    expected = [standalone]
    if not leg_precedes_failure:
        await dispatcher._dispatch_batch()
        await dispatcher._dispatch_batch()
        expected.append(progress)
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == expected
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T2, _NEXT_SESSION_ID, 2
    )
    await dispatcher._dispatch_batch()
    expected.append(early if leg_precedes_failure else late)
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == expected
    await dispatcher._dispatch_batch()
    await dispatcher._dispatch_batch()
    if leg_precedes_failure:
        expected.append(late)
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == expected


async def _insert_held_outbox_cancel(repo: SQLAlchemyRepository) -> str:
    """Insert a cancel that becomes visible only after its target is resolved."""
    _, public_id = await repo.insert_trade_command(
        {
            "wallet_public_id": _WALLET_ID,
            "command_type": "cancel",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": _STRATEGY_ID,
            "client_order_id": _pid(304),
            "venue_client_id": _pid(304),
            "side": "buy",
            "order_type": "market",
            "quantity": 1.0,
            "price": None,
            "status": "awaiting_target",
            "created_at": _T1,
            "correlation_id": _pid(402),
            "session_id": _SESSION_ID,
            "sequence_id": 1,
            "timestamp": _T1,
        }
    )
    return public_id


@pytest.mark.asyncio
async def test_outbox_rechecks_pair_arming_after_priority_cancel(
    _repo: SQLAlchemyRepository,
) -> None:
    """A dispatched cancel cannot move the readiness scan past a later-armed pair.

    Given: A held pair, a held cancel with a later key, and a capped ordinary scan,
    When: The cancel resolves and dispatches before the pair arms,
    Then: The old leg can still go first and the ordinary cursor advances afterward.
    """
    group_id, early, late, standalone, tail = await _seed_pair_across_sweep(_repo, shift_seconds=1)
    cancel = await _insert_held_outbox_cancel(_repo)
    publish = AsyncMock()
    dispatcher = OutboxDispatcher(
        repository=_repo,
        publish_fn=publish,
        ownership=ShardOwnership(0, 1),
        batch_size=2,
        max_scan_rows=1,
    )
    await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [standalone]
    assert await _repo.advance_trade_command_lifecycle(
        public_id=cancel,
        expected_status=TradeCommandStatusEnum.AWAITING_TARGET.value,
        new_status=TradeCommandStatusEnum.CREATED.value,
        bus_time=_T2,
        session_id=_NEXT_SESSION_ID,
        sequence_id=2,
        exchange_order_id="cancel-target",
    )
    await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [standalone, cancel]
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T2, _NEXT_SESSION_ID, 3
    )
    for _ in range(3):
        await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [
        standalone,
        cancel,
        early,
        late,
        tail,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("scan_cap", [1, 2])
async def test_outbox_clears_only_committed_shard_blockers(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, scan_cap: int
) -> None:
    """Clear a retried blocker after its durable status commit.

    Given: A capped armed leg publish whose first bulk status write fails,
    When: Readiness retries the leg and the actual SQLite bulk commit wins,
    Then: The later command can proceed if no other blocker remains on its shard.
    """
    group_id, early, late, standalone, _ = await _seed_pair_across_sweep(_repo)
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T2, _NEXT_SESSION_ID, 2
    )
    commit = _repo.bulk_dispatch_trade_commands
    fail_write = True

    async def _commit(updates: list[TradeCommandDispatchUpdate]) -> int:
        nonlocal fail_write
        if fail_write:
            fail_write = False
            raise RuntimeError("initial dispatch status write failed")
        return await commit(updates)

    monkeypatch.setattr(_repo, "bulk_dispatch_trade_commands", _commit)
    publish = AsyncMock()
    dispatcher = OutboxDispatcher(
        repository=_repo,
        publish_fn=publish,
        ownership=ShardOwnership(0, 1),
        batch_size=3,
        max_scan_rows=scan_cap,
    )
    await dispatcher._dispatch_batch()
    first = [early] if scan_cap == 1 else [early, standalone]
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == first
    await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [*first, early]
    await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [
        *first,
        early,
        standalone if scan_cap == 1 else late,
    ]


@pytest.mark.asyncio
async def test_outbox_expires_retried_blocker_before_fresh_shard_command(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retire a shard blocker when its retried expiry commits durably.

    Given: A stale armed leg whose first evidence read fails during a capped scan,
    When: A readiness retry wins the real CREATED-to-EXPIRED transition,
    Then: The next ordinary poll can publish the fresh command on that shard.
    """
    group_id, early, _, standalone, _ = await _seed_pair_across_sweep(_repo)
    assert await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T2, _NEXT_SESSION_ID, 2
    )
    wall_time = _T3 + timedelta(seconds=1)
    mono_time = 0.0
    monkeypatch.setattr(
        "snapper.application.trade.outbox.datetime", SimpleNamespace(now=lambda tz: wall_time)
    )
    monkeypatch.setattr(
        "snapper.application.trade.outbox.time", SimpleNamespace(monotonic=lambda: mono_time)
    )
    read_evidence = _repo.has_order_submit_evidence
    fail_read = True

    async def _read_evidence(
        client_order_id: str | GuardKey, *, include_started: bool = False
    ) -> bool:
        nonlocal fail_read
        if fail_read:
            fail_read = False
            raise RuntimeError("initial evidence lookup failed")
        return await read_evidence(client_order_id, include_started=include_started)

    monkeypatch.setattr(_repo, "has_order_submit_evidence", _read_evidence)
    publish = AsyncMock()
    dispatcher = OutboxDispatcher(
        repository=_repo,
        publish_fn=publish,
        ownership=ShardOwnership(0, 1),
        batch_size=2,
        max_scan_rows=1,
        dispatch_ttl_s=3.5,
    )
    await dispatcher._dispatch_batch()
    publish.assert_not_awaited()
    mono_time = 1.0
    await dispatcher._dispatch_batch()
    async with _repo.session() as reader:
        status = await reader.scalar(
            select(TradeCommand.status).where(
                TradeCommand.public_id == early, TradeCommand.known_to == KNOWN_TO_MAX
            )
        )
    assert status == TradeCommandStatusEnum.EXPIRED.value
    await dispatcher._dispatch_batch()
    assert [call.args[0]["public_id"] for call in publish.await_args_list] == [standalone]


@pytest.mark.asyncio
async def test_outbox_dispatches_non_grouped_command(_repo: SQLAlchemyRepository) -> None:
    """A command whose correlation_id names no group is always dispatchable.

    Given: a 'created' command with a correlation_id that matches no
        paired-execution group version,
    When: get_undispatched_commands runs,
    Then: the command is returned (the gate never holds non-grouped
        traffic), preserving the pre-guard dispatch behaviour.
    """
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id="solo-corr")
    rows = await _repo.get_undispatched_commands(as_of=_T1, limit=10)
    assert [row["public_id"] for row in rows] == [_pid(300)]


@pytest.mark.asyncio
async def test_outbox_holds_leg_of_future_stamped_assembling_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """Hold a visible command when its committed group is ahead of the poll clock.

    Given: An assembling two-leg group stamped two seconds ahead of the poller
        and only one leg registered with a visible created command.
    When: Arming is attempted and the slower outbox polls.
    Then: The incomplete group stays unarmed and the command is held.
    """
    group_id = _pid(100)
    command_id = _pid(300)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=group_id, timestamp=_T3, assembly_deadline=_T3)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(group_public_id=group_id, command_public_id=command_id, timestamp=_T3)
    )
    await _insert_created_command(_repo, public_id=command_id, correlation_id=group_id)
    assert not await _repo.try_arm_paired_execution_group_if_complete(
        group_id, _T3, _NEXT_SESSION_ID, 2
    )
    assert await _repo.get_undispatched_commands(as_of=_T1) == []


@pytest.mark.asyncio
async def test_outbox_holds_leg_when_only_group_history_remains(
    _repo: SQLAlchemyRepository,
) -> None:
    """A closed group still identifies its original commands as grouped.

    Given: A command correlated to a retained, closed group with no successor.
    When: The outbox polls after the group was closed.
    Then: The command remains held.
    """
    group_id = _pid(100)
    async with _repo.session() as session:
        session.add(PairedExecutionGroup(**_group_insert_row(public_id=group_id), known_to=_T1))
        await session.commit()
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id=group_id)
    assert await _repo.get_undispatched_commands(as_of=_T3) == []


@pytest.mark.asyncio
async def test_outbox_holds_leg_when_current_group_broke_ahead_of_poll_clock(
    _repo: SQLAlchemyRepository,
) -> None:
    """A historical armed version cannot release an original leg.

    Given: An armed pair with a visible created leg command.
    When: Another coordinator breaks the group two seconds ahead of the poller.
    Then: The command is held even though the poll-time group version was armed.
    """
    group_id = _pid(100)
    command_id = _pid(300)
    await _seed_two_leg_group(
        _repo,
        group_public_id=group_id,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        leg0_command=command_id,
    )
    await _insert_created_command(_repo, public_id=command_id, correlation_id=group_id)
    assert [row["public_id"] for row in await _repo.get_undispatched_commands(_T1)] == [command_id]
    assert await _repo.cas_paired_execution_group_status(
        group_id, "armed", "broken", _T3, _NEXT_SESSION_ID, 2
    )
    assert await _repo.get_undispatched_commands(as_of=_T1) == []
    assert not await _repo.cas_paired_execution_group_status(
        group_id, "armed", "broken", _T1, _SESSION_ID, 3
    )


@pytest.mark.asyncio
async def test_outbox_holds_command_cancelled_ahead_of_poll_clock(
    _repo: SQLAlchemyRepository,
) -> None:
    """The outbox holds an original whose current command row has been cancelled.

    Given: A created standalone command eligible at the poller's cutoff.
    When: A faster coordinator durably cancels it before the slow poll.
    Then: The outbox does not return its historical created version.
    """
    command_id = _pid(300)
    await _insert_created_command(_repo, public_id=command_id, correlation_id="solo-corr")
    assert await _repo.cas_trade_command_status(
        command_id, "created", "cancelled", _T3, _NEXT_SESSION_ID, 2
    )
    assert await _repo.get_undispatched_commands(as_of=_T1) == []


@pytest.mark.asyncio
async def test_outbox_holds_grouped_command_until_group_is_armed(
    _repo: SQLAlchemyRepository,
) -> None:
    """A grouped leg command dispatches only once its group is armed.

    Given: an assembling group with two legs, each bound to a 'created'
        command (correlation_id = group id),
    When: get_undispatched_commands runs before and after arming,
    Then: neither command is dispatchable while assembling, and both
        become dispatchable once the group is armed.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(
        _repo, group_public_id=group_id, leg0_command=_pid(300), leg1_command=_pid(301)
    )
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(301), correlation_id=group_id)
    held = await _repo.get_undispatched_commands(as_of=_T1, limit=10)
    assert held == []
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 2)
        is True
    )
    released = await _repo.get_undispatched_commands(as_of=_T3, limit=10)
    assert sorted(row["public_id"] for row in released) == [_pid(300), _pid(301)]


@pytest.mark.asyncio
async def test_outbox_never_dispatches_orphan_grouped_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """An armed group never releases a command no active leg points at.

    Defends the crash/replay orphan hole: an extra 'created' command
    carrying the group's correlation_id but bound to no leg
    (command_public_id) must never dispatch, even after the group arms,
    so a stale duplicate can never go naked alongside the real legs.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(
        _repo,
        group_public_id=group_id,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        leg0_command=_pid(300),
        leg1_command=_pid(301),
    )
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(301), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(399), correlation_id=group_id)
    rows = await _repo.get_undispatched_commands(as_of=_T1, limit=10)
    assert sorted(row["public_id"] for row in rows) == [_pid(300), _pid(301)]


@pytest.mark.asyncio
async def test_outbox_dispatches_compensation_command_despite_unarmed_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensation command (supersedes set) bypasses the arming gate.

    Given: an assembling (unarmed) group and a 'created' command that
        carries the group's correlation_id AND a supersedes_command_id,
    When: get_undispatched_commands runs,
    Then: the compensation command is dispatchable despite the group not
        being armed, so reduce-only flattening is never held by the gate.
    """
    group_id = _pid(100)
    await _repo.insert_paired_execution_group(_group_insert_row(public_id=group_id))
    await _insert_created_command(
        _repo, public_id=_pid(400), correlation_id=group_id, supersedes_command_id=_pid(300)
    )
    rows = await _repo.get_undispatched_commands(as_of=_T1, limit=10)
    assert [row["public_id"] for row in rows] == [_pid(400)]


@pytest.mark.asyncio
async def test_ensure_reraises_non_collision_integrity_error(
    _repo: SQLAlchemyRepository,
) -> None:
    """A non-uniqueness integrity failure is surfaced, not masked as duplicate.

    Given: a group insert row that violates the immutable policy CHECK
        constraint (not the active-unique public_id index), with no active
        group present,
    When: ensure_paired_execution_group runs,
    Then: the IntegrityError propagates rather than being swallowed as
        'already exists', so a malformed group can never silently leave its
        legs' commands to dispatch ungrouped (naked).
    """
    s5778_value_1 = _group_insert_row(public_id=_pid(100), policy="bogus-policy")
    with pytest.raises(IntegrityError):
        await _repo.ensure_paired_execution_group(s5778_value_1)


@pytest.mark.asyncio
async def test_ensure_halt_creates_then_skips_active_duplicate(
    _repo: SQLAlchemyRepository,
) -> None:
    """ensure_paired_execution_halt is idempotent on the active scope.

    Given: no active halt for a (wallet, strategy, group_key) scope,
    When: ensure is called twice for that scope with distinct public ids,
    Then: the first call creates the halt (True) and the second loses the
        active-unique scope race (False), leaving exactly one active halt — the
        first — so racing scanners project a single durable halt per pair.
    """
    assert await _repo.ensure_paired_execution_halt(_halt_insert_row(public_id=_pid(100))) is True
    assert await _repo.ensure_paired_execution_halt(_halt_insert_row(public_id=_pid(101))) is False
    active = await _active_halts(_repo, _T0)
    assert len(active) == 1
    assert active[0].public_id == _pid(100)


@pytest.mark.asyncio
async def test_ensure_halt_creates_distinct_scopes_independently(
    _repo: SQLAlchemyRepository,
) -> None:
    """Halts on different pair scopes do not collide.

    Given: an active halt for one group_key,
    When: ensure is called for a DIFFERENT group_key under the same wallet,
    Then: it creates a second active halt, because the active-unique scope is
        per (wallet, strategy, group_key), not one global halt.
    """
    assert await _repo.ensure_paired_execution_halt(_halt_insert_row(public_id=_pid(100))) is True
    assert (
        await _repo.ensure_paired_execution_halt(
            _halt_insert_row(public_id=_pid(101), group_key=_OTHER_GROUP_KEY)
        )
        is True
    )
    active = await _active_halts(_repo, _T0)
    assert len(active) == 2


@pytest.mark.asyncio
async def test_ensure_halt_reraises_non_collision_integrity_error(
    _repo: SQLAlchemyRepository,
) -> None:
    """A non-uniqueness integrity failure is surfaced, not masked as duplicate.

    Given: a halt insert row that violates the immutable mode CHECK constraint
        (not the active-unique scope index), with no active halt present,
    When: ensure_paired_execution_halt runs,
    Then: the IntegrityError propagates rather than being swallowed as 'already
        exists', so a malformed halt can never be silently dropped.
    """
    s5778_value_1 = _halt_insert_row(public_id=_pid(100), mode="bogus-mode")
    with pytest.raises(IntegrityError):
        await _repo.ensure_paired_execution_halt(s5778_value_1)


@pytest.mark.asyncio
async def test_list_active_halts_returns_active_ordered_excludes_cleared(
    _repo: SQLAlchemyRepository,
) -> None:
    """list_active_paired_execution_halts returns current-active halts, cleared excluded.

    Given: two active halts on distinct scopes (same created_at, so ordered by
        id), the first later cleared,
    When: list_active_paired_execution_halts runs before and after the clear,
    Then: before it returns both in id order; after it returns only the still-
        active halt, because the cleared row's known_to is no longer MAX — so
        startup recovery never re-halts a deliberately-freed pair.
    """
    halt_a = _pid(100)
    halt_b = _pid(101)
    await _repo.insert_paired_execution_halt(_halt_insert_row(public_id=halt_a))
    await _repo.insert_paired_execution_halt(
        _halt_insert_row(public_id=halt_b, group_key=_OTHER_GROUP_KEY)
    )
    before = await _repo.list_active_paired_execution_halts()
    assert [h["public_id"] for h in before] == [halt_a, halt_b]
    await _repo.clear_paired_execution_halt(halt_a, _T1)
    after = await _repo.list_active_paired_execution_halts()
    assert [h["public_id"] for h in after] == [halt_b]


@pytest.mark.asyncio
async def test_get_current_legs_includes_future_stamped_leg_excluded_by_temporal_read(
    _repo: SQLAlchemyRepository,
) -> None:
    """get_current_paired_execution_legs returns current-active legs regardless of timestamp.

    Given: a group with leg 0 stamped at _T0 and leg 1 stamped in the FUTURE
        (_T2, a clock-skewed sibling write),
    When: the current-active reader and the temporal as-of reader both run,
    Then: the current reader returns both legs ordered by index, while the
        temporal read at _T0 excludes the future-stamped leg — pinning why
        startup recovery uses the current-active reader so a clock-skewed leg's
        shard is still mirrored.
    """
    group_id = _pid(100)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(public_id=_pid(200), group_public_id=group_id, leg_index=0, shard_key="s0")
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(201),
            group_public_id=group_id,
            leg_index=1,
            shard_key="s1",
            timestamp=_T2,
        )
    )
    current = await _repo.get_current_paired_execution_legs(group_id)
    assert [leg["leg_index"] for leg in current] == [0, 1]
    temporal = await _repo.get_paired_execution_legs(group_id, _T0)
    assert [leg["leg_index"] for leg in temporal] == [0]


@pytest.mark.asyncio
async def test_project_leg_fill_sets_signed_cumulative_status_and_venue_ids(
    _repo: SQLAlchemyRepository,
) -> None:
    """A grouped fill sets the leg's signed cumulative qty, status and venue ids.

    Given: an active armed buy leg with zero fill,
    When: project_paired_execution_leg_fill runs for its client_order_id with a
        positive signed cumulative and a 'filled' status,
    Then: it returns ORIGINAL_APPLIED and the active successor carries the new
        filled_signed_qty, status, exchange_order_id and last_venue_event_id, so
        the guard scanner sees real exposure.
    """
    leg_id = _pid(200)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-1",
            status=PairedExecutionLegStatusEnum.ARMED.value,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-1",
        5.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        exchange_order_id="exch-1",
        last_venue_event_id=42,
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].filled_signed_qty == 5.0
    assert active[0].status == PairedExecutionLegStatusEnum.FILLED.value
    assert active[0].exchange_order_id == "exch-1"
    assert active[0].last_venue_event_id == 42


@pytest.mark.asyncio
async def test_project_leg_fill_is_monotonic_skipping_stale_and_duplicate(
    _repo: SQLAlchemyRepository,
) -> None:
    """Projection only grows the cumulative; a stale or duplicate replay is a no-op.

    Given: an active leg already at filled_signed_qty=5,
    When: projections arrive for the same (5) and a smaller (3) cumulative, then a
        larger (8) one,
    Then: the equal and smaller replays return ORIGINAL_NOOP without regressing
        the leg, and only the larger cumulative is applied — so out-of-order /
        duplicate fills never shrink the recorded exposure.
    """
    leg_id = _pid(200)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-1",
            status=PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
            filled_signed_qty=5.0,
        )
    )
    dup = await _repo.project_paired_execution_leg_fill(
        "cid-1", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    stale = await _repo.project_paired_execution_leg_fill(
        "cid-1", 3.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 3
    )
    grow = await _repo.project_paired_execution_leg_fill(
        "cid-1", 8.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 4
    )
    assert dup == PairedFillProjection.ORIGINAL_NOOP
    assert stale == PairedFillProjection.ORIGINAL_NOOP
    assert grow == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == 8.0


@pytest.mark.asyncio
async def test_project_leg_fill_clamps_bus_time_for_future_stamped_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A future-stamped active leg keeps a non-inverted SCD2 interval on projection.

    Given: a current-active armed leg whose ``timestamp`` is in the future (a
        sibling coordinator armed it with a clock running ahead),
    When: project_paired_execution_leg_fill runs with an EARLIER ``bus_time``
        (the recovering coordinator's wall clock),
    Then: the close / successor bus time is clamped to the leg's own timestamp,
        so the closed predecessor's ``known_to`` is not set before its
        ``timestamp`` and the fill successor is not backdated before its
        predecessor — the SCD2 validity intervals stay ordered.
    """
    future = datetime(2099, 1, 1, tzinfo=UTC)
    leg_id = _pid(220)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-future",
            status=PairedExecutionLegStatusEnum.ARMED.value,
            timestamp=future,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-future",
        4.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    async with _repo.session() as session:
        versions = list(
            (
                await session.execute(
                    select(PairedExecutionLeg)
                    .where(PairedExecutionLeg.public_id == leg_id)
                    .order_by(PairedExecutionLeg.id)
                )
            )
            .scalars()
            .all()
        )
    assert len(versions) == 2
    predecessor, successor = versions
    assert predecessor.known_to == future
    assert predecessor.known_to >= predecessor.timestamp
    assert successor.timestamp == future
    assert successor.timestamp >= predecessor.timestamp
    assert successor.known_to == KNOWN_TO_MAX
    assert successor.filled_signed_qty == 4.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("terminal_status", "expected_status"),
    [
        (
            PairedExecutionLegStatusEnum.REJECTED.value,
            PairedExecutionLegStatusEnum.REJECTED.value,
        ),
        (
            PairedExecutionLegStatusEnum.CANCELLED.value,
            PairedExecutionLegStatusEnum.CANCELLED.value,
        ),
        (
            PairedExecutionLegStatusEnum.EXPIRED.value,
            PairedExecutionLegStatusEnum.EXPIRED.value,
        ),
        (
            PairedExecutionLegStatusEnum.BROKEN.value,
            PairedExecutionLegStatusEnum.FILLED.value,
        ),
        (
            PairedExecutionLegStatusEnum.COMPENSATING.value,
            PairedExecutionLegStatusEnum.COMPENSATING.value,
        ),
        (
            PairedExecutionLegStatusEnum.FLATTENED.value,
            PairedExecutionLegStatusEnum.FILLED.value,
        ),
        (
            PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
            PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
        ),
    ],
)
async def test_project_leg_fill_late_reentry_per_terminal_status(
    _repo: SQLAlchemyRepository, terminal_status: str, expected_status: str
) -> None:
    """A LATE original fill re-enters each post-break leg status per the 5d.2 FSM.

    Given: an active leg already in each fill-terminal status with zero fill,
    When: a LATE growing original fill arrives for its client_order_id,
    Then: filled_signed_qty is updated (real venue exposure only grows) and the
        successor status follows the re-entry FSM — flattened/broken reopen to
        ``filled`` (so the sweep re-flattens the residual), while
        compensating/cancelled/expired/rejected/manual_intervention keep their
        status. Covers the whole terminal set so a new terminal status added
        without a re-entry policy is caught.
    """
    leg_id = _pid(200)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-1",
            status=terminal_status,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-1", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == 5.0
    assert active[0].status == expected_status


@pytest.mark.asyncio
async def test_project_leg_fill_late_reentry_keeps_flattened_when_no_residual(
    _repo: SQLAlchemyRepository,
) -> None:
    """A late fill that does not re-open exposure leaves a flattened leg flattened.

    Given: a flattened leg already over-compensated (filled=3, compensated=5),
    When: a late original fill grows filled to exactly the compensated magnitude
        (5), so open_qty collapses to zero,
    Then: the leg stays FLATTENED (no spurious reopen) — the reopen only fires when
        real residual exposure reappears.
    """
    leg_id = _pid(201)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-nores",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=3.0,
            compensated_signed_qty=5.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-nores", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == 5.0
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_project_leg_fill_late_reentry_reopens_short_flattened_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A late SELL fill on a flattened SHORT leg reopens it (sign-independent reopen).

    Given: a flattened short leg (filled=−10, compensated=−10, open 0),
    When: a late original SELL fill grows the signed cumulative to −15,
    Then: filled becomes −15, the residual reappears (open=−5) and the leg reopens
        to FILLED — the reopen uses abs(open_qty) so it is symmetric to the long
        case.
    """
    leg_id = _pid(202)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="sell",
            client_order_id="cid-short",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=-10.0,
            compensated_signed_qty=-10.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-short", -15.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == -15.0
    assert active[0].status == PairedExecutionLegStatusEnum.FILLED.value


@pytest.mark.asyncio
async def test_project_leg_fill_carries_every_other_column(_repo: SQLAlchemyRepository) -> None:
    """Given a fully-populated leg, projection changes only fill fields; the rest carry.

    Introspects the ORM columns so a future leg column added without a matching
    carry-forward assignment in project_paired_execution_leg_fill is caught here
    rather than silently reset on every fill projection.
    """
    leg_id = _pid(208)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(702),
            client_order_id="cid-cf",
            exchange_order_id="exchange-existing",
            filled_signed_qty=0.0,
            compensated_signed_qty=1.5,
            compensation_seq=4,
            last_venue_event_id=11,
            status=PairedExecutionLegStatusEnum.WORKING.value,
        )
    )
    before = (await _active_leg_versions(_repo, leg_id, _T0))[0]
    carried = {
        column.name: getattr(before, column.name) for column in PairedExecutionLeg.__table__.columns
    }
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-cf",
        6.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        exchange_order_id="exchange-new",
        last_venue_event_id=42,
    )
    after = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    advanced = {
        "id",
        "known_to",
        "session_id",
        "sequence_id",
        "timestamp",
        "status",
        "filled_signed_qty",
        "exchange_order_id",
        "last_venue_event_id",
    }
    for column in PairedExecutionLeg.__table__.columns:
        if column.name in advanced:
            continue
        assert getattr(after, column.name) == carried[column.name], column.name
    assert after.status == PairedExecutionLegStatusEnum.FILLED.value
    assert after.filled_signed_qty == 6.0
    assert after.exchange_order_id == "exchange-new"
    assert after.last_venue_event_id == 42


@pytest.mark.asyncio
async def test_project_leg_fill_raises_on_duplicate_active_client_order_id(
    _repo: SQLAlchemyRepository,
) -> None:
    """Two active legs sharing a client_order_id is a data-integrity violation, not silent.

    Given: two active legs in one group that share a client_order_id (the index is
        not unique; order ids are UUID7 so this should be impossible),
    When: project_paired_execution_leg_fill resolves the leg,
    Then: it raises rather than silently picking the first, so a corrupt
        client-order identity is surfaced (recovery catches it per leg).
    """
    group_id = _pid(100)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(200), group_public_id=group_id, leg_index=0, client_order_id="dup"
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(201), group_public_id=group_id, leg_index=1, client_order_id="dup"
        )
    )
    with pytest.raises(ValueError, match="data integrity"):
        await _repo.project_paired_execution_leg_fill(
            "dup", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
        )


async def _insert_fill_event(
    repo: SQLAlchemyRepository,
    *,
    client_order_id: str,
    cum_fill_size: float | None,
    event_type: str = "fill_observed",
    side: str = "buy",
    status: str = "filled",
) -> int:
    """Insert a venue event and return its auto-increment id (id order = insert order)."""
    new_id: int = await repo.insert_venue_event(
        {
            "event_type": event_type,
            "shard_key": "kraken.BTC-USD.live",
            "wallet_public_id": _WALLET_ID,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": client_order_id,
            "exchange_order_id": f"exch-{client_order_id}",
            "side": side,
            "status": status,
            "fill_size": cum_fill_size,
            "cum_fill_size": cum_fill_size,
            "received_at": _T0,
            "session_id": _SESSION_ID,
            "sequence_id": 1,
            "timestamp": _T0,
        }
    )
    return new_id


@pytest.mark.asyncio
async def test_get_max_cumulative_fill_returns_largest_cumulative_not_latest_id(
    _repo: SQLAlchemyRepository,
) -> None:
    """The recovery fill lookup returns the MAX cumulative event, not the latest id.

    Given: three fill_observed events for one client order with cumulatives 3, 8, 5
        inserted in that id order (so the largest, 8, is NOT the latest id), plus a
        null-cumulative event, a non-fill event, and a different order's event,
    When: get_max_cumulative_fill_venue_event runs,
    Then: it returns the cum_fill_size=8 event (the true cumulative), ignoring the
        later-but-smaller, null-cumulative, non-fill, and other-order rows — so an
        out-of-order executor write cannot make recovery read a smaller cumulative.
    """
    await _insert_fill_event(_repo, client_order_id="cid-1", cum_fill_size=3.0)
    id_of_max = await _insert_fill_event(_repo, client_order_id="cid-1", cum_fill_size=8.0)
    await _insert_fill_event(_repo, client_order_id="cid-1", cum_fill_size=5.0)
    await _insert_fill_event(_repo, client_order_id="cid-1", cum_fill_size=None)
    await _insert_fill_event(
        _repo, client_order_id="cid-1", cum_fill_size=99.0, event_type="order_accepted"
    )
    await _insert_fill_event(_repo, client_order_id="cid-other", cum_fill_size=42.0)
    event = await _repo.get_max_cumulative_fill_venue_event("cid-1")
    assert event is not None
    assert event["cum_fill_size"] == 8.0
    assert event["id"] == id_of_max
    assert await _repo.get_max_cumulative_fill_venue_event("cid-absent") is None


@pytest.mark.asyncio
async def test_list_current_paired_execution_groups_empty_statuses_is_noop(
    _repo: SQLAlchemyRepository,
) -> None:
    """An empty status set short-circuits to an empty list without querying.

    Given: an empty ``statuses`` argument,
    When: list_current_paired_execution_groups runs,
    Then: it returns ``[]`` without issuing an ``IN ()`` query — mirroring the
        defensive guard on the sibling ``list_active_paired_execution_groups``.
    """
    assert await _repo.list_current_paired_execution_groups([]) == []


@pytest.mark.asyncio
async def test_project_leg_fill_no_matching_leg_is_noop(_repo: SQLAlchemyRepository) -> None:
    """A fill whose client_order_id matches no leg is a no-op (non-grouped order).

    Given: no leg bound to the fill's client_order_id,
    When: project_paired_execution_leg_fill runs,
    Then: it returns NO_MATCH without error, so a non-grouped fill is harmlessly
        ignored (and the live hook can then try the compensation projection).
    """
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-absent", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.NO_MATCH


@pytest.mark.asyncio
async def test_project_leg_fill_sell_leg_records_negative_signed_qty(
    _repo: SQLAlchemyRepository,
) -> None:
    """A sell leg's fill is stored as a negative signed cumulative.

    Given: an active sell leg,
    When: a projection arrives with a negative signed cumulative,
    Then: filled_signed_qty is the negative value, so the signed-qty model
        (buy +, sell −) is preserved for the open-qty accounting.
    """
    leg_id = _pid(200)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="sell",
            client_order_id="cid-1",
            status=PairedExecutionLegStatusEnum.WORKING.value,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-1",
        -5.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == -5.0


@pytest.mark.asyncio
async def test_project_leg_fill_carries_forward_venue_ids_when_none(
    _repo: SQLAlchemyRepository,
) -> None:
    """Omitted venue ids carry forward the leg's existing values.

    Given: an active leg already carrying an exchange_order_id and
        last_venue_event_id,
    When: a growing projection arrives with both venue ids omitted (None),
    Then: the successor keeps the existing venue ids while applying the new
        filled_signed_qty.
    """
    leg_id = _pid(200)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-1",
            status=PairedExecutionLegStatusEnum.WORKING.value,
            exchange_order_id="exch-existing",
            last_venue_event_id=7,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-1", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].exchange_order_id == "exch-existing"
    assert active[0].last_venue_event_id == 7
    assert active[0].filled_signed_qty == 5.0


@pytest.mark.asyncio
async def test_project_leg_terminal_sets_status_and_preserves_fill(
    _repo: SQLAlchemyRepository,
) -> None:
    """A venue terminal projects the leg status while preserving exposure.

    Given: an active partially-filled buy leg carrying filled_signed_qty,
    When: project_paired_execution_leg_terminal runs for its client_order_id with
        a 'cancelled' status and a new exchange_order_id,
    Then: it returns True and the active successor carries the cancelled status
        and the new exchange_order_id while PRESERVING filled_signed_qty, so the
        compensator still sees the real partial exposure.
    """
    leg_id = _pid(240)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-term",
            status=PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
            filled_signed_qty=2.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_terminal(
        "cid-term",
        PairedExecutionLegStatusEnum.CANCELLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        exchange_order_id="exch-term",
    )
    assert applied is True
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].status == PairedExecutionLegStatusEnum.CANCELLED.value
    assert active[0].filled_signed_qty == 2.0
    assert active[0].exchange_order_id == "exch-term"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "skip_status",
    [
        PairedExecutionLegStatusEnum.FILLED.value,
        PairedExecutionLegStatusEnum.REJECTED.value,
        PairedExecutionLegStatusEnum.CANCELLED.value,
        PairedExecutionLegStatusEnum.EXPIRED.value,
        PairedExecutionLegStatusEnum.BROKEN.value,
        PairedExecutionLegStatusEnum.COMPENSATING.value,
        PairedExecutionLegStatusEnum.FLATTENED.value,
        PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
    ],
)
async def test_project_leg_terminal_skips_filled_and_terminal(
    _repo: SQLAlchemyRepository, skip_status: str
) -> None:
    """A leg already FILLED or in any terminal state is not re-projected.

    Given: an active leg already FILLED or in a terminal state,
    When: project_paired_execution_leg_terminal runs,
    Then: it returns False without writing a successor — a fully filled order
        needs no breakage and a re-delivered terminal event is idempotent.
    """
    leg_id = _pid(241)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-skip",
            status=skip_status,
        )
    )
    applied = await _repo.project_paired_execution_leg_terminal(
        "cid-skip",
        PairedExecutionLegStatusEnum.EXPIRED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    assert applied is False
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].status == skip_status


@pytest.mark.asyncio
async def test_project_leg_terminal_no_matching_leg_is_noop(
    _repo: SQLAlchemyRepository,
) -> None:
    """A terminal whose client_order_id matches no leg is a no-op (non-grouped)."""
    applied = await _repo.project_paired_execution_leg_terminal(
        "cid-absent",
        PairedExecutionLegStatusEnum.REJECTED.value,
        _T1,
        _NEXT_SESSION_ID,
        1,
    )
    assert applied is False


@pytest.mark.asyncio
async def test_project_leg_terminal_raises_on_duplicate_active_client_order_id(
    _repo: SQLAlchemyRepository,
) -> None:
    """Two active legs sharing a client_order_id is a data-integrity error.

    Given: two active legs bound to the same client_order_id,
    When: project_paired_execution_leg_terminal resolves the leg,
    Then: it raises ValueError rather than terminalizing an arbitrary leg — the
        scanner isolates this per leg so it never blocks the rest.
    """
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(242),
            leg_index=0,
            side="buy",
            client_order_id="cid-dup-term",
            status=PairedExecutionLegStatusEnum.WORKING.value,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(243),
            group_public_id=_pid(101),
            leg_index=1,
            side="sell",
            client_order_id="cid-dup-term",
            status=PairedExecutionLegStatusEnum.WORKING.value,
        )
    )
    with pytest.raises(ValueError, match="2 active legs share client_order_id cid-dup-term"):
        await _repo.project_paired_execution_leg_terminal(
            "cid-dup-term",
            PairedExecutionLegStatusEnum.CANCELLED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
        )


@pytest.mark.asyncio
async def test_project_leg_terminal_clamps_bus_time_for_future_stamped_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A future-stamped active leg keeps a non-inverted SCD2 interval on terminal.

    Given: a current-active working leg whose ``timestamp`` is in the future,
    When: project_paired_execution_leg_terminal runs with an EARLIER ``bus_time``,
    Then: the close / successor bus time is clamped to the leg's own timestamp so
        the SCD2 validity intervals stay ordered — the same clock-skew guard the
        fill projection applies.
    """
    future = datetime(2099, 1, 1, tzinfo=UTC)
    leg_id = _pid(244)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            leg_index=0,
            side="buy",
            client_order_id="cid-term-future",
            status=PairedExecutionLegStatusEnum.WORKING.value,
            timestamp=future,
        )
    )
    applied = await _repo.project_paired_execution_leg_terminal(
        "cid-term-future",
        PairedExecutionLegStatusEnum.EXPIRED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    assert applied is True
    async with _repo.session() as session:
        versions = list(
            (
                await session.execute(
                    select(PairedExecutionLeg)
                    .where(PairedExecutionLeg.public_id == leg_id)
                    .order_by(PairedExecutionLeg.id)
                )
            )
            .scalars()
            .all()
        )
    assert len(versions) == 2
    predecessor, successor = versions
    assert predecessor.known_to == future
    assert successor.timestamp == future
    assert successor.timestamp >= predecessor.timestamp
    assert successor.known_to == KNOWN_TO_MAX
    assert successor.status == PairedExecutionLegStatusEnum.EXPIRED.value


@pytest.mark.asyncio
async def test_outbox_ignores_historical_leg_command_binding(
    _repo: SQLAlchemyRepository,
) -> None:
    """Only a current leg binding releases a grouped command.

    Given: An armed group with a closed leg binding that looks active at the
        slower poller's clock and a replacement binding stamped ahead.
    When: The outbox polls at that earlier time.
    Then: The two current leg commands are returned and the orphan is held.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(
        _repo,
        group_public_id=group_id,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        leg0_command=_pid(300),
        leg1_command=_pid(301),
    )
    async with _repo.session() as session:
        leg = await session.scalar(
            select(PairedExecutionLeg).where(PairedExecutionLeg.public_id == _pid(200))
        )
        assert leg is not None
        leg.timestamp = _T2
        session.add(
            PairedExecutionLeg(
                public_id=_pid(200),
                group_public_id=group_id,
                leg_index=0,
                exchange="kraken",
                mode="live",
                instrument="BTC-USD",
                shard_key="kraken:BTC-USD:live",
                side="buy",
                target_qty=1.0,
                signal_public_id=_pid(900),
                command_public_id=_pid(399),
                status=PairedExecutionLegStatusEnum.PENDING.value,
                filled_signed_qty=0.0,
                compensated_signed_qty=0.0,
                compensation_seq=0,
                wallet_public_id=_WALLET_ID,
                operator_public_id=_OPERATOR_ID,
                created_at=_T0,
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=_T0,
                known_to=_T2,
            )
        )
        await session.commit()
    await _insert_created_command(_repo, public_id=_pid(300), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(301), correlation_id=group_id)
    await _insert_created_command(_repo, public_id=_pid(399), correlation_id=group_id)
    rows = await _repo.get_undispatched_commands(as_of=_T1, limit=10)
    assert sorted(row["public_id"] for row in rows) == [_pid(300), _pid(301)]


@pytest.mark.asyncio
async def test_try_arm_carries_group_columns_forward(
    _repo: SQLAlchemyRepository,
) -> None:
    """Arming carries every group column forward except the SCD2/status set.

    Given: a complete assembling group,
    When: try_arm arms it,
    Then: the new active (armed) version preserves every column except
        id/known_to/session_id/sequence_id/timestamp/status, and those carry
        the new bus-time provenance.
    """
    group_id = _pid(100)
    await _seed_two_leg_group(_repo, group_public_id=group_id)
    before = (await _active_group_versions(_repo, group_id, _T0))[0]
    carried = {
        column.name: getattr(before, column.name)
        for column in PairedExecutionGroup.__table__.columns
    }
    assert (
        await _repo.try_arm_paired_execution_group_if_complete(group_id, _T1, _NEXT_SESSION_ID, 7)
        is True
    )
    after = (await _active_group_versions(_repo, group_id, _T2))[0]
    advanced = {"id", "known_to", "session_id", "sequence_id", "timestamp", "status"}
    for column in PairedExecutionGroup.__table__.columns:
        if column.name in advanced:
            continue
        assert getattr(after, column.name) == carried[column.name], column.name
    assert after.status == PairedExecutionGroupStatusEnum.ARMED.value
    assert after.session_id == _NEXT_SESSION_ID
    assert after.sequence_id == 7
    assert after.timestamp == _T1


async def _insert_flatten_command(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    supersedes_command_id: str,
    client_order_id: str,
    side: str,
    quantity: float = 1.0,
    idempotency_key: str | None = None,
    correlation_id: str = "00000000-0000-0000-0000-000000000100",
    now: datetime = _T0,
) -> None:
    """Insert an active reduce-only MARKET flatten command superseding a leg's order.

    Mirrors what the guard scanner's ``claim_leg_and_insert_flatten_command``
    emits: a ``reduce_only`` ``submit`` whose
    ``supersedes_command_id`` is the leg's ORIGINAL command and whose
    ``client_order_id`` is a fresh venue order id, so its fill routes back to the
    leg's ``compensated_signed_qty`` by command identity. ``idempotency_key``
    defaults to a unique per-order key; pass the real
    ``paired:{group}:{leg}:flatten:{seq}`` form to make the flatten the leg's
    CURRENT-``compensation_seq`` order, the one terminal-event routing
    (``_current_flatten_is_terminal``) treats as live.
    """
    async with repo.session() as session:
        session.add(
            TradeCommand(
                public_id=public_id,
                command_type="submit",
                shard_key="kraken:BTC-USD:live",
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                strategy_id="engine",
                client_order_id=client_order_id,
                venue_client_id=client_order_id,
                side=side,
                order_type="market",
                quantity=quantity,
                price=None,
                reduce_only=True,
                status=TradeCommandStatusEnum.CREATED.value,
                created_at=now,
                correlation_id=correlation_id,
                supersedes_command_id=supersedes_command_id,
                idempotency_key=(
                    f"flatten:{client_order_id}" if idempotency_key is None else idempotency_key
                ),
                wallet_public_id="",
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=now,
            )
        )
        await session.commit()


@pytest.mark.asyncio
async def test_compensation_fill_flattens_fully_compensated_long_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A long leg whose sell-flatten fully fills lands compensated positive and FLATTENED.

    Given: a compensating long leg (filled_signed_qty=+10) with a reduce-only
        SELL flatten order that filled cumulatively 10,
    When: project_paired_execution_compensation_fill routes the flatten fill by
        command identity,
    Then: it returns COMPENSATION_APPLIED, compensated_signed_qty becomes +10
        (negated sell fill, so open_qty = filled − compensated = 0) and the leg
        is FLATTENED, while filled_signed_qty is preserved.
    """
    leg_id = _pid(300)
    await _insert_created_command(_repo, public_id=_pid(700), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(700),
            client_order_id="orig-cid",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(800),
        supersedes_command_id=_pid(700),
        client_order_id="flat-1",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-1", cum_fill_size=10.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-1", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].compensated_signed_qty == 10.0
    assert active[0].filled_signed_qty == 10.0
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_compensation_fill_flattens_fully_compensated_short_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A short leg whose buy-flatten fully fills lands compensated negative and FLATTENED.

    Given: a compensating short leg (filled_signed_qty=−10) with a reduce-only
        BUY flatten order that filled cumulatively 10,
    When: the compensation fill is routed,
    Then: compensated_signed_qty becomes −10 (negated buy fill), open_qty =
        −10 − (−10) = 0 and the leg is FLATTENED — the sign mirror of the long
        case.
    """
    leg_id = _pid(301)
    await _insert_created_command(_repo, public_id=_pid(701), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="sell",
            command_public_id=_pid(701),
            client_order_id="orig-cid-s",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=-10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(801),
        supersedes_command_id=_pid(701),
        client_order_id="flat-s",
        side="buy",
    )
    await _insert_fill_event(_repo, client_order_id="flat-s", cum_fill_size=10.0, side="buy")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-s", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == -10.0
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_compensation_fill_partial_stays_compensating(_repo: SQLAlchemyRepository) -> None:
    """A partially-filled flatten leaves residual exposure and the leg COMPENSATING.

    Given: a compensating long leg (filled=+10) whose sell-flatten filled only 4,
    When: the compensation fill is routed,
    Then: compensated_signed_qty is +4 (open residual +6) so the leg stays
        COMPENSATING — completion waits until the residual collapses to zero.
    """
    leg_id = _pid(302)
    await _insert_created_command(_repo, public_id=_pid(702), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(702),
            client_order_id="orig-p",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(802),
        supersedes_command_id=_pid(702),
        client_order_id="flat-p",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-p", cum_fill_size=4.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-p", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 4.0
    assert active[0].status == PairedExecutionLegStatusEnum.COMPENSATING.value


@pytest.mark.asyncio
async def test_compensation_fill_sums_multiple_flatten_orders_additively(
    _repo: SQLAlchemyRepository,
) -> None:
    """Compensated accumulates across re-compensation rounds, not just the last order.

    Given: a compensating long leg (filled=+10) with TWO reduce-only sell-flatten
        orders (one filled 6, a second round filled 4) plus a third flatten order
        with no fills,
    When: the compensation fill for the second order is routed,
    Then: compensated_signed_qty is the additive sum +10 (6 + 4; the unfilled
        order contributes nothing) and the leg is FLATTENED — proving a single
        monotonic scalar (which would ignore round 2's restart-at-zero cumulative)
        is not used.
    """
    leg_id = _pid(303)
    await _insert_created_command(_repo, public_id=_pid(703), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(703),
            client_order_id="orig-m",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(803),
        supersedes_command_id=_pid(703),
        client_order_id="flat-m1",
        side="sell",
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(804),
        supersedes_command_id=_pid(703),
        client_order_id="flat-m2",
        side="sell",
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(805),
        supersedes_command_id=_pid(703),
        client_order_id="flat-m3",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-m1", cum_fill_size=6.0, side="sell")
    await _insert_fill_event(_repo, client_order_id="flat-m2", cum_fill_size=4.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-m2", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 10.0
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_compensation_fill_sign_uses_command_side_not_venue_side(
    _repo: SQLAlchemyRepository,
) -> None:
    """The compensation sign follows the COMMAND side, not a venue-event echo.

    Given: a compensating long leg (filled=+10) with a SELL flatten command whose
        venue fill event is mislabelled side='buy',
    When: the compensation fill is routed,
    Then: compensated_signed_qty is +10 (from the command's SELL side), not −10 —
        a mislabelled venue echo cannot invert the accounting.
    """
    leg_id = _pid(304)
    await _insert_created_command(_repo, public_id=_pid(706), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(706),
            client_order_id="orig-sg",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(806),
        supersedes_command_id=_pid(706),
        client_order_id="flat-sg",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-sg", cum_fill_size=10.0, side="buy")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-sg", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 10.0


@pytest.mark.asyncio
async def test_compensation_fill_is_idempotent_noop_on_replay(
    _repo: SQLAlchemyRepository,
) -> None:
    """A re-delivered flatten fill recomputes the same value and writes no successor.

    Given: a leg already FLATTENED with compensated=+10 from a prior projection,
    When: the same flatten fill is routed again,
    Then: it returns COMPENSATION_NOOP and no new SCD2 version is written — the
        recompute is replay-safe.
    """
    leg_id = _pid(305)
    await _insert_created_command(_repo, public_id=_pid(707), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(707),
            client_order_id="orig-i",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(807),
        supersedes_command_id=_pid(707),
        client_order_id="flat-i",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-i", cum_fill_size=10.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-i", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_NOOP
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].timestamp == _T0


@pytest.mark.asyncio
async def test_compensation_fill_preserves_manual_intervention_status(
    _repo: SQLAlchemyRepository,
) -> None:
    """A flatten fill records compensated but never auto-clears manual_intervention.

    Given: a manual_intervention long leg (filled=+10) whose sell-flatten filled 10,
    When: the compensation fill is routed,
    Then: compensated_signed_qty is updated to +10 (authoritative accounting) but
        the status STAYS manual_intervention — auto-flatten must not override an
        operator escalation.
    """
    leg_id = _pid(306)
    await _insert_created_command(_repo, public_id=_pid(708), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(708),
            client_order_id="orig-mi",
            status=PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(808),
        supersedes_command_id=_pid(708),
        client_order_id="flat-mi",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-mi", cum_fill_size=10.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-mi", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 10.0
    assert active[0].status == PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value


@pytest.mark.asyncio
async def test_compensation_fill_no_match_when_no_flatten_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A fill whose client_order_id is no reduce-only flatten command is NO_MATCH.

    Given: no flatten command bound to the fill's client_order_id,
    When: the compensation projection runs,
    Then: it returns NO_MATCH so an ordinary fill is harmlessly ignored.
    """
    result = await _repo.project_paired_execution_compensation_fill(
        "absent", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.NO_MATCH


@pytest.mark.asyncio
async def test_compensation_fill_no_match_when_superseded_command_is_not_a_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A flatten superseding a non-leg command resolves no leg and is NO_MATCH.

    Given: a reduce-only flatten command whose supersedes_command_id matches no
        leg's command_public_id,
    When: the compensation projection runs,
    Then: it returns NO_MATCH without writing anything.
    """
    await _insert_flatten_command(
        _repo,
        public_id=_pid(809),
        supersedes_command_id=_pid(999),
        client_order_id="flat-orphan",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-orphan", cum_fill_size=5.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-orphan", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.NO_MATCH


@pytest.mark.asyncio
async def test_compensation_fill_raises_on_duplicate_active_flatten_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """Two active flatten commands sharing the flatten client_order_id is a hard error.

    Given: two active reduce-only flatten commands with the same client_order_id,
    When: the compensation projection resolves the command,
    Then: it raises ValueError rather than silently picking one — a data-integrity
        guard mirroring the leg-fill duplicate guard.
    """
    await _insert_flatten_command(
        _repo,
        public_id=_pid(810),
        supersedes_command_id=_pid(700),
        client_order_id="flat-dup",
        side="sell",
    )
    async with _repo.session() as session:
        session.add(
            TradeCommand(
                public_id=_pid(811),
                command_type="submit",
                shard_key="kraken:BTC-USD:live",
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                strategy_id="engine",
                client_order_id="flat-dup",
                venue_client_id="flat-dup",
                side="sell",
                order_type="market",
                quantity=1.0,
                price=None,
                reduce_only=True,
                status=TradeCommandStatusEnum.CREATED.value,
                created_at=_T0,
                correlation_id=_pid(100),
                supersedes_command_id=_pid(700),
                idempotency_key="flatten:flat-dup-2",
                wallet_public_id="",
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=_T0,
            )
        )
        await session.commit()
    with pytest.raises(ValueError, match="active flatten commands share"):
        await _repo.project_paired_execution_compensation_fill("flat-dup", _T1, _NEXT_SESSION_ID, 2)


@pytest.mark.asyncio
async def test_compensation_fill_clamps_bus_time_for_future_stamped_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A future-stamped compensating leg keeps a non-inverted SCD2 interval.

    Given: a compensating leg whose timestamp is in the future (a sibling
        coordinator's clock ran ahead),
    When: the compensation fill is routed with an EARLIER bus_time,
    Then: the close / successor bus time is clamped to the leg's timestamp so the
        predecessor known_to is never set before its timestamp and the successor
        is never backdated — the same clamp the fill projection uses.
    """
    future = _T0 + timedelta(seconds=10)
    leg_id = _pid(309)
    await _insert_created_command(_repo, public_id=_pid(713), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(713),
            client_order_id="orig-fut",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            timestamp=future,
            created_at=future,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(813),
        supersedes_command_id=_pid(713),
        client_order_id="flat-fut",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-fut", cum_fill_size=10.0, side="sell")
    result = await _repo.project_paired_execution_compensation_fill(
        "flat-fut", _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    async with _repo.session() as session:
        versions = list(
            (
                await session.execute(
                    select(PairedExecutionLeg)
                    .where(PairedExecutionLeg.public_id == leg_id)
                    .order_by(PairedExecutionLeg.id)
                )
            )
            .scalars()
            .all()
        )
    assert len(versions) == 2
    predecessor, successor = versions
    assert predecessor.known_to == future
    assert predecessor.known_to >= predecessor.timestamp
    assert successor.timestamp == future
    assert successor.known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_reproject_leg_compensation_recovers_downtime_flatten_fill(
    _repo: SQLAlchemyRepository,
) -> None:
    """Recovery re-derives a leg's compensated qty from venue_events on restart.

    Given: a compensating long leg recovered with a STALE compensated=0 while its
        sell-flatten order had actually filled 10 during downtime,
    When: reproject_paired_execution_leg_compensation runs for the leg,
    Then: it returns COMPENSATION_APPLIED, restores compensated=+10 from the
        authoritative venue_events and FLATTENS the leg — recovery parity for the
        compensation path.
    """
    leg_id = _pid(310)
    await _insert_created_command(_repo, public_id=_pid(714), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(714),
            client_order_id="orig-rec",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(814),
        supersedes_command_id=_pid(714),
        client_order_id="flat-rec",
        side="sell",
    )
    await _insert_fill_event(_repo, client_order_id="flat-rec", cum_fill_size=10.0, side="sell")
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 10.0
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_reproject_leg_compensation_no_match_when_leg_absent(
    _repo: SQLAlchemyRepository,
) -> None:
    """Recovery for a vanished leg is NO_MATCH without error."""
    result = await _repo.reproject_paired_execution_leg_compensation(
        _pid(999), _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.NO_MATCH


@pytest.mark.asyncio
async def test_reproject_leg_compensation_noop_when_leg_has_no_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A leg with no bound command has no flatten orders, so recovery is a NOOP.

    Given: a compensating leg whose command_public_id is None (no original
        command, so no flatten orders can supersede it),
    When: reproject_paired_execution_leg_compensation runs,
    Then: it returns COMPENSATION_NOOP and writes no successor.
    """
    leg_id = _pid(311)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=None,
            client_order_id="orig-nocmd",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_NOOP
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert len(active) == 1
    assert active[0].timestamp == _T0


@pytest.mark.asyncio
async def test_compensation_recompute_raises_on_duplicate_flatten_client_order_id(
    _repo: SQLAlchemyRepository,
) -> None:
    """Two flatten commands sharing a client_order_id fail closed, never double-count.

    Given: a compensating leg with TWO active reduce-only flatten commands that
        supersede its original command and share the SAME client_order_id (a
        corruption — each would read the same venue max-cumulative),
    When: the compensation recompute runs,
    Then: it raises ValueError rather than counting that order's fill twice (which
        would falsely zero open_qty and FLATTEN an exposed leg).
    """
    leg_id = _pid(320)
    await _insert_created_command(_repo, public_id=_pid(720), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(720),
            client_order_id="orig-dupcid",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    for cmd_pid, idem in ((_pid(820), "a"), (_pid(821), "b")):
        async with _repo.session() as session:
            session.add(
                TradeCommand(
                    public_id=cmd_pid,
                    command_type="submit",
                    shard_key="kraken:BTC-USD:live",
                    exchange="kraken",
                    instrument="BTC-USD",
                    mode="live",
                    strategy_id="engine",
                    client_order_id="flat-shared",
                    venue_client_id="flat-shared",
                    side="sell",
                    order_type="market",
                    quantity=1.0,
                    price=None,
                    reduce_only=True,
                    status=TradeCommandStatusEnum.CREATED.value,
                    created_at=_T0,
                    correlation_id=_pid(100),
                    supersedes_command_id=_pid(720),
                    idempotency_key=f"flatten:flat-shared:{idem}",
                    wallet_public_id="",
                    session_id=_SESSION_ID,
                    sequence_id=1,
                    timestamp=_T0,
                )
            )
            await session.commit()
    await _insert_fill_event(_repo, client_order_id="flat-shared", cum_fill_size=10.0, side="sell")
    with pytest.raises(ValueError, match="duplicate active flatten client_order_id"):
        await _repo.reproject_paired_execution_leg_compensation(leg_id, _T1, _NEXT_SESSION_ID, 2)


@pytest.mark.asyncio
async def test_compensation_recompute_raises_on_unexpected_flatten_side(
    _repo: SQLAlchemyRepository,
) -> None:
    """A flatten command with a non-buy/sell side fails closed.

    Given: a compensating leg whose reduce-only flatten command carries a
        malformed side that BYPASSED the ``ck_trade_commands_side`` DB
        CHECK (the recompute's ValueError is defense-in-depth for a row
        written by raw SQL or predating migration 0010 — the CHECK now
        rejects such a side on normal inserts, so the test plants it with
        ``PRAGMA ignore_check_constraints=ON`` to reach the guard),
    When: the compensation recompute runs,
    Then: it raises ValueError rather than silently treating the side as a buy
        (which would invert the compensation sign).
    """
    leg_id = _pid(321)
    await _insert_created_command(_repo, public_id=_pid(721), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(721),
            client_order_id="orig-badside",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
        )
    )
    async with _repo.session() as session:
        await session.execute(text("PRAGMA ignore_check_constraints=ON"))
        session.add(
            TradeCommand(
                public_id=_pid(822),
                command_type="submit",
                shard_key="kraken:BTC-USD:live",
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                strategy_id="engine",
                client_order_id="flat-bad",
                venue_client_id="flat-bad",
                side="hold",
                order_type="market",
                quantity=1.0,
                price=None,
                reduce_only=True,
                status=TradeCommandStatusEnum.CREATED.value,
                created_at=_T0,
                correlation_id=_pid(100),
                supersedes_command_id=_pid(721),
                idempotency_key="flatten:flat-bad",
                wallet_public_id="",
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=_T0,
            )
        )
        await session.commit()
    with pytest.raises(ValueError, match="unexpected side"):
        await _repo.reproject_paired_execution_leg_compensation(leg_id, _T1, _NEXT_SESSION_ID, 2)


_DEFAULT_GROUP_PID = "00000000-0000-0000-0000-000000000100"


def _current_seq_key(leg_public_id: str, seq: int) -> str:
    """Build the flatten idempotency key the leg's CURRENT compensation_seq expects."""
    return f"paired:{_DEFAULT_GROUP_PID}:{leg_public_id}:flatten:{seq}"


@pytest.mark.asyncio
async def test_compensation_reopens_leg_when_current_flatten_fully_fills_with_residual(
    _repo: SQLAlchemyRepository,
) -> None:
    """A fully-filled current flatten with residual reopens the leg for the next round.

    Given: a compensating long leg whose exposure grew to +15 (a late original
        fill) while its CURRENT-seq sell-flatten (quantity 10) fully filled 10,
    When: the compensation projection settles the leg,
    Then: compensated is +10, open residual is +5, and because the current flatten
        is terminal (filled to its quantity) the leg reopens to FILLED so the sweep
        re-flattens the residual on the next compensation_seq.
    """
    leg_id = _pid(330)
    await _insert_created_command(_repo, public_id=_pid(730), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(730),
            client_order_id="orig-reopen",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=15.0,
            compensation_seq=1,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(830),
        supersedes_command_id=_pid(730),
        client_order_id="flat-r1",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(leg_id, 1),
    )
    await _insert_fill_event(_repo, client_order_id="flat-r1", cum_fill_size=10.0, side="sell")
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 10.0
    assert active[0].status == PairedExecutionLegStatusEnum.FILLED.value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("event_type", "status"),
    [
        ("order_terminal", "cancelled"),
        ("order_rejected", "rejected"),
        ("order_breaker_open", "failed"),
        ("order_interlock_blocked", "failed"),
    ],
)
async def test_compensation_reopens_leg_when_current_flatten_aborts_with_residual(
    _repo: SQLAlchemyRepository, event_type: str, status: str
) -> None:
    """A cancelled / rejected current flatten leaving residual reopens the leg.

    Given: a compensating long leg (filled +10) whose CURRENT-seq sell-flatten
        (quantity 10) only partially filled 4 before the venue cancelled / rejected
        it (a durable order_terminal / order_rejected event),
    When: the compensation projection settles the leg,
    Then: compensated is +4, residual +6 remains, and because the current flatten
        terminalized the leg reopens to FILLED for the next round.
    """
    leg_id = _pid(331)
    await _insert_created_command(_repo, public_id=_pid(731), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(731),
            client_order_id="orig-abort",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            compensation_seq=1,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(831),
        supersedes_command_id=_pid(731),
        client_order_id="flat-abort",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(leg_id, 1),
    )
    await _insert_fill_event(_repo, client_order_id="flat-abort", cum_fill_size=4.0, side="sell")
    await _insert_fill_event(
        _repo,
        client_order_id="flat-abort",
        cum_fill_size=None,
        event_type=event_type,
        status=status,
        side="sell",
    )
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 4.0
    assert active[0].status == PairedExecutionLegStatusEnum.FILLED.value


@pytest.mark.asyncio
async def test_compensation_partial_current_flatten_in_flight_stays_compensating(
    _repo: SQLAlchemyRepository,
) -> None:
    """A partially-filled, still-live current flatten keeps the leg compensating.

    Given: a compensating long leg (filled +10) whose CURRENT-seq sell-flatten
        (quantity 10) has only partially filled 4 and is NOT terminal (no
        cancel/expire/reject event),
    When: the compensation projection settles the leg,
    Then: compensated is +4 (open residual +6) but the leg stays COMPENSATING —
        re-flattening now would double-flatten the in-flight order.
    """
    leg_id = _pid(332)
    await _insert_created_command(_repo, public_id=_pid(732), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(732),
            client_order_id="orig-inflight",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            compensation_seq=1,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(832),
        supersedes_command_id=_pid(732),
        client_order_id="flat-inflight",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(leg_id, 1),
    )
    await _insert_fill_event(_repo, client_order_id="flat-inflight", cum_fill_size=4.0, side="sell")
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 4.0
    assert active[0].status == PairedExecutionLegStatusEnum.COMPENSATING.value


@pytest.mark.asyncio
async def test_compensation_stale_terminal_does_not_reopen_while_current_seq_in_flight(
    _repo: SQLAlchemyRepository,
) -> None:
    """A terminal for an OLD round never reopens while the current round is in flight.

    Given: a compensating long leg at compensation_seq=2 (filled +20) whose seq-1
        flatten fully filled 10 (terminal) but whose CURRENT seq-2 flatten (quantity
        10) has only partially filled 4 and is still live,
    When: the compensation projection settles the leg,
    Then: compensated is +14 (10+4), residual +6, but because terminality is judged
        on the CURRENT seq-2 flatten (still in flight) the leg stays COMPENSATING —
        the stale seq-1 terminal cannot trigger a double-flatten.
    """
    leg_id = _pid(333)
    await _insert_created_command(_repo, public_id=_pid(733), correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=_pid(733),
            client_order_id="orig-stale",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=20.0,
            compensation_seq=2,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(834),
        supersedes_command_id=_pid(733),
        client_order_id="flat-seq1",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(leg_id, 1),
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(835),
        supersedes_command_id=_pid(733),
        client_order_id="flat-seq2",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(leg_id, 2),
    )
    await _insert_fill_event(_repo, client_order_id="flat-seq1", cum_fill_size=10.0, side="sell")
    await _insert_fill_event(_repo, client_order_id="flat-seq2", cum_fill_size=4.0, side="sell")
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].compensated_signed_qty == 14.0
    assert active[0].status == PairedExecutionLegStatusEnum.COMPENSATING.value


async def _seed_completion_group(
    repo: SQLAlchemyRepository,
    *,
    group_id: str,
    status: str,
    leg_statuses: list[tuple[str, float, float]],
    timestamp: datetime = _T0,
) -> None:
    """Seed a 2-leg group for completion-DAL tests.

    ``leg_statuses`` is one ``(status, filled_signed_qty,
    compensated_signed_qty)`` tuple per leg; legs are indexed 0..n-1 on
    BTC-USD / ETH-USD so a 2-leg set matches the default ``group_key``
    (the armed completion predicate validates the full leg set).
    """
    await repo.insert_paired_execution_group(
        _group_insert_row(public_id=group_id, status=status, timestamp=timestamp)
    )
    instruments = ["BTC-USD", "ETH-USD"]
    for index, (leg_status, filled, compensated) in enumerate(leg_statuses):
        await repo.insert_paired_execution_leg(
            _leg_insert_row(
                public_id=f"00000000-0000-0000-0001-{index:012d}",
                group_public_id=group_id,
                leg_index=index,
                instrument=instruments[index],
                shard_key=f"kraken:{instruments[index]}:live",
                command_public_id=f"00000000-0000-0000-0002-{index:012d}",
                client_order_id=f"cid-comp-{index}",
                status=leg_status,
                filled_signed_qty=filled,
                compensated_signed_qty=compensated,
            )
        )


@pytest.mark.asyncio
async def test_complete_group_armed_all_filled_completes(_repo: SQLAlchemyRepository) -> None:
    """An armed group whose complete leg set fully filled completes (happy path).

    Given: an armed 2-leg group whose legs are both FILLED,
    When: complete_paired_execution_group_if_settled runs with expected 'armed',
    Then: the group's active successor is COMPLETED — the succeeded pair leaves
        the in-flight set without any halt logic.
    """
    gid = _pid(400)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.FILLED.value, 1.0, 0.0),
            (PairedExecutionLegStatusEnum.FILLED.value, -1.0, 0.0),
        ],
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.ARMED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is True
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
async def test_complete_group_armed_rejects_partial_fill_and_incomplete_set(
    _repo: SQLAlchemyRepository,
) -> None:
    """An armed group with a partial leg or a partial leg SET never completes.

    Given: an armed group whose second leg is only partially filled, and another
        armed group with a single leg (incomplete set for expected_leg_count=2),
    When: the completion DAL runs for each,
    Then: both return False and stay armed — completion can never bless a
        wrong or unfinished leg set (the validated-set check also rejects a
        vacuous set).
    """
    gid = _pid(401)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.FILLED.value, 1.0, 0.0),
            (PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value, -0.4, 0.0),
        ],
    )
    partial = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.ARMED.value, _T1, _NEXT_SESSION_ID, 2
    )
    gid_short = _pid(402)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid_short, status=PairedExecutionGroupStatusEnum.ARMED.value)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(403),
            group_public_id=gid_short,
            leg_index=0,
            command_public_id=_pid(404),
            client_order_id="cid-short-set",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=1.0,
        )
    )
    incomplete = await _repo.complete_paired_execution_group_if_settled(
        gid_short, PairedExecutionGroupStatusEnum.ARMED.value, _T1, _NEXT_SESSION_ID, 3
    )
    assert partial is False
    assert incomplete is False
    assert (await _active_group_versions(_repo, gid, _T2))[
        0
    ].status == PairedExecutionGroupStatusEnum.ARMED.value
    assert (await _active_group_versions(_repo, gid_short, _T2))[
        0
    ].status == PairedExecutionGroupStatusEnum.ARMED.value


@pytest.mark.asyncio
async def test_complete_group_compensating_settled_mix_completes(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensating group whose legs all settled at zero open completes.

    Given: a compensating group with one FLATTENED leg (filled=+10,
        compensated=+10) and one FILLED leg whose residual was zeroed by a late
        flatten fill report (filled=-5, compensated=-5 — reachable because only
        COMPENSATING legs transition in the compensation recompute),
    When: the completion DAL runs with expected 'compensating',
    Then: the group completes — both legs are terminal with zero open exposure.
    """
    gid = _pid(405)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.FLATTENED.value, 10.0, 10.0),
            (PairedExecutionLegStatusEnum.FILLED.value, -5.0, -5.0),
        ],
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.COMPENSATING.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is True
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("blocking_status", "filled", "compensated"),
    [
        (PairedExecutionLegStatusEnum.COMPENSATING.value, 10.0, 4.0),
        (PairedExecutionLegStatusEnum.PENDING.value, 0.0, 0.0),
        (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 10.0, 10.0),
        (PairedExecutionLegStatusEnum.FILLED.value, 10.0, 4.0),
    ],
)
async def test_complete_group_compensating_blocked_by_unsettled_leg(
    _repo: SQLAlchemyRepository, blocking_status: str, filled: float, compensated: float
) -> None:
    """Any unsettled leg blocks completion of a compensating group.

    Given: a compensating group with one fully settled flattened leg and one
        blocking leg — a flatten in flight, a pending leg, a manual_intervention
        leg (even at zero open — the operator owns it), or residual open
        exposure on a filled leg,
    When: the completion DAL runs,
    Then: it returns False and the group stays compensating.
    """
    gid = _pid(406)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.FLATTENED.value, 10.0, 10.0),
            (blocking_status, filled, compensated),
        ],
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.COMPENSATING.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is False
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPENSATING.value


@pytest.mark.asyncio
async def test_complete_group_broken_zero_exposure_completes(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group whose legs were all cancelled at zero fill completes.

    Given: a broken group (e.g. an assembly-timeout break) whose two legs are
        both CANCELLED with zero fills,
    When: the completion DAL runs with expected 'broken',
    Then: the group completes, so a fully resolved zero-exposure break stops
        bloating every scanner listing and its pair scope quiets.
    """
    gid = _pid(407)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.BROKEN.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.BROKEN.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is True
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
async def test_complete_group_guards_vacuous_held_and_status_mismatch(
    _repo: SQLAlchemyRepository,
) -> None:
    """No-leg groups, held created commands and status mismatches block completion.

    Given: a broken group with NO legs (corruption — never vacuously completed),
        a settled broken group with a HELD created command carrying its
        correlation_id (completing would strand the command in the outbox
        backlog forever), and a settled group whose status changed since it was
        observed,
    When: the completion DAL runs for each,
    Then: every call returns False, and an expected_status outside
        armed/broken/compensating raises ValueError.
    """
    gid_empty = _pid(408)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid_empty, status=PairedExecutionGroupStatusEnum.BROKEN.value)
    )
    vacuous = await _repo.complete_paired_execution_group_if_settled(
        gid_empty, PairedExecutionGroupStatusEnum.BROKEN.value, _T1, _NEXT_SESSION_ID, 2
    )
    gid_held = _pid(409)
    await _seed_completion_group(
        _repo,
        group_id=gid_held,
        status=PairedExecutionGroupStatusEnum.BROKEN.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    await _insert_created_command(_repo, public_id=_pid(410), correlation_id=gid_held)
    held = await _repo.complete_paired_execution_group_if_settled(
        gid_held, PairedExecutionGroupStatusEnum.BROKEN.value, _T1, _NEXT_SESSION_ID, 3
    )
    mismatch = await _repo.complete_paired_execution_group_if_settled(
        gid_held, PairedExecutionGroupStatusEnum.COMPENSATING.value, _T1, _NEXT_SESSION_ID, 4
    )
    assert vacuous is False
    assert held is False
    assert mismatch is False
    with pytest.raises(ValueError, match="not allowed"):
        await _repo.complete_paired_execution_group_if_settled(
            gid_held,
            PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
            _T1,
            _NEXT_SESSION_ID,
            5,
        )


@pytest.mark.asyncio
async def test_complete_group_clamps_bus_time_for_future_stamped_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A future-stamped group keeps a non-inverted SCD2 interval on completion.

    Given: a settled compensating group whose timestamp is ahead of the scan
        clock (sibling clock skew),
    When: the completion DAL runs with an earlier bus_time,
    Then: the close / successor time is clamped to the group's own timestamp so
        the predecessor known_to never precedes its timestamp.
    """
    future = _T0 + timedelta(seconds=30)
    gid = _pid(411)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.FLATTENED.value, 1.0, 1.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
        timestamp=future,
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.COMPENSATING.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is True
    async with _repo.session() as session:
        versions = list(
            (
                await session.execute(
                    select(PairedExecutionGroup)
                    .where(PairedExecutionGroup.public_id == gid)
                    .order_by(PairedExecutionGroup.id)
                )
            )
            .scalars()
            .all()
        )
    predecessor, successor = versions
    assert predecessor.known_to == future
    assert predecessor.known_to >= predecessor.timestamp
    assert successor.timestamp == future
    assert successor.known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_clear_halt_if_scope_quiet_clears_only_quiet_scope(
    _repo: SQLAlchemyRepository,
) -> None:
    """The scope-quiet clear closes a quiet scope's halt and spares an exposed one.

    Given: an active halt on a scope whose only group is COMPLETED, and another
        halt on a scope that still carries a BROKEN group,
    When: clear_paired_execution_halt_if_scope_quiet runs for each scope,
    Then: the quiet scope's halt is closed (True) while the exposed scope's halt
        survives (False) — a sibling group still failing keeps its protection.
    """
    quiet_gid = _pid(420)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=quiet_gid, status=PairedExecutionGroupStatusEnum.COMPLETED.value
        )
    )
    await _repo.ensure_paired_execution_halt(_halt_insert_row(group_public_id=quiet_gid))
    exposed_gid = _pid(421)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=exposed_gid,
            status=PairedExecutionGroupStatusEnum.BROKEN.value,
            group_key=_OTHER_GROUP_KEY,
        )
    )
    await _repo.ensure_paired_execution_halt(
        _halt_insert_row(group_public_id=exposed_gid, group_key=_OTHER_GROUP_KEY)
    )
    quiet = await _repo.clear_paired_execution_halt_if_scope_quiet(
        _WALLET_ID, _STRATEGY_ID, _GROUP_KEY, _T1
    )
    exposed = await _repo.clear_paired_execution_halt_if_scope_quiet(
        _WALLET_ID, _STRATEGY_ID, _OTHER_GROUP_KEY, _T1
    )
    assert quiet is True
    assert exposed is False
    assert (
        await _repo.get_active_paired_execution_halt(_WALLET_ID, _STRATEGY_ID, _GROUP_KEY) is None
    )
    assert (
        await _repo.get_active_paired_execution_halt(_WALLET_ID, _STRATEGY_ID, _OTHER_GROUP_KEY)
        is not None
    )


@pytest.mark.asyncio
async def test_clear_halt_if_scope_quiet_without_halt_is_false_and_clamps(
    _repo: SQLAlchemyRepository,
) -> None:
    """A quiet scope without a halt is False; a future-stamped halt clamps its close.

    Given: a quiet scope with no halt row, then a quiet scope whose halt is
        stamped ahead of the clock,
    When: the scope-quiet clear runs,
    Then: the missing halt returns False, and the future-stamped halt closes at
        its own timestamp (clamped, never inverting the SCD2 interval).
    """
    missing = await _repo.clear_paired_execution_halt_if_scope_quiet(
        _WALLET_ID, _STRATEGY_ID, _GROUP_KEY, _T1
    )
    assert missing is False
    future = _T0 + timedelta(seconds=30)
    await _repo.ensure_paired_execution_halt(
        _halt_insert_row(public_id=_pid(422), timestamp=future)
    )
    cleared = await _repo.clear_paired_execution_halt_if_scope_quiet(
        _WALLET_ID, _STRATEGY_ID, _GROUP_KEY, _T1
    )
    assert cleared is True
    async with _repo.session() as session:
        halt = (
            (
                await session.execute(
                    select(PairedExecutionHalt).where(PairedExecutionHalt.public_id == _pid(422))
                )
            )
            .scalars()
            .one()
        )
    assert halt.known_to == future


@pytest.mark.asyncio
async def test_late_fill_reopens_completed_group_to_compensating(
    _repo: SQLAlchemyRepository,
) -> None:
    """A late original fill with residual reopens a COMPLETED group in one tx.

    Given: a COMPLETED group whose flattened leg (filled=+10, compensated=+10)
        receives a late ORIGINAL fill growing the cumulative to +15,
    When: project_paired_execution_leg_fill runs,
    Then: the leg reopens to FILLED with the residual (+5) and the group's
        active successor is COMPENSATING with a stamped failure_reason — so the
        scanner (which never lists completed groups) sees and re-flattens it.
    """
    gid = _pid(430)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    leg_id = _pid(431)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(432),
            client_order_id="cid-reopen",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-reopen", 15.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    leg = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert leg.filled_signed_qty == 15.0
    assert leg.status == PairedExecutionLegStatusEnum.FILLED.value
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPENSATING.value
    assert group.failure_reason == "late fill after completion"


@pytest.mark.asyncio
async def test_late_fill_with_zero_residual_keeps_group_completed(
    _repo: SQLAlchemyRepository,
) -> None:
    """A late fill that lands at zero open never reopens a completed group.

    Given: a COMPLETED group whose flattened leg was over-compensated
        (filled=+3, compensated=+5) and a late fill grows filled to exactly +5,
    When: the fill projects,
    Then: the leg accounting updates but open is zero, so the group's active
        row stays COMPLETED with a single version (no successor written).
    """
    gid = _pid(433)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    leg_id = _pid(434)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(435),
            client_order_id="cid-zero-reopen",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=3.0,
            compensated_signed_qty=5.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-zero-reopen", 5.0, PairedExecutionLegStatusEnum.FILLED.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    leg = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert leg.filled_signed_qty == 5.0
    assert leg.status == PairedExecutionLegStatusEnum.FLATTENED.value
    async with _repo.session() as session:
        versions = list(
            (
                await session.execute(
                    select(PairedExecutionGroup).where(PairedExecutionGroup.public_id == gid)
                )
            )
            .scalars()
            .all()
        )
    assert len(versions) == 1
    assert versions[0].status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
async def test_late_fill_on_filled_leg_of_completed_group_reopens(
    _repo: SQLAlchemyRepository,
) -> None:
    """A growing fill on a FILLED (non-terminal-status) leg still reopens the group.

    Given: a COMPLETED group whose FILLED leg sits at zero open (filled=+10,
        compensated=+10) and the original order reports MORE cumulative (+12),
    When: the fill projects,
    Then: the group reopens to COMPENSATING — the reopen triggers on residual
        exposure, not on the leg's status family.
    """
    gid = _pid(436)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    leg_id = _pid(437)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(438),
            client_order_id="cid-filled-reopen",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    applied = await _repo.project_paired_execution_leg_fill(
        "cid-filled-reopen",
        12.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
    )
    assert applied == PairedFillProjection.ORIGINAL_APPLIED
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPENSATING.value


@pytest.mark.asyncio
async def test_grouped_fill_path_handles_no_longer_completed_and_absent_groups(
    _repo: SQLAlchemyRepository,
) -> None:
    """The group-first path writes the leg even when the group moved on or is gone.

    Given: a leg whose group is COMPENSATING (no longer completed — the fast
        path's detection raced a reopen) and another leg whose group row does
        not exist at all,
    When: the group-first projection path runs directly for each,
    Then: both legs' fills apply without a group successor — the scanner
        already sees a compensating group, and a missing group is corruption
        that must not block fill accounting.
    """
    gid = _pid(440)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid, status=PairedExecutionGroupStatusEnum.COMPENSATING.value)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(441),
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(442),
            client_order_id="cid-grp-moved",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    moved = await _repo._project_original_fill_grouped(
        "cid-grp-moved",
        15.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        None,
        None,
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(443),
            group_public_id=_pid(449),
            leg_index=1,
            side="buy",
            command_public_id=_pid(444),
            client_order_id="cid-grp-gone",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    gone = await _repo._project_original_fill_grouped(
        "cid-grp-gone",
        15.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        3,
        None,
        None,
    )
    assert moved == PairedFillProjection.ORIGINAL_APPLIED
    assert gone == PairedFillProjection.ORIGINAL_APPLIED
    group_versions = await _active_group_versions(_repo, gid, _T2)
    assert group_versions[0].status == PairedExecutionGroupStatusEnum.COMPENSATING.value


@pytest.mark.asyncio
async def test_grouped_fill_path_no_match_and_noop_guards(
    _repo: SQLAlchemyRepository,
) -> None:
    """The group-first path repeats the NO_MATCH and monotonic guards under lock.

    Given: no leg for the order id, then a completed group's leg replayed with a
        non-growing cumulative,
    When: the group-first projection path runs directly,
    Then: NO_MATCH and ORIGINAL_NOOP are returned exactly like the fast path.
    """
    absent = await _repo._project_original_fill_grouped(
        "cid-none",
        5.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        None,
        None,
    )
    gid = _pid(445)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=gid, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(446),
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(447),
            client_order_id="cid-grp-noop",
            status=PairedExecutionLegStatusEnum.FLATTENED.value,
            filled_signed_qty=10.0,
            compensated_signed_qty=10.0,
        )
    )
    stale = await _repo._project_original_fill_grouped(
        "cid-grp-noop",
        10.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        3,
        None,
        None,
    )
    assert absent == PairedFillProjection.NO_MATCH
    assert stale == PairedFillProjection.ORIGINAL_NOOP


@pytest.mark.asyncio
async def test_list_recent_completed_groups_windows_by_completion_time(
    _repo: SQLAlchemyRepository,
) -> None:
    """The completed-group listing returns only groups completed inside the window.

    Given: one group completed at T0 and another whose completion successor is
        stamped 10 days earlier,
    When: list_recent_completed_paired_execution_groups runs with a cutoff
        between the two,
    Then: only the recent completion is returned — the bounded recovery window.
    """
    recent = _pid(450)
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=recent, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    old = _pid(451)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=old,
            status=PairedExecutionGroupStatusEnum.COMPLETED.value,
            timestamp=_T0 - timedelta(days=10),
            created_at=_T0 - timedelta(days=10),
        )
    )
    rows = await _repo.list_recent_completed_paired_execution_groups(_T0 - timedelta(days=7))
    assert [row["public_id"] for row in rows] == [recent]


@pytest.mark.asyncio
async def test_complete_group_ignores_created_compensation_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A momentarily-created COMPENSATION command never blocks completion.

    Given: a settled broken group whose correlation_id is carried by a created
        command that SUPERSEDES an original (a compensation cancel / flatten the
        outbox dispatches regardless of group status),
    When: the completion DAL runs,
    Then: the group completes — only a held created ORIGINAL (which the outbox
        gate would strand forever) blocks completion.
    """
    gid = _pid(460)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.BROKEN.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    await _insert_created_command(
        _repo,
        public_id=_pid(461),
        correlation_id=gid,
        supersedes_command_id=_pid(462),
    )
    completed = await _repo.complete_paired_execution_group_if_settled(
        gid, PairedExecutionGroupStatusEnum.BROKEN.value, _T1, _NEXT_SESSION_ID, 2
    )
    assert completed is True
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
async def test_grouped_fill_path_no_match_when_leg_vanishes_under_lock(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A leg that vanishes between the unlocked peek and the lock is NO_MATCH.

    Given: the group-first projection path whose unlocked peek resolves a leg
        but whose subsequent locked re-read finds it gone (a defensive
        re-validation against concurrent mutation),
    When: the path runs with the lock helper stubbed to that sequence,
    Then: it returns NO_MATCH without writing anything.
    """
    fake_peek = SimpleNamespace(group_public_id=_pid(999))
    monkeypatch.setattr(
        _repo,
        "_lock_leg_by_client_order_id",
        AsyncMock(side_effect=[fake_peek, None]),
    )
    result = await _repo._project_original_fill_grouped(
        "cid-vanish",
        5.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        None,
        None,
    )
    assert result == PairedFillProjection.NO_MATCH


@pytest.mark.asyncio
async def test_clear_halt_if_scope_quiet_fails_safe_on_lock_conflict(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lock conflict on the scope's group rows aborts the clear fail-safe.

    Given: the scope-group FOR UPDATE NOWAIT read raising a database lock
        error (a concurrent reopen / completion holds a scope group row),
    When: clear_paired_execution_halt_if_scope_quiet runs,
    Then: it returns False without touching the halt — the quiet decision is
        never made on a snapshot a concurrent SCD2 transition is invalidating,
        and the next sweep cycle simply retries.
    """

    @asynccontextmanager
    async def _conflicted_session() -> AsyncIterator[Any]:
        yield SimpleNamespace(
            execute=AsyncMock(side_effect=DBAPIError("stmt", None, Exception("lock not available")))
        )

    monkeypatch.setattr(_repo, "session", _conflicted_session)
    cleared = await _repo.clear_paired_execution_halt_if_scope_quiet(
        _WALLET_ID, _STRATEGY_ID, _GROUP_KEY, _T1
    )
    assert cleared is False


@pytest.mark.asyncio
async def test_terminalize_manual_group_records_attestation(
    _repo: SQLAlchemyRepository,
) -> None:
    """Terminalizing a manual group completes it with the attestation stamp.

    Given: a manual_intervention group with one manual leg carrying real open
        exposure and one cancelled zero-exposure sibling,
    When: terminalize_paired_execution_group runs with an attesting user id,
    Then: the group's active successor is COMPLETED with
        'terminalized_by=<uid>' stamped into failure_reason, while BOTH legs
        keep their true statuses and signed accounting (no book falsification).
    """
    gid = _pid(470)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 10.0, 4.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.TERMINALIZED
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value
    assert group.failure_reason is not None
    assert group.failure_reason.endswith("; terminalized_by=user-7")
    legs = await _repo.get_current_paired_execution_legs(gid)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value
    assert legs[0]["filled_signed_qty"] == 10.0
    assert legs[0]["compensated_signed_qty"] == 4.0


@pytest.mark.asyncio
async def test_terminalize_reopened_compensating_group_with_manual_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """The re-attestation path: a compensating group with a manual leg terminalizes.

    Given: a compensating group (a late fill reopened a previously terminalized
        group) whose legs are one manual_intervention leg with residual and one
        flattened zero-open sibling,
    When: terminalize runs,
    Then: it returns TERMINALIZED — the operator can attest again without the
        FSM wedging on the manual leg automation can never touch.
    """
    gid = _pid(471)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 15.0, 10.0),
            (PairedExecutionLegStatusEnum.FLATTENED.value, -5.0, -5.0),
        ],
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.TERMINALIZED
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("group_status", "leg_statuses"),
    [
        (
            PairedExecutionGroupStatusEnum.ARMED.value,
            [
                (PairedExecutionLegStatusEnum.FILLED.value, 1.0, 0.0),
                (PairedExecutionLegStatusEnum.FILLED.value, -1.0, 0.0),
            ],
        ),
        (
            PairedExecutionGroupStatusEnum.BROKEN.value,
            [
                (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
                (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
            ],
        ),
        (
            PairedExecutionGroupStatusEnum.COMPENSATING.value,
            [
                (PairedExecutionLegStatusEnum.COMPENSATING.value, 10.0, 4.0),
                (PairedExecutionLegStatusEnum.FLATTENED.value, -5.0, -5.0),
            ],
        ),
    ],
)
async def test_terminalize_refuses_non_attestable_group_states(
    _repo: SQLAlchemyRepository,
    group_status: str,
    leg_statuses: list[tuple[str, float, float]],
) -> None:
    """Armed, broken and manual-less compensating groups are not attestable.

    Given: a group that is healthy (armed), automation-owned (broken), or
        compensating WITHOUT any manual leg,
    When: terminalize runs,
    Then: NOT_TERMINALIZABLE — the operator surface can never bless a group
        the automation still owns end-to-end.
    """
    gid = _pid(472)
    await _seed_completion_group(
        _repo, group_id=gid, status=group_status, leg_statuses=leg_statuses
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.NOT_TERMINALIZABLE
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.status == group_status


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sibling_status", "sibling_filled", "sibling_compensated"),
    [
        (PairedExecutionLegStatusEnum.COMPENSATING.value, -5.0, -2.0),
        (PairedExecutionLegStatusEnum.FILLED.value, -5.0, 0.0),
        (PairedExecutionLegStatusEnum.PENDING.value, 0.0, 0.0),
    ],
)
async def test_terminalize_refuses_inflight_sibling_leg(
    _repo: SQLAlchemyRepository,
    sibling_status: str,
    sibling_filled: float,
    sibling_compensated: float,
) -> None:
    """A sibling leg with automation in flight blocks the attestation.

    Given: a manual_intervention group whose second leg is still in
        automation's hands — a flatten in flight, a filled leg with residual
        the sweep will flatten, or a pending leg,
    When: terminalize runs,
    Then: NOT_TERMINALIZABLE — the operator must wait for the sibling to
        settle rather than attest over a live order.
    """
    gid = _pid(473)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 10.0, 4.0),
            (sibling_status, sibling_filled, sibling_compensated),
        ],
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.NOT_TERMINALIZABLE


@pytest.mark.asyncio
async def test_terminalize_refuses_group_without_legs(
    _repo: SQLAlchemyRepository,
) -> None:
    """A manual group with NO current legs is never attestable.

    Given: a manual_intervention group carrying zero legs (corruption),
    When: terminalize runs,
    Then: NOT_TERMINALIZABLE — a vacuous attestation would clear the scope's
        halt while erasing the operator-visible incident.
    """
    gid = _pid(478)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=gid,
            status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
        )
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.NOT_TERMINALIZABLE


@pytest.mark.asyncio
async def test_terminalize_refuses_held_original_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A held created ORIGINAL command blocks the attestation, mirroring auto-complete.

    Given: an otherwise attestable manual group whose correlation_id is carried
        by a current-active created command with no supersedes (a gate-held
        original the outbox would strand forever once the group completes),
    When: terminalize runs,
    Then: NOT_TERMINALIZABLE — the operator path must never create the stuck
        outbox backlog the automatic completion path guards against.
    """
    gid = _pid(479)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 10.0, 4.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    await _insert_created_command(_repo, public_id=_pid(480), correlation_id=gid)
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.NOT_TERMINALIZABLE


@pytest.mark.asyncio
async def test_terminalize_clamps_long_attestation_subject(
    _repo: SQLAlchemyRepository,
) -> None:
    """A pathologically long attesting subject is clamped to 64 chars in the stamp.

    Given: an attestable manual group and a 200-char attesting subject,
    When: terminalize runs,
    Then: the stamp suffix carries only the subject's first 64 chars, so the
        suffix can never consume the whole 512-char reason column.
    """
    gid = _pid(481)
    await _seed_completion_group(
        _repo,
        group_id=gid,
        status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
        leg_statuses=[
            (PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value, 1.0, 0.0),
            (PairedExecutionLegStatusEnum.CANCELLED.value, 0.0, 0.0),
        ],
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "u" * 200, _T1, _NEXT_SESSION_ID, 2
    )
    assert outcome == PairedGroupTerminalizeOutcome.TERMINALIZED
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.failure_reason is not None
    assert group.failure_reason.endswith("terminalized_by=" + "u" * 64)
    assert len(group.failure_reason) <= 512


@pytest.mark.asyncio
async def test_terminalize_not_found_and_reason_truncation(
    _repo: SQLAlchemyRepository,
) -> None:
    """An absent group is NOT_FOUND; a long prior reason truncates to 512 chars.

    Given: no group for one id, and a manual group whose failure_reason is
        already at the 512-char column limit,
    When: terminalize runs for each,
    Then: the absent id returns NOT_FOUND, and the stamped successor's
        failure_reason still fits 512 chars while ending with the attestation
        suffix.
    """
    absent = await _repo.terminalize_paired_execution_group(
        _pid(998), "user-7", _T1, _NEXT_SESSION_ID, 2
    )
    assert absent == PairedGroupTerminalizeOutcome.NOT_FOUND
    gid = _pid(474)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=gid,
            status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
            failure_reason="x" * 512,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=_pid(475),
            group_public_id=gid,
            side="buy",
            command_public_id=_pid(476),
            client_order_id="cid-trunc",
            status=PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
            filled_signed_qty=1.0,
        )
    )
    outcome = await _repo.terminalize_paired_execution_group(
        gid, "user-7", _T1, _NEXT_SESSION_ID, 3
    )
    assert outcome == PairedGroupTerminalizeOutcome.TERMINALIZED
    group = (await _active_group_versions(_repo, gid, _T2))[0]
    assert group.failure_reason is not None
    assert len(group.failure_reason) == 512
    assert group.failure_reason.endswith("; terminalized_by=user-7")


@pytest.mark.asyncio
async def test_get_current_paired_execution_group_reads_current_active(
    _repo: SQLAlchemyRepository,
) -> None:
    """The current-active group read sees a future-stamped row; absent is None.

    Given: a group stamped with a future timestamp (sibling clock skew) and a
        non-existent id,
    When: get_current_paired_execution_group runs for each,
    Then: the future-stamped group is returned (a temporal as_of read would
        skip it and 404 the operator) and the absent id yields None.
    """
    gid = _pid(477)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=gid,
            status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value,
            timestamp=_T0 + timedelta(seconds=600),
        )
    )
    found = await _repo.get_current_paired_execution_group(gid)
    assert found is not None
    assert found["public_id"] == gid
    assert await _repo.get_current_paired_execution_group(_pid(997)) is None


class TestHasOrderSubmitEvidence:
    """Durable evidence probe for the duplicate-submit guard."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "event_type",
        [
            "order_accepted",
            "fill_observed",
            "order_terminal",
            "order_submit_unknown",
            "order_breaker_open",
            "order_interlock_blocked",
        ],
    )
    async def test_evidence_event_types_return_true(
        self, _repo: SQLAlchemyRepository, event_type: str
    ) -> None:
        """Each evidence event type proves the submit may have reached the venue.

        Given: A venue event of an evidence type for the client id,
        When: has_order_submit_evidence is queried,
        Then: True — a replayed command for this id must be dropped.
        """
        await _insert_fill_event(
            _repo, client_order_id="cid-ev-1", cum_fill_size=None, event_type=event_type
        )
        assert await _repo.has_order_submit_evidence("cid-ev-1") is True

    @pytest.mark.asyncio
    async def test_rejection_only_history_is_not_evidence(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """A definitive rejection never blocks a legitimate outbox retry.

        Given: Only an order_rejected venue event for the client id,
        When: has_order_submit_evidence is queried,
        Then: False — the original submit definitively never placed.
        """
        await _insert_fill_event(
            _repo, client_order_id="cid-ev-2", cum_fill_size=None, event_type="order_rejected"
        )
        assert await _repo.has_order_submit_evidence("cid-ev-2") is False

    @pytest.mark.asyncio
    async def test_no_rows_and_foreign_rows_are_not_evidence(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """Absence of rows for the id answers False.

        Given: No venue events for the queried id and an evidence row
            for a DIFFERENT client id,
        When: has_order_submit_evidence is queried,
        Then: False — foreign evidence never leaks across ids.
        """
        await _insert_fill_event(_repo, client_order_id="cid-ev-other", cum_fill_size=1.0)
        assert await _repo.has_order_submit_evidence("cid-ev-3") is False


class TestGetFillVenueEventsForOrder:
    """Ordered durable fill history for recovery watermark seeding."""

    @pytest.mark.asyncio
    async def test_returns_cum_fills_ordered_by_cum_then_id(
        self, _repo: SQLAlchemyRepository
    ) -> None:
        """Rows come back monotonic in cum regardless of write order.

        Given: fill_observed rows inserted OUT of cumulative order, plus
            a null-cum fill row and an order_accepted row,
        When: get_fill_venue_events_for_order is queried,
        Then: Only the cumulative fill rows return, ordered
            (cum_fill_size asc, id asc) — the walkable durable history.
        """
        cid = "cid-hist-1"
        await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=0.7)
        await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=0.3)
        await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=None)
        await _insert_fill_event(
            _repo, client_order_id=cid, cum_fill_size=None, event_type="order_accepted"
        )
        await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=1.0)
        rows = await _repo.get_fill_venue_events_for_order(cid)
        assert [r["cum_fill_size"] for r in rows] == [0.3, 0.7, 1.0]
        assert all(r["event_type"] == "fill_observed" for r in rows)

    @pytest.mark.asyncio
    async def test_equal_cums_tiebreak_by_id(self, _repo: SQLAlchemyRepository) -> None:
        """Identical cumulatives keep insert order via the id tiebreak."""
        cid = "cid-hist-2"
        first = await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=0.5)
        second = await _insert_fill_event(_repo, client_order_id=cid, cum_fill_size=0.5)
        rows = await _repo.get_fill_venue_events_for_order(cid)
        assert [r["id"] for r in rows] == [first, second]

    @pytest.mark.asyncio
    async def test_empty_and_foreign_isolation(self, _repo: SQLAlchemyRepository) -> None:
        """No rows for the id returns an empty list; foreign ids never leak."""
        await _insert_fill_event(_repo, client_order_id="cid-hist-other", cum_fill_size=2.0)
        assert await _repo.get_fill_venue_events_for_order("cid-hist-3") == []


@pytest.mark.asyncio
async def test_paired_leg_fill_and_compensation_reject_unusable_cumulatives(
    _repo: SQLAlchemyRepository,
) -> None:
    """Reject nonfinite, negative or overflowing paired-leg cumulative fills without mutation.

    Given: armed paired legs and flatten commands with persisted +inf, negative,
        and float-overflowing cumulative fill sizes,
    When: project_paired_execution_leg_fill, get_max_cumulative_fill_venue_event,
        and reproject_paired_execution_leg_compensation run,
    Then: UnusableFillAmountError is raised or the unusable row is surfaced,
        and the leg's filled and compensated quantities stay unchanged.
    """
    leg_id = _pid(390)
    orig_cmd_id = _pid(790)
    await _insert_created_command(_repo, public_id=orig_cmd_id, correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=orig_cmd_id,
            client_order_id="cid-orig-unusable",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=0.0,
        )
    )
    for bad_qty in (math.inf, math.nan, True):
        with pytest.raises(UnusableFillAmountError):
            await _repo.project_paired_execution_leg_fill(
                "cid-orig-unusable",
                bad_qty,
                PairedExecutionLegStatusEnum.FILLED.value,
                _T1,
                _NEXT_SESSION_ID,
                1,
            )

    await _insert_fill_event(_repo, client_order_id="cid-mixed-bad", cum_fill_size=1.0)
    await _insert_fill_event(_repo, client_order_id="cid-mixed-bad", cum_fill_size=-0.5)
    flagged = await _repo.get_max_cumulative_fill_venue_event("cid-mixed-bad")
    assert flagged is not None and flagged["cum_fill_size"] == -0.5

    await _insert_flatten_command(
        _repo,
        public_id=_pid(890),
        supersedes_command_id=orig_cmd_id,
        client_order_id="flat-inf",
        side="sell",
        quantity=1.0,
    )
    await _insert_fill_event(_repo, client_order_id="flat-inf", cum_fill_size=math.inf, side="sell")
    with pytest.raises(UnusableFillAmountError):
        await _repo.reproject_paired_execution_leg_compensation(leg_id, _T1, _NEXT_SESSION_ID, 2)
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == 0.0
    assert active[0].compensated_signed_qty == 0.0

    leg_overflow = _pid(391)
    orig_cmd_overflow = _pid(791)
    await _insert_created_command(_repo, public_id=orig_cmd_overflow, correlation_id=_pid(101))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_overflow,
            side="buy",
            command_public_id=orig_cmd_overflow,
            client_order_id="cid-orig-ovf",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=1.0,
            group_public_id=_pid(101),
            leg_index=0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(891),
        supersedes_command_id=orig_cmd_overflow,
        client_order_id="flat-ovf-1",
        side="sell",
        quantity=1.0,
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(892),
        supersedes_command_id=orig_cmd_overflow,
        client_order_id="flat-ovf-2",
        side="sell",
        quantity=1.0,
    )
    await _insert_fill_event(_repo, client_order_id="flat-ovf-1", cum_fill_size=1e308, side="sell")
    await _insert_fill_event(_repo, client_order_id="flat-ovf-2", cum_fill_size=1e308, side="sell")
    with pytest.raises(UnusableFillAmountError):
        await _repo.reproject_paired_execution_leg_compensation(
            leg_overflow, _T1, _NEXT_SESSION_ID, 3
        )
    overflow_active = await _active_leg_versions(_repo, leg_overflow, _T2)
    assert overflow_active[0].compensated_signed_qty == 0.0


@pytest.mark.asyncio
async def test_max_cumulative_fill_queries_are_bounded_limit_one(
    _repo: SQLAlchemyRepository,
) -> None:
    """Read cumulative fill maxima and invalid witnesses via at most two LIMIT 1 queries.

    Given: orders with 20 valid cumulative fills, a negative witness masked by larger
        valid fills, and a +inf witness alongside valid fills,
    When: get_max_cumulative_fill_venue_event and reproject_paired_execution_leg_compensation run,
    Then: each lookup executes at most two LIMIT 1 queries on venue_events and surfaces
        the true max or invalid witness without loading full fill history.
    """
    for idx in range(1, 21):
        await _insert_fill_event(
            _repo,
            client_order_id="cid-bounded-ok",
            cum_fill_size=idx * 0.1,
        )
    for idx in range(1, 11):
        await _insert_fill_event(
            _repo,
            client_order_id="cid-bounded-neg",
            cum_fill_size=idx * 0.1,
        )
    await _insert_fill_event(_repo, client_order_id="cid-bounded-neg", cum_fill_size=-0.25)
    for idx in range(1, 11):
        await _insert_fill_event(
            _repo,
            client_order_id="cid-bounded-inf",
            cum_fill_size=idx * 0.1,
        )
    await _insert_fill_event(_repo, client_order_id="cid-bounded-inf", cum_fill_size=math.inf)

    sql_log: list[str] = []

    def _capture_sql(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        """Record SELECT queries against venue_events."""
        if "FROM venue_events" in statement:
            sql_log.append(statement)

    sqlalchemy_event.listen(_repo.engine.sync_engine, "before_cursor_execute", _capture_sql)
    try:
        sql_log.clear()
        best = await _repo.get_max_cumulative_fill_venue_event("cid-bounded-ok")
        assert best is not None and best["cum_fill_size"] == pytest.approx(2.0)
        assert len(sql_log) == 2
        assert all("LIMIT" in stmt for stmt in sql_log)

        sql_log.clear()
        neg = await _repo.get_max_cumulative_fill_venue_event("cid-bounded-neg")
        assert neg is not None and neg["cum_fill_size"] == -0.25
        assert len(sql_log) == 2
        assert all("LIMIT" in stmt for stmt in sql_log)

        sql_log.clear()
        pos_inf = await _repo.get_max_cumulative_fill_venue_event("cid-bounded-inf")
        assert pos_inf is not None and pos_inf["cum_fill_size"] == math.inf
        assert len(sql_log) == 1
        assert "LIMIT" in sql_log[0]
    finally:
        sqlalchemy_event.remove(_repo.engine.sync_engine, "before_cursor_execute", _capture_sql)


@pytest.mark.asyncio
async def test_compensation_skips_owner_reviewed_invalid_witness_and_recovers_valid_max(
    _repo: SQLAlchemyRepository,
) -> None:
    """Exclude audited owner-reset fill IDs while recovering the highest valid cumulative fill.

    Given: a compensating live leg whose flatten order has cum=2.0 plus an
        owner-reviewed cum=+inf observation, and a paper leg whose flatten
        order has only valid cum=1.0,
    When: reproject_paired_execution_leg_compensation runs for both legs,
    Then: the live leg skips the reviewed +inf witness and recovers 2.0, and
        the paper leg recovers 1.0 cleanly.
    """
    leg_live = _pid(490)
    orig_live = _pid(790)
    await _insert_created_command(_repo, public_id=orig_live, correlation_id=_pid(102))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_live,
            side="buy",
            command_public_id=orig_live,
            client_order_id="cid-orig-rev",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=2.0,
            group_public_id=_pid(102),
            leg_index=0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(895),
        supersedes_command_id=orig_live,
        client_order_id="flat-rev",
        side="sell",
        quantity=2.0,
    )
    await _repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "wallet_public_id": _WALLET_ID,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": "flat-rev",
            "exchange_order_id": "exch-flat-rev",
            "exec_id": "E-flat-ok",
            "trade_id": "T-flat-ok",
            "side": "sell",
            "status": "filled",
            "fill_size": 2.0,
            "fill_price": 100.0,
            "cum_fill_size": 2.0,
            "fee": 0.0,
            "fee_asset": "USD",
            "received_at": _T0,
            "session_id": _SESSION_ID,
            "sequence_id": 1,
            "timestamp": _T0,
        }
    )
    await _insert_fill_event(_repo, client_order_id="flat-rev", cum_fill_size=math.inf, side="sell")
    store = OrderResolutionStore(_repo)
    await store.park_for_review(
        {
            "wallet_public_id": _WALLET_ID,
            "exchange": "kraken",
            "client_order_id": "flat-rev",
            "instrument": "BTC-USD",
            "side": "sell",
            "quantity": 2.0,
            "opened_at": _T0,
        },
        "reviewed inf witness",
        _T0,
        (UNUSABLE_FILL_AMOUNTS, "engine"),
    )
    open_guards = await store.list_open()
    async with _repo.session() as session:
        await release_by_owner(session, open_guards, ("owner", "reconciled"), _T1)
        await session.commit()
    result = await _repo.reproject_paired_execution_leg_compensation(
        leg_live, _T1, _NEXT_SESSION_ID, 2
    )
    assert result == PairedFillProjection.COMPENSATION_APPLIED
    active = await _active_leg_versions(_repo, leg_live, _T2)
    assert active[0].compensated_signed_qty == pytest.approx(2.0)
    assert active[0].status == PairedExecutionLegStatusEnum.FLATTENED.value

    leg_paper = _pid(491)
    orig_paper = _pid(792)
    await _insert_created_command(_repo, public_id=orig_paper, correlation_id=_pid(103))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_paper,
            mode="paper",
            side="buy",
            command_public_id=orig_paper,
            client_order_id="cid-orig-paper",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=1.0,
            group_public_id=_pid(103),
            leg_index=0,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(896),
        supersedes_command_id=orig_paper,
        client_order_id="flat-paper",
        side="sell",
        quantity=1.0,
    )
    await _insert_fill_event(_repo, client_order_id="flat-paper", cum_fill_size=1.0, side="sell")
    paper_res = await _repo.reproject_paired_execution_leg_compensation(
        leg_paper, _T1, _NEXT_SESSION_ID, 3
    )
    assert paper_res == PairedFillProjection.COMPENSATION_APPLIED
    paper_active = await _active_leg_versions(_repo, leg_paper, _T2)
    assert paper_active[0].compensated_signed_qty == pytest.approx(1.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_event_id", [True, 0, -5, 2_147_483_648, 17_000_000_000_000])
async def test_project_leg_fill_rejects_non_int32_or_boolean_event_ids(
    _repo: SQLAlchemyRepository,
    bad_event_id: int,
) -> None:
    """Reject synthetic nanosecond, non-positive, or boolean leg event IDs without wrapping.

    Given: An active armed paired leg.
    When: project_paired_execution_leg_fill is called with an invalid last_venue_event_id.
    Then: ValueError is raised and the leg remains untouched.
    """
    leg_id = _pid(492)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            client_order_id="cid-bad-id",
            status=PairedExecutionLegStatusEnum.ARMED.value,
        )
    )
    with pytest.raises(ValueError, match="unusable paired-execution last_venue_event_id"):
        await _repo.project_paired_execution_leg_fill(
            "cid-bad-id",
            1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
            last_venue_event_id=bad_event_id,
        )
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].filled_signed_qty == 0.0
    assert active[0].last_venue_event_id is None


@pytest.mark.asyncio
async def test_scoped_paired_leg_and_witness_verification_isolate_colliding_client_ids(
    _repo: SQLAlchemyRepository,
) -> None:
    """Verify order identity scope and durable venue_events proof on leg fill and replay.

    Given: A completed group whose BTC-USD leg on _WALLET_ID lacks a durable watermark,
        plus foreign-wallet and foreign-instrument rows sharing client_order_id.
    When: Scoped fill, compensation, max-cumulative lookup, and unverified event IDs run.
    Then: Foreign scopes return NO_MATCH, unverified event IDs raise ValueError, and the
        matching durable event ID heals the watermark without reopening the group.
    """
    group_id = _pid(493)
    leg_id = _pid(494)
    other_wallet = _pid(495)
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_id,
            wallet_public_id=_WALLET_ID,
            status=PairedExecutionGroupStatusEnum.COMPLETED.value,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=group_id,
            wallet_public_id=_WALLET_ID,
            exchange="kraken",
            mode="live",
            instrument="BTC-USD",
            client_order_id="cid-shared",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=1.5,
            last_venue_event_id=None,
        )
    )
    foreign_scope = PairedLegOrderScope(
        client_order_id="cid-shared",
        wallet_public_id=other_wallet,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    assert (
        await _repo.project_paired_execution_leg_fill(
            foreign_scope,
            2.0,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
        )
        == PairedFillProjection.NO_MATCH
    )
    assert (
        await _repo.project_paired_execution_compensation_fill(
            foreign_scope,
            _T1,
            _NEXT_SESSION_ID,
            3,
        )
        == PairedFillProjection.NO_MATCH
    )

    own_scope = PairedLegOrderScope(
        client_order_id="cid-shared",
        wallet_public_id=_WALLET_ID,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    with pytest.raises(ValueError, match="unverified paired-execution venue_event"):
        await _repo.project_paired_execution_leg_fill(
            own_scope,
            1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            4,
            last_venue_event_id=777,
        )

    await _repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": other_wallet,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": "cid-shared",
            "side": "buy",
            "status": "filled",
            "fill_size": 9.0,
            "cum_fill_size": 9.0,
            "received_at": _T1,
            "session_id": _SESSION_ID,
            "sequence_id": 10,
            "timestamp": _T1,
        }
    )
    assert await _repo.get_max_cumulative_fill_venue_event(own_scope) is None

    own_event_id = await _repo.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": _WALLET_ID,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": "cid-shared",
            "side": "buy",
            "status": "filled",
            "fill_size": 1.5,
            "cum_fill_size": 1.5,
            "received_at": _T1,
            "session_id": _SESSION_ID,
            "sequence_id": 11,
            "timestamp": _T1,
        }
    )
    resolved = await _repo.get_max_cumulative_fill_venue_event(own_scope)
    assert resolved is not None and resolved["id"] == own_event_id

    healed = await _repo.project_paired_execution_leg_fill(
        own_scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        5,
        last_venue_event_id=own_event_id,
    )
    assert healed == PairedFillProjection.ORIGINAL_APPLIED
    active = await _active_leg_versions(_repo, leg_id, _T2)
    assert active[0].last_venue_event_id == own_event_id
    group_versions = await _group_versions(_repo, group_id)
    assert len(group_versions) == 1
    assert group_versions[0].status == PairedExecutionGroupStatusEnum.COMPLETED.value

    dup = await _repo.project_paired_execution_leg_fill(
        own_scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T2,
        _NEXT_SESSION_ID,
        6,
        last_venue_event_id=own_event_id,
    )
    assert dup == PairedFillProjection.ORIGINAL_NOOP


async def _insert_scoped_venue_event(
    repo: SQLAlchemyRepository,
    scope: PairedLegOrderScope,
    *,
    event_type: str = "fill_observed",
    cum_fill_size: float | None = None,
    side: str = "sell",
) -> int:
    """Insert a venue event carrying explicit wallet, exchange, mode, and instrument."""
    event_id: int = await repo.insert_venue_event(
        {
            "event_type": event_type,
            "shard_key": f"{scope.exchange}.{scope.instrument}.{scope.mode}",
            "wallet_public_id": scope.wallet_public_id,
            "exchange": scope.exchange,
            "instrument": scope.instrument,
            "mode": scope.mode,
            "client_order_id": scope.client_order_id,
            "exchange_order_id": f"exch-{scope.client_order_id}",
            "side": side,
            "status": "cancelled" if event_type == "order_terminal" else "filled",
            "fill_size": cum_fill_size,
            "cum_fill_size": cum_fill_size,
            "received_at": _T1,
            "session_id": _SESSION_ID,
            "sequence_id": 1,
            "timestamp": _T1,
        }
    )
    return event_id


async def _insert_scoped_flatten(
    repo: SQLAlchemyRepository,
    scope: PairedLegOrderScope,
    *,
    public_id: str,
    supersedes_command_id: str,
    idempotency_key: str,
) -> None:
    """Insert an active reduce-only sell flatten command carrying explicit order scope."""
    async with repo.session() as session:
        session.add(
            TradeCommand(
                public_id=public_id,
                command_type="submit",
                shard_key=f"{scope.exchange}.{scope.instrument}.{scope.mode}",
                exchange=scope.exchange,
                instrument=scope.instrument,
                mode=scope.mode,
                strategy_id="engine",
                client_order_id=scope.client_order_id,
                venue_client_id=scope.client_order_id,
                side="sell",
                order_type="market",
                quantity=10.0,
                price=None,
                reduce_only=True,
                status=TradeCommandStatusEnum.CREATED.value,
                created_at=_T0,
                correlation_id=_pid(100),
                supersedes_command_id=supersedes_command_id,
                idempotency_key=idempotency_key,
                wallet_public_id=scope.wallet_public_id,
                session_id=_SESSION_ID,
                sequence_id=1,
                timestamp=_T0,
            )
        )
        await session.commit()


@pytest.mark.asyncio
async def test_completed_pair_missing_watermark_replay_heals_id_without_reopening(
    _repo: SQLAlchemyRepository,
) -> None:
    """Repair a missing durable watermark on a completed pair without reopening it.

    Given: A successfully COMPLETED pair holding intentional open exposure whose
        buy leg has filled_signed_qty=+1.5, compensated_signed_qty=0.0,
        exchange_order_id='exch-orig', and last_venue_event_id=None.
    When: A fabricated watermark replay is attempted, then an equal-cumulative
        replay with a verified durable fill_observed event runs, then a duplicate
        replay runs, and finally a genuine greater late fill (+2.0) arrives.
    Then: The fabricated ID raises ValueError; the equal replay heals only
        last_venue_event_id while preserving qty, status, exchange_order_id, and
        COMPLETED group state; the duplicate replay is ORIGINAL_NOOP; and the
        greater late fill reopens the group to COMPENSATING.
    """
    group_id = _pid(510)
    leg_id = _pid(511)
    scope = PairedLegOrderScope(
        client_order_id="cid-completed-heal",
        wallet_public_id=_WALLET_ID,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_id,
            status=PairedExecutionGroupStatusEnum.COMPLETED.value,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=group_id,
            client_order_id=scope.client_order_id,
            exchange_order_id="exch-orig",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=1.5,
            compensated_signed_qty=0.0,
            last_venue_event_id=None,
        )
    )
    with pytest.raises(ValueError, match="unverified paired-execution venue_event"):
        await _repo.project_paired_execution_leg_fill(
            scope.client_order_id,
            1.5,
            PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
            exchange_order_id="exch-other",
            last_venue_event_id=999,
        )
    durable_id = await _insert_scoped_venue_event(_repo, scope, cum_fill_size=1.5, side="buy")
    healed = await _repo.project_paired_execution_leg_fill(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        3,
        exchange_order_id="exch-replay",
        last_venue_event_id=durable_id,
    )
    assert healed == PairedFillProjection.ORIGINAL_APPLIED
    leg_after_heal = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert leg_after_heal.last_venue_event_id == durable_id
    assert leg_after_heal.filled_signed_qty == 1.5
    assert leg_after_heal.status == PairedExecutionLegStatusEnum.FILLED.value
    assert leg_after_heal.exchange_order_id == "exch-orig"
    group_after_heal = await _group_versions(_repo, group_id)
    assert len(group_after_heal) == 1
    assert group_after_heal[0].status == PairedExecutionGroupStatusEnum.COMPLETED.value
    assert group_after_heal[0].failure_reason is None
    assert group_after_heal[0].halted_at is None

    leg_count_before_dup = len(await _leg_versions(_repo, leg_id))
    dup = await _repo.project_paired_execution_leg_fill(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T2,
        _NEXT_SESSION_ID,
        4,
        last_venue_event_id=durable_id,
    )
    assert dup == PairedFillProjection.ORIGINAL_NOOP
    assert len(await _leg_versions(_repo, leg_id)) == leg_count_before_dup

    late_event_id = await _insert_scoped_venue_event(_repo, scope, cum_fill_size=2.0, side="buy")
    late = await _repo.project_paired_execution_leg_fill(
        scope,
        2.0,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T3,
        _NEXT_SESSION_ID,
        5,
        exchange_order_id="exch-late",
        last_venue_event_id=late_event_id,
    )
    assert late == PairedFillProjection.ORIGINAL_APPLIED
    leg_after_late = (await _active_leg_versions(_repo, leg_id, _T3))[0]
    assert leg_after_late.filled_signed_qty == 2.0
    assert leg_after_late.last_venue_event_id == late_event_id
    assert leg_after_late.status == PairedExecutionLegStatusEnum.FILLED.value
    group_after_late = (await _active_group_versions(_repo, group_id, _T3))[0]
    assert group_after_late.status == PairedExecutionGroupStatusEnum.COMPENSATING.value
    assert group_after_late.failure_reason == "late fill after completion"


@pytest.mark.asyncio
async def test_grouped_fill_recheck_repairs_watermark_without_reopening_completed_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """Handle concurrent same-size watermark repair under the group-first lock safely.

    Given: A COMPLETED group with intentional open exposure whose leg already
        reached filled_signed_qty=+1.5 with status BROKEN, exchange_order_id
        'exch-orig', and missing last_venue_event_id before the group-first path
        acquires locks.
    When: _project_original_fill_grouped runs directly with an unverified ID, then
        with a verified durable fill_observed ID, and then replays the same ID.
    Then: The unverified ID raises ValueError; the verified ID heals only
        last_venue_event_id while preserving qty, BROKEN status, exchange_order_id,
        and COMPLETED group state; the duplicate replay is ORIGINAL_NOOP.
    """
    group_id = _pid(512)
    leg_id = _pid(513)
    scope = PairedLegOrderScope(
        client_order_id="cid-grouped-recheck",
        wallet_public_id=_WALLET_ID,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    await _repo.insert_paired_execution_group(
        _group_insert_row(
            public_id=group_id,
            status=PairedExecutionGroupStatusEnum.COMPLETED.value,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            group_public_id=group_id,
            client_order_id=scope.client_order_id,
            exchange_order_id="exch-orig",
            status=PairedExecutionLegStatusEnum.BROKEN.value,
            filled_signed_qty=1.5,
            compensated_signed_qty=0.0,
            last_venue_event_id=None,
        )
    )
    with pytest.raises(ValueError, match="unverified paired-execution venue_event"):
        await _repo._project_original_fill_grouped(
            scope,
            1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            2,
            "exch-new",
            888,
        )
    durable_id = await _insert_scoped_venue_event(_repo, scope, cum_fill_size=1.5, side="buy")
    healed = await _repo._project_original_fill_grouped(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        3,
        "exch-new",
        durable_id,
    )
    assert healed == PairedFillProjection.ORIGINAL_APPLIED
    leg_after = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert leg_after.last_venue_event_id == durable_id
    assert leg_after.filled_signed_qty == 1.5
    assert leg_after.status == PairedExecutionLegStatusEnum.BROKEN.value
    assert leg_after.exchange_order_id == "exch-orig"
    group_versions = await _group_versions(_repo, group_id)
    assert len(group_versions) == 1
    assert group_versions[0].status == PairedExecutionGroupStatusEnum.COMPLETED.value
    dup = await _repo._project_original_fill_grouped(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T2,
        _NEXT_SESSION_ID,
        4,
        "exch-new",
        durable_id,
    )
    assert dup == PairedFillProjection.ORIGINAL_NOOP


@pytest.mark.asyncio
async def test_prior_partial_durable_id_then_missing_witness_fill_and_same_size_replay(
    _repo: SQLAlchemyRepository,
) -> None:
    """Advance a stale partial durable watermark on same-size replay without reopening.

    Given: An ARMED 2-leg pair where leg 0 records a verified partial fill (+0.5)
        with durable partial_id, then receives a larger full fill (+1.5) whose
        durable witness is missing (carrying partial_id forward), and the pair
        subsequently completes with intentional open exposure.
    When: A same-size replay (+1.5) arrives with the newer verified final_id,
        followed by an older-ID replay, a duplicate final_id replay, and an
        opposite-sign equal-magnitude replay.
    Then: The newer verified final_id repairs last_venue_event_id from partial_id
        to final_id while preserving qty, FILLED status, exchange_order_id, and
        COMPLETED group state; older, duplicate, and opposite-sign replays are
        ORIGINAL_NOOP.
    """
    group_id = _pid(514)
    leg0_id = _pid(515)
    leg1_id = _pid(516)
    scope = PairedLegOrderScope(
        client_order_id="cid-partial-then-missing",
        wallet_public_id=_WALLET_ID,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=group_id, status=PairedExecutionGroupStatusEnum.ARMED.value)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg0_id,
            group_public_id=group_id,
            leg_index=0,
            instrument="BTC-USD",
            shard_key="kraken:BTC-USD:live",
            command_public_id=_pid(517),
            client_order_id=scope.client_order_id,
            status=PairedExecutionLegStatusEnum.ARMED.value,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg1_id,
            group_public_id=group_id,
            leg_index=1,
            instrument="ETH-USD",
            shard_key="kraken:ETH-USD:live",
            side="sell",
            command_public_id=_pid(518),
            client_order_id="cid-sibling-ok",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=-10.0,
        )
    )
    partial_id = await _insert_scoped_venue_event(_repo, scope, cum_fill_size=0.5, side="buy")
    first = await _repo.project_paired_execution_leg_fill(
        scope,
        0.5,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        2,
        exchange_order_id="exch-full",
        last_venue_event_id=partial_id,
    )
    assert first == PairedFillProjection.ORIGINAL_APPLIED
    second = await _repo.project_paired_execution_leg_fill(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.FILLED.value,
        _T1,
        _NEXT_SESSION_ID,
        3,
        exchange_order_id="exch-full",
        last_venue_event_id=None,
    )
    assert second == PairedFillProjection.ORIGINAL_APPLIED
    leg_before_complete = (await _active_leg_versions(_repo, leg0_id, _T2))[0]
    assert leg_before_complete.filled_signed_qty == 1.5
    assert leg_before_complete.last_venue_event_id == partial_id

    assert (
        await _repo.complete_paired_execution_group_if_settled(
            group_id, PairedExecutionGroupStatusEnum.ARMED.value, _T2, _NEXT_SESSION_ID, 4
        )
        is True
    )
    final_id = await _insert_scoped_venue_event(_repo, scope, cum_fill_size=1.5, side="buy")
    repaired = await _repo.project_paired_execution_leg_fill(
        scope,
        1.5,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        _T2,
        _NEXT_SESSION_ID,
        5,
        exchange_order_id="exch-replay",
        last_venue_event_id=final_id,
    )
    assert repaired == PairedFillProjection.ORIGINAL_APPLIED
    healed_leg = (await _active_leg_versions(_repo, leg0_id, _T3))[0]
    assert healed_leg.last_venue_event_id == final_id
    assert healed_leg.filled_signed_qty == 1.5
    assert healed_leg.status == PairedExecutionLegStatusEnum.FILLED.value
    assert healed_leg.exchange_order_id == "exch-full"
    group_after = (await _active_group_versions(_repo, group_id, _T3))[0]
    assert group_after.status == PairedExecutionGroupStatusEnum.COMPLETED.value

    for replay_qty, replay_id, seq in (
        (1.5, partial_id, 6),
        (1.5, final_id, 7),
        (-1.5, final_id + 1, 8),
    ):
        assert (
            await _repo.project_paired_execution_leg_fill(
                scope,
                replay_qty,
                PairedExecutionLegStatusEnum.FILLED.value,
                _T3,
                _NEXT_SESSION_ID,
                seq,
                last_venue_event_id=replay_id,
            )
            == PairedFillProjection.ORIGINAL_NOOP
        )


@pytest.mark.asyncio
async def test_compensation_isolates_colliding_wallet_fill_and_terminal_events(
    _repo: SQLAlchemyRepository,
) -> None:
    """Scope compensation cumulative fills and terminal checks by order identity.

    Given: A compensating long leg on _WALLET_ID with an in-flight current-seq
        flatten order ('flat-collide', quantity 10), plus colliding full-fill and
        order_terminal venue events sharing 'flat-collide' on another wallet,
        another exchange, another mode, and another instrument.
    When: Restart reprojection runs, then _WALLET_ID receives a partial fill (4.0)
        with canonical UUID formatting and live + restart projections run, and
        finally _WALLET_ID receives its own order_terminal event on restart.
    Then: Foreign fills and foreign terminal events never settle or reopen
        _WALLET_ID's leg; _WALLET_ID's partial fill records +4.0 while staying
        COMPENSATING; and _WALLET_ID's own order_terminal reopens the leg to FILLED.
    """
    leg_id = _pid(520)
    orig_cmd_id = _pid(521)
    other_wallet = _pid(522)
    own_scope = PairedLegOrderScope(
        client_order_id="flat-collide",
        wallet_public_id=_WALLET_ID,
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    await _insert_created_command(_repo, public_id=orig_cmd_id, correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=leg_id,
            side="buy",
            command_public_id=orig_cmd_id,
            client_order_id="orig-collide",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            compensation_seq=1,
        )
    )
    await _insert_scoped_flatten(
        _repo,
        own_scope,
        public_id=_pid(523),
        supersedes_command_id=orig_cmd_id,
        idempotency_key=_current_seq_key(leg_id, 1),
    )
    for colliding_scope in (
        PairedLegOrderScope("flat-collide", other_wallet, "kraken", "live", "BTC-USD"),
        PairedLegOrderScope("flat-collide", _WALLET_ID, "walutomat", "live", "BTC-USD"),
        PairedLegOrderScope("flat-collide", _WALLET_ID, "kraken", "paper", "BTC-USD"),
        PairedLegOrderScope("flat-collide", _WALLET_ID, "kraken", "live", "ETH-USD"),
    ):
        await _insert_scoped_venue_event(_repo, colliding_scope, cum_fill_size=10.0)
        await _insert_scoped_venue_event(
            _repo, colliding_scope, event_type="order_terminal", cum_fill_size=None
        )

    restart_before = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T1, _NEXT_SESSION_ID, 2
    )
    assert restart_before == PairedFillProjection.COMPENSATION_NOOP
    active_before = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert active_before.compensated_signed_qty == 0.0
    assert active_before.status == PairedExecutionLegStatusEnum.COMPENSATING.value

    upper_compact_scope = PairedLegOrderScope(
        client_order_id="flat-collide",
        wallet_public_id=_WALLET_ID.replace("-", "").upper(),
        exchange="kraken",
        mode="live",
        instrument="BTC-USD",
    )
    await _insert_scoped_venue_event(_repo, upper_compact_scope, cum_fill_size=4.0)
    live_partial = await _repo.project_paired_execution_compensation_fill(
        own_scope, _T1, _NEXT_SESSION_ID, 3
    )
    assert live_partial == PairedFillProjection.COMPENSATION_APPLIED
    active_partial = (await _active_leg_versions(_repo, leg_id, _T2))[0]
    assert active_partial.compensated_signed_qty == 4.0
    assert active_partial.status == PairedExecutionLegStatusEnum.COMPENSATING.value

    restart_partial = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T2, _NEXT_SESSION_ID, 4
    )
    assert restart_partial == PairedFillProjection.COMPENSATION_NOOP

    await _insert_scoped_venue_event(
        _repo, own_scope, event_type="order_terminal", cum_fill_size=None
    )
    restart_terminal = await _repo.reproject_paired_execution_leg_compensation(
        leg_id, _T3, _NEXT_SESSION_ID, 5
    )
    assert restart_terminal == PairedFillProjection.COMPENSATION_APPLIED
    active_reopened = (await _active_leg_versions(_repo, leg_id, _T3))[0]
    assert active_reopened.compensated_signed_qty == 4.0
    assert active_reopened.status == PairedExecutionLegStatusEnum.FILLED.value


@pytest.mark.asyncio
async def test_compensation_positive_match_isolates_two_wallets_sharing_flatten_id(
    _repo: SQLAlchemyRepository,
) -> None:
    """Settle each wallet strictly from its own flatten evidence across live and restart.

    Given: Two wallets (_WALLET_ID and other_wallet) with compensating legs whose
        current-seq flatten orders share client_order_id='flat-dual'; other_wallet
        fully fills 10.0 while _WALLET_ID fills only 3.0.
    When: Live scoped compensation projections and restart reprojections run for
        both wallets, followed by _WALLET_ID's own full fill (10.0).
    Then: other_wallet settles to FLATTENED (+10.0) while _WALLET_ID records only
        +3.0 and stays COMPENSATING; after _WALLET_ID's own 10.0 fill commits,
        _WALLET_ID settles to FLATTENED (+10.0).
    """
    other_wallet = _pid(530)
    leg_a = _pid(531)
    cmd_a = _pid(532)
    leg_b = _pid(533)
    cmd_b = _pid(534)
    scope_a = PairedLegOrderScope("flat-dual", _WALLET_ID, "kraken", "live", "BTC-USD")
    scope_b = PairedLegOrderScope("flat-dual", other_wallet, "kraken", "live", "BTC-USD")
    for leg_id, cmd_id, group_id, wallet_id, flat_pid, scope in (
        (leg_a, cmd_a, _pid(535), _WALLET_ID, _pid(537), scope_a),
        (leg_b, cmd_b, _pid(536), other_wallet, _pid(538), scope_b),
    ):
        await _insert_created_command(
            _repo,
            public_id=cmd_id,
            correlation_id=group_id,
            creation=(_T0, "BTC-USD", wallet_id),
        )
        await _repo.insert_paired_execution_leg(
            _leg_insert_row(
                public_id=leg_id,
                group_public_id=group_id,
                wallet_public_id=wallet_id,
                side="buy",
                command_public_id=cmd_id,
                client_order_id=f"orig-{leg_id[-4:]}",
                status=PairedExecutionLegStatusEnum.COMPENSATING.value,
                filled_signed_qty=10.0,
                compensation_seq=1,
            )
        )
        await _insert_scoped_flatten(
            _repo,
            scope,
            public_id=flat_pid,
            supersedes_command_id=cmd_id,
            idempotency_key=f"paired:{group_id}:{leg_id}:flatten:1",
        )
    await _insert_scoped_venue_event(_repo, scope_b, cum_fill_size=10.0)
    await _insert_scoped_venue_event(_repo, scope_a, cum_fill_size=3.0)

    assert (
        await _repo.project_paired_execution_compensation_fill(scope_b, _T1, _NEXT_SESSION_ID, 2)
        == PairedFillProjection.COMPENSATION_APPLIED
    )
    assert (
        await _repo.project_paired_execution_compensation_fill(scope_a, _T1, _NEXT_SESSION_ID, 3)
        == PairedFillProjection.COMPENSATION_APPLIED
    )
    assert (
        await _repo.reproject_paired_execution_leg_compensation(leg_a, _T2, _NEXT_SESSION_ID, 4)
        == PairedFillProjection.COMPENSATION_NOOP
    )
    active_b = (await _active_leg_versions(_repo, leg_b, _T2))[0]
    active_a = (await _active_leg_versions(_repo, leg_a, _T2))[0]
    assert active_b.compensated_signed_qty == 10.0
    assert active_b.status == PairedExecutionLegStatusEnum.FLATTENED.value
    assert active_a.compensated_signed_qty == 3.0
    assert active_a.status == PairedExecutionLegStatusEnum.COMPENSATING.value

    await _insert_scoped_venue_event(_repo, scope_a, cum_fill_size=10.0)
    assert (
        await _repo.reproject_paired_execution_leg_compensation(leg_a, _T3, _NEXT_SESSION_ID, 5)
        == PairedFillProjection.COMPENSATION_APPLIED
    )
    settled_a = (await _active_leg_versions(_repo, leg_a, _T3))[0]
    assert settled_a.compensated_signed_qty == 10.0
    assert settled_a.status == PairedExecutionLegStatusEnum.FLATTENED.value


@pytest.mark.asyncio
async def test_watermark_repair_rejects_mismatched_missing_or_nonfinite_cumulative_witness(
    _repo: SQLAlchemyRepository,
) -> None:
    """Permit same-quantity watermark repair only against an exact usable cumulative witness.

    Given: A COMPLETED pair holding intentional open exposure on a buy leg (+1.5)
        and a sell leg (-1.5), both missing last_venue_event_id, plus durable
        fill_observed witnesses on the exact order scope carrying smaller (0.5),
        larger (2.0), missing (None), non-finite (+inf, NaN), and negative (-1.5)
        cum_fill_size values alongside exact 1.5 witnesses.
    When: Same-quantity watermark repair runs across both the fast and grouped
        paths against each bad witness, then against the matching 1.5 witness.
    Then: Every mismatched, missing, non-finite, or negative witness raises
        ValueError without mutating either leg or reopening the COMPLETED group,
        and only the exact 1.5 witnesses heal both legs while keeping the group
        COMPLETED.
    """
    group_id = _pid(540)
    buy_leg_id = _pid(541)
    sell_leg_id = _pid(542)
    buy_scope = PairedLegOrderScope("cid-wm-buy", _WALLET_ID, "kraken", "live", "BTC-USD")
    sell_scope = PairedLegOrderScope("cid-wm-sell", _WALLET_ID, "kraken", "live", "ETH-USD")
    await _repo.insert_paired_execution_group(
        _group_insert_row(public_id=group_id, status=PairedExecutionGroupStatusEnum.COMPLETED.value)
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=buy_leg_id,
            group_public_id=group_id,
            leg_index=0,
            client_order_id=buy_scope.client_order_id,
            exchange_order_id="exch-buy",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=1.5,
            last_venue_event_id=None,
        )
    )
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=sell_leg_id,
            group_public_id=group_id,
            leg_index=1,
            instrument="ETH-USD",
            shard_key="kraken:ETH-USD:live",
            side="sell",
            client_order_id=sell_scope.client_order_id,
            exchange_order_id="exch-sell",
            status=PairedExecutionLegStatusEnum.FILLED.value,
            filled_signed_qty=-1.5,
            last_venue_event_id=None,
        )
    )
    bad_ids = [
        await _insert_scoped_venue_event(_repo, buy_scope, cum_fill_size=bad_cum, side="buy")
        for bad_cum in (0.5, 2.0, None, math.inf, math.nan, -1.5)
    ]
    for seq, bad_id in enumerate(bad_ids, start=2):
        with pytest.raises(ValueError, match="mismatched paired-execution venue_event"):
            await _repo.project_paired_execution_leg_fill(
                buy_scope,
                1.5,
                PairedExecutionLegStatusEnum.FILLED.value,
                _T1,
                _NEXT_SESSION_ID,
                seq,
                last_venue_event_id=bad_id,
            )
    with pytest.raises(ValueError, match="mismatched paired-execution venue_event"):
        await _repo._project_original_fill_grouped(
            buy_scope,
            1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            20,
            None,
            bad_ids[0],
        )
    neg_sell_id = await _insert_scoped_venue_event(
        _repo, sell_scope, cum_fill_size=-1.5, side="sell"
    )
    with pytest.raises(ValueError, match="mismatched paired-execution venue_event"):
        await _repo.project_paired_execution_leg_fill(
            sell_scope,
            -1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T1,
            _NEXT_SESSION_ID,
            21,
            last_venue_event_id=neg_sell_id,
        )
    assert (await _active_leg_versions(_repo, buy_leg_id, _T2))[0].last_venue_event_id is None
    assert (await _active_leg_versions(_repo, sell_leg_id, _T2))[0].last_venue_event_id is None

    ok_buy_id = await _insert_scoped_venue_event(_repo, buy_scope, cum_fill_size=1.5, side="buy")
    with pytest.raises(ValueError, match="mismatched paired-execution venue_event"):
        await _repo.project_paired_execution_leg_fill(
            buy_scope,
            2.0,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T2,
            _NEXT_SESSION_ID,
            22,
            last_venue_event_id=ok_buy_id,
        )
    unchanged = (await _active_leg_versions(_repo, buy_leg_id, _T2))[0]
    assert unchanged.filled_signed_qty == 1.5
    assert unchanged.last_venue_event_id is None
    ok_sell_id = await _insert_scoped_venue_event(_repo, sell_scope, cum_fill_size=1.5, side="sell")
    assert (
        await _repo.project_paired_execution_leg_fill(
            buy_scope,
            1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T2,
            _NEXT_SESSION_ID,
            22,
            last_venue_event_id=ok_buy_id,
        )
        == PairedFillProjection.ORIGINAL_APPLIED
    )
    assert (
        await _repo.project_paired_execution_leg_fill(
            sell_scope,
            -1.5,
            PairedExecutionLegStatusEnum.FILLED.value,
            _T2,
            _NEXT_SESSION_ID,
            23,
            last_venue_event_id=ok_sell_id,
        )
        == PairedFillProjection.ORIGINAL_APPLIED
    )
    assert (await _active_leg_versions(_repo, buy_leg_id, _T3))[0].last_venue_event_id == ok_buy_id
    assert (await _active_leg_versions(_repo, sell_leg_id, _T3))[
        0
    ].last_venue_event_id == ok_sell_id
    group_versions = await _group_versions(_repo, group_id)
    assert len(group_versions) == 1
    assert group_versions[0].status == PairedExecutionGroupStatusEnum.COMPLETED.value


@pytest.mark.asyncio
async def test_scoped_leg_terminal_and_compensation_trigger_isolate_foreign_and_unknown_wallets(
    _repo: SQLAlchemyRepository,
) -> None:
    """Block foreign and unknown-wallet terminal triggers while allowing exact matches.

    Given: Wallet _WALLET_ID owning an armed original leg, a compensating leg
        with a scoped in-flight flatten command and partial fill (+4.0), and a
        second compensating leg with a legacy blank-wallet flatten command, plus
        PostgreSQL dialect compilation of _paired_wallet_filter on blank wallets.
    When: Foreign-wallet, wrong-exchange/mode/instrument, and blank/unknown-wallet
        scopes call project_paired_execution_leg_terminal and
        project_paired_execution_compensation_fill(flatten_terminal=True), followed
        by _WALLET_ID's own matching scopes.
    Then: Blank wallets compile to PostgreSQL false without UUID casts; foreign
        and unknown-wallet triggers return False / NO_MATCH without touching any
        of _WALLET_ID's legs; and _WALLET_ID's matching scopes cancel the armed
        leg and reopen the compensating leg to FILLED.
    """
    for blank_wallet in ("", "   "):
        compiled_pg = str(
            _paired_wallet_filter(
                PairedExecutionLeg.wallet_public_id.expression,
                blank_wallet,
                "postgresql",
            ).compile(dialect=postgresql.dialect())
        )
        assert compiled_pg.lower() == "false"

    other_wallet = _pid(550)
    armed_leg_id = _pid(551)
    comp_leg_id = _pid(552)
    comp_cmd_id = _pid(553)
    legacy_leg_id = _pid(554)
    legacy_cmd_id = _pid(555)
    orig_scope = PairedLegOrderScope("cid-term-iso", _WALLET_ID, "kraken", "live", "BTC-USD")
    flat_scope = PairedLegOrderScope("flat-term-iso", _WALLET_ID, "kraken", "live", "BTC-USD")
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=armed_leg_id,
            group_public_id=_pid(556),
            client_order_id=orig_scope.client_order_id,
            status=PairedExecutionLegStatusEnum.WORKING.value,
        )
    )
    await _insert_created_command(_repo, public_id=comp_cmd_id, correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=comp_leg_id,
            side="buy",
            command_public_id=comp_cmd_id,
            client_order_id="orig-term-comp",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            compensation_seq=1,
        )
    )
    await _insert_scoped_flatten(
        _repo,
        flat_scope,
        public_id=_pid(557),
        supersedes_command_id=comp_cmd_id,
        idempotency_key=_current_seq_key(comp_leg_id, 1),
    )
    await _insert_scoped_venue_event(_repo, flat_scope, cum_fill_size=4.0)
    await _insert_created_command(_repo, public_id=legacy_cmd_id, correlation_id=_pid(100))
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(
            public_id=legacy_leg_id,
            leg_index=1,
            side="buy",
            command_public_id=legacy_cmd_id,
            client_order_id="orig-term-legacy",
            status=PairedExecutionLegStatusEnum.COMPENSATING.value,
            filled_signed_qty=10.0,
            compensation_seq=1,
        )
    )
    await _insert_flatten_command(
        _repo,
        public_id=_pid(558),
        supersedes_command_id=legacy_cmd_id,
        client_order_id="flat-legacy-iso",
        side="sell",
        quantity=10.0,
        idempotency_key=_current_seq_key(legacy_leg_id, 1),
    )

    for bad_wallet, exch, mode, inst in (
        (other_wallet, "kraken", "live", "BTC-USD"),
        ("", "kraken", "live", "BTC-USD"),
        ("   ", "kraken", "live", "BTC-USD"),
        (_WALLET_ID, "walutomat", "live", "BTC-USD"),
        (_WALLET_ID, "kraken", "paper", "BTC-USD"),
        (_WALLET_ID, "kraken", "live", "ETH-USD"),
    ):
        assert (
            await _repo.project_paired_execution_leg_terminal(
                PairedLegOrderScope(orig_scope.client_order_id, bad_wallet, exch, mode, inst),
                PairedExecutionLegStatusEnum.CANCELLED.value,
                _T1,
                _NEXT_SESSION_ID,
                2,
                exchange_order_id="exch-foreign",
            )
            is False
        )
        assert (
            await _repo.project_paired_execution_compensation_fill(
                PairedLegOrderScope(flat_scope.client_order_id, bad_wallet, exch, mode, inst),
                _T1,
                _NEXT_SESSION_ID,
                3,
                flatten_terminal=True,
            )
            == PairedFillProjection.NO_MATCH
        )
    assert (
        await _repo.project_paired_execution_compensation_fill(
            PairedLegOrderScope("flat-legacy-iso", "", "kraken", "live", "BTC-USD"),
            _T1,
            _NEXT_SESSION_ID,
            4,
            flatten_terminal=True,
        )
        == PairedFillProjection.NO_MATCH
    )
    assert (await _active_leg_versions(_repo, armed_leg_id, _T2))[
        0
    ].status == PairedExecutionLegStatusEnum.WORKING.value
    assert (await _active_leg_versions(_repo, comp_leg_id, _T2))[
        0
    ].status == PairedExecutionLegStatusEnum.COMPENSATING.value
    assert (await _active_leg_versions(_repo, legacy_leg_id, _T2))[
        0
    ].status == PairedExecutionLegStatusEnum.COMPENSATING.value

    assert (
        await _repo.project_paired_execution_leg_terminal(
            orig_scope,
            PairedExecutionLegStatusEnum.CANCELLED.value,
            _T2,
            _NEXT_SESSION_ID,
            5,
            exchange_order_id="exch-own",
        )
        is True
    )
    assert (
        await _repo.project_paired_execution_compensation_fill(
            flat_scope,
            _T2,
            _NEXT_SESSION_ID,
            6,
            flatten_terminal=True,
        )
        == PairedFillProjection.COMPENSATION_APPLIED
    )
    assert (await _active_leg_versions(_repo, armed_leg_id, _T3))[
        0
    ].status == PairedExecutionLegStatusEnum.CANCELLED.value
    comp_after = (await _active_leg_versions(_repo, comp_leg_id, _T3))[0]
    assert comp_after.compensated_signed_qty == 4.0
    assert comp_after.status == PairedExecutionLegStatusEnum.FILLED.value


@asynccontextmanager
async def _isolated_postgres_paired_repos(
    pg_url: str,
) -> AsyncIterator[tuple[SQLAlchemyRepository, SQLAlchemyRepository]]:
    """Provision an isolated PostgreSQL schema with two independent repository pools."""
    schema = f"paired_875_{uuid7().hex}"
    control, pg_repo, repair_repo = (SQLAlchemyRepository(pg_url) for _ in range(3))

    def _configure(connection: Connection) -> None:
        """Bind each transaction to the temporary schema, including pooled connections."""
        connection.exec_driver_sql(f'SET LOCAL search_path TO "{schema}"')

    for repo in (pg_repo, repair_repo):
        sqlalchemy_event.listen(repo.engine.sync_engine, "begin", _configure)
    try:
        async with control.engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
        async with pg_repo.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield pg_repo, repair_repo
    finally:
        await asyncio.gather(repair_repo.engine.dispose(), pg_repo.engine.dispose())
        try:
            async with control.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await control.engine.dispose()


async def _wait_until_pg_blocked(
    repo: SQLAlchemyRepository,
    writer_pid: int,
    waiter: asyncio.Task[PairedFillProjection],
) -> None:
    """Wait deterministically until PostgreSQL reports waiter blocked on writer_pid."""
    stmt = text(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
        "WHERE wait_event_type = 'Lock' AND :pid = ANY(pg_blocking_pids(pid)))"
    )
    async with asyncio.timeout(5):
        while not waiter.done():
            async with repo.session() as observer:
                if await observer.scalar(stmt, {"pid": writer_pid}):
                    return
            await asyncio.sleep(0.01)
    raise AssertionError("concurrent growth task finished without blocking on repair lock")


def _pause_watermark_commit(
    monkeypatch: pytest.MonkeyPatch, repair_repo: SQLAlchemyRepository
) -> tuple[asyncio.Future[int], asyncio.Event]:
    """Pause the repair after flushing its successor and expose the blocking backend PID."""
    writer: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    release = asyncio.Event()
    real_session = repair_repo.session

    @asynccontextmanager
    async def _gated_session() -> AsyncIterator[AsyncSession]:
        """Hold the SQL transaction open until the test observes the waiting reader."""
        async with real_session() as session:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            real_commit = session.commit

            async def _paused_commit() -> None:
                """Flush before announcing that the row is locked."""
                await session.flush()
                writer.set_result(pid)
                await release.wait()
                await real_commit()

            monkeypatch.setattr(session, "commit", _paused_commit)
            yield session

    monkeypatch.setattr(repair_repo, "session", _gated_session)
    return writer, release


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.environ.get("PNL_TEST_POSTGRES_URL", "").strip(),
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a scratch PostgreSQL database",
)
async def test_postgresql_concurrent_watermark_repair_does_not_drop_larger_fill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserve a concurrent larger fill racing an SCD2 watermark repair on PostgreSQL.

    Given: A COMPLETED leg at +1.5 missing last_venue_event_id with durable 1.5/2.0 fills.
    When: Watermark repair holds the predecessor row lock while +2.0 blocks in pg_blocking_pids.
    Then: Neither update drops as NO_MATCH; leg ends at +2.0 with late_id and group COMPENSATING.
    """
    pg_url = os.environ["PNL_TEST_POSTGRES_URL"].strip()
    filled = PairedExecutionLegStatusEnum.FILLED.value
    applied = PairedFillProjection.ORIGINAL_APPLIED
    async with _isolated_postgres_paired_repos(pg_url) as (pg_repo, repair_repo):
        group_id, leg_id = _pid(560), _pid(561)
        scope = PairedLegOrderScope("cid-pg-scd2-race", _WALLET_ID, "kraken", "live", "BTC-USD")
        await pg_repo.insert_paired_execution_group(
            _group_insert_row(public_id=group_id, status="completed")
        )
        await pg_repo.insert_paired_execution_leg(
            _leg_insert_row(
                public_id=leg_id,
                group_public_id=group_id,
                client_order_id=scope.client_order_id,
                status=filled,
                filled_signed_qty=1.5,
            )
        )
        wm_id = await _insert_scoped_venue_event(pg_repo, scope, cum_fill_size=1.5, side="buy")
        late_id = await _insert_scoped_venue_event(pg_repo, scope, cum_fill_size=2.0, side="buy")

        writer, go = _pause_watermark_commit(monkeypatch, repair_repo)
        growth_task: asyncio.Task[PairedFillProjection] | None = None
        async with asyncio.timeout(15):
            repair_task = asyncio.create_task(
                repair_repo.project_paired_execution_leg_fill(
                    scope, 1.5, filled, _T1, _NEXT_SESSION_ID, 2, None, wm_id
                )
            )
            try:
                writer_pid = await writer
                growth_task = asyncio.create_task(
                    pg_repo.project_paired_execution_leg_fill(
                        scope, 2.0, filled, _T2, _NEXT_SESSION_ID, 3, None, late_id
                    )
                )
                await _wait_until_pg_blocked(pg_repo, writer_pid, growth_task)
                go.set()
                repair_res, growth_res = await asyncio.gather(repair_task, growth_task)
            finally:
                go.set()
                tasks = [task for task in (repair_task, growth_task) if task is not None]
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        assert (repair_res, growth_res) == (applied, applied)
        [leg] = await pg_repo.get_current_paired_execution_legs(group_id)
        assert leg["filled_signed_qty"] == 2.0 and leg["status"] == filled
        assert leg["last_venue_event_id"] == late_id
        group = await pg_repo.get_current_paired_execution_group(group_id)
        assert group is not None and group["status"] == "compensating"


@pytest.mark.asyncio
async def test_leg_lock_reselects_closed_candidate_and_bounds_contention(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reselect a leg closed while waiting for its lock without dropping the order.

    Given: The first locked physical revision has just been closed by another writer.
    When: A fresh statement sees the successor or keeps encountering closed revisions.
    Then: The caller gets the current leg or an explicit contention error.
    """
    cid = "cid-lock-recheck"
    lid = _pid(570)
    await _repo.insert_paired_execution_leg(
        _leg_insert_row(public_id=lid, client_order_id=cid, status="working")
    )
    await _repo.project_paired_execution_leg_fill(cid, 1.5, "filled", _T1, _NEXT_SESSION_ID, 2)
    async with _repo.session() as session:
        execute = session.execute
        closed = select(PairedExecutionLeg).where(PairedExecutionLeg.known_to == _T1)

        async def first_revision(statement: object) -> object:
            """Return the predecessor before allowing the normal active lookup."""
            monkeypatch.setattr(session, "execute", execute)
            return await execute(closed)

        monkeypatch.setattr(session, "execute", first_revision)
        current = await _repo._lock_leg_by_client_order_id(session, cid)
        assert current is not None
        assert current.known_to == KNOWN_TO_MAX
        assert current.filled_signed_qty == 1.5

        async def repeated_replacement(statement: object) -> object:
            """Simulate another replacement on each new snapshot."""
            return await execute(closed)

        monkeypatch.setattr(session, "execute", repeated_replacement)
        with pytest.raises(RuntimeError, match="changed repeatedly under lock"):
            await _repo._lock_leg_by_client_order_id(session, cid)
