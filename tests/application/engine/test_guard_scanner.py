"""Tests for the paired-execution guard scanner + cas_trade_command_status.

Exercises the DB-only liveness loop against a real in-memory repository: breaking
expired assembling groups, retrying arming complete groups, and cancelling owned
held commands / terminalizing owned legs of broken groups, plus the guarded
``cas_trade_command_status`` primitive it relies on.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from snapper.application.engine.guard_scanner import PairedExecutionGuardScanner
from snapper.application.trade.trade_service import TradeService
from snapper.core.paired_execution import paired_halt_reason
from snapper.core.partitioning import ShardOwnership
from snapper.core.types import PairedExecutionGroupStatusEnum
from snapper.core.types import PairedExecutionLegStatusEnum
from snapper.core.types import PairedExecutionPolicyEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PairedExecutionGroup
from snapper.data.models import PairedExecutionHalt
from snapper.data.models import PairedExecutionLeg
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_active
from snapper.data.repository_types import TradeCommandInsertRow

_T0 = datetime(2026, 6, 8, 12, 0, tzinfo=UTC)
_T1 = _T0 + timedelta(seconds=1)
_PAST = _T0 - timedelta(seconds=10)
_FUTURE = _T0 + timedelta(seconds=600)
_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
_OTHER_WALLET = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
_OPERATOR = "01975a8b-3c7d-7000-8000-cccccccccccc"
_OTHER_OPERATOR = "01975a8b-3c7d-7000-8000-dddddddddddd"
_SESSION = "00000000-0000-0000-0000-000000000003"
_GROUP_KEY = "kraken:BTC-USD:live|kraken:ETH-USD:live"
_BTC_SHARD = "kraken.BTC-USD.live"
_ETH_SHARD = "kraken.ETH-USD.live"
_GROUP_ID = "01975a8b-3c7d-7000-8001-000000000001"
_GROUP_A = "01975a8b-3c7d-7000-8001-000000000002"
_GROUP_B = "01975a8b-3c7d-7000-8001-000000000003"
_GROUP_BS = "01975a8b-3c7d-7000-8001-000000000004"
_GROUP_CRASH = "01975a8b-3c7d-7000-8001-000000000005"
_GROUP_DONE = "01975a8b-3c7d-7000-8001-000000000006"
_GROUP_FL = "01975a8b-3c7d-7000-8001-000000000007"
_GROUP_KEY_ID = "01975a8b-3c7d-7000-8001-000000000008"
_GROUP_RE = "01975a8b-3c7d-7000-8001-000000000009"


@pytest.fixture
async def _repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a fresh in-memory repository."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _scanner(
    repo: SQLAlchemyRepository,
    *,
    instance_count: int = 1,
    trade_service: TradeService | None = None,
    outbox: object | None = None,
) -> PairedExecutionGuardScanner:
    """Build a scanner owning everything (instance_count=1) by default."""
    return PairedExecutionGuardScanner(
        repository=repo,
        ownership=ShardOwnership(instance_id=0, instance_count=instance_count),
        trade_service=trade_service if trade_service is not None else TradeService(),
        interval_seconds=0.01,
        outbox=cast(Any, outbox),
    )


async def _insert_group(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    status: str = PairedExecutionGroupStatusEnum.ASSEMBLING.value,
    assembly_deadline: datetime = _FUTURE,
    fill_deadline: datetime = _FUTURE,
    policy: str = PairedExecutionPolicyEnum.SIMULTANEOUS.value,
    expected_leg_count: int = 2,
    failure_reason: str | None = None,
) -> None:
    """Insert a paired-execution group."""
    await repo.insert_paired_execution_group(
        {
            "public_id": public_id,
            "wallet_public_id": _WALLET,
            "operator_public_id": _OPERATOR,
            "strategy_id": "pairs-alpha",
            "policy": policy,
            "expected_leg_count": expected_leg_count,
            "group_key": _GROUP_KEY,
            "status": status,
            "assembly_deadline": assembly_deadline,
            "fill_deadline": fill_deadline,
            "failure_reason": failure_reason,
            "created_at": _T0,
            "session_id": _SESSION,
            "sequence_id": 1,
            "timestamp": _T0,
        }
    )


async def _insert_leg(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    group_public_id: str,
    leg_index: int,
    instrument: str,
    shard_key: str,
    command_public_id: str | None,
    status: str = PairedExecutionLegStatusEnum.PENDING.value,
    filled_signed_qty: float = 0.0,
) -> None:
    """Insert a live or explicitly historical paired-execution fixture."""
    row = {
        "public_id": public_id,
        "group_public_id": group_public_id,
        "leg_index": leg_index,
        "exchange": "kraken",
        "mode": "live",
        "instrument": instrument,
        "shard_key": shard_key,
        "side": "buy",
        "target_qty": 1.0,
        "signal_public_id": f"sig-{public_id}",
        "command_public_id": command_public_id,
        "client_order_id": command_public_id,
        "status": status,
        "filled_signed_qty": filled_signed_qty,
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "created_at": _T0,
        "session_id": _SESSION,
        "sequence_id": 1,
        "timestamp": _T0,
    }
    async with repo.session() as session:
        group = (
            (
                await session.execute(
                    select(PairedExecutionGroup).where(
                        PairedExecutionGroup.public_id == group_public_id,
                        PairedExecutionGroup.known_to == KNOWN_TO_MAX,
                    )
                )
            )
            .scalars()
            .first()
        )
    if group is None:
        await _insert_group(repo, public_id=group_public_id)
        await repo.insert_paired_execution_leg(cast(Any, row))
        return
    if group is not None and group.status != PairedExecutionGroupStatusEnum.ASSEMBLING.value:
        async with repo.session() as session:
            session.add(PairedExecutionLeg(**row))
            await session.commit()
        return
    await repo.insert_paired_execution_leg(cast(Any, row))


async def _insert_settled_sibling(
    repo: SQLAlchemyRepository,
    *,
    group_public_id: str,
    public_id: str = "leg-1",
) -> None:
    """Complete the default pair with a never-dispatched flat ETH leg."""
    await _insert_leg(
        repo,
        public_id=public_id,
        group_public_id=group_public_id,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.CANCELLED.value,
    )


async def _insert_command(
    repo: SQLAlchemyRepository,
    *,
    public_id: str,
    correlation_id: str,
    shard_key: str,
    status: str = "created",
) -> None:
    """Insert a held trade command via the ORM (explicit public_id)."""
    async with repo.session() as session:
        session.add(
            TradeCommand(
                public_id=public_id,
                command_type="submit",
                shard_key=shard_key,
                exchange="kraken",
                instrument=shard_key.split(".")[1],
                mode="live",
                strategy_id="engine",
                signal_public_id=f"sig-leg-{public_id.removeprefix('cmd-')}",
                client_order_id=public_id,
                venue_client_id=public_id,
                side="buy",
                order_type="market",
                quantity=1.0,
                price=None,
                status=status,
                created_at=_T0,
                correlation_id=correlation_id,
                source_surface="strategy",
                wallet_public_id=_WALLET,
                operator_public_id=_OPERATOR,
                session_id=_SESSION,
                sequence_id=1,
                timestamp=_T0,
            )
        )
        await session.commit()


async def _active_command(
    repo: SQLAlchemyRepository, public_id: str, as_of: datetime
) -> TradeCommand:
    """Return the active trade command ORM row for a public_id."""
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand).where(
                TradeCommand.public_id == public_id, *where_active(TradeCommand, as_of)
            )
        )
        return result.scalars().one()


async def _command_version_count(repo: SQLAlchemyRepository, public_id: str) -> int:
    """Return how many SCD2 versions exist for a trade command."""
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand).where(TradeCommand.public_id == public_id)
        )
        return len(list(result.scalars().all()))


async def _command_status(repo: SQLAlchemyRepository, public_id: str) -> str | None:
    """Return the active trade command's status, or None if absent."""
    cmd = await repo.get_trade_command_by_public_id(public_id, as_of=_FUTURE)
    return cmd["status"] if cmd is not None else None


async def test_cas_trade_command_status_transitions_on_match(_repo: SQLAlchemyRepository) -> None:
    """A created command transitions to cancelled under a matching CAS.

    Given: an active 'created' trade command,
    When: cas_trade_command_status is called with expected 'created',
    Then: it returns True and the active row becomes 'cancelled'.
    """
    await _insert_command(_repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD)
    applied = await _repo.cas_trade_command_status(
        "cmd-1", "created", "cancelled", _T0, _SESSION, 5, terminal_at=_T0
    )
    assert applied is True
    assert await _command_status(_repo, "cmd-1") == "cancelled"


async def test_cas_trade_command_status_false_on_status_mismatch(
    _repo: SQLAlchemyRepository,
) -> None:
    """A non-'created' command is not cancelled by a 'created'-guarded CAS.

    Given: an active 'dispatched' trade command,
    When: cas_trade_command_status expects 'created',
    Then: it returns False and the command is untouched, so the guard never
        clobbers a command that already reached the venue.
    """
    await _insert_command(
        _repo,
        public_id="cmd-2",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    applied = await _repo.cas_trade_command_status(
        "cmd-2", "created", "cancelled", _T0, _SESSION, 5
    )
    assert applied is False
    assert await _command_status(_repo, "cmd-2") == "dispatched"


async def test_cas_trade_command_status_false_when_missing(_repo: SQLAlchemyRepository) -> None:
    """A CAS on an absent command returns False.

    Given: no command with the given public_id,
    When: cas_trade_command_status is called,
    Then: it returns False.
    """
    applied = await _repo.cas_trade_command_status("nope", "created", "cancelled", _T0, _SESSION, 5)
    assert applied is False


async def test_scanner_breaks_expired_assembling_group(_repo: SQLAlchemyRepository) -> None:
    """An assembling group past its assembly deadline is broken.

    Given: an assembling group whose assembly_deadline is in the past,
    When: a scan cycle runs,
    Then: the group transitions to broken with a failure reason.
    """
    await _insert_group(_repo, public_id=_GROUP_ID, assembly_deadline=_PAST)
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert group["failure_reason"] == "assembly timeout"


async def test_scanner_arms_complete_group_within_deadline(_repo: SQLAlchemyRepository) -> None:
    """A complete assembling group still within deadline is armed by the scanner.

    Given: a complete two-leg assembling group (both legs command-bound,
        key matches) whose deadline has not passed,
    When: a scan cycle runs,
    Then: the arm-retry transitions the group to armed (the last-committer
        crash liveness fix).
    """
    await _insert_group(_repo, public_id=_GROUP_ID, assembly_deadline=_FUTURE)
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    await _insert_command(
        _repo,
        public_id="cmd-1",
        correlation_id=_GROUP_ID,
        shard_key=_ETH_SHARD,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.ARMED.value


async def test_scanner_skips_sequential_handoff_policy(_repo: SQLAlchemyRepository) -> None:
    """A sequential_handoff group is left untouched by the guard scanner.

    Given: an expired assembling group with sequential_handoff policy,
    When: a scan cycle runs,
    Then: it stays assembling (the scanner scopes to simultaneous only).
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        assembly_deadline=_PAST,
        policy=PairedExecutionPolicyEnum.SEQUENTIAL_HANDOFF.value,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.ASSEMBLING.value


async def test_scanner_breaks_armed_group_on_fill_timeout(_repo: SQLAlchemyRepository) -> None:
    """An armed group past its fill deadline with an unfilled leg is broken.

    Given: an armed group whose fill_deadline is in the past, with one leg filled
        and one still working,
    When: a scan cycle runs,
    Then: the group transitions to broken with the 'fill timeout' reason — the
        atomicity failure where one sibling never completed by the deadline.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _scanner(_repo)._sweep_armed(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert group["failure_reason"] == "fill timeout"


@pytest.mark.parametrize(
    "terminal_status",
    [
        PairedExecutionLegStatusEnum.REJECTED.value,
        PairedExecutionLegStatusEnum.CANCELLED.value,
        PairedExecutionLegStatusEnum.EXPIRED.value,
    ],
)
async def test_scanner_breaks_armed_group_on_terminal_leg(
    _repo: SQLAlchemyRepository, terminal_status: str
) -> None:
    """An armed group with a terminal-without-fill leg breaks before the deadline.

    Given: an armed group still within its fill_deadline, with one leg in a
        terminal-without-fill state (rejected / cancelled / expired),
    When: a scan cycle runs,
    Then: the group breaks immediately with the 'leg terminal before fill' reason
        — a sibling that can never complete should not keep the filled leg
        exposed until the deadline.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_FUTURE,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=terminal_status,
    )
    await _scanner(_repo)._sweep_armed(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert group["failure_reason"] == "leg terminal before fill"


async def test_scanner_completes_armed_group_with_all_legs_filled(
    _repo: SQLAlchemyRepository,
) -> None:
    """An armed group whose legs all fully filled COMPLETES (the success path).

    Given: an armed group past its fill_deadline whose two legs are both filled,
    When: a scan cycle runs,
    Then: it is NOT broken (the deadline is irrelevant once every leg completed)
        and instead transitions to COMPLETED, so a succeeded pair leaves every
        scanner listing instead of staying armed forever. The exposure is the
        strategy's intent, so no halt is projected.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPLETED.value
    assert await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY) is None


async def test_scanner_leaves_armed_group_working_before_deadline(
    _repo: SQLAlchemyRepository,
) -> None:
    """An armed group still within its fill deadline with working legs stays armed.

    Given: an armed group whose fill_deadline has not passed and whose legs are
        still working (no fill yet, none terminal),
    When: a scan cycle runs,
    Then: it stays armed — there is no failure to break on yet.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_FUTURE,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.ARMED.value


async def test_scanner_skips_armed_sequential_handoff(_repo: SQLAlchemyRepository) -> None:
    """An armed sequential_handoff group is left untouched by the armed sweep.

    Given: an armed sequential_handoff group past its fill_deadline with a working
        leg,
    When: a scan cycle runs,
    Then: it stays armed — the sweep is scoped to simultaneous policy.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
        policy=PairedExecutionPolicyEnum.SEQUENTIAL_HANDOFF.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.ARMED.value


async def test_scanner_breaks_expired_armed_group_with_no_legs(
    _repo: SQLAlchemyRepository,
) -> None:
    """An expired armed group with no legs fails closed as a fill timeout.

    Given: an armed group past its fill_deadline carrying no active legs,
    When: a scan cycle runs,
    Then: it breaks with the fill-timeout reason — absence of leg rows is not
        proof that no original order or exposure exists.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert group["failure_reason"] == "fill timeout"


async def test_scanner_breaks_expired_armed_group_with_missing_filled_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A filled visible subset cannot keep an incomplete armed group alive.

    Given: an expired two-leg armed group whose only visible leg is FILLED,
    When: the armed sweep runs,
    Then: the group breaks with a fill timeout instead of treating ``all`` over
        the one-leg subset as pair completion.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _scanner(_repo)._sweep_armed(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.BROKEN.value
    assert group["failure_reason"] == "fill timeout"


async def test_scanner_armed_break_halts_exposed_group_same_cycle(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An armed group broken by fill timeout with a filled leg is halted same cycle.

    Given: an armed group past its fill_deadline with one filled (exposed) leg and
        one working leg, on a reduce-only-capable instrument,
    When: a single scan cycle runs (armed -> broken -> compensating -> halt),
    Then: within the SAME cycle the group is broken, its filled leg is flattened
        (so the group is now compensating), AND a durable halt is projected with
        the owned filled-leg shard mirrored into the trade service — the exposed
        atomicity failure is halted immediately, not a cycle later.
    """
    trade_service = TradeService()
    _stub_instrument_lookups(monkeypatch, _repo)
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.ARMED.value,
        fill_deadline=_PAST,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    await _insert_command(
        _repo,
        public_id="cmd-1",
        correlation_id=_GROUP_ID,
        shard_key=_ETH_SHARD,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPENSATING.value
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_scanner_cancels_owned_held_command_and_terminalizes_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group's owned held command is cancelled and its leg terminalized.

    Given: a broken group with an owned leg bound to a held 'created' command,
    When: a scan cycle runs,
    Then: the command becomes 'cancelled' and the leg becomes 'cancelled', so a
        broken group's held command never lingers or dispatches.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(_repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD)
    await _scanner(_repo)._scan_cycle(_T0)
    assert await _command_status(_repo, "cmd-0") == "cancelled"
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.CANCELLED.value


async def test_scanner_leaves_non_owned_leg_untouched(_repo: SQLAlchemyRepository) -> None:
    """A broken group's leg on a non-owned shard is left for its owner.

    Given: a broken group with a leg whose shard this 2-instance coordinator
        does NOT own, bound to a held command,
    When: a scan cycle runs,
    Then: that command stays 'created' (the owning coordinator cancels it).
    """
    not_owned = next(
        shard
        for shard in (_BTC_SHARD, _ETH_SHARD)
        if not ShardOwnership(instance_id=0, instance_count=2).owns(shard)
    )
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=not_owned,
        command_public_id="cmd-0",
    )
    await _insert_command(_repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=not_owned)
    await _scanner(_repo, instance_count=2)._scan_cycle(_T0)
    assert await _command_status(_repo, "cmd-0") == "created"


async def test_scanner_run_stops_on_stop(_repo: SQLAlchemyRepository) -> None:
    """The scan loop exits cleanly when stop() is called.

    Given: a running scanner with a short interval,
    When: stop() is called after at least one cycle,
    Then: run() returns and the scanner is no longer running.
    """
    scanner = _scanner(_repo)
    task = asyncio.create_task(scanner.run())
    await asyncio.sleep(0.05)
    scanner.stop()
    await asyncio.wait_for(task, timeout=2.0)
    assert scanner._running is False


async def test_scanner_run_propagates_cancellation(_repo: SQLAlchemyRepository) -> None:
    """The scan loop re-raises CancelledError when its task is cancelled.

    Given: a running scanner,
    When: its task is cancelled,
    Then: run() re-raises CancelledError.
    """
    scanner = PairedExecutionGuardScanner(
        repository=_repo,
        ownership=ShardOwnership(instance_id=0, instance_count=1),
        trade_service=TradeService(),
        interval_seconds=10.0,
    )
    task = asyncio.create_task(scanner.run())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_scanner_skips_leg_without_command_or_already_terminal(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group's owned leg with no command and a terminal status is left as-is.

    Given: a broken group whose owned leg has no bound command and is already
        cancelled,
    When: a scan cycle runs,
    Then: nothing changes for that leg (no command to cancel, leg already
        terminal), confirming the broken sweep is idempotent.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.CANCELLED.value,
    )
    await _scanner(_repo)._scan_cycle(_T0)
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.CANCELLED.value


async def test_cas_trade_command_status_carries_every_non_status_column(
    _repo: SQLAlchemyRepository,
) -> None:
    """Cancelling a command preserves every non-status column.

    Given: an active 'created' strategy command (source_surface='strategy'),
    When: cas_trade_command_status cancels it,
    Then: the new active row preserves every column except the SCD2/status
        set, so audit provenance (source_surface) survives the cancel rather
        than resetting to the DB default.
    """
    await _insert_command(_repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD)
    before = await _active_command(_repo, "cmd-1", _T0)
    carried = {
        column.name: getattr(before, column.name) for column in TradeCommand.__table__.columns
    }
    applied = await _repo.cas_trade_command_status(
        "cmd-1", "created", "cancelled", _T0, _SESSION, 5, terminal_at=_T0, last_error="broken"
    )
    assert applied is True
    after = await _active_command(_repo, "cmd-1", _FUTURE)
    advanced = {
        "id",
        "known_to",
        "session_id",
        "sequence_id",
        "timestamp",
        "status",
        "terminal_at",
        "last_error",
    }
    for column in TradeCommand.__table__.columns:
        if column.name in advanced:
            continue
        assert getattr(after, column.name) == carried[column.name], column.name
    assert after.source_surface == "strategy"


async def test_scanner_cleans_up_sibling_broken_group(_repo: SQLAlchemyRepository) -> None:
    """A CAS-loser coordinator still cancels its own legs of a sibling-broken group.

    Given: a group already broken by a sibling coordinator, in which a
        2-instance coordinator owns exactly one leg bound to a held command,
    When: this coordinator scans,
    Then: it cancels its OWNED leg's held command even though it never broke
        the group (CAS-loser cleanup), proving no owned held command lingers.
    """
    owned = next(
        shard
        for shard in (_BTC_SHARD, _ETH_SHARD)
        if ShardOwnership(instance_id=0, instance_count=2).owns(shard)
    )
    not_owned = _ETH_SHARD if owned == _BTC_SHARD else _BTC_SHARD
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-owned",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=owned,
        command_public_id="cmd-owned",
    )
    await _insert_leg(
        _repo,
        public_id="leg-sibling",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=not_owned,
        command_public_id="cmd-sibling",
    )
    await _insert_command(_repo, public_id="cmd-owned", correlation_id=_GROUP_ID, shard_key=owned)
    await _insert_command(
        _repo, public_id="cmd-sibling", correlation_id=_GROUP_ID, shard_key=not_owned
    )
    await _scanner(_repo, instance_count=2)._scan_cycle(_T0)
    assert await _command_status(_repo, "cmd-owned") == "cancelled"
    assert await _command_status(_repo, "cmd-sibling") == "created"


async def test_scanner_broken_sweep_is_idempotent(_repo: SQLAlchemyRepository) -> None:
    """Re-scanning a broken group creates no extra command/leg versions.

    Given: a broken group with an owned leg + held command cancelled by a
        first scan,
    When: a second scan cycle runs,
    Then: the command still has exactly two SCD2 versions (created, cancelled)
        and the leg stays cancelled — the sweep does not churn state.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(_repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD)
    scanner = _scanner(_repo)
    await scanner._scan_cycle(_T0)
    await scanner._scan_cycle(_T0)
    assert await _command_version_count(_repo, "cmd-0") == 2
    assert await _command_status(_repo, "cmd-0") == "cancelled"
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.CANCELLED.value


async def test_cas_trade_command_status_sees_current_active_row(
    _repo: SQLAlchemyRepository,
) -> None:
    """A stale bus_time cannot clobber a command that already moved on.

    Given: a command transitioned created->dispatched (the dispatched row is
        current-active),
    When: cas_trade_command_status expects 'created' with a bus_time from
        BEFORE the dispatch (when 'created' was still active as-of that time),
    Then: it returns False because the guard reads the CURRENT active row's
        'dispatched' status, not the historical 'created' view, and the
        command stays dispatched.
    """
    await _insert_command(
        _repo, public_id="cmd-stale", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD
    )
    await _repo.update_trade_command_status("cmd-stale", "dispatched", _T1, _SESSION, 2)
    applied = await _repo.cas_trade_command_status(
        "cmd-stale", "created", "cancelled", _T0, _SESSION, 3
    )
    assert applied is False
    assert await _command_status(_repo, "cmd-stale") == "dispatched"


async def test_scanner_run_survives_cycle_error(_repo: SQLAlchemyRepository) -> None:
    """A failing scan cycle is logged and the loop keeps running.

    Given: a scanner whose repository raises on its first query,
    When: it runs,
    Then: the loop catches the error and stays alive (a transient DB/race
        error never kills the scan loop), stopping cleanly on stop().
    """
    scanner = _scanner(_repo)
    failing_repo = MagicMock()
    failing_repo.list_active_paired_execution_groups = AsyncMock(side_effect=RuntimeError("boom"))
    scanner._repo = failing_repo
    task = asyncio.create_task(scanner.run())
    await asyncio.sleep(0.05)
    assert not task.done()
    scanner.stop()
    await asyncio.wait_for(task, timeout=2.0)
    assert scanner._running is False


async def test_sweep_halts_skips_assembly_timeout_broken_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group with no fills (assembly timeout) is NOT durably halted.

    Given: a broken group whose owned leg has zero filled_signed_qty (a pure
        assembly-timeout break, no venue exposure),
    When: a scan cycle runs,
    Then: no durable halt row is projected and the leg's shard stays un-halted,
        so the strategy pair is free to re-assemble on the next tick.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.CANCELLED.value,
        filled_signed_qty=0.0,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is None
    assert trade_service.is_halted(_BTC_SHARD) is False


async def test_sweep_halts_projects_durable_halt_and_mirrors_owned_shard(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group with a filled leg projects a durable halt + owned shard mirror.

    Given: a broken group with a non-zero filled owned leg and a failure_reason,
    When: a scan cycle runs,
    Then: a durable halt row is inserted for the (wallet, strategy, group_key)
        scope carrying the leg's mode and the group's failure_reason, and the
        owned leg's shard is halted in memory for the cheap _on_signal gate.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.BROKEN.value,
        failure_reason="fill timeout",
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        filled_signed_qty=1.0,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert halt["mode"] == "live"
    assert halt["group_public_id"] == _GROUP_ID
    assert halt["reason"] == "fill timeout"
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_sweep_halts_projects_for_compensating_group_without_fills(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensating group is halted even with zero fills; reason falls back.

    Given: a compensating group (status exposure) whose COMPENSATING leg has
        zero fills (a flatten still in flight blocks completion) and whose
        failure_reason is None,
    When: a scan cycle runs,
    Then: a durable halt is still projected with the generic broken reason and
        the owned shard is halted, because compensating means flatten-in-flight.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
        filled_signed_qty=0.0,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert halt["reason"] == "paired-execution group broken"
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_sweep_halts_inserts_global_halt_but_skips_non_owned_shard_mirror(
    _repo: SQLAlchemyRepository,
) -> None:
    """The durable halt is global; only owned shards are mirrored in memory.

    Given: a broken, filled group whose only leg sits on a shard this 2-instance
        coordinator does NOT own,
    When: a scan cycle runs,
    Then: the durable halt row is still inserted (any coordinator may win the
        idempotent scope), but the non-owned shard is left un-halted in memory
        for its owning coordinator to mirror.
    """
    not_owned = next(
        shard
        for shard in (_BTC_SHARD, _ETH_SHARD)
        if not ShardOwnership(instance_id=0, instance_count=2).owns(shard)
    )
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=not_owned,
        command_public_id=None,
        filled_signed_qty=2.0,
    )
    await _scanner(_repo, instance_count=2, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert trade_service.is_halted(not_owned) is False


async def test_sweep_halts_skips_compensating_group_with_no_legs(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensating group with no legs is skipped and logged, never guessed.

    Given: a compensating group (exposure by status) that has no leg rows, so
        the halt row's mode cannot be derived,
    When: a scan cycle runs,
    Then: no durable halt is projected (the corruption is skipped + logged
        rather than inserting a halt with a guessed mode).
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is None


async def test_sweep_halts_mirrors_only_owned_shard_in_mixed_two_leg_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A 2-leg exposed group halts only the owned leg's shard, not its sibling.

    Given: a broken, filled group with one leg on an owned shard and one on a
        non-owned shard for this 2-instance coordinator,
    When: a scan cycle runs,
    Then: the durable halt is inserted (global) and only the owned shard is
        halted in memory, so each coordinator mirrors exactly its own legs.
    """
    ownership = ShardOwnership(instance_id=0, instance_count=2)
    owned = next(shard for shard in (_BTC_SHARD, _ETH_SHARD) if ownership.owns(shard))
    not_owned = next(shard for shard in (_BTC_SHARD, _ETH_SHARD) if not ownership.owns(shard))
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=owned,
        command_public_id=None,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=not_owned,
        command_public_id=None,
        filled_signed_qty=0.0,
    )
    await _scanner(_repo, instance_count=2, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert trade_service.is_halted(owned) is True
    assert trade_service.is_halted(not_owned) is False


async def test_sweep_halts_is_idempotent_across_cycles(
    _repo: SQLAlchemyRepository,
) -> None:
    """Re-scanning the same exposed group leaves exactly one active halt.

    Given: a broken, filled group already halted by a prior scan,
    When: a second scan cycle runs,
    Then: the active-unique scope admits no duplicate (exactly one active halt)
        and the owned shard stays halted, so racing/repeated scans converge.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        filled_signed_qty=1.0,
    )
    scanner = _scanner(_repo, trade_service=trade_service)
    await scanner._scan_cycle(_T0)
    await scanner._scan_cycle(_T1)
    async with _repo.session() as session:
        active = (
            (
                await session.execute(
                    select(PairedExecutionHalt).where(*where_active(PairedExecutionHalt, _T1))
                )
            )
            .scalars()
            .all()
        )
    assert len(list(active)) == 1
    assert trade_service.is_halted(_BTC_SHARD) is True


async def _cancel_commands(repo: SQLAlchemyRepository, correlation_id: str) -> list[TradeCommand]:
    """Return active cancel TradeCommands for a group's correlation id."""
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand).where(
                TradeCommand.correlation_id == correlation_id,
                TradeCommand.command_type == "cancel",
                *where_active(TradeCommand, _FUTURE),
            )
        )
        return list(result.scalars().all())


def _cancel_claim_row(
    idempotency_key: str,
    *,
    supersedes_command_id: str | None = "cmd-0",
) -> TradeCommandInsertRow:
    """Build one exact paired-execution compensation cancel row."""
    return cast(
        TradeCommandInsertRow,
        {
            "command_type": "cancel",
            "shard_key": _BTC_SHARD,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "pairs-alpha",
            "client_order_id": "cmd-0",
            "venue_client_id": "cmd-0",
            "side": "buy",
            "order_type": "market",
            "quantity": 1.0,
            "price": None,
            "reduce_only": False,
            "status": "created",
            "created_at": _T0,
            "correlation_id": _GROUP_ID,
            "session_id": _SESSION,
            "sequence_id": 1,
            "timestamp": _T0,
            "idempotency_key": idempotency_key,
            "supersedes_command_id": supersedes_command_id,
            "wallet_public_id": _WALLET,
            "operator_public_id": _OPERATOR,
            "source_surface": "strategy",
        },
    )


async def test_insert_paired_compensation_command_is_idempotent(
    _repo: SQLAlchemyRepository,
) -> None:
    """Re-inserting the same idempotency_key returns None without a duplicate row.

    Given: a compensation command inserted with an idempotency_key,
    When: a second insert uses the same idempotency_key,
    Then: the first returns a public_id and the second returns None, leaving a
        single active row — the active-unique index dedups re-emission.
    """
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row = _cancel_claim_row(f"paired:{_GROUP_ID}:leg-0:cancel")
    first = await _repo.insert_paired_compensation_command(row)
    second = await _repo.insert_paired_compensation_command(row)
    assert first is not None
    assert second is None
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 1

    conflicting = cast(TradeCommandInsertRow, {**row, "strategy_id": "other-strategy"})
    with pytest.raises(ValueError, match="different command intent"):
        await _repo.insert_paired_compensation_command(conflicting)


@pytest.mark.parametrize(
    ("supersedes_command_id", "expected"),
    [
        (None, "requires a supersedes_command_id"),
        ("missing-command", "requires a current superseded command"),
    ],
)
async def test_insert_paired_compensation_command_requires_current_original(
    _repo: SQLAlchemyRepository,
    supersedes_command_id: str | None,
    expected: str,
) -> None:
    """A compensation must name one present current original command.

    Given: A cancel with an absent or unresolved superseded command identity,
    When: the repository validates the compensation,
    Then: it rejects the row before any insert.
    """
    row = _cancel_claim_row(
        f"paired:{_GROUP_ID}:leg-0:cancel:{supersedes_command_id}",
        supersedes_command_id=supersedes_command_id,
    )

    with pytest.raises(ValueError, match=expected):
        await _repo.insert_paired_compensation_command(row)


async def test_insert_paired_compensation_command_rejects_cross_lineage_cancel(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensation cannot cross the original command's durable lineage.

    Given: An original command and an otherwise exact cancel naming another operator,
    When: compensation validation runs,
    Then: the lineage mismatch is rejected before insert.
    """
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row = cast(
        TradeCommandInsertRow,
        {
            **_cancel_claim_row(f"paired:{_GROUP_ID}:leg-0:cancel"),
            "operator_public_id": _OTHER_OPERATOR,
        },
    )

    with pytest.raises(ValueError, match="does not match the superseded original command lineage"):
        await _repo.insert_paired_compensation_command(row)


async def test_insert_paired_compensation_command_rejects_wrong_cancel_cid(
    _repo: SQLAlchemyRepository,
) -> None:
    """A cancel cannot target a client id other than its superseded original.

    Given: an original command and a compensation cancel with another client id,
    When: the repository validates the compensation insert,
    Then: it rejects the cancel as semantically unrelated to the original.
    """
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row = cast(
        TradeCommandInsertRow,
        {
            "command_type": "cancel",
            "shard_key": _BTC_SHARD,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "pairs-alpha",
            "client_order_id": "wrong-cid",
            "venue_client_id": "wrong-cid",
            "side": "buy",
            "order_type": "market",
            "quantity": 1.0,
            "price": None,
            "reduce_only": False,
            "status": "created",
            "created_at": _T0,
            "correlation_id": _GROUP_ID,
            "session_id": _SESSION,
            "sequence_id": 1,
            "timestamp": _T0,
            "idempotency_key": f"paired:{_GROUP_ID}:leg-0:cancel",
            "supersedes_command_id": "cmd-0",
            "wallet_public_id": _WALLET,
            "operator_public_id": _OPERATOR,
            "source_surface": "strategy",
        },
    )

    with pytest.raises(ValueError, match="exact cancel"):
        await _repo.insert_paired_compensation_command(row)


async def test_sweep_compensating_cancels_live_original_and_compensates_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A broken group's owned leg with a live original is cancelled at the venue.

    Given: a broken group with an owned leg bound to a DISPATCHED (live) command,
    When: a scan cycle runs,
    Then: the group moves to compensating, an idempotent venue cancel command is
        emitted for the original order (supersedes the original, reduce_only
        False), and the outbox is notified so the cancel dispatches promptly.
    """
    outbox = MagicMock()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _scanner(_repo, outbox=outbox)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPENSATING.value
    cancels = await _cancel_commands(_repo, _GROUP_ID)
    assert len(cancels) == 1
    assert cancels[0].client_order_id == "cmd-0"
    assert cancels[0].supersedes_command_id == "cmd-0"
    assert cancels[0].reduce_only is False
    outbox.notify.assert_called()


async def test_sweep_compensating_skips_non_live_original(_repo: SQLAlchemyRepository) -> None:
    """A broken group's leg whose original is not live emits no venue cancel.

    Given: a broken group with an owned leg bound to a CREATED (held, never
        dispatched) command,
    When: a scan cycle runs,
    Then: no cancel command is emitted by the compensation sweep — the held
        command is cancelled-as-a-row by the broken sweep, never sent to the
        venue — and with the leg then cancelled at zero exposure the fully
        resolved group COMPLETES the same cycle (the settled-completion
        check) rather than lingering broken forever.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(
        _repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="created"
    )
    await _insert_settled_sibling(_repo, group_public_id=_GROUP_ID)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPLETED.value


async def test_sweep_compensating_is_idempotent_across_cycles(
    _repo: SQLAlchemyRepository,
) -> None:
    """Re-running the compensation sweep emits exactly one cancel per live leg.

    Given: a broken group with an owned leg bound to a live command,
    When: two scan cycles run,
    Then: only one venue cancel command exists — the idempotency_key dedups the
        second cycle's emission.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    scanner = _scanner(_repo)
    await scanner._scan_cycle(_T0)
    await scanner._scan_cycle(_T1)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 1


async def test_sweep_compensating_skips_non_owned_leg(_repo: SQLAlchemyRepository) -> None:
    """A non-owned leg's live original is not cancelled by this coordinator.

    Given: a broken group whose only live leg is on a foreign shard,
    When: a scan cycle runs on an instance that does not own that shard,
    Then: no cancel command is emitted (a sibling coordinator owns it).
    """
    foreign_shard = "kraken.FOREIGN.live"
    hash_val = ShardOwnership._hash(foreign_shard)
    owner_id = 1 - (hash_val % 2)
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="FOREIGN",
        shard_key=foreign_shard,
        command_public_id="cmd-0",
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=foreign_shard,
        status="dispatched",
    )
    scanner = PairedExecutionGuardScanner(
        repository=_repo,
        ownership=ShardOwnership(instance_id=owner_id, instance_count=2),
        trade_service=TradeService(),
        interval_seconds=0.01,
    )
    await scanner._scan_cycle(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0


async def test_sweep_compensating_skips_already_handled_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A leg already compensating is not re-cancelled by the compensation sweep.

    Given: a compensating group whose owned leg is already in compensating status
        but still bound to a (stale) live command,
    When: a scan cycle runs,
    Then: no new cancel command is emitted — a claimed leg is skipped.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0


async def test_sweep_compensating_skips_sequential_handoff(_repo: SQLAlchemyRepository) -> None:
    """A sequential_handoff group is left untouched by the compensation sweep.

    Given: a broken sequential_handoff group with a live owned leg,
    When: a scan cycle runs,
    Then: no cancel is emitted and it stays broken (sweep is simultaneous-only).
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_ID,
        status=PairedExecutionGroupStatusEnum.BROKEN.value,
        policy=PairedExecutionPolicyEnum.SEQUENTIAL_HANDOFF.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0


async def test_sweep_broken_leaves_pending_leg_with_live_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A PENDING leg whose original already dispatched is NOT force-cancelled.

    Given: a broken group with a PENDING owned leg bound to a DISPATCHED (live)
        command,
    When: a scan cycle runs,
    Then: the broken sweep leaves the leg PENDING (its venue order may still be
        live), so a late fill stays projectable; the compensation sweep cancels
        the original at the venue instead.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.PENDING.value,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _scanner(_repo)._scan_cycle(_T0)
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.PENDING.value


async def test_sweep_compensating_skips_filled_leg_with_live_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A FILLED leg is not cancelled even if its command still reads dispatched.

    Given: a broken group with an owned FILLED leg whose original command status
        is still ``dispatched`` (venue terminals project onto the leg, not back
        onto the command),
    When: a scan cycle runs,
    Then: no venue cancel is emitted — the original already filled, so the leg
        status (terminal) overrides the stale command status.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0


async def test_insert_paired_compensation_command_requires_idempotency_key(
    _repo: SQLAlchemyRepository,
) -> None:
    """A compensation command insert without an idempotency_key is rejected.

    Given: a compensation command row with no idempotency_key,
    When: insert_paired_compensation_command runs,
    Then: it raises ValueError before insert — a null key would make the
        IntegrityError re-check match unrelated null-key commands and swallow a
        real constraint failure.
    """
    row: dict[str, object] = {
        "command_type": "cancel",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "pairs-alpha",
        "client_order_id": "orig-1",
        "venue_client_id": "orig-1",
        "side": "buy",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": False,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_ID,
        "session_id": _SESSION,
        "sequence_id": 1,
        "timestamp": _T0,
        "supersedes_command_id": "cmd-0",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    keyless_command_row = cast(Any, row)

    with pytest.raises(ValueError, match="non-empty idempotency_key"):
        await _repo.insert_paired_compensation_command(keyless_command_row)


async def test_sweep_broken_cleans_held_leg_of_compensating_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A held-command leg of a COMPENSATING group is still cleaned up.

    Given: a group already moved to compensating (e.g. by a sibling owner that
        saw a live original on its shard) with an owned leg bound to a held
        ``created`` command,
    When: a scan cycle runs,
    Then: the broken sweep — which now covers compensating groups — cancels the
        held command and terminalizes the never-dispatched leg, so a sibling's
        held leg never lingers pending after another owner flipped the group.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.PENDING.value,
    )
    await _insert_command(
        _repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="created"
    )
    await _scanner(_repo)._scan_cycle(_T0)
    assert await _command_status(_repo, "cmd-0") == "cancelled"
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.CANCELLED.value


async def test_armed_group_breaks_when_command_folded_terminal(
    _repo: SQLAlchemyRepository,
) -> None:
    """An ARMED group breaks the cycle its original folds durably terminal.

    Given: an armed group (deadline far in the future) with one FILLED
        sibling and one WORKING leg whose original command the P2-4 fold
        advanced to ``cancelled`` (live leg projection missed),
    When: the armed sweep runs,
    Then: the stuck leg is projected CANCELLED and the group breaks NOW
        with the leg-terminal reason — not at fill_deadline.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.ARMED.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_command(
        _repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="filled"
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_ETH_SHARD, status="cancelled"
    )
    await _scanner(_repo)._sweep_armed(_T0)
    groups = await _repo.list_active_paired_execution_groups(
        [PairedExecutionGroupStatusEnum.BROKEN.value], _FUTURE
    )
    assert [group["public_id"] for group in groups] == [_GROUP_ID]
    assert groups[0]["failure_reason"] == "leg terminal before fill"
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    statuses = {leg["public_id"]: leg["status"] for leg in legs}
    assert statuses["leg-1"] == PairedExecutionLegStatusEnum.CANCELLED.value
    assert statuses["leg-0"] == PairedExecutionLegStatusEnum.FILLED.value


async def test_armed_group_with_live_commands_stays_armed(
    _repo: SQLAlchemyRepository,
) -> None:
    """Live originals never trigger the armed durable-terminal projection.

    Given: an armed group whose legs bind commands still ``dispatched``
        and ``accepted`` (venue-live),
    When: the armed sweep runs,
    Then: no leg is touched and the group stays armed.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.ARMED.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_ETH_SHARD, status="accepted"
    )
    await _scanner(_repo)._sweep_armed(_T0)
    groups = await _repo.list_active_paired_execution_groups(
        [PairedExecutionGroupStatusEnum.ARMED.value], _FUTURE
    )
    assert [group["public_id"] for group in groups] == [_GROUP_ID]
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert {leg["status"] for leg in legs} == {
        PairedExecutionLegStatusEnum.WORKING.value,
        PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
    }


async def test_armed_projection_skips_commandless_and_terminal_legs(
    _repo: SQLAlchemyRepository,
) -> None:
    """Command-less and already-terminal legs are outside the projection.

    Given: an armed group with a WORKING leg that has no command bound and
        a FILLED leg (not cancel-eligible) bound to a cancelled command,
    When: the durable-terminal projection runs,
    Then: neither leg is terminalized — there is nothing durable to
        project for the first, and fills own the second.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.ARMED.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-1",
        group_public_id=_GROUP_ID,
        leg_index=1,
        instrument="ETH-USD",
        shard_key=_ETH_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_ETH_SHARD, status="cancelled"
    )
    moved = await _scanner(_repo)._project_durable_terminals_onto_legs(
        await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE), _T0
    )
    assert moved is False
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    statuses = {leg["public_id"]: leg["status"] for leg in legs}
    assert statuses["leg-0"] == PairedExecutionLegStatusEnum.WORKING.value
    assert statuses["leg-1"] == PairedExecutionLegStatusEnum.FILLED.value


async def test_armed_projection_skips_foreign_shard_leg(
    _repo: SQLAlchemyRepository,
) -> None:
    """A foreign-shard leg is left to its owning instance.

    Given: a WORKING leg on a shard owned by the OTHER instance, bound to
        a durably-cancelled command,
    When: this instance's durable-terminal projection runs,
    Then: the leg is untouched.
    """
    foreign_owner = ShardOwnership._hash(_BTC_SHARD) % 2
    scanner = PairedExecutionGuardScanner(
        repository=_repo,
        ownership=ShardOwnership(instance_id=(foreign_owner + 1) % 2, instance_count=2),
        trade_service=TradeService(),
        interval_seconds=0.01,
        outbox=None,
    )
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.ARMED.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_command(
        _repo, public_id="cmd-0", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="cancelled"
    )
    moved = await scanner._project_durable_terminals_onto_legs(
        await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE), _T0
    )
    assert moved is False
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.WORKING.value


async def test_cancel_eligible_leg_with_durably_cancelled_command_terminalizes(
    _repo: SQLAlchemyRepository,
) -> None:
    """A durably-terminal command projects its terminal onto a stuck leg.

    Given: a broken group with an owned PARTIALLY_FILLED leg whose original
        command the P2-4 lifecycle fold already advanced to ``cancelled``
        (venue terminal recorded durably while the live leg projection was
        missed),
    When: the compensation sweep runs,
    Then: no futile venue cancel is emitted and the leg is CAS'd to
        CANCELLED, so the next sweep can flatten its residual exposure.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        filled_signed_qty=0.4,
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="cancelled"
    )
    await _scanner(_repo)._sweep_compensating(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.CANCELLED.value
    assert legs[0]["filled_signed_qty"] == 0.4


async def test_cancel_eligible_leg_with_failed_command_maps_to_rejected(
    _repo: SQLAlchemyRepository,
) -> None:
    """A FAILED (infra-terminal) command projects the leg to REJECTED.

    Given: a broken group with an owned WORKING leg whose command is
        durably ``failed`` (e.g. breaker-open disposition),
    When: the compensation sweep runs,
    Then: the leg is CAS'd to REJECTED and no venue cancel is emitted.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.WORKING.value,
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="failed"
    )
    await _scanner(_repo)._sweep_compensating(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.REJECTED.value


async def test_cancel_eligible_leg_with_filled_command_is_left_to_fill_projection(
    _repo: SQLAlchemyRepository,
) -> None:
    """A FILLED command never short-circuits the leg's fill projection.

    Given: a broken group with an owned PARTIALLY_FILLED leg whose command
        the fold advanced to ``filled`` (fill projection lagging),
    When: the compensation sweep runs,
    Then: the leg keeps its status (fill reprojection owns fills) and no
        venue cancel is emitted.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value,
        filled_signed_qty=0.4,
    )
    await _insert_command(
        _repo, public_id="cmd-1", correlation_id=_GROUP_ID, shard_key=_BTC_SHARD, status="filled"
    )
    await _scanner(_repo)._sweep_compensating(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value


async def test_terminalize_leg_lost_cas_is_clean_skip(
    _repo: SQLAlchemyRepository,
) -> None:
    """A stale leg snapshot loses the CAS without side effects.

    Given: a leg whose DB status moved (FILLED) after the sweep snapshot
        captured it as PARTIALLY_FILLED,
    When: _terminalize_leg_from_durable_command runs with the stale row,
    Then: the CAS loses and the leg keeps its current status.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-1",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    stale_leg = dict(legs[0])
    stale_leg["status"] = PairedExecutionLegStatusEnum.PARTIALLY_FILLED.value
    await _scanner(_repo)._terminalize_leg_from_durable_command(
        cast(Any, stale_leg), "cancelled", _T0
    )
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value


async def test_cancel_live_original_noop_for_leg_without_command(
    _repo: SQLAlchemyRepository,
) -> None:
    """A cancel-eligible leg with no bound command emits no venue cancel.

    Given: a broken group with an owned PENDING leg that has no command_public_id,
    When: the compensation sweep runs directly (so the broken sweep does not
        terminalize it first),
    Then: _cancel_live_original returns early — there is no original order to
        cancel.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.PENDING.value,
    )
    await _scanner(_repo)._sweep_compensating(_T0)
    assert len(await _cancel_commands(_repo, _GROUP_ID)) == 0


async def test_insert_paired_compensation_command_reraises_other_integrity_error(
    _repo: SQLAlchemyRepository,
) -> None:
    """A non-idempotency integrity failure is re-raised, not swallowed.

    Given: a compensation row carrying a valid (non-colliding) idempotency_key but
        omitting a NOT NULL column (strategy_id),
    When: insert_paired_compensation_command runs,
    Then: the IntegrityError propagates — the dedup re-check finds no active row
        for the key, so the failure is surfaced rather than silently dropped.
    """
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row: dict[str, object] = {
        "command_type": "cancel",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "client_order_id": "cmd-0",
        "venue_client_id": "cmd-0",
        "side": "buy",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": False,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_ID,
        "session_id": _SESSION,
        "sequence_id": 1,
        "timestamp": _T0,
        "idempotency_key": f"paired:{_GROUP_ID}:leg-0:cancel",
        "supersedes_command_id": "cmd-0",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    not_null_breach_command_row = cast(Any, row)

    with pytest.raises(IntegrityError):
        await _repo.insert_paired_compensation_command(not_null_breach_command_row)


async def _flatten_commands(repo: SQLAlchemyRepository, correlation_id: str) -> list[TradeCommand]:
    """Return active reduce-only flatten TradeCommands for a group."""
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand).where(
                TradeCommand.correlation_id == correlation_id,
                TradeCommand.reduce_only.is_(True),
                *where_active(TradeCommand, _FUTURE),
            )
        )
        return list(result.scalars().all())


def _stub_instrument_lookups(
    monkeypatch: pytest.MonkeyPatch,
    repo: SQLAlchemyRepository,
    *,
    instrument_public_id: str | None = "inst-btc",
    supports_reduce_only: bool = True,
    lot_size: float | None = 0.1,
    min_order_size: float | None = 0.1,
    spec_present: bool = True,
) -> None:
    """Stub the scanner's instrument resolution / capability / spec reads."""
    monkeypatch.setattr(
        repo,
        "get_instrument_public_id_by_symbol",
        AsyncMock(return_value=instrument_public_id),
    )
    monkeypatch.setattr(
        repo,
        "get_instrument_capabilities",
        AsyncMock(return_value=[cast(Any, {"supports_reduce_only": supports_reduce_only})]),
    )
    spec = (
        cast(Any, {"lot_size": lot_size, "tick_size": 0.01, "min_order_size": min_order_size})
        if spec_present
        else None
    )
    monkeypatch.setattr(repo, "get_instrument_spec", AsyncMock(return_value=spec))


async def test_claim_leg_and_insert_flatten_command_claims_and_inserts(
    _repo: SQLAlchemyRepository,
) -> None:
    """The atomic claim moves the leg to compensating and inserts the flatten.

    Given: an active filled leg,
    When: claim_leg_and_insert_flatten_command runs,
    Then: the leg becomes compensating with a bumped compensation_seq (filled qty
        preserved) and a reduce-only flatten command is inserted, both in one
        transaction.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    command_row: dict[str, object] = {
        "command_type": "submit",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "pairs-alpha",
        "client_order_id": "flatten-1",
        "venue_client_id": "flatten-1",
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": True,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_ID,
        "session_id": _SESSION,
        "sequence_id": 2,
        "timestamp": _T0,
        "idempotency_key": f"paired:{_GROUP_ID}:leg-0:flatten:1",
        "supersedes_command_id": "cmd-0",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    inserted = await _repo.claim_leg_and_insert_flatten_command(
        leg_public_id="leg-0",
        expected_status=PairedExecutionLegStatusEnum.FILLED.value,
        new_compensation_seq=1,
        command_row=cast(Any, command_row),
        bus_time=_T1,
        session_id=_SESSION,
        sequence_id=3,
    )
    assert inserted is not None
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.COMPENSATING.value
    assert legs[0]["compensation_seq"] == 1
    assert legs[0]["filled_signed_qty"] == 1.0
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 1
    dispatchable = await _repo.get_undispatched_commands(_FUTURE)
    assert [row["public_id"] for row in dispatchable] == [inserted]


async def test_claim_leg_and_insert_flatten_command_status_mismatch_is_noop(
    _repo: SQLAlchemyRepository,
) -> None:
    """A leg whose status changed since it was observed is not claimed.

    Given: an active leg in compensating status,
    When: claim runs with expected_status filled (stale observation),
    Then: it returns None and inserts no flatten — the optimistic CAS lost.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
        filled_signed_qty=1.0,
    )
    command_row: dict[str, object] = {
        "command_type": "submit",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "pairs-alpha",
        "client_order_id": "flatten-1",
        "venue_client_id": "flatten-1",
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": True,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_ID,
        "session_id": _SESSION,
        "sequence_id": 2,
        "timestamp": _T0,
        "idempotency_key": f"paired:{_GROUP_ID}:leg-0:flatten:1",
        "supersedes_command_id": "cmd-0",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    inserted = await _repo.claim_leg_and_insert_flatten_command(
        leg_public_id="leg-0",
        expected_status=PairedExecutionLegStatusEnum.FILLED.value,
        new_compensation_seq=1,
        command_row=cast(Any, command_row),
        bus_time=_T1,
        session_id=_SESSION,
        sequence_id=3,
    )
    assert inserted is None
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0


async def test_claim_leg_and_insert_flatten_command_requires_idempotency_key(
    _repo: SQLAlchemyRepository,
) -> None:
    """The flatten claim rejects a command row without an idempotency_key.

    Given: a flatten command row whose idempotency_key is None,
    When: claim_leg_and_insert_flatten_command runs,
    Then: it raises ValueError before touching the leg — the idempotent dedup
        requires a concrete key.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    keyless_flatten_row = cast(Any, {"idempotency_key": None})

    with pytest.raises(ValueError, match="non-empty idempotency_key"):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=1,
            command_row=keyless_flatten_row,
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )


@pytest.mark.parametrize("compensation_seq", [0, True], ids=["zero", "boolean"])
async def test_claim_leg_and_insert_flatten_command_requires_positive_integer_sequence(
    _repo: SQLAlchemyRepository,
    compensation_seq: object,
) -> None:
    """A flatten claim requires a genuine positive compensation sequence.

    Given: A keyed flatten request with zero or boolean compensation sequence,
    When: the atomic claim is requested,
    Then: validation rejects it before reading or mutating a leg.
    """
    with pytest.raises(ValueError, match="positive compensation_seq"):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=cast(Any, compensation_seq),
            command_row=cast(
                TradeCommandInsertRow,
                {"idempotency_key": f"flatten-seq-{compensation_seq}"},
            ),
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )


async def _seed_flatten_leg(
    repo: SQLAlchemyRepository,
    *,
    filled_signed_qty: float = 1.0,
    status: str = "filled",
    group_status: str = "broken",
) -> None:
    """Insert a broken group with one owned terminal exposed leg.

    The flatten side is derived from the SIGNED open qty, not the leg side, so a
    net-short leg is produced simply with a negative ``filled_signed_qty``.
    """
    await _insert_group(repo, public_id=_GROUP_ID, status=group_status)
    await _insert_leg(
        repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=status,
        filled_signed_qty=filled_signed_qty,
    )
    await _insert_command(
        repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    await _insert_settled_sibling(repo, group_public_id=_GROUP_ID)


async def test_sweep_compensating_flattens_terminal_long_leg(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filled long leg of a broken group is flattened with a reduce-only sell.

    Given: a broken group with an owned filled (net long) leg and a reduce-only
        capable instrument,
    When: a scan cycle runs,
    Then: the group moves to compensating, the leg is claimed (compensating), and
        a reduce-only MARKET sell flatten command for the open qty is emitted.
    """
    outbox = MagicMock()
    _stub_instrument_lookups(monkeypatch, _repo)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0)
    await _scanner(_repo, outbox=outbox)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPENSATING.value
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.COMPENSATING.value
    flattens = await _flatten_commands(_repo, _GROUP_ID)
    assert len(flattens) == 1
    assert flattens[0].side == "sell"
    assert flattens[0].reduce_only is True
    assert flattens[0].supersedes_command_id == "cmd-0"
    outbox.notify.assert_called()


async def test_sweep_compensating_flattens_short_leg_with_buy(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A net-short leg is flattened with a reduce-only buy (sign-based side).

    Given: a broken group with an owned net-short leg (negative open qty) on a
        reduce-only capable instrument,
    When: a scan cycle runs,
    Then: a reduce-only MARKET buy flatten is emitted — the flatten side follows
        the signed open qty, not the leg side.
    """
    _stub_instrument_lookups(monkeypatch, _repo)
    await _seed_flatten_leg(_repo, filled_signed_qty=-1.0)
    await _scanner(_repo)._scan_cycle(_T0)
    flattens = await _flatten_commands(_repo, _GROUP_ID)
    assert len(flattens) == 1
    assert flattens[0].side == "buy"


async def test_sweep_compensating_escalates_when_no_reduce_only(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An instrument without reduce-only support escalates leg and group to manual.

    Given: a filled exposed leg on an instrument that does not support reduce-only,
    When: a scan cycle runs,
    Then: no flatten is emitted and both the leg and group become
        manual_intervention — never an order that could open fresh exposure.
    """
    _stub_instrument_lookups(monkeypatch, _repo, supports_reduce_only=False)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value


async def test_sweep_compensating_escalates_on_subunit_dust(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An open qty that rounds below one lot escalates to manual (no dust order).

    Given: a filled exposed leg whose open qty is smaller than the instrument lot
        size,
    When: a scan cycle runs,
    Then: no flatten is emitted and the group escalates to manual_intervention —
        a sub-lot residual cannot be flattened without over-shooting into
        opposite exposure.
    """
    _stub_instrument_lookups(monkeypatch, _repo, lot_size=1.0, min_order_size=1.0)
    await _seed_flatten_leg(_repo, filled_signed_qty=0.3)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value


async def test_sweep_compensating_escalates_when_instrument_unresolved(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unresolvable instrument escalates to manual rather than flatten blind.

    Given: a filled exposed leg whose instrument cannot be resolved to a public
        id,
    When: a scan cycle runs,
    Then: no flatten is emitted and the group escalates to manual_intervention —
        without an instrument the capability and lot size are unknown.
    """
    _stub_instrument_lookups(monkeypatch, _repo, instrument_public_id=None)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value


async def test_sweep_compensating_escalates_when_spec_missing(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing instrument spec escalates to manual (cannot lot-round safely).

    Given: a filled exposed leg on a reduce-only capable instrument with NO spec
        row, in a group already moved to compensating by a sibling,
    When: a scan cycle runs,
    Then: no flatten is emitted and the group escalates to manual_intervention
        (the compensating -> manual transition, since the broken -> manual CAS
        finds no broken row) — the lot size needed to round the order is unknown.
    """
    _stub_instrument_lookups(monkeypatch, _repo, spec_present=False)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0, group_status="compensating")
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value


async def test_sweep_compensating_skips_terminal_leg_without_exposure(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cancelled leg that never filled emits no flatten and the group completes.

    Given: a broken group with an owned cancelled leg that carries zero fill,
    When: a scan cycle runs,
    Then: no flatten is emitted (there is no exposure to compensate) and the
        fully settled group COMPLETES the same cycle (the settled-completion
        check) instead of lingering broken.
    """
    _stub_instrument_lookups(monkeypatch, _repo)
    await _seed_flatten_leg(_repo, status="cancelled", filled_signed_qty=0.0)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPLETED.value


async def test_sweep_compensating_flatten_is_idempotent_across_cycles(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Re-running the sweep emits exactly one flatten per compensation round.

    Given: a broken group with an owned filled exposed leg,
    When: two scan cycles run,
    Then: exactly one reduce-only flatten command exists — the first cycle claims
        the leg (compensating) so the second cycle no longer sees it as
        flatten-eligible.
    """
    _stub_instrument_lookups(monkeypatch, _repo)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0)
    scanner = _scanner(_repo)
    await scanner._scan_cycle(_T0)
    await scanner._scan_cycle(_T1)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 1


async def test_sweep_halts_halts_manual_intervention_group(
    _repo: SQLAlchemyRepository,
) -> None:
    """A manual_intervention group with exposure is halted and mirrored.

    Given: a manual_intervention group with an owned filled leg,
    When: a scan cycle runs,
    Then: a durable halt is projected and the owned shard is mirrored — a leg
        that could not be auto-flattened stays halted until an operator acts.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value,
        filled_signed_qty=1.0,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    halt = await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY)
    assert halt is not None
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_sweep_compensating_escalates_on_nonpositive_lot_size(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A spec with a non-positive lot size escalates to manual, never a raw order.

    Given: a filled exposed leg whose instrument spec reports lot_size 0,
    When: a scan cycle runs,
    Then: no flatten is emitted and the group escalates to manual_intervention —
        round_down_to_step would otherwise pass the UNROUNDED qty through, so a
        non-positive lot size must escalate rather than emit a live MARKET order.
    """
    _stub_instrument_lookups(monkeypatch, _repo, lot_size=0.0, min_order_size=None)
    await _seed_flatten_leg(_repo, filled_signed_qty=1.0)
    await _scanner(_repo)._scan_cycle(_T0)
    assert len(await _flatten_commands(_repo, _GROUP_ID)) == 0
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value


async def test_escalate_to_manual_skips_group_when_leg_already_claimed(
    _repo: SQLAlchemyRepository,
) -> None:
    """The group is not forced to manual when another instance already claimed the leg.

    Given: a compensating group whose leg has already been claimed (compensating)
        by a concurrent coordinator's flatten, but a stale snapshot still reports
        the leg as filled,
    When: _escalate_to_manual runs on the stale snapshot,
    Then: the leg CAS fails (status no longer filled) and the group is left
        compensating — the in-flight flatten is not overridden by a false manual.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
        filled_signed_qty=1.0,
    )
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert group is not None
    stale_leg = dict(legs[0])
    stale_leg["status"] = PairedExecutionLegStatusEnum.FILLED.value
    await _scanner(_repo)._escalate_to_manual(cast(Any, group), cast(Any, stale_leg), _T0)
    refreshed = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert refreshed is not None
    assert refreshed["status"] == PairedExecutionGroupStatusEnum.COMPENSATING.value
    refreshed_legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert refreshed_legs[0]["status"] == PairedExecutionLegStatusEnum.COMPENSATING.value


async def test_escalate_to_manual_noop_when_group_already_manual(
    _repo: SQLAlchemyRepository,
) -> None:
    """Escalating a leg whose group is already manual leaves the group manual.

    Given: a group already in manual_intervention with an owned filled leg,
    When: _escalate_to_manual runs (the leg CAS wins, but both group CAS attempts
        find no broken / compensating row),
    Then: the leg becomes manual_intervention and the group stays
        manual_intervention — the group CAS loop completes without a transition.
    """
    await _insert_group(
        _repo, public_id=_GROUP_ID, status=PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    group = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert group is not None
    await _scanner(_repo)._escalate_to_manual(cast(Any, group), cast(Any, legs[0]), _T0)
    refreshed = await _repo.get_paired_execution_group(_GROUP_ID, _FUTURE)
    assert refreshed is not None
    assert refreshed["status"] == PairedExecutionGroupStatusEnum.MANUAL_INTERVENTION.value
    refreshed_legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert refreshed_legs[0]["status"] == PairedExecutionLegStatusEnum.MANUAL_INTERVENTION.value


def _flatten_claim_row(
    idempotency_key: str | None, *, omit_side: bool = False
) -> dict[str, object]:
    """Build a flatten command row for the claim DAL (optionally malformed)."""
    row: dict[str, object] = {
        "command_type": "submit",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "pairs-alpha",
        "client_order_id": "flatten-x",
        "venue_client_id": "flatten-x",
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": True,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_ID,
        "session_id": _SESSION,
        "sequence_id": 2,
        "timestamp": _T0,
        "idempotency_key": idempotency_key,
        "supersedes_command_id": "cmd-0",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    if omit_side:
        del row["side"]
    return row


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("side", "buy"),
        ("quantity", 2.0),
        ("client_order_id", "cmd-0"),
        ("reduce_only", False),
        ("price", float("nan")),
    ],
)
async def test_flatten_claim_rejects_non_flatten_semantics(
    _repo: SQLAlchemyRepository,
    field: str,
    value: object,
) -> None:
    """The atomic claim refuses wrong-side, oversized, reused, or non-reduce intent.

    Given: a filled leg and a malformed flatten command variant,
    When: the repository attempts the atomic flatten claim,
    Then: it rejects the command before changing the leg or inserting it.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row = _flatten_claim_row(f"paired:{_GROUP_ID}:leg-0:flatten:1")
    row[field] = value
    if field == "client_order_id":
        row["venue_client_id"] = value

    with pytest.raises(ValueError, match="exact fresh reduce-only market flatten"):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=1,
            command_row=cast(Any, row),
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )

    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value


@pytest.mark.parametrize(
    ("row_override", "compensation_seq", "expected"),
    [
        (
            {"supersedes_command_id": "cmd-other"},
            1,
            "does not match the claimed leg",
        ),
        (
            {"operator_public_id": _OTHER_OPERATOR},
            1,
            "does not match its original command lineage",
        ),
        ({}, 2, "compensation_seq must advance by one"),
    ],
    ids=["wrong-original", "cross-lineage", "sequence-gap"],
)
async def test_flatten_claim_rejects_invalid_leg_binding(
    _repo: SQLAlchemyRepository,
    row_override: dict[str, object],
    compensation_seq: int,
    expected: str,
) -> None:
    """A flatten must bind exactly to the claimed leg, lineage, and next sequence.

    Given: A filled leg and a flatten violating one binding invariant,
    When: the repository attempts the atomic claim,
    Then: it rejects the request without changing the leg or inserting a flatten.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    row = cast(
        TradeCommandInsertRow,
        {
            **_flatten_claim_row(f"paired:{_GROUP_ID}:leg-0:flatten:{compensation_seq}"),
            **row_override,
        },
    )

    with pytest.raises(ValueError, match=expected):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=compensation_seq,
            command_row=row,
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )

    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value
    assert legs[0]["compensation_seq"] == 0
    assert await _flatten_commands(_repo, _GROUP_ID) == []


async def test_claim_leg_and_insert_flatten_command_rejects_wallet_mismatch(
    _repo: SQLAlchemyRepository,
) -> None:
    """A flatten cannot claim a leg owned by a different wallet.

    Given: a filled leg owned by one wallet and a flatten row naming another,
    When: the atomic claim runs,
    Then: it raises before mutation, leaving the leg filled and no command.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    command_row = cast(
        TradeCommandInsertRow,
        {
            **_flatten_claim_row(f"paired:{_GROUP_ID}:leg-0:flatten:1"),
            "wallet_public_id": _OTHER_WALLET,
        },
    )

    with pytest.raises(ValueError, match="does not match the claimed leg"):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=1,
            command_row=command_row,
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )

    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value
    assert legs[0]["compensation_seq"] == 0
    assert await _flatten_commands(_repo, _GROUP_ID) == []


async def test_claim_leg_and_insert_flatten_command_idempotency_collision_is_noop(
    _repo: SQLAlchemyRepository,
) -> None:
    """A flatten whose idempotency_key already exists is a no-op claim.

    Given: an active filled leg and a compensation command already holding the
        flatten idempotency_key,
    When: claim_leg_and_insert_flatten_command runs with that same key,
    Then: it returns None and rolls back the leg claim — the existing command
        wins, so no duplicate flatten and the leg stays filled.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    key = f"paired:{_GROUP_ID}:leg-0:flatten:1"
    async with _repo.session() as session:
        session.add(TradeCommand(**_flatten_claim_row(key)))
        await session.commit()
    inserted = await _repo.claim_leg_and_insert_flatten_command(
        leg_public_id="leg-0",
        expected_status=PairedExecutionLegStatusEnum.FILLED.value,
        new_compensation_seq=1,
        command_row=cast(Any, _flatten_claim_row(key)),
        bus_time=_T1,
        session_id=_SESSION,
        sequence_id=3,
    )
    assert inserted is None
    legs = await _repo.get_paired_execution_legs(_GROUP_ID, _FUTURE)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value

    conflicting = cast(
        TradeCommandInsertRow,
        {**_flatten_claim_row(key), "strategy_id": "other-strategy"},
    )
    with pytest.raises(ValueError, match="different command intent"):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=1,
            command_row=conflicting,
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )


async def test_claim_leg_and_insert_flatten_command_reraises_other_integrity_error(
    _repo: SQLAlchemyRepository,
) -> None:
    """A non-idempotency integrity failure in the flatten claim is re-raised.

    Given: an active filled leg and a flatten command row that omits a NOT NULL
        column (strategy_id) with a non-colliding idempotency_key,
    When: claim_leg_and_insert_flatten_command runs,
    Then: the IntegrityError propagates — the dedup re-check finds no active row
        for the key, so the failure is surfaced rather than silently dropped.
    """
    await _insert_leg(
        _repo,
        public_id="leg-0",
        group_public_id=_GROUP_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-0",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    await _insert_command(
        _repo,
        public_id="cmd-0",
        correlation_id=_GROUP_ID,
        shard_key=_BTC_SHARD,
    )
    not_null_breach_flatten_row = _flatten_claim_row(f"paired:{_GROUP_ID}:leg-0:flatten:1")
    del not_null_breach_flatten_row["strategy_id"]

    with pytest.raises(IntegrityError):
        await _repo.claim_leg_and_insert_flatten_command(
            leg_public_id="leg-0",
            expected_status=PairedExecutionLegStatusEnum.FILLED.value,
            new_compensation_seq=1,
            command_row=not_null_breach_flatten_row,
            bus_time=_T1,
            session_id=_SESSION,
            sequence_id=3,
        )


async def test_sweep_compensating_backstop_settles_durably_terminal_flatten(
    _repo: SQLAlchemyRepository,
) -> None:
    """The compensating sweep settles a leg whose flatten cancelled durably with no message.

    Given: an owned compensating leg (filled=+1, seq 1) whose current-seq flatten
        was cancelled at the venue — a durable order_terminal row exists but NO live
        trader terminal message ever fired (a WS cancel records but does not
        publish), so the live hook never settled it,
    When: the guard scanner runs a cycle,
    Then: the backstop reprojects the leg from venue_events, finds the current
        flatten terminal with residual exposure, and reopens the leg to FILLED so
        the next sweep re-flattens it — closing the durable-without-message gap.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_BS,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
    )
    await _insert_command(
        _repo,
        public_id="cmd-bs",
        correlation_id=_GROUP_BS,
        shard_key=_BTC_SHARD,
        status="dispatched",
    )
    await _insert_leg(
        _repo,
        public_id="leg-bs",
        group_public_id=_GROUP_BS,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-bs",
        status=PairedExecutionLegStatusEnum.FILLED.value,
        filled_signed_qty=1.0,
    )
    command_row: dict[str, object] = {
        "command_type": "submit",
        "shard_key": _BTC_SHARD,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "strategy_id": "pairs-alpha",
        "client_order_id": "flatten-bs",
        "venue_client_id": "flatten-bs",
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "reduce_only": True,
        "status": "created",
        "created_at": _T0,
        "correlation_id": _GROUP_BS,
        "session_id": _SESSION,
        "sequence_id": 2,
        "timestamp": _T0,
        "idempotency_key": f"paired:{_GROUP_BS}:leg-bs:flatten:1",
        "supersedes_command_id": "cmd-bs",
        "wallet_public_id": _WALLET,
        "operator_public_id": _OPERATOR,
        "source_surface": "strategy",
    }
    await _repo.claim_leg_and_insert_flatten_command(
        leg_public_id="leg-bs",
        expected_status=PairedExecutionLegStatusEnum.FILLED.value,
        new_compensation_seq=1,
        command_row=cast(Any, command_row),
        bus_time=_T1,
        session_id=_SESSION,
        sequence_id=3,
    )
    await _repo.insert_venue_event(
        cast(
            Any,
            {
                "event_type": "order_terminal",
                "shard_key": _BTC_SHARD,
                "wallet_public_id": _WALLET,
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "client_order_id": "flatten-bs",
                "exchange_order_id": "exch-flatten-bs",
                "side": "sell",
                "status": "cancelled",
                "fill_size": None,
                "cum_fill_size": None,
                "received_at": _T0,
                "session_id": _SESSION,
                "sequence_id": 1,
                "timestamp": _T0,
            },
        )
    )
    await _scanner(_repo)._scan_cycle(_FUTURE)
    legs = await _repo.get_current_paired_execution_legs(_GROUP_BS)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FILLED.value
    assert legs[0]["compensated_signed_qty"] == 0.0


async def test_sweep_compensating_leaves_a_settled_flattened_leg_untouched(
    _repo: SQLAlchemyRepository,
) -> None:
    """A settled flattened leg in a compensating group is not re-routed by the sweep.

    Given: a compensating group whose owned leg is already FLATTENED (compensation
        finished — neither cancel-eligible, flatten-eligible, nor compensating),
    When: the compensating sweep runs,
    Then: the leg falls through every routing branch untouched (no cancel, no
        flatten, no backstop reproject) and stays FLATTENED.
    """
    await _insert_group(
        _repo,
        public_id=_GROUP_FL,
        status=PairedExecutionGroupStatusEnum.COMPENSATING.value,
    )
    await _insert_leg(
        _repo,
        public_id="leg-fl",
        group_public_id=_GROUP_FL,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id="cmd-fl",
        status=PairedExecutionLegStatusEnum.FLATTENED.value,
        filled_signed_qty=1.0,
    )
    await _scanner(_repo)._sweep_compensating(_T0)
    legs = await _repo.get_current_paired_execution_legs(_GROUP_FL)
    assert legs[0]["status"] == PairedExecutionLegStatusEnum.FLATTENED.value


async def _insert_halt_row(
    repo: SQLAlchemyRepository,
    *,
    group_public_id: str,
    group_key: str = _GROUP_KEY,
) -> None:
    """Insert an active durable halt for the default wallet/strategy scope."""
    await repo.insert_paired_execution_halt(
        {
            "wallet_public_id": _WALLET,
            "operator_public_id": _OPERATOR,
            "strategy_id": "pairs-alpha",
            "mode": "live",
            "group_key": group_key,
            "group_public_id": group_public_id,
            "reason": "paired-execution group broken",
            "created_at": _T0,
            "session_id": _SESSION,
            "sequence_id": 1,
            "timestamp": _T0,
        }
    )


_SCOPE_KEY = paired_halt_reason(_WALLET, "pairs-alpha", _GROUP_KEY)


async def test_scan_cycle_completes_settled_group_clears_halt_and_releases_mirror(
    _repo: SQLAlchemyRepository,
) -> None:
    """A settled compensating group completes, its halt clears and its mirror frees.

    Given: a compensating pair whose two legs are cancelled at zero exposure,
        an active durable halt on its scope, and the owned shard mirrored
        halted under the scope reason key,
    When: one scan cycle runs,
    Then: the group is COMPLETED, the durable halt is cleared, and the
        in-memory mirror is released — the pair can trade again within a
        single cycle of settling.
    """
    trade_service = TradeService()
    trade_service.halt_shard(_BTC_SHARD, _SCOPE_KEY)
    await _insert_group(
        _repo, public_id=_GROUP_DONE, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-done",
        group_public_id=_GROUP_DONE,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.CANCELLED.value,
        filled_signed_qty=0.0,
    )
    await _insert_settled_sibling(
        _repo,
        group_public_id=_GROUP_DONE,
        public_id="leg-done-sibling",
    )
    await _insert_halt_row(_repo, group_public_id=_GROUP_DONE)
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    group = await _repo.get_paired_execution_group(_GROUP_DONE, _FUTURE)
    assert group is not None
    assert group["status"] == PairedExecutionGroupStatusEnum.COMPLETED.value
    assert await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY) is None
    assert trade_service.is_halted(_BTC_SHARD) is False


async def test_halt_survives_when_sibling_scope_group_still_exposed(
    _repo: SQLAlchemyRepository,
) -> None:
    """Completing one group never clears a halt still covering a scope sibling.

    Given: two groups on the SAME scope — one settled (completes this cycle)
        and one broken with a flatten still in flight — plus the scope's
        durable halt and a mirrored owned shard,
    When: one scan cycle runs,
    Then: the settled group completes but the halt row and the in-memory
        mirror BOTH survive, because the sibling group still needs them.
    """
    trade_service = TradeService()
    trade_service.halt_shard(_BTC_SHARD, _SCOPE_KEY)
    await _insert_group(
        _repo, public_id=_GROUP_A, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-a",
        group_public_id=_GROUP_A,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.CANCELLED.value,
        filled_signed_qty=0.0,
    )
    await _insert_settled_sibling(
        _repo,
        group_public_id=_GROUP_A,
        public_id="leg-a-sibling",
    )
    await _insert_group(
        _repo, public_id=_GROUP_B, status=PairedExecutionGroupStatusEnum.BROKEN.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-b",
        group_public_id=_GROUP_B,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
        filled_signed_qty=0.0,
    )
    await _insert_settled_sibling(
        _repo,
        group_public_id=_GROUP_B,
        public_id="leg-b-sibling",
    )
    await _insert_halt_row(_repo, group_public_id=_GROUP_A)
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    group_a = await _repo.get_paired_execution_group(_GROUP_A, _FUTURE)
    assert group_a is not None
    assert group_a["status"] == PairedExecutionGroupStatusEnum.COMPLETED.value
    assert (
        await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY) is not None
    )
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_sweep_halt_clears_releases_stale_halt_after_crash(
    _repo: SQLAlchemyRepository,
) -> None:
    """A halt orphaned by a crash between completion and clear self-heals.

    Given: a group already COMPLETED (a prior coordinator completed it and died
        before clearing) whose scope still carries the durable halt and a
        mirrored owned shard,
    When: one scan cycle runs (no sweep lists the completed group),
    Then: the quiet-halt sweep clears the stale halt and releases the mirror —
        a one-shot clear tied to the completing transition would leave this
        wedge permanent.
    """
    trade_service = TradeService()
    trade_service.halt_shard(_BTC_SHARD, _SCOPE_KEY)
    await _insert_group(
        _repo, public_id=_GROUP_CRASH, status=PairedExecutionGroupStatusEnum.COMPLETED.value
    )
    await _insert_halt_row(_repo, group_public_id=_GROUP_CRASH)
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    assert await _repo.get_active_paired_execution_halt(_WALLET, "pairs-alpha", _GROUP_KEY) is None
    assert trade_service.is_halted(_BTC_SHARD) is False


async def test_sweep_halt_clears_releases_orphan_mirror_and_spares_other_reasons(
    _repo: SQLAlchemyRepository,
) -> None:
    """A mirror whose durable halt vanished is released; other reasons survive.

    Given: an owned shard halted BOTH under a paired scope key whose durable
        halt no longer exists (an operator cleared it, or another coordinator's
        sweep won) AND under a reconciliation reason,
    When: one scan cycle runs,
    Then: the paired mirror reason is released (no active halt backs it) while
        the reconciliation halt keeps the shard halted — the release is
        reason-scoped, never blunt.
    """
    trade_service = TradeService()
    trade_service.halt_shard(_BTC_SHARD, _SCOPE_KEY)
    trade_service.halt_shard(_BTC_SHARD, "3 consecutive reconciliation failures")
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    assert trade_service.shard_halt_reasons_with_prefix("paired-execution:") == []
    assert trade_service.is_halted(_BTC_SHARD) is True


async def test_sweep_halt_clears_keeps_mirror_when_halt_recreated_mid_sweep(
    _repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A halt re-created between the clear pass and the release keeps its mirror.

    Given: an owned shard mirrored under a scope key whose halt is absent on
        the sweep's FIRST listing but present again on the post-clear re-list
        (a sibling coordinator re-created it mid-sweep),
    When: the quiet-halt sweep runs,
    Then: the mirror is NOT released — the surviving set is built from the
        fresh post-clear read, so a release can only lag a real clear, never
        lead a re-creation.
    """
    trade_service = TradeService()
    trade_service.halt_shard(_BTC_SHARD, _SCOPE_KEY)
    recreated_halt = {
        "wallet_public_id": _WALLET,
        "strategy_id": "pairs-alpha",
        "group_key": _GROUP_KEY,
        "group_public_id": _GROUP_RE,
        "reason": "paired-execution group broken",
    }
    monkeypatch.setattr(
        _repo,
        "list_active_paired_execution_halts",
        AsyncMock(side_effect=[[], [recreated_halt]]),
    )
    await _scanner(_repo, trade_service=trade_service)._sweep_halt_clears(_T0)
    assert trade_service.is_halted(_BTC_SHARD) is True
    assert trade_service.shard_halt_reasons_with_prefix("paired-execution:") == [
        (_BTC_SHARD, _SCOPE_KEY)
    ]


async def test_sweep_halts_mirror_uses_scope_reason_key(
    _repo: SQLAlchemyRepository,
) -> None:
    """The halt sweep mirrors owned shards under the canonical scope reason key.

    Given: a compensating group with an owned flatten-in-flight leg (blocks
        completion, status exposure),
    When: one scan cycle runs,
    Then: the owned shard's in-memory halt reason is exactly the scope key the
        quiet-halt sweep and the recovery mirror use — byte-identical keys are
        what make the reason-scoped release line up across all three writers.
    """
    trade_service = TradeService()
    await _insert_group(
        _repo, public_id=_GROUP_KEY_ID, status=PairedExecutionGroupStatusEnum.COMPENSATING.value
    )
    await _insert_leg(
        _repo,
        public_id="leg-key",
        group_public_id=_GROUP_KEY_ID,
        leg_index=0,
        instrument="BTC-USD",
        shard_key=_BTC_SHARD,
        command_public_id=None,
        status=PairedExecutionLegStatusEnum.COMPENSATING.value,
        filled_signed_qty=0.0,
    )
    await _scanner(_repo, trade_service=trade_service)._scan_cycle(_T0)
    assert trade_service.is_halted(_BTC_SHARD) is True
    assert trade_service.shard_halt_reasons_with_prefix("paired-execution:") == [
        (_BTC_SHARD, _SCOPE_KEY)
    ]
