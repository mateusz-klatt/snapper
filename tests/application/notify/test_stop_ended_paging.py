"""Durable paging for live protective plans that ended without closing."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import patch
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.application.notify.rules.rejection_audience import bound_dedup_key
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.notify.stop_ended_paging import STOP_ENDED_KEY_PREFIX
from snapper.application.notify.stop_ended_paging import STOP_ENDED_SCAN_INTERVAL_SECONDS
from snapper.application.notify.stop_ended_paging import StopEndedPagingScanner
from snapper.application.notify.stop_ended_paging import _EndedStop
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertEvent
from snapper.data.models import ExecutionPlan
from snapper.data.models import User
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.i18n.catalog import resolve_alert_strings
from snapper.messaging.infrastructure.publisher import MessagePublisher
from tests.application.notify.test_recovery_refusal_paging import ADMIN
from tests.application.notify.test_recovery_refusal_paging import OTHER_OWNER
from tests.application.notify.test_recovery_refusal_paging import OWNER
from tests.application.notify.test_recovery_refusal_paging import WALLET
from tests.application.notify.test_recovery_refusal_paging import _seed_owners
from tests.application.notify.test_sidecar import _FakeMessagePublisher
from tests.application.notify.test_sidecar import _make_sidecar

_NOW = datetime(2026, 12, 25, 6, 0, tzinfo=UTC)
_INSTRUMENT_ID = "00000000-0000-7000-8000-00000000beef"


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with seeded users and wallet owners."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'stop_ended.db'}")
    await repository.create_all()
    await _seed_owners(repository)
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _alerts(repo: SQLAlchemyRepository) -> list[AlertEvent]:
    """Return every stored alert ordered by insertion."""
    async with repo.session() as session:
        return list(await session.scalars(select(AlertEvent).order_by(AlertEvent.id)))


@dataclass(frozen=True, slots=True)
class _PlanSpec:
    """Overrides for seeding one ExecutionPlan row in tests."""

    plan_type: str = "bracket"
    mode: str = ExecutionModeEnum.LIVE
    status: str = ExecutionPlanStatusEnum.FAILED
    wallet: str = WALLET
    params: JsonObject | None = None
    created_at: datetime | None = None
    completed_at: datetime | None = None
    timestamp: datetime | None = None
    last_error: str | None = "Command insert failed: secret sql detail"


async def _seed_plan(
    repo: SQLAlchemyRepository,
    spec: _PlanSpec | None = None,
) -> str:
    """Insert one ExecutionPlan row for durable stop-ended paging tests."""
    cfg = spec or _PlanSpec()
    pid = str(uuid7())
    created = cfg.created_at or (_NOW - timedelta(minutes=10))
    row_time = cfg.timestamp or created
    plan_params: JsonObject = {"native_instrument": "BTC-USD"} if cfg.params is None else cfg.params
    async with repo.session() as session:
        session.add(
            ExecutionPlan(
                public_id=pid,
                session_id="test-session",
                sequence_id=1,
                timestamp=row_time,
                known_to=KNOWN_TO_MAX,
                plan_type=cfg.plan_type,
                created_by_user_id=OWNER,
                created_by_strategy=None,
                created_via="ui",
                instrument_public_id=_INSTRUMENT_ID,
                exchange=ExchangeEnum.KRAKEN,
                mode=cfg.mode,
                shard_key=f"kraken.BTC-USD.live.{cfg.wallet}",
                wallet_public_id=cfg.wallet,
                operator_public_id=None,
                total_quantity=0.1,
                filled_quantity=0.0,
                side="sell",
                parent_plan_public_id=None,
                position_cycle_public_id=None,
                params=plan_params,
                status=cfg.status,
                created_at=created,
                started_at=created,
                completed_at=cfg.completed_at,
                expires_at=None,
                cancel_requested_at=None,
                last_evaluated_at=row_time,
                last_error=cfg.last_error,
                idempotency_key=None,
            )
        )
        await session.commit()
    return pid


@pytest.mark.asyncio
async def test_dropped_stop_ended_frame_is_paged_from_db_once(
    repo: SQLAlchemyRepository,
) -> None:
    """A failed live protective plan with no child order is paged even if ZMQ dropped it.

    Given: One failed live bracket plan without emitted children and no prior alert.
    When: StopEndedPagingScanner scans twice.
    Then: The wallet owner receives exactly one high-priority alert without raw DB text.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    plan_id = await _seed_plan(repo, _PlanSpec(completed_at=_NOW - timedelta(minutes=2)))
    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=sidecar._persist_and_fanout_row)

    assert STOP_ENDED_SCAN_INTERVAL_SECONDS == 60.0
    await scanner.run_once(_NOW)
    assert plan_id in scanner._paged_plans
    with patch.object(scanner, "_recipients", wraps=scanner._recipients) as resolve_spy:
        await scanner.run_once(_NOW + timedelta(minutes=20))
    resolve_spy.assert_not_awaited()
    await scanner.run_once(_NOW + timedelta(days=8))
    assert plan_id not in scanner._paged_plans

    alerts = await _alerts(repo)
    assert len(alerts) == 1
    alert = alerts[0]
    assert alert.user_public_id == OWNER
    assert alert.user_public_id != OTHER_OWNER
    assert alert.wallet_public_id == WALLET
    assert alert.alert_type == "order_rejected"
    assert alert.priority == "high"
    assert alert.is_safety_critical is True
    assert alert.title == "Stop ended"
    assert alert.dedup_key == f"{STOP_ENDED_KEY_PREFIX}{WALLET}.kraken.BTC-USD.{plan_id}"
    assert alert.source_topic is None
    assert "bracket plan for BTC-USD on kraken" in alert.body
    assert "secret sql detail" not in alert.body
    assert alert.payload == {
        "reason": "plan_failed",
        "plan_public_id": plan_id,
        "body_suppressed": False,
        "title_loc_key": "alerts.title.strategy_stop_ended",
        "body_loc_key": "alerts.body.strategy_stop_ended_durable",
        "body_loc_args": ["bracket", "BTC-USD", "kraken"],
    }
    assert resolve_alert_strings(
        payload=alert.payload,
        fallback_title=alert.title,
        fallback_body=alert.body,
        user_language="en",
    ) == (alert.title, alert.body)
    pl_title, pl_body = resolve_alert_strings(
        payload=alert.payload,
        fallback_title=alert.title,
        fallback_body=alert.body,
        user_language="pl",
    )
    assert pl_title == "Zlecenie stop zakończone"
    assert "BTC-USD" in pl_body


@pytest.mark.asyncio
async def test_existing_zmq_stop_ended_alert_suppresses_db_page(
    repo: SQLAlchemyRepository,
) -> None:
    """The ZMQ fast path and durable DB scanner share one dedup key and never double-page.

    Given: A stop-ended alert delivered over ZMQ right before the plan's completed_at.
    When: StopEndedPagingScanner scans the persisted failed plan.
    Then: Still only one alert row exists for the owner.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    completed = _NOW - timedelta(minutes=1)
    plan_id = await _seed_plan(
        repo,
        _PlanSpec(
            created_at=_NOW - timedelta(minutes=5),
            completed_at=completed,
        ),
    )
    page = StrategyCloseRefusedPage(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=completed - timedelta(seconds=1),
        session_id="plan-session",
        strategy_name="bracket",
        wallet_public_id=WALLET,
        exchange=ExchangeEnum.KRAKEN,
        instrument="BTC-USD",
        reason="LiveCapsViolation",
        stop="ended",
        plan_public_id=plan_id,
    )
    await sidecar._dispatch(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        page.publish_to(STRATEGY_CLOSE_REFUSED_TOPIC),
        completed - timedelta(seconds=1),
    )
    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=sidecar._persist_and_fanout_row)

    await scanner.run_once(_NOW)

    alerts = await _alerts(repo)
    assert len(alerts) == 1
    assert alerts[0].source_topic == STRATEGY_CLOSE_REFUSED_TOPIC


@pytest.mark.asyncio
async def test_skips_plans_with_children_paper_non_protective_and_old(
    repo: SQLAlchemyRepository,
) -> None:
    """Only recent failed live protective plans without emitted children are paged.

    Given: Plans with child orders, paper mode, non-protective type, expired horizon,
        and one recent trailing stop with completed_at unset.
    When: StopEndedPagingScanner scans.
    Then: Only the recent trailing stop without children is paged.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    await _seed_plan(
        repo,
        _PlanSpec(
            params={"native_instrument": "BTC-USD", "child_client_order_ids": ["cid-1"]},
            completed_at=_NOW - timedelta(minutes=1),
        ),
    )
    await _seed_plan(
        repo,
        _PlanSpec(
            mode=ExecutionModeEnum.PAPER,
            completed_at=_NOW - timedelta(minutes=1),
        ),
    )
    await _seed_plan(
        repo,
        _PlanSpec(
            plan_type="manual_once",
            completed_at=_NOW - timedelta(minutes=1),
        ),
    )
    await _seed_plan(
        repo,
        _PlanSpec(
            plan_type="trailing_stop",
            status=ExecutionPlanStatusEnum.CANCELLED,
            completed_at=_NOW - timedelta(minutes=1),
        ),
    )
    await _seed_plan(
        repo,
        _PlanSpec(
            plan_type="trailing_stop",
            created_at=_NOW - timedelta(days=9),
            completed_at=_NOW - timedelta(days=8),
        ),
    )
    expected_id = await _seed_plan(
        repo,
        _PlanSpec(
            plan_type="trailing_stop",
            params={},
            created_at=_NOW - timedelta(minutes=3),
            timestamp=_NOW - timedelta(minutes=2),
            completed_at=None,
        ),
    )
    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=sidecar._persist_and_fanout_row)

    await scanner.run_once(_NOW)

    alerts = await _alerts(repo)
    assert len(alerts) == 1
    assert alerts[0].payload is not None
    assert alerts[0].payload["plan_public_id"] == expected_id
    assert _INSTRUMENT_ID in alerts[0].body


@pytest.mark.asyncio
async def test_falls_back_to_system_observers_and_logs_when_empty(
    repo: SQLAlchemyRepository,
) -> None:
    """When a wallet has no active owners, page admins or log critical when none exist.

    Given: A failed live protective plan on a wallet with no scope grants.
    When: StopEndedPagingScanner scans with an active admin, then after disabling all users.
    Then: The first plan pages ADMIN; the second logs a critical error and sends nothing.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    orphan_wallet = str(uuid7())
    await _seed_plan(
        repo, _PlanSpec(wallet=orphan_wallet, completed_at=_NOW - timedelta(minutes=1))
    )
    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=sidecar._persist_and_fanout_row)

    await scanner.run_once(_NOW)
    alerts = await _alerts(repo)
    assert [row.user_public_id for row in alerts] == [ADMIN, OWNER, OTHER_OWNER]

    async with repo.session() as session:
        await session.execute(update(User).values(is_active=False))
        await session.commit()
    await _seed_plan(repo, _PlanSpec(wallet=str(uuid7()), completed_at=_NOW - timedelta(minutes=1)))
    lines: list[str] = []
    sink_id = logger.add(lambda msg: lines.append(str(msg)), format="{level} {message}")
    try:
        await scanner.run_once(_NOW + timedelta(seconds=10))
        await scanner.run_once(_NOW + timedelta(seconds=70))
    finally:
        logger.remove(sink_id)
    critical_lines = [line for line in lines if "nobody to page" in line]
    assert len(critical_lines) == 1
    assert len(await _alerts(repo)) == 3
    await scanner.run_once(_NOW + timedelta(days=8))
    assert scanner._no_recipient_logged == {}


@pytest.mark.asyncio
async def test_failed_recipient_retries_without_blocking_other_recipients(
    repo: SQLAlchemyRepository,
) -> None:
    """One failing recipient never blocks another and retries on the next scan.

    Given: Two recipients for a failed live protective plan, and an emit failure for the first.
    When: StopEndedPagingScanner scans twice.
    Then: The second receives the alert immediately and the first on the retry scan.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    await _seed_plan(repo, _PlanSpec(completed_at=_NOW - timedelta(minutes=1)))
    second_user = str(uuid7())
    first_seen = False
    emit = sidecar._persist_and_fanout_row

    async def flaky_emit(row: AlertEventInsertRow, now: datetime) -> None:
        """Raise once for the first sorted recipient."""
        nonlocal first_seen
        if not first_seen:
            first_seen = True
            raise OSError("temporary")
        await emit(row, now)

    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=flaky_emit)
    with patch(
        "snapper.application.notify.stop_ended_paging.resolve_portfolio_drift_recipient_operators",
        return_value={OWNER: None, second_user: None},
    ):
        await scanner.run_once(_NOW)
        await scanner.run_once(_NOW + timedelta(seconds=5))

    alerts = await _alerts(repo)
    assert sorted(row.user_public_id for row in alerts) == sorted([OWNER, second_user])


@pytest.mark.asyncio
async def test_sidecar_starts_contains_errors_and_stops_scanner(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """NotifySidecar supervises StopEndedPagingScanner and isolates scan failures.

    Given: A NotifySidecar whose execution_plans table is temporarily missing.
    When: The sidecar starts, logs a failed scan, restores the table, and stops.
    Then: diagnostic_state reports stop=pending, the alert is delivered after recovery,
        and the scanner task terminates cleanly on stop.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    monkeypatch.setattr(sidecar._subscriber, "recv_multipart", asyncio.Event().wait)
    recent = datetime.now(UTC) - timedelta(minutes=1)
    await _seed_plan(repo, _PlanSpec(created_at=recent, completed_at=recent, timestamp=recent))
    async with repo.session() as session:
        await session.execute(text("ALTER TABLE execution_plans RENAME TO execution_plans_away"))
        await session.commit()
    lines: list[str] = []
    sink_id = logger.add(lambda msg: lines.append(str(msg)), format="{level} {message}")
    sidecar._stop_ended_paging_scanner = StopEndedPagingScanner(
        repo=repo,
        emit_alert_row=sidecar._persist_and_fanout_row,
        interval_seconds=0.02,
    )

    async def wait_for_failure() -> None:
        """Wait until the scanner logs one contained scan error."""
        while not any("stop_ended_paging: scan failed" in line for line in lines):
            await asyncio.sleep(0.02)

    async def wait_for_alert() -> None:
        """Wait until the recovered scan writes the durable alert."""
        while len(await _alerts(repo)) == 0:
            await asyncio.sleep(0.02)

    running = asyncio.create_task(sidecar.start())
    try:
        await asyncio.wait_for(wait_for_failure(), 5)
        assert "stop=pending" in sidecar.diagnostic_state()
        async with repo.session() as session:
            await session.execute(
                text("ALTER TABLE execution_plans_away RENAME TO execution_plans")
            )
            await session.commit()
        await asyncio.wait_for(wait_for_alert(), 5)
    finally:
        logger.remove(sink_id)
        await sidecar.stop()
        await asyncio.wait_for(running, 5)
    assert sidecar._stop_ended_paging_scanner._loop_task is None
    await sidecar._stop_ended_paging_scanner.stop()


def test_long_instrument_bounds_dedup_key() -> None:
    """Dedup keys stay within AlertEvent.dedup_key String(200).

    Given: A short key and a key longer than 200 characters.
    When: bound_stop_ended_dedup_key runs on both.
    Then: The short key is unchanged and the long key is capped at 200 chars with a digest.
    """
    short = f"{STOP_ENDED_KEY_PREFIX}{WALLET}.kraken.BTC-USD.plan-1"
    assert bound_dedup_key(short) == short
    long_a = f"{STOP_ENDED_KEY_PREFIX}{WALLET}.kraken.{'X' * 220}.plan-1"
    long_b = f"{STOP_ENDED_KEY_PREFIX}{WALLET}.kraken.{'X' * 220}.plan-2"
    bounded_a = bound_dedup_key(long_a)
    bounded_b = bound_dedup_key(long_b)
    assert len(bounded_a) == 200
    assert len(bounded_b) == 200
    assert bounded_a != bounded_b


@pytest.mark.asyncio
async def test_concurrent_stop_ended_insert_is_deduplicated_atomically(
    repo: SQLAlchemyRepository,
) -> None:
    """sidecar._persist_and_fanout_row guards stop_ended keys with insert-if-absent.

    Given: One stop_ended AlertEventInsertRow.
    When: _persist_and_fanout_row is invoked twice for the same key.
    Then: Only one AlertEvent row is persisted.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    row = AlertEventInsertRow(
        user_public_id=OWNER,
        operator_public_id=None,
        wallet_public_id=WALLET,
        alert_type="order_rejected",
        priority="high",
        is_safety_critical=True,
        title="Stop ended",
        body="Ended.",
        payload={"reason": "plan_failed", "body_suppressed": False},
        dedup_key=f"{STOP_ENDED_KEY_PREFIX}{WALLET}.kraken.BTC-USD.plan-atomic",
        thread_key=f"snapper.strategy.{WALLET}",
        source_topic=None,
    )
    await sidecar._persist_and_fanout_row(row, _NOW)
    await sidecar._persist_and_fanout_row(row, _NOW)
    assert len(await _alerts(repo)) == 1


@pytest.mark.asyncio
async def test_malformed_params_and_recipient_error_do_not_block_later_stops(
    repo: SQLAlchemyRepository,
) -> None:
    """One malformed plan row or recipient-lookup failure never aborts later stops.

    Given: Three failed live protective plans — one whose params is not a mapping,
        one whose recipient lookup raises, and one healthy later stop.
    When: StopEndedPagingScanner scans once.
    Then: Only the healthy stop pages the owner; the other two are logged and skipped.
    """
    sidecar, _ = _make_sidecar(repo)
    sidecar._publisher = cast(MessagePublisher, _FakeMessagePublisher())
    malformed_id = await _seed_plan(repo, _PlanSpec(completed_at=_NOW - timedelta(minutes=3)))
    async with repo.session() as session:
        await session.execute(
            text("UPDATE execution_plans SET params = '[]' WHERE public_id = :pid"),
            {"pid": malformed_id},
        )
        await session.commit()
    failing_id = await _seed_plan(repo, _PlanSpec(completed_at=_NOW - timedelta(minutes=2)))
    healthy_id = await _seed_plan(repo, _PlanSpec(completed_at=_NOW - timedelta(minutes=1)))
    scanner = StopEndedPagingScanner(repo=repo, emit_alert_row=sidecar._persist_and_fanout_row)
    real_recipients = scanner._recipients

    async def flaky_recipients(stop: _EndedStop, now: datetime) -> object:
        """Raise only for the failing stop plan."""
        if stop.plan_public_id == failing_id:
            raise RuntimeError("lookup down")
        return await real_recipients(stop, now)

    with patch.object(scanner, "_recipients", side_effect=flaky_recipients):
        await scanner.run_once(_NOW)

    alerts = await _alerts(repo)
    assert len(alerts) == 1
    assert alerts[0].payload is not None
    assert alerts[0].payload["plan_public_id"] == healthy_id
