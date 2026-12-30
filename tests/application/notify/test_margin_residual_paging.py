"""Unit tests for below-minimum margin close incident paging, scope checks, and durable scan."""

import asyncio
import json
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.notify.margin_residual_paging import MARGIN_RESIDUAL_INCIDENT_TOPIC
from snapper.application.notify.margin_residual_paging import MarginResidualIncidentPage
from snapper.application.notify.margin_residual_paging import MarginResidualPagingScanner
from snapper.application.notify.margin_residual_paging import (
    build_margin_residual_incident_alert_rows,
)
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade.margin_residual_close import MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE
from snapper.application.trade.margin_residual_close import MarginResidualIncident
from snapper.application.trade.margin_residual_close import persist_margin_residual_incident
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
from snapper.core.types import TradeSideEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertEvent
from snapper.data.models import Control
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import AlertEventRow
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _page(
    *,
    side: TradeSideEnum = TradeSideEnum.BUY,
    reason: str = LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
    detail: str = "multiple opening margin orders exist",
    client_order_id: str | None = "cid-1",
    control_public_id: str | None = None,
) -> MarginResidualIncidentPage:
    """Build a valid MarginResidualIncidentPage notice."""
    return MarginResidualIncidentPage(
        sequence_id=1,
        public_id="0195f7f0-0000-7000-8000-000000000001",
        timestamp=datetime(2026, 12, 29, 0, 30, tzinfo=UTC),
        session_id="sess-1",
        wallet_public_id="0195f7f0-0000-7000-8000-000000000010",
        exchange="kraken",
        instrument="BTC-EUR",
        side=side,
        requested_quantity="0.00003",
        reason=reason,
        detail=detail,
        client_order_id=client_order_id,
        control_public_id=control_public_id,
    )


@pytest.mark.asyncio
async def test_build_margin_residual_incident_alert_rows_bounds_scope_and_dedup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify bounded rows, scope revalidation for owners/resetters/revoked, and Control ID dedup.

    Given: A margin residual incident page with and without ``control_public_id``, a halt resetter,
        an active wallet owner without ``RESET_LIVE_HALT``, and a revoked owner.
    When: Alert rows are built and checked through ``ScopeRevalidator.should_skip_send``.
    Then: Payload omits unscoped ``reason``, active owners and resetters pass revalidation,
        revoked owners are skipped, and ``control_public_id`` yields a unique per-incident key.
    """
    repo = MagicMock()
    repo.list_users_with_permission = AsyncMock(return_value=["resetter-user"])
    active_owners = ["owner-user"]
    monkeypatch.setattr(
        "snapper.application.notify.margin_residual_paging.resolve_portfolio_drift_recipient_operators",
        AsyncMock(side_effect=lambda **_kwargs: list(active_owners)),
    )
    monkeypatch.setattr(
        "snapper.application.notify.scope_revalidation.resolve_portfolio_drift_recipient_operators",
        AsyncMock(side_effect=lambda **_kwargs: list(active_owners)),
    )
    now = datetime(2026, 12, 29, 0, 31, tzinfo=UTC)
    long_page = _page(
        side=TradeSideEnum.SELL,
        detail="x" * 600,
        client_order_id=None,
    )
    rows = await build_margin_residual_incident_alert_rows(repo, long_page, now)
    assert [row["user_public_id"] for row in rows] == ["owner-user", "resetter-user"]
    owner_row, resetter_row = rows[0], rows[1]
    assert owner_row["alert_type"] == "order_unknown"
    assert owner_row["is_safety_critical"] is True
    assert owner_row["source_topic"] == MARGIN_RESIDUAL_INCIDENT_TOPIC
    payload = owner_row["payload"]
    assert payload is not None
    assert "reason" not in payload
    assert payload["incident_reason"] == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
    assert len(owner_row["title"]) <= 160
    assert len(owner_row["body"]) == 500
    assert len(owner_row["dedup_key"] or "") <= 128
    assert len(owner_row["thread_key"] or "") <= 64
    assert owner_row["body"].endswith("...")

    revalidator = ScopeRevalidator(SequenceTracker())

    def _as_alert_row(row_in: AlertEventInsertRow) -> AlertEventRow:
        return {
            "public_id": str(uuid7()),
            "session_id": "s1",
            "sequence_id": 1,
            "known_to": KNOWN_TO_MAX,
            "user_public_id": row_in["user_public_id"],
            "operator_public_id": None,
            "wallet_public_id": None,
            "alert_type": row_in["alert_type"],
            "priority": row_in["priority"],
            "is_safety_critical": True,
            "title": row_in["title"],
            "body": row_in["body"],
            "payload": row_in["payload"],
            "dedup_key": row_in["dedup_key"],
            "thread_key": row_in["thread_key"],
            "source_topic": row_in["source_topic"],
            "timestamp": now,
        }

    assert await revalidator.should_skip_send(_as_alert_row(owner_row), repo, now) is False
    assert await revalidator.should_skip_send(_as_alert_row(resetter_row), repo, now) is False

    active_owners.clear()
    assert await revalidator.should_skip_send(_as_alert_row(owner_row), repo, now) is True
    assert await revalidator.should_skip_send(_as_alert_row(resetter_row), repo, now) is False

    cid_a, cid_b = str(uuid7()), str(uuid7())
    rows_a = await build_margin_residual_incident_alert_rows(
        repo, _page(control_public_id=cid_a), now
    )
    rows_b = await build_margin_residual_incident_alert_rows(
        repo, _page(control_public_id=cid_b), now
    )
    assert rows_a[0]["dedup_key"] == f"live_wallet_margin_residual.{cid_a}"
    assert rows_b[0]["dedup_key"] == f"live_wallet_margin_residual.{cid_b}"
    assert rows_a[0]["dedup_key"] != rows_b[0]["dedup_key"]
    assert "Order cid-1." in rows_a[0]["body"]
    assert "short" in rows_a[0]["title"]


@pytest.mark.asyncio
async def test_sidecar_dispatches_margin_residual_incident_and_swallows_faults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deliver valid incident bus notices and swallow malformed payloads or sink errors.

    Given: A ``NotifySidecar`` receiving valid and malformed ``MARGIN_RESIDUAL_INCIDENT_TOPIC``
        bus payloads, including a transient persistence error.
    When: ``_dispatch`` handles each frame.
    Then: Valid notices fan out via ``_persist_and_fanout_row`` and errors never crash dispatch.
    """
    sidecar = NotifySidecar.__new__(NotifySidecar)
    sidecar._repo = MagicMock()
    sidecar._persist_and_fanout_row = AsyncMock()
    now = datetime(2026, 12, 29, 0, 32, tzinfo=UTC)

    monkeypatch.setattr(
        "snapper.application.notify.sidecar.build_margin_residual_incident_alert_rows",
        AsyncMock(return_value=[{"user_public_id": "u1"}]),
    )
    await sidecar._dispatch(
        MARGIN_RESIDUAL_INCIDENT_TOPIC,
        _page().model_dump_json().encode("utf-8"),
        now,
    )
    sidecar._persist_and_fanout_row.assert_awaited_once()

    await sidecar._dispatch(MARGIN_RESIDUAL_INCIDENT_TOPIC, b"not-json", now)

    sidecar._persist_and_fanout_row.side_effect = RuntimeError("db error")
    await sidecar._dispatch(
        MARGIN_RESIDUAL_INCIDENT_TOPIC,
        _page().model_dump_json().encode("utf-8"),
        now,
    )


async def _seed_malformed_controls(
    repo: SQLAlchemyRepository, wallet_id: str, now: datetime
) -> None:
    """Insert malformed residual incident Control rows to verify fail-closed skipping."""
    payloads = ("", "{bad", "[]", json.dumps({"wallet_public_id": wallet_id}))
    async with repo.session() as session:
        session.add_all(
            [
                Control(
                    public_id=str(uuid7()),
                    transport="system",
                    direction="internal",
                    message_type=MARGIN_RESIDUAL_INCIDENT_CONTROL_TYPE,
                    outcome="refused",
                    detail=f"bad-{idx}",
                    payload=body,
                    session_id="s",
                    sequence_id=idx,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
                for idx, body in enumerate(payloads, start=1)
            ]
        )
        await session.commit()


@pytest.mark.asyncio
async def test_margin_residual_scanner_retries_exhausted_sidecar_persistence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep an incident scannable after the production sink exhausts its retries.

    Given: A durable incident for an owner and an outage when the sidecar inserts the page.
    When: The sidecar scanner runs during the outage and twice after persistence recovers.
    Then: The later scans leave exactly one stored alert for the owner.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'retry.db').as_posix()}")
    await repo.create_all()
    try:
        now = datetime.now(UTC)
        owner_id = str(uuid7())
        incident_id = await persist_margin_residual_incident(
            repo,
            MarginResidualIncident(
                wallet_public_id=str(uuid7()),
                exchange="kraken",
                instrument="BTC-EUR",
                side="buy",
                requested_quantity="0.00003",
                reason=LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
                detail="multiple opening margin orders exist",
                outcome="refused",
                client_order_id=None,
                recorded_at=now,
            ),
        )
        assert incident_id is not None
        monkeypatch.setattr(
            "snapper.application.notify.margin_residual_paging.resolve_portfolio_drift_recipient_operators",
            AsyncMock(return_value=[owner_id]),
        )
        monkeypatch.setattr(repo, "list_users_with_permission", AsyncMock(return_value=[]))
        sidecar = NotifySidecar(
            subscriber=MagicMock(),
            repo=repo,
            apns=None,
            apns_topic="test",
            tracker=SequenceTracker(),
            publisher=MagicMock(),
        )
        monkeypatch.setattr(sidecar, "_publish_alert_event_frame", AsyncMock())
        scanner = sidecar._margin_residual_paging_scanner
        with monkeypatch.context() as outage:
            outage.setattr("snapper.application.notify.sidecar._DISPATCH_OUTAGE_RETRY_DELAYS_S", ())
            outage.setattr(
                sidecar, "_insert_alert_event", AsyncMock(side_effect=ConnectionRefusedError)
            )
            await scanner.run_once(now)
        async with repo.session() as session:
            assert (await session.scalars(select(AlertEvent))).all() == []

        await scanner.run_once(now)
        await scanner.run_once(now)
        async with repo.session() as session:
            alerts = (await session.scalars(select(AlertEvent))).all()
            assert [(event.user_public_id, event.dedup_key) for event in alerts] == [
                (owner_id, f"live_wallet_margin_residual.{incident_id}")
            ]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_margin_residual_paging_scanner_delivers_controls_and_deduplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scan durable Control incidents, deduplicate per Control ID, and handle faults safely.

    Given: An isolated SQLite database containing two distinct below-minimum residual ``Control``
        incidents on the same pair/reason, plus malformed ``Control`` rows.
    When: ``MarginResidualPagingScanner`` runs repeatedly, handles empty recipients, retries
        transient sink failures, and starts/stops its background loop.
    Then: Both distinct incidents emit unique alerts keyed by ``Control.public_id``, rescans do
        not duplicate delivered rows, and malformed or failing passes never crash the scanner.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'paging.db').as_posix()}")
    await repo.create_all()
    try:
        wallet_id = str(uuid7())
        now = datetime(2026, 12, 29, 2, 0, tzinfo=UTC)
        cid_1 = await persist_margin_residual_incident(
            repo,
            MarginResidualIncident(
                wallet_public_id=wallet_id,
                exchange="kraken",
                instrument="BTC-EUR",
                side="buy",
                requested_quantity="0.00003",
                reason=LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
                detail="first incident",
                outcome="refused",
                client_order_id=None,
                recorded_at=now - timedelta(minutes=2),
            ),
        )
        cid_2 = await persist_margin_residual_incident(
            repo,
            MarginResidualIncident(
                wallet_public_id=wallet_id,
                exchange="kraken",
                instrument="BTC-EUR",
                side="buy",
                requested_quantity="0.00003",
                reason=LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS,
                detail="second incident same pair and reason",
                outcome="refused",
                client_order_id="cid-2",
                recorded_at=now - timedelta(minutes=1),
            ),
        )
        assert cid_1 is not None and cid_2 is not None and cid_1 != cid_2
        await _seed_malformed_controls(repo, wallet_id, now)

        recipients: list[str] = []
        monkeypatch.setattr(
            repo,
            "list_users_with_permission",
            AsyncMock(side_effect=lambda _perm: list(recipients)),
        )
        monkeypatch.setattr(
            "snapper.application.notify.margin_residual_paging.resolve_portfolio_drift_recipient_operators",
            AsyncMock(return_value=[]),
        )
        seen_dedup: set[tuple[str, str]] = set()

        async def _fake_dedup(
            *, repo: object, user_public_id: str, dedup_key: str, since: datetime
        ) -> bool:
            return (user_public_id, dedup_key) in seen_dedup

        monkeypatch.setattr(
            "snapper.application.notify.margin_residual_paging.check_dedup_since",
            _fake_dedup,
        )

        emitted: list[str] = []
        fail_once = True

        async def _emit(row: AlertEventInsertRow, _now: datetime) -> bool:
            nonlocal fail_once
            if fail_once:
                fail_once = False
                raise RuntimeError("transient sink error")
            key = str(row["dedup_key"])
            seen_dedup.add((str(row["user_public_id"]), key))
            emitted.append(key)
            return True

        scanner = MarginResidualPagingScanner(
            repo=repo, emit_alert_row=_emit, interval_seconds=0.01
        )
        await scanner.run_once(now)
        assert emitted == []

        recipients.append("owner-1")
        await scanner.run_once(now)
        assert emitted == [f"live_wallet_margin_residual.{cid_2}"]

        await scanner.run_once(now)
        assert set(emitted) == {
            f"live_wallet_margin_residual.{cid_1}",
            f"live_wallet_margin_residual.{cid_2}",
        }
        assert len(emitted) == 2

        await scanner.run_once(now)
        assert len(emitted) == 2

        fresh_scanner = MarginResidualPagingScanner(
            repo=repo, emit_alert_row=_emit, interval_seconds=0.01
        )
        await fresh_scanner.run_once(now)
        assert len(emitted) == 2

        failing_scanner = MarginResidualPagingScanner(
            repo=repo, emit_alert_row=_emit, interval_seconds=0.01
        )
        monkeypatch.setattr(
            failing_scanner, "run_once", AsyncMock(side_effect=RuntimeError("scan boom"))
        )
        await failing_scanner.start()
        await asyncio.sleep(0.03)
        await failing_scanner.stop()
        await failing_scanner.stop()
    finally:
        await repo.engine.dispose()
