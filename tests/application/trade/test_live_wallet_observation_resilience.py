"""Verify wallet release confirmation across corrupt historical observations (#852)."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Self
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import OperationalError

from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.live_halt_store import contradicted_orders
from snapper.data.live_halt_store import wallet_reservation_claims
from snapper.data.live_wallet_inventory import operator_releases
from snapper.data.models import LiveWalletObservation
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_pair
from tests.application.trade.test_live_wallet_admission import _Clock
from tests.application.trade.test_live_wallet_admission import _fx
from tests.application.trade.test_live_wallet_admission import wallet_case as _wallet_case
from tests.application.trade.test_live_wallet_admission import wallet_clock as _wallet_clock
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount


@pytest.fixture(autouse=True)
def observation_wallet_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep wallet module clocks synchronized with settlement advances."""
    _wallet_clock.__wrapped__(monkeypatch)


@pytest.fixture
async def wallet_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Provide an isolated SQLite live wallet fixture with BTC-EUR at 100 EUR."""
    async for case in _wallet_case.__wrapped__(tmp_path, monkeypatch):
        yield case


async def _observation_history(
    wallet_case: WalletCase,
) -> list[tuple[int, datetime, str | None, JsonValue, bool]]:
    """Read every persisted wallet observation row in primary-key order."""
    async with wallet_case.rival.session() as session:
        rows = (
            await session.scalars(
                select(LiveWalletObservation)
                .where(LiveWalletObservation.wallet_id == wallet_case.credential.wallet_public_id)
                .order_by(LiveWalletObservation.id)
            )
        ).all()
        return [(row.id, row.observed_at, row.account_id, row.evidence, row.spent) for row in rows]


async def _newest_observation_id(wallet_case: WalletCase) -> int:
    """Return the primary key of the most recent observation row."""
    async with wallet_case.primary.session() as session:
        row_id = await session.scalar(
            select(func.max(LiveWalletObservation.id)).where(
                LiveWalletObservation.wallet_id == wallet_case.credential.wallet_public_id
            )
        )
    assert row_id is not None
    return int(row_id)


async def _corrupt_observation(
    wallet_case: WalletCase,
    row_id: int,
    *,
    evidence: JsonValue,
    account_id: str | None = None,
) -> None:
    """Inject synthetic malformed persisted observation values for resilience testing."""
    values: dict[str, object] = {"evidence": evidence}
    if account_id is not None:
        values["account_id"] = account_id
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(LiveWalletObservation).where(LiveWalletObservation.id == row_id).values(**values)
        )
        await session.commit()


async def _release_statuses(wallet_case: WalletCase) -> dict[str, bool]:
    """Read operator release confirmation verdicts from an independent restarted session."""
    async with wallet_case.rival.session() as session:
        releases = await operator_releases(session, wallet_case.credential.wallet_public_id)
        return {reservation.client_id: confirmed for reservation, confirmed in releases}


@pytest.mark.parametrize(
    "bad_evidence",
    [
        None,
        {"corrupt": True},
        ["not", "an", "object"],
        {"orders": "not-a-list"},
        {"orders": [], "margin": {}, "inventory": {"BTC": "bad-0.314159"}},
        {"orders": [], "margin": {}, "inventory": {"BTC": "-0.314159"}},
        {
            "orders": [],
            "margin": {},
            "inventory": {"BTC": "0.314159"},
            "unresolved": {"BTC": "duplicate"},
        },
    ],
)
async def test_unsent_operator_release_recovers_after_corrupt_observation_and_two_clean_reads(
    wallet_case: WalletCase,
    bad_evidence: JsonValue,
) -> None:
    """Admit a covered spot exit after a corrupt post-release row and two adjacent clean reads.

    Given: An unsent operator-released buy followed by three snapshots where the first is corrupt.
    When: A covered 0.1 BTC-EUR sell is submitted through the command writer.
    Then: The sell is admitted, immutable observation rows stay untouched, and logs hide balances.
    """
    wallet_case.venue.balances = {"XXBT": "0.314159", "ZEUR": "543.21"}
    await wallet_case.gate().refresh()
    queued_buy = wallet_case.request(0.1)
    await wallet_case.command(queued_buy)
    async with wallet_case.primary.live_wallet_writer(queued_buy.wallet_public_id) as session:
        released = await wallet_case.gate().release(session, queued_buy.client_order_id)
        await session.commit()
    assert released["basis"] == "operator"

    await wallet_case.refresh_after(11)
    first_post_release_id = await _newest_observation_id(wallet_case)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(11)

    if bad_evidence is not None:
        await _corrupt_observation(wallet_case, first_post_release_id, evidence=bad_evidence)

    history_before = await _observation_history(wallet_case)
    messages: list[str] = []
    sink_id = logger.add(messages.append, format="{message}")
    try:
        assert await wallet_case.command(wallet_case.request(0.1, OrderSideEnum.SELL))
    finally:
        logger.remove(sink_id)

    assert await _observation_history(wallet_case) == history_before
    assert await _release_statuses(wallet_case) == {queued_buy.client_order_id: True}
    joined_logs = "\n".join(messages)
    assert "0.314159" not in joined_logs
    assert "543.21" not in joined_logs
    if bad_evidence is not None:
        assert "Ignoring undecodable wallet observation" in joined_logs


@pytest.mark.parametrize(
    ("bad_evidence", "bad_account_id"),
    [
        ({"corrupt": True}, None),
        ({"orders": [{"bad": 1}], "margin": {}, "inventory": {}}, None),
        ({"orders": [], "margin": {}, "inventory": {"BTC": "0.3"}}, "   "),
    ],
)
async def test_corrupt_observation_breaks_pair_keeps_exit_claim_and_recovers_after_restart(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    bad_evidence: JsonValue,
    bad_account_id: str | None,
) -> None:
    """Refuse bridging across a corrupt observation and recover after two adjacent clean reads.

    Given: An operator-released 0.24 BTC sell and post-release reads clean, malformed, then clean.
    When: A restarted repository checks confirmation and attempts competing BTC exits, then reads.
    Then: One clean read on each side keeps the exit claim until a second adjacent clean read lands.
    """
    await _add_pair(wallet_case, "BTC", "USD", 100.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.observation("0.3")

    released_usd_sell = replace(wallet_case.request(0.12, OrderSideEnum.SELL), symbol="BTC-USD")
    usd_txid = await wallet_case.place(released_usd_sell)
    del wallet_case.venue.open[usd_txid]

    released_eur_sell = wallet_case.request(0.12, OrderSideEnum.SELL)
    eur_txid = await wallet_case.place(released_eur_sell)
    del wallet_case.venue.open[eur_txid]

    _Clock.offset += timedelta(seconds=100)
    async with wallet_case.primary.live_wallet_writer(
        wallet_case.credential.wallet_public_id
    ) as session:
        usd_release = await wallet_case.gate().release(session, released_usd_sell.client_order_id)
        eur_release = await wallet_case.gate().release(session, released_eur_sell.client_order_id)
        await session.commit()
    assert (usd_release["basis"], usd_release["venue"]) == ("operator", "absent")
    assert (eur_release["basis"], eur_release["venue"]) == ("operator", "absent")

    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(11)
    corrupt_id = await _newest_observation_id(wallet_case)
    await _corrupt_observation(
        wallet_case,
        corrupt_id,
        evidence=bad_evidence,
        account_id=bad_account_id,
    )
    await wallet_case.refresh_after(11)

    assert await _release_statuses(wallet_case) == {
        released_usd_sell.client_order_id: False,
        released_eur_sell.client_order_id: False,
    }

    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await wallet_case.command(
            wallet_case.request(0.1, OrderSideEnum.SELL),
            repository=wallet_case.rival,
        )

    prequeued_small_eur_sell = wallet_case.request(0.05, OrderSideEnum.SELL)
    await wallet_case.command(prequeued_small_eur_sell, repository=wallet_case.rival)
    wallet_case.venue.balances["XXBT"] = "0.28"
    prior_sends = wallet_case.venue.create_order.await_count
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await wallet_case.gate(wallet_case.rival).submit(prequeued_small_eur_sell)
    assert wallet_case.venue.create_order.await_count == prior_sends

    wallet_case.venue.balances["XXBT"] = "0.3"
    await wallet_case.refresh_after(11)
    assert await _release_statuses(wallet_case) == {
        released_usd_sell.client_order_id: False,
        released_eur_sell.client_order_id: False,
    }

    history_before_confirm = await _observation_history(wallet_case)
    await wallet_case.refresh_after(11)
    assert await _release_statuses(wallet_case) == {
        released_usd_sell.client_order_id: True,
        released_eur_sell.client_order_id: True,
    }
    history_after_confirm = await _observation_history(wallet_case)
    assert history_after_confirm[:-1] == history_before_confirm

    await wallet_case.gate(wallet_case.rival).submit(prequeued_small_eur_sell)
    assert wallet_case.venue.create_order.await_count == prior_sends + 1
    wallet_case.venue.accept(wallet_case.venue.sent())

    follow_up_sell = wallet_case.request(0.1, OrderSideEnum.SELL)
    assert await wallet_case.command(follow_up_sell, repository=wallet_case.rival)
    await wallet_case.gate(wallet_case.rival).submit(follow_up_sell)
    assert wallet_case.venue.create_order.await_count == prior_sends + 2


async def test_account_mismatch_after_corrupt_observation_withholds_release_confirmation(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Require two adjacent valid reads of the sending account rather than another account.

    Given: Sent and unsent operator-released orders on ACCOUNT_A followed by a corrupt observation.
    When: Two clean snapshots arrive on ACCOUNT_B, then one on ACCOUNT_A, then a second on ACCOUNT_A.
    Then: ACCOUNT_B reads and mixed-account pairs keep the sent order unconfirmed until two A reads.
    """
    await wallet_case.observation("0.3")
    sent_sell = wallet_case.request(0.2, OrderSideEnum.SELL)
    txid = await wallet_case.place(sent_sell)
    del wallet_case.venue.open[txid]

    unsent_buy = await wallet_case.other_buy(0.1)
    await wallet_case.command(unsent_buy)

    _Clock.offset += timedelta(seconds=100)
    async with wallet_case.primary.live_wallet_writer(
        wallet_case.credential.wallet_public_id
    ) as session:
        await wallet_case.gate().release(session, sent_sell.client_order_id)
        await wallet_case.gate().release(session, unsent_buy.client_order_id)
        await session.commit()

    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(11)
    corrupt_id = await _newest_observation_id(wallet_case)
    await _corrupt_observation(wallet_case, corrupt_id, evidence={"corrupt": True})

    other = KrakenAccount(iban=ACCOUNT_B)
    other.balances = {"XXBT": "0.3", "ZEUR": "500"}
    moved = replace(wallet_case, venue=other, client=other.client(monkeypatch))

    _Clock.offset += timedelta(seconds=11)
    await moved.gate().refresh()
    assert await _release_statuses(wallet_case) == {
        sent_sell.client_order_id: False,
        unsent_buy.client_order_id: False,
    }

    _Clock.offset += timedelta(seconds=11)
    await moved.gate().refresh()
    assert await _release_statuses(wallet_case) == {
        sent_sell.client_order_id: False,
        unsent_buy.client_order_id: True,
    }

    await wallet_case.refresh_after(11)
    assert await _release_statuses(wallet_case) == {
        sent_sell.client_order_id: False,
        unsent_buy.client_order_id: True,
    }

    await wallet_case.refresh_after(11)
    assert await _release_statuses(wallet_case) == {
        sent_sell.client_order_id: True,
        unsent_buy.client_order_id: True,
    }


async def test_contradictory_fills_and_latest_corrupt_evidence_stay_enforced(
    wallet_case: WalletCase,
) -> None:
    """Keep contradictory-fill protection and reject a corrupt latest observation fail-closed.

    Given: Operator-released orders with oversized and unstated reports plus durable conflicting fill.
    When: Confirmation recovers after a corrupt row, and the latest observation is later corrupted.
    Then: Contradictions stay counted after confirmation and corrupt latest evidence refuses orders.
    """
    await wallet_case.observation("0.5")

    oversized = wallet_case.request(0.1, OrderSideEnum.SELL)
    oversized_txid = await wallet_case.place(oversized)
    wallet_case.venue.finish(oversized_txid, "0.2")
    wallet_case.venue.closed[oversized_txid]["vol"] = "0.2"

    unstated_conflict = wallet_case.request(0.1, OrderSideEnum.SELL)
    unstated_txid = await wallet_case.place(unstated_conflict)
    wallet_case.venue.finish(unstated_txid, None)

    await wallet_case.refresh_after(100)
    await wallet_case.refresh_after(61)

    now = datetime.now(UTC)
    async with wallet_case.primary.session() as session:
        session.add(
            VenueEvent(
                exec_id=f"exec-{uuid7()}",
                event_type="fill_observed",
                shard_key="kraken.BTC-EUR.live",
                exchange="kraken",
                instrument="BTC-EUR",
                mode="live",
                side="sell",
                client_order_id=unstated_conflict.client_order_id,
                fill_size=0.2,
                cum_fill_size=0.2,
                wallet_public_id=wallet_case.credential.wallet_public_id,
                received_at=now,
                timestamp=now,
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()

    async with wallet_case.primary.live_wallet_writer(
        wallet_case.credential.wallet_public_id
    ) as session:
        await wallet_case.gate().release(session, oversized.client_order_id)
        await wallet_case.gate().release(session, unstated_conflict.client_order_id)
        await session.commit()

    await wallet_case.refresh_after(11)
    corrupt_id = await _newest_observation_id(wallet_case)
    await _corrupt_observation(wallet_case, corrupt_id, evidence={"corrupt": True})
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(11)

    assert await _release_statuses(wallet_case) == {
        oversized.client_order_id: True,
        unstated_conflict.client_order_id: True,
    }
    async with wallet_case.rival.session() as session:
        conflicts = await contradicted_orders(
            session,
            wallet_id=wallet_case.credential.wallet_public_id,
        )
        contradicted, unconfirmed = await wallet_reservation_claims(
            session,
            wallet_case.credential.wallet_public_id,
        )
    assert {item.client_order_id for item in conflicts} == {
        oversized.client_order_id,
        unstated_conflict.client_order_id,
    }
    assert set(contradicted) == {
        oversized.client_order_id,
        unstated_conflict.client_order_id,
    }
    assert unconfirmed == []
    assert contradicted[oversized.client_order_id].counted == Decimal("0.1")

    latest_id = await _newest_observation_id(wallet_case)
    await _corrupt_observation(
        wallet_case,
        latest_id,
        evidence={"inventory": {"BTC": "0.512345"}, "corrupt_balance": "98765.43"},
    )
    messages: list[str] = []
    sink_id = logger.add(messages.append, format="{message}")
    try:
        with pytest.raises(CapsViolationError) as refusal:
            await wallet_case.command(wallet_case.request(0.05, OrderSideEnum.SELL))
    finally:
        logger.remove(sink_id)
    assert refusal.value.cap_type == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    diagnostics = "\n".join([*messages, str(refusal.value), refusal.value.detail])
    assert "0.512345" not in diagnostics
    assert "98765.43" not in diagnostics


async def test_database_errors_during_release_confirmation_are_not_masked(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Propagate database failures from release-confirmation scans without masking them.

    Given: An operator-released order and a database OperationalError during stream_scalars.
    When: operator_releases scans the observation history.
    Then: The OperationalError propagates unchanged and stream cleanup still executes.
    """
    await wallet_case.observation("0.3")
    queued_buy = wallet_case.request(0.1)
    await wallet_case.command(queued_buy)
    async with wallet_case.primary.live_wallet_writer(queued_buy.wallet_public_id) as session:
        await wallet_case.gate().release(session, queued_buy.client_order_id)
        await session.commit()
    await wallet_case.refresh_after(11)

    closed_calls: list[bool] = []

    class _FailingStream:
        """Async scalar stream stub that fails mid-iteration with a database error."""

        def __aiter__(self) -> Self:
            """Return the async iterator."""
            return self

        async def __anext__(self) -> LiveWalletObservation:
            """Raise a simulated database OperationalError."""
            raise OperationalError("SELECT live_wallet_observations", {}, RuntimeError("disk I/O"))

        async def close(self) -> None:
            """Record stream closure."""
            closed_calls.append(True)

    async with wallet_case.rival.session() as session:
        monkeypatch.setattr(
            session,
            "stream_scalars",
            AsyncMock(return_value=_FailingStream()),
        )
        with pytest.raises(OperationalError, match="disk I/O"):
            await operator_releases(session, wallet_case.credential.wallet_public_id)
    assert closed_calls == [True]
