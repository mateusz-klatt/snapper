"""Private open-order and fee evidence for journaled one-shot legs."""

from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select

from snapper.application.oneshot_roundtrip.venue import OneShotVenue
from snapper.application.oneshot_roundtrip.venue import VenueObservation
from snapper.application.oneshot_roundtrip.venue import VenueVerdict
from snapper.application.oneshot_roundtrip.venue import _key
from snapper.application.oneshot_roundtrip.venue import _record_observation
from snapper.application.oneshot_roundtrip.venue import is_oneshot_client
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.oneshot_roundtrip.venue import venue_evidence
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.config.credentials import CredentialVersion
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Fill
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import fill_command
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import later
from tests.application.oneshot_roundtrip.support import record_venue_observation
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.test_lifecycle import _claim_sell
from tests.application.oneshot_roundtrip.test_review_fixes import _prove


@dataclass(frozen=True)
class _Leg:
    """Journal and version identities for a filled buy."""

    journal_id: int
    command_id: str
    client_id: str
    revision: CredentialVersion


async def _filled_buy(repo: SQLAlchemyRepository, order_id: str | None = "venue-buy") -> _Leg:
    """Prepare a filled buy with an unobserved private venue state."""
    client, _instrument_id = await _prove(repo)
    row = await journal(repo)
    assert row is not None and row.phase == "buy_filled" and row.buy_command_public_id is not None
    async with repo.session() as session:
        order = await session.scalar(select(Order).where(Order.client_order_id == client))
        assert order is not None
        order.exchange_order_id = order_id
        await session.execute(delete(Setting).where(Setting.key == _key(row.id)))
        await session.commit()
    return _Leg(
        row.id,
        row.buy_command_public_id,
        client,
        CredentialVersion(
            row.credential_public_id,
            row.wallet_public_id,
            row.exchange,
            "api_key_secret",
            row.credential_timestamp,
        ),
    )


def _client(*, open_orders: bool = False, fees: bool | None = True) -> MagicMock:
    """Build the simulated private reader."""
    client = MagicMock(spec=OneShotVenue)
    client.has_oneshot_open_orders = AsyncMock(return_value=open_orders)
    client.verify_oneshot_quote_fees = AsyncMock(return_value=fees)
    return client


async def _read(repo: SQLAlchemyRepository, leg: _Leg, now: datetime = NOW) -> VenueVerdict:
    """Read the verdict for a known leg."""
    async with repo.session() as session:
        return await venue_evidence(session, leg.journal_id, leg.command_id, now)


async def test_invalid_or_future_observations_cannot_admit_sell(repo: SQLAlchemyRepository) -> None:
    """Only a currently verified observation of the exact leg can be ready."""
    leg = await _filled_buy(repo)
    assert await _read(repo, leg) == "waiting"
    await record_venue_observation(repo, "unrelated-command", "ready")
    assert await _read(repo, leg) == "waiting"
    async with repo.session() as session:
        assert await venue_evidence(session, leg.journal_id, None, NOW) == "waiting"
        row = await session.scalar(select(Setting).where(Setting.key == _key(leg.journal_id)))
        assert row is not None
        row.value = "{"
        await session.commit()
    assert await _read(repo, leg) == "waiting"
    future = NOW + timedelta(seconds=1)
    await record_venue_observation(repo, leg.command_id, "ready", future)
    assert await _read(repo, leg) == "waiting"
    assert await _read(repo, leg, future) == "ready"
    assert await _read(repo, leg, future + timedelta(seconds=11)) == "waiting"


async def test_private_refresh_reuses_verified_fees_and_refreshes_orders(
    repo: SQLAlchemyRepository,
) -> None:
    """Refresh the live order book without repeating immutable fee proof."""
    leg = await _filled_buy(repo)
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    client.has_oneshot_open_orders.assert_awaited_once_with(INSTRUMENT)
    client.verify_oneshot_quote_fees.assert_awaited_once_with("venue-buy", INSTRUMENT, QUANTITY)
    assert await _read(repo, leg) == "ready"
    await refresh_venue_evidence(repo, client, leg.revision, NOW + timedelta(seconds=1))
    client.has_oneshot_open_orders.assert_awaited_once()
    refreshed_at = NOW + timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, refreshed_at)
    assert client.has_oneshot_open_orders.await_count == 2
    client.verify_oneshot_quote_fees.assert_awaited_once()
    assert await _read(repo, leg, NOW + timedelta(seconds=11)) == "ready"
    async with repo.session() as session:
        versions = await session.scalar(
            select(func.count(Setting.id)).where(Setting.key == _key(leg.journal_id))
        )
    assert versions == 2
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=NOW, verdict="open-order"),
    )
    assert await _read(repo, leg, refreshed_at) == "open-order"


@pytest.mark.parametrize(
    ("open_orders", "fees", "verdict"),
    [(True, True, "open-order"), (False, False, "fee-asset")],
)
async def test_unsafe_venue_evidence_latches(
    repo: SQLAlchemyRepository, open_orders: bool, fees: bool, verdict: VenueVerdict
) -> None:
    """Known working orders and nonquote fees remain incidents."""
    leg = await _filled_buy(repo)
    client = _client(open_orders=open_orders, fees=fees)
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    if open_orders:
        client.verify_oneshot_quote_fees.assert_not_awaited()
    later = NOW + timedelta(seconds=11)
    await refresh_venue_evidence(repo, client, leg.revision, later)
    client.has_oneshot_open_orders.assert_awaited_once()
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=later, verdict="ready"),
    )
    assert await _read(repo, leg, later) == verdict


async def test_unavailable_private_data_waits_safely(repo: SQLAlchemyRepository) -> None:
    """Unavailable or incomplete private reads never produce readiness."""
    leg = await _filled_buy(repo)
    client = _client(fees=None)
    client.has_oneshot_open_orders.side_effect = RuntimeError("offline")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"
    client.has_oneshot_open_orders.side_effect = None
    refreshed_at = NOW + timedelta(seconds=5)
    await refresh_venue_evidence(repo, client, leg.revision, refreshed_at)
    assert await _read(repo, leg, refreshed_at) == "waiting"
    client.verify_oneshot_quote_fees.assert_awaited_once()
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=refreshed_at, verdict="ready"),
    )
    assert await _read(repo, leg, refreshed_at) == "waiting"


async def test_failed_current_open_orders_read_withdraws_ready(repo: SQLAlchemyRepository) -> None:
    """A later unavailable read withdraws otherwise fresh positive evidence."""
    leg = await _filled_buy(repo)
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"
    client.has_oneshot_open_orders.side_effect = TimeoutError()
    refreshed_at = NOW + timedelta(seconds=5)
    await refresh_venue_evidence(repo, client, leg.revision, refreshed_at)
    assert await _read(repo, leg, refreshed_at) == "waiting"


async def test_unbound_order_or_credential_never_reaches_private_client(
    repo: SQLAlchemyRepository,
) -> None:
    """An exact command, venue order ID and loaded revision are required."""
    leg = await _filled_buy(repo, order_id=None)
    client = _client()
    assert await is_oneshot_client(repo, leg.client_id, WALLET)
    assert not await is_oneshot_client(repo, "ordinary-order", WALLET)
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    await refresh_venue_evidence(
        repo, client, replace(leg.revision, timestamp=NOW + timedelta(seconds=1)), NOW
    )
    client.has_oneshot_open_orders.assert_not_awaited()
    proof = VenueObservation(command_id="other-command", checked_at=NOW, verdict="ready")
    await _record_observation(repo, leg.journal_id, proof)
    await _record_observation(repo, leg.journal_id + 1, proof)
    assert await _read(repo, leg) == "waiting"


async def test_sell_claim_keeps_buy_evidence_current_until_admission(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refresh the BUY before SELL admission and wait for an admitted SELL to fill."""
    leg = await _filled_buy(repo)
    await record_venue_observation(repo, leg.command_id, "ready")
    now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    claimed = await advance_oneshot(repo, request(Poll(now=now)))
    assert claimed.envelope is not None and claimed.phase == "sell_sent"
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, now)
    client.has_oneshot_open_orders.assert_awaited_once()
    admitted = await admit_oneshot(
        repo,
        admission(
            claimed.envelope.public_id,
            Admit(now=now, strength=0.0, command_side="sell", position=float(QUANTITY)),
        ),
    )
    assert admitted.command_public_id is not None
    await refresh_venue_evidence(repo, client, leg.revision, now)
    client.has_oneshot_open_orders.assert_awaited_once()
    assert (await advance_oneshot(repo, request(Poll(now=later())))).phase == "done"
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=later(), verdict="open-order"),
    )
    assert await _read(repo, leg, now) == "ready"


@pytest.mark.parametrize(
    ("open_orders", "fees", "reason"),
    [(True, True, "open-order"), (False, False, "fee-asset")],
)
async def test_sell_claim_waits_for_current_private_proof_then_incidents(
    repo: SQLAlchemyRepository, open_orders: bool, fees: bool, reason: str
) -> None:
    """Without a current read the claim waits, and actual adverse evidence stops it."""
    leg = await _filled_buy(repo)
    poll = request(Poll(now=NOW + timedelta(seconds=6)))
    waiting = await advance_oneshot(repo, poll)
    assert waiting.phase == "buy_filled" and waiting.envelope is None
    if open_orders:
        await record_venue_observation(repo, leg.command_id, "ready", NOW - timedelta(seconds=11))
        stale = await advance_oneshot(repo, poll)
        assert stale.phase == "buy_filled" and stale.envelope is None
    await refresh_venue_evidence(
        repo, _client(open_orders=open_orders, fees=fees), leg.revision, NOW
    )
    stopped = await advance_oneshot(repo, poll)
    row = await journal(repo)
    assert stopped.outcome == "incident" and stopped.envelope is None
    assert row is not None and row.incident_reason == reason


@pytest.mark.parametrize("reason", ["venue-evidence", "open-order", "fee-asset"])
async def test_sell_admission_also_requires_current_private_proof(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """A committed sell claim loses admission when the private proof expires or is adverse."""
    leg = await _filled_buy(repo)
    await refresh_venue_evidence(repo, _client(), leg.revision, NOW)
    claimed = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert claimed.envelope is not None
    now = NOW + timedelta(seconds=11)
    if reason != "venue-evidence":
        proof = VenueObservation.model_validate(
            {"command_id": leg.command_id, "checked_at": now, "verdict": reason}
        )
        await _record_observation(repo, leg.journal_id, proof)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    admitted = await admit_oneshot(
        repo,
        admission(
            claimed.envelope.public_id,
            Admit(now=now, strength=0.0, command_side="sell", position=float(QUANTITY)),
        ),
    )
    row = await journal(repo)
    assert admitted.handled and admitted.command_public_id is None
    assert row is not None and row.incident_reason == reason


@pytest.mark.parametrize("reason", ["open-order", "fee-asset"])
async def test_sell_success_requires_the_sell_legs_current_private_proof(
    repo: SQLAlchemyRepository, reason: str
) -> None:
    """A flat checkpoint cannot finish the run while venue evidence waits or is unsafe."""
    client, instrument_id = await _claim_sell(repo)
    row = await journal(repo)
    assert row is not None and row.sell_command_public_id is not None
    fill = Fill("sell")
    fill.scope_sequence = 2
    watermark = await fill_command(repo, row.sell_command_public_id, client, instrument_id, fill)
    await set_position(repo, 0.0, watermark)
    poll = request(Poll(now=NOW + timedelta(seconds=8)))
    await record_venue_observation(
        repo, row.sell_command_public_id, "ready", NOW - timedelta(seconds=11)
    )
    waiting = await advance_oneshot(repo, poll)
    assert waiting.phase == "sell_sent" and waiting.outcome is None
    await record_venue_observation(repo, row.sell_command_public_id, reason)
    stopped = await advance_oneshot(repo, poll)
    done = await journal(repo)
    assert stopped.outcome == "incident"
    assert done is not None and done.incident_reason == reason
