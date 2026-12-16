"""Private open-order and fee evidence for journaled one-shot legs."""

from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.oneshot_roundtrip.venue import BuyVenueProbe
from snapper.application.oneshot_roundtrip.venue import OneShotVenue
from snapper.application.oneshot_roundtrip.venue import VenueObservation
from snapper.application.oneshot_roundtrip.venue import VenueVerdict
from snapper.application.oneshot_roundtrip.venue import _buy_key
from snapper.application.oneshot_roundtrip.venue import _buy_prefix
from snapper.application.oneshot_roundtrip.venue import _key
from snapper.application.oneshot_roundtrip.venue import _record_observation
from snapper.application.oneshot_roundtrip.venue import is_oneshot_client
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.oneshot_roundtrip.venue import venue_evidence
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.config.credentials import CredentialVersion
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import read_loaded_credential_witness
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from tests.application.oneshot_roundtrip.support import EXCHANGE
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
        await session.execute(
            update(VenueEvent)
            .where(VenueEvent.client_order_id == client)
            .values(exchange_order_id=order_id)
        )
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
    client.read_wallet_open_orders = AsyncMock(return_value=())
    client.read_wallet_margin_sizes = AsyncMock(return_value={})
    return client


async def _read(repo: SQLAlchemyRepository, leg: _Leg, now: datetime = NOW) -> VenueVerdict:
    """Read the verdict for a known leg."""
    async with repo.session() as session:
        return await venue_evidence(session, leg.journal_id, leg.command_id, now)


async def _loaded_revision(repo: SQLAlchemyRepository) -> CredentialVersion:
    """Return the seeded executor revision for pre-buy probes."""
    async with repo.session() as session:
        loaded = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert loaded is not None
    return CredentialVersion(loaded[0], WALLET, EXCHANGE, "api_key_secret", loaded[1])


async def test_invalid_or_future_observations_cannot_admit_sell(repo: SQLAlchemyRepository) -> None:
    """Only a currently verified observation of the exact leg can be ready.

    Given: A filled buy and absent, mismatched, malformed, or future observations.
    When: The workflow evaluates proof for that buy.
    Then: The valid observation is ready only within its time window.
    """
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
    """Refresh the live order book while reusing verified fees.

    Given: A filled buy whose fees were verified on the first private read.
    When: The refresh interval elapses and a late unsafe observation arrives.
    Then: The order book is checked again, fee verification is reused, and the incident latches.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    client.has_oneshot_open_orders.assert_awaited_once_with(INSTRUMENT, "venue-buy")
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
    """Known working orders and nonquote fees remain incidents.

    Given: A filled buy and an adverse private venue response.
    When: Another refresh is due or a positive observation is written afterward.
    Then: The recorded incident remains authoritative for the leg.
    """
    leg = await _filled_buy(repo)
    client = _client(open_orders=open_orders, fees=fees)
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    if open_orders:
        client.verify_oneshot_quote_fees.assert_not_awaited()
    later = NOW + timedelta(seconds=11)
    await refresh_venue_evidence(repo, client, leg.revision, later)
    assert client.has_oneshot_open_orders.await_count == (2 if open_orders else 1)
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(
            command_id=leg.command_id, checked_at=later, verdict="ready", scope="account-v1"
        ),
    )
    assert await _read(repo, leg, later) == verdict


async def test_unavailable_private_data_waits_safely(repo: SQLAlchemyRepository) -> None:
    """Unavailable or incomplete private reads leave the leg waiting.

    Given: A filled buy with an unavailable private order read and pending fee details.
    When: The order book responds and the fee proof is still incomplete.
    Then: The latest durable verdict remains waiting.
    """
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
        VenueObservation(
            command_id=leg.command_id, checked_at=refreshed_at, verdict="ready", scope="account-v1"
        ),
    )
    assert await _read(repo, leg, refreshed_at) == "waiting"


async def test_unconfirmed_open_order_does_not_latch(repo: SQLAlchemyRepository) -> None:
    """Confirm unexpected venue orders before halting.

    Given: A private order disappears between the first and second read.
    When: The executor refreshes evidence for a filled buy, then again with
        clear reads.
    Then: The transient result never becomes an incident, proves nothing in
        its own cycle, and a later clear cycle proves cash again.
    """
    leg = await _filled_buy(repo)
    client = _client()
    client.has_oneshot_open_orders.side_effect = [True, False]
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    assert client.has_oneshot_open_orders.await_count == 2
    assert await _read(repo, leg, earlier) == "waiting"
    client.has_oneshot_open_orders.side_effect = None
    client.has_oneshot_open_orders.return_value = False
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"


async def test_buy_claim_requires_private_open_order_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require positive private evidence before a buy claim.

    Given: A locally flat and clear cash scope without fresh private order evidence.
    When: One account-wide read first lists a cash order on the trial pair and
        later a clear account.
    Then: The same snapshot that proves no margin also refuses the pair order,
        and only the fresh clear observation permits a claim.
    """
    now = NOW + timedelta(seconds=11)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).envelope is None
    revision = await _loaded_revision(repo)
    client = _client()
    client.read_wallet_open_orders.return_value = (_PAIR_CASH_ORDER,)
    await refresh_venue_evidence(repo, client, replace(revision, timestamp=now), now)
    client.read_wallet_open_orders.assert_not_awaited()
    await refresh_venue_evidence(repo, client, revision, now)
    client.read_wallet_open_orders.assert_awaited_once_with()
    client.has_oneshot_open_orders.assert_not_awaited()
    assert await _buy_verdict(repo, revision) == "open-order"
    assert (await advance_oneshot(repo, poll)).envelope is None
    assert await journal(repo) is None
    now += timedelta(seconds=6)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).envelope is None
    client.read_wallet_open_orders.return_value = ()
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, poll)).envelope is not None
    client.verify_oneshot_quote_fees.assert_not_awaited()


async def test_late_buy_probe_cannot_replace_new_request(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject a late response after a newer probe is queued.

    Given: A requested private read first hits a busy lock and then starts.
    When: The request expires and is replaced before the read returns.
    Then: The old response cannot permit a buy, but the new clear read can.
    """
    now = NOW + timedelta(seconds=11)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    revision = await _loaded_revision(repo)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None
    client = _client()
    client.read_wallet_open_orders.side_effect = PrivateRestBusyError("busy")
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None

    async def late_response() -> tuple[WalletVenueOrder, ...]:
        nonlocal now
        now += timedelta(seconds=11)
        assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None
        return ()

    client.read_wallet_open_orders.side_effect = late_response
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None
    client.read_wallet_open_orders.side_effect = None
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is not None


@pytest.mark.parametrize(
    "value",
    [
        "{",
        BuyVenueProbe(instrument="ETH-EUR", checked_at=NOW, verdict="ready").model_dump_json(),
        BuyVenueProbe(
            instrument=INSTRUMENT, checked_at=NOW + timedelta(seconds=1), verdict="ready"
        ).model_dump_json(),
        BuyVenueProbe(instrument=INSTRUMENT, checked_at=NOW, verdict="ready").model_dump_json(),
    ],
    ids=["corrupt", "other-instrument", "future", "pair-only-before-account-read"],
)
async def test_invalid_buy_probe_cannot_claim(repo: SQLAlchemyRepository, value: str) -> None:
    """Reject corrupted, wrong-instrument, future and pair-only proof.

    A READY written before the account-wide read existed has no scope. It
    proved only the pair, so it can never permit a buy during the rollout.

    Given: A pre-claim setting that does not prove the configured scope at the current time.
    When: The strategy polls.
    Then: It leaves the journal unstarted.
    """
    revision = await _loaded_revision(repo)
    prefix = _buy_prefix(WALLET, EXCHANGE, (revision.public_id, revision.timestamp))
    async with repo.session() as session:
        row = await session.scalar(
            select(Setting).where(Setting.key == _buy_key(prefix, INSTRUMENT))
        )
        assert row is not None
        row.value = value
        await session.commit()
    assert (await advance_oneshot(repo, request())).envelope is None
    assert await journal(repo) is None


async def test_buy_probe_request_cannot_replace_concurrent_proof(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a proof committed while the strategy is requesting a new read.

    Given: The initial read misses a clear proof that the locked upsert can see.
    When: The strategy tries to queue a request.
    Then: The later poll can claim using the intact proof.
    """
    with monkeypatch.context() as patch:
        patch.setattr(
            "snapper.application.oneshot_roundtrip.venue.oneshot_current_setting",
            AsyncMock(return_value=None),
        )
        assert (await advance_oneshot(repo, request())).envelope is None
    assert (await advance_oneshot(repo, request())).envelope is not None


@pytest.mark.parametrize("error", [PrivateRestBusyError("busy"), TimeoutError()])
async def test_failed_current_open_orders_read_preserves_ready(
    repo: SQLAlchemyRepository, error: Exception
) -> None:
    """Do not revoke a current observation merely because it cannot be refreshed.

    Given: A filled buy with a current positive observation.
    When: The next private read hits a busy lock or times out.
    Then: The original proof remains ready until its original freshness boundary.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"
    client.has_oneshot_open_orders.side_effect = error
    refreshed_at = NOW + timedelta(seconds=5)
    await refresh_venue_evidence(repo, client, leg.revision, refreshed_at)
    assert await _read(repo, leg, refreshed_at) == "ready"
    assert await _read(repo, leg, NOW + timedelta(seconds=10)) == "ready"
    assert await _read(repo, leg, NOW + timedelta(seconds=11)) == "waiting"


async def test_unbound_order_or_credential_never_reaches_private_client(
    repo: SQLAlchemyRepository,
) -> None:
    """An exact command, venue order ID and loaded revision are required.

    Given: A filled command with no venue order ID and a mismatched credential revision.
    When: The observer tries to read or record evidence for an unbound target.
    Then: It makes zero venue requests and the journal keeps waiting.
    """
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
    """Refresh the BUY before SELL admission and wait for the SELL to fill.

    Given: A committed sell claim backed by a verified buy.
    When: The observer refreshes before admission and again before the sell fills.
    Then: The first refresh checks the buy, and the second waits for a filled sell.
    """
    leg = await _filled_buy(repo)
    await record_venue_observation(repo, leg.command_id, "ready")
    now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    claimed = await advance_oneshot(repo, request(Poll(now=now)))
    assert claimed.envelope is not None and claimed.phase == "sell_sent"
    client = _client()
    client.has_oneshot_open_orders.side_effect = PrivateRestBusyError("busy")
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
    """A sell claim waits for a current read and records adverse evidence.

    Given: A filled buy without current private proof.
    When: The authenticated observer finds an open order or a nonquote fee.
    Then: The waiting claim becomes an incident before a sell signal is committed.
    """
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
    """A sell claim needs current private proof at admission.

    Given: A sell claim based on a verified private observation of the buy.
    When: The private proof expires or an adverse observation arrives before admission.
    Then: Admission records the incident and inserts zero sell commands.
    """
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
    """A flat checkpoint needs current venue evidence to finish the run.

    Given: A filled sell and a flat checkpoint that consumed its fills.
    When: The private evidence is stale and an adverse observation is later recorded.
    Then: The run waits at first and subsequently finishes as an incident.
    """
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


_OTHER_PAIR_LEVERAGED = WalletVenueOrder(
    None,
    WalletOrderTerms("ETHEUR", "sell", "limit", Decimal(1), Decimal(2000), 2),
    Decimal(0),
    "O1",
)
_PAIR_CASH_ORDER = WalletVenueOrder(
    None,
    WalletOrderTerms(INSTRUMENT, "buy", "limit", Decimal(1), Decimal(1000), None),
    Decimal(0),
    "O3",
)
_CASH_ORDER = WalletVenueOrder(
    None,
    WalletOrderTerms("ETHEUR", "buy", "limit", Decimal(1), Decimal(1000), None),
    Decimal(0),
    "O2",
)


@pytest.mark.parametrize(
    ("working", "margin", "verdict"),
    [
        ((), {"XBTEUR": WalletMarginSize(long=Decimal("0.1"))}, "margin"),
        ((), {"ETHEUR": WalletMarginSize(Decimal(1), Decimal(1))}, "margin"),
        ((_OTHER_PAIR_LEVERAGED,), {}, "margin"),
        ((_CASH_ORDER,), {"XBTEUR": WalletMarginSize()}, "ready"),
    ],
    ids=["open-long", "equal-opposing-sides", "leveraged-order-on-another-pair", "cash-only"],
)
async def test_buy_probe_refuses_any_open_margin(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    working: tuple[WalletVenueOrder, ...],
    margin: dict[str, WalletMarginSize],
    verdict: str,
) -> None:
    """A fresh account-wide read must show no margin before a buy is claimed.

    The owner decided for the #606 round trip that finished leverage history
    does not block, so this read is the proof that no margin is open now.

    Given: A clear pair and an account read with the stated orders and margin pairs.
    When: The executor answers the pre-buy probe.
    Then: Any open margin pair or working leveraged order, on any pair and even
        when long and short are equal, refuses; a cash-only account is ready.
    """
    now = NOW + timedelta(seconds=11)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).envelope is None
    revision = await _loaded_revision(repo)
    client = _client()
    client.read_wallet_open_orders.return_value = working
    client.read_wallet_margin_sizes.return_value = margin
    await refresh_venue_evidence(repo, client, revision, now)
    assert await _buy_verdict(repo, revision) == verdict
    claimed = (await advance_oneshot(repo, poll)).envelope is not None
    assert claimed is (verdict == "ready")


@pytest.mark.parametrize("failing", ["read_wallet_open_orders", "read_wallet_margin_sizes"])
async def test_failed_margin_read_never_proves_cash(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    """A failed or malformed account read leaves the buy probe unanswered.

    Given: A clear pair, but one account-wide read raises.
    When: The executor answers the pre-buy probe.
    Then: The probe stays requested and no buy is claimed.
    """
    now = NOW + timedelta(seconds=11)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).envelope is None
    revision = await _loaded_revision(repo)
    client = _client()
    getattr(client, failing).side_effect = ValueError("Malformed Kraken margin position")
    await refresh_venue_evidence(repo, client, revision, now)
    assert await _buy_verdict(repo, revision) == "requested"
    assert (await advance_oneshot(repo, poll)).envelope is None


async def _buy_verdict(repo: SQLAlchemyRepository, revision: CredentialVersion) -> str:
    """Read the stored pre-buy probe verdict of the fixture scope."""
    prefix = _buy_prefix(WALLET, EXCHANGE, (revision.public_id, revision.timestamp))
    async with repo.session() as session:
        row = await session.scalar(
            select(Setting).where(
                Setting.key == _buy_key(prefix, INSTRUMENT), Setting.known_to == KNOWN_TO_MAX
            )
        )
    assert row is not None
    return BuyVenueProbe.model_validate_json(row.value).verdict


async def test_margin_after_the_paid_buy_stops_the_run(repo: SQLAlchemyRepository) -> None:
    """Margin opened anywhere on the account after the paid BUY is an incident.

    Finished leverage history no longer blocks, so the exit evidence reads the
    whole account again. A leveraged order on another pair, confirmed by a
    second read, latches a ``margin`` incident instead of cash proof or
    success; a transient listing that clears on the second read proves
    nothing in its cycle but is not an incident.

    Given: A filled buy whose exit evidence is refreshed.
    When: The account lists a leveraged order once, then on both reads.
    Then: The transient read leaves the leg waiting, the confirmed one latches
        ``margin``, and the next poll records the incident.
    """
    leg = await _filled_buy(repo)
    client = _client()
    client.read_wallet_open_orders.side_effect = [(_OTHER_PAIR_LEVERAGED,), ()]
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    assert await _read(repo, leg, earlier) == "waiting"
    client.read_wallet_open_orders.side_effect = None
    client.read_wallet_open_orders.return_value = (_OTHER_PAIR_LEVERAGED,)
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "margin"
    result = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert result.outcome == "incident"
    row = await journal(repo)
    assert row is not None and row.incident_reason == "margin"


async def test_unclassifiable_account_read_after_the_paid_buy_stops_the_run(
    repo: SQLAlchemyRepository,
) -> None:
    """An account read the connector rejects never keeps an earlier READY.

    Given: A filled buy with a READY exit observation.
    When: Both account reads then reject an order, for example one with an
        attached close.
    Then: The leg latches ``margin`` instead of keeping its READY.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    assert await _read(repo, leg, earlier) == "ready"
    client.read_wallet_open_orders.side_effect = ValueError("attached order unsupported")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "margin"


@pytest.mark.parametrize("confirm_error", [TimeoutError(), RuntimeError("busy")])
async def test_adverse_read_whose_confirmation_fails_revokes_ready(
    repo: SQLAlchemyRepository, confirm_error: Exception
) -> None:
    """A contradicting read revokes READY even when its confirmation fails.

    Given: A filled buy with a READY exit observation.
    When: Six seconds later the first account read lists a foreign leveraged
        order and the confirming read raises.
    Then: The leg is no longer ready, and nothing is latched yet.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    assert await _read(repo, leg, earlier) == "ready"
    client.read_wallet_open_orders.side_effect = [(_OTHER_PAIR_LEVERAGED,), confirm_error]
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


async def test_malformed_pair_read_revokes_ready(repo: SQLAlchemyRepository) -> None:
    """An unclassifiable leading pair read revokes an earlier READY.

    Given: A filled buy with a READY exit observation.
    When: The first open-order read for the pair rejects its payload.
    Then: The leg is no longer ready.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    client.has_oneshot_open_orders.side_effect = ValueError("unsupported order")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


async def test_unscoped_exit_ready_proves_nothing(repo: SQLAlchemyRepository) -> None:
    """A pair-only READY from before the account-wide read never proves cash.

    Given: A filled buy whose stored exit READY has no scope.
    When: The evidence is read, and then refreshed by a clear account read.
    Then: The legacy READY is waiting, and the refresh re-verifies the fees
        before it proves cash again.
    """
    leg = await _filled_buy(repo)
    await record_venue_observation(repo, leg.command_id, "ready", NOW - timedelta(seconds=6))
    async with repo.session() as session:
        run = await journal(repo)
        assert run is not None
        row = await session.scalar(select(Setting).where(Setting.key == _key(run.id)))
        assert row is not None
        row.value = VenueObservation(
            command_id=leg.command_id, checked_at=NOW - timedelta(seconds=6), verdict="ready"
        ).model_dump_json()
        await session.commit()
    assert await _read(repo, leg, NOW - timedelta(seconds=6)) == "waiting"
    client = _client()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    client.verify_oneshot_quote_fees.assert_awaited()
    assert await _read(repo, leg) == "ready"


async def test_leveraged_order_counts_before_a_failed_position_read(
    repo: SQLAlchemyRepository,
) -> None:
    """A leveraged working order revokes READY even if OpenPositions then fails.

    Given: A filled buy with a READY exit observation.
    When: The first account read lists a foreign leveraged order, the position
        read and the confirming order read both time out.
    Then: The leg is no longer ready.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    client.read_wallet_open_orders.side_effect = [(_OTHER_PAIR_LEVERAGED,), TimeoutError()]
    client.read_wallet_margin_sizes.side_effect = TimeoutError()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


async def test_malformed_native_order_set_revokes_ready(repo: SQLAlchemyRepository) -> None:
    """A malformed native order set from the parser revokes an earlier READY.

    Given: A filled buy with a READY exit observation.
    When: The pair read raises the parser's ``RuntimeError`` for a malformed set.
    Then: The leg is no longer ready.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    client.has_oneshot_open_orders.side_effect = RuntimeError("malformed open-orders set")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


@pytest.mark.parametrize(
    "error", [TimeoutError(), ConnectionError("reset"), PrivateRestBusyError("busy")]
)
async def test_clean_transient_failure_keeps_ready(
    repo: SQLAlchemyRepository, error: Exception
) -> None:
    """A transient failure with no adverse data keeps the earlier READY.

    Given: A filled buy with a READY exit observation.
    When: The first read of the next cycle fails with a timeout, a connection
        error or a busy private lock.
    Then: The earlier READY still stands.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    client.has_oneshot_open_orders.side_effect = error
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"


async def test_adverse_read_is_stored_before_its_confirmation(
    repo: SQLAlchemyRepository,
) -> None:
    """A concurrent admission sees the revocation while confirmation is pending.

    Given: A filled buy with a READY exit observation.
    When: The first account read lists a foreign leveraged order, and the
        evidence is read during the confirming call.
    Then: The leg already reads as not ready during that call.
    """
    leg = await _filled_buy(repo)
    client = _client()
    earlier = NOW - timedelta(seconds=6)
    await refresh_venue_evidence(repo, client, leg.revision, earlier)
    seen: list[VenueVerdict] = []

    async def confirming() -> tuple[WalletVenueOrder, ...]:
        """Record what an overlapping admission would read, then clear."""
        seen.append(await _read(repo, leg))
        return ()

    reads = iter([(_OTHER_PAIR_LEVERAGED,)])

    async def account_read() -> tuple[WalletVenueOrder, ...]:
        """Return the leveraged order once, then defer to the confirming read."""
        first = next(reads, None)
        return first if first is not None else await confirming()

    client.read_wallet_open_orders.side_effect = account_read
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert seen == ["waiting"]
    assert await _read(repo, leg) == "waiting"
