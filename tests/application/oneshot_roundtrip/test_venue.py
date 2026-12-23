"""Private open-order and fee evidence for journaled one-shot legs."""

import asyncio
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip import venue
from snapper.application.oneshot_roundtrip.records import AdmissionResult
from snapper.application.oneshot_roundtrip.venue import BuyVenueProbe
from snapper.application.oneshot_roundtrip.venue import OneShotVenue
from snapper.application.oneshot_roundtrip.venue import VenueObservation
from snapper.application.oneshot_roundtrip.venue import VenueVerdict
from snapper.application.oneshot_roundtrip.venue import _buy_key
from snapper.application.oneshot_roundtrip.venue import _buy_prefix
from snapper.application.oneshot_roundtrip.venue import _key
from snapper.application.oneshot_roundtrip.venue import _record_observation
from snapper.application.oneshot_roundtrip.venue import is_oneshot_client
from snapper.application.oneshot_roundtrip.venue import keep_venue_evidence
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
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import record_venue_observation
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.test_lifecycle import _claim_sell
from tests.application.oneshot_roundtrip.test_review_fixes import _prove

_PROVEN_AT = NOW - timedelta(seconds=30)
"""Time of an account read that is due again at the fixture clock."""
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


def _client(*working: WalletVenueOrder, fees: bool | None = True) -> MagicMock:
    """Build the simulated private reader of an account with these working orders."""
    client = MagicMock(spec=OneShotVenue)
    client.verify_oneshot_quote_fees = AsyncMock(return_value=fees)
    client.read_wallet_open_orders = AsyncMock(return_value=working)
    client.read_wallet_margin_sizes = AsyncMock(return_value={})
    return client


async def _prove_leg(
    repo: SQLAlchemyRepository, client: MagicMock, leg: _Leg, at: datetime = _PROVEN_AT
) -> None:
    """Verify the fees of a filled leg, then read the account at the stated time."""
    await refresh_venue_evidence(repo, client, leg.revision, at - timedelta(seconds=5))
    await refresh_venue_evidence(repo, client, leg.revision, at)


async def _read(repo: SQLAlchemyRepository, leg: _Leg, now: datetime = NOW) -> VenueVerdict:
    """Read the verdict for a known leg."""
    async with repo.session() as session:
        return await venue_evidence(session, leg.journal_id, leg.command_id, now)


async def _forget_buy_probe(repo: SQLAlchemyRepository) -> None:
    """Remove the clear account read that the shared fixture starts with."""
    async with repo.session() as session:
        await session.execute(delete(Setting).where(Setting.key.startswith("oneshot-buy-")))
        await session.commit()


async def _buy_slot(session: AsyncSession, revision: CredentialVersion) -> Setting:
    """Return the current pre-buy probe row of the fixture scope."""
    prefix = _buy_prefix(WALLET, EXCHANGE, (revision.public_id, revision.timestamp))
    rows = await session.scalars(
        select(Setting).where(
            Setting.key == _buy_key(prefix, INSTRUMENT), Setting.known_to == KNOWN_TO_MAX
        )
    )
    return rows.one()


async def _overwrite_buy_slot(
    repo: SQLAlchemyRepository, revision: CredentialVersion, value: str
) -> None:
    """Replace the stored pre-buy probe, as another writer would."""
    async with repo.session() as session:
        (await _buy_slot(session, revision)).value = value
        await session.commit()


async def _buy_verdict(repo: SQLAlchemyRepository, revision: CredentialVersion) -> str:
    """Read the stored pre-buy probe verdict of the fixture scope."""
    async with repo.session() as session:
        value = (await _buy_slot(session, revision)).value
    return BuyVenueProbe.model_validate_json(value).verdict


async def _admit_exit(repo: SQLAlchemyRepository, signal_id: str, now: datetime) -> AdmissionResult:
    """Route a claimed exit to its admission while the engine holds the bought lot."""
    chosen = Admit(now=now, strength=0.0, command_side="sell", position=float(QUANTITY))
    return await admit_oneshot(repo, admission(signal_id, chosen))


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
    assert await _read(repo, leg, future + timedelta(seconds=30)) == "ready"
    assert await _read(repo, leg, future + timedelta(seconds=31)) == "waiting"


async def test_verified_fees_are_kept_while_the_account_is_read_again(
    repo: SQLAlchemyRepository,
) -> None:
    """Verify the fees once and repeat only the account read.

    Given: A filled buy whose fees and account were never read.
    When: The executor refreshes its evidence over the next minute, and a late
        unsafe observation arrives.
    Then: The first pass verifies the fees, each due pass after it reads the
        account once, and the incident latches.
    """
    leg = await _filled_buy(repo)
    client = _client()
    fees_at = NOW - timedelta(seconds=5)
    await refresh_venue_evidence(repo, client, leg.revision, fees_at)
    client.verify_oneshot_quote_fees.assert_awaited_once_with("venue-buy", INSTRUMENT, QUANTITY)
    client.read_wallet_open_orders.assert_not_awaited()
    assert await _read(repo, leg) == "waiting"
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    client.read_wallet_open_orders.assert_awaited_once_with()
    client.read_wallet_margin_sizes.assert_awaited_once_with()
    assert await _read(repo, leg) == "ready"
    await refresh_venue_evidence(repo, client, leg.revision, NOW + timedelta(seconds=29))
    client.read_wallet_open_orders.assert_awaited_once()
    refreshed_at = NOW + timedelta(seconds=30)
    await refresh_venue_evidence(repo, client, leg.revision, refreshed_at)
    assert client.read_wallet_open_orders.await_count == 2
    client.verify_oneshot_quote_fees.assert_awaited_once()
    assert await _read(repo, leg, refreshed_at + timedelta(seconds=30)) == "ready"
    async with repo.session() as session:
        versions = await session.scalar(
            select(func.count(Setting.id)).where(Setting.key == _key(leg.journal_id))
        )
    assert versions == 3
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=NOW, verdict="open-order"),
    )
    assert await _read(repo, leg, refreshed_at) == "open-order"


async def test_each_refresh_makes_one_round_of_reads(repo: SQLAlchemyRepository) -> None:
    """Leave the connection to other readers after one leg, whatever else is due.

    Given: A filled buy without evidence, and a second scope of the same wallet
        that waits for its account read before it may buy.
    When: The executor looks for due evidence three times in the same moment.
    Then: It proves the exit's fees first, answers the buy next, and then has
        nothing to ask.
    """
    leg = await _filled_buy(repo)
    await _forget_buy_probe(repo)
    prefix = _buy_prefix(WALLET, EXCHANGE, (leg.revision.public_id, leg.revision.timestamp))
    probe = BuyVenueProbe(instrument="ETH-EUR", checked_at=NOW, verdict="requested")
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": NOW}
    key = _buy_key(prefix, "ETH-EUR")
    await persist(repo, Setting(key=key, value=probe.model_dump_json(), category="risk", **clock))
    client = _client()
    asked = [await refresh_venue_evidence(repo, client, leg.revision, NOW)]
    client.verify_oneshot_quote_fees.assert_awaited_once()
    client.read_wallet_open_orders.assert_not_awaited()
    asked += [await refresh_venue_evidence(repo, client, leg.revision, NOW) for _ in range(2)]
    client.verify_oneshot_quote_fees.assert_awaited_once()
    client.read_wallet_open_orders.assert_awaited_once()
    assert asked == [True, True, False]


async def test_leg_without_evidence_goes_before_one_that_is_due_again(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serve the leg that has waited longest, so none is left out.

    Given: Two legs that need private evidence, and the first one was read before.
    When: The executor makes one round of reads.
    Then: The round belongs to the leg that was never read.
    """
    leg = await _filled_buy(repo)
    read = VenueObservation(command_id="read", checked_at=_PROVEN_AT, verdict="waiting")
    targets = [
        (venue._VenueTarget(leg.journal_id, name, name, INSTRUMENT, QUANTITY), seen)
        for name, seen in (("read", read), ("unread", None))
    ]
    monkeypatch.setattr(venue, "_venue_work", AsyncMock(return_value=targets))
    client = _client()
    assert await refresh_venue_evidence(repo, client, leg.revision, NOW)
    client.verify_oneshot_quote_fees.assert_awaited_once_with("unread", INSTRUMENT, QUANTITY)


@pytest.mark.parametrize("asked", [True, False], ids=["round-of-reads", "nothing-due"])
async def test_loss_guard_gets_its_sample_between_two_rounds(
    monkeypatch: pytest.MonkeyPatch, asked: bool
) -> None:
    """Hold the next round back until the loss guard has read the account.

    Given: An executor that looks for due evidence, and a loss guard that stores
        a valid sample at every third look.
    When: Every look finds something to ask Kraken, or none does.
    Then: One sample lies between two rounds, but looks without a round go on
        at once.
    """
    monkeypatch.setattr(venue, "_LOOP_PAUSE", 0.0)
    events: list[str] = []
    looks = iter(range(9))

    async def refresh() -> bool:
        """Note one look for due evidence."""
        events.append("look")
        return asked

    def running() -> bool:
        """Let the loss guard finish a sample after every third pass of the loop."""
        look = next(looks, None)
        if look is not None and look % 3 == 2:
            events.append("sample")
        return look is not None

    await keep_venue_evidence(refresh, lambda: events.count("sample"), running)
    looked = ["look", "sample", "look"] if asked else ["look", "look", "sample", "look"]
    assert events[: len(looked)] == looked
    assert events.count("look") == (4 if asked else 9)


async def test_sample_from_inside_a_round_does_not_open_the_next(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wait for a loss sample that was stored after the round.

    Given: A loss guard whose sample ends while a round of reads is under way.
    When: The executor looks again and no further sample comes.
    Then: No second round starts.
    """
    monkeypatch.setattr(venue, "_LOOP_PAUSE", 0.0)
    events: list[str] = []
    looks = iter(range(5))

    async def refresh() -> bool:
        """Finish a loss sample and then the round itself."""
        events.extend(["sample", "round"])
        return True

    await keep_venue_evidence(
        refresh, lambda: events.count("sample"), lambda: next(looks, None) is not None
    )
    assert events == ["sample", "round"]


async def test_loss_guard_that_cannot_read_does_not_hold_the_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Go on with the evidence when no loss sample comes at all.

    Given: A loss guard that never stores a valid sample.
    When: The executor waits for one after a round of reads.
    Then: The next round starts once the longest wait is over, and not before.
    """
    monkeypatch.setattr(venue, "_LOOP_PAUSE", 0.001)
    monkeypatch.setattr(venue, "_GUARD_TURN_LIMIT", 0.05)
    clock = asyncio.get_running_loop().time
    rounds: list[float] = []

    async def refresh() -> bool:
        """Note when a round of reads starts."""
        rounds.append(clock())
        return True

    await keep_venue_evidence(refresh, lambda: 0, lambda: len(rounds) < 2)
    assert rounds[1] - rounds[0] >= 0.05


async def test_completed_leg_still_listed_as_open_does_not_block(
    repo: SQLAlchemyRepository,
) -> None:
    """Ignore only the completed leg when Kraken briefly still lists it.

    Given: A filled buy that the account read still lists on its pair.
    When: The executor reads the account, and a later read also lists another
        order on that pair.
    Then: The first read proves cash and only the other order is an incident.
    """
    leg = await _filled_buy(repo)
    own = replace(_PAIR_CASH_ORDER, exchange_id="venue-buy")
    client = _client(own)
    await _prove_leg(repo, client, leg)
    assert await _read(repo, leg, _PROVEN_AT) == "ready"
    client.read_wallet_open_orders.return_value = (own, _PAIR_CASH_ORDER)
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "open-order"


@pytest.mark.parametrize(
    ("working", "fees", "verdict"),
    [((_PAIR_CASH_ORDER,), True, "open-order"), ((), False, "fee-asset")],
)
async def test_unsafe_venue_evidence_latches(
    repo: SQLAlchemyRepository,
    working: tuple[WalletVenueOrder, ...],
    fees: bool,
    verdict: VenueVerdict,
) -> None:
    """Known working orders and nonquote fees remain incidents.

    Given: A filled buy and an adverse private venue response.
    When: Another refresh is due or a positive observation is written afterward.
    Then: The recorded incident remains authoritative for the leg.
    """
    leg = await _filled_buy(repo)
    client = _client(*working, fees=fees)
    await _prove_leg(repo, client, leg, NOW)
    reads = client.read_wallet_open_orders.await_count
    assert reads == (2 if working else 0)
    later = NOW + timedelta(seconds=61)
    await refresh_venue_evidence(repo, client, leg.revision, later)
    assert client.read_wallet_open_orders.await_count == reads
    client.verify_oneshot_quote_fees.assert_awaited_once()
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(
            command_id=leg.command_id, checked_at=later, verdict="ready", scope="account-v1"
        ),
    )
    assert await _read(repo, leg, later) == verdict


async def test_unavailable_fee_details_wait_safely(repo: SQLAlchemyRepository) -> None:
    """Unavailable or incomplete fee reads leave the leg waiting.

    Given: A filled buy whose ledger entries are not complete yet.
    When: The next fee read fails and the one after it verifies the fees.
    Then: The leg waits, nothing reads the account before the fees are
        verified, and a positive observation of the same time is rejected.
    """
    leg = await _filled_buy(repo)
    client = _client()
    client.verify_oneshot_quote_fees.side_effect = [None, RuntimeError("offline"), True]
    for seconds in (15, 10, 5):
        assert await _read(repo, leg) == "waiting"
        client.read_wallet_open_orders.assert_not_awaited()
        await refresh_venue_evidence(repo, client, leg.revision, NOW - timedelta(seconds=seconds))
    assert client.verify_oneshot_quote_fees.await_count == 3
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(
            command_id=leg.command_id,
            checked_at=NOW - timedelta(seconds=5),
            verdict="ready",
            scope="account-v1",
        ),
    )
    assert await _read(repo, leg) == "waiting"
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"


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
    client.read_wallet_open_orders.side_effect = [(_PAIR_CASH_ORDER,), (), ()]
    earlier = NOW - timedelta(seconds=5)
    await _prove_leg(repo, client, leg, earlier)
    assert client.read_wallet_open_orders.await_count == 2
    assert await _read(repo, leg, earlier) == "waiting"
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "ready"
    client.verify_oneshot_quote_fees.assert_awaited_once()


async def test_two_different_contradictions_do_not_latch(repo: SQLAlchemyRepository) -> None:
    """Two reads that contradict cash in different ways prove neither.

    Given: A filled buy with a proven account.
    When: One read lists an order on the pair and the confirming read lists
        only a leveraged order on another pair.
    Then: The leg waits without an incident.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await _prove_leg(repo, client, leg)
    client.read_wallet_open_orders.side_effect = [(_PAIR_CASH_ORDER,), (_OTHER_PAIR_LEVERAGED,)]
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


async def test_buy_claim_requires_private_open_order_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require positive private evidence before a buy claim.

    Given: A locally flat and clear cash scope without private order evidence.
    When: One account-wide read first lists a cash order on the trial pair and
        later a clear account.
    Then: The same snapshot that proves no margin also refuses the pair order,
        and only the fresh clear observation permits a claim.
    """
    await _forget_buy_probe(repo)
    now = NOW
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    assert (await advance_oneshot(repo, request())).waiting == "venue-evidence"
    revision = await _loaded_revision(repo)
    client = _client(_PAIR_CASH_ORDER)
    other_revision = replace(revision, timestamp=NOW + timedelta(seconds=1))
    await refresh_venue_evidence(repo, client, other_revision, now)
    client.read_wallet_open_orders.assert_not_awaited()
    await refresh_venue_evidence(repo, client, revision, now)
    client.read_wallet_open_orders.assert_awaited_once_with()
    assert await _buy_verdict(repo, revision) == "open-order"
    refused = await advance_oneshot(repo, request())
    assert refused.envelope is None and refused.waiting == "venue-evidence"
    assert await journal(repo) is None
    now += timedelta(seconds=6)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).envelope is None
    client.read_wallet_open_orders.return_value = ()
    await refresh_venue_evidence(repo, client, revision, now)
    claimed = await advance_oneshot(repo, poll)
    assert claimed.envelope is not None and claimed.waiting is None
    client.verify_oneshot_quote_fees.assert_not_awaited()


async def test_read_answers_a_buy_request_renewed_meanwhile(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a good read although the strategy asked again while it was running.

    Given: A buy request that has waited 20 seconds for its turn.
    When: The account read takes 15 seconds, and the strategy renews the request
        in that time.
    Then: The buy is claimed on this read.
    """
    await _forget_buy_probe(repo)
    now = NOW
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    revision = await _loaded_revision(repo)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).waiting == "venue-evidence"
    now += timedelta(seconds=20)

    async def slow_answer() -> tuple[WalletVenueOrder, ...]:
        """Answer after the strategy has replaced its first request."""
        nonlocal now
        now += timedelta(seconds=15)
        assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None
        async with repo.session() as session:
            assert (await _buy_slot(session, revision)).timestamp == now
        return ()

    client = _client()
    client.read_wallet_open_orders.side_effect = slow_answer
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is not None
    client.read_wallet_open_orders.assert_awaited_once()


async def test_buy_answer_never_replaces_another_result(repo: SQLAlchemyRepository) -> None:
    """Store a read only as long as somebody still asks for it.

    Given: A buy request whose account read is under way.
    When: Another read finds margin and stores that before this one returns clear.
    Then: The buy stays refused.
    """
    revision = await _loaded_revision(repo)
    asked, margin = (
        BuyVenueProbe(instrument=INSTRUMENT, checked_at=NOW, verdict=verdict, scope="account-v1")
        for verdict in ("requested", "margin")
    )
    await _overwrite_buy_slot(repo, revision, asked.model_dump_json())

    async def late_answer() -> tuple[WalletVenueOrder, ...]:
        """Answer after the other result was stored."""
        await _overwrite_buy_slot(repo, revision, margin.model_dump_json())
        return ()

    client = _client()
    client.read_wallet_open_orders.side_effect = late_answer
    assert await refresh_venue_evidence(repo, client, revision, NOW)
    assert await _buy_verdict(repo, revision) == "margin"
    assert (await advance_oneshot(repo, request())).envelope is None


async def test_buy_answer_that_took_too_long_cannot_claim(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Count the age of a read from its start, not from the renewed request.

    Given: A requested private read that first fails and then starts again.
    When: The read returns after a minute, when the strategy has renewed its request.
    Then: The old response cannot permit a buy, but the new clear read can.
    """
    await _forget_buy_probe(repo)
    now = NOW
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    revision = await _loaded_revision(repo)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None
    client = _client()
    client.read_wallet_open_orders.side_effect = ccxt.NetworkError("connection reset")
    await refresh_venue_evidence(repo, client, revision, now)
    assert (await advance_oneshot(repo, request(Poll(now=now)))).envelope is None

    async def late_response() -> tuple[WalletVenueOrder, ...]:
        """Answer only after the strategy has replaced its expired request."""
        nonlocal now
        now += timedelta(seconds=61)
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
    await _overwrite_buy_slot(repo, await _loaded_revision(repo), value)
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


@pytest.mark.parametrize(
    "error",
    [
        TimeoutError(),
        ConnectionError("reset"),
        ccxt.RequestTimeout("no answer"),
        ccxt.RateLimitExceeded("EAPI:Rate limit exceeded"),
    ],
)
async def test_transient_failure_keeps_ready_until_it_expires(
    repo: SQLAlchemyRepository, error: Exception
) -> None:
    """Do not revoke a current observation merely because it cannot be refreshed.

    Given: A filled buy with a READY exit observation.
    When: The next account read times out, loses its connection or meets the
        venue's rate limit.
    Then: The earlier READY stands until 30 seconds after its own read.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await _prove_leg(repo, client, leg)
    client.read_wallet_open_orders.side_effect = error
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert client.read_wallet_open_orders.await_count == 2
    assert await _read(repo, leg, _PROVEN_AT + timedelta(seconds=30)) == "ready"
    assert await _read(repo, leg, _PROVEN_AT + timedelta(seconds=31)) == "waiting"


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
    client.verify_oneshot_quote_fees.assert_not_awaited()
    client.read_wallet_open_orders.assert_not_awaited()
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
    now = NOW + timedelta(seconds=6)
    await record_venue_observation(repo, leg.command_id, "ready", now - timedelta(seconds=30))
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    claimed = await advance_oneshot(repo, request(Poll(now=now)))
    assert claimed.envelope is not None and claimed.phase == "sell_sent"
    client = _client()
    client.read_wallet_open_orders.side_effect = ccxt.NetworkError("connection reset")
    await refresh_venue_evidence(repo, client, leg.revision, now)
    client.read_wallet_open_orders.assert_awaited_once()
    client.verify_oneshot_quote_fees.assert_not_awaited()
    admitted = await _admit_exit(repo, claimed.envelope.public_id, now)
    assert admitted.command_public_id is not None
    await refresh_venue_evidence(repo, client, leg.revision, now)
    client.read_wallet_open_orders.assert_awaited_once()
    assert (await advance_oneshot(repo, request(Poll(now=later())))).phase == "done"
    await _record_observation(
        repo,
        leg.journal_id,
        VenueObservation(command_id=leg.command_id, checked_at=later(), verdict="open-order"),
    )
    assert await _read(repo, leg, now) == "ready"


@pytest.mark.parametrize(
    ("working", "fees", "reason"),
    [((_PAIR_CASH_ORDER,), True, "open-order"), ((), False, "fee-asset")],
)
async def test_sell_claim_waits_for_current_private_proof_then_incidents(
    repo: SQLAlchemyRepository, working: tuple[WalletVenueOrder, ...], fees: bool, reason: str
) -> None:
    """A sell claim waits for a current read and records adverse evidence.

    Given: A filled buy without current private proof.
    When: The authenticated observer finds an open order or a nonquote fee.
    Then: The waiting claim becomes an incident before a sell signal is committed.
    """
    leg = await _filled_buy(repo)
    poll = request(Poll(now=NOW + timedelta(seconds=6)))
    waiting = await advance_oneshot(repo, poll)
    assert waiting.phase == "buy_filled" and waiting.waiting == "venue-evidence"
    if working:
        await record_venue_observation(repo, leg.command_id, "ready", NOW - timedelta(seconds=61))
        stale = await advance_oneshot(repo, poll)
        assert stale.phase == "buy_filled" and stale.waiting == "venue-evidence"
    await refresh_venue_evidence(repo, _client(*working, fees=fees), leg.revision, NOW)
    stopped = await advance_oneshot(repo, poll)
    row = await journal(repo)
    assert stopped.outcome == "incident" and stopped.envelope is None
    assert row is not None and row.incident_reason == reason


@pytest.mark.parametrize("reason", ["open-order", "fee-asset"])
async def test_sell_admission_stops_on_adverse_private_proof(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """Adverse evidence that arrives after the claim still stops the sell.

    Given: A sell claim based on a verified private observation of the buy.
    When: An adverse observation arrives before admission.
    Then: Admission records the incident and inserts zero sell commands.
    """
    leg = await _filled_buy(repo)
    await _prove_leg(repo, _client(), leg, NOW)
    claimed = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert claimed.envelope is not None
    now = NOW + timedelta(seconds=11)
    proof = VenueObservation.model_validate(
        {"command_id": leg.command_id, "checked_at": now, "verdict": reason}
    )
    await _record_observation(repo, leg.journal_id, proof)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    admitted = await _admit_exit(repo, claimed.envelope.public_id, now)
    row = await journal(repo)
    assert admitted.handled and admitted.command_public_id is None
    assert row is not None and row.incident_reason == reason


async def test_sell_admission_waits_for_a_new_account_read(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A proof that expires before admission delays the exit instead of ending the run.

    Given: A sell claim based on a verified private observation of the buy.
    When: The observation expires before the trader admits the sell, and the
        executor then reads the account again.
    Then: Admission stores no command and returns the exit to the poll, which
        claims it again and gets it admitted.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await _prove_leg(repo, client, leg, NOW)
    claimed = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert claimed.envelope is not None
    now = NOW + timedelta(seconds=61)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: now)
    refused = await _admit_exit(repo, claimed.envelope.public_id, now)
    assert refused.handled and refused.command_public_id is None
    row = await journal(repo)
    assert row is not None and (row.phase, row.sell_signal_public_id) == ("buy_filled", None)
    poll = request(Poll(now=now))
    assert (await advance_oneshot(repo, poll)).waiting == "venue-evidence"
    await refresh_venue_evidence(repo, client, leg.revision, now)
    again = await advance_oneshot(repo, poll)
    assert again.envelope is not None
    admitted = await _admit_exit(repo, again.envelope.public_id, now)
    assert admitted.command_public_id is not None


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
        repo, row.sell_command_public_id, "ready", NOW - timedelta(seconds=61)
    )
    waiting = await advance_oneshot(repo, poll)
    assert waiting.phase == "sell_sent" and waiting.outcome is None
    await record_venue_observation(repo, row.sell_command_public_id, reason)
    stopped = await advance_oneshot(repo, poll)
    done = await journal(repo)
    assert stopped.outcome == "incident"
    assert done is not None and done.incident_reason == reason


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
    await _forget_buy_probe(repo)
    assert (await advance_oneshot(repo, request())).envelope is None
    revision = await _loaded_revision(repo)
    client = _client(*working)
    client.read_wallet_margin_sizes.return_value = margin
    await refresh_venue_evidence(repo, client, revision, NOW)
    assert await _buy_verdict(repo, revision) == verdict
    claimed = (await advance_oneshot(repo, request())).envelope is not None
    assert claimed is (verdict == "ready")


@pytest.mark.parametrize("failing", ["read_wallet_open_orders", "read_wallet_margin_sizes"])
async def test_failed_margin_read_never_proves_cash(
    repo: SQLAlchemyRepository, failing: str
) -> None:
    """A failed or malformed account read leaves the buy probe unanswered.

    Given: A clear pair, but one account-wide read raises.
    When: The executor answers the pre-buy probe.
    Then: The probe stays requested and no buy is claimed.
    """
    await _forget_buy_probe(repo)
    assert (await advance_oneshot(repo, request())).envelope is None
    revision = await _loaded_revision(repo)
    client = _client()
    getattr(client, failing).side_effect = ValueError("Malformed Kraken margin position")
    await refresh_venue_evidence(repo, client, revision, NOW)
    assert await _buy_verdict(repo, revision) == "requested"
    assert (await advance_oneshot(repo, request())).envelope is None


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
    earlier = NOW - timedelta(seconds=5)
    await _prove_leg(repo, client, leg, earlier)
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
    await _prove_leg(repo, client, leg)
    assert await _read(repo, leg, _PROVEN_AT) == "ready"
    client.read_wallet_open_orders.side_effect = ValueError("attached order unsupported")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "margin"


@pytest.mark.parametrize("confirm_error", [TimeoutError(), RuntimeError("busy")])
async def test_adverse_read_whose_confirmation_fails_revokes_ready(
    repo: SQLAlchemyRepository, confirm_error: Exception
) -> None:
    """A contradicting read revokes READY even when its confirmation fails.

    Given: A filled buy with a READY exit observation.
    When: The next account read lists a foreign leveraged order and the
        confirming read raises.
    Then: The leg is no longer ready, and nothing is latched yet.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await _prove_leg(repo, client, leg)
    assert await _read(repo, leg, _PROVEN_AT) == "ready"
    client.read_wallet_open_orders.side_effect = [(_OTHER_PAIR_LEVERAGED,), confirm_error]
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
    await record_venue_observation(repo, leg.command_id, "ready", NOW - timedelta(seconds=10))
    async with repo.session() as session:
        run = await journal(repo)
        assert run is not None
        row = await session.scalar(select(Setting).where(Setting.key == _key(run.id)))
        assert row is not None
        row.value = VenueObservation(
            command_id=leg.command_id, checked_at=NOW - timedelta(seconds=10), verdict="ready"
        ).model_dump_json()
        await session.commit()
    assert await _read(repo, leg, NOW - timedelta(seconds=10)) == "waiting"
    client = _client()
    await _prove_leg(repo, client, leg, NOW)
    client.verify_oneshot_quote_fees.assert_awaited_once()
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
    await _prove_leg(repo, client, leg)
    client.read_wallet_open_orders.side_effect = [(_OTHER_PAIR_LEVERAGED,), TimeoutError()]
    client.read_wallet_margin_sizes.side_effect = TimeoutError()
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


async def test_malformed_native_order_set_revokes_ready(repo: SQLAlchemyRepository) -> None:
    """A malformed native order set from the parser revokes an earlier READY.

    Given: A filled buy with a READY exit observation.
    When: The order read raises the parser's ``RuntimeError`` for a malformed set.
    Then: The leg is no longer ready.
    """
    leg = await _filled_buy(repo)
    client = _client()
    await _prove_leg(repo, client, leg)
    client.read_wallet_open_orders.side_effect = RuntimeError("malformed open-orders set")
    await refresh_venue_evidence(repo, client, leg.revision, NOW)
    assert await _read(repo, leg) == "waiting"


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
    await _prove_leg(repo, client, leg)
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
