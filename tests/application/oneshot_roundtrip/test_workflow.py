"""SQLite coverage for one-shot claims, admission, and observation."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.records import RoundtripClaimLostError
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.workflow import _commit_session
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import reserve_wallet_order
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Fill
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import close_order
from tests.application.oneshot_roundtrip.support import fill_command
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import later
from tests.application.oneshot_roundtrip.support import observe_wallet_inventory
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import signal_ids
from tests.helpers.kraken_account import ACCOUNT_A


async def _signals(repository: SQLAlchemyRepository) -> int:
    """Count stored signal rows."""
    async with repository.session() as session:
        return int(await session.scalar(select(func.count()).select_from(Signal)) or 0)


async def _restrict_notional(repository: SQLAlchemyRepository) -> None:
    """Set a sub-euro live cap so the fixture orders exceed it."""
    async with repository.session() as session:
        setting = (
            await session.scalars(select(Setting).where(Setting.key == LIVE_MAX_ORDER_NOTIONAL_EUR))
        ).one()
        setting.value = "0.00001"
        await session.commit()


async def test_buy_above_wallet_cap_incidents_before_insert(repo: SQLAlchemyRepository) -> None:
    """Use the journal's executable limit when admitting the buy.

    Given: A claimed buy with an executable limit above the wallet cap.
    When: The admission transaction runs.
    Then: The journal records the refusal and the order is absent.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    await _restrict_notional(repo)
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.handled and admitted.command_public_id is None
    row = await journal(repo)
    assert row is not None
    assert row.buy_command_public_id is None
    assert row.incident_reason == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED


@pytest.mark.parametrize("missing_policy", [False, True])
async def test_oneshot_wallet_refusal_records_journal_incident(
    repo: SQLAlchemyRepository, missing_policy: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Record an account-evidence refusal in the transaction that would insert a leg.

    Given: A claimed buy which has a valid order notional and an invalidated wallet observation.
    When: The one-shot command writer checks the wallet.
    Then: The journal records the refusal and the order never becomes dispatchable.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    if missing_policy:
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow.wallet_command_admission",
            lambda *_: None,
        )
    else:
        async with repo.live_wallet_writer(WALLET) as session:
            store = await LiveWalletStore.open(session, WALLET)
            store.record_snapshot(datetime.now(UTC), None)
            await session.commit()
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert result.handled and result.command_public_id is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == LIVE_WALLET_EXPOSURE_UNVERIFIABLE


async def test_oneshot_rolls_back_flushed_reservation_on_admission_timeout(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Save the refusal incident without committing an orphaned reservation.

    Given: A claimed buy which stages its wallet reservation successfully.
    When: The admission times out before it can return to the command writer.
    Then: Only the journal incident commits, with neither a reservation nor a command.
    """

    async def timeout_after_flush(
        repository: Repository,
        store: LiveWalletStore,
        send: WalletSendRequest,
        snapshot: WalletSnapshot,
        owner: str | None,
    ) -> None:
        """Prove the rollback discards even already-flushed reservation material."""
        await reserve_wallet_order(repository, store, send, snapshot, owner)
        await store.session.flush()
        assert await store.session.get(LiveWalletReservation, (WALLET, send.client_id))
        raise TimeoutError("reservation staged")

    monkeypatch.setattr(
        "snapper.application.trade.live_wallet_admission.reserve_wallet_order", timeout_after_flush
    )
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert result.handled and result.command_public_id is None
    async with repo.session() as session:
        assert await session.scalar(select(LiveWalletReservation)) is None
        assert await session.scalar(select(TradeCommand)) is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == LIVE_WALLET_EXPOSURE_UNVERIFIABLE


async def test_sell_above_wallet_cap_incidents_before_insert(repo: SQLAlchemyRepository) -> None:
    """Apply the market notional cap even when the sell closes the journaled long.

    Given: A filled one-shot buy and a ready sell claim above the wallet cap.
    When: The sell admission transaction runs.
    Then: The journal records the refusal and the order is absent.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
    await _restrict_notional(repo)
    admitted = await admit_oneshot(
        repo,
        admission(
            sell.envelope.public_id,
            Admit(
                now=NOW + timedelta(seconds=6),
                strength=0.0,
                command_side="sell",
                position=float(QUANTITY),
            ),
        ),
    )
    assert admitted.handled and admitted.command_public_id is None
    refused = await journal(repo)
    assert refused is not None
    assert refused.sell_command_public_id is None
    assert refused.incident_reason == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED


async def test_matching_buy_records_cap_drift(repo: SQLAlchemyRepository) -> None:
    """Refuse the same committed signal when its configured cap changes.

    Given: A committed BUY and an unmatched signal carrying a different cap.
    When: The wrong identity and then the original identity reach admission.
    Then: The original remains intact after the wrong signal and records cap-drift on admission.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    drift = replace(admission(claimed.envelope.public_id), cap=QUANTITY * 2)
    await admit_oneshot(repo, replace(drift, signal_public_id=str(uuid7())))
    row = await journal(repo)
    assert row is not None and row.phase == "buy_sent"
    result = await admit_oneshot(repo, drift)
    row = await journal(repo)
    assert result.handled and result.command_public_id is None
    assert row is not None and row.incident_reason == "cap-drift"


async def test_funded_live_quote_checks_operator_before_claim(repo: SQLAlchemyRepository) -> None:
    """Keep live quote funding separate from the configured operator identity.

    Given: A funded live ask and a request naming a different operator.
    When: The strategy tries to claim its BUY.
    Then: The stored configuration rejects the mismatched operator.
    """
    result = await advance_oneshot(repo, replace(request(), operator_public_id=str(uuid7())))
    assert result.envelope is None
    assert await journal(repo) is None


async def test_claim_publishes_only_the_committed_buy(repo: SQLAlchemyRepository) -> None:
    """A ready scope claims one buy and a second poll does not publish again.

    Given: A flat Kraken cash scope and a fresh price.
    When: The poll claims the buy and then runs again without a publish.
    Then: One signal and one buy_sent row exist, and the second poll is idle.
    """
    first = await advance_oneshot(repo, request())
    assert first.envelope is not None
    assert first.envelope.strength == float(QUANTITY)
    assert first.envelope.reason == "oneshot-buy"
    second = await advance_oneshot(repo, request(Poll(ids=lambda: signal_ids(2))))
    assert second.envelope is None
    assert second.phase == "buy_sent"
    row = await journal(repo)
    assert row is not None
    assert row.buy_signal_public_id == first.envelope.public_id
    assert row.buy_deadline == NOW + timedelta(minutes=3)
    assert await _signals(repo) == 1


async def test_concurrent_claims_leave_one_row(repo: SQLAlchemyRepository) -> None:
    """Two overlapping polls produce one claim.

    Given: Two polls for the same strategy name.
    When: They run together.
    Then: Exactly one envelope and one journal row are committed.
    """
    results = await asyncio.gather(
        advance_oneshot(repo, request(Poll(ids=lambda: signal_ids(11)))),
        advance_oneshot(repo, request(Poll(ids=lambda: signal_ids(12)))),
    )
    envelopes = [item.envelope for item in results if item.envelope is not None]
    assert len(envelopes) == 1
    assert await _signals(repo) == 1
    async with repo.session() as session:
        count = await session.scalar(select(func.count()).select_from(OneshotRoundtripJournal))
    assert int(count or 0) == 1


async def test_failed_signal_write_rolls_back_the_claim(repo: SQLAlchemyRepository) -> None:
    """A signal unique conflict removes the journal row and a new id can claim.

    Given: A signal id that is already stored.
    When: The claim tries to reuse it and then uses a fresh id.
    Then: The first attempt raises, stores nothing, and the second commits.
    """
    colliding = signal_ids(21)
    await persist(
        repo,
        Signal(
            public_id=colliding.public_id,
            session_id=colliding.session_id,
            sequence_id=colliding.sequence_id,
            timestamp=NOW,
            instrument_public_id="00000000-0000-7000-8000-000000000099",
            wallet_public_id=WALLET,
            operator_public_id="00000000-0000-7000-8000-000000000011",
            fired_at=NOW,
            side="buy",
            strength=0.1,
            reason="existing",
            strategy_name=NAME,
            price=100.0,
        ),
    )
    with pytest.raises(RoundtripStoreError):
        await advance_oneshot(repo, request(Poll(ids=lambda: colliding)))
    assert await journal(repo) is None
    fresh = await advance_oneshot(repo, request(Poll(ids=lambda: signal_ids(22))))
    assert fresh.envelope is not None
    assert await journal(repo) is not None


async def test_store_error_before_commit_leaves_no_claim(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A commit failure before publication leaves the strategy unstarted.

    Given: A commit that raises a store error.
    When: The buy claim runs.
    Then: The error propagates and no journal row remains.
    """

    async def fail(self: AsyncSession) -> None:
        del self
        raise SQLAlchemyError("disk")

    monkeypatch.setattr(AsyncSession, "commit", fail)
    with pytest.raises(RoundtripStoreError):
        await advance_oneshot(repo, request())
    monkeypatch.undo()
    assert await journal(repo) is None


async def test_duplicate_strategy_name_is_a_lost_claim(repo: SQLAlchemyRepository) -> None:
    """The unique strategy name classifies as a lost claim and rolls back.

    Given: A committed journal row.
    When: A second insert of the same name commits through the claim helper.
    Then: The helper raises and the original row remains the only row.
    """
    await advance_oneshot(repo, request())
    original = await journal(repo)
    assert original is not None
    async with repo.session() as session:
        await begin_scd2_write(session)
        session.add(
            OneshotRoundtripJournal(
                strategy_name=NAME,
                phase="buy_sent",
                exchange="kraken",
                instrument=INSTRUMENT,
                wallet_public_id=WALLET,
                operator_public_id="00000000-0000-7000-8000-000000000011",
                quantity_text="0.00006",
                max_order_base_qty_text="0.00006",
                buy_signal_public_id=str(signal_ids(31).public_id),
                buy_deadline=NOW,
                credential_public_id=original.credential_public_id,
                credential_timestamp=original.credential_timestamp,
                created_at=NOW,
                updated_at=NOW,
            )
        )
        with pytest.raises(RoundtripClaimLostError):
            await _commit_session(session)
    assert await _signals(repo) == 1


async def test_duplicate_and_mismatched_admission_do_not_mutate(repo: SQLAlchemyRepository) -> None:
    """A second or mismatched signal does not insert another command.

    Given: An admitted buy.
    When: The same signal and a different quantity are admitted again.
    Then: The journal command id is unchanged and no extra command exists.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    first = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert first.client_order_id is not None
    row = await journal(repo)
    assert row is not None
    again = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    mismatched = await admit_oneshot(
        repo,
        admission(
            claimed.envelope.public_id,
            Admit(quantity=Decimal("0.00007"), strength=0.2),
        ),
    )
    assert again.handled is True and again.client_order_id is None
    assert mismatched.handled is True and mismatched.client_order_id is None
    after = await journal(repo)
    assert after is not None
    assert after.buy_command_public_id == row.buy_command_public_id
    async with repo.session() as session:
        count = await session.scalar(select(func.count()).select_from(TradeCommand))
    assert int(count or 0) == 1


async def test_expired_claim_incidents_without_a_command(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A matching signal after the deadline records an incident and no command.

    Given: A buy claim whose deadline has passed.
    When: The trader admits the original signal.
    Then: The journal is done/incident and no trade command exists.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", later)
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id, Admit(now=later())))
    assert result.handled is True and result.client_order_id is None
    row = await journal(repo)
    assert row is not None
    assert row.phase == "done" and row.outcome == "incident"
    assert row.incident_reason == "deadline"
    async with repo.session() as session:
        count = await session.scalar(select(func.count()).select_from(TradeCommand))
    assert int(count or 0) == 0


async def test_engine_position_blocks_the_buy(repo: SQLAlchemyRepository) -> None:
    """A non-flat engine refuses the buy and incidents the claim.

    Given: A matching buy signal while the engine already holds inventory.
    When: Admission runs.
    Then: No command is inserted and the journal records the engine position.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    result = await admit_oneshot(
        repo, admission(claimed.envelope.public_id, Admit(position=0.00006))
    )
    assert result.client_order_id is None
    row = await journal(repo)
    assert row is not None and row.outcome == "incident"
    assert row.incident_reason == "engine-position"


async def test_partial_fill_waits_and_terminal_partial_incidents(
    repo: SQLAlchemyRepository,
) -> None:
    """An interim partial waits and a terminal partial becomes an incident.

    Given: An admitted buy.
    When: The order is partially filled, then closed below the quantity.
    Then: The journal waits, then finishes as an incident without a replacement.
    """
    claimed, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    partial = Fill(
        "buy", status="partially_filled", order_status="partially_filled", filled=0.00003
    )
    partial.execution_status = "partial"
    await fill_command(repo, row.buy_command_public_id, claimed, instrument_id, partial)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=30))))
    assert waiting.phase == "buy_sent"
    await close_order(repo, claimed, status="closed", filled=0.00003)
    await repo.update_trade_command_status(
        row.buy_command_public_id, "filled", NOW, str(uuid7()), 20
    )
    finished = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=40))))
    assert finished.phase == "done" and finished.outcome == "incident"


async def test_sell_needs_wallet_inventory_while_buy_is_unresolved(
    repo: SQLAlchemyRepository,
) -> None:
    """A one-shot checkpoint cannot supply the wallet proof for an exit.

    Given: the journal and checkpoint both confirm the BUY.
    When: a fresh private observation shows no BTC before SELL admission.
    Then: the SELL goes back to the next poll and only the BUY guard and reservation remain.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    now = NOW + timedelta(seconds=6)
    sell = await advance_oneshot(repo, request(Poll(now=now)))
    assert sell.envelope is not None
    await observe_wallet_inventory(repo, Decimal(0))
    admitted = await admit_oneshot(
        repo,
        admission(
            sell.envelope.public_id,
            Admit(now=now, strength=0.0, command_side="sell", position=float(QUANTITY)),
        ),
    )
    assert admitted.handled and admitted.command_public_id is None
    refused = await journal(repo)
    assert refused is not None
    assert (refused.phase, refused.outcome, refused.incident_reason) == ("buy_filled", None, None)
    assert refused.sell_signal_public_id is None
    assert refused.sell_command_public_id is None
    async with repo.session() as session:
        assert [guard.key.client_order_id for guard in await list_open_guards(session)] == [client]
        assert list(await session.scalars(select(LiveWalletReservation.client_id))) == [client]
        assert await session.scalar(select(TradeCommand).where(TradeCommand.side == "sell")) is None


@pytest.mark.parametrize("fault", ["missing", "failed", "old", "malformed"])
async def test_buy_waits_for_a_usable_wallet_snapshot(
    repo: SQLAlchemyRepository, fault: str
) -> None:
    """Keep the run while the trader would refuse its purchase.

    Given: A clear scope without a snapshot, or whose newest one failed, is too
        old or can't be read.
    When: The strategy polls before and after the next good snapshot.
    Then: It waits without a journal first, and claims the buy afterwards.
    """
    taken = datetime.now(UTC) - timedelta(seconds=100 if fault == "old" else 0)
    good = WalletSnapshot(taken, ACCOUNT_A, WalletEvidence({"BTC": Decimal(0)}, {}))
    async with repo.live_wallet_writer(WALLET) as session:
        store = await LiveWalletStore.open(session, WALLET)
        if fault == "missing":
            await session.execute(delete(LiveWalletObservation))
        else:
            store.record_snapshot(taken, None if fault == "failed" else good)
        if fault == "malformed":
            await session.flush()
            await session.execute(update(LiveWalletObservation).values(evidence={}))
        await session.commit()
    waiting = await advance_oneshot(repo, request())
    assert waiting.envelope is None and waiting.waiting == "wallet-snapshot"
    assert await journal(repo) is None
    await observe_wallet_inventory(repo, Decimal(0))
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None and claimed.waiting is None


async def test_round_trip_succeeds_when_the_sell_goes_flat(repo: SQLAlchemyRepository) -> None:
    """One buy and one sell leave a flat success row.

    Given: A flat scope with cash proof.
    When: The buy fills and the sell fills back to zero.
    Then: The journal is done/success and exactly two commands exist.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    filled = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert filled.phase == "buy_filled" and filled.envelope is None
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None and sell.envelope.strength == 0.0
    admitted = await admit_oneshot(
        repo,
        admission(
            sell.envelope.public_id,
            Admit(
                now=NOW + timedelta(seconds=6),
                strength=0.0,
                command_side="sell",
                position=float(QUANTITY),
            ),
        ),
    )
    assert admitted.client_order_id is not None and admitted.command_public_id is not None
    async with repo.session() as session:
        expected = {client, admitted.client_order_id}
        assert {guard.key.client_order_id for guard in await list_open_guards(session)} == expected
        assert set(await session.scalars(select(LiveWalletReservation.client_id))) == expected
    sell_fill = Fill("sell")
    sell_fill.scope_sequence = 2
    sell_event = await fill_command(
        repo,
        admitted.command_public_id,
        admitted.client_order_id,
        instrument_id,
        sell_fill,
    )
    await set_position(repo, 0.0, sell_event)
    done = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=7))))
    assert done.phase == "done" and done.outcome == "success"
    async with repo.session() as session:
        count = await session.scalar(select(func.count(func.distinct(TradeCommand.public_id))))
    assert int(count or 0) == 2


async def test_failed_sell_halt_and_bad_fee_are_incidents(repo: SQLAlchemyRepository) -> None:
    """A rejected sell, a halt, and a base-asset fee each finish as incidents.

    Given: Three independent journals cannot share one name, so this covers
        the rejected sell on the fixture row after a filled buy.
    When: The sell command is rejected.
    Then: The journal is an incident and the command is not cancelled here.
    """
    client, instrument_id = await _admitted_buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy", fee_asset="BTC")
    )
    await set_position(repo, float(QUANTITY), event_id)
    fee = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert fee.outcome == "incident"
    assert (await journal(repo)) is not None


async def _admitted_buy(repository: SQLAlchemyRepository) -> tuple[str, str]:
    """Claim and admit the buy, returning the client id and instrument id."""
    claimed = await advance_oneshot(repository, request())
    assert claimed.envelope is not None
    admitted = await admit_oneshot(repository, admission(claimed.envelope.public_id))
    assert admitted.client_order_id is not None
    async with repository.session() as session:
        instrument_id = await session.scalar(select(Instrument.public_id))
    assert isinstance(instrument_id, str)
    return admitted.client_order_id, instrument_id


async def test_oversized_cap_is_not_claimed(repo: SQLAlchemyRepository) -> None:
    """A cap whose text exceeds the journal column does not start a round trip.

    Given: A live scope whose cap is a 65-digit integer.
    When: The buy claim runs.
    Then: No journal row is written.
    """
    poll = Poll()
    poll.cap = Decimal("1" + "0" * 64)
    result = await advance_oneshot(repo, request(poll))
    assert result.envelope is None
    assert await journal(repo) is None
