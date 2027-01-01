"""Check staking evidence against the live admission, paging and halt decisions."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import update

from snapper.application.trade import live_loss_watch
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_loss_admin import wallet_loss_status
from snapper.application.trade.live_loss_gate import exposure_block
from snapper.application.trade.live_loss_watch import watch_live_loss
from snapper.config.credentials import CredentialVersion
from snapper.core.live_loss_risk import LIVE_LOSS_FUNDING_UNCONFIRMED
from snapper.core.live_loss_risk import LIVE_LOSS_LIMIT_REACHED
from snapper.core.live_loss_risk import LIVE_LOSS_SAMPLE_STALE
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import alertable_funding
from snapper.data.models import LiveLossFunding
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from tests.application.trade.live_loss.test_live_loss_sampler import _entry
from tests.application.trade.live_loss.test_live_loss_sampler import _record
from tests.application.trade.live_loss.test_live_loss_sampler import _seen
from tests.application.trade.test_live_halt import _latch
from tests.application.trade.test_live_halt import _reset
from tests.application.trade.test_live_halt import _state
from tests.application.trade.test_live_wallet_admission import _add_wallet
from tests.application.trade.test_live_wallet_admission import _postgresql_case
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.data.test_venue_ledger_repository import _cursor
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import seed_loss_anchor


async def _seed_reward(
    repo: SQLAlchemyRepository, fee: str = "0"
) -> tuple[CredentialVersion, LiveLossFunding]:
    """Sample an exposed wallet with a staking credit already overdue for review."""
    credential = await _add_wallet(repo, "staking", age=timedelta(hours=1))
    wallet = credential.wallet_public_id
    anchor = await seed_loss_anchor(repo, wallet, age=1800)
    reward = loss_funding(wallet, "0.001", age=901)
    reward.entry_type = "staking"
    reward.fee = fee
    reward.reference_sample_id = anchor.sample_id
    async with repo.session() as session:
        session.add(reward)
        await session.commit()
    seen = _seen(str(Decimal("100.001") - Decimal(fee)))
    assert seen.reading is not None
    exposed = replace(seen, reading=replace(seen.reading, margin_open=True))
    assert await _record(repo, exposed, credential) == "valid"
    return credential, reward


async def _receipt(
    repo: SQLAlchemyRepository,
    credential: CredentialVersion,
    reward: LiveLossFunding,
    account_id: str = ACCOUNT_A,
    previous: str | None = None,
) -> str:
    """Commit a terminal native page and its posting through the ledger writer."""
    now = datetime.now(UTC)
    second = int(reward.ledger_time.timestamp())
    observation = str(uuid7())
    posting: VenueLedgerInsertRow = {
        "wallet_public_id": credential.wallet_public_id,
        "exchange": "kraken",
        "mode": "live",
        "venue_ledger_id": reward.ledger_id,
        "refid": "S12345-ABC12-XYZ123",
        "ledger_time_text": str(reward.ledger_time.timestamp()),
        "ledger_type": "staking",
        "subtype": "",
        "aclass": "currency",
        "asset": "EUR",
        "amount_text": reward.amount,
        "fee_text": reward.fee,
        "balance_text": str(
            Decimal("100.001" if previous else "100") + Decimal(reward.amount) - Decimal(reward.fee)
        ),
        "observed_at": now,
        "observation_id": observation,
    }
    scope = VenueLedgerNativeScope(account_id, credential.public_id, credential.timestamp)
    page = VenueLedgerNativePageRead(None, None, (posting,), now, now)
    end = int(now.timestamp())
    window = VenueLedgerNativeWindowRead(
        second - 1,
        end,
        second,
        now,
        scope,
        None,
        None,
        (page,),
        previous_observation_id=previous,
        expected_previous_observation_id=previous,
    )
    cursor = replace(
        _cursor(second=end, as_of=credential.timestamp),
        wallet_public_id=credential.wallet_public_id,
        observation_id=observation,
        reported_count=None,
        pass_started_at=now,
        observed_at=now,
        trade_balance_observed_at=now,
        window_read=window,
    )
    assert await repo.commit_venue_ledger_pass([posting], cursor) == 1
    return observation


async def _assert_review(
    repo: SQLAlchemyRepository,
    reward: LiveLossFunding,
    review_ids: list[str],
    block: str | None,
    loss: str,
) -> None:
    """Compare the gate, status and pages while retaining the original pending credit."""
    async with repo.session() as session:
        store = LiveLossStore(session, reward.wallet_id)
        anchor = await store.anchor(ACCOUNT_A)
        assert anchor is not None
        position = await store.position(anchor)
        assert exposure_block(position, datetime.now(UTC)) == block
        assert position.loss == Decimal(loss)
        assert reward.ledger_id in {row.ledger_id for row in await store.pending(ACCOUNT_A)}
        status = await wallet_loss_status(session, reward.wallet_id)
        assert status.exposure_block == block
        assert status.loss_eur is not None and Decimal(status.loss_eur) == Decimal(loss)
        assert [row.ledger_id for row in status.pending_funding] == review_ids
        assert [row.ledger_id for row in await alertable_funding(session)] == review_ids


async def test_late_staking_receipt_preserves_stop_until_owner_reset(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep the original stop while a late receipt resolves the review.

    Given an exposed wallet with an overdue reward and no matching receipt,
    When the watch stops trading and a matching native receipt arrives before restart,
    Then the fee remains a loss and only the owner reset releases the stop.
    """
    credential, reward = await _seed_reward(halt_repo, fee="0.0001")
    await _assert_review(
        halt_repo, reward, [reward.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0.0001"
    )
    await watch_live_loss(halt_repo)
    stopped = await _state(halt_repo)
    assert stopped.latched and "funding" in stopped.reason
    await _receipt(halt_repo, credential, reward)
    restart = SQLAlchemyRepository(halt_repo.db_url)
    try:
        await _assert_review(restart, reward, [], None, "0.0001")
        await watch_live_loss(restart)
        assert await _state(restart) == stopped
        await set_live_mode(restart, "halted")
        assert not (await _reset(restart, stopped.episode_id)).latched
        await watch_live_loss(restart)
        assert not (await _state(restart)).latched
    finally:
        await restart.engine.dispose()


async def test_staking_receipt_for_another_account_requires_review(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Reject the same posting from another account.

    Given an overdue reward with a matching ledger ID, amount and fee,
    When the native receipt names another account,
    Then the watch, admission and paging still require review.
    """
    credential, reward = await _seed_reward(halt_repo)
    await _receipt(halt_repo, credential, reward, ACCOUNT_B)
    await _assert_review(halt_repo, reward, [reward.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0")
    await watch_live_loss(halt_repo)
    assert (await _state(halt_repo)).latched


async def test_staking_reward_cannot_mask_loss_limit(halt_repo: SQLAlchemyRepository) -> None:
    """Keep a verified reward in the loss even after the review clears.

    Given a verified reward worth one thousandth of a euro,
    When the next sample shows just over fifty euros of equity,
    Then the adjusted loss breaches the limit and prevents a halt reset.
    """
    credential, reward = await _seed_reward(halt_repo)
    await _receipt(halt_repo, credential, reward)
    assert await _record(halt_repo, _seen("50.0005"), credential) == "breach"
    await _assert_review(halt_repo, reward, [], LIVE_LOSS_LIMIT_REACHED, "50.0005")
    stopped = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reset(halt_repo, stopped.state.episode_id)
    assert refused.value.code == LIVE_LOSS_LIMIT_REACHED


async def test_new_deposit_keeps_its_own_review_deadline(halt_repo: SQLAlchemyRepository) -> None:
    """Start the manual review deadline at the deposit.

    Given an overdue verified reward and a fresh deposit,
    When the watch checks the exposed wallet,
    Then only the deposit blocks admission and pages, and its deadline has yet to expire.
    """
    credential, reward = await _seed_reward(halt_repo)
    await _receipt(halt_repo, credential, reward)
    deposit = _entry("L-DEPOSIT", balance="120.001")
    seen = _seen("120.001", deposit)
    assert seen.reading is not None
    exposed = replace(seen, reading=replace(seen.reading, margin_open=True))
    assert await _record(halt_repo, exposed, credential) == "valid"
    await _assert_review(
        halt_repo, reward, [deposit.venue_ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0"
    )
    await watch_live_loss(halt_repo)
    assert not (await _state(halt_repo)).latched


@pytest.mark.parametrize("amount", ["0.001", "0.5"])
async def test_next_reward_has_its_own_deadline(
    halt_repo: SQLAlchemyRepository, amount: str
) -> None:
    """Keep earlier rewards out of the next posting's review.

    Given an exposed wallet with an old accepted reward,
    When the next reward arrives before its receipt and then receives proof,
    Then only the new one waits and clears if the remaining allowance covers it.
    """
    credential, reward = await _seed_reward(halt_repo)
    previous = await _receipt(halt_repo, credential, reward)
    assert await _record(halt_repo, _seen("100.001"), credential) == "valid"
    recent = loss_funding(reward.wallet_id, amount)
    recent.entry_type = "staking"
    async with halt_repo.session() as session:
        session.add(recent)
        await session.commit()
    seen = _seen(str(Decimal("100.001") + Decimal(amount)))
    assert seen.reading is not None
    exposed = replace(seen, reading=replace(seen.reading, margin_open=True))
    assert await _record(halt_repo, exposed, credential) == "valid"
    await _assert_review(halt_repo, reward, [recent.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0")
    await watch_live_loss(halt_repo)
    assert not (await _state(halt_repo)).latched
    await _receipt(halt_repo, credential, recent, previous=previous)
    if amount == "0.001":
        await _assert_review(halt_repo, reward, [], None, "0")
    else:
        await _assert_review(
            halt_repo, reward, [recent.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0"
        )
    await watch_live_loss(halt_repo)
    assert not (await _state(halt_repo)).latched


@pytest.mark.parametrize("minutes", [10, 15])
async def test_outage_after_reward_acceptance(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, minutes: int
) -> None:
    """Let the outage clock govern a restart with an old reward.

    Given an exposed wallet with a previously accepted reward older than fifteen minutes,
    When the process restarts without another mark for ten or fifteen minutes,
    Then the outage alone blocks admission and stops trading only after fifteen minutes.
    """
    credential, reward = await _seed_reward(halt_repo)
    await _receipt(halt_repo, credential, reward)
    seen = _seen("100.001")
    assert seen.reading is not None
    exposed = replace(seen, reading=replace(seen.reading, margin_open=True))
    assert await _record(halt_repo, exposed, credential) == "valid"
    clock = MagicMock()
    now = datetime.now(UTC) + timedelta(minutes=minutes)
    clock.now.return_value = now
    monkeypatch.setattr(live_loss_watch, "datetime", clock)
    restart = SQLAlchemyRepository(halt_repo.db_url)
    try:
        async with restart.session() as session:
            store = LiveLossStore(session, reward.wallet_id)
            anchor = await store.anchor(ACCOUNT_A)
            assert anchor is not None
            position = await store.position(anchor)
            assert not position.funding_for_review(now)
            assert exposure_block(position, now) == LIVE_LOSS_SAMPLE_STALE
        await watch_live_loss(restart)
        stopped = await _state(restart)
        if minutes == 15:
            assert stopped.latched and "No valid equity sample" in stopped.reason
        else:
            assert not stopped.latched
            assert await _record(restart, _seen("100.001"), credential) == "valid"
            await _assert_review(restart, reward, [], None, "0")
    finally:
        await restart.engine.dispose()


@pytest.mark.parametrize("outage", [True, False])
async def test_invalid_receipt_preserves_other_stops(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, outage: bool
) -> None:
    """Keep independent stop checks active if receipt decoding fails.

    Given a damaged receipt for an old reward,
    When the wallet goes blind or two samples confirm a breach,
    Then malformed evidence leaves the reward under review and cannot disable the stop.
    """
    credential, reward = await _seed_reward(halt_repo)
    await _receipt(halt_repo, credential, reward)
    async with halt_repo.session() as session:
        await session.execute(update(VenueLedgerWindowObservation).values(pages_json="{"))
        await session.commit()
    await _assert_review(halt_repo, reward, [reward.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0")
    if outage:
        clock = MagicMock()
        clock.now.return_value = datetime.now(UTC) + timedelta(minutes=16)
        monkeypatch.setattr(live_loss_watch, "datetime", clock)
        await watch_live_loss(halt_repo)
        assert "No valid equity sample" in (await _state(halt_repo)).reason
    else:
        assert await _record(halt_repo, _seen("50.0005"), credential) == "breach"
        assert await _record(halt_repo, _seen("50.0005"), credential) == "latched"
    assert (await _state(halt_repo)).latched


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_unrepresentable_receipt_preserves_outage_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the outage watch running if PostgreSQL cannot extract a JSON field.

    Given a valid native posting and a wallet with exposure,
    When the receipt contains a JSON escape that cannot become PostgreSQL text,
    Then only the reward loses its allowance and the independent outage still latches.
    """
    async with _postgresql_case(monkeypatch) as case:
        repo, credential = case.primary, case.credential
        reward = loss_funding(credential.wallet_public_id, "0.001")
        reward.entry_type = "staking"
        async with repo.session() as session:
            session.add(reward)
            await session.commit()
        await _receipt(repo, credential, reward)
        seen = _seen("100.001")
        assert seen.reading is not None
        exposed = replace(seen, reading=replace(seen.reading, margin_open=True))
        assert await _record(repo, exposed, credential) == "valid"
        await _assert_review(repo, reward, [], None, "0")
        for invalid in (r'{"format":"\u0000"}', r'{"format":"\ud800"}'):
            async with repo.session() as session:
                await session.execute(
                    update(VenueLedgerWindowObservation).values(pages_json=invalid)
                )
                await session.commit()
            await _assert_review(
                repo, reward, [reward.ledger_id], LIVE_LOSS_FUNDING_UNCONFIRMED, "0"
            )
        clock = MagicMock()
        clock.now.return_value = datetime.now(UTC) + timedelta(minutes=16)
        monkeypatch.setattr(live_loss_watch, "datetime", clock)
        await watch_live_loss(repo)
        stopped = await _state(repo)
        assert stopped.latched and "No valid equity sample" in stopped.reason
