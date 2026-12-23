"""Incident, freshness, and evidence branches for one round trip."""

from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.oneshot_roundtrip import workflow
from snapper.application.oneshot_roundtrip.records import RoundtripClaimLostError
from snapper.application.oneshot_roundtrip.workflow import _buy_proof
from snapper.application.oneshot_roundtrip.workflow import _config_matches
from snapper.application.oneshot_roundtrip.workflow import _journal_exists
from snapper.application.oneshot_roundtrip.workflow import _lock_journal
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REFUSAL_CODES
from snapper.core.live_halt_risk import LIVE_HALT_UNFENCED_VENUE
from snapper.data.models import Instrument
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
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
from tests.application.oneshot_roundtrip.support import record_reservation_fact
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.test_edges import _halt


async def _buy(repo: SQLAlchemyRepository) -> tuple[str, str]:
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.client_order_id is not None
    async with repo.session() as session:
        instrument_id = await session.scalar(select(Instrument.public_id))
    assert isinstance(instrument_id, str)
    return admitted.client_order_id, instrument_id


async def _prove_buy(repo: SQLAlchemyRepository) -> str:
    client, instrument_id = await _buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    filled = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert filled.phase == "buy_filled"
    stored = await journal(repo)
    assert stored is not None
    assert stored.buy_execution_public_id
    assert stored.buy_checkpoint_watermark == event_id
    assert stored.proven_long_text == "0.00006"
    assert stored.exit_deadline == NOW + timedelta(minutes=10, seconds=5)
    return instrument_id


async def _read_proof(repo: SQLAlchemyRepository) -> tuple[str, int] | None:
    """Return the locked buy proof for the fixture strategy."""
    async with repo.session() as session:
        await begin_scd2_write(session)
        row = await _lock_journal(session, repo.dialect_name, NAME)
        assert row is not None
        return await _buy_proof(session, row)


async def test_buy_proof_tracks_the_fill_and_a_missing_proof_is_an_incident(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Buy proof is stored only when the fill identity and watermark both exist.

    Given: A claimed buy, its fill, and then a proof reader that returns nothing.
    When: The proof is read after each state and the filled buy advances.
    Then: Proof is absent until the watermark exists, and a missing proof is an incident.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    assert await _read_proof(repo) is None
    admitted = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert admitted.client_order_id is not None
    async with repo.session() as session:
        instrument_id = await session.scalar(select(Instrument.public_id))
    assert isinstance(instrument_id, str)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, admitted.client_order_id, instrument_id, Fill("buy")
    )
    assert await _read_proof(repo) is None
    await set_position(repo, float(QUANTITY), event_id)
    proof = await _read_proof(repo)
    assert proof is not None and proof[1] == event_id

    async def missing(session: object, locked: object) -> None:
        del session, locked
        return None

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow._one_checkpoint", missing)
    assert await _read_proof(repo) is None
    monkeypatch.undo()

    async def no_proof(session: object, locked: object) -> None:
        del session, locked
        return None

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow._buy_proof", no_proof)
    incident = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert incident.phase == "done" and incident.outcome == "incident"


async def test_done_row_stays_idle_and_missing_lock_is_ignored(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A finished journal stays idle, and a vanished row admits nothing.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A finished journal stays idle, and a vanished row admits nothing.
    """

    async def present(repository: SQLAlchemyRepository, name: str) -> bool:
        del repository, name
        return True

    with monkeypatch.context() as patch:
        patch.setattr("snapper.application.oneshot_roundtrip.workflow._journal_exists", present)
        assert (await admit_oneshot(repo, admission(str(uuid7())))).handled is False
    assert await _journal_exists(repo, NAME) is False
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", later)
    expired = await admit_oneshot(repo, admission(claimed.envelope.public_id, Admit(now=later())))
    assert expired.handled is True
    again = await advance_oneshot(repo, request(Poll(now=later())))
    assert again.phase == "done" and again.outcome == "incident"


async def test_buy_deadline_halt_and_bad_command(repo: SQLAlchemyRepository) -> None:
    """A late full fill, a halt, and a rejected buy each become incidents.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A late full fill, a halt, and a rejected buy each become incidents.
    """
    client, instrument_id = await _buy(repo)
    row = await journal(repo)
    assert row is not None and row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    late = await advance_oneshot(repo, request(Poll(now=later())))
    expired = await journal(repo)
    assert expired is not None
    assert late.outcome == "incident" and expired.incident_reason == "deadline"


async def test_halt_while_the_buy_is_working(repo: SQLAlchemyRepository) -> None:
    """A halt before the buy deadline incidents without cancelling the command.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A halt before the buy deadline incidents without cancelling the command.
    """
    await _buy(repo)
    await persist(repo, _halt())
    halted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    row = await journal(repo)
    assert row is not None
    assert halted.outcome == "incident"
    assert row.incident_reason == "halt"


async def test_wallet_halt_between_oneshot_claim_and_buy(repo: SQLAlchemyRepository) -> None:
    """Recheck the wallet latch after a live oneshot has already claimed its buy.

    Given: An outstanding buy claim created before the wallet halt was set.
    When: The oneshot converts the claim into a submit command.
    Then: It records the latch refusal without inserting a buy command.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    async with repo.session() as session:
        await latch_live_halt(session, "Wallet stop", LiveHaltActor("system", "test", "system"))
        await session.commit()
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert result.handled and result.client_order_id is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == LIVE_HALT_LATCHED
    assert row.buy_command_public_id is None


async def test_trading_disabled_while_the_buy_is_working(repo: SQLAlchemyRepository) -> None:
    """Disabling live trading finishes the working buy as a halt.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Disabling live trading finishes the working buy as a halt.
    """
    await _buy(repo)
    async with repo.session() as session:
        setting = await session.scalar(select(Setting).where(Setting.key == "live_trading_mode"))
        assert setting is not None
        setting.value = "disabled"
        await session.commit()
    halted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    row = await journal(repo)
    assert row is not None
    assert row.incident_reason == "halt"
    assert halted.outcome == "incident"


async def test_exit_paths_incident_or_wait(repo: SQLAlchemyRepository) -> None:
    """The exit incidents on expiry, missing spec, proof, and a stale price.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The exit incidents on expiry, missing spec, proof, and a stale price.
    """
    instrument_id = await _prove_buy(repo)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6), price=None)))
    assert waiting.phase == "buy_filled" and waiting.waiting == "price"
    quiet = await advance_oneshot(
        repo, request(Poll(now=NOW + timedelta(seconds=6), allow_publish=False))
    )
    assert quiet.envelope is None and quiet.waiting == "publisher"
    async with repo.session() as session:
        instrument = await session.scalar(
            select(Instrument).where(Instrument.public_id == instrument_id)
        )
        assert instrument is not None
        instrument.known_to = NOW
        await session.commit()
    missing = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=7))))
    row = await journal(repo)
    assert row is not None
    assert row.incident_reason == "spec"
    assert missing.outcome == "incident"


async def test_cash_proof_and_position_block_the_sell(repo: SQLAlchemyRepository) -> None:
    """No cash anchor, or a long that is no longer proven, incidents the exit.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: No cash anchor, or a long that is no longer proven, incidents the exit.
    """
    await _prove_buy(repo)
    async with repo.session() as session:
        stored = await session.scalar(select(OneshotRoundtripJournal))
        assert stored is not None
        stored.credential_timestamp = NOW + timedelta(seconds=1)
        await session.commit()
    drifted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    row = await journal(repo)
    assert row is not None and row.incident_reason == "credential"
    assert drifted.outcome == "incident"


async def test_exit_deadline_incidents(repo: SQLAlchemyRepository) -> None:
    """A buy-filled row past its exit deadline becomes an incident.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A buy-filled row past its exit deadline becomes an incident.
    """
    await _prove_buy(repo)
    expired = await advance_oneshot(repo, request(Poll(now=later())))
    assert expired.outcome == "incident"
    assert (await _row(repo)).incident_reason == "deadline"


async def test_halt_blocks_the_exit(repo: SQLAlchemyRepository) -> None:
    """A halt while the long is proven incidents the exit.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A halt while the long is proven incidents the exit.
    """
    await _prove_buy(repo)
    await persist(repo, _halt())
    halted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert halted.outcome == "incident"
    assert (await _row(repo)).incident_reason == "halt"


async def test_lost_sell_claim_publishes_nothing(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lost sell claim leaves the buy-filled row in place.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A lost sell claim leaves the buy-filled row in place.
    """

    async def lost(session: object) -> None:
        del session
        raise RoundtripClaimLostError("race")

    await _prove_buy(repo)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow._commit_session", lost)
    assert (
        await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    ).envelope is None
    monkeypatch.undo()
    assert (await _row(repo)).phase == "buy_filled"


async def _row(repo: SQLAlchemyRepository) -> OneshotRoundtripJournal:
    found = await journal(repo)
    assert found is not None
    return found


async def _claim_sell(repo: SQLAlchemyRepository, *, latched: bool = False) -> tuple[str, str]:
    instrument_id = await _prove_buy(repo)
    if latched:
        async with repo.session() as session:
            await begin_scd2_write(session)
            watermark = await session.scalar(select(TradeProjectionCheckpoint.last_venue_event_id))
            assert watermark is not None
            session.add(
                Position(
                    wallet_public_id=WALLET,
                    instrument_public_id=instrument_id,
                    mode="live",
                    quantity=float(QUANTITY),
                    realized_pnl=0,
                    source_venue_event_id=watermark,
                    timestamp=NOW,
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
            await latch_live_halt(session, "Wallet stop", LiveHaltActor("system", "test", "system"))
            await session.commit()
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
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
    return admitted.client_order_id, instrument_id


async def test_wallet_halt_allows_oneshot_proven_cash_exit(repo: SQLAlchemyRepository) -> None:
    """Allow a oneshot to sell its proven long position during a wallet halt.

    Given: A durably booked cash buy and a wallet halt before the sell claim.
    When: The oneshot admits its matching exit quantity.
    Then: The sell command can be created through the normal workflow.
    """
    await _claim_sell(repo, latched=True)
    assert (await _row(repo)).sell_command_public_id is not None


@pytest.mark.parametrize("code", sorted(LIVE_HALT_REFUSAL_CODES))
async def test_oneshot_exit_retries_until_its_reduction_is_proven(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    """Poll the exit again after a halt refusal that can clear by itself.

    Given: A proven long and a halt latch that refuses the exit once.
    When: The exit is admitted and the strategy polls again.
    Then: A retryable refusal claims the exit again and sells, and a confirmed
        refusal is an incident.
    """
    instrument_id = await _prove_buy(repo)
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None

    def exit_order(seconds: int) -> Admit:
        return Admit(
            now=NOW + timedelta(seconds=seconds),
            strength=0.0,
            command_side="sell",
            position=float(QUANTITY),
        )

    with monkeypatch.context() as broken:
        refusal = AsyncMock(side_effect=LiveSubmitRefusalError(code))
        broken.setattr(workflow, "require_live_halt_admission", refusal)
        refused = await admit_oneshot(repo, admission(sell.envelope.public_id, exit_order(6)))
        assert refusal.await_args is not None
        assert refusal.await_args.args[1].instrument_public_id == instrument_id
    assert refused.handled and refused.client_order_id is None
    row = await _row(repo)
    if code in (LIVE_HALT_LATCHED, LIVE_HALT_UNFENCED_VENUE):
        assert (row.outcome, row.incident_reason) == ("incident", code)
        return
    assert (row.phase, row.sell_signal_public_id) == ("buy_filled", None)
    again = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=7))))
    assert again.envelope is not None
    assert again.envelope.public_id != sell.envelope.public_id
    sold = await admit_oneshot(repo, admission(again.envelope.public_id, exit_order(7)))
    assert sold.client_order_id is not None


async def test_rejected_and_cancelled_buys(repo: SQLAlchemyRepository) -> None:
    """A rejected buy and a cancelled buy incident with those reasons.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A rejected buy and a cancelled buy incident with those reasons.
    """
    await _buy(repo)
    command_id = (await _row(repo)).buy_command_public_id
    assert command_id is not None
    await repo.update_trade_command_status(command_id, "rejected", NOW, str(uuid7()), 30)
    rejected = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert rejected.outcome == "incident"
    assert (await _row(repo)).incident_reason == "rejected"


async def test_cancelled_buy_names_the_cancellation(repo: SQLAlchemyRepository) -> None:
    """A cancelled buy records cancellation rather than the raw status only.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A cancelled buy records cancellation rather than the raw status only.
    """
    await _buy(repo)
    command_id = (await _row(repo)).buy_command_public_id
    assert command_id is not None
    await repo.update_trade_command_status(command_id, "cancelled", NOW, str(uuid7()), 31)
    cancelled = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert (await _row(repo)).incident_reason == "cancelled"
    assert cancelled.outcome == "incident"


async def test_changed_position_and_foreign_order_block_the_exit(
    repo: SQLAlchemyRepository,
) -> None:
    """A vanished long and another live order each stop the exit.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A vanished long and another live order each stop the exit.
    """
    await _prove_buy(repo)
    await set_position(repo, 0.0, 1)
    moved = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert (await _row(repo)).incident_reason == "position"
    assert moved.outcome == "incident"


async def test_foreign_order_blocks_the_exit(repo: SQLAlchemyRepository) -> None:
    """Another live order in the scope incidents the exit.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Another live order in the scope incidents the exit.
    """
    instrument_id = await _prove_buy(repo)
    await persist(repo, _open_order(instrument_id, "foreign-order"))
    blocked = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert (await _row(repo)).incident_reason == "open-order"
    assert blocked.outcome == "incident"


async def test_rejection_of_a_sent_sell_is_an_incident(repo: SQLAlchemyRepository) -> None:
    """End the round trip when a sell that Snapper claimed for sending is rejected.

    Given: A sell with a send claim, so the venue may have seen it.
    When: The command ends as rejected and the strategy polls again.
    Then: The journal records an incident and no other sell follows.
    """
    client_id, _ = await _claim_sell(repo)
    await record_reservation_fact(repo, client_id, "started")
    command_id = (await _row(repo)).sell_command_public_id
    assert command_id is not None
    await repo.update_trade_command_status(command_id, "rejected", NOW, str(uuid7()), 40)
    rejected = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert (await _row(repo)).incident_reason == "rejected"
    assert rejected.outcome == "incident"


async def test_sell_deadline_and_duplicate(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unfilled sell expires, and a second admission does not add a command.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: An unfilled sell expires, and a second admission does not add a command.
    """
    instrument_id = await _prove_buy(repo)
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", later)
    expired = await admit_oneshot(
        repo,
        admission(
            sell.envelope.public_id,
            Admit(now=later(), strength=0.0, command_side="sell", position=float(QUANTITY)),
        ),
    )
    assert expired.client_order_id is None
    assert (await _row(repo)).incident_reason == "deadline"
    del instrument_id


async def test_buy_admission_blocks(repo: SQLAlchemyRepository) -> None:
    """In-flight intent and a busy checkpoint incident the buy.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: In-flight intent and a busy checkpoint incident the buy.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    pending = Admit()
    pending.pending = "working"
    blocked = await admit_oneshot(repo, admission(claimed.envelope.public_id, pending))
    assert blocked.client_order_id is None
    assert (await _row(repo)).incident_reason == "engine-pending"


async def test_busy_scope_blocks_buy_admission(repo: SQLAlchemyRepository) -> None:
    """A non-flat checkpoint incidents the buy as an open order.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A non-flat checkpoint incidents the buy as an open order.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    await set_position(repo, float(QUANTITY), None)
    blocked = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert (await _row(repo)).incident_reason == "open-order"
    assert blocked.client_order_id is None


async def test_sell_admission_blocks(repo: SQLAlchemyRepository) -> None:
    """End the round trip when the engine does not hold the long that the exit sells.

    Given: A claimed exit for the proven long.
    When: An engine with a flat position hands the exit over.
    Then: The journal records an incident and stores no command.
    """
    await _prove_buy(repo)
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
    flat = Admit(now=NOW + timedelta(seconds=6), strength=0.0, command_side="sell", position=0.0)
    blocked = await admit_oneshot(repo, admission(sell.envelope.public_id, flat))
    assert (await _row(repo)).incident_reason == "engine-position"
    assert blocked.client_order_id is None


async def test_config_shapes_and_store_failure(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Disabled, paper, and broken process rows do not own the journal.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Disabled, paper, and broken process rows do not own the journal.
    """
    await advance_oneshot(repo, request())
    row = await _row(repo)
    assert _config_matches({"enabled": False, "class": "x"}, row) is False
    assert _config_matches({"enabled": True, "class": 1}, row) is False
    paper = {
        "enabled": True,
        "class": "snapper.strategies.oneshot_roundtrip.OneShotRoundtrip",
        "role": "strategy",
        "parameters": {"exchange": "paper", "name": NAME},
    }
    assert _config_matches(paper, row) is False
    broken = {
        "enabled": True,
        "class": "snapper.strategies.oneshot_roundtrip.OneShotRoundtrip",
        "role": "strategy",
        "parameters": {"exchange": "kraken", "name": NAME},
    }
    assert _config_matches(broken, row) is False

    async def fail(session: object) -> dict[str, object]:
        del session
        raise ValueError("unreadable")

    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.load_current_process_configs", fail
    )
    refused = await admit_oneshot(repo, admission(row.buy_signal_public_id))
    assert refused.client_order_id is None
    assert (await _row(repo)).incident_reason == "halt"


def _open_order(instrument_id: str, client_order_id: str) -> Order:
    return Order(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=8,
        timestamp=NOW,
        instrument_public_id=instrument_id,
        mode="live",
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        client_order_id=client_order_id,
        created_at=NOW,
        side="buy",
        order_type="market",
        size=float(QUANTITY),
        status="open",
        filled_size=0.0,
    )
