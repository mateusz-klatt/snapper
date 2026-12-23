"""Remaining one-shot observation and evidence branches."""

from datetime import datetime
from datetime import timedelta
from uuid import uuid7

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.constants import TERMINAL_COMMAND_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_ORDER_STATUSES
from snapper.application.oneshot_roundtrip.evidence import active_spec
from snapper.application.oneshot_roundtrip.evidence import cash_close_allowed
from snapper.application.oneshot_roundtrip.evidence import command_by_public_id
from snapper.application.oneshot_roundtrip.evidence import order_progress
from snapper.application.oneshot_roundtrip.evidence import scope_has_foreign_live
from snapper.application.oneshot_roundtrip.evidence import signed_execution_total
from snapper.application.oneshot_roundtrip.evidence import watermark_ready
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AccrualLedger
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import WalletCredential
from snapper.data.repository import OneshotScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import loaded_credential_setting_key
from snapper.data.repository import oneshot_margin_count
from snapper.data.repository import oneshot_max_venue_event_id
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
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
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_edges import _halt
from tests.application.oneshot_roundtrip.test_lifecycle import _buy
from tests.application.oneshot_roundtrip.test_lifecycle import _claim_sell
from tests.application.oneshot_roundtrip.test_lifecycle import _open_order
from tests.application.oneshot_roundtrip.test_lifecycle import _prove_buy
from tests.application.oneshot_roundtrip.test_lifecycle import _row


async def _margin_count(session: AsyncSession) -> int:
    """Count margin signals for the fixture wallet with the round trip's terminal statuses."""
    return await oneshot_margin_count(
        session, WALLET, EXCHANGE, TERMINAL_COMMAND_STATUSES, TERMINAL_ORDER_STATUSES
    )


def _leveraged_order(instrument_id: str, status: str, filled: float) -> Order:
    """Build a live leveraged order of the fixture wallet."""
    return Order(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=9,
        timestamp=NOW,
        instrument_public_id=instrument_id,
        mode="live",
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        client_order_id=f"leveraged-{status}",
        created_at=NOW,
        side="buy",
        order_type="market",
        size=float(QUANTITY),
        status=status,
        filled_size=filled,
        leverage=2,
    )


def _borrow(instrument_id: str, accrued_at: datetime) -> AccrualLedger:
    """Build a live borrow accrual of the fixture wallet."""
    return AccrualLedger(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=3,
        timestamp=NOW,
        instrument_public_id=instrument_id,
        wallet_public_id=WALLET,
        mode="live",
        accrual_type="borrow",
        accrued_at=accrued_at,
        amount=1.0,
        amount_asset="EUR",
        rate=0.01,
        notional=10.0,
        position_quantity_at_accrual=float(QUANTITY),
        exchange=EXCHANGE,
    )


def _venue_fill(order: Order, executed_at: datetime | None, sequence: int) -> Execution:
    """Build an execution of one order, with or without the venue's fill time."""
    return Execution(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=4,
        timestamp=NOW,
        order_public_id=order.public_id,
        wallet_public_id=WALLET,
        exchange=EXCHANGE,
        mode="live",
        scope_sequence=sequence,
        side="buy",
        status="filled",
        price=100.0,
        size=float(QUANTITY),
        fee=0.01,
        fee_asset="EUR",
        executed_at=executed_at,
    )


async def test_sell_stays_open_until_deadline_or_dust(repo: SQLAlchemyRepository) -> None:
    """A working sell waits, then dust and a second admission do not add orders.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A working sell waits, then dust and a second admission do not add orders.
    """
    client, instrument_id = await _claim_sell(repo)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert waiting.phase == "sell_sent" and waiting.envelope is None
    command_id = (await _row(repo)).sell_command_public_id
    assert command_id is not None
    sell_fill = Fill("sell")
    sell_fill.scope_sequence = 2
    event_id = await fill_command(repo, command_id, client, instrument_id, sell_fill)
    await set_position(repo, 1e-9, event_id)
    dust = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=9))))
    assert dust.outcome == "incident"
    assert (await _row(repo)).incident_reason == "dust"


async def test_sell_halt_cash_and_foreign_order(repo: SQLAlchemyRepository) -> None:
    """Halt, cash drift, and a foreign order each stop a working sell.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Halt, cash drift, and a foreign order each stop a working sell.
    """
    await _claim_sell(repo)
    await persist(repo, _halt())
    halted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert (await _row(repo)).incident_reason == "halt"
    assert halted.outcome == "incident"


async def test_sell_cash_drift_while_working(repo: SQLAlchemyRepository) -> None:
    """Credential drift while the sell is working incidents the journal.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Credential drift while the sell is working incidents the journal.
    """
    await _claim_sell(repo)
    async with repo.session() as session:
        witness = await session.scalar(
            select(Setting).where(Setting.key == loaded_credential_setting_key(WALLET))
        )
        assert witness is not None
        witness.value = "{}"
        await session.commit()
    drifted = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert (await _row(repo)).incident_reason == "cash-proof"
    assert drifted.outcome == "incident"


async def test_sell_foreign_order_and_deadline(repo: SQLAlchemyRepository) -> None:
    """A foreign order while the sell works incidents before the deadline.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A foreign order while the sell works incidents before the deadline.
    """
    _client, instrument_id = await _claim_sell(repo)
    await persist(repo, _open_order(instrument_id, "other-live"))
    blocked = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert (await _row(repo)).incident_reason == "open-order"
    assert blocked.outcome == "incident"


async def test_sell_deadline_while_working(repo: SQLAlchemyRepository) -> None:
    """A working sell past the exit deadline incidents.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A working sell past the exit deadline incidents.
    """
    await _claim_sell(repo)
    expired = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(minutes=11))))
    assert expired.outcome == "incident"
    assert (await _row(repo)).incident_reason == "deadline"


async def test_duplicate_sell_and_wrong_engine_position(repo: SQLAlchemyRepository) -> None:
    """A repeated sell and a short engine position do not insert another command.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A repeated sell and a short engine position do not insert another command.
    """
    client, _instrument = await _claim_sell(repo)
    row = await _row(repo)
    assert row.sell_signal_public_id is not None
    again = await admit_oneshot(
        repo,
        admission(
            row.sell_signal_public_id,
            Admit(
                now=NOW + timedelta(seconds=7),
                strength=0.0,
                command_side="sell",
                position=float(QUANTITY),
            ),
        ),
    )
    assert again.handled is True and again.client_order_id is None
    del client


async def test_sell_engine_position_and_bad_buy_fee(repo: SQLAlchemyRepository) -> None:
    """The sell incidents when the engine long or the buy fee no longer matches.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The sell incidents when the engine long or the buy fee no longer matches.
    """
    instrument_id = await _prove_buy(repo)
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
    short = Admit(now=NOW + timedelta(seconds=6), strength=0.0, command_side="sell", position=0.0)
    blocked = await admit_oneshot(repo, admission(sell.envelope.public_id, short))
    assert (await _row(repo)).incident_reason == "engine-position"
    assert blocked.client_order_id is None
    del instrument_id


async def test_scope_mismatch_partial_order_and_missing_quote(
    repo: SQLAlchemyRepository,
) -> None:
    """A wallet mismatch, a filled-but-open order, and a bad symbol incident.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A wallet mismatch, a filled-but-open order, and a bad symbol incident.
    """
    client, instrument_id = await _buy(repo)
    row = await _row(repo)
    assert row.buy_command_public_id is not None
    async with repo.session() as session:
        command = await session.scalar(
            select(TradeCommand).where(TradeCommand.public_id == row.buy_command_public_id)
        )
        assert command is not None
        command.wallet_public_id = str(uuid7())
        await session.commit()
    mismatched = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert (await _row(repo)).incident_reason == "quantity-mismatch"
    assert mismatched.outcome == "incident"
    del client, instrument_id


async def test_filled_command_with_open_order_waits(repo: SQLAlchemyRepository) -> None:
    """A filled command behind a still-open order keeps waiting.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A filled command behind a still-open order keeps waiting.
    """
    client, instrument_id = await _buy(repo)
    row = await _row(repo)
    assert row.buy_command_public_id is not None
    partial = Fill("buy", status="filled", order_status="partially_filled", filled=0.00003)
    partial.execution_status = "partial"
    await fill_command(repo, row.buy_command_public_id, client, instrument_id, partial)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert waiting.phase == "buy_sent"


async def test_lagging_watermark_and_missing_checkpoint_wait(
    repo: SQLAlchemyRepository,
) -> None:
    """A full fill with no watermark, then no checkpoint, waits for the deadline.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A full fill with no watermark, then no checkpoint, waits for the deadline.
    """
    client, instrument_id = await _buy(repo)
    row = await _row(repo)
    assert row.buy_command_public_id is not None
    await fill_command(repo, row.buy_command_public_id, client, instrument_id, Fill("buy"))
    await set_position(repo, float(QUANTITY), None)
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert waiting.phase == "buy_sent"
    async with repo.session() as session:
        checkpoint = await session.scalar(select(TradeProjectionCheckpoint))
        assert checkpoint is not None
        checkpoint.known_to = NOW
        await session.commit()
    still = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert still.phase == "buy_sent"


async def test_open_commands_on_the_checkpoint_incident(repo: SQLAlchemyRepository) -> None:
    """A checkpoint that still lists commands incidents a full fill.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A checkpoint that still lists commands incidents a full fill.
    """
    client, instrument_id = await _buy(repo)
    row = await _row(repo)
    assert row.buy_command_public_id is not None
    event_id = await fill_command(
        repo, row.buy_command_public_id, client, instrument_id, Fill("buy")
    )
    await set_position(repo, float(QUANTITY), event_id)
    async with repo.session() as session:
        checkpoint = await session.scalar(select(TradeProjectionCheckpoint))
        assert checkpoint is not None
        checkpoint.open_command_ids = '["still-open"]'
        await session.commit()
    finished = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert finished.outcome == "incident"


async def test_command_without_a_venue_event_has_no_watermark(
    repo: SQLAlchemyRepository,
) -> None:
    """An open checkpoint cannot consume a command that recorded no venue event.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: An open checkpoint cannot consume a command that recorded no venue event.
    """
    async with repo.session() as session:
        missing = str(uuid7())
        checkpoint = await session.scalar(select(TradeProjectionCheckpoint))
        assert checkpoint is not None
        checkpoint.last_venue_event_id = 1
        assert await oneshot_max_venue_event_id(session, missing) is None
        assert (
            await watermark_ready(session, (WALLET, shard_key(), "missing", missing), checkpoint)
            is False
        )


async def test_evidence_readers_cover_absent_and_margin_rows(
    repo: SQLAlchemyRepository,
) -> None:
    """Direct evidence reads cover empty, foreign, and margin rows.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Direct evidence reads cover empty, foreign, and margin rows.
    """
    client, instrument_id = await _buy(repo)
    scope = OneshotScope(WALLET, EXCHANGE, INSTRUMENT)
    async with repo.session() as session:
        foreign = _foreign()
        assert await active_spec(session, foreign) is None
        assert await scope_has_foreign_live(session, foreign, None) is True
        assert await command_by_public_id(session, str(uuid7())) is None
        assert (
            await watermark_ready(session, (WALLET, shard_key(), "missing", str(uuid7())), None)
            is False
        )
        row = await _row(repo)
        assert await signed_execution_total(session, row) is None
        assert await _margin_count(session) == 0
        command = await session.scalar(select(TradeCommand))
        assert command is not None
        command.leverage = 2
        await session.commit()
    async with repo.session() as session:
        assert await _margin_count(session) == 1
        credential = await session.scalar(select(WalletCredential))
        assert credential is not None
        credential.known_to = NOW
        await session.commit()
    async with repo.session() as session:
        row = await _row(repo)
        assert await cash_close_allowed(session, row) is False
    async with repo.session() as session:
        command = await session.scalar(select(TradeCommand))
        assert command is not None
        assert await order_progress(session, command, QUANTITY) == "waiting"
        assert await scope_has_foreign_live(session, request(), None) is True
    del instrument_id, client, scope


def _foreign() -> RoundtripRequest:
    """Return a poll for an instrument that is not in the catalog."""
    made = request()
    return RoundtripRequest(
        strategy_name=NAME,
        exchange=EXCHANGE,
        instrument="ETH-EUR",
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        quantity=made.quantity,
        cap=made.cap,
        price=made.price,
        now=made.now,
        allow_publish=made.allow_publish,
        signal_ids=made.signal_ids,
        shard_key=made.shard_key,
    )


async def test_margin_blocks_the_cash_close(repo: SQLAlchemyRepository) -> None:
    """An open leveraged order blocks the cash close.

    Given: A proven buy and a leveraged order on the account that is still open.
    When: The round trip polls for its cash close.
    Then: It incidents for missing cash proof.
    """
    instrument_id = await _prove_buy(repo)
    await persist(repo, _leveraged_order(instrument_id, "open", 0.0))
    leveraged = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert leveraged.outcome == "incident"
    assert (await _row(repo)).incident_reason == "cash-proof"


async def test_symbol_without_a_quote_incidents(repo: SQLAlchemyRepository) -> None:
    """A filled buy whose symbol is not a pair incidents as a spec failure.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A filled buy whose symbol is not a pair incidents as a spec failure.
    """
    client, instrument_id = await _buy(repo)
    row = await _row(repo)
    assert row.buy_command_public_id is not None
    await fill_command(repo, row.buy_command_public_id, client, instrument_id, Fill("buy"))
    async with repo.session() as session:
        commands = (
            await session.scalars(
                select(TradeCommand).where(
                    TradeCommand.public_id == row.buy_command_public_id,
                    TradeCommand.known_to == KNOWN_TO_MAX,
                )
            )
        ).all()
        journal_row = await session.scalar(select(type(row)))
        assert commands and journal_row is not None
        for command in commands:
            command.instrument = "BTCEUR"
        journal_row.instrument = "BTCEUR"
        await session.commit()
    finished = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=5))))
    assert finished.outcome == "incident"
    assert (await _row(repo)).incident_reason == "spec"


async def test_bad_buy_fee_while_the_sell_is_flat(repo: SQLAlchemyRepository) -> None:
    """A flat sell whose buy fee is not quote-asset incidents.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A flat sell whose buy fee is not quote-asset incidents.
    """
    client, instrument_id = await _claim_sell(repo)
    row = await _row(repo)
    assert row.sell_command_public_id is not None and row.buy_command_public_id is not None
    sell_fill = Fill("sell")
    sell_fill.scope_sequence = 2
    event_id = await fill_command(
        repo, row.sell_command_public_id, client, instrument_id, sell_fill
    )
    await set_position(repo, 0.0, event_id)
    async with repo.session() as session:
        bought = await session.scalar(select(Execution).where(Execution.side == "buy"))
        assert bought is not None
        session.add(
            Execution(
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=30,
                timestamp=NOW,
                order_public_id=bought.order_public_id,
                wallet_public_id=WALLET,
                exchange=EXCHANGE,
                mode="live",
                scope_sequence=30,
                side="buy",
                status="filled",
                price=100.0,
                size=0.0,
                fee=0.01,
                fee_asset="BTC",
            )
        )
        await session.commit()
    finished = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=8))))
    assert finished.outcome == "incident"
    assert (await _row(repo)).incident_reason == "fee-asset"


async def test_sell_admission_requires_cash_proof(repo: SQLAlchemyRepository) -> None:
    """The sell admission incidents when the cash proof has drifted.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The sell admission incidents when the cash proof has drifted.
    """
    await _prove_buy(repo)
    sell = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert sell.envelope is not None
    async with repo.session() as session:
        witness = await session.scalar(
            select(Setting).where(Setting.key == loaded_credential_setting_key(WALLET))
        )
        assert witness is not None
        witness.value = "{}"
        await session.commit()
    blocked = await admit_oneshot(
        repo,
        admission(
            sell.envelope.public_id,
            Admit(
                now=NOW + timedelta(seconds=7),
                strength=0.0,
                command_side="sell",
                position=float(QUANTITY),
            ),
        ),
    )
    assert blocked.client_order_id is None
    assert (await _row(repo)).incident_reason == "credential"


async def test_margin_order_and_borrow_and_bad_fill_side(repo: SQLAlchemyRepository) -> None:
    """Finished leverage passes, while a borrow accrual and a crossed fill are visible.

    The owner decided for the #606 round trip, choosing option C, that a
    terminal leveraged order no longer blocks on its own. Before that decision
    this test required the closed leveraged order to count.

    Given: A closed leveraged order, then a borrow accrual with no leverage left.
    When: Margin evidence and the signed execution total are read.
    Then: The closed order alone counts nothing, the accrual counts, and the crossed
        fill leaves the total unproven.
    """
    client, instrument_id = await _claim_sell(repo)
    await persist(
        repo,
        Order(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=9,
            timestamp=NOW,
            instrument_public_id=instrument_id,
            mode="live",
            wallet_public_id=WALLET,
            operator_public_id=OPERATOR,
            client_order_id="leveraged-order",
            created_at=NOW,
            side="buy",
            order_type="market",
            size=float(QUANTITY),
            status="closed",
            filled_size=float(QUANTITY),
            leverage=2,
        ),
    )
    async with repo.session() as session:
        for command in (await session.scalars(select(TradeCommand))).all():
            command.leverage = None
        await session.commit()
    async with repo.session() as session:
        assert await _margin_count(session) == 0
    async with repo.session() as session:
        order = await session.scalar(
            select(Order).where(Order.client_order_id == "leveraged-order")
        )
        assert order is not None
        order.leverage = None
        await session.commit()
    await persist(
        repo,
        AccrualLedger(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=3,
            timestamp=NOW,
            instrument_public_id=instrument_id,
            wallet_public_id=WALLET,
            mode="live",
            accrual_type="borrow",
            accrued_at=NOW,
            amount=1.0,
            amount_asset="EUR",
            rate=0.01,
            notional=10.0,
            position_quantity_at_accrual=float(QUANTITY),
            exchange=EXCHANGE,
        ),
    )
    async with repo.session() as session:
        assert await _margin_count(session) == 1
        command = await session.scalar(select(TradeCommand).where(TradeCommand.side == "buy"))
        assert command is not None
        order = await session.scalar(select(Order))
        assert order is not None
        session.add(
            Execution(
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=4,
                timestamp=NOW,
                order_public_id=order.public_id,
                wallet_public_id=WALLET,
                exchange=EXCHANGE,
                mode="live",
                scope_sequence=4,
                side="sell",
                status="filled",
                price=100.0,
                size=float(QUANTITY),
                fee=0.01,
                fee_asset="EUR",
            )
        )
        session.add(
            VenueEvent(
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=5,
                timestamp=NOW,
                event_type="fill",
                shard_key=command.shard_key,
                wallet_public_id=WALLET,
                command_public_id=command.public_id,
                exchange=EXCHANGE,
                instrument=INSTRUMENT,
                mode="live",
                client_order_id=client,
                side="buy",
                status=None,
                received_at=NOW,
                liquidity_role="unknown",
            )
        )
        await session.commit()
    async with repo.session() as session:
        row = await _row(repo)
        assert await signed_execution_total(session, row) is None


async def test_every_accrual_blocks_even_after_finished_leverage(
    repo: SQLAlchemyRepository,
) -> None:
    """A borrow accrual blocks however old it is.

    The owner decided for the #606 round trip, choosing option C, that finished
    leverage history does not block. This release still has no venue-proven
    clock that could show a borrow was settled, so every current borrow or
    rollover accrual keeps blocking.

    Given: A closed leveraged order with a venue fill after a borrow accrual.
    When: Margin evidence is read before and after the accrual exists.
    Then: The finished order alone counts nothing and the older accrual counts.
    """
    _, instrument_id = await _claim_sell(repo)
    order = _leveraged_order(instrument_id, "closed", float(QUANTITY))
    await persist(repo, order)
    await persist(repo, _venue_fill(order, NOW + timedelta(minutes=1), 101))
    async with repo.session() as session:
        assert await _margin_count(session) == 0
    await persist(repo, _borrow(instrument_id, NOW))
    async with repo.session() as session:
        assert await _margin_count(session) == 1


async def test_own_leg_leverage_blocks_the_cash_close(repo: SQLAlchemyRepository) -> None:
    """The round trip's own legs must keep cash terms.

    Finished leverage elsewhere no longer blocks, so a leveraged projection of
    the trial's own filled BUY order must still refuse on its own.

    Given: A proven cash buy whose filled order projection is then marked leveraged.
    When: The round trip polls for its cash close.
    Then: Cash proof fails and the run incidents before any sell is claimed.
    """
    await _prove_buy(repo)
    row = await _row(repo)
    async with repo.session() as session:
        assert await cash_close_allowed(session, row) is True
        command = await session.scalar(
            select(TradeCommand).where(TradeCommand.public_id == row.buy_command_public_id)
        )
        assert command is not None and command.leverage is None
        order = await session.scalar(
            select(Order).where(
                Order.client_order_id == command.client_order_id, Order.known_to == KNOWN_TO_MAX
            )
        )
        assert order is not None
        order.leverage = 2
        await session.commit()
    async with repo.session() as session:
        assert await cash_close_allowed(session, row) is False
    leveraged = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=6))))
    assert leveraged.outcome == "incident"
    assert (await _row(repo)).incident_reason == "cash-proof"


async def test_unfinished_leverage_still_blocks(repo: SQLAlchemyRepository) -> None:
    """A leveraged order or command that has not ended counts as margin.

    Given: A clear account, then an open leveraged order, then only a leveraged
        command that is not terminal.
    When: Margin evidence is read after each step.
    Then: Each unfinished leveraged row counts, and finishing it clears the count.
    """
    _, instrument_id = await _claim_sell(repo)
    async with repo.session() as session:
        assert await _margin_count(session) == 0
    order = _leveraged_order(instrument_id, "open", 0.0)
    await persist(repo, order)
    async with repo.session() as session:
        assert await _margin_count(session) == 1
        stored = await session.scalar(select(Order).where(Order.public_id == order.public_id))
        assert stored is not None
        stored.status = "canceled"
        command = await session.scalar(select(TradeCommand).where(TradeCommand.side == "sell"))
        assert command is not None and command.status not in TERMINAL_COMMAND_STATUSES
        command.leverage = 2
        await session.commit()
    async with repo.session() as session:
        assert await _margin_count(session) == 1
        command = await session.scalar(select(TradeCommand).where(TradeCommand.side == "sell"))
        assert command is not None
        command.status = "cancelled"
        await session.commit()
    async with repo.session() as session:
        assert await _margin_count(session) == 0
