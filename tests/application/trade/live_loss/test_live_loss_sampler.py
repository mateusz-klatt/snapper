"""Exercise the executor's private reads and the atomic live loss decision."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_loss_account
from snapper.application.trade import live_loss_sampler as sampler
from snapper.application.trade import live_loss_watch as watch
from snapper.application.trade.live_loss_account import LEDGER_READ_DEADLINE
from snapper.application.trade.live_loss_account import READ_DEADLINE
from snapper.application.trade.live_loss_account import AccountReading
from snapper.application.trade.live_loss_account import LedgerPass
from snapper.application.trade.live_loss_account import LedgerReference
from snapper.application.trade.live_loss_account import LedgerWalker
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import read_marks
from snapper.application.trade.live_loss_gate import exposure_block
from snapper.application.trade.live_loss_sampler import LiveLossSampler
from snapper.application.trade.live_loss_sampler import Observation
from snapper.application.trade.live_loss_sampler import store_observation
from snapper.application.trade.trade_service import TradeService
from snapper.config.credentials import CredentialVersion
from snapper.core.live_loss_risk import BLOCK_AFTER
from snapper.core.live_loss_risk import LEDGER_MAX_AGE
from snapper.core.live_loss_risk import LEDGER_OVERLAP
from snapper.core.live_loss_risk import AssetMark
from snapper.core.live_loss_risk import has_unexplained_inflow
from snapper.data.live_loss_store import LiveLossClockError
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.models import LiveWalletObservation
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.trade.test_live_halt import _state
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_wallet
from tests.application.trade.test_live_wallet_admission import _rotate_credential
from tests.application.trade.test_trade_service import _make_venue_event
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import raw_order_by_hand
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_loss import holdings_document
from tests.helpers.live_loss import loss_anchor
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample
from tests.helpers.live_loss import seed_loss_anchor

D = Decimal
_REVISION = CredentialVersion(
    str(uuid7()), HALT_WALLET, "kraken", "api_key_secret", datetime.now(UTC)
)


@pytest.fixture(name="halt_repo")
async def _credentialed_repo(halt_repo: SQLAlchemyRepository) -> SQLAlchemyRepository:
    """Bind the existing halt fixture to a real open credential for the sampling transaction."""
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": _REVISION.timestamp}
    async with halt_repo.session() as session:
        session.add_all(
            (
                Wallet(public_id=HALT_WALLET, label="loss", is_paper=False, **clock),
                WalletCredential(
                    public_id=_REVISION.public_id,
                    wallet_public_id=HALT_WALLET,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture",
                    **clock,
                ),
            )
        )
        await session.commit()
    return halt_repo


def _entry(
    ledger_id: str,
    kind: str = "deposit",
    amount: str = "20",
    balance: str = "120",
    asset: str = "EUR",
) -> KrakenLedgerEntry:
    """One ledger event denominated in wallet units."""
    now = datetime.now(UTC).timestamp()
    return KrakenLedgerEntry(
        ledger_id, "ref", str(now), int(now), kind, "", "currency", asset, amount, "0", balance
    )


def _seen(eur: str, *entries: KrakenLedgerEntry, age: int = 0) -> Observation:
    """A completed bracket with a covering ledger walk."""
    now = datetime.now(UTC) - timedelta(seconds=age)
    return Observation(
        now,
        ACCOUNT_A,
        AccountReading({"EUR": D(eur)}, D(eur), D(0), False),
        ledger=LedgerPass(now, entries, True),
    )


async def _record(
    repo: SQLAlchemyRepository, seen: Observation, credential: CredentialVersion = _REVISION
) -> str:
    """Commit through the same transaction as the executor."""
    async with repo.session() as session:
        outcome = await store_observation(
            LiveLossStore(session, credential.wallet_public_id),
            seen,
            SequenceTracker(),
            credential=credential,
        )
        await session.commit()
        return outcome


async def _last(repo: SQLAlchemyRepository) -> LiveLossSample:
    """Read the actual last row, including a failed identity read."""
    async with repo.session() as session:
        row = (
            await session.scalars(select(LiveLossSample).order_by(LiveLossSample.id.desc()))
        ).first()
        assert row is not None
        return row


def _booked(side: str, closed: bool, price: float) -> AccountReading:
    """Book a EUR entry, rollover and optionally exit through the trade engine."""
    service = TradeService(initial_cash=100)
    shard = "kraken.BTC-EUR.live"
    for index, direction in enumerate(
        (side, "sell" if side == "buy" else "buy") if closed else (side,), 1
    ):
        event = _make_venue_event(
            index,
            shard_key=shard,
            instrument="BTC-EUR",
            side=direction,
            fill_size=1,
            fill_price=100 if index == 1 else price,
            fee_asset="EUR",
            fee=0.5,
        )
        event["spot_financing"] = "margin"
        service.apply_venue_event(event)
    service.add_funding_accrual(shard, 0.5)
    equity = D(str(service.mark_to_market(shard, price)))
    position = service.get_position(shard)
    unrealized = D(str(position.position_qty * (price - 100)))
    return AccountReading({"EUR": equity - unrealized}, equity, unrealized, not closed)


@pytest.mark.parametrize(
    "side,closed,price",
    [("buy", False, 51), ("sell", False, 149), ("buy", True, 51.5), ("sell", True, 148.5)],
)
async def test_booked_loss_with_fees_and_rollover(
    halt_repo: SQLAlchemyRepository, side: str, closed: bool, price: float
) -> None:
    """Book a loss on either side of the market, before and after closing.

    Given a EUR wallet,
    When fees and rollover bring a fill to the limit,
    Then two readings stop it.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    reading = _booked(side, closed, price)
    assert reading.kraken_eur == 50
    assert await _record(halt_repo, replace(_seen("50", age=4), reading=reading)) == "breach"
    assert not (await _state(halt_repo)).latched
    assert await _record(halt_repo, replace(_seen("50"), reading=reading)) == "latched"
    sample = await _last(halt_repo)
    assert sample.breach and D(str(sample.loss_eur)) == 50
    assert D(str(sample.own_eur)) == D(str(sample.kraken_eur)) == 50
    assert (await _state(halt_repo)).latched


@pytest.mark.parametrize("age,expected", [(60, "latched"), (61, "breach")])
async def test_breach_recovery_breach(
    halt_repo: SQLAlchemyRepository, age: int, expected: str
) -> None:
    """A partial recovery preserves the breach for exactly sixty seconds.

    Given a bad tick,
    When a recovery intervenes,
    Then a second breach stops trading at sixty seconds and starts a new window at sixty-one.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    final = _seen("49.99")
    first = replace(_seen("50"), requested_at=final.requested_at - timedelta(seconds=age))
    assert await _record(halt_repo, first) == "breach"
    assert await _record(halt_repo, _seen("50.01", age=3)) == "valid"
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert exposure_block(position, final.requested_at) == (
            "live_loss_limit_reached" if age == 60 else None
        )
    assert not (await _state(halt_repo)).latched
    assert await _record(halt_repo, final) == expected


async def test_decision_rolls_back_with_sample_and_never_relatches(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit the halt and its triggering sample together exactly once.

    Given a second breach,
    When the write rolls back,
    Then neither stop nor sample survives.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=100)
    assert await _record(halt_repo, _seen("50", age=4)) == "breach"
    seen = replace(
        _seen(
            "49", _entry("btc", "trade", "0.49", "0.49", "BTC"), _entry("cash", "trade", "-50", "0")
        ),
        reading=AccountReading({"BTC": D("0.49")}, D(49), D(0), False),
        marks={"BTC": AssetMark(D(100))},
    )
    async with halt_repo.session() as session:
        assert (
            await store_observation(
                LiveLossStore(session, HALT_WALLET), seen, SequenceTracker(), credential=_REVISION
            )
            == "latched"
        )
        await session.rollback()
    assert not (await _state(halt_repo)).latched and (await _last(halt_repo)).loss_eur == "50"
    assert await _record(halt_repo, seen) == "latched"
    state = await _state(halt_repo)
    assert all(
        text in state.reason for text in ("51.00 EUR", "50.00 EUR", "100.00 EUR", "0.49 BTC")
    )
    latch = AsyncMock()
    monkeypatch.setattr(sampler, "latch_live_halt", latch)
    assert await _record(halt_repo, seen) == "latched"
    latch.assert_not_awaited()


async def test_ledger_lag_duplicate_unknown_and_unpriced(halt_repo: SQLAlchemyRepository) -> None:
    """Deduplicate ledger pages and count unknown incoming funds conservatively.

    Given a delayed deposit,
    When only partial evidence arrives,
    Then it cannot mask a loss.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    deposit = _entry("d", "new_reward")
    assert await _record(halt_repo, _seen("120")) == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "unexplained_inflow"
    through = (await _last(halt_repo)).ledger_through
    partial = LedgerPass(datetime.now(UTC), (deposit, deposit), False)
    assert await _record(halt_repo, replace(_seen("120"), ledger=partial)) == "invalid"
    assert (await _last(halt_repo)).ledger_through == through
    assert (
        await _record(halt_repo, _seen("120", deposit, _entry("f", "fee"), _entry("r", "rollover")))
        == "valid"
    )
    assert (await _last(halt_repo)).loss_eur == "0"
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert [row.ledger_id for row in position.pending] == ["d"]
        assert exposure_block(position, datetime.now(UTC)) == "live_loss_funding_unconfirmed"
    assert (
        await _record(halt_repo, _seen("70", deposit, _entry("w", "withdrawal", "-50", "70")))
        == "breach"
    )
    assert await _record(halt_repo, _seen("70", _entry("u", asset="UNKNOWN"))) == "latched"
    assert (await _last(halt_repo)).invalid_reason == "funding_unvalued"


async def test_derivatives_results_do_not_create_funding_or_mask_spot_loss(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep derivatives results out of the Spot funding calculation.

    Given: A Futures trading fee with two conversion legs, a periodic payment and a Spot deposit.
    When: The complete ledger walk accompanies a decline in Spot equity.
    Then: Only the deposit is pending, and the Spot loss includes the decline before the deposit.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    trade = replace(_entry("futures-trade", "derivativesfuturestrade", "0", "0", "USD"), fee="0.04")
    conversion_in = _entry("converted-usd", "derivativesflexconversion", "0.04", "0.04", "USD")
    conversion_out = _entry("converted-eur", "derivativesflexconversion", "-0.037", "15", "EUR")
    closing_trade = replace(
        _entry("futures-close", "derivativesfuturestrade", "-1.10", "4", "USD"), fee="0.06"
    )
    payment = _entry("futures-payment", "derivativesfundingratechange", "1", "5", "USD")
    deposit = _entry("spot-deposit", balance="80")
    ledger = _seen("80", deposit, trade, conversion_in, conversion_out, closing_trade, payment)
    assert await _record(halt_repo, ledger) == "valid"
    assert (await _last(halt_repo)).loss_eur == "40"
    assert await _pending_ids(halt_repo) == [deposit.venue_ledger_id]


@pytest.mark.parametrize("kind", ["deposit", "reward", "transfer"])
async def test_unpriced_funding_cannot_hide_a_crash(
    halt_repo: SQLAlchemyRepository, kind: str
) -> None:
    """Keep the ordinary breach window open while an incoming asset has no price.

    Given BTC worth 100 EUR and a pending cash deposit of 20 EUR,
    When BTC falls to 40 EUR alongside an unpriced credit,
    Then both samples prove a 60 EUR loss without restoring visibility.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    held = replace(
        _seen("0", _entry("buy", "trade", "1", "1", "BTC"), _entry("pay", "trade", "-100", "0")),
        reading=AccountReading({"BTC": D(1)}, D(100), D(0), False),
        marks={"BTC": AssetMark(D(100))},
    )
    assert await _record(halt_repo, held) == "valid"
    before = await _last(halt_repo)
    crash = replace(
        _seen("20", _entry("token", kind, "1", "1", "NEW"), _entry("cash", balance="20")),
        reading=AccountReading({"BTC": D(1), "EUR": D(20), "NEW": D(1)}, D(60), D(0), False),
        marks={"BTC": AssetMark(D(40))},
    )
    assert await _record(halt_repo, crash) == "breach"
    first = await _last(halt_repo)
    assert first.breach and not first.valid and first.loss_eur == "60"
    assert first.invalid_reason == "funding_unvalued"
    assert not (await _state(halt_repo)).latched
    retake = replace(crash, requested_at=crash.requested_at + timedelta(seconds=4), ledger=None)
    assert await _record(halt_repo, retake) == "latched"
    second = await _last(halt_repo)
    assert second.evidence and second.evidence["confirms_breach"] == first.public_id
    assert (await _state(halt_repo)).latched
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert position.sample and position.sample.public_id == before.public_id
        assert position.loss is None


async def test_pending_and_cancelled_withdrawal(halt_repo: SQLAlchemyRepository) -> None:
    """The anchor never benefits from a credit.

    Given a withdrawal,
    When it is reversed,
    Then the anchor never benefits from a credit.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    outgoing = _entry("withdraw", "withdrawal", "-25", "75")
    assert await _record(halt_repo, _seen("75", outgoing)) == "valid"
    assert (await _last(halt_repo)).loss_eur == "25"
    assert await _record(halt_repo, _seen("100", outgoing)) == "invalid"
    assert (
        await _record(halt_repo, _seen("100", outgoing, _entry("return", "transfer", "25", "100")))
        == "valid"
    )
    assert (await _last(halt_repo)).loss_eur == "25"


async def test_balance_bracket_retries_and_yields(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One coherent reading survives.

    Given a split read and a busy nonce,
    When the retry settles,
    Then one coherent reading survives.
    """
    client = KrakenAccount().client(monkeypatch)
    balances = AsyncMock(
        side_effect=[
            PrivateRestBusyError("busy"),
            {"EUR": D(100)},
            {"EUR": D(90)},
            {"EUR": D(90)},
            {"EUR": D(90), "BTC": D(0)},
        ]
    )
    trade = AsyncMock(return_value=KrakenTradeBalance("90", "0", "1", "-2", "0", "0", None))
    page = AsyncMock(return_value=KrakenLedgerCursorPage((_entry("old", asset="ZEUR"),), None))
    monkeypatch.setattr(client, "read_account_balances", balances)
    monkeypatch.setattr(client, "read_eur_trade_balance", trade)
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", page)
    worker = LiveLossSampler(halt_repo, client, await _add_wallet(halt_repo, "test"), lambda: False)
    assert await worker.sample() == "valid" and worker.valid_samples == 1
    sample = await _last(halt_repo)
    assert sample.equity_eur == "88" and sample.exposure and trade.await_count == 2
    async with halt_repo.session() as session:
        entry = (await session.scalars(select(LiveLossFunding))).one()
        assert (entry.asset, entry.state) == ("EUR", "baseline")
    balances.side_effect = [{"EUR": D(v)} for v in range(4)]
    assert await worker.sample() == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "account_moved"
    monkeypatch.setattr(client, "read_wallet_account_id", AsyncMock(side_effect=TimeoutError))
    assert await worker.sample() == "invalid" and worker.valid_samples == 1
    assert (await _last(halt_repo)).account_id is None
    with pytest.raises(TimeoutError):
        await PatientReader(lambda: True, 0).read(client.read_wallet_account_id)
    busy = MagicMock(side_effect=[True, False])
    read = AsyncMock(return_value=ACCOUNT_A)
    assert await PatientReader(busy, asyncio.get_running_loop().time() + 5).read(read) == ACCOUNT_A
    assert busy.call_count == 2
    read.assert_awaited_once()


async def test_marks_and_held_funds(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each unit counts once.

    Given cash held by an order,
    When balances are valued,
    Then each unit counts once.
    """
    case = wallet_case
    await case.observation("0")
    await case.place(case.request(0.1))
    case.venue.balances = {"ZEUR": "90", "XXBT": "0.1"}
    trade = AsyncMock(return_value=KrakenTradeBalance("102", "0", "0", "0", "0", "0", None))
    monkeypatch.setattr(case.client, "read_eur_trade_balance", trade)
    bought = KrakenLedgerCursorPage(
        (_entry("asset", "trade", "0.1", "0.1", "BTC"), _entry("cash", "trade", "-10", "90")), None
    )
    page = AsyncMock(side_effect=[bought, TimeoutError])
    monkeypatch.setattr(case.client, "read_venue_ledger_cursor_page", page)
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    assert await worker.sample() == "valid"
    page.assert_awaited_once()
    row = await _last(case.primary)
    assert row.exposure and D(str(row.equity_eur)) == 100
    assert D(str(row.kraken_eur)) == 102
    trade.return_value = replace(trade.return_value, eb="104")
    assert await worker.sample() == "invalid"
    assert (await _last(case.primary)).invalid_reason == "readings_disagree"
    case.venue.balances = {"ZEUR": "130"}
    trade.return_value = replace(trade.return_value, eb="130")
    assert await worker.sample() == "invalid"
    assert page.await_count == 2
    assert (await _last(case.primary)).invalid_reason == "unexplained_inflow"


async def test_mark_catalog(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lowest fresh EUR cross wins.

    Given competing pairs,
    When stale or missing,
    Then the lowest fresh EUR cross wins.
    """
    now = datetime.now(UTC)
    catalog = [
        (asset, "pair", asset, quote)
        for asset, quote in [("X", "EUR"), ("Y", "USD"), ("Z", "USD"), ("Q", "USD")]
    ]
    monkeypatch.setattr(LiveWalletStore, "instruments", AsyncMock(return_value=catalog))
    quotes = [
        {"base": a, "quote": b, "close": c, "open_at": now}
        for a, b, c in [
            ("EUR", "USD", 2),
            ("USD", "EUR", 0.6),
            ("BTC", "EUR", 1),
            ("USD", "EUR", None),
        ]
    ]
    monkeypatch.setattr(
        halt_repo, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=quotes)
    )
    prices = AsyncMock(
        side_effect=[
            {"close": 8, "open_at": now - timedelta(days=1)},
            {"close": 6, "open_at": now},
            None,
        ]
    )
    monkeypatch.setattr(halt_repo, "get_active_latest_1m_candle_price", prices)
    assert await read_marks(halt_repo, HALT_WALLET, {"USD", "X", "Y", "Z"}) == {
        "X": AssetMark(D(8), True),
        "Y": AssetMark(D(3)),
        "USD": AssetMark(D("0.5")),
    }


async def test_walk_resumes_until_the_terminal_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    """Complete the frozen window only when the cursor is exhausted.

    Given: A short first page, two more pages and a repeated row with identical content,
    When: The read budget leaves the last cursor for the next pass,
    Then: The next pass uses the same bounds and retains each entry once.
    """
    client = KrakenAccount().client(monkeypatch)
    future = _entry("future", "derivativesfuturestrade", "0", "25", "ZUSD")
    last = KrakenLedgerCursorPage((_entry("last"),), None)
    pages = AsyncMock(
        side_effect=[
            KrakenLedgerCursorPage((future,), "first"),
            KrakenLedgerCursorPage((future, _entry("middle", asset="ZEUR")), "second"),
            KrakenLedgerCursorPage((_entry("tail"),), "third"),
            last,
            last,
        ]
    )
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", pages)
    walker = LedgerWalker(client)
    reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 5)
    through = datetime.now(UTC)
    first = await walker.advance(reader, through)
    assert not first.complete and len(first.entries) == 3
    second = await walker.advance(reader, through + timedelta(minutes=1))
    assert second.complete and second.started_at == first.started_at
    assert [(entry.venue_ledger_id, entry.asset) for entry in second.entries] == [
        ("future", "USD"),
        ("middle", "EUR"),
        ("tail", "EUR"),
        ("last", "EUR"),
    ]
    assert {balance.asset for balance in second.balances()} == {"EUR"}
    third = await walker.advance(reader, through)
    assert third.complete and third.entries == last.entries
    assert [call.args[2] for call in pages.await_args_list] == [
        None,
        "first",
        "second",
        "third",
        None,
    ]
    assert len({call.args[:2] for call in pages.await_args_list[:4]}) == 1
    assert pages.await_args_list[-1].args[0] == int((through - LEDGER_OVERLAP).timestamp())


@pytest.mark.parametrize("fault", ["cycle", "conflict", "malformed", "outside", "rejected"])
async def test_walk_restarts_after_invalid_cursor_evidence(
    monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    """Keep observations from valid pages without accepting corrupt pagination evidence.

    Given: A read with one accepted page before invalid data or a rejected cursor,
    When: The next cursor page fails validation,
    Then: It preserves valid funding evidence and the next pass starts over.
    """
    client = KrakenAccount().client(monkeypatch)
    through = datetime.now(UTC)
    start = int((through - LEDGER_OVERLAP).timestamp())
    deposit = _entry("deposit")
    another_deposit = _entry("another-deposit")
    first = KrakenLedgerCursorPage((deposit,), "first")
    faulty = {
        "cycle": KrakenLedgerCursorPage((another_deposit,), "first"),
        "conflict": KrakenLedgerCursorPage((replace(deposit, balance="999"),), None),
        "malformed": ValueError("malformed Kraken ledger cursor"),
        "rejected": RuntimeError("Kraken rejected the continuation"),
        "outside": KrakenLedgerCursorPage(
            (replace(deposit, ledger_time=str(start), ledger_second=start),), None
        ),
    }
    last = KrakenLedgerCursorPage((_entry("last"),), None)
    pages = AsyncMock(side_effect=[first, faulty[fault], last])
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", pages)
    walker = LedgerWalker(client)
    reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 5)
    incomplete = await walker.advance(reader, through)
    stored = (deposit, another_deposit) if fault == "cycle" else (deposit,)
    assert not incomplete.complete and incomplete.entries == stored
    assert tuple(incomplete.funding().values()) == stored
    assert not walker.active
    complete = await walker.advance(reader, through)
    assert complete.complete and complete.entries == last.entries
    assert [call.args[2] for call in pages.await_args_list] == [None, "first", None]


async def test_sampling_schedule(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry a breach in four seconds and keep sampling through a halt.

    Given a failed retake,
    When sampling continues,
    Then a short retry precedes normal cadence.
    """
    worker = LiveLossSampler(
        halt_repo,
        KrakenAccount().client(monkeypatch),
        await _add_wallet(halt_repo, "schedule"),
        lambda: False,
    )
    monkeypatch.setattr(
        worker,
        "sample",
        AsyncMock(
            side_effect=["breach", TimeoutError, "latched", "valid", "uncertain", "uncertain"]
        ),
    )
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    await worker.run(MagicMock(side_effect=[True] * 6 + [False]))
    assert [round(call.args[0]) for call in sleep.await_args_list] == [4, 4, 20, 20, 4, 20]


@pytest.mark.parametrize("balances", [{"ZEUR": "1", "EUR": "1"}, {"ZEUR": "NaN"}])
async def test_bad_balances_rejected(
    balances: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject the bracket.

    Given duplicate or nonfinite cash,
    When the account reads it,
    Then reject the bracket.
    """
    client = KrakenAccount(balances=balances).client(monkeypatch)
    with pytest.raises(ValueError):
        await client.read_account_balances()


async def test_stale_ledger_and_repair(halt_repo: SQLAlchemyRepository) -> None:
    """The latch is repaired.

    Given an old ledger and missing latch,
    When fresh evidence confirms a loss,
    Then the latch is repaired.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=200)
    assert await _record(halt_repo, replace(_seen("40"), ledger=None)) == "breach"
    assert (await _last(halt_repo)).invalid_reason == "ledger_stale"
    async with halt_repo.session() as session:
        await session.execute(delete(LiveHaltLatch))
        await session.commit()
    assert await _record(halt_repo, _seen("40", age=1)) == "breach"
    assert await _record(halt_repo, _seen("40")) == "latched"
    assert (await _state(halt_repo)).latched


async def test_currency_deposit_keeps_highest_value(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Carry the pending deposit valuation through a sale and a reset check.

    Given an unconfirmed coin deposit,
    When its price rises,
    Then its gain cannot restore budget on reset.
    """
    credential = await _add_wallet(halt_repo, "sampler")
    wallet = credential.wallet_public_id
    anchor = await seed_loss_anchor(halt_repo, wallet, age=100)
    seen = _seen(
        "50",
        _entry("cash", "fee", "-50", "50"),
        _entry("coin", amount="1", asset="BTC", balance="1"),
    )
    for price in (10, 30):
        reading = AccountReading({"EUR": D(50), "BTC": D(1)}, D(50 + price), D(0), False)
        await _record(
            halt_repo,
            replace(seen, reading=reading, marks={"BTC": AssetMark(D(price))}),
            credential,
        )
        assert (await _last(halt_repo)).loss_eur == "50"
        async with halt_repo.session() as session:
            assert (await LiveLossStore(session, wallet).position(anchor)).loss == 50

    stopped = await _state(halt_repo)
    assert stopped.latched
    client = KrakenAccount(balances={"ZEUR": "80"}).client(monkeypatch)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("80", "0", "0", "0", "0", "0", None)),
    )
    sold = KrakenLedgerCursorPage(
        (_entry("sold", "trade", "-1", "0", "BTC"), _entry("sale", "trade", "30", "80")), None
    )
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", AsyncMock(return_value=sold))
    prices = AsyncMock(return_value={"BTC": AssetMark(D(30))})
    monkeypatch.setattr(sampler, "read_marks", prices)
    fence = MagicMock(side_effect=AssertionError("sampler entered wallet fence"))
    monkeypatch.setattr(halt_repo, "live_wallet_writer", fence)
    worker = LiveLossSampler(halt_repo, client, credential, lambda: False)
    for _ in range(2):
        assert await worker.sample() == "latched"
        prices.assert_awaited_with(halt_repo, wallet, {"EUR", "BTC"})
        assert (await _last(halt_repo)).loss_eur == "50"
        async with halt_repo.session() as session:
            assert (await LiveLossStore(session, wallet).position(anchor)).loss == 50
    assert (await _state(halt_repo)).episode_id == stopped.episode_id
    fence.assert_not_called()


async def test_partial_walk_cannot_cross_accounts(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Start at the first page for the replacement account.

    Given a paused walk,
    When the account changes,
    Then issue an initial request for the replacement account.
    """
    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)
    entries = tuple(_entry(str(i), "trade") for i in range(3))
    pages = AsyncMock(
        side_effect=[
            KrakenLedgerCursorPage((entry,), f"page-{index}") for index, entry in enumerate(entries)
        ]
        + [KrakenLedgerCursorPage((), None)]
    )
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", pages)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    worker = LiveLossSampler(halt_repo, client, await _add_wallet(halt_repo, "test"), lambda: False)
    assert await worker.sample() == "invalid"
    monkeypatch.setattr(client, "read_wallet_account_id", AsyncMock(return_value=ACCOUNT_B))
    assert await worker.sample() == "valid"
    assert [call.args[2] for call in pages.await_args_list] == [None, "page-0", "page-1", None]
    assert (await _last(halt_repo)).account_id == ACCOUNT_B


@pytest.mark.parametrize("kind", ["flat", "margin", "send", "stale", "working", "unreadable"])
async def test_exposure_evidence(wallet_case: WalletCase, kind: str) -> None:
    """The outage watch cannot assume flat.

    Given cash only,
    When wallet evidence shows risk or is stale,
    Then the outage watch cannot assume flat.
    """
    case = wallet_case
    await case.observation("0", long="0.1" if kind == "margin" else "0")
    if kind == "send":
        await case.place(case.request(0.1))
    if kind in {"working", "unreadable"}:
        case.venue.accept(case.request(0.1))
        if kind == "unreadable":
            case.venue.open = {"HAND": raw_order_by_hand(case.request(0.1))}
        await case.gate().refresh()
    if kind == "stale":
        async with case.primary.session() as session:
            await session.execute(
                update(LiveWalletObservation).values(
                    observed_at=datetime.now(UTC) - timedelta(seconds=91)
                )
            )
            await session.commit()
    assert await _record(case.primary, _seen("100"), case.credential) == "valid"
    assert (await _last(case.primary)).exposure == (kind != "flat")


async def test_failed_page_still_blocks_detected_funding(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Persist funding found before a failed page.

    Given an old ledger position and a deposit in the first page,
    When the second page fails,
    Then funding immediately blocks admission and the ledger position stays put.
    """
    credential = await _add_wallet(halt_repo, "sampler")
    wallet = credential.wallet_public_id
    anchor = await seed_loss_anchor(halt_repo, wallet, age=90)
    client = KrakenAccount(balances={"ZEUR": "100"}).client(monkeypatch)
    first = KrakenLedgerCursorPage((_entry("incoming"),), "continue")
    pages = AsyncMock(side_effect=[first, TimeoutError, KrakenLedgerCursorPage((), None)])
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", pages)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    worker = LiveLossSampler(halt_repo, client, credential, lambda: False)
    await worker.sample()
    async with halt_repo.session() as session:
        store = LiveLossStore(session, wallet)
        assert [row.ledger_id for row in await store.pending(ACCOUNT_A)] == ["incoming"]
        assert await store.ledger_through(ACCOUNT_A) == anchor.ledger_through
    await worker.sample()
    assert [call.args[2] for call in pages.await_args_list] == [None, "continue", "continue"]


async def test_stalled_ledger_retains_funding_within_read_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop paging at the private read deadline without losing a deposit.

    Given a first page and a second one that never returns,
    When the ledger exhausts its budget,
    Then the walk returns incomplete evidence with the observed deposit.
    """
    client = KrakenAccount().client(monkeypatch)
    first = KrakenLedgerCursorPage((_entry("incoming"),), "continue")

    async def stalled_page(start: int, end: int, cursor: str | None) -> KrakenLedgerCursorPage:
        """Hang after the first page until the caller cancels the private read."""
        if cursor is not None:
            await asyncio.Event().wait()
        return first

    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", stalled_page)
    reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 0.1)
    async with asyncio.timeout(2):
        result = await LedgerWalker(client).advance(reader, datetime.now(UTC))
    assert not result.complete and result.entries == first.entries


@pytest.mark.parametrize(
    "kraken,own,stale", [("50", "40", False), ("40", "50", False), ("49", "50", True)]
)
async def test_disputed_loss_uses_both_readings(
    halt_repo: SQLAlchemyRepository, kraken: str, own: str, stale: bool
) -> None:
    """Use both fresh readings or only Kraken when local marks are stale.

    Given two low readings,
    When only valuation is disputed,
    Then stop without restoring visibility.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=100)
    seen = replace(
        _seen("0", _entry("trade", "trade", "1", "1", "BTC"), _entry("cash", "trade", "-100", "0")),
        reading=AccountReading({"BTC": D(1)}, D(kraken), D(0), False),
        marks={"BTC": AssetMark(D(own), stale)},
    )
    assert await _record(halt_repo, seen) == "breach"
    assert not (await _state(halt_repo)).latched
    row = await _last(halt_repo)
    assert row.breach and not row.valid and row.loss_eur == ("51" if stale else "50")
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert position.sample and position.sample.public_id == anchor.sample_id
        assert exposure_block(position, datetime.now(UTC)) == "live_loss_limit_reached"
    assert await _record(halt_repo, seen) == "latched"
    confirmed = await _last(halt_repo)
    assert confirmed.evidence and confirmed.evidence["confirms_breach"] == row.public_id
    assert (await _state(halt_repo)).latched


@pytest.mark.parametrize("kraken,own", [(45, 95), (95, 45)])
async def test_disputed_straddle_freezes_without_confirming_noise(
    halt_repo: SQLAlchemyRepository, kraken: int, own: int
) -> None:
    """Keep conflicting threshold crossings out of the breach count.

    Given one suspect low reading,
    When repeated,
    Then block increases without a latch.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    seen = replace(_seen("0"), reading=AccountReading({"EUR": D(own)}, D(kraken), D(0), False))
    for _ in range(2):
        assert await _record(halt_repo, seen) == "uncertain"
        assert not (await _last(halt_repo)).breach
    assert not (await _state(halt_repo)).latched
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert exposure_block(position, datetime.now(UTC)) is not None
    assert await _record(halt_repo, _seen("50")) == "breach"


async def test_disputed_loss_deducts_pending_cash(halt_repo: SQLAlchemyRepository) -> None:
    """Apply pending funding before comparing the two readings.

    Given a disputed crash with a deposit,
    When both corrected readings breach,
    Then stop.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=80)
    seen = replace(
        _seen("70", _entry("deposit")), reading=AccountReading({"EUR": D(70)}, D(60), D(0), False)
    )
    assert await _record(halt_repo, seen) == "breach"
    assert (await _last(halt_repo)).loss_eur == "50"


async def test_deposit_spent_on_buy_needs_ledger(halt_repo: SQLAlchemyRepository) -> None:
    """Reconcile both sides of a buy before accepting the new balances.

    Given a deposit spent before the next price,
    When the ledger lags,
    Then reject the apparent trade.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    buy = _entry("asset", "trade", "1", "1", "BTC")
    seen = replace(
        _seen("70", buy),
        reading=AccountReading({"EUR": D(70), "BTC": D(1)}, D(100), D(0), False),
        marks={"BTC": AssetMark(D(30))},
    )
    assert await _record(halt_repo, seen) == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "unexplained_inflow"
    covered = _seen(
        "70",
        _entry("deposit", amount="50", balance="150"),
        buy,
        _entry("cash", "trade", "-80", "70"),
    )
    assert await _record(halt_repo, replace(seen, ledger=covered.ledger)) == "breach"


async def test_recover_after_ledger_overlap(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Restart the walk from the last valid balances.

    Given a long outage,
    When an old deposit reappears in a full walk,
    Then recover visibility.
    """
    case = wallet_case
    old = datetime.now(UTC) - timedelta(minutes=40)
    async with case.primary.session() as session:
        await session.execute(update(LiveLossSample).values(requested_at=old, ledger_through=old))
        await session.commit()
    assert await _record(case.primary, _seen("120"), case.credential) == "invalid"
    at = old + timedelta(minutes=1)
    deposit = replace(_entry("old"), ledger_time=str(at.timestamp()))

    async def page(start: int, end: int, cursor: str | None) -> KrakenLedgerCursorPage:
        """Return the deposit only inside the requested window."""
        return KrakenLedgerCursorPage((deposit,) if start < at.timestamp() <= end else (), None)

    case.venue.balances = {"ZEUR": "120"}
    monkeypatch.setattr(case.client, "read_venue_ledger_cursor_page", page)
    monkeypatch.setattr(
        case.client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("120", "0", "0", "0", "0", "0", None)),
    )
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    assert await worker.sample() == "valid"
    assert (await _last(case.primary)).loss_eur == "0"


async def test_rotated_worker_discards_inflight_breach(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check the loaded credential under the writer lock.

    Given a rotated credential,
    When old reads arrive,
    Then discard both funding and halt evidence.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    assert await _record(case.primary, _seen("49"), case.credential) == "breach"
    prior = await _last(case.primary)
    await _rotate_credential(case)
    monkeypatch.setattr(worker, "_observe", AsyncMock(return_value=_seen("48", _entry("late"))))
    await worker.sample()
    assert not (await _state(case.primary)).latched
    assert (await _last(case.primary)).public_id == prior.public_id
    async with case.primary.session() as session:
        assert not await LiveLossStore(session, wallet).pending(ACCOUNT_A)


@pytest.mark.parametrize("wall,elapsed,expected", [(90, 4, "latched"), (-90, 61, "breach")])
async def test_monotonic_confirmation(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, wall: int, elapsed: int, expected: str
) -> None:
    """Time the confirmation window on the worker's clock.

    Given a wall clock jump,
    When one worker confirms,
    Then only monotonic elapsed time counts.
    """
    case = wallet_case
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    first = replace(_seen("49"), started=100)
    second = replace(
        first, requested_at=first.requested_at + timedelta(seconds=wall), started=100 + elapsed
    )
    monkeypatch.setattr(worker, "_observe", AsyncMock(side_effect=[first, second]))
    assert await worker.sample() == "breach"
    assert await worker.sample() == expected


@pytest.mark.parametrize("elapsed,wall,expected", [(1, -90, 3), (5, 5, 0)])
async def test_monotonic_retake_deadline(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, elapsed: int, wall: int, expected: int
) -> None:
    """Deduct time already spent on private reads.

    Given a slow pass or a clock step,
    When a breach commits,
    Then add no delay past the target.
    """
    case = wallet_case
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    monkeypatch.setattr(worker, "sample", AsyncMock(return_value="breach"))
    now = datetime.now(UTC)
    clock = MagicMock()
    clock.now.side_effect = [now, now + timedelta(seconds=wall)]
    monkeypatch.setattr(sampler, "datetime", clock)
    timer = MagicMock(sleep=AsyncMock())
    timer.get_running_loop.return_value.time.side_effect = [100, 100 + elapsed]
    monkeypatch.setattr(sampler, "asyncio", timer)
    await worker.run(MagicMock(side_effect=[True, False]))
    timer.sleep.assert_awaited_once_with(expected)


@pytest.mark.parametrize("cash", [False, True])
async def test_buy_spends_exact_deposit(halt_repo: SQLAlchemyRepository, cash: bool) -> None:
    """Do not infer a settled trade from matching closing balances.

    Given a purchase funded entirely from a new deposit,
    When the venue publishes the fill before the funding,
    Then both a missing debit and an unmatched debit keep the reading invalid.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    asset = _entry("asset", "trade", "1", "1", "BTC")
    deposit = _entry("deposit", amount="50", balance="150")
    debit = replace(_entry("debit", "trade", "-50", "100"), ledger_time=deposit.ledger_time)
    seen = replace(
        _seen("100", asset, *([debit] if cash else [])),
        reading=AccountReading({"EUR": D(100), "BTC": D(1)}, D(120), D(0), False),
        marks={"BTC": AssetMark(D(20))},
    )
    assert await _record(halt_repo, seen) == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "unexplained_inflow"
    complete = _seen("100", asset, deposit, debit)
    assert await _record(halt_repo, replace(seen, ledger=complete.ledger)) == "valid"
    assert (await _last(halt_repo)).loss_eur == "30"


async def test_old_credit_cannot_pay_for_a_new_buy(halt_repo: SQLAlchemyRepository) -> None:
    """Check the running cash balances as well as the net trade amount.

    Given an older realized gain that is already in the starting balance,
    When a new debit hides a deposit for the same amount,
    Then the older gain cannot explain that purchase.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    earlier = datetime.now(UTC) - timedelta(minutes=5)
    old = replace(_entry("old", "settled", "50", "100"), ledger_time=str(earlier.timestamp()))
    credit = _entry("credit", "trade", "1", "1", "BTC")
    debit = _entry("debit", "trade", "-50", "100")
    seen = replace(
        _seen("100", credit, debit, old),
        reading=AccountReading({"EUR": D(100), "BTC": D(1)}, D(120), D(0), False),
        marks={"BTC": AssetMark(D(20))},
    )
    assert await _record(halt_repo, seen) == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "unexplained_inflow"


async def test_uncertainty_after_breach_keeps_fast_retake(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retake uncertainty promptly within an existing breach window.

    Given a breach,
    When the next sample straddles the limit,
    Then continue rapid retries before slowing down.
    """
    worker = LiveLossSampler(
        halt_repo, KrakenAccount().client(monkeypatch), _REVISION, lambda: False
    )
    assert worker._next_delay("breach", 0).total_seconds() == 4
    assert worker._next_delay("uncertain", 4).total_seconds() == 4
    assert worker._next_delay("invalid", 8).total_seconds() == 4
    assert worker._next_delay("uncertain", 16).total_seconds() == 4
    assert worker._next_delay("uncertain", 20).total_seconds() == 20
    assert worker._next_delay("valid", 36).total_seconds() == 20
    assert worker._next_delay("uncertain", 56).total_seconds() == 4


async def test_invalid_breaks_uncertain_streak(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry a new possible breach promptly.

    Given a disputed reading and its fast retake,
    When two invalid samples precede another dispute,
    Then the next dispute gets its own four-second retake.
    """
    worker = LiveLossSampler(
        halt_repo, KrakenAccount().client(monkeypatch), _REVISION, lambda: False
    )
    assert worker._next_delay("uncertain", 0).total_seconds() == 4
    assert worker._next_delay("invalid", 4).total_seconds() == 20
    assert worker._next_delay("invalid", 24).total_seconds() == 20
    assert worker._next_delay("uncertain", 44).total_seconds() == 4
    assert worker._next_delay("uncertain", 48).total_seconds() == 20


@pytest.mark.parametrize("kraken,stale_mark,expected", [(45, 80, "breach"), (80, 45, "invalid")])
async def test_stale_local_mark_is_no_vote(
    halt_repo: SQLAlchemyRepository, kraken: int, stale_mark: int, expected: str
) -> None:
    """Let the fresh valuation decide when the local price is obsolete.

    Given a stale local valuation,
    When the two readings straddle the threshold,
    Then only two low Kraken readings can trigger the stop.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    seen = replace(
        _seen("0", _entry("asset", "trade", "1", "1", "BTC"), _entry("cash", "trade", "-100", "0")),
        reading=AccountReading({"BTC": D(1)}, D(kraken), D(0), False),
        marks={"BTC": AssetMark(D(stale_mark), True)},
    )
    assert await _record(halt_repo, seen) == expected
    assert not (await _state(halt_repo)).latched
    assert not (await _last(halt_repo)).valid
    assert await _record(halt_repo, seen) == ("latched" if kraken == 45 else "invalid")
    assert (await _state(halt_repo)).latched == (kraken == 45)


@pytest.mark.parametrize("fault", ["ledger_stale", "unexplained_inflow"])
async def test_invalid_ledger_can_still_prove_loss(
    halt_repo: SQLAlchemyRepository, fault: str
) -> None:
    """A missing credit can only increase the loss.

    Given two low readings without usable funding evidence,
    When the loss persists,
    Then block and latch without advancing the last valid sample.
    """
    anchor = await seed_loss_anchor(
        halt_repo, HALT_WALLET, age=200 if fault == "ledger_stale" else 60
    )
    if fault == "ledger_stale":
        seen = replace(_seen("40"), ledger=None)
    else:
        seen = replace(
            _seen("0"),
            reading=AccountReading({"BTC": D(1)}, D(40), D(0), False),
            marks={"BTC": AssetMark(D(40))},
        )
    assert await _record(halt_repo, seen) == "breach"
    row = await _last(halt_repo)
    assert row.breach and not row.valid and row.invalid_reason == fault
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert position.sample and position.sample.public_id == anchor.sample_id
        assert exposure_block(position, datetime.now(UTC)) == "live_loss_limit_reached"
    assert await _record(halt_repo, seen) == "latched"
    assert (await _state(halt_repo)).latched


@pytest.mark.parametrize("reason", ["account_moved", "negative_balance"])
async def test_unreliable_balances_cannot_confirm_loss(
    halt_repo: SQLAlchemyRepository, reason: str
) -> None:
    """Reject incoherent account evidence even when a breach is waiting.

    Given an initial breach,
    When the next bracket is split or a non-cash balance is negative,
    Then the sampler records the failure without confirming the loss.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    assert await _record(halt_repo, _seen("50")) == "breach"
    if reason == "account_moved":
        seen = Observation(datetime.now(UTC), ACCOUNT_A, fault=reason)
    else:
        seen = replace(
            _seen("0"),
            reading=AccountReading({"BTC": D(-1)}, D(0), D(0), False),
            marks={"BTC": AssetMark(D(40))},
        )
    assert await _record(halt_repo, seen) == "invalid"
    row = await _last(halt_repo)
    assert row.invalid_reason == reason and not row.valid and not row.breach
    assert not (await _state(halt_repo)).latched


async def test_collateral_conversion_keeps_margin_fee(halt_repo: SQLAlchemyRepository) -> None:
    """Keep the converted collateral inside the trading result.

    Given a margin fee paid in unpriced EURC,
    When Kraken converts EUR to pay it,
    Then the cash loss counts once and neither leg requires confirmation.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    seen = _seen(
        "99.96",
        _entry("credit", "collateralconversion", "0.040003", "0.040003", "EURC"),
        _entry("debit", "collateralconversion", "-0.04", "99.96"),
        replace(_entry("cost", "margin", "0", "0", "EURC"), fee="0.040003"),
    )
    assert await _record(halt_repo, seen) == "valid"
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert not position.pending and position.loss == D("0.04")


@pytest.mark.parametrize(
    "asset,kind,debit,credit",
    [
        ("BTC.F", "earn", "autoallocate", "autoallocate"),
        ("BTC.S", "transfer", "spottostaking", "stakingfromspot"),
        ("BTC.M", "earn", "allocation", "allocation"),
        ("BTC.B", "earn", "allocation", "allocation"),
    ],
)
async def test_earn_moves_keep_separate_balances(
    wallet_case: WalletCase, asset: str, kind: str, debit: str, credit: str
) -> None:
    """Price the Earn balance while preserving the identities of ledger streams.

    Given a coin split between spot and Earn,
    When an allocation and an actual reward arrive,
    Then only the reward becomes funding and both balances share the spot price.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    marks = await read_marks(case.primary, wallet, {"BTC", asset})
    assert marks[asset] == marks["BTC"] == AssetMark(D(100))
    purchase = _entry("buy", "trade", "1", "1", "BTC")
    payment = _entry("pay", "trade", "-100", "0")
    move = replace(_entry("out", kind, "-0.6", "0.4", "BTC"), subtype=debit, refid="move")
    receive = replace(_entry("in", kind, "0.6", "0.6", asset), subtype=credit, refid="move")
    reward = replace(_entry("bonus", "earn", "0.1", "0.7", asset), subtype="reward")
    seen = replace(
        _seen("0", purchase, payment, move, receive, reward),
        reading=AccountReading({"BTC": D("0.4"), asset: D("0.7")}, D(110), D(0), False),
        marks=marks,
    )
    for _ in range(2):
        assert await _record(case.primary, seen, case.credential) == "valid"
    async with case.primary.session() as session:
        pending = await LiveLossStore(session, wallet).pending(ACCOUNT_A)
        assert [row.ledger_id for row in pending] == ["bonus"]
        assert D(str(pending[0].detected_eur)) == 10
    assert D(str((await _last(case.primary)).loss_eur)) == 0


@pytest.mark.parametrize("held", [True, False])
async def test_stale_deposit_starts_deadline(halt_repo: SQLAlchemyRepository, held: bool) -> None:
    """Refuse the stale one-euro mark on a deposit worth sixty.

    Given a loss of 55 EUR and a deposit of 60 EUR,
    When the asset is held or sold before sampling,
    Then no stale price enters funding evidence or clears the dispute.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    seen = replace(
        _seen("105", _entry("coin", amount="1", balance="1", asset="NEW")),
        marks={"NEW": AssetMark(D(1), stale=True)},
    )
    if held:
        seen = replace(
            seen, reading=AccountReading({"EUR": D(45), "NEW": D(1)}, D(105), D(0), False)
        )
    assert await _record(halt_repo, seen) == "uncertain"
    row = await _last(halt_repo)
    assert row.invalid_reason == "funding_unvalued"
    assert row.evidence and row.evidence["other_prices_eur"] == {}
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert position.pending[0].detected_eur is None
        assert position.unresolved_since == seen.requested_at and position.loss is None


async def test_deposit_sold_before_first_sample(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Capture a sold deposit's value when its ledger entry first appears.

    Given a 55 EUR loss and an immediate sale of a 2000 EUR deposit,
    When the coin falls before the retake,
    Then both readings still prove the breach and the halt latches.
    """
    case = wallet_case
    case.venue.balances = {"ZEUR": "2045"}
    entries = (
        _entry("loss", "margin", "-55", "45"),
        _entry("credit", "deposit", "1", "1", "BTC"),
        _entry("sold", "trade", "-1", "0", "BTC"),
        _entry("sale", "trade", "2000", "2045"),
    )
    page = KrakenLedgerCursorPage(entries, None)
    monkeypatch.setattr(case.client, "read_venue_ledger_cursor_page", AsyncMock(return_value=page))
    trade = KrakenTradeBalance("2045", "0", "0", "0", "0", "0", None)
    monkeypatch.setattr(case.client, "read_eur_trade_balance", AsyncMock(return_value=trade))
    now = datetime.now(UTC)
    candles = AsyncMock(side_effect=[{"close": price, "open_at": now} for price in (2000, 1940)])
    monkeypatch.setattr(case.primary, "get_active_latest_1m_candle_price", candles)
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    assert await worker.sample() == "breach"
    assert (await _last(case.primary)).valid
    async with case.primary.session() as session:
        pending = await LiveLossStore(session, worker.wallet_id).pending(ACCOUNT_A)
        assert D(str(pending[0].detected_eur)) == 2000
    assert await worker.sample() == "latched"
    assert D(str((await _last(case.primary)).loss_eur)) == 55


@pytest.mark.parametrize("published", [False, True])
async def test_earn_deallocation_cannot_hide_missing_deposit(
    wallet_case: WalletCase, published: bool
) -> None:
    """Trace the Earn debit even when its balance ends unchanged.

    Given a deposit that funded a deallocation after the last valid sample,
    When its posting is missing or present in the walk,
    Then the returned cash or its source deposit is deducted once and blocks exposure.

    The last sample is 30 seconds old. A round trip back to its balances within
    its own read bounds would leave the deallocation pending as well.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    earlier = datetime.now(UTC) - timedelta(seconds=30)
    async with case.primary.session() as session:
        await session.execute(
            update(LiveLossSample).values(requested_at=earlier, timestamp=earlier)
        )
        await session.commit()
    marks = await read_marks(case.primary, wallet, {"EUR.F"})
    assert marks == {"EUR.F": AssetMark(D(1))}
    deposit = _entry("deposit", "deposit", "60", "60", "EUR.F")
    debit = replace(_entry("from", "earn", "-60", "0", "EUR.F"), subtype="deallocation")
    credit = replace(_entry("to", "earn", "60", "160"), subtype="deallocation")
    entries = (deposit, debit, credit) if published else (debit, credit)
    seen = replace(_seen("160", *entries), marks=marks)
    assert await _record(case.primary, seen, case.credential) == "valid"
    async with case.primary.session() as session:
        store = LiveLossStore(session, wallet)
        anchor = await store.anchor(ACCOUNT_A)
        assert anchor
        position = await store.position(anchor)
        assert [row.ledger_id for row in position.pending] == ["deposit" if published else "to"]
        assert position.loss == 0
        assert exposure_block(position, datetime.now(UTC)) == "live_loss_funding_unconfirmed"


async def test_failed_funding_lookup_retains_breach(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the completed balance and ledger reads when an extra price lookup fails.

    Given a 60 EUR cash loss and a newly detected token already sold,
    When the first funding candle query times out,
    Then the sampler tries to price it and still records the supported breach.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    client = KrakenAccount(balances={"ZEUR": "40"}).client(monkeypatch)
    trade = KrakenTradeBalance("40", "0", "0", "0", "0", "0", None)
    monkeypatch.setattr(client, "read_eur_trade_balance", AsyncMock(return_value=trade))
    page = KrakenLedgerCursorPage((_entry("credit", amount="1", asset="NEW"),), None)
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", AsyncMock(return_value=page))
    prices = AsyncMock(side_effect=[{}, TimeoutError])
    monkeypatch.setattr(sampler, "read_marks", prices)
    worker = LiveLossSampler(halt_repo, client, _REVISION, lambda: False)
    assert await worker.sample() == "breach"
    prices.assert_awaited_with(halt_repo, HALT_WALLET, {"NEW"})
    row = await _last(halt_repo)
    assert row.invalid_reason == "funding_unvalued" and row.loss_eur == "60"


@pytest.mark.parametrize("gap", [1, 1900])
async def test_split_earn_credit_is_reviewable(halt_repo: SQLAlchemyRepository, gap: int) -> None:
    """Keep the incoming leg reviewable across the sample and overlap boundaries.

    Given a valid sample after a debit and before its credit,
    When the ledger still contains the debit or has aged it out,
    Then the next sample counts the credit once as pending funding.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=gap + 90)
    at = datetime.now(UTC) - timedelta(seconds=gap)
    debit = replace(
        _entry("out", "earn", "-20", "80"),
        subtype="allocation",
        ledger_time=str(at.timestamp()),
        ledger_second=int(at.timestamp()),
    )
    credit = replace(_entry("in", "earn", "20", "20", "EUR.F"), subtype="allocation")
    assert await _record(halt_repo, _seen("80", debit, age=gap)) == "valid"
    entries = (debit, credit)
    if timedelta(seconds=gap) > LEDGER_OVERLAP:
        assert await _record(halt_repo, _seen("80", debit, age=20)) == "valid"
        entries = (credit,)
    seen = replace(
        _seen("80", *entries),
        reading=AccountReading({"EUR": D(80), "EUR.F": D(20)}, D(100), D(0), False),
        marks={"EUR.F": AssetMark(D(1))},
    )
    for _ in range(2):
        assert await _record(halt_repo, seen) == "valid"
        assert (await _last(halt_repo)).loss_eur == "20"
    async with halt_repo.session() as session:
        store = LiveLossStore(session, HALT_WALLET)
        assert [row.ledger_id for row in await store.pending(ACCOUNT_A)] == ["in"]


@pytest.mark.parametrize("refid,amount", [("", "80"), ("move", "20")])
async def test_unmatched_staking_cannot_cover_loss(
    halt_repo: SQLAlchemyRepository, refid: str, amount: str
) -> None:
    """Require a real reference and matching quantities to discharge a credit.

    Given a 50 EUR loss even if the credit is treated as internal,
    When a staking credit lacks a reference or exceeds its debit,
    Then the credit stays pending and the second breach latches the halt.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, "150", age=90)
    cost = _entry("cost", "fee", str(D(amount) - 130), str(20 + D(amount)))
    debit = replace(
        _entry("out", "transfer", f"-{amount}", "20"), subtype="spottostaking", refid=refid
    )
    credit = replace(
        _entry("in", "transfer", "80", "80", "EUR.S"), subtype="stakingfromspot", refid=refid
    )
    seen = replace(
        _seen("20", cost, debit, credit),
        reading=AccountReading({"EUR": D(20), "EUR.S": D(80)}, D(100), D(0), False),
        marks={"EUR.S": AssetMark(D(1))},
    )
    assert await _record(halt_repo, seen) == "breach"
    assert await _record(halt_repo, seen) == "latched"
    assert (await _state(halt_repo)).latched
    assert (await _last(halt_repo)).loss_eur == "130"


def test_empty_trade_reference_is_absent() -> None:
    """Do not link unrelated postings through the empty string.

    Given a trade with no reference,
    When projected into ledger balances,
    Then it has no trade identifier.
    """
    entry = replace(_entry("trade", "trade"), refid="")
    assert LedgerPass(datetime.now(UTC), (entry,), True).balances()[0].trade_id is None


async def test_stale_inflow_forces_ledger(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Start the unpriced deadline without waiting for the periodic ledger read.

    Given a new holding with a low stale price and a recent ledger walk,
    When the worker sees the increase,
    Then it immediately obtains the credit and marks the funding unvalued.
    """
    case = wallet_case
    case.venue.balances = {"ZEUR": "100", "XXBT": "1"}
    trade = KrakenTradeBalance("160", "0", "0", "0", "0", "0", None)
    monkeypatch.setattr(case.client, "read_eur_trade_balance", AsyncMock(return_value=trade))
    page = KrakenLedgerCursorPage((_entry("credit", "deposit", "1", "1", "XXBT"),), None)
    ledger = AsyncMock(return_value=page)
    monkeypatch.setattr(case.client, "read_venue_ledger_cursor_page", ledger)
    prices = AsyncMock(return_value={"BTC": AssetMark(D(1), stale=True)})
    monkeypatch.setattr(sampler, "read_marks", prices)
    worker = LiveLossSampler(case.primary, case.client, case.credential, lambda: False)
    assert await worker.sample() == "uncertain"
    ledger.assert_awaited_once()
    assert (await _last(case.primary)).invalid_reason == "funding_unvalued"


async def test_late_price_peak_survives_retake(halt_repo: SQLAlchemyRepository) -> None:
    """Remember the highest fresh price even after an unpriced discovery.

    Given a sold credit initially missing a mark and a 55 EUR loss,
    When its price recovers, rises and falls before the retake without another walk,
    Then both high readings prove the loss and the pending row retains the peak.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    seen = _seen("105", _entry("coin", amount="1", asset="NEW"))
    assert await _record(halt_repo, seen) == "uncertain"
    for price, expected in ((10, "valid"), (60, "breach"), (1, "latched")):
        retake = replace(_seen("105"), ledger=None, marks={"NEW": AssetMark(D(price))})
        assert await _record(halt_repo, retake) == expected
    async with halt_repo.session() as session:
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
        assert position.loss == 55
        assert position.pending[0].detected_eur == "60"
        history = (
            await session.scalars(
                select(LiveLossFunding)
                .where(LiveLossFunding.ledger_id == "coin")
                .order_by(LiveLossFunding.id)
            )
        ).all()
        assert [row.detected_eur for row in history] == [None, "10", "60"]
        assert len({row.detected_at for row in history}) == 1
        assert history[0].known_to == history[1].timestamp
        assert history[1].known_to == history[2].timestamp


@pytest.mark.parametrize("kind", ["trade", "collateralconversion"])
async def test_unlinked_credit_cannot_mask_loss(halt_repo: SQLAlchemyRepository, kind: str) -> None:
    """Keep a credit without a payment reference under review.

    Given a loss and an equal cash credit with no identifiable payment,
    When the ledger reports both postings,
    Then the unexplained payment cannot clear the loss.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    cost = _entry("loss", "margin", "-55", "45")
    credit = replace(_entry("credit", kind, "55", "100"), refid="")
    seen = _seen("100", cost, credit)
    assert await _record(halt_repo, seen) == "breach"
    assert await _record(halt_repo, seen) == "latched"
    async with halt_repo.session() as session:
        pending = await LiveLossStore(session, HALT_WALLET).pending(ACCOUNT_A)
        assert [row.ledger_id for row in pending] == ["credit"]


def _earn(
    ledger_id: str, leg: tuple[str, str, str], move: tuple[str, str], at: datetime
) -> KrakenLedgerEntry:
    """One Earn posting: asset, amount and balance, then reference and subtype, at a time."""
    asset, amount, balance = leg
    refid, subtype = move
    return replace(
        _entry(ledger_id, "earn", amount, balance, asset),
        refid=refid,
        subtype=subtype,
        ledger_time=str(at.timestamp()),
        ledger_second=int(at.timestamp()),
    )


async def _seal_at(repo: SQLAlchemyRepository, equity: str, committed: float) -> LiveLossSample:
    """Seal a sample of 30 seconds ago that committed some seconds after it began."""
    sample = loss_sample(HALT_WALLET, equity, age=30)
    sample.timestamp = sample.requested_at + timedelta(seconds=committed)
    async with repo.session() as session:
        session.add_all((sample, loss_anchor(sample)))
        await session.commit()
    return sample


async def _pending_ids(repo: SQLAlchemyRepository) -> list[str]:
    """List the pending ledger IDs."""
    async with repo.session() as session:
        return [
            row.ledger_id for row in await LiveLossStore(session, HALT_WALLET).pending(ACCOUNT_A)
        ]


_EUR_F = {"EUR.F": AssetMark(D(1))}


@pytest.mark.parametrize("kind", ["derivativesfuturestrade", "derivativesfundingratechange"])
def test_derivatives_balance_cannot_obscure_a_spot_earn_pair(kind: str) -> None:
    """Use Spot ledger balances to reconcile an Earn deallocation.

    Given: A matching Earn debit and credit and a derivatives posting tied with the debit,
    When: The account's Spot balance matches the two Earn legs,
    Then: The unrelated derivatives balance cannot invalidate the proven Earn pair.
    """
    start = datetime.now(UTC)
    debit = _earn(
        "back", ("EUR.F", "-60", "0"), ("B", "deallocation"), start + timedelta(seconds=0.5)
    )
    credit = _earn(
        "home", ("EUR", "60", "100"), ("B", "deallocation"), start + timedelta(seconds=2)
    )
    derivatives = replace(
        _entry("derivatives", kind, "0", "25", "USD"),
        ledger_time=debit.ledger_time,
        ledger_second=debit.ledger_second,
    )
    ledger = LedgerPass(start + timedelta(seconds=3), (debit, credit, derivatives), True)
    reference = LedgerReference(
        (start, start + timedelta(seconds=1)), {"EUR": D(40), "EUR.F": D(60)}
    )
    assert ledger.internal_credits(reference, {"EUR": D(100)}, _EUR_F) == {"home"}


@pytest.mark.parametrize(
    "kind,review", [("derivativesflexconversion", False), ("derivativesnew", True)]
)
def test_derivatives_balance_cannot_obscure_a_spot_sale(kind: str, review: bool) -> None:
    """Use the cash leg of a Spot sale to corroborate a Spot inflow.

    Given: A paired Spot trade and a later posting with a different derivatives EUR balance,
    When: The ledger is used to prove the Spot cash inflow from the sale,
    Then: The two Spot legs reconcile and an unknown derivatives posting remains under review.
    """
    sold = _entry("sold", "trade", "-1", "0", "BTC")
    cash = _entry("cash", "trade", "100", "110")
    later = datetime.now(UTC) + timedelta(seconds=1)
    derivatives = replace(
        _entry("derivatives", kind, "1", "200"),
        ledger_time=str(later.timestamp()),
        ledger_second=int(later.timestamp()),
    )
    ledger = LedgerPass(later, (sold, cash, derivatives), True)
    assert not has_unexplained_inflow(
        {"BTC": D(1), "EUR": D(10)}, {"EUR": D(110)}, {"BTC": AssetMark(D(100))}, ledger.balances()
    )
    assert ledger.funding() == ({"derivatives": derivatives} if review else {})


@pytest.mark.parametrize("reconciled", [True, False])
async def test_second_wallet_cannot_hide_a_deposit(
    wallet_case: WalletCase, reconciled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the anchored wallet's loss visible when a duplicate wallet reads funding first.

    Given two live credentials for one account with a budget of 100 EUR,
    When the second wallet sees a deposit of 200 EUR before the first sees equity of 250 EUR,
    Then the second writes neither sample nor funding and the first latches at a 50 EUR loss.
    """
    case = wallet_case
    error = MagicMock()
    monkeypatch.setattr(sampler.logger, "error", error)
    if reconciled:
        await case.observation("0")
    duplicate = await _add_wallet(case.primary, "duplicate account")
    deposit = _entry("shared-deposit", amount="200", balance="300")
    fee = _entry("trading-cost", "fee", "-50", "250")
    discarded = await _record(case.primary, _seen("300", deposit), duplicate)
    outcomes = [
        await _record(case.primary, _seen("250", deposit, fee, age=age), case.credential)
        for age in (4, 0)
    ]
    assert outcomes == ["breach", "latched"] and (await _state(case.primary)).latched
    assert discarded == "invalid"
    error.assert_called_once()
    async with case.primary.session() as session:
        assert await LiveLossStore(session, duplicate.wallet_public_id).newest_sample() is None
        pending = await LiveLossStore(session, case.credential.wallet_public_id).pending(ACCOUNT_A)
        assert [(row.ledger_id, row.wallet_id) for row in pending] == [
            ("shared-deposit", case.credential.wallet_public_id)
        ]


async def test_loss_sampler_takes_pg_account_fence_before_halt_writer() -> None:
    """Use the reconciliation lock order without opening a PostgreSQL connection.

    Given a PostgreSQL session entering the sampler's credential check,
    When the sampler rejects the missing credential under the halt writer lock,
    Then read committed and the account fence were taken first.
    """
    session = MagicMock(spec=AsyncSession, info={})
    session.get_bind.return_value.dialect.name = "postgresql"
    session.scalar.return_value = None
    outcome = await store_observation(
        LiveLossStore(session, HALT_WALLET), _seen("100"), SequenceTracker(), credential=_REVISION
    )
    assert outcome == "invalid"
    statements = [str(call.args[0]) for call in session.execute.await_args_list]
    assert statements[:3] == [
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "SELECT pg_advisory_xact_lock(hashtext('execution_fence'), hashtext(:wid))",
        "SELECT pg_advisory_xact_lock(hashtext('snapper.live_halt'))",
    ]
    assert session.execute.await_args_list[1].args[1] == {"wid": ACCOUNT_A}


async def test_earn_walk_cannot_confirm_a_breach(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep an unproven Earn credit from voting for an immediate stop.

    Given a large pending Earn credit and two incomplete ledger passes,
    When the apparent loss reaches the limit twice and a complete pass cannot prove the pair,
    Then every pass stays uncertain and the first possible breach starts the watch deadline.
    """
    sealed = await _seal_at(halt_repo, "100", committed=0)
    credit = _earn(
        "pending-earn",
        ("EUR", "60", "100"),
        ("A", "deallocation"),
        sealed.timestamp + timedelta(seconds=10),
    )
    first = _seen("100", credit, age=10)
    assert first.ledger
    partial = replace(first, ledger=replace(first.ledger, complete=False))
    outcomes = [await _record(halt_repo, item) for item in (partial, partial, first)]
    assert outcomes == ["uncertain", "uncertain", "uncertain"]
    async with halt_repo.session() as session:
        store = LiveLossStore(session, HALT_WALLET)
        anchor = await store.anchor(ACCOUNT_A)
        assert anchor
        position = await store.position(anchor)
        assert position.unresolved_since == first.requested_at
        assert position.last_breach is None and exposure_block(position, first.requested_at)
    clock = MagicMock()
    clock.now.return_value = first.requested_at + timedelta(seconds=120)
    monkeypatch.setattr(watch, "datetime", clock)
    await watch.watch_live_loss(halt_repo)
    assert (await _state(halt_repo)).latched


@pytest.mark.parametrize("pending", [False, True])
async def test_earn_walk_continues_when_balances_are_flat(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, pending: bool
) -> None:
    """Advance an active walk or retry pending Earn evidence without an inflow.

    Given flat balances, a recent cursor and either an in-memory walk or a pending Earn credit,
    When the sampler reads the account,
    Then it makes the next ledger request even though the usual interval has not elapsed.
    """
    await _seal_at(halt_repo, "100", committed=0)
    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    pages = AsyncMock(return_value=KrakenLedgerCursorPage((), None))
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", pages)
    worker = LiveLossSampler(halt_repo, client, _REVISION, lambda: False)
    if pending:
        credit = loss_funding(HALT_WALLET, "60")
        credit.entry_type, credit.subtype = "earn", "deallocation"
        async with halt_repo.session() as session:
            session.add(credit)
            await session.commit()
    else:
        pages.side_effect = [
            KrakenLedgerCursorPage((_entry(str(index), "trade"),), f"page-{index}")
            for index in range(3)
        ]
        walker = LedgerWalker(client)
        reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 10)
        assert not (await walker.advance(reader, datetime.now(UTC))).complete
        worker._walker, worker._ledger_account = walker, ACCOUNT_A
        pages.reset_mock(side_effect=True)
    await worker.sample()
    pages.assert_awaited_once()
    assert pages.await_args_list[0].args[2] == (None if pending else "page-2")


async def test_reference_read_window_survives_clock_rollback(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Bracket both endpoints even when the clock steps back during a read.

    Given a sample committed 20 clock seconds before its request time,
    When an Earn proof builds the sample's read window,
    Then both endpoints remain inside the window with the usual skew allowance.
    """
    sample = loss_sample(HALT_WALLET)
    sample.timestamp = sample.requested_at - timedelta(seconds=20)
    async with halt_repo.session() as session:
        session.add(sample)
        await session.flush()
        reference = await sampler._reference(LiveLossStore(session, HALT_WALLET), sample)
    assert reference.read_between == (
        sample.timestamp - timedelta(seconds=5),
        sample.requested_at + timedelta(seconds=5),
    )


async def test_debit_inside_the_sealed_sample_cannot_pair(halt_repo: SQLAlchemyRepository) -> None:
    """Locate the sealed balances in the ledger instead of trusting the sample's start.

    Given an allocation and a deallocation debit posted after the sample began
    but before its balance read, so the anchor lacks the 60 EUR in flight,
    When the deallocation credit settles,
    Then it stays pending and cannot widen the budget by 60 EUR.
    """
    sealed = await _seal_at(halt_repo, "40", committed=1)
    start = sealed.requested_at
    allocate = ("A", "allocation")
    release = ("B", "deallocation")
    entries = (
        _earn("out", ("EUR", "-60", "40"), allocate, start + timedelta(seconds=0.3)),
        _earn("in", ("EUR.F", "60", "60"), allocate, start + timedelta(seconds=0.3)),
        _earn("back", ("EUR.F", "-60", "0"), release, start + timedelta(seconds=0.6)),
        _earn("home", ("EUR", "60", "100"), release, start + timedelta(seconds=20)),
    )
    async with halt_repo.session() as session:
        seen_by_seal = loss_funding(HALT_WALLET, "60", asset="EUR.F", age=30)
        seen_by_seal.ledger_id, seen_by_seal.state = "in", "baseline"
        session.add(seen_by_seal)
        await session.commit()
    assert await _record(halt_repo, replace(_seen("100", *entries), marks=_EUR_F)) == "valid"
    assert await _pending_ids(halt_repo) == ["home"]
    assert (await _last(halt_repo)).loss_eur == "0"


async def test_lagging_ledger_clock_still_pairs(halt_repo: SQLAlchemyRepository) -> None:
    """Pair a move after the sample even when Kraken's clock is behind.

    Given an allocation after the last valid sample that Kraken stamps two seconds before it,
    When the next sample reads the moved balances,
    Then the allocation is internal and shows no loss.

    The legs carry distinct times. Tied legs inside the read bounds stay pending.
    """
    sealed = await _seal_at(halt_repo, "100", committed=1)
    early = sealed.requested_at - timedelta(seconds=2)
    entries = (
        _earn("out", ("EUR", "-60", "40"), ("A", "allocation"), early),
        _earn("in", ("EUR.F", "60", "60"), ("A", "allocation"), early + timedelta(seconds=0.1)),
    )
    seen = replace(
        _seen("100", *entries),
        reading=AccountReading({"EUR": D(40), "EUR.F": D(60)}, D(100), D(0), False),
        marks=_EUR_F,
    )
    assert await _record(halt_repo, seen) == "valid"
    assert await _pending_ids(halt_repo) == []
    assert (await _last(halt_repo)).loss_eur == "0"


@pytest.mark.parametrize("reference", [True, False])
async def test_complete_walk_pairs_credits_left_by_an_incomplete_one(
    halt_repo: SQLAlchemyRepository, reference: bool
) -> None:
    """Review pending Earn credits from the valid sample before their detection.

    Given an Earn round trip that an incomplete walk stored as two pending credits,
    When a later complete walk reads both pairs,
    Then both credits become baseline and the phantom loss disappears, unless no
    valid sample precedes their detection.
    """
    sealed = await _seal_at(halt_repo, "100", committed=0)
    now = datetime.now(UTC)
    allocate, release = ("A", "allocation"), ("B", "deallocation")
    entries = (
        _earn("out", ("EUR", "-60", "40"), allocate, now - timedelta(seconds=10)),
        _earn("in", ("EUR.F", "60", "60"), allocate, now - timedelta(seconds=10)),
        _earn("back", ("EUR.F", "-60", "0"), release, now - timedelta(seconds=5)),
        _earn("home", ("EUR", "60", "100"), release, now - timedelta(seconds=5)),
    )
    seen = replace(_seen("100", *entries, age=4), marks=_EUR_F)
    assert seen.ledger
    partial_walk = replace(seen, ledger=replace(seen.ledger, complete=False))
    assert await _record(halt_repo, partial_walk) == "uncertain"
    assert await _record(halt_repo, partial_walk) == "uncertain"
    assert await _pending_ids(halt_repo) == ["home", "in"]
    assert not (await _state(halt_repo)).latched
    if not reference:
        async with halt_repo.session() as session:
            await session.execute(
                update(LiveLossSample)
                .where(LiveLossSample.public_id == sealed.public_id)
                .values(valid=False)
            )
            await session.commit()
    complete = replace(_seen("100", *entries), marks=_EUR_F)
    assert await _record(halt_repo, complete) == ("valid" if reference else "uncertain")
    assert await _pending_ids(halt_repo) == ([] if reference else ["home", "in"])
    assert (await _last(halt_repo)).loss_eur == ("0" if reference else "120")


async def test_unpriced_earn_credit_cannot_defer_breach(halt_repo: SQLAlchemyRepository) -> None:
    """Prove a loss independently of unpriced Earn funding.

    Given a pending Earn credit that has no EUR mark,
    When the observed loss reaches the limit twice without deducting that credit,
    Then the second breach latches and the credit remains pending.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    credit = _earn("unpriced", ("BTC", "1", "1"), ("A", "deallocation"), datetime.now(UTC))
    for age, expected in ((4, "breach"), (0, "latched")):
        assert await _record(halt_repo, _seen("50", credit, age=age)) == expected
    assert await _pending_ids(halt_repo) == ["unpriced"]
    row = await _last(halt_repo)
    assert row.invalid_reason == "funding_unvalued" and row.loss_eur == "50"


async def test_null_earn_reference_skips_budget_lookup(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep legacy funding pending without passing a missing ID to SQL.

    Given an Earn credit with no reference sample,
    When the sampler completes a walk that sees the credit,
    Then it stores the sample and leaves the credit pending without querying for a reference.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    credit = _earn("legacy", ("EUR", "20", "100"), ("A", "deallocation"), datetime.now(UTC))
    pending = loss_funding(HALT_WALLET)
    pending.ledger_id, pending.entry_type, pending.subtype = "legacy", "earn", "deallocation"
    async with halt_repo.session() as session:
        session.add(pending)
        await session.commit()
    lookup = AsyncMock(return_value=None)
    monkeypatch.setattr(LiveLossStore, "budget_reference", lookup)
    assert await _record(halt_repo, _seen("100", credit)) == "valid"
    lookup.assert_not_awaited()
    assert await _pending_ids(halt_repo) == ["legacy"]


@pytest.mark.parametrize("sample_id", ["", "invalid"])
async def test_budget_reference_rejects_invalid_id(sample_id: str) -> None:
    """Validate persisted IDs before a native UUID column can see them.

    Given a malformed reference,
    When the funding store resolves it,
    Then it returns no sample without querying.
    """
    sample = loss_sample(HALT_WALLET)
    session = MagicMock(spec=AsyncSession)
    assert (
        await LiveLossStore(session, HALT_WALLET).budget_reference(loss_anchor(sample), sample_id)
        is None
    )
    session.scalar.assert_not_awaited()


async def test_seen_debits_cover_the_ledger_overlap(halt_repo: SQLAlchemyRepository) -> None:
    """Keep debit evidence throughout the overlap even at the fast retake cadence.

    Given more than 200 samples within the ledger overlap,
    When a reference loads debit IDs a prior walk had seen,
    Then it retains evidence inside the overlap and drops older evidence.
    """
    reference = loss_sample(HALT_WALLET, age=60)
    samples = [loss_sample(HALT_WALLET) for _ in range(451)]
    for index, sample in enumerate(samples):
        sample.timestamp = sample.requested_at = reference.requested_at - timedelta(
            seconds=4 * (451 - index)
        )
    samples[0].timestamp -= timedelta(seconds=10)
    samples[0].requested_at = samples[0].timestamp
    samples[0].evidence = {"earn_debits": ["too-old"]}
    samples[1].evidence = {"earn_debits": ["overlap-edge"]}
    async with halt_repo.session() as session:
        session.add_all([*samples, reference])
        await session.flush()
        assert await LiveLossStore(session, HALT_WALLET).seen_earn_debits(reference) == {
            "overlap-edge"
        }


async def test_skewed_funding_version_keeps_the_sample(halt_repo: SQLAlchemyRepository) -> None:
    """Keep a breaching sample when the stored credit version is ahead of this host.

    Given a pending coin credit whose last version another host stamped in the future,
    When a fresh price raises its value and the account shows a loss,
    Then the sample is stored as a breach and the credit keeps its higher value.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    credit = loss_funding(HALT_WALLET, "1", asset="BTC", age=30)
    credit.detected_eur = "10"
    credit.timestamp = datetime.now(UTC) + timedelta(seconds=3)
    async with halt_repo.session() as session:
        session.add(credit)
        await session.commit()
    seen = replace(_seen("40"), marks={"BTC": AssetMark(D(70))})
    assert await _record(halt_repo, seen) == "breach"
    async with halt_repo.session() as session:
        pending = await LiveLossStore(session, HALT_WALLET).pending(ACCOUNT_A)
        assert [row.detected_eur for row in pending] == ["70"]
        assert pending[0].timestamp >= credit.timestamp


async def test_pre_budget_reference_cannot_release_a_credit(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Bind recovery to the recorded reference and refuse one older than the budget.

    Given 60 EUR in flight at the seal and a credit detected after a clock step back,
    When its recorded reference is the sample before the seal,
    Then a complete walk that would pair it there leaves it pending.
    """
    before = loss_sample(HALT_WALLET, "160", age=60)
    before.evidence = holdings_document(EUR="100", **{"EUR.F": "60"})
    async with halt_repo.session() as session:
        session.add(before)
        await session.commit()
    sealed = await _seal_at(halt_repo, "100", committed=0)
    debit = _earn("back", ("EUR.F", "-60", "0"), ("B", "deallocation"), before.requested_at)
    debit = replace(debit, ledger_time=str(before.requested_at.timestamp() + 10))
    credit = _earn("home", ("EUR", "60", "160"), ("B", "deallocation"), datetime.now(UTC))
    row = loss_funding(HALT_WALLET, "60")
    row.ledger_id, row.entry_type, row.subtype = "home", "earn", "deallocation"
    row.detected_at = sealed.timestamp - timedelta(seconds=20)
    row.reference_sample_id = before.public_id
    async with halt_repo.session() as session:
        session.add(row)
        await session.commit()
    assert await _record(halt_repo, replace(_seen("160", debit, credit), marks=_EUR_F)) == "valid"
    assert await _pending_ids(halt_repo) == ["home"]
    assert (await _last(halt_repo)).loss_eur == "0"


async def test_tied_boundary_debit_cannot_pair(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse a pair whose legs share a posting time inside the read bounds.

    Given a debit at the seal whose delayed credit carries the same time,
    When balances also match the seal before an earlier deposit,
    Then the credit stays pending instead of widening the budget.
    """
    sealed = await _seal_at(halt_repo, "40", committed=1)
    start = sealed.requested_at
    deposit = replace(
        _entry("dep", "deposit", "60", "60", "EUR.F"),
        ledger_time=str((start + timedelta(seconds=0.2)).timestamp()),
    )
    moment = start + timedelta(seconds=0.5)
    debit = _earn("back", ("EUR.F", "-60", "0"), ("B", "deallocation"), moment)
    credit = _earn("home", ("EUR", "60", "100"), ("B", "deallocation"), moment)
    known = loss_funding(HALT_WALLET, "60", asset="EUR.F", age=30)
    known.ledger_id, known.state = "dep", "baseline"
    async with halt_repo.session() as session:
        session.add(known)
        await session.commit()
    seen = replace(_seen("100", deposit, debit, credit), marks=_EUR_F)
    assert await _record(halt_repo, seen) == "valid"
    assert await _pending_ids(halt_repo) == ["home"]
    stored = await _last(halt_repo)
    assert stored.loss_eur == "0" and stored.evidence and stored.evidence["earn_debits"] == ["back"]


async def test_debit_read_by_the_reference_cannot_pair(halt_repo: SQLAlchemyRepository) -> None:
    """Never pair a debit that a walk had read by the reference sample's commit.

    Given a debit inside the read bounds that the reference sample's own walk listed,
    When its credit settles later and the balances still match before the debit,
    Then the credit stays pending, because the debit may precede the balance read.
    """
    sealed = loss_sample(HALT_WALLET, "120", age=30)
    sealed.timestamp = sealed.requested_at + timedelta(seconds=1)
    sealed.evidence = {
        **holdings_document(EUR="100", **{"EUR.F": "20"}),
        "earn_debits": ["back"],
    }
    async with halt_repo.session() as session:
        session.add_all((sealed, loss_anchor(sealed)))
        await session.commit()
    debit = _earn(
        "back",
        ("EUR.F", "-20", "0"),
        ("B", "deallocation"),
        sealed.requested_at + timedelta(seconds=3),
    )
    credit = _earn("home", ("EUR", "20", "120"), ("B", "deallocation"), datetime.now(UTC))
    assert await _record(halt_repo, replace(_seen("120", debit, credit), marks=_EUR_F)) == "valid"
    assert await _pending_ids(halt_repo) == ["home"]
    assert (await _last(halt_repo)).loss_eur == "20"


async def test_clock_lag_beyond_skew_stores_nothing(halt_repo: SQLAlchemyRepository) -> None:
    """Fail closed when this host lags a stored funding version by more than the skew.

    Given a pending coin credit stamped ten seconds ahead of this host,
    When a fresh price would raise its value,
    Then the transaction fails and no sample is stored.
    """
    await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    credit = loss_funding(HALT_WALLET, "1", asset="BTC", age=30)
    credit.detected_eur = "10"
    credit.timestamp = datetime.now(UTC) + timedelta(seconds=10)
    async with halt_repo.session() as session:
        session.add(credit)
        await session.commit()
    before = (await _last(halt_repo)).public_id
    with pytest.raises(LiveLossClockError):
        await _record(halt_repo, replace(_seen("40"), marks={"BTC": AssetMark(D(70))}))
    assert (await _last(halt_repo)).public_id == before


async def test_funding_value_keeps_fifty_digits(halt_repo: SQLAlchemyRepository) -> None:
    """Value pending units at a repeating mark without rounding the loss below the limit.

    Given 11 unconfirmed coins at one third of a euro and an exact 50 EUR loss,
    When the position is measured,
    Then it reaches the limit.
    """
    third = "0.3333333333333333333333333333"
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, "146.3333333333333333333333333337")
    sample = loss_sample(HALT_WALLET, "100")
    sample.evidence = {**(sample.evidence or {}), "other_prices_eur": {"BTC": third}}
    sample.anchor_id = anchor.anchor_id
    coins = loss_funding(HALT_WALLET, "11", asset="BTC", age=30)
    async with halt_repo.session() as session:
        session.add_all((sample, coins))
        await session.commit()
        position = await LiveLossStore(session, HALT_WALLET).position(anchor)
    assert position.loss == 50


async def test_ledger_walk_receives_fresh_budget_after_slow_equity_read(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give LedgerWalker.advance its own budget so slow equity reads cannot starve it.

    Given: Default deadlines (30 s equity, 20 s ledger, 55 s outer < BLOCK_AFTER)
        narrowed for test speed, where ``read_account`` consumes most of
        ``READ_DEADLINE`` and a 3-page ledger walk consumes most of
        ``LEDGER_READ_DEADLINE`` (total > ``READ_DEADLINE``).
    When: ``LiveLossSampler.sample()`` runs one observation pass.
    Then: Both the equity reading and the 3-page ledger walk complete without
        ``account_unreadable`` or a ``TimeoutError`` in ``advance()``.
    """
    assert READ_DEADLINE.total_seconds() == 30.0
    assert LEDGER_READ_DEADLINE.total_seconds() == 20.0
    assert READ_DEADLINE + LEDGER_READ_DEADLINE + timedelta(seconds=5) < BLOCK_AFTER
    assert READ_DEADLINE + LEDGER_READ_DEADLINE + timedelta(seconds=5) < LEDGER_MAX_AGE

    await _seal_at(halt_repo, "100", committed=0)
    async with halt_repo.session() as session:
        await session.execute(
            update(LiveLossSample).values(ledger_through=datetime.now(UTC) - timedelta(seconds=60))
        )
        await session.commit()
    monkeypatch.setattr(sampler, "READ_DEADLINE", timedelta(seconds=0.35))
    monkeypatch.setattr(sampler, "LEDGER_READ_DEADLINE", timedelta(seconds=0.35))
    monkeypatch.setattr(live_loss_account, "_PAUSE_SECONDS", 0.02)

    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)

    async def paced_balances() -> dict[str, Decimal]:
        await asyncio.sleep(0.08)
        return {"EUR": Decimal("100")}

    async def paced_trade_balance() -> KrakenTradeBalance:
        await asyncio.sleep(0.08)
        return KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)

    page_calls = 0

    async def paced_ledger_page(start: int, end: int, cursor: str | None) -> KrakenLedgerCursorPage:
        nonlocal page_calls
        del start, end, cursor
        await asyncio.sleep(0.08)
        page_calls += 1
        if page_calls < 3:
            return KrakenLedgerCursorPage((_entry(f"page-{page_calls}", "trade"),), str(page_calls))
        return KrakenLedgerCursorPage((), None)

    monkeypatch.setattr(client, "read_account_balances", paced_balances)
    monkeypatch.setattr(client, "read_eur_trade_balance", paced_trade_balance)
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", paced_ledger_page)

    worker = LiveLossSampler(halt_repo, client, _REVISION, lambda: False)
    seen = await worker._observe()
    assert seen.fault is None
    assert seen.reading is not None
    assert seen.ledger is not None and seen.ledger.complete
    assert page_calls == 3


async def test_split_reading_retake_succeeds_inside_equity_budget_while_yielding_to_busy(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Allow a SplitReadingError retake inside READ_DEADLINE while yielding to busy().

    Given: A client whose first bracket splits (requiring 6 paced calls) and a
        ``busy`` callback that signals contention twice before clearing.
    When: ``LiveLossSampler.sample()`` executes.
    Then: The sampler yields cleanly to ``busy()`` and completes the retake
        inside ``READ_DEADLINE`` as a valid sample.
    """
    await _seal_at(halt_repo, "100", committed=0)
    monkeypatch.setattr(sampler, "READ_DEADLINE", timedelta(seconds=0.6))
    monkeypatch.setattr(sampler, "LEDGER_READ_DEADLINE", timedelta(seconds=0.3))
    monkeypatch.setattr(live_loss_account, "_PAUSE_SECONDS", 0.02)

    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)
    balance_replies = iter(
        [
            {"EUR": Decimal("100")},
            {"EUR": Decimal("99")},
            {"EUR": Decimal("99")},
            {"EUR": Decimal("99")},
        ]
    )

    async def split_then_stable_balances() -> dict[str, Decimal]:
        await asyncio.sleep(0.04)
        return next(balance_replies)

    async def paced_trade_balance() -> KrakenTradeBalance:
        await asyncio.sleep(0.04)
        return KrakenTradeBalance("99", "0", "0", "0", "0", "0", None)

    monkeypatch.setattr(client, "read_account_balances", split_then_stable_balances)
    monkeypatch.setattr(client, "read_eur_trade_balance", paced_trade_balance)
    monkeypatch.setattr(
        client,
        "read_venue_ledger_cursor_page",
        AsyncMock(return_value=KrakenLedgerCursorPage((), None)),
    )

    busy_calls = 0

    def busy() -> bool:
        nonlocal busy_calls
        busy_calls += 1
        return busy_calls <= 2

    worker = LiveLossSampler(halt_repo, client, _REVISION, busy)
    assert await worker.sample() == "valid"
    assert busy_calls >= 3


async def test_permanent_busy_stall_exhausts_equity_and_ledger_budgets_cleanly(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail closed at READ_DEADLINE on permanent equity stall and keep equity on ledger stall.

    Given: Narrowed equity and ledger deadlines with ``busy()`` permanently True
        first during the equity read, and second only after the equity read completes.
    When: ``LiveLossSampler.sample()`` and ``_observe()`` execute.
    Then: An equity stall records ``account_unreadable`` cleanly at ``READ_DEADLINE``;
        a ledger-phase stall stops at ``LEDGER_READ_DEADLINE`` with an incomplete
        ledger while retaining the committed equity reading.
    """
    await _seal_at(halt_repo, "100", committed=0)
    async with halt_repo.session() as session:
        await session.execute(
            update(LiveLossSample).values(ledger_through=datetime.now(UTC) - timedelta(seconds=60))
        )
        await session.commit()
    monkeypatch.setattr(sampler, "READ_DEADLINE", timedelta(seconds=0.12))
    monkeypatch.setattr(sampler, "LEDGER_READ_DEADLINE", timedelta(seconds=0.12))
    monkeypatch.setattr(live_loss_account, "_PAUSE_SECONDS", 0.02)

    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )

    stalled_equity = LiveLossSampler(halt_repo, client, _REVISION, lambda: True)
    assert await stalled_equity.sample() == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "account_unreadable"

    ledger_stalled = False

    async def flip_busy_after_equity(
        start: int, end: int, cursor: str | None
    ) -> KrakenLedgerCursorPage:
        del start, end, cursor
        raise AssertionError("Ledger read must not fire while busy is permanently True")

    orig_balances = client.read_account_balances
    balance_reads = 0

    async def mark_ledger_busy() -> dict[str, Decimal]:
        nonlocal balance_reads, ledger_stalled
        result = await orig_balances()
        balance_reads += 1
        if balance_reads >= 2:
            ledger_stalled = True
        return result

    monkeypatch.setattr(client, "read_account_balances", mark_ledger_busy)
    monkeypatch.setattr(client, "read_venue_ledger_cursor_page", flip_busy_after_equity)
    worker = LiveLossSampler(halt_repo, client, _REVISION, lambda: ledger_stalled)
    seen = await worker._observe()
    assert seen.fault is None
    assert seen.reading is not None
    assert seen.ledger is not None and not seen.ledger.complete


async def test_ledger_exception_preserves_equity_reading(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep an already-completed equity reading when the ledger walk raises.

    Given: A valid equity and mark read followed by a TimeoutError from ``LedgerWalker.advance``,
    When: ``LiveLossSampler._observe()`` runs,
    Then: It returns the observation with ``reading`` intact, ``ledger`` None, and ``fault`` None
        rather than discarding the equity reading as ``account_unreadable``.
    """
    await _seal_at(halt_repo, "100", committed=0)
    async with halt_repo.session() as session:
        await session.execute(
            update(LiveLossSample).values(ledger_through=datetime.now(UTC) - timedelta(seconds=60))
        )
        await session.commit()
    client = KrakenAccount(balances={"ZEUR": "100"}).client(monkeypatch)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    monkeypatch.setattr(
        LedgerWalker, "advance", AsyncMock(side_effect=TimeoutError("ledger timed out"))
    )
    worker = LiveLossSampler(halt_repo, client, _REVISION, lambda: False)
    seen = await worker._observe()
    assert seen.fault is None
    assert seen.reading is not None
    assert seen.ledger is None
