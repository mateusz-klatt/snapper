"""Exercise the executor's private reads and the atomic live loss decision."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_loss_sampler as sampler
from snapper.application.trade.live_loss_account import AccountReading
from snapper.application.trade.live_loss_account import LedgerPass
from snapper.application.trade.live_loss_account import LedgerWalker
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import read_marks
from snapper.application.trade.live_loss_gate import exposure_block
from snapper.application.trade.live_loss_sampler import LiveLossSampler
from snapper.application.trade.live_loss_sampler import Observation
from snapper.application.trade.live_loss_sampler import store_observation
from snapper.application.trade.trade_service import TradeService
from snapper.core.live_loss_risk import LEDGER_OVERLAP
from snapper.core.live_loss_risk import AssetMark
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.models import LiveWalletObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.trade.test_live_halt import _state
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_trade_service import _make_venue_event
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_loss import seed_loss_anchor

D = Decimal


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


async def _record(repo: SQLAlchemyRepository, seen: Observation, wallet: str = HALT_WALLET) -> str:
    """Commit through the same transaction as the executor."""
    async with repo.session() as session:
        outcome = await store_observation(LiveLossStore(session, wallet), seen, SequenceTracker())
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
        service.apply_venue_event(
            _make_venue_event(
                index,
                shard_key=shard,
                instrument="BTC-EUR",
                side=direction,
                fill_size=1,
                fill_price=100 if index == 1 else price,
                fee_asset="EUR",
                fee=0.5,
            )
        )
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
        _seen("49"),
        reading=AccountReading({"BTC": D("0.49")}, D(49), D(0), False),
        marks={"BTC": AssetMark(D(100))},
    )
    async with halt_repo.session() as session:
        assert (
            await store_observation(LiveLossStore(session, HALT_WALLET), seen, SequenceTracker())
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
    assert await _record(halt_repo, _seen("70", _entry("u", asset="UNKNOWN"))) == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "funding_unvalued"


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
    page = AsyncMock(return_value=KrakenLedgerPage((_entry("old", asset="ZEUR"),), 1))
    monkeypatch.setattr(client, "read_account_balances", balances)
    monkeypatch.setattr(client, "read_eur_trade_balance", trade)
    monkeypatch.setattr(client, "read_venue_ledger_page", page)
    worker = LiveLossSampler(halt_repo, client, HALT_WALLET, lambda: False)
    assert await worker.sample() == "valid"
    sample = await _last(halt_repo)
    assert sample.equity_eur == "88" and sample.exposure and trade.await_count == 2
    async with halt_repo.session() as session:
        entry = (await session.scalars(select(LiveLossFunding))).one()
        assert (entry.asset, entry.state) == ("EUR", "baseline")
    balances.side_effect = [{"EUR": D(v)} for v in range(4)]
    assert await worker.sample() == "invalid"
    assert (await _last(halt_repo)).invalid_reason == "account_moved"
    monkeypatch.setattr(client, "read_wallet_account_id", AsyncMock(side_effect=TimeoutError))
    assert await worker.sample() == "invalid"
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
    page = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(case.client, "read_venue_ledger_page", page)
    worker = LiveLossSampler(
        case.primary, case.client, case.credential.wallet_public_id, lambda: False
    )
    assert await worker.sample() == "valid"
    page.assert_not_awaited()
    row = await _last(case.primary)
    assert row.exposure and D(str(row.equity_eur)) == 100
    assert D(str(row.kraken_eur)) == 102
    trade.return_value = replace(trade.return_value, eb="104")
    assert await worker.sample() == "invalid"
    assert (await _last(case.primary)).invalid_reason == "readings_disagree"
    case.venue.balances = {"ZEUR": "130"}
    trade.return_value = replace(trade.return_value, eb="130")
    assert await worker.sample() == "invalid"
    page.assert_awaited_once()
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


async def test_walk_resumes_and_ignores_count(monkeypatch: pytest.MonkeyPatch) -> None:
    """Only a short fourth page completes the window.

    Given three full pages,
    When count lies,
    Then only a short fourth page completes the window.
    """
    client = KrakenAccount().client(monkeypatch)
    full = KrakenLedgerPage(tuple(_entry(str(i), asset="ZEUR") for i in range(50)), 0)
    pages = AsyncMock(side_effect=[full, full, full, KrakenLedgerPage((_entry("last"),), 999)])
    monkeypatch.setattr(client, "read_venue_ledger_page", pages)
    walker = LedgerWalker(client)
    reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 5)
    through = datetime.now(UTC)
    first = await walker.advance(reader, through)
    assert not first.complete and len(first.entries) == 50
    second = await walker.advance(reader, through)
    assert second.complete and len(second.entries) == 51 and second.started_at == first.started_at
    assert [call.args[2] for call in pages.await_args_list] == [0, 50, 100, 150]
    assert pages.await_args_list[-1].args[0] == int((through - LEDGER_OVERLAP).timestamp())


async def test_sampling_schedule(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry a breach in four seconds and keep sampling through a halt.

    Given a failed retake,
    When sampling continues,
    Then a short retry precedes normal cadence.
    """
    worker = LiveLossSampler(
        halt_repo, KrakenAccount().client(monkeypatch), HALT_WALLET, lambda: False
    )
    monkeypatch.setattr(
        worker, "sample", AsyncMock(side_effect=["breach", TimeoutError, "latched", "valid"])
    )
    sleep = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", sleep)
    await worker.run(MagicMock(side_effect=[True] * 4 + [False]))
    assert [round(call.args[0]) for call in sleep.await_args_list] == [4, 4, 20, 20]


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
    assert await _record(halt_repo, replace(_seen("40"), ledger=None)) == "invalid"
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
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=100)
    seen = _seen("50", _entry("coin", amount="1", asset="BTC", balance="1"))
    for price in (10, 30):
        reading = AccountReading({"EUR": D(50), "BTC": D(1)}, D(50 + price), D(0), False)
        await _record(halt_repo, replace(seen, reading=reading, marks={"BTC": AssetMark(D(price))}))
        assert (await _last(halt_repo)).loss_eur == "50"
        async with halt_repo.session() as session:
            assert (await LiveLossStore(session, HALT_WALLET).position(anchor)).loss == 50

    stopped = await _state(halt_repo)
    assert stopped.latched
    client = KrakenAccount(balances={"ZEUR": "80"}).client(monkeypatch)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("80", "0", "0", "0", "0", "0", None)),
    )
    prices = AsyncMock(return_value={"BTC": AssetMark(D(30))})
    monkeypatch.setattr(sampler, "read_marks", prices)
    fence = MagicMock(side_effect=AssertionError("sampler entered wallet fence"))
    monkeypatch.setattr(halt_repo, "live_wallet_writer", fence)
    worker = LiveLossSampler(halt_repo, client, HALT_WALLET, lambda: False)
    for _ in range(2):
        assert await worker.sample() == "latched"
        prices.assert_awaited_with(halt_repo, HALT_WALLET, {"EUR", "BTC"})
        assert (await _last(halt_repo)).loss_eur == "50"
        async with halt_repo.session() as session:
            assert (await LiveLossStore(session, HALT_WALLET).position(anchor)).loss == 50
    assert (await _state(halt_repo)).episode_id == stopped.episode_id
    fence.assert_not_called()


async def test_partial_walk_cannot_cross_accounts(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page zero is read for the replacement account.

    Given a paused walk,
    When the account changes,
    Then page zero is read for the replacement account.
    """
    venue = KrakenAccount(balances={"ZEUR": "100"})
    client = venue.client(monkeypatch)
    full = KrakenLedgerPage(tuple(_entry(str(i), "trade") for i in range(50)), 0)
    pages = AsyncMock(side_effect=[full, full, full, KrakenLedgerPage((), 0)])
    monkeypatch.setattr(client, "read_venue_ledger_page", pages)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    worker = LiveLossSampler(halt_repo, client, HALT_WALLET, lambda: False)
    assert await worker.sample() == "invalid"
    monkeypatch.setattr(client, "read_wallet_account_id", AsyncMock(return_value=ACCOUNT_B))
    assert await worker.sample() == "valid"
    assert [call.args[2] for call in pages.await_args_list] == [0, 50, 100, 0]
    assert (await _last(halt_repo)).account_id == ACCOUNT_B


@pytest.mark.parametrize("kind", ["flat", "margin", "send", "stale", "working"])
async def test_exposure_evidence(wallet_case: WalletCase, kind: str) -> None:
    """The outage watch cannot assume flat.

    Given cash only,
    When wallet evidence shows risk or is stale,
    Then the outage watch cannot assume flat.
    """
    case = wallet_case
    wallet = case.credential.wallet_public_id
    await case.observation("0", long="0.1" if kind == "margin" else "0")
    if kind == "send":
        await case.place(case.request(0.1))
    if kind == "working":
        case.venue.accept(case.request(0.1))
        await case.gate().refresh()
    if kind == "stale":
        async with case.primary.session() as session:
            await session.execute(
                update(LiveWalletObservation).values(
                    observed_at=datetime.now(UTC) - timedelta(seconds=91)
                )
            )
            await session.commit()
    assert await _record(case.primary, _seen("100"), wallet) == "valid"
    assert (await _last(case.primary)).exposure == (kind != "flat")


async def test_failed_page_still_blocks_detected_funding(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Persist funding found before a failed page.

    Given an old ledger position and a deposit in the first full page,
    When the second page fails,
    Then funding immediately blocks admission and the ledger position stays put.
    """
    anchor = await seed_loss_anchor(halt_repo, HALT_WALLET, age=90)
    client = KrakenAccount(balances={"ZEUR": "100"}).client(monkeypatch)
    full = KrakenLedgerPage((_entry("incoming"), *(_entry(str(i), "trade") for i in range(49))), 0)
    pages = AsyncMock(side_effect=[full, TimeoutError, KrakenLedgerPage((), 0)])
    monkeypatch.setattr(client, "read_venue_ledger_page", pages)
    monkeypatch.setattr(
        client,
        "read_eur_trade_balance",
        AsyncMock(return_value=KrakenTradeBalance("100", "0", "0", "0", "0", "0", None)),
    )
    worker = LiveLossSampler(halt_repo, client, HALT_WALLET, lambda: False)
    await worker.sample()
    async with halt_repo.session() as session:
        store = LiveLossStore(session, HALT_WALLET)
        assert [row.ledger_id for row in await store.pending(ACCOUNT_A)] == ["incoming"]
        assert await store.ledger_through(ACCOUNT_A) == anchor.ledger_through
    await worker.sample()
    assert [call.args[2] for call in pages.await_args_list] == [0, 50, 50]


async def test_stalled_ledger_retains_funding_within_read_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stop paging at the private read deadline without losing a deposit.

    Given a full first page and a second one that never returns,
    When the ledger exhausts its budget,
    Then the walk returns incomplete evidence with the observed deposit.
    """
    client = KrakenAccount().client(monkeypatch)
    full = KrakenLedgerPage(tuple(_entry(str(i)) for i in range(50)), 0)

    async def stalled_page(start: int, end: int, offset: int) -> KrakenLedgerPage:
        """Hang after the first page until the caller cancels the private read."""
        if offset:
            await asyncio.Event().wait()
        return full

    monkeypatch.setattr(client, "read_venue_ledger_page", stalled_page)
    reader = PatientReader(lambda: False, asyncio.get_running_loop().time() + 0.1)
    async with asyncio.timeout(2):
        result = await LedgerWalker(client).advance(reader, datetime.now(UTC))
    assert not result.complete and result.entries == full.entries
