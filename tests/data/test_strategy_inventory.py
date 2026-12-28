"""Tests for the durable proof of what a strategy still holds."""

import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID
from uuid import uuid4
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiReview
from snapper.data.models import Execution
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.strategy_inventory import AssetFill
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity
from snapper.data.strategy_inventory import open_owned_quantity

_AT = datetime(2026, 12, 1, tzinfo=UTC)
_LOT = Decimal("0.0004")


def _btc(side: str, size: str, *, own: bool = False, fee: str = "0") -> AssetFill:
    """Build a fill on a pair with the held asset as its base."""
    return AssetFill(side, Decimal(size), Decimal(18), Decimal(fee), True, own)


def _eth_btc(side: str, btc: str) -> AssetFill:
    """Build a fill on a pair quoted in the held asset."""
    return AssetFill(side, Decimal(1), Decimal(btc), Decimal(0), False, False)


def _receipt_id(milliseconds: int) -> str:
    """Build a UUID7 with the booking time in its millisecond field."""
    return str(UUID(int=(milliseconds << 80) | (7 << 76) | (2 << 62) | 1))


@pytest.mark.parametrize(
    ("fills", "expected"),
    [
        ([], "0"),
        ([_btc("buy", "0.0004", own=True)], "0.0004"),
        ([_btc("buy", "0.0004")], "0"),
        ([_btc("buy", "0.0004", own=True), _btc("sell", "0.0004")], "0"),
        ([_btc("sell", "0.0004"), _btc("buy", "0.0004", own=True)], "0.0004"),
        ([_btc("buy", "0.0004", own=True), _btc("sell", "0.0001"), _btc("buy", "1")], "0.0003"),
        ([_btc("buy", "0.0004", own=True, fee="0.000001")], "0.000399"),
        (
            [_btc("buy", "0.0004", own=True), _btc("sell", "0.0001", fee="0.000001")],
            "0.000299",
        ),
        ([_btc("buy", "0.0004", own=True), _eth_btc("buy", "0.0003")], "0.0001"),
        ([_btc("buy", "0.0004", own=True), _eth_btc("sell", "0.0003")], "0.0004"),
    ],
)
def test_fold_never_exceeds_what_the_strategy_opened(fills: list[AssetFill], expected: str) -> None:
    """Verify the fold over fills in booking order.

    Given: Buys by the strategy or the owner, and outflows by anyone,
    When: The fills are folded,
    Then: Every outflow and fee reduces the strategy's share, only its own
        buys add to it and it never goes below zero.
    """
    assert open_owned_quantity(fills) == Decimal(expected)


class _Ledger:
    """Seed reviewed and manual live fills into a fresh repository."""

    def __init__(self, repo: SQLAlchemyRepository, exchange: str = "kraken") -> None:
        """Bind a repository and fix the identities of the scope under test."""
        self.repo = repo
        self.scope = StrategyInventoryScope(str(uuid7()), str(uuid7()), exchange, "BTC-EUR")
        self.sequence = 0
        self.execution_receipt: tuple[str, datetime] | None = None
        self.corrective_order_id: str | None = None

    def stamp(self) -> dict[str, str | int | datetime]:
        """Return the provenance columns shared by temporal rows."""
        return {"session_id": str(uuid7()), "sequence_id": self.sequence, "timestamp": _AT}

    async def instrument(
        self, native_symbol: str, *, previous_base: str | None = None, retired: bool = False
    ) -> str:
        """Insert a venue pair with optional historical versions and retirement."""
        symbol_id, instrument_id = str(uuid7()), str(uuid7())
        base, quote = native_symbol.split("-")
        version_at = _AT - timedelta(days=1)
        async with self.repo.session() as session:
            if previous_base is not None:
                session.add(
                    Symbol(
                        public_id=symbol_id,
                        native_symbol=native_symbol,
                        base=previous_base,
                        quote=quote,
                        created_at=version_at,
                        known_to=_AT,
                        **(self.stamp() | {"timestamp": version_at}),
                    )
                )
                session.add(
                    Instrument(
                        public_id=instrument_id,
                        symbol_public_id=symbol_id,
                        exchange=self.scope.exchange,
                        known_to=_AT,
                        **(self.stamp() | {"timestamp": version_at}),
                    )
                )
            session.add(
                Symbol(
                    public_id=symbol_id,
                    native_symbol=native_symbol,
                    base=base,
                    quote=quote,
                    created_at=_AT,
                    known_to=_AT + timedelta(days=1) if retired else KNOWN_TO_MAX,
                    **self.stamp(),
                )
            )
            session.add(
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange=self.scope.exchange,
                    **self.stamp(),
                )
            )
            await session.commit()
        return instrument_id

    def review(self, strategy: str, instrument_id: str) -> AiReview:
        """Build an approved review of the given strategy."""
        return AiReview(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=self.sequence,
            user_public_id=str(uuid7()),
            operator_public_id=str(uuid7()),
            wallet_public_id=self.scope.wallet_public_id,
            instrument_public_id=instrument_id,
            strategy_public_id=strategy,
            selected_delegate_public_id=str(uuid7()),
            responding_delegate_public_id=str(uuid7()),
            resolution_mode="pick_one_primary",
            status="resolved_approved",
            signal_envelope={},
            signal_snapshot_hash="a" * 64,
            instrument_metadata={},
            deadline=_AT + timedelta(minutes=2),
            fanout_after=_AT + timedelta(minutes=1),
            decision="approve",
            dispatch_version=1,
            created_at=_AT,
            updated_at=_AT,
            resolved_at=_AT,
        )

    async def fill(
        self,
        instrument_id: str,
        side: str = "buy",
        *,
        strategy: str | None = None,
        size_decimal: str | None = "0.0004",
        fee: tuple[float, str] = (0.0, "EUR"),
    ) -> str:
        """Insert one live fill, reviewed when ``strategy`` is given."""
        self.sequence += 1
        client_order_id = self.corrective_order_id or f"cid-{self.sequence}"
        exec_prefix = "recon" if self.corrective_order_id is not None else "exec"
        wallet = self.scope.wallet_public_id
        order_id = str(uuid7())
        execution_id, reported_at = self.execution_receipt or (str(uuid7()), _AT)
        order_time = min(_AT, reported_at)
        async with self.repo.session() as session:
            if strategy is not None:
                review = self.review(strategy, instrument_id)
                session.add(review)
                session.add(
                    TradeCommand(
                        public_id=str(uuid7()),
                        command_type="create",
                        shard_key=f"{self.scope.exchange}.BTC-EUR.live.{wallet[-12:]}",
                        wallet_public_id=wallet,
                        exchange=self.scope.exchange,
                        instrument="BTC-EUR",
                        mode="live",
                        strategy_id="signal",
                        client_order_id=client_order_id,
                        venue_client_id=client_order_id,
                        side=side,
                        order_type="market",
                        quantity=0.0004,
                        status="filled",
                        created_at=_AT,
                        ai_review_public_id=review.public_id,
                        **self.stamp(),
                    )
                )
            session.add(
                Order(
                    public_id=order_id,
                    instrument_public_id=instrument_id,
                    wallet_public_id=wallet,
                    mode="live",
                    client_order_id=client_order_id,
                    exchange_order_id=f"venue-{client_order_id}",
                    created_at=order_time,
                    side=side,
                    order_type="market",
                    size=0.0004,
                    filled_size=0.0004,
                    status="filled",
                    **(self.stamp() | {"timestamp": order_time}),
                )
            )
            session.add(
                Execution(
                    public_id=execution_id,
                    order_public_id=order_id,
                    wallet_public_id=wallet,
                    exchange=self.scope.exchange,
                    mode="live",
                    scope_sequence=self.sequence,
                    exec_id=f"{exec_prefix}-{self.sequence}",
                    side=side,
                    status="filled",
                    price=45000.0,
                    size=0.0004,
                    fee=fee[0],
                    fee_asset=fee[1],
                    size_decimal=size_decimal,
                    numeric_provenance="venue_raw",
                    **(self.stamp() | {"timestamp": reported_at}),
                )
            )
            await session.commit()
        return execution_id

    async def witness(
        self, execution_id: str, venue_time: datetime, **changes: str | float | datetime | None
    ) -> None:
        """Store a durable observation of an already booked execution."""
        async with self.repo.session() as session:
            execution, order = (
                await session.execute(
                    select(Execution, Order)
                    .join(Order, Order.public_id == Execution.order_public_id)
                    .where(Execution.public_id == execution_id)
                )
            ).one()
            fields = {
                "wallet_public_id": execution.wallet_public_id,
                "exchange": execution.exchange,
                "instrument": "BTC-EUR",
                "mode": execution.mode,
                "exchange_order_id": order.exchange_order_id,
                "client_order_id": order.client_order_id,
                "side": execution.side,
                "fill_size": execution.size,
                "fill_price": execution.price,
                "fee": execution.fee,
                "fee_asset": execution.fee_asset,
                "exec_id": execution.exec_id,
                "trade_id": execution.trade_id,
                "venue_timestamp": venue_time,
                "received_at": _AT + timedelta(minutes=5),
            }
            session.add(
                VenueEvent(
                    public_id=str(uuid7()),
                    event_type="fill_observed",
                    shard_key=f"{execution.exchange}.BTC-EUR.live.{execution.wallet_public_id[-12:]}",
                    **(fields | changes | self.stamp()),
                )
            )
            await session.commit()

    async def annul(self, execution_id: str) -> None:
        """Repudiate one fill."""
        async with self.repo.session() as session:
            session.add(
                ExecutionAnnulment(
                    public_id=str(uuid7()),
                    target_execution_public_id=execution_id,
                    target_execution_digest="b" * 64,
                    wallet_public_id=self.scope.wallet_public_id,
                    exchange=self.scope.exchange,
                    mode="live",
                    scope_sequence=self.sequence,
                    annulled_by_user_public_id=str(uuid7()),
                    correction_time=_AT,
                    reason="unwitnessed_phantom",
                    evidence_json="{}",
                    **self.stamp(),
                )
            )
            await session.commit()

    async def owned(self) -> Decimal:
        """Read the owned quantity through the code under test."""
        async with self.repo.session() as session:
            return await load_open_owned_quantity(session, self.scope, datetime.now(UTC))


@pytest.mark.asyncio
async def test_only_reviewed_unsold_fills_count(tmp_path: Path) -> None:
    """Verify ownership against a real schema.

    Given: Manual, foreign-strategy, other-instrument, annulled and own fills,
    When: The owned quantity is read as each one lands,
    Then: Only the strategy's own buys count, and any later sell reduces them. A
        review without an entry signal doesn't qualify for a capped close.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'owned.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        own = ledger.scope.strategy_public_id
        btc = await ledger.instrument("BTC-EUR")
        eth = await ledger.instrument("ETH-EUR")
        assert await ledger.owned() == 0
        await ledger.fill(btc)
        await ledger.fill(btc, strategy=str(uuid7()))
        await ledger.fill(eth, strategy=own)
        assert await ledger.owned() == 0
        phantom = await ledger.fill(btc, strategy=own)
        assert await ledger.owned() == _LOT
        scope = ledger.scope
        ledger.scope = replace(scope, require_reviewed_entry=True)
        assert await ledger.owned() == 0
        ledger.scope = scope
        await ledger.annul(phantom)
        assert await ledger.owned() == 0
        await ledger.fill(btc, strategy=own, size_decimal=None)
        assert await ledger.owned() == _LOT
        await ledger.fill(btc, "sell")
        assert await ledger.owned() == 0
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("booked_buy_first", "exchange", "expected"),
    [(False, "kraken", Decimal(0)), (True, "kraken", _LOT), (False, "walutomat", _LOT)],
)
async def test_exact_witnesses_reorder_only_kraken_live_inventory(
    tmp_path: Path, booked_buy_first: bool, exchange: str, expected: Decimal
) -> None:
    """Prove that a durable witness can reverse either direction of booking.

    Given: One strategy buy and one manual sell booked in reverse venue order,
    When: Both fills have matching exact venue observations,
    Then: On Kraken the later sale consumes the strategy's buy, while the earlier sale
        doesn't. The other venue's order stays unchanged.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'owned.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo, exchange=exchange)
        btc = await ledger.instrument("BTC-EUR")
        own = ledger.scope.strategy_public_id
        if booked_buy_first:
            buy = await ledger.fill(btc, strategy=own)
            sell = await ledger.fill(btc, "sell")
        else:
            sell = await ledger.fill(btc, "sell")
            buy = await ledger.fill(btc, strategy=own)
        await ledger.fill(btc)
        await ledger.witness(buy, _AT + timedelta(seconds=int(booked_buy_first)))
        await ledger.witness(buy, _AT + timedelta(seconds=int(booked_buy_first)))
        await ledger.witness(sell, _AT + timedelta(seconds=int(not booked_buy_first)))
        assert await ledger.owned() == expected
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "evidence",
    [
        "missing",
        "tied",
        "contradictory",
        "wrong_order",
        "wrong_amount",
        "wrong_wallet",
        "conflicting_alias",
        "ranged",
        "future",
    ],
)
async def test_unproven_kraken_chronology_keeps_booking_order(
    tmp_path: Path, evidence: str
) -> None:
    """Keep the original inventory proof when native ordering isn't established.

    Given: A sale books before a delayed owned buy,
    When: Timing is missing, tied, contradictory, imprecise, or out of scope,
    Then: The buy remains owned in booking order.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'owned.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        btc = await ledger.instrument("BTC-EUR")
        sell = await ledger.fill(btc, "sell")
        buy = await ledger.fill(btc, strategy=ledger.scope.strategy_public_id)
        await ledger.witness(buy, _AT)
        await ledger.witness(buy, _AT)
        next_second = _AT + timedelta(seconds=1)
        if evidence == "tied":
            await ledger.witness(sell, _AT)
        elif evidence == "contradictory":
            await ledger.witness(sell, next_second)
            await ledger.witness(sell, _AT - timedelta(seconds=1))
        elif evidence == "wrong_order":
            await ledger.witness(sell, next_second, exchange_order_id="other-order")
        elif evidence == "wrong_amount":
            await ledger.witness(sell, next_second, fill_size=0.0001)
        elif evidence == "wrong_wallet":
            await ledger.witness(sell, next_second, wallet_public_id=str(uuid7()))
        elif evidence == "conflicting_alias":
            await ledger.witness(sell, next_second, trade_id="different-fill")
        elif evidence == "ranged":
            await ledger.witness(sell, next_second, payload_json='[{"executed_by": null}]')
        elif evidence == "future":
            await ledger.witness(
                sell, next_second, received_at=datetime.now(UTC) + timedelta(days=1)
            )
        assert await ledger.owned() == _LOT
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("evidence", "expected"),
    [
        ("receipt_before", Decimal(0)),
        ("unsupported_id", _LOT),
        ("out_of_range_id", _LOT),
        ("inconsistent_receipt", _LOT),
        ("durable_window", Decimal(0)),
        ("conflicting_witness", _LOT),
        ("corrective_window", Decimal(0)),
        ("conflicting_lower_bound", _LOT),
    ],
)
async def test_historical_sell_only_blocks_reordering_if_it_can_overlap(
    tmp_path: Path, evidence: str, expected: Decimal
) -> None:
    """Use a genuine upper bound to separate a legacy sale from a late buy.

    Given: A historical sale and a second sale booked before the buy it follows,
    When: The historical sale has or lacks a proven disjoint time window,
    Then: The later exact pair can be corrected only with disjoint evidence.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'history.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        btc = await ledger.instrument("BTC-EUR")
        before = _AT - timedelta(minutes=1)
        receipt_id = _receipt_id(int(before.timestamp()) * 1000)
        if evidence in {"unsupported_id", "durable_window"}:
            receipt_id = str(uuid4())
        elif evidence == "out_of_range_id":
            receipt_id = _receipt_id((1 << 48) - 1)
        reported_at = _AT if evidence == "inconsistent_receipt" else before
        ledger.execution_receipt = (receipt_id, reported_at)
        if evidence in {"corrective_window", "conflicting_lower_bound"}:
            created_at = _AT if evidence == "conflicting_lower_bound" else before
            ledger.corrective_order_id = _receipt_id(int(created_at.timestamp()) * 1000)
        historical_sell = await ledger.fill(btc, "sell")
        ledger.execution_receipt = None
        ledger.corrective_order_id = None
        sell = await ledger.fill(btc, "sell")
        buy = await ledger.fill(btc, strategy=ledger.scope.strategy_public_id)
        await ledger.witness(buy, _AT)
        await ledger.witness(sell, _AT + timedelta(seconds=1))
        if evidence == "durable_window":
            await ledger.witness(
                historical_sell, _AT, payload_json=json.dumps([{"executed_by": before.isoformat()}])
            )
        elif evidence == "conflicting_witness":
            await ledger.witness(historical_sell, before, fill_size=0.0001)
        elif evidence in {"corrective_window", "conflicting_lower_bound"}:
            await ledger.witness(historical_sell, before, payload_json="[]")
        assert await ledger.owned() == expected
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_overlap_preserves_booking_order_in_its_own_time_window(tmp_path: Path) -> None:
    """Correct a disjoint later pair while keeping mixed earlier fills in booking order."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'cohorts.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        btc = await ledger.instrument("BTC-EUR")
        own = ledger.scope.strategy_public_id
        early_buy = await ledger.fill(btc, strategy=own)
        receipt_id = _receipt_id(int(_AT.timestamp()) * 1000 - 5001)
        ledger.execution_receipt = (receipt_id, _AT - timedelta(seconds=5))
        await ledger.fill(btc, "sell")
        ledger.execution_receipt = None
        later_sell = await ledger.fill(btc, "sell")
        later_buy = await ledger.fill(btc, strategy=own)
        await ledger.witness(early_buy, _AT)
        await ledger.witness(later_sell, _AT + timedelta(seconds=21))
        await ledger.witness(later_buy, _AT + timedelta(seconds=20))
        assert await ledger.owned() == 0
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(("previous_base", "traded_retired"), [("BTC", False), ("XBT", True)])
async def test_only_latest_pair_versions_count(
    tmp_path: Path, previous_base: str, traded_retired: bool
) -> None:
    """Verify versioned catalog rows cannot distort the open lot.

    Given: Two versions each of the traded symbol and instrument, and a
        retired BTC-USD symbol whose newest version identifies BTC,
    When: An owned buy and then a partial sale on the retired pair are read,
    Then: The buy counts once, even if its own symbol is retired, and the sale reduces it.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'versions.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        btc = await ledger.instrument(
            "BTC-EUR", previous_base=previous_base, retired=traded_retired
        )
        retired = await ledger.instrument("BTC-USD", previous_base="XBT", retired=True)
        await ledger.fill(btc, strategy=ledger.scope.strategy_public_id)
        assert await ledger.owned() == _LOT
        await ledger.fill(retired, "sell", size_decimal="0.0001")
        assert await ledger.owned() == Decimal("0.0003")
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_other_pairs_and_fees_of_the_same_asset_count(tmp_path: Path) -> None:
    """Verify outflows the traded instrument alone would not show.

    Given: An own BTC-EUR lot, and BTC leaving through BTC-USD and ETH-BTC,
    When: The owner buys the same amount back each time,
    Then: The bought-back coins are never attributed to the strategy, and a
        fee charged in BTC shrinks the lot.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'asset.db'}")
    await repo.create_all()
    try:
        ledger = _Ledger(repo)
        own = ledger.scope.strategy_public_id
        eur = await ledger.instrument("BTC-EUR")
        usd = await ledger.instrument("BTC-USD")
        cross = await ledger.instrument("ETH-BTC")
        await ledger.fill(eur, strategy=own, fee=(0.000001, "BTC"))
        assert await ledger.owned() == Decimal("0.000399")
        await ledger.fill(usd, "sell")
        await ledger.fill(usd)
        assert await ledger.owned() == 0
        await ledger.fill(eur, strategy=own)
        assert await ledger.owned() == _LOT
        await ledger.fill(cross)
        assert await ledger.owned() == 0
    finally:
        await repo.engine.dispose()


class _SignalLedger(_Ledger):
    """Seed live fills whose commands executed stored strategy signals."""

    def __init__(self, repo: SQLAlchemyRepository) -> None:
        """Scope ownership to a strategy name instead of a reviewed strategy."""
        super().__init__(repo)
        self.scope = replace(self.scope, strategy_public_id=None, strategy_name="trend")

    async def signal_fill(
        self,
        instrument_id: str,
        *,
        name: str | None = "trend",
        signal_wallet: str | None = None,
        signal_instrument: str | None = None,
        **command: str,
    ) -> None:
        """Insert one buy whose command names a signal.

        Args:
            instrument_id: Instrument of the fill.
            name: Strategy name on the signal, or None to store no signal.
            signal_wallet: Wallet on the signal, the scope's own by default.
            signal_instrument: Instrument on the signal, that of the fill by default.
            command: Columns of the command that differ from a live BTC-EUR one.
        """
        await self.fill(instrument_id)
        wallet = self.scope.wallet_public_id
        signal_id, client_order_id = str(uuid7()), f"cid-{self.sequence}"
        async with self.repo.session() as session:
            if name is not None:
                session.add(
                    Signal(
                        public_id=signal_id,
                        instrument_public_id=signal_instrument or instrument_id,
                        wallet_public_id=signal_wallet or wallet,
                        fired_at=_AT,
                        side="buy",
                        strength=0.0004,
                        reason="target long",
                        strategy_name=name,
                        **self.stamp(),
                    )
                )
            columns = {
                "exchange": "kraken",
                "instrument": "BTC-EUR",
                "mode": "live",
                "source_surface": "strategy",
            } | command
            session.add(
                TradeCommand(
                    public_id=str(uuid7()),
                    command_type="create",
                    shard_key=f"kraken.BTC-EUR.live.{wallet[-12:]}",
                    wallet_public_id=wallet,
                    strategy_id="signal",
                    client_order_id=client_order_id,
                    venue_client_id=client_order_id,
                    side="buy",
                    order_type="market",
                    quantity=0.0004,
                    status="filled",
                    created_at=_AT,
                    signal_public_id=signal_id,
                    **columns,
                    **self.stamp(),
                )
            )
            await session.commit()


@pytest.mark.asyncio
async def test_fills_of_stored_signals_count_without_a_review(tmp_path: Path) -> None:
    """Verify ownership through signals against a real schema.

    Given: Buys that a person made, that another strategy, wallet, surface or
        mode caused, whose signal or command names another instrument or venue,
        whose signal was never stored or that a review approved,
    When: The strategy's own signal then buys and the owner sells a part,
    Then: Only the strategy's own buy counts and the sale reduces it.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'signals.db'}")
    await repo.create_all()
    try:
        ledger = _SignalLedger(repo)
        btc = await ledger.instrument("BTC-EUR")
        eth = await ledger.instrument("ETH-EUR")
        await ledger.fill(btc)
        await ledger.fill(btc, strategy=str(uuid7()))
        await ledger.signal_fill(btc, name="other")
        await ledger.signal_fill(btc, signal_wallet=str(uuid7()))
        await ledger.signal_fill(btc, signal_instrument=eth)
        await ledger.signal_fill(btc, instrument="ETH-EUR")
        await ledger.signal_fill(btc, exchange="walutomat")
        await ledger.signal_fill(btc, source_surface="rest")
        await ledger.signal_fill(btc, mode="paper")
        await ledger.signal_fill(btc, name=None)
        await ledger.signal_fill(eth)
        assert await ledger.owned() == 0
        await ledger.signal_fill(btc)
        assert await ledger.owned() == _LOT
        await ledger.fill(btc, "sell", size_decimal="0.0001")
        assert await ledger.owned() == Decimal("0.0003")
    finally:
        await repo.engine.dispose()


@pytest.mark.parametrize(
    ("strategy_public_id", "strategy_name"),
    [(None, None), ("", ""), ("reviewed-strategy", "trend")],
)
def test_scope_needs_exactly_one_proof_of_ownership(
    strategy_public_id: str | None, strategy_name: str | None
) -> None:
    """Verify an ambiguous scope is refused.

    Given: Neither a reviewed strategy nor a name, or both of them,
    When: The scope is built,
    Then: It raises instead of choosing a proof.
    """
    with pytest.raises(ValueError, match="either a reviewed strategy ID or a strategy name"):
        StrategyInventoryScope(strategy_public_id, str(uuid7()), "kraken", "BTC-EUR", strategy_name)
