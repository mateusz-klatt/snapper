"""Verify two-coordinator signal routing and checkpoint recovery over loopback ZMQ.

The live routing case creates an isolated strategy with a flat target. No
executor or venue connection participates in these partitioning tests.
"""

from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import cast
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import select

from snapper.application.engine.trader import TraderCoordinator
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.process_manager.registry_syncer import ProcessRegistrySyncer
from snapper.config.settings import get_bootstrap_settings
from snapper.config.settings import get_settings
from snapper.core.partitioning import ShardOwnership
from snapper.core.partitioning import compute_shard_key
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.wallet_short import compute_wallet_short
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import Operator
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import Repository
from snapper.messaging.schemas.data import SignalData
from tests.integration.conftest import TwoCoordinatorStack

pytestmark = pytest.mark.integration

_PAPER_WALLET = "019d0000-0000-7000-8000-000000000001"
_LIVE_WALLET = "019d0000-0000-7000-8000-000000000002"
_OPERATOR = "019d0000-0000-7000-8000-000000000003"
_STRATEGY = "partition_strategy"
_LIVE_INSTRUMENTS = ("BTC-USD", "ETH-USD", "BTC-EUR", "EUR-USD")
_PAPER_INSTRUMENTS = (*_LIVE_INSTRUMENTS, "AAPL")


def _shard(instrument: str, *, paper: bool) -> str:
    """Use deterministic wallet suffixes that split both instrument sets."""
    return compute_shard_key(
        exchange="paper" if paper else "kraken",
        instrument=instrument,
        mode="paper" if paper else "live",
        wallet_public_id=_PAPER_WALLET if paper else _LIVE_WALLET,
        strategy_tag="live" if paper else None,
    )


def _expected_keys(instance: int, *, paper: bool) -> set[str]:
    """Independently derive the wallet-qualified engine keys owned by one instance."""
    instruments = _PAPER_INSTRUMENTS if paper else _LIVE_INSTRUMENTS
    exchange = "paper" if paper else "kraken"
    short = compute_wallet_short(_PAPER_WALLET if paper else _LIVE_WALLET)
    return {
        f"{instrument}@{exchange}-live-w{short}"
        for instrument in instruments
        if ShardOwnership._hash(_shard(instrument, paper=paper)) % 2 == instance
    }


def _signal(instrument: str, *, paper: bool) -> SignalData:
    """Exercise native routing with valid provenance and a flat live target."""
    now = datetime.now(UTC)
    return SignalData(
        public_id=str(uuid7()),
        timestamp=now,
        session_id="partition-test",
        sequence_id=1,
        instrument=instrument,
        exchange="paper" if paper else "kraken",
        side="buy",
        strength=0.5 if paper else 0.0,
        reason="partition integration",
        price=100.0,
        strategy_name="live" if paper else _STRATEGY,
        fired_at=now,
        operator_public_id=_OPERATOR,
        wallet_public_id=_PAPER_WALLET if paper else _LIVE_WALLET,
    )


async def _seed_scope(stack: TwoCoordinatorStack, *, paper: bool) -> None:
    """Create the owner, instrument catalog and grants on the private ledger."""
    now = datetime.now(UTC)
    provenance = {"timestamp": now, "session_id": "partition-scope", "sequence_id": 1}
    wallet = _PAPER_WALLET if paper else _LIVE_WALLET
    async with stack.repository.session() as session:
        session.add(Operator(public_id=_OPERATOR, label="trader", **provenance))
        session.add(Wallet(public_id=wallet, label="test", is_paper=paper, **provenance))
        for native in (_PAPER_INSTRUMENTS if paper else _LIVE_INSTRUMENTS):
            base, _, quote = native.partition("-")
            symbol_id, instrument_id = str(uuid7()), str(uuid7())
            session.add(
                Symbol(
                    public_id=symbol_id,
                    native_symbol=native,
                    base=base,
                    quote=quote or None,
                    asset_type={"AAPL": "equity", "EUR-USD": "forex"}.get(native, "crypto"),
                    created_at=now,
                    **provenance,
                )
            )
            session.add(
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange="paper" if paper else "kraken",
                    **provenance,
                )
            )
            session.add(
                WalletOperatorScopeGrant(
                    wallet_public_id=wallet,
                    operator_public_id=_OPERATOR,
                    granted_by_user_public_id=str(uuid7()),
                    scope_kind="instrument",
                    instrument_public_id=instrument_id,
                    **provenance,
                )
            )
            if not paper:
                session.add(
                    InstrumentSpec(
                        instrument_public_id=instrument_id,
                        tick_size=0.1,
                        lot_size=1e-8,
                        quantity_unit="base_asset",
                        native_order_quantity_unit="base_asset",
                        **provenance,
                    )
                )
        await session.commit()


async def _seed_live_strategy(stack: TwoCoordinatorStack) -> None:
    """Register one enabled and capped owner for the live routing exercise."""
    await _seed_scope(stack, paper=False)
    await ProcessRegistrySyncer(stack.settings).create_process_config(
        name=_STRATEGY,
        class_path="snapper.strategies.process_wrapper.StrategyProcess",
        method="start",
        enabled=True,
        mode="thread",
        parameters={
            "name": _STRATEGY,
            "inputs": [f"market.kraken.{instrument}.ticks" for instrument in _LIVE_INSTRUMENTS],
            "outputs": list(_LIVE_INSTRUMENTS),
            "exchange": "kraken",
            "operator_public_id": _OPERATOR,
            "wallet_public_id": _LIVE_WALLET,
            "max_order_base_qty": 0.0001,
            "order_base_qty": 0.0001,
        },
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        role=ProcessRoleEnum.STRATEGY,
        tags=(),
    )


async def _assert_paper_refusal(stack: TwoCoordinatorStack) -> None:
    """Require each coordinator to consume and explicitly refuse each paper signal."""
    refusals: list[str] = []
    sink = logger.add(
        refusals.append,
        format="{message}",
        level="ERROR",
        filter=lambda record: "refusing paper signal" in record["message"],
    )
    try:
        await stack.publish([_signal(inst, paper=True) for inst in _PAPER_INSTRUMENTS])
    finally:
        logger.remove(sink)
    for index, trader in enumerate(stack.traders):
        assert _expected_keys(index, paper=True)
        assert not trader.engines
        assert sum(f"instance {index}/2" in message for message in refusals) == len(
            _PAPER_INSTRUMENTS
        )


async def _assert_no_orders(stack: TwoCoordinatorStack) -> None:
    """All scenarios are routing-only, so the outbox must remain empty."""
    async with stack.repository.session() as session:
        assert await session.scalar(select(TradeCommand.id).limit(1)) is None


class TestTwoCoordinatorsSplitSignals:
    """Verify both the paper refusal and positive live routing path."""

    async def test_paper_signals_under_partitioning_are_refused(
        self, two_coordinator_stack: TwoCoordinatorStack
    ) -> None:
        """Both healthy instances refuse valid paper signals under partitioning.

        Given: Two coordinators and a paper wallet with instruments on both partitions.
        When: Both listeners finish routing every paper signal from the broker.
        Then: Each records a partitioning refusal per signal and creates no engines or orders.
        """
        await _seed_scope(two_coordinator_stack, paper=True)
        await _assert_paper_refusal(two_coordinator_stack)
        await _assert_no_orders(two_coordinator_stack)

    async def test_live_signals_split_across_coordinators(
        self, two_coordinator_stack: TwoCoordinatorStack
    ) -> None:
        """One enabled live strategy builds engines only on each shard's owner.

        Given: One capped strategy with an operator and grants covering both partitions.
        When: Both coordinators consume the strategy's zero-target signals.
        Then: Each builds exactly its own engines and reaches the target without orders.
        """
        stack = two_coordinator_stack
        await _seed_live_strategy(stack)
        await stack.publish([_signal(inst, paper=False) for inst in _LIVE_INSTRUMENTS])
        for instance, trader in enumerate(stack.traders):
            expected = _expected_keys(instance, paper=False)
            assert expected
            assert set(trader.engines) == expected
            for engine in trader.engines.values():
                assert engine.wallet_public_id == _LIVE_WALLET
                assert engine.operator_public_id == _OPERATOR
                assert engine._ownership == ShardOwnership(instance, 2)
                assert engine._ownership.owns(engine._shard_key)
                assert engine.last_sizing_refusal_reason == "target-reached"
                assert not engine.order_in_flight
        await _assert_no_orders(stack)


@pytest.mark.real_settings
def test_coordinator_ownership_from_bootstrap_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Read both production instance IDs through the real bootstrap settings loader.

    Given: Two instance IDs configured through environment variables.
    When: Each coordinator builds ownership with a PostgreSQL dialect descriptor.
    Then: The two partitions are disjoint and jointly cover the entire sample.
    """

    def _make_coordinator(inst_id: int, inst_count: int) -> ShardOwnership:
        monkeypatch.setenv("SNAPPER_COORDINATOR_INSTANCE_ID", str(inst_id))
        monkeypatch.setenv("SNAPPER_COORDINATOR_INSTANCE_COUNT", str(inst_count))
        get_bootstrap_settings.cache_clear()
        get_settings.cache_clear()
        try:
            trader = TraderCoordinator(signal_topics=["signals."])
        finally:
            get_settings.cache_clear()
            get_bootstrap_settings.cache_clear()
        assert trader.settings.coordinator_instance_id == inst_id
        assert trader.settings.coordinator_instance_count == inst_count
        trader.repository = cast(Repository, SimpleNamespace(dialect_name="postgresql"))
        return trader._build_ownership()

    ownership_0 = _make_coordinator(0, 2)
    ownership_1 = _make_coordinator(1, 2)
    assert ownership_0.instance_id == 0
    assert ownership_0.instance_count == 2
    assert ownership_1.instance_id == 1
    assert ownership_1.instance_count == 2
    owned_by_0 = {k for k in ("a", "b", "c", "d", "e", "f") if ownership_0.owns(k)}
    owned_by_1 = {k for k in ("a", "b", "c", "d", "e", "f") if ownership_1.owns(k)}
    assert owned_by_0.isdisjoint(owned_by_1)
    assert owned_by_0 | owned_by_1 == {"a", "b", "c", "d", "e", "f"}


async def _force_checkpoint(stack: TwoCoordinatorStack, instrument: str) -> None:
    """Persist a current, flat checkpoint for a wallet with no prior venue events."""
    now = datetime.now(UTC)
    await stack.repository.upsert_checkpoint(
        {
            "shard_key": _shard(instrument, paper=True),
            "projection_calc_version": PROJECTION_CALC_VERSION,
            "position_qty": 0.0,
            "entry_price": None,
            "position_opened_at": None,
            "cash": 10_000.0,
            "peak_equity": 10_000.0,
            "realized_pnl": 0.0,
            "turnover": 0.0,
            "last_venue_event_id": 0,
            "last_venue_event_at": None,
            "open_command_ids": None,
            "seen_exec_ids": "[]",
            "checkpoint_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "bus_time": now,
            "wallet_public_id": _PAPER_WALLET,
            "operator_public_id": _OPERATOR,
        }
    )


async def _assert_restart(stack: TwoCoordinatorStack, expected: set[str]) -> None:
    """Wait for full recovery and verify certification as well as ownership."""
    first = stack.traders[0]
    first_keys = set(first.engines)
    await stack.restart_second()
    restarted = stack.traders[1]
    assert set(restarted.engines) == expected
    assert set(restarted.engines).isdisjoint(_expected_keys(0, paper=True))
    for engine in restarted.engines.values():
        assert engine._ownership == ShardOwnership(1, 2)
        assert engine._shard_key in restarted._trusted_recovery_shards
        assert engine.wallet_public_id == _PAPER_WALLET
        assert engine.operator_public_id == _OPERATOR
    assert stack.traders[0] is first
    assert set(first.engines) == first_keys
    await _assert_no_orders(stack)


class TestCoordinatorRestartOnlyRecoversOwned:
    """Require both positive and negative checkpoint ownership evidence."""

    async def test_coordinator_restart_positively_recovers_forced_checkpoint(
        self, two_coordinator_stack: TwoCoordinatorStack
    ) -> None:
        """An owned checkpoint restores a certified engine on the replacement instance.

        Given: A current BTC-USD paper checkpoint assigned to instance one.
        When: A fresh coordinator starts with the same instance ID.
        Then: It certifies the wallet's engine and leaves instance zero unchanged.
        """
        stack = two_coordinator_stack
        await _seed_scope(stack, paper=True)
        await _force_checkpoint(stack, "BTC-USD")
        assert ShardOwnership(1, 2).owns(_shard("BTC-USD", paper=True))
        await _assert_restart(stack, {f"BTC-USD@paper-live-w{compute_wallet_short(_PAPER_WALLET)}"})

    async def test_coordinator_restart_only_recovers_owned(
        self, two_coordinator_stack: TwoCoordinatorStack
    ) -> None:
        """The restarted instance restores exactly its own subset of a mixed ledger.

        Given: Both coordinators refused paper signals and both partitions have checkpoints.
        When: Only instance one restarts and completes recovery.
        Then: Its certified engines match its partition and the first coordinator is unchanged.
        """
        stack = two_coordinator_stack
        await _seed_scope(stack, paper=True)
        await _assert_paper_refusal(stack)
        for instrument in _PAPER_INSTRUMENTS:
            await _force_checkpoint(stack, instrument)
        await _assert_restart(stack, _expected_keys(1, paper=True))
