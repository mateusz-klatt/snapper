"""Prove that only a proven reduction passes a live size cap."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import UUID
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine import guard_scanner
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _LiveQuantity
from snapper.application.engine.service import prepare_configured_strategy_order
from snapper.application.oneshot_roundtrip import workflow as oneshot_workflow
from snapper.application.plans import service as plan_service
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade import caps_enforcer
from snapper.application.trade import live_cap_exemption
from snapper.application.trade import live_wallet_admission
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.caps_enforcer import pending_cap_exemption
from snapper.application.trade.live_cap_exemption import LIVE_CAP_EXEMPT_REDUCTION
from snapper.application.trade.live_cap_exemption import PendingCapExemption
from snapper.application.trade.live_cap_exemption import commit_exemption
from snapper.application.trade.live_cap_exemption import commit_pending_exemption
from snapper.application.trade.live_cap_exemption import pending_exemption_for
from snapper.application.trade.live_cap_exemption import read_reduction_cap_exemption
from snapper.application.trade.live_cap_exemption import reduction_cap_exemption_enabled
from snapper.application.trade.live_cap_exemption import require_live_notional_or_reduction
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import _require_exposure
from snapper.application.trade.live_wallet_admission import _ReservationClaims
from snapper.application.trade.live_wallet_admission import _stage_request_exemption_audit
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.application.trade.trade_service import TradeService
from snapper.auth.domain.roles import UserRole
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.partitioning import ShardOwnership
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiDelegate
from snapper.data.models import Control
from snapper.data.models import ExecutionPlan
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.mcp import tools as mcp_tools
from snapper.messaging.executors import base as executor_base
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderRequestData
from snapper.server import order_routes
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop
from tests.strategies import test_heartbeat_consult_live as heartbeat
from tests.strategies.test_heartbeat_consult_live import _approved_outcome
from tests.strategies.test_heartbeat_consult_live import _Harness

_SELL = LiveHaltOrder("kraken", HALT_WALLET, "sell", 1, instrument_public_id=HALT_INSTRUMENT)
_REFUSAL = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema without any cap settings, so every cap refuses."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'caps.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _audits(repository: SQLAlchemyRepository) -> list[dict[str, str]]:
    """Return the payloads of all stored exemptions."""
    async with repository.session() as session:
        rows = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-cap-exemption")
        )
        return [json.loads(payload) for payload in rows if payload is not None]


@pytest.mark.parametrize(
    ("order", "sibling", "code"),
    [
        (_SELL, 0.0, None),
        (_SELL, 0.5, LIVE_CAP_REDUCTION_UNPROVEN),
        (replace(_SELL, quantity=1.5), 0.0, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        (replace(_SELL, side="buy"), 0.0, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        (
            replace(_SELL, leverage=2, reduce_only=True),
            0.0,
            LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        ),
        (replace(_SELL, wallet_public_id="other"), 0.0, LIVE_CAP_REDUCTION_UNPROVEN),
    ],
)
async def test_only_a_proven_reduction_is_exempt(
    halt_repo: SQLAlchemyRepository, order: LiveHaltOrder, sibling: float, code: str | None
) -> None:
    """Replace a cap refusal only with the proof the halt uses, and audit it.

    Given: A cash position of one unit, with or without a resting sell.
    When: A cap refused an order and the exemption is asked for.
    Then: Only a sell that fits the unclaimed position passes, with one audit row.
        A sell held back by a sibling or by missing evidence can retry. Every other
        refusal is final.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    if sibling:
        await add_rows(halt_repo, halt_order("resting", quantity=sibling))
    if code is None:
        await commit_exemption(halt_repo, order, _REFUSAL)
    else:
        with pytest.raises(LiveSubmitRefusalError) as caught:
            await commit_exemption(halt_repo, order, _REFUSAL)
        assert caught.value.refusal_reason == code
    audits = await _audits(halt_repo)
    assert [(a["reason_code"], a["cap"], a["quantity"]) for a in audits] == (
        [(LIVE_CAP_EXEMPT_REDUCTION, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, "1")] if code is None else []
    )


@pytest.mark.parametrize(
    ("quantity", "committed", "code"),
    [
        (1.0, 0.0, None),
        (0.6, 0.4, None),
        (1.01, 0.0, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        (1.0, 0.1, LIVE_CAP_REDUCTION_UNPROVEN),
    ],
)
async def test_short_cover_exemption_respects_unclaimed_quantity(
    halt_repo: SQLAlchemyRepository, quantity: float, committed: float, code: str | None
) -> None:
    """Apply the same position and sibling proof to a short cover at both gates.

    Given: A latched margin short and the reduction exemption enabled.
    When: A reduce-only buy exceeds the cap and another buy may claim part of the short.
    Then: Both gates admit only the quantity still available, and only exemptions are audited.
    """
    await seed_position(halt_repo, -1, leverage=2)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await stop(halt_repo)
    if committed:
        await add_rows(halt_repo, halt_order("sibling", side="buy", leverage=2, quantity=committed))
    cover = replace(_SELL, side="buy", quantity=quantity, leverage=2, reduce_only=True)
    if code is None:
        assert await require_live_halt_admission(halt_repo, cover)
        await commit_exemption(halt_repo, cover, _REFUSAL)
        assert [(a["side"], a["quantity"]) for a in await _audits(halt_repo)] == [
            ("buy", str(quantity))
        ]
        return
    with pytest.raises(LiveSubmitRefusalError):
        await require_live_halt_admission(halt_repo, cover)
    with pytest.raises(LiveSubmitRefusalError, match=code):
        await commit_exemption(halt_repo, cover, _REFUSAL)
    assert await _audits(halt_repo) == []


@pytest.mark.parametrize(
    ("side", "code"),
    [("sell", LIVE_CAP_REDUCTION_UNPROVEN), ("buy", LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)],
)
async def test_unreachable_database_is_final_only_for_new_exposure(side: str, code: str) -> None:
    """Let a possible reduction retry when no session can be opened.

    Given: A repository whose session fails.
    When: A sell or a buy asks for the exemption.
    Then: The sell is refused as not proven yet, and the buy keeps the cap's refusal.
    """
    repository = MagicMock(spec=Repository)
    repository.session.side_effect = RuntimeError("offline")
    with pytest.raises(LiveSubmitRefusalError, match=code):
        await commit_exemption(repository, replace(_SELL, side=side), _REFUSAL)


async def _hang(*_args: AsyncSession | LiveHaltOrder) -> bool:
    """Stand in for a read that never answers."""
    await asyncio.Event().wait()
    raise AssertionError("The read must be cancelled")


@pytest.mark.parametrize("cause", ["slow opt-in", "broken opt-in", "slow proof", "broken audit"])
async def test_failed_read_delays_a_reduction_without_ending_it(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, cause: str
) -> None:
    """Give a reduction another chance after the database answered too late or not at all.

    Given: An opted-in full close and one step of the exemption that hangs or fails.
    When: The close asks for the exemption, and asks again once the step works.
    Then: The first refusal is retryable and leaves no audit row. The second attempt passes.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    step, failure = {
        "slow opt-in": ("_read_opt_in", _hang),
        "broken opt-in": ("_read_opt_in", AsyncMock(side_effect=OSError)),
        "slow proof": ("order_verdict", _hang),
        "broken audit": ("audit_live_halt", MagicMock(side_effect=OSError)),
    }[cause]
    with monkeypatch.context() as broken:
        broken.setattr(live_cap_exemption, step, failure)
        if cause.startswith("slow"):
            broken.setattr(live_cap_exemption, "_EXEMPTION_TIMEOUT_SECONDS", 0.05)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAP_REDUCTION_UNPROVEN):
            await commit_exemption(halt_repo, _SELL, _REFUSAL)
    assert await _audits(halt_repo) == []
    await commit_exemption(halt_repo, _SELL, _REFUSAL)
    assert len(await _audits(halt_repo)) == 1


async def test_contested_reduction_stays_final_without_the_opt_in(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Do not retry what the opt-in can never allow.

    Given: An opt-in that is off and a sibling that claims part of the position.
    When: A full close asks for the exemption.
    Then: The cap's own final refusal is raised.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "false")
    await add_rows(halt_repo, halt_order("resting", quantity=0.5))
    with pytest.raises(LiveSubmitRefusalError) as caught:
        await commit_exemption(halt_repo, _SELL, _REFUSAL)
    assert caught.value is _REFUSAL


@pytest.mark.parametrize(("side", "quantity"), [("sell", 1.0), ("sell", 1.1), ("buy", 1.0)])
@pytest.mark.parametrize("setting", ["true", "false", None, "invalid", "encrypted"])
async def test_admission_lets_a_reduction_past_the_order_cap(
    halt_repo: SQLAlchemyRepository, side: str, quantity: float, setting: str | None
) -> None:
    """Admit a full close through the real caps guard while the EUR cap refuses.

    Given: A held unit and an EUR cap that no order can meet.
    When: A strategy submits an order through the enforcer.
    Then: Only the close that fits the position is admitted.
    """
    await seed_position(halt_repo, 1.0)
    if setting is not None:
        await seed_cap_reduction_exemption(
            halt_repo,
            "true" if setting == "encrypted" else setting,
            encrypted=setting == "encrypted",
        )
    enforcer = TradingCapsEnforcer(halt_repo, USDConverter(halt_repo))
    submission = TradeCommandSubmission(
        user_public_id=None,
        operator_public_id=None,
        wallet_public_id=HALT_WALLET,
        instrument_public_id=HALT_INSTRUMENT,
        command_type="submit",
        side=side,
        order_type="market",
        quantity=quantity,
        price=None,
        source_surface="strategy",
        idempotency_key=None,
        execution_exchange="kraken",
    )
    if setting == "true" and (side, quantity) == ("sell", 1.0):
        async with enforcer.guard_service_principal(submission) as guard:
            assert guard.submission.quantity == quantity
        assert len(await _audits(halt_repo)) == 1
        return
    with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        async with enforcer.guard_service_principal(submission):
            pytest.fail("The capped order was admitted")
    assert await _audits(halt_repo) == []


_CLOSE = TradeCommandSubmission(
    user_public_id="creator",
    operator_public_id=None,
    wallet_public_id=HALT_WALLET,
    instrument_public_id=HALT_INSTRUMENT,
    command_type="create",
    side="sell",
    order_type="market",
    quantity=Decimal(1),
    price=None,
    source_surface="strategy",
    idempotency_key=None,
    execution_exchange="kraken",
    is_protective_close=True,
)
"""Close of a one-unit long by a stop whose creator has limits of their own."""


@pytest.mark.parametrize(
    ("order", "sibling", "setting", "code"),
    [
        (_CLOSE, 0.0, "true", None),
        (_CLOSE, 0.0, "false", "max_order_quantity_per_instrument"),
        (_CLOSE, 0.5, "true", LIVE_CAP_REDUCTION_UNPROVEN),
        (
            replace(_CLOSE, quantity=Decimal("1.5")),
            0.0,
            "true",
            "max_order_quantity_per_instrument",
        ),
        (
            replace(_CLOSE, is_protective_close=False),
            0.0,
            "true",
            "max_order_quantity_per_instrument",
        ),
        (
            replace(_CLOSE, execution_exchange="paper"),
            0.0,
            "true",
            "max_order_quantity_per_instrument",
        ),
    ],
    ids=["proven stop", "opt-in off", "claimed by a sibling", "too large", "by hand", "paper"],
)
async def test_only_a_proven_stop_passes_the_limits_of_its_creator(
    halt_repo: SQLAlchemyRepository,
    order: TradeCommandSubmission,
    sibling: float,
    setting: str,
    code: str | None,
) -> None:
    """Being the close of a stop is not enough, and neither is the proof alone.

    Given: A held unit and a user who may trade 0.1 units per order.
    When: An order over that limit is checked.
    Then: Only the proven close of a live stop passes, valued and with one audit
        row. Every other order keeps the numbers of the limit, or can retry when
        only the proof is missing.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, setting)
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            User(
                public_id="creator",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                username="creator-admin",
                email=None,
                password_hash="not-used",
                role=UserRole.ADMIN.value,
                is_active=True,
                created_at=now,
            )
        )
        await session.commit()
    if sibling:
        await add_rows(halt_repo, halt_order("resting", quantity=sibling))
    pricing = MagicMock(spec=USDConverter, to_usd=AsyncMock(return_value=Decimal("99.5")))
    enforcer = TradingCapsEnforcer(halt_repo, pricing)
    limits = {"max_order_quantity_per_instrument": 0.1, "max_open_orders": None}
    with (
        patch.object(halt_repo, "get_user_trading_caps", AsyncMock(return_value=limits)),
        patch.object(caps_enforcer, "require_live_submit_caps"),
        patch.object(caps_enforcer, "require_live_notional_or_reduction", AsyncMock()),
    ):
        if code is None:
            async with enforcer.guard(order) as guard:
                assert guard.submitted_notional_usd == 99.5
            assert [(a["cap"], a["quantity"]) for a in await _audits(halt_repo)] == [
                ("max_order_quantity_per_instrument", "1")
            ]
            return
        with pytest.raises(CapsViolationError) as caught:
            async with enforcer.guard(order):
                pytest.fail("The order was admitted")
    assert caught.value.cap_type == code
    assert caught.value.limit == (None if code == LIVE_CAP_REDUCTION_UNPROVEN else 0.1)
    assert await _audits(halt_repo) == []


async def test_unreadable_opt_in_is_off() -> None:
    """Keep admission fail-closed when policy reads fail.

    Given: A setting query and a repository session that each raise an error.
    When: The transaction and the strategy preview check the opt-in.
    Then: Both readers return false.
    """
    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = OSError
    assert not await reduction_cap_exemption_enabled(session)
    repository = MagicMock(spec=Repository)
    repository.session.side_effect = OSError
    assert not await read_reduction_cap_exemption(repository)


async def test_order_cap_exemption_uses_the_callers_transaction(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep admission and its audit in the existing write transaction.

    Given: The opt-in is true and the order only reduces a durable position.
    When: A caller checks the EUR cap with its own session.
    Then: The audit becomes visible to other sessions only when the caller commits.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    terms = LiveOrderTerms("kraken", HALT_INSTRUMENT, "market", 1.0, None, "sell")
    async with halt_repo.session() as session:
        await require_live_notional_or_reduction(halt_repo, terms, _SELL, session)
        await session.flush()
        assert await _audits(halt_repo) == []
        await session.commit()
    assert [audit["cap"] for audit in await _audits(halt_repo)] == [
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    ]


@pytest.mark.parametrize(
    ("durable_position", "target", "setting", "command"),
    [
        (1.0, 0.0, "true", "close-1"),
        (0.5, 0.0, "true", None),
        (1.0, 2.0, "true", None),
        (1.0, 0.0, "false", None),
        (1.0, 0.0, None, None),
        (1.0, 0.0, "invalid", None),
        (-1.0, 0.0, "true", "close-1"),
        (-0.5, 0.0, "true", None),
        (-1.0, 0.0, "false", None),
    ],
)
async def test_strategy_close_may_exceed_its_quantity_cap(
    halt_repo: SQLAlchemyRepository,
    durable_position: float,
    target: float,
    setting: str | None,
    command: str | None,
) -> None:
    """Size a full close above ``max_order_base_qty`` only with the durable proof.

    Given: An engine with a one-unit long or short under a cap of 0.4.
    When: It closes with and without a matching stored position, or adds to it.
    Then: Only the proven close is written, and the others report the cap.
    """
    leverage = 2 if durable_position < 0 else None
    await seed_position(halt_repo, durable_position, leverage=leverage)
    if setting is not None:
        await seed_cap_reduction_exemption(halt_repo, setting)
    engine = _cap_engine(halt_repo)
    engine.cfg.leverage = leverage
    engine.position_qty = -1.0 if leverage else 1.0
    policy = LiveStrategyOrderPolicy(
        strategy_name="trend",
        wallet_public_id=HALT_WALLET,
        operator_public_id="operator",
        max_order_base_qty=Decimal("0.4"),
        registry_name="trend",
        order_base_qty=Decimal("0.4"),
    )
    with patch.object(
        engine, "_persist_strategy_order", AsyncMock(return_value="close-1")
    ) as write:
        assert await engine.execute_desired_units(target, 100.0, policy=policy) == command
    audits = await _audits(halt_repo)
    if command is None:
        write.assert_not_awaited()
        assert engine.last_sizing_refusal_reason == "quantity exceeds live strategy cap"
        assert audits == []
        return
    (call,) = write.await_args_list
    intent = call.args[0]
    assert intent.options["reduce_only"] is (leverage is not None)
    assert intent.options["leverage"] == leverage
    side = "buy" if leverage else "sell"
    assert intent.side == side
    assert audits == []
    forwarded = intent.options.get("cap_exemption")
    assert isinstance(forwarded, PendingCapExemption)
    assert (forwarded.caps, forwarded.order.side, str(forwarded.order.quantity)) == (
        ("quantity exceeds live strategy cap",),
        side,
        "1.0",
    )


def _cap_engine(halt_repo: SQLAlchemyRepository) -> TradingEngineService:
    """Bind the engine to the same live instrument as the durable proof."""
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = MagicMock(spec=SequenceTracker)
    return TradingEngineService(
        HALT_MARKET,
        publisher,
        exchange=ExchangeEnum.KRAKEN,
        wallet_public_id=HALT_WALLET,
        repository=halt_repo,
        outbox=MagicMock(spec=OutboxDispatcher),
        instrument_specs={
            HALT_MARKET: {
                "public_id": HALT_INSTRUMENT,
                "lot_size": 1e-8,
                "quantity_unit": "base_asset",
                "native_order_quantity_unit": "base_asset",
            }
        },
    )


async def test_latched_heartbeat_stop_preserves_maximum_through_exemption(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A 3% exit closes the recorded lot even if another lot arrives before sizing.

    Given: A recorded lot, enabled live mode and a latched halt.
    When: Price falls by 3% and the wallet grows before sizing.
    Then: The admitted and audited exit covers only the recorded lot.
    """
    monkeypatch.setattr(heartbeat, "_OPEN_AT", datetime.now(UTC) - timedelta(hours=1))
    monkeypatch.setattr(heartbeat, "_INSTRUMENT", HALT_MARKET)
    harness = _Harness(monkeypatch, _approved_outcome(), heartbeat._config(outputs=[HALT_MARKET]))
    await harness.enter(fill=False)
    harness.wallet.hold(average_price=51000.0, instrument=HALT_MARKET)
    await seed_position(halt_repo, 0.0008)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await set_live_mode(halt_repo, "enabled")
    assert (await stop(halt_repo)).state.latched
    harness.wallet.price = 49470.0
    await harness.check()
    assert harness.emit.await_args is not None
    signal = harness.emit.await_args.args[0]
    assert signal.strength == 0 and signal.max_close_base_qty == Decimal("0.0004")
    engine = _cap_engine(halt_repo)
    engine.position_qty = 0.0008
    policy = LiveStrategyOrderPolicy(
        strategy_name="heartbeat",
        wallet_public_id=HALT_WALLET,
        operator_public_id="operator",
        max_order_base_qty=Decimal("0.0002"),
        registry_name="heartbeat_consult_live",
        order_base_qty=Decimal("0.0002"),
    )
    prepared = await prepare_configured_strategy_order(
        engine, signal.strength, signal.price, policy, signal.max_close_base_qty
    )
    assert prepared is not None and not isinstance(prepared.quantity, float)
    assert prepared.quantity.base_amount == signal.max_close_base_qty
    order = replace(_SELL, quantity=prepared.quantity.serialized, side=prepared.side)
    assert await require_live_halt_admission(halt_repo, order)
    async with halt_repo.session() as session:
        await require_fenced_live_halt_admission(session, order)
    persist_mock = AsyncMock(return_value="exit")
    with patch.object(engine, "_persist_strategy_order", persist_mock):
        assert (
            await engine.execute_desired_units(0, signal.price, policy=policy, prepared=prepared)
            == "exit"
        )
    assert await _audits(halt_repo) == []
    assert persist_mock.await_args is not None
    intent_arg = persist_mock.await_args.args[0]
    forwarded = intent_arg.options.get("cap_exemption")
    assert isinstance(forwarded, PendingCapExemption)
    assert forwarded.caps == ("quantity exceeds live strategy cap",)
    assert str(forwarded.order.quantity) == "0.0004"


async def test_unpriced_exempted_protective_close_does_not_block_later_orders(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """An exempted protective close stored without USD notional never blocks the user for 24h.

    Given: A user with ``max_daily_notional_usd=1000``, a held one-unit position,
        the reduction opt-in enabled, an armed bracket plan, and a USD oracle
        that is temporarily down.
    When: The bracket's protective close passes via exemption with
        ``submitted_notional_usd=None`` and is persisted, and later the oracle
        recovers and the user submits a manual live order (within the daily cap).
    Then: The manual order is admitted instead of failing with
        ``prior_notional_unpriced``, while a subsequent unpriced non-protective
        live submit still trips ``prior_notional_unpriced``.
    """
    now = datetime.now(UTC)
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    async with halt_repo.session() as session:
        session.add(
            User(
                public_id="creator",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                username="creator",
                email=None,
                password_hash="not-used",
                role=UserRole.ADMIN.value,
                is_active=True,
                created_at=now,
            )
        )
        session.add(
            UserTradingCaps(
                public_id="caps-creator",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                user_public_id="creator",
                max_daily_notional_usd=Decimal("1000"),
            )
        )
        session.add(
            ExecutionPlan(
                public_id="plan-stop-1",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                plan_type="bracket",
                created_by_user_id="creator",
                created_via="api",
                instrument_public_id=HALT_INSTRUMENT,
                exchange="kraken",
                mode="live",
                shard_key=f"kraken.{HALT_MARKET}.live",
                wallet_public_id=HALT_WALLET,
                total_quantity=1.0,
                filled_quantity=0.0,
                side="buy",
                params={"native_instrument": HALT_MARKET, "sl_price": 90.0},
                status="active",
                created_at=now,
            )
        )
        await session.commit()

    pricing = MagicMock(
        spec=USDConverter,
        to_usd=AsyncMock(side_effect=PriceUnavailableError("snapshot_missing", HALT_INSTRUMENT)),
    )
    enforcer = TradingCapsEnforcer(halt_repo, pricing, now=lambda: now)
    with patch.object(caps_enforcer, "require_live_notional_or_reduction", AsyncMock()):
        async with enforcer.guard(_CLOSE) as close_guard:
            assert close_guard.submitted_notional_usd is None
            async with halt_repo.session() as session:
                session.add(
                    TradeCommand(
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                        session_id="seed",
                        sequence_id=1,
                        command_type="create",
                        shard_key=f"kraken.{HALT_MARKET}.live",
                        wallet_public_id=HALT_WALLET,
                        operator_public_id=None,
                        user_public_id="creator",
                        exchange="kraken",
                        instrument=HALT_MARKET,
                        mode="live",
                        strategy_id="bracket",
                        client_order_id="cid-exempt-close",
                        venue_client_id="vcid-exempt-close",
                        side="sell",
                        order_type="market",
                        quantity=1.0,
                        price=None,
                        status=TradeCommandStatusEnum.DISPATCHED,
                        created_at=now,
                        correlation_id="plan-stop-1",
                        plan_public_id="plan-stop-1",
                        submitted_notional_usd=close_guard.submitted_notional_usd,
                    )
                )
                await session.commit()

        pricing.to_usd = AsyncMock(return_value=Decimal("250"))
        manual_order = replace(_CLOSE, is_protective_close=False)
        async with enforcer.guard(manual_order) as manual_guard:
            assert manual_guard.submitted_notional_usd == 250.0

        async with halt_repo.session() as session:
            session.add(
                TradeCommand(
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=2,
                    command_type="create",
                    shard_key=f"kraken.{HALT_MARKET}.live",
                    wallet_public_id=HALT_WALLET,
                    operator_public_id=None,
                    user_public_id="creator",
                    exchange="kraken",
                    instrument=HALT_MARKET,
                    mode="live",
                    strategy_id="manual",
                    client_order_id="cid-unpriced-manual",
                    venue_client_id="vcid-unpriced-manual",
                    side="sell",
                    order_type="market",
                    quantity=1.0,
                    price=None,
                    status=TradeCommandStatusEnum.DISPATCHED,
                    created_at=now,
                    correlation_id="manual-1",
                    plan_public_id=None,
                    submitted_notional_usd=None,
                )
            )
            await session.commit()

        with pytest.raises(CapsViolationError, match="prior_notional_unpriced"):
            async with enforcer.guard(manual_order):
                pytest.fail("Unpriced non-protective order must still fail closed")


@pytest.mark.parametrize(
    "case",
    [
        (UserRole.ADMIN.value, True, False, False, True),
        (UserRole.ADMIN.value, True, True, False, True),
        (UserRole.ADMIN.value, False, False, False, False),
        (UserRole.ADMIN.value, True, False, True, False),
        (UserRole.OPERATOR.value, True, False, False, False),
        (UserRole.AI_DELEGATE.value, True, False, False, False),
        (UserRole.AI_DELEGATE.value, True, True, False, False),
        (UserRole.AI_REVIEWER.value, True, False, False, False),
        (None, False, False, False, False),
    ],
    ids=[
        "active-admin-by-public-id",
        "active-admin-by-username",
        "inactive-admin",
        "admin-with-delegate-row",
        "human-operator-non-owner",
        "active-delegate",
        "delegate-by-username",
        "ai-reviewer",
        "unknown-creator",
    ],
)
async def test_only_owner_permission_creator_receives_protective_close_exemption(
    halt_repo: SQLAlchemyRepository,
    case: tuple[str | None, bool, bool, bool, bool],
) -> None:
    """Only an active creator whose role grants owner-only permissions gets the exemption.

    Given: A held unit, ``live_cap_reduction_exemption_enabled=true``, a creator
        with ``max_order_quantity_per_instrument=0.1``, and a User / AiDelegate
        record (or none for an unknown creator).
    When: A protective close of 1.0 unit is evaluated by ``TradingCapsEnforcer``.
    Then: Only an active owner-permission principal without an ``ai_delegates``
        row receives the reduction exemption; AI roles, non-owner roles,
        inactive users, delegate-table rows, and unknown creators keep
        ``max_order_quantity_per_instrument`` with zero exemption audit rows.
    """
    role, is_active, use_username, add_delegate_row, exempted = case
    now = datetime.now(UTC)
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    user_pid = "00000000-0000-7000-8000-000000000901"
    username = "creator-user"
    if role is not None:
        async with halt_repo.session() as session:
            session.add(
                User(
                    public_id=user_pid,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                    session_id="seed",
                    sequence_id=1,
                    username=username,
                    email=None,
                    password_hash="not-used",
                    role=role,
                    is_active=is_active,
                    created_at=now,
                )
            )
            if add_delegate_row:
                session.add(
                    AiDelegate(
                        public_id="00000000-0000-7000-8000-000000000902",
                        user_public_id=user_pid,
                        active_reviews_count=0,
                        created_at=now,
                        updated_at=now,
                    )
                )
            await session.commit()

    order = replace(_CLOSE, user_public_id=username if use_username else user_pid)
    pricing = MagicMock(spec=USDConverter, to_usd=AsyncMock(return_value=Decimal("99.5")))
    enforcer = TradingCapsEnforcer(halt_repo, pricing)
    limits = {"max_order_quantity_per_instrument": 0.1, "max_open_orders": None}
    with (
        patch.object(halt_repo, "get_user_trading_caps", AsyncMock(return_value=limits)),
        patch.object(caps_enforcer, "require_live_submit_caps"),
        patch.object(caps_enforcer, "require_live_notional_or_reduction", AsyncMock()),
    ):
        if exempted:
            async with enforcer.guard(order) as guard:
                assert guard.submitted_notional_usd == 99.5
            assert len(await _audits(halt_repo)) == 1
            return
        with pytest.raises(CapsViolationError) as caught:
            async with enforcer.guard(order):
                pytest.fail("Non-owner protective close must not bypass user caps")
    assert caught.value.cap_type == "max_order_quantity_per_instrument"
    assert await _audits(halt_repo) == []


async def test_creator_exemption_lookup_failure_stays_retryable_without_exempting(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """An unreadable exemption check fails closed as retryable without writing an audit.

    Given: A live protective close refused by user limits when checking the
        creator's cap-exemption authority raises ``OSError``.
    When: ``TradingCapsEnforcer.guard`` evaluates the protective close.
    Then: Admission raises ``live_cap_reduction_unproven`` (retryable) with zero
        exemption audits written.
    """
    pricing = MagicMock(spec=USDConverter, to_usd=AsyncMock(return_value=Decimal("99.5")))
    enforcer = TradingCapsEnforcer(halt_repo, pricing)
    limits = {"max_order_quantity_per_instrument": 0.1, "max_open_orders": None}
    with (
        patch.object(halt_repo, "get_user_trading_caps", AsyncMock(return_value=limits)),
        patch.object(
            halt_repo,
            "user_has_protective_close_cap_exemption",
            AsyncMock(side_effect=OSError("down")),
        ),
        patch.object(caps_enforcer, "require_live_submit_caps"),
        patch.object(caps_enforcer, "require_live_notional_or_reduction", AsyncMock()),
        pytest.raises(CapsViolationError) as caught,
    ):
        async with enforcer.guard(_CLOSE):
            pytest.fail("Unreadable creator exemption check must not grant an exemption")
    assert caught.value.cap_type == LIVE_CAP_REDUCTION_UNPROVEN
    assert await _audits(halt_repo) == []


async def _seed_admin_creator(
    repository: SQLAlchemyRepository,
    user_public_id: str = "creator",
    *,
    max_order_qty: float | None = 0.1,
    max_open_orders: int | None = None,
    max_daily_notional: Decimal | None = None,
) -> None:
    """Seed an active admin user with optional trading caps."""
    now = datetime.now(UTC)
    async with repository.session() as session:
        session.add(
            User(
                public_id=user_public_id,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                username=f"{user_public_id}-admin",
                email=None,
                password_hash="not-used",
                role=UserRole.ADMIN.value,
                is_active=True,
                created_at=now,
            )
        )
        session.add(
            UserTradingCaps(
                public_id=f"caps-{user_public_id}",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                user_public_id=user_public_id,
                max_order_quantity_per_instrument=max_order_qty,
                max_open_orders=max_open_orders,
                max_daily_notional_usd=max_daily_notional,
            )
        )
        await session.commit()


def _live_command_row(
    *,
    exchange: ExchangeEnum = ExchangeEnum.KRAKEN_FUTURES,
    instrument: str = HALT_MARKET,
    client_order_id: str = "cid-exempt-1",
    user_public_id: str | None = "creator",
    plan_public_id: str | None = "plan-exempt-1",
) -> TradeCommandInsertRow:
    """Build a minimal live create command insert row for audit tests."""
    now = datetime.now(UTC)
    return {
        "command_type": "create",
        "shard_key": f"{exchange.value}.{instrument}.live",
        "wallet_public_id": HALT_WALLET,
        "operator_public_id": None,
        "user_public_id": user_public_id,
        "plan_public_id": plan_public_id,
        "exchange": exchange.value,
        "instrument": instrument,
        "mode": "live",
        "strategy_id": "bracket",
        "client_order_id": client_order_id,
        "venue_client_id": client_order_id,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "price": None,
        "leverage": None,
        "reduce_only": True,
        "post_only": False,
        "status": TradeCommandStatusEnum.CREATED,
        "created_at": now,
        "correlation_id": plan_public_id or client_order_id,
        "session_id": "seed",
        "sequence_id": 1,
        "timestamp": now,
    }


async def test_pending_cap_exemption_merged_deduplicates_and_handles_audit_failure() -> None:
    """PendingCapExemption merges ids and caps cleanly and reports commit failures.

    Given: A pending exemption without client/user/plan ids and a broken repository.
    When: Extra caps and ids are merged in twice, non-guard values are inspected,
        and a standalone pending commit fails.
    Then: Caps stay deduplicated in order, populated ids are preserved, non-guard
        objects yield None, and a failing standalone commit raises the retryable code.
    """
    base = PendingCapExemption(order=_SELL, caps=(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,))
    enriched = base.merged(
        (LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, LIVE_WALLET_EXPOSURE_CAP_EXCEEDED),
        client_order_id="cid-1",
        user_public_id="user-1",
        plan_public_id="plan-1",
    )
    assert enriched.order.client_order_id == "cid-1"
    assert enriched.user_public_id == "user-1"
    assert enriched.plan_public_id == "plan-1"
    assert enriched.caps == (LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)

    kept = enriched.merged(
        ("max_open_orders",),
        client_order_id="cid-2",
        user_public_id="user-2",
        plan_public_id="plan-2",
    )
    assert kept.order.client_order_id == "cid-1"
    assert kept.user_public_id == "user-1"
    assert kept.plan_public_id == "plan-1"
    assert kept.caps == (
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        LIVE_WALLET_EXPOSURE_CAP_EXCEEDED,
        "max_open_orders",
    )
    assert pending_cap_exemption(MagicMock()) is None

    broken = MagicMock(spec=Repository)
    broken.session.side_effect = RuntimeError("db down")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAP_REDUCTION_UNPROVEN):
        await live_cap_exemption.prove_reduction_exemption(broken, _SELL, _REFUSAL)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAP_REDUCTION_UNPROVEN):
        await commit_pending_exemption(broken, enriched)


async def test_require_live_notional_or_reduction_defer_audit_with_session(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Deferring audit with an open session verifies proof without writing a row.

    Given: A held unit, the reduction opt-in enabled, and an open session.
    When: ``require_live_notional_or_reduction`` runs with ``defer_audit=True``.
    Then: The exempted cap code is returned and zero audit rows are written.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    terms = LiveOrderTerms("kraken", HALT_INSTRUMENT, "market", 1.0, None, "sell")
    async with halt_repo.session() as session:
        exempted = await require_live_notional_or_reduction(
            halt_repo, terms, _SELL, session, defer_audit=True
        )
        await session.commit()
    assert exempted == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    assert await _audits(halt_repo) == []
    committed = await require_live_notional_or_reduction(halt_repo, terms, _SELL)
    assert committed == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    assert [row["cap"] for row in await _audits(halt_repo)] == [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]
    with patch.object(
        live_cap_exemption, "require_live_order_notional", AsyncMock(return_value=Decimal("5"))
    ):
        assert await require_live_notional_or_reduction(halt_repo, terms, _SELL) is None
    assert pending_exemption_for(_SELL, None) is None
    wrapped = pending_exemption_for(
        _SELL, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, user_public_id="u1", plan_public_id="p1"
    )
    assert wrapped == PendingCapExemption(
        order=_SELL,
        caps=(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,),
        user_public_id="u1",
        plan_public_id="p1",
    )


async def test_protective_close_audit_names_user_plan_order_and_all_exempted_caps(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """One atomic audit row records user, plan, order and every exempted cap.

    Given: A live protective close that exceeds the EUR cap, per-instrument
        quantity cap, open-orders cap, and daily notional cap on a live venue.
    When: The order passes the caps guard and commits through
        ``insert_wallet_admitted_command``.
    Then: Zero audit rows exist before command commit, and exactly one row
        commits with the command carrying user, plan, client_order_id and all four caps.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await _seed_admin_creator(
        halt_repo,
        max_order_qty=0.1,
        max_open_orders=0,
        max_daily_notional=Decimal("10"),
    )
    pricing = MagicMock(spec=USDConverter, to_usd=AsyncMock(return_value=Decimal("250")))
    enforcer = TradingCapsEnforcer(halt_repo, pricing)
    order = replace(
        _CLOSE,
        plan_public_id="plan-all-caps",
        client_order_id="cid-all-caps",
    )
    cmd_row = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        client_order_id="cid-all-caps",
        user_public_id="creator",
        plan_public_id="plan-all-caps",
    )
    async with enforcer.guard(order) as guard:
        assert await _audits(halt_repo) == []
        exemption = pending_cap_exemption(guard)
        assert exemption is not None
        await insert_wallet_admitted_command(halt_repo, cmd_row, cap_exemption=exemption)
        guard.mark_exemption_audited()
        assert guard.exemption_audited
    audits = await _audits(halt_repo)
    assert len(audits) == 1
    audit = audits[0]
    assert audit["reason_code"] == LIVE_CAP_EXEMPT_REDUCTION
    assert audit["user_public_id"] == "creator"
    assert audit["plan_public_id"] == "plan-all-caps"
    assert audit["client_order_id"] == "cid-all-caps"
    assert audit["cap"] == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    assert audit["caps"] == [
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        "max_order_quantity_per_instrument",
        "max_open_orders",
        "max_daily_notional_usd",
    ]


@pytest.mark.parametrize(
    "case",
    [
        (0, Decimal("10"), False, "true", ["max_open_orders", "max_daily_notional_usd"], None),
        (None, Decimal("10"), True, "true", ["price_unavailable"], None),
        (0, Decimal("10"), False, "false", [], "max_open_orders"),
        (None, Decimal("10"), False, "false", [], "max_daily_notional_usd"),
    ],
    ids=[
        "open-orders-and-notional",
        "price-unavailable-only",
        "non-exempt-open-orders",
        "non-exempt-notional",
    ],
)
async def test_protective_close_user_cap_audit_covers_every_first_tripping_limit(
    halt_repo: SQLAlchemyRepository,
    case: tuple[int | None, Decimal | None, bool, str, list[str], str | None],
) -> None:
    """Each user limit can trigger exemption first and still audit later limits.

    Given: A held unit and a protective close whose quantity fits the user's
        per-instrument cap while open-orders or daily-notional caps refuse.
    When: ``TradingCapsEnforcer.guard`` evaluates the protective close with the
        opt-in on or off.
    Then: When exempted, one audit row lists every violated user limit; when not
        exempted, the first violated limit is raised with zero audit rows.
    """
    max_open_orders, max_daily_notional, price_fails, setting, expected_caps, refusal = case
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, setting)
    await _seed_admin_creator(
        halt_repo,
        max_order_qty=5.0,
        max_open_orders=max_open_orders,
        max_daily_notional=max_daily_notional,
    )
    to_usd = (
        AsyncMock(side_effect=PriceUnavailableError("snapshot_missing", HALT_INSTRUMENT))
        if price_fails
        else AsyncMock(return_value=Decimal("250"))
    )
    pricing = MagicMock(spec=USDConverter, to_usd=to_usd)
    enforcer = TradingCapsEnforcer(halt_repo, pricing)
    order = replace(_CLOSE, plan_public_id="plan-user-cap", client_order_id="cid-user-cap")
    with patch.object(
        caps_enforcer, "require_live_notional_or_reduction", AsyncMock(return_value=None)
    ):
        if refusal is None:
            async with enforcer.guard(order) as guard:
                assert guard.submitted_notional_usd == (None if price_fails else 250.0)
            audits = await _audits(halt_repo)
            assert len(audits) == 1
            assert audits[0]["caps"] == expected_caps
            assert audits[0]["user_public_id"] == "creator"
            assert audits[0]["plan_public_id"] == "plan-user-cap"
            assert audits[0]["client_order_id"] == "cid-user-cap"
            return
        with pytest.raises(CapsViolationError) as caught:
            async with enforcer.guard(order):
                pytest.fail("Non-exempt protective close must be refused")
    assert caught.value.cap_type == refusal
    assert await _audits(halt_repo) == []

    if refusal == "max_daily_notional_usd":
        with (
            patch.object(halt_repo, "get_user_trading_caps", AsyncMock(return_value=None)),
            patch.object(caps_enforcer, "require_live_submit_caps"),
            patch.object(
                caps_enforcer, "require_live_notional_or_reduction", AsyncMock(return_value=None)
            ),
        ):
            async with enforcer.guard(order) as no_caps_guard:
                assert no_caps_guard.submitted_notional_usd == 250.0


async def test_refused_or_aborted_submissions_leave_zero_orphan_audits_across_retries(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Later refusals, rollbacks, exceptions, and previews never leave orphan audits.

    Given: A held unit with the reduction opt-in enabled and a refusing EUR cap.
    When: A manual order fails a user limit across retries, a guard block raises,
        a service-principal block raises, a non-Kraken insert fails, or a preview
        marks the exemption handled without persisting an order.
    Then: Zero ``live-cap-exemption`` rows are persisted in every case.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await _seed_admin_creator(halt_repo, max_order_qty=0.1)
    pricing = MagicMock(spec=USDConverter, to_usd=AsyncMock(return_value=Decimal("250")))
    enforcer = TradingCapsEnforcer(halt_repo, pricing)

    manual_sell = replace(
        _CLOSE,
        is_protective_close=False,
        client_order_id="cid-manual",
    )
    for _ in range(3):
        with pytest.raises(CapsViolationError, match="max_order_quantity_per_instrument"):
            async with enforcer.guard(manual_sell):
                pytest.fail("Manual sell over user quantity limit must fail")

    service_sell = TradeCommandSubmission(
        user_public_id=None,
        operator_public_id=None,
        wallet_public_id=HALT_WALLET,
        instrument_public_id=HALT_INSTRUMENT,
        command_type="submit",
        side="sell",
        order_type="market",
        quantity=1.0,
        price=None,
        source_surface="strategy",
        idempotency_key=None,
        execution_exchange="kraken",
        client_order_id="cid-svc",
    )
    for _ in range(3):
        with pytest.raises(RuntimeError, match="downstream refusal"):
            async with enforcer.guard_service_principal(service_sell):
                raise RuntimeError("downstream refusal")

    async with enforcer.guard_service_principal(service_sell) as preview_guard:
        preview_guard.mark_exemption_audited()

    futures_close = replace(_CLOSE, client_order_id="cid-rb")
    bad_row = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        client_order_id="cid-rb",
        user_public_id="creator",
        plan_public_id="plan-rb",
    )
    assert wallet_command_admission(halt_repo, bad_row) is None
    cancel_row = _live_command_row(
        exchange=ExchangeEnum.KRAKEN,
        client_order_id="cid-cancel",
        user_public_id="creator",
        plan_public_id="plan-cancel",
    )
    cancel_row["command_type"] = "cancel"
    assert wallet_command_admission(halt_repo, cancel_row) is None
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        async with enforcer.guard(futures_close) as guard:
            exemption = pending_cap_exemption(guard)
            assert exemption is not None
            with patch.object(
                halt_repo,
                "insert_trade_command",
                AsyncMock(side_effect=LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)),
            ):
                await insert_wallet_admitted_command(halt_repo, bad_row, cap_exemption=exemption)

    assert await _audits(halt_repo) == []


async def test_wallet_stage_exemption_merges_caps_and_enriches_from_trade_command(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Send-claim and wallet admission combine caps and enrich user and plan ids.

    Given: A stored ``TradeCommand`` carrying user and plan ids, and a wallet
        request with or without pre-existing guard exemptions.
    When: ``_stage_request_exemption_audit`` stages the audit row in a session.
    Then: Missing user and plan ids are enriched from the stored command, multiple
        caps merge into one row, and a request with no exemptions writes nothing.
    """
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            TradeCommand(
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                command_type="create",
                shard_key=f"kraken.{HALT_MARKET}.live",
                wallet_public_id=HALT_WALLET,
                operator_public_id=None,
                user_public_id="owner-user",
                plan_public_id="plan-send-1",
                exchange="kraken",
                instrument=HALT_MARKET,
                mode="live",
                strategy_id="bracket",
                client_order_id="cid-send-1",
                venue_client_id="cid-send-1",
                side="sell",
                order_type="market",
                quantity=1.0,
                price=None,
                status=TradeCommandStatusEnum.CREATED,
                created_at=now,
                correlation_id="plan-send-1",
            )
        )
        await session.commit()

    terms = WalletOrderTerms(HALT_MARKET, "sell", "market", Decimal("1"), None, None, True)
    async with halt_repo.session() as session:
        store = LiveWalletStore(session, HALT_WALLET)
        empty_request = WalletSendRequest("cid-none", terms)
        await _stage_request_exemption_audit(store, empty_request, [])

        send_request = WalletSendRequest("cid-send-1", terms)
        await _stage_request_exemption_audit(
            store,
            send_request,
            [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )

        missing_cmd_request = WalletSendRequest("cid-missing", terms)
        await _stage_request_exemption_audit(
            store,
            missing_cmd_request,
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )

        merged_request = WalletSendRequest(
            "cid-send-1",
            terms,
            cap_exemption=PendingCapExemption(
                order=_SELL,
                caps=(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, "max_order_quantity_per_instrument"),
            ),
        )
        await _stage_request_exemption_audit(
            store,
            merged_request,
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )

        complete_request = WalletSendRequest(
            "cid-complete",
            terms,
            user_public_id="owner-complete",
            plan_public_id="plan-complete",
        )
        await _stage_request_exemption_audit(
            store,
            complete_request,
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )
        await session.commit()

    audits = await _audits(halt_repo)
    assert len(audits) == 4
    assert audits[0]["client_order_id"] == "cid-send-1"
    assert audits[0]["user_public_id"] == "owner-user"
    assert audits[0]["plan_public_id"] == "plan-send-1"
    assert audits[0]["caps"] == [
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        LIVE_WALLET_EXPOSURE_CAP_EXCEEDED,
    ]
    assert audits[1]["client_order_id"] == "cid-missing"
    assert audits[1]["user_public_id"] is None
    assert audits[1]["plan_public_id"] is None
    assert audits[1]["caps"] == [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED]
    assert audits[2]["client_order_id"] == "cid-send-1"
    assert audits[2]["user_public_id"] == "owner-user"
    assert audits[2]["plan_public_id"] == "plan-send-1"
    assert audits[2]["caps"] == [
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        "max_order_quantity_per_instrument",
        LIVE_WALLET_EXPOSURE_CAP_EXCEEDED,
    ]
    assert audits[3]["client_order_id"] == "cid-complete"
    assert audits[3]["user_public_id"] == "owner-complete"
    assert audits[3]["plan_public_id"] == "plan-complete"
    assert audits[3]["caps"] == [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED]


async def test_manual_and_engine_and_plan_callers_forward_pending_exemption(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Manual routes, MCP, plans, and engine callers pass deferred exemptions atomically.

    Given: A pending cap exemption held on a ``Guard`` or deferred from the EUR cap.
    When: REST order helper, MCP manual order helper, strategy engine insert,
        one-shot notional quote, and plan protective replacement persist commands.
    Then: Each persistence caller forwards ``cap_exemption`` to atomic admission,
        marks the guard audited, and the pre-journal quote leaves zero orphan rows.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")

    exemption = PendingCapExemption(
        order=_SELL,
        caps=(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,),
        user_public_id="creator",
        plan_public_id="plan-1",
    )
    row = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        client_order_id="cid-rest-1",
        user_public_id="creator",
        plan_public_id="plan-1",
    )
    guard_with = Guard(_CLOSE, "pub-1", 100.0, None, exemption)
    guard_without = Guard(_CLOSE, "pub-2", 100.0, None, None)

    await order_routes._insert_rest_order_command(halt_repo, row, guard_with)
    assert guard_with.exemption_audited
    row_no_ex = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="ETH-USD",
        client_order_id="cid-rest-2",
        user_public_id="creator",
        plan_public_id="plan-1",
    )
    await order_routes._insert_rest_order_command(halt_repo, row_no_ex, guard_without)

    guard_mcp = Guard(_CLOSE, "pub-3", 100.0, None, exemption)
    prepared = cast(Any, SimpleNamespace(repo=halt_repo))
    row_mcp = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="SOL-USD",
        client_order_id="cid-mcp-1",
        user_public_id="creator",
        plan_public_id="plan-1",
    )
    await mcp_tools._insert_manual_order_command(prepared, row_mcp, guard_mcp)
    assert guard_mcp.exemption_audited
    row_mcp_plain = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="LINK-USD",
        client_order_id="cid-mcp-2",
        user_public_id="creator",
        plan_public_id="plan-1",
    )
    await mcp_tools._insert_manual_order_command(prepared, row_mcp_plain, guard_without)

    engine = _cap_engine(halt_repo)
    engine.execution_socket.tracker = SequenceTracker()
    engine.exchange = ExchangeEnum.KRAKEN_FUTURES
    engine._caps_enforcer = TradingCapsEnforcer(halt_repo, USDConverter(halt_repo))
    row_eng = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="ADA-USD",
        client_order_id="cid-eng-1",
        user_public_id=None,
        plan_public_id=None,
    )
    await engine._insert_owned_wallet_command(halt_repo, row_eng, cap_exemption=exemption)

    engine.exchange = ExchangeEnum.KRAKEN
    policy = LiveStrategyOrderPolicy(
        strategy_name="oneshot",
        wallet_public_id=HALT_WALLET,
        operator_public_id="operator",
        max_order_base_qty=Decimal("1"),
        registry_name="oneshot_roundtrip",
        order_base_qty=Decimal("1"),
    )
    await engine._quote_oneshot_notional("sell", 1.0, policy)

    audits = await _audits(halt_repo)
    assert [a["client_order_id"] for a in audits] == ["cid-rest-1", "cid-mcp-1", "cid-eng-1"]

    with (
        patch.object(plan_service, "get_settings") as mock_settings,
        patch.object(plan_service, "get_repository", return_value=halt_repo),
    ):
        mock_settings.return_value.db_url = "sqlite+aiosqlite:///:memory:"
        mock_settings.return_value.plan_recovery_auto_settle_enabled = False
        svc = plan_service.PlanExecutorService(
            caps_enforcer=TradingCapsEnforcer(halt_repo, USDConverter(halt_repo)),
        )
    prev_cmd = cast(Any, {"public_id": "prev-1", "client_order_id": "cid-prev"})
    row_rep = _live_command_row(
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        client_order_id="cid-rep-1",
        user_public_id="creator",
        plan_public_id="plan-rep",
    )
    with patch.object(
        plan_service,
        "replace_refused_protective_child",
        AsyncMock(return_value=None),
    ) as replace_mock:
        assert (
            await svc._replace_protective_child(prev_cmd, row_rep, cap_exemption=exemption) is None
        )
        replace_mock.assert_awaited_once()
        assert await svc._replace_protective_child(prev_cmd, row_rep) is None

    plan_row = cast(
        Any,
        {
            "public_id": "plan-rep",
            "plan_type": "bracket",
            "created_by_user_id": None,
            "operator_public_id": None,
            "wallet_public_id": HALT_WALLET,
            "instrument_public_id": HALT_INSTRUMENT,
        },
    )
    row_rep_live = _live_command_row(
        exchange=ExchangeEnum.KRAKEN,
        client_order_id="cid-rep-2",
        user_public_id=None,
        plan_public_id="plan-rep",
    )
    with (
        patch.object(
            caps_enforcer, "executable_live_quantity", AsyncMock(return_value=Decimal("1"))
        ),
        patch.object(svc, "_replace_protective_child", AsyncMock(return_value=None)) as rep_call,
    ):
        assert await svc._emit_trade_command(row_rep_live, plan=plan_row, previous=prev_cmd) is None
        rep_call.assert_awaited_once()
    assert len(await _audits(halt_repo)) == 3


async def test_guard_scanner_and_oneshot_defer_exemption_without_orphans(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Guard scanner and oneshot workflow defer EUR exemptions into atomic admission.

    Given: A held unit, opt-in enabled, and a refusing EUR cap.
    When: Guard scanner flattens a leg that loses its CAS claim, and oneshot
        workflow admits a sell that wallet admission refuses.
    Then: Both forward ``PendingCapExemption`` into ``wallet_command_admission``
        and leave zero orphan audits when admission fails or no-ops.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")

    scanner = guard_scanner.PairedExecutionGuardScanner(
        repository=halt_repo,
        ownership=ShardOwnership(instance_id=0, instance_count=1),
        trade_service=TradeService(),
        interval_seconds=0.01,
    )
    now = datetime.now(UTC)
    group = cast(
        Any, {"public_id": "grp-1", "status": "broken", "policy": "compensate", "strategy_id": "p"}
    )
    leg = cast(
        Any,
        {
            "public_id": "leg-1",
            "status": "filled",
            "shard_key": f"kraken.{HALT_MARKET}.live",
            "mode": "live",
            "instrument": HALT_MARKET,
            "exchange": "kraken",
            "wallet_public_id": HALT_WALLET,
            "operator_public_id": None,
            "filled_signed_qty": 1.0,
            "compensated_signed_qty": 0.0,
            "compensation_seq": 0,
            "command_public_id": None,
        },
    )
    captured_admissions: list[object] = []

    async def _fake_claim(**kwargs: Any) -> str | None:
        captured_admissions.append(kwargs["wallet_admission"])
        return None

    with (
        patch.object(
            halt_repo, "get_instrument_public_id_by_symbol", AsyncMock(return_value=HALT_INSTRUMENT)
        ),
        patch.object(scanner, "_resolve_flatten_qty", AsyncMock(return_value=1.0)),
        patch.object(scanner, "_stopped_by_live_halt", AsyncMock(return_value=False)),
        patch.object(scanner, "_rounds_exhausted", AsyncMock(return_value=False)),
        patch.object(scanner, "_ensure_group_compensating", AsyncMock()),
        patch.object(halt_repo, "claim_leg_and_insert_flatten_command", _fake_claim),
    ):
        await scanner._flatten_leg(group, leg, now)
    assert len(captured_admissions) == 1 and captured_admissions[0] is not None
    assert await _audits(halt_repo) == []

    oneshot_captured: list[PendingCapExemption | None] = []

    def _refuse_wallet(
        _repo: object, _cmd: object, *, cap_exemption: PendingCapExemption | None = None
    ) -> Any:
        oneshot_captured.append(cap_exemption)

        async def _deny(_session: AsyncSession) -> None:
            raise LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)

        return _deny

    row_oneshot = cast(
        Any,
        SimpleNamespace(
            instrument=HALT_MARKET,
            exchange="kraken",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            buy_limit_price=None,
            phase="sell_sent",
            sell_command_public_id=None,
            updated_at=now,
        ),
    )
    req_oneshot = cast(
        Any,
        SimpleNamespace(
            quantity=Decimal("1"),
            signal_public_id="sig-1",
            submitted_notional_usd=100.0,
            now=now,
            identity_factory=lambda: SimpleNamespace(
                client_order_id="cid-oneshot-1",
                command_public_id="cmd-oneshot-1",
                created_at=now,
                session_id="seed",
                sequence_id=1,
            ),
            exempted_caps=(),
        ),
    )
    async with halt_repo.session() as session:
        with (
            patch.object(oneshot_workflow, "_admitted_leg_incident", return_value=None),
            patch.object(
                oneshot_workflow, "instrument_public_id", AsyncMock(return_value=HALT_INSTRUMENT)
            ),
            patch.object(oneshot_workflow, "wallet_command_admission", _refuse_wallet),
            patch.object(
                oneshot_workflow,
                "_refuse_admitted_leg",
                AsyncMock(return_value=oneshot_workflow._HANDLED),
            ),
        ):
            await oneshot_workflow._insert_admitted_command(
                halt_repo, session, row_oneshot, req_oneshot, "sell"
            )
    assert len(oneshot_captured) == 1 and oneshot_captured[0] is not None
    assert oneshot_captured[0].caps == (LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,)
    assert await _audits(halt_repo) == []


async def test_executor_defers_final_exemption_and_commits_on_non_kraken_submit(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Executor defers final EUR exemption until non-Kraken placement after halt check.

    Given: A live non-Kraken executor whose final notional check grants a reduction
        exemption.
    When: ``_execute_live_order`` runs after ``_require_live_halt_clear``, and
        ``_require_final_live_notional`` also checks within-cap and paper orders.
    Then: One enriched audit row is committed on placement, and within-cap or
        paper orders return None without auditing.
    """
    now = datetime.now(UTC)

    class _DummyExecutor(executor_base.ExchangeExecutorService[Any]):
        """Minimal executor stub for final live notional deferral coverage."""

        def __init__(self, repo: SQLAlchemyRepository, exch: str) -> None:
            self.repository = repo
            self.wallet_public_id = HALT_WALLET
            self._exch = exch
            self.pending_orders = {}
            self._client = MagicMock()
            self._client.create_order = AsyncMock(
                return_value=ExchangeOrderSnapshot(
                    id="venue-ex-1",
                    client_order_id="cid-exec-1",
                    symbol=HALT_MARKET,
                    side=OrderSideEnum.SELL,
                    type=ExchangeOrderTypeEnum.MARKET,
                    status=ExchangeOrderStatusEnum.OPEN,
                    amount=1.0,
                    filled=0.0,
                    remaining=1.0,
                    price=None,
                    timestamp=now,
                )
            )

        def _get_exchange_name(self) -> str:
            return self._exch

        def _require_exchange_client(self) -> Any:
            return self._client

        def loaded_credential_revision(self) -> None:
            return None

        def _create_exchange_client(self) -> Any:
            return self._client

    exec_order = OrderRequestData(
        public_id="pub-exec-1",
        timestamp=now,
        session_id="seed",
        sequence_id=1,
        strategy_id="bracket",
        exchange="kraken_futures",
        instrument=HALT_MARKET,
        mode="live",
        side="sell",
        order_type="market",
        quantity=1.0,
        client_order_id="cid-exec-1",
        wallet_public_id=HALT_WALLET,
        user_public_id="creator",
        reduce_only=True,
    )
    non_kraken = _DummyExecutor(halt_repo, ExchangeEnum.KRAKEN_FUTURES)
    with (
        patch.object(non_kraken, "_require_current_submit_caps", AsyncMock()),
        patch.object(
            executor_base,
            "require_live_notional_or_reduction",
            AsyncMock(return_value=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        ),
        patch.object(non_kraken, "_require_consistent_command_material", AsyncMock()),
        patch.object(non_kraken, "_require_dispatch_guard", AsyncMock()),
        patch.object(non_kraken, "_require_live_halt_clear", AsyncMock()),
        patch.object(executor_base, "product_execution_refusal", return_value=None),
        patch.object(executor_base, "require_unrotated_submit", AsyncMock(return_value=False)),
    ):
        assert await non_kraken._execute_live_order(exec_order) == "venue-ex-1"
    exec_audits = await _audits(halt_repo)
    assert len(exec_audits) == 1
    assert exec_audits[0]["client_order_id"] == "cid-exec-1"
    assert exec_audits[0]["user_public_id"] == "creator"
    assert exec_audits[0]["caps"] == [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]

    with (
        patch.object(non_kraken, "_require_current_submit_caps", AsyncMock()),
        patch.object(
            executor_base,
            "require_live_notional_or_reduction",
            AsyncMock(return_value=None),
        ),
    ):
        assert (
            await non_kraken._require_final_live_notional(exec_order, ExchangeEnum.KRAKEN_FUTURES)
            is None
        )
    assert await non_kraken._require_final_live_notional(exec_order, ExchangeEnum.PAPER) is None


async def test_strategy_over_cap_close_stages_one_attributed_audit_and_leaves_zero_orphans(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Defer strategy over-cap exemption into the order transaction and combine caps.

    Given: A live held position with reduction exemption enabled and a strategy
        close exceeding ``max_order_base_qty`` (with and without an additional
        EUR notional cap exemption and AI-review user attribution).
    When: Persistence fails before commit, and separately when orders commit
        through ``_send_order`` on Kraken Futures and via AI-attributed guard.
    Then: Refused or failed submits write zero orphan audit rows, while committed
        submits write exactly one row naming ``client_order_id``, user attribution,
        and every exempted cap.
    """
    await seed_position(halt_repo, 1.0, exchange="kraken_futures")
    await seed_cap_reduction_exemption(halt_repo, "true")
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add(
            User(
                public_id="ai-author",
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id="seed",
                sequence_id=1,
                username="ai-author",
                email=None,
                password_hash="not-used",
                role=UserRole.ADMIN.value,
                is_active=True,
                created_at=now,
            )
        )
        await session.commit()

    policy = LiveStrategyOrderPolicy(
        strategy_name="strat-cap",
        wallet_public_id=HALT_WALLET,
        operator_public_id="operator",
        max_order_base_qty=Decimal("0.2"),
        registry_name="test_strategy",
        order_base_qty=Decimal("0.2"),
    )
    over_cap = _LiveQuantity(Decimal("0.5"), 0.5, over_cap=True)

    refused_engine = _cap_engine(halt_repo)
    refused_engine.exchange = ExchangeEnum.KRAKEN_FUTURES
    refused_engine._caps_enforcer = None
    with (
        patch.object(refused_engine, "_refuse_disabled_futures_submit", return_value=False),
        pytest.raises(CapsViolationError),
    ):
        await refused_engine._send_order(
            "sell", over_cap, 100.0, "strat-cap", policy=policy, reduce_only=True
        )
    assert await _audits(halt_repo) == []

    engine = _cap_engine(halt_repo)
    engine.execution_socket.tracker = SequenceTracker()
    engine.exchange = ExchangeEnum.KRAKEN_FUTURES
    engine._caps_enforcer = TradingCapsEnforcer(halt_repo, USDConverter(halt_repo))
    strategy_only_guard = Guard(_CLOSE, "pub-only", 10.0, None, None)
    with (
        patch.object(engine, "_refuse_disabled_futures_submit", return_value=False),
        patch.object(
            engine._caps_enforcer,
            "guard_service_principal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=strategy_only_guard),
                __aexit__=AsyncMock(return_value=False),
            ),
        ),
    ):
        dispatched = await engine._send_order(
            "sell", over_cap, 100.0, "strat-cap", policy=policy, reduce_only=True
        )
    assert dispatched is not None
    audits = await _audits(halt_repo)
    assert len(audits) == 1
    assert audits[0]["client_order_id"] == dispatched.client_order_id
    assert audits[0]["caps"] == ["quantity exceeds live strategy cap"]

    combined_exemption = PendingCapExemption(
        order=replace(_SELL, exchange="kraken_futures", quantity=0.5, reduce_only=True),
        caps=(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,),
        user_public_id="ai-author",
    )
    ai_submission = replace(_CLOSE, user_public_id="ai-author")
    ai_guard = Guard(ai_submission, "pub-ai", 1000.0, None, combined_exemption)
    with (
        patch.object(engine, "_refuse_disabled_futures_submit", return_value=False),
        patch.object(
            engine._caps_enforcer,
            "guard_with_ai_review_attribution",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=ai_guard),
                __aexit__=AsyncMock(return_value=False),
            ),
        ),
        pytest.raises(CapsViolationError),
    ):
        await engine._send_order(
            "sell",
            over_cap,
            100.0,
            "strat-cap",
            policy=policy,
            reduce_only=True,
            ai_review_public_id="rev-1",
            ai_review_dispatch_version=1,
        )
    assert len(await _audits(halt_repo)) == 1
    assert not ai_guard.exemption_audited

    async with halt_repo.session() as session:
        await session.execute(delete(OrderResolutionGuard))
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == dispatched.client_order_id)
            .values(status=TradeCommandStatusEnum.CANCELLED)
        )
        await session.commit()

    with (
        patch.object(engine, "_refuse_disabled_futures_submit", return_value=False),
        patch.object(
            engine._caps_enforcer,
            "guard_with_ai_review_attribution",
            return_value=AsyncMock(
                __aenter__=AsyncMock(return_value=ai_guard),
                __aexit__=AsyncMock(return_value=False),
            ),
        ),
    ):
        dispatched_ai = await engine._send_order(
            "sell",
            over_cap,
            100.0,
            "strat-cap",
            policy=policy,
            reduce_only=True,
            ai_review_public_id="rev-1",
            ai_review_dispatch_version=1,
        )
    assert dispatched_ai is not None
    assert ai_guard.exemption_audited
    audits = await _audits(halt_repo)
    assert len(audits) == 2
    assert audits[1]["client_order_id"] == dispatched_ai.client_order_id
    assert audits[1]["user_public_id"] == "ai-author"
    assert audits[1]["caps"] == [
        LIVE_ORDER_NOTIONAL_CAP_EXCEEDED,
        "quantity exceeds live strategy cap",
    ]


async def test_lookup_command_attribution_ignores_cancels_foreign_wallets_and_other_modes(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Scope command attribution lookup strictly to the wallet's live Kraken order.

    Given: Earlier ``cancel``, foreign-wallet, ``paper``, and ``kraken_futures``
        commands sharing the same ``client_order_id`` before the wallet's own
        live Kraken ``create`` command.
    When: ``_stage_request_exemption_audit`` resolves missing user and plan ids.
    Then: The audit row receives attribution from the wallet's live Kraken order
        rather than any decoy command row.
    """
    now = datetime.now(UTC)
    other_wallet = str(uuid7())
    decoys = [
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=1,
            command_type="cancel",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            user_public_id=None,
            plan_public_id=None,
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-scoped-1",
            venue_client_id="cid-scoped-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="cancel-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=2,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=other_wallet,
            operator_public_id=None,
            user_public_id="foreign-user",
            plan_public_id="foreign-plan",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-scoped-1",
            venue_client_id="cid-scoped-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="foreign-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=3,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.paper",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            user_public_id="paper-user",
            plan_public_id="paper-plan",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="paper",
            strategy_id="bracket",
            client_order_id="cid-scoped-1",
            venue_client_id="cid-scoped-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="paper-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=4,
            command_type="create",
            shard_key=f"kraken_futures.{HALT_MARKET}.live",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            user_public_id="futures-user",
            plan_public_id="futures-plan",
            exchange="kraken_futures",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-scoped-1",
            venue_client_id="cid-scoped-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="futures-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=5,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            user_public_id="real-owner",
            plan_public_id="real-plan",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-scoped-1",
            venue_client_id="cid-scoped-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="real-1",
        ),
    ]
    async with halt_repo.session() as session:
        session.add_all(decoys)
        await session.commit()

    terms = WalletOrderTerms(HALT_MARKET, "sell", "market", Decimal("1"), None, None, True)
    async with halt_repo.session() as session:
        store = LiveWalletStore(session, HALT_WALLET)
        await _stage_request_exemption_audit(
            store,
            WalletSendRequest("cid-scoped-1", terms),
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )
        await session.commit()

    audits = await _audits(halt_repo)
    assert len(audits) == 1
    assert audits[0]["user_public_id"] == "real-owner"
    assert audits[0]["plan_public_id"] == "real-plan"


async def test_lookup_command_attribution_handles_compact_uppercase_wallet_and_ambiguity(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Resolve compact uppercase SQLite wallet aliases and refuse ambiguous duplicates.

    Given: A live Kraken create command persisted with a compact uppercase
        wallet UUID (as preserved on SQLite), and separately a pair of open
        live Kraken create commands sharing the same canonical wallet and
        ``client_order_id``.
    When: ``_stage_request_exemption_audit`` resolves missing user and plan ids
        under the canonical lowercase wallet store.
    Then: The unique compact uppercase command attributes its user and plan ids,
        while ambiguous duplicate candidates yield ``(None, None)``.
    """
    now = datetime.now(UTC)
    compact_upper = UUID(HALT_WALLET).hex.upper()
    rows = [
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=1,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=compact_upper,
            operator_public_id=None,
            user_public_id="compact-owner",
            plan_public_id="compact-plan",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-compact-1",
            venue_client_id="cid-compact-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="compact-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=2,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=HALT_WALLET,
            operator_public_id=None,
            user_public_id="dup-owner-1",
            plan_public_id="dup-plan-1",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-ambiguous-1",
            venue_client_id="cid-ambiguous-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="dup-1",
        ),
        TradeCommand(
            public_id=str(uuid7()),
            timestamp=now,
            known_to=KNOWN_TO_MAX,
            session_id="seed",
            sequence_id=3,
            command_type="create",
            shard_key=f"kraken.{HALT_MARKET}.live",
            wallet_public_id=compact_upper,
            operator_public_id=None,
            user_public_id="dup-owner-2",
            plan_public_id="dup-plan-2",
            exchange="kraken",
            instrument=HALT_MARKET,
            mode="live",
            strategy_id="bracket",
            client_order_id="cid-ambiguous-1",
            venue_client_id="cid-ambiguous-1",
            side="sell",
            order_type="market",
            quantity=1.0,
            price=None,
            status=TradeCommandStatusEnum.CREATED,
            created_at=now,
            correlation_id="dup-2",
        ),
    ]
    async with halt_repo.session() as session:
        session.add_all(rows)
        await session.commit()

    terms = WalletOrderTerms(HALT_MARKET, "sell", "market", Decimal("1"), None, None, True)
    async with halt_repo.session() as session:
        store = LiveWalletStore(session, HALT_WALLET)
        await _stage_request_exemption_audit(
            store,
            WalletSendRequest("cid-compact-1", terms),
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )
        await _stage_request_exemption_audit(
            store,
            WalletSendRequest("cid-ambiguous-1", terms),
            [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED],
        )
        await session.commit()

    audits = await _audits(halt_repo)
    assert len(audits) == 2
    assert audits[0]["client_order_id"] == "cid-compact-1"
    assert audits[0]["user_public_id"] == "compact-owner"
    assert audits[0]["plan_public_id"] == "compact-plan"
    assert audits[1]["client_order_id"] == "cid-ambiguous-1"
    assert audits[1]["user_public_id"] is None
    assert audits[1]["plan_public_id"] is None


async def _set_cap_exemption_setting(repository: SQLAlchemyRepository, value: str) -> None:
    """Update the live cap reduction exemption setting in place."""
    async with repository.session() as session:
        await session.execute(
            update(Setting).where(Setting.key == LIVE_CAP_REDUCTION_EXEMPTION).values(value=value)
        )
        await session.commit()


async def test_regular_strategy_order_re_verifies_deferred_exemption_under_write_lock(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Re-verify deferred strategy cap exemptions inside the fenced order transaction.

    Given: A Kraken Futures strategy close over ``max_order_base_qty`` that
        passes its pre-insert proof while reduction exemption is enabled.
    When: Either the opt-in is disabled or a competing sibling sell commits
        before the command's fenced write transaction runs.
    Then: The fenced transaction refuses admission with the expected refusal
        code, rolls back the command insert, and writes zero audit rows.
    """
    await seed_position(halt_repo, 1.0, exchange="kraken_futures")
    await seed_cap_reduction_exemption(halt_repo, "true")

    policy = LiveStrategyOrderPolicy(
        strategy_name="strat-reverify",
        wallet_public_id=HALT_WALLET,
        operator_public_id="operator",
        max_order_base_qty=Decimal("0.2"),
        registry_name="test_strategy",
        order_base_qty=Decimal("0.2"),
    )
    over_cap = _LiveQuantity(Decimal("0.5"), 0.5, over_cap=True)
    engine = _cap_engine(halt_repo)
    engine.execution_socket.tracker = SequenceTracker()
    engine.exchange = ExchangeEnum.KRAKEN_FUTURES
    engine._caps_enforcer = TradingCapsEnforcer(halt_repo, USDConverter(halt_repo))
    strategy_guard = Guard(_CLOSE, "pub-reverify", 10.0, None, None)

    async def _disable_opt_in_before_insert() -> Guard:
        await _set_cap_exemption_setting(halt_repo, "false")
        return strategy_guard

    with (
        patch.object(engine, "_refuse_disabled_futures_submit", return_value=False),
        patch.object(
            engine._caps_enforcer,
            "guard_service_principal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(side_effect=_disable_opt_in_before_insert),
                __aexit__=AsyncMock(return_value=False),
            ),
        ),
        pytest.raises(CapsViolationError, match="quantity exceeds live strategy cap"),
    ):
        await engine._send_order(
            "sell", over_cap, 100.0, "strat-reverify", policy=policy, reduce_only=True
        )
    assert await _audits(halt_repo) == []

    await _set_cap_exemption_setting(halt_repo, "true")

    async def _commit_sibling_before_insert() -> Guard:
        await add_rows(
            halt_repo,
            halt_order("sibling-futures", side="sell", quantity=0.6, exchange="kraken_futures"),
        )
        return strategy_guard

    with (
        patch.object(engine, "_refuse_disabled_futures_submit", return_value=False),
        patch.object(
            engine._caps_enforcer,
            "guard_service_principal",
            return_value=AsyncMock(
                __aenter__=AsyncMock(side_effect=_commit_sibling_before_insert),
                __aexit__=AsyncMock(return_value=False),
            ),
        ),
        pytest.raises(CapsViolationError, match=LIVE_CAP_REDUCTION_UNPROVEN),
    ):
        await engine._send_order(
            "sell", over_cap, 100.0, "strat-reverify", policy=policy, reduce_only=True
        )
    assert await _audits(halt_repo) == []
    async with halt_repo.session() as session:
        commands = list((await session.scalars(select(TradeCommand))).all())
    assert {cmd.client_order_id for cmd in commands} == {"opening", "sibling-futures"}


async def test_kraken_spot_wallet_admission_re_verifies_deferred_exemption_under_fence(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Kraken Spot admission re-verifies deferred strategy exemptions even under EUR caps.

    Given: A Kraken Spot close carrying a deferred strategy cap exemption whose
        order notional and wallet exposure fit their caps, with both covered and
        uncovered wallet snapshots.
    When: ``_require_exposure`` runs while the opt-in is enabled, after the
        opt-in is turned off, and after a sibling claims the durable position.
    Then: Admission stages one audit row only when the proof still holds under
        the wallet fence, and refuses with zero audits otherwise.
    """
    await seed_position(halt_repo, 1.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    terms = WalletOrderTerms(HALT_MARKET, "sell", "market", Decimal("1"), None, None, False)
    request = WalletSendRequest(
        "cid-spot-reverify",
        terms,
        cap_exemption=PendingCapExemption(
            order=_SELL,
            caps=("quantity exceeds live strategy cap",),
        ),
    )
    covered_evidence = WalletEvidence({"BTC": Decimal("1")}, {})
    uncovered_evidence = WalletEvidence({"BTC": Decimal("0.5")}, {})
    claims = _ReservationClaims([], [])

    with patch.object(
        live_wallet_admission,
        "require_live_order_notional",
        AsyncMock(return_value=Decimal("5")),
    ):
        async with halt_repo.session() as session:
            store = LiveWalletStore(session, HALT_WALLET)
            await _require_exposure(halt_repo, store, request, covered_evidence, claims)
            await session.commit()
        audits = await _audits(halt_repo)
        assert len(audits) == 1
        assert audits[0]["client_order_id"] == "cid-spot-reverify"
        assert audits[0]["caps"] == ["quantity exceeds live strategy cap"]

        await _set_cap_exemption_setting(halt_repo, "false")
        async with halt_repo.session() as session:
            store = LiveWalletStore(session, HALT_WALLET)
            with pytest.raises(LiveSubmitRefusalError, match="quantity exceeds live strategy cap"):
                await _require_exposure(halt_repo, store, request, covered_evidence, claims)
            await session.rollback()

        with (
            patch.object(
                live_wallet_admission,
                "_position_mark",
                AsyncMock(return_value=Decimal("5")),
            ),
            patch.object(
                live_wallet_admission,
                "_gross_positions",
                AsyncMock(return_value=Decimal("5")),
            ),
            patch.object(
                LiveWalletStore,
                "setting",
                AsyncMock(return_value="10000"),
            ),
        ):
            async with halt_repo.session() as session:
                store = LiveWalletStore(session, HALT_WALLET)
                with pytest.raises(
                    LiveSubmitRefusalError, match="quantity exceeds live strategy cap"
                ):
                    await _require_exposure(halt_repo, store, request, uncovered_evidence, claims)
                await session.rollback()

        await _set_cap_exemption_setting(halt_repo, "true")
        await add_rows(halt_repo, halt_order("sibling-spot", quantity=0.5))
        async with halt_repo.session() as session:
            store = LiveWalletStore(session, HALT_WALLET)
            with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAP_REDUCTION_UNPROVEN):
                await _require_exposure(halt_repo, store, request, covered_evidence, claims)
            await session.rollback()

    assert len(await _audits(halt_repo)) == 1
