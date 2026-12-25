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
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import prepare_configured_strategy_order
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade import caps_enforcer
from snapper.application.trade import live_cap_exemption
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_cap_exemption import LIVE_CAP_EXEMPT_REDUCTION
from snapper.application.trade.live_cap_exemption import commit_exemption
from snapper.application.trade.live_cap_exemption import read_reduction_cap_exemption
from snapper.application.trade.live_cap_exemption import reduction_cap_exemption_enabled
from snapper.application.trade.live_cap_exemption import require_live_notional_or_reduction
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.auth.domain.roles import UserRole
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AiDelegate
from snapper.data.models import Control
from snapper.data.models import ExecutionPlan
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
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
    assert [(a["cap"], a["side"], a["quantity"]) for a in audits] == [
        ("quantity exceeds live strategy cap", side, "1.0")
    ]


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
    with patch.object(engine, "_persist_strategy_order", AsyncMock(return_value="exit")):
        assert (
            await engine.execute_desired_units(0, signal.price, policy=policy, prepared=prepared)
            == "exit"
        )
    assert [row["quantity"] for row in await _audits(halt_repo)] == ["0.0004"]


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
