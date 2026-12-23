"""Verify exact cap boundaries and live price evidence."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _snap_live_quantity
from snapper.application.plans.service import PlanExecutorService
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import current_live_notional_eur
from snapper.application.trade.live_notional import executable_live_quantity
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.application.trade.live_notional import require_live_submit_caps
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_MARKET_ORDER_NOTIONAL_BUFFER
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.types import ExchangeEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import ActiveCandlePriceRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import UsdFxCandleCandidateRow
from snapper.data.repository_types import UserTradingCapsRow
from tests.helpers.live_admission import live_halt_row

_LIMIT = LiveOrderTerms("kraken", "btc", "limit", Decimal("0.001"), Decimal("25000"), "buy")
_NULL_CAPS = UserTradingCapsRow(
    public_id="caps",
    user_public_id="person",
    max_order_quantity_per_instrument=None,
    max_open_orders=None,
    max_daily_notional_usd=None,
    max_cancels_per_minute=1,
)


def _mark(price: float = 25_000, age: timedelta = timedelta(minutes=1)) -> ActiveCandlePriceRow:
    """Make a candle close with an explicit interval start."""
    now = datetime.now(UTC)
    return ActiveCandlePriceRow(
        candle_public_id="mark",
        instrument_public_id="btc",
        close=price,
        open_at=now - age,
        timestamp=now,
    )


def _fx(
    base: str, quote: str, close: float, *, age: timedelta = timedelta(minutes=1)
) -> UsdFxCandleCandidateRow:
    """Make an FX close tagged with its orientation and evidence time."""
    return UsdFxCandleCandidateRow(
        candle_public_id="fx-candle",
        instrument_public_id="fx",
        exchange="kraken",
        base=base,
        quote=quote,
        close=close,
        open_at=datetime.now(UTC) - age,
    )


@pytest.fixture
def risk_repository() -> AsyncMock:
    """Answer live settings and EUR spot valuation with fresh evidence."""
    repo = AsyncMock(spec=Repository)
    repo.get_active_setting_value.side_effect = lambda key: (LIVE_NOTIONAL_DEFAULTS[key], False)
    repo.get_active_instrument_valuation_metadata.return_value = {
        "exchange": "kraken",
        "base": "BTC",
        "quote": "EUR",
        "spec": None,
    }
    repo.get_active_latest_1m_candle_price.return_value = _mark()
    repo.get_instrument_spec.return_value = {"lot_size": 0.00000001}
    repo.get_active_usd_fx_candle_candidates.return_value = []
    session = repo.session.return_value.__aenter__.return_value
    session.execute = AsyncMock(return_value=MagicMock(all=MagicMock(return_value=[])))
    session.scalars = AsyncMock(
        return_value=MagicMock(all=MagicMock(return_value=[live_halt_row(latched=False)]))
    )
    return repo


async def test_live_limit_boundary_after_lot_rounding(risk_repository: AsyncMock) -> None:
    """Exactly EUR 25 passes and one price tick above it is refused.

    Given: A buy or sell size with a fractional lot.
    When: Admission values the lot-rounded size at or above the cap.
    Then: Exactly EUR 25 passes and one price tick above fails.
    """
    quantity = _snap_live_quantity(Decimal("0.001000009"), Decimal("0.00000001"))
    terms = replace(_LIMIT, quantity=quantity)
    await require_live_order_notional(risk_repository, terms)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, replace(terms, price=Decimal("25000.1")))
    risk_repository.get_active_latest_1m_candle_price.assert_not_awaited()
    risk_repository.get_active_usd_fx_candle_candidates.assert_not_awaited()


async def test_marketable_sell_limit_uses_buffered_mark(risk_repository: AsyncMock) -> None:
    """Keep the PR1 order cap from relying on a sale's minimum execution price.

    Given: Half a unit with a 50 EUR limit and a 100 EUR mark.
    When: Those terms are checked as a buy and as a sell under the 25 EUR cap.
    Then: The buy fits and the sell refuses because the bound is 50.5 EUR.
    """
    risk_repository.get_active_latest_1m_candle_price.return_value = _mark(100)
    limit = replace(_LIMIT, quantity=Decimal("0.5"), price=Decimal(50))
    assert await require_live_order_notional(risk_repository, limit) == Decimal(25)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, replace(limit, side="sell"))


async def test_marketable_sell_limit_buffer_alone_crosses_cap(risk_repository: AsyncMock) -> None:
    """Require the sell-limit buffer when the unbuffered mark exactly fits the cap.

    Given: A quarter unit limited at EUR 50 against a fresh EUR 100 mark.
    When: The EUR 25 order cap is checked with zero and with the default buffer.
    Then: The raw mark fits and the default buffer produces a refusal at EUR 25.25.
    """
    risk_repository.get_active_latest_1m_candle_price.return_value = _mark(100)
    terms = replace(_LIMIT, quantity=Decimal("0.25"), price=Decimal(50), side="sell")
    unbuffered = LIVE_NOTIONAL_DEFAULTS | {LIVE_MARKET_ORDER_NOTIONAL_BUFFER: "0"}
    risk_repository.get_active_setting_value.side_effect = lambda key: (unbuffered[key], False)
    assert await require_live_order_notional(risk_repository, terms) == Decimal(25)
    risk_repository.get_active_setting_value.side_effect = lambda key: (
        LIVE_NOTIONAL_DEFAULTS[key],
        False,
    )
    assert await current_live_notional_eur(risk_repository, terms) == Decimal("25.25")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, terms)


@pytest.mark.parametrize(
    ("quantity", "spec"),
    [
        (None, {"lot_size": 0.0001}),
        (Decimal("0.001"), None),
        (Decimal("0.001"), {"lot_size": 0}),
        (Decimal("0.00001"), {"lot_size": 0.0001}),
        (Decimal("1.234567890123456789"), {"lot_size": 1e-18}),
    ],
)
async def test_live_rounding_refuses_unproven_amount(
    risk_repository: AsyncMock, quantity: Decimal | None, spec: object
) -> None:
    """Require a positive lot-rounded quantity that survives durable serialization.

    Given: Missing lot evidence, an invalid quantity, dust, or float rounding.
    When: Live admission prepares execution quantity.
    Then: The shared notional refusal prevents intent from being written.
    """
    risk_repository.get_instrument_spec.return_value = spec
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await executable_live_quantity(risk_repository, replace(_LIMIT, quantity=quantity))


async def test_live_market_buffer_and_paper_exemption(risk_repository: AsyncMock) -> None:
    """Use the buffer for live market orders and bypass all evidence reads for paper.

    Given: A market order at EUR 25 before buffering.
    When: The same terms reach paper and live admission.
    Then: Paper bypasses the policy and live admission includes the buffer.
    """
    terms = replace(_LIMIT, order_type="market", price=None)
    await require_live_order_notional(risk_repository, replace(terms, exchange="paper"))
    risk_repository.get_active_setting_value.assert_not_awaited()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, terms)
    await require_live_order_notional(risk_repository, replace(terms, quantity=Decimal("0.00099")))


@pytest.mark.parametrize("candle", [None, _mark(age=timedelta(minutes=7)), _mark(0)])
async def test_live_market_refuses_unusable_mark(
    risk_repository: AsyncMock, candle: ActiveCandlePriceRow | None
) -> None:
    """Missing, stale, and invalid marks cannot price a live market order.

    Given: A missing, stale, or invalid one-minute mark.
    When: A live market order needs a quote.
    Then: Admission has no usable notional bound and refuses the order.
    """
    risk_repository.get_active_latest_1m_candle_price.return_value = candle
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, replace(_LIMIT, order_type="market"))


async def test_covered_limit_valuation_keeps_buffer_and_fresh_fx(
    risk_repository: AsyncMock,
) -> None:
    """Keep the age exception local to the sell limit's instrument mark.

    Given: A stale EUR 24.80 mark above the limit, then stale FX and an invalid mark.
    When: Valuing a fully covered sale after an exemption.
    Then: The reservation retains the buffer, while markets, stale FX and bad marks fail.
    """
    terms = replace(_LIMIT, side="sell", price=Decimal(24000))
    age = timedelta(minutes=10)
    risk_repository.get_active_latest_1m_candle_price.return_value = _mark(24800, age)
    assert await current_live_notional_eur(
        risk_repository, terms, covered_limit_exit=True
    ) == Decimal("25.048")
    market = replace(terms, order_type="market", price=None)
    with pytest.raises(ValueError, match="stale"):
        await current_live_notional_eur(risk_repository, market, covered_limit_exit=True)
    risk_repository.get_active_instrument_valuation_metadata.return_value["quote"] = "USD"
    risk_repository.get_active_usd_fx_candle_candidates.return_value = [
        _fx("USD", "EUR", 1, age=age)
    ]
    with pytest.raises(ValueError, match="FX"):
        await current_live_notional_eur(risk_repository, terms, covered_limit_exit=True)
    risk_repository.get_active_latest_1m_candle_price.return_value = _mark(0, age)
    with pytest.raises(ValueError, match="invalid"):
        await current_live_notional_eur(risk_repository, terms, covered_limit_exit=True)


async def test_live_usd_converts_both_orientations_conservatively(
    risk_repository: AsyncMock,
) -> None:
    """A USD-quoted limit uses the highest fresh EUR-per-USD rate.

    Given: Fresh rates in both USD/EUR orientations and older or unrelated rates.
    When: A USD limit is admitted around the EUR cap.
    Then: The highest fresh normalized conversion controls the result.
    """
    risk_repository.get_active_instrument_valuation_metadata.return_value["quote"] = "USD"
    risk_repository.get_active_usd_fx_candle_candidates.return_value = [
        _fx("USD", "GBP", 10),
        _fx("USD", "EUR", 10, age=timedelta(minutes=8)),
        _fx("USD", "EUR", 0.79),
        _fx("EUR", "USD", 1.25),
    ]
    terms = replace(_LIMIT, price=Decimal("31250"))
    await require_live_order_notional(risk_repository, terms)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(
            risk_repository, replace(terms, price=Decimal("31250.01"))
        )


async def test_live_usd_inverse_fx_admits_exact_eur_cap(risk_repository: AsyncMock) -> None:
    """Convert USD directly using the validated inverse FX price.

    Given: USD 27.50 of order notional and a USD-per-EUR price of 1.10.
    When: The gate divides the amount by the FX price.
    Then: The exact EUR 25 value passes despite the repeating reciprocal.
    """
    risk_repository.get_active_instrument_valuation_metadata.return_value["quote"] = "USD"
    risk_repository.get_active_usd_fx_candle_candidates.return_value = [_fx("EUR", "USD", 1.1)]
    await require_live_order_notional(risk_repository, replace(_LIMIT, price=Decimal("27500")))


@pytest.mark.parametrize("rows", [[], [_fx("USD", "EUR", 0.8, age=timedelta(minutes=8))]])
async def test_live_usd_refuses_missing_or_stale_fx(
    risk_repository: AsyncMock, rows: list[UsdFxCandleCandidateRow]
) -> None:
    """USD orders require a fresh conversion even when a limit price is present.

    Given: Missing or stale FX for a USD-quoted instrument.
    When: A live limit order reaches the guard.
    Then: The order cannot use an assumed USD/EUR rate.
    """
    risk_repository.get_active_instrument_valuation_metadata.return_value["quote"] = "USD"
    risk_repository.get_active_usd_fx_candle_candidates.return_value = rows
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, _LIMIT)


@pytest.mark.parametrize(
    "terms",
    [
        replace(_LIMIT, quantity=None),
        replace(_LIMIT, instrument_public_id=None),
        replace(_LIMIT, exchange="walutomat"),
        replace(_LIMIT, price=None),
        replace(_LIMIT, order_type="stop"),
    ],
)
async def test_live_refuses_unproven_terms(
    risk_repository: AsyncMock, terms: LiveOrderTerms
) -> None:
    """Evidence must bind the venue and executable sizing to a supported order type.

    Given: Terms without a matching identity, quantity, or supported price.
    When: A live order reaches admission.
    Then: The order is refused before intent is inserted.
    """
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, terms)


@pytest.mark.parametrize("metadata", [None, {"exchange": "kraken", "quote": "PLN"}])
async def test_live_refuses_unproven_currency(risk_repository: AsyncMock, metadata: object) -> None:
    """Absent and unsupported quote definitions block live admission.

    Given: Missing metadata or an unsupported quote currency.
    When: A live order reaches admission.
    Then: The guard refuses its unproven EUR conversion.
    """
    risk_repository.get_active_instrument_valuation_metadata.return_value = metadata
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, _LIMIT)


@pytest.mark.parametrize("value", [None, ("NaN", False)])
async def test_live_refuses_absent_or_invalid_policy(
    risk_repository: AsyncMock, value: object
) -> None:
    """Settings failures have no permissive runtime fallback.

    Given: A missing or non-finite cap setting.
    When: An otherwise admissible order reaches the guard.
    Then: Admission refuses to use an implicit fallback.
    """
    risk_repository.get_active_setting_value.side_effect = None
    risk_repository.get_active_setting_value.return_value = value
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await require_live_order_notional(risk_repository, _LIMIT)


@pytest.mark.parametrize("caps", [None, _NULL_CAPS])
def test_live_requires_a_configured_submit_cap(caps: UserTradingCapsRow | None) -> None:
    """A missing row and a row with only cancel caps are both refused.

    Given: No row or a row with every submit field null.
    When: A principal's row is checked for live admission.
    Then: The guard emits the missing-caps reason.
    """
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAPS_ROW_REQUIRED):
        require_live_submit_caps(caps)


def test_live_accepts_one_configured_submit_cap() -> None:
    """Each of the three submit controls can establish a configured row.

    Given: Rows with each of the submit caps configured individually.
    When: A principal's row is checked for live admission.
    Then: Each row meets the configured submit cap requirement.
    """
    require_live_submit_caps({**_NULL_CAPS, "max_open_orders": 1})
    require_live_submit_caps({**_NULL_CAPS, "max_order_quantity_per_instrument": {"btc": 0.01}})
    require_live_submit_caps({**_NULL_CAPS, "max_daily_notional_usd": 25.0})


@pytest.mark.parametrize(
    ("key", "raw"),
    [
        (LIVE_MAX_ORDER_NOTIONAL_EUR, "true"),
        (LIVE_MAX_ORDER_NOTIONAL_EUR, "0"),
        (LIVE_MAX_ORDER_NOTIONAL_EUR, "Infinity"),
        (LIVE_MARKET_ORDER_NOTIONAL_BUFFER, "-0.01"),
    ],
)
def test_invalid_live_setting(key: str, raw: str) -> None:
    """Reject malformed or nonpermitted risk settings.

    Given: Malformed, non-finite, zero, or negative policy values.
    When: The risk setting is parsed.
    Then: Invalid values are refused under the key's policy.
    """
    with pytest.raises(ValueError, match=key):
        parse_live_risk_setting(key, raw)


def test_zero_buffer_is_valid() -> None:
    """Allow an explicit zero market buffer.

    Given: An explicit decimal zero market buffer.
    When: The setting is validated.
    Then: Zero is accepted as a nonnegative buffer.
    """
    assert parse_live_risk_setting(LIVE_MARKET_ORDER_NOTIONAL_BUFFER, "0") == 0


def _strategy_submit() -> TradeCommandSubmission:
    """Build the live strategy terms at the unbuffered EUR 25 boundary."""
    return TradeCommandSubmission(
        user_public_id=None,
        operator_public_id="operator",
        wallet_public_id="wallet",
        instrument_public_id="btc",
        command_type="submit",
        side="sell",
        order_type="market",
        quantity=Decimal("0.001"),
        price=None,
        source_surface="strategy",
        idempotency_key=None,
        execution_exchange="kraken",
    )


@pytest.mark.parametrize(
    ("citation", "has_enforcer"),
    [(None, True), ("019be5fa-5fda-7000-8000-0000000000a5", True), (None, False)],
    ids=["service", "review", "no-enforcer"],
)
async def test_live_strategy_caps_both_principals(
    risk_repository: AsyncMock, citation: str | None, has_enforcer: bool
) -> None:
    """Block strategy inserts through either attribution arm before writing intent.

    Given: A live strategy with an approved AI citation, service attribution, or no enforcer.
    When: The market order exceeds the EUR cap.
    Then: None of these routes inserts a command.
    """
    risk_repository.get_user_trading_caps.return_value = {**_NULL_CAPS, "max_open_orders": 2}
    risk_repository.get_ai_review.return_value = {
        "status": "resolved_approved",
        "wallet_public_id": "wallet",
        "user_public_id": "person",
    }
    engine = TradingEngineService(
        "BTC-EUR",
        execution_socket=MagicMock(),
        exchange=ExchangeEnum.KRAKEN,
        repository=risk_repository,
        caps_enforcer=(
            TradingCapsEnforcer(risk_repository, USDConverter(risk_repository))
            if has_enforcer
            else None
        ),
    )
    with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await engine._insert_strategy_trade_command(
            _strategy_submit(),
            {"exchange": "kraken"},
            ai_review_public_id=citation,
            ai_review_dispatch_version=None,
        )
    risk_repository.insert_trade_command.assert_not_awaited()


@pytest.mark.parametrize("guard_user", [True, False])
async def test_live_guard_refuses_missing_attribution_or_venue(
    risk_repository: AsyncMock, guard_user: bool
) -> None:
    """Require the admission context explicitly.

    Given: A submission missing its user identity or resolved live venue.
    When: The corresponding caps enforcer guard opens.
    Then: The caller receives a stable refusal and no write permission.
    """
    guard = TradingCapsEnforcer(risk_repository, USDConverter(risk_repository))
    submission = _strategy_submit()
    if guard_user:
        context = guard.guard(submission)
        reason = LIVE_CAPS_ROW_REQUIRED
    else:
        context = guard.guard_service_principal(replace(submission, execution_exchange=None))
        reason = LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    with pytest.raises(CapsViolationError, match=reason):
        async with context:
            pytest.fail("Guard admitted a submission with missing context")


@pytest.mark.parametrize("surface", ["rest", "mcp", "strategy"])
async def test_live_guards_share_latch_refusal(risk_repository: AsyncMock, surface: str) -> None:
    """Apply the same live latch refusal to user and service principal submissions.

    Given: A stored latch and a live buy with no position reduction evidence.
    When: REST, MCP, or a strategy asks for admission.
    Then: The common caps guard returns the stable latch code.
    """
    session = risk_repository.session.return_value.__aenter__.return_value
    session.scalars.return_value.all.side_effect = [[live_halt_row(latched=True)], []]
    session.execute = AsyncMock(return_value=MagicMock(all=MagicMock(return_value=[])))
    risk_repository.get_user_trading_caps.return_value = {**_NULL_CAPS, "max_open_orders": 2}
    guard = TradingCapsEnforcer(risk_repository, USDConverter(risk_repository))
    submission = replace(
        _strategy_submit(), side="buy", source_surface=surface, user_public_id="person"
    )
    context = (
        guard.guard_service_principal(submission)
        if surface == "strategy"
        else guard.guard(submission)
    )
    with pytest.raises(CapsViolationError, match=LIVE_HALT_LATCHED):
        async with context:
            pytest.fail("Latched guard admitted a live buy")


@pytest.mark.parametrize("price", [25_000.0, 25_001.0])
async def test_plan_child_caps_executable_limit_and_persists_creator(
    risk_repository: AsyncMock, price: float
) -> None:
    """A child uses its own limit terms and the plan creator's caps.

    Given: A live child with current creator caps and its own limit terms.
    When: The child is emitted at or above the wallet cap.
    Then: The command is either refused or stored with its creator.
    """
    repo = risk_repository
    repo.get_user_trading_caps.return_value = {**_NULL_CAPS, "max_open_orders": 2}
    repo.get_active_latest_1m_candle_price.return_value = _mark(24000)
    repo.get_instrument_public_id_by_symbol.return_value = "btc"
    repo.count_user_open_commands.return_value = 0
    repo.resolve_source_instrument_public_id.return_value = {
        "valuation_public_id": "btc",
        "is_paper": False,
        "mapped": False,
    }
    pricing = MagicMock(spec=USDConverter)
    pricing.to_usd.return_value = Decimal("25")
    service = PlanExecutorService(caps_enforcer=TradingCapsEnforcer(repo, pricing))
    service.repository = repo
    plan = MagicMock()
    plan.get.side_effect = {
        "created_by_user_id": "person",
        "instrument_public_id": "plan-instrument",
    }.get
    row = TradeCommandInsertRow(
        exchange="kraken",
        instrument="BTC-EUR",
        command_type="create",
        order_type="limit",
        quantity=0.001000009,
        price=price,
        side="sell",
    )
    if price > 25_000:
        with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
            await service._emit_trade_command(row, plan=plan)
        repo.insert_trade_command.assert_not_awaited()
    else:
        await service._emit_trade_command(row, plan=plan)
        repo.insert_trade_command.assert_awaited_once()
        assert row["user_public_id"] == "person"
        assert row["quantity"] == 0.001
