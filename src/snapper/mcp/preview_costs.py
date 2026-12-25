"""What a previewed paper order would cost, from the sources that a real one uses."""

from snapper.application.pricing.usd_converter import ReferencePrice
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.config.settings import get_bootstrap_settings
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.infrastructure.exchanges.paper_fees import paper_fee_terms


async def _estimated_fee(
    repo: Repository, instrument: str, quantity: float, price: float
) -> JsonObject | None:
    """Estimate the fee with the rate and the currency of the paper exchange."""
    terms = await paper_fee_terms(repo, None, instrument)
    rate = get_bootstrap_settings().paper_fee_rate(terms.venue)
    if not rate:
        return {"amount": 0.0, "currency": None, "rate": rate, "price": price}
    fee = terms.fee_of(instrument, quantity * price, rate)
    if fee is None:
        return None
    return {"amount": fee.quantity, "currency": fee.asset, "rate": rate, "price": price}


def _described(reference: ReferencePrice | None) -> JsonObject | None:
    """Name the price, its currency, its venue and its time."""
    if reference is None:
        return None
    return {
        "price": float(reference.price),
        "currency": reference.currency,
        "exchange": reference.exchange,
        "observed_at": reference.observed_at.isoformat(),
    }


async def preview_costs(
    repo: Repository,
    enforcer: TradingCapsEnforcer,
    submission: TradeCommandSubmission,
    instrument: str,
) -> JsonObject:
    """Describe the market price and the fee of a paper order. This only reads.

    The paper exchange fills an order with a price at that price, and any other
    order at the market. The fee is estimated in the same way.

    Args:
        repo: Repository of the call.
        enforcer: Enforcer whose price source also values the order.
        submission: Checked order.
        instrument: Native symbol of the order.

    Returns:
        ``reference_price`` and ``estimated_fee``, each None when it is unknown, and
        ``market_price_missing``. That is true for an order without a price of its
        own when the market has none either. The paper exchange accepts such an
        order and then cancels it without a fill.
    """
    reference = await enforcer.reference_price(submission)
    price = submission.price
    if price is None and reference is not None:
        price = reference.price
    fee = None
    if price is not None and submission.quantity is not None:
        fee = await _estimated_fee(repo, instrument, float(submission.quantity), float(price))
    return {
        "reference_price": _described(reference),
        "estimated_fee": fee,
        "market_price_missing": price is None,
    }
