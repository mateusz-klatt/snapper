"""Tests for backtest fill simulation model."""

from datetime import UTC
from datetime import datetime

import pytest

from snapper.application.backtest.fill_model import MarketFillRequest
from snapper.application.backtest.fill_model import execute_market_fill
from snapper.application.backtest.fill_model import simulate_market_fill
from snapper.application.portfolio.models import PortfolioTracker

NOW = datetime(2026, 4, 13, tzinfo=UTC)


class TestSimulateMarketFill:
    """Tests for simulate_market_fill function."""

    def test_buy_at_close_price(self) -> None:
        """Buy uses close price, strength=1 invests full cash."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=50_000.0,
            fill_at=NOW,
            portfolio=portfolio,
            signal_strength=1.0,
        )
        assert fill is not None
        assert fill.side == "buy"
        assert fill.price == pytest.approx(50_000.0)
        assert fill.size == pytest.approx(0.2)
        assert fill.fee == pytest.approx(0.0)
        assert fill.exchange == "kraken"
        assert fill.instrument == "BTC-USD"
        assert fill.fee_currency == "USD"

    def test_buy_with_slippage(self) -> None:
        """Buy applies positive slippage (worse fill)."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=50_000.0,
            fill_at=NOW,
            portfolio=portfolio,
            slippage_bps=10.0,
            signal_strength=1.0,
        )
        assert fill is not None
        expected_price = 50_000.0 * (1.0 + 10.0 / 10_000)
        assert fill.price == pytest.approx(expected_price)

    def test_sell_with_slippage(self) -> None:
        """Sell applies negative slippage (worse fill)."""
        portfolio = PortfolioTracker(cash=0.0)
        portfolio.update_fill("BTC-USD", "buy", 0.2, 50_000.0, 0.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="sell",
            close_price=55_000.0,
            fill_at=NOW,
            portfolio=portfolio,
            slippage_bps=10.0,
        )
        assert fill is not None
        expected_price = 55_000.0 * (1.0 - 10.0 / 10_000)
        assert fill.price == pytest.approx(expected_price)

    def test_buy_with_commission(self) -> None:
        """Commission deducted from fill."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=50_000.0,
            fill_at=NOW,
            portfolio=portfolio,
            commission_bps=10.0,
            signal_strength=1.0,
        )
        assert fill is not None
        expected_fee = fill.size * fill.price * 10.0 / 10_000
        assert fill.fee == pytest.approx(expected_fee)
        assert portfolio.cash >= 0, "Cash must not go negative after commissioned buy"

    def test_sell_flattens_position(self) -> None:
        """Sell uses full position quantity (flatten to zero)."""
        portfolio = PortfolioTracker(cash=0.0)
        portfolio.update_fill("BTC-USD", "buy", 0.5, 40_000.0, 0.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="sell",
            close_price=45_000.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is not None
        assert fill.size == pytest.approx(0.5)
        assert fill.side == "sell"

    def test_sell_captures_pnl(self) -> None:
        """Sell fill captures per-fill realized PnL."""
        portfolio = PortfolioTracker(cash=0.0)
        portfolio.update_fill("BTC-USD", "buy", 1.0, 100.0, 0.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="sell",
            close_price=120.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is not None
        assert fill.pnl == pytest.approx(20.0)

    def test_buy_pnl_is_none(self) -> None:
        """Entry buy has no realized PnL (None)."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is not None
        assert fill.pnl is None

    def test_breakeven_sell_has_zero_pnl(self) -> None:
        """Sell at entry price produces pnl=0.0, not None."""
        portfolio = PortfolioTracker(cash=0.0)
        portfolio.update_fill("BTC-USD", "buy", 1.0, 100.0, 0.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="sell",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is not None
        assert fill.pnl is not None
        assert fill.pnl == pytest.approx(0.0)

    def test_zero_close_price_returns_none(self) -> None:
        """Zero close price returns None (cannot fill)."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=0.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is None

    def test_negative_close_price_returns_none(self) -> None:
        """Negative close price returns None."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=-100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is None

    def test_zero_strength_returns_none(self) -> None:
        """Zero signal strength returns None (no allocation)."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
            signal_strength=0.0,
        )
        assert fill is None

    def test_sell_no_position_returns_none(self) -> None:
        """Sell with no position returns None."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="sell",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is None

    def test_half_strength_buy(self) -> None:
        """Signal strength 0.5 invests half the cash."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
            signal_strength=0.5,
        )
        assert fill is not None
        assert fill.size == pytest.approx(50.0)

    def test_default_strength_is_one(self) -> None:
        """No signal_strength defaults to 1.0 (full cash)."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is not None
        assert fill.size == pytest.approx(100.0)

    def test_signal_metadata_preserved(self) -> None:
        """Signal reason and strength are preserved in fill."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
            signal_strength=0.8,
            signal_reason="macd_cross",
        )
        assert fill is not None
        assert fill.signal_reason == "macd_cross"
        assert fill.signal_strength == pytest.approx(0.8)

    def test_zero_cash_buy_returns_none(self) -> None:
        """Buy with zero cash returns None."""
        portfolio = PortfolioTracker(cash=0.0)
        fill = simulate_market_fill(
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            close_price=100.0,
            fill_at=NOW,
            portfolio=portfolio,
        )
        assert fill is None


class TestExecuteMarketFillShorting:
    """Tests for opt-in 1x-collateralized short execution."""

    def test_short_entry_from_flat_with_slippage_and_commission(self) -> None:
        """Allow short entry from flat when allow_short is enabled."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                slippage_bps=10.0,
                commission_bps=10.0,
                signal_strength=1.0,
                signal_reason="orb_short",
            ),
            portfolio,
            allow_short=True,
        )
        assert fill is not None
        expected_price = 100.0 * (1.0 - 10.0 / 10_000)
        fee_rate = 10.0 / 10_000
        expected_size = 10_000.0 / (expected_price * (1.0 + fee_rate))
        assert fill.side == "sell"
        assert fill.price == pytest.approx(expected_price)
        assert fill.size == pytest.approx(expected_size)
        assert fill.pnl is None
        assert fill.signal_reason == "orb_short"
        assert portfolio.position_qty("BTC-USD-PERP") == pytest.approx(-expected_size)

    def test_repeat_sell_while_fully_short_is_rejected(self) -> None:
        """Short-sale proceeds must not fund additional leverage."""
        portfolio = PortfolioTracker(cash=10_000.0)
        first = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        second = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        assert first is not None
        assert second is None

    def test_scaled_short_and_cover_realize_exact_net_pnl(self) -> None:
        """Half short plus full follow-up caps total exposure at 1x and covers net of fees."""
        portfolio = PortfolioTracker(cash=10_000.0)
        first = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=0.5,
            ),
            portfolio,
            allow_short=True,
        )
        second = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        third = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        assert first is not None
        assert second is not None
        assert third is None
        cover = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="buy",
                close_price=90.0,
                fill_at=NOW,
                commission_bps=10.0,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        assert cover is not None
        assert cover.side == "buy"
        assert cover.pnl is not None
        assert portfolio.position_qty("BTC-USD-PERP") == pytest.approx(0.0)
        assert portfolio.cash == pytest.approx(10_000.0 + cover.pnl)

    def test_cross_instrument_short_collateral_uses_latest_closes_and_fallback(self) -> None:
        """Reserve collateral for other open shorts using marks or average-price fallback."""
        portfolio = PortfolioTracker(cash=10_000.0)
        portfolio.update_fill("BTC-USD-PERP", "sell", 30.0, 100.0, 0.0)
        portfolio.update_fill("SOL-USD-PERP", "buy", 1.0, 50.0, 0.0)
        with_marks = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="ETH-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                signal_strength=1.0,
                latest_closes={"BTC-USD-PERP": 120.0},
            ),
            portfolio,
            allow_short=True,
        )
        assert with_marks is not None
        expected_with_marks = (portfolio.cash - with_marks.size * 100.0) - 2.0 * (30.0 * 120.0)
        assert with_marks.size * 100.0 == pytest.approx(expected_with_marks)

        portfolio_fallback = PortfolioTracker(cash=10_000.0)
        portfolio_fallback.update_fill("BTC-USD-PERP", "sell", 30.0, 100.0, 0.0)
        without_marks = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="ETH-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                signal_strength=1.0,
                latest_closes=None,
            ),
            portfolio_fallback,
            allow_short=True,
        )
        assert without_marks is not None
        assert without_marks.size == pytest.approx(70.0)

    def test_sell_while_long_closes_without_flipping(self) -> None:
        """Positive-strength SELL while long closes the long without opening a short."""
        portfolio = PortfolioTracker(cash=0.0)
        portfolio.update_fill("BTC-USD-PERP", "buy", 2.0, 100.0, 0.0)
        fill = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=110.0,
                fill_at=NOW,
                signal_strength=1.0,
            ),
            portfolio,
            allow_short=True,
        )
        assert fill is not None
        assert fill.side == "sell"
        assert fill.size == pytest.approx(2.0)
        assert fill.pnl == pytest.approx(20.0)
        assert portfolio.position_qty("BTC-USD-PERP") == pytest.approx(0.0)

    def test_invalid_strength_or_price_returns_none(self) -> None:
        """Reject non-positive close prices and negative signal strengths."""
        portfolio = PortfolioTracker(cash=10_000.0)
        assert (
            execute_market_fill(
                MarketFillRequest(
                    exchange="kraken_futures",
                    instrument="BTC-USD-PERP",
                    side="sell",
                    close_price=0.0,
                    fill_at=NOW,
                    signal_strength=1.0,
                ),
                portfolio,
                allow_short=True,
            )
            is None
        )
        assert (
            execute_market_fill(
                MarketFillRequest(
                    exchange="kraken_futures",
                    instrument="BTC-USD-PERP",
                    side="sell",
                    close_price=100.0,
                    fill_at=NOW,
                    signal_strength=-0.5,
                ),
                portfolio,
                allow_short=True,
            )
            is None
        )

    def test_strength_above_one_clamps_to_one_x_short(self) -> None:
        """Signal strength above 1.0 cannot exceed 1x unencumbered capital."""
        portfolio = PortfolioTracker(cash=10_000.0)
        fill = execute_market_fill(
            MarketFillRequest(
                exchange="kraken_futures",
                instrument="BTC-USD-PERP",
                side="sell",
                close_price=100.0,
                fill_at=NOW,
                signal_strength=2.5,
            ),
            portfolio,
            allow_short=True,
        )
        assert fill is not None
        assert fill.size == pytest.approx(100.0)
