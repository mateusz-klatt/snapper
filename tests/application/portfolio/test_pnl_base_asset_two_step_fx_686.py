"""Instrument-anchored two-step base-asset FX conversion tests for issue #686.

Verifies exact and carried valuation when fees or accruals are denominated in
an instrument's own base asset without a direct pinned ``BASE -> valuation_ccy``
FX plane, across both in-memory service fakes and real SQLite repository reads.
"""

import json
import math
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import cast
from uuid import NAMESPACE_URL
from uuid import uuid5

import pytest

from snapper.application.portfolio import pnl_engine_options
from snapper.application.portfolio.fx_rates import FxCarryBook
from snapper.application.portfolio.fx_rates import FxPairKey
from snapper.application.portfolio.fx_rates import FxRateKey
from snapper.application.portfolio.fx_rates import FxVenueMap
from snapper.application.portfolio.fx_rates import currency_pair_key
from snapper.application.portfolio.fx_rates import exact_fx_book
from snapper.application.portfolio.pnl_base_asset_conversion import BaseAssetAnchorLoadRequest
from snapper.application.portfolio.pnl_base_asset_conversion import FlowAmountInput
from snapper.application.portfolio.pnl_base_asset_conversion import FlowConversionContext
from snapper.application.portfolio.pnl_base_asset_conversion import InstrumentBaseAnchor
from snapper.application.portfolio.pnl_base_asset_conversion import UnresolvedBaseAssetRequest
from snapper.application.portfolio.pnl_base_asset_conversion import (
    _fold_instrument_candles_to_rates,
)
from snapper.application.portfolio.pnl_base_asset_conversion import convert_flow_amount
from snapper.application.portfolio.pnl_base_asset_conversion import load_base_asset_anchor_books
from snapper.application.portfolio.pnl_base_asset_conversion import resolved_leg2_fx_requirements
from snapper.application.portfolio.pnl_base_asset_conversion import unresolved_base_asset_minutes
from snapper.application.portfolio.pnl_carry import CARRY_ANCHOR_LIMIT
from snapper.application.portfolio.pnl_engine_options import PnlEngineOptions
from snapper.application.portfolio.pnl_fx_diagnostics import observe_pnl_fx_diagnostics
from snapper.application.portfolio.pnl_fx_diagnostics import pnl_fx_diagnostics_text
from snapper.application.portfolio.pnl_opening_checkpoint_capture import PnlCheckpointCaptureRequest
from snapper.application.portfolio.pnl_timeline import PnlCarriedInput
from snapper.application.portfolio.pnl_timeline_service import PNL_SAMPLE_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PnlFxRateSource
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayOptions
from snapper.application.portfolio.pnl_timeline_service import _execution_manifest_digest
from snapper.application.portfolio.pnl_timeline_service import _record_anchor_rate_source
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.core.json_types import JsonObject
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AccrualLedger
from snapper.data.models import Candle
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import PortfolioPnlPoint
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.pnl_correction_state import PnlCorrectionKey
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PnlTimelineFillWitnessCut
from tests.application.portfolio.test_pnl_opening_checkpoint_capture import _CaptureRepo
from tests.application.portfolio.test_pnl_timeline_service import _I1
from tests.application.portfolio.test_pnl_timeline_service import _I2
from tests.application.portfolio.test_pnl_timeline_service import _W1
from tests.application.portfolio.test_pnl_timeline_service import FakeRepo
from tests.application.portfolio.test_pnl_timeline_service import _accrual_row
from tests.application.portfolio.test_pnl_timeline_service import _candle
from tests.application.portfolio.test_pnl_timeline_service import _empty_anchor
from tests.application.portfolio.test_pnl_timeline_service import _exec_row
from tests.application.portfolio.test_pnl_timeline_service import _fx_row
from tests.application.portfolio.test_pnl_timeline_service import _m
from tests.application.portfolio.test_pnl_timeline_service import _ref

_CARRIED_POLICY = PnlSeriesReadPolicy(carry_valuation=True)
_READ_ONLY_POLICY = PnlSeriesReadPolicy(allow_anchor_creation=False)
_CAPTURE_VERSION = "test-capture-686"
_WITNESS = PnlTimelineFillWitnessCut(watermarks={"kraken:spot": 10}, digest="d" * 64)
_MANIFEST = _execution_manifest_digest(())
_SESSION = "00000000-0000-7000-8000-000000000686"


def _uid(label: str) -> str:
    """Derive a deterministic UUID string for real-SQLite test rows."""
    return str(uuid5(NAMESPACE_URL, f"snapper-test:issue-686:{label}"))


class _WindowedCandleFakeRepo(_CaptureRepo):
    """Capture-capable FakeRepo enforcing inclusive ``[start, end]`` candle bounds."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        """Delegate directly to ``FakeRepo`` while retaining ``_CaptureRepo`` helpers."""
        FakeRepo.__init__(self, *args, **kwargs)
        self.calls = []
        self.lineage_scopes = []

    async def get_pnl_timeline_candles(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return only finalized candles whose ``open_at`` falls inside ``[start, end]``."""
        rows = await super().get_pnl_timeline_candles(refs, start, end, as_of)
        return [row for row in rows if start <= row["open_at"] <= end]


class _StaticFxEvidence:
    """Minimal FX evidence lookup stub for direct unit tests."""

    def __init__(
        self,
        book: FxCarryBook,
        venues: FxVenueMap,
        observed_pairs: frozenset[FxPairKey] = frozenset(),
    ) -> None:
        """Store one fixed FX book, venue map, and optional observed direct pairs."""
        self._book = book
        self._venues = venues
        self._observed_pairs = observed_pairs

    @property
    def book(self) -> FxCarryBook:
        """Return the configured FX carry book."""
        return self._book

    @property
    def observed_direct_pairs(self) -> frozenset[FxPairKey]:
        """Return configured observed direct currency pairs."""
        return self._observed_pairs

    def venues_at(self, instrument_public_id: str, minute: datetime) -> FxVenueMap:
        """Return the constant pinned venue map for any instrument and minute."""
        del instrument_public_id, minute
        return self._venues


def _btc_eur_ref(instrument_public_id: str = _I1) -> InstrumentSymbolRefRow:
    """Build a proven ``BTC-EUR`` symbol reference on Kraken."""
    return _ref(
        instrument_public_id,
        native_symbol="BTC-EUR",
        exchange="kraken",
        base="BTC",
        quote="EUR",
    )


def _eth_eur_ref(instrument_public_id: str = _I2) -> InstrumentSymbolRefRow:
    """Build a proven ``ETH-EUR`` symbol reference on Kraken."""
    return _ref(
        instrument_public_id,
        native_symbol="ETH-EUR",
        exchange="kraken",
        base="ETH",
        quote="EUR",
    )


def _round_trip_repo() -> _WindowedCandleFakeRepo:
    """Construct the exact issue #686 synthetic round-trip fixture."""
    executions = [
        _exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.01, "BTC", exchange="kraken"),
        _exec_row(_I1, 2, 2, "sell", 0.99, 200.0, 1.584, "EUR", exchange="kraken"),
    ]
    candles = [
        _candle(_m(0), 100.0, _I1),
        _candle(_m(1), 200.0, _I1),
        _candle(_m(2), 200.0, _I1),
    ]
    fx_rows = [
        _fx_row("BTC", "USD", 1, 105.0, exchange="kraken"),
        _fx_row("BTC", "USD", 2, 210.0, exchange="kraken"),
        _fx_row("BTC", "USD", 3, 210.0, exchange="kraken"),
        _fx_row("EUR", "USD", 1, 1.05, exchange="kraken"),
        _fx_row("EUR", "USD", 2, 1.05, exchange="kraken"),
        _fx_row("EUR", "USD", 3, 1.05, exchange="kraken"),
        _fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat"),
        _fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat"),
        _fx_row("EUR", "PLN", 3, 4.25, exchange="walutomat"),
    ]
    return _WindowedCandleFakeRepo(
        executions=executions,
        candles=candles,
        refs=[_btc_eur_ref(_I1)],
        fx_rows=fx_rows,
    )


def _first_failure(diagnostics_text: str) -> JsonObject:
    """Parse ``first_failure`` from formatted FX diagnostics output."""
    summary = cast(JsonObject, json.loads(diagnostics_text.removeprefix(" fx_diagnostics=")))
    return cast(JsonObject, summary["first_failure"])


def _sqlite_symbol(
    label: str,
    native_symbol: str,
    base: str,
    quote: str,
    asset_type: str,
) -> Symbol:
    """Build one active ORM ``Symbol`` row for SQLite end-to-end verification."""
    return Symbol(
        public_id=_uid(label),
        native_symbol=native_symbol,
        base=base,
        quote=quote,
        asset_type=asset_type,
        created_at=_m(-10),
        timestamp=_m(-10),
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=1,
    )


def _sqlite_instrument(label: str, symbol_label: str, exchange: str) -> Instrument:
    """Build one active ORM ``Instrument`` row for SQLite end-to-end verification."""
    return Instrument(
        public_id=_uid(label),
        symbol_public_id=_uid(symbol_label),
        exchange=exchange,
        requires_ai_review=False,
        timestamp=_m(-10),
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=1,
    )


def _sqlite_candle(instrument_label: str, minute: int, close: float) -> Candle:
    """Build one finalized 1m ORM ``Candle`` closing at ``_m(minute)``."""
    return Candle(
        instrument_public_id=_uid(instrument_label),
        open_at=_m(minute - 1),
        timeframe="1m",
        open=close,
        high=close,
        low=close,
        close=close,
        volume=1.0,
        source="native",
        complete=True,
        timestamp=_m(minute),
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=minute + 100,
    )


def _sqlite_anchor(wallet_id: str, valuation_ccy: str) -> PortfolioPnlPoint:
    """Build one persisted empty activation anchor row at ``_m(0)``."""
    row = _empty_anchor(wallet_id, "live", valuation_ccy, point_time=_m(0))
    return PortfolioPnlPoint(
        public_id=row["public_id"],
        session_id=row["session_id"],
        sequence_id=row["sequence_id"],
        timestamp=row["timestamp"],
        wallet_public_id=row["wallet_public_id"],
        mode=row["mode"],
        valuation_ccy=row["valuation_ccy"],
        point_time=row["point_time"],
        point_kind=row["point_kind"],
        epoch_public_id=row["epoch_public_id"],
        calc_version=row["calc_version"],
        valuation_status=row["valuation_status"],
        realized_pnl=row["realized_pnl"],
        fee_pnl=row["fee_pnl"],
        accrual_pnl=row["accrual_pnl"],
        unrealized_pnl=row["unrealized_pnl"],
        external_flow_adjustment=row["external_flow_adjustment"],
        cash_usd=row["cash_usd"],
        position_value_usd=row["position_value_usd"],
        drawdown=row["drawdown"],
        mark_source=row["mark_source"],
        mark_time=row["mark_time"],
        watermarks_json=row["watermarks_json"],
        opening_basket_json=row["opening_basket_json"],
        contributions_json=row["contributions_json"],
        known_to=KNOWN_TO_MAX,
    )


def _sqlite_fill_pair(
    wallet_id: str,
    sequence: int,
    minute: int,
    side: str,
    pricing: tuple[float, float, float, str],
) -> tuple[Order, Execution, VenueEvent]:
    """Build one matched Order, Execution, and VenueEvent fill witness on ``BTC-EUR``."""
    size, price, fee, fee_asset = pricing
    order_id = _uid(f"order-{sequence}")
    client_order_id = f"client-686-{sequence}"
    exec_time = _m(minute)
    order = Order(
        public_id=order_id,
        instrument_public_id=_uid("inst-btc-eur"),
        wallet_public_id=wallet_id,
        mode="live",
        client_order_id=client_order_id,
        exchange_order_id=f"ex-ord-{sequence}",
        created_at=_m(-5),
        timestamp=_m(-5),
        side=side,
        order_type="limit",
        price=price,
        size=size,
        status="filled",
        session_id=_SESSION,
        sequence_id=sequence,
        known_to=KNOWN_TO_MAX,
    )
    execution = Execution(
        order_public_id=order_id,
        wallet_public_id=wallet_id,
        operator_public_id=None,
        exchange="kraken",
        mode="live",
        scope_sequence=sequence,
        exec_id=f"exec-686-{sequence}",
        trade_id=f"trade-686-{sequence}",
        side=side,
        status="filled",
        price=price,
        size=size,
        fee=fee,
        fee_asset=fee_asset,
        executed_at=None,
        liquidity_role="maker",
        timestamp=exec_time,
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=sequence,
    )
    event = VenueEvent(
        event_type="fill_observed",
        shard_key="kraken.BTC-EUR.live",
        wallet_public_id=wallet_id,
        command_public_id=None,
        exchange="kraken",
        instrument="BTC-EUR",
        mode="live",
        exchange_order_id=f"ex-ord-{sequence}",
        client_order_id=client_order_id,
        venue_client_id=client_order_id,
        side=side,
        status="filled",
        fill_price=price,
        fill_size=size,
        cum_fill_size=size,
        fee=fee,
        fee_asset=fee_asset,
        exec_id=execution.exec_id,
        trade_id=execution.trade_id,
        received_at=exec_time,
        venue_timestamp=exec_time,
        timestamp=exec_time,
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=sequence,
    )
    return order, execution, event


@pytest.mark.asyncio
async def test_synthetic_round_trip_base_fee_resolves_eur_usd_and_pln_to_the_penny() -> None:
    """Issue #686 synthetic round-trip resolves in EUR, USD, and PLN with exact rate sources.

    Given: A Kraken ``BTC-EUR`` round-trip where the buy charges a ``0.01 BTC``
        base-asset fee, the sell charges ``1.584 EUR``, direct ``BTC-USD``,
        ``EUR-USD``, and ``EUR-PLN`` FX planes exist, and no ``BTC-PLN`` plane
        exists.
    When: ``build_wallet_pnl_series`` reconstructs the same scope in ``EUR``,
        ``USD``, and ``PLN``.
    Then: Every currency publishes ``complete`` points matching exact arithmetic
        to the penny, ``USD`` uses direct ``BTC-USD`` without touching the
        ``BTC-EUR`` Leg-1 anchor, and ``PLN`` discloses both ``BTC -> EUR`` and
        ``EUR -> PLN`` in ``rate_sources``.
    """
    repo = _round_trip_repo()

    eur = await build_wallet_pnl_series(
        cast(Repository, repo), _W1, "live", _m(1), _m(3), "1m", _m(10), "EUR"
    )
    usd = await build_wallet_pnl_series(
        cast(Repository, repo), _W1, "live", _m(1), _m(3), "1m", _m(10), "USD"
    )
    pln = await build_wallet_pnl_series(
        cast(Repository, repo), _W1, "live", _m(1), _m(3), "1m", _m(10), "PLN"
    )

    eur_tip = eur.points[-1]
    assert eur_tip.valuation_status == "complete"
    assert eur_tip.realized_pnl == pytest.approx(99.0)
    assert eur_tip.fee_pnl == pytest.approx(-2.584)
    assert eur_tip.net_pnl == pytest.approx(96.416)
    assert PnlFxRateSource("BTC", "EUR", "BTC", "EUR", "kraken") in eur.rate_sources

    usd_tip = usd.points[-1]
    assert usd_tip.valuation_status == "complete"
    assert usd_tip.realized_pnl == pytest.approx(103.95)
    assert usd_tip.fee_pnl == pytest.approx(-2.7132)
    assert usd_tip.net_pnl == pytest.approx(101.2368)
    assert PnlFxRateSource("BTC", "USD", "BTC", "USD", "kraken") in usd.rate_sources
    assert PnlFxRateSource("BTC", "EUR", "BTC", "EUR", "kraken") not in usd.rate_sources

    pln_tip = pln.points[-1]
    assert pln_tip.valuation_status == "complete"
    assert pln_tip.realized_pnl == pytest.approx(420.75)
    assert pln_tip.fee_pnl == pytest.approx(-10.982)
    assert pln_tip.net_pnl == pytest.approx(409.768)
    assert pln.rate_sources == (
        PnlFxRateSource("BTC", "EUR", "BTC", "EUR", "kraken"),
        PnlFxRateSource("EUR", "PLN", "EUR", "PLN", "walutomat"),
    )


@pytest.mark.asyncio
async def test_accrual_only_crypto_base_asset_resolves_in_pln_and_eur() -> None:
    """Accrual-only crypto instruments resolve base-asset accruals in PLN and EUR.

    Given: A scope with no opening pools and no executions, containing two
        negative ``ETH`` accruals on ``ETH-EUR`` at consecutive minutes and
        finalized ``ETH-EUR`` plus ``EUR-PLN`` candles.
    When: ``build_wallet_pnl_series`` values the scope in ``PLN`` and ``EUR``.
    Then: Both series publish ``complete`` points with exact accrual totals,
        ``PLN`` discloses both ``ETH -> EUR`` and ``EUR -> PLN``, and ``EUR``
        uses Leg-2 identity disclosing only ``ETH -> EUR``.
    """
    repo = _WindowedCandleFakeRepo(
        accruals=[
            _accrual_row(_I2, 2, 0.0002, "ETH"),
            _accrual_row(_I2, 1, 0.0001, "ETH"),
        ],
        candles=[
            _candle(_m(0), 2000.0, _I2),
            _candle(_m(1), 2100.0, _I2),
        ],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[
            _fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat"),
            _fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat"),
        ],
    )

    pln = await build_wallet_pnl_series(
        cast(Repository, repo), _W1, "live", _m(1), _m(2), "1m", _m(10), "PLN"
    )
    eur = await build_wallet_pnl_series(
        cast(Repository, repo), _W1, "live", _m(1), _m(2), "1m", _m(10), "EUR"
    )

    assert [point.valuation_status for point in pln.points] == ["complete", "complete"]
    assert pln.points[0].accrual_pnl == pytest.approx(-0.85)
    assert pln.points[1].accrual_pnl == pytest.approx(-2.635)
    assert pln.points[1].net_pnl == pytest.approx(-2.635)
    assert pln.rate_sources == (
        PnlFxRateSource("ETH", "EUR", "ETH", "EUR", "kraken"),
        PnlFxRateSource("EUR", "PLN", "EUR", "PLN", "walutomat"),
    )

    assert [point.valuation_status for point in eur.points] == ["complete", "complete"]
    assert eur.points[1].accrual_pnl == pytest.approx(-0.62)
    assert eur.rate_sources == (PnlFxRateSource("ETH", "EUR", "ETH", "EUR", "kraken"),)


@pytest.mark.asyncio
async def test_real_sqlite_crypto_base_fee_and_accrual_resolve_in_eur_usd_and_pln(
    tmp_path: Path,
) -> None:
    """Real SQLite repository resolves crypto base fees and accruals despite forex-only FX queries.

    Given: A migrated SQLite database where ``BTC-EUR`` and ``ETH-EUR`` are
        stored with ``asset_type="crypto"`` (invisible to
        ``get_pnl_fx_rate_candles``), ``EUR-USD`` and ``EUR-PLN`` are
        ``asset_type="forex"``, a pre-window ``BTC-EUR`` buy incurs a
        ``0.01 BTC`` fee at ``_m(1)``, the sell closes at ``_m(2)``, and an
        accrual-only ``ETH-EUR`` instrument incurs ``-0.0001 ETH`` at ``_m(3)``.
    When: ``build_wallet_pnl_series`` runs for ``[_m(2), _m(3)]`` in ``EUR``,
        ``USD``, and ``PLN``.
    Then: All three currencies return ``complete`` points matching exact
        two-step valuation through ``get_pnl_timeline_candles`` and forex FX.
    """
    db_path = tmp_path / "issue_686.sqlite"
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repo.create_all()
    wallet_id = _uid("wallet-686")
    buy_rows = _sqlite_fill_pair(wallet_id, 1, 1, "buy", (1.0, 100.0, 0.01, "BTC"))
    sell_rows = _sqlite_fill_pair(wallet_id, 2, 2, "sell", (0.99, 200.0, 1.584, "EUR"))
    accrual = AccrualLedger(
        public_id=_uid("accrual-eth-1"),
        instrument_public_id=_uid("inst-eth-eur"),
        wallet_public_id=wallet_id,
        operator_public_id=None,
        mode="live",
        accrual_type="funding",
        accrued_at=_m(3),
        amount=0.0001,
        amount_asset="ETH",
        rate=0.0001,
        notional=2000.0,
        position_quantity_at_accrual=1.0,
        exchange="kraken",
        timestamp=_m(3),
        known_to=KNOWN_TO_MAX,
        session_id=_SESSION,
        sequence_id=3,
    )
    async with repo.session() as session:
        session.add_all(
            [
                _sqlite_symbol("sym-btc-eur", "BTC-EUR", "BTC", "EUR", "crypto"),
                _sqlite_symbol("sym-eth-eur", "ETH-EUR", "ETH", "EUR", "crypto"),
                _sqlite_symbol("sym-eur-usd", "EUR-USD", "EUR", "USD", "forex"),
                _sqlite_symbol("sym-eur-pln", "EUR-PLN", "EUR", "PLN", "forex"),
                _sqlite_instrument("inst-btc-eur", "sym-btc-eur", "kraken"),
                _sqlite_instrument("inst-eth-eur", "sym-eth-eur", "kraken"),
                _sqlite_instrument("inst-eur-usd", "sym-eur-usd", "kraken"),
                _sqlite_instrument("inst-eur-pln", "sym-eur-pln", "walutomat"),
                _sqlite_candle("inst-btc-eur", 1, 100.0),
                _sqlite_candle("inst-btc-eur", 2, 200.0),
                _sqlite_candle("inst-btc-eur", 3, 200.0),
                _sqlite_candle("inst-eth-eur", 3, 2000.0),
                _sqlite_candle("inst-eur-usd", 1, 1.05),
                _sqlite_candle("inst-eur-usd", 2, 1.05),
                _sqlite_candle("inst-eur-usd", 3, 1.05),
                _sqlite_candle("inst-eur-pln", 1, 4.25),
                _sqlite_candle("inst-eur-pln", 2, 4.25),
                _sqlite_candle("inst-eur-pln", 3, 4.25),
                *(_sqlite_anchor(wallet_id, ccy) for ccy in ("EUR", "USD", "PLN")),
                *buy_rows,
                *sell_rows,
                accrual,
            ]
        )
        await session.commit()
    try:
        eur = await build_wallet_pnl_series(
            repo, wallet_id, "live", _m(2), _m(3), "1m", _m(10), "EUR"
        )
        usd = await build_wallet_pnl_series(
            repo, wallet_id, "live", _m(2), _m(3), "1m", _m(10), "USD"
        )
        pln = await build_wallet_pnl_series(
            repo, wallet_id, "live", _m(2), _m(3), "1m", _m(10), "PLN"
        )
    finally:
        await repo.engine.dispose()

    assert [point.valuation_status for point in eur.points] == ["complete", "complete"]
    assert eur.points[-1].realized_pnl == pytest.approx(99.0)
    assert eur.points[-1].fee_pnl == pytest.approx(-2.584)
    assert eur.points[-1].accrual_pnl == pytest.approx(-0.2)
    assert eur.points[-1].net_pnl == pytest.approx(96.216)

    assert [point.valuation_status for point in usd.points] == ["complete", "complete"]
    assert usd.points[-1].realized_pnl == pytest.approx(103.95)
    assert usd.points[-1].fee_pnl == pytest.approx(-2.7132)
    assert usd.points[-1].accrual_pnl == pytest.approx(-0.21)
    assert usd.points[-1].net_pnl == pytest.approx(101.0268)

    assert [point.valuation_status for point in pln.points] == ["complete", "complete"]
    assert pln.points[-1].realized_pnl == pytest.approx(420.75)
    assert pln.points[-1].fee_pnl == pytest.approx(-10.982)
    assert pln.points[-1].accrual_pnl == pytest.approx(-0.85)
    assert pln.points[-1].net_pnl == pytest.approx(408.918)
    assert pln.rate_sources == (
        PnlFxRateSource("BTC", "EUR", "BTC", "EUR", "kraken"),
        PnlFxRateSource("ETH", "EUR", "ETH", "EUR", "kraken"),
        PnlFxRateSource("EUR", "PLN", "EUR", "PLN", "walutomat"),
    )


@pytest.mark.asyncio
async def test_fail_closed_on_missing_and_conflicted_leg_inputs() -> None:
    """Missing or conflicted Leg-1 and Leg-2 inputs fail closed without leaking rate sources.

    Given: Separate scopes with a missing Leg-1 candle, missing Leg-2 FX, and
        conflicted or non-positive Leg-1 candles under ``carry_valuation=True``.
    When: ``build_wallet_pnl_series`` values each scope inside
        ``observe_pnl_fx_diagnostics()``.
    Then: Every scope withholds with ``fx_conversion_unproven``, diagnostics
        name the exact failing leg, conflicted Leg-1 bars never carry, and
        failed planes never appear in ``rate_sources``.
    """
    missing_leg1_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 2, -0.001, "ETH")],
        candles=[],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat")],
    )
    with observe_pnl_fx_diagnostics() as diag_leg1:
        missing_leg1 = await build_wallet_pnl_series(
            cast(Repository, missing_leg1_repo), _W1, "live", _m(1), _m(2), "1m", _m(10), "PLN"
        )
    assert missing_leg1.points[-1].valuation_status == "incomplete"
    assert [entry.reason for entry in missing_leg1.points[-1].incompleteness_reasons] == [
        "fx_conversion_unproven"
    ]
    assert missing_leg1.rate_sources == ()
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg1))["from_currency"] == "ETH"
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg1))["to_currency"] == "EUR"
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg1))["reason"] == "missing_exact_minute"

    missing_leg2_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 2, -0.001, "ETH")],
        candles=[_candle(_m(1), 2000.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[],
    )
    with observe_pnl_fx_diagnostics() as diag_leg2:
        missing_leg2 = await build_wallet_pnl_series(
            cast(Repository, missing_leg2_repo), _W1, "live", _m(1), _m(2), "1m", _m(10), "PLN"
        )
    assert missing_leg2.points[-1].valuation_status == "incomplete"
    assert missing_leg2.rate_sources == ()
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg2))["from_currency"] == "EUR"
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg2))["to_currency"] == "PLN"
    assert _first_failure(pnl_fx_diagnostics_text(diag_leg2))["reason"] == "no_pin"

    conflicted_leg1_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 3, -0.001, "ETH")],
        candles=[
            _candle(_m(0), 1900.0, _I2),
            _candle(_m(2), 2000.0, _I2),
            _candle(_m(2), 2050.0, _I2),
        ],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 3, 4.25, exchange="walutomat")],
    )
    conflicted_leg1 = await build_wallet_pnl_series(
        cast(Repository, conflicted_leg1_repo),
        _W1,
        "live",
        _m(2),
        _m(3),
        "1m",
        _m(10),
        "PLN",
        policy=_CARRIED_POLICY,
    )
    assert conflicted_leg1.points[-1].valuation_status == "incomplete"
    assert [entry.reason for entry in conflicted_leg1.points[-1].incompleteness_reasons] == [
        "fx_conversion_unproven"
    ]
    assert conflicted_leg1.rate_sources == ()

    nonpositive_leg1_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 3, -0.001, "ETH")],
        candles=[_candle(_m(0), 1900.0, _I2), _candle(_m(2), 0.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 3, 4.25, exchange="walutomat")],
    )
    nonpositive_leg1 = await build_wallet_pnl_series(
        cast(Repository, nonpositive_leg1_repo),
        _W1,
        "live",
        _m(2),
        _m(3),
        "1m",
        _m(10),
        "PLN",
        policy=_CARRIED_POLICY,
    )
    assert nonpositive_leg1.points[-1].valuation_status == "incomplete"
    assert nonpositive_leg1.rate_sources == ()


@pytest.mark.asyncio
async def test_fail_closed_on_third_currency_direct_contradiction_and_overflow() -> None:
    """Third currencies, direct contradictions, unproven accruals, and overflows fail closed.

    Given: Separate scopes for a third-currency ``SOL`` fee on ``BTC-EUR``, an
        unelected and a pinned direct ``BTC-PLN`` exact-minute contradiction,
        an accrual with no proven symbol ref, and an overflowing accrual amount.
    When: Each scope is valued via ``build_wallet_pnl_series`` or
        ``convert_flow_amount`` inside ``observe_pnl_fx_diagnostics()``.
    Then: Every case fails closed without bypassing direct contradictions or
        triangulating unrelated currencies.
    """
    third_currency_repo = FakeRepo(
        executions=[_exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.5, "SOL", exchange="kraken")],
        candles=[_candle(_m(0), 100.0, _I1)],
        refs=[_btc_eur_ref(_I1)],
        fx_rows=[_fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat")],
    )
    with observe_pnl_fx_diagnostics() as diag_third:
        third_currency = await build_wallet_pnl_series(
            cast(Repository, third_currency_repo), _W1, "live", _m(1), _m(1), "1m", _m(10), "PLN"
        )
    assert third_currency.points[-1].valuation_status == "incomplete"
    assert _first_failure(pnl_fx_diagnostics_text(diag_third))["from_currency"] == "SOL"
    assert _first_failure(pnl_fx_diagnostics_text(diag_third))["to_currency"] == "PLN"

    direct_conflict_repo = FakeRepo(
        executions=[_exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.01, "BTC", exchange="kraken")],
        candles=[_candle(_m(0), 100.0, _I1)],
        refs=[_btc_eur_ref(_I1)],
        fx_rows=[
            _fx_row("BTC", "PLN", 1, 420.0, exchange="kraken"),
            _fx_row("BTC", "PLN", 1, 430.0, exchange="kraken"),
            _fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat"),
        ],
    )
    with observe_pnl_fx_diagnostics() as diag_direct:
        direct_conflict = await build_wallet_pnl_series(
            cast(Repository, direct_conflict_repo), _W1, "live", _m(1), _m(1), "1m", _m(10), "PLN"
        )
    assert direct_conflict.points[-1].valuation_status == "incomplete"
    assert _first_failure(pnl_fx_diagnostics_text(diag_direct))["from_currency"] == "BTC"
    assert _first_failure(pnl_fx_diagnostics_text(diag_direct))["to_currency"] == "PLN"
    assert _first_failure(pnl_fx_diagnostics_text(diag_direct))["reason"] == "no_pin"
    assert PnlFxRateSource("BTC", "EUR", "BTC", "EUR", "kraken") not in direct_conflict.rate_sources

    pinned_direct_plane = ("BTC", "PLN", "kraken")
    pinned_conflict_outcome = convert_flow_amount(
        FlowAmountInput(_I1, 0.01, "BTC", _m(1)),
        FlowConversionContext(
            "PLN",
            exact_fx_book(
                {
                    (*pinned_direct_plane, _m(1)): math.nan,
                    ("EUR", "PLN", "walutomat", _m(1)): 4.25,
                }
            ),
            {
                currency_pair_key("BTC", "PLN"): pinned_direct_plane,
                currency_pair_key("EUR", "PLN"): ("EUR", "PLN", "walutomat"),
            },
            InstrumentBaseAnchor(
                plane=("BTC", "EUR", "kraken"),
                book=exact_fx_book({("BTC", "EUR", "kraken", _m(1)): 100.0}),
            ),
        ),
    )
    assert pinned_conflict_outcome.amount is None
    assert pinned_conflict_outcome.failure_from_currency == "BTC"
    assert pinned_conflict_outcome.failure_to_currency == "PLN"

    unproven_accrual_repo = FakeRepo(
        accruals=[_accrual_row(_I2, 1, -0.001, "ETH")],
        candles=[_candle(_m(0), 2000.0, _I2)],
        refs=[],
        fx_rows=[_fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat")],
    )
    unproven_accrual = await build_wallet_pnl_series(
        cast(Repository, unproven_accrual_repo), _W1, "live", _m(1), _m(1), "1m", _m(10), "PLN"
    )
    assert unproven_accrual.points[-1].valuation_status == "incomplete"
    assert [entry.reason for entry in unproven_accrual.points[-1].incompleteness_reasons] == [
        "fx_conversion_unproven"
    ]

    overflow_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 1, -1e308, "ETH")],
        candles=[_candle(_m(0), 2000.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat")],
    )
    with observe_pnl_fx_diagnostics() as diag_overflow:
        overflow = await build_wallet_pnl_series(
            cast(Repository, overflow_repo), _W1, "live", _m(1), _m(1), "1m", _m(10), "PLN"
        )
    assert overflow.points[-1].valuation_status == "incomplete"
    assert (
        _first_failure(pnl_fx_diagnostics_text(diag_overflow))["reason"] == "conversion_nonfinite"
    )


@pytest.mark.asyncio
async def test_carried_valuation_discloses_both_carried_legs_and_respects_carry_search_rules() -> (
    None
):
    """Carried reads disclose carried Leg-1 and Leg-2 inputs and respect search bounds.

    Given: A carried read where ``ETH-EUR`` Leg-1 carries from ``_m(2)`` to
        ``_m(5)`` and ``EUR-PLN`` Leg-2 carries from ``_m(3)`` to ``_m(5)``,
        plus unit scenarios with a conflicted first carry window, a reused
        carried predecessor across two gaps, and more gaps than
        ``CARRY_ANCHOR_LIMIT``.
    When: ``build_wallet_pnl_series`` and ``load_base_asset_anchor_books`` run
        under ``carry_valuation=True``.
    Then: Both carried legs are disclosed with ``max_carry_age_minutes == 3``,
        conflicted predecessors do not stop carry search prematurely, covered
        subsequent gaps skip extra reads, and search honors ``CARRY_ANCHOR_LIMIT``.
    """
    carried_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 5, 0.001, "ETH")],
        candles=[_candle(_m(1), 2000.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 3, 4.25, exchange="walutomat")],
    )
    carried = await build_wallet_pnl_series(
        cast(Repository, carried_repo),
        _W1,
        "live",
        _m(5),
        _m(5),
        "1m",
        _m(10),
        "PLN",
        policy=_CARRIED_POLICY,
    )
    point = carried.points[0]
    assert point.valuation_status == "complete"
    assert point.accrual_pnl == pytest.approx(-8.5)
    assert point.max_carry_age_minutes == 3
    assert point.carried_inputs == (PnlCarriedInput(_I2, "event", _m(2), 3, "ETH/EUR@kraken"),)

    leg2_older_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 5, 0.001, "ETH")],
        candles=[_candle(_m(3), 2000.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat")],
    )
    leg2_older = await build_wallet_pnl_series(
        cast(Repository, leg2_older_repo),
        _W1,
        "live",
        _m(5),
        _m(5),
        "1m",
        _m(10),
        "PLN",
        policy=_CARRIED_POLICY,
    )
    assert leg2_older.points[0].valuation_status == "complete"
    assert leg2_older.points[0].max_carry_age_minutes == 4
    assert leg2_older.points[0].carried_inputs == (
        PnlCarriedInput(_I2, "event", _m(1), 4, "EUR/PLN@walutomat"),
    )

    ref = _eth_eur_ref(_I2)
    conflict_then_clean_repo = _WindowedCandleFakeRepo(
        candles=[
            _candle(_m(-31), 2100.0, _I2),
            _candle(_m(3), 2000.0, _I2),
            _candle(_m(3), 2050.0, _I2),
        ],
        refs=[ref],
    )
    anchors = await load_base_asset_anchor_books(
        cast(Repository, conflict_then_clean_repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I2: ref},
            mark_candles=(),
            trusted_mark_instruments=frozenset(),
            mark_from_time=_m(5),
            mark_to_time=_m(5),
            as_of=_m(10),
            carry_valuation=True,
        ),
        {_I2: {_m(5)}},
    )
    resolved = anchors[_I2].book.resolve(
        "ETH",
        "EUR",
        _m(5),
        {currency_pair_key("ETH", "EUR"): ("ETH", "EUR", "kraken")},
    )
    assert resolved is not None
    assert resolved.close == pytest.approx(2100.0)
    assert resolved.source_minute == _m(-30)

    reused_carry_repo = _WindowedCandleFakeRepo(
        candles=[_candle(_m(4), 2000.0, _I2)],
        refs=[ref],
    )
    reused_anchors = await load_base_asset_anchor_books(
        cast(Repository, reused_carry_repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I2: ref},
            mark_candles=(),
            trusted_mark_instruments=frozenset(),
            mark_from_time=_m(10),
            mark_to_time=_m(15),
            as_of=_m(100),
            carry_valuation=True,
        ),
        {_I2: {_m(10), _m(15)}},
    )
    assert (
        reused_anchors[_I2].book.resolve(
            "ETH",
            "EUR",
            _m(15),
            {currency_pair_key("ETH", "EUR"): ("ETH", "EUR", "kraken")},
        )
        is not None
    )

    budget_minutes = {_m(index * 4000) for index in range(1, CARRY_ANCHOR_LIMIT + 4)}
    budget_repo = _WindowedCandleFakeRepo(candles=[], refs=[ref])
    budget_anchors = await load_base_asset_anchor_books(
        cast(Repository, budget_repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I2: ref},
            mark_candles=(),
            trusted_mark_instruments=frozenset(),
            mark_from_time=_m(0),
            mark_to_time=_m(1),
            as_of=_m(200_000),
            carry_valuation=True,
        ),
        {_I2: budget_minutes},
    )
    assert (
        budget_anchors[_I2].book.resolve(
            "ETH",
            "EUR",
            _m((CARRY_ANCHOR_LIMIT + 3) * 4000),
            {currency_pair_key("ETH", "EUR"): ("ETH", "EUR", "kraken")},
        )
        is None
    )


@pytest.mark.asyncio
async def test_two_step_base_anchor_refuses_checkpoint_capture_while_serving_complete_points(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two-step Leg-1 instrument candles refuse checkpoint capture cleanly on fees and accruals.

    Given: A ``5C.6`` pointwise exact read with an active
        ``PnlCheckpointCaptureRequest`` whose closing scope values either a
        ``BTC`` fee on ``BTC-EUR`` or an ``ETH`` accrual on ``ETH-EUR`` in
        ``PLN`` via Leg-1 instrument candles.
    When: ``build_wallet_pnl_series`` builds both series.
    Then: Every point is ``complete``, ``checkpoint_write`` is ``None``, and
        ``checkpoint_capture_refusal`` is ``"conversion_uses_mark_evidence"``.
    """
    monkeypatch.setattr(
        pnl_engine_options,
        "_engine_options_table",
        lambda: {
            PNL_SAMPLE_CALC_VERSION: PnlEngineOptions(True, True, True),
            _CAPTURE_VERSION: PnlEngineOptions(True, True, True),
        },
    )
    anchor = _empty_anchor(_W1, "live", "PLN")

    def make_options(raw_seq: int) -> PnlSeriesReplayOptions:
        """Build one frozen pointwise capture option set for PLN."""
        request = PnlCheckpointCaptureRequest(
            key=PnlCorrectionKey(
                wallet_public_id=_W1,
                mode="live",
                valuation_ccy="PLN",
                epoch_public_id=anchor["epoch_public_id"],
                calc_version=_CAPTURE_VERSION,
            ),
            source_generation=2,
            raw_execution_watermarks={"kraken": raw_seq} if raw_seq else {},
            execution_manifest_digest=_MANIFEST,
            expected_venues=frozenset({"kraken"}) if raw_seq else frozenset(),
            venue_event_watermarks={"kraken:spot": 10},
            fill_witness_digest="c" * 64,
            anchor_public_id=anchor["public_id"],
            anchor_digest="a" * 64,
            calc_version=_CAPTURE_VERSION,
        )
        return PnlSeriesReplayOptions(
            frozen_execution_watermarks={"kraken": raw_seq} if raw_seq else {},
            frozen_execution_manifest_digest=_MANIFEST,
            frozen_has_fill_gap=False,
            frozen_fill_witness_cut=_WITNESS,
            replay_generation_tip=_m(3),
            pointwise_exact_fx=True,
            checkpoint_capture=request,
        )

    fee_repo = _round_trip_repo()
    fee_repo._fill_witness_cut = _WITNESS
    fee_result = await build_wallet_pnl_series(
        cast(Repository, fee_repo),
        _W1,
        "live",
        _m(1),
        _m(3),
        "1m",
        _m(10),
        "PLN",
        policy=_READ_ONLY_POLICY,
        options=make_options(2),
    )
    assert all(point.valuation_status == "complete" for point in fee_result.points)
    assert fee_result.checkpoint_write is None
    assert fee_result.checkpoint_capture_refusal == "conversion_uses_mark_evidence"

    accrual_repo = _WindowedCandleFakeRepo(
        accruals=[_accrual_row(_I2, 2, 0.0001, "ETH")],
        candles=[_candle(_m(1), 2000.0, _I2)],
        refs=[_eth_eur_ref(_I2)],
        fx_rows=[_fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat")],
        anchor=anchor,
    )
    accrual_repo._fill_witness_cut = _WITNESS
    accrual_result = await build_wallet_pnl_series(
        cast(Repository, accrual_repo),
        _W1,
        "live",
        _m(1),
        _m(3),
        "1m",
        _m(10),
        "PLN",
        policy=_READ_ONLY_POLICY,
        options=make_options(0),
    )
    assert all(point.valuation_status == "complete" for point in accrual_result.points)
    assert accrual_result.checkpoint_write is None
    assert accrual_result.checkpoint_capture_refusal == "conversion_uses_mark_evidence"


@pytest.mark.asyncio
async def test_chunked_replay_ignores_future_base_asset_fee_outside_to_time() -> None:
    """Future executions beyond ``to_time`` do not leak Leg-1 rate sources into earlier chunks.

    Given: A scope with a ``EUR``-fee buy at ``_m(1)`` and a later ``BTC``-fee
        sell at ``_m(4)`` under a frozen cut whose ``replay_generation_tip`` is
        ``_m(5)``.
    When: ``build_wallet_pnl_series`` values chunk 1 through ``to_time=_m(2)``
        in ``PLN``.
    Then: Chunk 1 publishes ``complete`` points and discloses only
        ``EUR -> PLN``, without leaking ``BTC -> EUR`` from the future fill.
    """
    repo = _WindowedCandleFakeRepo(
        executions=[
            _exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 1.0, "EUR", exchange="kraken"),
            _exec_row(_I1, 2, 4, "sell", 1.0, 200.0, 0.01, "BTC", exchange="kraken"),
        ],
        candles=[
            _candle(_m(0), 100.0, _I1),
            _candle(_m(1), 110.0, _I1),
            _candle(_m(3), 200.0, _I1),
        ],
        refs=[_btc_eur_ref(_I1)],
        fx_rows=[
            _fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat"),
            _fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat"),
            _fx_row("EUR", "PLN", 4, 4.25, exchange="walutomat"),
        ],
    )
    repo._fill_witness_cut = _WITNESS

    chunk = await build_wallet_pnl_series(
        cast(Repository, repo),
        _W1,
        "live",
        _m(1),
        _m(2),
        "1m",
        _m(10),
        "PLN",
        policy=_READ_ONLY_POLICY,
        options=PnlSeriesReplayOptions(
            frozen_execution_watermarks={"kraken": 2},
            frozen_execution_manifest_digest=_MANIFEST,
            frozen_has_fill_gap=False,
            frozen_fill_witness_cut=_WITNESS,
            replay_generation_tip=_m(5),
            pointwise_exact_fx=True,
        ),
    )
    assert [point.valuation_status for point in chunk.points] == ["complete", "complete"]
    assert chunk.rate_sources == (PnlFxRateSource("EUR", "PLN", "EUR", "PLN", "walutomat"),)


@pytest.mark.asyncio
async def test_unit_base_asset_conversion_edge_branches() -> None:
    """Direct helper edge cases preserve fail-closed and fast-path contracts.

    Given: Edge inputs including degenerate ``base == quote`` anchors,
        identical duplicate candles, empty ``needed_leg1``, unrelated
        ``mark_candles``, post-window minutes, empty carry fetches, partial
        anchor maps, already-requested Leg-2 minutes, and ``None`` rate-source
        collectors.
    When: Each helper in ``pnl_base_asset_conversion`` and the service hook is
        invoked directly.
    Then: Every fast path, duplicate fold, and fail-closed guard behaves
        deterministically without raising or fabricating rates.
    """
    degenerate = InstrumentBaseAnchor(
        plane=("EUR", "EUR", "kraken"),
        book=exact_fx_book({}),
    )
    outcome = convert_flow_amount(
        FlowAmountInput(_I1, 1.0, "EUR", _m(1)),
        FlowConversionContext("PLN", exact_fx_book({}), {}, degenerate),
    )
    assert outcome.amount is None
    assert outcome.failure_from_currency == "EUR"
    assert outcome.failure_to_currency == "PLN"

    btc_plane = ("BTC", "EUR", "kraken")
    folded = _fold_instrument_candles_to_rates(
        [_candle(_m(0), 100.0, _I1), _candle(_m(0), 100.0, _I1)],
        btc_plane,
    )
    assert folded == {(*btc_plane, _m(1)): 100.0}

    ref_btc = _btc_eur_ref(_I1)
    repo = _WindowedCandleFakeRepo(candles=[_candle(_m(4), 150.0, _I1)], refs=[ref_btc])
    empty_anchors = await load_base_asset_anchor_books(
        cast(Repository, repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I1: ref_btc},
            mark_candles=(),
            trusted_mark_instruments=frozenset({_I1}),
            mark_from_time=_m(1),
            mark_to_time=_m(2),
            as_of=_m(10),
            carry_valuation=False,
        ),
        {},
    )
    assert empty_anchors == {}
    assert repo.candle_calls == []

    post_window_anchors = await load_base_asset_anchor_books(
        cast(Repository, repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I1: ref_btc},
            mark_candles=[_candle(_m(0), 100.0, _I1), _candle(_m(0), 50.0, _I2)],
            trusted_mark_instruments=frozenset({_I1}),
            mark_from_time=_m(1),
            mark_to_time=_m(2),
            as_of=_m(10),
            carry_valuation=True,
        ),
        {_I1: {_m(5)}},
    )
    assert (
        post_window_anchors[_I1].book.resolve(
            "BTC",
            "EUR",
            _m(5),
            {currency_pair_key("BTC", "EUR"): btc_plane},
        )
        is not None
    )

    empty_carry_repo = _WindowedCandleFakeRepo(candles=[], refs=[ref_btc])
    empty_carry_anchors = await load_base_asset_anchor_books(
        cast(Repository, empty_carry_repo),
        BaseAssetAnchorLoadRequest(
            anchor_ref_by_instrument={_I1: ref_btc},
            mark_candles=(),
            trusted_mark_instruments=frozenset(),
            mark_from_time=_m(1),
            mark_to_time=_m(2),
            as_of=_m(10),
            carry_valuation=True,
        ),
        {_I1: {_m(2)}},
    )
    assert (
        empty_carry_anchors[_I1].book.resolve(
            "BTC",
            "EUR",
            _m(2),
            {currency_pair_key("BTC", "EUR"): btc_plane},
        )
        is None
    )

    eur_pln_pair = currency_pair_key("EUR", "PLN")
    anchor_rates: dict[FxRateKey, float] = {(*btc_plane, _m(1)): 100.0}
    btc_anchor = InstrumentBaseAnchor(plane=btc_plane, book=exact_fx_book(anchor_rates))
    extra = resolved_leg2_fx_requirements(
        {_I1: {_m(1), _m(2)}, _I2: {_m(1)}},
        {_I1: btc_anchor},
        {_I1: {eur_pln_pair: {_m(1)}}},
        "PLN",
    )
    assert extra == {}
    assert resolved_leg2_fx_requirements({_I1: {_m(1)}}, {_I1: btc_anchor}, {}, "EUR") == {}

    static_evidence = _StaticFxEvidence(exact_fx_book({}), {})
    needed = unresolved_base_asset_minutes(
        UnresolvedBaseAssetRequest(
            execution_rows=[
                _exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.0, "BTC", exchange="kraken"),
                _exec_row(_I1, 2, 2, "buy", 1.0, 100.0, 0.01, "BTC", exchange="kraken"),
            ],
            accrual_rows=[
                _accrual_row(_I1, 1, 0.0, "BTC"),
                _accrual_row(_I1, 3, -0.01, "BTC"),
            ],
            anchor_ref_by_instrument={_I1: ref_btc},
            valuation_ccy="PLN",
        ),
        static_evidence,
    )
    assert needed == {_I1: {_m(2), _m(3)}}

    sources: set[PnlFxRateSource] = set()
    _record_anchor_rate_source(None, btc_plane)
    _record_anchor_rate_source(sources, None)
    assert sources == set()

    trusted_accrual_repo = FakeRepo(
        executions=[_exec_row(_I1, 1, 1, "buy", 1.0, 100.0, 0.0, "EUR", exchange="kraken")],
        accruals=[_accrual_row(_I1, 2, 0.01, "BTC")],
        candles=[_candle(_m(0), 100.0, _I1), _candle(_m(1), 120.0, _I1)],
        refs=[ref_btc],
        fx_rows=[
            _fx_row("EUR", "PLN", 1, 4.25, exchange="walutomat"),
            _fx_row("EUR", "PLN", 2, 4.25, exchange="walutomat"),
        ],
    )
    trusted_accrual = await build_wallet_pnl_series(
        cast(Repository, trusted_accrual_repo), _W1, "live", _m(1), _m(2), "1m", _m(10), "PLN"
    )
    assert [point.valuation_status for point in trusted_accrual.points] == ["complete", "complete"]
    assert trusted_accrual.points[1].accrual_pnl == pytest.approx(-5.1)
