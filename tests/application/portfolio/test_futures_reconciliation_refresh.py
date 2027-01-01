"""Verify that fresh native contract evidence reconciles an already open Futures position."""

from collections.abc import AsyncIterator
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

from sqlalchemy import select

from snapper.application.portfolio.futures_reconciliation import evaluate
from snapper.application.updaters.symbols.kraken_futures import KrakenFuturesSymbolUpdaterService
from snapper.data.instrument_spec_observation_spans import latest_spec_observation_at
from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Wallet
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from tests.application.portfolio.test_futures_reconciliation import _NOW
from tests.application.portfolio.test_futures_reconciliation import _SESSION
from tests.application.portfolio.test_futures_reconciliation import _WALLET
from tests.application.portfolio.test_futures_reconciliation import _account
from tests.application.portfolio.test_futures_reconciliation import _instrument_evidence
from tests.application.portfolio.test_futures_reconciliation import _venue_position
from tests.application.updaters.symbols.test_kraken_futures_updater import _make_schema

_EXCHANGE = "kraken_futures"
_SYMBOL = "BTC-USD-PERP"
_QUANTITY = 0.015
_PREVIOUS_FETCH = _NOW - timedelta(hours=12)
_LATEST_FETCH = _NOW - timedelta(seconds=30)


async def _refresh(
    updater: KrakenFuturesSymbolUpdaterService,
    writer: DatabaseRepository,
    instrument_id: str,
    raw_contract: dict[str, object],
) -> None:
    """Run the actual metadata refresh with a local catalog and no venue connection."""
    client = MagicMock(spec=KrakenFuturesExchangeClient)
    client.exchange_name = _EXCHANGE

    async def subscribe() -> AsyncIterator[dict[str, object]]:
        """Return the unchanged contract from a fresh simulated REST response."""
        yield raw_contract

    client.subscribe_instruments = subscribe
    with (
        patch("snapper.application.updaters.symbols.base.DatabaseRepository", return_value=writer),
        patch(
            "snapper.application.updaters.symbols.base.get_settings_service", new_callable=AsyncMock
        ),
        patch(
            "snapper.application.updaters.symbols.base.get_settings_with_service",
            return_value=updater.settings,
        ),
        patch(
            "snapper.application.updaters.symbols.base.ensure_maintenance_egress_pool",
            new_callable=AsyncMock,
        ),
        patch(
            "snapper.application.updaters.symbols.kraken_futures.datetime", wraps=datetime
        ) as clock,
        patch.object(updater, "_create_exchange_client", return_value=client),
        patch.object(updater, "_setup_zmq"),
    ):
        clock.now.return_value = _LATEST_FETCH
        await updater.refresh_known_specs(frozenset({instrument_id}))


async def test_open_futures_position_reconciles_after_contract_reobservation(
    tmp_path: Path,
) -> None:
    """Reconcile the same Futures short after the updater renews its contract evidence.

    Given: The database and venue agree on an open short when contract evidence expires at 12 hours.
    When: The existing updater records a fresh observation of the unchanged native contract.
    Then: The same short reconciles without restart and a different venue size still mismatches.
    """
    path = tmp_path / "futures-reconciliation.db"
    writer = DatabaseRepository(f"sqlite:///{path}")
    reader = SQLAlchemyRepository(f"sqlite+aiosqlite:///{path}")
    updater = KrakenFuturesSymbolUpdaterService()
    updater.repository = writer
    raw_contract = _make_schema(contractValueTradePrecision=4).model_dump(by_alias=True)
    try:
        writer.create_all()
        with patch(
            "snapper.application.updaters.symbols.kraken_futures.datetime", wraps=datetime
        ) as clock:
            clock.now.return_value = _PREVIOUS_FETCH
            updater._persist_catalog([raw_contract])
        async with reader.session() as session:
            instrument_id = (await session.scalars(select(Instrument.public_id))).one()
            opened_at = _NOW - timedelta(minutes=2)
            session.add_all(
                [
                    Wallet(
                        public_id=_WALLET,
                        label="Futures reconciliation regression",
                        is_paper=False,
                        session_id=_SESSION,
                        sequence_id=1,
                        timestamp=opened_at,
                    ),
                    Position(
                        instrument_public_id=instrument_id,
                        mode="live",
                        wallet_public_id=_WALLET,
                        quantity=-_QUANTITY,
                        realized_pnl=0.0,
                        source_venue_event_id=41,
                        session_id=_SESSION,
                        sequence_id=2,
                        timestamp=opened_at,
                    ),
                ]
            )
            await session.commit()

        account = _account(positions=[_venue_position(symbol=_SYMBOL, side="sell", size=_QUANTITY)])
        before = await reader.get_futures_reconciliation_bundle(
            _WALLET, _EXCHANGE, "live", _NOW, {_SYMBOL}
        )
        stale_spec = before.specs_by_instrument_public_id[instrument_id]
        assert stale_spec is not None
        assert latest_spec_observation_at(stale_spec) == _PREVIOUS_FETCH
        stale_result = evaluate(before, account, CapabilityStatus.SUPPORTED, _NOW)
        assert stale_result["evaluation_status"] == "incomplete"
        assert _instrument_evidence(stale_result["difference_json"])[0]["reason"] == (
            "stale_or_uncertified_unit"
        )

        await _refresh(updater, writer, instrument_id, raw_contract)

        after = await reader.get_futures_reconciliation_bundle(
            _WALLET, _EXCHANGE, "live", _NOW, {_SYMBOL}
        )
        fresh_spec = after.specs_by_instrument_public_id[instrument_id]
        assert fresh_spec is not None
        assert latest_spec_observation_at(fresh_spec) == _LATEST_FETCH
        assert fresh_spec["spec_timestamp"] == stale_spec["spec_timestamp"]
        assert after.projection == before.projection
        assert evaluate(after, account, CapabilityStatus.SUPPORTED, _NOW)["evaluation_status"] == (
            "matched"
        )
        mismatch = _account(
            positions=[_venue_position(symbol=_SYMBOL, side="sell", size=_QUANTITY + 0.001)]
        )
        assert evaluate(after, mismatch, CapabilityStatus.SUPPORTED, _NOW)["evaluation_status"] == (
            "mismatched"
        )
    finally:
        await reader.engine.dispose()
        writer.engine.dispose()
