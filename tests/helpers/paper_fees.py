"""Catalog data for paper fee tests."""

from datetime import UTC
from datetime import datetime
from decimal import Decimal

from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import SQLAlchemyRepository


async def seed_paper_contract(
    repo: SQLAlchemyRepository, symbol: str, alias: str, model: str, kind: str
) -> None:
    """Map a paper instrument to a fully specified Kraken contract.

    Args:
        repo: Test catalog.
        symbol: Native symbol.
        alias: Kraken wire name.
        model: Linear or inverse payoff.
        kind: Dated future or perpetual.
    """
    now = datetime.now(UTC)
    async with repo.session() as session:
        session.add(
            Symbol(
                public_id="contract",
                native_symbol=symbol,
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=now,
                session_id="test",
                sequence_id=1,
            )
        )
        for exchange in ("paper", "kraken_futures"):
            session.add(
                Instrument(
                    public_id=f"{exchange}-contract",
                    symbol_public_id="contract",
                    exchange=exchange,
                    source_exchange="kraken_futures" if exchange == "paper" else None,
                    timestamp=now,
                    session_id="test",
                    sequence_id=1,
                )
            )
        session.add(
            SymbolAlias(
                symbol_public_id="contract",
                exchange="kraken_futures",
                channel="ws",
                exchange_symbol=alias,
                created_at=now,
                timestamp=now,
                session_id="test",
                sequence_id=1,
            )
        )
        session.add(
            InstrumentSpec(
                instrument_public_id="kraken_futures-contract",
                contract_size=Decimal("10" if model == "linear" else "1"),
                quantity_unit="contract_count",
                native_order_quantity_unit="contract_count",
                instrument_kind=kind,
                contract_payoff_model=model,
                contract_value_currency="BTC" if model == "linear" else "USD",
                settlement_currency="USD" if model == "linear" else "BTC",
                timestamp=now,
                session_id="test",
                sequence_id=1,
            )
        )
        await session.commit()
