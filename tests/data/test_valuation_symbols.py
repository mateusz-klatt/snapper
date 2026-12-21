"""Tests for the pairs that value open positions and wallet balances."""

from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.valuation_symbols import list_valuation_symbols

_AT = datetime(2026, 1, 2, tzinfo=UTC)


async def _repository(tmp_path: Path) -> SQLAlchemyRepository:
    """Create an empty throwaway database."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'valuation.db'}")
    await repository.create_all()
    return repository


@dataclass(frozen=True)
class _Held:
    """One stored position and the venue of its instrument."""

    native_symbol: str
    exchange: str = "kraken"
    source_exchange: str | None = None
    mode: str = "live"
    quantity: float = 1.0
    known_to: datetime = KNOWN_TO_MAX


async def _hold(repository: SQLAlchemyRepository, held: _Held) -> None:
    """Store one position with its instrument and symbol."""
    base, _, quote = held.native_symbol.partition("-")
    session_id, symbol_id, instrument_id = str(uuid7()), str(uuid7()), str(uuid7())
    position = Position(
        public_id=str(uuid7()),
        session_id=session_id,
        sequence_id=1,
        timestamp=_AT,
        instrument_public_id=instrument_id,
        mode=held.mode,
        wallet_public_id=str(uuid7()),
        quantity=held.quantity,
        realized_pnl=0.0,
        known_to=held.known_to,
    )
    async with repository.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol_id,
                    session_id=session_id,
                    sequence_id=1,
                    timestamp=_AT,
                    native_symbol=held.native_symbol,
                    base=base,
                    quote=quote or None,
                    asset_type="crypto" if quote else "index",
                    created_at=_AT,
                ),
                Instrument(
                    public_id=instrument_id,
                    session_id=session_id,
                    sequence_id=1,
                    timestamp=_AT,
                    symbol_public_id=symbol_id,
                    exchange=held.exchange,
                    source_exchange=held.source_exchange,
                ),
                position,
            ]
        )
        await session.commit()


async def _account(
    repository: SQLAlchemyRepository, balances_json: str | None, *, mode: str = "live"
) -> None:
    """Store one account state with the given balance payload."""
    async with repository.session() as session:
        session.add(
            VenueAccountState(
                public_id=str(uuid7()),
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=_AT,
                wallet_public_id=str(uuid7()),
                exchange="kraken",
                mode=mode,
                sync_status="error" if balances_json is None else "observed",
                balance_status="error" if balances_json is None else "observed",
                position_status="not_applicable",
                balances_json=balances_json,
                balance_observed_at=None if balances_json is None else _AT,
                current_attempt_observation_id=1,
                balance_payload_source_observation_id=None if balances_json is None else 1,
                authoritative_until=None if balances_json is None else _AT,
            )
        )
        await session.commit()


async def test_live_positions_come_first_then_live_balances_then_paper(tmp_path: Path) -> None:
    """A caller that takes only the first few keeps the more important pairs.

    Given: Live and paper positions and live and paper balances.
    When: The pairs are listed.
    Then: Live comes before paper, positions before balances, and nothing repeats.
    """
    repository = await _repository(tmp_path)
    await _account(repository, '[{"currency":"DOT","total":1}]', mode="paper")
    await _account(repository, '[{"currency":"USD","total":5},{"currency":"ADA","total":2}]')
    await _hold(
        repository, _Held("LTC-EUR", exchange="paper", source_exchange="kraken", mode="paper")
    )
    await _hold(repository, _Held("ADA-USDC"))
    symbols = await list_valuation_symbols(repository)
    await repository.engine.dispose()
    assert symbols == (
        "ADA-USDC",
        "USDC-USD",
        "USD-USDC",
        "ADA-USD",
        "USD-ADA",
        "LTC-EUR",
        "EUR-USD",
        "USD-EUR",
        "DOT-USD",
        "USD-DOT",
    )


async def test_other_venues_add_only_their_quote_currency(tmp_path: Path) -> None:
    """Only a Kraken spot position is marked with a Kraken spot candle.

    Given: A position on another venue and an index position without a quote.
    When: The pairs are listed.
    Then: The first adds the pairs of its quote currency and the second adds nothing.
    """
    repository = await _repository(tmp_path)
    await _hold(repository, _Held("EUR-PLN", exchange="walutomat"))
    await _hold(repository, _Held("SPX", exchange="polygon"))
    symbols = await list_valuation_symbols(repository)
    await repository.engine.dispose()
    assert symbols == ("PLN-USD", "USD-PLN")


async def test_flat_and_replaced_positions_need_no_pair(tmp_path: Path) -> None:
    """What is no longer held does not use up the priority slots.

    Given: A flat position, a replaced position row and an account without balances.
    When: The pairs are listed.
    Then: Nothing is listed.
    """
    repository = await _repository(tmp_path)
    await _hold(repository, _Held("ADA-USD", quantity=0.0))
    await _hold(repository, _Held("DOT-USD", known_to=_AT + timedelta(hours=1)))
    await _account(repository, None)
    symbols = await list_valuation_symbols(repository)
    await repository.engine.dispose()
    assert symbols == ()


@pytest.mark.parametrize(
    ("balances_json", "expected"),
    [
        ("{", ()),
        ("{}", ()),
        ('[{"currency":"LTC","total":0}]', ()),
        (
            '[1,{"currency":3,"total":1},{"currency":"DOT"},{"currency":"ADA","total":2.5}]',
            ("ADA-USD", "USD-ADA"),
        ),
    ],
)
async def test_malformed_balances_do_not_hide_the_others(
    tmp_path: Path, balances_json: str, expected: tuple[str, ...]
) -> None:
    """One bad entry must not stop the refill of the remaining pairs.

    Given: A balance payload that is unreadable or has bad and zero entries.
    When: The pairs are listed.
    Then: Only the readable nonzero balances count.
    """
    repository = await _repository(tmp_path)
    await _account(repository, balances_json)
    symbols = await list_valuation_symbols(repository)
    await repository.engine.dispose()
    assert symbols == expected
