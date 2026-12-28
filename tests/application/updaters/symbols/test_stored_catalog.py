"""Tests for the rows that a symbol update reads once instead of one by one."""

from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import fields
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.orm import Session

from snapper.application.updaters.symbols import kraken
from snapper.application.updaters.symbols import kraken_equities
from snapper.application.updaters.symbols import kraken_futures
from snapper.application.updaters.symbols import stored_catalog
from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.kraken import KrakenSymbolUpdaterService
from snapper.application.updaters.symbols.kraken_equities import KrakenEquitiesSymbolUpdaterService
from snapper.application.updaters.symbols.kraken_futures import KrakenFuturesSymbolUpdaterService
from snapper.application.updaters.symbols.stored_catalog import another_symbol_may_hold
from snapper.application.updaters.symbols.stored_catalog import keep_unchanged_spec
from snapper.application.updaters.symbols.stored_catalog import load_stored_catalog
from snapper.application.updaters.symbols.stored_catalog import stored_rollover_rates
from snapper.application.updaters.symbols.stored_catalog import write_observations
from snapper.application.updaters.symbols.types import InstrumentMetadataInput
from snapper.core.types import AliasChannelEnum
from snapper.core.types import ExchangeEnum
from snapper.data.models import FundingRate
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TemporalMixin
from snapper.data.models import is_open_ended_version
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import InstrumentSpecInput
from snapper.messaging.infrastructure.publisher import SequenceTracker

type _Record = dict[str, object]
type _Catalog = Callable[[datetime], list[_Record]]
type _Updater = (
    KrakenSymbolUpdaterService
    | KrakenFuturesSymbolUpdaterService
    | KrakenEquitiesSymbolUpdaterService
)

_START = datetime(2026, 12, 1, tzinfo=UTC)
_GENERATED = {
    "id",
    "public_id",
    "session_id",
    "sequence_id",
    "timestamp",
    "created_at",
    "known_to",
    "spec_public_id",
    "spec_timestamp",
}
_VENUES = {
    "spot": (kraken, KrakenSymbolUpdaterService),
    "futures": (kraken_futures, KrakenFuturesSymbolUpdaterService),
    "equities": (kraken_equities, KrakenEquitiesSymbolUpdaterService),
}


def _pair(native: str, observed_at: datetime, **changes: object) -> _Record:
    """Describe one Kraken Spot pair with margin and precision data."""
    base, _, quote = native.partition("-")
    record: _Record = {
        "native_symbol": native,
        "base_currency": base,
        "quote_currency": quote,
        "kraken_websocket_symbol": f"{base}/{quote}",
        "kraken_rest_symbol": f"{base}{quote}",
        "ccxt_symbol": f"{base}/{quote}",
        "margin": "true",
        "metadata": InstrumentMetadataInput(
            tick_size=0.01,
            lot_size=0.0001,
            min_order_size=0.001,
            max_order_size=None,
            cost_decimals=5,
            qty_decimals=8,
            margin_initial=None,
            position_limit_long=None,
            position_limit_short=None,
            status="online",
            contract_size=None,
            quantity_unit="base_asset",
            spec_source="kraken",
            spec_version="1",
            spec_observed_at=observed_at,
            unit_certified=False,
        ),
    }
    return {**record, **changes}


def _token(observed_at: datetime, **changes: object) -> _Record:
    """Describe a tokenized share, which has order features of its own."""
    return _pair(
        "AAPLx-USD",
        observed_at,
        asset_class="tokenized_asset",
        ccxt_symbol=None,
        margin="false",
        min_notional=0.5,
        **changes,
    )


def _stream(native: str, name: str, **changes: object) -> _Record:
    """Describe a pair that only the WebSocket feed knows."""
    base, _, quote = native.partition("-")
    record: _Record = {
        "native_symbol": native,
        "base_currency": base,
        "quote_currency": quote,
        "kraken_websocket_symbol": name,
    }
    return {**record, **changes}


def _spot(observed_at: datetime) -> list[_Record]:
    """List every kind of Kraken Spot product once."""
    return [
        _pair("BTC-USD", observed_at),
        _pair("ETH-USD", observed_at, margin="false"),
        _pair("CHF-USD", observed_at, kraken_rest_symbol="ZCHFUSD", ccxt_symbol="ZCHF/USD"),
        _token(observed_at),
        _stream("NEW-USD", "NEW/USD", ws_only="true"),
        _stream("SOL-USD-BTNL", "SOL/USD:BTNL", is_btnl="true"),
    ]


def _changed_spot(observed_at: datetime) -> list[_Record]:
    """Change something about every product, move an alias, add one pair and drop one."""
    precise = _pair("BTC-USD", observed_at)["metadata"]
    assert isinstance(precise, InstrumentMetadataInput)
    coarse = InstrumentMetadataInput(**{**vars(precise), "tick_size": 0.1})
    return [
        _pair("BTC-USD", observed_at, metadata=coarse, margin="false"),
        _pair("ETH-USD", observed_at, ccxt_symbol="ETH/USD:SPOT"),
        _pair("ZCHF-USD", observed_at),
        {**_token(observed_at), "min_notional": 5.0},
        _pair("NEW-USD", observed_at),
        _pair("DOGE-USD", observed_at),
    ]


def _future(symbol: str, base: str, tick_size: float = 0.5) -> _Record:
    """Describe one Kraken perpetual as its catalog does."""
    return {
        "symbol": symbol,
        "type": "flexible_futures",
        "tickSize": tick_size,
        "contractSize": 1,
        "tradeable": True,
        "base": base,
        "quote": "USD",
    }


def _share(symbol: str, contract_name: str) -> _Record:
    """Describe one Kraken Equities contract as its catalog does."""
    return {
        "symbol": symbol,
        "contract_name": contract_name,
        "tradable": True,
        "status": "active",
        "category": "Energies",
        "exchange": "NYMEX",
        "tick_size": "0.01",
        "contract_size": "1000",
        "base": "USD",
        "quote": "USD",
    }


def _futures(_observed_at: datetime) -> list[_Record]:
    """List two Kraken perpetuals."""
    return [_future("PF_XBTUSD", "XBT"), _future("PF_ETHUSD", "ETH")]


def _changed_futures(_observed_at: datetime) -> list[_Record]:
    """Change the tick size of one perpetual, drop the other and list a new one."""
    return [_future("PF_XBTUSD", "XBT", tick_size=1.0), _future("PF_SOLUSD", "SOL")]


def _equities(_observed_at: datetime) -> list[_Record]:
    """List two Kraken Equities contracts."""
    return [_share("CLM6.NYMEX", "CLM6"), _share("NGM6.NYMEX", "NGM6")]


def _changed_equities(_observed_at: datetime) -> list[_Record]:
    """Rename one contract, drop the other and list a new one."""
    return [_share("CLM6.NYMEX", "CL"), _share("RBM6.NYMEX", "RBM6")]


def _updater(venue: str, path: Path) -> _Updater:
    """Create one venue's updater with an empty database of its own."""
    updater: _Updater = _VENUES[venue][1](update_threshold_hours=1, force=True)
    updater.repository = DatabaseRepository(f"sqlite:///{path}")
    updater.repository.create_all()
    return updater


async def _run(updater: _Updater, catalog: _Catalog, observed_at: datetime) -> None:
    """Write one catalog that was fetched at the given time."""
    if isinstance(updater, KrakenFuturesSymbolUpdaterService):
        updater._last_fetch_observed_at = observed_at
    await updater._update_database(catalog(observed_at))


def _repository(updater: _Updater) -> DatabaseRepository:
    """Return the updater's database."""
    assert updater.repository is not None
    return updater.repository


def _facts(repository: DatabaseRepository) -> dict[str, list[str]]:
    """Describe every stored version without generated ids and times."""
    with repository.get_session() as session:
        names = {str(row.public_id): row.native_symbol for row in session.scalars(select(Symbol))}
        for row in session.scalars(select(Instrument)):
            names[str(row.public_id)] = names[row.symbol_public_id]
        ticks = {
            (row.public_id, row.timestamp): row.tick_size
            for row in session.scalars(select(InstrumentSpec))
        }
        facts: dict[str, list[str]] = {}
        for model in (
            Symbol,
            SymbolAlias,
            SymbolExchangeCapability,
            Instrument,
            InstrumentSpec,
            InstrumentOrderCapability,
            FundingRate,
            InstrumentSpecObservationSpan,
        ):
            described = []
            for row in session.scalars(select(model)):
                values = {
                    column.name: names.get(str(value), value)
                    for column in model.__table__.columns
                    if column.name not in _GENERATED
                    for value in [getattr(row, column.name)]
                }
                if isinstance(row, TemporalMixin):
                    values["is open"] = is_open_ended_version(row.known_to)
                if isinstance(row, InstrumentSpecObservationSpan):
                    values["tick size"] = ticks[row.spec_public_id, row.spec_timestamp]
                described.append(repr(values))
            facts[model.__tablename__] = sorted(described)
        return facts


@contextmanager
def _statements(repository: DatabaseRepository) -> Iterator[list[str]]:
    """Collect the statements that reach the database."""
    seen: list[str] = []

    def note(*arguments: object) -> None:
        """Keep the text of one statement."""
        seen.append(str(arguments[2]))

    event.listen(repository.engine, "before_cursor_execute", note)
    try:
        yield seen
    finally:
        event.remove(repository.engine, "before_cursor_execute", note)


@pytest.mark.parametrize(
    ("venue", "first", "changed"),
    [
        ("spot", _spot, _changed_spot),
        ("futures", _futures, _changed_futures),
        ("equities", _equities, _changed_equities),
    ],
)
async def test_updates_end_as_if_every_row_had_been_looked_up(
    venue: str, first: _Catalog, changed: _Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Store exactly what the row by row lookup would have stored.

    Given: One updater that reads the stored rows first, and one that looks up every row.
    When: Both follow a venue through unchanged, repeated, late, changed and restored catalogs.
    Then: After each update both databases hold the same versions and observations.
    """
    quick = _updater(venue, tmp_path / "quick.db")
    plain = _updater(venue, tmp_path / "plain.db")
    history = [(first, 0), (first, 1), (first, 1), (first, 14), (first, 15)]
    history += [(changed, 16), (changed, 17), (first, 18), (first, 19)]
    for catalog, hours in history:
        observed_at = _START + timedelta(hours=hours)
        await _run(quick, catalog, observed_at)
        with monkeypatch.context() as patched:
            patched.setattr(_VENUES[venue][0], "load_stored_catalog", lambda *_arguments: None)
            await _run(plain, catalog, observed_at)
        assert _facts(_repository(quick)) == _facts(_repository(plain)), hours


@pytest.mark.parametrize(
    ("venue", "catalog"),
    [
        ("spot", lambda number, at: [_pair(f"C{i}-USD", at) for i in range(number)]),
        ("futures", lambda number, _at: [_future(f"PF_C{i}USD", f"C{i}") for i in range(number)]),
        ("equities", lambda number, _at: [_share(f"C{i}.NYMEX", f"C{i}") for i in range(number)]),
    ],
)
async def test_an_unchanged_catalog_needs_no_statement_per_symbol(
    venue: str, catalog: Callable[[int, datetime], list[_Record]], tmp_path: Path
) -> None:
    """Keep the transaction short, however many symbols a venue lists.

    Given: A small and a larger catalog that are already stored.
    When: Each is updated again an hour later and once more after a long break.
    Then: Nothing has changed, and both catalogs need the same few statements.
    """
    counted: list[list[int]] = []
    for number in (2, 7):
        updater = _updater(venue, tmp_path / f"{number}.db")
        listed = partial(catalog, number)
        await _run(updater, listed, _START)
        counted.append([])
        for hours in (1, 14):
            with _statements(_repository(updater)) as seen:
                await _run(updater, listed, _START + timedelta(hours=hours))
            counted[-1].append(len(seen))
    assert counted[0] == counted[1]
    assert max(counted[0]) < 20


@pytest.fixture
async def stored_pairs(tmp_path: Path) -> DatabaseRepository:
    """Provide a database that holds three Kraken Spot pairs."""
    updater = _updater("spot", tmp_path / "pairs.db")
    pairs = ("BTC-USD", "ETH-USD", "SOL-USD")
    await _run(updater, lambda at: [_pair(native, at) for native in pairs], _START)
    return _repository(updater)


@contextmanager
def _open_update(repository: DatabaseRepository) -> Iterator[Session]:
    """Open an update of Kraken Spot that has read the stored rows."""
    with repository.get_session() as session:
        DatabaseRepository.acquire_symbol_updater_lock_sync(session)
        load_stored_catalog(session, ExchangeEnum.KRAKEN)
        yield session


def _owner(session: Session, native: str) -> str:
    """Return the public id of a stored symbol."""
    owner = session.scalar(select(Symbol.public_id).where(Symbol.native_symbol == native))
    assert owner is not None
    return owner


def _seen_again(stored: InstrumentSpec | None, seen_at: datetime) -> InstrumentSpecInput:
    """Describe a stored specification that the venue has just confirmed."""
    assert stored is not None
    values = {column.name: getattr(stored, column.name) for column in fields(InstrumentSpecInput)}
    return InstrumentSpecInput(**{**values, "spec_observed_at": seen_at})


async def test_a_row_that_this_run_has_closed_is_looked_up_again(
    stored_pairs: DatabaseRepository,
) -> None:
    """Never take a version for current that the same update has replaced.

    Given: A stored alias of BTC-USD.
    When: One update writes the same alias, then another one, then the first one again.
    Then: Only the first write is spared. The other two store new versions.
    """
    with _open_update(stored_pairs) as session:
        owner = _owner(session, "BTC-USD")
        outcomes = [
            SymbolUpdaterService._upsert_alias(
                session,
                owner,
                ExchangeEnum.KRAKEN,
                AliasChannelEnum.WS,
                name,
                datetime.now(UTC),
                str(uuid7()),
                1,
            )
            for name in ("BTC/USD", "XBT/USD", "BTC/USD")
        ]
    assert outcomes == ["unchanged", "updated", "updated"]


async def test_an_alias_string_is_free_once_its_symbol_has_given_it_up(
    stored_pairs: DatabaseRepository,
) -> None:
    """Know who holds an alias string, also after a change in the same update.

    Given: BTC-USD holds the string BTC/USD.
    When: Another symbol and BTC-USD itself want the string, before and after it was closed.
    Then: Only the other symbol has to look closer, and only while the string is held.
    """
    with _open_update(stored_pairs) as session:
        owner = _owner(session, "BTC-USD")
        other = _owner(session, "ETH-USD")
        asked = (session, AliasChannelEnum.WS, "BTC/USD")
        assert another_symbol_may_hold(*asked, other)
        assert not another_symbol_may_hold(*asked, owner)
        assert not another_symbol_may_hold(session, AliasChannelEnum.WS, "DOGE/USD", other)
        session.execute(
            update(SymbolAlias)
            .where(SymbolAlias.symbol_public_id == owner)
            .values(known_to=datetime.now(UTC))
        )
        assert not another_symbol_may_hold(*asked, other)


async def test_closed_rollover_rates_are_no_longer_stored(
    stored_pairs: DatabaseRepository,
) -> None:
    """Forget the margin rates of a pair that has just lost them.

    Given: Stored long and short rates of BTC-USD.
    When: The update closes them.
    Then: None is reported as stored any more.
    """
    with _open_update(stored_pairs) as session:
        instrument = session.scalar(
            select(Instrument.public_id).where(
                Instrument.symbol_public_id == _owner(session, "BTC-USD")
            )
        )
        assert instrument is not None
        stored = stored_rollover_rates(session, instrument)
        assert stored is not None and {rate.direction for rate in stored} == {"long", "short"}
        closed = KrakenSymbolUpdaterService._deactivate_spot_rollover_rates(
            session, instrument, datetime.now(UTC)
        )
        assert closed == 2
        assert stored_rollover_rates(session, instrument) == []


async def test_observations_are_written_in_batches_and_never_move_back(
    stored_pairs: DatabaseRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Extend the observations of unchanged specifications with few statements.

    Given: Three unchanged specifications, one of which somebody else saw even later.
    When: Their observations are written, at most two in one statement.
    Then: Two statements extend two of them, and the third keeps its later time.
    """
    monkeypatch.setattr(stored_catalog, "_SPANS_PER_UPDATE", 2)
    seen_at = _START + timedelta(hours=1)
    later = _START + timedelta(hours=2)
    last_seen = InstrumentSpecObservationSpan.last_observed_at
    with _open_update(stored_pairs) as session:
        for spec in session.scalars(select(InstrumentSpec)):
            kept = keep_unchanged_spec(
                session,
                spec.instrument_public_id,
                lambda stored: _seen_again(stored, seen_at),
            )
            assert kept
        first = session.scalar(select(InstrumentSpecObservationSpan.id).limit(1))
        session.execute(
            update(InstrumentSpecObservationSpan)
            .where(InstrumentSpecObservationSpan.id == first)
            .values(last_observed_at=later)
        )
        with _statements(stored_pairs) as statements:
            write_observations(session, SequenceTracker())
        assert len(statements) == 2
        assert sorted(session.scalars(select(last_seen))) == [seen_at, seen_at, later]


def test_everything_is_looked_up_when_nothing_was_read() -> None:
    """Fall back to the row by row lookup in a session without stored rows.

    Given: A session in which nobody has read the stored rows.
    When: A writer asks for each shortcut.
    Then: None applies, and no observation is written.
    """
    session = MagicMock(info={})
    assert another_symbol_may_hold(session, AliasChannelEnum.WS, "BTC/USD", "owner")
    assert stored_rollover_rates(session, "instrument") is None
    assert not keep_unchanged_spec(session, "instrument", MagicMock())
    write_observations(session, SequenceTracker())
    session.execute.assert_not_called()
