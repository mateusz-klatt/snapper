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
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.orm import Session

from snapper.application.updaters.symbols import base
from snapper.application.updaters.symbols import kraken
from snapper.application.updaters.symbols import kraken_equities
from snapper.application.updaters.symbols import kraken_futures
from snapper.application.updaters.symbols import stored_catalog
from snapper.application.updaters.symbols.base import SymbolUpdaterService
from snapper.application.updaters.symbols.kraken import KrakenSymbolUpdaterService
from snapper.application.updaters.symbols.kraken_alias_transfer import KrakenAliasWrite
from snapper.application.updaters.symbols.kraken_equities import KrakenEquitiesSymbolUpdaterService
from snapper.application.updaters.symbols.kraken_futures import KrakenFuturesSymbolUpdaterService
from snapper.application.updaters.symbols.stored_catalog import SpecRevision
from snapper.application.updaters.symbols.stored_catalog import another_symbol_may_hold
from snapper.application.updaters.symbols.stored_catalog import load_stored_catalog
from snapper.application.updaters.symbols.stored_catalog import revise_spec_at_the_end
from snapper.application.updaters.symbols.stored_catalog import revise_waiting_specs
from snapper.application.updaters.symbols.stored_catalog import stored_rollover_rates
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
from snapper.data.repository import TemporalVersionConflictError
from snapper.data.repository import where_open_version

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


def _in_turn(*catalogs: _Catalog) -> _Catalog:
    """List the products of several catalogs one after the other."""
    return lambda observed_at: [record for catalog in catalogs for record in catalog(observed_at)]


def _first_product(catalog: _Catalog) -> _Catalog:
    """List only the first product of a catalog."""
    return lambda observed_at: catalog(observed_at)[:1]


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
    When: Both follow a venue through unchanged, repeated, late, changed and restored catalogs,
        and through some that list a product twice, also with two different descriptions.
    Then: After each update both databases hold the same versions and observations.
    """
    quick = _updater(venue, tmp_path / "quick.db")
    plain = _updater(venue, tmp_path / "plain.db")
    twice = _in_turn(first, first)
    history = [
        (first, 0),
        (first, 1),
        (first, 1),
        (first, 14),
        (first, 16),
        (first, 15),
        (first, 2),
    ]
    history += [(changed, 15), (changed, 17), (first, 18), (first, 19), (twice, 33), (twice, 34)]
    before, after = _first_product(first), _first_product(changed)
    history += [(_in_turn(first, after), 48), (_in_turn(first, after), 49)]
    history += [(_in_turn(after, before), 50), (first, 51)]
    for catalog, hours in history:
        observed_at = _START + timedelta(hours=hours)
        await _run(quick, catalog, observed_at)
        with monkeypatch.context() as patched:
            patched.setattr(_VENUES[venue][0], "load_stored_catalog", lambda *_arguments: None)
            await _run(plain, catalog, observed_at)
        assert _facts(_repository(quick)) == _facts(_repository(plain)), hours


def _pairs_of_every_kind(number: int, observed_at: datetime) -> list[_Record]:
    """List pairs with and without margin, and pairs that only the WebSocket feed knows."""
    return [
        record
        for i in range(number)
        for record in (
            _pair(f"C{i}-USD", observed_at),
            _pair(f"N{i}-USD", observed_at, margin="false"),
            _stream(f"W{i}-USD", f"W{i}/USD", ws_only="true"),
            _stream(f"C{i}-USD-BTNL", f"C{i}/USD:BTNL", is_btnl="true"),
        )
    ]


@pytest.mark.parametrize(
    ("venue", "catalog"),
    [
        ("spot", _pairs_of_every_kind),
        ("spot", lambda number, _at: [_stream(f"W{i}-USD", f"W{i}/USD") for i in range(number)]),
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


@pytest.mark.parametrize(
    ("venue", "catalog"), [("spot", _spot), ("futures", _futures), ("equities", _equities)]
)
async def test_an_update_takes_its_time_after_it_has_the_lock(
    venue: str, catalog: _Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never write as if an update had come before the one it has waited for.

    Given: An update that waits for the lock of another one.
    When: It gets the lock and writes.
    Then: Its rows start after that.
    """
    updater = _updater(venue, tmp_path / "waits.db")
    enter = updater._enter_locked_update
    entered: list[datetime] = []

    def note_the_lock(session: Session, now: datetime) -> bool:
        """Remember when the update got the lock."""
        may_run = enter(session, now)
        entered.append(datetime.now(UTC))
        return may_run

    monkeypatch.setattr(updater, "_enter_locked_update", note_the_lock)
    await _run(updater, catalog, _START)

    with _repository(updater).get_session() as session:
        starts = session.scalars(select(Symbol.timestamp)).all()
        assert starts and min(starts) >= entered[0]


@pytest.fixture
async def spot(tmp_path: Path) -> KrakenSymbolUpdaterService:
    """Provide an updater whose database holds three Kraken Spot pairs and a token."""
    updater = _updater("spot", tmp_path / "spot.db")
    assert isinstance(updater, KrakenSymbolUpdaterService)
    await _run(updater, _stored_products, _START)
    return updater


def _stored_products(observed_at: datetime) -> list[_Record]:
    """List three pairs and a token."""
    pairs = [_pair(native, observed_at) for native in ("BTC-USD", "ETH-USD", "SOL-USD")]
    return [*pairs, _token(observed_at)]


@contextmanager
def _open_update(
    updater: _Updater, now: datetime | None = None, exchange: ExchangeEnum = ExchangeEnum.KRAKEN
) -> Iterator[Session]:
    """Open an update that has read the stored rows."""
    with _repository(updater).get_session() as session:
        DatabaseRepository.acquire_symbol_updater_lock_sync(session)
        load_stored_catalog(session, exchange, now or datetime.now(UTC))
        yield session


def _owner(session: Session, native: str) -> str:
    """Return the public id of a stored symbol."""
    owner = session.scalar(select(Symbol.public_id).where(Symbol.native_symbol == native))
    assert owner is not None
    return owner


def _name(session: Session, symbol_public_id: str, name: str, now: datetime) -> str:
    """Write the name of a pair on Kraken's WebSocket feed."""
    return SymbolUpdaterService._upsert_alias(
        session,
        symbol_public_id,
        ExchangeEnum.KRAKEN,
        AliasChannelEnum.WS,
        name,
        now,
        str(uuid7()),
        1,
    )


@pytest.mark.parametrize("column", ["timestamp", "known_to"])
@pytest.mark.parametrize(
    "model",
    [
        Symbol,
        SymbolAlias,
        SymbolExchangeCapability,
        Instrument,
        InstrumentSpec,
        InstrumentOrderCapability,
    ],
)
def test_nothing_is_spared_if_a_stored_row_reaches_beyond_the_update(
    spot: KrakenSymbolUpdaterService, model: type[TemporalMixin], column: str
) -> None:
    """Take no open row for what was valid at the time of the update if they may differ.

    Given: Stored Kraken Spot rows, one of which starts or ends a minute after the update.
    When: Updates of Kraken Spot and of another venue read the stored rows.
    Then: Kraken Spot has to look up every row. The other venue isn't affected.
    """
    now = datetime.now(UTC)
    with _repository(spot).get_session() as session:
        changed = session.execute(
            update(model)
            .where(model.id == select(func.min(model.id)).scalar_subquery())
            .values({column: now + timedelta(minutes=1)})
        )
        assert changed.rowcount == 1
        session.commit()

    with _open_update(spot, now) as session:
        assert stored_rollover_rates(session, "instrument") is None
    with _open_update(spot, now, ExchangeEnum.KRAKEN_FUTURES) as session:
        assert stored_rollover_rates(session, "instrument") == []


def test_an_update_between_two_versions_follows_the_history(
    spot: KrakenSymbolUpdaterService,
) -> None:
    """Refuse what contradicts a version that a later update has already closed.

    Given: BTC-USD was called BTC/USD until a later update renamed it to XBT/USD.
    When: An update from before that gives the old name to ETH-USD, and the new one to BTC-USD.
    Then: Both are refused.
    """
    now = datetime.now(UTC)
    with _repository(spot).get_session() as session:
        DatabaseRepository.acquire_symbol_updater_lock_sync(session)
        renamed = _name(session, _owner(session, "BTC-USD"), "XBT/USD", now + timedelta(minutes=2))
        assert renamed == "updated"
        session.commit()

    between = now + timedelta(minutes=1)
    with _open_update(spot, between) as session:
        other = _owner(session, "ETH-USD")
        old_name = KrakenAliasWrite(other, "ETH-USD", AliasChannelEnum.WS, "BTC/USD", between)
        with pytest.raises(ValueError, match="BTC/USD"):
            spot._write_kraken_alias(session, old_name)
        with pytest.raises(TemporalVersionConflictError):
            _name(session, _owner(session, "BTC-USD"), "XBT/USD", between)


def test_a_row_that_this_run_has_closed_is_looked_up_again(
    spot: KrakenSymbolUpdaterService,
) -> None:
    """Never take a version for current that the same update has replaced.

    Given: A stored alias of BTC-USD.
    When: One update writes the same alias, then another one, then the first one again.
    Then: Only the first write is spared. The other two store new versions.
    """
    with _open_update(spot) as session:
        owner = _owner(session, "BTC-USD")
        names = ("BTC/USD", "XBT/USD", "BTC/USD")
        outcomes = [_name(session, owner, name, datetime.now(UTC)) for name in names]
    assert outcomes == ["unchanged", "updated", "updated"]


def test_an_alias_string_is_free_once_its_symbol_has_given_it_up(
    spot: KrakenSymbolUpdaterService,
) -> None:
    """Know who holds an alias string, also after a change in the same update.

    Given: BTC-USD holds the string BTC/USD.
    When: Another symbol and BTC-USD itself want the string, before and after it was closed.
    Then: Only the other symbol has to look closer, and only while the string is held.
    """
    with _open_update(spot) as session:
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


def test_closed_rollover_rates_are_no_longer_stored(spot: KrakenSymbolUpdaterService) -> None:
    """Forget the margin rates of a pair that has just lost them.

    Given: Stored long and short rates of BTC-USD.
    When: The update closes them.
    Then: None is reported as stored any more.
    """
    with _open_update(spot) as session:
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


def _coarser(stored: InstrumentSpec | None) -> InstrumentSpecInput:
    """Describe a stored specification with another tick size."""
    values = {field.name: getattr(stored, field.name) for field in fields(InstrumentSpecInput)}
    return InstrumentSpecInput(**{**values, "tick_size": 0.5})


async def test_an_observation_belongs_to_the_version_that_is_open_at_the_end(
    spot: KrakenSymbolUpdaterService, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Compare a specification only when nobody can replace it any more.

    Given: An update whose venue data is the same as what was stored at its start.
    When: Another writer changes a specification before the update ends.
    Then: The venue's values are stored again, and that version has the new observation.
    """
    observed_at = _START + timedelta(hours=13)

    def change_first(session: Session) -> None:
        """Store another tick size, then end the update."""
        spec = session.scalar(select(InstrumentSpec).where(where_open_version(InstrumentSpec)))
        assert spec is not None
        changed.append(spec.instrument_public_id)
        DatabaseRepository.revise_instrument_spec_from_locked_sync(
            session,
            spec.instrument_public_id,
            (str(uuid7()), 1, datetime.now(UTC)),
            _coarser,
        )
        revise_waiting_specs(session)

    changed: list[str] = []
    monkeypatch.setattr(base, "revise_waiting_specs", change_first)
    await _run(spot, _stored_products, observed_at)

    with _repository(spot).get_session() as session:
        versions = session.scalars(
            select(InstrumentSpec)
            .where(InstrumentSpec.instrument_public_id == changed[0])
            .order_by(InstrumentSpec.id)
        ).all()
        assert [version.tick_size for version in versions] == [0.01, 0.5, 0.01]
        [current] = [version for version in versions if is_open_ended_version(version.known_to)]
        seen = session.scalars(
            select(InstrumentSpecObservationSpan.spec_timestamp).where(
                InstrumentSpecObservationSpan.instrument_public_id == changed[0],
                InstrumentSpecObservationSpan.last_observed_at == observed_at,
            )
        ).all()
        assert seen == [current.timestamp]


async def test_specifications_are_compared_in_batches(
    spot: KrakenSymbolUpdaterService, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Put no more instruments into one statement than a database takes.

    Given: Four stored specifications, and room for three in one statement.
    When: The venue lists all of them again.
    Then: Two statements lock them, and all four have the new observation. Spans that were
        extended by one statement share its last sequence number.
    """
    monkeypatch.setattr(stored_catalog, "_SPECS_PER_STATEMENT", 3)
    observed_at = _START + timedelta(hours=1)
    with _statements(_repository(spot)) as statements:
        await _run(spot, _stored_products, observed_at)
    locks = [text for text in statements if "ORDER BY instrument_specs.id" in text]
    assert len(locks) == 2
    with _repository(spot).get_session() as session:
        spans = session.scalars(select(InstrumentSpecObservationSpan)).all()
        assert [span.last_observed_at for span in spans] == [observed_at] * 4
        assert sorted(span.sequence_id for span in spans) == [7, 7, 7, 8]


def test_everything_is_looked_up_when_nothing_was_read() -> None:
    """Fall back to the row by row lookup in a session without stored rows.

    Given: A session in which nobody has read the stored rows.
    When: A writer asks for each shortcut.
    Then: None applies, and a specification is written at once.
    """
    session = MagicMock(info={})
    revision = MagicMock(spec=SpecRevision)
    assert another_symbol_may_hold(session, AliasChannelEnum.WS, "BTC/USD", "owner")
    assert stored_rollover_rates(session, "instrument") is None
    revise_spec_at_the_end(session, revision)
    revision.write.assert_called_once_with(session)
    revise_waiting_specs(session)
    session.execute.assert_not_called()
