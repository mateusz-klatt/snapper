"""Verify the paper-to-Kraken source mapping across migration 0080.

The migration exists so a paper holding can be priced. These tests therefore
check the migration through the two production lookups that price it: the P&L
price-reference proof with its mark candle read, and the position mark overlay.
"""

import asyncio
import json
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest
from alembic import command
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import Engine
from sqlalchemy import Row
from sqlalchemy import create_engine
from sqlalchemy import delete
from sqlalchemy import insert
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.application.portfolio.pnl_timeline_service import PnlAnchorEvidenceError
from snapper.application.portfolio.pnl_timeline_service import _partition_series_price_refs
from snapper.application.portfolio.pnl_timeline_service import ensure_wallet_pnl_anchor
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PnlTimelineOpeningExecutionRow
from snapper.data.repository_types import PortfolioPnlAnchorRow
from tests.application.portfolio.test_pnl_timeline_service import FakeRepo
from tests.data.conftest import make_alembic_config

_CREATED = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
_FILL = datetime(2026, 7, 12, 20, 4, tzinfo=UTC)
_BAR_OPEN = datetime(2026, 12, 8, 8, 6, tzinfo=UTC)
_AS_OF = datetime(2026, 12, 8, 8, 7, 30, tzinfo=UTC)
_SEED_SESSION = "00000000-0000-7000-8000-0000000000a1"
_MIGRATION_SESSION = "00000000-0000-7000-8000-000000000080"
_WALLET = "00000000-0000-7000-8000-0000000000a2"

_BTC = str(uuid7())
_ETH = str(uuid7())
_KRAKEN_BTC = str(uuid7())
_PAPER_BTC = str(uuid7())
_PAPER_ETH = str(uuid7())
_COINBASE_ETH = str(uuid7())


def _seed(engine: Engine) -> None:
    """Insert one mappable paper instrument and one without a Kraken twin.

    BTC-USD exists on Kraken, with a finalized one-minute bar, and on paper.
    ETH-USD exists on paper and on another real venue only.

    Args:
        engine: Engine bound to a head-migrated scratch database.
    """
    temporal = {"session_id": _SEED_SESSION, "timestamp": _CREATED}
    with engine.begin() as connection:
        connection.execute(delete(Symbol).where(Symbol.native_symbol.in_(("BTC-USD", "ETH-USD"))))
        connection.execute(
            insert(Symbol),
            [
                {
                    "public_id": public_id,
                    "native_symbol": native_symbol,
                    "base": native_symbol.split("-")[0],
                    "quote": "USD",
                    "created_at": _CREATED,
                    "sequence_id": sequence,
                    **temporal,
                }
                for sequence, (public_id, native_symbol) in enumerate(
                    [(_BTC, "BTC-USD"), (_ETH, "ETH-USD")], start=1
                )
            ],
        )
        connection.execute(
            insert(Instrument),
            [
                {
                    "public_id": public_id,
                    "symbol_public_id": symbol_public_id,
                    "exchange": exchange,
                    "sequence_id": sequence,
                    **temporal,
                }
                for sequence, (public_id, symbol_public_id, exchange) in enumerate(
                    [
                        (_KRAKEN_BTC, _BTC, "kraken"),
                        (_PAPER_BTC, _BTC, "paper"),
                        (_PAPER_ETH, _ETH, "paper"),
                        (_COINBASE_ETH, _ETH, "coinbase"),
                    ],
                    start=3,
                )
            ],
        )
        connection.execute(
            insert(Candle).values(
                instrument_public_id=_KRAKEN_BTC,
                open_at=_BAR_OPEN,
                timeframe="1m",
                open=47600.0,
                high=47700.0,
                low=47500.0,
                close=47650.0,
                volume=1.0,
                session_id=_SEED_SESSION,
                sequence_id=7,
                timestamp=_BAR_OPEN + timedelta(minutes=1),
            )
        )


def _versions(
    engine: Engine,
) -> list[Row[tuple[int, str, int, str, str | None, datetime, datetime]]]:
    """Read every instrument version in insertion order.

    Args:
        engine: Engine bound to the scratch database.

    Returns:
        Row id, identity, provenance sequence, venue, source, validity start and
        validity end.
    """
    with engine.connect() as connection:
        return list(
            connection.execute(
                select(
                    Instrument.id,
                    Instrument.public_id,
                    Instrument.sequence_id,
                    Instrument.exchange,
                    Instrument.source_exchange,
                    Instrument.timestamp,
                    Instrument.known_to,
                ).order_by(Instrument.id)
            ).all()
        )


def _revision(engine: Engine) -> str | None:
    """Return the database's current Alembic revision.

    Args:
        engine: Engine bound to the scratch database.

    Returns:
        The stamped revision.
    """
    with engine.connect() as connection:
        return MigrationContext.configure(connection).get_current_revision()


async def _priced(db_path: Path, instrument_public_id: str) -> tuple[str, list[float], str | None]:
    """Price one paper holding through the production P&L and position lookups.

    The P&L side proves the instrument's price reference over a fill booked long
    before the migration ran, then reads mark candles for the proven reference,
    exactly as anchor derivation does. The position side resolves the instrument
    the mark overlay values the holding with.

    Args:
        db_path: The scratch database file.
        instrument_public_id: The paper instrument held.

    Returns:
        The proven reference's candle venue, the mark closes it resolves to, and
        the instrument identity the position overlay marks from.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        refs = await repository.get_instrument_symbol_refs([instrument_public_id], _AS_OF)
        trusted, untrusted = _partition_series_price_refs(
            {instrument_public_id: (_FILL, _FILL)},
            refs,
        )
        assert untrusted == {}
        candles = await repository.get_pnl_timeline_candles(
            trusted,
            _BAR_OPEN - timedelta(minutes=1),
            _BAR_OPEN,
            _AS_OF,
        )
        async with repository.session() as session:
            valuation = await SQLAlchemyRepository._position_valuation_instrument(
                session,
                instrument_public_id,
            )
        closes = [row["close"] for row in candles if row["close"] is not None]
        return trusted[0]["exchange"], closes, valuation
    finally:
        await repository.engine.dispose()


def _cycle(config: Config, target: str) -> None:
    """Re-run the upgrade as a retried deploy would.

    Args:
        config: Alembic configuration bound to the scratch database.
        target: Revision to stamp before upgrading to head again.
    """
    command.stamp(config, target)
    command.upgrade(config, "0080")


def test_0080_maps_source_less_paper_instruments_to_their_kraken_twin(
    migrated_db_path: Path,
) -> None:
    """Map, retry, reverse and re-apply the paper source correction.

    Given: A paper BTC-USD instrument with no source and a Kraken twin that owns
        a finalized one-minute bar, and a paper ETH-USD instrument whose only
        twin is on another venue.
    When: 0080 is applied, retried, downgraded and applied again.
    Then: Before it, the holding resolves to the empty paper series and has no
        position mark. After it, a fill booked before the migration proves a
        Kraken reference, the mark read returns the Kraken close and the position
        overlay marks from the Kraken instrument. The source-less version is
        closed with an empty interval, not updated. The retry changes nothing,
        ETH-USD is never touched, the downgrade restores every row exactly, and
        the second upgrade maps again.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    try:
        command.downgrade(config, "0080")
        assert _revision(engine) == "0080"
        _seed(engine)
        seeded = _versions(engine)
        assert asyncio.run(_priced(migrated_db_path, _PAPER_BTC)) == ("paper", [], None)

        _cycle(config, "0079")

        mapped = _versions(engine)
        assert [tuple(row) for row in mapped if row.public_id != _PAPER_BTC] == [
            tuple(row) for row in seeded if row.public_id != _PAPER_BTC
        ]
        closed, successor = [row for row in mapped if row.public_id == _PAPER_BTC]
        assert (closed.source_exchange, closed.timestamp, closed.known_to) == (
            None,
            _CREATED,
            _CREATED,
        )
        assert (successor.source_exchange, successor.timestamp, successor.known_to) == (
            "kraken",
            _CREATED,
            KNOWN_TO_MAX,
        )
        assert successor.sequence_id == closed.id
        assert asyncio.run(_priced(migrated_db_path, _PAPER_BTC)) == (
            "kraken",
            [47650.0],
            _KRAKEN_BTC,
        )
        assert asyncio.run(_priced(migrated_db_path, _PAPER_ETH)) == ("paper", [], None)

        _cycle(config, "0079")
        assert _versions(engine) == mapped

        command.downgrade(config, "0079")
        assert _revision(engine) == "0079"
        assert _versions(engine) == seeded
        assert asyncio.run(_priced(migrated_db_path, _PAPER_BTC)) == ("paper", [], None)

        command.upgrade(config, "0080")
        assert _revision(engine) == "0080"
        assert asyncio.run(_priced(migrated_db_path, _PAPER_BTC)) == (
            "kraken",
            [47650.0],
            _KRAKEN_BTC,
        )
    finally:
        engine.dispose()


def test_0080_is_a_no_op_without_a_kraken_twin(migrated_db_path: Path) -> None:
    """Leave a database alone when no paper instrument has a Kraken twin.

    Given: A paper instrument whose Kraken twin was closed before the upgrade.
    When: 0080 is applied and then downgraded.
    Then: No instrument version is written, closed or removed in either direction.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    try:
        _seed(engine)
        with engine.begin() as connection:
            connection.execute(
                update(Instrument)
                .where(Instrument.public_id == _KRAKEN_BTC)
                .values(known_to=_CREATED + timedelta(days=1))
            )
        before = _versions(engine)

        _cycle(config, "0079")
        assert _versions(engine) == before

        command.downgrade(config, "0079")
        assert _versions(engine) == before
    finally:
        engine.dispose()


def test_0080_downgrade_keeps_a_later_application_revision(migrated_db_path: Path) -> None:
    """Reverse only the migration's own row after the application revised it.

    Given: 0080 mapped a paper instrument, and the application later closed that
        successor and wrote its own version of the instrument.
    When: 0080 is downgraded.
    Then: The successor is removed, the source-less version takes over its
        validity up to the application's revision, and the application's version
        is left as written.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    revised_at = datetime(2026, 12, 9, tzinfo=UTC)
    try:
        _seed(engine)
        _cycle(config, "0079")
        with engine.begin() as connection:
            connection.execute(
                update(Instrument)
                .where(Instrument.session_id == _MIGRATION_SESSION)
                .values(known_to=revised_at)
            )
            connection.execute(
                insert(Instrument).values(
                    public_id=_PAPER_BTC,
                    symbol_public_id=_BTC,
                    exchange="paper",
                    source_exchange="coinbase",
                    session_id=_SEED_SESSION,
                    sequence_id=8,
                    timestamp=revised_at,
                )
            )

        command.downgrade(config, "0079")

        history = [
            (row.source_exchange, row.timestamp, row.known_to)
            for row in _versions(engine)
            if row.public_id == _PAPER_BTC
        ]
        assert history == [
            (None, _CREATED, revised_at),
            ("coinbase", revised_at, KNOWN_TO_MAX),
        ]
    finally:
        engine.dispose()


def _add_btc_twin(engine: Engine, exchange: str, sequence: int) -> None:
    """Insert one more active BTC-USD instrument on a real venue.

    Args:
        engine: Engine bound to the scratch database.
        exchange: Venue of the extra twin.
        sequence: Bus sequence of the inserted row.
    """
    with engine.begin() as connection:
        connection.execute(
            insert(Instrument).values(
                public_id=str(uuid7()),
                symbol_public_id=_BTC,
                exchange=exchange,
                session_id=_SEED_SESSION,
                sequence_id=sequence,
                timestamp=_CREATED,
            )
        )


def _close_kraken_twin(engine: Engine) -> None:
    """Close the seeded Kraken BTC-USD instrument.

    Args:
        engine: Engine bound to the scratch database.
    """
    with engine.begin() as connection:
        connection.execute(
            update(Instrument)
            .where(Instrument.public_id == _KRAKEN_BTC)
            .values(known_to=_CREATED + timedelta(days=1))
        )


def _allow_duplicate_active_twins(engine: Engine) -> None:
    """Drop the index that normally forbids two active twins on one venue.

    Args:
        engine: Engine bound to the scratch database.
    """
    with engine.begin() as connection:
        connection.execute(text("DROP INDEX uq_instrument_spid_exchange"))


@pytest.mark.parametrize(
    ("kraken_twins", "polygon_twins", "mapped"),
    [
        pytest.param(1, 1, True, id="kraken-and-polygon"),
        pytest.param(2, 0, False, id="two-kraken"),
        pytest.param(0, 1, False, id="polygon-only"),
    ],
)
def test_0080_maps_only_with_exactly_one_active_kraken_twin(
    migrated_db_path: Path,
    kraken_twins: int,
    polygon_twins: int,
    mapped: bool,
) -> None:
    """Map a paper instrument only when its Kraken twin is unambiguous.

    Given: A source-less paper BTC-USD instrument whose symbol has the given
        numbers of active Kraken and Polygon twins.
    When: 0080 is applied.
    Then: One Kraken twin maps the instrument to Kraken whatever Polygon holds.
        No Kraken twin, or two of them, leaves every instrument version exactly
        as it was.

    Args:
        migrated_db_path: Head-migrated scratch database.
        kraken_twins: Active Kraken instruments for the symbol.
        polygon_twins: Active Polygon instruments for the symbol.
        mapped: Whether the paper instrument must receive the Kraken source.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    try:
        _seed(engine)
        if kraken_twins == 0:
            _close_kraken_twin(engine)
        if kraken_twins == 2:
            _allow_duplicate_active_twins(engine)
            _add_btc_twin(engine, "kraken", 8)
        if polygon_twins:
            _add_btc_twin(engine, "polygon", 9)
        before = _versions(engine)

        _cycle(config, "0079")

        after = _versions(engine)
        sources = [row.source_exchange for row in after if row.public_id == _PAPER_BTC]
        if mapped:
            assert sources == [None, "kraken"]
            assert asyncio.run(_priced(migrated_db_path, _PAPER_BTC)) == (
                "kraken",
                [47650.0],
                _KRAKEN_BTC,
            )
        else:
            assert after == before
    finally:
        engine.dispose()


def test_0080_downgrade_reopens_only_the_recorded_predecessor(migrated_db_path: Path) -> None:
    """Restore the superseded version by its recorded id, not by its shape.

    Given: The paper BTC-USD history also holds an older source-less version
        closed at its own start, at the same instant as the active version.
    When: 0080 is applied and downgraded.
    Then: The upgrade supersedes only the active version and records its id;
        the downgrade reopens that version alone and leaves the older empty one
        closed, so the history matches the seed exactly.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    try:
        _seed(engine)
        with engine.begin() as connection:
            connection.execute(
                insert(Instrument).values(
                    public_id=_PAPER_BTC,
                    symbol_public_id=_BTC,
                    exchange="paper",
                    session_id=_SEED_SESSION,
                    sequence_id=8,
                    timestamp=_CREATED,
                    known_to=_CREATED,
                )
            )
        seeded = _versions(engine)
        active = next(
            row for row in seeded if row.public_id == _PAPER_BTC and row.known_to == KNOWN_TO_MAX
        )

        _cycle(config, "0079")

        successors = [row for row in _versions(engine) if row.public_id == _PAPER_BTC]
        assert [(row.source_exchange, row.known_to) for row in successors] == [
            (None, _CREATED),
            (None, _CREATED),
            ("kraken", KNOWN_TO_MAX),
        ]
        assert successors[-1].sequence_id == active.id

        command.downgrade(config, "0079")
        assert _versions(engine) == seeded
    finally:
        engine.dispose()


class _MigratedRefsRepo(FakeRepo):
    """Serve price references and mark candles from the migrated database.

    Every other read the anchor derivation makes comes from the canned double,
    so the opening mark is proven by the production instrument and candle reads.
    """

    def __init__(
        self,
        repository: SQLAlchemyRepository,
        executions: Sequence[PnlTimelineOpeningExecutionRow],
    ) -> None:
        """Bind the real repository and the canned paper execution prefix.

        Args:
            repository: Repository over the migrated scratch database.
            executions: Execution rows the anchor replays.
        """
        super().__init__(executions=list(executions), has_anchor=False)
        self._repository = repository

    async def get_instrument_symbol_refs(
        self, instrument_public_ids: Sequence[str], as_of: datetime
    ) -> list[InstrumentSymbolRefRow]:
        """Read the references from the migrated database."""
        await super().get_instrument_symbol_refs(instrument_public_ids, as_of)
        return await self._repository.get_instrument_symbol_refs(instrument_public_ids, as_of)

    async def get_pnl_timeline_candles(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Read the mark candles from the migrated database."""
        await super().get_pnl_timeline_candles(refs, start, end, as_of)
        return await self._repository.get_pnl_timeline_candles(refs, start, end, as_of)


_PAPER_BUY: PnlTimelineOpeningExecutionRow = {
    "public_id": "execution-paper-btc-1",
    "instrument_public_id": _PAPER_BTC,
    "exchange": "paper",
    "scope_sequence": 1,
    "order_public_id": "order-paper-btc-1",
    "client_order_id": "client-paper-btc-1",
    "shard_key": f"paper:paper:{_PAPER_BTC}:untagged",
    "side": "buy",
    "status": "filled",
    "size": 0.5,
    "price": 47000.0,
    "fee": 0.0,
    "fee_asset": "USD",
    "executed_at": None,
    "timestamp": _FILL,
    "exec_id": "exec-paper-btc-1",
    "trade_id": "trade-paper-btc-1",
}
"""A paper BTC-USD buy booked months before the migration and still held."""


async def _mint_anchor(db_path: Path) -> PortfolioPnlAnchorRow:
    """Mint the paper scope's activation anchor one minute after the Kraken bar.

    Args:
        db_path: The scratch database file.

    Returns:
        The anchor the production derivation records.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        repo = _MigratedRefsRepo(repository, [_PAPER_BUY])
        return await ensure_wallet_pnl_anchor(
            repo,
            _WALLET,
            "paper",
            "USD",
            _BAR_OPEN + timedelta(minutes=1),
            _AS_OF,
        )
    finally:
        await repository.engine.dispose()


def test_0080_alone_lets_the_paper_activation_anchor_mint(migrated_db_path: Path) -> None:
    """Prove that the mapping alone repairs the paper P&L activation anchor.

    Given: A paper BTC-USD position bought months earlier and held at the
        activation minute ``t0``, a Kraken one-minute bar opening at
        ``t0 - 1m``, and a BTC-USD symbol version that starts before the paper
        instrument existed.
    When: The activation anchor is minted before and after 0080.
    Then: Before it the exact opening-mark path refuses the anchor because the
        paper venue has no bar. After it the only reference is the Kraken one,
        with no empty paper reference left by the superseded version, and the
        anchor marks the position at the Kraken close of exactly ``t0 - 1m``.
    """
    url = f"sqlite:///{migrated_db_path}"
    config = make_alembic_config(url)
    engine = create_engine(url)
    try:
        _seed(engine)
        with engine.begin() as connection:
            connection.execute(
                update(Symbol)
                .where(Symbol.public_id == _BTC)
                .values(timestamp=_CREATED - timedelta(days=1))
            )
        with pytest.raises(PnlAnchorEvidenceError, match="opening mark evidence is incomplete"):
            asyncio.run(_mint_anchor(migrated_db_path))

        _cycle(config, "0079")

        refs = asyncio.run(_refs(migrated_db_path))
        assert [(ref["exchange"], ref["valid_from"], ref["valid_to"]) for ref in refs] == [
            ("kraken", _CREATED, KNOWN_TO_MAX)
        ]
        anchor = asyncio.run(_mint_anchor(migrated_db_path))
        pools = json.loads(anchor["opening_basket_json"] or "")["pools"]
        assert [(pool["t0_mark"], pool["historical_entry_price"]) for pool in pools] == [
            (47650.0, 47000.0)
        ]
        assert anchor["unrealized_pnl"] == 0.5 * (47650.0 - 47000.0)
    finally:
        engine.dispose()


async def _refs(db_path: Path) -> list[InstrumentSymbolRefRow]:
    """Read the paper BTC-USD price references at the read horizon.

    Args:
        db_path: The scratch database file.

    Returns:
        Every reference interval the P&L proof sees.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        return await repository.get_instrument_symbol_refs([_PAPER_BTC], _AS_OF)
    finally:
        await repository.engine.dispose()
