"""Regression tests: repeated updater runs must not churn symbols.asset_type.

``symbols`` is resolved by ``native_symbol`` alone, so Kraken Spot, Polygon
and Walutomat all write the same row for a pair listed on more than one of
them. Before the shared classification landed, the Kraken updater had no
forex branch and labelled ``EUR-USD`` crypto while the other two labelled it
forex, so every run closed the previous SCD Type 2 version and opened a new
one. Production carried 5376 alternating versions out of 7948 total, which
dragged a P&L plane query past a statement timeout.

Scope, stated precisely, because the guard is narrower than the file name
suggests:

* ``asset_type`` is arbitrated. Repeated runs over identical venue payloads
  open no new version, and a disagreement converges instead of alternating.
* ``base`` and ``quote`` are NOT arbitrated. Two updaters that disagree on
  the quote leg still alternate exactly as ``asset_type`` used to, and
  ``test_quote_disagreement_still_churns_and_is_out_of_scope`` pins that
  boundary so the gap is documented rather than assumed closed.
* Stopping the churn is not the same as repairing the label. A row only
  heals when a venue that DECLARES the class publishes it; nothing else may
  relabel. ``test_kraken_alone_cannot_repair_a_mislabelled_row`` pins that,
  and it is why the production rows still need a backfill.

Every test drives the real ``_update_database`` of two or more updaters
against one database.
"""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from snapper.application.updaters.symbols.kraken import KrakenSymbolUpdaterService
from snapper.application.updaters.symbols.polygon import PolygonSymbolUpdaterService
from snapper.application.updaters.symbols.walutomat import WalutomatSymbolUpdaterService
from snapper.data.models import Symbol
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import close_and_insert_sync


class _Venues:
    """The three symbol updaters that contend for one ``symbols`` row."""

    def __init__(self, repository: DatabaseRepository) -> None:
        """Bind one shared repository to a Kraken, Polygon and Walutomat updater.

        Args:
            repository: Test database shared by all three updaters, mirroring
                production where they write the same table.
        """
        self.kraken = KrakenSymbolUpdaterService(update_threshold_hours=1, force=True)
        self.kraken.repository = repository
        self.polygon = PolygonSymbolUpdaterService(update_threshold_hours=1, force=True)
        self.polygon.repository = repository
        self.walutomat = WalutomatSymbolUpdaterService(update_threshold_hours=1, force=True)
        self.walutomat.repository = repository

    async def run_cycle(
        self,
        kraken_records: list[dict[str, Any]],
        polygon_records: list[dict[str, Any]],
        walutomat_records: list[dict[str, Any]],
    ) -> None:
        """Run every updater once, in the order the scheduler runs them.

        Args:
            kraken_records: Kraken Spot payload for this cycle.
            polygon_records: Polygon payload for this cycle.
            walutomat_records: Walutomat payload for this cycle.
        """
        await self.kraken._update_database(kraken_records)
        await self.polygon._update_database(polygon_records)
        await self.walutomat._update_database(walutomat_records)


@pytest.fixture
def venues(tmp_path: Path) -> Iterator[tuple[_Venues, DatabaseRepository]]:
    """Provide the three updaters bound to one fresh test database."""
    repository = DatabaseRepository(f"sqlite:///{tmp_path / 'asset_type_stability.sqlite'}")
    repository.create_all()
    yield _Venues(repository), repository
    repository.engine.dispose()


def _symbol_versions(repository: DatabaseRepository, native_symbol: str) -> list[Symbol]:
    """Return every SCD2 version of one symbol, closed and active alike.

    Args:
        repository: Test database to read.
        native_symbol: Native symbol whose version history is wanted.

    Returns:
        All ``symbols`` rows for that native symbol.
    """
    with repository.get_session() as session:
        return list(
            session.execute(select(Symbol).where(Symbol.native_symbol == native_symbol))
            .scalars()
            .all()
        )


def _active_asset_type(repository: DatabaseRepository, native_symbol: str) -> str:
    """Return the ``asset_type`` on the currently active version of a symbol.

    Args:
        repository: Test database to read.
        native_symbol: Native symbol to resolve.

    Returns:
        The ``asset_type`` string on the row no later version has closed.
    """
    now = datetime.now(UTC)
    with repository.get_session() as session:
        row = session.execute(
            select(Symbol).where(
                Symbol.native_symbol == native_symbol,
                Symbol.timestamp <= now,
                Symbol.known_to > now,
            )
        ).scalar_one()
        return str(row.asset_type)


def _seed_contested_row(
    repository: DatabaseRepository,
    native_symbol: str,
    base: str,
    quote: str,
) -> None:
    """Seed the exact shape the production defect left behind.

    Writes a first version labelled forex, then closes it and inserts an
    active version labelled crypto through the same ``close_and_insert_sync``
    the updaters use. The result is a row with closed history and a wrong
    active label, which is what the 13 affected production pairs look like
    now and what a test starting from an empty database never exercises.

    Args:
        repository: Test database to seed.
        native_symbol: Native symbol to create.
        base: Base currency code.
        quote: Quote currency code.
    """
    seeded_at = datetime(2026, 1, 1, tzinfo=UTC)
    with repository.get_session() as session:
        session.add(
            Symbol(
                native_symbol=native_symbol,
                base=base,
                quote=quote,
                asset_type="forex",
                created_at=seeded_at,
                timestamp=seeded_at,
                session_id="seed",
                sequence_id=1,
            )
        )
        session.flush()
        close_and_insert_sync(
            session=session,
            model=Symbol,
            match_filters=[Symbol.native_symbol == native_symbol],
            new_values={
                "native_symbol": native_symbol,
                "base": base,
                "quote": quote,
                "asset_type": "crypto",
                "created_at": seeded_at,
                "session_id": "seed",
                "sequence_id": 2,
            },
            bus_time=datetime(2026, 1, 2, tzinfo=UTC),
        )
        session.commit()


def _kraken_pair(native: str, base: str, quote: str) -> dict[str, Any]:
    """Build one Kraken Spot REST record for a plain currency pair.

    Args:
        native: Native symbol.
        base: Normalized base currency.
        quote: Normalized quote currency.

    Returns:
        A record shaped like ``_build_mappings_from_rest`` output.
    """
    return {
        "native_symbol": native,
        "kraken_websocket_symbol": f"{base}/{quote}",
        "kraken_rest_symbol": f"{base}{quote}",
        "ccxt_symbol": f"{base}/{quote}",
        "base_currency": base,
        "quote_currency": quote,
        "asset_class": "currency",
        "margin": "false",
    }


@pytest.mark.asyncio
async def test_forex_pair_survives_two_full_cycles_with_one_version(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify EUR-USD keeps a single forex version across two full cycles.

    Given: Kraken, Polygon and Walutomat all publishing EUR-USD,
    When: Every updater runs twice over identical venue payloads,
    Then: The symbol has exactly one SCD2 version and it is forex.

    This is the regression against the shipped defect: on the pre-fix code
    Kraken wrote crypto and the other two wrote forex, producing four
    versions here and an unbounded number in production. It exercises the
    classifier, not the arbitration layer — all three venues agree here, so
    nothing is ever suppressed. Arbitration is pinned separately by the
    healing and repair tests below.
    """
    updaters, repository = venues
    kraken_records = [_kraken_pair("EUR-USD", "EUR", "USD")]
    polygon_records: list[dict[str, Any]] = [
        {
            "ticker": "C:EURUSD",
            "market": "fx",
            "base_currency_symbol": "EUR",
            "currency_symbol": "USD",
        }
    ]
    walutomat_records: list[dict[str, Any]] = [
        {
            "native_symbol": "EUR-USD",
            "base": "EUR",
            "quote": "USD",
            "symbol": "EUR/USD",
            "walutomat_rest_symbol": "EURUSD",
        }
    ]

    await updaters.run_cycle(kraken_records, polygon_records, walutomat_records)
    await updaters.run_cycle(kraken_records, polygon_records, walutomat_records)

    versions = _symbol_versions(repository, "EUR-USD")
    assert len(versions) == 1
    assert versions[0].asset_type == "forex"


@pytest.mark.asyncio
async def test_crypto_pair_survives_two_full_cycles_with_one_version(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify BTC-USD keeps a single crypto version across two full cycles.

    Given: Kraken and Polygon both publishing BTC-USD,
    When: Both updaters run twice over identical venue payloads,
    Then: The symbol has exactly one SCD2 version and it is crypto, proving
        the forex branch did not swallow fiat-quoted crypto pairs.
    """
    updaters, repository = venues
    kraken_records = [_kraken_pair("BTC-USD", "BTC", "USD")]
    polygon_records: list[dict[str, Any]] = [
        {
            "ticker": "X:BTCUSD",
            "market": "crypto",
            "base_currency_symbol": "BTC",
            "currency_symbol": "USD",
        }
    ]

    await updaters.run_cycle(kraken_records, polygon_records, [])
    await updaters.run_cycle(kraken_records, polygon_records, [])

    versions = _symbol_versions(repository, "BTC-USD")
    assert len(versions) == 1
    assert versions[0].asset_type == "crypto"


@pytest.mark.asyncio
async def test_equity_survives_two_full_cycles_with_one_version(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify a tokenized equity keeps a single equity version.

    Given: Kraken serving NVDA from its tokenized-asset catalog and Polygon
        serving the same ticker with ``market=stocks``,
    When: Both updaters run twice over identical venue payloads,
    Then: The symbol has exactly one SCD2 version and it is equity, because
        both venues declare the class outright and agree.
    """
    updaters, repository = venues
    kraken_records: list[dict[str, Any]] = [
        {
            "native_symbol": "NVDA",
            "kraken_websocket_symbol": "NVDAx/USD",
            "kraken_rest_symbol": "NVDAxUSD",
            "ccxt_symbol": None,
            "base_currency": "NVDA",
            "quote_currency": "USD",
            "asset_class": "tokenized_asset",
        }
    ]
    polygon_records: list[dict[str, Any]] = [
        {"ticker": "NVDA", "market": "stocks", "currency_symbol": "USD"}
    ]

    await updaters.run_cycle(kraken_records, polygon_records, [])
    await updaters.run_cycle(kraken_records, polygon_records, [])

    versions = _symbol_versions(repository, "NVDA")
    assert len(versions) == 1
    assert versions[0].asset_type == "equity"


@pytest.mark.asyncio
async def test_pair_without_venue_metadata_is_stable(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify a record carrying no venue class metadata still never churns.

    Given: A Kraken WS-only style record and a Polygon record with neither a
        ``market`` field nor a namespace prefix,
    When: Both updaters run twice,
    Then: The symbol has exactly one SCD2 version. The label comes from the
        deterministic fallback tier, and because that tier may never relabel
        an existing row it cannot start an alternation even when it is wrong.
    """
    updaters, repository = venues
    kraken_records: list[dict[str, Any]] = [
        {
            "native_symbol": "SOL-USDT",
            "kraken_websocket_symbol": "SOL/USDT",
            "kraken_rest_symbol": "SOLUSDT",
            "ccxt_symbol": "SOL/USDT",
            "base_currency": "SOL",
            "quote_currency": "USDT",
            "asset_class": "currency",
            "margin": "false",
        }
    ]
    polygon_records: list[dict[str, Any]] = [
        {"ticker": "SOL-USDT", "base_currency_symbol": "SOL", "currency_symbol": "USDT"}
    ]

    await updaters.run_cycle(kraken_records, polygon_records, [])
    await updaters.run_cycle(kraken_records, polygon_records, [])

    versions = _symbol_versions(repository, "SOL-USDT")
    assert len(versions) == 1
    assert versions[0].asset_type == "crypto"


@pytest.mark.asyncio
async def test_declaring_venue_heals_a_production_shaped_crypto_row(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify a real production row shape converges and then stops moving.

    Given: EUR-USD seeded exactly as production left it — a closed forex
        version plus an ACTIVE crypto version, not an empty table,
    When: The Kraken updater runs, then a declaring venue publishes the pair,
        then two further full cycles run,
    Then: Kraken alone leaves the history untouched, the declaring venue
        relabels it forex once, and no further version is ever opened.

    This is the test the empty-database healing case could not give: it
    starts from the state a backfill would have to operate on and proves the
    repair is bounded at exactly one new version.
    """
    updaters, repository = venues
    _seed_contested_row(repository, "EUR-USD", "EUR", "USD")
    assert len(_symbol_versions(repository, "EUR-USD")) == 2
    assert _active_asset_type(repository, "EUR-USD") == "crypto"

    kraken_records = [_kraken_pair("EUR-USD", "EUR", "USD")]
    await updaters.kraken._update_database(kraken_records)
    assert len(_symbol_versions(repository, "EUR-USD")) == 2
    assert _active_asset_type(repository, "EUR-USD") == "crypto"

    polygon_records: list[dict[str, Any]] = [
        {
            "ticker": "C:EURUSD",
            "market": "fx",
            "base_currency_symbol": "EUR",
            "currency_symbol": "USD",
        }
    ]
    await updaters.polygon._update_database(polygon_records)
    assert len(_symbol_versions(repository, "EUR-USD")) == 3
    assert _active_asset_type(repository, "EUR-USD") == "forex"

    await updaters.run_cycle(kraken_records, polygon_records, [])
    await updaters.run_cycle(kraken_records, polygon_records, [])

    assert len(_symbol_versions(repository, "EUR-USD")) == 3
    assert _active_asset_type(repository, "EUR-USD") == "forex"


@pytest.mark.asyncio
async def test_kraken_alone_cannot_repair_a_mislabelled_row(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify the guard stops churn without repairing the stored label.

    Given: EUR-USD seeded in the production shape, with an active crypto
        label, and no declaring venue publishing it,
    When: The Kraken updater runs three times,
    Then: The history never grows and the label stays crypto.

    This is a contract, not an oversight. Kraken classifies a currency pair
    from the currency codes alone, which is FALLBACK evidence, and fallback
    evidence may create a row but never relabel one. The consequence must be
    stated where it can be read: for any pair no declaring venue lists, this
    slice stops the alternation and a backfill — not another updater run —
    is what corrects the label.
    """
    updaters, repository = venues
    _seed_contested_row(repository, "EUR-USD", "EUR", "USD")
    kraken_records = [_kraken_pair("EUR-USD", "EUR", "USD")]

    for _ in range(3):
        await updaters.kraken._update_database(kraken_records)

    assert len(_symbol_versions(repository, "EUR-USD")) == 2
    assert _active_asset_type(repository, "EUR-USD") == "crypto"


@pytest.mark.asyncio
async def test_contested_symbol_converges_to_the_declaring_venue(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify BOB-USD converges even though the venues mean different assets.

    Given: Kraken listing a token named BOB against USD and Polygon listing
        ``C:BOBUSD``, the Bolivian boliviano, under the same native symbol,
    When: Both updaters run twice,
    Then: The row reaches forex after exactly one relabel and stays there.

    BOB is deliberately off the fiat allow-list, so Kraken labels its token
    crypto and Polygon's declared ``fx`` wins the shared row. The label is
    right for Polygon and wrong for Kraken because the two venues are
    describing different real-world assets — an identity collision that only
    splitting the native symbol can fix. What this slice guarantees is the
    narrower thing: the disagreement costs one version, not one per run.
    """
    updaters, repository = venues
    kraken_records = [_kraken_pair("BOB-USD", "BOB", "USD")]
    polygon_records: list[dict[str, Any]] = [
        {
            "ticker": "C:BOBUSD",
            "market": "fx",
            "base_currency_symbol": "BOB",
            "currency_symbol": "USD",
        }
    ]

    await updaters.run_cycle(kraken_records, polygon_records, [])
    assert _active_asset_type(repository, "BOB-USD") == "forex"

    await updaters.run_cycle(kraken_records, polygon_records, [])

    versions = _symbol_versions(repository, "BOB-USD")
    assert len(versions) == 2
    assert _active_asset_type(repository, "BOB-USD") == "forex"


@pytest.mark.asyncio
async def test_quote_disagreement_still_churns_and_is_out_of_scope(
    venues: tuple[_Venues, DatabaseRepository],
) -> None:
    """Verify the guard covers asset_type only, and pin what it leaves open.

    Given: Kraken serving tokenized NVDA with quote USD and Polygon serving
        the same ticker with no currency field at all, so its quote is None,
    When: Both updaters run two full cycles,
    Then: ``asset_type`` never moves off equity, but the version count grows
        on every cycle because ``base``/``quote`` are not arbitrated.

    This test asserts a defect on purpose. It is the boundary of the slice:
    the identical failure shape survives in a different column, nothing
    detects it today, and a future fix that closes it must delete this test
    rather than discover the gap in production. If it starts failing because
    the count stopped growing, that is the fix landing, not a regression.
    """
    updaters, repository = venues
    kraken_records: list[dict[str, Any]] = [
        {
            "native_symbol": "NVDA",
            "kraken_websocket_symbol": "NVDAx/USD",
            "kraken_rest_symbol": "NVDAxUSD",
            "ccxt_symbol": None,
            "base_currency": "NVDA",
            "quote_currency": "USD",
            "asset_class": "tokenized_asset",
        }
    ]
    polygon_records: list[dict[str, Any]] = [{"ticker": "NVDA", "market": "stocks"}]

    await updaters.run_cycle(kraken_records, polygon_records, [])
    after_first = _symbol_versions(repository, "NVDA")
    await updaters.run_cycle(kraken_records, polygon_records, [])
    after_second = _symbol_versions(repository, "NVDA")

    assert len(after_first) == 2
    assert len(after_second) == 4
    assert {row.asset_type for row in after_second} == {"equity"}
