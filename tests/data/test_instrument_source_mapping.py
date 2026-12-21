"""Source→paper instrument identity mapping (PnL Phase 1).

Pins ``ensure_instrument``'s ``source_exchange`` authoring semantics
(create-with-source, idempotence, SCD2 revision preserving identity and
``requires_ai_review``, None-never-clears) and the clock-free
``resolve_source_instrument_public_id`` resolver.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.repository import OrderIdentityScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _historical_shard_key_for_symbol
from snapper.data.repository import _project_fill_witness_to_destination_shard
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id


async def _repo_with_symbol(tmp_path: Path, name: str) -> tuple[SQLAlchemyRepository, str]:
    """Create a repo seeded with one BTC-USD symbol row.

    Args:
        tmp_path: Pytest temporary directory.
        name: Database file name.

    Returns:
        Tuple of repository and the symbol's public_id.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / name}")
    await repo.create_all()
    now = datetime.now(UTC)
    async with repo.session() as s:
        s.add(
            Symbol(
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=now,
                session_id="seed",
                sequence_id=1,
            )
        )
        await s.commit()
    spid = await resolve_symbol_public_id(repo, "BTC-USD", as_of=now)
    assert spid is not None
    return repo, spid


async def _active_instrument(repo: SQLAlchemyRepository, public_id: str) -> Instrument:
    """Load the single active version of an instrument.

    Args:
        repo: Repository owning the session factory.
        public_id: Stable instrument identity.

    Returns:
        The active ORM row.
    """
    async with repo.session() as s:
        result = await s.execute(
            select(Instrument).where(
                Instrument.public_id == public_id,
                Instrument.known_to == KNOWN_TO_MAX,
            )
        )
        return result.scalars().one()


@pytest.mark.asyncio
async def test_ensure_instrument_creates_with_source_mapping(tmp_path: Path) -> None:
    """A new paper instrument records its source venue at creation.

    Given: no paper instrument for the symbol,
    When: ``ensure_instrument`` runs with ``source_exchange='kraken'``,
    Then: the created row carries the mapping.
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_create.db")
    now = datetime.now(UTC)
    _, pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
        source_exchange="kraken",
    )
    row = await _active_instrument(repo, pid)
    assert row.source_exchange == "kraken"


@pytest.mark.asyncio
async def test_ensure_instrument_same_source_is_idempotent(tmp_path: Path) -> None:
    """Re-ensuring with the SAME source never versions the row.

    Given: a paper instrument already mapped to kraken,
    When: ``ensure_instrument`` runs again with the same source,
    Then: the same row id returns and no SCD2 successor is created.
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_idem.db")
    now = datetime.now(UTC)
    first_id, pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
        source_exchange="kraken",
    )
    second_id, second_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=2,
        timestamp=now,
        source_exchange="kraken",
    )
    assert (first_id, pid) == (second_id, second_pid)


@pytest.mark.asyncio
async def test_ensure_instrument_none_never_clears_mapping(tmp_path: Path) -> None:
    """A source-less caller cannot erase an authored mapping.

    Given: a paper instrument mapped to kraken,
    When: ``ensure_instrument`` runs with ``source_exchange=None``
        (the trader path, which doesn't know the source),
    Then: the mapping stays intact and the row is not versioned.
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_keep.db")
    now = datetime.now(UTC)
    first_id, pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
        source_exchange="kraken",
    )
    second_id, _ = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=2,
        timestamp=now,
    )
    assert second_id == first_id
    row = await _active_instrument(repo, pid)
    assert row.source_exchange == "kraken"


@pytest.mark.asyncio
async def test_ensure_instrument_revises_on_source_change(tmp_path: Path) -> None:
    """A CHANGED source revises the row via SCD2, preserving identity.

    Given: a paper instrument mapped to kraken whose active row has
        ``requires_ai_review=True``,
    When: ``ensure_instrument`` runs with ``source_exchange='walutomat'``,
    Then: the active row carries the new mapping under the SAME
        public_id with ``requires_ai_review`` preserved, and the old
        version is closed (two total versions).
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_revise.db")
    now = datetime.now(UTC)
    _, pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
        source_exchange="kraken",
    )
    async with repo.session() as s:
        await s.execute(
            update(Instrument)
            .where(Instrument.public_id == pid, Instrument.known_to == KNOWN_TO_MAX)
            .values(requires_ai_review=True)
        )
        await s.commit()
    await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=2,
        timestamp=datetime.now(UTC),
        source_exchange="walutomat",
    )
    row = await _active_instrument(repo, pid)
    assert row.source_exchange == "walutomat"
    assert row.requires_ai_review is True
    async with repo.session() as s:
        versions = (
            (await s.execute(select(Instrument).where(Instrument.public_id == pid))).scalars().all()
        )
    assert len(versions) == 2


@pytest.mark.asyncio
async def test_resolver_maps_paper_to_source_instrument(tmp_path: Path) -> None:
    """A mapped paper instrument resolves to its source instrument.

    Given: a kraken instrument and a paper instrument sharing the
        symbol, the paper row mapped via ``source_exchange='kraken'``,
    When: the resolver runs with the PAPER public_id,
    Then: the KRAKEN instrument's public_id returns.
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_resolve.db")
    now = datetime.now(UTC)
    _, kraken_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="kraken",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
    )
    _, paper_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=2,
        timestamp=now,
        source_exchange="kraken",
    )
    resolved = await repo.resolve_source_instrument_public_id(paper_pid)
    assert resolved == {
        "valuation_public_id": kraken_pid,
        "is_paper": True,
        "mapped": True,
    }


@pytest.mark.asyncio
async def test_resolver_echoes_non_paper_and_unmapped(tmp_path: Path) -> None:
    """Non-paper, unmapped-paper, and unknown identities echo back.

    Given: a kraken instrument, an unmapped paper instrument, and a
        fabricated public_id,
    When: the resolver runs on each,
    Then: every call returns its input unchanged.
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_echo.db")
    now = datetime.now(UTC)
    _, kraken_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="kraken",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
    )
    _, paper_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=2,
        timestamp=now,
    )
    kraken_res = await repo.resolve_source_instrument_public_id(kraken_pid)
    assert kraken_res == {
        "valuation_public_id": kraken_pid,
        "is_paper": False,
        "mapped": False,
    }
    paper_res = await repo.resolve_source_instrument_public_id(paper_pid)
    assert paper_res == {
        "valuation_public_id": paper_pid,
        "is_paper": True,
        "mapped": False,
    }
    ghost = "00000000-0000-7000-8000-00000000beef"
    ghost_res = await repo.resolve_source_instrument_public_id(ghost)
    assert ghost_res == {
        "valuation_public_id": ghost,
        "is_paper": False,
        "mapped": False,
    }


@pytest.mark.asyncio
async def test_resolver_echoes_when_source_instrument_missing(tmp_path: Path) -> None:
    """A mapping to a source venue with NO instrument row echoes back.

    Given: a paper instrument mapped to walutomat but no walutomat
        instrument for the symbol,
    When: the resolver runs,
    Then: the paper public_id echoes back (the caller's oracle then
        fails closed on pricing, never mis-keys).
    """
    repo, spid = await _repo_with_symbol(tmp_path, "src_ghost.db")
    now = datetime.now(UTC)
    _, paper_pid = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="paper",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
        source_exchange="walutomat",
    )
    ghost_mapped = await repo.resolve_source_instrument_public_id(paper_pid)
    assert ghost_mapped == {
        "valuation_public_id": paper_pid,
        "is_paper": True,
        "mapped": False,
    }


@pytest.mark.asyncio
async def test_fill_events_for_order_identity_scopes_strictly(tmp_path: Path) -> None:
    """Durable fill rows come back only for the full stable identity.

    Given: fill_observed rows for one order plus foreign rows sharing
        the cid under a different mode, wallet, and exchange, and one
        row carrying a DIFFERENT venue order id,
    When: the identity-scoped read runs with a known venue order id,
    Then: only the matching rows return (id-ordered), with null-xoid
        rows still counted and every foreign row excluded.
    """
    repo, _spid = await _repo_with_symbol(tmp_path, "identity_scope.db")
    now = datetime.now(UTC)

    async def _insert_event(
        seq: int,
        fill_size: float,
        exec_id: str | None,
        *,
        mode: str = "live",
        wallet: str = "wal-1",
        exchange: str = "kraken",
        exchange_order_id: str | None = None,
    ) -> None:
        """Insert one fill_observed venue event row.

        Args:
            seq: Bus sequence uniquifier.
            fill_size: Additive delta recorded on the row.
            exec_id: Venue execution identity.
            mode: Execution mode (identity scope).
            wallet: Owning wallet (identity scope).
            exchange: Venue discriminator (identity scope).
            exchange_order_id: Venue order id on the row.
        """
        await repo.insert_venue_event(
            {
                "event_type": "fill_observed",
                "shard_key": f"{exchange}.BTC-USD.{mode}",
                "exchange": exchange,
                "instrument": "BTC-USD",
                "mode": mode,
                "client_order_id": "cid-add-1",
                "fill_size": fill_size,
                "exec_id": exec_id,
                "exchange_order_id": exchange_order_id,
                "wallet_public_id": wallet,
                "received_at": now,
                "session_id": "s1",
                "sequence_id": seq,
                "timestamp": now,
            }
        )

    await _insert_event(1, 0.3, "ex-a", exchange_order_id="xo-1")
    await _insert_event(2, 0.2, None, exchange_order_id=None)
    await _insert_event(3, 0.9, "ex-f", mode="paper")
    await _insert_event(4, 0.8, "ex-g", wallet="wal-2")
    await _insert_event(5, 0.7, "ex-h", exchange="walutomat")
    await _insert_event(6, 0.6, "ex-i", exchange_order_id="xo-OTHER")
    rows = await repo.get_fill_venue_events_for_order_identity(
        "cid-add-1", "wal-1", "live", "kraken", "xo-1"
    )
    assert [row["fill_size"] for row in rows] == [0.3, 0.2]


@pytest.mark.asyncio
async def test_fill_events_for_order_identity_empty_is_empty(tmp_path: Path) -> None:
    """No durable fill rows return an empty list.

    Given: no fill_observed rows for the order,
    When: the identity-scoped read runs,
    Then: an empty list returns.
    """
    repo, _spid = await _repo_with_symbol(tmp_path, "identity_empty.db")
    rows = await repo.get_fill_venue_events_for_order_identity(
        "cid-none", "wal-1", "live", "kraken", None
    )
    assert rows == []


@pytest.mark.asyncio
async def test_ensure_instrument_race_reconciles_requested_mapping(tmp_path: Path) -> None:
    """An insert-race winner lacking the mapping is revised in place.

    Given: the initial current-row lookup misses, the INSERT trips the
        active-unique race, and the re-read winner carries NO source
        mapping while the caller requested one,
    When: ``ensure_instrument`` reconciles,
    Then: the winner is SCD2-revised to carry the requested mapping —
        a concurrent source-less writer can never silently drop it.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'race.db'}")
    now = datetime.now(UTC)
    winner = MagicMock()
    winner.id = 7
    winner.public_id = "winner-pid"
    winner.symbol_public_id = "sym-1"
    winner.exchange = "paper"
    winner.requires_ai_review = False
    winner.source_exchange = None
    winner.timestamp = now

    miss = MagicMock()
    miss.scalar_one_or_none = MagicMock(return_value=None)
    hit = MagicMock()
    hit.scalar_one_or_none = MagicMock(return_value=winner)
    close_result = MagicMock()

    session = AsyncMock()
    session.execute = AsyncMock(side_effect=[miss, hit, close_result])
    session.add = MagicMock(side_effect=lambda obj: setattr(obj, "id", 99))
    session.flush = AsyncMock()
    session.commit = AsyncMock(side_effect=[IntegrityError("dup", "p", Exception()), None])
    session.rollback = AsyncMock()

    with patch.object(repo, "session") as ctx:
        ctx.return_value.__aenter__.return_value = session
        ctx.return_value.__aexit__.return_value = None
        result = await repo.ensure_instrument(
            symbol_public_id="sym-1",
            exchange="paper",
            session_id="s1",
            sequence_id=5,
            timestamp=now,
            source_exchange="kraken",
        )
    assert result == (99, "winner-pid")
    revised = session.add.call_args_list[-1].args[0]
    assert revised.source_exchange == "kraken"
    assert revised.public_id == "winner-pid"


@pytest.mark.asyncio
async def test_fill_events_for_order_identity_resolves_symbol_rename_intervals(
    tmp_path: Path,
) -> None:
    """Stable instrument lineage keeps historical symbol fills and rejects reused aliases.

    Given: an instrument whose symbol renamed from ``XBT-USD`` to ``BTC-USD``
        across two SCD2 revisions while a competing distinct instrument later
        reused ``XBT-USD``, alongside fills recorded before and after the rename,
    When: ``get_fill_venue_events_for_order_identity`` queries by explicit
        ``instrument_public_id``, durable ``order_public_id``, or active catalog
        symbol scope,
    Then: the renamed instrument recovers its pre-rename ``XBT-USD`` fill and
        post-rename ``BTC-USD`` fill while rejecting the competing instrument's
        post-rename ``XBT-USD`` fill, unrelated instruments, and dangling IDs.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'rename_lineage.db'}")
    await repo.create_all()
    t0 = datetime(2026, 7, 1, 10, 0, tzinfo=UTC)
    t_inst_rev = t0 + timedelta(minutes=10)
    t_rename = t0 + timedelta(hours=1)
    wallet = "00000000-0000-7000-8000-0000000000aa"
    sym_a = "00000000-0000-7000-8000-000000000a01"
    sym_b = "00000000-0000-7000-8000-000000000a02"
    inst_a = "00000000-0000-7000-8000-000000000b01"
    inst_b = "00000000-0000-7000-8000-000000000b02"
    ord_a = "00000000-0000-7000-8000-000000000c01"
    ord_b = "00000000-0000-7000-8000-000000000c02"
    session_id = "00000000-0000-7000-8000-000000000901"

    try:
        async with repo.session() as s:
            s.add_all(
                [
                    Symbol(
                        public_id=sym_a,
                        native_symbol="XBT-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t0,
                        known_to=t_rename,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Symbol(
                        public_id=sym_a,
                        native_symbol="BTC-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Symbol(
                        public_id=sym_b,
                        native_symbol="XBT-USD",
                        base="XBT",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t_rename,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=3,
                    ),
                    Instrument(
                        public_id=inst_a,
                        symbol_public_id=sym_a,
                        exchange="kraken",
                        timestamp=t0,
                        known_to=t_inst_rev,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Instrument(
                        public_id=inst_a,
                        symbol_public_id=sym_a,
                        exchange="kraken",
                        timestamp=t_inst_rev,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Instrument(
                        public_id=inst_b,
                        symbol_public_id=sym_b,
                        exchange="kraken",
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=3,
                    ),
                    Order(
                        public_id=ord_a,
                        instrument_public_id=inst_a,
                        wallet_public_id=wallet,
                        mode="live",
                        client_order_id="cid-shared",
                        exchange_order_id="OID-A",
                        created_at=t0,
                        timestamp=t0,
                        side="buy",
                        order_type="limit",
                        price=100.0,
                        size=1.0,
                        filled_size=0.4,
                        status="partially_filled",
                        session_id=session_id,
                        sequence_id=1,
                        known_to=KNOWN_TO_MAX,
                    ),
                    Order(
                        public_id=ord_b,
                        instrument_public_id=inst_b,
                        wallet_public_id=wallet,
                        mode="live",
                        client_order_id="cid-shared",
                        exchange_order_id="OID-B",
                        created_at=t_rename,
                        timestamp=t_rename,
                        side="buy",
                        order_type="limit",
                        price=100.0,
                        size=1.0,
                        filled_size=0.0,
                        status="open",
                        session_id=session_id,
                        sequence_id=2,
                        known_to=KNOWN_TO_MAX,
                    ),
                ]
            )
            await s.commit()

        active_orders = await repo.get_active_orders_for_recovery(
            as_of=None, exchange="kraken", wallet_public_id=wallet
        )
        by_order_id = {row["public_id"]: row for row in active_orders}
        assert by_order_id[ord_a]["instrument"] == "BTC-USD"
        assert by_order_id[ord_a].get("instrument_public_id") == inst_a
        assert by_order_id[ord_b]["instrument"] == "XBT-USD"
        assert by_order_id[ord_b].get("instrument_public_id") == inst_b

        async def _add_fill(
            seq: int,
            symbol: str,
            at: datetime,
            exec_id: str,
            venue_oid: str | None = None,
        ) -> None:
            row: VenueEventInsertRow = {
                "event_type": "fill_observed",
                "shard_key": f"kraken.{symbol}.live",
                "exchange": "kraken",
                "instrument": symbol,
                "mode": "live",
                "client_order_id": "cid-shared",
                "fill_price": 100.0,
                "fill_size": 0.2,
                "cum_fill_size": 0.2 * seq,
                "exec_id": exec_id,
                "exchange_order_id": venue_oid,
                "wallet_public_id": wallet,
                "received_at": at,
                "venue_timestamp": at if venue_oid is not None else None,
                "session_id": session_id,
                "sequence_id": seq,
                "timestamp": at,
            }
            await repo.insert_venue_event(row)

        await _add_fill(1, "XBT-USD", t0 + timedelta(minutes=5), "e-old-valid", "OID-A")
        await _add_fill(2, "BTC-USD", t_rename + timedelta(minutes=5), "e-new-valid", None)
        await _add_fill(3, "XBT-USD", t_rename + timedelta(minutes=10), "e-reused-competing", None)
        await _add_fill(4, "ETH-USD", t0 + timedelta(minutes=5), "e-unrelated", None)
        await _add_fill(5, "BTC-USD", t_rename + timedelta(minutes=6), "e-other-oid", "OID-OTHER")

        for scope in (
            OrderIdentityScope(
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                wallet_public_id=wallet,
                exchange_order_id="OID-A",
                instrument_public_id=inst_a,
            ),
            OrderIdentityScope(
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                wallet_public_id=wallet,
                exchange_order_id="OID-A",
                order_public_id=ord_a,
            ),
            OrderIdentityScope(
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                wallet_public_id=wallet,
                exchange_order_id="OID-A",
            ),
        ):
            rows_a = await repo.get_fill_venue_events_for_order_identity(
                "cid-shared", wallet, "live", "kraken", scope
            )
            assert [r["exec_id"] for r in rows_a] == ["e-old-valid", "e-new-valid"]

        competing_scope = OrderIdentityScope(
            exchange="kraken",
            instrument="XBT-USD",
            mode="live",
            wallet_public_id=wallet,
            exchange_order_id="OID-B",
            instrument_public_id=inst_b,
        )
        rows_b = await repo.get_fill_venue_events_for_order_identity(
            "cid-shared", wallet, "live", "kraken", competing_scope
        )
        assert [r["exec_id"] for r in rows_b] == ["e-reused-competing"]

        dangling_scope = OrderIdentityScope(
            exchange="kraken",
            instrument="BTC-USD",
            mode="live",
            wallet_public_id=wallet,
            exchange_order_id="OID-A",
            instrument_public_id="00000000-0000-7000-8000-00000000dead",
        )
        assert (
            await repo.get_fill_venue_events_for_order_identity(
                "cid-shared", wallet, "live", "kraken", dangling_scope
            )
            == []
        )
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_historical_shard_witness_projection_and_consumed_watermark_across_rename(
    tmp_path: Path,
) -> None:
    """Verify historical shard projection, alias witnesses, and consumed watermarks across rename.

    Given: An instrument renamed from ``XBT-USD`` to ``BTC-USD`` at ``t_rename``, a
        competing instrument reusing ``XBT-USD`` from ``t_rename``, and a separate
        unrenamed ``SOL-USD`` instrument,
    When: Querying historical shard helpers, ``get_live_fill_venue_events_touching_aliases``,
        and ``get_consumed_fill_venue_event_id`` across valid pre-rename, post-rename
        competing, malformed-shard, and same-shard anomaly rows,
    Then: Valid pre-rename rows project to the destination shard and advance consumed
        watermarks across ``exec_id``, ``trade_id``, and ``cum_fill_size``, while
        competing reused-symbol, wrong-shard, and malformed-shard cases fail closed.
    """
    assert _historical_shard_key_for_symbol("invalid", "BTC-USD", "XBT-USD") is None
    assert _historical_shard_key_for_symbol("kraken.ETH-USD.live", "BTC-USD", "XBT-USD") is None
    assert (
        _historical_shard_key_for_symbol(
            "kraken.BTC-USD.paper.w00000001.sma50", "BTC-USD", "XBT-USD"
        )
        == "kraken.XBT-USD.paper.w00000001.sma50"
    )

    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'hist_shard_witness.db'}")
    await repo.create_all()
    t0 = datetime(2026, 7, 1, 10, 0, tzinfo=UTC)
    t_rename = t0 + timedelta(hours=1)
    wallet = "00000000-0000-7000-8000-0000000000bb"
    sym_a = "00000000-0000-7000-8000-000000000a11"
    sym_b = "00000000-0000-7000-8000-000000000a12"
    sym_sol = "00000000-0000-7000-8000-000000000a13"
    inst_a = "00000000-0000-7000-8000-000000000b11"
    inst_b = "00000000-0000-7000-8000-000000000b12"
    inst_sol = "00000000-0000-7000-8000-000000000b13"
    session_id = "00000000-0000-7000-8000-000000000911"

    try:
        async with repo.session() as s:
            s.add_all(
                [
                    Symbol(
                        public_id=sym_a,
                        native_symbol="XBT-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t0,
                        known_to=t_rename,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Symbol(
                        public_id=sym_a,
                        native_symbol="BTC-USD",
                        base="BTC",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Symbol(
                        public_id=sym_b,
                        native_symbol="XBT-USD",
                        base="XBT",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t_rename,
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=3,
                    ),
                    Symbol(
                        public_id=sym_sol,
                        native_symbol="SOL-USD",
                        base="SOL",
                        quote="USD",
                        asset_type="crypto",
                        created_at=t0,
                        timestamp=t0,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=4,
                    ),
                    Instrument(
                        public_id=inst_a,
                        symbol_public_id=sym_a,
                        exchange="kraken",
                        timestamp=t0,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=1,
                    ),
                    Instrument(
                        public_id=inst_b,
                        symbol_public_id=sym_b,
                        exchange="kraken",
                        timestamp=t_rename,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=2,
                    ),
                    Instrument(
                        public_id=inst_sol,
                        symbol_public_id=sym_sol,
                        exchange="kraken",
                        timestamp=t0,
                        known_to=KNOWN_TO_MAX,
                        session_id=session_id,
                        sequence_id=3,
                    ),
                ]
            )
            await s.commit()

        pre_at = t0 + timedelta(minutes=10)
        post_at = t_rename + timedelta(minutes=10)

        async def _insert(seq: int, overrides: VenueEventInsertRow) -> int:
            payload: VenueEventInsertRow = {
                "event_type": "fill_observed",
                "shard_key": "kraken.XBT-USD.live",
                "exchange": "kraken",
                "instrument": "XBT-USD",
                "mode": "live",
                "client_order_id": "cid-1",
                "side": "buy",
                "status": "filled",
                "fill_price": 100.0,
                "fill_size": 0.5,
                "cum_fill_size": 0.5,
                "fee": 0.0,
                "fee_asset": "USD",
                "exec_id": None,
                "trade_id": None,
                "exchange_order_id": "OID-1",
                "wallet_public_id": wallet,
                "received_at": pre_at,
                "venue_timestamp": pre_at,
                "session_id": session_id,
                "sequence_id": seq,
                "timestamp": pre_at,
            }
            payload.update(overrides)
            return await repo.insert_venue_event(payload)

        valid_id = await _insert(1, {"exec_id": "E-PRE", "trade_id": "T-PRE"})
        delayed_id = await _insert(
            2,
            {
                "shard_key": "kraken.BTC-USD.live",
                "instrument": "BTC-USD",
                "client_order_id": "cid-delayed",
                "exec_id": "E-DELAY",
                "trade_id": "T-DELAY",
                "received_at": post_at,
                "venue_timestamp": pre_at,
                "timestamp": post_at,
            },
        )
        await _insert(
            4,
            {
                "client_order_id": "cid-reused",
                "exec_id": "E-REUSED",
                "trade_id": "T-REUSED",
                "received_at": post_at,
                "venue_timestamp": post_at,
                "timestamp": post_at,
            },
        )
        await _insert(
            5,
            {
                "shard_key": "kraken.BTC-USD.live",
                "instrument": "ETH-USD",
                "client_order_id": "cid-anom",
                "exec_id": "E-ANOM",
                "trade_id": "T-ANOM",
                "received_at": post_at,
                "venue_timestamp": post_at,
                "timestamp": post_at,
            },
        )
        await _insert(
            6,
            {
                "instrument": "ETH-USD",
                "client_order_id": "cid-bad-hist",
                "exec_id": "E-BADH",
                "trade_id": "T-BADH",
            },
        )
        direct_id = await _insert(
            7,
            {
                "shard_key": "kraken.BTC-USD.live",
                "instrument": "BTC-USD",
                "client_order_id": "cid-now",
                "exec_id": "E-NOW",
                "trade_id": "T-NOW",
                "fill_size": 1.0,
                "cum_fill_size": 1.0,
                "received_at": post_at,
                "venue_timestamp": post_at,
                "timestamp": post_at,
            },
        )

        delayed_exec_rows = await repo.get_fill_venue_events_for_order_identity(
            "cid-delayed",
            wallet,
            "live",
            "kraken",
            OrderIdentityScope(
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                wallet_public_id=wallet,
                instrument_public_id=inst_a,
            ),
        )
        assert [row["id"] for row in delayed_exec_rows] == [delayed_id]

        competing_old_rows = await repo.get_fill_venue_events_for_order_identity(
            "cid-1",
            wallet,
            "live",
            "kraken",
            OrderIdentityScope(
                exchange="kraken",
                instrument="XBT-USD",
                mode="live",
                wallet_public_id=wallet,
                instrument_public_id=inst_b,
            ),
        )
        assert competing_old_rows == []

        await _insert(
            9,
            {
                "shard_key": "kraken.BTC-USD.live",
                "instrument": "BTC-USD",
                "client_order_id": "cid-now",
                "exec_id": "E-PRIOR",
                "venue_timestamp": t0 - timedelta(minutes=1),
                "received_at": post_at,
                "timestamp": post_at,
            },
        )
        projected_rows = await repo.get_fill_venue_events_for_order_identity(
            "cid-now",
            wallet,
            "live",
            "kraken",
            OrderIdentityScope(
                exchange="kraken",
                instrument="BTC-USD",
                mode="live",
                wallet_public_id=wallet,
                destination_shard_key="kraken.BTC-USD.live",
            ),
        )
        assert [row["id"] for row in projected_rows] == [direct_id]
        assert (
            _project_fill_witness_to_destination_shard(
                projected_rows[0],
                destination_shard_key="kraken.BTC-USD.live",
                destination_instrument="BTC-USD",
            )
            is projected_rows[0]
        )

        await _insert(8, {"exec_id": "E-OTHER", "wallet_public_id": inst_a})
        witnesses = await repo.get_live_fill_venue_events_touching_aliases(
            "kraken.BTC-USD.live",
            {"E-PRE", "E-DELAY", "E-REUSED", "E-ANOM", "E-BADH", "E-OTHER", "E-PRIOR"},
            wallet,
        )
        assert [(w["exec_id"], w["instrument"], w["shard_key"]) for w in witnesses] == [
            ("E-PRE", "BTC-USD", "kraken.BTC-USD.live"),
            ("E-DELAY", "BTC-USD", "kraken.BTC-USD.live"),
            ("E-ANOM", "ETH-USD", "kraken.BTC-USD.live"),
        ]
        assert (
            await repo.get_live_fill_venue_events_touching_aliases("malformed", {"E-PRE"}, wallet)
            == []
        )
        assert (
            await repo.get_live_fill_venue_events_touching_aliases(
                "kraken.SOL-USD.live", {"E-PRE"}, wallet
            )
            == []
        )

        assert (
            await repo.get_consumed_fill_venue_event_id(
                shard_key="kraken.BTC-USD.live",
                client_order_id="cid-now",
                exec_id="E-NOW",
                cum_fill_size=1.0,
            )
            == direct_id
        )
        assert (
            await repo.get_consumed_fill_venue_event_id(
                shard_key="kraken.BTC-USD.live",
                client_order_id="cid-1",
                exec_id="E-PRE",
                cum_fill_size=0.5,
            )
            is None
        )
        assert valid_id > 0
    finally:
        await repo.engine.dispose()


@pytest.mark.parametrize("offset", [-1, 1])
def test_destination_shard_requires_venue_time_in_family(offset: int) -> None:
    """Reject observations before the family existed or during a gap in its lineage."""
    start = datetime.now(UTC)
    hour = timedelta(hours=1)
    shard = "kraken.BTC-USD.live"
    scope = OrderIdentityScope(
        exchange="kraken",
        instrument="BTC-USD",
        mode="live",
        wallet_public_id="w",
        destination_shard_key=shard,
    )
    event = VenueEvent(
        instrument="BTC-USD",
        shard_key=shard,
        venue_timestamp=start + offset * hour,
        timestamp=start + 3 * hour,
        received_at=start + 3 * hour,
    )
    assert not SQLAlchemyRepository._matches_fill_instrument_scope(
        event,
        scope,
        authoritative=True,
        intervals=[
            ("XBT-USD", start, start + hour),
            ("BTC-USD", start + 2 * hour, start + 4 * hour),
        ],
    )
