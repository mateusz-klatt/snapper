"""Opt-in PostgreSQL witness for the live halt sibling scan.

Select PostgreSQL with the existing ``PNL_TEST_POSTGRES_URL`` opt-in pointing
to a migrated scratch database. The test clones the two scanned tables into a
private schema.
"""

import os
from collections.abc import AsyncIterator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from snapper.data import live_halt_store
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import blocked_live_orders
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order

_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()


def _configured_backend_name() -> str:
    """Return the configured backend, if the test database URL is valid."""
    try:
        return make_url(_POSTGRES_URL).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason="opt in with PNL_TEST_POSTGRES_URL pointing to a migrated scratch database",
)


_CLONED = (
    TradeCommand.__tablename__,
    VenueEvent.__tablename__,
    Symbol.__tablename__,
    Instrument.__tablename__,
    InstrumentSpec.__tablename__,
    LiveWalletReservation.__tablename__,
    LiveWalletReservationFact.__tablename__,
)
"""The scanned tables, and the catalog and wallet facts the fold compares with."""


@pytest.fixture
async def postgres_repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Clone the migrated tables the sibling scan reads into a private schema."""
    schema = f"halt_scan_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            for name in _CLONED:
                await connection.execute(
                    text(f"CREATE TABLE {schema}.{name} (LIKE public.{name} INCLUDING ALL)")
                )
        yield repository
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


async def test_postgres_filters_settled_history_in_sql(
    postgres_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Drop only settled ended sales before they leave PostgreSQL.

    Given: Old filled sales whose fills are booked, an old filled sale without
        a fill, an old cancel whose reported part is not booked, an old cancel
        whose total was never stated, and an old sale filled by an id-less fill.
    When: The sibling scan runs on PostgreSQL.
    Then: Only the four unsettled commands are folded, and all still claim.
    """
    rows: list[TradeCommand | VenueEvent] = []
    for index in range(3):
        client_id = f"settled-{index}"
        rows.append(halt_order(client_id, status="filled", quantity=0.25))
        rows.append(halt_event(client_id, side="sell", size=0.25))
        rows.append(halt_event(client_id, side="sell", event_type="order_terminal", total=0.25))
    rows.append(halt_order("missing", status="filled", quantity=0.5))
    rows.append(halt_order("cancelled", status="cancelled", quantity=1))
    rows.append(halt_event("cancelled", side="sell", event_type="order_terminal", total=0.5))
    rows.append(halt_order("unknown", status="cancelled", quantity=0.4))
    rows.append(halt_event("unknown", side="sell", event_type="order_terminal"))
    rows.append(halt_order("idless", status="filled", quantity=0.25))
    rows.append(halt_event("idless", side="sell", size=0.25, exec_id=None))
    async with postgres_repo.session() as session:
        for row in rows:
            session.add(row)
            await session.flush()
        consumed = max(row.id for row in rows if isinstance(row, VenueEvent))
        await session.commit()
    folded: list[str] = []
    original = live_halt_store._unsettled_quantity

    def spy(
        command: TradeCommand, events: Sequence[VenueEvent], known: live_halt_store._KnownTotals
    ) -> Decimal:
        """Record which command reached the Python fold."""
        folded.append(str(command.client_order_id))
        return original(command, events, known)

    monkeypatch.setattr(live_halt_store, "_unsettled_quantity", spy)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, consumed)
    async with postgres_repo.session() as session:
        claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
    assert sorted(set(folded)) == ["cancelled", "idless", "missing", "unknown"]
    assert claim == Decimal("1.65")


@pytest.mark.parametrize(
    ("facts", "claim"), [(("terminal", "settled", "closed"), "0"), ((), "0.7")]
)
async def test_postgres_closed_reservation_ends_a_cancel_without_a_total(
    postgres_repo: SQLAlchemyRepository, facts: tuple[str, ...], claim: str
) -> None:
    """Let an exit pass beside a cancel that never stated its executed total.

    Given: Production-like history on PostgreSQL: settled sales, a refused
        submit, and a cancelled sale of one whose identified fill of 0.3 was
        followed by a terminal event without a cumulative, as a disappeared
        order leaves it, with or without its closed wallet reservation that
        Kraken reported at 0.3.
    When: The sibling scan and the blocked-order scan run.
    Then: With the closed reservation the cancel claims nothing and is not
        reported, so a stop for the whole position is not held back.
        Without it, the unshown 0.7 stays claimed and is reported.
    """
    rows: list[TradeCommand | VenueEvent] = []
    for index in range(5):
        client_id = f"settled-{index}"
        rows.append(halt_order(client_id, status="filled", quantity=0.25))
        rows.append(halt_event(client_id, side="sell", size=0.25))
        rows.append(halt_event(client_id, side="sell", event_type="order_terminal", total=0.25))
    rows.append(halt_order("refused", status="rejected", quantity=0.5))
    rows.append(halt_order("disappeared", status="cancelled", quantity=1))
    rows.append(halt_event("disappeared", side="sell", size=0.3))
    rows.append(halt_event("disappeared", side="sell", event_type="order_terminal"))
    now = datetime.now(UTC)
    async with postgres_repo.session() as session:
        for row in rows:
            session.add(row)
            await session.flush()
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET, client_id="disappeared", intent={}, upper_eur="100"
            )
        )
        for fact in facts:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id="disappeared",
                    fact=fact,
                    recorded_at=now,
                    detail={"filled": "0.3"} if fact == "terminal" else None,
                )
            )
        consumed = max(row.id for row in rows if isinstance(row, VenueEvent))
        await session.commit()
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, consumed)
    async with postgres_repo.session() as session:
        assert await committed_same_side_quantity(session, scope, now) == Decimal(claim)
        blocked = await blocked_live_orders(session)
    assert [order.client_order_id for order in blocked] == ([] if facts else ["disappeared"])


def _literal(value: object) -> str:
    """Render one captured statement parameter as an untyped PostgreSQL literal."""
    text_value = value.isoformat() if isinstance(value, datetime) else str(value)
    return "'" + text_value.replace("'", "''") + "'"


async def _partial_sibling_index(repository: SQLAlchemyRepository) -> str:
    """Return the cloned sibling index name, checking that it is the partial one."""
    schema = repository.engine.get_execution_options()["schema_translate_map"][None]
    async with repository.engine.connect() as connection:
        rows = (
            await connection.execute(
                text("SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = :schema"),
                {"schema": schema},
            )
        ).all()
    shape = "(wallet_public_id, exchange, instrument, side, id) WHERE"
    names = [name for name, definition in rows if shape in definition]
    assert len(names) == 1
    definition = next(definition for name, definition in rows if name == names[0])
    for term in ("known_to =", "mode)::text = 'live'", "origin)::text = 'live'", "'submit'"):
        assert term in definition
    return str(names[0])


async def test_postgres_sibling_scan_reads_the_partial_index(
    postgres_repo: SQLAlchemyRepository,
) -> None:
    """Plan the real sibling statement on PostgreSQL against the partial index.

    Given: A small seeded table with closed revisions, paper rows, other
        wallets, refused orders and one working live sale, and sequential
        scans disabled.
    When: PostgreSQL explains the generic plan of the captured statement, the
        plan a prepared statement settles on after a few executions.
    Then: It reads the partial index. A generic plan cannot use it unless the
        statement states the index predicate as literals.
    """
    rows: list[TradeCommand | VenueEvent] = []
    for index in range(20):
        order = halt_order(f"history-{index}", status="rejected", quantity=0.25)
        order.wallet_public_id = str(uuid4()) if index % 2 else HALT_WALLET
        order.mode = "paper" if index % 5 == 0 else "live"
        if index % 7 == 0:
            order.known_to = datetime.now(UTC)
        rows.append(order)
    rows.append(halt_order("current", status="accepted", quantity=0.5))
    async with postgres_repo.session() as session:
        for row in rows:
            session.add(row)
        await session.commit()
    index_name = await _partial_sibling_index(postgres_repo)
    captured: list[tuple[str, Sequence[object]]] = []

    def capture(
        _conn: Connection,
        _cursor: object,
        statement: str,
        parameters: Sequence[object],
        _context: object,
        _executemany: bool,
    ) -> None:
        """Keep the sibling statement and its parameters."""
        if "trade_commands" in statement and "venue_events" in statement:
            captured.append((statement, parameters))

    event.listen(postgres_repo.engine.sync_engine, "before_cursor_execute", capture)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, 0)
    async with postgres_repo.session() as session:
        claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
        statement, parameters = captured[-1]
        connection = await session.connection()
        await connection.exec_driver_sql("ANALYZE trade_commands")
        await connection.exec_driver_sql("SET LOCAL enable_seqscan = off")
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        await connection.exec_driver_sql(f"PREPARE sibling_scan AS {statement}")
        values = ", ".join(_literal(value) for value in parameters)
        plan = await connection.exec_driver_sql(f"EXPLAIN EXECUTE sibling_scan({values})")
        details = " ".join(str(row[0]) for row in plan)
    assert claim == Decimal("0.5")
    assert index_name in details
