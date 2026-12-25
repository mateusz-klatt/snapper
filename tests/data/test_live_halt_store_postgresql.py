"""Opt-in PostgreSQL witness for the live halt sibling scan.

Select PostgreSQL with the existing ``PNL_TEST_POSTGRES_URL`` opt-in pointing
to a migrated scratch database. The test clones the scanned tables into a
private schema.
"""

import os
from collections.abc import AsyncIterator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_halt_store import contradicted_orders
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


@pytest.mark.parametrize("closed", [False, True])
async def test_postgres_claims_full_quantity_across_pairs_until_closed(
    postgres_repo: SQLAlchemyRepository, closed: bool
) -> None:
    """Read wallet reservations and respect the full sent amount across cash pairs.

    Given: A sale on a sibling pair with a rounded send quantity and a reservation.
    When: The sibling scan runs on PostgreSQL.
    Then: The full sent quantity counts until the reservation closes.
    """
    now = datetime.now(UTC)
    terms = WalletOrderTerms("BTC-EUR", "sell", "limit", Decimal(1), Decimal(100), None)
    async with postgres_repo.session() as session:
        for index in range(5):
            session.add(halt_order(f"legacy-{index}", status="filled", quantity=0.25))
        session.add(halt_order("refused", status="rejected", quantity=0.5))
        sibling = halt_order("sibling", status="cancelled", quantity=1)
        sibling.instrument = "BTC-EUR"
        session.add(sibling)
        session.add(halt_event("sibling", side="sell", size=0.3))
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET,
                client_id="sibling",
                intent=terms.document(),
                upper_eur="100",
            )
        )
        await session.flush()
        session.add(
            LiveWalletReservationFact(
                wallet_id=HALT_WALLET,
                client_id="sibling",
                fact="started",
                recorded_at=now,
                detail={"account_id": "acct", "quantity": "0.9", "deadline": now.isoformat()},
            )
        )
        if closed:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id="sibling",
                    fact="closed",
                    recorded_at=now,
                    detail={"basis": "snapshot"},
                )
            )
        await session.commit()
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None)
    async with postgres_repo.session() as session:
        assert await committed_same_side_quantity(session, scope) == Decimal(
            "0" if closed else "0.9"
        )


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
        if "trade_commands" in statement and "live_wallet_reservations" in statement:
            captured.append((statement, parameters))

    event.listen(postgres_repo.engine.sync_engine, "before_cursor_execute", capture)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None)
    async with postgres_repo.session() as session:
        claim = await committed_same_side_quantity(session, scope)
        statement, parameters = captured[-1]
        connection = await session.connection()
        schema = postgres_repo.engine.get_execution_options()["schema_translate_map"][None]
        await connection.exec_driver_sql(f"ANALYZE {schema}.trade_commands")
        await connection.exec_driver_sql("SET LOCAL enable_seqscan = off")
        await connection.exec_driver_sql("SET LOCAL plan_cache_mode = force_generic_plan")
        await connection.exec_driver_sql(f"PREPARE sibling_scan AS {statement}")
        values = ", ".join(_literal(value) for value in parameters)
        plan = await connection.exec_driver_sql(f"EXPLAIN EXECUTE sibling_scan({values})")
        details = " ".join(str(row[0]) for row in plan)
    assert claim == Decimal("0.5")
    assert index_name in details


async def test_postgres_bounded_contradiction_scan_keeps_an_old_order_with_a_new_fill(
    postgres_repo: SQLAlchemyRepository,
) -> None:
    """Run the pager's bounded scan on the database that production uses.

    Given: Two orders that closed 30 days ago with a fill that contradicts Kraken's report.
    When: The fill of one of them arrived yesterday and the scan looks back seven days.
    Then: Only that order is found, and a scan without a bound finds both.
    """
    now = datetime.now(UTC)
    long_ago = now - timedelta(days=30)
    terms = WalletOrderTerms(HALT_MARKET, "sell", "limit", Decimal("0.6"), Decimal(100), None)
    fills = {"old-fill": long_ago, "new-fill": now - timedelta(days=1)}
    async with postgres_repo.session() as session:
        for client_id, received_at in fills.items():
            session.add(
                LiveWalletReservation(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    intent=terms.document(),
                    upper_eur="60",
                )
            )
            await session.flush()
            for fact, detail in (
                ("terminal", {"filled": "0"}),
                ("closed", {"basis": "snapshot"}),
            ):
                session.add(
                    LiveWalletReservationFact(
                        wallet_id=HALT_WALLET,
                        client_id=client_id,
                        fact=fact,
                        recorded_at=long_ago,
                        detail=detail,
                    )
                )
            fill = halt_event(client_id, side="sell", size=0.2)
            fill.received_at = received_at
            session.add(fill)
        await session.commit()
    async with postgres_repo.session() as session:
        bounded = await contradicted_orders(session, since=now - timedelta(days=7))
        unbounded = await contradicted_orders(session)
    assert [order.client_order_id for order in bounded] == ["new-fill"]
    assert {order.client_order_id for order in unbounded} == set(fills)
