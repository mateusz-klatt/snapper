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
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from snapper.data import live_halt_store
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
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


@pytest.fixture
async def postgres_repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Clone the migrated command and venue event tables into a private schema."""
    schema = f"halt_scan_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(url.render_as_string(hide_password=False))
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            for name in (TradeCommand.__tablename__, VenueEvent.__tablename__):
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
        a fill, and an old cancel whose reported part is not booked.
    When: The sibling scan runs on PostgreSQL.
    Then: Only the two unsettled commands are folded, and both still claim.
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
    async with postgres_repo.session() as session:
        for row in rows:
            session.add(row)
            await session.flush()
        consumed = max(row.id for row in rows if isinstance(row, VenueEvent))
        await session.commit()
    folded: list[str] = []
    original = live_halt_store._unsettled_quantity

    def spy(command: TradeCommand, events: Sequence[VenueEvent]) -> Decimal:
        """Record which command reached the Python fold."""
        folded.append(str(command.client_order_id))
        return original(command, events)

    monkeypatch.setattr(live_halt_store, "_unsettled_quantity", spy)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, consumed)
    async with postgres_repo.session() as session:
        claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
    assert sorted(set(folded)) == ["cancelled", "missing"]
    assert claim.quantity == Decimal("1.0")
