"""Opt-in witnesses using a migrated scratch PostgreSQL database.

Select PostgreSQL with the existing ``PNL_TEST_POSTGRES_URL`` opt-in. Each test
clones the required migrated tables into a private schema.
"""

import asyncio
import json
import os
from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AccrualLedger
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import PairedExecutionHalt
from snapper.data.models import PortfolioSpotReconciliationAnchor
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueEvent
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_process_config_write
from snapper.data.repository import oneshot_live_venue_count
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import seed
from tests.application.oneshot_roundtrip.test_review_fixes import _prove
from tests.application.oneshot_roundtrip.test_venue_events import SCOPE
from tests.application.oneshot_roundtrip.test_venue_events import venue_event

_MODELS = (
    AccrualLedger,
    Execution,
    Instrument,
    InstrumentSpec,
    OneshotRoundtripJournal,
    Order,
    PairedExecutionHalt,
    PortfolioSpotReconciliationAnchor,
    Setting,
    Signal,
    Symbol,
    TradeCommand,
    TradeProjectionCheckpoint,
    VenueAccountState,
    VenueEvent,
    WalletCredential,
)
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
async def postgres_repo() -> AsyncIterator[tuple[SQLAlchemyRepository, str]]:
    """Clone the migrated PostgreSQL table definitions for this test alone."""
    schema = f"oneshot_test_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(
        url.render_as_string(hide_password=False), application_name=schema
    )
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            for model in _MODELS:
                name = model.__tablename__
                await connection.execute(
                    text(f"CREATE TABLE {schema}.{name} (LIKE public.{name} INCLUDING ALL)")
                )
        yield repository, schema
    finally:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await repository.engine.dispose()


async def _write_enabled(session: AsyncSession, enabled: bool) -> None:
    """Stage a process config mutation under the production writer fence."""
    await begin_process_config_write(session)
    row = await session.scalar(
        select(Setting).where(Setting.key == f"process_{NAME}", Setting.known_to == KNOWN_TO_MAX)
    )
    assert row is not None
    value = json.loads(row.value)
    value["enabled"] = enabled
    row.value = json.dumps(value)
    await session.flush()


async def _wait_for_config_lock(repository: SQLAlchemyRepository, application_name: str) -> None:
    """Witness the contender blocked on the process config advisory lock."""
    statement = text(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = :name "
        "AND wait_event_type = 'Lock' AND wait_event = 'advisory' "
        "AND query LIKE '%pg_advisory_xact_lock%process_config%')"
    )
    async with asyncio.timeout(5):
        while True:
            async with repository.session() as observer:
                if await observer.scalar(statement, {"name": application_name}):
                    return
            await asyncio.sleep(0.02)


async def test_claim_and_sell_admission_wait_for_config_writer(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """The process writer excludes claims and admissions on PostgreSQL.

    Given: An enabled config and a writer staging its disable under the write lock.
    When: The buy claim and sell admission each race the writer.
    Then: Each operation waits for that advisory lock and sees the committed disable.
    """
    repository, application_name = postgres_repo
    await seed(repository)
    async with asyncio.TaskGroup() as tasks, repository.session() as writer:
        await _write_enabled(writer, False)
        claim = tasks.create_task(advance_oneshot(repository, request()))
        await _wait_for_config_lock(repository, application_name)
        await writer.commit()
    assert claim.result().envelope is None
    assert await journal(repository) is None
    async with repository.session() as writer:
        await _write_enabled(writer, True)
        await writer.commit()
    await _prove(repository)
    now = NOW + timedelta(seconds=6)
    sell = await advance_oneshot(repository, request(Poll(now=now)))
    assert sell.envelope is not None
    order = admission(
        sell.envelope.public_id,
        Admit(now=now, strength=0.0, command_side="sell", position=float(QUANTITY)),
    )
    async with asyncio.TaskGroup() as tasks, repository.session() as writer:
        await _write_enabled(writer, False)
        submit = tasks.create_task(admit_oneshot(repository, order))
        await _wait_for_config_lock(repository, application_name)
        await writer.commit()
    assert submit.result().client_order_id is None
    row = await journal(repository)
    assert row is not None and row.incident_reason == "halt"
    assert row.sell_command_public_id is None


async def test_venue_count_groups_uuid_and_text_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """UUID and text order identities coexist on PostgreSQL.

    Given: Venue events with command UUIDs, text client ids, or public UUIDs only.
    When: The venue count resolves terminal orders and excludes a known leg.
    Then: Unresolved venue events remain countable regardless of id type.
    """
    repository, _name = postgres_repo
    owned_id = str(uuid4())
    await persist(
        repository,
        venue_event("order_accepted", "one", "Snapper command", command_id=owned_id),
        venue_event("fill_observed", "one", "Snapper command", "filled", owned_id),
        venue_event("order_accepted", "two", "venue client ID"),
        venue_event("order_accepted", "three", None),
    )
    async with repository.session() as session:
        assert await oneshot_live_venue_count(session, SCOPE, owned_id, None, ("filled",)) == 2
        assert (
            await oneshot_live_venue_count(session, SCOPE, None, "venue client ID", ("filled",))
            == 1
        )
