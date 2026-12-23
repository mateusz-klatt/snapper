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
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_process_config_write
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import loaded_credential_setting_key
from snapper.data.repository import oneshot_live_venue_count
from snapper.data.repository import oneshot_scope_venue_max_id
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository import write_loaded_credential_witness
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import interrupt_cap_exemption
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import record_venue_observation
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import seed
from tests.application.oneshot_roundtrip.test_halt_retry import _prove_buy
from tests.application.oneshot_roundtrip.test_review_fixes import _prove
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import STALE
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import (
    check_unsent_exit_is_sold_again,
)
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import end_exit
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import poll_exit
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import sell_journal
from tests.application.oneshot_roundtrip.test_unsent_exit_retry import send_exit
from tests.application.oneshot_roundtrip.test_venue_events import SCOPE
from tests.application.oneshot_roundtrip.test_venue_events import guard
from tests.application.oneshot_roundtrip.test_venue_events import guard_fact
from tests.application.oneshot_roundtrip.test_venue_events import refused
from tests.application.oneshot_roundtrip.test_venue_events import unfilled_end
from tests.application.oneshot_roundtrip.test_venue_events import venue_event
from tests.helpers.live_admission import live_halt_row

_POSTGRES_URL = os.environ.get("PNL_TEST_POSTGRES_URL", "").strip()
_CONFIG_LOCK = "%pg_advisory_xact_lock%process_config%"
_WALLET_FENCE = "%pg_advisory_xact_lock%execution_fence%"
_JOURNAL_LOCK = "SELECT %oneshot_roundtrip_journal%"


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
    """Clone every migrated table and retain the index identity used by SCD2 retry.

    A list of the tables that admission reads goes stale unnoticed, because the
    hosted checks skip these cases.
    """
    schema = f"oneshot_test_{uuid4().hex}"
    url = make_url(_POSTGRES_URL).set(drivername="postgresql+asyncpg")
    repository = SQLAlchemyRepository(
        url.render_as_string(hide_password=False), application_name=schema
    )
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(text(f"CREATE SCHEMA {schema}"))
            for name in Base.metadata.tables:
                await connection.execute(
                    text(f"CREATE TABLE {schema}.{name} (LIKE public.{name} INCLUDING ALL)")
                )
            key_index = text(
                "SELECT index_relation.relname FROM pg_index AS idx "
                "JOIN pg_class AS index_relation ON index_relation.oid = idx.indexrelid "
                "JOIN pg_attribute AS column_def ON column_def.attrelid = idx.indrelid "
                "AND column_def.attnum = idx.indkey[0] "
                "WHERE idx.indrelid = to_regclass(:table_name) AND idx.indisunique "
                "AND idx.indnkeyatts = 1 AND idx.indpred IS NOT NULL AND column_def.attname = 'key'"
            )
            original_name = (
                await connection.execute(key_index, {"table_name": "public.settings"})
            ).scalar_one()
            cloned_name = (
                await connection.execute(key_index, {"table_name": f"{schema}.settings"})
            ).scalar_one()
            if cloned_name != original_name:
                quote = connection.dialect.identifier_preparer.quote
                await connection.execute(
                    text(
                        f"ALTER INDEX {quote(schema)}.{quote(cloned_name)} "
                        f"RENAME TO {quote(original_name)}"
                    )
                )
        await persist(repository, live_halt_row(latched=False))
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


async def _wait_for_lock(
    repository: SQLAlchemyRepository, application_name: str, query: str
) -> None:
    """Witness the contender blocked in the statement whose start matches a ``LIKE`` pattern.

    PostgreSQL cuts a long statement here, so a pattern can't rely on its end.
    """
    statement = text(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = :name "
        "AND wait_event_type = 'Lock' AND query LIKE :query)"
    )
    async with asyncio.timeout(30):
        while True:
            async with repository.session() as observer:
                if await observer.scalar(statement, {"name": application_name, "query": query}):
                    return
            await asyncio.sleep(0.02)


async def _wait_for_witness_lock(
    repository: SQLAlchemyRepository, application_name: str, writer_pid: int
) -> None:
    """Find the blocked settings reader without relying on the truncated SQL suffix."""
    statement = text(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity AS reader "
        "JOIN pg_locks AS relation_lock ON relation_lock.pid = reader.pid "
        "WHERE reader.application_name = :name AND reader.wait_event_type = 'Lock' "
        "AND :writer_pid = ANY(pg_blocking_pids(reader.pid)) "
        "AND reader.query LIKE 'SELECT %settings%' "
        "AND relation_lock.relation = to_regclass(:settings_table) "
        "AND relation_lock.mode = 'RowShareLock' AND relation_lock.granted)"
    )
    parameters = {
        "name": application_name,
        "writer_pid": writer_pid,
        "settings_table": f"{application_name}.{Setting.__tablename__}",
    }
    async with asyncio.timeout(5):
        while True:
            async with repository.session() as observer:
                if await observer.scalar(statement, parameters):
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
        await _wait_for_lock(repository, application_name, _CONFIG_LOCK)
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
        await _wait_for_lock(repository, application_name, _CONFIG_LOCK)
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


async def test_refused_order_counts_until_its_guard_is_released_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """The guard's columns can be compared with a venue event on PostgreSQL.

    Given: A refusal of an order that was claimed for sending, with a closed reservation.
    When: The scope is read before and after the order's guard is released.
    Then: The order counts as open only until the release.
    """
    repository, _name = postgres_repo
    await seed(repository)
    refusal = await refused(repository, "order_rejected", ("started", "closed"))
    await guard(repository)
    async with repository.session() as session:
        newest = await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT)
        assert newest == refusal.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1
    await guard_fact(repository, "released", "owner_reset")
    async with repository.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


async def test_order_that_ended_unfilled_is_resolved_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """The events of one order can be compared with each other on PostgreSQL.

    Given: An end with a filled quantity of zero, and an acceptance stored after it.
    When: The scope is read for open orders and for its watermark.
    Then: The order asks for neither.
    """
    repository, _name = postgres_repo
    await persist(repository, unfilled_end())
    await persist(repository, venue_event("order_accepted", "venue-order", "client-order"))
    async with repository.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


async def test_witness_reader_and_writers_interleave_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """PostgreSQL FOR SHARE reader retries across a concurrent SCD2 witness replacement.

    Given: A filled spot buy on PostgreSQL while a futures executor concurrently
        replaces the shared wallet witness row under FOR UPDATE.
    When: Advancing the spot leg reads FOR SHARE while the writer commits a new
        SCD2 version and closes the prior active version.
    Then: The reader retries onto the replacement row, simultaneous witness
        writers preserve both entries, and the spot run advances to sell_sent.
    """
    repository, application_name = postgres_repo
    await seed(repository)
    await _prove(repository)
    buy_row = await journal(repository)
    assert buy_row is not None and buy_row.buy_command_public_id is not None
    await record_venue_observation(repository, buy_row.buy_command_public_id, "ready")
    key = loaded_credential_setting_key(WALLET)
    stamp = NOW + timedelta(seconds=6)
    async with asyncio.TaskGroup() as tasks, repository.session() as writer:
        await begin_scd2_write(writer)
        writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(writer_pid, int)
        current = await writer.scalar(
            select(Setting)
            .where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
            .with_for_update()
        )
        assert current is not None
        reader = tasks.create_task(advance_oneshot(repository, request(Poll(now=stamp))))
        await _wait_for_witness_lock(repository, application_name, writer_pid)
        payload = json.loads(current.value)
        payload["kraken_futures"] = {"public_id": "cred-fut-pg", "timestamp": NOW.isoformat()}
        current.known_to = stamp
        await writer.flush()
        writer.add(
            Setting(
                public_id=current.public_id,
                session_id=str(uuid7()),
                sequence_id=current.sequence_id + 1,
                timestamp=stamp,
                known_to=KNOWN_TO_MAX,
                key=key,
                value=json.dumps(payload, sort_keys=True),
                category="execution",
            )
        )
        await writer.commit()
    result = reader.result()
    assert result.phase == "sell_sent" and result.envelope is not None
    barrier = asyncio.Barrier(2)
    other_wallet = str(uuid4())

    async def _write(exchange_name: str, cred_id: str) -> None:
        await barrier.wait()
        await write_loaded_credential_witness(repository, other_wallet, exchange_name, cred_id, NOW)

    await asyncio.gather(_write("kraken", "c-spot"), _write("kraken_futures", "c-fut"))
    async with repository.session() as session:
        assert await read_loaded_credential_witness(session, WALLET, EXCHANGE) is not None
        assert await read_loaded_credential_witness(session, WALLET, "kraken_futures") == (
            "cred-fut-pg",
            NOW,
        )
        assert await read_loaded_credential_witness(session, other_wallet, "kraken") == (
            "c-spot",
            NOW,
        )
        assert await read_loaded_credential_witness(session, other_wallet, "kraken_futures") == (
            "c-fut",
            NOW,
        )


@pytest.mark.parametrize("stage", ["order cap", "reservation"])
async def test_cancelled_exemption_read_releases_the_sell_claim_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str], monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    """Release the exit when PostgreSQL really cancels the exemption's read.

    Given: A claimed exit of a proven long that a size cap refuses.
    When: The opt-in query runs out of time inside the admission transaction.
    Then: No command is stored and the next poll claims the exit again.
    """
    repository, _ = postgres_repo
    await seed(repository)
    await _prove(repository)
    now = NOW + timedelta(seconds=6)
    claim = await advance_oneshot(repository, request(Poll(now=now)))
    assert claim.envelope is not None and claim.phase == "sell_sent"
    attempt = admission(
        claim.envelope.public_id,
        Admit(
            now=now,
            command_side="sell",
            strength=claim.envelope.strength,
            position=float(QUANTITY),
        ),
    )
    reads: list[str] = []

    async def slow_read(session: AsyncSession) -> bool:
        """Let the timeout cancel a running query."""
        reads.append(stage)
        async with asyncio.timeout(0.2):
            await session.execute(text("SELECT pg_sleep(30)"))
        return True

    with monkeypatch.context() as fault:
        await interrupt_cap_exemption(repository, fault, stage, slow_read)
        result = await admit_oneshot(repository, attempt)

    assert reads == [stage]
    assert result.handled and result.command_public_id is None
    row = await journal(repository)
    assert row is not None
    assert (row.phase, row.outcome, row.sell_signal_public_id) == ("buy_filled", None, None)
    retried = await advance_oneshot(repository, request(Poll(now=now)))
    assert retried.envelope is not None and retried.phase == "sell_sent"
    assert retried.envelope.public_id != claim.envelope.public_id


async def test_unsent_exit_is_sold_again_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """Repeat an exit that never left while its identities have native column types.

    Given: A proven long whose exit was refused before its send, stored on PostgreSQL.
    When: The strategy polls again within the exit deadline.
    Then: The refusal no longer blocks the scope and a new exit is admitted.
    """
    repository, _ = postgres_repo
    await seed(repository)
    await check_unsent_exit_is_sold_again(repository, STALE)


async def test_exit_release_waits_for_a_running_send_claim_on_postgresql(
    postgres_repo: tuple[SQLAlchemyRepository, str],
) -> None:
    """Never sell again while the executor claims the send of the first exit.

    The journal row holds the poll back until it owns the process lock. That lock and
    the wallet fence belong to the whole database, so a test in another schema could
    otherwise wait for one while it holds the other.

    Given: An exit whose command has ended, and an executor that holds the wallet
        fence with a send claim it has not committed yet.
    When: The strategy polls, and the claim then commits.
    Then: The poll waited for the fence, sees the claim, and records an incident.
    """
    repository, application_name = postgres_repo
    await seed(repository)
    await _prove_buy(repository)
    sent = await send_exit(repository)
    await end_exit(repository, sent, STALE)
    async with asyncio.TaskGroup() as tasks, repository.session() as holder:
        await holder.scalar(select(OneshotRoundtripJournal.id).with_for_update())
        poll = tasks.create_task(poll_exit(repository, 2))
        await _wait_for_lock(repository, application_name, _JOURNAL_LOCK)
        async with repository.live_wallet_writer(WALLET) as executor:
            store = await LiveWalletStore.open(executor, WALLET)
            store.record_fact(sent[0], "started")
            await executor.flush()
            await holder.rollback()
            await _wait_for_lock(repository, application_name, _WALLET_FENCE)
            await executor.commit()
    assert poll.result().outcome == "incident"
    row = await sell_journal(repository)
    assert (row.incident_reason, row.sell_command_public_id) == ("rejected", sent[1])
