"""Opt-in live-PostgreSQL witness for the windowed trade-integrity probes.

The mocked dialect tests pin statement text and binds only. This module runs
the real windowed statements against a daily range-partitioned ``trades``
table on the production dialect and proves four things:

- in-window conflicts are findings and out-of-window ones are not, for both
  monitors, and an obligation without an execution time is a finding;
- for candidates without a finding, PostgreSQL never executes the scans of
  populated partitions outside the probe window while it scans the
  in-window control partition, under a custom and under a forced generic
  plan, with the parameter types the driver binds;
- one complete repository call of a 25,000-row windowed page and a full
  2,000-row worklog batch finishes inside the 45-second monitor budget;
- a row whose transaction is still open when newer ids commit is checked after
  it commits, also when the monitor went on without it.

Every test SKIPS unless the session database URL (``DB_URL``, the Makefile's
``TEST_DB_URL`` pass-through) is a PostgreSQL URL, so the default SQLite
runs are undisturbed. Each test builds its own private schema holding
``trades`` with 25 daily partitions, ``trade_integrity_worklog`` and
``trade_integrity_monitor_cursors``, runs with that schema as its only
search path, and drops the schema on teardown. Nothing in ``public`` is read
or written. Opt in against an isolated scratch database, never production::

    make test TEST_DB_URL=postgresql+asyncpg://USER:PASS@HOST/SCRATCH_DB

Run with ``--log-cli-level=INFO`` to see the measured call times.
"""

import json
import logging
import os
import time
from collections.abc import AsyncIterator
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Literal
from typing import cast
from uuid import uuid4

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.core.json_types import JsonObject
from snapper.data.models import TradeIntegrityMonitorCursor
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeIntegrityFinding
from snapper.data.repository_types import TradeIntegrityRunResult
from snapper.data.trade_integrity import _M1_WINDOWED_POSTGRES_QUERY
from snapper.data.trade_integrity import _M2_WINDOWED_POSTGRES_QUERY
from snapper.data.trade_integrity import _find_m1_postgresql
from snapper.data.trade_integrity import _find_m1_windowed_postgresql
from snapper.data.trade_integrity import _find_m2_windowed_postgresql
from snapper.data.trade_integrity import _FindingCollector
from snapper.data.trade_integrity import _M1Candidate
from snapper.data.trade_integrity import _M1WindowCandidate
from snapper.data.trade_integrity import _M2WindowCandidate

logger = logging.getLogger(__name__)

_ANCHOR = datetime(2026, 7, 20, tzinfo=UTC)
_FIRST_DAY_OFFSET = -12
_LAST_DAY_OFFSET = 12
_CANDIDATE_TIME = _ANCHOR + timedelta(hours=12)
_OUT_OF_WINDOW_DAYS = (-12, -9, 9, 12)
_SHIFTED_TIME = _CANDIDATE_TIME + timedelta(days=3)
_EXPECTED_LOOPS = {0: 2, -12: 0, -9: 0, 9: 1, 12: 0}
_ACTIVE_LITERAL = "TIMESTAMPTZ '9999-12-31 23:59:59+00'"
_SESSION_ID = "40000000-0000-0000-0000-000000000001"
_BUDGET_NOW = datetime(2026, 7, 21, 12, 0, tzinfo=UTC)
_BUDGET_SWEEP_START = datetime(2026, 7, 21, 6, 0, tzinfo=UTC)
_BUDGET_SWEEP_ROWS = 25_000
_BUDGET_WORKLOG_ROWS = 2_000
_BUDGET_SECONDS = 45.0
_M1_PARAMETERS = ("instrument_public_ids", "trade_ids", "executed_ats", "probe_window")
_M2_PARAMETERS = ("public_ids", "executed_ats", "probe_window")

type _Monitor = Literal["m1", "m2"]


def _configured_backend_name() -> str:
    """Return the backend name of the session-configured database URL.

    Reads the ``DB_URL`` environment variable the Makefile's ``TEST_DB_URL``
    pass-through sets for every test run; an unset or unparseable value maps
    to the empty string so the module skips instead of erroring.
    """
    url = os.environ.get("DB_URL", "")
    if not url:
        return ""
    try:
        return make_url(url).get_backend_name()
    except ArgumentError:
        return ""


pytestmark = pytest.mark.skipif(
    _configured_backend_name() != "postgresql",
    reason=(
        "live-PostgreSQL witness module: opt in via "
        "make test TEST_DB_URL=postgresql+asyncpg://... (see module docstring)"
    ),
)


def _day(offset: int) -> datetime:
    """Return the UTC midnight ``offset`` days after the anchor day.

    Args:
        offset: Day offset from the anchor.

    Returns:
        The partition's inclusive lower bound.
    """
    return _ANCHOR + timedelta(days=offset)


def _partition_name(offset: int) -> str:
    """Return the name of the daily partition ``offset`` days after the anchor.

    Args:
        offset: Day offset from the anchor.

    Returns:
        The unqualified partition table name.
    """
    return f"trades_d{_day(offset):%Y%m%d}"


def _schema_statements(schema: str) -> list[str]:
    """Build the private schema with partitioned trades and the monitor tables.

    The trades table mirrors the production column types, the daily range
    partitioning on ``executed_at`` and the indexes the probes and the sweep
    use. The active public-id index is not unique here, so that the tests can
    stage the duplicates M2 exists to detect.

    Args:
        schema: Private schema name.

    Returns:
        DDL statements in execution order.
    """
    statements = [
        f"CREATE SCHEMA {schema}",
        f"CREATE SEQUENCE {schema}.trades_id_seq",
        f"""
        CREATE TABLE {schema}.trades (
            id bigint NOT NULL DEFAULT nextval('{schema}.trades_id_seq'),
            public_id uuid NOT NULL,
            session_id uuid NOT NULL,
            sequence_id integer NOT NULL,
            timestamp timestamptz NOT NULL,
            known_to timestamptz NOT NULL,
            instrument_public_id uuid NOT NULL,
            price double precision NOT NULL,
            size double precision NOT NULL,
            side varchar(4) NOT NULL,
            trade_id varchar(64),
            executed_at timestamptz NOT NULL
        ) PARTITION BY RANGE (executed_at)
        """,
        (
            f"CREATE UNIQUE INDEX trades_p_uq_instr_tid_exec ON {schema}.trades "
            "(instrument_public_id, trade_id, executed_at)"
        ),
        f"CREATE INDEX trades_p_ix_ts ON {schema}.trades (timestamp)",
        (
            f"CREATE INDEX trades_p_ix_public_id_active ON {schema}.trades (public_id) "
            f"WHERE known_to = {_ACTIVE_LITERAL}"
        ),
        f"""
        CREATE TABLE {schema}.trade_integrity_worklog (
            id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            public_id uuid NOT NULL,
            instrument_public_id uuid NOT NULL,
            trade_id varchar(64),
            executed_at timestamptz,
            enqueued_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
            m1_pending boolean NOT NULL DEFAULT true,
            m2_pending boolean NOT NULL DEFAULT true
        )
        """,
        (
            f"CREATE INDEX ix_m1_pending ON {schema}.trade_integrity_worklog (id) "
            "WHERE m1_pending IS TRUE"
        ),
        (
            f"CREATE INDEX ix_m2_pending ON {schema}.trade_integrity_worklog (id) "
            "WHERE m2_pending IS TRUE"
        ),
        f"""
        CREATE TABLE {schema}.trade_integrity_monitor_cursors (
            monitor varchar(2) PRIMARY KEY,
            covered_through timestamptz NOT NULL,
            scan_cursor_timestamp timestamptz NOT NULL,
            scan_cursor_id bigint NOT NULL,
            scan_end timestamptz NOT NULL,
            updated_at timestamptz NOT NULL,
            scanned_id bigint,
            ceiling_id bigint,
            ceiling_xid bigint,
            recheck_id bigint,
            recheck_xid bigint,
            last_allocated_id bigint,
            scanned_executed_at timestamptz,
            ceiling_at timestamptz,
            id_covered_through timestamptz,
            id_start timestamptz,
            scanned_timestamp timestamptz,
            ceiling_writers json
        )
        """,
    ]
    for offset in range(_FIRST_DAY_OFFSET, _LAST_DAY_OFFSET + 1):
        statements.append(
            f"CREATE TABLE {schema}.{_partition_name(offset)} PARTITION OF {schema}.trades "
            f"FOR VALUES FROM ('{_day(offset).isoformat()}') "
            f"TO ('{_day(offset + 1).isoformat()}')"
        )
        statements.append(f"ALTER TABLE {schema}.{_partition_name(offset)} ADD PRIMARY KEY (id)")
    return statements


@pytest_asyncio.fixture
async def schema_engine() -> AsyncIterator[AsyncEngine]:
    """Yield an engine whose only search path is a fresh private schema.

    Yields:
        Engine with UTC sessions, as the repository configures them, bound
        to the private schema; the schema is dropped on teardown.
    """
    db_url = os.environ["DB_URL"]
    schema = f"ti_window_{uuid4().hex[:12]}"
    admin = create_async_engine(db_url, connect_args={"server_settings": {"timezone": "UTC"}})
    async with admin.begin() as connection:
        for statement in _schema_statements(schema):
            await connection.execute(text(statement))
    engine = create_async_engine(
        db_url,
        connect_args={"server_settings": {"timezone": "UTC", "search_path": schema}},
    )
    try:
        yield engine
    finally:
        await engine.dispose()
        async with admin.begin() as connection:
            await connection.execute(text(f"DROP SCHEMA {schema} CASCADE"))
        await admin.dispose()


async def _insert_trade(
    session: AsyncSession,
    *,
    public_id: str,
    instrument_public_id: str,
    trade_id: str,
    executed_at: datetime,
) -> None:
    """Insert one active trade row whose bus time lies outside every sweep.

    Args:
        session: Session bound to the private schema.
        public_id: Logical row identity.
        instrument_public_id: Instrument identity.
        trade_id: Venue trade identity.
        executed_at: Venue execution time, the partition key.
    """
    await session.execute(
        text(
            "INSERT INTO trades (public_id, session_id, sequence_id, timestamp, known_to, "
            "instrument_public_id, price, size, side, trade_id, executed_at) VALUES ("
            "CAST(:public_id AS uuid), CAST(:session_id AS uuid), 1, "
            "TIMESTAMPTZ '2026-06-01 00:00:00+00', "
            f"{_ACTIVE_LITERAL}, CAST(:instrument AS uuid), 1.0, 1.0, 'buy', :trade_id, "
            "CAST(:executed_at AS timestamptz))"
        ),
        {
            "public_id": public_id,
            "session_id": _SESSION_ID,
            "instrument": instrument_public_id,
            "trade_id": trade_id,
            "executed_at": executed_at,
        },
    )


@dataclass(frozen=True, slots=True)
class _Witness:
    """Identities of the two clean witness candidates.

    Attributes:
        instrument: Instrument shared by both candidates.
        anchored_public_id: Public id of the candidate at the anchor time.
        shifted_public_id: Public id of the candidate three days later.
    """

    instrument: str
    anchored_public_id: str
    shifted_public_id: str


async def _stage_witness_rows(engine: AsyncEngine) -> _Witness:
    """Stage two clean candidates whose windows cover different partitions.

    The anchored candidate ``witness-a`` has its control row at its own time
    in the anchor day's partition, and rows of the same venue identity and
    public id, active, in the partitions of days -12, -9, +9 and +12, so each
    would be a finding if its partition were read for it. The shifted
    candidate ``witness-b``, three days later, has only its control row; its
    window covers day +9 but not days -12, -9 or +12.

    Args:
        engine: Engine bound to the private schema.

    Returns:
        The identities of both candidates.
    """
    witness = _Witness(
        instrument=str(uuid4()),
        anchored_public_id=str(uuid4()),
        shifted_public_id=str(uuid4()),
    )
    async with async_sessionmaker(engine)() as session:
        for offset in (0, *_OUT_OF_WINDOW_DAYS):
            await _insert_trade(
                session,
                public_id=witness.anchored_public_id,
                instrument_public_id=witness.instrument,
                trade_id="witness-a",
                executed_at=_CANDIDATE_TIME + timedelta(days=offset),
            )
        await _insert_trade(
            session,
            public_id=witness.shifted_public_id,
            instrument_public_id=witness.instrument,
            trade_id="witness-b",
            executed_at=_SHIFTED_TIME,
        )
        await session.commit()
    async with engine.begin() as connection:
        await connection.execute(text("ANALYZE trades"))
    return witness


def _numbered(statement: str, names: Sequence[str]) -> str:
    """Replace the module's named binds with positional parameters for PREPARE.

    Args:
        statement: The module's statement text.
        names: Bind names in positional order; ``finding_limit`` comes last.

    Returns:
        The same statement with ``$1``..``$n`` parameters.
    """
    for index, name in enumerate((*names, "finding_limit"), start=1):
        statement = statement.replace(f":{name}", f"${index}")
    return statement


def _loops_by_relation(plan: JsonObject) -> dict[str, int]:
    """Sum the executed loops of every scan node per relation name.

    Args:
        plan: Root plan node of ``EXPLAIN (ANALYZE, FORMAT JSON)``.

    Returns:
        Actual loops per scanned relation; a relation that was never
        executed has zero, and one removed at plan start is absent.
    """
    loops: dict[str, int] = {}
    stack = [plan]
    while stack:
        node = stack.pop()
        relation = node.get("Relation Name")
        if isinstance(relation, str):
            loops[relation] = loops.get(relation, 0) + cast(int, node["Actual Loops"])
        stack.extend(cast(list[JsonObject], node.get("Plans", [])))
    return loops


async def _explain_executed(
    engine: AsyncEngine,
    *,
    plan_cache_mode: str,
    prepare: str,
    execute: str,
) -> dict[str, int]:
    """Explain one prepared execution under a forced plan cache mode.

    Args:
        engine: Engine bound to the private schema.
        plan_cache_mode: ``force_custom_plan`` or ``force_generic_plan``.
        prepare: ``PREPARE`` statement with the driver's parameter types.
        execute: ``EXECUTE`` statement with literal arguments.

    Returns:
        Actual loops per scanned relation.
    """
    async with engine.begin() as connection:
        await connection.exec_driver_sql(f"SET LOCAL plan_cache_mode = {plan_cache_mode}")
        await connection.exec_driver_sql(prepare)
        try:
            raw = (
                await connection.exec_driver_sql(
                    f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {execute}"
                )
            ).scalar_one()
        finally:
            await connection.exec_driver_sql("DEALLOCATE witness")
    document = cast(list[JsonObject], json.loads(raw) if isinstance(raw, str) else raw)
    return _loops_by_relation(cast(JsonObject, document[0]["Plan"]))


def _assert_pruned(loops: dict[str, int]) -> None:
    """Require partition scans that follow each candidate's own window.

    The anchor partition lies in both windows and is scanned once per
    candidate. Day +9 lies only in the shifted candidate's window, and days
    -12, -9 and +12 lie in neither, so their populated scans never execute.

    Args:
        loops: Actual loops per scanned relation.
    """
    observed = {offset: loops.get(_partition_name(offset), 0) for offset in _EXPECTED_LOOPS}
    assert observed == _EXPECTED_LOOPS, loops


@pytest.mark.parametrize("plan_cache_mode", ["force_custom_plan", "force_generic_plan"])
async def test_windowed_m1_never_executes_out_of_window_partitions(
    schema_engine: AsyncEngine,
    plan_cache_mode: str,
) -> None:
    """Prune populated M1 partitions per candidate, outside each one's window.

    Given: Two clean venue identities three days apart, the first with
        conflicting rows in four populated partitions outside its window, one
        of which lies inside the second candidate's window.
    When: The windowed M1 statement runs prepared with the driver's types
        under a custom and under a forced generic plan, and through the probe.
    Then: The probe finds nothing, and each partition is scanned exactly for
        the candidates whose window covers it.
    """
    witness = await _stage_witness_rows(schema_engine)
    async with async_sessionmaker(schema_engine)() as session:
        findings = await _find_m1_windowed_postgresql(
            session,
            [
                _M1WindowCandidate(witness.instrument, "witness-a", _CANDIDATE_TIME),
                _M1WindowCandidate(witness.instrument, "witness-b", _SHIFTED_TIME),
            ],
            _FindingCollector(),
        )

    loops = await _explain_executed(
        schema_engine,
        plan_cache_mode=plan_cache_mode,
        prepare=(
            "PREPARE witness(text[], text[], timestamptz[], interval, bigint) AS "
            + _numbered(_M1_WINDOWED_POSTGRES_QUERY.text, _M1_PARAMETERS)
        ),
        execute=(
            f"EXECUTE witness(ARRAY['{witness.instrument}', '{witness.instrument}']::text[], "
            "ARRAY['witness-a', 'witness-b']::text[], "
            f"ARRAY['{_CANDIDATE_TIME.isoformat()}', '{_SHIFTED_TIME.isoformat()}']"
            "::timestamptz[], interval '7 days', 20)"
        ),
    )

    assert findings == ()
    _assert_pruned(loops)


@pytest.mark.parametrize("plan_cache_mode", ["force_custom_plan", "force_generic_plan"])
async def test_windowed_m2_never_executes_out_of_window_partitions(
    schema_engine: AsyncEngine,
    plan_cache_mode: str,
) -> None:
    """Prune populated M2 partitions per candidate, outside each one's window.

    Given: Two clean public ids three days apart, the first with four more
        active rows in populated partitions outside its window, one of which
        lies inside the second candidate's window.
    When: The windowed M2 statement runs prepared with the driver's types
        under a custom and under a forced generic plan, and through the probe.
    Then: The probe finds nothing, and each partition is scanned exactly for
        the candidates whose window covers it.
    """
    witness = await _stage_witness_rows(schema_engine)
    async with async_sessionmaker(schema_engine)() as session:
        findings = await _find_m2_windowed_postgresql(
            session,
            [
                _M2WindowCandidate(witness.anchored_public_id, _CANDIDATE_TIME),
                _M2WindowCandidate(witness.shifted_public_id, _SHIFTED_TIME),
            ],
            _FindingCollector(),
        )

    loops = await _explain_executed(
        schema_engine,
        plan_cache_mode=plan_cache_mode,
        prepare=(
            "PREPARE witness(text[], timestamptz[], interval, bigint) AS "
            + _numbered(_M2_WINDOWED_POSTGRES_QUERY.text, _M2_PARAMETERS)
        ),
        execute=(
            f"EXECUTE witness(ARRAY['{witness.anchored_public_id}', "
            f"'{witness.shifted_public_id}']::text[], "
            f"ARRAY['{_CANDIDATE_TIME.isoformat()}', '{_SHIFTED_TIME.isoformat()}']"
            "::timestamptz[], interval '7 days', 20)"
        ),
    )

    assert findings == ()
    _assert_pruned(loops)


async def test_windowed_and_exact_probes_report_findings_on_postgresql(
    schema_engine: AsyncEngine,
) -> None:
    """Report in-window conflicts, skip out-of-window ones, and honour null times.

    Given: One venue identity with a conflict six days away, one with a
        conflict eight days away, one public id with active rows six days
        before and after its candidate, and one with the later row nine days
        after.
    When: The windowed probes and the exact M1 probe run on PostgreSQL.
    Then: Only the in-window conflicts are windowed findings, and an exact
        candidate without a time reports the stored row of its identity.
    """
    instrument = str(uuid4())
    near_public_id = str(uuid4())
    far_public_id = str(uuid4())
    async with async_sessionmaker(schema_engine)() as session:
        for trade_id, conflict_offset in (("near", 6), ("far", 8)):
            await _insert_trade(
                session,
                public_id=str(uuid4()),
                instrument_public_id=instrument,
                trade_id=trade_id,
                executed_at=_CANDIDATE_TIME + timedelta(days=conflict_offset),
            )
        for public_id, later_offset in ((near_public_id, 6), (far_public_id, 9)):
            for index, offset in enumerate((-6, later_offset)):
                await _insert_trade(
                    session,
                    public_id=public_id,
                    instrument_public_id=instrument,
                    trade_id=f"active-{public_id}-{index}",
                    executed_at=_CANDIDATE_TIME + timedelta(days=offset),
                )
        await session.commit()

        m1 = await _find_m1_windowed_postgresql(
            session,
            [
                _M1WindowCandidate(instrument, "near", _CANDIDATE_TIME),
                _M1WindowCandidate(instrument, "far", _CANDIDATE_TIME),
            ],
            _FindingCollector(),
        )
        m2 = await _find_m2_windowed_postgresql(
            session,
            [
                _M2WindowCandidate(near_public_id, _CANDIDATE_TIME),
                _M2WindowCandidate(far_public_id, _CANDIDATE_TIME),
            ],
            _FindingCollector(),
        )
        exact = await _find_m1_postgresql(session, [_M1Candidate(instrument, "far", None)])

    assert [(item.trade_id, item.conflicting_executed_at) for item in m1] == [
        ("near", _CANDIDATE_TIME + timedelta(days=6))
    ]
    assert [(item.public_id, item.active_count) for item in m2] == [(near_public_id, 2)]
    assert exact == (
        TradeIntegrityFinding(
            monitor="m1",
            public_id=None,
            instrument_public_id=instrument,
            trade_id="far",
            expected_executed_at=None,
            conflicting_executed_at=_CANDIDATE_TIME + timedelta(days=8),
            active_count=None,
        ),
    )


def _repository(engine: AsyncEngine) -> SQLAlchemyRepository:
    """Build a repository on the private schema without its own engine."""
    repository = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    repository.engine = engine
    repository.session_factory = async_sessionmaker(
        engine, expire_on_commit=False, class_=AsyncSession
    )
    return repository


@pytest.mark.parametrize("wait_minutes", [2, 11])
async def test_row_committed_after_newer_ids_is_still_checked(
    schema_engine: AsyncEngine, wait_minutes: int
) -> None:
    """Find a conflict whose lower id commits after the ceiling was fixed.

    Given: An open transaction holding a conflicting trade, and a newer committed trade.
    When: M1 runs before the wait limit or after it, and then the transaction commits.
    Then: No pass passes the open id for good, and the conflict is found after the commit.
    """
    instrument = str(uuid4())
    repository = _repository(schema_engine)

    async def tick(minutes: float) -> TradeIntegrityRunResult:
        """Run one M1 pass the given minutes after the reference time."""
        return await repository.run_trade_integrity_monitor(
            monitor="m1",
            now=_BUDGET_NOW + timedelta(minutes=minutes),
            sweep_limit=100,
            worklog_limit=100,
        )

    async def insert(session: AsyncSession, trade_id: str, shift: timedelta) -> None:
        """Insert one trade received inside the first sweep."""
        await _insert_trade(
            session,
            public_id=str(uuid4()),
            instrument_public_id=instrument,
            trade_id=trade_id,
            executed_at=_CANDIDATE_TIME + shift,
        )
        await session.execute(
            text("UPDATE trades SET timestamp = :bus WHERE trade_id = :trade_id"),
            {"bus": _BUDGET_NOW - timedelta(hours=1), "trade_id": trade_id},
        )

    async with repository.session() as older, repository.session() as newer:
        await insert(older, "torn", timedelta(0))
        await insert(older, "torn", timedelta(seconds=1))
        await insert(newer, "newest", timedelta(0))
        await newer.commit()

        assert (await tick(0)).sweep_rows == 0
        waiting = await tick(wait_minutes)
        assert (waiting.sweep_rows, waiting.lagged) == (
            (0, True) if wait_minutes < 10 else (1, True)
        )
        assert waiting.findings == ()
        await older.commit()

    found = await tick(wait_minutes + 0.5)
    assert [finding.trade_id for finding in found.findings] == ["torn"]


async def _stage_budget_rows(engine: AsyncEngine) -> None:
    """Stage one full windowed page and one full batch of clean obligations.

    The 25,000 swept rows have bus times inside the first sweep of
    ``_BUDGET_NOW`` and execution times over three days. The 2,001 owed rows
    have bus times before the sweep and execution times over all 25
    partitions, and each has a worklog obligation with its own values, so
    every exact probe reads every partition and finds nothing.

    Args:
        engine: Engine bound to the private schema.
    """
    instrument = str(uuid4())
    insert = (
        "INSERT INTO trades (public_id, session_id, sequence_id, timestamp, known_to, "
        "instrument_public_id, price, size, side, trade_id, executed_at) "
        "SELECT gen_random_uuid(), CAST(:session_id AS uuid), 1, {bus_time}, "
        f"{_ACTIVE_LITERAL}, CAST(:instrument AS uuid), 1.0, 1.0, 'buy', {{trade_id}}, "
        "{executed_at} FROM generate_series(1, CAST(:rows AS integer)) AS n"
    )
    async with engine.begin() as connection:
        await connection.execute(
            text(
                insert.format(
                    bus_time="CAST(:first_bus_time AS timestamptz) + n * interval '1 second'",
                    trade_id="'swept-' || n",
                    executed_at=(
                        "CAST(:anchor AS timestamptz) + (n % 72) * interval '1 hour' "
                        "+ n * interval '1 microsecond'"
                    ),
                )
            ),
            {
                "session_id": _SESSION_ID,
                "instrument": instrument,
                "first_bus_time": _BUDGET_SWEEP_START,
                "anchor": _ANCHOR,
                "rows": _BUDGET_SWEEP_ROWS,
            },
        )
        await connection.execute(
            text(
                insert.format(
                    bus_time="TIMESTAMPTZ '2026-06-01 00:00:00+00' + n * interval '1 second'",
                    trade_id="'owed-' || n",
                    executed_at=(
                        "CAST(:first_day AS timestamptz) + (n % 25) * interval '1 day' "
                        "+ interval '6 hours' + n * interval '1 microsecond'"
                    ),
                )
            ),
            {
                "session_id": _SESSION_ID,
                "instrument": instrument,
                "first_day": _day(_FIRST_DAY_OFFSET),
                "rows": _BUDGET_WORKLOG_ROWS + 1,
            },
        )
        await connection.execute(
            text(
                "INSERT INTO trade_integrity_worklog "
                "(public_id, instrument_public_id, trade_id, executed_at) "
                "SELECT public_id, instrument_public_id, trade_id, executed_at FROM trades "
                "WHERE trade_id LIKE 'owed-%' ORDER BY id"
            )
        )
        await connection.execute(text("ANALYZE trades"))
        await connection.execute(text("ANALYZE trade_integrity_worklog"))


@pytest.mark.parametrize("monitor", ["m1", "m2"])
async def test_complete_call_with_full_page_and_worklog_fits_the_budget(
    schema_engine: AsyncEngine,
    monitor: _Monitor,
) -> None:
    """Finish one complete repository call inside the 45-second monitor budget.

    Given: A first sweep of 25,000 clean rows and 2,000 clean worklog
        obligations spread over 25 daily partitions, after a pass that fixed
        the ceiling and took one more obligation.
    When: The repository runs one complete pass of the monitor with the
        default page, a full worklog batch and the derived statement timeout.
    Then: The pass reads the whole page and batch, finds nothing and finishes
        inside 45 seconds.
    """
    await _stage_budget_rows(schema_engine)
    repository = _repository(schema_engine)
    await repository.run_trade_integrity_monitor(
        monitor=monitor, now=_BUDGET_NOW, sweep_limit=_BUDGET_SWEEP_ROWS, worklog_limit=1
    )

    started = time.perf_counter()
    result = await repository.run_trade_integrity_monitor(
        monitor=monitor,
        now=_BUDGET_NOW + timedelta(seconds=30),
        sweep_limit=_BUDGET_SWEEP_ROWS,
        worklog_limit=_BUDGET_WORKLOG_ROWS,
        statement_timeout_seconds=_BUDGET_SECONDS - 2.0,
    )
    elapsed = time.perf_counter() - started
    logger.info("trade integrity %s complete call took %.3f s", monitor, elapsed)

    assert result.findings == ()
    assert (result.sweep_rows, result.worklog_rows) == (_BUDGET_SWEEP_ROWS, _BUDGET_WORKLOG_ROWS)
    assert elapsed < _BUDGET_SECONDS


async def _tick(
    repository: SQLAlchemyRepository, minutes: float, limit: int = 10
) -> TradeIntegrityRunResult:
    """Run a bounded M1 page on the isolated partition tree."""
    return await repository.run_trade_integrity_monitor(
        monitor="m1",
        now=_BUDGET_NOW + timedelta(minutes=minutes),
        sweep_limit=limit,
        worklog_limit=10,
        statement_timeout_seconds=5,
    )


async def _insert_recent(session: AsyncSession, instrument: str, trade_id: str, day: int) -> None:
    """Write a trade with a fresh bus time, normally allocating its own id."""
    public_id = str(uuid4())
    await _insert_trade(
        session,
        public_id=public_id,
        instrument_public_id=instrument,
        trade_id=trade_id,
        executed_at=_CANDIDATE_TIME + timedelta(days=day),
    )
    await session.execute(
        text("UPDATE trades SET timestamp = :bus WHERE public_id = CAST(:pid AS uuid)"),
        {"pid": public_id, "bus": _BUDGET_SWEEP_START + timedelta(seconds=day)},
    )


@pytest.mark.parametrize(
    ("keys", "pages"),
    [
        pytest.param([20, 30, 10], [[10, 30], [20]], id="minimum-after-two"),
        pytest.param([42, 42, 42], [[42, 42], [42]], id="three-partitions"),
    ],
)
async def test_pages_span_disordered_ids_and_daily_partitions(
    schema_engine: AsyncEngine, keys: list[int], pages: list[list[int]]
) -> None:
    """Traverse all eligible partitions even on a full page of the same id.

    Given: Three distinct partitions with ids unrelated to receipt order.
    When: Two PostgreSQL passes use two-row pages in separate sessions.
    Then: Every row is read and the tie key survives only the full page.
    """
    repo = _repository(schema_engine)
    instrument = str(uuid4())
    async with repo.session() as session:
        for index, key in enumerate(keys):
            await _insert_recent(session, instrument, f"key-{index}", index)
            await session.execute(
                text("UPDATE trades SET id=:key WHERE trade_id=:tid"),
                {"key": key, "tid": f"key-{index}"},
            )
        await session.execute(text("SELECT setval('trades_id_seq', :last)"), {"last": max(keys)})
        await session.commit()
    start = await _tick(repo, 0, 2)
    first = await _tick(repo, 1, 2)
    assert (first.sweep_rows, first.cursor_id, first.covered_through) == (
        len(pages[0]),
        pages[0][-1],
        start.covered_through,
    )
    async with repo.session() as session:
        state = await session.get(TradeIntegrityMonitorCursor, "m1")
        assert state is not None
        assert (state.scanned_id, state.scanned_executed_at) == (
            keys[1],
            _CANDIDATE_TIME + timedelta(days=1),
        )
        state.scan_end = state.covered_through = state.scan_cursor_timestamp = (
            _BUDGET_NOW + timedelta(hours=2)
        )
        await session.commit()
    last = await _tick(repo, 180, 2)
    assert (last.sweep_rows, last.cursor_id, last.pass_completed) == (
        len(pages[1]),
        max(keys),
        True,
    )
    assert last.covered_through == _BUDGET_NOW
    async with repo.session() as session:
        state = await session.get(TradeIntegrityMonitorCursor, "m1")
        assert state is not None and state.scanned_executed_at is None


@pytest.mark.parametrize("reset", [False, True])
async def test_restore_cannot_jump_over_future_allocations(
    schema_engine: AsyncEngine, reset: bool
) -> None:
    """Read newly allocated low ids despite higher archived physical ids.

    Given: An explicit restore ahead of an unused or visibly reset sequence.
    When: Later live writes allocate consecutive ids without worklog entries.
    Then: An uncalled sequence excludes the next id and M1 detects the live pair.
    """
    repo = _repository(schema_engine)
    instrument = str(uuid4())
    async with repo.session() as session:
        await _insert_recent(session, instrument, "archived", 0)
        await session.execute(text("UPDATE trades SET id=9000"))
        await session.execute(
            text("SELECT setval('trades_id_seq', :n, false)"), {"n": 100 if reset else 1}
        )
        await session.commit()
    await _tick(repo, 0)
    old = await _tick(repo, 1)
    assert (old.cursor_id, old.sweep_rows) == (99 if reset else 0, 1)
    if reset:
        async with repo.session() as session:
            await session.execute(text("SELECT setval('trades_id_seq', 1, false)"))
            await session.commit()
        restarted = await _tick(repo, 2)
        assert restarted.cursor_id == 0 and restarted.lagged
        recovered = await _tick(repo, 2.5)
        assert recovered.sweep_rows == 1 and not recovered.lagged
    async with repo.session() as session:
        await _insert_recent(session, instrument, "live", 1)
        await _insert_recent(session, instrument, "live", 2)
        await session.commit()
    assert (await _tick(repo, 3)).sweep_rows == 0
    found = await _tick(repo, 4)
    assert found.sweep_rows == 2
    assert {item.trade_id for item in found.findings} == {"live"}


async def test_one_writer_allocates_on_both_sides_of_a_frozen_ceiling(
    schema_engine: AsyncEngine,
) -> None:
    """A later open transaction cannot defer the first replay indefinitely.

    Given: An uncommitted allocation before the ceiling and a pair after it.
    When: The sweep runs ahead, then the first writer commits while another stays open.
    Then: Replay stops at the original ceiling and a fresh scan catches the later pair.
    """
    repo = _repository(schema_engine)
    instrument = str(uuid4())
    await _tick(repo, -2)
    assert (await _tick(repo, -1)).pass_completed
    async with repo.session() as slow, repo.session() as middle, repo.session() as quick:
        await _insert_recent(slow, instrument, "before", 0)
        await _insert_recent(quick, instrument, "visible", 1)
        await quick.commit()
        await _tick(repo, 0)
        assert not (await _tick(repo, 1)).pass_completed
        await _insert_recent(middle, instrument, "middle", 2)
        await _insert_recent(slow, instrument, "later", 3)
        await _insert_recent(slow, instrument, "later", 4)
        await _insert_recent(quick, instrument, "visible-later", 5)
        await quick.commit()
        early = await _tick(repo, 11)
        assert (early.sweep_rows, early.lagged, early.pass_completed) == (2, True, False)
        assert (await _tick(repo, 12)).sweep_rows == 0
        await slow.commit()
        replay = await _tick(repo, 13)
        assert (replay.cursor_id, replay.sweep_rows, replay.pass_completed) == (2, 2, True)
        assert (await _tick(repo, 14)).sweep_rows == 0
        await middle.commit()
        result = await _tick(repo, 15)
        assert result.sweep_rows == 4
        assert {item.trade_id for item in result.findings} == {"later"}


async def test_sequence_writer_without_xid_cannot_escape_the_mark(
    schema_engine: AsyncEngine,
) -> None:
    """Wait for a live sequence owner even before a permanent xid is assigned.

    Given: A primed sequence and an outstanding allocation with only a virtual xid.
    When: The monitor fixes a ceiling and takes its next snapshot before the writer inserts.
    Then: The scan waits for the virtual writer and checks the committed lower id.
    """
    repo = _repository(schema_engine)
    async with repo.session() as writer:
        await writer.execute(text("SELECT nextval('trades_id_seq')"))
        await writer.commit()
        await _tick(repo, -2)
        assert (await _tick(repo, -1)).pass_completed
        held = await writer.scalar(text("SELECT nextval('trades_id_seq')"))
        assert await writer.scalar(text("SELECT pg_current_xact_id_if_assigned() IS NULL"))
        await _tick(repo, 0)
        waiting = await _tick(repo, 1)
        assert not waiting.pass_completed and waiting.sweep_rows == 0
        async with repo.session() as observer:
            cursor = await observer.get(TradeIntegrityMonitorCursor, "m1")
            assert cursor is not None and cursor.ceiling_writers
        await _insert_recent(writer, str(uuid4()), "waiting", 0)
        await writer.execute(text("UPDATE trades SET id=:held"), {"held": held})
        assert not (await _tick(repo, 1.5)).pass_completed
        await writer.commit()
    found = await _tick(repo, 2)
    assert (found.pass_completed, found.sweep_rows, found.cursor_id) == (True, 1, held)


async def test_three_later_partitions_share_an_allocated_id(schema_engine: AsyncEngine) -> None:
    """Keep the partition tie through multiple allocation pages after bootstrap.

    Given: A completed bootstrap and three later partitions with one physical id.
    When: The steady allocation scan opens a fresh session for every one-row page.
    Then: Every execution day is probed in order and the final short page clears the key.
    """
    repo = _repository(schema_engine)
    await _tick(repo, 0)
    assert (await _tick(repo, 1)).pass_completed
    async with repo.session() as writer:
        for day in (2, 0, 1):
            await _insert_recent(writer, str(uuid4()), f"duplicate-{day}", day)
        await writer.execute(text("UPDATE trades SET id=3"))
        await writer.commit()
    assert (await _tick(repo, 2)).cursor_id == 0
    for day in range(3):
        page = await _tick(repo, 3 + day, 1)
        assert page.sweep_rows == 1 and not page.pass_completed
        async with repo.session() as session:
            cursor = await session.get(TradeIntegrityMonitorCursor, "m1")
            assert cursor is not None and cursor.scanned_timestamp is None
            assert cursor.scanned_executed_at == _CANDIDATE_TIME + timedelta(days=day)
    final = await _tick(repo, 6, 1)
    assert final.pass_completed and final.sweep_rows == 0
    async with repo.session() as session:
        cursor = await session.get(TradeIntegrityMonitorCursor, "m1")
        assert cursor is not None and cursor.scanned_executed_at is None
