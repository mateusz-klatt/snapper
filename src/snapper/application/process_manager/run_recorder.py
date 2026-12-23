"""Process run record persistence service.

Provides database operations for creating, updating, and querying
process run records that track execution history.
"""

from datetime import UTC
from datetime import datetime
from typing import Any
from typing import Final
from uuid import uuid7

from loguru import logger
from sqlalchemy import desc
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.process_manager.manager_sessions import ManagerSession
from snapper.application.process_manager.manager_sessions import dead_sessions
from snapper.application.process_manager.models import ProcessConfigModel
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ProcessRun
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.messaging.infrastructure.publisher import SequenceTracker

_TERMINAL_RUN_STATUSES: frozenset[str] = frozenset(
    {
        ProcessRunStatusEnum.SUCCEEDED.value,
        ProcessRunStatusEnum.FAILED.value,
        ProcessRunStatusEnum.CANCELLED.value,
    }
)

_ORPHANED_RUN_ERROR: Final[str] = (
    "The process manager ended without recording the end of this run. "
    "The end time is when a later start found it."
)
"""Error of a run whose real end nobody has seen."""


async def list_running_strategy_inputs(repository: Repository) -> set[str]:
    """Read the input subscriptions recorded when each current strategy run launched.

    The launcher nests the effective constructor configuration under
    ``parameters``. Strategy inputs carry feed venues and all market-data
    legs independently of the exchange and instruments used for orders.

    A run that ends without a status update, such as one killed with its
    container, stays recorded as running. Only the newest run of each
    process therefore counts: an older running row describes a launch
    that a later one replaced, even when the process has since changed
    role. Launches recorded at the same instant are ordered by their
    time-ordered public ID, because a status update writes a new row ID.

    Args:
        repository: Database used by the process manager to persist runs.

    Returns:
        Input subscriptions of processes whose newest run is a running strategy.
    """
    recency = (
        func.row_number()
        .over(
            partition_by=ProcessRun.process_name,
            order_by=(ProcessRun.started_at.desc(), ProcessRun.public_id.desc()),
        )
        .label("recency")
    )
    ranked = (
        select(ProcessRun.parameters, ProcessRun.role, ProcessRun.status, recency)
        .where(*where_active_now(ProcessRun))
        .subquery()
    )
    statement = select(ranked.c.parameters).where(
        ranked.c.recency == 1,
        ranked.c.role == ProcessRoleEnum.STRATEGY,
        ranked.c.status == ProcessRunStatusEnum.RUNNING,
    )
    async with repository.session() as session:
        runs = list(await session.scalars(statement))
    topics: set[str] = set()
    for run in runs:
        parameters = (run or {}).get("parameters")
        inputs = parameters.get("inputs") if isinstance(parameters, dict) else None
        if isinstance(inputs, list):
            topics.update(topic for topic in inputs if isinstance(topic, str))
    return topics


class ProcessRunRecorder:
    """Persists process run records to the database.

    Handles creating new run records when processes start,
    updating status on completion or failure, and querying
    run history.

    Attributes:
        settings: Application settings for database access.
    """

    def __init__(self, settings: AppSettings) -> None:
        """Initialize the run recorder.

        Args:
            settings: Application settings for database URL.
        """
        self.settings = settings
        self._tracker = SequenceTracker()
        self._session = ManagerSession(self._tracker.session_id)

    async def create_run_record(
        self,
        config: ProcessConfigModel,
        parameters: JsonObject | None,
    ) -> str:
        """Create a new process run record in database.

        Args:
            config: Process configuration.
            parameters: Runtime parameters for this run.

        Returns:
            Generated public_id (UUID string).
        """
        repository = get_repository(self.settings.db_url)
        public_id = str(uuid7())
        now = datetime.now(UTC)
        async with repository.session() as session:
            run = ProcessRun(
                public_id=public_id,
                process_name=config.name,
                role=config.role.value,
                lifecycle=config.lifecycle.value,
                status=ProcessRunStatusEnum.RUNNING.value,
                parameters=parameters,
                tags=list(config.tags),
                started_at=now,
                timestamp=now,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence("process_runs"),
            )
            session.add(run)
            await session.commit()
        return public_id

    async def update_run_record(
        self,
        public_id: str,
        status: ProcessRunStatusEnum,
        *,
        result: JsonObject | None = None,
        error: str | None = None,
    ) -> bool:
        """Update an existing active process run record at most once.

        Locks the current SCD2 version with ``FOR UPDATE`` so concurrent
        writers on PostgreSQL serialize cleanly, skips runs whose active
        version is already terminal, and guards the close ``UPDATE`` on the
        current-revision predicate so overlapping finalizers cannot insert a
        second active row for ``public_id``.

        Args:
            public_id: Public ID to update.
            status: New status to set.
            result: Optional result data dict.
            error: Optional error message (truncated to 1024 chars).

        Returns:
            True when an active non-terminal version was closed and replaced;
            False when the run was missing, already closed, or already terminal.
        """
        repository = get_repository(self.settings.db_url)
        now = datetime.now(UTC)
        async with repository.session() as session:
            result_row = await session.execute(
                select(ProcessRun)
                .where(
                    ProcessRun.public_id == public_id,
                    where_current_revision(ProcessRun.known_to),
                )
                .with_for_update()
            )
            process_run = result_row.scalar_one_or_none()
            if process_run is None:
                logger.warning("Process run '{}' not found for status update", public_id)
                return False
            if process_run.status in _TERMINAL_RUN_STATUSES:
                return False
            close_result = await session.execute(
                update(ProcessRun)
                .where(
                    ProcessRun.id == process_run.id,
                    where_current_revision(ProcessRun.known_to),
                )
                .values(known_to=now)
            )
            closed_rows = getattr(close_result, "rowcount", None)
            if isinstance(closed_rows, int) and closed_rows == 0:
                return False
            new_run = ProcessRun(
                public_id=process_run.public_id,
                process_name=process_run.process_name,
                role=process_run.role,
                lifecycle=process_run.lifecycle,
                status=status.value,
                parameters=process_run.parameters,
                result=result if result is not None else process_run.result,
                error=error[:1024] if error is not None else process_run.error,
                tags=process_run.tags,
                started_at=process_run.started_at,
                completed_at=now,
                timestamp=now,
                known_to=KNOWN_TO_MAX,
                session_id=process_run.session_id,
                sequence_id=self._tracker.next_sequence("process_runs"),
            )
            session.add(new_run)
            await session.commit()
            return True

    async def close_orphaned_runs(self) -> int:
        """Close the running rows that dead process managers have left.

        This manager first shows that it is alive, so that no other one closes
        its rows. Only a manager that is provably dead loses its rows, see
        :mod:`snapper.application.process_manager.manager_sessions`.

        Returns:
            The number of closed runs.
        """
        self._session.claim()
        closed = 0
        for session_id in dead_sessions():
            for public_id in await self._list_running(session_id):
                closed += await self.update_run_record(
                    public_id, ProcessRunStatusEnum.FAILED, error=_ORPHANED_RUN_ERROR
                )
        return closed

    async def _list_running(self, session_id: str) -> list[str]:
        """List the runs that one process manager has recorded as running.

        Args:
            session_id: Session ID of the manager.

        Returns:
            The public IDs of the runs.
        """
        statement = select(ProcessRun.public_id).where(
            ProcessRun.session_id == session_id,
            ProcessRun.status == ProcessRunStatusEnum.RUNNING.value,
            where_current_revision(ProcessRun.known_to),
        )
        async with get_repository(self.settings.db_url).session() as session:
            return list(await session.scalars(statement))

    async def get_recent_runs(
        self,
        *,
        limit: int = 50,
        name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve recent process run history.

        Args:
            limit: Maximum number of runs to return.
            name: Filter by process name.

        Returns:
            List of run records with status, timestamps, and results.
        """
        repository = get_repository(self.settings.db_url)
        async with repository.session() as session:
            pr_ts, pr_kt = where_active_now(ProcessRun)
            stmt = (
                select(ProcessRun)
                .where(pr_ts, pr_kt)
                .order_by(desc(ProcessRun.started_at))
                .limit(limit)
            )
            if name:
                stmt = stmt.where(ProcessRun.process_name == name)
            result = await session.execute(stmt)
            runs = result.scalars().all()
        return [
            {
                "public_id": run.public_id,
                "session_id": run.session_id,
                "sequence_id": run.sequence_id,
                "timestamp": run.timestamp,
                "process_name": run.process_name,
                "status": run.status,
                "role": run.role,
                "lifecycle": run.lifecycle,
                "parameters": run.parameters,
                "result": run.result,
                "error": run.error,
                "tags": run.tags or [],
                "started_at": run.started_at.isoformat(),
                "completed_at": run.completed_at.isoformat() if run.completed_at else None,
            }
            for run in runs
        ]
