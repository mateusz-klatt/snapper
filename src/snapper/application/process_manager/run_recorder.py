"""Process run record persistence service.

Provides database operations for creating, updating, and querying
process run records that track execution history.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from typing import Any
from uuid import uuid7

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import desc
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.process_manager.models import ProcessConfigModel
from snapper.application.process_manager.models import ProcessRunScope
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.application.process_manager.strategy_scope import resolve_process_role_evidence
from snapper.config.settings import AppSettings
from snapper.core.json_types import JsonObject
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ProcessRun
from snapper.data.repository import get_repository
from snapper.data.repository import where_active_now
from snapper.messaging.infrastructure.publisher import SequenceTracker


def _config_scope_public_id(config: ProcessConfigModel, field: str) -> str | None:
    """Read one resolved scope identifier from a launch configuration."""
    value = config.parameters.get(field)
    if not isinstance(value, str) or not value:
        return None
    return value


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
                operator_public_id=_config_scope_public_id(config, "operator_public_id"),
                wallet_public_id=_config_scope_public_id(config, "wallet_public_id"),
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
    ) -> None:
        """Update an existing process run record.

        Args:
            public_id: Public ID to update.
            status: New status to set.
            result: Optional result data dict.
            error: Optional error message (truncated to 1024 chars).
        """
        repository = get_repository(self.settings.db_url)
        now = datetime.now(UTC)
        async with repository.session() as session:
            result_row = await session.execute(
                select(ProcessRun).where(
                    ProcessRun.public_id == public_id,
                    *where_active_now(ProcessRun),
                )
            )
            process_run = result_row.scalar_one_or_none()
            if process_run is None:
                logger.warning("Process run '{}' not found for status update", public_id)
                return
            await session.execute(
                update(ProcessRun).where(ProcessRun.id == process_run.id).values(known_to=now)
            )
            new_run = ProcessRun(
                public_id=process_run.public_id,
                process_name=process_run.process_name,
                operator_public_id=process_run.operator_public_id,
                wallet_public_id=process_run.wallet_public_id,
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

    async def get_active_run_scope(
        self,
        public_id: str,
        process_name: str,
    ) -> ProcessRunScope | None:
        """Return immutable authorization evidence for one active running run.

        Args:
            public_id: Exact run public ID captured by the launcher.
            process_name: Logical process name the run must still belong to.

        Returns:
            Immutable scope for a matching active RUNNING row, or None when
            the row is absent, terminal, or belongs to another process.
        """
        repository = get_repository(self.settings.db_url)
        async with repository.session() as session:
            result = await session.execute(
                select(ProcessRun).where(
                    ProcessRun.public_id == public_id,
                    *where_active_now(ProcessRun),
                )
            )
            run = result.scalar_one_or_none()
        if (
            run is None
            or run.process_name != process_name
            or run.status != ProcessRunStatusEnum.RUNNING.value
        ):
            return None
        if not isinstance(run.role, str) or not run.role:
            raise StrategyScopeError("invalid active process run role")
        role = resolve_process_role_evidence(
            (run.role,),
            invalid_detail="invalid active process run role",
        )
        return ProcessRunScope(
            public_id=run.public_id,
            process_name=run.process_name,
            role=role,
            operator_public_id=run.operator_public_id,
        )

    async def get_recent_runs(
        self,
        *,
        strategy_operator_public_ids: Sequence[str] | None,
        limit: int = 50,
        name: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve recent process run history.

        Args:
            strategy_operator_public_ids: Concrete desks whose strategy runs
                may be returned, an empty sequence for core-only visibility,
                or ``None`` for the trusted global/internal view.
            limit: Maximum number of runs to return.
            name: Filter by process name.

        Returns:
            List of run records with status, timestamps, and results.
        """
        repository = get_repository(self.settings.db_url)
        async with repository.session() as session:
            pr_ts, pr_kt = where_active_now(ProcessRun)
            stmt = select(ProcessRun).where(pr_ts, pr_kt)
            if strategy_operator_public_ids is not None:
                allowed_operators = tuple(dict.fromkeys(strategy_operator_public_ids))
                shared_roles = tuple(
                    role.value for role in ProcessRoleEnum if role is not ProcessRoleEnum.STRATEGY
                )
                if allowed_operators:
                    stmt = stmt.where(
                        or_(
                            ProcessRun.role.in_(shared_roles),
                            and_(
                                ProcessRun.role == ProcessRoleEnum.STRATEGY.value,
                                ProcessRun.operator_public_id.in_(allowed_operators),
                            ),
                        )
                    )
                else:
                    stmt = stmt.where(ProcessRun.role.in_(shared_roles))
            if name:
                stmt = stmt.where(ProcessRun.process_name == name)
            stmt = stmt.order_by(desc(ProcessRun.started_at)).limit(limit)
            result = await session.execute(stmt)
            runs = result.scalars().all()
        return [
            {
                "public_id": run.public_id,
                "session_id": run.session_id,
                "sequence_id": run.sequence_id,
                "timestamp": run.timestamp,
                "process_name": run.process_name,
                "operator_public_id": run.operator_public_id,
                "wallet_public_id": run.wallet_public_id,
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
