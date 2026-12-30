"""Wire contracts for authenticated AI agent subscription telemetry."""

from datetime import UTC
from datetime import datetime
from typing import Annotated
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime
from pydantic import Field
from pydantic import field_validator

from snapper.api.schemas.base import StrictBody

AiAgentUsageRole = Literal["review", "research"]
AiAgentUsageStatus = Literal["known", "unknown"]
AiAgentUsageHint = Literal["room_for_stronger_model", "fits", "choose_lighter_model", "unknown"]
AiAgentDescription = Annotated[str, Field(min_length=1, max_length=128)]
AiAgentPoolId = Annotated[str, Field(pattern=r"^[0-9a-f]{16}$")]


class AiAgentUsageWindowReading(StrictBody):
    """One reported provider rate-limit window."""

    duration_minutes: int = Field(gt=0)
    used_percent: float = Field(ge=0, le=100, allow_inf_nan=False)
    resets_at: AwareDatetime

    @field_validator("resets_at")
    @classmethod
    def normalize_reset_time(cls, value: datetime) -> datetime:
        """Use a UTC reset instant for new reports and previously stored readings.

        Args:
            value: A timezone-aware reset timestamp from the provider.

        Returns:
            The same instant in UTC.
        """
        return value.astimezone(UTC)


class AiAgentUsageReport(StrictBody):
    """One agent's report, with its identity derived from the authenticated bearer."""

    report_public_id: UUID
    observed_at: AwareDatetime
    provider: Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,31}$")]
    limit_id: AiAgentDescription
    pool_id: AiAgentPoolId | None = None
    model: AiAgentDescription | None = None
    effort: AiAgentDescription | None = None
    duration_seconds: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    waiting_signals: int | None = Field(default=None, ge=0)
    answer_public_id: UUID | None = None
    windows: list[AiAgentUsageWindowReading] = Field(default_factory=list, max_length=8)

    @field_validator("windows")
    @classmethod
    def validate_unique_windows(
        cls, windows: list[AiAgentUsageWindowReading]
    ) -> list[AiAgentUsageWindowReading]:
        """Accept each window duration once per observation.

        Args:
            windows: Rate-limit readings carried by the report.

        Returns:
            The original windows when their durations are distinct.

        Raises:
            ValueError: When a window duration is duplicated.
        """
        if len({window.duration_minutes for window in windows}) != len(windows):
            raise ValueError("window durations must be distinct")
        return windows


class AiAgentUsageReading(AiAgentUsageReport):
    """A stored report with server-verified agent identity and optional answer linkage."""

    role: AiAgentUsageRole
    agent_public_id: str
    answered_at: AwareDatetime | None = None


class AiAgentUsageReportReceipt(StrictBody):
    """Acknowledge a new report or an idempotent retry of its identifier."""

    report_public_id: UUID
    recorded: bool


class AiAgentUsageAgentStatus(StrictBody):
    """One agent's freshest model metadata and independent signal-delivery state."""

    role: AiAgentUsageRole
    agent_public_id: str
    status: AiAgentUsageStatus
    model: str | None
    effort: str | None
    observed_at: datetime | None
    waiting_signals: int | None
    last_answered_at: datetime | None


class AiAgentUsageWindowStatus(StrictBody):
    """The latest known window observation and optional server-side usage forecast."""

    duration_minutes: int
    status: AiAgentUsageStatus
    used_percent: float | None
    free_percent: float | None
    resets_at: datetime | None
    observed_at: datetime | None
    forecast_used_percent: float | None


class AiAgentUsagePoolStatus(StrictBody):
    """One subscription pool with its agents and quota windows shown together."""

    provider: str
    limit_id: str
    pool_id: str | None
    agents: list[AiAgentUsageAgentStatus]
    windows: list[AiAgentUsageWindowStatus]
    hint: AiAgentUsageHint
    cost_percent_per_answer: float | None = None


class AiAgentUsageOverview(StrictBody):
    """Server-computed subscription overview for the AI reviews page."""

    generated_at: datetime
    status: AiAgentUsageStatus
    pools: list[AiAgentUsagePoolStatus]


class AiAgentUsageAnswerResponse(StrictBody):
    """Answer-linked usage metadata with explicit unknown for historical answers."""

    status: AiAgentUsageStatus
    reading: AiAgentUsageReading | None
