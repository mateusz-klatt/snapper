"""Durable candidate captures waiting for later Kraken native ledger coverage.

These rows contain original account evidence, without asserting a cut or
granting reconciliation authority. The caller owns the database transaction
and wallet fence. None of the storage operations commit or acquire a lock.
"""

import json
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import Literal
from typing import cast
from uuid import UUID

from sqlalchemy import BigInteger
from sqlalchemy import CheckConstraint
from sqlalchemy import Index
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy import Text
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped
from sqlalchemy.orm import mapped_column

from snapper.core.json_types import JsonObject
from snapper.data.models import Base
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

_TABLE: Final[str] = "portfolio_margin_cash_pending_captures"
type _Value = str | int | datetime


def _utc(value: datetime) -> datetime:
    """Canonicalize one capture or query clock without guessing its timezone."""
    if value.utcoffset() is None:
        raise ValueError("Margin cash pending clocks must be timezone aware")
    return value.astimezone(UTC)


def _require_integer(value: int, minimum: int) -> None:
    """Reject bool and out-of-range values before they acquire integer storage meaning."""
    if type(value) is not int or value < minimum:
        raise ValueError("Margin cash pending evidence has an invalid integer boundary")


@dataclass(frozen=True, slots=True)
class MarginCashPendingScope:
    """Exact active method revision and credential/account identity for one wallet."""

    wallet_public_id: str
    method_config_public_id: str
    method_config_revision_id: int
    account_scope: str
    credential_public_id: str
    credential_timestamp: datetime
    exchange: Literal["kraken"] = "kraken"
    mode: Literal["live"] = "live"

    def __post_init__(self) -> None:
        """Pin canonical identity and reject anything outside the live Kraken route."""
        if (self.exchange, self.mode) != ("kraken", "live"):
            raise ValueError("Margin cash pending captures require live Kraken Spot")
        if not (
            0 < len(self.account_scope) <= 160 and self.account_scope == self.account_scope.strip()
        ):
            raise ValueError("Margin cash pending capture needs the native account identity")
        _require_integer(self.method_config_revision_id, 1)
        for name in ("wallet_public_id", "method_config_public_id", "credential_public_id"):
            object.__setattr__(self, name, str(UUID(getattr(self, name))))
        object.__setattr__(self, "credential_timestamp", _utc(self.credential_timestamp))


@dataclass(frozen=True, slots=True)
class MarginCashPendingCapture:
    """Immutable observation binding and account evidence, awaiting ledger proof."""

    public_id: str
    scope: MarginCashPendingScope
    venue_account_state_id: int
    venue_account_state_public_id: str
    venue_account_observation_id: int
    started_at: datetime
    completed_at: datetime
    authoritative_until: datetime
    watermark_before: int
    watermark_after: int
    raw_evidence: JsonObject

    def __post_init__(self) -> None:
        """Keep the original UTC read bracket, deadline and execution boundaries."""
        for name in ("public_id", "venue_account_state_public_id"):
            object.__setattr__(self, name, str(UUID(getattr(self, name))))
        for name in ("started_at", "completed_at", "authoritative_until"):
            object.__setattr__(self, name, _utc(getattr(self, name)))
        _require_integer(self.venue_account_state_id, 1)
        _require_integer(self.venue_account_observation_id, 1)
        _require_integer(self.watermark_before, 0)
        _require_integer(self.watermark_after, self.watermark_before)
        if not (
            self.scope.credential_timestamp
            <= self.started_at
            <= self.completed_at
            <= self.authoritative_until
        ):
            raise ValueError("Margin cash pending evidence has an invalid capture interval")


class PortfolioMarginCashPendingCapture(Base):
    """Stored evidence before a settled ledger receipt can prove the account cut."""

    __tablename__ = _TABLE
    __table_args__ = (
        CheckConstraint(
            "exchange = 'kraken' AND mode = 'live'", name="ck_margin_cash_pending_route"
        ),
        CheckConstraint(
            "method_config_revision_id > 0 AND venue_account_state_id > 0 "
            "AND venue_account_observation_id > 0",
            name="ck_margin_cash_pending_observation",
        ),
        CheckConstraint(
            "credential_timestamp <= started_at AND started_at <= completed_at "
            "AND completed_at <= authoritative_until",
            name="ck_margin_cash_pending_clocks",
        ),
        CheckConstraint(
            "watermark_before >= 0 AND watermark_after >= watermark_before",
            name="ck_margin_cash_pending_watermarks",
        ),
        Index(
            "ix_margin_cash_pending_scope_completed",
            "wallet_public_id",
            "method_config_revision_id",
            "credential_public_id",
            "completed_at",
            "public_id",
        ),
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[Literal["kraken"]] = mapped_column(String(32), nullable=False)
    mode: Mapped[Literal["live"]] = mapped_column(String(8), nullable=False)
    method_config_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    method_config_revision_id: Mapped[int] = mapped_column(Integer(), nullable=False)
    account_scope: Mapped[str] = mapped_column(String(160), nullable=False)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    venue_account_state_id: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    venue_account_state_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    venue_account_observation_id: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    started_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    completed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    authoritative_until: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    watermark_before: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    watermark_after: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    raw_evidence_json: Mapped[str] = mapped_column(Text(), nullable=False)


def _scope_values(scope: MarginCashPendingScope) -> dict[str, _Value]:
    """Bind the complete wallet, method, and venue account identity for the query."""
    return {
        "wallet_public_id": scope.wallet_public_id,
        "exchange": scope.exchange,
        "mode": scope.mode,
        "method_config_public_id": scope.method_config_public_id,
        "method_config_revision_id": scope.method_config_revision_id,
        "account_scope": scope.account_scope,
        "credential_public_id": scope.credential_public_id,
        "credential_timestamp": scope.credential_timestamp,
    }


def _values(capture: MarginCashPendingCapture) -> dict[str, _Value]:
    """Encode the original observation and canonical, finite raw JSON evidence."""
    if not isinstance(capture.raw_evidence, dict):
        raise ValueError("Margin cash pending raw evidence must be a JSON object")
    return {
        **_scope_values(capture.scope),
        "public_id": capture.public_id,
        "venue_account_state_id": capture.venue_account_state_id,
        "venue_account_state_public_id": capture.venue_account_state_public_id,
        "venue_account_observation_id": capture.venue_account_observation_id,
        "started_at": capture.started_at,
        "completed_at": capture.completed_at,
        "authoritative_until": capture.authoritative_until,
        "watermark_before": capture.watermark_before,
        "watermark_after": capture.watermark_after,
        "raw_evidence_json": json.dumps(
            capture.raw_evidence, allow_nan=False, sort_keys=True, separators=(",", ":")
        ),
    }


def _decode(row: PortfolioMarginCashPendingCapture) -> MarginCashPendingCapture:
    """Reconstruct a capture without retaining the database session or changing its clocks."""
    evidence: object = json.loads(row.raw_evidence_json)
    if not isinstance(evidence, dict):
        raise RuntimeError("Stored margin cash pending evidence is not a JSON object")
    return MarginCashPendingCapture(
        public_id=row.public_id,
        scope=MarginCashPendingScope(
            wallet_public_id=row.wallet_public_id,
            method_config_public_id=row.method_config_public_id,
            method_config_revision_id=row.method_config_revision_id,
            account_scope=row.account_scope,
            credential_public_id=row.credential_public_id,
            credential_timestamp=row.credential_timestamp,
            exchange=row.exchange,
            mode=row.mode,
        ),
        venue_account_state_id=row.venue_account_state_id,
        venue_account_state_public_id=row.venue_account_state_public_id,
        venue_account_observation_id=row.venue_account_observation_id,
        started_at=row.started_at,
        completed_at=row.completed_at,
        authoritative_until=row.authoritative_until,
        watermark_before=row.watermark_before,
        watermark_after=row.watermark_after,
        raw_evidence=cast(JsonObject, evidence),
    )


def _require_transaction(session: AsyncSession) -> None:
    """Require the caller to open the transaction before reading or writing evidence."""
    if not session.in_transaction():
        raise RuntimeError("Margin cash pending evidence requires a caller-owned transaction")


async def append_margin_cash_pending(
    session: AsyncSession, capture: MarginCashPendingCapture
) -> bool:
    """Append a candidate or verify a replay of the exact same capture.

    Args:
        session: Open transaction holding the caller's wallet fence.
        capture: Frozen evidence from one account attempt.

    Returns:
        True for a new append, False for a replay of identical evidence.

    Raises:
        NotImplementedError: When the caller's database lacks a supported dialect.
        ValueError: When the ID already refers to different evidence.
    """
    _require_transaction(session)
    dialect = session.get_bind().dialect.name
    if dialect not in ("sqlite", "postgresql"):
        raise NotImplementedError(f"Margin cash pending storage is unsupported on {dialect}")
    insert = pg_insert if dialect == "postgresql" else sqlite_insert
    values = _values(capture)
    model = PortfolioMarginCashPendingCapture
    statement = (
        insert(model)
        .values(**values)
        .on_conflict_do_nothing(index_elements=["public_id"])
        .returning(model.public_id)
    )
    if await session.scalar(statement) is not None:
        return True
    existing = (
        await session.scalars(select(model).where(model.public_id == capture.public_id))
    ).one()
    if _values(_decode(existing)) != values:
        raise ValueError("Margin cash pending capture ID was reused for different evidence")
    return False


async def list_eligible_margin_cash_pending(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    *,
    wire_end_at: datetime,
    now: datetime,
    limit: int,
) -> list[MarginCashPendingCapture]:
    """Read the oldest bounded captures the later ledger pass could cover.

    The query selects candidates only. It does not certify coverage or give a
    stale result a fresh deadline.

    Args:
        session: Open transaction in the caller's wallet scope.
        scope: Exact account, method and credential revision to match.
        wire_end_at: The inclusive end of the later native ledger window.
        now: Current time, before or at the capture's original authority deadline.
        limit: Maximum number of candidates to read.

    Returns:
        Possibly eligible captures ordered by completion time and stable ID.
    """
    _require_transaction(session)
    if limit <= 0:
        return []
    model = PortfolioMarginCashPendingCapture
    statement = (
        select(model)
        .filter_by(**_scope_values(scope))
        .where(model.completed_at <= _utc(wire_end_at), model.authoritative_until >= _utc(now))
        .order_by(model.completed_at, model.public_id)
        .limit(limit)
    )
    return [_decode(row) for row in (await session.scalars(statement)).all()]
