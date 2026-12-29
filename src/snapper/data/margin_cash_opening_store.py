"""Append-only opening transitions for the live Kraken cash writer.

The caller holds the reconciliation wallet fence. The transition records a
previous opening explicitly and never mutates a cut. This store verifies the
configuration and the persisted cut but does not certify external evidence.
"""

import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Final
from typing import Literal
from uuid import UUID

from sqlalchemy import CheckConstraint
from sqlalchemy import ForeignKey
from sqlalchemy import ForeignKeyConstraint
from sqlalchemy import Index
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy import UniqueConstraint
from sqlalchemy import event
from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped
from sqlalchemy.orm import aliased
from sqlalchemy.orm import mapped_column

from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.models import Base
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import UUIDColumn
from snapper.data.models import where_current_revision

_TABLE: Final[str] = "portfolio_margin_cash_opening_transitions"
_CUTOFF_TEXT = re.compile(r"[0-9]+(?:\.[0-9]+)?")


class MarginCashOpeningConflictError(RuntimeError):
    """The expected opening lost the race, or the selected cut already belongs to history."""


@dataclass(frozen=True, slots=True)
class MarginCashOpeningScope:
    """The live wallet and exact active reconciliation method revision for an opening."""

    wallet_public_id: str
    method_config_public_id: str
    method_config_revision_id: int
    exchange: Literal["kraken"] = "kraken"
    mode: Literal["live"] = "live"

    def __post_init__(self) -> None:
        """Canonicalize IDs and keep the transition in the live Kraken cash lane."""
        if (self.exchange, self.mode) != ("kraken", "live"):
            raise ValueError("Margin cash openings require live Kraken Spot")
        if type(self.method_config_revision_id) is not int or self.method_config_revision_id <= 0:
            raise ValueError("Margin cash opening needs an exact method revision")
        object.__setattr__(self, "wallet_public_id", str(UUID(self.wallet_public_id)))
        object.__setattr__(self, "method_config_public_id", str(UUID(self.method_config_public_id)))


@dataclass(frozen=True, slots=True)
class MarginCashOpeningTransition:
    """An opening in the wallet's single predecessor-linked history."""

    scope: MarginCashOpeningScope
    opening_cut_public_id: str
    previous_opening_cut_public_id: str | None


class PortfolioMarginCashOpeningTransition(Base):
    """One immutable activation of an exact persisted opening cut."""

    __tablename__ = _TABLE
    __table_args__ = (
        UniqueConstraint(
            "opening_cut_public_id",
            "wallet_public_id",
            "exchange",
            "mode",
            name="uq_margin_cash_opening_transition_scope",
        ),
        UniqueConstraint("previous_opening_cut_public_id", name="uq_margin_cash_opening_successor"),
        ForeignKeyConstraint(
            ["previous_opening_cut_public_id", "wallet_public_id", "exchange", "mode"],
            [
                f"{_TABLE}.opening_cut_public_id",
                f"{_TABLE}.wallet_public_id",
                f"{_TABLE}.exchange",
                f"{_TABLE}.mode",
            ],
            name="fk_margin_cash_opening_predecessor_scope",
        ),
        CheckConstraint(
            "exchange = 'kraken' AND mode = 'live'", name="ck_margin_cash_opening_transition_route"
        ),
        CheckConstraint(
            "method_config_revision_id > 0", name="ck_margin_cash_opening_transition_revision"
        ),
        CheckConstraint(
            "previous_opening_cut_public_id IS NULL "
            "OR previous_opening_cut_public_id <> opening_cut_public_id",
            name="ck_margin_cash_opening_distinct_predecessor",
        ),
        Index(
            "uq_margin_cash_opening_root",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            postgresql_where=text("previous_opening_cut_public_id IS NULL"),
            sqlite_where=text("previous_opening_cut_public_id IS NULL"),
        ),
        Index("ix_margin_cash_opening_transitions_wallet", "wallet_public_id", "exchange", "mode"),
        {"sqlite_with_rowid": False},
    )

    opening_cut_public_id: Mapped[str] = mapped_column(
        UUIDColumn(),
        ForeignKey("portfolio_margin_cash_cuts.public_id", name="fk_margin_cash_opening_cut"),
        primary_key=True,
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[Literal["kraken"]] = mapped_column(String(32), nullable=False)
    mode: Mapped[Literal["live"]] = mapped_column(String(8), nullable=False)
    method_config_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    method_config_revision_id: Mapped[int] = mapped_column(Integer(), nullable=False)
    previous_opening_cut_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


def _sqlite_guards() -> tuple[str, ...]:
    """Protect opening transitions against direct mutations and SQLite REPLACE."""
    return (
        *(
            f"CREATE TRIGGER {_TABLE}_reject_{operation.lower()} "
            f"BEFORE {operation} ON {_TABLE} BEGIN "
            "SELECT RAISE(ABORT, 'Margin cash opening transitions are append-only'); END"
            for operation in ("UPDATE", "DELETE")
        ),
        (
            f"CREATE TRIGGER {_TABLE}_reject_replacement BEFORE INSERT ON {_TABLE} "
            f"WHEN EXISTS (SELECT 1 FROM {_TABLE} "
            "WHERE opening_cut_public_id = NEW.opening_cut_public_id "
            "OR previous_opening_cut_public_id = NEW.previous_opening_cut_public_id "
            "OR (previous_opening_cut_public_id IS NULL "
            "AND NEW.previous_opening_cut_public_id IS NULL "
            "AND wallet_public_id = NEW.wallet_public_id AND exchange = NEW.exchange AND mode = NEW.mode)) "
            "BEGIN SELECT RAISE(ABORT, 'Margin cash opening transitions are append-only'); END"
        ),
    )


def _postgresql_guards() -> tuple[str, ...]:
    """Use the immutable cash evidence trigger function installed with the cuts."""
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    return (
        (
            f"CREATE TRIGGER {_TABLE}_reject_mutation BEFORE UPDATE OR DELETE ON {_TABLE} "
            f"FOR EACH ROW EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {_TABLE} ENABLE ALWAYS TRIGGER {_TABLE}_reject_mutation",
        (
            f"CREATE TRIGGER {_TABLE}_reject_truncate BEFORE TRUNCATE ON {_TABLE} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION {function}()"
        ),
        f"ALTER TABLE {_TABLE} ENABLE ALWAYS TRIGGER {_TABLE}_reject_truncate",
    )


def install_margin_cash_opening_transition_guards(connection: Connection) -> None:
    """Install equivalent physical append-only guards in models and migration.

    Args:
        connection: SQLite or PostgreSQL DDL connection for the opening table.

    Raises:
        NotImplementedError: When the current dialect has no immutable transition guards.
    """
    dialect = connection.dialect.name
    if dialect == "postgresql":
        guards = _postgresql_guards()
    elif dialect == "sqlite":
        guards = _sqlite_guards()
    else:
        raise NotImplementedError(f"Margin cash opening guards are unsupported on {dialect}")
    for statement in guards:
        connection.execute(text(statement))


@event.listens_for(PortfolioMarginCashOpeningTransition.__table__, "after_create")
def _install_guards(target: object, connection: Connection, **_: object) -> None:
    """Keep model-created fixture tables as immutable as migration-created tables."""
    install_margin_cash_opening_transition_guards(connection)


def _require_transaction(session: AsyncSession) -> None:
    """Verify that the caller already owns the transaction."""
    if not session.in_transaction():
        raise RuntimeError("Margin cash opening transition requires a caller-owned transaction")


def _transition(row: PortfolioMarginCashOpeningTransition) -> MarginCashOpeningTransition:
    """Return one immutable opening transition with exact configuration identity."""
    return MarginCashOpeningTransition(
        scope=MarginCashOpeningScope(
            wallet_public_id=row.wallet_public_id,
            method_config_public_id=row.method_config_public_id,
            method_config_revision_id=row.method_config_revision_id,
            exchange=row.exchange,
            mode=row.mode,
        ),
        opening_cut_public_id=row.opening_cut_public_id,
        previous_opening_cut_public_id=row.previous_opening_cut_public_id,
    )


async def get_margin_cash_opening_head(
    session: AsyncSession, wallet_public_id: str
) -> MarginCashOpeningTransition | None:
    """Read the unsuperseded opening of this live Kraken wallet.

    Config is deliberately not a filter. A new method revision must
    acknowledge the preexisting opening rather than starting a new history.

    Args:
        session: Open caller transaction in the reconciliation wallet scope.
        wallet_public_id: Wallet whose opening history is being read.

    Returns:
        The unique current opening, or None before an initial opening.
    """
    _require_transaction(session)
    model = PortfolioMarginCashOpeningTransition
    following = aliased(model)
    statement = select(model).where(
        model.wallet_public_id == str(UUID(wallet_public_id)),
        model.exchange == "kraken",
        model.mode == "live",
        ~exists().where(following.previous_opening_cut_public_id == model.opening_cut_public_id),
    )
    row = (await session.scalars(statement)).one_or_none()
    return _transition(row) if row is not None else None


async def _verified_opening_cut(
    session: AsyncSession, scope: MarginCashOpeningScope, opening_cut_public_id: str
) -> PortfolioMarginCashCut:
    """Confirm persisted cut, route and current config while the caller holds its wallet fence."""
    cut = await session.get(PortfolioMarginCashCut, opening_cut_public_id)
    if cut is None or cut.is_opening is not True:
        raise ValueError("Margin cash opening transition requires a persisted opening cut")
    if (
        cut.wallet_public_id,
        cut.exchange,
        cut.mode,
        cut.method_config_public_id,
        cut.method_config_revision_id,
    ) != (
        scope.wallet_public_id,
        scope.exchange,
        scope.mode,
        scope.method_config_public_id,
        scope.method_config_revision_id,
    ):
        raise ValueError("Margin cash opening cut has foreign scope or method revision")
    model = PortfolioReconciliationMethodConfig
    statement = select(model.id).where(
        model.id == scope.method_config_revision_id,
        model.public_id == scope.method_config_public_id,
        model.wallet_public_id == scope.wallet_public_id,
        model.exchange == scope.exchange,
        model.mode == scope.mode,
        where_current_revision(model.known_to),
        model.method == "margin_ledger_replay",
    )
    if await session.scalar(statement) is None:
        raise ValueError("Margin cash opening cut does not match the current method revision")
    return cut


def _cutoff(cut: PortfolioMarginCashCut) -> Decimal:
    """Trust only a finite nonnegative cutoff from the persisted opening."""
    value = cut.cutoff_text
    if len(value) > 64 or _CUTOFF_TEXT.fullmatch(value) is None:
        raise ValueError("Invalid margin cash opening cutoff")
    return Decimal(value)


async def _require_later_opening(
    session: AsyncSession, cut: PortfolioMarginCashCut, previous_id: str | None
) -> None:
    """Refuse a chronological reset even when the caller can name the current head."""
    cutoff = _cutoff(cut)
    if previous_id is None:
        return
    previous = await session.get(PortfolioMarginCashCut, previous_id)
    if previous is None:
        raise RuntimeError("Stored margin cash opening predecessor is missing")
    if (
        cutoff <= _cutoff(previous)
        or cut.venue_account_observation_id <= previous.venue_account_observation_id
        or cut.source_watermark < previous.source_watermark
    ):
        raise MarginCashOpeningConflictError("The selected opening cut must follow its predecessor")


async def advance_margin_cash_opening(
    session: AsyncSession,
    scope: MarginCashOpeningScope,
    *,
    opening_cut_public_id: str,
    expected_previous_opening_cut_public_id: str | None,
) -> MarginCashOpeningTransition:
    """Append one generation only when the caller names the current opening.

    Args:
        session: Caller transaction holding the portfolio reconciliation wallet fence.
        scope: Exact configured method and wallet for the new opening.
        opening_cut_public_id: Public ID of an existing immutable opening cut.
        expected_previous_opening_cut_public_id: Expected prior head, or None only for the first.

    Returns:
        The transition appended inside the caller's transaction.

    Raises:
        MarginCashOpeningConflictError: The predecessor is stale, or the cut has already been used.
        ValueError: The cut is missing, foreign, or has an invalid configuration.
    """
    head = await get_margin_cash_opening_head(session, scope.wallet_public_id)
    previous = (
        str(UUID(expected_previous_opening_cut_public_id))
        if expected_previous_opening_cut_public_id is not None
        else None
    )
    if previous != (head.opening_cut_public_id if head is not None else None):
        raise MarginCashOpeningConflictError("The current margin cash opening changed")
    new_id = str(UUID(opening_cut_public_id))
    model = PortfolioMarginCashOpeningTransition
    if await session.get(model, new_id) is not None:
        raise MarginCashOpeningConflictError(
            "The selected margin cash opening cut was already used"
        )
    cut = await _verified_opening_cut(session, scope, new_id)
    await _require_later_opening(session, cut, previous)
    dialect = session.get_bind().dialect.name
    if dialect not in ("sqlite", "postgresql"):
        raise NotImplementedError(f"Margin cash opening transition unsupported on {dialect}")
    insert = pg_insert if dialect == "postgresql" else sqlite_insert
    statement = (
        insert(model)
        .values(
            opening_cut_public_id=new_id,
            wallet_public_id=scope.wallet_public_id,
            exchange=scope.exchange,
            mode=scope.mode,
            method_config_public_id=scope.method_config_public_id,
            method_config_revision_id=scope.method_config_revision_id,
            previous_opening_cut_public_id=previous,
        )
        .on_conflict_do_nothing()
        .returning(model.opening_cut_public_id)
    )
    if await session.scalar(statement) is None:
        raise MarginCashOpeningConflictError("A competing margin cash opening transition won")
    return MarginCashOpeningTransition(scope, new_id, previous)
