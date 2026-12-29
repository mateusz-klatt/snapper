"""Immutable loan evidence references for certified Kraken Spot cash cuts."""

import re
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from sqlalchemy import CheckConstraint
from sqlalchemy import Column
from sqlalchemy import ForeignKey
from sqlalchemy import MetaData
from sqlalchemy import String
from sqlalchemy import Table
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped

from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.models import Base
from snapper.data.models import UUIDColumn

_TABLE = "portfolio_margin_cash_cut_loan_evidence"
_HEX_DIGITS = "0123456789abcdef"
_DIGEST = re.compile(r"[0-9a-f]{64}")
type MarginCashCreditLine = Literal["zero", "not_reported"]


def _digest_constraint() -> str:
    """Require exactly 64 lowercase hex characters on both database backends."""
    remainder = "native_history_ref"
    for digit in _HEX_DIGITS:
        remainder = f"replace({remainder}, '{digit}', '')"
    return f"length(native_history_ref) = 64 AND {remainder} = ''"


@dataclass(frozen=True, slots=True)
class MarginCashCutLoanEvidence:
    """Link an exact cut to its dated baseline and fully verified history digest."""

    cut_public_id: str
    baseline_public_id: str
    native_history_ref: str
    trade_balance_credit_line: MarginCashCreditLine

    def __post_init__(self) -> None:
        """Canonicalize UUIDs and validate the metadata that may be persisted."""
        object.__setattr__(self, "cut_public_id", str(UUID(self.cut_public_id)))
        object.__setattr__(self, "baseline_public_id", str(UUID(self.baseline_public_id)))
        if _DIGEST.fullmatch(self.native_history_ref) is None:
            raise ValueError(
                "Margin cash loan evidence requires a lowercase SHA-256 history digest"
            )
        if self.trade_balance_credit_line not in ("zero", "not_reported"):
            raise ValueError("Invalid margin cash loan credit line classification")


def _cut_loan_schema_0094() -> Table:
    """Freeze revision 0094's link layout independently of current ORM tables."""
    metadata = MetaData()
    cut = Table(
        "portfolio_margin_cash_cuts", metadata, Column("public_id", UUIDColumn(), primary_key=True)
    )
    baseline = Table(
        "portfolio_margin_cash_loan_baselines",
        metadata,
        Column("public_id", UUIDColumn(), primary_key=True),
    )
    return Table(
        "portfolio_margin_cash_cut_loan_evidence",
        metadata,
        Column(
            "cut_public_id",
            UUIDColumn(),
            ForeignKey(f"{cut.name}.public_id", name="fk_margin_cash_cut_loan_cut"),
            primary_key=True,
        ),
        Column(
            "baseline_public_id",
            UUIDColumn(),
            ForeignKey(f"{baseline.name}.public_id", name="fk_margin_cash_cut_loan_baseline"),
            nullable=False,
        ),
        Column("native_history_ref", String(64), nullable=False),
        Column("trade_balance_credit_line", String(12), nullable=False),
        CheckConstraint(_digest_constraint(), name="ck_margin_cash_cut_loan_history_digest"),
        CheckConstraint(
            "trade_balance_credit_line IN ('zero', 'not_reported')",
            name="ck_margin_cash_cut_loan_credit_line",
        ),
        sqlite_with_rowid=False,
    )


_CUT_LOAN_0094 = _cut_loan_schema_0094()


class PortfolioMarginCashCutLoanEvidence(Base):
    """One immutable loan evidence link per exact cash cut."""

    __tablename__ = _TABLE
    __table__ = _CUT_LOAN_0094.to_metadata(PortfolioMarginCashLoanBaseline.metadata)
    cut_public_id: Mapped[str]
    baseline_public_id: Mapped[str]
    native_history_ref: Mapped[str]
    trade_balance_credit_line: Mapped[MarginCashCreditLine]


def _install_sqlite_guards(connection: Connection) -> None:
    """Reject destructive writes, including REPLACE with recursive triggers disabled."""
    for operation in ("UPDATE", "DELETE", "INSERT"):
        replacement_guard = (
            f"WHEN EXISTS (SELECT 1 FROM {_TABLE} WHERE cut_public_id = NEW.cut_public_id) "
            if operation == "INSERT"
            else ""
        )
        connection.execute(
            text(
                f"CREATE TRIGGER margin_cash_cut_loan_{operation.lower()}_guard "
                f"BEFORE {operation} ON {_TABLE} {replacement_guard}BEGIN "
                "SELECT RAISE(ABORT, 'Margin cash cut loan evidence is append-only'); END"
            )
        )


@event.listens_for(_CUT_LOAN_0094, "after_create")
@event.listens_for(PortfolioMarginCashCutLoanEvidence.__table__, "after_create")
def _install_guards(target: object, connection: Connection, **_: object) -> None:
    """Install append-only database guards on both supported backends."""
    dialect = connection.dialect.name
    if dialect == "sqlite":
        _install_sqlite_guards(connection)
        return
    if dialect != "postgresql":
        raise NotImplementedError(f"Margin cash cut loan evidence guards unsupported on {dialect}")
    function = MARGIN_CASH_REJECT_MUTATION_FUNCTION
    for operation, action in (("UPDATE OR DELETE", "ROW"), ("TRUNCATE", "STATEMENT")):
        name = f"margin_cash_cut_loan_{action.lower()}_guard"
        connection.execute(
            text(
                f"CREATE TRIGGER {name} BEFORE {operation} ON {_TABLE} "
                f"FOR EACH {action} EXECUTE FUNCTION {function}()"
            )
        )
        connection.execute(text(f"ALTER TABLE {_TABLE} ENABLE ALWAYS TRIGGER {name}"))


def create_margin_cash_cut_loan_evidence_schema(connection: Connection) -> None:
    """Create the guarded link table after the existing cut and baseline tables.

    Args:
        connection: Migration transaction carrying the existing evidence trigger function.
    """
    _CUT_LOAN_0094.create(connection)


def drop_margin_cash_cut_loan_evidence_schema(connection: Connection) -> None:
    """Drop the link table only while it contains no durable cut loan evidence.

    Args:
        connection: Migration transaction holding downgrade writer exclusion.

    Raises:
        RuntimeError: When links exist and removing the table would discard them.
    """
    table = _CUT_LOAN_0094
    if connection.scalar(select(table.c.cut_public_id).limit(1)) is not None:
        raise RuntimeError("Cannot downgrade while margin cash cut loan evidence exists")
    table.drop(connection)


async def get_margin_cash_cut_loan_evidence(
    session: AsyncSession, cut_public_id: str
) -> MarginCashCutLoanEvidence | None:
    """Read an immutable loan evidence link within the caller's transaction.

    Args:
        session: Open caller transaction.
        cut_public_id: Public identity of the exact cash cut.

    Returns:
        The stored link if one exists for the given cut.

    Raises:
        RuntimeError: When no transaction is open.
    """
    if not session.in_transaction():
        raise RuntimeError("Margin cash cut loan evidence requires a caller-owned transaction")
    row = await session.get(PortfolioMarginCashCutLoanEvidence, str(UUID(cut_public_id)))
    if row is None:
        return None
    return MarginCashCutLoanEvidence(
        row.cut_public_id,
        row.baseline_public_id,
        row.native_history_ref,
        row.trade_balance_credit_line,
    )


async def append_margin_cash_cut_loan_evidence(
    session: AsyncSession, evidence: MarginCashCutLoanEvidence
) -> MarginCashCutLoanEvidence:
    """Bind one cut to an already verified baseline inside the caller's wallet fence.

    Args:
        session: Open transaction holding the reconciliation wallet fence.
        evidence: Exact existing references and loan metadata verified by the caller.

    Returns:
        The new immutable link or the same link on exact replay.

    Raises:
        ValueError: When the cut already names different evidence.
        NotImplementedError: When atomic insertion is unsupported by the database.
    """
    prior = await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id)
    if prior is None:
        model = PortfolioMarginCashCutLoanEvidence
        dialect = session.get_bind().dialect.name
        if dialect not in ("sqlite", "postgresql"):
            raise NotImplementedError(f"Margin cash cut loan storage unsupported on {dialect}")
        insert = pg_insert if dialect == "postgresql" else sqlite_insert
        statement = (
            insert(model)
            .values(
                cut_public_id=evidence.cut_public_id,
                baseline_public_id=evidence.baseline_public_id,
                native_history_ref=evidence.native_history_ref,
                trade_balance_credit_line=evidence.trade_balance_credit_line,
            )
            .on_conflict_do_nothing(index_elements=[model.cut_public_id])
            .returning(model.cut_public_id)
        )
        if await session.scalar(statement) is not None:
            return evidence
        prior = await get_margin_cash_cut_loan_evidence(session, evidence.cut_public_id)
    if prior == evidence:
        return prior
    raise ValueError("Cash cut already has different loan evidence")
