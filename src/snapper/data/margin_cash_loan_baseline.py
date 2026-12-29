"""Immutable observations from Kraken Pro Flexline and Onchain Borrow pages.

A baseline records the witnessed starting point for a local cash comparison.
It does not certify later account state, margin activity, or other forms of
borrowing. Raw account identifiers and evidence images stay outside storage.
The caller owns the transaction and verifies the named witnesses, account
identity, and protected evidence references before supplying them to this store.
"""

import hashlib
import re
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Literal
from uuid import UUID

from sqlalchemy import Boolean
from sqlalchemy import CheckConstraint
from sqlalchemy import Column
from sqlalchemy import Index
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
from snapper.data.margin_cash_evidence_triggers import install_margin_cash_reject_mutation_function
from snapper.data.models import Base
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

_TABLE: Final[str] = "portfolio_margin_cash_loan_baselines"
_ACCOUNT_ID = re.compile(r"[Aa]{2}[A-Za-z0-9]{14}")
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_FRESHNESS = timedelta(hours=24)
_SOURCE: Final[Literal["kraken_pro_loans"]] = "kraken_pro_loans"
type MarginCashLoanBaselineSource = Literal["kraken_pro_loans"]
type _Value = str | datetime | bool


def _utc(value: datetime) -> datetime:
    """Normalize an observation clock without inventing a timezone."""
    if value.utcoffset() is None:
        raise ValueError("Margin cash loan baseline clocks must be timezone aware")
    return value.astimezone(UTC)


def _require_account_hash(value: str) -> None:
    """Require the canonical digest rather than a raw native account identifier."""
    if _SHA256_HEX.fullmatch(value) is None:
        raise ValueError("Margin cash loan baseline requires a canonical account hash")


def _require_text(value: str, *, length: int) -> None:
    """Require a bounded, single-line reference without hidden surrounding whitespace."""
    if not (0 < len(value) <= length and value == value.strip() and value.isprintable()):
        raise ValueError("Invalid margin cash loan baseline witness identity or reference")


def kraken_spot_loan_account_hash(account_scope: str) -> str:
    """Hash the canonical Kraken public account identifier for baseline storage.

    Remove display whitespace and uppercase the ASCII identifier before hashing
    its UTF-8 bytes. Independent witnesses can reproduce the same digest locally.

    Args:
        account_scope: Kraken public account ID from a verified read.

    Returns:
        Lowercase SHA-256 digest of the canonical account identifier.

    Raises:
        ValueError: When the native account identity is missing or malformed.
    """
    normalized = "".join(account_scope.split())
    if _ACCOUNT_ID.fullmatch(normalized) is None:
        raise ValueError("Invalid native Kraken account identity")
    return hashlib.sha256(normalized.upper().encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class MarginCashLoanBaselineScope:
    """Wallet, native account digest and exact loaded Kraken credential revision."""

    wallet_public_id: str
    account_hash: str
    credential_public_id: str
    credential_timestamp: datetime

    def __post_init__(self) -> None:
        """Freeze canonical scope without retaining the native account string."""
        _require_account_hash(self.account_hash)
        object.__setattr__(self, "wallet_public_id", str(UUID(self.wallet_public_id)))
        object.__setattr__(self, "credential_public_id", str(UUID(self.credential_public_id)))
        object.__setattr__(self, "credential_timestamp", _utc(self.credential_timestamp))


@dataclass(frozen=True, slots=True)
class MarginCashLoanWitness:
    """One named witness's observations of the account on both Kraken Pro loan pages."""

    witness_name: str
    witness_ref: str
    account_hash: str
    observed_at: datetime
    flexline_loans_absent: bool
    onchain_loans_absent: bool
    snapshot_digest: str
    source: MarginCashLoanBaselineSource = _SOURCE

    def __post_init__(self) -> None:
        """Require both explicit negative observations and a protected-snapshot digest."""
        _require_text(self.witness_name, length=64)
        _require_text(self.witness_ref, length=160)
        _require_account_hash(self.account_hash)
        object.__setattr__(self, "observed_at", _utc(self.observed_at))
        if self.source != _SOURCE:
            raise ValueError("Witness source must be the Kraken Pro loan pages")
        if self.flexline_loans_absent is not True:
            raise ValueError("Witness must affirm no active Flexline loans")
        if self.onchain_loans_absent is not True:
            raise ValueError("Witness must affirm no active Onchain Borrow loans")
        if _SHA256_HEX.fullmatch(self.snapshot_digest) is None:
            raise ValueError("Witness requires a lowercase SHA-256 snapshot digest")


@dataclass(frozen=True, slots=True)
class MarginCashLoanBaseline:
    """One corroborated starting point from the Kraken Pro loan pages."""

    public_id: str
    scope: MarginCashLoanBaselineScope
    observed_at: datetime
    first_witness: MarginCashLoanWitness
    second_witness: MarginCashLoanWitness

    def __post_init__(self) -> None:
        """Bind two independent witnesses to the same account and one exact observation clock."""
        object.__setattr__(self, "public_id", str(UUID(self.public_id)))
        object.__setattr__(self, "observed_at", _utc(self.observed_at))
        first, second = sorted(
            (self.first_witness, self.second_witness),
            key=lambda witness: (witness.observed_at, witness.witness_name.casefold()),
        )
        if (
            first.witness_name.casefold() == second.witness_name.casefold()
            or first.witness_ref.casefold() == second.witness_ref.casefold()
        ):
            raise ValueError("Margin cash loan baseline requires two independent named witnesses")
        if (
            first.account_hash != self.scope.account_hash
            or second.account_hash != self.scope.account_hash
        ):
            raise ValueError("Margin cash loan baseline witness belongs to a different account")
        if (
            first.observed_at < self.scope.credential_timestamp
            or second.observed_at - first.observed_at > _FRESHNESS
            or second.observed_at != self.observed_at
        ):
            raise ValueError(
                "Margin cash loan baseline witness timestamps are stale or inconsistent"
            )
        object.__setattr__(self, "first_witness", first)
        object.__setattr__(self, "second_witness", second)


_BASELINE_0094 = Table(
    "portfolio_margin_cash_loan_baselines",
    MetaData(),
    Column("public_id", UUIDColumn(), primary_key=True),
    Column("wallet_public_id", UUIDColumn(), nullable=False),
    Column("account_hash", String(64), nullable=False),
    Column("credential_public_id", UUIDColumn(), nullable=False),
    Column("credential_timestamp", TZDateTime(), nullable=False),
    Column("observed_at", TZDateTime(), nullable=False),
    Column("source", String(32), nullable=False),
    Column("first_witness_name", String(64), nullable=False),
    Column("first_witness_ref", String(160), nullable=False),
    Column("first_account_hash", String(64), nullable=False),
    Column("first_observed_at", TZDateTime(), nullable=False),
    Column("first_flexline_loans_absent", Boolean(), nullable=False),
    Column("first_onchain_loans_absent", Boolean(), nullable=False),
    Column("first_snapshot_digest", String(64), nullable=False),
    Column("second_witness_name", String(64), nullable=False),
    Column("second_witness_ref", String(160), nullable=False),
    Column("second_account_hash", String(64), nullable=False),
    Column("second_observed_at", TZDateTime(), nullable=False),
    Column("second_flexline_loans_absent", Boolean(), nullable=False),
    Column("second_onchain_loans_absent", Boolean(), nullable=False),
    Column("second_snapshot_digest", String(64), nullable=False),
    CheckConstraint("source = 'kraken_pro_loans'", name="ck_margin_cash_loan_baseline_source"),
    CheckConstraint(
        "length(account_hash) = 64 AND account_hash = lower(account_hash)",
        name="ck_margin_cash_loan_baseline_account_hash",
    ),
    CheckConstraint(
        "first_account_hash = account_hash AND second_account_hash = account_hash",
        name="ck_margin_cash_loan_baseline_same_account",
    ),
    CheckConstraint(
        "first_flexline_loans_absent = true AND second_flexline_loans_absent = true",
        name="ck_margin_cash_loan_baseline_flexline_absent",
    ),
    CheckConstraint(
        "first_onchain_loans_absent = true AND second_onchain_loans_absent = true",
        name="ck_margin_cash_loan_baseline_onchain_absent",
    ),
    CheckConstraint(
        "length(first_snapshot_digest) = 64 AND first_snapshot_digest = lower(first_snapshot_digest) "
        "AND length(second_snapshot_digest) = 64 "
        "AND second_snapshot_digest = lower(second_snapshot_digest)",
        name="ck_margin_cash_loan_baseline_snapshot_digests",
    ),
    CheckConstraint(
        "lower(first_witness_name) <> lower(second_witness_name) "
        "AND lower(first_witness_ref) <> lower(second_witness_ref)",
        name="ck_margin_cash_loan_baseline_independent",
    ),
    CheckConstraint(
        "credential_timestamp <= first_observed_at AND first_observed_at <= second_observed_at "
        "AND second_observed_at = observed_at",
        name="ck_margin_cash_loan_baseline_clocks",
    ),
    Index(
        "ix_margin_cash_loan_baseline_scope_observed",
        "wallet_public_id",
        "account_hash",
        "credential_public_id",
        "credential_timestamp",
        "observed_at",
        "public_id",
    ),
    sqlite_with_rowid=False,
)


class PortfolioMarginCashLoanBaseline(Base):
    """Named loan-page observations and protected digests for an exact account scope."""

    __tablename__ = _TABLE
    __table__ = _BASELINE_0094.to_metadata(Base.metadata)
    public_id: Mapped[str]
    wallet_public_id: Mapped[str]
    account_hash: Mapped[str]
    credential_public_id: Mapped[str]
    credential_timestamp: Mapped[datetime]
    observed_at: Mapped[datetime]
    source: Mapped[MarginCashLoanBaselineSource]
    first_witness_name: Mapped[str]
    first_witness_ref: Mapped[str]
    first_account_hash: Mapped[str]
    first_observed_at: Mapped[datetime]
    first_flexline_loans_absent: Mapped[bool]
    first_onchain_loans_absent: Mapped[bool]
    first_snapshot_digest: Mapped[str]
    second_witness_name: Mapped[str]
    second_witness_ref: Mapped[str]
    second_account_hash: Mapped[str]
    second_observed_at: Mapped[datetime]
    second_flexline_loans_absent: Mapped[bool]
    second_onchain_loans_absent: Mapped[bool]
    second_snapshot_digest: Mapped[str]


def _sqlite_guards() -> tuple[str, ...]:
    """Protect baseline rows against SQLite updates, deletes, and replacement writes."""
    message = "Kraken loan-page baseline is append-only"
    return (
        *(
            f"CREATE TRIGGER {_TABLE}_reject_{operation.lower()} "
            f"BEFORE {operation} ON {_TABLE} BEGIN SELECT RAISE(ABORT, '{message}'); END"
            for operation in ("UPDATE", "DELETE")
        ),
        (
            f"CREATE TRIGGER {_TABLE}_reject_replacement BEFORE INSERT ON {_TABLE} "
            f"WHEN EXISTS (SELECT 1 FROM {_TABLE} WHERE public_id = NEW.public_id) "
            f"BEGIN SELECT RAISE(ABORT, '{message}'); END"
        ),
    )


def _postgresql_guards() -> tuple[str, ...]:
    """Use the shared immutable cash evidence function for row and table mutations."""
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


@event.listens_for(_BASELINE_0094, "after_create")
@event.listens_for(PortfolioMarginCashLoanBaseline.__table__, "after_create")
def _install_loan_baseline_guards(target: object, connection: Connection, **_: object) -> None:
    """Install physical immutability in model-created and migration-created databases."""
    dialect = connection.dialect.name
    if dialect == "postgresql":
        install_margin_cash_reject_mutation_function(connection)
        guards = _postgresql_guards()
    elif dialect == "sqlite":
        guards = _sqlite_guards()
    else:
        raise NotImplementedError(f"Margin cash loan baseline guards are unsupported on {dialect}")
    for statement in guards:
        connection.execute(text(statement))


def create_margin_cash_loan_baseline_schema(connection: Connection) -> None:
    """Install the baseline table inside the migration's existing transaction.

    Args:
        connection: DDL connection holding the baseline table's migration transaction.
    """
    _BASELINE_0094.create(connection)


def drop_margin_cash_loan_baseline_schema(connection: Connection) -> None:
    """Drop the empty baseline table under the migration's exclusive transaction.

    Args:
        connection: DDL connection holding the downgrade's writer exclusion.

    Raises:
        RuntimeError: When the table contains immutable observation evidence.
    """
    table = _BASELINE_0094
    if connection.scalar(select(table.c.public_id).limit(1)) is not None:
        raise RuntimeError("Cannot downgrade while Kraken loan-page baselines exist")
    table.drop(connection)


def _require_transaction(session: AsyncSession) -> None:
    """Keep baseline storage and reads inside the caller-owned transaction."""
    if not session.in_transaction():
        raise RuntimeError("Margin cash loan baseline requires a caller-owned transaction")


def _scope_values(scope: MarginCashLoanBaselineScope) -> dict[str, _Value]:
    """Bind the complete verified account and credential revision."""
    return {
        "wallet_public_id": scope.wallet_public_id,
        "account_hash": scope.account_hash,
        "credential_public_id": scope.credential_public_id,
        "credential_timestamp": scope.credential_timestamp,
    }


def _values(baseline: MarginCashLoanBaseline) -> dict[str, _Value]:
    """Flatten the validated baseline and witnesses into their immutable record."""
    first, second = baseline.first_witness, baseline.second_witness
    return {
        **_scope_values(baseline.scope),
        "public_id": baseline.public_id,
        "observed_at": baseline.observed_at,
        "source": _SOURCE,
        "first_witness_name": first.witness_name,
        "first_witness_ref": first.witness_ref,
        "first_account_hash": first.account_hash,
        "first_observed_at": first.observed_at,
        "first_flexline_loans_absent": first.flexline_loans_absent,
        "first_onchain_loans_absent": first.onchain_loans_absent,
        "first_snapshot_digest": first.snapshot_digest,
        "second_witness_name": second.witness_name,
        "second_witness_ref": second.witness_ref,
        "second_account_hash": second.account_hash,
        "second_observed_at": second.observed_at,
        "second_flexline_loans_absent": second.flexline_loans_absent,
        "second_onchain_loans_absent": second.onchain_loans_absent,
        "second_snapshot_digest": second.snapshot_digest,
    }


def _decode(row: PortfolioMarginCashLoanBaseline) -> MarginCashLoanBaseline:
    """Revalidate the complete observation on retrieval, without extending its authority."""
    return MarginCashLoanBaseline(
        public_id=row.public_id,
        scope=MarginCashLoanBaselineScope(
            row.wallet_public_id,
            row.account_hash,
            row.credential_public_id,
            row.credential_timestamp,
        ),
        observed_at=row.observed_at,
        first_witness=MarginCashLoanWitness(
            witness_name=row.first_witness_name,
            witness_ref=row.first_witness_ref,
            account_hash=row.first_account_hash,
            observed_at=row.first_observed_at,
            flexline_loans_absent=row.first_flexline_loans_absent,
            onchain_loans_absent=row.first_onchain_loans_absent,
            snapshot_digest=row.first_snapshot_digest,
            source=row.source,
        ),
        second_witness=MarginCashLoanWitness(
            witness_name=row.second_witness_name,
            witness_ref=row.second_witness_ref,
            account_hash=row.second_account_hash,
            observed_at=row.second_observed_at,
            flexline_loans_absent=row.second_flexline_loans_absent,
            onchain_loans_absent=row.second_onchain_loans_absent,
            snapshot_digest=row.second_snapshot_digest,
            source=row.source,
        ),
    )


def _verify_replay(row: PortfolioMarginCashLoanBaseline, baseline: MarginCashLoanBaseline) -> bool:
    """Reject changed identity reuse and accept an exact immutable retry."""
    if _decode(row) != baseline:
        raise ValueError("Margin cash loan baseline ID was reused for different evidence")
    return False


async def append_margin_cash_loan_baseline(
    session: AsyncSession, baseline: MarginCashLoanBaseline, *, now: datetime
) -> bool:
    """Append fresh corroboration while the caller owns the wallet transaction.

    Args:
        session: Open transaction holding the reconciliation wallet fence.
        baseline: Affirmative, independent observation from two known witnesses.
        now: Trusted receipt clock for rejecting a future or over-24-hour-old pair.

    Returns:
        True for a new append, False for a replay of the exact existing baseline.

    Raises:
        ValueError: When the baseline is stale, future, or conflicts with a prior row.
        NotImplementedError: When the current backend cannot perform the atomic insert.
    """
    _require_transaction(session)
    model = PortfolioMarginCashLoanBaseline
    existing = await session.get(model, baseline.public_id)
    if existing is not None:
        return _verify_replay(existing, baseline)

    current = _utc(now)
    if baseline.observed_at > current or current - baseline.first_witness.observed_at > _FRESHNESS:
        raise ValueError("Margin cash loan baseline is stale or future dated")
    dialect = session.get_bind().dialect.name
    if dialect not in ("sqlite", "postgresql"):
        raise NotImplementedError(f"Margin cash loan baseline storage is unsupported on {dialect}")
    insert = pg_insert if dialect == "postgresql" else sqlite_insert
    statement = (
        insert(model)
        .values(**_values(baseline))
        .on_conflict_do_nothing(index_elements=["public_id"])
        .returning(model.public_id)
    )
    if await session.scalar(statement) is not None:
        return True
    winner = (
        await session.scalars(select(model).where(model.public_id == baseline.public_id))
    ).one()
    return _verify_replay(winner, baseline)


async def get_margin_cash_loan_baseline(
    session: AsyncSession, public_id: str
) -> MarginCashLoanBaseline | None:
    """Read one immutable observation by identifier for evidence lineage.

    Args:
        session: Open caller transaction.
        public_id: Baseline public identifier already known to the caller.

    Returns:
        A verified stored baseline if present. Its age is not a current loan result.
    """
    _require_transaction(session)
    row = await session.get(PortfolioMarginCashLoanBaseline, str(UUID(public_id)))
    return _decode(row) if row is not None else None


async def get_latest_margin_cash_loan_baseline(
    session: AsyncSession,
    scope: MarginCashLoanBaselineScope,
    *,
    at_or_before: datetime,
    not_before: datetime,
) -> MarginCashLoanBaseline | None:
    """Find the newest scoped baseline usable within the caller's evidence bounds.

    Args:
        session: Open transaction in the reconciliation wallet scope.
        scope: Exact account and loaded credential revision of the requested baseline.
        at_or_before: Inclusive upper bound at the requested proof boundary.
        not_before: Inclusive lower bound established by the available settled ledger evidence.

    Returns:
        The newest matching observation in the window, or None without qualifying evidence.
    """
    _require_transaction(session)
    model = PortfolioMarginCashLoanBaseline
    statement = (
        select(model)
        .filter_by(**_scope_values(scope))
        .where(model.observed_at >= _utc(not_before), model.observed_at <= _utc(at_or_before))
        .order_by(model.observed_at.desc(), model.public_id.desc())
        .limit(1)
    )
    row = (await session.scalars(statement)).first()
    return _decode(row) if row is not None else None
