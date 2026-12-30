"""Append-only opening transitions for the live Kraken cash writer.

The caller holds the reconciliation wallet fence. The transition records a
previous opening explicitly and never mutates a cut. This store verifies the
configuration and the persisted cut but does not certify external evidence.
"""

import re
from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Context
from decimal import Decimal
from math import ceil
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

from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_evidence_triggers import MARGIN_CASH_REJECT_MUTATION_FUNCTION
from snapper.data.margin_cash_lineage_types import MarginCashCertificateLineage
from snapper.data.margin_cash_lineage_types import MarginCashOpeningPromotion
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import get_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_native_authority import CertifiedNativeInterval
from snapper.data.margin_cash_native_authority import CertifiedNativeScope
from snapper.data.margin_cash_native_authority import margin_cash_intervals_have_late_postings
from snapper.data.models import Base
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import UUIDColumn
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import where_current_revision

_TABLE: Final[str] = "portfolio_margin_cash_opening_transitions"
_CUTOFF_TEXT = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_CHECKPOINT_SECONDS = Decimal(21_600)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_VERIFIED_CHECKPOINT_SOURCES_KEY: Final[str] = "margin_cash_verified_checkpoint_opening"


@contextmanager
def verified_margin_cash_checkpoint_sources(session: AsyncSession) -> Iterator[None]:
    """Deduplicate repeated ancestry source checks inside one fenced verdict transaction.

    The caller must already hold the wallet and execution-annulment fences, acquire
    the ledger-cursor pin before any ancestry check runs, and refrain from mutating
    ledger, annulment, opening-transition or ancestor-cut tables while active.

    Args:
        session: Caller-owned fenced write transaction.

    Yields:
        None while the transaction-local verified opening set is active in ``session.info``.
    """
    previous = session.info.get(_VERIFIED_CHECKPOINT_SOURCES_KEY)
    session.info[_VERIFIED_CHECKPOINT_SOURCES_KEY] = set[str]()
    try:
        yield
    finally:
        if previous is None:
            session.info.pop(_VERIFIED_CHECKPOINT_SOURCES_KEY, None)
        else:
            session.info[_VERIFIED_CHECKPOINT_SOURCES_KEY] = previous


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
    session: AsyncSession,
    scope: MarginCashOpeningScope,
    opening_cut_public_id: str,
    *,
    allow_closing: bool = False,
) -> PortfolioMarginCashCut:
    """Confirm persisted cut, route and current config while the caller holds its wallet fence."""
    cut = await session.get(PortfolioMarginCashCut, opening_cut_public_id)
    if cut is None or (not allow_closing and cut.is_opening is not True):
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


def _checkpoint_span(
    certificate: PortfolioMarginCashCertificate,
    opening: PortfolioMarginCashCut,
    closing: PortfolioMarginCashCut,
) -> Decimal:
    """Verify exact same-scope matched lineage for an immutable closing cut."""
    if (
        certificate.evaluation_status != "matched"
        or (certificate.opening_cut_public_id, certificate.closing_cut_public_id)
        != (opening.public_id, closing.public_id)
        or certificate.method_config_public_id != closing.method_config_public_id
        or closing.is_opening is not False
        or closing.opening_generation_public_id != opening.public_id
        or (opening.wallet_public_id, opening.exchange, opening.mode)
        != (closing.wallet_public_id, closing.exchange, closing.mode)
        or (opening.method_config_public_id, opening.method_config_revision_id)
        != (closing.method_config_public_id, closing.method_config_revision_id)
        or (opening.account_scope, opening.credential_public_id, opening.credential_timestamp)
        != (closing.account_scope, closing.credential_public_id, closing.credential_timestamp)
        or opening.terminal_receipt_id == closing.terminal_receipt_id
        or opening.venue_account_observation_id >= closing.venue_account_observation_id
        or opening.source_watermark > closing.source_watermark
    ):
        raise ValueError("Margin cash checkpoint requires an exact matched closing")
    return Context(prec=160).subtract(_cutoff(closing), _cutoff(opening))


async def load_margin_cash_opening_promotion(
    session: AsyncSession, cut: PortfolioMarginCashCut
) -> MarginCashOpeningPromotion | None:
    """Resolve the immutable transition and exact matched certificate behind a reused cut.

    Args:
        session: Caller-owned read or write transaction.
        cut: Persisted anchor whose original role was a closing cut.

    Returns:
        Validated promotion provenance, or None without a matched checkpoint transition.

    Raises:
        ValueError: When stored rows contradict the checkpoint they purport to represent.
    """
    _require_transaction(session)
    if cut.is_opening is not False:
        return None
    transition = await session.get(PortfolioMarginCashOpeningTransition, cut.public_id)
    if transition is None or transition.previous_opening_cut_public_id is None:
        return None
    previous_id = transition.previous_opening_cut_public_id
    _validate_transition_scope(transition, cut)
    model = PortfolioMarginCashCertificate
    certificate = await session.scalar(
        select(model).where(
            model.opening_cut_public_id == previous_id, model.closing_cut_public_id == cut.public_id
        )
    )
    predecessor = await session.get(PortfolioMarginCashCut, previous_id)
    if certificate is None or predecessor is None:
        return None
    if _checkpoint_span(certificate, predecessor, cut) < _CHECKPOINT_SECONDS:
        raise ValueError("Stored margin cash checkpoint precedes the roll-forward interval")
    return MarginCashOpeningPromotion(cut.public_id, previous_id, certificate.public_id)


def _checkpoint_receipt_covers_cut(
    receipt: VenueLedgerWindowObservation, cut: PortfolioMarginCashCut
) -> bool:
    """Require the immutable successful native receipt for the exact cut."""
    return (
        (receipt.wallet_public_id, receipt.exchange, receipt.mode)
        == (cut.wallet_public_id, cut.exchange, cut.mode)
        and receipt.evidence_status is None
        and 0 <= receipt.window_start < _cutoff(cut) <= receipt.window_end
    )


@dataclass(frozen=True, slots=True)
class _CertifiedCheckpointInterval:
    """One historical checkpoint or initial witness interval ready for batched checks."""

    native: CertifiedNativeInterval
    gap_start: int
    gap_end: int


@dataclass(frozen=True, slots=True)
class _AncestryBatch:
    """All immutable rows needed to validate a promoted checkpoint chain without per-hop SQL."""

    transitions: dict[str, PortfolioMarginCashOpeningTransition]
    cuts: dict[str, PortfolioMarginCashCut]
    certificates: dict[tuple[str, str], PortfolioMarginCashCertificate]
    receipts: dict[str, VenueLedgerWindowObservation]


async def _walk_wallet_transitions(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> tuple[dict[str, PortfolioMarginCashOpeningTransition], set[str], set[str]]:
    """Load the wallet's transitions in one scan and walk the active promoted chain."""
    transition = PortfolioMarginCashOpeningTransition
    cut_model = PortfolioMarginCashCut
    rows = (
        await session.execute(
            select(transition, cut_model.is_opening)
            .join(cut_model, cut_model.public_id == transition.opening_cut_public_id)
            .where(
                transition.wallet_public_id == opening.wallet_public_id,
                transition.exchange == opening.exchange,
                transition.mode == opening.mode,
            )
        )
    ).all()
    by_cut = {row[0].opening_cut_public_id: (row[0], bool(row[1])) for row in rows}
    transitions: dict[str, PortfolioMarginCashOpeningTransition] = {}
    closing_ids: set[str] = set()
    cut_ids: set[str] = {opening.public_id}
    current_id = opening.public_id
    while current_id not in transitions:
        found = by_cut.get(current_id)
        if found is None:
            fallback = await session.get(transition, current_id)
            if fallback is None:
                break
            fallback_cut = await session.get(cut_model, current_id)
            found = (fallback, bool(fallback_cut is not None and fallback_cut.is_opening))
        row, is_opening = found
        transitions[current_id] = row
        cut_ids.add(current_id)
        if is_opening or row.previous_opening_cut_public_id is None:
            break
        closing_ids.add(current_id)
        cut_ids.add(row.previous_opening_cut_public_id)
        current_id = row.previous_opening_cut_public_id
    return transitions, closing_ids, cut_ids


async def _load_ancestry_batch(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> _AncestryBatch | None:
    """Batch-load transitions, cuts, certificates and receipts for a promoted chain."""
    transitions, closing_ids, cut_ids = await _walk_wallet_transitions(session, opening)
    if not closing_ids:
        return None
    cut_model = PortfolioMarginCashCut
    cut_rows = (
        await session.scalars(select(cut_model).where(cut_model.public_id.in_(cut_ids)))
    ).all()
    cuts = {row.public_id: row for row in cut_rows}
    cuts[opening.public_id] = opening
    cert_model = PortfolioMarginCashCertificate
    cert_rows = (
        await session.scalars(
            select(cert_model).where(cert_model.closing_cut_public_id.in_(closing_ids))
        )
    ).all()
    certificates = {
        (row.opening_cut_public_id, row.closing_cut_public_id): row for row in cert_rows
    }
    receipt_ids = {row.terminal_receipt_id for row in cuts.values()}
    receipt_model = VenueLedgerWindowObservation
    receipt_rows = (
        await session.scalars(
            select(receipt_model).where(receipt_model.observation_id.in_(receipt_ids))
        )
    ).all()
    receipts = {row.observation_id: row for row in receipt_rows}
    return _AncestryBatch(transitions, cuts, certificates, receipts)


def _validate_transition_scope(
    transition: PortfolioMarginCashOpeningTransition, cut: PortfolioMarginCashCut
) -> None:
    """Reject a checkpoint transition whose wallet, route or method revision disagrees with its cut."""
    if (transition.wallet_public_id, transition.exchange, transition.mode) != (
        cut.wallet_public_id,
        cut.exchange,
        cut.mode,
    ) or (transition.method_config_public_id, transition.method_config_revision_id) != (
        cut.method_config_public_id,
        cut.method_config_revision_id,
    ):
        raise ValueError("Stored margin cash checkpoint transition has a foreign scope")


def _collect_promoted_intervals(
    batch: _AncestryBatch, opening: PortfolioMarginCashCut
) -> tuple[PortfolioMarginCashCut, list[_CertifiedCheckpointInterval]] | None:
    """Validate every promoted hop in memory and collect its exact source interval."""
    intervals: list[_CertifiedCheckpointInterval] = []
    current = opening
    while current.is_opening is False:
        transition = batch.transitions.get(current.public_id)
        if transition is None or transition.previous_opening_cut_public_id is None:
            return None
        _validate_transition_scope(transition, current)
        previous_id = transition.previous_opening_cut_public_id
        certificate = batch.certificates.get((previous_id, current.public_id))
        predecessor = batch.cuts.get(previous_id)
        if certificate is None or predecessor is None:
            return None
        if _checkpoint_span(certificate, predecessor, current) < _CHECKPOINT_SECONDS:
            raise ValueError("Stored margin cash checkpoint precedes the roll-forward interval")
        check_opening = batch.receipts.get(predecessor.terminal_receipt_id)
        check_closing = batch.receipts.get(current.terminal_receipt_id)
        if (
            check_opening is None
            or check_closing is None
            or not _checkpoint_receipt_covers_cut(check_opening, predecessor)
            or not _checkpoint_receipt_covers_cut(check_closing, current)
        ):
            return None
        end = _cutoff(current)
        intervals.append(
            _CertifiedCheckpointInterval(
                native=CertifiedNativeInterval(
                    terminal_started_at=check_closing.started_at,
                    start=Decimal(check_opening.window_start),
                    end=end,
                    include_start=False,
                ),
                gap_start=check_opening.window_start + 1,
                gap_end=ceil(end),
            )
        )
        current = predecessor
    return current, intervals


async def _initial_opening_interval(
    session: AsyncSession,
    opening: PortfolioMarginCashCut,
    terminal: VenueLedgerWindowObservation | None,
) -> _CertifiedCheckpointInterval | None:
    """Validate the root opening and derive its dated witness and quiet-band interval."""
    if opening.is_opening is not True or opening.opening_generation_public_id != opening.public_id:
        return None
    loan = await get_margin_cash_cut_loan_evidence(session, opening.public_id)
    if loan is None:
        return None
    baseline = await get_margin_cash_loan_baseline(session, loan.baseline_public_id)
    scope = MarginCashLoanBaselineScope(
        opening.wallet_public_id,
        kraken_spot_loan_account_hash(opening.account_scope),
        opening.credential_public_id,
        opening.credential_timestamp,
    )
    if (
        baseline is None
        or baseline.scope != scope
        or terminal is None
        or not _checkpoint_receipt_covers_cut(terminal, opening)
    ):
        return None
    elapsed = baseline.first_witness.observed_at - _EPOCH
    start = Decimal(elapsed.days * 86_400 + elapsed.seconds) + Decimal(elapsed.microseconds).scaleb(
        -6
    )
    end = _cutoff(opening)
    if not 0 <= start <= end:
        return None
    gap_start = min(ceil(start), terminal.window_start + 1)
    posting_start = min(start, Decimal(terminal.window_start))
    return _CertifiedCheckpointInterval(
        native=CertifiedNativeInterval(
            terminal_started_at=terminal.started_at,
            start=posting_start,
            end=end,
            include_start=start <= terminal.window_start,
        ),
        gap_start=gap_start,
        gap_end=ceil(end),
    )


async def _has_inherited_annulment(
    session: AsyncSession,
    scope: CertifiedNativeScope,
    from_watermark: int,
    to_watermark: int,
) -> bool:
    """Check whether any execution annulment falls in the contiguous inherited watermark span."""
    if to_watermark <= from_watermark:
        return False
    statement = select(ExecutionAnnulment.id).where(
        ExecutionAnnulment.wallet_public_id == scope.wallet_public_id,
        ExecutionAnnulment.exchange == scope.exchange,
        ExecutionAnnulment.mode == scope.mode,
        ExecutionAnnulment.scope_sequence > from_watermark,
        ExecutionAnnulment.scope_sequence <= to_watermark,
    )
    return await session.scalar(statement.limit(1)) is not None


async def _any_late_gap(
    session: AsyncSession,
    scope: CertifiedNativeScope,
    intervals: Sequence[_CertifiedCheckpointInterval],
) -> bool:
    """Detect subsequently reported gaps overlapping any certified historical interval."""
    min_started = min(item.native.terminal_started_at for item in intervals)
    min_gap_start = min(item.gap_start for item in intervals)
    max_gap_end = max(item.gap_end for item in intervals)
    receipt = VenueLedgerWindowObservation
    statement = select(receipt.started_at, receipt.window_start, receipt.window_end).where(
        receipt.wallet_public_id == scope.wallet_public_id,
        receipt.exchange == scope.exchange,
        receipt.mode == scope.mode,
        receipt.started_at > min_started,
        receipt.window_start < max_gap_end,
        receipt.window_end >= min_gap_start,
        receipt.evidence_status.is_not(None),
    )
    rows = (await session.execute(statement)).all()
    return any(
        started_at > item.native.terminal_started_at
        and window_start < item.gap_end
        and window_end >= item.gap_start
        for started_at, window_start, window_end in rows
        for item in intervals
    )


async def _check_checkpoint_sources(session: AsyncSession, opening: PortfolioMarginCashCut) -> bool:
    """Run the full batched ancestry, annulment, late-gap and late-posting checks."""
    scope = CertifiedNativeScope(opening.wallet_public_id, opening.exchange, opening.mode)
    if opening.is_opening is True:
        terminal = await session.get(VenueLedgerWindowObservation, opening.terminal_receipt_id)
        root_interval = await _initial_opening_interval(session, opening, terminal)
        if root_interval is None:
            return False
        return not await _any_late_gap(
            session, scope, (root_interval,)
        ) and not await margin_cash_intervals_have_late_postings(
            session, scope, (root_interval.native,)
        )
    batch = await _load_ancestry_batch(session, opening)
    if batch is None:
        return False
    collected = _collect_promoted_intervals(batch, opening)
    if collected is None:
        return False
    root, intervals = collected
    root_interval = await _initial_opening_interval(
        session, root, batch.receipts.get(root.terminal_receipt_id)
    )
    if root_interval is None:
        return False
    intervals.append(root_interval)
    return (
        not await _has_inherited_annulment(
            session, scope, root.source_watermark, opening.source_watermark
        )
        and not await _any_late_gap(session, scope, intervals)
        and not await margin_cash_intervals_have_late_postings(
            session, scope, tuple(item.native for item in intervals)
        )
    )


async def margin_cash_checkpoint_sources_are_current(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> bool:
    """Verify every inherited interval back to an independently captured opening.

    The predecessor chain strictly decreases in cutoff and account observation ID.
    Later balances or executions outside those certified intervals do not erase history.

    Args:
        session: Caller-owned read, or write transaction with the same source fences.
        opening: Exact opening cut that would serve as a basis for a further comparison.

    Returns:
        True when all inherited source intervals remain intact.
    """
    _require_transaction(session)
    verified = session.info.get(_VERIFIED_CHECKPOINT_SOURCES_KEY)
    if isinstance(verified, set) and opening.public_id in verified:
        return True
    is_current = await _check_checkpoint_sources(session, opening)
    if is_current and isinstance(verified, set):
        verified.add(opening.public_id)
    return is_current


def margin_cash_read_retains_opening(
    head: MarginCashOpeningTransition,
    lineage: MarginCashCertificateLineage,
    promotion: MarginCashOpeningPromotion | None,
) -> bool:
    """Identify the immediate promotion that can preserve the original matched read authority.

    Args:
        head: Current verified opening transition for the wallet.
        lineage: Immutable certificate behind its current reconciliation observation.
        promotion: Exact matched provenance loaded for the current opening.

    Returns:
        True only for the exact matched predecessor-to-head comparison, subject to all
        other authority checks and the verdict's original deadline.
    """
    return (
        promotion is not None
        and promotion.source_certificate_public_id == lineage.public_id
        and (promotion.previous_opening_cut_public_id, promotion.opening_cut_public_id)
        == (head.previous_opening_cut_public_id, head.opening_cut_public_id)
        and lineage.evaluation_status == "matched"
        and (head.previous_opening_cut_public_id, head.opening_cut_public_id)
        == (lineage.opening.public_id, lineage.closing.public_id)
        and head.scope.wallet_public_id == lineage.closing.wallet_public_id
        and head.scope.method_config_public_id == lineage.method_config_public_id
        and head.scope.method_config_revision_id == lineage.closing.method_config_revision_id
    )


async def _require_active_checkpoint_verdict(
    session: AsyncSession,
    certificate: PortfolioMarginCashCertificate,
    closing: PortfolioMarginCashCut,
    now: datetime,
) -> None:
    """Prevent a caller from promoting an older match after a newer verdict has committed."""
    state, observation = PortfolioReconciliationState, PortfolioReconciliationObservation
    statement = (
        select(state.id)
        .join(observation, observation.id == state.current_observation_id)
        .where(
            state.wallet_public_id == closing.wallet_public_id,
            state.exchange == closing.exchange,
            state.mode == closing.mode,
            where_current_revision(state.known_to),
            state.method == "margin_ledger_replay",
            state.current_evaluation_status == "matched",
            state.authoritative_until >= now,
            state.last_full_observation_id == observation.id,
            state.detail_source_observation_id == observation.id,
            observation.wallet_public_id == closing.wallet_public_id,
            observation.exchange == closing.exchange,
            observation.mode == closing.mode,
            observation.method == state.method,
            observation.evaluation_status == "matched",
            observation.margin_certificate_public_id == certificate.public_id,
            observation.anchor_public_id == certificate.opening_cut_public_id,
            observation.venue_account_state_public_id == closing.venue_account_state_public_id,
            observation.venue_account_observation_id == closing.venue_account_observation_id,
            observation.source_watermark == closing.source_watermark,
            observation.source_chain_tip == closing.source_chain_tip,
        )
    )
    if (await session.scalars(statement)).one_or_none() is None:
        raise MarginCashOpeningConflictError(
            "The matched margin cash checkpoint is no longer current"
        )


async def advance_margin_cash_matched_checkpoint(
    session: AsyncSession,
    scope: MarginCashOpeningScope,
    *,
    certificate_public_id: str,
    now: datetime,
) -> MarginCashOpeningTransition | None:
    """Promote the exact current matched closing after six hours of certified cash history.

    Args:
        session: Transaction holding wallet, credential, source and current verdict fences.
        scope: Exact current wallet, Kraken route and method revision.
        certificate_public_id: Certificate just persisted and revalidated by the caller.
        now: Actual publication clock used for the certificate's original deadline.

    Returns:
        Appended checkpoint transition, or None before the threshold is reached.

    Raises:
        ValueError: When the checkpoint proof is foreign, absent or expired.
        MarginCashOpeningConflictError: When the named predecessor is no longer the head.
    """
    _require_transaction(session)
    certificate = await session.get(
        PortfolioMarginCashCertificate, str(UUID(certificate_public_id))
    )
    if certificate is None or now.utcoffset() is None or now > certificate.authoritative_until:
        raise ValueError("Margin cash checkpoint requires a current matched certificate")
    opening = await session.get(PortfolioMarginCashCut, certificate.opening_cut_public_id)
    if opening is None:
        raise ValueError("Margin cash checkpoint predecessor is missing")
    closing = await _verified_opening_cut(
        session, scope, certificate.closing_cut_public_id, allow_closing=True
    )
    if _checkpoint_span(certificate, opening, closing) < _CHECKPOINT_SECONDS:
        return None
    head = await get_margin_cash_opening_head(session, scope.wallet_public_id)
    if head is None or head.opening_cut_public_id != opening.public_id or head.scope != scope:
        raise MarginCashOpeningConflictError("The current margin cash opening changed")
    await _require_active_checkpoint_verdict(session, certificate, closing, now)
    if not await margin_cash_checkpoint_sources_are_current(session, opening):
        raise MarginCashOpeningConflictError("The source margin cash checkpoint was revoked")
    return await _append_opening_transition(session, scope, closing.public_id, opening.public_id)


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
    return await _append_opening_transition(session, scope, new_id, previous)


async def _append_opening_transition(
    session: AsyncSession, scope: MarginCashOpeningScope, new_id: str, previous: str | None
) -> MarginCashOpeningTransition:
    """Append a verified transition with the database's competing-writer arbiter."""
    dialect = session.get_bind().dialect.name
    if dialect not in ("sqlite", "postgresql"):
        raise NotImplementedError(f"Margin cash opening transition unsupported on {dialect}")
    insert = pg_insert if dialect == "postgresql" else sqlite_insert
    statement = (
        insert(PortfolioMarginCashOpeningTransition)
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
        .returning(PortfolioMarginCashOpeningTransition.opening_cut_public_id)
    )
    if await session.scalar(statement) is None:
        raise MarginCashOpeningConflictError("A competing margin cash opening transition won")
    return MarginCashOpeningTransition(scope, new_id, previous)
