"""Map source-less paper instruments to their Kraken twin. Revises 0079.

A paper instrument prices from the real venue named by ``source_exchange``.
Marks for it are read from ``coalesce(source_exchange, exchange)``, and the
position mark overlay refuses a paper instrument with no source at all. A paper
instrument minted before the mapping existed therefore has no price anywhere:
its position shows no mark, and the P&L activation anchor of a scope that holds
it can never be minted, because the ``paper`` venue owns no candles.

This migration gives every such instrument the source ``kraken`` when exactly
one active Kraken instrument exists for the same symbol. Twins on other venues
do not count either way. A paper instrument with no Kraken twin, or with more
than one, is left alone and named in a warning, so the migration is a no-op on a
database with nothing it can map without guessing.

``instruments`` is a temporal table, so no attribute is updated in place. Each
mapped version is closed and a successor is inserted. The successor is
backdated: it starts at the closed version's own ``timestamp`` and the closed
version ends there, which leaves it with an empty validity interval. A successor
starting at migration time would not repair anything. The P&L read proves an
instrument's price reference over the whole span of its executions, so fills
booked before the migration would still resolve to the source-less version and
its empty ``paper`` series, and the first fill after it would straddle two
different sources and be refused. The repository's own source revision produces
the same backdated shape when the bus time is not later than the version it
revises. The correction is visible to historical reads as well, which is the
intent: the instrument never had another source.

Only the active version of each instrument is corrected. An instrument that
also has earlier closed versions without a source keeps them, and executions
booked during those versions still cannot be priced; closed versions cannot be
superseded without an in-place update.

Every successor carries the fixed session id below, which is how the downgrade
finds exactly the rows this migration wrote. Its ``sequence_id`` is the row id
of the version it superseded, which is how the downgrade restores exactly that
version. ``(session_id, sequence_id)`` is the temporal provenance pair, and the
pair already names the writer and its position in that writer's stream; within
this one synthetic session the predecessor id is a unique, increasing position
that also identifies the input row. Recording it there needs no schema change,
no in-place update of any version, and no side table whose lifetime would have
to be tied to the migration's. A predicate such as "the source-less version of
the same instrument closed at the successor's start" is not enough: an earlier
version closed at that same instant would match it too and be reopened.
"""

import logging
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import TZDateTime
from snapper.data.models import UUIDColumn

revision: str = "0080"
down_revision: str | None = "0079"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

MIGRATION_SESSION_ID = "00000000-0000-7000-8000-000000000080"
"""Session id stamped on every successor version this migration inserts."""

_PAPER = "paper"
_SOURCE = "kraken"

logger = logging.getLogger("alembic.runtime.migration")


def _instruments() -> sa.TableClause:
    """Describe the instrument columns this migration reads and writes.

    Returns:
        A lightweight table bound to no metadata.
    """
    return sa.table(
        "instruments",
        sa.column("id", sa.Integer),
        sa.column("public_id", UUIDColumn()),
        sa.column("session_id", UUIDColumn()),
        sa.column("sequence_id", sa.Integer),
        sa.column("timestamp", TZDateTime()),
        sa.column("known_to", TZDateTime()),
        sa.column("symbol_public_id", UUIDColumn()),
        sa.column("exchange", sa.String),
        sa.column("source_exchange", sa.String),
        sa.column("requires_ai_review", sa.Boolean),
    )


def upgrade() -> None:
    """Supersede each active source-less paper version that has one Kraken twin."""
    bind = op.get_bind()
    paper = _instruments()
    twin = _instruments().alias("twin")
    twin_count = (
        sa.select(sa.func.count())
        .select_from(twin)
        .where(
            twin.c.symbol_public_id == paper.c.symbol_public_id,
            twin.c.exchange == _SOURCE,
            twin.c.known_to == KNOWN_TO_MAX,
        )
        .scalar_subquery()
    )
    unmapped = bind.execute(
        sa.select(
            paper.c.id,
            paper.c.public_id,
            paper.c.symbol_public_id,
            paper.c.requires_ai_review,
            paper.c.timestamp,
            twin_count.label("twin_count"),
        )
        .where(
            paper.c.exchange == _PAPER,
            paper.c.source_exchange.is_(None),
            paper.c.known_to == KNOWN_TO_MAX,
        )
        .order_by(paper.c.id)
    ).all()
    for row in unmapped:
        if row.twin_count != 1:
            logger.warning(
                "0080 left paper instrument %s without a source: %d active %s twins",
                row.public_id,
                row.twin_count,
                _SOURCE,
            )
            continue
        bind.execute(paper.update().where(paper.c.id == row.id).values(known_to=row.timestamp))
        bind.execute(
            paper.insert().values(
                public_id=row.public_id,
                session_id=MIGRATION_SESSION_ID,
                sequence_id=row.id,
                timestamp=row.timestamp,
                known_to=KNOWN_TO_MAX,
                symbol_public_id=row.symbol_public_id,
                exchange=_PAPER,
                source_exchange=_SOURCE,
                requires_ai_review=row.requires_ai_review,
            )
        )


def downgrade() -> None:
    """Remove each successor and give its validity back to the version it superseded.

    The superseded version is the row whose id the successor recorded as its
    ``sequence_id``. It receives the successor's end, so it is active again when
    the successor still is, and stays closed at the same instant when the
    application has revised the instrument since. The restore also requires
    that row to still be the source-less paper version of the same instrument
    closed at the successor's start, so a recorded id can never reopen an
    unrelated row.

    A later version the application derived from a successor is not touched. It
    was written by the application and may carry the mapping on; the migration
    cannot tell whether it would have existed without it.
    """
    bind = op.get_bind()
    instruments = _instruments()
    successors = bind.execute(
        sa.select(
            instruments.c.id,
            instruments.c.public_id,
            instruments.c.sequence_id,
            instruments.c.timestamp,
            instruments.c.known_to,
        )
        .where(instruments.c.session_id == MIGRATION_SESSION_ID)
        .order_by(instruments.c.id)
    ).all()
    for row in successors:
        bind.execute(instruments.delete().where(instruments.c.id == row.id))
        bind.execute(
            instruments.update()
            .where(
                instruments.c.id == row.sequence_id,
                instruments.c.public_id == row.public_id,
                instruments.c.exchange == _PAPER,
                instruments.c.source_exchange.is_(None),
                instruments.c.timestamp == row.timestamp,
                instruments.c.known_to == row.timestamp,
            )
            .values(known_to=row.known_to)
        )
