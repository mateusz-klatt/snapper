"""Backfill an explicitly unbounded user_trading_caps row per capless user.

``TradingCapsEnforcer`` fails closed on a principal with no active
``user_trading_caps`` row, because absence of configuration is not a
configuration of absence. Until this revision the ONLY writer of that
table was AI-delegate minting: ``UserService.create_user`` wrote none,
``seed_users`` wrote none, and ``SeedUser`` carries no cap fields at all,
so no profile could declare one even deliberately. Every human account —
seeded admin, operator, viewer, and every registered user — therefore had
no row, and would be refused its first ordinary submit the moment the
fail-closed rule took effect.

This migration inserts one active row whose cap columns are all NULL,
meaning unbounded on every axis, for each user that has no active row.
Unbounded was already the effective behaviour before the fail-closed rule
existed, so the backfill preserves observed behaviour exactly while making
it a decision on the record rather than a gap.

Users that already hold an active row are skipped, which is what keeps a
configured AI delegate's caps intact — the ``NOT EXISTS`` guard is the
whole protection and it is scoped to the SCD2-active row so a historical
closed version never masks a genuinely capless principal. No existing row is
read, rewritten or closed, so configured caps survive byte-for-byte.

Both sides of the join are scoped to ``known_to = KNOWN_TO_MAX``. On the users
side that means the CURRENT version of each account, deactivated ones
included: ``is_active = false`` is a login decision, while a caps row is about
what the principal may do if it ever submits, and leaving a reactivated
account capless would reintroduce the refusal on the day it returns. Selecting
without that scope would instead mint rows against public_ids whose only
surviving versions are closed.

No role is excluded. A caps row is not an authorization grant — whether a
principal may submit at all is decided earlier by ``ROLE_PERMISSIONS``, and an
identity without ``CREATE_ORDERS`` is refused there — so provisioning one for
a non-trading account widens nothing. Selecting by role would also be a
capability decision branching on a role, the shape
``tests/contract/test_permission_gating_source.py`` refuses outside the
canonical role-to-permission mapping. Revises 0052.
"""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from uuid import uuid7

from alembic import op
from sqlalchemy import Connection
from sqlalchemy import text

revision: str = "0053"
down_revision: str | None = "0052"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_KNOWN_TO_MAX = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)


def _driver_value(connection: Connection, moment: datetime) -> datetime | str:
    """Shape a timestamp the way the active-row predicates store it.

    SQLite holds the microsecond-precise naive UTC spelling that
    ``TZDateTime`` and the partial active-row indexes use; other backends
    take the aware datetime directly. Binding the value rather than
    inlining a literal keeps the ``known_to`` comparison exact on both.

    Args:
        connection: Active migration connection.
        moment: Aware UTC datetime to shape.

    Returns:
        Naive UTC string on SQLite, the aware datetime elsewhere.
    """
    if connection.dialect.name == "sqlite":
        return moment.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
    return moment


def upgrade() -> None:
    """Insert one all-NULL active caps row per user lacking one.

    Returns:
        None.
    """
    connection = op.get_bind()
    known_to = _driver_value(connection, _KNOWN_TO_MAX)
    now = _driver_value(connection, datetime.now(tz=UTC))
    capless = connection.execute(
        text(
            "SELECT DISTINCT u.public_id FROM users u"
            " WHERE u.known_to = :known_to"
            "  AND NOT EXISTS ("
            "   SELECT 1 FROM user_trading_caps c"
            "   WHERE c.user_public_id = u.public_id AND c.known_to = :known_to"
            "  )"
        ),
        {"known_to": known_to},
    ).fetchall()
    session_id = str(uuid7())
    for sequence_id, (user_public_id,) in enumerate(capless, start=1):
        connection.execute(
            text(
                "INSERT INTO user_trading_caps"
                " (public_id, user_public_id, max_order_quantity_per_instrument,"
                "  max_open_orders, max_daily_notional_usd, max_cancels_per_minute,"
                "  timestamp, known_to, session_id, sequence_id)"
                " VALUES (:public_id, :user_public_id, NULL, NULL, NULL, NULL,"
                "  :timestamp, :known_to, :session_id, :sequence_id)"
            ),
            {
                "public_id": str(uuid7()),
                "user_public_id": user_public_id,
                "timestamp": now,
                "known_to": known_to,
                "session_id": session_id,
                "sequence_id": sequence_id,
            },
        )


def downgrade() -> None:
    """No-op: deleting a backfilled row re-creates the refusal it removed.

    Follows the precedent of revision 0015. An all-NULL row is not decoration;
    it is the record that this principal is unbounded. Deleting it returns the
    account to "no active row", which is precisely the state
    ``TradingCapsEnforcer`` fails closed on — so a downgrade would take a
    working deployment and refuse every ordinary submit on it.

    Identifying this migration's own rows after the fact is also not something
    the schema supports. The obvious heuristics — an all-NULL shape, or the
    minted ``session_id`` — are labels rather than identity: an operator may
    legitimately configure an all-NULL row later, and nothing prevents a
    ``session_id`` collision in meaning. Guessing would risk deleting caps this
    migration never wrote, and the temporal table exists to keep an audit
    trail, not to have rows silently removed from it.

    Returns:
        None.
    """
