"""Acceptance tests for revision 0053, the capless-user backfill.

``TradingCapsEnforcer`` refuses a submit from a principal with no active
``user_trading_caps`` row. Until 0053 the only writer of that table was
AI-delegate minting, so every human account had no row and would be refused.
The migration inserts one explicitly unbounded row per capless user.

These tests drive ``upgrade()`` against an in-memory SQLite schema rather than
asserting on the SQL text, because the two things that can go wrong are both
behavioural: minting a row for a principal that already has configured caps
(which would silently widen its limits), and failing to mint one for a
principal that needs it (which would leave the refusal in place).
"""

import importlib
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import cast
from uuid import uuid7

import pytest
from sqlalchemy import Connection
from sqlalchemy import Engine
from sqlalchemy import create_engine
from sqlalchemy import text

from snapper.data.models import Base

revision = importlib.import_module(
    "snapper.data.migrations.versions.0053_user_trading_caps_backfill"
)

_KNOWN_TO = "9999-12-31 23:59:59.000000"
_CLOSED = "2026-01-01 00:00:00.000000"
_NOW = "2026-09-02 00:00:00.000000"


@pytest.fixture
def engine() -> Engine:
    """Build an in-memory database carrying the ORM schema.

    Returns:
        A disposable engine with every table created.
    """
    built = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(built)
    return built


def _add_user(conn: Connection, role: str, known_to: str = _KNOWN_TO) -> str:
    """Insert one users row and return its public_id.

    Args:
        conn: Open connection.
        role: Role string stored on the row.
        known_to: SCD2 upper bound; the sentinel means the current version.

    Returns:
        The generated ``users.public_id``.
    """
    public_id = str(uuid7())
    conn.execute(
        text(
            "INSERT INTO users"
            " (public_id, username, email, password_hash, role, is_active,"
            "  created_at, timestamp, known_to, session_id, sequence_id)"
            " VALUES (:p, :u, NULL, 'x', :r, 1, :t, :t, :k, :s, 1)"
        ),
        {
            "p": public_id,
            "u": f"user-{public_id}",
            "r": role,
            "t": _NOW,
            "k": known_to,
            "s": str(uuid7()),
        },
    )
    return public_id


def _add_caps(conn: Connection, user_public_id: str, max_open_orders: int | None) -> None:
    """Insert one active caps row for a user.

    Args:
        conn: Open connection.
        user_public_id: Owner of the row.
        max_open_orders: The single configured axis, or None for unbounded.
    """
    conn.execute(
        text(
            "INSERT INTO user_trading_caps"
            " (public_id, user_public_id, max_order_quantity_per_instrument,"
            "  max_open_orders, max_daily_notional_usd, max_cancels_per_minute,"
            "  timestamp, known_to, session_id, sequence_id)"
            " VALUES (:p, :u, NULL, :m, NULL, NULL, :t, :k, :s, 1)"
        ),
        {
            "p": str(uuid7()),
            "u": user_public_id,
            "m": max_open_orders,
            "t": _NOW,
            "k": _KNOWN_TO,
            "s": str(uuid7()),
        },
    )


def _active_caps(conn: Connection, user_public_id: str) -> list[tuple[object, ...]]:
    """Read the active caps rows for a user.

    Args:
        conn: Open connection.
        user_public_id: Owner to read.

    Returns:
        Every active row as a tuple of the four cap columns plus public_id.
    """
    result = conn.execute(
        text(
            "SELECT public_id, max_order_quantity_per_instrument, max_open_orders,"
            "  max_daily_notional_usd, max_cancels_per_minute"
            " FROM user_trading_caps WHERE user_public_id = :u AND known_to = :k"
        ),
        {"u": user_public_id, "k": _KNOWN_TO},
    )
    return [tuple(row) for row in result.all()]


def _run_upgrade(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Connection:
    """Execute the migration against a live connection.

    Args:
        engine: Engine to bind.
        monkeypatch: Fixture used to point ``op.get_bind`` at the connection.

    Returns:
        The connection the migration ran on, still open for assertions.
    """
    conn = engine.connect()
    monkeypatch.setattr(revision.op, "get_bind", lambda: conn)
    return conn


class TestUserTradingCapsBackfill:
    """Revision 0053 provisions exactly the principals that lack caps."""

    def test_a_capless_user_receives_an_all_unbounded_row(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The whole point of the migration.

        Given: an operator with no caps row,
        When: upgrade() runs,
        Then: exactly one active row exists and every cap column is NULL.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "operator")
        revision.upgrade()
        rows = _active_caps(conn, user)
        assert len(rows) == 1
        assert rows[0][1:] == (None, None, None, None)

    def test_configured_caps_survive_byte_for_byte(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A backfill that widened a configured limit would be a breach.

        Given: a delegate whose active row caps open orders at two,
        When: upgrade() runs,
        Then: that row is the only active row and is unchanged, identity
            included — no second row, no rewrite, no close-and-insert.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "ai_delegate")
        _add_caps(conn, user, max_open_orders=2)
        before = _active_caps(conn, user)
        revision.upgrade()
        assert _active_caps(conn, user) == before

    def test_the_backfill_does_not_select_by_role(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every capless principal is provisioned, whatever its role.

        Given: one account per role, none holding caps,
        When: upgrade() runs,
        Then: each receives exactly one unbounded row.

        A caps row is not an authorization grant, so provisioning an identity
        that cannot trade widens nothing; selecting by role here would be a
        capability decision branching on a role, which
        ``tests/contract/test_permission_gating_source`` forbids.
        """
        conn = _run_upgrade(engine, monkeypatch)
        roles = ["admin", "operator", "viewer", "ai_researcher", "ai_reviewer", "ai_delegate"]
        users = [_add_user(conn, role) for role in roles]
        revision.upgrade()
        for user in users:
            assert len(_active_caps(conn, user)) == 1

    def test_a_deactivated_account_is_still_provisioned(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``is_active`` is a login decision, not a trading-caps decision.

        Given: a current operator row flagged inactive,
        When: upgrade() runs,
        Then: it receives a caps row, so reactivation does not strand it.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "operator")
        conn.execute(text("UPDATE users SET is_active = 0 WHERE public_id = :p"), {"p": user})
        revision.upgrade()
        assert len(_active_caps(conn, user)) == 1

    def test_a_superseded_user_version_alone_is_not_provisioned(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only the CURRENT version of an account is a principal.

        Given: a users row whose only version is closed,
        When: upgrade() runs,
        Then: no caps row is minted against it.
        """
        conn = _run_upgrade(engine, monkeypatch)
        historical = _add_user(conn, "operator", known_to=_CLOSED)
        revision.upgrade()
        assert _active_caps(conn, historical) == []

    def test_a_closed_caps_version_does_not_mask_a_capless_principal(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """History is not configuration.

        Given: an operator whose only caps row was closed,
        When: upgrade() runs,
        Then: it receives a fresh active row, because a superseded version
            leaves the principal capless right now.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "operator")
        conn.execute(
            text(
                "INSERT INTO user_trading_caps"
                " (public_id, user_public_id, max_order_quantity_per_instrument,"
                "  max_open_orders, max_daily_notional_usd, max_cancels_per_minute,"
                "  timestamp, known_to, session_id, sequence_id)"
                " VALUES (:p, :u, NULL, 7, NULL, NULL, :t, :k, :s, 1)"
            ),
            {"p": str(uuid7()), "u": user, "t": _NOW, "k": _CLOSED, "s": str(uuid7())},
        )
        revision.upgrade()
        rows = _active_caps(conn, user)
        assert len(rows) == 1
        assert rows[0][1:] == (None, None, None, None)

    def test_running_twice_mints_nothing_further(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A re-run must not violate the one-active-row-per-user index.

        Given: a capless operator and a completed upgrade,
        When: upgrade() runs a second time,
        Then: the user still holds exactly one active row.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "operator")
        revision.upgrade()
        revision.upgrade()
        assert len(_active_caps(conn, user)) == 1

    def test_every_backfilled_row_shares_one_session_identity(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The temporal columns are stamped, not left to a default.

        Given: three capless users,
        When: upgrade() runs,
        Then: all three rows carry one session_id and distinct sequence_ids.
        """
        conn = _run_upgrade(engine, monkeypatch)
        for _ in range(3):
            _add_user(conn, "operator")
        revision.upgrade()
        rows = conn.execute(
            text("SELECT session_id, sequence_id FROM user_trading_caps WHERE known_to = :k"),
            {"k": _KNOWN_TO},
        ).all()
        assert len({row[0] for row in rows}) == 1
        assert sorted(cast(list[int], [row[1] for row in rows])) == [1, 2, 3]

    def test_downgrade_leaves_the_backfill_in_place(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Removing a row would re-create the refusal it removed.

        Given: a completed upgrade,
        When: downgrade() runs,
        Then: the backfilled row is still there.
        """
        conn = _run_upgrade(engine, monkeypatch)
        user = _add_user(conn, "operator")
        revision.upgrade()
        revision.downgrade()
        assert len(_active_caps(conn, user)) == 1

    def test_the_driver_value_helper_shapes_per_dialect(
        self, engine: Engine, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """SQLite stores the naive spelling the active-row predicates use.

        Given: a SQLite connection,
        When: the sentinel is shaped,
        Then: it is the microsecond-precise naive string, not a datetime.
        """
        conn = _run_upgrade(engine, monkeypatch)
        moment = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)
        assert revision._driver_value(conn, moment) == _KNOWN_TO

    def test_the_driver_value_helper_passes_datetimes_through_off_sqlite(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Backends other than SQLite take the aware datetime unchanged.

        Given: a connection reporting the ``postgresql`` dialect,
        When: the sentinel is shaped,
        Then: it is returned as the aware datetime, because only SQLite needs
            the naive spelling the active-row predicates store.
        """
        moment = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)
        connection = cast(Connection, SimpleNamespace(dialect=SimpleNamespace(name="postgresql")))
        assert revision._driver_value(connection, moment) is moment
