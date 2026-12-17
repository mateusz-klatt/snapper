"""Tests for ``snapper order-resolution-reset``.

The command is the owner's audited way to release order-resolution guards
that proof cannot release. These tests pin who may run it, what it refuses,
and that the release and its audit row commit together.
"""

import asyncio
import json
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from click.testing import Result
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from typer.testing import CliRunner

from snapper.auth.domain.roles import UserRole
from snapper.cli import order_resolution_reset as reset_module
from snapper.cli.app import app
from snapper.data.models import Control
from snapper.data.models import OrderResolutionFact
from snapper.data.models import User
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import guard_row


async def _seed(url: str) -> None:
    """Create two open guards and one user of every role."""
    repository = SQLAlchemyRepository(url)
    now = datetime.now(UTC)
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    try:
        await repository.create_all()
        async with repository.session() as session:
            session.add_all(
                User(
                    username=name,
                    password_hash="unused",
                    role=role,
                    is_active=True,
                    created_at=now,
                    **clock,
                )
                for name, role in (
                    *((role.value, role.value) for role in UserRole),
                    ("odd", "nope"),
                )
            )
            await session.commit()
        store = OrderResolutionStore(repository)
        await store.open_guard(guard_row("cid-1"))
        await store.open_guard(guard_row("cid-2"))
    finally:
        await repository.engine.dispose()


async def _stored(url: str) -> tuple[list[tuple[str, str, str]], list[Control]]:
    """Read the release facts and every audit row."""
    repository = SQLAlchemyRepository(url)
    try:
        async with repository.session() as session:
            rows = await session.execute(
                select(
                    OrderResolutionFact.client_order_id,
                    OrderResolutionFact.kind,
                    OrderResolutionFact.actor,
                ).order_by(OrderResolutionFact.client_order_id)
            )
            return [tuple(row) for row in rows], list(await session.scalars(select(Control)))
    finally:
        await repository.engine.dispose()


class _Case:
    """One seeded database and the command line."""

    def __init__(self, url: str) -> None:
        """Keep the target database."""
        self.url = url

    def run(self, *extra: str, **changes: str) -> Result:
        """Invoke the command with the given options replaced."""
        options = {
            "wallet": WALLET,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "operator": "admin",
            "reason": "venue checked, position right",
        } | {key.replace("_", "-"): value for key, value in changes.items()}
        args = [part for key, value in options.items() for part in (f"--{key}", value)]
        return CliRunner().invoke(app, ["order-resolution-reset", *args, *extra])

    def stored(self) -> tuple[list[tuple[str, str, str]], list[Control]]:
        """Read what the command committed."""
        return asyncio.run(_stored(self.url))


@pytest.fixture
def case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Case:
    """Seed a database and point the command at it."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'reset.db').as_posix()}"
    asyncio.run(_seed(url))
    monkeypatch.setattr(reset_module, "get_bootstrap_settings", lambda: SimpleNamespace(db_url=url))
    return _Case(url)


def test_admin_reset_releases_one_guard_with_audit(case: _Case) -> None:
    """An administrator releases one guard and the audit names who and why.

    Given: two open guards on one wallet and instrument,
    When: an admin resets one of them, then repeats the reset,
    Then: one owner_reset fact and one audit row commit; the repeat is refused.
    """
    result = case.run(client_order_id="cid-1")
    assert result.exit_code == 0, result.output
    assert "action=released" in result.output
    facts, controls = case.stored()
    assert facts == [("cid-1", "owner_reset", "admin")]
    (control,) = controls
    assert (control.transport, control.message_type, control.outcome) == (
        "cli",
        "order-resolution-reset",
        "ok",
    )
    audit = json.loads(str(control.payload))
    assert (audit["operator"], audit["reason"]) == ("admin", "venue checked, position right")
    assert [order["client_order_id"] for order in audit["orders"]] == ["cid-1"]
    refused = case.run(client_order_id="cid-1")
    assert refused.exit_code == 1 and "no unresolved order guard matches" in refused.output


def test_reset_without_client_id_releases_scope(case: _Case) -> None:
    """Without a client order id every guard of the scope is released.

    Given: two open guards,
    When: an admin resets the wallet and instrument,
    Then: both are released.
    """
    assert case.run().exit_code == 0
    assert [fact[0] for fact in case.stored()[0]] == ["cid-1", "cid-2"]


def test_dry_run_writes_nothing(case: _Case) -> None:
    """A dry run lists the guards and commits nothing.

    Given: two open guards,
    When: the command runs with --dry-run,
    Then: it prints them and stores neither a fact nor an audit row.
    """
    result = case.run("--dry-run")
    assert result.exit_code == 0, result.output
    assert "action=dry-run" in result.output and "cid-2" in result.output
    assert case.stored() == ([], [])


@pytest.mark.parametrize(
    ("operator", "message"),
    [
        ("operator", "must be an administrator"),
        ("odd", "must be an administrator"),
        ("ghost", "unknown operator"),
    ],
)
def test_non_admin_refused(case: _Case, operator: str, message: str) -> None:
    """Only an active administrator may reset.

    Given: a non-admin, a user with an unknown role and an unknown name,
    When: each tries a reset,
    Then: it is refused and nothing is stored.
    """
    result = case.run(operator=operator)
    assert result.exit_code == 1 and message in result.output
    assert case.stored() == ([], [])


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"wallet": "not-a-uuid"}, "--wallet must be a public id"),
        ({"reason": "  "}, "must not be blank"),
        ({"client_order_id": " "}, "--client-order-id must not be blank"),
    ],
)
def test_invalid_arguments_refused(case: _Case, changes: dict[str, str], message: str) -> None:
    """Malformed or blank arguments are refused before the database is touched.

    Given: an invalid argument,
    When: the command runs,
    Then: it exits 1 with the reason.
    """
    result = case.run(**changes)
    assert result.exit_code == 1 and message in result.output


def test_unknown_option_refused(case: _Case) -> None:
    """An unknown option is a usage refusal.

    Given: an option the command does not have,
    When: it runs,
    Then: it exits 1.
    """
    assert case.run("--force").exit_code == 1


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (IntegrityError("x", {}, Exception()), "released concurrently"),
        (OSError("db gone"), "could not be read"),
    ],
)
def test_database_failures_refused(
    case: _Case, monkeypatch: pytest.MonkeyPatch, error: Exception, message: str
) -> None:
    """A concurrent release or a database failure is refused, not reported as done.

    Given: a reset whose transaction fails,
    When: the command runs,
    Then: it exits 1 with the reason.
    """
    monkeypatch.setattr(reset_module, "_reset", AsyncMock(side_effect=error))
    result = case.run()
    assert result.exit_code == 1 and message in result.output
