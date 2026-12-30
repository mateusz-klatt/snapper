"""Exercise the fee command with an in-memory journal and offline history transport."""

import asyncio
import json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from typer.testing import CliRunner

from snapper.cli import futures_keeper
from snapper.cli.app import app
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import Base
from snapper.data.models import FuturesKeeperLossRound
from snapper.data.models import FuturesKeeperRecord
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment

_WALLET = "12345678-1000-4000-8000-000000000004"
_ACCOUNT = "12345678-1000-4000-8000-000000000005"
_AT = datetime(2026, 8, 24, 10, tzinfo=UTC)
_URL = "sqlite+aiosqlite:///:memory:"
_ARGS = [
    "futures-keeper",
    "round-fee",
    "--wallet",
    _WALLET,
    "--environment",
    "demo",
    "--day",
    "2026-08-24",
]
_BINDING = keeper_account_digest(_ACCOUNT, "demo")


async def _prepare(repository: SQLAlchemyRepository) -> None:
    """Create only the two journal tables required by the command."""
    async with repository.engine.begin() as conn:
        tables = [FuturesKeeperRecord.__table__, FuturesKeeperLossRound.__table__]
        await conn.run_sync(lambda sync: Base.metadata.create_all(sync, tables=tables))


@pytest.fixture
def repository(monkeypatch: pytest.MonkeyPatch) -> Iterator[SQLAlchemyRepository]:
    """Point the command at a private in-memory journal and replace transport calls."""
    repo = SQLAlchemyRepository(_URL)
    asyncio.run(_prepare(repo))
    monkeypatch.setattr(
        futures_keeper, "get_bootstrap_settings", lambda: SimpleNamespace(db_url=_URL)
    )
    monkeypatch.setattr(futures_keeper, "get_repository", lambda _url: repo)
    monkeypatch.setattr(futures_keeper, "dispose_repositories", AsyncMock())
    monkeypatch.setattr(futures_keeper, "read_round_fee", AsyncMock(return_value=None))
    monkeypatch.setenv("SNAPPER_KEEPER_HISTORY_API_KEY", "invented-key")
    monkeypatch.setenv("SNAPPER_KEEPER_HISTORY_API_SECRET", "invented-secret")
    try:
        yield repo
    finally:
        asyncio.run(repo.engine.dispose())


async def _seed(repository: SQLAlchemyRepository, *, finished: bool, bound: bool) -> None:
    """Store a selected round, a different round and optionally its account binding."""
    scope = KeeperScope(_WALLET, "live", "ETH-USD-PERP")
    opening = KeeperOrder(scope, _AT.date(), 8, "open", 1)
    closing = KeeperOrder(scope, _AT.date(), 8, "close", 1)
    other = KeeperOrder(scope, _AT.date(), 7, "open", 1)
    size = Decimal("0.04")
    price = Decimal("2000")
    records = [
        KeeperRecord(opening, ACCEPTED, TradeSideEnum.BUY, size, _AT, price),
        KeeperRecord(closing, ACCEPTED, TradeSideEnum.SELL, size, _AT, price),
        KeeperRecord(other, ACCEPTED, TradeSideEnum.BUY, Decimal("0.55"), _AT, price),
    ]
    if finished:
        records.append(KeeperRecord(opening, FINISHED, TradeSideEnum.BUY, Decimal(0), _AT))
    await store_records(repository, records)
    if bound:
        async with repository.session() as session:
            session.add(
                FuturesKeeperLossRound(
                    wallet_public_id=_WALLET,
                    mode="live",
                    round_public_id=opening.client_order_id,
                    account_digest=_BINDING,
                )
            )
            await session.commit()


@pytest.mark.parametrize(
    ("status", "real", "missing"),
    [
        ("verified", Decimal("0"), ""),
        ("verified", Decimal("-0.017"), ""),
        ("unknown", None, ""),
        ("missing_account_binding", None, ""),
        ("missing_history_credentials", None, "API_KEY"),
        ("missing_history_credentials", None, "API_SECRET"),
    ],
)
def test_round_fee_cli_reports_only_the_fee_comparison(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    real: Decimal | None,
    missing: str,
) -> None:
    """Select one finished round and print exact JSON fee amounts.

    Given: A finished round with varying account, credential and execution evidence.
    When: An operator chooses that round in the real CLI entry point.
    Then: The estimate is always labeled and the history status exposes no account data.

    Args:
        repository: Isolated wallet journal.
        monkeypatch: Supplies credentials and records any history lookup.
        status: Expected public verification status.
        real: Fee returned by the mock history lookup if it runs.
        missing: Credential environment variable suffix to remove, if any.
    """
    bound = status != "missing_account_binding"
    asyncio.run(_seed(repository, finished=True, bound=bound))
    reader = AsyncMock(return_value=real)
    monkeypatch.setattr(futures_keeper, "read_round_fee", reader)
    if missing:
        monkeypatch.delenv(f"SNAPPER_KEEPER_HISTORY_{missing}")
    result = CliRunner().invoke(
        app, [*_ARGS, "--instrument", "ETH-USD-PERP", "--round-number", "8"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "estimated_fee_usd": "0.080000",
        "real_fee_usd": None if real is None else str(real),
        "real_fee_status": status,
    }
    assert not result.stderr
    if bound and not missing:
        assert reader.await_args is not None
        compared, digest, environment, key, secret = reader.await_args.args
        assert compared.first.round_number == 8
        assert (digest, environment, key, secret) == (
            _BINDING,
            KrakenHistoryEnvironment.DEMO,
            "invented-key",
            "invented-secret",
        )
    else:
        reader.assert_not_awaited()


@pytest.mark.parametrize(
    ("symbol", "number", "message"),
    [
        ("UNKNOWN", "8", "choose BTC-USD-PERP"),
        ("ETH-USD-PERP", "6", "No finished"),
        ("ETH-USD-PERP", "8", "No finished"),
    ],
)
def test_round_fee_cli_refuses_missing_or_open_rounds(
    repository: SQLAlchemyRepository, symbol: str, number: str, message: str
) -> None:
    """Reject invalid selections before a private history read.

    Given: An open journal round and no completed round.
    When: The operator asks for an unsupported, absent or unfinished round.
    Then: The CLI explains the refusal and avoids the history client.

    Args:
        repository: Isolated wallet journal.
        symbol: Contract selected on the command line.
        number: Manual round number selected on the command line.
        message: Public message expected on stderr.
    """
    asyncio.run(_seed(repository, finished=False, bound=True))
    result = CliRunner().invoke(app, [*_ARGS, "--instrument", symbol, "--round-number", number])
    assert result.exit_code != 0
    assert message in result.stderr


def test_round_fee_cli_hides_exception_details(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep unexpected database errors free of private payloads.

    Given: A database error containing an invented private identifier.
    When: The operator runs the fee command.
    Then: The CLI describes only the error class.

    Args:
        monkeypatch: Installs the failing database read.
    """
    broken = AsyncMock(side_effect=RuntimeError("invented private identifier"))
    monkeypatch.setattr(futures_keeper, "_round_fee_report", broken)
    result = CliRunner().invoke(app, [*_ARGS, "--instrument", "ETH-USD-PERP"])
    assert result.exit_code != 0
    assert "RuntimeError" in result.stderr
    assert "invented private identifier" not in result.output
