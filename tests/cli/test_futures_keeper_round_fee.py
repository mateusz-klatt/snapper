"""Exercise the fee command with an in-memory journal and offline history transport."""

import asyncio
import json
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from typer.testing import CliRunner

from snapper.application.futures_keeper import fees
from snapper.cli import futures_keeper
from snapper.cli.app import app
from snapper.config import credentials
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import Base
from snapper.data.models import FuturesKeeperLossRound
from snapper.data.models import FuturesKeeperRecord
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import HistoryAccessDeniedError
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import executor_prefers_vpn
from snapper.infrastructure.security.encryption import SettingsEncryptionService

_WALLET = "12345678-1000-4000-8000-000000000004"
_ACCOUNT = "12345678-1000-4000-8000-000000000005"
_AT = datetime(2026, 8, 24, 10, tzinfo=UTC)
_URL = "sqlite+aiosqlite:///:memory:"
_ARGS = [
    "futures-keeper",
    "round-fee",
    "--wallet",
    _WALLET,
    "--day",
    "2026-08-24",
]
_BINDING = keeper_account_digest(_ACCOUNT, "demo")
_KEY = "invented-wallet-key"
_SECRET = "invented-wallet-secret"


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
        futures_keeper,
        "get_bootstrap_settings",
        lambda: SimpleNamespace(db_url=_URL, zmq_broker_xsub="tcp://127.0.0.1:9"),
    )
    monkeypatch.setattr(futures_keeper, "get_repository", lambda _url: repo)
    monkeypatch.setattr(futures_keeper, "dispose_repositories", AsyncMock())
    monkeypatch.setattr(fees, "read_round_funding", AsyncMock(return_value=None))
    monkeypatch.setattr(fees.SettingsService, "initialize", AsyncMock())
    monkeypatch.setattr(fees.SettingsService, "shutdown", AsyncMock())
    monkeypatch.setattr(fees, "initialize_executor_egress", AsyncMock(return_value=True))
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
        await _bind_round(repository, opening)


async def _bind_round(repository: SQLAlchemyRepository, opening: KeeperOrder) -> None:
    """Bind the selected journal round to the synthetic account."""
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


def _reading(real: Decimal | None, problem: str) -> RoundFunding | None:
    """Build what the account log says, or nothing if Kraken didn't answer."""
    if problem == "history_unreadable":
        return None
    verdict = FundingVerdict("partial", problem)
    if real is not None:
        fill = RoundExecution(
            "fill-alpha", "order", TradeSideEnum.BUY, _AT, Decimal(1), Decimal(2000), real
        )
        charge = replace(fill, execution_id="fill-beta", fee_usd=Decimal("0.02"))
        rebate = replace(fill, execution_id="fill-gamma", fee_usd=Decimal("-0.02"))
        verdict = replace(verdict, executions=(fill, charge, rebate))
    return RoundFunding("round", _WALLET, "ETH-USD-PERP", _BINDING, verdict, _AT, _AT, _AT)


@pytest.mark.parametrize(
    ("status", "real", "scenario"),
    [
        ("verified", Decimal("0.00"), "demo"),
        ("verified", Decimal("-0.017"), "default"),
        ("entry_missing", None, "demo"),
        ("trade_unclear", None, "demo"),
        ("history_unreadable", None, "demo"),
        ("missing_account_binding", None, "demo"),
        ("wallet_credential_unavailable", None, "no-key"),
        ("wallet_credential_unavailable", None, "no-secret"),
        ("wallet_credential_unavailable", None, "no-row"),
        ("wallet_credential_unavailable", None, "invalid-environment"),
        ("history_access_denied", None, "denied"),
    ],
)
def test_round_fee_cli_reports_only_the_fee_comparison(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    real: Decimal | None,
    scenario: str,
) -> None:
    """Select one finished round and print exact JSON fee amounts.

    Given: A finished round with varying account, credential and execution evidence.
    When: An operator chooses that round in the real CLI entry point.
    Then: The estimate is always labeled and the history status exposes no account data.

    Args:
        repository: Isolated wallet journal.
        monkeypatch: Supplies credentials and records any history lookup.
        status: Expected public verification status.
        real: Sum of the fees that the mock history lookup confirms if it runs.
        scenario: Stored credential or upstream refusal scenario.
    """
    bound = status != "missing_account_binding"
    asyncio.run(_seed(repository, finished=True, bound=bound))
    resolver_read = _install_wallet_credential(repository, monkeypatch, scenario)

    async def scoped_read(
        round_: KeeperRound, digest: str, credential: KrakenHistoryCredential, now: datetime
    ) -> RoundFunding | None:
        """Check that credential resolution is followed by a private executor route."""
        assert round_.first.round_number == 8
        assert digest == _BINDING
        assert now.tzinfo is UTC
        identity = current_egress_identity()
        assert identity is not None
        assert (identity.exchange, identity.traffic_class) == ("kraken_futures", "private")
        assert executor_prefers_vpn()
        assert credential.environment == (
            KrakenHistoryEnvironment.PRODUCTION
            if scenario == "default"
            else KrakenHistoryEnvironment.DEMO
        )
        assert credential.key == _KEY and credential.secret == _SECRET
        assert _SECRET not in repr(credential) and _KEY not in repr(credential)
        if scenario == "denied":
            raise HistoryAccessDeniedError(_SECRET)
        return _reading(real, status)

    reader = AsyncMock(side_effect=scoped_read)
    monkeypatch.setattr(fees, "read_round_funding", reader)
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
    assert _SECRET not in result.output + repr(result.exception)
    if bound:
        assert resolver_read.await_args is not None
        assert resolver_read.await_args.kwargs["wallet_public_id"] == _WALLET
        assert resolver_read.await_args.kwargs["exchange"] == "kraken_futures"
    else:
        resolver_read.assert_not_awaited()
    if status in {"wallet_credential_unavailable", "missing_account_binding"}:
        reader.assert_not_awaited()
    else:
        reader.assert_awaited_once()


def test_round_fee_cli_keeps_real_fee_unknown_after_a_lost_close(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the known opening estimate when a later empty close confirms a flat account.

    Given: A bound round with an accepted opening, a missing first close and an empty retry.
    When: The operator requests the fee after the keeper records the round as finished.
    Then: The CLI estimates only the opening and skips credential and history lookups.

    Args:
        repository: Isolated wallet journal.
        monkeypatch: Installs the synthetic credential and records any private history read.
    """
    scope = KeeperScope(_WALLET, "live", "ETH-USD-PERP")
    opening = KeeperOrder(scope, _AT.date(), 8, "open", 1)
    retry = KeeperOrder(scope, _AT.date(), 8, "close", 2)
    retried_at = _AT + timedelta(minutes=2)
    finished_at = retried_at + timedelta(minutes=1)
    size = Decimal("0.04")
    price = Decimal("2000")
    records = [
        KeeperRecord(opening, SENT, TradeSideEnum.BUY, size, _AT, price, ends_at=retried_at),
        KeeperRecord(opening, ACCEPTED, TradeSideEnum.BUY, size, _AT, price),
        KeeperRecord(retry, SENT, TradeSideEnum.SELL, size, retried_at, price),
        KeeperRecord(retry, EMPTY, TradeSideEnum.SELL, Decimal(0), retried_at),
        KeeperRecord(opening, FINISHED, TradeSideEnum.BUY, Decimal(0), finished_at),
    ]
    asyncio.run(store_records(repository, records))
    asyncio.run(_bind_round(repository, opening))
    resolver_read = _install_wallet_credential(repository, monkeypatch, "demo")
    reader = AsyncMock(return_value=_reading(Decimal("0.04"), ""))
    monkeypatch.setattr(fees, "read_round_funding", reader)

    result = CliRunner().invoke(
        app, [*_ARGS, "--instrument", "ETH-USD-PERP", "--round-number", "8"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "estimated_fee_usd": "0.040000",
        "real_fee_usd": None,
        "real_fee_status": "unknown",
    }
    assert not result.stderr
    resolver_read.assert_not_called()
    reader.assert_not_called()


def _install_wallet_credential(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, scenario: str
) -> AsyncMock:
    """Give the actual resolver an encrypted invented row or a missing credential."""
    encryption = SettingsEncryptionService("invented master password for keeper history")
    monkeypatch.setattr(credentials, "get_encryption_service", lambda: encryption)
    envelope = {"api_key": _KEY, "api_secret": _SECRET, "environment": "demo"}
    omitted = {"no-key": "api_key", "no-secret": "api_secret", "default": "environment"}
    envelope.pop(omitted.get(scenario, ""), None)
    if scenario == "invalid-environment":
        envelope["environment"] = _SECRET
    row = {
        "public_id": "12345678-1000-4000-8000-000000000006",
        "wallet_public_id": _WALLET,
        "exchange": "kraken_futures",
        "credential_type": "api_key_secret",
        "timestamp": _AT,
        "encrypted_payload": encryption.encrypt(json.dumps(envelope)),
    }
    selected = AsyncMock(return_value=None if scenario == "no-row" else row)
    monkeypatch.setattr(repository, "get_active_credential", selected)
    return selected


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


def test_round_fee_cli_hides_exception_details(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Keep unexpected database errors free of private payloads.

    Given: A database error containing an invented private identifier.
    When: The operator runs the fee command.
    Then: The CLI describes only the error class.

    Args:
        monkeypatch: Installs the failing database read.
        caplog: Captures logging during the call.
    """
    broken = AsyncMock(side_effect=RuntimeError(_SECRET))
    monkeypatch.setattr(futures_keeper, "_round_fee_report", broken)
    result = CliRunner().invoke(app, [*_ARGS, "--instrument", "ETH-USD-PERP"])
    assert result.exit_code != 0
    assert "RuntimeError" in result.stderr
    assert _SECRET not in result.output + repr(result.exception) + caplog.text
