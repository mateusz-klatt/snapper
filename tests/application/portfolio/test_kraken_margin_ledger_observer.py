"""Tests for Kraken margin-ledger observation without verdict changes."""

import asyncio
import json
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from unittest.mock import patch

import pytest
from ccxt import BadRequest
from ccxt import NetworkError
from ccxt import RequestTimeout

from snapper.application.portfolio import reconciliation_dispatch
from snapper.application.portfolio.kraken_margin_ledger import LedgerBoundaryMark
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerObservationRequest
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerRepository
from snapper.application.portfolio.kraken_margin_ledger import earliest_margin_ledger_pass
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.reconciliation_dispatch import SpotReplayBoundaryCapture
from snapper.config.credentials import CredentialVersion
from snapper.core.types import ExchangeEnum
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationMethodConfigRow
from snapper.data.venue_ledger_store import VenueLedgerCursorRecord
from snapper.data.venue_ledger_store import VenueLedgerCursorWrite
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativeResume
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.data.venue_ledger_store import VenueLedgerPostingChangedError
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import OpenPositionSnapshot
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from tests.application.portfolio.test_reconciliation_dispatch import _NOW as _DISPATCH_NOW
from tests.application.portfolio.test_reconciliation_dispatch import _account
from tests.application.portfolio.test_reconciliation_dispatch import _config
from tests.application.portfolio.test_reconciliation_dispatch import _evaluation
from tests.application.portfolio.test_reconciliation_dispatch import _repository

_PASS = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)
_BOUNDARY_AT = _PASS - timedelta(seconds=90)
_END = ledger_unix_second(_PASS) - 60
_START = ledger_unix_second(_BOUNDARY_AT)
_WALLET = "00000000-0000-7000-8000-000000000101"
_SESSION = "00000000-0000-7000-8000-000000000201"
_OBSERVATION = "00000000-0000-7000-8000-000000000301"
_ACCOUNT = "AA00 0000 0000 0001"
_CREDENTIAL = CredentialVersion(
    public_id="00000000-0000-7000-8000-000000000401",
    wallet_public_id=_WALLET,
    exchange="kraken",
    credential_type="api_key_secret",
    timestamp=_BOUNDARY_AT,
)
_SCOPE = VenueLedgerNativeScope(_ACCOUNT, _CREDENTIAL.public_id, _CREDENTIAL.timestamp)
_MARK = LedgerBoundaryMark(
    as_of=_BOUNDARY_AT,
    source_watermark=4,
    session_id=_SESSION,
    sequence_id=7,
)


class _LedgerExecutor(ExchangeExecutorService[KrakenExchangeClient]):
    """Executor stub for margin-ledger observation tests."""

    def _create_exchange_client(self) -> KrakenExchangeClient:
        """Return an uninitialized client.

        Returns:
            A client shell that tests replace before use.
        """
        return KrakenExchangeClient.__new__(KrakenExchangeClient)

    def _get_exchange_name(self) -> str:
        """Return the live Kraken venue name.

        Returns:
            The Kraken exchange identifier.
        """
        return "kraken"


class _Repo:
    """In-memory method config and ledger cursor."""

    def __init__(self, method: str | None) -> None:
        self.method = method
        self.cursor: VenueLedgerCursorRecord | None = None
        self.commits: list[tuple[tuple[VenueLedgerInsertRow, ...], VenueLedgerCursorWrite]] = []

    async def get_active_portfolio_reconciliation_method_config(
        self,
        wallet_public_id: str,
        exchange: str,
        mode: str,
    ) -> PortfolioReconciliationMethodConfigRow | None:
        """Return the configured method, or none when the test leaves it unset."""
        if self.method is None:
            return None
        return {
            "wallet_public_id": wallet_public_id,
            "exchange": exchange,
            "mode": mode,
            "method": self.method,
            "classified_after_observation_id": None,
            "public_id": _OBSERVATION,
            "timestamp": _PASS,
            "session_id": _SESSION,
            "sequence_id": 1,
        }

    async def get_venue_ledger_cursor(
        self,
        wallet_public_id: str,
        exchange: str,
        mode: str,
    ) -> VenueLedgerCursorRecord | None:
        """Return the cursor saved by the previous commit."""
        del wallet_public_id, exchange, mode
        return self.cursor

    async def commit_venue_ledger_pass(
        self,
        entries: Sequence[VenueLedgerInsertRow],
        cursor: VenueLedgerCursorWrite,
    ) -> int:
        """Remember the pass and expose it as the next stored cursor."""
        self.commits.append((tuple(entries), cursor))
        window = _receipt(cursor)
        native_resume = None
        if cursor.evidence_status is not None:
            native_resume = VenueLedgerNativeResume(
                scope=window.scope,
                logical_start_second=window.logical_start_second,
                start_second=window.start_second,
                end_second=window.end_second,
                next_token=window.next_token,
                seen_tokens=window.seen_tokens,
            )
        self.cursor = VenueLedgerCursorRecord(
            wallet_public_id=cursor.wallet_public_id,
            exchange=cursor.exchange,
            mode=cursor.mode,
            cursor_second=cursor.cursor_second,
            cursor_ids=cursor.cursor_ids,
            window_start=cursor.window_start,
            window_end=cursor.window_end,
            next_ofs=cursor.next_ofs,
            expected_count=cursor.expected_count,
            window_cursor_second=cursor.window_cursor_second,
            window_cursor_ids=cursor.window_cursor_ids,
            boundary_as_of=cursor.boundary_as_of,
            boundary_watermark=cursor.boundary_watermark,
            boundary_session_id=cursor.boundary_session_id,
            boundary_sequence_id=cursor.boundary_sequence_id,
            evidence_status=cursor.evidence_status,
            reported_count=cursor.reported_count,
            ingested_count=cursor.ingested_count,
            pass_started_at=cursor.pass_started_at,
            observed_at=cursor.observed_at,
            observation_id=cursor.observation_id,
            trade_balance_json=cursor.trade_balance_json,
            trade_balance_observed_at=cursor.trade_balance_observed_at,
            api_points_used=cursor.api_points_used,
            native_scope=window.scope,
            native_resume=native_resume,
        )
        return len(entries)


class _Reader:
    """Ledger reader double bound to one object, like the executor's client."""

    def __init__(
        self,
        pages: list[KrakenLedgerCursorPage] | None = None,
        *,
        account_id: str = _ACCOUNT,
        balance_error: Exception | None = None,
        ledger_error: Exception | None = None,
    ) -> None:
        self.pages = [] if pages is None else pages
        self.account_id = account_id
        self.identity_error: Exception | None = None
        self.balance_error = balance_error
        self.ledger_error = ledger_error
        self.calls: list[tuple[int, int, str | None]] = []
        self.identity_calls = 0
        self.balance_calls = 0

    async def read_wallet_account_id(self, *, queue: bool = True) -> str:
        """Return the wallet identity bound to this client."""
        assert not queue
        self.identity_calls += 1
        if self.identity_error is not None:
            raise self.identity_error
        return self.account_id

    async def read_trade_balance(self) -> KrakenTradeBalance:
        """Count the call, then return evidence or the configured failure."""
        self.balance_calls += 1
        if self.balance_error is not None:
            raise self.balance_error
        return KrakenTradeBalance(eb="1", tb="1", m="0", n="1", c="0", v="0", ml="2")

    async def read_venue_ledger_cursor_page(
        self,
        start: int,
        end: int,
        cursor: str | None = None,
    ) -> KrakenLedgerCursorPage:
        """Record the frozen wire window and token before returning a native page."""
        self.calls.append((start, end, cursor))
        if self.ledger_error is not None:
            raise self.ledger_error
        if not self.pages:
            raise AssertionError("unexpected ledger page")
        return self.pages.pop(0)


class _BusySecondPageReader(_Reader):
    """Raise the client's atomic busy error on the second page invocation."""

    async def read_venue_ledger_cursor_page(
        self,
        start: int,
        end: int,
        cursor: str | None = None,
    ) -> KrakenLedgerCursorPage:
        """Return one page, then emulate an atomic lock-contention skip."""
        if self.calls:
            self.calls.append((start, end, cursor))
            raise PrivateRestBusyError("busy")
        return await super().read_venue_ledger_cursor_page(start, end, cursor)


def _executor() -> _LedgerExecutor:
    """Build an executor whose repository satisfies the observer's type gate."""
    with patch.object(
        base_module, "get_settings", return_value=MagicMock(db_url="sqlite:///:memory:")
    ):
        executor = _LedgerExecutor()
    executor.running = True
    executor.wallet_public_id = "wallet-1"
    executor._credential_version = replace(_CREDENTIAL, wallet_public_id="wallet-1")
    executor.repository = MagicMock(spec=SQLAlchemyRepository)
    executor.repository.record_venue_account_snapshot = AsyncMock(return_value=1)
    executor.repository.get_spot_execution_watermark = AsyncMock(
        return_value=(0, datetime(2026, 7, 14, 9, 59, tzinfo=UTC))
    )
    return executor


def _bare_kraken() -> KrakenExchangeClient:
    """Return a Kraken client that skips balance, position, and history reads."""
    client = KrakenExchangeClient.__new__(KrakenExchangeClient)
    client.balance_capability = CapabilityStatus.UNSUPPORTED
    client.position_capability = CapabilityStatus.NOT_APPLICABLE
    client.position_observation_capability = CapabilityStatus.NOT_APPLICABLE
    client.account_history_capability = CapabilityStatus.UNSUPPORTED
    client._private_rest_lock = asyncio.Lock()
    client._private_rest_waiters = 0
    return client


def _entry(ledger_id: str, second: int) -> KrakenLedgerEntry:
    """Return one posting inside a caller-chosen second."""
    return KrakenLedgerEntry(
        venue_ledger_id=ledger_id,
        refid="R",
        ledger_time=str(second),
        ledger_second=second,
        ledger_type="margin",
        subtype="",
        aclass="currency",
        asset="ZEUR",
        amount="1.0000",
        fee="0.0000",
        balance="1.0000",
    )


def _preset(
    *,
    second: int | None = None,
    ids: tuple[str, ...] = (),
    status: str | None = None,
) -> VenueLedgerCursorRecord:
    """Return a stored cursor that already recorded the test boundary."""
    return VenueLedgerCursorRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        cursor_second=second,
        cursor_ids=ids,
        window_start=None,
        window_end=None,
        next_ofs=None,
        expected_count=None,
        window_cursor_second=None,
        window_cursor_ids=None,
        boundary_as_of=_BOUNDARY_AT,
        boundary_watermark=4,
        boundary_session_id=_SESSION,
        boundary_sequence_id=7,
        evidence_status=status,
        reported_count=None,
        ingested_count=0,
        pass_started_at=_PASS,
        observed_at=_PASS,
        observation_id=_OBSERVATION,
        trade_balance_json=None,
        trade_balance_observed_at=None,
        api_points_used=0,
    )


def _page(*entries: KrakenLedgerEntry, cursor: str | None = None) -> KrakenLedgerCursorPage:
    """Return one page whose continuation is indicated only by its opaque token."""
    return KrakenLedgerCursorPage(entries=entries, next_cursor=cursor)


def _receipt(stored: VenueLedgerCursorWrite) -> VenueLedgerNativeWindowRead:
    """Require the observer to use the native receipt format."""
    assert isinstance(stored.window_read, VenueLedgerNativeWindowRead)
    return stored.window_read


async def _observe(
    repo: _Repo,
    reader: _Reader,
    *,
    paused: bool | Callable[[], bool] = False,
    started: datetime = _PASS,
    request: MarginLedgerObservationRequest | None = None,
) -> VenueLedgerCursorWrite | None:
    """Run one observation and return the cursor write when one was stored."""
    before = len(repo.commits)
    result = await run_kraken_margin_ledger_observation(
        request
        or replace(
            _request(repo, reader),
            pass_started_at=started,
            paused=paused if isinstance(paused, bool) else False,
            pause_check=paused if callable(paused) else None,
        )
    )
    if len(repo.commits) == before:
        assert result is None
        return None
    stored = repo.commits[-1][1]
    window = _receipt(stored)
    assert result is not None
    assert result == MarginLedgerPass(
        observation_id=stored.observation_id,
        scope=window.scope,
        window_end_second=window.end_second,
        evidence_status=stored.evidence_status,
        pass_started_at=stored.pass_started_at,
        observed_at=window.completed_at,
    )
    assert result.observed_at == stored.observed_at
    return stored


def _request(repo: MarginLedgerRepository, reader: _Reader) -> MarginLedgerObservationRequest:
    """Provide one live Kraken request with the executor's loaded credential."""
    return MarginLedgerObservationRequest(
        repository=repo,
        client=reader,
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        boundary=_MARK,
        pass_started_at=_PASS,
        paused=False,
        credential_revision=_CREDENTIAL,
    )


@pytest.mark.asyncio
async def test_observe_once_uses_the_executor_kraken_client() -> None:
    """The account observer passes its own Kraken client to ledger observation.

    Given a live executor whose exchange client is an existing Kraken instance,
    When the account observer completes one cycle,
    Then ledger observation receives that same instance and does not construct
        another Kraken client.
    """
    executor = _executor()
    client = _bare_kraken()
    executor.exchange_client = client
    with (
        patch.object(KrakenExchangeClient, "__init__", side_effect=AssertionError("second client")),
        patch.object(base_module, "run_kraken_margin_ledger_observation", new=AsyncMock()) as run,
    ):
        await executor._observe_account_once()
    run.assert_awaited_once()
    assert run.await_args is not None
    request = cast(MarginLedgerObservationRequest, run.await_args.args[0])
    assert request.client is client
    assert request.wallet_public_id == "wallet-1"
    assert request.exchange == "kraken"
    assert request.mode == "live"
    assert request.credential_revision == executor.loaded_credential_revision()
    cast(MagicMock, executor.repository).record_venue_account_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_observe_once_keeps_the_snapshot_when_ledger_observation_fails() -> None:
    """A ledger failure does not discard the account snapshot.

    Given a Kraken client whose ledger observation raises,
    When the account observer runs,
    Then the snapshot is still recorded and the exception does not escape.
    """
    executor = _executor()
    executor.exchange_client = _bare_kraken()
    with (
        patch.object(
            base_module,
            "run_kraken_margin_ledger_observation",
            new=AsyncMock(side_effect=RuntimeError("private response")),
        ),
        patch.object(base_module.logger, "warning") as warning,
    ):
        await executor._observe_account_once()
    cast(MagicMock, executor.repository).record_venue_account_snapshot.assert_awaited_once()
    warning.assert_called_once_with(
        "[{}] kraken margin ledger observation failed: {}", "kraken", "RuntimeError"
    )


@pytest.mark.asyncio
async def test_margin_ledger_observer_skips_paper_and_non_kraken_clients() -> None:
    """Ledger observation runs only for the live Kraken client.

    Given a paper executor and a non-Kraken client,
    When each account cycle reaches the ledger hook,
    Then neither invokes ledger observation.
    """
    executor = _executor()
    with patch.object(base_module, "run_kraken_margin_ledger_observation", new=AsyncMock()) as run:
        with patch.object(executor, "_get_exchange_name", return_value=ExchangeEnum.PAPER):
            await executor._observe_kraken_margin_ledger(
                executor.repository,
                _bare_kraken(),
                None,
                _PASS,
            )
        await executor._observe_kraken_margin_ledger(
            executor.repository,
            MagicMock(),
            None,
            _PASS,
        )
    run.assert_not_awaited()


@pytest.mark.asyncio
async def test_margin_ledger_yields_to_commands_and_waits_for_transient_rest_contention() -> None:
    """Only orders and shutdown interrupt the observer's use of the shared key.

    Given a resting pending order, an in-flight submit, an idle client, and a busy client,
    When the ledger hook builds each request,
    Then the submit veto survives its completion while the busy key can recover.
    """
    executor = _executor()
    client = _bare_kraken()
    with (
        patch.object(base_module, "run_kraken_margin_ledger_observation", return_value=None) as run,
        patch.object(base_module.logger, "info") as info,
    ):
        executor.pending_orders["cid"] = cast(PendingOrderState, object())
        await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
        info.assert_called_with(
            "[{}] kraken margin ledger skipped: no eligible window or data", "kraken"
        )
        executor.pending_orders.clear()
        executor._order_inflight_started = 1.0
        await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
        info.assert_called_with(
            "[{}] kraken margin ledger interrupted by order or shutdown", "kraken"
        )
        executor._order_inflight_started = None
        await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
        async with client._private_rest_lock:
            await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
            assert run.await_args is not None
            check = cast(MarginLedgerObservationRequest, run.await_args.args[0]).pause_check
            assert check is not None and not check()
    requests = [cast(MarginLedgerObservationRequest, call.args[0]) for call in run.await_args_list]
    assert [request.paused for request in requests] == [False, True, False, False]
    assert requests[1].pause_check is not None and requests[1].pause_check()
    assert not check()
    executor.running = False
    assert check()


@pytest.mark.asyncio
async def test_margin_guard_remembers_orders_completed_between_reads() -> None:
    """Preserve the order veto across a completed command.

    Given a settings message followed by an order command on the same socket,
    When the executor dispatches both before the observer resumes,
    Then only the order invalidates the pass and the next pass starts clear.
    """
    executor = _executor()
    before = executor._margin_order_guard()
    inside: list[Callable[[], bool]] = []
    after: list[bool] = []

    async def receive() -> tuple[str, bytes]:
        """Check the previous message after the listener has returned to the socket."""
        after.append(before())
        if len(after) == 1:
            return "system.settings", b"{}"
        if len(after) == 2:
            return "orders.commands.kraken.BTC-USD.submit", b"{}"
        raise asyncio.CancelledError

    async def dispatch(*_: str) -> None:
        """Sample a new guard while the listener's watchdog is active."""
        inside.append(executor._margin_order_guard())

    subscriber = MagicMock()
    subscriber.recv_multipart = AsyncMock(side_effect=receive)
    subscriber.has_pending.return_value = False
    executor.subscriber = subscriber
    with (
        patch.object(executor, "_route_message", side_effect=dispatch),
        patch.object(
            base_module, "parse_message", return_value=MagicMock(session_id=_SESSION, sequence_id=1)
        ),
        pytest.raises(asyncio.CancelledError),
    ):
        await executor._order_handler()
    assert after == [False, False, True]
    assert executor._order_generation == 1
    assert executor._order_inflight_started is None
    assert before() and inside[1]()
    assert not executor._margin_order_guard()()


@pytest.mark.asyncio
async def test_margin_hook_selects_bounded_reads_for_one_ledger_pass() -> None:
    """Keep the deadline policy local to the account observer.

    Given a stored replay floor and an existing Kraken client,
    When the observer drains a terminal page,
    Then it uses the bounded account route and restores the ordinary route afterwards.
    """
    executor = _executor()
    executor.wallet_public_id = _WALLET
    executor._credential_version = _CREDENTIAL
    repo = cast(MagicMock, executor.repository)
    repo.get_active_portfolio_reconciliation_method_config.return_value = _config(
        "margin_ledger_replay"
    )
    repo.get_venue_ledger_cursor.return_value = _preset()
    client = _bare_kraken()
    client._wallet_account_id = _ACCOUNT
    with (
        patch.object(client, "read_cut_account_id", return_value=_ACCOUNT) as identity,
        patch.object(
            client, "read_cut_trade_balance", side_effect=_Reader().read_trade_balance
        ) as trade,
        patch.object(client, "read_venue_ledger_cursor_page", return_value=_page()) as page,
    ):
        await executor._observe_kraken_margin_ledger(repo, client, None, _PASS)
        assert await client.read_wallet_account_id(queue=False) == _ACCOUNT
    identity.assert_awaited_once()
    trade.assert_awaited_once()
    page.assert_awaited_once_with(_START - 1, _END, None)
    repo.commit_venue_ledger_pass.assert_awaited_once()
    cursor = cast(VenueLedgerCursorWrite, repo.commit_venue_ledger_pass.await_args.args[1])
    assert cursor.pass_started_at == _PASS
    assert _receipt(cursor).scope == _SCOPE


@pytest.mark.asyncio
async def test_margin_hook_bounds_waits_and_propagates_cancellation() -> None:
    """Distinguish a local time budget from an external shutdown.

    Given a blocked observer and a separate caller cancellation,
    When the pass deadline expires or the caller cancels,
    Then only the deadline becomes a warning and neither pass retries.
    """

    async def wait_for_key(_: MarginLedgerObservationRequest) -> None:
        """Block during contention until the deadline cancels this invocation."""
        await asyncio.Event().wait()

    executor = _executor()
    client = _bare_kraken()
    client._wallet_account_id = _ACCOUNT
    with (
        patch.object(base_module, "_MARGIN_LEDGER_OBSERVE_TIMEOUT_S", 0),
        patch.object(
            base_module, "run_kraken_margin_ledger_observation", side_effect=wait_for_key
        ) as run,
        patch.object(base_module.logger, "warning") as warning,
        patch.object(client, "read_cut_account_id") as bounded,
    ):
        await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
        assert await client.read_wallet_account_id(queue=False) == _ACCOUNT
        run.side_effect = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError):
            await executor._observe_kraken_margin_ledger(executor.repository, client, None, _PASS)
        assert await client.read_wallet_account_id(queue=False) == _ACCOUNT
    assert run.await_count == 2
    warning.assert_called_once_with("[{}] kraken margin ledger observation timed out", "kraken")
    bounded.assert_not_awaited()


@pytest.mark.asyncio
async def test_margin_ledger_hook_copies_the_reconciliation_boundary() -> None:
    """The ledger floor is the reconciliation boundary from this cycle.

    Given one captured boundary and one absent capture,
    When the ledger hook runs,
    Then the request carries that boundary's as-of, watermark, session, and sequence,
        or no boundary when the capture is absent.
    """
    executor = _executor()
    captured = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)
    boundary = SpotReplayBoundaryCapture(
        wallet_public_id="wallet-1",
        exchange="kraken",
        mode="live",
        session_id="session-1",
        sequence_id=7,
        source_watermark=4,
        as_of=captured - timedelta(seconds=4),
        watermark_captured_at=captured - timedelta(seconds=3),
        request_started_at=captured - timedelta(seconds=2),
        request_completed_at=captured - timedelta(seconds=1),
        watermark_after=4,
        watermark_after_captured_at=captured,
        watermark_unchanged=True,
    )
    with patch.object(base_module, "run_kraken_margin_ledger_observation", new=AsyncMock()) as run:
        await executor._observe_kraken_margin_ledger(
            executor.repository,
            _bare_kraken(),
            boundary,
            _PASS,
        )
        await executor._observe_kraken_margin_ledger(
            executor.repository,
            _bare_kraken(),
            None,
            _PASS,
        )
    copied = cast(MarginLedgerObservationRequest, run.await_args_list[0].args[0]).boundary
    assert copied is not None
    assert copied.as_of == boundary.as_of
    assert copied.source_watermark == 4
    assert copied.session_id == "session-1"
    assert copied.sequence_id == 7
    assert cast(MarginLedgerObservationRequest, run.await_args_list[1].args[0]).boundary is None


def test_position_evidence_is_serialized_only_when_present() -> None:
    """Kraken evidence fields stay out of snapshots that do not have them.

    Given one position with vol_closed, fee, and rollovertm and one without,
    When open positions are serialized,
    Then only the populated snapshot contains those keys.
    """
    observed_at = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)
    present = OpenPositionSnapshot(
        symbol="BTC-EUR",
        side=OrderSideEnum.SELL,
        size=0.01,
        entry_price=50000.0,
        mark_price=51000.0,
        unrealized_pnl=-10.0,
        unrealized_funding=0.0,
        timestamp=observed_at,
        vol_closed=0.0,
        fee="0.13000",
        rollovertm="1785585600",
    )
    absent = OpenPositionSnapshot(
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        size=1.0,
        entry_price=100.0,
        mark_price=110.0,
        unrealized_pnl=10.0,
        unrealized_funding=0.0,
        timestamp=observed_at,
    )
    parsed = cast(
        list[dict[str, object]],
        json.loads(ExchangeExecutorService._serialize_open_positions([present, absent])),
    )
    assert parsed[0]["vol_closed"] == 0.0
    assert parsed[0]["fee"] == "0.13000"
    assert parsed[0]["rollovertm"] == "1785585600"
    assert "vol_closed" not in parsed[1]
    assert "fee" not in parsed[1]
    assert "rollovertm" not in parsed[1]


@pytest.mark.parametrize("microsecond", [0, 999999])
async def test_next_settled_window_reaches_past_capture(microsecond: int) -> None:
    """Keep the capture inside the ledger window after whole-second rounding.

    Given: An account capture ending at either edge of a second.
    When: A fresh ledger pass starts at the proposed time.
    Then: The receipt covers the next whole second and names that exact pass.
    """
    completed = _PASS.replace(microsecond=microsecond)
    started = earliest_margin_ledger_pass(completed)
    assert started == completed + timedelta(seconds=61)
    repo = _Repo("margin_ledger_replay")
    reader = _Reader([_page()])
    result = await run_kraken_margin_ledger_observation(
        replace(_request(repo, reader), pass_started_at=started)
    )
    assert result is not None
    assert result.pass_started_at == started
    assert result.evidence_status is None
    assert result.window_end_second == ledger_unix_second(completed) + 1
    assert reader.calls == [(_START - 1, result.window_end_second, None)]


async def test_failed_ledger_commit_never_returns_a_receipt() -> None:
    """Propagate a failed commit without repeating the ledger read.

    Given: A complete ledger page whose cursor has just become stale.
    When: The store rejects the receipt.
    Then: The caller receives the write error and the observer makes no second read.
    """
    repo = _Repo("margin_ledger_replay")
    reader = _Reader([_page()])
    with (
        patch.object(repo, "commit_venue_ledger_pass", side_effect=ValueError("Stale cursor")),
        pytest.raises(ValueError, match="Stale cursor"),
    ):
        await run_kraken_margin_ledger_observation(_request(repo, reader))
    assert reader.calls == [(_START - 1, _END, None)]
    assert repo.commits == []


@pytest.mark.asyncio
async def test_observation_runs_only_for_margin_ledger_replay() -> None:
    """Spot and unclassified accounts do not call Kraken.

    Given a spot method and an account with no method,
    When each observation pass runs,
    Then neither reads TradeBalance or Ledgers.
    """
    spot = _Reader()
    await _observe(_Repo("spot_execution_replay"), spot)
    missing = _Reader()
    await _observe(_Repo(None), missing)
    assert spot.balance_calls == 0
    assert spot.calls == []
    assert missing.balance_calls == 0
    assert missing.calls == []


@pytest.mark.asyncio
async def test_paused_or_unbounded_passes_do_not_call_kraken() -> None:
    """Pause, a missing boundary, and a future covered window suppress ledger reads.

    Given an operator pause, absent boundary, or future reconciliation or coverage time,
    When the next observation is requested,
    Then no TradeBalance or Ledgers call is made and no receipt is written.
    """
    reader = _Reader()
    repo = _Repo("margin_ledger_replay")
    request = _request(repo, reader)
    await run_kraken_margin_ledger_observation(replace(request, paused=True))
    await run_kraken_margin_ledger_observation(replace(request, boundary=None))
    await run_kraken_margin_ledger_observation(
        replace(request, pass_started_at=_BOUNDARY_AT + timedelta(seconds=59))
    )
    assert reader.identity_calls == 0
    repo.cursor = replace(_preset(second=_END + 5), native_scope=_SCOPE)
    await run_kraken_margin_ledger_observation(request)
    assert reader.balance_calls == 0
    assert reader.calls == []
    assert repo.commits == []


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_resume_waits_until_its_frozen_end_is_settled(legacy: bool) -> None:
    """Defer a pending window until the stability cutoff reaches its frozen end.

    Given: A stored frozen end one second after the current stability cutoff.
    When: The observer runs now and again just as the interval becomes eligible.
    Then: The first run makes no private call and the next preserves the exact bounds.
    """
    repo = _Repo("margin_ledger_replay")
    token = None if legacy else "resume"
    pending = _preset(status="ledger_backlog")
    frozen_end = _END + 1
    if legacy:
        repo.cursor = replace(pending, window_start=_START, window_end=frozen_end, next_ofs=50)
    else:
        resume = VenueLedgerNativeResume(_SCOPE, _START, _START - 1, frozen_end, token, ("resume",))
        repo.cursor = replace(pending, native_scope=_SCOPE, native_resume=resume)
    reader = _Reader([_page()])
    assert await _observe(repo, reader) is None
    assert reader.identity_calls == reader.balance_calls == 0
    assert reader.calls == []
    stored = await _observe(repo, reader, started=_PASS + timedelta(seconds=1))
    assert stored is not None
    assert stored.cursor_second == frozen_end
    assert reader.calls == [(_START - 1, frozen_end, token)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "revision",
    [
        None,
        replace(_CREDENTIAL, wallet_public_id="another-wallet"),
        replace(_CREDENTIAL, exchange="kraken_futures"),
    ],
)
async def test_invalid_credential_scope_skips_private_reads(
    revision: CredentialVersion | None,
) -> None:
    """The observer cannot attach ledger evidence to missing or unrelated credentials.

    Given a request with an absent credential or one for a different wallet or venue,
    When the margin observer evaluates the request,
    Then it makes no private call and writes no receipt.
    """
    reader = _Reader()
    repo = _Repo("margin_ledger_replay")
    request = replace(_request(repo, reader), credential_revision=revision)
    await run_kraken_margin_ledger_observation(request)
    assert reader.identity_calls == 0
    assert reader.balance_calls == 0
    assert reader.calls == []
    assert repo.commits == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [PrivateRestBusyError("busy"), CircuitBreakerOpenError("open"), ValueError("invalid")]
)
async def test_identity_read_failure_skips_balance_and_ledger(error: Exception) -> None:
    """Without a venue identity the observer cannot write scope-bound evidence.

    Given an account identity call that fails before returning a venue account,
    When the observer attempts to establish the request scope,
    Then it stops before TradeBalance, Ledgers, or persistence.
    """
    reader = _Reader()
    reader.identity_error = error
    repo = _Repo("margin_ledger_replay")
    assert await _observe(repo, reader) is None
    assert reader.identity_calls == 1
    assert reader.balance_calls == 0
    assert reader.calls == []
    assert repo.commits == []


@pytest.mark.asyncio
async def test_empty_identity_skips_balance_and_ledger() -> None:
    """Whitespace cannot become the account key for persisted evidence.

    Given an identity response containing only whitespace,
    When the observer attempts to establish the account scope,
    Then it makes no balance or ledger call and does not persist evidence.
    """
    reader = _Reader(account_id=" ")
    repo = _Repo("margin_ledger_replay")
    assert await _observe(repo, reader) is None
    assert reader.identity_calls == 1
    assert reader.balance_calls == 0
    assert reader.calls == []


@pytest.mark.asyncio
async def test_new_command_activity_while_loading_cursor_skips_identity() -> None:
    """Recheck order activity after repository awaits.

    Given an order starts while the observer awaits the saved cursor,
    When the observer reaches its first private request,
    Then it rechecks for trading activity and skips the identity call.
    """
    reader = _Reader()
    repo = _Repo("margin_ledger_replay")
    with patch.object(repo, "get_venue_ledger_cursor", new=AsyncMock(return_value=None)) as load:

        def paused() -> bool:
            """Start pausing once the observer has loaded the cursor."""
            return bool(load.await_count)

        assert await _observe(repo, reader, paused=paused) is None
    load.assert_awaited_once()
    assert reader.identity_calls == 0
    assert reader.balance_calls == 0
    assert reader.calls == []


@pytest.mark.asyncio
async def test_native_scope_without_a_covered_second_starts_at_the_boundary() -> None:
    """A scope witness alone does not let the observer skip part of a scan.

    Given a stored native account scope with no confirmed second or continuation,
    When the observer starts a new native walk,
    Then the request begins at the original reconciliation floor.
    """
    reader = _Reader([_page()])
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(_preset(), native_scope=_SCOPE)
    stored = await _observe(repo, reader)
    assert stored is not None
    assert reader.calls == [(_START - 1, _END, None)]
    assert stored.cursor_second == _END


@pytest.mark.asyncio
async def test_permission_missing_is_stored_and_not_retried() -> None:
    """A missing ledger permission disables automatic retries on the same revision.

    Given a Ledgers permission denial for a loaded Kraken credential revision,
    When the observer records the denial and is invoked again with that revision,
    Then the later pass does not read TradeBalance or Ledgers.
    """
    reader = _Reader(ledger_error=KrakenLedgerPermissionMissingError("EAPI:Invalid permissions"))
    repo = _Repo("margin_ledger_replay")
    first = await _observe(repo, reader)
    assert first is not None
    assert first.evidence_status == "ledger_permission_missing"
    assert first.cursor_second is None
    assert len(reader.calls) == 1
    assert await _observe(repo, reader, started=_PASS + timedelta(days=7)) is None
    assert reader.balance_calls == 1
    assert len(reader.calls) == 1
    assert len(repo.commits) == 1


@pytest.mark.asyncio
async def test_legacy_permission_latch_skips_without_an_identity_read() -> None:
    """An unscoped legacy permission latch still requires an owner reset.

    Given an existing legacy permission latch without a native account scope,
    When the observer starts another pass,
    Then it skips identity, balance, and ledger reads.
    """
    reader = _Reader()
    repo = _Repo("margin_ledger_replay")
    repo.cursor = _preset(status="ledger_permission_missing")
    assert await _observe(repo, reader) is None
    assert reader.identity_calls == 0
    assert reader.balance_calls == 0
    assert reader.calls == []


@pytest.mark.asyncio
async def test_different_credential_may_read_after_a_native_permission_latch() -> None:
    """An explicitly loaded new revision starts a separate walk after a denial.

    Given a recorded permission denial and a different loaded credential revision,
    When the observer reads the account with the new revision,
    Then it starts a fresh walk without linking the denied attempt as a predecessor.
    """
    blocked = _Reader(ledger_error=KrakenLedgerPermissionMissingError("denied"))
    repo = _Repo("margin_ledger_replay")
    first = await _observe(repo, blocked)
    assert first is not None
    reader = _Reader([_page()])
    revision = replace(_CREDENTIAL, timestamp=_CREDENTIAL.timestamp + timedelta(seconds=1))
    request = replace(_request(repo, reader), credential_revision=revision)
    result = await _observe(repo, reader, request=request)
    assert result is not None
    assert result.evidence_status is None
    assert _receipt(result).scope.credential_timestamp == revision.timestamp
    assert _receipt(result).previous_observation_id is None
    assert _receipt(result).expected_previous_observation_id == first.observation_id


@pytest.mark.asyncio
async def test_pass_budget_stops_even_when_short_pages_have_tokens() -> None:
    """Two page requests exhaust the budget even when Kraken returns short pages.

    Given two short pages, both with a continuation token,
    When the observer spends the remainder of its budget,
    Then it saves the exact requests, responses, and next token without claiming coverage.
    """
    reader = _Reader([_page(_entry("A", _END), cursor="opaque A"), _page(cursor="opaque B")])
    stored = await _observe(_Repo("margin_ledger_replay"), reader)
    assert reader.identity_calls == reader.balance_calls == 1
    assert reader.calls == [(_START - 1, _END, None), (_START - 1, _END, "opaque A")]
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.cursor_second is None
    assert stored.api_points_used == 6
    assert stored.boundary_as_of == _BOUNDARY_AT
    assert stored.boundary_session_id == _SESSION
    assert stored.boundary_sequence_id == 7
    assert stored.ingested_count == 0
    assert stored.reported_count is None
    assert stored.window_start is stored.window_end is stored.next_ofs is None
    assert stored.expected_count is stored.window_cursor_second is stored.window_cursor_ids is None
    window = _receipt(stored)
    assert window.scope == _SCOPE
    assert window.logical_start_second == _START
    assert window.resume_token is window.previous_observation_id is None
    assert window.next_token == "opaque B"
    assert set(window.seen_tokens) == {"opaque A", "opaque B"}
    assert [(page.requested_cursor, page.next_cursor) for page in window.pages] == [
        (None, "opaque A"),
        ("opaque A", "opaque B"),
    ]
    assert window.pages[0].entries[0]["venue_ledger_id"] == "A"


@pytest.mark.asyncio
async def test_three_page_window_resumes_in_a_new_observer_instance() -> None:
    """Restart from the saved token and old window rather than skipping to now.

    Given two persisted pages with a third page remaining,
    When a fresh observer requests the final page at a later pass time,
    Then the native bounds are preserved and the terminal receipt links to its predecessor.
    """
    first_repo = _Repo("margin_ledger_replay")
    first_reader = _Reader([_page(cursor="page B"), _page(cursor="page C")])
    first = await _observe(first_repo, first_reader)
    assert first is not None
    assert first.evidence_status == "ledger_backlog"
    resumed_repo = _Repo("margin_ledger_replay")
    resumed_repo.cursor = first_repo.cursor
    resumed_reader = _Reader([_page(_entry("C", _END))])
    second = await _observe(resumed_repo, resumed_reader, started=_PASS + timedelta(minutes=4))
    assert resumed_reader.calls == [(_START - 1, _END, "page C")]
    assert second is not None
    assert second.evidence_status is None
    assert second.cursor_second == _END
    assert second.cursor_ids == ("C",)
    assert second.ingested_count == 1
    window = _receipt(second)
    assert (window.start_second, window.end_second) == (_START - 1, _END)
    assert window.resume_token == "page C"
    assert window.previous_observation_id == window.expected_previous_observation_id
    assert window.previous_observation_id == first.observation_id
    assert window.next_token is None
    assert len(window.pages) == 1
    assert window.pages[0].requested_cursor == "page C"
    assert window.pages[0].next_cursor is None


@pytest.mark.asyncio
@pytest.mark.parametrize("rejected", [False, True])
async def test_invalid_continuation_restarts_the_same_frozen_window(rejected: bool) -> None:
    """A cyclic or rejected token creates a gap and restarts the fixed wire interval.

    Given a continuation that Kraken rejects or returns again in the response,
    When the observer tries that continuation and the next observation runs,
    Then the gap preserves confirmed coverage and starts the same window without a token.
    """
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(_preset(second=_START, ids=("KEEP",)), native_scope=_SCOPE)
    first = await _observe(repo, _BusySecondPageReader([_page(cursor="next")]))
    assert first is not None
    invalid = _Reader(
        [_page(_entry("BAD", _END), cursor="next")],
        ledger_error=BadRequest("invalid cursor") if rejected else None,
    )
    gap = await _observe(repo, invalid, started=_PASS + timedelta(minutes=1))
    assert invalid.calls == [(_START - 1, _END, "next")]
    assert gap is not None
    assert gap.evidence_status == "ledger_cursor_gap"
    assert gap.cursor_second == _START
    assert gap.cursor_ids == ("KEEP",)
    assert gap.ingested_count == 0
    window = _receipt(gap)
    assert window.resume_token == "next"
    assert window.previous_observation_id == first.observation_id
    assert window.next_token is None
    assert window.seen_tokens == ()
    assert [page.next_cursor for page in window.pages] == ([] if rejected else ["next"])
    restarted = _Reader([_page()])
    resumed = await _observe(repo, restarted, started=_PASS + timedelta(minutes=4))
    assert restarted.calls == [(_START - 1, _END, None)]
    assert resumed is not None
    assert _receipt(resumed).previous_observation_id is None
    assert _receipt(resumed).expected_previous_observation_id == gap.observation_id


@pytest.mark.asyncio
async def test_conflict_with_a_stored_posting_preserves_the_prior_coverage() -> None:
    """A posting that conflicts with storage cannot certify a terminal native page.

    Given a partially saved walk whose terminal page cannot be ingested,
    When the repository reports a posting conflict and the gap receipt is written,
    Then the raw page is saved without entries, a continuation, or new coverage.
    """
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(_preset(second=_START, ids=("KEEP",)), native_scope=_SCOPE)
    partial = await _observe(repo, _BusySecondPageReader([_page(cursor="next")]))
    assert partial is not None
    original_commit = repo.commit_venue_ledger_pass
    attempts: list[VenueLedgerCursorWrite] = []

    async def commit(
        entries: Sequence[VenueLedgerInsertRow],
        cursor: VenueLedgerCursorWrite,
    ) -> int:
        """Simulate a rolled-back terminal write before allowing gap evidence."""
        attempts.append(cursor)
        if len(attempts) == 1:
            assert [row["venue_ledger_id"] for row in entries] == ["DIFFERENT"]
            assert cursor.evidence_status is None
            raise VenueLedgerPostingChangedError("conflicting ledger posting")
        return await original_commit(entries, cursor)

    reader = _Reader([_page(_entry("DIFFERENT", _END))])
    with patch.object(repo, "commit_venue_ledger_pass", side_effect=commit):
        gap = await _observe(repo, reader, started=_PASS + timedelta(minutes=1))
    assert len(attempts) == 2
    assert reader.calls == [(_START - 1, _END, "next")]
    assert gap is not None
    assert gap.observation_id == attempts[1].observation_id != attempts[0].observation_id
    assert gap.evidence_status == "ledger_cursor_gap"
    assert gap.cursor_second == _START
    assert gap.cursor_ids == ("KEEP",)
    assert gap.ingested_count == 0
    assert repo.commits[-1][0] == ()
    window = _receipt(gap)
    assert window.resume_token == "next"
    assert window.previous_observation_id == partial.observation_id
    assert window.expected_previous_observation_id == partial.observation_id
    assert window.next_token is None
    assert window.pages[0].entries[0]["venue_ledger_id"] == "DIFFERENT"


async def test_conflicting_native_restart_keeps_confirmed_coverage(tmp_path: Path) -> None:
    """Keep the original coverage until a restarted ledger returns consistent evidence.

    Given: A stored posting from a partial walk whose resumed terminal page contradicts it.
    When: The token is cleared and the same changed posting is returned on a tokenless read.
    Then: Both reads save a gap and only a later consistent terminal page advances coverage.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}")
    await repo.create_all()
    config = _Repo("margin_ledger_replay")
    first = _entry("KEEP", _START)
    original = _entry("SAME-ID", _END)
    changed = replace(original, amount="9.0000")
    other = _entry("NEW", _END - 1)

    async def observe(reader: _Reader, started: datetime = _PASS) -> None:
        """Read Kraken through the scripted client and write through the real repository."""
        await run_kraken_margin_ledger_observation(
            replace(_request(config, reader), repository=repo, pass_started_at=started)
        )

    try:
        with patch.object(
            repo,
            "get_active_portfolio_reconciliation_method_config",
            side_effect=config.get_active_portfolio_reconciliation_method_config,
        ):
            await observe(_Reader([_page(first)]), _BOUNDARY_AT + timedelta(seconds=60))
            await observe(_BusySecondPageReader([_page(original, cursor="continue")]))
            for attempt, token in enumerate(("continue", None), start=1):
                reader = _Reader([_page(changed, other)])
                await observe(reader, _PASS + timedelta(minutes=attempt))
                assert reader.calls == [(_START - 1, _END, token)]
                cursor = await repo.get_venue_ledger_cursor(_WALLET, "kraken", "live")
                assert cursor is not None and cursor.native_resume is not None
                assert cursor.evidence_status == "ledger_cursor_gap"
                assert cursor.native_resume.next_token is None
                assert cursor.cursor_second == _START and cursor.cursor_ids == ("KEEP",)
                async with repo.session() as session:
                    receipt = await session.get(VenueLedgerWindowObservation, cursor.observation_id)
                assert receipt is not None
                raw_page = json.loads(receipt.pages_json)["pages"][0]
                assert raw_page["requested_cursor"] == token
                assert [row["amount_text"] for row in raw_page["entries"]] == ["9.0000", "1.0000"]
                postings = await repo.list_venue_ledger_entries(_WALLET, "kraken", "live")
                assert {row.venue_ledger_id: row.amount_text for row in postings} == {
                    "KEEP": "1.0000",
                    "SAME-ID": "1.0000",
                }

            recovered = _Reader([_page(original, other, first)])
            await observe(recovered, _PASS + timedelta(minutes=3))
            assert recovered.calls == [(_START - 1, _END, None)]
            cursor = await repo.get_venue_ledger_cursor(_WALLET, "kraken", "live")
            assert cursor is not None and cursor.evidence_status is None
            assert cursor.cursor_second == _END and cursor.cursor_ids == ("SAME-ID",)
            postings = await repo.list_venue_ledger_entries(_WALLET, "kraken", "live")
            assert {row.venue_ledger_id for row in postings} == {"KEEP", "SAME-ID", "NEW"}
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_late_posting_is_ingested_when_its_second_settles(tmp_path: Path) -> None:
    """A late posting near the first pass start stays within the next window.

    Given: An empty venue ledger and a posting from 1.5 seconds before the first pass
        that only becomes visible after the initial terminal receipt was saved.
    When: The real repository persists that receipt and another pass 60 seconds later.
    Then: The first receipt ends before the late posting and the second ingests it.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}")
    await repo.create_all()
    try:
        wallet = await repo.create_wallet("ledger", None, False, _SESSION, 1, _BOUNDARY_AT)
        wallet_id = wallet["public_id"]
        await repo.set_portfolio_reconciliation_method_config(
            wallet_id, "kraken", "live", "margin_ledger_replay", _SESSION, 2, _BOUNDARY_AT
        )
        first = _Reader([_page()])
        initial = replace(
            _request(repo, first),
            wallet_public_id=wallet_id,
            credential_revision=replace(_CREDENTIAL, wallet_public_id=wallet_id),
            pass_started_at=_PASS + timedelta(milliseconds=250),
        )
        await run_kraken_margin_ledger_observation(initial)
        cursor = await repo.get_venue_ledger_cursor(wallet_id, "kraken", "live")
        assert cursor is not None
        assert cursor.cursor_second == _END
        assert first.calls == [(_START - 1, _END, None)]
        assert await repo.list_venue_ledger_entries(wallet_id, "kraken", "live") == []

        late_second = ledger_unix_second(_PASS) - 2
        late = replace(_entry("LATE", late_second), ledger_time=f"{late_second}.75")
        second = _Reader([_page(late)])
        await run_kraken_margin_ledger_observation(
            replace(initial, client=second, pass_started_at=_PASS + timedelta(seconds=60))
        )
        assert second.calls == [(_END - 1, _END + 60, None)]
        postings = await repo.list_venue_ledger_entries(wallet_id, "kraken", "live")
        assert [(row.venue_ledger_id, row.ledger_time_text) for row in postings] == [
            ("LATE", late.ledger_time)
        ]
        cursor = await repo.get_venue_ledger_cursor(wallet_id, "kraken", "live")
        assert cursor is not None and cursor.cursor_second == _END + 60
        assert cursor.evidence_status is None
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_a_legacy_offset_cannot_start_native_coverage_mid_window() -> None:
    """A legacy cursor restarts from the original boundary with no native token.

    Given a legacy cursor and offset inside a frozen ledger interval,
    When the native observer first reads that account,
    Then it preserves the usable frozen end and restarts from the original boundary.
    """
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(
        _preset(second=_START + 5, ids=("OLD",)),
        window_start=_START + 5,
        window_end=_END,
        next_ofs=50,
        expected_count=101,
        ingested_count=50,
        window_cursor_second=_END,
        window_cursor_ids=("OFFSET",),
    )
    reader = _Reader([_page(cursor="one"), _page(cursor="two")])
    stored = await _observe(repo, reader, started=_PASS + timedelta(minutes=1))
    assert reader.calls == [(_START - 1, _END, None), (_START - 1, _END, "one")]
    assert stored is not None
    assert stored.cursor_second is None
    assert stored.cursor_ids == ()
    assert stored.next_ofs is None
    assert _receipt(stored).logical_start_second == _START
    assert _receipt(stored).previous_observation_id is None
    assert _receipt(stored).expected_previous_observation_id == _OBSERVATION


@pytest.mark.asyncio
@pytest.mark.parametrize("rotate_credential", [False, True])
async def test_scope_change_never_reuses_a_confirmed_cursor_or_token(
    rotate_credential: bool,
) -> None:
    """A different identity or credential cannot inherit another scope's progress.

    Given an incomplete walk followed by a venue identity or credential change,
    When the observer collects evidence under the new scope,
    Then it begins at the original boundary without carrying over the cursor or token.
    """
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(_preset(second=_START + 5, ids=("OLD",)), native_scope=_SCOPE)
    first = await _observe(repo, _BusySecondPageReader([_page(cursor="old token")]))
    assert first is not None
    reader = _Reader(
        [_page(cursor="fresh"), _page(cursor="remaining")],
        account_id=_ACCOUNT if rotate_credential else "AA00 0000 0000 0002",
    )
    revision = replace(
        _CREDENTIAL,
        timestamp=_CREDENTIAL.timestamp + timedelta(seconds=int(rotate_credential)),
    )
    request = replace(
        _request(repo, reader),
        credential_revision=revision,
        pass_started_at=_PASS + timedelta(seconds=10),
    )
    stored = await _observe(repo, reader, request=request)
    assert reader.calls == [(_START - 1, _END + 10, None), (_START - 1, _END + 10, "fresh")]
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.cursor_second is None
    assert stored.cursor_ids == ()
    window = _receipt(stored)
    assert window.scope.account_id == reader.account_id
    assert window.scope.credential_timestamp == revision.timestamp
    assert window.previous_observation_id is None
    assert window.expected_previous_observation_id == first.observation_id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [TimeoutError("venue timeout"), NetworkError("transient failure")]
)
async def test_timed_out_ledger_request_spends_budget_and_stops_the_pass(error: Exception) -> None:
    """A temporary failure charges the attempted call and leaves the window resumable.

    Given a successful balance read followed by a timeout or temporary network error,
    When the observer persists the interruption,
    Then it charges the attempted request and leaves the window available to retry.
    """
    reader = _Reader(ledger_error=error)
    stored = await _observe(_Repo("margin_ledger_replay"), reader)
    assert reader.balance_calls == 1
    assert reader.calls == [(_START - 1, _END, None)]
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.api_points_used == 4
    assert _receipt(stored).next_token is None
    assert _receipt(stored).pages == ()


@pytest.mark.asyncio
@pytest.mark.parametrize("is_request_timeout", [True, False])
async def test_observer_retries_only_typed_venue_timeouts(is_request_timeout: bool) -> None:
    """Keep the difference between venue timeouts and broader network failures.

    Given a margin observation with time and budget to retry a Ledgers page,
    When the client reports a timeout or a generic network failure,
    Then only the timeout can retrieve a page again, using the same venue query.
    """
    repo = _Repo("margin_ledger_replay")
    reader = _Reader()
    permission = AsyncMock(return_value=True)
    request = replace(_request(repo, reader), retry_timeout=permission)
    error = RequestTimeout("venue timeout") if is_request_timeout else NetworkError("network")
    page_read = AsyncMock(side_effect=[error, _page(_entry("L1", _END))])

    with patch.object(reader, "read_venue_ledger_cursor_page", page_read):
        stored = await _observe(repo, reader, request=request)

    assert stored is not None
    query = call(_START - 1, _END, None)
    if is_request_timeout:
        assert page_read.await_args_list == [query, query]
        permission.assert_awaited_once_with()
        assert stored.api_points_used == 6
        assert stored.evidence_status is None
        assert len(_receipt(stored).pages) == 1
        assert [row["venue_ledger_id"] for row in repo.commits[0][0]] == ["L1"]
    else:
        assert page_read.await_args_list == [query]
        permission.assert_not_awaited()
        assert stored.api_points_used == 4
        assert stored.evidence_status == "ledger_backlog"
        assert _receipt(stored).pages == ()
        assert repo.commits[0][0] == ()


@pytest.mark.asyncio
async def test_cursor_overlaps_the_boundary_second_and_keeps_the_boundary() -> None:
    """Reread the cutoff second while retaining the original reconciliation boundary.

    Given a confirmed cursor and a later reconciliation boundary in a new observation,
    When the observer reads the next frozen interval,
    Then it rereads the last confirmed second and keeps its original reconciliation boundary.
    """
    reader = _Reader(
        [_page(_entry("EDGE", _END)), _page(_entry("EDGE", _END), _entry("NEW", _END + 19))]
    )
    repo = _Repo("margin_ledger_replay")
    first = await _observe(repo, reader)
    assert first is not None
    assert first.cursor_second == _END
    assert first.cursor_ids == ("EDGE",)
    later = LedgerBoundaryMark(
        as_of=_PASS,
        source_watermark=99,
        session_id="00000000-0000-7000-8000-000000000299",
        sequence_id=99,
    )
    request = replace(
        _request(repo, reader), boundary=later, pass_started_at=_PASS + timedelta(seconds=20)
    )
    second = await _observe(repo, reader, request=request)
    assert reader.calls[1] == (_END - 1, _END + 20, None)
    assert second is not None
    assert second.boundary_as_of == _BOUNDARY_AT
    assert second.boundary_watermark == 4
    assert second.cursor_second == _END + 20
    assert second.cursor_ids == ()
    assert {row["venue_ledger_id"] for row in repo.commits[1][0]} == {"EDGE", "NEW"}


@pytest.mark.asyncio
async def test_native_wire_overlap_is_proof_but_not_an_eligible_posting() -> None:
    """Preserve raw overlap evidence and ingest only postings at the logical floor.

    Given a wire page with one entry immediately before the logical floor,
    When the observer persists the terminal page and its ledger entries,
    Then the entry remains in the raw receipt without being ingested.
    """
    overfetch = replace(_entry("BEFORE", _START - 1), ledger_time=f"{_START - 1}.9")
    reader = _Reader([_page(overfetch, _entry("EDGE", _START))])
    repo = _Repo("margin_ledger_replay")
    stored = await _observe(repo, reader)
    assert stored is not None
    assert stored.evidence_status is None
    assert [row["venue_ledger_id"] for row in _receipt(stored).pages[0].entries] == [
        "BEFORE",
        "EDGE",
    ]
    assert [row["venue_ledger_id"] for row in repo.commits[0][0]] == ["EDGE"]


@pytest.mark.asyncio
async def test_page_outside_frozen_end_cannot_advance_an_existing_cursor() -> None:
    """A row outside the requested cutoff invalidates that page and its coverage.

    Given an existing covered cursor and a page with an entry after the frozen end,
    When the observer validates the page,
    Then it stores a gap and preserves the previously covered second and IDs.
    """
    repo = _Repo("margin_ledger_replay")
    repo.cursor = replace(_preset(second=_START, ids=("KEEP",)), native_scope=_SCOPE)
    reader = _Reader([_page(_entry("AFTER", _END + 1))])
    stored = await _observe(repo, reader)
    assert stored is not None
    assert stored.evidence_status == "ledger_cursor_gap"
    assert stored.cursor_second == _START
    assert stored.cursor_ids == ("KEEP",)
    assert repo.commits[0][0] == ()
    assert _receipt(stored).pages[0].entries[0]["venue_ledger_id"] == "AFTER"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [RuntimeError("down"), KrakenLedgerPermissionMissingError("denied")]
)
async def test_trade_balance_failure_still_reads_ledgers(error: Exception) -> None:
    """A TradeBalance failure does not latch a ledger-permission error.

    Given a failed TradeBalance read and a successful terminal Ledgers page,
    When the observer persists the pass,
    Then it advances ledger coverage and leaves the TradeBalance evidence absent.
    """
    reader = _Reader([_page(_entry("A", _END))], balance_error=error)
    stored = await _observe(_Repo("margin_ledger_replay"), reader)
    assert reader.calls == [(_START - 1, _END, None)]
    assert stored is not None
    assert stored.evidence_status is None
    assert stored.trade_balance_json is None
    assert stored.trade_balance_observed_at is None
    assert stored.cursor_second == _END
    assert stored.api_points_used == 4


@pytest.mark.asyncio
async def test_naive_pass_timestamp_is_rejected_before_a_private_call() -> None:
    """A naive pass clock is not used as a ledger window end.

    Given a pass start timestamp without a timezone,
    When the observer tries to freeze the end time,
    Then it raises before making a private request.
    """
    reader = _Reader()
    with pytest.raises(ValueError, match="timezone-aware"):
        await _observe(_Repo("margin_ledger_replay"), reader, started=datetime(2026, 11, 23, 18, 0))
    assert reader.identity_calls == 0
    assert reader.balance_calls == 0


@pytest.mark.asyncio
async def test_empty_terminal_page_advances_the_cursor_to_the_frozen_end() -> None:
    """A terminal empty response certifies the exact fixed wire interval.

    Given an empty page with no continuation,
    When the observer writes the terminal receipt,
    Then the covered second advances to the frozen end and no posting is inserted.
    """
    repo = _Repo("margin_ledger_replay")
    reader = _Reader([_page()])
    before = datetime.now(UTC)
    stored = await _observe(repo, reader)
    after = datetime.now(UTC)
    assert stored is not None
    assert stored.evidence_status is None
    assert stored.cursor_second == _END
    assert stored.cursor_ids == ()
    assert stored.ingested_count == 0
    assert stored.reported_count is None
    assert repo.commits[0][0] == ()
    window = _receipt(stored)
    assert (window.start_second, window.end_second) == (_START - 1, _END)
    assert window.resume_token is window.next_token is None
    assert len(window.pages) == 1
    assert window.pages[0].requested_cursor is window.pages[0].next_cursor is None
    assert not window.pages[0].entries
    assert stored.trade_balance_observed_at is not None
    assert before <= stored.trade_balance_observed_at <= window.completed_at <= after
    assert stored.trade_balance_json == (
        '{"c":"0","eb":"1","m":"0","ml":"2","n":"1","tb":"1","v":"0"}'
    )


@pytest.mark.asyncio
async def test_dispatcher_cannot_reconstruct_a_missing_margin_capture() -> None:
    """Route replay without a private capture to a weak result.

    Given a live account configured for margin ledger replay,
    When the reconciliation dispatcher selects that method,
    Then it reports an incomplete poll without claiming a cash comparison.
    """
    repository, signal_read, bundle_read = _repository()
    result = await reconciliation_dispatch.dispatch_portfolio_reconciliation(
        repository,
        _account(),
        _config("margin_ledger_replay"),
        CapabilityStatus.NOT_APPLICABLE,
        _DISPATCH_NOW,
    )
    assert result == _evaluation(
        "margin_ledger_replay",
        "incomplete",
        "capture_unavailable",
        exchange="kraken",
    )
    signal_read.assert_not_awaited()
    bundle_read.assert_not_awaited()


@pytest.mark.asyncio
async def test_open_trading_circuit_before_trade_balance_stops_without_a_write() -> None:
    """A circuit-open refusal before TradeBalance leaves no cursor receipt.

    Given a circuit breaker that refuses the TradeBalance request,
    When the observer tries to read the balance,
    Then it makes no ledger request and writes no cursor receipt.
    """
    reader = _Reader(balance_error=CircuitBreakerOpenError("Circuit breaker open"))
    repo = _Repo("margin_ledger_replay")
    stored = await _observe(repo, reader)
    assert stored is None
    assert reader.balance_calls == 1
    assert reader.calls == []
    assert repo.commits == []


@pytest.mark.asyncio
async def test_open_trading_circuit_before_ledger_page_spends_no_ledger_points() -> None:
    """A circuit-open Ledgers refusal preserves progress without a page charge.

    Given a successful TradeBalance read and an open breaker at the first page,
    When the observer records the interruption,
    Then the attempt remains pending and no ledger points are charged.
    """
    reader = _Reader(ledger_error=CircuitBreakerOpenError("Circuit breaker open"))
    stored = await _observe(_Repo("margin_ledger_replay"), reader)
    assert reader.balance_calls == 1
    assert len(reader.calls) == 1
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.api_points_used == 2
    assert _receipt(stored).next_token is None
    assert stored.cursor_second is None


@pytest.mark.asyncio
async def test_atomic_busy_before_trade_balance_skips_without_a_write() -> None:
    """When TradeBalance cannot acquire the private lock no ledger is read.

    Given a private key that becomes busy before TradeBalance acquires its lock,
    When the observation tries to start the balance read,
    Then it stops before accessing Ledgers or storing a receipt.
    """
    reader = _Reader(balance_error=PrivateRestBusyError("busy"))
    repo = _Repo("margin_ledger_replay")
    stored = await _observe(repo, reader)
    assert stored is None
    assert reader.balance_calls == 1
    assert reader.calls == []
    assert repo.commits == []


@pytest.mark.asyncio
async def test_atomic_busy_mid_pass_spends_nothing_and_preserves_progress() -> None:
    """Lock contention after a valid page preserves its token and spends no page charge.

    Given a valid first page and lock contention on the second request,
    When the observer records the partial walk,
    Then it retains the first continuation and charges only the first page.
    """
    reader = _BusySecondPageReader([_page(_entry("A", _END), cursor="next")])
    stored = await _observe(_Repo("margin_ledger_replay"), reader)
    assert reader.calls == [(_START - 1, _END, None), (_START - 1, _END, "next")]
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.api_points_used == 4
    assert stored.ingested_count == 0
    assert stored.cursor_second is None
    assert _receipt(stored).next_token == "next"


@pytest.mark.asyncio
async def test_private_rest_busy_mid_pass_stops_before_the_next_page() -> None:
    """Check order activity before each new paginated request.

    Given new order activity immediately after the first page response,
    When the observer considers the second page request,
    Then it keeps the token and pauses without making the request.
    """
    reader = _Reader([_page(cursor="next")])

    def paused() -> bool:
        """Start pausing after the first page response."""
        return bool(reader.calls)

    stored = await _observe(_Repo("margin_ledger_replay"), reader, paused=paused)
    assert reader.balance_calls == 1
    assert reader.calls == [(_START - 1, _END, None)]
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.api_points_used == 4
    assert _receipt(stored).next_token == "next"


@pytest.mark.asyncio
async def test_new_command_activity_after_identity_read_does_not_read_balance() -> None:
    """Check order activity after resolving venue identity and before fetching balance.

    Given new order activity immediately after venue identity resolves,
    When the observer checks whether it can read TradeBalance,
    Then it skips the balance and ledger requests and writes no receipt.
    """
    reader = _Reader()

    def paused() -> bool:
        """Start pausing after the account response."""
        return reader.identity_calls > 0

    stored = await _observe(_Repo("margin_ledger_replay"), reader, paused=paused)
    assert reader.identity_calls == 1
    assert reader.balance_calls == 0
    assert reader.calls == []
    assert stored is None


@pytest.mark.asyncio
async def test_new_command_activity_after_trade_balance_keeps_the_pending_window() -> None:
    """Check order activity again before reading the initial ledger page.

    Given new order activity immediately after TradeBalance returns,
    When the observer is ready to request the first ledger page,
    Then it persists the pending window without ledger data or a page charge.
    """
    reader = _Reader()

    def paused() -> bool:
        """Start pausing after TradeBalance returns."""
        return reader.balance_calls > 0

    stored = await _observe(_Repo("margin_ledger_replay"), reader, paused=paused)
    assert reader.balance_calls == 1
    assert reader.calls == []
    assert stored is not None
    assert stored.evidence_status == "ledger_backlog"
    assert stored.api_points_used == 2
    assert _receipt(stored).pages == ()
