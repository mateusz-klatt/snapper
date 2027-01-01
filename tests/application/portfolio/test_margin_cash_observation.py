"""One real wallet writer, simulated Kraken replies and a virtual settlement clock."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_observation as observer
from snapper.application.portfolio.kraken_margin_ledger import LedgerBoundaryMark
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerObservationRequest
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_observation import MarginCashObservation
from snapper.application.portfolio.margin_cash_observation import PendingMarginRead
from snapper.application.portfolio.margin_cash_observation import run_margin_cash_observation
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from tests.data.test_margin_capture_binding import _attempt
from tests.data.test_margin_capture_binding import _observe
from tests.data.test_margin_capture_binding import capture_database
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET

_START = NOW + timedelta(seconds=2, microseconds=125000)
_MARK = LedgerBoundaryMark(NOW, 0, SESSION, 5)
_FLAT = KrakenTradeBalance("20", "20", "0", "0", "0", "0", None)


class _Cycle:
    """Observe whether pending evidence really committed before the ledger call."""

    def __init__(self, repo: SQLAlchemyRepository, identity: MarginCaptureIdentity) -> None:
        self.repo = repo
        self.at = _START
        self.interrupted = False
        self.ledger_blocked = False
        self.watches: list[datetime] = []
        self.sleeps: list[float] = []
        self.passes: list[datetime] = []
        self.client = MagicMock(spec=KrakenExchangeClient)
        key = identity.credential
        self.client.execution_client_selection.return_value = ExecutionClientSelection(
            wallet_public_id=WALLET,
            exchange="kraken",
            mode="live",
            environment="production",
            credential_public_id=key.public_id,
            credential_timestamp=key.timestamp,
            public_api_origin="https://api.kraken.com",
        )
        self.client.private_rest_busy.return_value = False
        self.client.read_cut_account_id.return_value = "account"
        self.client.read_cut_trade_balance.return_value = _FLAT
        self.client.read_account_reply.side_effect = self.read
        self.request = MarginCashObservation(
            repo,
            self.client,
            identity,
            _MARK,
            lambda: self.interrupted,
            self.append,
            self.new_ledger_guard,
            clock=lambda: self.at,
            sleep=self.wait,
        )
        due = _START + timedelta(seconds=61)
        self.receipt: MarginLedgerPass | None = MarginLedgerPass(
            "receipt",
            VenueLedgerNativeScope("account", key.public_id, key.timestamp),
            int(due.timestamp()) - 60,
            None,
            due,
            due,
        )

    @staticmethod
    async def read(endpoint: str) -> dict[str, object]:
        """Reply to all three reads without connecting to any venue."""
        return {
            "BalanceEx": {"ZEUR": {"balance": "20", "hold_trade": "0"}},
            "OpenPositions": {},
            "OpenOrders": {"open": {}},
        }[endpoint]

    @staticmethod
    async def append(session: AsyncSession, pending: PendingMarginRead) -> bool:
        """Use the observer's transaction to test commit and rollback."""
        await session.execute(text("INSERT INTO pending VALUES (:id)"), {"id": pending.public_id})
        return True

    async def stored(self) -> list[str]:
        """Read the rows visible to other transactions."""
        async with self.repo.session() as session:
            return list(await session.scalars(text("SELECT public_id FROM pending")))

    async def wait(self, seconds: float) -> None:
        """Require that neither the wallet nor the database is locked during the wait."""
        self.sleeps.append(seconds)
        assert await self.stored()
        async with self.repo.live_wallet_writer(WALLET) as session:
            await session.commit()
        self.at += timedelta(seconds=seconds)

    def new_ledger_guard(self) -> Callable[[], bool]:
        """Record when the ledger starts watching for its own interruptions."""
        self.watches.append(self.at)
        return lambda: self.ledger_blocked

    async def ledger(self, request: MarginLedgerObservationRequest) -> MarginLedgerPass | None:
        """Keep the original client, credential, pause guard and actual request clock."""
        self.passes.append(request.pass_started_at)
        assert request.client is self.client
        assert request.credential_revision == self.request.identity.credential
        assert request.pass_started_at == self.at
        assert request.pause_check is not None
        assert not request.pause_check()
        return self.receipt


@pytest.fixture
async def cycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Cycle]:
    """Bind the simulated client to a real current credential and account attempt."""
    async with capture_database(tmp_path) as repo:
        async with repo.session() as session:
            await session.execute(text("CREATE TABLE pending (public_id TEXT PRIMARY KEY)"))
            await session.commit()
        item = _Cycle(repo, await _observe(repo))
        monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", item.ledger)
        yield item


async def test_two_cycles_keep_distinct_attempts_and_one_pass_per_cycle(cycle: _Cycle) -> None:
    """Preserve each attempt through settlement.

    Given a fresh reading and a second poll four minutes later,
    When both readings survive settlement,
    Then each has its own pending ID, observation, deadline and ledger pass.
    """
    assert observer._now().tzinfo == UTC
    first = await run_margin_cash_observation(cycle.request)
    assert first.pending is not None and first.reason is None
    assert first.receipt == cycle.receipt
    assert await cycle.stored() == [first.pending.public_id]
    later = NOW + timedelta(seconds=240)
    attempt = _attempt(6)
    attempt["bus_time"] = later
    attempt["balance_observed_at"] = later
    attempt["position_observed_at"] = later
    attempt["authoritative_until"] = later + timedelta(seconds=300)
    state_id = await cycle.repo.record_venue_account_snapshot(attempt)
    identity = replace(cycle.request.identity, state_id=state_id, sequence_id=6)
    cycle.request = replace(
        cycle.request, identity=identity, boundary=replace(_MARK, as_of=later, sequence_id=6)
    )
    cycle.at = later
    assert cycle.receipt is not None
    due = later + timedelta(seconds=61)
    cycle.receipt = replace(
        cycle.receipt,
        observation_id="second",
        pass_started_at=due,
        observed_at=due,
        window_end_second=int(due.timestamp()) - 60,
    )
    second = await run_margin_cash_observation(cycle.request)
    assert second.pending is not None and second.reason is None
    assert second.pending.binding.observation_id != first.pending.binding.observation_id
    assert set(await cycle.stored()) == {first.pending.public_id, second.pending.public_id}
    assert cycle.sleeps == [61.05, 61.05]
    assert cycle.passes == [
        _START + timedelta(seconds=61, milliseconds=50),
        due + timedelta(milliseconds=50),
    ]
    assert cycle.watches == cycle.passes


async def test_foreign_boundary_never_seeds_a_cursor(cycle: _Cycle) -> None:
    """Reject an unrelated boundary.

    Given a boundary from another session,
    When a cash observation starts,
    Then neither capture nor ledger ingestion uses it.
    """
    result = await run_margin_cash_observation(
        replace(cycle.request, boundary=replace(_MARK, session_id="foreign"))
    )
    assert result.reason == "boundary_mismatch"
    assert not cycle.watches and not cycle.passes
    cycle.client.read_cut_account_id.assert_not_awaited()


async def test_stale_poll_falls_back_to_ordinary_ledger(cycle: _Cycle) -> None:
    """Keep ingestion available after a missed capture.

    Given an account snapshot that is no longer current,
    When the executor requests a cut,
    Then the ordinary ledger pass still runs once without any cut reads.
    """
    request = replace(cycle.request, identity=replace(cycle.request.identity, state_id=99))
    result = await run_margin_cash_observation(request)
    assert result.reason == "capture_unavailable"
    assert cycle.watches == cycle.passes == [_START]
    assert result.receipt == cycle.receipt
    cycle.client.read_cut_account_id.assert_not_awaited()


async def test_missing_credential_scope_means_no_private_capture(cycle: _Cycle) -> None:
    """Refuse an unbound client.

    Given a client without an attributable credential,
    When it is selected for cash capture,
    Then the first private read never starts.
    """
    cycle.client.execution_client_selection.return_value = None
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "credential_scope_mismatch"
    assert cycle.passes == [_START]
    cycle.client.read_cut_account_id.assert_not_awaited()


async def test_order_arrives_between_account_calls(cycle: _Cycle) -> None:
    """Give the next order priority.

    Given an order that starts during the identity read,
    When the next capture call would run,
    Then the observer yields without a ledger or balance call.
    """

    async def opening() -> str:
        cycle.interrupted = True
        cycle.ledger_blocked = True
        return "account"

    cycle.client.read_cut_account_id.side_effect = opening
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "order_interrupted_capture"
    cycle.client.read_account_reply.assert_not_awaited()
    assert cycle.watches == [_START]
    assert cycle.passes == []


async def test_boundary_and_capture_must_agree(cycle: _Cycle) -> None:
    """Detect a changed initial execution prefix.

    Given an execution since the initial poll,
    When the cut watermarks differ from that poll,
    Then the capture is discarded before settlement.
    """
    result = await run_margin_cash_observation(
        replace(cycle.request, boundary=replace(_MARK, source_watermark=7))
    )
    assert result.reason == "cut_local_prefix_moved"
    assert cycle.passes == [_START]
    assert not await cycle.stored()


async def test_open_margin_position_is_not_flat(cycle: _Cycle) -> None:
    """Require a flat account.

    Given a positive margin requirement,
    When the executor tries to retain cash balances,
    Then the account cannot pass the flat check.
    """
    cycle.client.read_cut_trade_balance.return_value = replace(_FLAT, m="1")
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "account_capture_position_not_flat"
    assert not await cycle.stored()


@pytest.mark.parametrize(
    ("endpoint", "reply", "reason", "retained"),
    [
        ("OpenPositions", {"T1": {"vol": "1.0"}}, "account_capture_position_not_flat", True),
        ("OpenOrders", {"open": {"O2": {}}}, "account_capture_open_orders_not_excluded", True),
        (
            "BalanceEx",
            {"ZEUR": {"balance": "20", "hold_trade": "0", "credit_used": "1"}},
            "account_capture_credit_not_excluded",
            False,
        ),
    ],
)
async def test_open_activity_retains_evidence_without_settlement(
    cycle: _Cycle, endpoint: str, reply: dict[str, object], reason: str, retained: bool
) -> None:
    """Archive rejected open activity while continuing ordinary ledger ingestion.

    Given: A complete native reply proves an open position, order or unresolved credit.
    When: A quiet account capture is attempted.
    Then: The exact refusal is returned and only open activity without credit is archived.
    """

    async def read(which: str) -> dict[str, object]:
        return reply if which == endpoint else await cycle.read(which)

    cycle.client.read_account_reply.side_effect = read
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == reason
    assert result.pending is None
    assert bool(await cycle.stored()) is retained
    assert cycle.sleeps == []
    assert cycle.passes == [_START]


@pytest.mark.parametrize("failure", [TimeoutError(), observer._RefusedError("capture_superseded")])
async def test_failed_open_evidence_archive_keeps_the_refusal(
    cycle: _Cycle, failure: Exception
) -> None:
    """Keep the contradictory verdict when the optional evidence write fails.

    Given: An open position and an eligible account reading.
    When: The observer cannot write the diagnostic row.
    Then: The position refusal survives without settling or storing a candidate.
    """

    async def read(endpoint: str) -> dict[str, object]:
        return {"T1": {}} if endpoint == "OpenPositions" else await cycle.read(endpoint)

    cycle.client.read_account_reply.side_effect = read
    append = AsyncMock(side_effect=failure)
    result = await run_margin_cash_observation(replace(cycle.request, append=append))
    assert result.reason == "account_capture_position_not_flat"
    assert result.pending is None
    assert not await cycle.stored()
    append.assert_awaited_once()


async def test_oversize_inventory_keeps_the_refusal(cycle: _Cycle) -> None:
    """Refuse open activity even when the complete inventory cannot be retained.

    Given: A bounded network reply with more lots than the archive allows.
    When: The observer receives the reply.
    Then: The whole archive is omitted and the exact refusal survives.
    """

    async def read(endpoint: str) -> dict[str, object]:
        if endpoint == "OpenPositions":
            return {f"T{i}": {"vol": "1.0", "ordertxid": "O1"} for i in range(2_000)}
        return await cycle.read(endpoint)

    cycle.client.read_account_reply.side_effect = read
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "account_capture_position_not_flat"
    assert result.pending is None
    assert not await cycle.stored()


async def test_no_extension_for_late_capture(cycle: _Cycle) -> None:
    """Preserve the original expiry.

    Given a capture with only 61 seconds of authority left,
    When a settled pass could arrive only at expiry,
    Then no pending evidence is stored.
    """
    cycle.at = NOW + timedelta(seconds=239)
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "invalid_cut_clock"
    assert not await cycle.stored()


async def test_pinned_read_rechecks_the_execution_prefix(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recheck the prefix while holding the fence.

    Given a fill committed while waiting for the wallet fence,
    When the writer reads its current execution prefix,
    Then it refuses the earlier balance.
    """
    monkeypatch.setattr(observer, "margin_execution_tip", AsyncMock(return_value=1))
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "cut_local_prefix_moved"
    assert not await cycle.stored()


async def test_new_attempt_arrives_during_capture(cycle: _Cycle) -> None:
    """Reject a replacement snapshot.

    Given a new account observation during the venue calls,
    When the observer acquires the wallet fence,
    Then it refuses to associate old evidence with the new state.
    """

    async def rotated() -> str:
        await cycle.repo.record_venue_account_snapshot(_attempt(6))
        return "account"

    cycle.client.read_cut_account_id.side_effect = rotated
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == "capture_superseded"
    assert not await cycle.stored()


@pytest.mark.parametrize("interrupt", [True, False])
async def test_raced_append_rolls_back(cycle: _Cycle, interrupt: bool) -> None:
    """Abort a conflicting append.

    Given a duplicate or an order during insertion,
    When the writer has already inserted its candidate,
    Then the transaction rolls back without waiting for settlement.
    """

    async def raced(session: AsyncSession, pending: PendingMarginRead) -> bool:
        await cycle.append(session, pending)
        cycle.interrupted = interrupt
        return interrupt

    result = await run_margin_cash_observation(replace(cycle.request, append=raced))
    expected = "capture_superseded" if interrupt else "capture_not_inserted"
    assert result.reason == expected
    assert not await cycle.stored()
    assert not cycle.sleeps


async def test_cancellation_after_commit_keeps_only_pending_evidence(cycle: _Cycle) -> None:
    """Propagate cancellation.

    Given an executor shutdown after the pending commit,
    When the settlement sleep is cancelled,
    Then cancellation propagates without a second attempt.
    """
    with pytest.raises(asyncio.CancelledError):
        await run_margin_cash_observation(
            replace(cycle.request, sleep=AsyncMock(side_effect=asyncio.CancelledError))
        )
    assert len(await cycle.stored()) == 1
    assert not cycle.watches and not cycle.passes


@pytest.mark.parametrize(
    "event", ["early", "expired", "finished_order", "active_order", "replacement"]
)
async def test_interrupting_settlement_never_rebinds(cycle: _Cycle, event: str) -> None:
    """Never reuse evidence across an interrupted wait.

    Given a clock change, intervening order or new account state,
    When settlement wakes,
    Then the reading stays unpromoted and only a still-active order vetoes ingestion.
    """

    async def wake(seconds: float) -> None:
        if event != "early":
            await cycle.wait(seconds)
        if event == "expired":
            cycle.at = NOW + timedelta(seconds=300)
        if event == "replacement":
            await cycle.repo.record_venue_account_snapshot(_attempt(6))
        cycle.interrupted = event in ("finished_order", "active_order")
        cycle.ledger_blocked = event == "active_order"

    result = await run_margin_cash_observation(replace(cycle.request, sleep=wake))
    expected = "capture_superseded" if event == "replacement" else "settlement_interrupted"
    assert result.reason == expected
    assert result.pending is not None
    assert await cycle.stored() == [result.pending.public_id]
    assert cycle.watches == [cycle.at]
    assert cycle.passes == ([] if event == "active_order" else [cycle.at])
    assert result.receipt == (None if event == "active_order" else cycle.receipt)


async def test_failed_pending_insert_rolls_back_before_ledger(cycle: _Cycle) -> None:
    """Keep ledger ingestion independent of a failed pending write.

    Given a database constraint violation in the optional capture transaction,
    When the wallet writer rolls back,
    Then the observer still runs one ordinary pass without repeating any private read.
    """

    async def duplicate(session: AsyncSession, pending: PendingMarginRead) -> bool:
        await cycle.append(session, pending)
        return await cycle.append(session, pending)

    result = await run_margin_cash_observation(replace(cycle.request, append=duplicate))
    assert result.reason == "observation_failed" and result.pending is None
    assert result.receipt == cycle.receipt
    assert cycle.watches == cycle.passes == [_START]
    assert not await cycle.stored() and not cycle.sleeps
    cycle.client.read_cut_account_id.assert_awaited_once()


@pytest.mark.parametrize("during_pass", [False, True])
async def test_new_guard_can_veto_after_clean_capture(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch, during_pass: bool
) -> None:
    """Reject a credential change or shutdown even if the capture guard stays clear.

    Given a valid pending capture and a new veto just before or during ingestion,
    When the ledger guard detects the change,
    Then the observer cannot promote the reading and never restarts the pass.
    """

    async def interrupted(request: MarginLedgerObservationRequest) -> MarginLedgerPass | None:
        receipt = await cycle.ledger(request)
        cycle.ledger_blocked = True
        assert request.pause_check is not None and request.pause_check()
        return receipt

    cycle.ledger_blocked = not during_pass
    monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", interrupted)
    result = await run_margin_cash_observation(cycle.request)
    assert result.pending is not None and result.receipt is None
    assert result.reason == "missing_ledger_receipt"
    assert cycle.watches == [_START + timedelta(seconds=61, milliseconds=50)]
    assert cycle.passes == (cycle.watches if during_pass else [])


async def test_capture_guard_remains_active_during_ledger(cycle: _Cycle) -> None:
    """An order can finish after the last account check but before the new guard starts.

    Given a credential and account that pass the settlement checks,
    When the earlier capture guard records an order before the ledger starts,
    Then the ordinary receipt is retained but the earlier cut is refused.
    """

    def after_order() -> Callable[[], bool]:
        cycle.interrupted = True
        return cycle.new_ledger_guard()

    result = await run_margin_cash_observation(replace(cycle.request, new_ledger_guard=after_order))
    assert result.pending is not None and result.receipt == cycle.receipt
    assert result.reason == "settlement_interrupted"
    assert cycle.watches == cycle.passes == [_START + timedelta(seconds=61, milliseconds=50)]


async def test_preempted_before_wait_uses_actual_clock(cycle: _Cycle) -> None:
    """Skip an unnecessary wait.

    Given an elapsed settlement delay before the sleep begins,
    When the original account authority is still current,
    Then the ledger pass starts immediately.
    """

    async def delayed(session: AsyncSession, pending: PendingMarginRead) -> bool:
        cycle.at += timedelta(seconds=61)
        return await cycle.append(session, pending)

    result = await run_margin_cash_observation(replace(cycle.request, append=delayed))
    assert result.reason is None
    assert len(cycle.passes) == 1 and not cycle.sleeps


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("skip", "missing_ledger_receipt"),
        ("backlog", "ledger_backlog"),
        ("other_key", "credential_scope_mismatch"),
        ("other_account", "credential_scope_mismatch"),
        ("expired", "settlement_interrupted"),
        ("old_window", "cut_window_before_balance"),
    ],
)
async def test_partial_or_foreign_receipt_cannot_support_a_cut(
    cycle: _Cycle, case: str, reason: str
) -> None:
    """Reject unsuitable terminal receipts.

    Given a skipped, incomplete, obsolete or foreign ledger result,
    When the observer evaluates it against a retained capture,
    Then the writer receives a refusal tied to the original pending ID.
    """
    receipt = cycle.receipt
    assert receipt is not None
    if case == "skip":
        cycle.receipt = None
    elif case == "backlog":
        cycle.receipt = replace(receipt, evidence_status="ledger_backlog")
    elif case == "other_key":
        cycle.receipt = replace(receipt, scope=replace(receipt.scope, credential_public_id="other"))
    elif case == "other_account":
        cycle.receipt = replace(receipt, scope=replace(receipt.scope, account_id="other"))
    elif case == "expired":
        cycle.receipt = replace(receipt, observed_at=NOW + timedelta(seconds=300))
    else:
        cycle.receipt = replace(receipt, window_end_second=int(_START.timestamp()))
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == reason
    assert result.pending is not None
    assert len(cycle.passes) == 1


@pytest.mark.parametrize("rejected", [False, True])
async def test_failing_ledger_pass_is_not_restarted(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch, rejected: bool
) -> None:
    """Bound the ledger work to one attempt.

    Given a committed or rejected capture,
    When the whole ledger pass times out,
    Then a prior failed cash check remains visible and the pass is never restarted.
    """
    if rejected:
        cycle.client.read_cut_trade_balance.return_value = replace(_FLAT, m="1")
    ledger = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", ledger)
    result = await run_margin_cash_observation(cycle.request)
    assert result.reason == (
        "account_capture_position_not_flat" if rejected else "observation_failed"
    )
    assert (result.pending is None) is rejected
    assert len(cycle.watches) == 1
    ledger.assert_awaited_once()


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("current", True),
        ("missing_capture", False),
        ("capture_deadline", False),
        ("pass_deadline", False),
        ("order_started", False),
        ("ledger_paused", False),
    ],
)
async def test_retry_permission_requires_original_capture_and_remaining_time(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch, case: str, expected: bool
) -> None:
    """Keep retry permission conditional on the original evidence and guards.

    Given a collector that needs retry permission after a timed-out page,
    When the original capture or either budget is no longer usable,
    Then one ordinary ledger pass remains and the invalidated retry is refused.
    """
    if case == "missing_capture":
        cycle.client.read_cut_trade_balance.return_value = replace(_FLAT, m="1")

    async def ledger(request: MarginLedgerObservationRequest) -> MarginLedgerPass | None:
        receipt = await cycle.ledger(request)
        assert request.retry_timeout is not None
        with monkeypatch.context() as retry:
            if case == "capture_deadline":
                cycle.at = NOW + timedelta(seconds=299)
            elif case == "pass_deadline":
                loop = asyncio.get_running_loop()
                late = loop.time() + 28
                retry.setattr(loop, "time", lambda: late)
            elif case == "order_started":
                cycle.interrupted = True
            elif case == "ledger_paused":
                cycle.ledger_blocked = True
            assert await request.retry_timeout() is expected
        return receipt

    monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", ledger)
    result = await run_margin_cash_observation(cycle.request)
    assert len(cycle.passes) == 1
    if expected:
        assert result.pending is not None and result.reason is None


@pytest.mark.parametrize("cutoff", ["capture_time", "pass_time", "capture_guard", "ledger_guard"])
async def test_retry_dispatch_rechecks_cutoff_after_cash_validation(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch, cutoff: str
) -> None:
    """Veto the retry if time or order priority changes after authorization.

    Given: A retained capture that passes the asynchronous retry validation.
    When: The request enters retry scope and loses time or order priority before dispatch.
    Then: The synchronous dispatch guard refuses the retry without reloading database evidence.
    """
    guards: list[Callable[[], bool]] = []

    @contextmanager
    def dispatch_scope(can_send: Callable[[], bool]) -> Iterator[None]:
        """Expose the real retry guard at the dispatch seam without a venue call."""
        guards.append(can_send)
        yield

    async def ledger(request: MarginLedgerObservationRequest) -> MarginLedgerPass | None:
        receipt = await cycle.ledger(request)
        assert request.retry_timeout is not None
        load_binding = AsyncMock(wraps=observer.load_margin_capture_binding)
        read_tip = AsyncMock(wraps=observer.margin_execution_tip)
        with monkeypatch.context() as retry:
            retry.setattr(observer, "load_margin_capture_binding", load_binding)
            retry.setattr(observer, "margin_execution_tip", read_tip)
            assert await request.retry_timeout()
            assert not guards
            with request.retry_scope():
                (can_send,) = guards
                assert can_send()
                if cutoff == "capture_time":
                    retry.setattr(cycle, "at", NOW + timedelta(seconds=297))
                elif cutoff == "pass_time":
                    loop = asyncio.get_running_loop()
                    late = loop.time() + 28
                    retry.setattr(loop, "time", lambda: late)
                elif cutoff == "capture_guard":
                    retry.setattr(cycle, "interrupted", True)
                else:
                    retry.setattr(cycle, "ledger_blocked", True)
                assert not can_send()
            load_binding.assert_awaited_once()
            read_tip.assert_awaited_once()
        return receipt

    monkeypatch.setattr(observer, "ledger_retry_dispatch", dispatch_scope)
    monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", ledger)
    result = await run_margin_cash_observation(cycle.request)
    assert result.pending is not None and result.reason is None
    assert len(cycle.passes) == 1


@pytest.mark.parametrize(
    "case",
    [
        "binding_changed",
        "watermark_changed",
        "paused_after_binding",
        "database_unavailable",
        "invalid_binding",
    ],
)
async def test_retry_revalidates_current_authority(
    cycle: _Cycle, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Refuse the retry if the original authority changes during the pass.

    Given: A valid captured account and an active ledger observation.
    When: Its binding, watermark, pause state, or database availability changes.
    Then: The retry is refused while the already captured ledger result is retained.

    Args:
        cycle: Simulated account and ledger observation harness.
        monkeypatch: Fixture for the changed state during the pass.
        case: Authority condition to change before checking the retry.
    """

    async def pause_before_retry(*_args: object) -> int:
        cycle.ledger_blocked = True
        return _MARK.source_watermark

    async def ledger(request: MarginLedgerObservationRequest) -> MarginLedgerPass | None:
        receipt = await cycle.ledger(request)
        assert request.retry_timeout is not None
        with monkeypatch.context() as retry:
            if case == "binding_changed":
                retry.setattr(observer, "load_margin_capture_binding", AsyncMock(return_value=None))
            elif case == "watermark_changed":
                retry.setattr(observer, "margin_execution_tip", AsyncMock(return_value=1))
            elif case == "database_unavailable":
                retry.setattr(
                    observer, "load_margin_capture_binding", AsyncMock(side_effect=SQLAlchemyError)
                )
            elif case == "invalid_binding":
                retry.setattr(
                    observer, "load_margin_capture_binding", AsyncMock(side_effect=ValueError)
                )
            else:
                retry.setattr(observer, "margin_execution_tip", pause_before_retry)
            assert not await request.retry_timeout()
        return receipt

    monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", ledger)
    result = await run_margin_cash_observation(cycle.request)
    assert result.pending is not None and len(cycle.passes) == 1


@pytest.mark.parametrize(
    ("early_seconds", "expected_reason"),
    [
        (0.0012, None),
        (1.0, "settlement_interrupted"),
    ],
)
async def test_sleep_margin_absorbs_millisecond_timer_truncation_only(
    cycle: _Cycle, early_seconds: float, expected_reason: str | None
) -> None:
    """Absorb sub-millisecond and millisecond loop timer truncation without weakening due check.

    Given: A retained capture waiting for the 61-second settlement deadline under an event loop
        whose sleep returns slightly early.
    When: The sleep returns 1.2 ms early, or a whole second early.
    Then: The 1.2 ms early wake settles cleanly, while the 1 s early wake refuses the capture.

    Args:
        cycle: Simulated account and ledger observation harness.
        early_seconds: Seconds by which the loop timer wakes before the requested sleep duration.
        expected_reason: Refusal reason expected after the post-sleep due check, or None.
    """

    async def truncated_sleep(seconds: float) -> None:
        cycle.sleeps.append(seconds)
        cycle.at += timedelta(seconds=seconds - early_seconds)

    result = await run_margin_cash_observation(replace(cycle.request, sleep=truncated_sleep))
    assert cycle.sleeps == [pytest.approx(61.05)]
    assert result.pending is not None
    assert result.receipt == cycle.receipt
    assert result.reason == expected_reason
