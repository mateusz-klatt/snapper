"""Check Kraken cash poll routing, cancellation and credential rotation on SQLite."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from sqlalchemy import select

from snapper.application.portfolio import margin_cash_observation as observer
from snapper.application.portfolio import margin_cash_poll as poll
from snapper.application.portfolio.margin_cash_cycle import MarginCashCycle
from snapper.application.portfolio.margin_cash_cycle import MarginCashWatch
from snapper.application.portfolio.margin_cash_cycle import current_margin_cash_method
from snapper.application.portfolio.margin_cash_observation import MarginCashObservationResult
from snapper.application.portfolio.margin_cash_poll import run_margin_cash_poll
from snapper.application.portfolio.margin_cash_trade_group_capture import SpotTradeGroupGap
from snapper.application.portfolio.reconciliation_dispatch import SpotReplayBoundaryCapture
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.config.credentials import CredentialVersion
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.models import LiveWalletReservation
from snapper.data.repository_types import VenueAccountAttemptRow
from tests.application.portfolio.test_margin_cash_fallback import _request
from tests.application.portfolio.test_margin_cash_observation import _Cycle
from tests.data import test_margin_cash_verdict_store as verdict_store
from tests.data.test_margin_capture_binding import _attempt
from tests.data.test_margin_capture_binding import _observe
from tests.data.test_margin_capture_binding import capture_database
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET

certified_verdict = verdict_store.verdict

_BOUNDARY = SpotReplayBoundaryCapture(
    wallet_public_id=WALLET,
    exchange="kraken",
    mode="live",
    session_id=SESSION,
    sequence_id=5,
    source_watermark=0,
    as_of=NOW,
    watermark_captured_at=NOW,
    request_started_at=NOW,
    request_completed_at=NOW,
    watermark_after=0,
    watermark_after_captured_at=NOW,
    watermark_unchanged=True,
)


def _watch(item: _Cycle) -> MarginCashWatch:
    """Issue a separate event on the same account sequence as the ordinary attempt."""
    return MarginCashWatch(
        item.client,
        item.request.identity.credential,
        item.request.order_changed,
        item.new_ledger_guard,
        lambda: (SESSION, 6),
    )


async def _run(
    item: _Cycle,
    *,
    watch: MarginCashWatch | None = None,
    attempt: VenueAccountAttemptRow | None = None,
    boundary: SpotReplayBoundaryCapture | None = _BOUNDARY,
) -> poll.MarginCashPublication | None:
    """Drive the production poll through its normal publication boundary."""
    return await run_margin_cash_poll(
        item.repo,
        watch or _watch(item),
        attempt or _attempt(),
        item.request.identity.state_id,
        boundary,
    )


@pytest.fixture
async def item(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Cycle]:
    """Prepare a fresh account and simulated venue without patching database operations."""
    async with capture_database(tmp_path) as repo:
        current = _Cycle(repo, await _observe(repo))

        async def advance(seconds: float) -> None:
            current.sleeps.append(seconds)
            current.at += timedelta(seconds=seconds)

        assert poll._now().tzinfo == UTC
        monkeypatch.setattr(poll, "_now", lambda: current.at)
        monkeypatch.setattr(observer, "run_kraken_margin_ledger_observation", current.ledger)
        monkeypatch.setattr(
            poll,
            "asyncio",
            SimpleNamespace(sleep=advance, to_thread=asyncio.to_thread, timeout=asyncio.timeout),
        )
        yield current


async def _decision(item: _Cycle) -> PortfolioMarginCashPendingDisposition:
    """Read the unique durable terminal decision from a new transaction."""
    async with item.repo.session() as session:
        return (await session.scalars(select(PortfolioMarginCashPendingDisposition))).one()


async def test_poll_routes_only_active_margin_spot(item: _Cycle) -> None:
    """Return control to the generic dispatcher for all other account methods.

    Given: A poll with a different exchange, mode or classification.
    When: The Kraken cash observer considers it.
    Then: No cash read or ledger ingestion is attempted.
    """
    foreign = _attempt()
    foreign["exchange"] = "kraken_futures"
    paper = _attempt()
    paper["mode"] = "paper"
    assert await _run(item, attempt=foreign) is None
    assert await _run(item, attempt=paper) is None
    with patch.object(poll, "current_margin_cash_method", return_value=None):
        assert await _run(item) is None
    assert not item.passes
    item.client.read_cut_account_id.assert_not_awaited()


async def test_missing_credential_does_not_read_a_private_account(item: _Cycle) -> None:
    """Avoid using any unbound credential.

    Given: A live account poll with no loaded key.
    When: Its active method is margin replay.
    Then: The stored weak result describes missing capture and no private read runs.
    """
    blocked = Mock()
    watch = replace(_watch(item), credential=None, on_reservation_blocked=blocked)
    result = await _run(item, watch=watch)
    assert result is not None and result.changed and result.evaluation is not None
    assert result.refresh is None
    assert result.evaluation["error"] == "capture_unavailable"
    assert not item.passes
    item.client.read_cut_account_id.assert_not_awaited()
    blocked.assert_not_called()


@pytest.mark.parametrize("scope", ["current", "missing_boundary", "old_key"])
async def test_reservation_block_is_reported_only_for_a_new_eligible_poll(
    item: _Cycle, scope: str
) -> None:
    """Keep the internal wake-up reason tied to a new cash attempt.

    Given: A committed open reservation and an otherwise current account observation.
    When: The current poll, a boundary-free poll, or a stale-key poll is run and repeated.
    Then: Only the first eligible poll reports the reservation and its public refusal stays intact.
    """
    async with item.repo.live_wallet_writer(WALLET) as session:
        session.add(
            LiveWalletReservation(wallet_id=WALLET, client_id="a", intent={}, upper_eur="1")
        )
        await session.commit()
    blocked = Mock()
    watch = replace(_watch(item), on_reservation_blocked=blocked)
    if scope == "old_key":
        key = item.request.identity.credential
        watch = replace(watch, credential=replace(key, public_id=SESSION))
    boundary = None if scope == "missing_boundary" else _BOUNDARY
    result = await _run(item, watch=watch, boundary=boundary)
    assert result is not None and result.changed and result.evaluation is not None
    assert result.evaluation["error"] == "capture_unavailable"
    assert await _run(item, watch=watch, boundary=boundary) == poll.MarginCashPublication(False)
    if scope == "current":
        blocked.assert_called_once_with(frozenset({"a"}))
    else:
        blocked.assert_not_called()
    item.client.read_cut_account_id.assert_not_awaited()


async def test_reservation_block_arms_without_replacing_a_current_verdict(
    certified_verdict: verdict_store._PreparedVerdict,
) -> None:
    """Keep the next wallet read eligible while an earlier match is current.

    Given: A committed cash match and a newer account poll with an open reservation.
    When: The balance capture is declined before the earlier certificate expires.
    Then: The exact blocker arms a reread without publishing a change to the match.
    """
    case = certified_verdict
    repository = case.repository
    request = await _request(case)
    now = case.evaluation["bus_time"]
    await repository.record_certified_margin_cash_verdict(case.evaluation, case.evidence)
    async with repository.live_wallet_writer(request.wallet_public_id) as session:
        session.add(
            LiveWalletReservation(
                wallet_id=request.wallet_public_id, client_id="a", intent={}, upper_eur="1"
            )
        )
        await session.commit()
    scope = case.pending.scope
    key = CredentialVersion(
        scope.credential_public_id,
        request.wallet_public_id,
        "kraken",
        "api_key_secret",
        scope.credential_timestamp,
    )
    blocked = Mock()
    client = Mock()
    client.read_cut_account_id = AsyncMock()
    watch = MarginCashWatch(
        client,
        key,
        lambda: False,
        lambda: lambda: False,
        lambda: (request.session_id, request.sequence_id + 1),
        blocked,
    )
    attempt = _attempt(request.sequence_id)
    attempt["wallet_public_id"] = request.wallet_public_id
    attempt["session_id"] = request.session_id
    attempt["bus_time"] = now
    boundary = replace(
        _BOUNDARY,
        wallet_public_id=request.wallet_public_id,
        session_id=request.session_id,
        sequence_id=request.sequence_id,
        as_of=now,
        watermark_captured_at=now,
        request_started_at=now,
        request_completed_at=now,
        watermark_after_captured_at=now,
    )
    with (
        patch.object(poll, "_now", return_value=now),
        patch.object(poll, "_prepare_ledger", return_value=True),
        patch.object(observer, "run_kraken_margin_ledger_observation", return_value=None),
    ):
        result = await run_margin_cash_poll(repository, watch, attempt, request.state_id, boundary)
    assert result == poll.MarginCashPublication(False)
    blocked.assert_called_once_with(frozenset({"a"}))
    client.read_cut_account_id.assert_not_awaited()
    (context,) = await repository.get_portfolio_reconciliation_read_contexts(
        [request.wallet_public_id]
    )
    assert build_portfolio_reconciliation_view(context, now).effective_status == "matched"


@pytest.mark.parametrize("event", ["missing", "foreign", "changed"])
async def test_bad_boundary_only_allows_ordinary_ingestion(item: _Cycle, event: str) -> None:
    """Never use a stale or moving prefix for a capture.

    Given: The boundary is absent, belongs to another account, or saw a fill.
    When: The key is still current.
    Then: Only one ordinary ledger pass is offered, without an invented floor.
    """
    boundary = None
    if event == "foreign":
        boundary = replace(_BOUNDARY, wallet_public_id="another")
    elif event == "changed":
        boundary = replace(_BOUNDARY, watermark_after=2, watermark_unchanged=False)
    result = await _run(item, boundary=boundary)
    assert result is not None and result.evaluation is not None
    assert result.evaluation["error"] == "capture_unavailable"
    item.client.read_cut_account_id.assert_not_awaited()
    assert item.passes == [item.at] and not item.sleeps


@pytest.mark.parametrize("cold", [False, True])
async def test_failed_first_capture_can_still_start_a_settled_window(
    item: _Cycle, cold: bool
) -> None:
    """Preserve ledger progress on a persistently non-flat live account.

    Given: An order interrupted the account reading before the first private capture.
    When: A normal ledger pass can use a fresh guard.
    Then: Only a missing initial cursor needs to wait for its own settlement floor.
    """
    item.interrupted = True
    with patch.object(
        item.repo, "get_venue_ledger_cursor", return_value=None if cold else object()
    ):
        result = await _run(item)
    assert result is not None and result.evaluation is not None
    assert result.evaluation["error"] == "order_interrupted_capture"
    assert result.refresh is None
    assert item.passes == [item.at]
    assert bool(item.sleeps) is cold
    assert not cold or item.at == NOW + timedelta(seconds=61, milliseconds=50)


async def test_rotated_credential_cannot_run_a_new_ledger_pass(item: _Cycle) -> None:
    """Revalidate the database key after waiting for settlement.

    Given: A complete capture and a key that is no longer active at ledger time.
    When: The ledger requests permission to use the original client.
    Then: No pass starts and the candidate gets a durable refusal.
    """
    with patch.object(poll, "margin_cash_key_current", return_value=False):
        result = await _run(item)
    assert result is not None and result.changed and not item.passes
    decision = await _decision(item)
    assert (decision.status, decision.reason) == ("refused", "missing_ledger_receipt")


async def test_poll_cancellation_cannot_leave_a_promotable_candidate(item: _Cycle) -> None:
    """Propagate cancellation after cleaning up the committed candidate.

    Given: The raw capture is already stored.
    When: The observer is cancelled in its wait.
    Then: The original candidate is refused and no weak or full verdict is invented.
    """
    with (
        patch.object(poll.asyncio, "sleep", side_effect=asyncio.CancelledError),
        patch.object(poll, "record_margin_cash_fallback") as weak,
        pytest.raises(asyncio.CancelledError),
    ):
        await _run(item)
    weak.assert_not_called()
    assert not item.passes
    decision = await _decision(item)
    assert (decision.status, decision.reason) == ("refused", "capture_superseded")


async def test_order_during_catalog_load_stops_promotion(item: _Cycle) -> None:
    """Use the original sticky guard all the way to the writer.

    Given: A captured account with a matching settled receipt.
    When: An order arrives while the native catalog is read.
    Then: No processor runs and the candidate is refused.
    """

    def interrupt(_: object) -> None:
        item.interrupted = True

    with (
        patch.object(poll, "margin_cash_asset_catalog", side_effect=interrupt),
        patch.object(poll, "process_margin_cash_receipt", new_callable=AsyncMock) as process,
    ):
        result = await _run(item)
    assert result is not None and result.changed
    process.assert_not_awaited()
    assert (await _decision(item)).reason == "order_interrupted_capture"


async def test_an_unbound_receipt_has_no_settlement_authority(item: _Cycle) -> None:
    """Require the very same poll and capture even for a successful receipt.

    Given: A receipt but no matching pending ID.
    When: The settlement function receives this incomplete combination.
    Then: It rejects the receipt before reading metadata or invoking the writer.
    """
    method = await current_margin_cash_method(item.repo, WALLET)
    assert method is not None
    cycle = MarginCashCycle(item.repo, item.request.identity, method, NOW, lambda: item.at)
    result = await poll._settle(
        cycle, _watch(item), MarginCashObservationResult(None, item.receipt, None)
    )
    assert result.status == "incomplete" and result.reason == "capture_superseded"


@pytest.mark.parametrize("capture_state", ["stored", "deferred", "interrupted", "expired"])
async def test_poll_retries_the_original_cash_cut_only_while_authoritative(
    item: _Cycle, capture_state: str
) -> None:
    """Keep the original cut and attempt one low-priority native proof lookup.

    Given: The settlement processor finds one covered consolidated-trade gap.
    When: The lookup stores evidence, defers, or loses the original guard.
    Then: Only proof stored under an uninterrupted fresh cut re-enters processing.
    """
    method = await current_margin_cash_method(item.repo, WALLET)
    assert method is not None
    identity = item.request.identity
    key = identity.credential
    scope = MarginCashPendingScope(
        WALLET, method.public_id, method.revision_id, "account", key.public_id, key.timestamp
    )
    gap = SpotTradeGroupGap(scope, "aggregate", frozenset({"order"}))
    before = poll.MarginCashProcessingResult(
        "incomplete", "unattributed_trade_legs", trade_group_gap=gap
    )
    matched = poll.MarginCashProcessingResult("matched")
    watch = _watch(item)
    cycle = MarginCashCycle(item.repo, identity, method, NOW, lambda: item.at)
    observation = await poll._observe(cycle, watch, _BOUNDARY)
    assert observation.pending is not None and observation.reason is None

    async def capture(
        _repo: object, _client: object, _gap: SpotTradeGroupGap, guard: Callable[[], bool]
    ) -> bool:
        """Simulate a post-lookup authority change without using the provider."""
        assert guard()
        item.at += timedelta(milliseconds=100)
        if capture_state == "interrupted":
            item.interrupted = True
        if capture_state == "expired":
            assert observation.pending is not None
            item.at = observation.pending.binding.authoritative_until
        return capture_state != "deferred"

    with (
        patch.object(poll, "margin_cash_asset_catalog", return_value=object()),
        patch.object(poll, "process_margin_cash_receipt", side_effect=[before, matched]) as process,
        patch.object(poll, "capture_spot_trade_group_evidence", side_effect=capture) as lookup,
    ):
        outcome = await poll._settle(cycle, watch, observation)
    lookup.assert_awaited_once()
    if capture_state != "stored":
        assert outcome is before
        process.assert_awaited_once()
        return
    assert outcome is matched
    initial, retried = process.await_args_list
    assert initial.args == retried.args
    assert (
        initial.kwargs["pending_capture_public_id"] == retried.kwargs["pending_capture_public_id"]
    )
    assert initial.kwargs["evaluation_sequence_id"] == retried.kwargs["evaluation_sequence_id"]
    assert retried.kwargs["evaluated_at"] > initial.kwargs["evaluated_at"]


@pytest.mark.parametrize("opening", [True, False])
async def test_committed_replay_never_republishes_or_generates_a_weak_result(
    item: _Cycle, opening: bool
) -> None:
    """Honor the writer's idempotent reply after recovering a prior commit.

    Given: The same opening or verdict was already recorded by the writer.
    When: The poll observes the writer's replay flag.
    Then: It neither announces a change nor publishes another incomplete observation.
    """
    outcome = poll.MarginCashProcessingResult(
        "opening_recorded" if opening else "matched",
        reconciliation_state_id=None if opening else 42,
        replayed=True,
    )
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(poll, "record_margin_cash_fallback") as fallback,
    ):
        assert await _run(item) == poll.MarginCashPublication(False)
    fallback.assert_not_awaited()


@pytest.mark.parametrize("conflict", [False, True])
async def test_late_order_cannot_hide_a_contradictory_capture(item: _Cycle, conflict: bool) -> None:
    """Keep the original refusal when the order counter moves after a private read.

    Given: The account read either succeeded or revealed a positive margin balance.
    When: An order starts before the settlement step can run.
    Then: The earlier contradiction takes priority over an ordinary interruption.
    """
    method = await current_margin_cash_method(item.repo, WALLET)
    assert method is not None
    cycle = MarginCashCycle(item.repo, item.request.identity, method, NOW, lambda: item.at)
    reason = "account_capture_checks_failed" if conflict else None
    item.interrupted = True
    result = await poll._settle(
        cycle, _watch(item), MarginCashObservationResult(None, item.receipt, reason)
    )
    assert result.status == "incomplete"
    assert result.reason == (reason or "order_interrupted_capture")


@pytest.mark.parametrize(
    ("early_seconds", "settled"),
    [
        (0.0012, True),
        (1.0, False),
    ],
)
async def test_poll_sleep_cushion_tolerates_uvloop_truncation_but_rejects_one_second_early(
    item: _Cycle, early_seconds: float, settled: bool
) -> None:
    """Keep both cold-cursor and capture settlement sleeps past due on 1.2 ms timer truncation.

    Given: A Kraken Spot cash poll whose event-loop sleep wakes earlier than requested.
    When: A cold-cursor fallback and a full capture poll each wake 1.2 ms or 1.0 s early.
    Then: Cold-cursor wakes past due on 1.2 ms truncation, and capture settles only on 1.2 ms.

    Args:
        item: Simulated Kraken Spot cash poll harness with real SQLite persistence.
        early_seconds: Amount of time subtracted from each requested sleep duration.
        settled: Whether the capture must pass the post-sleep settlement check.
    """

    async def truncated_sleep(seconds: float) -> None:
        item.sleeps.append(seconds)
        item.at += timedelta(seconds=seconds - early_seconds)

    due = NOW + timedelta(seconds=61)
    item.at = NOW
    item.interrupted = True
    with (
        patch.object(poll.asyncio, "sleep", side_effect=truncated_sleep),
        patch.object(item.repo, "get_venue_ledger_cursor", return_value=None),
    ):
        await _run(item)
    assert item.sleeps == [pytest.approx(61.05)]
    assert (item.at >= due) is settled

    item.sleeps.clear()
    item.passes.clear()
    item.at = NOW + timedelta(seconds=2, microseconds=125_000)
    capture_due = item.at + timedelta(seconds=61)
    assert item.receipt is not None
    item.receipt = replace(
        item.receipt,
        pass_started_at=capture_due,
        observed_at=capture_due,
        window_end_second=int(capture_due.timestamp()) - 60,
    )
    item.interrupted = False
    with (
        patch.object(poll.asyncio, "sleep", side_effect=truncated_sleep),
        patch.object(poll, "margin_cash_asset_catalog", return_value=None),
    ):
        await _run(item)
    decision = await _decision(item)
    expected_reason = "native_cash_asset_catalog_missing" if settled else "settlement_interrupted"
    assert (decision.status, decision.reason) == ("refused", expected_reason)


@pytest.mark.parametrize(
    ("reason", "retry"),
    [
        ("ledger_backlog", True),
        ("missing_ledger_receipt", True),
        ("cash_write_timed_out", True),
        ("time_limit_reached", True),
        ("ledger_permission_missing", False),
        ("operator_review_required", False),
        ("account_reads_paused", False),
        ("account_capture_checks_failed", False),
        ("private response", False),
    ],
)
async def test_suppressed_fallback_exposes_only_recognized_reasons(
    item: _Cycle, reason: str, retry: bool
) -> None:
    """Keep unknown failures private and permanent failures on the usual schedule.

    Given: The current verdict suppresses a weak observation.
    When: The executor asks whether to refresh the account early.
    Then: Only temporary failures qualify and the diagnostic contains an allowlisted code.
    """
    outcome = poll.MarginCashProcessingResult("incomplete", reason)
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(
            poll, "record_margin_cash_fallback", return_value=poll.PreservedMarginCashVerdict(1)
        ),
        patch.object(poll, "logger") as log,
    ):
        result = await _run(item)
    assert result is not None and not result.changed and result.evaluation is None
    assert (result.refresh is not None) is retry
    safe = "unknown" if reason == "private response" else reason
    log.info.assert_called_once_with("Kraken cash fallback not published ({})", safe)


async def test_failed_balance_read_can_request_a_fresh_scoped_observation(item: _Cycle) -> None:
    """Retain a stale-visible balance until a new snapshot succeeds.

    Given: A bound failed balance read with no usable capture.
    When: An incomplete result is written.
    Then: An early observation is requested but order, permission and scope guards still apply.
    """
    attempt = _attempt(6)
    attempt.update(
        {
            "balance_status": "error",
            "balances_json": None,
            "balance_observed_at": None,
            "authoritative_until": None,
        }
    )
    state_id = await item.repo.record_venue_account_snapshot(attempt)
    result = await run_margin_cash_poll(item.repo, _watch(item), attempt, state_id, None)
    assert result is not None and result.changed and result.refresh is not None
    refresh = result.refresh
    item.interrupted = True
    assert not await refresh.allowed()
    item.interrupted = False
    with patch.object(item.repo, "get_venue_ledger_cursor") as cursor:
        cursor.return_value = SimpleNamespace(evidence_status="ledger_permission_missing")
        assert not await refresh.allowed()
        cursor.return_value = None
        with patch.object(poll, "current_margin_cash_method", return_value=None):
            assert not await refresh.allowed()
        with patch.object(poll, "margin_cash_key_current", return_value=False):
            assert not await refresh.allowed()
        assert await refresh.allowed()
        interrupted = replace(refresh.watch, order_changed=Mock(side_effect=[False, True]))
        assert not await replace(refresh, watch=interrupted).allowed()
    cursor.assert_awaited_with(WALLET, "kraken", "live")


async def test_refresh_requires_the_original_active_account_state(item: _Cycle) -> None:
    """Keep the request bound to the exact poll across the refresh delay.

    Given: A transient failure whose fallback was suppressed.
    When: Another wallet, exchange or mode reports a state and the original poll is superseded.
    Then: Only the original state id qualifies, and only while it remains active.
    """
    outcome = poll.MarginCashProcessingResult("incomplete", "ledger_backlog")
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(
            poll, "record_margin_cash_fallback", return_value=poll.PreservedMarginCashVerdict(1)
        ),
    ):
        result = await _run(item)
    assert result is not None and result.refresh is not None
    refresh = result.refresh
    assert refresh.state_id == item.request.identity.state_id
    other_wallet = _attempt(6)
    other_wallet["wallet_public_id"] = SESSION
    other_exchange = _attempt(7)
    other_exchange["exchange"] = "kraken_futures"
    other_mode = _attempt(8)
    other_mode["mode"] = "paper"
    for attempt in (other_wallet, other_exchange, other_mode):
        state_id = await item.repo.record_venue_account_snapshot(attempt)
        assert not await replace(refresh, state_id=state_id).allowed()
    assert await refresh.allowed()
    await item.repo.record_venue_account_snapshot(_attempt(9))
    assert not await refresh.allowed()


async def test_transient_fallback_timeout_keeps_refresh_without_publication(item: _Cycle) -> None:
    """Preserve the early read without announcing an unconfirmed fallback.

    Given: A timeout while writing a cash verdict.
    When: The subsequent fallback write also times out.
    Then: The original poll can request a new observation and only a safe reason is logged.
    """
    outcome = poll.MarginCashProcessingResult("incomplete", "cash_write_timed_out")
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(
            poll, "record_margin_cash_fallback", side_effect=TimeoutError("private response")
        ) as fallback,
        patch.object(poll, "logger") as log,
    ):
        result = await _run(item)
    fallback.assert_awaited_once()
    assert result is not None and not result.changed and result.evaluation is None
    assert result.refresh is not None and await result.refresh.allowed()
    log.warning.assert_called_once_with("Kraken cash fallback timed out ({})", outcome.reason)
    log.info.assert_not_called()


async def test_nontransient_fallback_timeout_reaches_executor(item: _Cycle) -> None:
    """Preserve executor failure accounting on the ordinary timeout path.

    Given: A permanent ledger permission refusal.
    When: The fallback write times out.
    Then: The original exception reaches the executor without a refresh or a second diagnostic.
    """
    outcome = poll.MarginCashProcessingResult("incomplete", "ledger_permission_missing")
    failure = TimeoutError("private response")
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(poll, "record_margin_cash_fallback", side_effect=failure),
        patch.object(poll, "logger") as log,
        pytest.raises(TimeoutError) as raised,
    ):
        await _run(item)
    assert raised.value is failure
    log.warning.assert_not_called()
    log.info.assert_not_called()


async def test_discarded_transient_poll_does_not_schedule_a_refresh(item: _Cycle) -> None:
    """Drop a stale poll before the observer can arm a fresh read.

    Given: The transient failure belongs to an old poll.
    When: The fallback discards it without preserving a current verdict.
    Then: The scheduler has no early refresh request.
    """
    outcome = poll.MarginCashProcessingResult("incomplete", "ledger_backlog")
    with (
        patch.object(poll, "_run_cycle", return_value=outcome),
        patch.object(poll, "record_margin_cash_fallback", return_value=None),
    ):
        assert await _run(item) == poll.MarginCashPublication(False)
