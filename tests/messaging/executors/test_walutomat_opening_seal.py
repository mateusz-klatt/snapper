"""Exercise the path from two fresh passes to immutable anchor storage."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from sqlalchemy.exc import DBAPIError

from snapper.application.portfolio import walutomat_opening_proof
from snapper.application.portfolio.spot_anchor_assembly import venue_history_tip_from_raw
from snapper.application.portfolio.spot_anchor_bootstrap import SpotAnchorObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.implementations.walutomat import WalutomatExchangeClient
from snapper.messaging.executors.base import _PortfolioReconciliationWork
from snapper.messaging.executors.base import _SpotAnchorCursorCapture
from snapper.messaging.executors.walutomat import WalutomatOrderExecutor
from tests.application.portfolio.test_spot_anchor_bootstrap import _BASELINE
from tests.messaging.executors.test_executor_account_observer import _anchor_boundary
from tests.messaging.executors.test_walutomat_executor import _native_balance_row
from tests.messaging.executors.test_walutomat_executor import _sample_clean_population
from tests.messaging.executors.test_walutomat_executor import _sample_credential_version
from tests.messaging.executors.test_walutomat_executor import _sample_history_window

_NOW = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)


def _executor(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[WalutomatOrderExecutor, MagicMock, MagicMock]:
    """Use only the synthetic filled order, venue and account in the test fixture."""
    settings = SimpleNamespace(
        db_url="sqlite:///:memory:",
        zmq_broker_xpub="tcp://127.0.0.1:5555",
        zmq_broker_xsub="tcp://127.0.0.1:5556",
        master_password="test",
    )
    monkeypatch.setattr("snapper.messaging.executors.base.get_settings", lambda: settings)
    revision = _sample_credential_version()
    executor = WalutomatOrderExecutor(wallet_public_id=revision.wallet_public_id)
    executor._credential_version = revision
    tip, window = _sample_history_window()
    client = MagicMock(spec=WalutomatExchangeClient)
    client.read_account_history_tip = AsyncMock(return_value=tip)
    client.read_native_balances = AsyncMock(
        return_value=[_native_balance_row("EUR"), _native_balance_row("PLN", "0.00")]
    )
    client.read_active_orders_for_scan = AsyncMock(return_value=())
    client.read_account_history_back_to = AsyncMock(return_value=window)
    repo = MagicMock(spec=SQLAlchemyRepository)
    repo.get_spot_reconciliation_anchor = AsyncMock(return_value=None)
    repo.get_spot_anchor_owned_order_population = AsyncMock(return_value=_sample_clean_population())
    repo.record_spot_reconciliation_anchor = AsyncMock(return_value=42)
    executor.exchange_client = client
    executor.repository = repo
    return executor, client, repo


def _evidence() -> tuple[_PortfolioReconciliationWork, SpotAnchorObservation]:
    """Combine the scan's EUR/PLN history with an otherwise certifiable bootstrap."""
    wallet = _sample_credential_version().wallet_public_id
    tip, _ = _sample_history_window()
    boundary = replace(
        _anchor_boundary(),
        wallet_public_id=wallet,
        exchange="walutomat",
        source_watermark=1,
        watermark_after=1,
    )
    work = _PortfolioReconciliationWork(
        state_id=1,
        identity=(wallet, "walutomat", "live", boundary.session_id, boundary.sequence_id),
        position_capability=CapabilityStatus.NOT_APPLICABLE,
        boundary=boundary,
        cursor_capture=_SpotAnchorCursorCapture(tip=tip, requested_at=_NOW, observed_at=_NOW),
        history_capture=None,
    )
    totals = {"EUR": Decimal("10"), "PLN": Decimal("-0.00")}
    reserved = dict.fromkeys(totals, Decimal("0"))
    observation = replace(
        _BASELINE,
        wallet_public_id=wallet,
        session_id=boundary.session_id,
        sequence_id=boundary.sequence_id,
        balances_1=totals,
        balances_2=dict(totals),
        balances_reserved=reserved,
        balances_reserved_2=dict(reserved),
        tip_0=venue_history_tip_from_raw(tip),
        tip_1_item_id=tip.item_id,
        precision_certified=dict.fromkeys(totals, True),
        execution_witnesses={1: frozenset({tip.item_id})},
        ownership=_sample_clean_population(),
        ownership_guarantee_version=None,
    )
    return work, observation


async def _review_fixture(executor: WalutomatOrderExecutor, monkeypatch: pytest.MonkeyPatch) -> str:
    """Pin only the digest produced by these two synthetic passes for this test."""
    pair = await executor.run_verified_opening_history_scan(end_item_id=500)
    assert pair.verified_clean
    digest = pair.first.scan_digest
    monkeypatch.setattr(
        walutomat_opening_proof, "REVIEWED_WALUTOMAT_OPENING_DIGESTS", frozenset({digest})
    )
    return digest


def test_second_read_requires_unique_exact_venue_splits() -> None:
    """Require the same exact decimal evidence again during certification.

    Given: A complete native currency row.
    When: A repeat read duplicates it, loses precision or disagrees on availability.
    Then: No rounded or overwritten value can enter the opening.
    """
    read = WalutomatOrderExecutor._spot_anchor_second_read
    row = _native_balance_row("EUR")
    assert read([row]) == ({"EUR": Decimal("10")}, {"EUR": Decimal("0")})
    with pytest.raises(ValueError, match="duplicate currency"):
        read([row, row])
    with pytest.raises(ValueError, match="missing exact decimal"):
        read([replace(row, total_decimal=None)])
    assert read([replace(row, numeric_provenance="legacy_float")]) == ({}, None)
    assert read([replace(row, free_decimal="9.00")]) == ({}, None)


@pytest.mark.asyncio
async def test_seal_uses_new_pair_and_persists_scoped_provenance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the original review separate from fresh opening observations.

    Given: A digest reviewed for a particular wallet and history tip.
    When: A new pair of scans agrees with the current opening observation.
    Then: The executor submits that binding once and records its digest in the provenance.
    """
    executor, client, repo = _executor(monkeypatch)
    work, observation = _evidence()
    digest = await _review_fixture(executor, monkeypatch)
    review = MagicMock(wraps=walutomat_opening_proof.reviewed_walutomat_opening)
    monkeypatch.setattr(walutomat_opening_proof, "reviewed_walutomat_opening", review)
    gather = AsyncMock(return_value=observation)
    monkeypatch.setattr(executor, "_gather_spot_anchor_observation", gather)
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    gather.assert_awaited_once_with(work, _NOW)
    assert client.read_account_history_back_to.await_count == 4
    repo.record_spot_reconciliation_anchor.assert_awaited_once()
    written = repo.record_spot_reconciliation_anchor.await_args
    assert written.args[0]["balances_json"] == '{"EUR":"10","PLN":"0"}'
    assert written.args[0]["provenance"] == f"walutomat-window-v1:{digest}:genesis"
    guard = written.kwargs["opening_guard"]
    assert guard.population is observation.ownership
    assert guard.revision == _sample_credential_version()
    assert guard.scan_digest == digest
    review.assert_called_once()
    assert review.call_args is not None
    assert guard.binding is review.call_args.args[0].first._opening_binding
    assert guard.binding.scan_digest == digest
    assert observation.ownership_guarantee_version is None
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    repo.record_spot_reconciliation_anchor.assert_awaited_once()
    assert client.read_account_history_back_to.await_count == 4


@pytest.mark.asyncio
async def test_clean_unreviewed_scan_retries_at_same_tip_after_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A clean scan for a different digest cannot exhaust the current tip.

    Given: A reviewed digest and different clean command evidence at the same tip.
    When: The reviewed population becomes available during the retry cooldown.
    Then: The executor waits, performs two fresh passes and seals exactly once.

    Args:
        monkeypatch: Isolate the reviewed scan, observer and monotonic clock.
    """
    executor, client, repo = _executor(monkeypatch)
    work, observation = _evidence()
    digest = await _review_fixture(executor, monkeypatch)
    other = _sample_clean_population()
    other["commands"][0]["public_id"] = "different-command"
    repo.get_spot_anchor_owned_order_population.return_value = other
    unreviewed = await executor.run_verified_opening_history_scan(end_item_id=500)
    assert unreviewed.verified_clean and unreviewed.first.scan_digest != digest
    client.read_account_history_back_to.reset_mock()
    gather = AsyncMock(return_value=observation)
    monkeypatch.setattr(executor, "_gather_spot_anchor_observation", gather)
    clock = SimpleNamespace(monotonic=MagicMock(return_value=100.0))
    monkeypatch.setattr("snapper.messaging.executors.walutomat.time", clock)
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    assert executor._last_verified_scan_key is None
    assert executor._next_opening_scan_retry_at == 700.0
    repo.get_spot_anchor_owned_order_population.return_value = _sample_clean_population()
    clock.monotonic.return_value = 699.0
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    assert client.read_account_history_back_to.await_count == 2
    gather.assert_not_awaited()
    repo.record_spot_reconciliation_anchor.assert_not_awaited()
    clock.monotonic.return_value = 700.0
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    assert client.read_account_history_back_to.await_count == 4
    gather.assert_awaited_once_with(work, _NOW)
    repo.record_spot_reconciliation_anchor.assert_awaited_once()
    assert executor._last_verified_scan_key is not None
    assert executor._next_opening_scan_retry_at is None


@pytest.mark.asyncio
async def test_reviewed_digest_without_binding_cannot_start_a_seal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A public scan summary is insufficient to guard an insert.

    Given: A reviewed pair whose first report lost its private binding.
    When: The executor handles the otherwise successful scan.
    Then: No seal reads or writes occur and the tip remains eligible for retry.

    Args:
        monkeypatch: Supply only synthetic scan and observer data.
    """
    executor, _, repo = _executor(monkeypatch)
    work, observation = _evidence()
    await _review_fixture(executor, monkeypatch)
    pair = await executor.run_verified_opening_history_scan(end_item_id=500)
    missing = replace(pair, first=replace(pair.first, _opening_binding=None))
    monkeypatch.setattr(
        executor, "run_verified_opening_history_scan", AsyncMock(return_value=missing)
    )
    gather = AsyncMock(return_value=observation)
    monkeypatch.setattr(executor, "_gather_spot_anchor_observation", gather)
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    gather.assert_not_awaited()
    repo.record_spot_reconciliation_anchor.assert_not_awaited()
    assert executor._last_verified_scan_key is None
    assert executor._next_opening_scan_retry_at is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        "missing",
        "population",
        "client",
        "repository",
        "wallet",
        "key",
        "changed_tip",
        "margin",
        "write",
    ],
)
async def test_seal_rechecks_after_gather_and_retries_with_fresh_evidence(
    failure: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow a new attempt after a refused opening or failed commit.

    Given: A previously reviewed digest and two fresh scans.
    When: The evidence changes, certification fails or the write is refused.
    Then: The executor leaves the tip uncached and schedules a fresh scan after cooldown.
    """
    executor, client, repo = _executor(monkeypatch)
    work, observation = _evidence()
    await _review_fixture(executor, monkeypatch)
    revision = _sample_credential_version()

    async def gather(
        current: _PortfolioReconciliationWork, evaluated_at: datetime
    ) -> SpotAnchorObservation | None:
        assert current is work and evaluated_at == _NOW
        if failure == "client":
            executor.exchange_client = MagicMock(spec=WalutomatExchangeClient)
        if failure == "repository":
            executor.repository = MagicMock(spec=SQLAlchemyRepository)
        if failure == "wallet":
            executor.wallet_public_id = "other-wallet"
        if failure == "key":
            executor._credential_version = replace(revision, public_id="rotated")
        if failure == "write":
            repo.record_spot_reconciliation_anchor.side_effect = RuntimeError("guard refused")
        return {
            "missing": None,
            "population": replace(observation, ownership=None),
            "changed_tip": replace(observation, tip_1_item_id=501),
            "margin": replace(observation, margin_signal=True),
        }.get(failure, observation)

    monkeypatch.setattr(executor, "_gather_spot_anchor_observation", gather)
    await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    assert repo.record_spot_reconciliation_anchor.await_count == int(failure == "write")
    assert executor._last_verified_scan_key is None
    assert executor._next_opening_scan_retry_at is not None
    assert not executor._opening_scan_in_flight
    assert client.read_account_history_back_to.await_count == 4


class _DriverError(Exception):
    """Driver error with a PostgreSQL state and text that must never be logged."""

    def __init__(self, sqlstate: str) -> None:
        """Keep the state where the PostgreSQL driver reports it."""
        super().__init__("PRIVATE_DRIVER_TEXT")
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        (
            walutomat_opening_proof.WalutomatOpeningRefusedError("wallet_busy", "PRIVATE_TEXT"),
            "wallet_busy",
        ),
        (
            walutomat_opening_proof.WalutomatOpeningRefusedError(
                "population_changed", "PRIVATE_TEXT"
            ),
            "population_changed",
        ),
        (DBAPIError("PRIVATE_SQL", {}, _DriverError("55P03")), "sources_busy"),
        (DBAPIError("PRIVATE_SQL", {}, _DriverError("08006")), "opening_scan_failed"),
        (RuntimeError("PRIVATE_TEXT"), "opening_scan_failed"),
        (TimeoutError("PRIVATE_TEXT"), "scan_timeout"),
    ],
)
async def test_refused_write_logs_a_fixed_reason_and_keeps_the_pause(
    failure: Exception,
    reason: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Name the refusal in the log without its message and keep the ten-minute pause.

    Given: A reviewed opening whose insertion ends with a refusal or a database error.
    When: The executor handles the failed attempt.
    Then: One warning carries the fixed reason and the error type only, and the next
        attempt waits for the usual pause.
    """
    executor, _, repo = _executor(monkeypatch)
    work, observation = _evidence()
    await _review_fixture(executor, monkeypatch)
    monkeypatch.setattr(
        executor, "_gather_spot_anchor_observation", AsyncMock(return_value=observation)
    )
    monkeypatch.setattr(
        "snapper.messaging.executors.walutomat.time", SimpleNamespace(monotonic=lambda: 100.0)
    )
    repo.record_spot_reconciliation_anchor.side_effect = failure
    warnings: list[str] = []
    sink_id = logger.add(lambda message: warnings.append(str(message)), level="WARNING")
    try:
        await executor._maybe_bootstrap_spot_anchor(work, _NOW)
    finally:
        logger.remove(sink_id)
    [warning] = warnings
    assert f"reason={reason} error_type={type(failure).__name__}" in warning
    assert "PRIVATE" not in warning
    assert executor._next_opening_scan_retry_at == 700.0
    assert executor._last_verified_scan_key is None
