"""Transactional checks for a reviewed Walutomat opening on synthetic account data."""

from collections.abc import AsyncIterator
from contextlib import nullcontext
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import PropertyMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import walutomat_opening_proof
from snapper.application.portfolio.walutomat_venue_scan import _population_digest
from snapper.application.portfolio.walutomat_venue_scan import _WalutomatOpeningBinding
from snapper.config.credentials import CredentialVersion
from snapper.data import repository as repository_module
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import WalutomatOpeningGuard
from snapper.data.repository_types import SpotReconciliationAnchorRow
from tests.data.test_spot_anchor_owned_order_population_repository import _candidate_history
from tests.data.test_spot_anchor_owned_order_population_repository import _persist
from tests.data.test_spot_anchor_owned_order_population_repository import _Scope
from tests.data.test_spot_anchor_owned_order_population_repository import _venue_event
from tests.data.test_spot_reconciliation_anchor_repository import _OTHER_WALLET
from tests.data.test_spot_reconciliation_anchor_repository import _SESSION
from tests.data.test_spot_reconciliation_anchor_repository import _T0
from tests.data.test_spot_reconciliation_anchor_repository import _WALLET
from tests.data.test_spot_reconciliation_anchor_repository import _anchor
from tests.data.test_spot_reconciliation_anchor_repository import _repo
from tests.data.test_spot_reconciliation_anchor_repository import _seed_scope
from tests.data.test_venue_account_repository import _attempt_row

_DIGEST = "a" * 64
_PREFIX = f"walutomat-window-v1:{_DIGEST}:"
_RAW_BALANCE = (
    '{"currency":"PLN","total":25.0,"free":25.0,"used":0.0,'
    '"total_decimal":"25.00","free_decimal":"25.00","used_decimal":"0.00",'
    '"numeric_provenance":"venue_raw"}'
)

_REASONS = {
    "guard required": "guard_required",
    "digest is not reviewed": "digest_not_reviewed",
    "provenance mismatch": "provenance",
    "guard scope mismatch": "guard_scope",
    "credential scope mismatch": "credential_scope",
    "scan scope mismatch": "scan_scope",
    "scan balances mismatch": "scan_balances",
    "order population changed": "population_changed",
    "credential changed": "credential_changed",
    "balance observation changed": "balance_observation_changed",
    "not the committed execution tip": "execution_watermark",
    "wallet is busy": "wallet_busy",
}


@dataclass(frozen=True, slots=True)
class _Opening:
    """One synthetic live-mode opening before the guarded insert."""

    repo: SQLAlchemyRepository
    anchor: SpotReconciliationAnchorRow
    guard: WalutomatOpeningGuard


@pytest.fixture
async def opening(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Opening]:
    """Build matching public evidence with a test-only reviewed digest."""
    monkeypatch.setattr(
        walutomat_opening_proof, "REVIEWED_WALUTOMAT_OPENING_DIGESTS", frozenset({_DIGEST})
    )
    repo = await _repo(tmp_path)
    try:
        key = await repo.create_wallet_credential(
            wallet_public_id=_WALLET,
            exchange="walutomat",
            credential_type="rsa_pem",
            encrypted_payload="synthetic",
            label=None,
            session_id=_SESSION,
            sequence_id=3,
            timestamp=_T0 - timedelta(hours=1),
            reconciliation_method="spot_execution_replay",
        )
        revision = CredentialVersion(
            public_id=key["public_id"],
            wallet_public_id=_WALLET,
            exchange="walutomat",
            credential_type="rsa_pem",
            timestamp=key["timestamp"],
        )
        state_id = await repo.record_venue_account_snapshot(
            _attempt_row(
                datetime.now(UTC) - timedelta(seconds=2),
                wallet_public_id=_WALLET,
                exchange="walutomat",
                balances_json=f"[{_RAW_BALANCE}]",
                position_status="not_applicable",
                open_positions_json=None,
            )
        )
        state = await repo.get_venue_account_state_version(state_id)
        assert state is not None
        await _seed_scope(repo, 1, exchange="walutomat")
        anchor = _anchor(source_watermark=1)
        anchor["exchange"] = "walutomat"
        anchor["venue_cursor_scheme"] = "walutomat:api-v2.0.0:account/history:v1"
        anchor["balances_json"] = '{"PLN":"25"}'
        anchor["venue_account_state_public_id"] = state["public_id"]
        anchor["balance_observation_id"] = state["current_attempt_observation_id"]
        anchor["provenance"] = _PREFIX + "genesis"
        population = await repo.get_spot_anchor_owned_order_population(_WALLET, "walutomat", "live")
        binding = _WalutomatOpeningBinding(
            scan_digest=_DIGEST,
            wallet_public_id=_WALLET,
            mode="live",
            credential_public_id=revision.public_id,
            credential_revision_timestamp=revision.timestamp,
            credential_type=revision.credential_type,
            end_item_id=int(anchor["venue_cursor_value"]),
            population_digest=_population_digest(population),
            totals=(("PLN", Decimal("25")),),
            reserved=(("PLN", Decimal("0")),),
        )
        yield _Opening(repo, anchor, WalutomatOpeningGuard(population, revision, _DIGEST, binding))
    finally:
        await repo.engine.dispose()


async def _refused(opening: _Opening, guard: WalutomatOpeningGuard | None, reason: str) -> None:
    """Require a refusal with its own reason code and no stored opening."""
    with pytest.raises(
        walutomat_opening_proof.WalutomatOpeningRefusedError, match=reason
    ) as refusal:
        await opening.repo.record_spot_reconciliation_anchor(opening.anchor, opening_guard=guard)
    assert refusal.value.reason == _REASONS[reason]
    stored = await opening.repo.get_spot_reconciliation_anchor(
        _WALLET, opening.anchor["exchange"], opening.anchor["mode"]
    )
    assert stored is None


@pytest.mark.parametrize(
    "suffix",
    ("genesis", "windowed", "genesis:external_observed", "windowed:external_observed"),
)
async def test_reviewed_opening_is_idempotent(opening: _Opening, suffix: str) -> None:
    """Store each reviewed window form exactly once.

    Given: The original account observation, public revision and order population.
    When: The reviewed opening is inserted and then replayed without the guard.
    Then: The stored evidence and physical row id remain identical.
    """
    repo, anchor = opening.repo, opening.anchor
    anchor["provenance"] = _PREFIX + suffix
    row_id = await repo.record_spot_reconciliation_anchor(anchor, opening_guard=opening.guard)
    assert await repo.get_spot_reconciliation_anchor(_WALLET, "walutomat", "live") == anchor
    assert await repo.record_spot_reconciliation_anchor(anchor.copy()) == row_id


async def test_missing_guard_or_unreviewed_digest_refused(opening: _Opening) -> None:
    """Require both the guard and an exact review.

    Given: A scoped opening with otherwise current evidence.
    When: The guard is absent or the provenance and guard agree on an unreviewed digest.
    Then: Neither attempt creates an opening.
    """
    await _refused(opening, None, "guard required")
    opening.anchor["provenance"] = "spot_anchor_bootstrap:v1:walutomat:genesis"
    await _refused(opening, None, "guard required")
    unreviewed = replace(opening.guard, scan_digest="b" * 64)
    opening.anchor["provenance"] = f"walutomat-window-v1:{unreviewed.scan_digest}:windowed"
    await _refused(opening, unreviewed, "digest is not reviewed")


@pytest.mark.parametrize(
    "provenance",
    (
        "spot_anchor_bootstrap:v1:walutomat:genesis",
        "walutomat-window-v1:" + "b" * 64 + ":genesis",
        _PREFIX + "unknown",
        _PREFIX + "windowed:external_observed:external_observed",
    ),
)
async def test_guard_rejects_mismatched_provenance(opening: _Opening, provenance: str) -> None:
    """Bind the reviewed digest to the complete provenance.

    Given: A guard with an approved digest.
    When: The anchor carries a different origin, digest or suffix.
    Then: The repository rejects the opening before insertion.
    """
    opening.anchor["provenance"] = provenance
    await _refused(opening, opening.guard, "provenance mismatch")


@pytest.mark.parametrize(("exchange", "mode"), (("kraken", "live"), ("walutomat", "paper")))
async def test_guard_rejects_another_scope(opening: _Opening, exchange: str, mode: str) -> None:
    """Keep the guard specific to Walutomat live accounts.

    Given: A reviewed Walutomat scan.
    When: A writer attaches its guard to another exchange or mode.
    Then: The account remains without an anchor.
    """
    opening.anchor["exchange"] = exchange
    opening.anchor["mode"] = mode
    await _refused(opening, opening.guard, "guard scope mismatch")


async def test_guard_requires_original_credential_scope(opening: _Opening) -> None:
    """Reject a revision from a different wallet.

    Given: The correct public credential id and timestamp.
    When: Its reported wallet differs from the opening wallet.
    Then: A matching id alone cannot authorize an insert.
    """
    revision = opening.guard.revision
    assert isinstance(revision, CredentialVersion)
    foreign = replace(revision, wallet_public_id=_OTHER_WALLET)
    await _refused(opening, replace(opening.guard, revision=foreign), "credential scope mismatch")


async def test_guard_rechecks_the_reviewed_scope_at_insert(opening: _Opening) -> None:
    """Keep the original scan, even if a caller supplies a matching public digest.

    Given: One approved scan and an otherwise acceptable live opening.
    When: The scan is from another wallet or the history tip, totals or population change.
    Then: The insertion transaction refuses to borrow that approval.
    """
    guard = opening.guard
    binding = guard.binding
    foreign = replace(binding, wallet_public_id=_OTHER_WALLET)
    await _refused(opening, replace(guard, binding=foreign), "scan scope mismatch")
    moved = replace(binding, end_item_id=binding.end_item_id + 1)
    await _refused(opening, replace(guard, binding=moved), "scan scope mismatch")
    population = replace(binding, population_digest="b" * 64)
    await _refused(opening, replace(guard, binding=population), "order population changed")
    totals = replace(binding, totals=(("PLN", Decimal("26")),))
    await _refused(opening, replace(guard, binding=totals), "scan balances mismatch")
    opening.anchor["balances_json"] = '{"PLN":"26"}'
    await _refused(opening, replace(guard, binding=totals), "scan balances mismatch")


async def test_observed_currency_must_be_unique_and_exact(opening: _Opening) -> None:
    """Keep the original serialized observer payload independently replayable.

    Given: A stored balance with a faithful split and an exact reviewed total.
    When: A duplicate row or a different available amount would be hidden by a totals map.
    Then: The insertion check rejects the full payload.
    """
    check = opening.repo._check_walutomat_binding
    with pytest.raises(RuntimeError, match="scan balances mismatch"):
        check(opening.anchor, opening.guard, f"[{_RAW_BALANCE},{_RAW_BALANCE}]")
    different = _RAW_BALANCE.replace('"free":25', '"free":24').replace(
        '"free_decimal":"25', '"free_decimal":"24'
    )
    with pytest.raises(RuntimeError, match="scan balances mismatch"):
        check(opening.anchor, opening.guard, f"[{different}]")


async def test_guard_detects_credential_rotation(opening: _Opening) -> None:
    """Pin the exact still-active public credential revision.

    Given: A scan completed with one credential.
    When: That credential rotates before insertion.
    Then: The original revision can no longer seal an opening.
    """
    await opening.repo.rotate_wallet_credential(
        credential_public_id=opening.guard.revision.public_id,
        encrypted_payload="rotated-synthetic",
        label=None,
        session_id=_SESSION,
        sequence_id=4,
        timestamp=_T0,
    )
    await _refused(opening, opening.guard, "credential changed")


async def test_guard_detects_new_attempt_with_retained_balance(opening: _Opening) -> None:
    """Keep an earlier successful balance from passing after an observer failure.

    Given: A successful observation used by the opening.
    When: A newer failed attempt retains the old payload on the same state identity.
    Then: The current attempt must still match or insertion fails.
    """
    state_id = await opening.repo.record_venue_account_snapshot(
        _attempt_row(
            datetime.now(UTC),
            wallet_public_id=_WALLET,
            exchange="walutomat",
            balance_status="error",
            balances_json=None,
            authoritative_until=None,
            position_status="not_applicable",
            open_positions_json=None,
            error="synthetic failure",
            sequence_id=2,
        )
    )
    state = await opening.repo.get_venue_account_state_version(state_id)
    assert state is not None
    assert (
        state["balance_payload_source_observation_id"] == opening.anchor["balance_observation_id"]
    )
    assert state["current_attempt_observation_id"] != opening.anchor["balance_observation_id"]
    await _refused(opening, opening.guard, "balance observation changed")


async def test_guard_refuses_expired_balance_before_insertion(opening: _Opening) -> None:
    """A slow recheck cannot turn an expired balance observation into the opening."""
    with patch("snapper.data.repository.datetime", wraps=datetime) as clock:
        clock.now.return_value = datetime.now(UTC) + timedelta(minutes=6)
        await _refused(opening, opening.guard, "balance observation changed")


async def test_guard_detects_wrong_state_and_observation(opening: _Opening) -> None:
    """Bind both identities even when a fresh balance exists.

    Given: An observed account with an active state.
    When: The anchor names a different state or balance observation.
    Then: The repository rejects both substitutions.
    """
    state_id = opening.anchor["venue_account_state_public_id"]
    opening.anchor["venue_account_state_public_id"] = str(uuid7())
    await _refused(opening, opening.guard, "balance observation changed")
    opening.anchor["venue_account_state_public_id"] = state_id
    opening.anchor["balance_observation_id"] += 1
    await _refused(opening, opening.guard, "balance observation changed")


async def test_guard_detects_new_command_event_without_order_change(opening: _Opening) -> None:
    """Compare the full original command evidence after the venue scan.

    Given: A failed command in the original ownership snapshot.
    When: A later event links to it without changing any order or command row.
    Then: The changed command evidence prevents insertion.
    """
    scope = _Scope(opening.repo, _SESSION, _WALLET, _OTHER_WALLET)
    command_id = str(uuid7())
    await _persist(scope, *_candidate_history(scope, command_id, str(uuid7())))
    original = await opening.repo.get_spot_anchor_owned_order_population(
        _WALLET, "walutomat", "live"
    )
    guard = replace(opening.guard, population=original)
    await _persist(scope, _venue_event(scope, "order_accepted", command_public_id=command_id))
    current = await opening.repo.get_spot_anchor_owned_order_population(
        _WALLET, "walutomat", "live"
    )
    assert current["owned_order_ids"] == original["owned_order_ids"]
    assert current["commands"][0]["row_id"] == original["commands"][0]["row_id"]
    assert current["commands"][0]["candidate"] != original["commands"][0]["candidate"]
    await _refused(opening, guard, "order population changed")


async def test_guard_preserves_execution_watermark_check(opening: _Opening) -> None:
    """Keep the committed execution tip check on the guarded path.

    Given: Valid reviewed evidence and one execution.
    When: The writer attempts to seal a different execution watermark.
    Then: The repository refuses to persist the anchor.
    """
    opening.anchor["source_watermark"] = 2
    await _refused(opening, opening.guard, "not the committed execution tip")


@pytest.mark.parametrize(
    ("answers", "available"),
    (
        ([True], True),
        ([False, False, True], True),
        ([False] * repository_module._WALUTOMAT_OPENING_FENCE_TRIES, False),
    ),
)
async def test_postgresql_guard_tries_the_wallet_fence(
    opening: _Opening, answers: list[bool], available: bool
) -> None:
    """Wait a bounded time for a wallet writer without queueing for its lock.

    Given: A PostgreSQL session whose execution fence is free, becomes free or stays busy.
    When: The opening transaction starts.
    Then: It repeats a nonblocking try on the canonical wallet, stops at the first
        success and gives up after the last try.
    """
    session = AsyncMock(spec=AsyncSession)
    session.scalar.side_effect = answers
    with (
        patch.object(
            SQLAlchemyRepository,
            "dialect_name",
            new_callable=PropertyMock,
            return_value="postgresql",
        ),
        patch.object(repository_module.asyncio, "sleep", new_callable=AsyncMock) as sleep,
    ):
        assert await opening.repo._begin_walutomat_opening(session, _WALLET) is available
        await opening.repo._fence_walutomat_population(session)
    isolation, fence = session.execute.await_args_list
    assert str(isolation.args[0]) == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
    assert str(fence.args[0]) == (
        "LOCK TABLE instruments, orders, trade_commands, venue_events IN SHARE MODE NOWAIT"
    )
    assert session.scalar.await_count == len(answers)
    pauses = [call.args for call in sleep.await_args_list]
    assert pauses == [(repository_module._WALUTOMAT_OPENING_FENCE_PAUSE_S,)] * (len(answers) - 1)
    for call in session.scalar.await_args_list:
        query, params = call.args
        assert "pg_try_advisory_xact_lock(hashtext('execution_fence'), hashtext(:wid))" in str(
            query
        )
        assert params == {"wid": _WALLET}


def test_waiting_for_the_wallet_leaves_time_for_the_checks() -> None:
    """All pauses together stay within half of the two-second opening budget."""
    pauses = repository_module._WALUTOMAT_OPENING_FENCE_TRIES - 1
    assert pauses * repository_module._WALUTOMAT_OPENING_FENCE_PAUSE_S <= 1.0


async def test_busy_wallet_refuses_only_new_inserts(opening: _Opening) -> None:
    """Allow an exact replay while refusing a new opening behind a busy fence.

    Given: A wallet whose execution fence cannot be acquired.
    When: A writer tries a new opening, retries when free and finally replays while busy.
    Then: Only the retry inserts and the replay recognizes the same row.

    Fence availability is injected so database latency does not decide the outcome.
    """
    repo, anchor = opening.repo, opening.anchor
    with patch.object(
        repository_module, "asyncio", wraps=repository_module.asyncio
    ) as repo_asyncio:
        repo_asyncio.timeout.side_effect = lambda _budget: nullcontext()
        with patch.object(repo, "_begin_walutomat_opening", return_value=False):
            await _refused(opening, opening.guard, "wallet is busy")
        row_id = await repo.record_spot_reconciliation_anchor(anchor, opening_guard=opening.guard)
        with patch.object(repo, "_begin_walutomat_opening", return_value=False):
            replay_id = await repo.record_spot_reconciliation_anchor(
                anchor, opening_guard=opening.guard
            )
    assert replay_id == row_id
