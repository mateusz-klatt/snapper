"""Exercise persisted ordinary account evidence behind Kraken cash authority."""

from datetime import timedelta
from typing import Literal

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_snapshot
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from tests.data.test_margin_cash_verdict_store import _account_observation
from tests.data.test_margin_cash_verdict_store import _account_state
from tests.data.test_margin_cash_verdict_store import _PreparedVerdict
from tests.data.test_margin_cash_verdict_store import verdict as _verdict_fixture

verdict = _verdict_fixture


async def _current_account(session: AsyncSession, verdict: _PreparedVerdict) -> VenueAccountState:
    """Load the actual current state behind the historical capture."""
    scope = verdict.pending.scope
    statement = select(VenueAccountState).where(
        VenueAccountState.wallet_public_id == scope.wallet_public_id,
        VenueAccountState.exchange == scope.exchange,
        VenueAccountState.mode == scope.mode,
        VenueAccountState.known_to == KNOWN_TO_MAX,
    )
    return (await session.scalars(statement)).one()


async def test_reordered_normalized_balance_rows_preserve_the_original_snapshot(
    verdict: _PreparedVerdict,
) -> None:
    """Compare ordinary balance values independently of JSON and inventory row order.

    Given: The original and current readings retain equivalent normalized balances.
    When: Their asset rows and object keys are serialized in different orders.
    Then: The exact original payload and its clock still back the cut.
    """
    pending = verdict.pending
    original_json = '[{"currency":"EUR","total":10,"free":10,"used":0},{"currency":"BTC","total":0,"free":0,"used":0}]'
    current_json = '[{"used":0,"free":0,"total":0,"currency":"BTC"},{"used":0,"free":10,"total":10,"currency":"EUR"}]'
    async with verdict.repository.session() as session, session.begin():
        original = await session.get(VenueAccountState, pending.venue_account_state_id)
        assert original is not None
        current = await _current_account(session, verdict)
        for state, payload in ((original, original_json), (current, current_json)):
            observation = await session.get(
                VenueAccountObservation, state.current_attempt_observation_id
            )
            assert observation is not None
            state.balances_json = observation.balances_json = payload
    async with verdict.repository.session() as session, session.begin():
        snapshot = await require_margin_cash_bound_account_snapshot(
            session, pending, pin_current=True
        )
        assert snapshot.balances_json == original_json
        assert snapshot.observed_at < pending.started_at


@pytest.mark.parametrize(
    "change",
    ("malformed_positions", "malformed_balances", "missing_current", "unobserved_current"),
)
async def test_invalid_or_missing_current_account_refuses_the_original_capture(
    verdict: _PreparedVerdict,
    change: Literal[
        "malformed_positions", "malformed_balances", "missing_current", "unobserved_current"
    ],
) -> None:
    """Do not publish a cash cut against unusable later account evidence.

    Given: A valid historical capture with a malformed, unobserved, or missing current successor.
    When: The verifier attempts to recover publishable account evidence.
    Then: It refuses the superseded capture.
    """
    async with verdict.repository.session() as session, session.begin():
        current = await _current_account(session, verdict)
        observation = await session.get(
            VenueAccountObservation, current.current_attempt_observation_id
        )
        assert observation is not None
        if change == "malformed_positions":
            current.open_positions_json = observation.open_positions_json = "["
        elif change == "malformed_balances":
            current.balances_json = observation.balances_json = "["
        elif change == "missing_current":
            current.known_to = current.timestamp + timedelta(seconds=1)
        else:
            current.sync_status = observation.attempt_status = "error"
    async with verdict.repository.session() as session, session.begin():
        with pytest.raises(RuntimeError, match="^cash_account_balance_superseded$"):
            await require_margin_cash_bound_account_snapshot(session, verdict.pending)


async def test_published_cash_authority_requires_the_original_account_deadline(
    verdict: _PreparedVerdict,
) -> None:
    """Forget the authority of an existing match if its original deadline is missing.

    Given: A published certificate whose original account row loses its deadline.
    When: The reader loads the certificate while the current account reports equal balances.
    Then: The historical verdict survives and its source is no longer authoritative.
    """
    repo, pending = verdict.repository, verdict.pending
    await repo.record_certified_margin_cash_verdict(verdict.evaluation, verdict.evidence)
    async with repo.session() as session, session.begin():
        original = await session.get(VenueAccountState, pending.venue_account_state_id)
        assert original is not None
        original.sync_status = "error"
        original.authoritative_until = None
    (context,) = await repo.get_portfolio_reconciliation_read_contexts(
        [pending.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.lineage is not None
    assert not authority.source_is_current
    view = build_portfolio_reconciliation_view(context, verdict.evaluation["bus_time"])
    assert view.effective_status == "incomplete"
    assert view.error == "margin_cash_authority_unavailable"
    assert not view.is_authoritative


async def test_later_reads_do_not_extend_an_expired_original_deadline(
    verdict: _PreparedVerdict,
) -> None:
    """Keep observations after the original authority outside its historical search window.

    Given: A published match followed by contradictory and restored balances after its deadline.
    When: The reader loads the now-expired historical comparison.
    Then: Later observations cannot turn the expired match into a fresh authoritative result.
    """
    repo, pending = verdict.repository, verdict.pending
    await repo.record_certified_margin_cash_verdict(verdict.evaluation, verdict.evidence)
    contradicted_at = pending.authoritative_until + timedelta(seconds=1)
    restored_at = contradicted_at + timedelta(seconds=1)
    async with repo.session() as session, session.begin():
        current = await _current_account(session, verdict)
        current.known_to = contradicted_at
        await session.flush()
        contradiction = _account_state(
            current.current_attempt_observation_id + 1,
            contradicted_at,
            contradicted_at + timedelta(minutes=5),
            known_to=restored_at,
        )
        contradiction.balances_json = '{"ZEUR":"20.0000"}'
        restored = _account_state(
            contradiction.current_attempt_observation_id + 1,
            restored_at,
            restored_at + timedelta(minutes=5),
            known_to=KNOWN_TO_MAX,
        )
        session.add_all(
            (
                contradiction,
                restored,
                _account_observation(contradiction),
                _account_observation(restored),
            )
        )
    (context,) = await repo.get_portfolio_reconciliation_read_contexts(
        [pending.scope.wallet_public_id]
    )
    authority = context["margin_authority"]
    assert authority is not None and authority.source_is_current
    view = build_portfolio_reconciliation_view(context, restored_at)
    assert view.effective_status == "stale"
    assert not view.is_authoritative
