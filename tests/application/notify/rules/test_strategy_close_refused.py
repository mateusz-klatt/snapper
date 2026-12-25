"""Tests for StrategyCloseRefusedRule temporary vs final refusal classification."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules.strategy_close_refused import CLOSE_NOT_SENT
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedRule
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.order_resolution_admission import EXIT_RETRYABLE_CODES
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.repository import Repository

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)


def _repo_with_owner() -> MagicMock:
    """Build a minimal repository stub with one wallet owner and no prior alerts."""
    return MagicMock(
        spec=Repository,
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_users_with_permission=AsyncMock(return_value=[]),
        list_alert_events_with_dedup_key=AsyncMock(return_value=[]),
    )


@pytest.mark.parametrize(
    ("reason", "expected_prefix"),
    [
        (CLOSE_NOT_SENT, "refused_reduction.temporary."),
        ("insufficient_balance", "refused_reduction.final."),
        *[
            pytest.param(code, "refused_reduction.temporary.", id=f"exit-retryable-{code}")
            for code in sorted(EXIT_RETRYABLE_CODES)
        ],
    ],
)
async def test_retryable_close_refusals_use_temporary_dedup_window(
    reason: str, expected_prefix: str
) -> None:
    """Keep retryable close refusals separate from the final refusal dedup key.

    Given: A live strategy close refused before an order existed.
    When: StrategyCloseRefusedRule evaluates an EXIT_RETRYABLE_CODES reason vs a final one.
    Then: Temporary refusals use refused_reduction.temporary.* so they cannot silence a final
        refusal within the 15-minute window.
    """
    assert {REFUSAL_CODE, LIVE_WALLET_EXPOSURE_UNVERIFIABLE} <= EXIT_RETRYABLE_CODES
    page = StrategyCloseRefusedPage(
        sequence_id=1,
        public_id="01961234-5678-7000-8000-000000000001",
        timestamp=NOW,
        session_id="test-session",
        strategy_name="momentum",
        wallet_public_id="wallet-1",
        exchange="kraken",
        instrument="BTC-USD",
        reason=reason,
    )
    rows = await StrategyCloseRefusedRule().evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        page.model_dump_json(),
        _repo_with_owner(),
        NOW,
    )
    assert len(rows) == 1
    assert rows[0]["dedup_key"] == f"{expected_prefix}wallet-1.kraken.BTC-USD"
