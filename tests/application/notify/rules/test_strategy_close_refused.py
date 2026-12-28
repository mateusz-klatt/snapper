"""Tests for StrategyCloseRefusedRule temporary vs final refusal classification."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules.strategy_close_refused import CLOSE_NOT_SENT
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StopState
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedRule
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.data.order_resolution_admission import EXIT_RETRYABLE_CODES
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.repository import Repository
from snapper.i18n.catalog import resolve_alert_strings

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


@pytest.mark.parametrize(
    ("paired_leg", "stop", "expected_title_key", "expected_body_key"),
    [
        (None, None, "alerts.title.strategy_close_refused", "alerts.body.strategy_close_refused"),
        (
            "waiting",
            None,
            "alerts.title.strategy_close_refused",
            "alerts.body.strategy_close_pair_waiting",
        ),
        (
            "manual",
            None,
            "alerts.title.strategy_close_refused",
            "alerts.body.strategy_close_pair_manual",
        ),
        (
            None,
            "waiting",
            "alerts.title.strategy_stop_waiting",
            "alerts.body.strategy_stop_waiting",
        ),
        (
            None,
            "ended",
            "alerts.title.strategy_stop_ended",
            "alerts.body.strategy_stop_ended",
        ),
    ],
)
async def test_strategy_close_refused_variants_emit_matching_en_and_pl_catalog_keys(
    paired_leg: str | None,
    stop: StopState | None,
    expected_title_key: str,
    expected_body_key: str,
) -> None:
    """Every StrategyCloseRefusedRule variant carries localized EN and PL catalog keys.

    Given: A refused strategy close notice across plain, paired-leg, and stop variants.
    When: ``StrategyCloseRefusedRule.evaluate`` builds the alert and ``resolve_alert_strings`` runs.
    Then: The expected catalog keys are emitted, English matches fallback copy, and Polish localizes.
    """
    paired_val = (
        "waiting" if paired_leg == "waiting" else ("manual" if paired_leg == "manual" else None)
    )
    page = StrategyCloseRefusedPage(
        sequence_id=1,
        public_id="01961234-5678-7000-8000-000000000002",
        timestamp=NOW,
        session_id="test-session",
        strategy_name="trailing_stop",
        wallet_public_id="wallet-1",
        exchange="kraken",
        instrument="BTC-USD",
        reason="insufficient_balance",
        paired_leg=paired_val,
        stop=stop,
        plan_public_id="plan-1" if stop is not None else "",
    )
    rows = await StrategyCloseRefusedRule().evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        page.model_dump_json().encode("utf-8"),
        _repo_with_owner(),
        NOW,
    )
    assert len(rows) == 1
    row = rows[0]
    payload = row["payload"]
    assert payload is not None
    assert payload["title_loc_key"] == expected_title_key
    assert payload["body_loc_key"] == expected_body_key
    assert resolve_alert_strings(
        payload=payload,
        fallback_title=row["title"],
        fallback_body=row["body"],
        user_language="en",
    ) == (row["title"], row["body"])
    pl_title, pl_body = resolve_alert_strings(
        payload=payload,
        fallback_title=row["title"],
        fallback_body=row["body"],
        user_language="pl",
    )
    assert pl_title != row["title"]
    assert pl_body != row["body"]
    assert "BTC-USD" in pl_body
