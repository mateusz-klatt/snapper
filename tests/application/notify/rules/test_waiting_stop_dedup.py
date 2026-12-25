"""Tests for waiting-stop dedup keys and length bounds (snapper#958 #12a, #12c)."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedRule
from snapper.data.repository import Repository

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
WALLET_ID = "01961234-5678-7000-8000-000000000001"
PLAN_ID = "01961234-5678-7000-8000-000000000002"


def _repo() -> MagicMock:
    """Build a repository stub with one wallet owner and no earlier alerts."""
    return MagicMock(
        spec=Repository,
        list_active_scope_grants_for_wallet=AsyncMock(
            return_value=[{"operator_public_id": "desk-1"}]
        ),
        list_users_with_operator_membership=AsyncMock(return_value=["owner-1"]),
        list_users_with_permission=AsyncMock(return_value=[]),
        list_alert_events_with_dedup_key=AsyncMock(return_value=[]),
    )


def _waiting_page(*, instrument: str, reason: str) -> bytes:
    """Serialize one waiting-stop notice."""
    return (
        StrategyCloseRefusedPage(
            sequence_id=1,
            public_id="01961234-5678-7000-8000-000000000003",
            timestamp=NOW,
            session_id="s1",
            strategy_name="bracket",
            wallet_public_id=WALLET_ID,
            exchange="kraken",
            instrument=instrument,
            reason=reason,
            stop="waiting",
            plan_public_id=PLAN_ID,
        )
        .model_dump_json()
        .encode("utf-8")
    )


async def test_waiting_stop_uses_distinct_dedup_key_per_reason() -> None:
    """Keep a second refusal reason from being suppressed by the first reason's window.

    Given: One waiting live bracket plan hitting reason A and then reason B.
    When: StrategyCloseRefusedRule evaluates both notices.
    Then: The emitted dedup keys differ and both fit within the 200-char column limit.
    """
    rule = StrategyCloseRefusedRule()
    first = await rule.evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        _waiting_page(instrument="BTC-USD", reason="max_open_orders"),
        _repo(),
        NOW,
    )
    second = await rule.evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        _waiting_page(instrument="BTC-USD", reason="live_caps_row_required"),
        _repo(),
        NOW,
    )
    assert len(first) == 1 and len(second) == 1
    assert first[0]["dedup_key"] != second[0]["dedup_key"]
    assert len(first[0]["dedup_key"]) <= 200
    assert len(second[0]["dedup_key"]) <= 200


async def test_waiting_stop_dedup_key_fits_200_chars_for_long_instrument() -> None:
    """Prevent AlertEvent.dedup_key String(200) overflow on oversized instruments.

    Given: Two waiting-stop notices sharing a 180-char instrument symbol with distinct reasons.
    When: StrategyCloseRefusedRule evaluates both notices.
    Then: Both dedup keys are at most 200 chars and still remain distinct.
    """
    rule = StrategyCloseRefusedRule()
    long_instrument = "X" * 180
    first = await rule.evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        _waiting_page(instrument=long_instrument, reason="max_open_orders"),
        _repo(),
        NOW,
    )
    second = await rule.evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC,
        _waiting_page(instrument=long_instrument, reason="price_unavailable"),
        _repo(),
        NOW,
    )
    assert len(first) == 1 and len(second) == 1
    assert len(first[0]["dedup_key"]) <= 200
    assert len(second[0]["dedup_key"]) <= 200
    assert first[0]["dedup_key"] != second[0]["dedup_key"]
