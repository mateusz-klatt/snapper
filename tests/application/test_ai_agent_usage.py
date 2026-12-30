"""Verify grouping, stale status and advisory forecasts from AI agent usage reports."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import UUID
from uuid import uuid4

import pytest

from snapper.api.schemas.ai_agent_usage import AiAgentUsageHint
from snapper.api.schemas.ai_agent_usage import AiAgentUsageReading
from snapper.api.schemas.ai_agent_usage import AiAgentUsageRole
from snapper.api.schemas.ai_agent_usage import AiAgentUsageWindowReading
from snapper.application.ai_agent_usage import project_ai_agent_usage

_NOW = datetime(2026, 12, 29, 1, tzinfo=UTC)
_POOL = "aabbccdd00112233"
_OTHER_POOL = "0123456789abcdef"
_REVIEWER = "review-agent"
_RESEARCHER = "research-agent"
_FIVE_HOUR = 300
_WEEKLY = 10_080


def _window(length: int, used: float, reset: datetime) -> AiAgentUsageWindowReading:
    """Build one provider quota observation."""
    return AiAgentUsageWindowReading(duration_minutes=length, used_percent=used, resets_at=reset)


def _reading(
    observed_at: datetime,
    windows: list[AiAgentUsageWindowReading],
    *,
    pool_id: str | None = _POOL,
    agent_public_id: str = _REVIEWER,
    role: AiAgentUsageRole = "review",
) -> AiAgentUsageReading:
    """Build one verified agent observation for a subscription history."""
    return AiAgentUsageReading(
        report_public_id=uuid4(),
        observed_at=observed_at,
        provider="codex",
        limit_id="codex",
        pool_id=pool_id,
        model="gpt-6-luna",
        effort="low",
        waiting_signals=2,
        windows=windows,
        role=role,
        agent_public_id=agent_public_id,
    )


def test_two_agents_share_one_pool_capacity() -> None:
    """Group a shared subscription.

    Given the review and research agents report the same known pool at 60%.
    When the server projects their quota windows.
    Then one pool shows both members and 40% free for its weekly window.
    """
    reset = _NOW + timedelta(days=1)
    review = _reading(
        _NOW - timedelta(minutes=5),
        [_window(_WEEKLY, 60, reset), _window(_FIVE_HOUR, 20, _NOW + timedelta(hours=2))],
    )
    research = _reading(
        _NOW,
        [_window(_WEEKLY, 60, reset), _window(60, 10, _NOW + timedelta(minutes=20))],
        agent_public_id=_RESEARCHER,
        role="research",
    )

    result = project_ai_agent_usage([research, review], now=_NOW)
    assert result.status == "known"

    assert result.generated_at == _NOW
    (pool,) = result.pools
    assert pool.pool_id == _POOL
    assert [agent.role for agent in pool.agents] == ["research", "review"]
    assert pool.agents[0].model == "gpt-6-luna"
    assert pool.agents[0].effort == "low"
    assert pool.agents[0].waiting_signals == 2
    assert pool.agents[0].status == "known"
    assert pool.cost_percent_per_answer is None
    other, five_hour, weekly = pool.windows
    assert (other.duration_minutes, other.used_percent) == (60, 10.0)
    assert (five_hour.duration_minutes, five_hour.used_percent) == (_FIVE_HOUR, 20.0)
    assert weekly.duration_minutes == _WEEKLY
    assert weekly.status == "known"
    assert weekly.used_percent == 60.0
    assert weekly.free_percent == 40.0
    assert weekly.resets_at == reset
    assert weekly.observed_at == _NOW
    assert weekly.forecast_used_percent is None
    assert pool.hint == "unknown"


def test_latest_report_clears_a_missing_window() -> None:
    """Drop quota values that are absent from the latest report.

    Given an earlier report with one window and a later report with none.
    When projecting the most recent information for the agent.
    Then both standard durations are present with unknown quota values.
    """
    older = _reading(
        _NOW - timedelta(minutes=10), [_window(_FIVE_HOUR, 25, _NOW + timedelta(hours=2))]
    )
    current = _reading(_NOW, [])

    (pool,) = project_ai_agent_usage([older, current], now=_NOW).pools

    assert [item.duration_minutes for item in pool.windows] == [_FIVE_HOUR, _WEEKLY]
    for item in pool.windows:
        assert item.status == "unknown"
        assert item.used_percent is None
        assert item.free_percent is None
        assert item.observed_at is None
        assert item.resets_at is None
        assert item.forecast_used_percent is None


def test_unknown_pool_has_no_aggregate_capacity() -> None:
    """Keep unidentifiable subscription capacity unknown.

    Given two agents whose provider reports omit an opaque pool identifier.
    When their reports are projected.
    Then the model and delivery metadata remain visible and quota stays unknown.
    """
    reset = _NOW + timedelta(days=1)
    (pool,) = project_ai_agent_usage(
        [
            _reading(_NOW - timedelta(days=2), [_window(_WEEKLY, 10, reset)], pool_id=None),
            _reading(_NOW, [_window(_WEEKLY, 30, reset)], pool_id=None),
            _reading(
                _NOW,
                [_window(_WEEKLY, 50, reset)],
                pool_id=None,
                agent_public_id=_RESEARCHER,
                role="research",
            ),
        ],
        now=_NOW,
    ).pools

    assert pool.pool_id is None
    assert len(pool.agents) == 2
    assert all(agent.status == "known" for agent in pool.agents)
    assert all(window.status == "unknown" for window in pool.windows)
    assert all(window.free_percent is None for window in pool.windows)
    assert all(window.forecast_used_percent is None for window in pool.windows)
    assert pool.cost_percent_per_answer is None
    assert pool.hint == "unknown"


@pytest.mark.parametrize(
    ("age_minutes", "reset_minutes", "agent_known"),
    [(31, 120, False), (10, 0, True)],
)
def test_stale_report_or_elapsed_reset_has_unknown_quota(
    age_minutes: int, reset_minutes: int, agent_known: bool
) -> None:
    """Expire old quota observations.

    Given a stale agent report or a quota window whose reset time has arrived.
    When projecting current model and capacity information.
    Then quota is unknown and the timestamp of the last report is retained.
    """
    observed_at = _NOW - timedelta(minutes=age_minutes)
    reading = _reading(
        observed_at, [_window(_FIVE_HOUR, 99, _NOW + timedelta(minutes=reset_minutes))]
    )

    (pool,) = project_ai_agent_usage([reading], now=_NOW).pools
    agent = pool.agents[0]
    assert agent.observed_at == observed_at
    if agent_known:
        assert agent.status == "known"
        assert agent.model == "gpt-6-luna"
    else:
        assert agent.status == "unknown"
        assert agent.model is None
        assert agent.effort is None
        assert agent.waiting_signals is None
    window = pool.windows[0]
    assert window.status == "unknown"
    assert window.observed_at == observed_at
    assert window.used_percent is None
    assert window.free_percent is None
    assert window.forecast_used_percent is None


@pytest.mark.parametrize(
    ("percent", "hint"),
    [
        (49, "room_for_stronger_model"),
        (50, "fits"),
        (90, "fits"),
        (91, "choose_lighter_model"),
    ],
)
def test_hint_thresholds_at_two_days(percent: float, hint: AiAgentUsageHint) -> None:
    """Apply model guidance thresholds at the history boundary.

    Given two samples separated by exactly two days inside a weekly window.
    When an unchanged usage percentage is projected to the reset.
    Then each label matches the expected threshold, including 50% and 90%.
    """
    reset = _NOW + timedelta(days=1)
    (pool,) = project_ai_agent_usage(
        [
            _reading(_NOW, [_window(_WEEKLY, percent, reset)]),
            _reading(_NOW - timedelta(days=2), [_window(_WEEKLY, percent, reset)]),
        ],
        now=_NOW,
    ).pools

    assert pool.windows[1].forecast_used_percent == percent
    assert pool.hint == hint


def test_forecast_needs_two_days_and_a_same_window_pair() -> None:
    """Require sufficient comparable observations for a forecast.

    Given insufficient elapsed history or two reports separated by a reset.
    When computing current quota and a forecast.
    Then current usage remains known and projected use stays unknown.
    """
    reset = _NOW + timedelta(hours=2)
    recent = _reading(_NOW, [_window(_FIVE_HOUR, 33, reset)])
    for older in (
        _reading(_NOW - timedelta(hours=1), [_window(_FIVE_HOUR, 13, reset)]),
        _reading(
            _NOW - timedelta(days=2),
            [_window(_FIVE_HOUR, 13, _NOW - timedelta(hours=47))],
        ),
    ):
        (pool,) = project_ai_agent_usage([recent, older], now=_NOW).pools
        assert pool.windows[0].used_percent == 33.0
        assert pool.windows[0].forecast_used_percent is None
        assert pool.hint == "unknown"


def test_forecast_skips_completed_and_decreasing_intervals() -> None:
    """Ignore reset intervals when projecting usage.

    Given increasing observations, an expired window and a percent decrease.
    When the current quota is projected to its reset.
    Then the forecast uses only nondecreasing measurements inside their windows.
    """
    old_reset = _NOW - timedelta(hours=46)
    current_reset = _NOW + timedelta(hours=2)
    reports = [
        _reading(_NOW - timedelta(hours=49), [_window(_FIVE_HOUR, 60, old_reset)]),
        _reading(_NOW - timedelta(hours=48), [_window(_FIVE_HOUR, 66, old_reset)]),
        _reading(_NOW - timedelta(hours=45), [_window(_FIVE_HOUR, 99, old_reset)]),
        _reading(_NOW - timedelta(hours=2), [_window(_FIVE_HOUR, 75, current_reset)]),
        _reading(_NOW - timedelta(hours=1), [_window(_FIVE_HOUR, 10, current_reset)]),
        _reading(_NOW, [_window(_FIVE_HOUR, 20, current_reset)]),
    ]

    (pool,) = project_ai_agent_usage(reports, now=_NOW).pools

    assert pool.windows[0].forecast_used_percent == pytest.approx(36.0)
    assert pool.hint == "room_for_stronger_model"


def test_forecast_caps_at_capacity_and_uses_highest_window() -> None:
    """Use the highest forecast without exceeding total capacity.

    Given a stable weekly limit and a rapidly increasing five-hour limit.
    When calculating an advisory model capacity label.
    Then the five-hour forecast caps at 100% and determines the hint.
    """
    weekly_reset = _NOW + timedelta(days=1)
    old_reset = _NOW - timedelta(hours=46)
    current_reset = _NOW + timedelta(hours=2)
    reports = [
        _reading(
            _NOW - timedelta(hours=49),
            [_window(_FIVE_HOUR, 0, old_reset), _window(_WEEKLY, 70, weekly_reset)],
        ),
        _reading(_NOW - timedelta(hours=1), [_window(_FIVE_HOUR, 20, current_reset)]),
        _reading(
            _NOW, [_window(_FIVE_HOUR, 70, current_reset), _window(_WEEKLY, 70, weekly_reset)]
        ),
    ]

    (pool,) = project_ai_agent_usage(reports, now=_NOW).pools

    assert [window.forecast_used_percent for window in pool.windows] == [100.0, 70.0]
    assert pool.hint == "choose_lighter_model"


def test_pool_change_uses_no_previous_pool_history() -> None:
    """Keep current membership separate from previous pool history.

    Given an agent changes subscriptions and repeats telemetry for an old answer.
    When its current pool is projected with a future-dated report in the input.
    Then only the current pool is visible and the verified answer keeps its completion time.
    """
    reset = _NOW + timedelta(days=1)
    last_answer_at = _NOW - timedelta(hours=2)
    answer_id = uuid4()
    previous = _reading(
        _NOW - timedelta(hours=1), [_window(_WEEKLY, 60, reset)], pool_id=_OTHER_POOL
    ).model_copy(update={"answer_public_id": answer_id, "answered_at": last_answer_at})
    repeat = _reading(_NOW - timedelta(minutes=45), []).model_copy(
        update={"answer_public_id": answer_id, "answered_at": last_answer_at}
    )

    reports = [
        _reading(_NOW - timedelta(days=2), [_window(_WEEKLY, 20, reset)], pool_id=_OTHER_POOL),
        previous,
        repeat,
        _reading(_NOW, [_window(_WEEKLY, 10, reset)]),
        _reading(_NOW + timedelta(minutes=1), [], pool_id=_OTHER_POOL),
    ]
    (pool,) = project_ai_agent_usage(reports, now=_NOW).pools

    assert pool.pool_id == _POOL
    assert pool.windows[1].used_percent == 10.0
    assert pool.windows[1].forecast_used_percent is None
    assert pool.agents[0].last_answered_at == last_answer_at


def test_equal_observation_times_have_stable_selection() -> None:
    """Resolve simultaneous observations deterministically.

    Given different values reported at the same instant at the freshness cutoff.
    When the observations arrive in either order.
    Then the capacity is still known and the same report is selected.
    """
    observed_at = _NOW - timedelta(minutes=30)
    reset = _NOW + timedelta(days=1)
    readings = [
        _reading(observed_at, [_window(_WEEKLY, 60, reset)]).model_copy(
            update={"report_public_id": UUID(int=1)}
        ),
        _reading(observed_at, [_window(_WEEKLY, 65, reset)]).model_copy(
            update={"report_public_id": UUID(int=2)}
        ),
    ]
    assert project_ai_agent_usage(readings, now=_NOW) == project_ai_agent_usage(
        list(reversed(readings)), now=_NOW
    )
    (pool,) = project_ai_agent_usage(readings, now=_NOW).pools
    assert pool.windows[1].used_percent == 65.0
    assert pool.agents[0].status == "known"


def test_last_answer_uses_verified_completion_order() -> None:
    """Select the latest verified completion despite late telemetry.

    Given an agent reports an older answer after a more recent answer.
    When projecting the last answered timestamp.
    Then the newer completion time is retained instead of the newest observation.
    """
    latest_answer_at = _NOW - timedelta(hours=2)
    recent = _reading(_NOW - timedelta(hours=1), []).model_copy(
        update={"answer_public_id": uuid4(), "answered_at": latest_answer_at}
    )
    delayed = _reading(_NOW, []).model_copy(
        update={"answer_public_id": uuid4(), "answered_at": _NOW - timedelta(hours=4)}
    )

    (pool,) = project_ai_agent_usage([recent, delayed], now=_NOW).pools

    assert pool.agents[0].last_answered_at == latest_answer_at


def test_last_answer_is_unknown_without_verified_completion_time() -> None:
    """Keep the last answer unknown when the report has no verified answer time.

    Given an answer-linked report without a server completion timestamp.
    When projecting subscription metadata.
    Then the observation time is preserved and the last answered time is unknown.
    """
    linked = _reading(_NOW, []).model_copy(update={"answer_public_id": uuid4()})

    (pool,) = project_ai_agent_usage([linked], now=_NOW).pools

    assert pool.agents[0].observed_at == _NOW
    assert pool.agents[0].last_answered_at is None
