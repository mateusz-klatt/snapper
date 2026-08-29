"""Tests for the one place a health burst and its identity are handed out."""

import pytest

from snapper.application.health.burst import BURST_FRAME_COUNT
from snapper.application.health.burst import burst_frames


@pytest.mark.asyncio
async def test_every_frame_of_one_burst_shares_one_identity() -> None:
    """A burst is one observation however many frames carry it.

    Given: a degraded observation,
    When: its burst is iterated,
    Then: every frame yields the same evaluation id.

    This is the whole point. A receiver counting distinct ids counts
    observations; a receiver counting frames counts the transport, and since
    the burst size and the alert threshold are both three, counting frames lets
    one observation satisfy a gate asking for three independent ones.
    """
    monkeypatched: list[str] = []
    async for evaluation_id in burst_frames(degraded=True):
        monkeypatched.append(evaluation_id)

    assert len(monkeypatched) == BURST_FRAME_COUNT
    assert len(set(monkeypatched)) == 1


@pytest.mark.asyncio
async def test_two_bursts_are_two_identities() -> None:
    """Consecutive observations must not collapse into one.

    Given: two separate degraded observations,
    When: each burst is iterated,
    Then: the two bursts carry different evaluation ids.
    """
    first = [x async for x in burst_frames(degraded=True)]
    second = [x async for x in burst_frames(degraded=True)]

    assert set(first).isdisjoint(second)


@pytest.mark.asyncio
async def test_a_healthy_observation_is_published_once() -> None:
    """Only a finding is worth repeating.

    Given: a healthy observation,
    When: its burst is iterated,
    Then: exactly one frame is yielded, with no spacing delay to pay.
    """
    frames = [x async for x in burst_frames(degraded=False)]

    assert len(frames) == 1
