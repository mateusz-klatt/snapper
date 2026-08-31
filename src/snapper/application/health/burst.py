"""One identity per health-heartbeat burst, minted where the burst is written.

A watchdog that finds a problem publishes the same finding several times in a
row, spaced by a couple of seconds, so that one dropped frame does not lose the
warning. That burst is ONE observation, and the alert rule that consumes it
opens on three consecutive non-healthy heartbeats. Burst size and threshold are
both three, so a receiver counting FRAMES is satisfied by a single evaluation —
it measures its own echo, and the sentence an operator reads is one reading
repeated rather than three independent ones.

The fix is not to stamp an id in each watchdog. That was tried: two of the three
emitters were stamped and the third was missed, so the defect survived on the
emitter responsible for the largest measured share of the noise. Three copies of
a burst loop had already drifted far enough to spell their own spacing constant
two different ways.

So the loop and the identity are handed out together. There is no way to iterate
a burst here without receiving the id that makes its frames one evaluation, and
:mod:`scripts.check_single_burst_identity` fails the build if a module spells a
burst by hand instead of asking for one.
"""

import asyncio
from collections.abc import AsyncIterator
from typing import Final
from uuid import uuid7

BURST_FRAME_COUNT: Final[int] = 3
"""Frames published per non-healthy observation, so one dropped frame is survivable."""

BURST_FRAME_SPACING_SECONDS: Final[float] = 2.0
"""Delay between frames of one burst."""

EVALUATION_WINDOW_SECONDS: Final[float] = 600.0
"""How long the alert rule keeps a non-healthy observation before dropping it.

The producer side of this module and the consumer that counts its evaluations
used to own private copies of this number, and nothing connected them. They
drifted, and the drift was invisible because each side was internally
consistent."""

INDEPENDENT_EVALUATIONS_REQUIRED: Final[int] = 3
"""Distinct evaluations the alert gate demands before it fires."""

BURST_SPAN_SECONDS: Final[float] = (BURST_FRAME_COUNT - 1) * BURST_FRAME_SPACING_SECONDS
"""Wall-clock length of one degraded burst, from its first frame to its last.

Three frames spaced two seconds apart span four seconds, not six: the first
frame is published immediately and only the gaps cost time."""

MAX_REBURST_PERIOD_SECONDS: Final[float] = EVALUATION_WINDOW_SECONDS / (
    INDEPENDENT_EVALUATIONS_REQUIRED - 1
)
"""Longest re-burst period that can ever open the gate.

A LEVEL-TRIGGERED emitter — one that repeats a burst for as long as a condition
holds — publishes ONE evaluation identity per burst, by construction of
:func:`burst_frames`. So the gate opens only if
``INDEPENDENT_EVALUATIONS_REQUIRED`` bursts coexist inside
``EVALUATION_WINDOW_SECONDS``.

THIS BOUNDS START-TO-START, so an emitter must schedule to a DEADLINE rather
than sleep the period after its burst. Sleeping afterwards makes the real
interval ``period + however long the burst took`` — its frame spacing plus every
awaited send, and a send may stall — so no fixed value could be a correct
ceiling for it. Subtracting the frame spacing was tried and is not enough: it
accounts for the sleeps inside the burst and not for the sends. An emitter that
sets its next start when the burst BEGINS absorbs both into the gap, and then
this number means exactly what it says.

:data:`BURST_SPAN_SECONDS` remains the floor such an emitter must clear: a
period shorter than one burst cannot be honoured, because the next start is
already past before the current burst ends.

Repeat more slowly than this and the earliest evaluation is pruned before the
latest arrives, so the count never reaches the threshold and the condition can
never page — no matter how long it lasts. That is not a tuning question. It is
the difference between an alert that is late and an alert that does not exist."""


async def burst_frames(*, degraded: bool) -> AsyncIterator[str]:
    """Iterate one burst, yielding the evaluation identity shared by its frames.

    Args:
        degraded: Whether this observation is non-healthy. A healthy observation
            is published once; only a finding is worth repeating.

    Yields:
        The SAME evaluation id for every frame of this burst, and a fresh one
        for the next burst. A consumer counting distinct ids counts
        observations; a consumer counting frames counts the transport.
    """
    evaluation_id = str(uuid7())
    frames = BURST_FRAME_COUNT if degraded else 1
    for frame_index in range(frames):
        if frame_index:
            await asyncio.sleep(BURST_FRAME_SPACING_SECONDS)
        yield evaluation_id
