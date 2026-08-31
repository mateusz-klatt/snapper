"""Tests for the gate that refuses a hand-rolled health burst.

Every case drives ``main()`` against a synthetic project tree. The gate exists
because stamping an identity inside each emitter was tried and one of them was
missed, so the tests care about what the gate REFUSES, not about how it looks.
"""

from collections.abc import Iterator
from pathlib import Path

import pytest

import scripts.check_single_burst_identity as burst


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Build a synthetic scan root with a compliant emitter.

    Yields:
        The directory holding the emitter module.
    """
    root = tmp_path / "src" / "snapper" / "application" / "watch"
    root.mkdir(parents=True)
    (root / "good.py").write_text(
        '"""Good."""\n\n'
        "from snapper.application.health.burst import burst_frames\n"
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n"
        "COMPONENT = 'watch'\n\n\n"
        "async def emit() -> None:\n"
        '    """Emit."""\n'
        "    topic = heartbeat_topic('a', 'b')\n"
        "    async for evaluation_id in burst_frames(degraded=True):\n"
        "        frame = HeartbeatData(meta={'evaluation_id': evaluation_id})\n"
        "        await send(topic, frame)\n",
        encoding="utf-8",
    )
    helper = tmp_path / "src" / "snapper" / "application" / "health"
    helper.mkdir(parents=True)
    (helper / "burst.py").write_text(
        '"""The helper declares the constants and hands out identities."""\n\n'
        "BURST_FRAME_COUNT = 3\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(burst, "SCAN_ROOT", "src/snapper")
    yield root


def test_an_emitter_using_the_helper_is_clean(project: Path) -> None:
    """The positive control.

    Given: an emitter that iterates burst_frames,
    When: the gate runs,
    Then: it exits zero.
    """
    assert burst.main() == 0


def test_a_module_declaring_its_own_burst_constant_is_refused(project: Path) -> None:
    """Four modules each declared this constant, and they drifted.

    Given: an emitter with its own frame-count constant,
    When: the gate runs,
    Then: it exits non-zero.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n'
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n"
        "_BURST_FRAME_COUNT = 3\n",
        encoding="utf-8",
    )
    assert burst.main() == 1


def test_a_helper_call_elsewhere_does_not_excuse_a_rogue_loop(project: Path) -> None:
    """One compliant function must not vouch for the whole file.

    Given: a module that iterates burst_frames in one function AND hand-rolls a
        sleeping frame loop in another,
    When: the gate runs,
    Then: it exits non-zero.

    The check used to test the helper's NAME against the whole file text and
    skip the module on a hit — and every compliant emitter carries exactly that
    text in its own import line. So the four real emitters had all disarmed
    their own loop scan, and a module could be half compliant and pass whole.
    """
    (project / "mixed.py").write_text(
        '"""Mixed."""\n\n'
        "import asyncio\n\n"
        "from snapper.application.health.burst import burst_frames\n"
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n\n"
        "async def compliant() -> None:\n"
        '    """Compliant."""\n'
        "    topic = heartbeat_topic('a', 'b')\n"
        "    async for evaluation_id in burst_frames(degraded=True):\n"
        "        await send(topic, HeartbeatData(meta={'evaluation_id': evaluation_id}))\n\n\n"
        "async def rogue() -> None:\n"
        '    """Rogue."""\n'
        "    topic = heartbeat_topic('a', 'b')\n"
        "    for _ in range(3):\n"
        "        frame = HeartbeatData(meta={})\n"
        "        await send(topic, frame)\n"
        "        await asyncio.sleep(2.0)\n",
        encoding="utf-8",
    )
    assert burst.main() == 1


def test_the_helper_module_may_not_hand_roll_a_second_burst(project: Path) -> None:
    """The one file most likely to grow another burst was the one blind spot.

    Given: the helper module itself gaining a second, hand-rolled sleeping
        frame loop beside the sanctioned generator,
    When: the gate runs,
    Then: it exits non-zero.

    The gate used to skip the helper module entirely, on the reasoning that it
    must be allowed to declare the burst constants. It must — but that is an
    argument for exempting the CONSTANT check, not the loop check. Exempting the
    whole file left no gate at all over the module where a second burst is most
    likely to appear. The sanctioned generator is not caught by the loop scan
    anyway, because it yields an identity rather than constructing a frame, so
    the blanket exemption bought nothing but the blind spot.

    Neither the fixture helper nor this rogue function imports
    ``heartbeat_topic``, and that is deliberate: the REAL helper does not import
    it either. An earlier version of this test added the import to the fixture,
    which meant the module passed the "does this publish heartbeats" filter for
    a reason no real helper has — so the test passed while the real helper was
    still skipped before the loop scan was reached. The fixture now matches what
    it claims to model.
    """
    helper = project.parent / "health" / "burst.py"
    helper.write_text(
        helper.read_text(encoding="utf-8") + "\n\nasync def rogue() -> None:\n"
        '    """Rogue second burst inside the helper itself."""\n'
        "    topic = 'system.heartbeats.watch.a'\n"
        "    for _ in range(3):\n"
        "        frame = HeartbeatData(meta={})\n"
        "        await send(topic, frame)\n"
        "        await asyncio.sleep(2.0)\n",
        encoding="utf-8",
    )

    assert burst.main() == 1


def test_a_hand_rolled_burst_loop_is_refused(project: Path) -> None:
    """The shape that escaped a constant-only check.

    Given: an emitter that spells its burst as an inline range with a sleep,
        publishing a heartbeat frame in the loop body,
    When: the gate runs,
    Then: it exits non-zero.

    This is exactly how a fourth emitter hid: it never named a burst constant,
    so a grep for one did not see it, and its frames therefore carried no
    shared identity.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n'
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n\n"
        "async def emit() -> None:\n"
        '    """Emit."""\n'
        "    topic = heartbeat_topic('a', 'b')\n"
        "    for _ in range(3):\n"
        "        frame = HeartbeatData(meta={})\n"
        "        await send(topic, frame)\n"
        "        await asyncio.sleep(2.0)\n",
        encoding="utf-8",
    )
    assert burst.main() == 1


def test_a_retry_loop_that_publishes_nothing_is_not_a_burst(project: Path) -> None:
    """A gate that cries wolf gets switched off.

    Given: a module that mentions heartbeats and sleeps inside a retry loop,
        but builds no frame there,
    When: the gate runs,
    Then: it exits zero.

    The first draft demanded only the sleep and fired on four such loops.
    """
    (project / "retry.py").write_text(
        '"""Retry."""\n\n'
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n\n"
        "async def retry() -> None:\n"
        '    """Retry."""\n'
        "    for _ in range(3):\n"
        "        await attempt()\n"
        "        await asyncio.sleep(1.0)\n",
        encoding="utf-8",
    )
    assert burst.main() == 0


def test_an_annotated_constant_is_refused_like_a_bare_one(project: Path) -> None:
    """The house style annotates its constants, so the check must read both forms.

    Given: an emitter declaring an ANNOTATED frame-count constant,
    When: the gate runs,
    Then: it exits non-zero.

    Every one of the four real emitters spelled it ``_BURST_FRAME_COUNT: Final = 3``.
    A check that only understood bare assignment would have caught none of them.
    """
    (project / "rogue.py").write_text(
        '"""Rogue."""\n\n'
        "from typing import Final\n"
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n"
        "_BURST_FRAME_SPACING_S: Final[float] = 2.0\n",
        encoding="utf-8",
    )
    assert burst.main() == 1


def test_a_tuple_unpack_is_not_mistaken_for_a_constant(project: Path) -> None:
    """A destructuring assignment has no single name to read.

    Given: an emitter whose module level unpacks a tuple,
    When: the gate runs,
    Then: it exits zero rather than crashing on a target that is not a Name.
    """
    (project / "unpack.py").write_text(
        '"""Unpack."""\n\n'
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n"
        "FIRST, SECOND = 1, 2\n",
        encoding="utf-8",
    )
    assert burst.main() == 0


def test_a_frame_building_loop_with_other_calls_is_still_read(project: Path) -> None:
    """A burst loop does more than build and sleep.

    Given: a hand-rolled burst whose body also makes unrelated calls,
    When: the gate runs,
    Then: it still exits non-zero.
    """
    (project / "noisy.py").write_text(
        '"""Noisy."""\n\n'
        "from snapper.messaging.topics.builders import heartbeat_topic\n\n\n"
        "async def emit() -> None:\n"
        '    """Emit."""\n'
        "    for _ in range(3):\n"
        "        logger.info('frame')\n"
        "        frame = HeartbeatData(meta={})\n"
        "        await send(topic, frame)\n"
        "        await asyncio.sleep(2.0)\n",
        encoding="utf-8",
    )
    assert burst.main() == 1


def test_a_module_that_never_publishes_heartbeats_is_ignored(project: Path) -> None:
    """Scope is emitters, not the whole tree.

    Given: an unrelated module with its own burst-shaped constant,
    When: the gate runs,
    Then: it exits zero.
    """
    (project / "unrelated.py").write_text(
        '"""Unrelated."""\n\n_BURST_FRAME_COUNT = 5\n', encoding="utf-8"
    )
    assert burst.main() == 0
