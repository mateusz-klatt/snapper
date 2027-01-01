"""An executor's start waits for a venue that is away, and for nothing else."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from snapper.infrastructure.exchanges.errors import VenueUnavailableError
from snapper.messaging.executors import patient_start
from snapper.messaging.executors.patient_start import PatientStart


def _step(*results: Exception | None) -> Callable[[], Awaitable[None]]:
    """Return a step that gives one result per try."""
    left = list(results)

    async def step() -> None:
        """Fail or succeed like the next result says."""
        if (error := left.pop(0)) is not None:
            raise error

    return step


def _away(reason: str = "timeout", retry_after_s: float | None = None) -> VenueUnavailableError:
    """Return the error of a venue that doesn't answer."""
    return VenueUnavailableError("step failed", reason, retry_after_s)


def _without_waiting(start: PatientStart, monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the pauses of a start instead of waiting."""
    pauses: list[float] = []

    async def wait(seconds: float) -> bool:
        """Note the pause and go on at once."""
        pauses.append(seconds)
        return True

    monkeypatch.setattr(start, "wait", wait)
    return pauses


async def test_the_start_outlasts_an_outage_with_growing_pauses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Try again until the venue answers, less often as the outage gets longer.

    Given: A venue that is away six times and then answers.
    When: The start asks it.
    Then: The start goes on, after pauses of 5 to 30 seconds. The log names the outage once,
        and then its end.
    """
    log = MagicMock()
    monkeypatch.setattr(patient_start, "logger", log)
    start = PatientStart()
    start.begin()
    pauses = _without_waiting(start, monkeypatch)
    assert await start.repeat_while_away(_step(*[_away()] * 6, None), "kraken_futures") is True
    assert pauses == [5.0, 10.0, 20.0, 30.0, 30.0, 30.0]
    assert [call.args[1:] for call in log.warning.call_args_list] == [("kraken_futures", "timeout")]
    log.info.assert_called_once()


async def test_a_venue_that_answers_at_once_leaves_no_trace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep a normal start as it was.

    Given: A venue that answers the first try.
    When: The start asks it.
    Then: The start goes on without a pause or a log line.
    """
    log = MagicMock()
    monkeypatch.setattr(patient_start, "logger", log)
    start = PatientStart()
    start.begin()
    pauses = _without_waiting(start, monkeypatch)
    assert await start.repeat_while_away(_step(None), "kraken_futures") is True
    assert pauses == []
    assert log.mock_calls == []


@pytest.mark.parametrize(
    ("asked_for", "pause"), [(None, 5.0), (2.0, 5.0), (90.0, 90.0), (86_400.0, 600.0)]
)
async def test_the_venue_can_ask_for_a_longer_pause(
    monkeypatch: pytest.MonkeyPatch, asked_for: float | None, pause: float
) -> None:
    """Wait as long as the venue says, within limits.

    Given: A busy venue that names a time to wait, or none.
    When: The start pauses.
    Then: The pause is at least our own one and at most ten minutes.
    """
    start = PatientStart()
    start.begin()
    pauses = _without_waiting(start, monkeypatch)
    step = _step(_away("HTTP 429", asked_for), None)
    assert await start.repeat_while_away(step, "kraken_futures") is True
    assert pauses == [pause]


async def test_any_other_error_ends_the_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give a refusal or a broken database to the launcher, as before.

    Given: A venue that is away once and then refuses the key.
    When: The start asks it.
    Then: The refusal comes through after the one pause.
    """
    start = PatientStart()
    start.begin()
    pauses = _without_waiting(start, monkeypatch)
    with pytest.raises(ValueError, match="refused"):
        await start.repeat_while_away(_step(_away(), ValueError("refused")), "kraken_futures")
    assert pauses == [5.0]


async def test_a_stop_ends_the_wait_at_once() -> None:
    """Don't keep a shutdown waiting for the venue.

    Given: A start that waits for a venue that is away.
    When: The executor is stopped.
    Then: The start ends without another try, long before the pause is over.
    """
    start = PatientStart()
    start.begin()
    waiting = asyncio.create_task(
        start.repeat_while_away(_step(_away()), "kraken_futures"),
    )
    await asyncio.sleep(0)
    start.stop()
    assert await asyncio.wait_for(waiting, 1) is False


async def test_a_stop_during_a_try_keeps_the_start_from_going_on() -> None:
    """Don't start the loops of an executor that was stopped meanwhile.

    Given: A start whose try succeeds.
    When: The stop comes during that try, or before a new try.
    Then: The start doesn't go on. Only a new start forgets the stop.
    """
    start = PatientStart()
    start.begin()

    async def stopped_meanwhile() -> None:
        """Succeed after the stop."""
        start.stop()

    assert await start.repeat_while_away(stopped_meanwhile, "kraken_futures") is False
    assert await start.repeat_while_away(_step(), "kraken_futures") is False
    start.begin()
    assert await start.repeat_while_away(_step(None), "kraken_futures") is True


async def test_an_overdue_start_is_reported_until_it_ends(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tell everybody about a start that takes too long, and stop when it is over.

    Given: A start that is allowed to take 20 milliseconds.
    When: It takes longer, and ends after the third report.
    Then: The first report comes only after that time, and none comes after the end.
    """
    monkeypatch.setattr(patient_start, "START_GRACE_S", 0.02)
    start = PatientStart()
    start.begin()
    reports: list[float] = []

    async def report() -> float:
        """Note the age of the start, and end it after the third report."""
        reports.append(start.age_s)
        if len(reports) == 3:
            start.end()
        return 0.001

    assert start.is_overdue is False
    await asyncio.wait_for(start.report_when_overdue(report), 5)
    assert len(reports) == 3
    assert min(reports[:2]) >= 0.019
    assert start.is_overdue is False
    assert start.age_s == 0


async def test_a_quick_start_is_never_reported() -> None:
    """Say nothing about a start that takes its normal time.

    Given: A start that is being watched.
    When: It ends within its first minute.
    Then: The watch ends at once without a report.
    """
    start = PatientStart()
    start.begin()
    report = MagicMock()
    watch = asyncio.create_task(start.report_when_overdue(report))
    await asyncio.sleep(0)
    start.end()
    await asyncio.wait_for(watch, 1)
    report.assert_not_called()


async def test_the_description_names_the_obstacle_once_it_is_known(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Say how long the start takes, and why.

    Given: A start 75 seconds after its beginning.
    When: Nothing has answered yet, and then a try failed.
    Then: The text has the time, and the reason as soon as there is one.
    """
    now = 100.0
    monkeypatch.setattr(patient_start, "time", SimpleNamespace(monotonic=lambda: now))
    start = PatientStart()
    start.begin()
    now = 175.0
    assert start.is_overdue is True
    assert start.describe() == "start not finished after 75s"
    _without_waiting(start, monkeypatch)
    await start.repeat_while_away(_step(_away("HTTP 503"), None), "kraken_futures")
    assert start.describe() == "start not finished after 75s, venue away or busy (HTTP 503)"
