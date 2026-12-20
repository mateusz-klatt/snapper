"""A database outage longer than the restart budget during one round trip."""

from datetime import timedelta
from types import SimpleNamespace

import pytest

from snapper.application.oneshot_roundtrip.records import AdvanceResult
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import SignalData
from snapper.strategies import oneshot_roundtrip as strategy_module
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.test_lifecycle import _prove_buy
from tests.application.oneshot_roundtrip.test_strategy import _bind
from tests.application.oneshot_roundtrip.test_strategy import _strategy
from tests.application.oneshot_roundtrip.test_strategy import _tick

_FAILED_POLLS = 25


async def _ready(
    monkeypatch: pytest.MonkeyPatch, repo: SQLAlchemyRepository, sent: list[SignalData]
) -> OneShotRoundtrip:
    """Return a running strategy with a fresh price and a recording publisher."""
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    monkeypatch.setattr(strategy_module, "_OUTAGE_RETRY_S", 0)
    monkeypatch.setattr(strategy_module, "datetime", SimpleNamespace(now=lambda _tz: NOW))
    strategy._clock = lambda: NOW + timedelta(seconds=6)

    async def send(topic: str, payload: SignalData) -> None:
        del topic
        sent.append(payload)

    strategy.msg_publisher = SimpleNamespace(tracker=SequenceTracker(), send=send)
    await strategy.on_tick(INSTRUMENT, _tick(NOW))
    strategy._poll_interval = 0
    strategy._running = True
    return strategy


def _break_database(
    monkeypatch: pytest.MonkeyPatch, strategy: OneShotRoundtrip, *, lose_commit_reply: bool = False
) -> list[str]:
    """Refuse polls for longer than the restart budget, then run three real ones.

    Args:
        monkeypatch: Patcher for the strategy module.
        strategy: Strategy to stop after the last poll.
        lose_commit_reply: Drop the connection after the first real poll committed.

    Returns:
        Phases seen by the polls that reached the database.
    """
    polls = 0
    phases: list[str] = []

    async def advance(repository: SQLAlchemyRepository, request: RoundtripRequest) -> AdvanceResult:
        nonlocal polls
        polls += 1
        if polls <= _FAILED_POLLS:
            raise ConnectionRefusedError("database is down")
        result = await advance_oneshot(repository, request)
        phases.append(result.phase)
        if len(phases) == 3:
            strategy._running = False
        if lose_commit_reply and len(phases) == 1:
            raise RoundtripStoreError("commit") from ConnectionResetError("reply lost")
        return result

    monkeypatch.setattr(strategy_module, "advance_oneshot", advance)
    return phases


async def test_outage_before_the_entry_gives_one_entry(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The strategy waits out the outage and then enters once.

    Given: A database that refuses more polls than the launcher allows restarts.
    When: It comes back and the poll loop goes on.
    Then: One buy signal is published, and later polls add none.
    """
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, sent)
    phases = _break_database(monkeypatch, strategy)
    await strategy._poll_loop()
    assert len(phases) == 3
    assert [signal.strength for signal in sent] == [float(QUANTITY)]


async def test_lost_commit_reply_never_claims_a_second_entry(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A claim that committed without a reply is observed, not repeated.

    Given: An outage, then a claim whose commit succeeds while its reply is lost.
    When: The poll loop goes on.
    Then: The journal keeps that claim, and no further entry is published.
    """
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, sent)
    phases = _break_database(monkeypatch, strategy, lose_commit_reply=True)
    await strategy._poll_loop()
    claimed = await journal(repo)
    assert claimed is not None and claimed.phase == phases[0] == phases[-1]
    assert sent == []


async def test_outage_between_entry_and_exit_gives_one_exit(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A position held through the outage gets its exit signal once.

    Given: A filled entry, then a database that refuses polls past the budget.
    When: It comes back and the poll loop goes on.
    Then: One exit signal is published and no second entry.
    """
    await _prove_buy(repo)
    sent: list[SignalData] = []
    strategy = await _ready(monkeypatch, repo, sent)
    _break_database(monkeypatch, strategy)
    await strategy._poll_loop()
    assert [signal.strength for signal in sent] == [0.0]


async def test_start_names_an_unreachable_database(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A start during the outage reports the outage to the launcher.

    Given: A database that refuses the spec lookup.
    When: The strategy starts.
    Then: The failure is named an outage, and no poll runs.
    """
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)

    async def refused(session: object, request: object) -> None:
        del session, request
        raise ConnectionRefusedError("database is down")

    monkeypatch.setattr(strategy_module, "active_spec", refused)
    with pytest.raises(DatabaseUnavailableError):
        await strategy.start()
    assert strategy._poll_task is None


async def test_other_store_errors_still_end_the_poll(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A store error that is not an outage goes to the supervisor.

    Given: A journal transaction refused by a reachable database.
    When: The poll loop runs.
    Then: The store error leaves the loop.
    """
    strategy = await _ready(monkeypatch, repo, [])

    async def refused(repository: object, request: object) -> AdvanceResult:
        del repository, request
        raise RoundtripStoreError("constraint")

    monkeypatch.setattr(strategy_module, "advance_oneshot", refused)
    with pytest.raises(RoundtripStoreError):
        await strategy._poll_loop()
