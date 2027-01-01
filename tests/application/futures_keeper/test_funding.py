"""Tests for the task that reads the funding of the keeper's live rounds (#1431)."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from loguru import logger

from snapper.application.futures_keeper import funding as module
from snapper.application.futures_keeper.funding import KeeperFundingReader
from snapper.application.futures_keeper.funding import KrakenFundingSource
from snapper.application.futures_keeper.funding import next_reading
from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.data.futures_keeper_funding_store import load_round_fundings
from snapper.data.futures_keeper_funding_store import store_round_funding
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import HistoryAccessDeniedError
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from tests.helpers.keeper_rounds import KEEPER_START
from tests.helpers.keeper_rounds import KEEPER_WALLET
from tests.helpers.keeper_rounds import closed_strategy_round
from tests.helpers.keeper_rounds import keeper_order
from tests.helpers.keeper_rounds import open_operator_round
from tests.helpers.keeper_rounds import refused_round

_CLOSED = keeper_order(0).client_order_id
_OPEN = keeper_order(1, scope=KeeperScope(KEEPER_WALLET, "live", "ETH-USD-PERP")).client_order_id
_FULL_HOUR = KEEPER_START.replace(minute=0) + timedelta(hours=1)
_DUE = _FULL_HOUR + timedelta(minutes=2)
_BOOKED = (FundingPosting(41, _FULL_HOUR, Decimal("-0.0004")),)
_COMPLETE = FundingVerdict("complete", "", _BOOKED)
_PARTIAL = FundingVerdict("partial", "round_open", _BOOKED)


def _reading(round_: KeeperRound, verdict: FundingVerdict, now: datetime) -> RoundFunding:
    """Build what a reading of a round would return."""
    first = round_.first
    return RoundFunding(
        first.client_order_id,
        first.scope.wallet_public_id,
        first.scope.instrument,
        "digest",
        verdict,
        now - timedelta(hours=2),
        now,
        now,
    )


class _Source:
    """Answers with planned verdicts instead of asking Kraken."""

    def __init__(self, *answers: FundingVerdict | Exception | None) -> None:
        """Remember the answers, the last one for every further question."""
        self.answers = list(answers)
        self.asked: list[str] = []

    async def __call__(self, round_: KeeperRound, now: datetime) -> RoundFunding | None:
        """Return or raise the next answer."""
        self.asked.append(round_.first.client_order_id)
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return None if answer is None else _reading(round_, answer, now)


class _Desk:
    """A database with a journal, a clock and the task."""

    def __init__(self, repository: SQLAlchemyRepository) -> None:
        """Start two minutes after the first full hour."""
        self.repository = repository
        self.now = _DUE
        self.source = _Source(None)
        self.reader = KeeperFundingReader(
            repository, KEEPER_WALLET, lambda *args: self.source(*args), lambda: self.now
        )

    async def passes(self, count: int = 1, **step: int) -> list[str]:
        """Make passes, moving the clock after each, and return the rounds that were read."""
        before = len(self.source.asked)
        for _ in range(count):
            await self.reader.make_pass()
            self.now += timedelta(**step)
        return self.source.asked[before:]

    async def stored(self, round_id: str) -> FundingVerdict | None:
        """Return the stored verdict of a round."""
        found = (await load_round_fundings(self.repository, [round_id])).get(round_id)
        return None if found is None else found.verdict


@pytest.fixture
async def desk(tmp_path: Path) -> AsyncIterator[_Desk]:
    """Provide an empty database."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'f.db').as_posix()}")
    await repository.create_all()
    try:
        yield _Desk(repository)
    finally:
        await repository.engine.dispose()


@pytest.fixture
def log_messages() -> Iterator[list[str]]:
    """Collect what is logged, one text per message."""
    lines: list[str] = []
    sink = logger.add(lambda line: lines.append(line.rstrip("\n")), format="{message}")
    try:
        yield lines
    finally:
        logger.remove(sink)


def _round(records: list[KeeperRecord]) -> KeeperRound:
    """Return the only round of a journal."""
    (found,) = read_rounds(records)
    return found


@pytest.mark.parametrize(
    ("records", "observed", "expected"),
    [
        (open_operator_round(), None, 62),
        (open_operator_round(), 62, 122),
        (open_operator_round(), 122, 182),
        (open_operator_round(), 130, 182),
        (closed_strategy_round(), None, 62),
        (closed_strategy_round(), 30, 62),
        (closed_strategy_round(), 62, 122),
        (closed_strategy_round(), 122, 227),
        (closed_strategy_round(), 227, 437),
        (refused_round(), None, None),
    ],
)
def test_round_is_read_after_every_full_hour_until_nothing_can_follow(
    records: list[KeeperRecord], observed: int | None, expected: int | None
) -> None:
    """An open round has a booking every hour, a finished one at most one more.

    Given: A round, and the minute after 02:00 at which it was last read.
    When: The next reading is planned.
    Then: It comes two minutes after a full hour. After the last possible booking the waits
        grow, and a round that never opened isn't read.
    """
    start, round_ = KEEPER_START.replace(minute=0), _round(records)
    stored = None
    if observed is not None:
        stored = _reading(round_, _PARTIAL, start + timedelta(minutes=observed))

    moment = next_reading(round_, stored)

    assert moment == (None if expected is None else start + timedelta(minutes=expected))


def test_complete_round_is_never_read_again() -> None:
    """A complete reading is final.

    Given: A finished round with a complete reading.
    When: The next reading is planned.
    Then: There is none.
    """
    round_ = _round(closed_strategy_round())

    assert next_reading(round_, _reading(round_, _COMPLETE, _DUE)) is None


async def test_every_pass_reads_the_round_that_waited_longest(desk: _Desk) -> None:
    """Kraken's budget for history is small, so one pass reads one round.

    Given: A finished and an open round, the open one read at the first full hour.
    When: Passes follow each other after the next full hour.
    Then: The finished one comes first, then the open one, then none until the next hour.
    """
    await store_records(desk.repository, [*closed_strategy_round(), *open_operator_round()])
    round_ = _round(open_operator_round())
    await store_round_funding(desk.repository, _reading(round_, _PARTIAL, _DUE), None)
    desk.source = _Source(_COMPLETE, _PARTIAL)
    desk.now = _DUE + timedelta(hours=1)

    assert await desk.passes(3, minutes=1) == [_CLOSED, _OPEN]
    assert await desk.stored(_CLOSED) == _COMPLETE
    desk.now = _DUE + timedelta(hours=2)
    assert await desk.passes(2, minutes=1) == [_OPEN]


async def test_nothing_is_read_without_a_reason(desk: _Desk) -> None:
    """Before the full hour, without a fill, and after two weeks there is nothing to read.

    Given: A round that isn't due, a refused one, a rehearsal, and one that ended long ago.
    When: A pass is made for each.
    Then: Kraken is never asked.
    """
    await store_records(
        desk.repository,
        [*closed_strategy_round(), *refused_round(), *open_operator_round("dry_run")],
    )
    desk.now = _DUE - timedelta(seconds=1)
    assert await desk.passes() == []

    desk.now = KEEPER_START + timedelta(days=14, minutes=4)
    assert await desk.passes() == []


@pytest.mark.parametrize(("ended", "expected"), [(10, [_CLOSED]), (15, [])])
async def test_long_round_is_read_until_two_weeks_after_its_end(
    desk: _Desk, ended: int, expected: list[str]
) -> None:
    """The journal is found by the first day of a round, which says nothing about its end.

    Given: A round that lasted ten days and ended some days ago.
    When: A pass is made.
    Then: It is read if it ended less than two weeks ago, although it began before that.
    """
    records = closed_strategy_round()
    await store_records(
        desk.repository,
        [
            (
                replace(record, happened_at=record.happened_at + timedelta(days=10))
                if record.order.purpose == "close" or record.event == FINISHED
                else record
            )
            for record in records
        ],
    )
    desk.now = KEEPER_START + timedelta(days=10 + ended)

    assert await desk.passes() == expected


async def test_failed_reading_waits_longer_every_time(desk: _Desk, log_messages: list[str]) -> None:
    """A failure must not use up Kraken's budget or block another round.

    Given: Two rounds that are due, and a Kraken that doesn't answer, refuses the key and
        breaks the code.
    When: Passes follow each other for some hours.
    Then: Each round waits 10, 20 and 40 minutes, and only the kind of error is logged.
    """
    await store_records(desk.repository, [*closed_strategy_round(), *open_operator_round()])
    first, second = sorted([_CLOSED, _OPEN])
    desk.source = _Source(None, HistoryAccessDeniedError(), RuntimeError("a private amount"), None)

    assert await desk.passes(10, minutes=1) == [first, second]
    assert await desk.passes(20, minutes=1) == [first, second]
    assert await desk.passes(40, minutes=1) == [first, second]
    assert await desk.passes(70, minutes=1) == [first, second]
    assert await desk.stored(first) is None
    assert log_messages == [
        "Futures funding: Kraken refuses this key to read the account history",
        f"Futures funding: round {first} failed: RuntimeError",
    ]


async def test_success_forgets_the_failures(desk: _Desk) -> None:
    """After an answer the next failure waits only ten minutes again.

    Given: An open round whose first two readings failed.
    When: The third one works and the fourth fails.
    Then: The fifth comes ten minutes after the fourth.
    """
    await store_records(desk.repository, open_operator_round())
    desk.source = _Source(None, None, _PARTIAL, None)

    assert await desk.passes(40, minutes=1) == [_OPEN] * 3
    desk.now = _DUE + timedelta(hours=1)
    assert await desk.passes(11, minutes=1) == [_OPEN] * 2


async def test_reading_that_lost_a_booking_is_refused(desk: _Desk, log_messages: list[str]) -> None:
    """What Kraken has booked once can't be gone.

    Given: A stored reading with one booking.
    When: The next one comes without it.
    Then: The earlier one stays, and the log says so.
    """
    await store_records(desk.repository, open_operator_round())
    desk.source = _Source(_PARTIAL, FundingVerdict("partial", "round_open", ()))
    await desk.passes(hours=1)

    assert await desk.passes() == [_OPEN]

    assert await desk.stored(_OPEN) == _PARTIAL
    assert log_messages[-2:] == [
        f"Futures funding: round {_OPEN} is partial round_open",
        f"Futures funding: round {_OPEN} keeps what was proven before",
    ]


async def test_task_survives_every_error_and_ends_with_the_executor(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, log_messages: list[str]
) -> None:
    """An error here may never end the executor, which also closes positions.

    Given: A database that fails in the first pass, and an executor that stops in the third.
    When: The task runs with short pauses.
    Then: It goes on after the error, logs only its type, and ends by itself.
    """

    async def load(*_args: object) -> dict[KeeperScope, list[KeeperRecord]]:
        """Fail once, and stop the task in the third pass."""
        passes.append(desk.now)
        if len(passes) == 1:
            raise OSError("a host name")
        if len(passes) == 3:
            desk.reader.stop()
        return {}

    passes: list[datetime] = []
    monkeypatch.setattr(module, "PAUSE", 0.001)
    monkeypatch.setattr(module, "load_wallet_records", load)

    async with asyncio.timeout(20):
        await desk.reader.run()

    assert len(passes) == 3
    assert log_messages == ["Futures funding: a pass failed: OSError"]


async def test_source_reads_only_for_the_proven_account(
    monkeypatch: pytest.MonkeyPatch, log_messages: list[str]
) -> None:
    """Without the account that the executor proved, an answer can't be trusted.

    Given: An executor whose account isn't proven yet, and then is.
    When: The source is asked for a round.
    Then: Only the second question reaches Kraken, with the key and the account, and the log
        says why the first one didn't.
    """
    round_ = _round(closed_strategy_round())
    answer = _reading(round_, _COMPLETE, _DUE)
    read = AsyncMock(return_value=answer)
    monkeypatch.setattr(module, "read_round_funding", read)
    credential = KrakenHistoryCredential(KrakenHistoryEnvironment.DEMO, "key", "secret")
    source = KrakenFundingSource(credential, AsyncMock(side_effect=[None, "digest"]))

    assert await source(round_, _DUE) is None
    read.assert_not_awaited()
    assert await source(round_, _DUE) == answer
    read.assert_awaited_once_with(round_, "digest", credential, _DUE)
    assert log_messages == ["Futures funding: the executor hasn't proved its Kraken account yet"]


@pytest.mark.parametrize("is_known", [True, False])
async def test_late_answer_is_not_stored_over_another_one(desk: _Desk, is_known: bool) -> None:
    """Two executors can overlap during a restart.

    Given: A round with or without a stored reading, and another task that stores one with a
        further booking while this one waits for Kraken.
    When: The own answer arrives, which is later but lacks that booking.
    Then: The reading of the other task stays.
    """
    await store_records(desk.repository, open_operator_round())
    round_ = _round(open_operator_round())
    first = _reading(round_, _PARTIAL, _DUE)
    if is_known:
        await store_round_funding(desk.repository, first, None)
    further = FundingPosting(42, _FULL_HOUR + timedelta(hours=1), Decimal("0.0001"))
    desk.now = _DUE + timedelta(hours=1)
    other = _reading(round_, FundingVerdict("partial", "round_open", (*_BOOKED, further)), desk.now)

    async def answer(asked: KeeperRound, now: datetime) -> RoundFunding:
        """Let the other task store its reading first."""
        assert await store_round_funding(desk.repository, other, first if is_known else None)
        return _reading(asked, _PARTIAL, now + timedelta(seconds=5))

    desk.reader = KeeperFundingReader(desk.repository, KEEPER_WALLET, answer, lambda: desk.now)
    await desk.reader.make_pass()

    assert await load_round_fundings(desk.repository, [_OPEN]) == {_OPEN: other}
