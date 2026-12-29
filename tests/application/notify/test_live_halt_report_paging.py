"""Exercise which details of a stop are worth a page to the owner."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from snapper.application.notify import live_halt_paging
from snapper.application.trade import live_halt_protection
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.application.trade.live_halt_protection import HaltRevokedKeptOrder
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from tests.application.notify.test_live_halt_paging import _latch
from tests.application.notify.test_live_halt_paging import _scanner
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import set_live_mode

_NOTHING = HaltProtection("known", (), ())
_POSITION = HaltProtection("known", (), (HaltOpenPosition(HALT_WALLET, "BTC-USD", "long", 1.5),))
_KEPT = HaltKeptOrder(
    HALT_WALLET, "kraken", "BTC-USD", "exit-1", "venue-1", "limit", "sell", 1.5, True, "reduces"
)


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


@pytest.fixture
def owners(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let both recipients own the wallet of the stop."""
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a", "user-b": None}),
    )


def _follow_ups(emit: AsyncMock, kind: str = "protection") -> list[str]:
    """List the texts of one kind of follow-up page sent so far."""
    rows = [call.args[0] for call in emit.await_args_list]
    return [row["body"] for row in rows if str(row["dedup_key"]).endswith(f".{kind}")]


async def _release(repository: SQLAlchemyRepository, episode: str) -> None:
    """Release a stop as its owner."""
    await set_live_mode(repository, "halted")
    await commit_live_halt_write(
        repository,
        partial(reset_live_halt, reason="Reviewed", actor=OWNER_ACTOR, episode_id=episode),
    )


class _Scans:
    """Scan with chosen answers of the reads, ten minutes after a stop."""

    def __init__(self, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch) -> None:
        """Bind a scanner to the database of the stop."""
        self.emit = AsyncMock()
        self._scanner = _scanner(repository, monkeypatch, self.emit)
        self._monkeypatch = monkeypatch
        self._start = datetime.now(UTC) + timedelta(minutes=10)

    async def run(self, minute: int, details: object, kept: object) -> None:
        """Scan once with these answers, or with what they return if they are functions."""
        for name, answer in (("read_halt_protection", details), ("read_kept_halt_orders", kept)):
            read = answer if callable(answer) else AsyncMock(return_value=answer)
            self._monkeypatch.setattr(live_halt_paging, name, read)
        await self._scanner.run_once(self._start + timedelta(minutes=minute))

    def details(self) -> list[str]:
        """List the pages with all details."""
        return _follow_ups(self.emit)

    def gaps(self) -> list[str]:
        """List the pages about a gap in the details."""
        return _follow_ups(self.emit, "protection_gap")

    def recipients(self, kind: str) -> list[str]:
        """List who got one kind of follow-up page."""
        rows = [call.args[0] for call in self.emit.await_args_list]
        return [row["user_public_id"] for row in rows if str(row["dedup_key"]).endswith(f".{kind}")]


@pytest.fixture
def scans(halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, owners: None) -> _Scans:
    """Provide scans whose recipients both own the wallet of the stop."""
    return _Scans(halt_repo, monkeypatch)


async def test_a_failed_read_after_the_release_pages_nobody(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Don't alarm the owner about a released stop because Snapper couldn't look.

    Given: A stop that was released, with nothing to report.
    When: One of its reads fails for an hour, and then finds a cancel without an outcome.
    Then: The failure pages nobody. The open cancel does.
    """
    await _release(halt_repo, await _latch(halt_repo))
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    now = datetime.now(UTC)
    await scanner.run_once(now + timedelta(minutes=5))

    venue = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(live_halt_protection, "_venue_cancels", venue)
    for minutes in (6, 12, 66):
        await scanner.run_once(now + timedelta(minutes=minutes))

    assert venue.await_count == 3
    assert _follow_ups(emit) == _follow_ups(emit, "protection_gap") == []
    venue.side_effect = None
    venue.return_value = live_halt_protection._CancelEvidence({}, set(), True, False)
    await scanner.run_once(now + timedelta(minutes=67))
    assert len(_follow_ups(emit)) == 2


@pytest.mark.parametrize(
    ("details", "kept_orders", "says"),
    [
        (IncompleteHaltProtection(), (), "Open positions: unknown."),
        (_POSITION, None, "Open positions: BTC-USD long 1.5. Kept reducing orders: unknown."),
        (_NOTHING, None, "Open positions: none. Kept reducing orders: unknown."),
    ],
)
async def test_an_active_stop_reports_failed_reads_after_five_minutes_in_a_row(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    details: HaltProtection,
    kept_orders: tuple[HaltKeptOrder, ...] | None,
    says: str,
) -> None:
    """Report a gap in the details only when nothing better comes.

    Given: A stop that has been active for ten minutes.
    When: Its reads fail for four minutes, work once with nothing to report, and then fail
        for good.
    Then: One page with what is known goes out five minutes after the last complete read.
    """
    await _latch(halt_repo)
    await scans.run(0, details, kept_orders)
    await scans.run(4, details, kept_orders)
    await scans.run(5, _NOTHING, ())
    await scans.run(6, details, kept_orders)
    await scans.run(10, details, kept_orders)
    assert scans.gaps() == []

    await scans.run(11, details, kept_orders)
    await scans.run(12, details, kept_orders)

    assert len(scans.gaps()) == 2
    assert all(says in page for page in scans.gaps())
    assert scans.details() == []


async def test_the_details_still_go_out_after_a_page_about_a_gap(
    halt_repo: SQLAlchemyRepository, scans: _Scans
) -> None:
    """Don't lose what a stop left behind because it couldn't be read at first.

    Given: An active stop, and a page saying that its details can't be read.
    When: The reads work again and show an open position and an order that the stop keeps.
    Then: Both recipients get a page with these details, once.
    """
    await _latch(halt_repo)
    await scans.run(0, IncompleteHaltProtection(), None)
    await scans.run(5, IncompleteHaltProtection(), None)
    assert len(scans.gaps()) == 2

    await scans.run(6, _POSITION, (_KEPT,))
    await scans.run(7, _POSITION, (_KEPT,))

    assert len(scans.gaps()) == len(scans.details()) == 2
    assert all("BTC-USD long 1.5" in page and "(exit-1)" in page for page in scans.details())


@pytest.mark.parametrize(
    ("details", "kept_orders"),
    [
        (IncompleteHaltProtection(), None),
        (_POSITION, None),
        (HaltProtection("pending"), None),
        (_POSITION, (_KEPT,)),
        (HaltProtection("pending", None, _POSITION.open_positions), ()),
    ],
)
async def test_a_release_during_the_read_discards_what_was_read(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    details: HaltProtection,
    kept_orders: tuple[HaltKeptOrder, ...] | None,
) -> None:
    """Never report orders and positions of the time after a release as those of the stop.

    Given: An active stop whose details have been due for a while.
    When: The owner releases it while the scanner reads them.
    Then: This scan reports nothing. The next one reads what a released stop has left, and
        both recipients get that.
    """
    order = HaltProtectiveCancel(HALT_WALLET, "kraken", "BTC-USD", "stop-1", "v-1", "stop", True)
    episode = await _latch(halt_repo)
    await scans.run(0, IncompleteHaltProtection(), None)
    modes: list[object] = []

    async def read(*_arguments: object, **options: object) -> HaltProtection:
        """Release the stop during the first read."""
        modes.append(options["active"])
        if options["active"]:
            await _release(halt_repo, episode)
            return details
        return HaltProtection("known", (order,))

    await scans.run(5, read, kept_orders)
    assert scans.gaps() == scans.details() == []

    await scans.run(6, read, ())
    assert modes == [True, False]
    assert scans.gaps() == []
    assert len(scans.details()) == 2
    assert all("(stop-1)" in page and "long" not in page for page in scans.details())


@pytest.mark.parametrize(
    ("owner", "lookup"),
    [
        (live_halt_paging, "resolve_portfolio_drift_recipient_operators"),
        (SQLAlchemyRepository, "list_users_with_permission"),
        (live_halt_paging, "check_dedup_since"),
    ],
)
async def test_the_latch_is_the_last_thing_read_before_a_page(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
    owner: object,
    lookup: str,
) -> None:
    """Notice a release up to the moment in which a page goes out.

    Given: An active stop whose details have a gap that has lasted for five minutes.
    When: The owner releases it during one of the lookups that come before the page of
        user-b, up to the check whether that page exists.
    Then: user-b gets no page.
    """
    episode = await _latch(halt_repo)
    await scans.run(0, _POSITION, None)
    answer = getattr(owner, lookup)
    last = {"user_public_id": "user-b", "dedup_key": f"live_halt.{episode}.protection_gap"}
    released: list[str] = []

    async def answer_after_release(*arguments: object, **options: object) -> object:
        """Release the stop first, once the lookup is the last one of its kind."""
        if not released and all(options.get(name, value) == value for name, value in last.items()):
            released.append(episode)
            await _release(halt_repo, episode)
        return await answer(*arguments, **options)

    monkeypatch.setattr(owner, lookup, answer_after_release)
    await scans.run(5, _POSITION, None)

    assert released == [episode]
    assert "user-b" not in scans.recipients("protection_gap")
    assert scans.details() == []


@pytest.mark.parametrize("details", [HaltProtection("pending"), HaltProtection("unknown")])
async def test_a_failed_read_delays_no_open_cancel(
    halt_repo: SQLAlchemyRepository, scans: _Scans, details: HaltProtection
) -> None:
    """Report a cancel without a final outcome five minutes after the stop.

    Given: An active stop, and a cancel without a final outcome in every read.
    When: The read of the kept orders fails for the first time once five minutes are over.
    Then: Both recipients hear of the cancel in that scan. The page calls the rest unknown.
    """
    await _latch(halt_repo)
    await scans.run(-6, details, ())
    assert scans.gaps() == scans.details() == []

    await scans.run(-4, details, None)

    assert len(scans.gaps()) == 2
    assert all("Kept reducing orders: unknown." in page for page in scans.gaps())
    assert scans.details() == []


async def test_a_late_page_about_a_gap_cannot_replace_the_details_on_a_phone(
    halt_repo: SQLAlchemyRepository, scans: _Scans
) -> None:
    """Keep the two pages in different threads, because a phone shows one per thread.

    Given: A stop with a page about a gap and then the page with its details.
    When: The two are compared.
    Then: They have different thread keys. The details share theirs with the first page.
    """
    await _latch(halt_repo)
    await scans.run(0, IncompleteHaltProtection(), None)
    await scans.run(5, IncompleteHaltProtection(), None)
    await scans.run(6, _POSITION, ())

    rows = [call.args[0] for call in scans.emit.await_args_list]
    threads = {str(row["dedup_key"]).rsplit(".", 1)[-1]: row["thread_key"] for row in rows}
    first, gap, details = (row for row in rows if row["user_public_id"] == "user-a")
    assert len(threads) == 3
    assert first["thread_key"] == details["thread_key"] != gap["thread_key"]


@pytest.mark.parametrize("lookup_fails", [False, True])
async def test_a_gap_is_no_news_for_who_already_has_the_details(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
    lookup_fails: bool,
) -> None:
    """Tell nobody that the details are unknown after they have had them.

    Given: An active stop with a position of user-a, who got the page with the details.
        user-b had nothing to see.
    When: The reads then fail for five minutes, perhaps with the one that shows whether
        user-a has the details.
    Then: Only user-b hears of the gap.
    """
    names = AsyncMock(return_value={"user-a": "operator-a"})
    monkeypatch.setattr(live_halt_paging, "resolve_portfolio_drift_recipient_operators", names)
    await _latch(halt_repo)
    await scans.run(0, _POSITION, ())
    assert scans.recipients("protection") == ["user-a"]
    await scans.run(1, IncompleteHaltProtection(), None)
    look_up = live_halt_paging.check_dedup_since

    async def look_up_or_fail(
        *, repo: Repository, user_public_id: str, dedup_key: str, since: datetime
    ) -> bool:
        """Fail for the details of user-a, like a database that is busy for a moment."""
        if lookup_fails and user_public_id == "user-a" and dedup_key.endswith(".protection"):
            raise TimeoutError
        return await look_up(
            repo=repo, user_public_id=user_public_id, dedup_key=dedup_key, since=since
        )

    monkeypatch.setattr(live_halt_paging, "check_dedup_since", look_up_or_fail)
    await scans.run(6, IncompleteHaltProtection(), None)

    assert scans.recipients("protection_gap") == ["user-b"]
    assert scans.recipients("protection") == ["user-a"]


@pytest.mark.parametrize(
    ("user_a_has_the_details", "slow"),
    [(False, "user-b"), (True, "user-a"), (True, "user-b")],
)
async def test_a_slow_look_at_sent_pages_keeps_the_details_from_nobody(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
    user_a_has_the_details: bool,
    slow: str,
) -> None:
    """Count only the reads of details against their time limit.

    Given: An open cancel that is overdue, and user-b, who has no page with details yet.
        To look up the pages of one user takes longer than all reads of a scan may take.
    When: One scan runs.
    Then: Both users have the details.
    """
    names = AsyncMock(return_value={"user-a": "operator-a"})
    monkeypatch.setattr(live_halt_paging, "resolve_portfolio_drift_recipient_operators", names)
    await _latch(halt_repo)
    if user_a_has_the_details:
        await scans.run(0, _POSITION, ())
        assert scans.recipients("protection") == ["user-a"]
    clock = SimpleNamespace(now=0.0)
    look_up = live_halt_paging.check_dedup_since

    async def look_up_slowly(
        *, repo: Repository, user_public_id: str, dedup_key: str, since: datetime
    ) -> bool:
        """Let the scanner's clock run on while one user's pages are looked up."""
        if user_public_id == slow:
            clock.now += live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS + 1.0
        return await look_up(
            repo=repo, user_public_id=user_public_id, dedup_key=dedup_key, since=since
        )

    monkeypatch.setattr(live_halt_paging, "check_dedup_since", look_up_slowly)
    monkeypatch.setattr(live_halt_paging, "time", SimpleNamespace(monotonic=lambda: clock.now))
    await scans.run(1, HaltProtection("pending"), ())

    assert scans.recipients("protection") == ["user-a", "user-b"]


async def test_a_complete_read_without_findings_ends_a_gap_silently(
    halt_repo: SQLAlchemyRepository, scans: _Scans
) -> None:
    """Send no page that only says that all is well.

    Given: An active stop, and a page saying that its details can't be read.
    When: The reads work again and show nothing to report.
    Then: No further page goes out.
    """
    await _latch(halt_repo)
    await scans.run(0, IncompleteHaltProtection(), None)
    await scans.run(5, IncompleteHaltProtection(), None)
    pages = scans.emit.await_count
    assert len(scans.gaps()) == 2

    await scans.run(6, _NOTHING, ())

    assert scans.emit.await_count == pages


@pytest.mark.parametrize(
    ("details", "kept_orders", "pages"),
    [
        (HaltProtection("pending"), None, 2),
        (IncompleteHaltProtection(unresolved_cancels=True), (), 2),
        (IncompleteHaltProtection(), None, 0),
        (HaltProtection("known", ()), None, 0),
    ],
)
async def test_a_released_stop_reports_an_open_cancel_despite_a_gap(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    details: HaltProtection,
    kept_orders: tuple[HaltKeptOrder, ...] | None,
    pages: int,
) -> None:
    """Keep what is known about a cancel when another part can't be read.

    Given: A stop that was released before its details could be reported, and a read of
        them that keeps failing.
    When: The other reads show a cancel without a final outcome, or nothing of note.
    Then: Both recipients hear of the open cancel, once. A gap alone is silent and doesn't
        even look up who may see what.
    """
    await _release(halt_repo, await _latch(halt_repo))
    users = AsyncMock(return_value=[])
    with patch.object(halt_repo, "list_users_with_permission", users):
        await scans.run(0, details, kept_orders)
        await scans.run(5, details, kept_orders)

    assert len(scans.gaps()) == pages
    assert scans.details() == []
    assert (users.await_count > 0) is (pages > 0)


async def test_a_released_stop_tells_only_the_owner_what_is_known(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page nobody about a released stop who has nothing to see in it.

    Given: A released stop that cancelled a protective order of one user, and a failing read.
    When: Five minutes pass.
    Then: That user gets a page with the order. The other user gets none.
    """
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value={"user-a": "operator-a"}),
    )
    order = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "stop-1", "venue-1", "stop", True
    )
    await _release(halt_repo, await _latch(halt_repo))
    await scans.run(0, HaltProtection("known", (order,)), None)
    await scans.run(5, HaltProtection("known", (order,)), None)

    [page] = scans.gaps()
    assert "BTC-USD stop reduce-only (stop-1)" in page


async def test_the_page_waits_for_the_orders_that_the_stop_keeps(
    halt_repo: SQLAlchemyRepository, scans: _Scans
) -> None:
    """Send one page and not two when a part can't be read for a moment.

    Given: An active stop with an open position and an order that it keeps.
    When: The read of the kept orders fails once and works on the next scan.
    Then: The page goes out with the second scan and lists the kept order.
    """
    await _latch(halt_repo)
    await scans.run(0, _POSITION, None)
    assert scans.details() == scans.gaps() == []

    await scans.run(1, _POSITION, (_KEPT,))

    assert len(scans.details()) == 2
    assert all("BTC-USD long 1.5" in page and "(exit-1)" in page for page in scans.details())
    assert scans.gaps() == []


async def test_a_hanging_active_detail_read_does_not_starve_a_released_stop(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the active stop first while slicing the pass budget so a hang cannot starve others.

    Given: A released stop with a cancelled protective order and a newer active stop whose
        detail read hangs indefinitely.
    When: One scan runs with a small total pass budget.
    Then: The active stop runs first and is cut off at its slice of the pass budget; the
        released stop runs immediately afterwards in the same scan and delivers its
        protection report to both recipients.
    """
    order = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "stop-1", "venue-1", "stop", True
    )
    released = await _latch(halt_repo)
    await _release(halt_repo, released)
    active = await _latch(halt_repo)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 0.08)
    read_order: list[str] = []

    async def read_protection(
        _session: object, episode_id: str, _latched_at: datetime, **_options: object
    ) -> HaltProtection:
        """Hang forever on the active stop and answer immediately for the released one."""
        read_order.append(episode_id)
        if episode_id == active:
            await asyncio.Future()
        return HaltProtection("known", (order,))

    async def read_kept(
        _session: object, episode_id: str, **_options: object
    ) -> tuple[HaltKeptOrder, ...] | None:
        """Return no kept orders for the released stop and hang for the active one."""
        if episode_id == active:
            await asyncio.Future()
        return ()

    await scans.run(0, read_protection, read_kept)
    assert read_order == [active, released]
    assert len(scans.details()) == 2
    assert all("BTC-USD stop reduce-only (stop-1)" in page for page in scans.details())


async def test_two_hanging_stops_keep_active_first_and_report_both_gaps_after_five_minutes(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the active stop first on every pass while both hanging stops reach their 5m gap.

    Given: A released stop with a cancelled protective order whose kept-orders read hangs,
        and a newer active stop whose detail reads also hang.
    When: Scans run at minutes 0 and 5 under a bounded total pass budget.
    Then: The active stop runs first on every scan, the released stop still gets its slice
        in the same pass, and both emit their ``.protection_gap`` alerts after five minutes.
    """
    order = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "stop-1", "venue-1", "stop", True
    )
    released = await _latch(halt_repo)
    await _release(halt_repo, released)
    active = await _latch(halt_repo)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 0.08)
    read_order: list[str] = []

    async def read_protection(
        _session: object, episode_id: str, _latched_at: datetime, **_options: object
    ) -> HaltProtection:
        """Record read order and hang for the active stop."""
        read_order.append(episode_id)
        if episode_id == active:
            await asyncio.Future()
        return HaltProtection("known", (order,))

    async def read_kept(
        _session: object, episode_id: str, **_options: object
    ) -> tuple[HaltKeptOrder, ...] | None:
        """Hang on kept-orders reads for both stops."""
        await asyncio.Future()
        return None

    await scans.run(0, read_protection, read_kept)
    assert scans.gaps() == []

    await scans.run(5, read_protection, read_kept)
    gap_keys = {
        str(call.args[0]["dedup_key"])
        for call in scans.emit.await_args_list
        if str(call.args[0]["dedup_key"]).endswith(".protection_gap")
    }
    assert read_order == [active, released, active, released]
    assert gap_keys == {
        f"live_halt.{active}.protection_gap",
        f"live_halt.{released}.protection_gap",
    }


async def test_a_failure_on_one_stop_does_not_end_the_pass_and_released_stops_rotate(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contain per-stop errors and rotate six released stops behind an always-first active stop.

    Given: Six released stops and one active stop, plus a read failure on one released stop,
        a revoked-kept failure, and a session failure on the active stop.
    When: Consecutive scans run across the seven stops.
    Then: Errors on one stop never abort the pass for other stops, the active stop always
        runs first, and the sixth released stop rotates to the front of the released queue on
        the next scan.
    """
    order = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "stop-1", "venue-1", "stop", True
    )
    released_ids: list[str] = []
    for _ in range(6):
        ep = await _latch(halt_repo)
        await _release(halt_repo, ep)
        released_ids.append(ep)
    active = await _latch(halt_repo)

    clock = SimpleNamespace(now=0.0)
    read_order: list[str] = []
    min_slice = (
        live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS
        / live_halt_paging._MAX_STOPS_PER_BUDGET_SLICE
    )

    async def read_protection(
        _session: object, episode_id: str, _latched_at: datetime, **_options: object
    ) -> HaltProtection:
        """Consume one released slice per released stop and raise once on the first released."""
        read_order.append(episode_id)
        if episode_id != active:
            clock.now += min_slice
        if episode_id == released_ids[0]:
            raise RuntimeError("detail read failed")
        if episode_id == released_ids[-1]:
            return HaltProtection("known", (order,))
        return IncompleteHaltProtection()

    monkeypatch.setattr(live_halt_paging, "time", SimpleNamespace(monotonic=lambda: clock.now))
    revoked_calls = 0

    async def failing_revoked(
        _session: object, _episode_id: str
    ) -> tuple[HaltRevokedKeptOrder, ...]:
        """Fail once on the first stop to verify revoked-kept isolation."""
        nonlocal revoked_calls
        revoked_calls += 1
        if revoked_calls == 1:
            raise RuntimeError("revoked read failed")
        return ()

    monkeypatch.setattr(live_halt_paging, "read_revoked_kept_halt_orders", failing_revoked)
    await scans.run(0, read_protection, ())
    assert read_order[0] == active
    assert len(read_order) == 6
    unread = [ep for ep in released_ids if ep not in read_order]
    assert len(unread) == 1
    assert revoked_calls == 7

    read_order.clear()
    await scans.run(1, read_protection, ())
    assert read_order[0] == active
    assert read_order[1] == unread[0]

    session_calls = 0
    real_session = halt_repo.session

    def flaky_session() -> object:
        """Fail session creation on the active stop detail read only."""
        nonlocal session_calls
        session_calls += 1
        if session_calls == 3:
            raise RuntimeError("pool exhausted")
        return real_session()

    monkeypatch.setattr(halt_repo, "session", flaky_session)
    await scans.run(2, HaltProtection("known", (order,)), ())
    assert len(scans.details()) >= 2


async def test_a_single_cancelled_read_counts_as_missing_without_stopping_scanner(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
) -> None:
    """Keep paging when one detail read cancels on its own, while real stop() still cancels.

    Given: An active stop where ``read_kept_halt_orders`` raises ``CancelledError`` on its
        own while ``read_halt_protection`` returns an open position.
    When: Scans run at minutes 0 and 5, and then a scanner task is genuinely cancelled via
        ``stop()`` while a read is in flight.
    Then: The isolated cancel counts as a missing kept-orders read without ending the pass
        and emits the gap page with the known open position at minute 5, whereas cancelling
        the scanner task propagates ``CancelledError`` cleanly.
    """
    await _latch(halt_repo)

    async def cancel_alone(
        _session: object, _episode_id: str, **_options: object
    ) -> tuple[HaltKeptOrder, ...] | None:
        """Simulate one read being cancelled independently of the scanner task."""
        raise asyncio.CancelledError

    await scans.run(0, _POSITION, cancel_alone)
    await scans.run(5, _POSITION, cancel_alone)
    assert len(scans.gaps()) == 2
    assert all(
        "BTC-USD long 1.5" in page and "Kept reducing orders: unknown." in page
        for page in scans.gaps()
    )

    entered = asyncio.Event()

    async def hang_forever() -> None:
        """Wait until outer scanner task cancellation arrives."""
        entered.set()
        await asyncio.Future()

    task = asyncio.create_task(
        live_halt_paging._bounded_read(
            hang_forever(),
            timeout_seconds=5.0,
            fallback=None,
            episode_id="ep-stop",
            label="protection",
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=2.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.halt_read_bound
async def test_active_stop_keeps_full_five_second_budget_with_four_released_stops(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
) -> None:
    """Give the active stop its full five seconds even when four released stops exist.

    Given: Four released stops and one active stop whose detail read answers with an open
        cancel after two real seconds.
    When: One scan runs under the production five-second detail budget.
    Then: The active stop receives the full five-second timeout, completes after two seconds,
        and delivers its protection page to both recipients.
    """
    for _ in range(4):
        ep = await _latch(halt_repo)
        await _release(halt_repo, ep)
    active = await _latch(halt_repo)
    seen_timeouts: dict[str, float] = {}

    async def slow_active_read(
        _session: object, episode_id: str, _latched_at: datetime, **options: object
    ) -> HaltProtection:
        """Answer for the active stop after two real seconds and return nothing for released."""
        timeout = options["detail_timeout_seconds"]
        assert isinstance(timeout, float)
        seen_timeouts[episode_id] = timeout
        if episode_id == active:
            await asyncio.sleep(2.0)
            return HaltProtection("pending")
        return _NOTHING

    await scans.run(0, slow_active_read, ())
    assert seen_timeouts[active] == live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS == 5.0
    assert len(scans.details()) == 2
    assert all("pending" in page for page in scans.details())


async def test_active_stop_and_revoked_alerts_finish_before_released_stop_lookups(
    halt_repo: SQLAlchemyRepository,
    scans: _Scans,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complete the active stop and its revoked-kept alerts before touching released stops.

    Given: Two released stops and one active stop that has both an open position and a
        revoked kept order.
    When: One scan runs while recording the order of sent-page lookups, detail reads, and
        revoked-kept alerts.
    Then: The active stop's detail read, protection alert, and revoked-kept alert all finish
        before any sent-page lookup or detail read for a released stop begins.
    """
    released_one = await _latch(halt_repo)
    await _release(halt_repo, released_one)
    released_two = await _latch(halt_repo)
    await _release(halt_repo, released_two)
    active = await _latch(halt_repo)

    events: list[str] = []
    real_check_dedup = live_halt_paging.check_dedup_since

    async def tracked_dedup(
        *, repo: Repository, user_public_id: str, dedup_key: str, since: datetime
    ) -> bool:
        """Record when sent-page lookups touch released stops."""
        for rel in (released_one, released_two):
            if dedup_key == f"live_halt.{rel}.protection":
                events.append(f"released_lookup:{rel}")
        return await real_check_dedup(
            repo=repo, user_public_id=user_public_id, dedup_key=dedup_key, since=since
        )

    async def tracked_protection(
        _session: object, episode_id: str, _latched_at: datetime, **_options: object
    ) -> HaltProtection:
        """Record detail read order and return an open position for the active stop."""
        events.append(f"detail_read:{'active' if episode_id == active else episode_id}")
        return _POSITION if episode_id == active else _NOTHING

    revoked_order = HaltRevokedKeptOrder(
        "cmd-rev-1",
        HALT_WALLET,
        "kraken",
        "BTC-USD",
        "exit-rev-1",
        "venue-rev-1",
        "limit",
        True,
        "position_closed",
    )

    async def tracked_revoked(
        _session: object, episode_id: str
    ) -> tuple[HaltRevokedKeptOrder, ...]:
        """Record revoked-kept read order and return one revoked order for the active stop."""
        events.append(f"revoked:{'active' if episode_id == active else episode_id}")
        return (revoked_order,) if episode_id == active else ()

    monkeypatch.setattr(live_halt_paging, "check_dedup_since", tracked_dedup)
    monkeypatch.setattr(live_halt_paging, "read_revoked_kept_halt_orders", tracked_revoked)
    await scans.run(0, tracked_protection, ())

    active_read_idx = events.index("detail_read:active")
    active_revoked_idx = events.index("revoked:active")
    first_released_idx = min(
        idx for idx, item in enumerate(events) if item.startswith("released_lookup:")
    )
    assert active_read_idx < active_revoked_idx < first_released_idx
    assert len(scans.details()) == 2
    assert any(
        "live_halt.kept_cancelled." in str(call.args[0]["dedup_key"])
        for call in scans.emit.await_args_list
    )
