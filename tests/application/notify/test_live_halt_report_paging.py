"""Exercise which details of a stop are worth a page to the owner."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from contextlib import nullcontext
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import call
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import event
from sqlalchemy import select

from snapper.application.notify import live_halt_paging
from snapper.application.trade import live_halt_protection
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
from snapper.application.trade.live_halt_protection import HaltProtectiveCancel
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_CANCEL_KEY_PREFIX
from snapper.data.live_halt_store import LatchedEpisode
from snapper.data.live_halt_store import latched_episodes
from snapper.data.models import AlertEvent
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from tests.application.notify.test_live_halt_paging import _latch
from tests.application.notify.test_live_halt_paging import _scanner
from tests.application.trade.test_live_halt_protection import _inventory_audit
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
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


async def _store_page(
    repository: SQLAlchemyRepository, row: AlertEventInsertRow, now: datetime
) -> None:
    """Store a page through the real repository dedup path."""
    stored = AlertEventInsertRow(**row, session_id=str(uuid7()), sequence_id=1, timestamp=now)
    await repository.insert_alert_event_if_dedup_absent(stored)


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
    assert len(_follow_ups(emit, "protection_gap")) == 2
    assert _follow_ups(emit) == []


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


@pytest.mark.parametrize(
    "initial", [HaltProtection("pending", None, ()), _NOTHING], ids=["pending", "known-empty"]
)
async def test_the_deadline_page_leaves_room_for_a_late_venue_cancel(
    halt_repo: SQLAlchemyRepository, scans: _Scans, initial: HaltProtection
) -> None:
    """Send the final protective cancel even if a pending report already went out.

    Given: Protection is initially pending or known with no cancellations to report.
    When: A venue-only protective order is pending at the deadline and then confirmed cancelled.
    Then: Each recipient gets one pending page and one final page in separate threads.
    """
    await _latch(halt_repo)
    pending = HaltProtection("pending", None, ())
    await scans.run(-6, initial, ())
    assert scans.gaps() == scans.details() == []

    await scans.run(-4, pending, ())
    await scans.run(-3, pending, ())
    assert len(scans.gaps()) == 2
    assert all("Cancelled protective orders: pending" in page for page in scans.gaps())
    assert scans.details() == []

    cancel = HaltProtectiveCancel(
        HALT_WALLET, "kraken_futures", "BTC-USD-PERP", None, "late-stop", "stop-loss", True
    )
    known = HaltProtection("known", (cancel,), ())
    await scans.run(-2, known, ())
    await scans.run(-1, pending, ())
    await scans.run(0, known, ())

    assert (
        scans.recipients("protection_gap")
        == scans.recipients("protection")
        == [
            "user-a",
            "user-b",
        ]
    )
    assert all("(late-stop)" in page for page in scans.details())
    first, provisional, final = (
        call.args[0]
        for call in scans.emit.await_args_list
        if call.args[0]["user_public_id"] == "user-a"
    )
    assert first["thread_key"] == final["thread_key"] != provisional["thread_key"]


async def _store_cancel_confirmation(
    halt_repo: SQLAlchemyRepository, episode: str, order: HaltProtectiveCancel, source: str
) -> None:
    """Persist a native venue receipt or the reconciled target of a sweep command."""
    assert order.wallet_public_id is not None
    if source == "venue":
        await _inventory_audit(
            halt_repo,
            episode,
            "live-halt-venue-cancel",
            {
                "exchange": order.exchange,
                "instrument": order.instrument,
                "client_order_id": order.client_order_id,
                "exchange_order_id": order.exchange_order_id,
                "order_type": order.order_type,
                "reduce_only": order.reduce_only,
                "venue_status": "canceled",
            },
            wallet=order.wallet_public_id,
        )
        return
    target = halt_order("outside", exchange=order.exchange, status="cancelled")
    target.wallet_public_id = order.wallet_public_id
    target.instrument = order.instrument
    target.order_type = order.order_type
    target.reduce_only = order.reduce_only
    sweep = halt_order("sweep", exchange=order.exchange)
    sweep.command_type = "cancel"
    sweep.supersedes_command_id = target.public_id
    sweep.idempotency_key = f"{LIVE_HALT_CANCEL_KEY_PREFIX}:{episode}:{target.public_id}"
    sweep.exchange_order_id = order.exchange_order_id
    await add_rows(halt_repo, target, sweep)


async def _assert_idle_cancel_scan(
    halt_repo: SQLAlchemyRepository,
    scanner: live_halt_paging.LiveHaltPagingScanner,
    read: AsyncMock,
) -> None:
    """Count the command queries and verify that the full read is skipped."""
    statements: list[str] = []

    def remember(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        """Record the SQL used by an idle scan of an already summarized STOP."""
        statements.append(statement)

    engine = halt_repo.engine.sync_engine
    event.listen(engine, "before_cursor_execute", remember)
    try:
        await scanner.run_once()
    finally:
        event.remove(engine, "before_cursor_execute", remember)
    read.assert_not_awaited()
    assert sum("FROM trade_commands" in statement for statement in statements) == 1


async def test_idle_scan_loads_initial_pages_once_for_all_recipients_and_stops(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the alert query count fixed when the recipient list grows.

    Given: Two released stops already have an initial and a final page for every owner.
    When: An idle scan runs with one recipient and again with twenty recipients.
    Then: Each scan reads all initial pages once and each episode's protection pages once.
    """
    for _ in range(2):
        await _release(halt_repo, await _latch(halt_repo))
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        episodes = await latched_episodes(session, now - timedelta(days=1))
    recipients = dict.fromkeys(str(uuid7()) for _ in range(20))
    for episode in episodes:
        for user in recipients:
            for protection in (None, _POSITION):
                row = live_halt_paging.build_live_halt_alert_row(episode, user, None, protection)
                await _store_page(halt_repo, row, now)

    resolve = AsyncMock()
    monkeypatch.setattr(live_halt_paging, "resolve_live_halt_recipients", resolve)
    emit = AsyncMock()
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=emit)
    statements: list[str] = []

    def remember(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        """Record every alert-event read issued by the idle scanner."""
        if "FROM alert_events" in statement:
            statements.append(statement)

    with event_scope(halt_repo, remember):
        for users in (dict.fromkeys(tuple(recipients)[:1]), recipients):
            statements.clear()
            resolve.return_value = users
            await scanner.run_once(now)
            assert len(statements) == 3
    emit.assert_not_awaited()


@contextmanager
def event_scope(repository: SQLAlchemyRepository, callback: Callable[..., None]) -> Iterator[None]:
    """Install a SQL recorder only for the scans under test."""
    engine = repository.engine.sync_engine
    event.listen(engine, "before_cursor_execute", callback)
    try:
        yield
    finally:
        event.remove(engine, "before_cursor_execute", callback)


async def test_initial_page_lookup_failure_retries_without_repaging_existing_alerts(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retry a failed batch lookup before sending any first pages.

    Given: The first recipient already has the initial page and the second does not.
    When: The alert query fails during one scan and then succeeds.
    Then: Nothing is emitted during the failure, and only the missing page is sent on retry.
    """
    episode_id = await _latch(halt_repo)
    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        (episode,) = await latched_episodes(session, now - timedelta(days=1))
    first, second = str(uuid7()), str(uuid7())
    await _store_page(
        halt_repo, live_halt_paging.build_live_halt_alert_row(episode, first, None), now
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_live_halt_recipients",
        AsyncMock(return_value={first: None, second: None}),
    )
    emit = AsyncMock(side_effect=partial(_store_page, halt_repo))
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=emit)
    monkeypatch.setattr(scanner, "_follow_up", AsyncMock())
    attempts: list[str] = []

    def fail_once(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        """Fail the first alert selection, allowing subsequent database work."""
        if "FROM alert_events" not in statement:
            return
        attempts.append(statement)
        if len(attempts) == 1:
            raise OSError("initial lookup failed")

    with event_scope(halt_repo, fail_once):
        await scanner.run_once(now)
        emit.assert_not_awaited()
        await scanner.run_once(now)
        await scanner.run_once(now)
    emit.assert_awaited_once()
    assert emit.await_args is not None
    assert emit.await_args.args[0]["user_public_id"] == second
    assert emit.await_args.args[0]["dedup_key"] == f"live_halt.{episode_id}"


async def test_initial_page_batch_checks_each_episodes_own_lower_bound(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Use each latch's inclusive timestamp within the shared query window.

    Given: A page at its latch time, a page before its latch, and a stop committed mid-scan.
    When: The scan reads all three stops using its original reference time.
    Then: It finds the valid page, retries the early one, and writes the new page at its latch time.
    """
    start = datetime.now(UTC)
    older = LatchedEpisode(str(uuid7()), "Reviewed", "operator", "owner", start, False)
    newer = LatchedEpisode(
        str(uuid7()), "Reviewed", "operator", "owner", start + timedelta(seconds=1), False
    )
    concurrent = LatchedEpisode(
        str(uuid7()), "Operator stop", "operator", "owner", start + timedelta(seconds=2), True
    )
    user = str(uuid7())
    for episode in (older, newer):
        row = live_halt_paging.build_live_halt_alert_row(episode, user, None)
        await _store_page(halt_repo, row, start)
    emit = AsyncMock(side_effect=partial(_store_page, halt_repo))
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=emit)
    await scanner._page_initial([older, newer, concurrent], {user: None}, newer.latched_at)
    assert emit.await_args_list == [
        call(live_halt_paging.build_live_halt_alert_row(episode, user, None), episode.latched_at)
        for episode in (newer, concurrent)
    ]
    emit.reset_mock()
    await scanner._page_initial([concurrent], {user: None}, concurrent.latched_at)
    emit.assert_not_awaited()


def _assert_late_cancel_payloads(
    late: list[AlertEvent], final: list[AlertEvent], wallet_public_id: str, source: str
) -> None:
    """Check that only the new wallet's confirmation appears in a distinct thread."""
    assert all(row.wallet_public_id == wallet_public_id for row in late)
    display_id = "(outside)" if source == "command" else "(outside-stop)"
    assert all(display_id in row.body and "old-stop" not in row.body for row in late)
    assert all(
        live_halt_paging._reported_cancels(row.payload)
        == {(wallet_public_id, "kraken_futures", "outside-stop")}
        for row in late
    )
    assert len({row.dedup_key for row in late}) == 1
    final_threads = {page.thread_key for page in final}
    assert all(row.thread_key and row.thread_key not in final_threads for row in late)
    assert all(row.thread_key and len(row.thread_key.encode()) <= 64 for row in late)


async def _scan_for_late_cancel(
    scanner: live_halt_paging.LiveHaltPagingScanner,
    read: AsyncMock,
    probe_error: type[Exception] | None,
) -> None:
    """Give full details their own scan even when a probe succeeds or would fail again."""
    probe = (
        patch.object(live_halt_paging, "read_confirmed_halt_cancel_keys", side_effect=probe_error)
        if probe_error is not None
        else nullcontext()
    )
    with probe:
        await scanner.run_once()
        read.assert_not_awaited()
        await scanner.run_once()
        assert read.await_args is not None
        assert read.await_args.kwargs["detail_timeout_seconds"] == (
            live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS
        )
    await scanner.run_once()
    assert read.await_count == 1


async def test_slow_positive_probe_leaves_the_full_released_stop_reserve(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give a known confirmation the full one-second reserve after a slow probe.

    Given: A released STOP with a summary and one second set aside for details.
    When: Detecting a confirmation uses nearly half of that reserve.
    Then: The later full read gets the entire reserve on its own turn.
    """
    now = datetime.now(UTC)
    episode = LatchedEpisode(str(uuid7()), "Reviewed", "operator", "owner", now, False)
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=AsyncMock())
    clock = [live_halt_paging.time.monotonic()]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    async def slow_positive_probe(*_args: object) -> bool:
        """Spend enough of the reserve to make an immediate detail read too short."""
        await asyncio.sleep(0)
        clock[0] += 0.45
        return True

    monkeypatch.setattr(scanner, "_released_cancel_page_needed", slow_positive_probe)
    read = AsyncMock(return_value=(_POSITION, ()))
    monkeypatch.setattr(scanner, "_read_details", read)
    reserve = live_halt_paging._RELEASED_RESERVE_TIMEOUT_SECONDS
    assert await scanner._read_follow_up(episode, {}, False, now, reserve) is None
    read.assert_not_awaited()
    assert await scanner._read_follow_up(episode, {}, False, now, reserve) == (_POSITION, ())
    read.assert_awaited_once_with(episode, reserve)


async def test_due_released_stop_full_read_precedes_other_released_probes(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read a confirmed pending follow-up before a slow idle stop uses the budget.

    Given: A recently checked released stop with a confirmed change and a longer-unread stop.
    When: Both stops share the next scan's read budget.
    Then: The due full read gets the untouched budget before the other stop is probed.
    """
    now = datetime.now(UTC)
    idle, ready = (
        LatchedEpisode(str(uuid7()), "Reviewed", "operator", "owner", now, False) for _ in range(2)
    )
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=AsyncMock())
    recipients = {"owner": None}
    monkeypatch.setattr(
        scanner,
        "_sent_protection",
        AsyncMock(return_value={"owner": live_halt_paging._SentProtection(True, set())}),
    )
    monkeypatch.setattr(scanner, "_page_revoked_kept_orders", AsyncMock())
    clock = [0.0]
    trace: list[tuple[str, str]] = []
    budget = live_halt_paging._PROTECTION_DETAIL_TIMEOUT_SECONDS
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    async def probe(episode: LatchedEpisode, *_args: object) -> bool:
        """Discover pending details or consume the remaining budget on an idle stop."""
        trace.append(("probe", episode.episode_id))
        if episode == ready:
            return True
        clock[0] += budget
        return False

    async def read(
        episode: LatchedEpisode, timeout_seconds: float
    ) -> tuple[HaltProtection, tuple[HaltKeptOrder, ...]]:
        """Record the full read and require the complete shared budget."""
        trace.append(("full", episode.episode_id))
        assert timeout_seconds == budget
        return _NOTHING, ()

    monkeypatch.setattr(scanner, "_released_cancel_page_needed", probe)
    monkeypatch.setattr(scanner, "_read_details", read)
    await scanner._follow_up([ready], recipients, now)
    await scanner._follow_up([idle, ready], recipients, now)
    assert trace == [
        ("probe", ready.episode_id),
        ("full", ready.episode_id),
        ("probe", idle.episode_id),
    ]


@pytest.mark.parametrize(
    ("source", "probe_error"),
    [("venue", None), ("command", None), ("venue", RuntimeError), ("venue", TimeoutError)],
    ids=["venue", "command", "probe-error", "probe-timeout"],
)
async def test_a_late_protective_cancel_after_a_persisted_final_page(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    probe_error: type[Exception] | None,
) -> None:
    """Send the newly confirmed native cancel without repeating earlier details.

    Given: Every recipient has a final page reporting wallet A's exposure and cancel.
    When: STOP is released, wallet B's late cancellation is stored and the scanner restarts.
    Then: B's owner and the resetter each get one page. A new owner gets it after access changes.
    """
    episode = await _latch(halt_repo)
    wallet_b, owner_a, owner_b, resetter, operator_a, operator_b = (str(uuid7()) for _ in range(6))
    owners_a = {owner_a: operator_a, owner_b: operator_b}
    recipients = {**owners_a, resetter: None}
    owners_by_wallet = {HALT_WALLET: owners_a, wallet_b: {owner_b: operator_b}}
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(
            side_effect=lambda *, repo, wallet_public_id, now: owners_by_wallet[wallet_public_id]
        ),
    )
    monkeypatch.setattr(halt_repo, "list_users_with_permission", AsyncMock(return_value=[resetter]))
    monkeypatch.setattr(live_halt_paging, "read_kept_halt_orders", AsyncMock(return_value=()))
    cancel_a = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", None, "old-stop", "stop", True
    )
    read = AsyncMock(return_value=HaltProtection("known", (cancel_a,), _POSITION.open_positions))
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", read)
    attempted: list[AlertEventInsertRow] = []

    async def persist(row: AlertEventInsertRow, now: datetime) -> None:
        """Store each submitted page through the real repository dedup path."""
        attempted.append(row)
        await _store_page(halt_repo, row, now)

    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist)
    await _store_cancel_confirmation(halt_repo, episode, cancel_a, "venue")
    await scanner.run_once()
    final_key = f"live_halt.{episode}.protection"
    async with halt_repo.session() as session:
        final = list(
            await session.scalars(select(AlertEvent).where(AlertEvent.dedup_key == final_key))
        )
    assert {row.user_public_id for row in final} == set(recipients)
    assert all("old-stop" in row.body and "long 1.5" in row.body for row in final)

    await _release(halt_repo, episode)
    read = AsyncMock(wraps=live_halt_protection.read_halt_protection)
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", read)
    await _assert_idle_cancel_scan(halt_repo, scanner, read)

    cancel_b = HaltProtectiveCancel(
        wallet_b, "kraken_futures", "ETH-USD-PERP", None, "outside-stop", "stop-loss", True
    )
    await _store_cancel_confirmation(halt_repo, episode, cancel_b, source)
    boundary = len(attempted)
    restarted = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=persist)
    await _scan_for_late_cancel(restarted, read, probe_error)

    prefix = f"live_halt.{episode}.late_cancel."
    async with halt_repo.session() as session:
        late = list(
            await session.scalars(select(AlertEvent).where(AlertEvent.dedup_key.startswith(prefix)))
        )
    assert {row.user_public_id for row in late} == {owner_b, resetter}
    assert len(late) == len(attempted[boundary:]) == 2
    _assert_late_cancel_payloads(late, final, wallet_b, source)

    owners_by_wallet[wallet_b][owner_a] = operator_a
    await restarted.run_once()
    await restarted.run_once()
    await restarted.run_once()
    assert [row["user_public_id"] for row in attempted[boundary + len(late) :]] == [owner_a]
    assert read.await_count == 2


def test_stored_protection_ignores_rows_without_native_identity() -> None:
    """Only usable identities in a legacy payload can suppress a repeat cancel page.

    Given: The stored page contains a complete native identity and legacy entries.
    When: The scanner reads the order identities already reported to the recipient.
    Then: Only the entry with the full wallet, exchange and native order ID counts.
    """
    native: JsonObject = {"wallet_public_id": HALT_WALLET, "exchange": "kraken"}
    payload: JsonObject = {
        "cancelled_protective_orders": [
            "legacy-order",
            native,
            {**native, "exchange_order_id": ""},
            {**native, "exchange_order_id": "venue-stop"},
        ],
    }
    assert live_halt_paging._reported_cancels(payload) == {(HALT_WALLET, "kraken", "venue-stop")}


async def test_previous_protection_read_failure_supplies_no_repeat_evidence(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Return no previous report evidence when its history cannot be read.

    Given: A persisted STOP episode whose alert history query times out.
    When: The scanner reads the recipient's previous protection reports.
    Then: It returns no previous confirmations for that scan.
    """
    since = datetime.now(UTC)
    await _latch(halt_repo)
    async with halt_repo.session() as session:
        [episode] = await latched_episodes(session, since)
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=AsyncMock())
    with patch.object(halt_repo, "session", side_effect=TimeoutError):
        assert await scanner._sent_protection(episode, {str(uuid7()): None}) == {}


async def test_protection_page_needed_falls_back_to_dedup_when_sent_evidence_is_absent(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check per-recipient dedup when the batch protection read supplied no evidence.

    Given: Two recipients who already received the final protection page, with an
        empty ``sent`` map as returned after a transient ``_sent_protection`` failure.
    When: ``_protection_page_needed`` runs normally and then when dedup lookup fails.
    Then: It returns False once all recipients are confirmed sent, and fails safe to
        True when the fallback dedup lookup raises an error.
    """
    since = datetime.now(UTC)
    await _latch(halt_repo)
    async with halt_repo.session() as session:
        [episode] = await latched_episodes(session, since)
    recipients: dict[str, str | None] = {str(uuid7()): None, str(uuid7()): None}
    for user in recipients:
        row = live_halt_paging.build_live_halt_alert_row(episode, user, None, _POSITION)
        await _store_page(halt_repo, row, episode.latched_at)
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=AsyncMock())

    assert await scanner._protection_page_needed(episode, recipients, {}) is False

    monkeypatch.setattr(live_halt_paging, "check_dedup_since", AsyncMock(side_effect=TimeoutError))
    assert await scanner._protection_page_needed(episode, recipients, {}) is True


@pytest.mark.parametrize("native_id", [None, "venue-stop"], ids=["no-native-id", "native-id"])
async def test_the_first_final_page_after_a_persisted_provisional_page_is_aggregate(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, native_id: str | None
) -> None:
    """Send the regular final page without an additional per-order notification.

    Given: The recipient has only a persisted provisional page from the deadline.
    When: Protection becomes known with a cancelled order.
    Then: The final summary includes that order once, even without a native ID.
    """
    episode = await _latch(halt_repo)
    user = str(uuid7())
    recipients: dict[str, str | None] = {user: None}
    monkeypatch.setattr(
        live_halt_paging, "resolve_live_halt_recipients", AsyncMock(return_value=recipients)
    )
    monkeypatch.setattr(
        live_halt_paging,
        "resolve_portfolio_drift_recipient_operators",
        AsyncMock(return_value=recipients),
    )
    monkeypatch.setattr(live_halt_paging, "read_kept_halt_orders", AsyncMock(return_value=()))
    read = AsyncMock(return_value=HaltProtection("pending", None, ()))
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", read)
    emit = AsyncMock(side_effect=partial(_store_page, halt_repo))
    scanner = live_halt_paging.LiveHaltPagingScanner(repo=halt_repo, emit_alert_row=emit)
    after_deadline = datetime.now(UTC) + timedelta(minutes=6)
    await scanner.run_once(after_deadline)
    assert len(_follow_ups(emit, "protection_gap")) == 1
    assert _follow_ups(emit) == []

    cancel = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "client-stop", native_id, "stop-loss", True
    )
    read.return_value = HaltProtection("known", (cancel,), ())
    await scanner.run_once(after_deadline + timedelta(seconds=1))
    [body] = _follow_ups(emit)
    assert "(client-stop)" in body
    assert [call.args[0]["dedup_key"] for call in emit.await_args_list] == [
        f"live_halt.{episode}",
        f"live_halt.{episode}.protection_gap",
        f"live_halt.{episode}.protection",
    ]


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
    Then: Every user without the final details gets the pending update.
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

    assert scans.recipients("protection") == (["user-a"] if user_a_has_the_details else [])
    assert scans.recipients("protection_gap") == (
        ["user-b"] if user_a_has_the_details else ["user-a", "user-b"]
    )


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


async def test_slow_released_stop_rotates_behind_unread_released_stops_on_next_scan(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rotate a released stop that burned the budget behind unread released stops.

    Given: Two released stops where the first burns the whole read budget on scan 1.
    When: Two consecutive scans run under a shared budget.
    Then: Scan 1 reads the first stop and exhausts the budget; scan 2 reads the
        previously unread second stop first and delivers its details.
    """
    ep_older = await _latch(halt_repo)
    await _release(halt_repo, ep_older)
    ep_newer = await _latch(halt_repo)
    await _release(halt_repo, ep_newer)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 1.0)
    clock = [0.0]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    read_order: list[str] = []

    async def _read(
        _session: object,
        episode_id: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        del active, detail_timeout_seconds
        read_order.append(episode_id)
        if episode_id == ep_older:
            clock[0] += 1.2
            return IncompleteHaltProtection()
        clock[0] += 0.1
        return _POSITION

    await scans.run(0, _read, ())
    assert read_order == [ep_older]
    assert scans.details() == []

    await scans.run(1, _read, ())
    assert read_order == [ep_older, ep_newer, ep_older]
    assert len(scans.details()) == 2


async def test_active_stop_always_runs_first_even_after_recent_read(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the active stop ahead of every released stop on every scan.

    Given: One released stop and one active stop whose detail read completes within
        the main budget while still reporting incomplete details.
    When: Two consecutive scans run.
    Then: The active stop runs before the released stop on both scans without
        triggering the reserve budget.
    """
    released_ep = await _latch(halt_repo)
    await _release(halt_repo, released_ep)
    active_ep = await _latch(halt_repo)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 5.0)
    clock = [0.0]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    read_order: list[tuple[str, float]] = []

    async def _read(
        _session: object,
        episode_id: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        del active
        read_order.append((episode_id, detail_timeout_seconds))
        clock[0] += 0.5
        return IncompleteHaltProtection()

    await scans.run(0, _read, ())
    await scans.run(1, _read, ())

    assert read_order == [
        (active_ep, 5.0),
        (released_ep, 4.5),
        (active_ep, 5.0),
        (released_ep, 4.5),
    ]


async def test_released_stop_gets_report_when_active_stop_hangs(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deliver a released stop's report even when the active stop hangs every scan.

    Given: One released stop with an open position and one active stop whose detail
        read burns the entire main budget on every scan.
    When: Two scans run.
    Then: The active stop runs first with the 5-second budget, the released stop still
        gets the 1-second reserve, and the released stop's report is sent.
    """
    released_ep = await _latch(halt_repo)
    await _release(halt_repo, released_ep)
    active_ep = await _latch(halt_repo)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 5.0)
    clock = [0.0]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    seen_budgets: list[tuple[str, float]] = []

    async def _read(
        _session: object,
        episode_id: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        del active
        seen_budgets.append((episode_id, detail_timeout_seconds))
        if episode_id == active_ep:
            clock[0] += 5.1
            return IncompleteHaltProtection()
        clock[0] += 0.05
        return _POSITION

    await scans.run(0, _read, ())
    await scans.run(1, _read, ())

    assert seen_budgets[:2] == [(active_ep, 5.0), (released_ep, 1.0)]
    assert len(scans.details()) == 2
    assert all("BTC-USD long 1.5" in page for page in scans.details())


async def test_active_and_released_stops_both_get_gap_report_when_both_hang(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send gap reports for both stops after five minutes when both detail reads hang.

    Given: One released stop whose kept-orders read hangs alongside a cancelled protective
        order, and one active stop whose detail read hangs and exhausts the main budget
        every scan.
    When: Scans run at minute 0 and minute 5.
    Then: Neither stop pages at minute 0, and both the active stop and the released stop
        receive their gap reports after five minutes.
    """
    released_ep = await _latch(halt_repo)
    await _release(halt_repo, released_ep)
    active_ep = await _latch(halt_repo)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 5.0)
    clock = [0.0]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])
    order = HaltProtectiveCancel(
        HALT_WALLET, "kraken", "BTC-USD", "stop-1", "venue-1", "stop", True
    )

    async def _read_protection(
        _session: object,
        episode_id: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        del active, detail_timeout_seconds
        if episode_id == active_ep:
            clock[0] += 5.1
            return IncompleteHaltProtection()
        clock[0] += 1.1
        return HaltProtection("known", (order,))

    async def _read_kept(
        _session: object,
        _episode_id: str,
        *,
        detail_timeout_seconds: float,
    ) -> None:
        del detail_timeout_seconds
        return None

    await scans.run(0, _read_protection, _read_kept)
    assert scans.gaps() == []

    await scans.run(5, _read_protection, _read_kept)

    gap_keys = {
        str(call.args[0]["dedup_key"])
        for call in scans.emit.await_args_list
        if str(call.args[0]["dedup_key"]).endswith(".protection_gap")
    }
    assert gap_keys == {
        f"live_halt.{active_ep}.protection_gap",
        f"live_halt.{released_ep}.protection_gap",
    }


async def test_released_stops_rotate_longest_unread_first_across_scans(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give every released stop a turn in longest-unread-first round-robin order.

    Given: Three released stops where each read exhausts the single scan budget.
    When: Four scans run consecutively.
    Then: Each stop is read once in the first three scans, and scan 4 returns to
        the stop read longest ago.
    """
    ep1 = await _latch(halt_repo)
    await _release(halt_repo, ep1)
    ep2 = await _latch(halt_repo)
    await _release(halt_repo, ep2)
    ep3 = await _latch(halt_repo)
    await _release(halt_repo, ep3)

    monkeypatch.setattr(live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS", 1.0)
    clock = [0.0]
    monkeypatch.setattr(live_halt_paging.time, "monotonic", lambda: clock[0])

    read_order: list[str] = []

    async def _read(
        _session: object,
        episode_id: str,
        _latched_at: datetime,
        *,
        active: bool,
        detail_timeout_seconds: float,
    ) -> HaltProtection:
        del active, detail_timeout_seconds
        read_order.append(episode_id)
        clock[0] += 1.2
        return IncompleteHaltProtection()

    for minute in range(4):
        await scans.run(minute, _read, ())

    assert len(read_order) == 4
    assert len(set(read_order[:3])) == 3
    assert read_order[3] == read_order[0]


async def test_prunes_read_order_history_for_expired_episodes(
    halt_repo: SQLAlchemyRepository, scans: _Scans, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Drop read-order tracking entries once an episode leaves the active scan horizon.

    Given: Two released stops read on scan 1, one of which later falls outside the
        24-hour paging horizon on scan 2.
    When: Scan 2 runs with only the newer episode in scope.
    Then: The expired episode is pruned while the live episode remains tracked.
    """
    old_ep = await _latch(halt_repo)
    await _release(halt_repo, old_ep)
    new_ep = await _latch(halt_repo)
    await _release(halt_repo, new_ep)

    await scans.run(0, IncompleteHaltProtection(), ())
    assert set(scans._scanner._last_detail_read_seq) == {old_ep, new_ep}

    only_new = [
        live_halt_paging.LatchedEpisode(
            episode_id=new_ep,
            latched_at=scans._start,
            reason="manual",
            actor_kind="owner",
            actor="owner-1",
            active=False,
        )
    ]
    monkeypatch.setattr(live_halt_paging, "latched_episodes", AsyncMock(return_value=only_new))

    await scans.run(1, IncompleteHaltProtection(), ())
    assert set(scans._scanner._last_detail_read_seq) == {new_ep}
