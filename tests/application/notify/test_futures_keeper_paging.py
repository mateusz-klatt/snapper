"""Verify the alarm for a futures position that is still open after its end.

The pages go through the real notifier into a real database, because its rules for storing a
page decide whether a reminder can go out at all.
"""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterator
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update

from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.notify import futures_keeper_paging as paging
from snapper.application.notify.futures_keeper_paging import FuturesKeeperPagingScanner
from snapper.application.notify.live_halt_paging import AlertRowEmitter
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_PAGE_PREFIX
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade.live_halt import latch_live_halt
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_loss_store import insert_keeper_loss_trip
from snapper.data.futures_keeper_loss_store import record_keeper_loss_rounds
from snapper.data.futures_keeper_loss_store import write_keeper_foreign_position
from snapper.data.futures_keeper_loss_store import write_keeper_loss_unknown
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import AlertEvent
from snapper.data.models import User
from snapper.data.models import UserOperatorMembership
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.helpers.live_halt import SYSTEM_ACTOR

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
END = datetime(2026, 4, 1, 12, tzinfo=UTC)
LOT = Decimal("0.0003")


@dataclass(frozen=True, slots=True)
class _Notifier:
    """One run of the notifier, with everything that it publishes."""

    sidecar: NotifySidecar
    send: AsyncMock

    @property
    def scanner(self) -> FuturesKeeperPagingScanner:
        """Return the scanner that the notifier has wired."""
        return self.sidecar._futures_keeper_paging_scanner


@dataclass(frozen=True, slots=True)
class _Case:
    """A database, a wallet and an administrator who gets every page."""

    repo: SQLAlchemyRepository
    admin: str = ""
    wallet: str = field(default_factory=lambda: str(uuid7()))

    def notifier(self) -> _Notifier:
        """Start from nothing but the database, like a notifier after a restart."""
        send = AsyncMock()
        publisher = MagicMock(spec=MessagePublisher, tracker=SequenceTracker(), send=send)
        sidecar = NotifySidecar(
            subscriber=MagicMock(spec=ValidatedSubscriber),
            repo=self.repo,
            apns=None,
            apns_topic="",
            tracker=SequenceTracker(),
            publisher=publisher,
        )
        return _Notifier(sidecar, send)

    async def add_user(self, role: str, wallet: str | None = None) -> str:
        """Store a user, and for a wallet also a desk of the user that may trade on it."""
        user, desk = str(uuid7()), str(uuid7())
        since = END - timedelta(days=1)
        rows: list[User | UserOperatorMembership | WalletOperatorScopeGrant] = [
            User(
                public_id=user,
                username=user,
                password_hash="unused",
                role=role,
                created_at=since,
                session_id="seed",
                sequence_id=1,
                timestamp=since,
            )
        ]
        if wallet is not None:
            rows += [
                UserOperatorMembership(
                    user_public_id=user,
                    operator_public_id=desk,
                    session_id="seed",
                    sequence_id=2,
                    timestamp=since,
                ),
                WalletOperatorScopeGrant(
                    operator_public_id=desk,
                    wallet_public_id=wallet,
                    granted_by_user_public_id=user,
                    scope_kind="underlying",
                    underlying_public_id=str(uuid7()),
                    session_id="seed",
                    sequence_id=3,
                    timestamp=since,
                ),
            ]
        async with self.repo.session() as session:
            session.add_all(rows)
            await session.commit()
        return user

    async def pages(self) -> list[AlertEvent]:
        """Read every stored page, oldest first."""
        async with self.repo.session() as session:
            return list(await session.scalars(select(AlertEvent).order_by(AlertEvent.timestamp)))

    async def add_loss_trip(self, mode: KeeperMode = "live") -> None:
        """Store the chosen mode's first loss trip in the fixture."""
        trip = KeeperLossTrip(
            self.wallet, mode, END, Decimal("-19.8754"), Decimal("10.125"), ACCOUNT_DIGEST
        )
        async with self.repo.session() as session:
            await insert_keeper_loss_trip(session, trip)
            await session.commit()

    async def set_loss_unknown(self, mode: KeeperMode, since: datetime | None) -> None:
        """Start or clear a persisted unreadable-loss episode in the fixture."""
        async with self.repo.session() as session:
            await write_keeper_loss_unknown(session, self.wallet, mode, since)
            await session.commit()


@pytest.fixture
async def case(tmp_path: Path) -> AsyncIterator[_Case]:
    """Provide an empty database with one administrator."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'notify.db').as_posix()}")
    await repo.create_all()
    try:
        empty = _Case(repo)
        yield replace(empty, admin=await empty.add_user("admin"))
    finally:
        await repo.engine.dispose()


@dataclass(frozen=True, slots=True)
class _KeeperPagingRun:
    """One keeper that writes outside-position episodes to the notifier's database."""

    case: _Case
    tables: FakeTables
    venue: FakeKraken
    keeper: FuturesTargetKeeper

    async def step(self, moment: str) -> None:
        """Run the keeper and scan the resulting evidence at the same clock time."""
        self.venue.clock.move_to(moment)
        await self.keeper.make_pass()
        await self.case.notifier().scanner.run_once(self.venue.clock())


@pytest.fixture
def keeper_run(case: _Case, monkeypatch: pytest.MonkeyPatch) -> _KeeperPagingRun:
    """Join the fake venue and keeper journal to durable outside-position paging."""
    tables, clock = FakeTables(), FakeClock()
    venue = FakeKraken(tables, clock)
    remember = tables.set_foreign_position

    async def persist(wallet: str, observed_at: datetime, *, present: bool) -> bool:
        """Persist the episode for the real scanner and mirror it for the fake guard reads."""
        async with case.repo.session() as session:
            await write_keeper_foreign_position(session, wallet, observed_at, present=present)
            await session.commit()
        return await remember(wallet, observed_at, present=present)

    monkeypatch.setattr(tables, "set_foreign_position", persist)
    return _KeeperPagingRun(case, tables, venue, FuturesTargetKeeper(tables, venue, WALLET, clock))


@pytest.fixture
def log() -> Iterator[list[str]]:
    """Collect every log line, with its level."""
    lines: list[str] = []
    handler = logger.add(lambda line: lines.append(str(line)), level=0, format="{level} {message}")
    try:
        yield lines
    finally:
        logger.remove(handler)


def _opening(
    wallet: str,
    *,
    instrument: str = "BTC-USD-PERP",
    mode: KeeperMode = "live",
    number: int = 0,
    side: TradeSideEnum = BUY,
) -> KeeperRecord:
    """Return an opening order that nobody has answered yet."""
    order = KeeperOrder(KeeperScope(wallet, mode, instrument), END.date(), number, "open", 1)
    return KeeperRecord(order, SENT, side, LOT, END - timedelta(hours=1), ends_at=END)


def _executed(sent: KeeperRecord, size: Decimal = LOT) -> KeeperRecord:
    """Return Kraken's answer that an order was executed."""
    return replace(sent, event=ACCEPTED, size=size, price=Decimal(50000), ends_at=None)


def _closing(opening: KeeperRecord) -> KeeperRecord:
    """Return a closing order at the end of a round."""
    return replace(
        opening,
        order=replace(opening.order, purpose="close"),
        side=SELL if opening.side == BUY else BUY,
        happened_at=END,
        ends_at=None,
    )


def _finished(opening: KeeperRecord) -> KeeperRecord:
    """Return the record that nothing is left of a round."""
    return replace(opening, event=FINISHED, size=Decimal(0), happened_at=END, ends_at=None)


async def test_page_tells_the_right_people_what_to_do(case: _Case) -> None:
    """Page the owners of the wallet and whoever may reset the live halt, and nobody else.

    Given: A short round of which a third was closed. Its wallet has two owners, and one of
        them is an administrator. There are also another administrator, a viewer and the
        owner of another wallet.
    When: The notifier scans 15 minutes after the end, and both owners then lose the wallet.
    Then: The owners and the administrators get a safety-critical page with the open rest and
        the way out. A page that still waits for its delivery doesn't reach the owner who is
        no administrator any more.
    """
    owner = await case.add_user("viewer", case.wallet)
    both = await case.add_user("admin", case.wallet)
    await case.add_user("viewer", str(uuid7()))
    await case.add_user("viewer")
    opening = _opening(case.wallet, instrument="ETH-USD-PERP", side=SELL)
    closing = _closing(opening)
    records = [opening, _executed(opening), closing, _executed(closing, Decimal("0.0001"))]
    await store_records(case.repo, records)
    notifier = case.notifier()
    await notifier.scanner.run_once(END + timedelta(minutes=15))
    pages = {page.user_public_id: page for page in await case.pages()}
    desks = {user: page.operator_public_id is not None for user, page in pages.items()}
    assert desks == {owner: True, both: True, case.admin: False}
    page = pages[owner]
    assert (page.alert_type, page.priority, page.is_safety_critical) == (
        "critical_system_error",
        "high",
        True,
    )
    assert page.title == "Futures position may still be open"
    assert page.body == (
        "ETH-USD-PERP short, up to 0.0002, should have been closed at 2026-04-01 12:00 UTC, but "
        f"no record says that it was. Look at the Kraken account of wallet {case.wallet} and "
        "close the position there if it is still open. This alarm repeats until the futures "
        "target keeper has recorded the end."
    )
    assert page.payload == {"live_wallet_public_id": case.wallet, "body_suppressed": False}
    frames = [call.args[1] for call in notifier.send.await_args_list]
    assert {frame.user_public_id for frame in frames} == pages.keys()
    thread = f"snapper.futures_keeper.{opening.order.client_order_id}"
    assert {frame.thread_key for frame in frames} == {thread}
    async with case.repo.session() as session:
        await session.execute(update(WalletOperatorScopeGrant).values(known_to=END))
        await session.commit()
    is_refused = {}
    for user, stored in pages.items():
        row = await case.repo.get_alert_event_by_public_id(stored.public_id)
        assert row is not None
        checker = ScopeRevalidator(SequenceTracker())
        is_refused[user] = await checker.should_skip_send(row, case.repo, END)
    assert is_refused == {owner: True, both: False, case.admin: False}


async def test_live_loss_trip_pages_only_authorized_owners_once(case: _Case) -> None:
    """Page once about the live trip without disclosing portfolio amounts.

    Given: A live trip and users with different wallet access,
    When: The notifier scans before the live trip and after it across a restart,
    Then: Only the live wallet's owners and resetters get one privacy-safe page each.
    """
    owner = await case.add_user("viewer", case.wallet)
    both = await case.add_user("admin", case.wallet)
    await case.add_user("viewer", str(uuid7()))
    await case.add_user("viewer")
    first = case.notifier()
    await first.scanner.run_once(END - timedelta(microseconds=1))
    assert await case.pages() == []
    await case.add_loss_trip()
    await first.scanner.run_once(END)
    restarted = case.notifier()
    await restarted.scanner.run_once(END + timedelta(hours=12))

    pages = {page.user_public_id: page for page in await case.pages()}
    assert {user: page.operator_public_id is not None for user, page in pages.items()} == {
        owner: True,
        both: True,
        case.admin: False,
    }
    assert {page.dedup_key for page in pages.values()} == {
        f"{LIVE_WALLET_PAGE_PREFIX}keeper.loss.trip.{case.wallet}.live.{END.isoformat()}.0"
    }
    for page in pages.values():
        assert page.title == "Futures keeper loss limit reached"
        assert page.body == (
            "New live keeper openings are blocked. Check the Kraken account for open "
            "positions. This page repeats every five minutes while a position may still be open."
        )
        assert page.payload == {"live_wallet_public_id": case.wallet, "body_suppressed": False}
        assert (page.alert_type, page.priority, page.is_safety_critical) == (
            "critical_system_error",
            "high",
            True,
        )
    assert first.send.await_count == 3
    restarted.send.assert_not_awaited()

    async with case.repo.session() as session:
        await session.execute(update(WalletOperatorScopeGrant).values(known_to=END))
        await session.commit()
    revoked = await case.repo.get_alert_event_by_public_id(pages[owner].public_id)
    assert revoked is not None
    checker = ScopeRevalidator(SequenceTracker())
    assert await checker.should_skip_send(revoked, case.repo, END)


async def test_unknown_loss_episode_pages_after_five_minutes_then_rearms(case: _Case) -> None:
    """Notify each unresolved live risk episode once after the five-minute boundary.

    Given: A live episode of unreadable combined risk,
    When: The live episode lasts five minutes, clears and later starts again,
    Then: The owner's notifications are timely and distinct, with no claim of a close.
    """
    await case.set_loss_unknown("live", END)
    due = END + timedelta(minutes=5)
    initial = case.notifier()
    await initial.scanner.run_once(due - timedelta(microseconds=1))
    assert await case.pages() == []
    await initial.scanner.run_once(due)
    restarted = case.notifier()
    await restarted.scanner.run_once(due + timedelta(minutes=1))
    restarted.send.assert_not_awaited()

    await case.set_loss_unknown("live", None)
    next_episode = END + timedelta(minutes=20)
    await restarted.scanner.run_once(next_episode)
    assert len(await case.pages()) == 1
    await case.set_loss_unknown("live", next_episode)
    await restarted.scanner.run_once(next_episode + timedelta(minutes=5))
    pages = await case.pages()
    assert len(pages) == 2
    assert [page.dedup_key for page in pages] == [
        f"{LIVE_WALLET_PAGE_PREFIX}keeper.loss.unknown.{case.wallet}.live.{since.isoformat()}.0"
        for since in (END, next_episode)
    ]
    assert {page.user_public_id for page in pages} == {case.admin}
    assert all(page.title == "Futures keeper risk is unknown" for page in pages)
    assert all(
        page.body
        == (
            "New live keeper openings are blocked while the combined result is unknown. "
            "Check the Kraken account and keeper status."
        )
        for page in pages
    )


@pytest.mark.parametrize(
    ("scans", "expected"),
    [
        (["14:59.999999", "15:00", "29:59", "30:00", "30:01", "45:00", "45:02"], [1, 4, 6]),
        (["28:00", "30:00", "42:59", "43:01", "45:00", "58:00", "58:02"], [0, 3, 6]),
        (["15:00", "59:00", "60:00", "73:59", "74:01"], [0, 1, 4]),
    ],
    ids=["steady", "late start", "long outage"],
)
async def test_pages_are_never_closer_than_fifteen_minutes(
    case: _Case, scans: list[str], expected: list[int], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Page from 15 minutes after the end and keep the distance across restarts.

    Given: An open round and scans at some times after its end.
    When: Every scan is made by a new notifier, which knows only the database.
    Then: The first possible scan pages, and after that the first one more than 15 minutes
        after the last page. No other scan does, not even at the start of a new slot, and
        none tries to store a page in vain.
    """
    opening = _opening(case.wallet)
    await store_records(case.repo, [opening, _executed(opening)])
    insert = AsyncMock(wraps=case.repo.insert_alert_event_if_dedup_absent)
    monkeypatch.setattr(case.repo, "insert_alert_event_if_dedup_absent", insert)
    times = []
    for clock in scans:
        minutes, seconds = clock.split(":")
        times.append(END + timedelta(minutes=int(minutes), seconds=float(seconds)))
        await case.notifier().scanner.run_once(times[-1])
    assert [page.timestamp for page in await case.pages()] == [times[i] for i in expected]
    assert insert.await_count == len(expected)


@pytest.mark.parametrize("trip", [False, True], ids=["overdue", "loss trip"])
async def test_two_notifiers_send_one_page(
    case: _Case, monkeypatch: pytest.MonkeyPatch, trip: bool
) -> None:
    """Let only one of two notifiers send a page.

    Given: Two notifiers with their own connections and an overdue round or a loss trip.
    When: Both have found that there is no page yet, and then both send one.
    Then: The administrator gets one.
    """
    if trip:
        await case.add_loss_trip()
    else:
        await store_records(case.repo, [_opening(case.wallet)])
    other = replace(case, repo=SQLAlchemyRepository(str(case.repo.engine.url)))
    notifiers = case.notifier(), other.notifier()
    both_are_ready = asyncio.Barrier(2)
    for notifier in notifiers:
        emit = notifier.scanner._emit_alert_row

        async def emit_together(
            row: AlertEventInsertRow, now: datetime, emit: AlertRowEmitter = emit
        ) -> None:
            """Wait for the other notifier before the page is stored."""
            await both_are_ready.wait()
            await emit(row, now)

        monkeypatch.setattr(notifier.scanner, "_emit_alert_row", emit_together)
    now = END + timedelta(minutes=20)
    try:
        await asyncio.gather(*(notifier.scanner.run_once(now) for notifier in notifiers))
    finally:
        await other.repo.engine.dispose()
    assert [page.user_public_id for page in await case.pages()] == [case.admin]
    assert sum(notifier.send.await_count for notifier in notifiers) == 1


async def test_every_open_live_round_has_its_own_page(case: _Case) -> None:
    """Look at every round, not only at the first or the last one of a contract.

    Given: Rounds that may be open: two of one contract, one of another contract, one of
        another wallet and one without any answer. Next to them a finished round, one with an
        executed closing order, one that was refused, one of the other mode and one that ended
        a second later.
    When: The notifier scans 15 minutes after the end of the others.
    Then: There is one page for each overdue round that may be open, and no other page.
    """
    first, second = _opening(case.wallet), _opening(case.wallet, number=2)
    contract = _opening(case.wallet, instrument="ETH-USD-PERP")
    wallet = _opening(str(uuid7()))
    unanswered = _opening(case.wallet, number=5)
    finished, closed, refused = (_opening(case.wallet, number=number) for number in (1, 3, 4))
    still_open = [first, second, contract, wallet, unanswered]
    records = [
        *still_open,
        *(_executed(opening) for opening in (first, second, contract, wallet)),
        *(finished, _executed(finished), _finished(finished)),
        *(closed, _executed(closed), _closing(closed), _executed(_closing(closed))),
        *(refused, replace(refused, event=REFUSED, size=Decimal(0), ends_at=None)),
        _opening(case.wallet, mode="dry_run"),
        replace(_opening(case.wallet, number=6), ends_at=END + timedelta(seconds=1)),
    ]
    assert await store_records(case.repo, records) == len(records)
    await case.notifier().scanner.run_once(END + timedelta(minutes=15))
    assert sorted(page.thread_key or "" for page in await case.pages()) == sorted(
        f"snapper.futures_keeper.{opening.order.client_order_id}" for opening in still_open
    )


async def test_empty_tables_cost_two_queries(case: _Case, log: list[str]) -> None:
    """Do only the overdue-record and loss-notice reads when both are empty.

    Given: No order record or loss notice.
    When: The notifier scans.
    Then: It reads the two sources, writes no log line and stores no page.
    """
    statements: list[str] = []

    def remember(_connection: object, _cursor: object, statement: str, *_: object) -> None:
        """Keep the text of a statement."""
        statements.append(statement)

    scanner = case.notifier().scanner
    engine = case.repo.engine.sync_engine
    event.listen(engine, "before_cursor_execute", remember)
    try:
        await scanner.run_once()
    finally:
        event.remove(engine, "before_cursor_execute", remember)
    assert len(statements) == 2
    assert "FROM futures_keeper_records" in statements[0]
    assert "FROM futures_keeper_loss_trips" in statements[1]
    assert "result_usd" not in statements[1]
    assert "limit_usd" not in statements[1]
    assert log == []
    assert await case.pages() == []


@pytest.mark.parametrize("trip", [False, True], ids=["overdue", "loss trip"])
async def test_nobody_to_page_is_critical(case: _Case, log: list[str], trip: bool) -> None:
    """Say in the log that an alarm reaches nobody.

    Given: An open round or a loss trip, and no owner and no active administrator.
    When: The notifier scans.
    Then: There is a critical log line and no page.
    """
    async with case.repo.session() as session:
        await session.execute(update(User).values(is_active=False))
        await session.commit()
    if trip:
        await case.add_loss_trip()
    else:
        await store_records(case.repo, [_opening(case.wallet)])
    await case.notifier().scanner.run_once(END + timedelta(minutes=15))
    incident = "a futures loss notice" if trip else "an open futures position"
    assert log == [f"CRITICAL futures_keeper_paging: nobody to page about {incident}\n"]
    assert await case.pages() == []


@pytest.mark.parametrize("trip", [False, True], ids=["overdue", "loss trip"])
async def test_failed_page_is_repeated_and_harms_nobody_else(
    case: _Case, monkeypatch: pytest.MonkeyPatch, log: list[str], trip: bool
) -> None:
    """Page the others when one page fails, and try that one again.

    Given: Two administrators, and a page that can't be stored for the first one.
    When: The notifier scans, and again a minute later.
    Then: The second one gets the page at once and the first one a minute later.
    """
    first, second = sorted([case.admin, await case.add_user("admin")])
    if trip:
        await case.add_loss_trip()
    else:
        await store_records(case.repo, [_opening(case.wallet)])
    scanner = case.notifier().scanner
    emit = scanner._emit_alert_row

    async def emit_for_second(row: AlertEventInsertRow, now: datetime) -> None:
        """Fail for the first administrator."""
        if row["user_public_id"] == first:
            raise OSError
        await emit(row, now)

    times = [END + timedelta(minutes=minutes) for minutes in (15, 16)]
    with monkeypatch.context() as broken:
        broken.setattr(scanner, "_emit_alert_row", emit_for_second)
        await scanner.run_once(times[0])
    await scanner.run_once(times[1])
    pages = [(page.user_public_id, page.timestamp) for page in await case.pages()]
    assert pages == [(second, times[0]), (first, times[1])]
    assert [line.splitlines()[0] for line in log if line.startswith("ERROR")] == [
        f"ERROR futures_keeper_paging: recipient {first} failed, will retry"
    ]


async def test_unreadable_table_is_reported_and_stops_no_other_scanner(
    case: _Case, monkeypatch: pytest.MonkeyPatch, log: list[str]
) -> None:
    """Keep the notifier and its other alarms running while the records can't be read.

    Given: An open round in a table that can't be read, and a live halt. The pause between
        two scans is a minute, and shorter for this test.
    When: The notifier starts, the table can be read again, and the notifier is stopped.
    Then: The failed scans are in the log and the halt is paged. The open round is paged as
        soon as the table is back. No task is left.
    """
    await store_records(case.repo, [_opening(case.wallet)])
    async with case.repo.session() as session:
        await latch_live_halt(session, "because of a test", SYSTEM_ACTOR)
        await session.execute(text("ALTER TABLE futures_keeper_records RENAME TO away"))
        await session.commit()
    assert paging.FUTURES_KEEPER_SCAN_INTERVAL_SECONDS == 15
    monkeypatch.setattr(paging, "FUTURES_KEEPER_SCAN_INTERVAL_SECONDS", 0.02)
    notifier = case.notifier()
    sidecar, scanner = notifier.sidecar, notifier.scanner
    monkeypatch.setattr(sidecar._subscriber, "recv_multipart", asyncio.Event().wait)
    failure = "ERROR futures_keeper_paging: scan failed, will retry: OperationalError\n"

    async def reach(alert_types: set[str], failures: int) -> None:
        """Wait for these types of stored pages and for some failed scans."""
        while (
            log.count(failure) < failures
            or {page.alert_type for page in await case.pages()} != alert_types
        ):
            await asyncio.sleep(0.02)

    running = asyncio.create_task(sidecar.start())
    try:
        await asyncio.wait_for(reach({"live_halt_latched"}, failures=2), 5)
        assert "keeper=pending" in sidecar.diagnostic_state()
        async with case.repo.session() as session:
            await session.execute(text("ALTER TABLE away RENAME TO futures_keeper_records"))
            await session.commit()
        await asyncio.wait_for(reach({"live_halt_latched", "critical_system_error"}, 2), 5)
    finally:
        await sidecar.stop()
        await asyncio.wait_for(running, 5)
    assert scanner._loop_task is not None and scanner._loop_task.done()


async def test_scanner_that_never_started_can_be_stopped(case: _Case) -> None:
    """Allow a stop at any time.

    Given: A scanner that was not started.
    When: It is stopped, then started and stopped twice.
    Then: Nothing is raised, and its loop has ended.
    """
    scanner = case.notifier().scanner
    await scanner.stop()
    assert scanner._loop_task is None
    await scanner.start()
    await scanner.stop()
    await scanner.stop()
    assert scanner._loop_task is not None and scanner._loop_task.cancelled()


@pytest.mark.parametrize("mode", ["live", "dry_run"])
async def test_loss_trip_repeats_every_five_minutes_while_position_is_open(
    case: _Case, mode: KeeperMode
) -> None:
    """Page on the first scan, repeat at five minutes and stop repeats when flat.

    Given: A durable loss trip and an open round in its own mode.
    When: Independent notifier instances scan before and at the repeat deadline, then after close.
    Then: The owner gets precisely two pages for that trip.
    """
    opening = _opening(case.wallet, mode=mode)
    await store_records(case.repo, [opening, _executed(opening)])
    await case.add_loss_trip(mode)
    for offset in (0, 15, 299, 300, 301):
        await case.notifier().scanner.run_once(END + timedelta(seconds=offset))
    await store_records(case.repo, [_finished(opening)])
    await case.notifier().scanner.run_once(END + timedelta(minutes=10))
    assert [page.timestamp for page in await case.pages()] == [END, END + timedelta(minutes=5)]


async def test_missing_round_pages_once_and_changed_account_pages_immediately(case: _Case) -> None:
    """Give round uncertainty and an account swap their own persistent notices.

    Given: A cached open loss, a finished unknown round, and a different verified account.
    When: The notifier scans the durable evidence twice.
    Then: Both notices arrive on the first scan without repeat or raw account data.
    """
    opening = _opening(case.wallet)
    round_id = opening.order.client_order_id
    mark = KeeperLossObservation(
        case.wallet, "live", ACCOUNT_DIGEST, END, {round_id: Decimal(-3)}, ()
    )
    lost = replace(mark, open_losses={}, unknown_rounds=(round_id,))
    async with case.repo.session() as session:
        await record_keeper_loss_rounds(session, mark)
        await session.flush()
        assert await record_keeper_loss_rounds(session, lost) == {round_id: Decimal(-3)}
        await write_keeper_loss_unknown(session, case.wallet, "live", END, account_mismatch=True)
        await session.commit()
    await case.notifier().scanner.run_once(END)
    await case.notifier().scanner.run_once(END + timedelta(minutes=5))
    assert {page.title for page in await case.pages()} == {
        "Futures keeper account identity changed",
        "Futures keeper round result is unknown",
    }


async def test_outside_position_is_paged_once_per_episode_after_notifier_restart(
    case: _Case,
) -> None:
    """Deliver one specific owner page per outside-position episode.

    Given: A wallet with both general unreadable risk and a confirmed outside position.
    When: The notifier scans, restarts, then catches an episode that has already cleared.
    Then: Only the specific notice pages immediately, and each episode pages once.
    """
    async with case.repo.session() as session:
        await write_keeper_loss_unknown(session, case.wallet, "live", END - timedelta(minutes=6))
        await write_keeper_foreign_position(session, case.wallet, END, present=True)
        await session.commit()
    await case.notifier().scanner.run_once(END)
    await case.notifier().scanner.run_once(END + timedelta(minutes=5))

    next_episode = END + timedelta(minutes=8)
    async with case.repo.session() as session:
        await write_keeper_foreign_position(session, case.wallet, next_episode, present=False)
        await write_keeper_loss_unknown(session, case.wallet, "live", None)
        await write_keeper_foreign_position(session, case.wallet, next_episode, present=True)
        await write_keeper_foreign_position(
            session, case.wallet, next_episode + timedelta(seconds=1), present=False
        )
        await session.commit()
    caught_up = next_episode + timedelta(seconds=2)
    await case.notifier().scanner.run_once(caught_up)
    await case.notifier().scanner.run_once(next_episode + timedelta(minutes=5))

    pages = await case.pages()
    assert [page.timestamp for page in pages] == [END, caught_up]
    assert all(
        page.title == "Futures position opened outside the keeper"
        and "A position opened outside the keeper makes the combined futures loss unknown."
        in page.body
        and "blocks new live openings while this exposure is unresolved" in page.body
        and "opened by hand" in page.body
        for page in pages
    )
    assert all(page.is_safety_critical and page.user_public_id == case.admin for page in pages)


@pytest.mark.parametrize("phase", ["opening", "closing", "finishing"])
async def test_lagging_snapshot_after_keeper_order_does_not_page(
    keeper_run: _KeeperPagingRun, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    """Keep old venue snapshots from causing a false outside-position episode.

    Given: A keeper round with an executed opening and, for the closing cases, a full timed close.
    When: The position list lags for one look after an execution or while the round is finished.
    Then: The risk is unknown during the lag and recovers on the next look without a page.
    """
    run = keeper_run
    run.tables.signal = KeeperWish(BUY, at("09:09"), "open ETH")
    await run.step("09:10")
    [opening] = run.venue.sent
    if phase != "opening":
        await run.step("15:00")
        _, close = run.venue.sent
        assert close.order.purpose == "close" and close.size == opening.size
    lagging, fresh = {
        "opening": ("09:10:15", "09:10:30"),
        "closing": ("15:00:15", "15:00:30"),
        "finishing": ("15:01", "15:01:15"),
    }[phase]
    read_position = run.venue.read_position

    async def lag_once(instrument: str) -> KeeperPosition:
        """Return the pre-execution size in exactly one snapshot."""
        position = await read_position(instrument)
        if instrument == ETH and run.venue.clock() == at(lagging):
            return replace(position, size=NOTHING if phase == "opening" else opening.size)
        return position

    monkeypatch.setattr(run.venue, "read_position", lag_once)
    await run.step(lagging)
    assert not run.tables.foreign_positions
    assert not await run.case.pages()
    live = run.keeper._desks["live"]
    assert live.marked_result is None
    assert any(record.event == FINISHED for record in run.tables.records) == (phase == "finishing")

    await run.step(fresh)
    assert live.marked_result is not None
    assert not run.tables.foreign_positions
    assert not await run.case.pages()


@pytest.mark.parametrize("kind", ["tracked", "unsupported", "disappears", "unreadable"])
async def test_new_outside_exposure_blocks_before_it_can_page(
    keeper_run: _KeeperPagingRun, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Block openings while the keeper waits for outside exposure to be confirmed.

    Given: A flat keeper journal and an opening signal, with exposure outside the journal.
    When: Later looks confirm it, find a flat wallet, or briefly return a stale snapshot.
    Then: Persistent exposure pages once, and one unsupported look sends no page.
    """
    run = keeper_run
    run.tables.signal = KeeperWish(BUY, at("09:09"), "open ETH")
    read_position = run.venue.read_position

    async def show_exposure(instrument: str) -> KeeperPosition:
        """Show a tracked size or the venue's independent unsupported-contract flag."""
        position = await read_position(instrument)
        if kind == "tracked" and instrument == BTC:
            return replace(position, size=LOT)
        if kind == "unreadable":
            return replace(position, other_contract_unreadable=True)
        if kind == "unsupported" and run.venue.clock() == at("09:10:15"):
            old = at("09:09")
            return replace(position, read_at=old, server_time=old, other_contract_present=True)
        if kind != "tracked" and (kind != "disappears" or run.venue.clock() == at("09:10")):
            return replace(position, other_contract_present=True)
        return position

    monkeypatch.setattr(run.venue, "read_position", show_exposure)
    await run.step("09:10")
    assert not run.venue.sent
    assert not run.tables.foreign_positions
    assert not await run.case.pages()

    await run.step("09:10:15")
    if kind == "unsupported":
        assert not run.tables.foreign_positions
        await run.step("09:10:30")
        assert not run.venue.sent
        assert not await run.case.pages()
        await run.step("09:10:45")

    if kind == "disappears":
        [opening] = run.venue.sent
        assert opening.order.scope.instrument == ETH
        assert not run.tables.foreign_positions
        assert not await run.case.pages()
    elif kind == "unreadable":
        assert not run.venue.sent and not run.tables.foreign_positions
        assert not await run.case.pages()
    else:
        confirmed_at = run.venue.clock()
        assert not run.venue.sent
        assert run.tables.foreign_positions == {WALLET: confirmed_at}
        await run.step("09:16")
        [page] = await run.case.pages()
        assert page.title == "Futures position opened outside the keeper"
        assert page.timestamp == confirmed_at
