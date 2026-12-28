"""Exercise which details of a stop are worth a page to the owner."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from pathlib import Path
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
from snapper.application.trade.live_halt_protection import IncompleteHaltProtection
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
        """List the pages about a lasting gap in the details."""
        return _follow_ups(self.emit, "protection_gap")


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


async def test_a_release_during_the_read_silences_a_gap(
    halt_repo: SQLAlchemyRepository, scans: _Scans
) -> None:
    """Ask again whether the stop is active before alarming anybody about a gap.

    Given: An active stop whose details couldn't be read for five minutes.
    When: The owner releases it while the scanner waits for the next failing read.
    Then: Nobody gets a page about the gap.
    """
    episode = await _latch(halt_repo)
    await scans.run(0, IncompleteHaltProtection(), None)

    async def released_meanwhile(*_arguments: object, **_options: object) -> HaltProtection:
        """Fail after the owner has released the stop."""
        await _release(halt_repo, episode)
        return IncompleteHaltProtection()

    await scans.run(5, released_meanwhile, None)

    assert scans.gaps() == scans.details() == []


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

    Given: A released stop, and a read of its details that keeps failing.
    When: The other reads show a cancel without a final outcome, or nothing of note.
    Then: After five minutes both recipients hear of the open cancel. A gap alone is silent
        and doesn't even look up who may see what.
    """
    await _release(halt_repo, await _latch(halt_repo))
    users = AsyncMock(return_value=[])
    with patch.object(halt_repo, "list_users_with_permission", users):
        await scans.run(0, details, kept_orders)
        await scans.run(4, details, kept_orders)
        assert scans.gaps() == []

        await scans.run(5, details, kept_orders)

    assert len(scans.gaps()) == pages
    assert scans.details() == []
    assert users.await_count == (1 if pages else 0)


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
