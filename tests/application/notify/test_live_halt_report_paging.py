"""Exercise which details of a stop are worth a page to the owner."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from functools import partial
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from snapper.application.notify import live_halt_paging
from snapper.application.trade import live_halt_protection
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import HaltKeptOrder
from snapper.application.trade.live_halt_protection import HaltOpenPosition
from snapper.application.trade.live_halt_protection import HaltProtection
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


def _detail_pages(emit: AsyncMock) -> list[str]:
    """List the texts of the detail pages sent so far."""
    rows = [call.args[0] for call in emit.await_args_list]
    return [row["body"] for row in rows if str(row["dedup_key"]).endswith(".protection")]


async def test_a_failed_read_after_the_release_pages_nobody(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Don't alarm the owner about a released stop because Snapper couldn't look.

    Given: A stop that was released, with nothing to report.
    When: One of its reads fails for an hour, and then finds a cancel without an outcome.
    Then: The failure pages nobody. The open cancel does.
    """
    episode = await _latch(halt_repo)
    await set_live_mode(halt_repo, "halted")
    await commit_live_halt_write(
        halt_repo,
        partial(reset_live_halt, reason="Reviewed", actor=OWNER_ACTOR, episode_id=episode),
    )
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    now = datetime.now(UTC)
    await scanner.run_once(now + timedelta(minutes=5))

    venue = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(live_halt_protection, "_venue_cancels", venue)
    for minutes in (6, 12, 66):
        await scanner.run_once(now + timedelta(minutes=minutes))

    assert venue.await_count == 3
    assert _detail_pages(emit) == []
    venue.side_effect = None
    venue.return_value = live_halt_protection._CancelEvidence({}, set(), True, False)
    await scanner.run_once(now + timedelta(minutes=67))
    assert len(_detail_pages(emit)) == 2


@pytest.mark.usefixtures("owners")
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
    monkeypatch: pytest.MonkeyPatch,
    details: HaltProtection,
    kept_orders: tuple[HaltKeptOrder, ...] | None,
    says: str,
) -> None:
    """Send the one detail page of a stop with gaps only when nothing better comes.

    Given: A stop that has been active for ten minutes.
    When: Its reads fail for four minutes, work once with nothing to report, and then fail
        for good.
    Then: The page with what is known goes out five minutes after the last complete read.
    """
    await _latch(halt_repo)
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    start = datetime.now(UTC) + timedelta(minutes=10)

    async def scan(minute: int, protection: HaltProtection, kept: object) -> list[str]:
        """Scan with these answers and list the detail pages sent since the stop."""
        read, read_kept = AsyncMock(return_value=protection), AsyncMock(return_value=kept)
        monkeypatch.setattr(live_halt_paging, "read_halt_protection", read)
        monkeypatch.setattr(live_halt_paging, "read_kept_halt_orders", read_kept)
        await scanner.run_once(start + timedelta(minutes=minute))
        return _detail_pages(emit)

    assert await scan(0, details, kept_orders) == []
    assert await scan(4, details, kept_orders) == []
    assert await scan(5, _NOTHING, ()) == []
    assert await scan(6, details, kept_orders) == []
    assert await scan(10, details, kept_orders) == []
    pages = await scan(11, details, kept_orders)

    assert len(pages) == 2
    assert all(says in page for page in pages)


@pytest.mark.usefixtures("owners")
async def test_the_page_waits_for_the_orders_that_the_stop_keeps(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Don't use up the one detail page while a part of it can't be read.

    Given: An active stop with an open position and an order that it keeps.
    When: The read of the kept orders fails once and works on the next scan.
    Then: The page goes out with the second scan and lists the kept order.
    """
    await _latch(halt_repo)
    emit = AsyncMock()
    scanner = _scanner(halt_repo, monkeypatch, emit)
    monkeypatch.setattr(live_halt_paging, "read_halt_protection", AsyncMock(return_value=_POSITION))
    monkeypatch.setattr(
        live_halt_paging, "read_kept_halt_orders", AsyncMock(side_effect=[None, (_KEPT,)])
    )
    now = datetime.now(UTC)

    await scanner.run_once(now)
    assert _detail_pages(emit) == []
    await scanner.run_once(now + timedelta(seconds=5))

    pages = _detail_pages(emit)
    assert len(pages) == 2
    assert all("BTC-USD long 1.5" in page and "(exit-1)" in page for page in pages)
