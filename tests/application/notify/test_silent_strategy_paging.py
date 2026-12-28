"""Verify the alarm for a live strategy that went silent with something open.

The pages go through the real notifier into a real database, because its rules
for storing a page decide whether a reminder can go out at all.
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from httpx import AsyncClient
from loguru import logger
from sqlalchemy import update

from snapper.application.notify import silent_strategy_paging as paging
from snapper.application.notify.scope_revalidation import ScopeRevalidator
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.notify.silent_strategy_paging import SilentStrategyPagingScanner
from snapper.application.process_manager.strategy_guard import StrategyExposure
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatusEnum
from snapper.data.models import AlertEvent
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import HeartbeatData
from tests.application.notify import test_futures_keeper_paging as keeper
from tests.data.test_strategy_inventory import _Ledger
from tests.server.test_strategy_guard import GuardCase

MINUTE = timedelta(minutes=1)
LIVE_TOPICS = ["signals.kraken.BTC-EUR.live"]


@dataclass(frozen=True, slots=True)
class _Case:
    """A stored strategy, its ledger, an administrator and the wallet's owner."""

    strategy: GuardCase
    people: keeper._Case
    admin: str
    owner: str
    start: datetime

    def notifier(self) -> NotifySidecar:
        """Start from nothing but the database, like a notifier after a restart."""
        return self.people.notifier().sidecar

    async def buy(self) -> None:
        """Let the strategy buy a lot that it still holds."""
        ledger = self.strategy.ledger
        instrument = await ledger.instrument("BTC-EUR")
        await ledger.fill(instrument, strategy=ledger.scope.strategy_public_id)

    async def scan(self, notifier: NotifySidecar, minute: float) -> list[AlertEvent]:
        """Scan at a minute after the start and return every page stored so far."""
        await notifier._silent_strategy_paging_scanner.run_once(self.start + minute * MINUTE)
        return await self.people.pages()

    async def beat(
        self, notifier: NotifySidecar, minute: float, topics: list[str], name: str = "btc"
    ) -> None:
        """Send a heartbeat of a strategy over the notifier's bus."""
        data = HeartbeatData(
            public_id=str(uuid7()),
            timestamp=self.start,
            session_id="strategy",
            sequence_id=1,
            component=f"strategy.{name}",
            sequence=1,
            status=HealthStatusEnum.HEALTHY,
            lag_ms=0,
            meta={"output_topics": [*topics]},
        )
        await notifier._dispatch(
            f"system.heartbeats.strategy.{name}",
            data.model_dump_json().encode(),
            self.start + minute * MINUTE,
        )


@pytest.fixture
async def case(tmp_path: Path) -> AsyncIterator[_Case]:
    """Provide a database with an administrator and an owner of the wallet."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'silent.db').as_posix()}")
    await repo.create_all()
    ledger = _Ledger(repo)
    people = keeper._Case(repo, wallet=ledger.scope.wallet_public_id)
    try:
        yield _Case(
            strategy=GuardCase(repo, ledger, MagicMock(spec=AsyncClient)),
            people=people,
            admin=await people.add_user("admin"),
            owner=await people.add_user("viewer", people.wallet),
            start=datetime.now(UTC),
        )
    finally:
        await repo.engine.dispose()


async def test_silence_with_a_position_pages_until_it_ends(case: _Case) -> None:
    """The right people learn that nothing watches the position, and again later.

    Given: A live strategy that holds a lot and sends no heartbeat. There is
        also a viewer without the wallet.
    When: The notifier scans during half an hour and is restarted in between.
    Then: The owner and the administrator get a page after five minutes and
        another one 15 minutes later. The restart repeats none. An owner who
        loses the wallet doesn't get a late delivery.
    """
    await case.strategy.store()
    await case.buy()
    await case.people.add_user("viewer")
    notifier = case.notifier()
    assert await case.scan(notifier, 0) == []
    assert await case.scan(notifier, 4.9) == []
    pages = {page.user_public_id: page for page in await case.scan(notifier, 5)}
    assert pages.keys() == {case.owner, case.admin}
    page = pages[case.owner]
    assert (page.alert_type, page.priority, page.is_safety_critical, page.title) == (
        "critical_system_error",
        "high",
        True,
        "Live strategy is silent",
    )
    assert page.body == (
        "btc has sent no heartbeat for 5 minutes, so its stop loss may not be watched. "
        "It holds 0.0004 BTC-EUR. "
        "Restart the strategy, or close the position and cancel its orders by hand."
    )
    assert page.payload == {
        "live_wallet_public_id": case.people.wallet,
        "deep_link_path": "/system",
        "body_suppressed": False,
    }
    restarted = case.notifier()
    for minute in (6, 11, 19.9):
        assert len(await case.scan(restarted, minute)) == 2
    assert len(await case.scan(restarted, 20)) == 4
    assert len(await case.scan(restarted, 21)) == 4
    async with case.people.repo.session() as session:
        await session.execute(update(WalletOperatorScopeGrant).values(known_to=case.start))
        await session.commit()
    for user, is_skipped in ((case.owner, True), (case.admin, False)):
        row = await case.people.repo.get_alert_event_by_public_id(pages[user].public_id)
        assert row is not None
        checker = ScopeRevalidator(SequenceTracker())
        assert await checker.should_skip_send(row, case.people.repo, case.start) is is_skipped


async def test_only_the_heartbeat_of_the_live_strategy_counts(case: _Case) -> None:
    """A paper twin with the same name can't hide the silence.

    Given: A live strategy with a working order.
    When: It sends heartbeats for a while. Then only a paper strategy of the
        same name, other senders and broken frames are heard.
    Then: The page comes five minutes after the last heartbeat of its own.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.beat(notifier, 4, LIVE_TOPICS)
    scanner = notifier._silent_strategy_paging_scanner
    late = case.start + 8 * MINUTE
    await case.beat(notifier, 8, ["signals.paper.BTC-EUR.btc"])
    scanner.observe("system.heartbeats.strategy.btc", b"{", late)
    scanner.observe("system.heartbeats.strategy.plan_executor", _bare_heartbeat(), late)
    scanner.observe("system.heartbeats.feed.kraken", _bare_heartbeat(), late)
    assert await case.scan(notifier, 8.9) == []
    pages = await case.scan(notifier, 9)
    assert len(pages) == 2
    assert "It has 1 working order(s). " in pages[0].body


def _bare_heartbeat() -> bytes:
    """Build a heartbeat of a component that isn't a strategy."""
    data = HeartbeatData(
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        session_id="s",
        sequence_id=1,
        component="strategy.plan_executor",
        sequence=1,
        status=HealthStatusEnum.HEALTHY,
        lag_ms=0,
    )
    return data.model_dump_json().encode()


@pytest.mark.parametrize("exchange", ["kraken", "paper"])
async def test_silence_without_exposure_is_no_alarm(case: _Case, exchange: str) -> None:
    """A strategy that has nothing open may be silent, and so may a paper one.

    Given: A live strategy without a position, or a paper one with a lot.
    When: It is silent for ten minutes.
    Then: Nobody is paged.
    """
    await case.strategy.store(exchange=exchange)
    if exchange == "paper":
        await case.buy()
    notifier = case.notifier()
    await case.scan(notifier, 0)
    assert await case.scan(notifier, 9) == []
    assert await case.scan(notifier, 10) == []


async def test_a_strategy_switched_off_on_purpose_reminds_once_a_day(case: _Case) -> None:
    """An accepted risk stays visible without paging all day.

    Given: A disabled live strategy that still holds a lot.
    When: The notifier scans for more than a day.
    Then: There is one round of pages per day.
    """
    await case.strategy.store(enabled=False)
    await case.buy()
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    assert len(await case.scan(notifier, 5)) == 2
    assert len(await case.scan(notifier, 60 * 24 + 4)) == 2
    assert len(await case.scan(notifier, 60 * 24 + 5)) == 4


@pytest.mark.parametrize("enabled", [True, False])
async def test_an_unreadable_strategy_is_reported_while_enabled(case: _Case, enabled: bool) -> None:
    """What can't be checked counts as a problem, but not for an old config.

    Given: A strategy with a running launch that has no recorded parameters.
    When: It stays silent for ten minutes.
    Then: An enabled one is reported, only to the administrator, because the
        wallet isn't known. A disabled one isn't reported.
    """
    await case.strategy.store(enabled=enabled)
    await case.strategy.launch_record(None)
    notifier = case.notifier()
    assert await case.scan(notifier, 0) == []
    assert await case.scan(notifier, 9) == []
    pages = await case.scan(notifier, 10)
    assert [page.user_public_id for page in pages] == ([case.admin] if enabled else [])
    if enabled:
        assert "What it still has open is unknown. " in pages[0].body
        assert pages[0].payload is not None
        assert pages[0].payload["reason"] == "exposure_unreadable"


@pytest.mark.parametrize("role", ["task", "strategy"])
async def test_only_a_strategy_has_to_record_what_it_was_started_with(
    case: _Case, role: str
) -> None:
    """A task isn't reported as a strategy that can't be read.

    Given: A task whose killed run still counts as running, recorded without
        the usual wrapper around its parameters. The process was a task when
        that run started, or still a strategy.
    When: The notifier scans.
    Then: Only the run of the strategy is logged as unreadable.
    """
    await case.strategy.store_process("btc", role="task", parameters={"days_back": 30})
    await case.strategy.launch_record({"symbols": [], "days_back": 30}, role=role)
    lines: list[str] = []
    handler = logger.add(lambda line: lines.append(str(line)), level="WARNING", format="{message}")
    try:
        assert await case.scan(case.notifier(), 0) == []
    finally:
        logger.remove(handler)
    warnings = [line.split(":")[1].strip() for line in lines]
    assert warnings == ([] if role == "task" else ["can't check 'btc'"])


async def test_owners_only_see_their_own_wallet(case: _Case) -> None:
    """A strategy that moves between wallets doesn't tell one owner about the other.

    Given: A running launch on a wallet with a lot, while the stored config
        already names another wallet that has nothing open.
    When: The strategy is silent.
    Then: Only the owner of the wallet with the lot is paged, and the admin.
    """
    other = str(uuid7())
    await case.people.add_user("viewer", other)
    await case.strategy.store(wallet_public_id=other)
    await case.strategy.launch(wallet_public_id=case.people.wallet)
    await case.buy()
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    pages = await case.scan(notifier, 5)
    assert {page.user_public_id for page in pages} == {case.owner, case.admin}
    assert {(page.payload or {})["live_wallet_public_id"] for page in pages} == {case.people.wallet}


async def test_one_failing_recipient_does_not_stop_the_others(case: _Case) -> None:
    """Every recipient is served independently.

    Given: Two recipients, of whom the first one's page can't be stored.
    When: The scanner pages.
    Then: The second one is still served.
    """
    await case.strategy.store()
    await case.buy()
    emit = AsyncMock(side_effect=[RuntimeError("no"), None])
    scanner = SilentStrategyPagingScanner(case.people.repo, emit)
    for minute in (0, 4, 5):
        await scanner.run_once(case.start + minute * MINUTE)
    assert {call.args[0]["user_public_id"] for call in emit.await_args_list} == {
        case.admin,
        case.owner,
    }


async def test_nobody_to_page_is_logged(case: _Case, monkeypatch: pytest.MonkeyPatch) -> None:
    """An alarm without a recipient leaves a trace.

    Given: A silent strategy with a lot, and no recipients.
    When: The scanner pages.
    Then: A critical line says so.
    """
    await case.strategy.store()
    await case.buy()
    monkeypatch.setattr(
        case.people.repo, "list_users_with_permission", AsyncMock(return_value=set())
    )
    monkeypatch.setattr(
        paging, "resolve_portfolio_drift_recipient_operators", AsyncMock(return_value={})
    )
    lines: list[str] = []
    handler = logger.add(lambda line: lines.append(str(line)), level="CRITICAL", format="{message}")
    try:
        await case.scan(case.notifier(), 0)
        notifier = case.notifier()
        for minute in (0, 4, 5):
            await case.scan(notifier, minute)
    finally:
        logger.remove(handler)
    assert [line.strip() for line in lines] == [
        "silent_strategy_paging: nobody to page about 'btc'"
    ]


async def test_loop_survives_a_failed_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed scan is retried, and stopping works at any time.

    Given: A scanner whose first scan fails.
    When: It is stopped before the start, started, and stopped after two scans.
    Then: The second scan has run and the loop has ended.
    """
    scanner = SilentStrategyPagingScanner(MagicMock(spec=Repository), AsyncMock())
    await scanner.stop()
    await scanner.run_once()
    second = asyncio.Event()

    async def scan() -> None:
        """Fail once, then report the second scan."""
        if run.await_count > 1:
            second.set()
            return
        raise RuntimeError("database")

    run = AsyncMock(side_effect=scan)
    monkeypatch.setattr(scanner, "run_once", run)
    monkeypatch.setattr(paging, "SILENT_STRATEGY_SCAN_INTERVAL_SECONDS", 0)
    await scanner.start()
    async with asyncio.timeout(5):
        await second.wait()
    await scanner.stop()
    assert scanner._loop_task is not None
    assert scanner._loop_task.done()


async def test_a_failed_read_is_no_alarm_for_others(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A short database problem doesn't page about healthy or paper strategies.

    Given: Exposure and launches that can't be read.
    When: The live strategy still sends heartbeats, or the config is a paper one.
    Then: Nobody is paged.
    """
    monkeypatch.setattr(paging, "read_live_configs", AsyncMock(side_effect=TimeoutError))
    await case.strategy.store()
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.beat(notifier, 9, LIVE_TOPICS)
    assert await case.scan(notifier, 10) == []
    assert await case.scan(notifier, 11) == []
    stored = await paging.read_current_process_configs(case.people.repo)
    parameters = stored["btc"]["parameters"]
    assert isinstance(parameters, dict)
    paper = {"btc": {**stored["btc"], "parameters": {**parameters, "exchange": "paper"}}}
    monkeypatch.setattr(paging, "read_current_process_configs", AsyncMock(return_value=paper))
    assert await case.scan(notifier, 29) == []
    assert await case.scan(notifier, 30) == []


async def test_a_broken_config_does_not_stop_the_scan(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One process that can't be judged leaves the others watched.

    Given: A config without parameters next to a silent strategy with a lot.
    When: The notifier scans.
    Then: The strategy with the lot is paged about.
    """
    await case.strategy.store()
    await case.buy()
    stored = await paging.read_current_process_configs(case.people.repo)
    configs = {"broken": {"enabled": True}, **stored}
    monkeypatch.setattr(paging, "read_current_process_configs", AsyncMock(return_value=configs))
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    assert len(await case.scan(notifier, 5)) == 2


async def test_a_busy_notifier_does_not_blame_a_healthy_strategy(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Heartbeats that wait behind a slow frame aren't silence.

    Given: A live strategy with a lot. Its heartbeats queue up behind a frame
        that the real receive loop handles for ten minutes.
    When: The notifier scans during that frame, right after it, and once the
        strategy has stayed silent for five minutes of listening.
    Then: Only the real silence pages.
    """
    await case.strategy.store()
    await case.buy()
    notifier = case.notifier()
    clock = case.start
    monkeypatch.setattr(notifier, "_clock", lambda: clock)
    await case.scan(notifier, 0)
    entered, release, drained = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def slow(topic: str, payload: bytes, now: datetime) -> None:
        """Wait inside the handling of the first frame."""
        entered.set()
        await release.wait()

    async def receive() -> tuple[str, bytes]:
        """Hand out one frame, then report that the loop listens again."""
        if entered.is_set():
            drained.set()
            await asyncio.Event().wait()
        return "admin.user_deactivated", b"{}"

    monkeypatch.setattr(notifier, "_dispatch", slow)
    monkeypatch.setattr(notifier._subscriber, "recv_multipart", receive)
    loop = asyncio.create_task(notifier._receive_loop())
    try:
        async with asyncio.timeout(5):
            await entered.wait()
            assert await case.scan(notifier, 10) == []
            clock = case.start + 10 * MINUTE
            release.set()
            await drained.wait()
        assert await case.scan(notifier, 10) == []
        assert await case.scan(notifier, 14.9) == []
        assert len(await case.scan(notifier, 15)) == 2
    finally:
        loop.cancel()
        await asyncio.wait([loop])


async def test_a_heartbeat_read_late_still_counts(case: _Case) -> None:
    """A heartbeat that waited in the queue ends the silence when it is read.

    Given: A live strategy with a lot, and a notifier that was busy for ten
        minutes after four minutes of listening.
    When: It reads a heartbeat of the strategy afterwards.
    Then: The page comes five minutes after that heartbeat.
    """
    await case.strategy.store()
    await case.buy()
    notifier = case.notifier()
    await case.scan(notifier, 0)
    times = iter((case.start + 4 * MINUTE, case.start + 14 * MINUTE))
    with notifier._silent_strategy_paging_scanner.handling(lambda: next(times)):
        assert await case.scan(notifier, 13) == []
    await case.beat(notifier, 14, LIVE_TOPICS)
    assert await case.scan(notifier, 18.9) == []
    assert len(await case.scan(notifier, 19)) == 2


@pytest.mark.parametrize("is_heard", [False, True])
async def test_a_live_config_that_is_not_valid_is_still_watched(
    case: _Case, monkeypatch: pytest.MonkeyPatch, is_heard: bool
) -> None:
    """A broken config can't switch the alarm off.

    Given: An enabled live strategy whose stored parameters aren't valid. A
        launch with valid parameters is running.
    When: That launch is silent, or still sends heartbeats.
    Then: The silent one is reported to the administrator, the other isn't.
    """
    await case.strategy.store()
    await case.strategy.launch()
    stored = await paging.read_current_process_configs(case.people.repo)
    parameters = stored["btc"]["parameters"]
    assert isinstance(parameters, dict)
    broken = {"btc": {**stored["btc"], "parameters": {**parameters, "inputs": 7}}}
    monkeypatch.setattr(paging, "read_current_process_configs", AsyncMock(return_value=broken))
    notifier = case.notifier()
    await case.scan(notifier, 0)
    if is_heard:
        await case.beat(notifier, 4, LIVE_TOPICS)
    await case.scan(notifier, 4)
    pages = await case.scan(notifier, 5)
    assert [page.user_public_id for page in pages] == ([] if is_heard else [case.admin])


async def test_a_failed_read_says_nothing_about_other_processes(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database problem doesn't log an error for every process.

    Given: A process that is no strategy, and launches that can't be read.
    When: The notifier scans.
    Then: Nobody is paged and no error is logged.
    """
    configs = {"feed": {"enabled": True, "class": "a.Feed", "parameters": {"exchange": "kraken"}}}
    monkeypatch.setattr(paging, "read_current_process_configs", AsyncMock(return_value=configs))
    monkeypatch.setattr(paging, "read_live_configs", AsyncMock(side_effect=TimeoutError))
    lines: list[str] = []
    handler = logger.add(lambda line: lines.append(str(line)), level="ERROR", format="{message}")
    try:
        notifier = case.notifier()
        await case.scan(notifier, 0)
        assert await case.scan(notifier, 9) == []
        assert await case.scan(notifier, 10) == []
    finally:
        logger.remove(handler)
    assert lines == []


@dataclass(frozen=True, slots=True)
class _Origin:
    """What the record of an order says about its sender.

    Attributes:
        signal: Strategy name on the order's signal.
        is_own_review: Whether an AI review of ``btc`` approved the order.
        is_plan: Whether an execution plan sent it.
    """

    signal: str | None = None
    is_own_review: bool = False
    is_plan: bool = False

    async def send(self, strategy: GuardCase) -> None:
        """Store a working order with these records."""
        links: dict[str, str] = {}
        if self.signal is not None:
            links["signal_public_id"] = await strategy.signal(self.signal)
        if self.is_own_review:
            own = strategy.ledger.scope.strategy_public_id
            assert own is not None
            links["ai_review_public_id"] = await strategy.review(own)
        if self.is_plan:
            links["plan_public_id"] = str(uuid7())
        await strategy.command("accepted", **links)


@pytest.mark.parametrize(
    ("origin", "is_paged"),
    [
        pytest.param(_Origin(signal="fresh"), False, id="running-strategy"),
        pytest.param(_Origin(is_plan=True), False, id="execution-plan"),
        pytest.param(_Origin(is_own_review=True), True, id="own"),
        pytest.param(_Origin(signal="fresh", is_own_review=True), True, id="own-with-same-name"),
        pytest.param(_Origin(signal="gone"), True, id="deleted-strategy"),
        pytest.param(_Origin(), True, id="unknown"),
    ],
)
async def test_a_finished_run_answers_only_for_its_own_and_unknown_orders(
    case: _Case, origin: _Origin, is_paged: bool
) -> None:
    """A healthy strategy's order isn't blamed on a disabled one beside it.

    Given: A disabled strategy that was never heard, and a running one that
        sends heartbeats, on the same wallet and market.
    When: The notifier scans while one order is open.
    Then: The disabled one is reported for an order that is its own or of
        unknown origin, and not for that of the running one or of a plan.
    """
    await case.strategy.store(enabled=False)
    await case.strategy.store(name="fresh", params={})
    await case.strategy.ledger.instrument("BTC-EUR")
    await origin.send(case.strategy)
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.beat(notifier, 9, LIVE_TOPICS, "fresh")
    await case.scan(notifier, 9)
    pages = await case.scan(notifier, 10)
    assert {page.user_public_id for page in pages} == (
        {case.owner, case.admin} if is_paged else set()
    )
    assert all(page.body.startswith("btc has sent no heartbeat for 10 minutes") for page in pages)


async def test_a_silent_strategy_is_reported_once_for_its_order(case: _Case) -> None:
    """Exactly the strategy that sent the order is reported.

    Given: A strategy without AI reviews that has an order and went silent, and
        a disabled reviewed one on the same wallet and market.
    When: The notifier scans.
    Then: Both recipients get one page, about the strategy with the order.
    """
    await case.strategy.store(enabled=False)
    await case.strategy.store(name="fresh", params={})
    await case.strategy.ledger.instrument("BTC-EUR")
    await _Origin(signal="fresh").send(case.strategy)
    notifier = case.notifier()
    for minute in (0, 4, 5):
        pages = await case.scan(notifier, minute)
    assert {page.user_public_id for page in pages} == {case.owner, case.admin}
    assert [page.body.split()[0] for page in pages] == ["fresh", "fresh"]


@pytest.mark.parametrize(
    "origin",
    [_Origin(is_own_review=True), _Origin(signal="btc")],
    ids=["reviewed-entry", "unreviewed-exit"],
)
async def test_an_order_of_a_reviewed_strategy_is_not_blamed_on_a_named_one(
    case: _Case, origin: _Origin
) -> None:
    """A reviewed strategy is known by its AI review and by its signal.

    Given: A running reviewed strategy with an order, and a disabled one without
        reviews on the same wallet and market. The order opens a position with
        an AI review, or closes one without.
    When: The notifier scans.
    Then: Nobody is paged.
    """
    await case.strategy.store()
    await case.strategy.store(name="old", enabled=False, params={})
    await case.strategy.ledger.instrument("BTC-EUR")
    await origin.send(case.strategy)
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.beat(notifier, 9, LIVE_TOPICS)
    await case.scan(notifier, 9)
    assert await case.scan(notifier, 10) == []


async def test_a_copy_with_the_same_name_does_not_take_the_order_away(case: _Case) -> None:
    """An order that two strategies could have sent counts for both.

    Given: A silent reviewed strategy with an order that only its signal names,
        and a disabled copy without reviews that has the same strategy name.
    When: The notifier scans.
    Then: Both are reported.
    """
    await case.strategy.store()
    await case.strategy.store(process="copy", enabled=False, params={})
    await case.strategy.ledger.instrument("BTC-EUR")
    await _Origin(signal="btc").send(case.strategy)
    notifier = case.notifier()
    for minute in (0, 4, 5):
        pages = await case.scan(notifier, minute)
    assert {page.body.split()[0] for page in pages} == {"btc", "copy"}


@pytest.mark.parametrize("fault", ["moved", "launch-without-record", "invalid-config"])
async def test_an_order_that_its_sender_does_not_cover_still_counts(
    case: _Case, fault: str
) -> None:
    """No order drops out because its sender can't answer for it.

    Given: A disabled strategy, and an order of another one that was moved to
        another market or can't be checked itself.
    When: The notifier scans.
    Then: The disabled strategy is reported.
    """
    await case.strategy.store(enabled=False)
    markets = ["ETH-EUR"] if fault == "moved" else ["BTC-EUR"]
    changes: dict[str, object] = {"params": {}, "outputs": markets}
    if fault == "invalid-config":
        changes["inputs"] = 7
    await case.strategy.store(enabled=fault != "invalid-config", name="fresh", **changes)
    if fault == "launch-without-record":
        await case.strategy.launch_record(None, name="fresh")
    await case.strategy.ledger.instrument("BTC-EUR")
    await _Origin(signal="fresh").send(case.strategy)
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.beat(notifier, 9, [f"signals.kraken.{market}.live" for market in markets], "fresh")
    await case.scan(notifier, 9)
    pages = await case.scan(notifier, 10)
    assert [page.body.split()[0] for page in pages] == ["btc", "btc"]


@pytest.mark.parametrize("is_heard", [True, False], ids=["healthy", "crash-loop"])
async def test_a_start_is_no_silence_but_a_crash_loop_is(case: _Case, is_heard: bool) -> None:
    """A new strategy gets one scan until it is heard, however often it starts.

    Given: A notifier that has listened for ten minutes.
    When: A strategy is switched on and has an order before its first
        heartbeat. Then it is heard, or it crashes and starts again.
    Then: The first scan pages nobody. The second one pages only about the
        strategy that wasn't heard.
    """
    await case.strategy.ledger.instrument("BTC-EUR")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 10)
    await case.strategy.store()
    await case.strategy.launch()
    await case.strategy.command("accepted")
    assert await case.scan(notifier, 11) == []
    if is_heard:
        await case.beat(notifier, 11.05, LIVE_TOPICS)
    await case.strategy.launch()
    assert len(await case.scan(notifier, 12)) == (0 if is_heard else 2)


async def test_a_heartbeat_clears_the_suspicion(case: _Case) -> None:
    """Two suspicions only count when no heartbeat lies between them.

    Given: A strategy with an order that was found silent once and then heard.
    When: It is silent again.
    Then: The first scan that notices pages nobody, the next one does.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    await case.beat(notifier, 4.5, LIVE_TOPICS)
    assert await case.scan(notifier, 5) == []
    assert await case.scan(notifier, 9) == []
    assert len(await case.scan(notifier, 10)) == 2


async def test_a_heartbeat_during_the_check_prevents_the_page(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The silence is measured again after the database was read.

    Given: A silent strategy with an order that one scan has found suspicious.
    When: Its heartbeat arrives while the next scan reads what is open.
    Then: Nobody is paged. A new silence is reported like the first one.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    read = paging.read_exposure

    async def read_slowly(
        repository: SQLAlchemyRepository, name: str, configs: list[JsonObject]
    ) -> StrategyExposure:
        """Read the exposure and let a heartbeat arrive meanwhile."""
        exposure = await read(repository, name, configs)
        await case.beat(notifier, 5.05, LIVE_TOPICS)
        return exposure

    with monkeypatch.context() as patched:
        patched.setattr(paging, "read_exposure", read_slowly)
        assert await case.scan(notifier, 5) == []
    assert await case.scan(notifier, 9.1) == []
    assert len(await case.scan(notifier, 10.1)) == 2


async def test_the_second_look_waits_for_five_minutes_of_listening(case: _Case) -> None:
    """Two scans that lie close together on the listening clock don't page early.

    Given: A silent strategy with an order, found suspicious after four minutes.
    When: The notifier handles one frame for five minutes, and scans again.
    Then: The page comes only when it has listened for five minutes.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    times = iter((case.start + 4 * MINUTE, case.start + 9 * MINUTE))
    with notifier._silent_strategy_paging_scanner.handling(lambda: next(times)):
        assert await case.scan(notifier, 9) == []
    assert await case.scan(notifier, 9.9) == []
    pages = await case.scan(notifier, 10)
    assert len(pages) == 2
    assert "no heartbeat for 5 minutes" in pages[0].body


async def test_a_failed_scan_keeps_the_suspicion(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database problem can't postpone the page again and again.

    Given: A silent strategy with an order that one scan has found suspicious.
    When: One scan can't read the configs, and one can't read the recipients.
    Then: The next scan that works pages.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    notifier = case.notifier()
    await case.scan(notifier, 0)
    await case.scan(notifier, 4)
    failure = AsyncMock(side_effect=OSError("database"))
    with monkeypatch.context() as patched:
        patched.setattr(paging, "read_current_process_configs", failure)
        with pytest.raises(OSError, match="database"):
            await case.scan(notifier, 5)
    with monkeypatch.context() as patched:
        patched.setattr(case.people.repo, "list_users_with_permission", failure)
        assert await case.scan(notifier, 6) == []
    assert len(await case.scan(notifier, 7)) == 2


async def test_the_same_client_order_id_in_another_wallet_hides_nothing(case: _Case) -> None:
    """An order is told apart by its command, not by its client order ID.

    Given: A silent strategy with an order of unknown origin, and an order of
        an execution plan in another wallet with the same client order ID.
    When: The notifier scans.
    Then: The strategy is reported.
    """
    await case.strategy.store()
    await case.strategy.ledger.instrument("BTC-EUR")
    await case.strategy.command("accepted")
    await case.strategy.command(
        "accepted", wallet_public_id=str(uuid7()), plan_public_id=str(uuid7())
    )
    notifier = case.notifier()
    for minute in (0, 4, 5):
        pages = await case.scan(notifier, minute)
    assert len(pages) == 2
