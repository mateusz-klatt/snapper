"""What the rest of Snapper does when an executor reports that its start isn't finished."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.engine import trader as trader_module
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.core.types import HealthStatusEnum
from snapper.core.wallet_short import compute_wallet_short
from snapper.infrastructure.exchanges.errors import VenueUnavailableError
from snapper.messaging.executors import base
from snapper.messaging.executors import patient_start
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.messaging.schemas.data import HeartbeatData
from tests.application.engine.test_engine_trader import _configure_settings

WALLET = "019dbb34-f439-77bd-afa8-ee5321d60307"
SHORT = compute_wallet_short(WALLET)


class _StartingExecutor:
    """A futures executor of one wallet whose start meets a venue that is away."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Begin the start at second 0."""
        self.now = 0.0
        self.sent: list[tuple[str, bytes]] = []
        monkeypatch.setattr(patient_start, "time", SimpleNamespace(monotonic=lambda: self.now))
        self.executor = KrakenFuturesOrderExecutor(wallet_public_id=WALLET)
        self.executor.msg_publisher = MagicMock(send=AsyncMock(side_effect=self._send))
        self.executor._patient_start.begin()
        monkeypatch.setattr(self.executor._patient_start, "wait", AsyncMock())

    async def _send(self, topic: str, message: HeartbeatData) -> None:
        """Keep the frame as it goes over the wire."""
        self.sent.append((topic, message.to_json().encode()))

    async def meet_a_timeout(self) -> None:
        """Fail once, so that the start knows its obstacle."""
        step = AsyncMock(side_effect=[VenueUnavailableError("read failed", "timeout"), None])
        await self.executor._patient_start.repeat_while_away(step, "kraken_futures")

    async def report_at(self, seconds: float) -> list[tuple[str, bytes]]:
        """Return what the executor sends at this age of its start."""
        self.now = seconds
        self.sent.clear()
        await self.executor._report_overdue_start()
        return list(self.sent)

    async def run_with(self, good_reads: int) -> tuple[str, bytes]:
        """Return the heartbeat of the running executor after some good reconciliations."""
        self.executor.running = True
        self.executor._patient_start.end()
        self.executor._venue_recon_success_streak = good_reads
        self.sent.clear()
        await self.executor._send_heartbeat(HealthStatusEnum.HEALTHY, 0, [])
        [frame] = self.sent
        return frame


async def test_the_trader_holds_back_orders_until_the_executor_has_recovered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Halt the wallet at this venue, and release it only for proven good health.

    Given: A trader with this wallet on two venues, and an executor of one of them whose start
        isn't finished.
    When: The start takes 59 and then 60 seconds. Later the executor runs, and a heartbeat of
        the process before it arrives late.
    Then: The halt begins at 60 seconds and only at this venue. It ends after the running
        executor has reported enough good reconciliations for ten seconds.
    """
    _configure_settings(monkeypatch)
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(trader_module, "time", SimpleNamespace(monotonic=lambda: clock.now))
    trader = TraderCoordinator()
    here, elsewhere = (
        f"kraken_futures.PF_XBTUSD.live.w{SHORT}",
        f"kraken.BTC-USD.live.w{SHORT}",
    )
    for shard in (here, elsewhere):
        trader.trade_service.get_position(shard)
    source = _StartingExecutor(monkeypatch)

    def halted_after(frame: tuple[str, bytes], at: float) -> bool:
        """Deliver a frame and report whether new orders are held back."""
        clock.now = at
        trader._handle_executor_heartbeat(*frame)
        assert not trader.trade_service.is_halted(elsewhere)
        return trader.trade_service.is_halted(here)

    assert await source.report_at(59) == []
    [report] = await source.report_at(60)
    assert report[0] == f"system.heartbeats.executor.kraken_futures.{SHORT}"
    assert halted_after(report, 60)
    first = await source.run_with(good_reads=0)
    assert all(halted_after(first, at) for at in range(61, 75, 2))
    good = await source.run_with(good_reads=base._VENUE_RECON_RECOVERY_THRESHOLD)
    before = HeartbeatData.from_json(good[1].decode()).model_copy(
        update={"session_id": "the process before"}
    )
    assert all(halted_after(good, at) for at in range(75, 85, 2))
    assert halted_after((good[0], before.to_json().encode()), 84)
    assert all(halted_after(good, at) for at in range(85, 95, 2))
    assert not halted_after(good, 95)


async def test_the_alert_says_what_the_start_waits_for(monkeypatch: pytest.MonkeyPatch) -> None:
    """Page the administrators once, with the reason and the risk.

    Given: An executor that waits for a venue that doesn't answer.
    When: Three of its reports reach the alert rule.
    Then: The third one pages, with the time, the reason and the close that can be overdue.
    """
    source = _StartingExecutor(monkeypatch)
    await source.meet_a_timeout()
    repo = MagicMock(
        list_users_with_permission=AsyncMock(return_value=["an admin"]),
        list_alert_events_with_dedup_key=AsyncMock(return_value=[]),
    )
    rule = CriticalSystemErrorRule()
    now = datetime.now(UTC)
    pages: list[list[object]] = []
    for age in (73, 74, 75):
        [report] = await source.report_at(age)
        rows = await rule.evaluate(*report, repo, now + timedelta(seconds=age))
        for row in rows:
            payload = row["payload"]
            assert payload is not None
            pages.append(payload["body_loc_args"])
    reason = (
        "start not finished after 75s, venue away or busy (timeout). A timed close can be overdue"
    )
    label = f"kraken_futures.{SHORT} (start_unfinished: {reason})"
    assert pages == [["executor", label, "error", 3]]
