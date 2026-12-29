"""Verify that a test by hand acts and ends only on facts about its own account and order.

The first half plays the loop against a Kraken and a database in memory. The second half
uses a real SQLite database, because the locked rows and the stored proofs decide there.
"""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Final
from uuid import uuid7

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveManualRequest
from snapper.application.futures_keeper.loop import ACCOUNT_UNPROVEN
from snapper.application.futures_keeper.loop import ROUND_UNKNOWN
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.loop import KeeperStatus
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import KEY_CHANGED_REASON
from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import TradeSideEnum
from snapper.data import futures_keeper_request_store
from snapper.data.futures_keeper_halt_store import unknown_live_keeper_openings_to_page
from snapper.data.futures_keeper_halt_store import unsettled_live_keeper_openings
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.native_account_identity_store import retain_native_account_identity
from snapper.data.native_account_read_store import begin_native_account_read
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import ProvenTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SIZE: Final = Decimal("0.005")
ROTATED: Final = replace(default_live_binding(), credential_timestamp=MIDNIGHT)
"""A newer key of the same Kraken account."""

FOREIGN: Final = replace(ROTATED, native_account_id="01975a8b-3c7d-7000-8000-ffffffffffff")
"""A key of another Kraken account, stored for the same wallet."""


def _asked_at(
    now: datetime, *, valid_for: timedelta = timedelta(minutes=2)
) -> NewKeeperOpenRequest:
    """Ask for a test with real money, with the first key."""
    return NewKeeperOpenRequest(
        binding=default_live_binding(),
        requested_by_user_public_id=OWNER_ACTOR,
        mode="live",
        instrument=ETH,
        side=BUY,
        size=SIZE,
        reference_price=PRICE,
        reference_price_at=now,
        idempotency_key=f"fact-{uuid7()}",
        valid_for=valid_for,
    )


class _Kraken(FakeKraken):
    """A Kraken that remembers at which positions somebody has looked."""

    def __init__(self, tables: FakeTables, clock: FakeClock) -> None:
        """Start without a look."""
        super().__init__(tables, clock)
        self.looks: list[str] = []

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Remember the contract."""
        self.looks.append(instrument)
        return await super().read_position(instrument)


class _Floor:
    """A loop that can be started again with any key, and one request."""

    def __init__(self) -> None:
        """Start at noon with the first key and an empty database."""
        self.clock = FakeClock(at("12:00"))
        self.tables = FakeTables()
        self.kraken = _Kraken(self.tables, self.clock)
        self.loop = self.start(LOADED)
        self.request_id = ""

    def start(
        self, credential: KeeperCredential | KeeperAccountBinding | None
    ) -> FuturesTargetKeeper:
        """Start a loop that remembers nothing (optionally with startup binding handover)."""
        self.loop = FuturesTargetKeeper(
            self.tables, self.kraken, WALLET, self.clock, credential=credential
        )
        return self.loop

    async def ask(self) -> None:
        """Ask for a test with the first key."""
        now = self.clock()
        self.request_id = (await self.tables.enqueue_live_open(_asked_at(now), now=now)).public_id

    async def ask_to_close(self) -> str:
        """Ask to close the test, and return the ID of this request."""
        close = NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=self.request_id,
            idempotency_key=f"fact-{uuid7()}",
        )
        return (await self.tables.enqueue_live_close(close, now=self.clock())).public_id

    async def pass_at(self, *clocks: str) -> KeeperStatus:
        """Make some passes, and return what the last one says about ETH."""
        for clock in clocks:
            self.clock.move_to(clock)
            await self.loop.make_pass()
        [status] = [item for item in self.loop.statuses if item.scope == scope_of()]
        return status

    @property
    def request(self) -> LiveManualRequest:
        """Return the request for the test as it is now."""
        return self.tables.manual_requests[self.request_id]

    @property
    def end(self) -> tuple[str, str | None]:
        """Return the status of the request and why it was refused."""
        return self.request.status, self.request.refusal_code


@pytest.fixture
def floor() -> _Floor:
    """Provide a loop at noon."""
    return _Floor()


@pytest.mark.parametrize("proofs", [[FOREIGN], []], ids=["another account", "no proof"])
async def test_open_test_is_left_alone_with_a_key_of_another_account(
    floor: _Floor, proofs: list[KeeperAccountBinding]
) -> None:
    """Touch a position by hand only with a key that is proven to be of its account.

    Given: An open test with a request to close it, and a loop that was started again with
        another key. It belongs to another account, or nobody knows whose it is.
    When: The loop makes its passes until long after the end of the test.
    Then: It neither looks at the position nor sends anything. It says why, and both requests
        stay. A loop with a key of the right account closes the position.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    assert floor.end == ("open", None)
    close_id = await floor.ask_to_close()
    floor.tables.proofs = proofs
    floor.kraken.looks.clear()
    floor.start(FOREIGN.credential)
    status = await floor.pass_at("12:01", "12:02", "13:30")
    assert status.troubles == (ACCOUNT_UNPROVEN,)
    assert status.size == SIZE
    assert floor.loop.problems == (f"{ETH} (live): {ACCOUNT_UNPROVEN}",)
    assert ETH not in floor.kraken.looks
    assert len(floor.kraken.sent) == 1
    assert floor.end == ("open", None)
    assert floor.tables.manual_requests[close_id].status == "queued"

    floor.tables.proofs = [ROTATED]
    floor.start(ROTATED.credential)
    await floor.pass_at("13:31", "13:32:10", "13:32:30")
    assert floor.kraken.sizes[ETH] == 0
    assert floor.end == ("closed", None)
    assert floor.tables.manual_requests[close_id].status == "closed"


@pytest.mark.parametrize("key", [ROTATED, FOREIGN], ids=["newer key", "another account"])
async def test_unsent_request_needs_the_key_that_it_was_made_with(
    floor: _Floor, key: KeeperAccountBinding
) -> None:
    """Refuse a request that waits for a key which isn't there any more.

    Given: A request that nobody has carried out, and a loop with a newer key.
    When: The loop makes a pass.
    Then: Nothing is sent, and the request says that the key has changed.
    """
    await floor.ask()
    floor.tables.proofs = [key]
    floor.start(key.credential)
    await floor.pass_at("12:00:10")
    assert floor.end == ("refused", KEY_CHANGED_REASON)
    assert floor.kraken.sent == []


async def test_unsent_request_waits_for_the_proof_of_the_key(floor: _Floor) -> None:
    """Open a test only once the account of the loaded key is proven.

    Given: A request, and a loop whose key has no proof yet.
    When: The proof arrives in time.
    Then: The order leaves only after that.
    """
    await floor.ask()
    floor.tables.proofs = []
    await floor.pass_at("12:00:10")
    assert floor.end == ("queued", None)
    assert floor.kraken.sent == []
    floor.tables.proofs = [default_live_binding()]
    await floor.pass_at("12:00:30")
    assert floor.end == ("open", None)
    assert len(floor.kraken.sent) == 1


async def test_unsent_request_expires_without_a_known_key(floor: _Floor) -> None:
    """Don't keep a request for a loop that never learns which key it has.

    Given: A request with two minutes, and a loop that doesn't know its key.
    When: The time runs out.
    Then: The request expires, and nothing was sent.
    """
    await floor.ask()
    floor.start(None)
    await floor.pass_at("12:01")
    assert floor.end == ("queued", None)
    await floor.pass_at("12:02:30")
    assert floor.end == ("expired", None)
    assert floor.kraken.sent == []


async def test_open_test_closes_after_restart_even_when_requests_cannot_be_read(
    floor: _Floor,
) -> None:
    """Never delay closing an open test after a restart when request reads fail.

    Given: An open test and a restarted loop whose ``list_active_live_requests`` and
        ``latest_live_close_times`` calls both fail.
    When: The test reaches its end time while the request table is unreadable, and the
        table recovers afterwards.
    Then: The loop still asks Kraken and closes the position immediately without
        reporting ``account_unproven``, finishes the round, and marks the durable request
        closed once reads recover.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    floor.start(LOADED)
    floor.tables.failures.update({"list_active_live_requests", "latest_live_close_times"})
    status = await floor.pass_at("13:01")
    assert ACCOUNT_UNPROVEN not in status.troubles
    assert floor.kraken.sizes[ETH] == 0
    assert len(floor.kraken.sent) == 2
    await floor.pass_at("13:02:10", "13:02:30")
    floor.tables.failures.clear()
    status = await floor.pass_at("13:02:50")
    assert status.troubles == ()
    assert floor.end == ("closed", None)


async def test_flat_ignores_older_strategy_signals_after_close_and_restart(
    floor: _Floor,
) -> None:
    """Ignore strategy signals older than ``flat`` even after a hanging close and restart.

    Given: A contract whose strategy opening window starts at 13:01, an existing strategy
        signal decided at 12:58, and an open manual test closed via ``flat`` at 12:59 whose
        first closing order hangs before a second closing order ends the test.
    When: The round finishes inside the strategy window, the loop runs again, restarts, and
        later receives a newer strategy signal decided at 13:05.
    Then: The older 12:58 signal never opens a strategy position before or after restart,
        while the newer 13:05 signal opens normally (and an unreadable close-time table
        after restart withholds new strategy opens until readable).
    """
    window_target = {**TARGET, "open_from": "13:25", "open_until": "14:30", "close_at": "15:00"}
    floor.tables.instructions = replace(floor.tables.instructions, targets={ETH: window_target})
    await floor.ask()
    await floor.pass_at("12:00:05")
    assert floor.end == ("open", None)

    floor.tables.signal = KeeperWish(BUY, at("13:26"), "earlier strategy signal")
    floor.clock.move_to("13:27")
    close_id = await floor.ask_to_close()
    floor.kraken.problem = NO_REPLY
    await floor.pass_at("13:27:10")
    assert floor.tables.manual_requests[close_id].status == "venue_unknown"

    floor.kraken.problem = None
    await floor.pass_at("13:46:00")
    assert floor.kraken.sizes[ETH] == 0
    await floor.pass_at("13:47:10", "13:47:30")
    assert floor.end == ("closed", None)
    assert floor.tables.manual_requests[close_id].status == "closed"

    sent_after_close = len(floor.kraken.sent)
    await floor.pass_at("13:47:50")
    assert len(floor.kraken.sent) == sent_after_close
    assert floor.kraken.sizes[ETH] == 0

    floor.start(LOADED)
    await floor.pass_at("13:48:10")
    assert len(floor.kraken.sent) == sent_after_close
    assert floor.kraken.sizes[ETH] == 0

    floor.tables.signal = KeeperWish(BUY, at("13:50"), "newer strategy signal")
    floor.start(LOADED)
    floor.tables.failures.add("latest_live_close_times")
    floor.tables.instructions = replace(floor.tables.instructions, live_exits=None)
    await floor.pass_at("13:50:10")
    assert len(floor.kraken.sent) == sent_after_close
    assert floor.kraken.sizes[ETH] == 0

    floor.tables.failures.clear()
    await floor.pass_at("13:50:30")
    assert len(floor.kraken.sent) == sent_after_close + 1
    assert floor.kraken.sizes[ETH] == LOT

    floor.start(LOADED)
    floor.tables.failures.add("latest_live_close_times")
    floor.tables.signal = KeeperWish(None, at("13:51"), "strategy asks flat")
    await floor.pass_at("13:51:10")
    assert floor.kraken.sizes[ETH] == 0


async def test_delayed_unexecuted_close_blocks_fresh_same_side_reentry_until_settled(
    floor: _Floor,
) -> None:
    """Block a fresh same-side entry while a prior delayed close has no definitive settlement.

    Given: A manual long flattened via ``flat`` whose first closing order hangs unexecuted
        in transit while a retry close flattens Kraken and finishes the manual round.
    When: A fresh strategy BUY signal arrives after ``flat`` inside ``open_from..open_until``,
        first while Close #1 is still unsettled and then after Close #1 settles ``expired``.
    Then: The fresh BUY is held until Close #1 settles, preventing a late reduce-only close
        from shrinking the new strategy long, and opens cleanly once Close #1 is settled.
    """
    window_target = {**TARGET, "open_from": "13:25", "open_until": "14:30", "close_at": "15:00"}
    floor.tables.instructions = replace(floor.tables.instructions, targets={ETH: window_target})
    await floor.ask()
    await floor.pass_at("12:00:05")
    assert floor.end == ("open", None)

    floor.clock.move_to("13:27")
    await floor.ask_to_close()
    floor.kraken.problem = NO_REPLY
    floor.kraken.delay_no_reply = True
    await floor.pass_at("13:27:10")
    delayed_close = floor.kraken.sent[-1].order
    assert floor.kraken.sizes[ETH] == SIZE

    floor.kraken.problem = None
    floor.kraken.delay_no_reply = False
    await floor.pass_at("13:27:30", "13:28:35", "13:28:55")
    assert floor.kraken.sizes[ETH] == 0
    assert floor.end == ("closed", None)

    floor.tables.signal = KeeperWish(BUY, at("13:28:58"), "fresh buy after flat")
    sent_before_signal = len(floor.kraken.sent)
    status = await floor.pass_at("13:29:00")
    assert status.note == "a closing order from an earlier round is still unsettled"
    assert len(floor.kraken.sent) == sent_before_signal
    assert floor.kraken.sizes[ETH] == 0

    floor.start(LOADED)
    status = await floor.pass_at("13:29:05")
    assert status.note == "a closing order from an earlier round is still unsettled"
    assert len(floor.kraken.sent) == sent_before_signal

    await floor.pass_at("13:29:15")
    assert any(rec.order == delayed_close and rec.event == EXPIRED for rec in floor.tables.records)
    assert len(floor.kraken.sent) == sent_before_signal + 1
    assert floor.kraken.sizes[ETH] == LOT


async def test_early_flat_closes_after_restart_when_active_requests_cannot_be_read(
    floor: _Floor,
) -> None:
    """Close an open test early only when account is positively proven, even with cached parent.

    Given: An open live manual test queued to close early via ``flat``, tested across
        (1) restart with active-request AND loaded-key proof reads failing (unproven),
        (2) foreign binding handover, (3) cached open parent when active-request reads fail,
        and (4) restarted matching account key.
    When: Each loop runs well before the test's scheduled close time.
    Then: Neither an unproven key nor a foreign key sends a close order, while a verified
        matching key closes immediately—even over a stale cached open parent—and reconciles
        both durable rows to ``closed`` once reads recover.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    floor.clock.move_to("12:05")
    close_id = await floor.ask_to_close()

    floor.tables.failures.update({"list_active_live_requests", "latest_live_close_times"})
    await floor.pass_at("12:05:06")
    assert floor.kraken.sizes[ETH] == 0
    assert floor.clock() < at("13:00")

    floor.tables.failures.clear()
    await floor.pass_at("12:06:15", "12:06:35")
    assert floor.end == ("closed", None)
    assert floor.tables.manual_requests[close_id].status == "closed"

    floor.clock.move_to("12:10")
    await floor.ask()
    await floor.pass_at("12:10:05")
    floor.clock.move_to("12:15")
    close_id2 = await floor.ask_to_close()

    floor.start(LOADED)
    floor.tables.failures.update(
        {"list_active_live_requests", "latest_live_close_times", "resolve_loaded_binding"}
    )
    sent_before_unproven = len(floor.kraken.sent)
    await floor.pass_at("12:15:10")
    assert len(floor.kraken.sent) == sent_before_unproven
    assert floor.kraken.sizes[ETH] == SIZE

    floor.start(FOREIGN)
    await floor.pass_at("12:15:15")
    assert len(floor.kraken.sent) == sent_before_unproven
    assert floor.kraken.sizes[ETH] == SIZE

    floor.start(LOADED)
    floor.kraken.account_uid = default_live_binding().native_account_id
    await floor.pass_at("12:15:20", "12:16:30", "12:16:50")
    assert floor.kraken.sizes[ETH] == 0
    assert floor.clock() < at("13:10")

    floor.tables.failures.clear()
    await floor.pass_at("12:17:10")
    assert floor.end == ("closed", None)
    assert floor.tables.manual_requests[close_id2].status == "closed"


async def test_same_account_key_rotation_handover_closes_on_time_without_proof_lookup(
    floor: _Floor,
) -> None:
    """Proceed with a due close after same-account key rotation when DB proof lookup is down.

    Given: An open manual test followed by same-account key rotation (``ROTATED``) and
        restart with DB proof lookup failing (both with startup handover and via direct
        venue key-account verification).
    When: The test reaches its scheduled exit time for foreign vs same-account keys.
    Then: Foreign handovers and foreign direct venue checks block with ``account_unproven``,
        whereas a rotated same-account key closes immediately on schedule without DB proofs.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    floor.tables.proofs = []
    floor.tables.failures.add("resolve_loaded_binding")

    floor.kraken.looks.clear()
    floor.start(FOREIGN)
    blocked = await floor.pass_at("13:01")
    assert blocked.troubles == (ACCOUNT_UNPROVEN,)
    assert ETH not in floor.kraken.looks

    floor.start(ROTATED.credential)
    floor.kraken.account_uid = FOREIGN.native_account_id
    blocked_direct = await floor.pass_at("13:01:30")
    assert blocked_direct.troubles == (ACCOUNT_UNPROVEN,)
    assert ETH not in floor.kraken.looks

    floor.start(ROTATED.credential)
    floor.kraken.account_uid = ROTATED.native_account_id
    status = await floor.pass_at("13:02", "13:03:10", "13:03:30")
    assert ACCOUNT_UNPROVEN not in status.troubles
    assert floor.kraken.sizes[ETH] == 0
    assert floor.end == ("closed", None)


@pytest.mark.parametrize("use_request_id", [False, True], ids=["by-contract", "by-request-id"])
async def test_flat_closes_bound_claimed_position_before_first_restart_reconciliation(
    floor: _Floor, use_request_id: bool
) -> None:
    """Allow ``flat`` before restart reconciliation when a crash left a bound ``claimed`` open.

    Given: A manual open whose opening ``SENT`` record committed and Kraken filled before a
        crash left the durable request in ``claimed`` status (``opened_at=None``).
    When: A fresh operator calls ``KeeperDesk.close`` (by contract or by request ID) before
        any restart reconciliation pass runs, and the restarted loop steps forward.
    Then: The close request is accepted, Kraken flattens immediately, the close settles as
        ``closed``, and the opening settles as ``opening_unknown_account_flat``.
    """
    await floor.ask()
    floor.clock.move_to("12:00:05")
    claimed = await floor.tables.claim_live_request(
        default_live_binding().account_slot("live"), WALLET, now=at("12:00:05")
    )
    assert claimed is not None
    order = KeeperOrder(scope_of(), at("12:00:05").date(), 12 * 3600 + 1, "open", 1)
    sent = KeeperRecord(
        order, SENT, BUY, SIZE, at("12:00:05"), PRICE, reason="test", ends_at=at("13:00:05")
    )
    assert await floor.tables.claim_live_opening(
        sent, manual_request_id=claimed.public_id, key=default_live_binding(), now=at("12:00:05")
    )
    floor.kraken.sizes[ETH] = SIZE
    assert floor.end == ("claimed", None)

    floor.start(LOADED)
    floor.clock.move_to("12:01")
    close_request = KeeperRequest(
        mode="live",
        instrument=ETH,
        side=None,
        size=None,
        asked_at=at("12:01"),
        asked_by=OWNER_ACTOR,
    )

    async def _step_loop(_seconds: float) -> None:
        floor.clock.now += timedelta(seconds=20)
        await floor.loop.make_pass()

    desk = KeeperDesk(floor.tables, floor.clock, _step_loop, lambda _msg: None)
    answer = await desk.close(
        close_request,
        request_id=floor.request_id if use_request_id else None,
    )
    assert answer == "The position is closed."
    assert floor.kraken.sizes[ETH] == 0
    assert floor.end == ("refused", OPENING_UNKNOWN_REASON)


@pytest.mark.parametrize("use_request_id", [False, True], ids=["by-contract", "by-request-id"])
async def test_flat_closes_visible_position_whose_opening_got_no_answer(
    floor: _Floor, use_request_id: bool
) -> None:
    """Allow ``flat`` to close a visible position early when the opening is ``venue_unknown``.

    Given: A live manual test whose opening order got no answer (``venue_unknown``,
        ``opened_at=None``) while Kraken filled and shows a visible position.
    When: An operator calls ``KeeperDesk.close`` (with or without ``request_id``) well before
        the test's automatic close time, and the loop makes passes.
    Then: The close request is accepted, the loop closes the visible Kraken position at
        once, the close request ends ``closed``, and the opening request settles as
        ``opening_unknown_account_flat`` without claiming the opening was confirmed.
    """
    floor.kraken.problem = NO_REPLY
    await floor.ask()
    await floor.pass_at("12:00:05")
    assert floor.end == ("venue_unknown", None)
    assert floor.request.opened_at is None
    assert floor.kraken.sizes[ETH] == SIZE

    floor.kraken.problem = None
    floor.kraken.fills.clear()
    floor.clock.move_to("12:01")
    close_request = KeeperRequest(
        mode="live",
        instrument=ETH,
        side=None,
        size=None,
        asked_at=at("12:01"),
        asked_by=OWNER_ACTOR,
    )

    async def _step_loop(_seconds: float) -> None:
        floor.clock.now += timedelta(seconds=20)
        await floor.loop.make_pass()

    desk = KeeperDesk(floor.tables, floor.clock, _step_loop, lambda _msg: None)
    answer = await desk.close(
        close_request,
        request_id=floor.request_id if use_request_id else None,
    )

    assert answer == "The position is closed."
    assert floor.kraken.sizes[ETH] == 0
    assert floor.clock() < at("13:00")
    assert floor.end == ("refused", OPENING_UNKNOWN_REASON)
    close_rows = [
        row
        for row in floor.tables.manual_requests.values()
        if row.parent_open_public_id == floor.request_id
    ]
    assert len(close_rows) == 1
    assert close_rows[0].status == "closed"


async def test_position_of_the_strategy_does_not_wait_for_the_requests(floor: _Floor) -> None:
    """Close a position of the strategy although nobody can read the requests.

    Given: An open round of the strategy, and a loop that can't read the requests.
    When: The closing time has come.
    Then: The loop closes the position.
    """
    opening = KeeperOrder(scope_of(), at("09:10").date(), 0, "open", 1)
    floor.tables.records = [
        KeeperRecord(opening, SENT, BUY, LOT, at("09:10"), PRICE, ends_at=at("15:00")),
        KeeperRecord(opening, ACCEPTED, BUY, LOT, at("09:10"), PRICE),
    ]
    floor.kraken.sizes[ETH] = LOT
    floor.tables.failures.add("list_active_live_requests")
    status = await floor.pass_at("15:00:10")
    assert ACCOUNT_UNPROVEN not in status.troubles
    assert floor.kraken.sizes[ETH] == 0


@pytest.mark.parametrize("is_closing", [False, True], ids=["open", "asked to close"])
async def test_request_outlives_a_round_that_the_records_lost(
    floor: _Floor, is_closing: bool
) -> None:
    """Keep a request whose round nobody finds, and send nothing.

    Given: An open test, with or without a request to close it, whose records are gone.
    When: A new loop makes its passes.
    Then: No request ends and no order leaves. The status says that a round is unknown. Once
        the records are back, the loop closes the position and ends the requests.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    close_id = await floor.ask_to_close() if is_closing else None
    lost, floor.tables.records = floor.tables.records, []
    floor.start(LOADED)
    status = await floor.pass_at("12:02", "13:30")
    assert ROUND_UNKNOWN in status.troubles
    assert floor.end == ("open", None)
    assert len(floor.kraken.sent) == 1
    floor.tables.records = lost
    status = await floor.pass_at("13:31", "13:32:10", "13:32:30")
    assert ROUND_UNKNOWN not in status.troubles
    assert floor.kraken.sizes[ETH] == 0
    ends = {row.status for row in floor.tables.manual_requests.values()}
    assert ends == {"closed"}
    assert close_id is None or floor.tables.manual_requests[close_id].status == "closed"


@pytest.mark.parametrize("method", ["save", "mark_live_closed"])
@pytest.mark.parametrize("is_restarted", [False, True], ids=["same loop", "new loop"])
async def test_last_step_is_repeated_until_the_end_is_stored(
    floor: _Floor, method: str, is_restarted: bool
) -> None:
    """End a request only after the end of its round is stored, and never forget it.

    Given: A test that was closed, and a database that fails when the loop writes down the
        end of the round or of the request.
    When: The database works again, for the same loop or for a new one.
    Then: Until then the request isn't closed. After that it is.
    """
    await floor.ask()
    await floor.pass_at("12:00:05", "13:00:10", "13:01:20")
    assert floor.kraken.sizes[ETH] == 0
    assert floor.end == ("closing", None)
    floor.tables.failures.add(method)
    await floor.pass_at("13:01:40")
    assert floor.end == ("closing", None)
    floor.tables.failures.clear()
    if is_restarted:
        floor.start(LOADED)
    await floor.pass_at("13:02", "13:02:20", "13:03:30")
    assert floor.end == ("closed", None)
    assert [record.event for record in floor.tables.records].count(FINISHED) == 1
    assert len(floor.kraken.sent) == 2


@pytest.mark.parametrize("is_restarted", [False, True], ids=["same loop", "new loop"])
async def test_unanswered_opening_is_never_called_refused(
    floor: _Floor, is_restarted: bool
) -> None:
    """Say that nobody knows the outcome, if the account is flat but Kraken never answered.

    Given: An opening order whose answer got lost, and fills that can't be read. Somebody has
        closed the position at Kraken.
    When: The hour of the test is over, and Kraken says to a closing order that there is
        nothing to close.
    Then: The request ends with the code for an unknown outcome, and it was never open. That
        works too if the loop was started again right before the last step.
    """
    floor.kraken.problem = NO_REPLY
    floor.kraken.failures.add("read_fills")
    await floor.ask()
    await floor.pass_at("12:00:05")
    assert floor.end == ("venue_unknown", None)
    floor.kraken.sizes[ETH] = Decimal(0)
    floor.kraken.problem = None
    await floor.pass_at("12:01:10", "12:30")
    assert floor.end == ("venue_unknown", None)
    floor.tables.failures.add("settle_live_unknown_opening")
    await floor.pass_at("13:00:10", "13:01:20", "13:01:40", "13:02")
    assert FINISHED in {record.event for record in floor.tables.records}
    assert floor.end == ("venue_unknown", None)
    floor.tables.failures.clear()
    if is_restarted:
        floor.start(LOADED)
    await floor.pass_at("13:02:20")
    assert floor.end == ("refused", OPENING_UNKNOWN_REASON)
    assert floor.request.opened_at is None
    assert len([record for record in floor.kraken.sent if record.order.purpose == "open"]) == 1


async def test_lost_answer_to_a_closing_order_changes_nothing_about_the_opening(
    floor: _Floor,
) -> None:
    """Close a request that was open, although a closing order got no answer.

    Given: An open test whose closing order is executed while its answer gets lost.
    When: A new loop goes on, and the account stays flat.
    Then: The request was open and ends as closed.
    """
    await floor.ask()
    await floor.pass_at("12:00:05")
    opened_at = floor.request.opened_at
    floor.kraken.problem = NO_REPLY
    await floor.pass_at("13:00:10")
    assert floor.end == ("venue_unknown", None)
    assert floor.kraken.sizes[ETH] == 0
    floor.start(LOADED)
    await floor.pass_at("13:01:20", "13:01:40", "13:02")
    assert floor.end == ("closed", None)
    assert floor.request.opened_at == opened_at


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty SQLite database with a stop that isn't set."""
    created = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'facts.db').as_posix()}")
    await created.create_all()
    try:
        yield created
    finally:
        await created.engine.dispose()


@pytest.fixture
def settings() -> FakeSettings:
    """Provide settings that allow live orders for ETH."""
    service = FakeSettings()
    service.values = {
        LIVE_TRADING_MODE: "enabled",
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
    }
    return service


def _order(number: int, *, attempt: int = 1, clock: str = "12:00") -> KeeperOrder:
    """Name an opening order for ETH."""
    return KeeperOrder(scope_of(), at(clock).date(), number, "open", attempt)


def _event(order: KeeperOrder, event: str, clock: str = "12:00") -> KeeperRecord:
    """Return one record of an opening order that never says how much was executed."""
    is_sent = event == SENT
    return KeeperRecord(
        order,
        event,
        BUY,
        SIZE if is_sent else Decimal(0),
        at(clock),
        PRICE if is_sent else None,
        ends_at=at("13:00") if is_sent else None,
    )


async def _claim(tables: KeeperTables, clock: str = "12:00") -> LiveManualRequest:
    """Ask for a test and claim the request, as the loop does it before it sends."""
    now = at(clock)
    stored = await tables.enqueue_live_open(_asked_at(now), now=now)
    claimed = await tables.claim_live_request(stored.slot, WALLET, now=now)
    assert claimed is not None
    return claimed


@pytest.mark.parametrize("key", [ROTATED, FOREIGN], ids=["newer key", "another account"])
async def test_order_is_claimed_only_with_the_key_of_its_request(
    repository: SQLAlchemyRepository, settings: FakeSettings, key: KeeperAccountBinding
) -> None:
    """Compare the key with the locked request in the transaction that stores the order.

    Given: A claimed request.
    When: A loop with another key wants to send its order, then one without any, and then the
        loop with the right key.
    Then: The first two leave nothing behind, neither a record nor a round.
    """
    tables = KeeperTables(repository, settings)
    request_id = (await _claim(tables)).public_id
    step = _event(_order(5), SENT)
    assert not await tables.claim_live_opening(
        step, manual_request_id=request_id, key=key, now=at("12:00")
    )
    with pytest.raises(ValueError, match="needs the proven account of the key"):
        await tables.claim_live_opening(step, manual_request_id=request_id, now=at("12:00"))
    after = await tables.get_live_request(request_id)
    assert after is not None and (after.status, after.round_number) == ("claimed", None)
    assert await tables.load("live") == {}
    assert await tables.claim_live_opening(
        step, manual_request_id=request_id, key=default_live_binding(), now=at("12:00")
    )


async def test_request_that_expires_while_it_waits_for_the_locks_sends_nothing(
    repository: SQLAlchemyRepository, settings: FakeSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read the time after the locks are taken, right before the order is stored.

    Given: A request with two minutes, and a loop that has to wait for the locks of the order
        until these are over.
    When: The loop gets them.
    Then: No order is stored or sent, and the request has expired.
    """
    clock = FakeClock(at("12:00"))
    tables = ProvenTables(repository, settings)
    kraken = FakeKraken(FakeTables(), clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    asked = await tables.enqueue_live_open(_asked_at(clock()), now=clock())
    claim = KeeperTables.claim_live_opening
    take_locks = futures_keeper_request_store._lock_account_and_wallet

    async def wait_for_the_locks(
        session: AsyncSession, slot: KeeperAccountSlot, wallet_public_id: str
    ) -> None:
        """Take the locks after the time of the request is over."""
        clock.move_to("12:02:01")
        await take_locks(session, slot, wallet_public_id)

    async def claim_slowly(
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        key: KeeperAccountBinding | KeeperVerifiedAccount | None = None,
        now: futures_keeper_request_store.KeeperNow | None = None,
        decided_at: datetime | None = None,
    ) -> bool:
        """Let only the claim of the order wait."""
        with monkeypatch.context() as patch:
            patch.setattr(
                futures_keeper_request_store, "_lock_account_and_wallet", wait_for_the_locks
            )
            return await claim(
                tables,
                record,
                manual_request_id=manual_request_id,
                key=key,
                now=now,
                decided_at=decided_at,
            )

    monkeypatch.setattr(tables, "claim_live_opening", claim_slowly)
    await loop.make_pass()
    assert clock() == at("12:02:01")
    after = await tables.get_live_request(asked.public_id)
    assert after is not None and after.status == "expired"
    assert await tables.load("live") == {}
    assert kraken.sent == []


async def _store_key(repository: SQLAlchemyRepository, wallet: str, key: KeeperCredential) -> None:
    """Store a wallet with its first key, or a newer revision of the key."""
    moment = key.timestamp
    async with repository.session() as session:
        closed = await session.execute(
            update(WalletCredential)
            .where(
                WalletCredential.public_id == key.public_id,
                WalletCredential.known_to == KNOWN_TO_MAX,
            )
            .values(known_to=moment)
            .returning(WalletCredential.public_id)
        )
        if closed.first() is None:
            session.add(
                Wallet(
                    public_id=wallet,
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=moment,
                    label="the wallet of a test",
                    is_paper=False,
                )
            )
        session.add(
            WalletCredential(
                public_id=key.public_id,
                session_id=str(uuid7()),
                sequence_id=2,
                timestamp=moment,
                wallet_public_id=wallet,
                exchange="kraken_futures",
                credential_type="api_key_secret",
                encrypted_payload="fixture-only",
            )
        )
        await session.commit()


async def _store_proof(
    repository: SQLAlchemyRepository, wallet: str, key: KeeperCredential, account: str
) -> str:
    """Store what Kraken says about a key, as an executor does it when it starts."""
    selection = ExecutionClientSelection(
        wallet_public_id=wallet,
        exchange="kraken_futures",
        mode="live",
        environment=key.environment,
        credential_public_id=key.public_id,
        credential_timestamp=key.timestamp,
        public_api_origin="https://futures.kraken.com",
    )
    attempt_id, proof_id = str(uuid7()), str(uuid7())
    attempt = await begin_native_account_read(
        repository,
        selection,
        ExecutionEvidenceIdentity(public_id=attempt_id, session_id=str(uuid7()), sequence_id=1),
    )
    await retain_native_account_identity(
        repository,
        attempt_id,
        NativeAccountPublicIdentity(
            client_selection=selection,
            account_uid=account,
            general_access="FULL_ACCESS",
            transfer_access="NO_ACCESS",
            request_started_at=attempt.payload.started_at,
            observed_at=attempt.payload.started_at,
        ),
        ExecutionEvidenceIdentity(public_id=proof_id, session_id=str(uuid7()), sequence_id=2),
    )
    return proof_id


async def test_account_of_the_loaded_key_comes_from_its_own_proof(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Trust only a proof that was made with exactly the key in the memory of the executor.

    Given: A wallet whose key was replaced by a newer one of the same account.
    When: The account is looked up for the first key and for the newer one, before and after
        each has its proof.
    Then: Without its own proof a key has no account. The loaded key keeps counting when the
        database has a newer one, as long as this one isn't proven. After that only the
        newer one counts.
    """
    tables = KeeperTables(repository, settings)
    wallet, account, credential = (str(uuid7()) for _ in range(3))
    moment = datetime.now(UTC) - timedelta(hours=2)
    first = KeeperCredential("production", credential, moment)
    newer = KeeperCredential("production", credential, moment + timedelta(hours=1))

    async def assert_unproven(key: KeeperCredential) -> None:
        """Check that nobody knows the account of a key."""
        with pytest.raises(KeeperRequestValidationError) as unproven:
            await tables.resolve_loaded_binding(wallet, key)
        assert unproven.value.code == REQUEST_INVALID_IDENTITY

    await _store_key(repository, wallet, first)
    await assert_unproven(first)
    first_proof = await _store_proof(repository, wallet, first, account)
    found = await tables.resolve_loaded_binding(wallet, first)
    assert (found.native_account_id, found.credential) == (account, first)
    assert found.identity_proof_public_id == first_proof
    await assert_unproven(replace(first, environment="demo"))

    await _store_key(repository, wallet, newer)
    assert await tables.resolve_loaded_binding(wallet, first) == found
    await assert_unproven(newer)
    await _store_proof(repository, wallet, newer, account)
    assert (await tables.resolve_loaded_binding(wallet, newer)).account_slot("live") == (
        found.account_slot("live")
    )
    await assert_unproven(first)


async def _unsettled(repository: SQLAlchemyRepository) -> list[str]:
    """Return the orders that hold up the reset of the stop."""
    async with repository.session() as session:
        return [item.client_order_id for item in await unsettled_live_keeper_openings(session)]


async def _paged(repository: SQLAlchemyRepository, now: datetime) -> list[str]:
    """Return the orders that the owners are told about."""
    async with repository.session() as session:
        found = await unknown_live_keeper_openings_to_page(session, now=now, halt_latched=False)
    return [item.client_order_id for item in found]


@pytest.mark.parametrize("is_manual", [False, True], ids=["strategy", "by hand"])
async def test_empty_answer_settles_an_opening_for_everybody(
    repository: SQLAlchemyRepository, settings: FakeSettings, is_manual: bool
) -> None:
    """Free the reset of the stop as soon as Kraken says that nothing was executed.

    Given: An opening order without an answer, of the strategy or of a request.
    When: Kraken's answer arrives, and it says that nothing was executed.
    Then: The order holds up the reset before, and neither the reset nor an owner after. The
        request may still wait for the loop.
    """
    tables = KeeperTables(repository, settings)
    order = _order(6 if is_manual else 0)
    if is_manual:
        request_id = (await _claim(tables)).public_id
        assert await tables.claim_live_opening(
            _event(order, SENT),
            manual_request_id=request_id,
            key=default_live_binding(),
            now=at("12:00"),
        )
        await tables.mark_live_venue_unknown(request_id)
    else:
        assert await tables.claim_live_opening(_event(order, SENT))
    assert await _unsettled(repository) == [order.client_order_id]
    assert await _paged(repository, at("12:05")) == [order.client_order_id]
    await tables.save([_event(order, EMPTY)])
    assert await _unsettled(repository) == []
    assert await _paged(repository, at("12:05")) == []


async def test_end_of_a_round_frees_the_reset_but_does_not_hide_the_unknown_opening(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Tell the owners about an opening without an answer although its round is over.

    Given: A round of the strategy whose first opening order has expired and whose second one
        never got an answer.
    When: The loop finds out that nothing is left of the round.
    Then: The second order holds up the reset only before that. The owners hear of it before
        and for one more hour.
    """
    tables = KeeperTables(repository, settings)
    first, second = _order(0, clock="09:10"), _order(0, attempt=2, clock="09:10")
    assert await tables.claim_live_opening(_event(first, SENT, "09:10"))
    await tables.save([_event(first, EXPIRED, "09:10:10")])
    assert await tables.claim_live_opening(_event(second, SENT, "09:11"))
    assert await _unsettled(repository) == [second.client_order_id]
    await tables.save([_event(first, FINISHED, "15:01")])
    assert await _unsettled(repository) == []
    over = at("15:01") + NEWS_TIME
    assert await _paged(repository, over - timedelta(seconds=1)) == [second.client_order_id]
    assert await _paged(repository, over) == []


async def test_request_speaks_for_its_order_when_the_record_of_the_answer_is_lost(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Free the reset for an opening of which its own request knows the outcome.

    Given: An order that was stored but didn't leave. The request says so, while the record
        about it got lost with the computer.
    When: The stop looks for unsettled openings.
    Then: It finds none. The records alone would still call the order unknown.
    """
    tables = KeeperTables(repository, settings)
    order = _order(9)
    request_id = (await _claim(tables)).public_id
    assert await tables.claim_live_opening(
        _event(order, SENT),
        manual_request_id=request_id,
        key=default_live_binding(),
        now=at("12:00"),
    )
    assert await _unsettled(repository) == [order.client_order_id]
    dropped = ConclusiveNoExecutionEvidence(
        kind="send_never_invoked",
        client_order_id=order.client_order_id,
        reason="order_dropped_before_send",
        observed_at=at("12:00:05"),
    )
    await tables.settle_live_open_no_execution(request_id, dropped, now=at("12:00:05"))
    assert await _unsettled(repository) == []
    assert await _paged(repository, at("12:05")) == []


async def test_unknown_end_of_a_request_is_still_news(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Don't take an end without knowledge for an answer.

    Given: A request whose opening order never got an answer, and whose round is over.
    When: The request ends with the code for an unknown outcome.
    Then: The reset is free, and the owners hear of the order for one hour, with the request.
    """
    tables = KeeperTables(repository, settings)
    order = _order(10)
    request_id = (await _claim(tables)).public_id
    assert await tables.claim_live_opening(
        _event(order, SENT),
        manual_request_id=request_id,
        key=default_live_binding(),
        now=at("12:00"),
    )
    await tables.mark_live_venue_unknown(request_id)
    await tables.save([_event(order, FINISHED, "13:02")])
    ended = await tables.settle_live_unknown_opening(request_id, now=at("13:03"))
    assert (ended.status, ended.refusal_code) == ("refused", OPENING_UNKNOWN_REASON)
    assert await _unsettled(repository) == []
    async with repository.session() as session:
        [news] = await unknown_live_keeper_openings_to_page(
            session, now=at("13:10"), halt_latched=False
        )
    assert (news.client_order_id, news.request_public_id) == (order.client_order_id, request_id)
    assert news.ended_at == at("13:02")
    assert await _paged(repository, at("14:02")) == []


async def test_request_is_found_again_by_its_key(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Find what an operator has asked for with a key, and nothing of somebody else.

    Given: A stored request.
    When: Its key is looked up for its operator, for another one, and with another key.
    Then: Only the first look finds it.
    """
    tables = KeeperTables(repository, settings)
    asked = _asked_at(at("12:00"))
    stored = await tables.enqueue_live_open(asked, now=at("12:00"))
    find = tables.find_live_request_by_idempotency_key
    assert await find(OWNER_ACTOR, asked.idempotency_key) == stored
    assert await find(str(uuid7()), asked.idempotency_key) is None
    assert await find(OWNER_ACTOR, "another key") is None


async def test_real_store_closes_venue_unknown_parent_and_tracks_latest_close_times(
    repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Exercise ``venue_unknown`` child closes and ``latest_live_close_times`` on SQLite.

    Given: A bound ``venue_unknown`` live open request in SQLite (``opened_at=None``).
    When: A child close request is enqueued, claimed, moved to ``closing``, and closed
        after ``FINISHED`` is stored; and a second ``venue_unknown`` open with a queued
        child close settles via ``settle_live_open_no_execution``.
    Then: All database CHECK constraints hold, the first child ends ``closed`` while its
        parent settles as ``opening_unknown_account_flat``, the second child also closes
        when its parent settles as refused, and ``latest_live_close_times`` returns the
        newest close timestamp for the contract.
    """
    tables = KeeperTables(repository, settings)
    order1 = _order(21)
    open1 = await _claim(tables)
    assert await tables.claim_live_opening(
        _event(order1, SENT),
        manual_request_id=open1.public_id,
        key=default_live_binding(),
        now=at("12:00"),
    )
    await tables.mark_live_venue_unknown(open1.public_id)
    close1 = await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=open1.public_id,
            idempotency_key=f"close1-{uuid7()}",
        ),
        now=at("12:01"),
    )
    claimed_close1 = await tables.claim_live_request(close1.slot, WALLET, now=at("12:01:05"))
    assert claimed_close1 is not None and claimed_close1.public_id == close1.public_id
    closing1 = await tables.mark_live_closing(close1.public_id)
    assert closing1.status == "closing"
    parent_while_closing = await tables.get_live_request(open1.public_id)
    assert parent_while_closing is not None
    assert parent_while_closing.status == "venue_unknown"
    assert parent_while_closing.opened_at is None

    await tables.save([_event(order1, FINISHED, "12:02")])
    closed1 = await tables.mark_live_closed(close1.public_id, now=at("12:02:05"))
    assert closed1.status == "closed"
    settled_parent1 = await tables.get_live_request(open1.public_id)
    assert settled_parent1 is not None
    assert (settled_parent1.status, settled_parent1.refusal_code) == (
        "refused",
        OPENING_UNKNOWN_REASON,
    )

    order2 = _order(22)
    open2 = await _claim(tables, "12:05")
    assert await tables.claim_live_opening(
        _event(order2, SENT, "12:05"),
        manual_request_id=open2.public_id,
        key=default_live_binding(),
        now=at("12:05"),
    )
    await tables.mark_live_venue_unknown(open2.public_id)
    close2 = await tables.enqueue_live_close(
        NewKeeperCloseRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            parent_open_public_id=open2.public_id,
            idempotency_key=f"close2-{uuid7()}",
        ),
        now=at("12:06"),
    )
    await tables.settle_live_open_no_execution(
        open2.public_id,
        ConclusiveNoExecutionEvidence(
            kind="venue_refused",
            client_order_id=order2.client_order_id,
            reason="post_only_rejected",
            observed_at=at("12:06:10"),
        ),
        now=at("12:06:10"),
    )
    settled_close2 = await tables.get_live_request(close2.public_id)
    assert settled_close2 is not None and settled_close2.status == "closed"

    close_times = await tables.latest_live_close_times(WALLET)
    assert close_times == {ETH: at("12:06")}
