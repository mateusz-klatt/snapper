"""Order frames leave the outbox numbered per topic and wallet, without false gaps."""

from collections.abc import Callable
from unittest.mock import MagicMock

import pytest

from snapper.application.engine.trader import TraderCoordinator
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.infrastructure.gap_detector import GapDetector
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from tests.application.engine import test_manual_fill_owner as fixtures

coordinator = fixtures.coordinator

WALLET_A = "00000000-0000-7000-8000-00000000000a"
WALLET_B = "00000000-0000-7000-8000-00000000000b"


def _submit(sequence_id: int, wallet: str = WALLET_A) -> TradeCommandRow:
    """Build a stored order whose creator had reached the given number."""
    cmd = fixtures._command(exchange="paper")
    cmd["client_order_id"] = f"order-{wallet[-1]}-{sequence_id}"
    cmd["session_id"] = "session-of-the-creator"
    cmd["sequence_id"] = sequence_id
    cmd["wallet_public_id"] = wallet
    return cmd


def _cancel(sequence_id: int) -> TradeCommandRow:
    """Build a stored cancel with a known venue order."""
    cmd = _submit(sequence_id)
    cmd["command_type"] = "cancel"
    cmd["exchange_order_id"] = "venue-order"
    return cmd


def _allow_routes(coord: TraderCoordinator, monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the engine lookup, which has no part in the numbering."""

    async def _ready(_cmd: TradeCommandRow) -> None:
        return None

    monkeypatch.setattr(coord, "_prepare_command_route", _ready)


@pytest.mark.parametrize(
    "rows",
    [
        lambda: [_submit(3), _cancel(5), _submit(9)],
        lambda: [_submit(3), _submit(4, WALLET_B), _submit(6), _submit(8, WALLET_B)],
    ],
    ids=["submit-cancel-submit", "two-wallets"],
)
async def test_published_orders_show_no_gap(
    coordinator: tuple[TraderCoordinator, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    rows: Callable[[], list[TradeCommandRow]],
) -> None:
    """Numbers that the creator spent elsewhere never look like lost orders.

    Given: Stored commands from MCP or REST, whose numbers have holes.
    When: The outbox publishes all of them and an executor counts the frames.
    Then: The executor sees no gap and no duplicate, in one session of the trader.
    """
    coord, publisher = coordinator
    coord._tracker = SequenceTracker()
    _allow_routes(coord, monkeypatch)
    detector = GapDetector()

    for row in rows():
        await coord._outbox_publish(row)

    for call in publisher.send.await_args_list:
        topic, frame = call.args
        assert isinstance(frame, OrderRequestData | OrderCancelData)
        assert frame.session_id == coord._tracker.session_id
        detector.check(topic, frame.session_id, frame.sequence_id, frame.wallet_public_id)
    assert detector.stats.gaps_detected == 0
    assert detector.stats.duplicates == 0
    assert detector.stats.mid_stream_joins == 0


async def test_a_lost_order_still_shows_a_gap(
    coordinator: tuple[TraderCoordinator, MagicMock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A frame that never arrives is still reported.

    Given: Three published orders.
    When: The second one doesn't reach the executor.
    Then: The executor counts one missing message.
    """
    coord, publisher = coordinator
    coord._tracker = SequenceTracker()
    _allow_routes(coord, monkeypatch)
    for number in (1, 2, 3):
        await coord._outbox_publish(_submit(number))
    detector = GapDetector()

    for index in (0, 2):
        topic, frame = publisher.send.await_args_list[index].args
        detector.check(topic, frame.session_id, frame.sequence_id, frame.wallet_public_id)

    assert detector.stats.gaps_detected == 1
