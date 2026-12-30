"""Verify wallet-wide mark-to-market loss and attributable force closing."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from snapper.core.futures_keeper_loss import KeeperLossLeg
from snapper.core.futures_keeper_loss import marked_keeper_result
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum

_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
_OPENED = _NOW - timedelta(minutes=30)
_CLOSE_SENT = _NOW - timedelta(minutes=5)
_END = _NOW + timedelta(hours=1)
_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
_ETH = KeeperScope(_WALLET, "live", "ETH-USD-PERP")
_BTC = KeeperScope(_WALLET, "live", "BTC-USD-PERP")
_BUY = TradeSideEnum.BUY
_SELL = TradeSideEnum.SELL
_ZERO = Decimal(0)
_REASON = "the futures loss limit is reached"
_PLAN = KeeperPlan(
    scope=_ETH,
    value_usd=Decimal("25"),
    zone=ZoneInfo("UTC"),
    open_from=time(11),
    open_until=time(12, 30),
    close_at=time(13),
    equity_floor_usd=Decimal("50"),
    loss_limit_usd=Decimal("20"),
)


def _opened(
    scope: KeeperScope = _ETH,
    *,
    side: TradeSide = _BUY,
    size: str = "0.01",
    price: str = "2000",
    fee: Decimal | None = None,
) -> tuple[KeeperRecord, KeeperRecord]:
    """Build the sent opening order and acknowledged execution."""
    order = KeeperOrder(scope, _NOW.date(), 0, "open", 1)
    sent = KeeperRecord(order, SENT, side, Decimal(size), _OPENED, Decimal(price), ends_at=_END)
    accepted = KeeperRecord(order, ACCEPTED, side, Decimal(size), _OPENED, Decimal(price), fee)
    return sent, accepted


def _closed(
    opening: tuple[KeeperRecord, KeeperRecord],
    *,
    size: str = "0.01",
    price: str = "1800",
    fee: Decimal | None = None,
    finished_at: datetime | None = None,
) -> tuple[KeeperRecord, ...]:
    """Add a known close and optionally finish the round."""
    first = opening[0]
    order = replace(first.order, purpose="close")
    side = _SELL if first.side == _BUY else _BUY
    sent = KeeperRecord(order, SENT, side, Decimal(size), _CLOSE_SENT)
    accepted = KeeperRecord(order, ACCEPTED, side, Decimal(size), _CLOSE_SENT, Decimal(price), fee)
    if finished_at is None:
        return (*opening, sent, accepted)
    finished = KeeperRecord(first.order, FINISHED, first.side, _ZERO, finished_at)
    return (*opening, sent, accepted, finished)


def _position(size: str, mark: str | None = None) -> KeeperPosition:
    """Build a current position with an optional venue mark."""
    price = None if mark is None else Decimal(mark)
    return KeeperPosition(Decimal(size), _NOW, _NOW, 1, price, _NOW)


def test_combined_contracts_cross_the_shared_loss_limit() -> None:
    """Measure a loss that only exceeds the configured threshold across contracts.

    Given: Two known long positions on different contracts, each above the loss limit alone.
    When: Both fresh marks are evaluated together.
    Then: The common result crosses the limit after paid and assumed closing fees.
    """
    eth = KeeperLossLeg(read_rounds(_opened()), _position("0.01", "1000"))
    btc = KeeperLossLeg(
        read_rounds(_opened(_BTC, size="0.0003", price="80000")), _position("0.0003", "40000")
    )
    eth_result = marked_keeper_result([eth], _NOW)
    btc_result = marked_keeper_result([btc], _NOW)
    assert eth_result is not None and eth_result > -_PLAN.loss_limit_usd
    assert btc_result is not None and btc_result > -_PLAN.loss_limit_usd
    assert marked_keeper_result([eth, btc], _NOW) == Decimal("-22.033")


@pytest.mark.parametrize(
    ("side", "position_size", "mark", "expected"),
    [
        (_BUY, "0.01", "1950", "-0.51975"),
        (_SELL, "-0.01", "1950", "0.48025"),
        (_SELL, "-0.01", "2600", "-6.023"),
    ],
)
def test_mark_uses_signed_inventory(
    side: TradeSide, position_size: str, mark: str, expected: str
) -> None:
    """Use the direction of the keeper's open round when marking exposure.

    Given: A long or short order still held at a different venue mark.
    When: The keeper measures its result.
    Then: The mark contributes the signed change minus fees.
    """
    leg = KeeperLossLeg(read_rounds(_opened(side=side)), _position(position_size, mark))
    assert marked_keeper_result([leg], _NOW) == Decimal(expected)


def test_partial_realized_and_remaining_result_charge_each_fee_once() -> None:
    """Count execution fees once even when both acceptance and fills record them.

    Given: An accepted opening and its detailed fill, followed by a partial close.
    When: The remaining known long is marked.
    Then: Paid fees and the remaining closing fee each appear once.
    """
    sent, accepted = _opened(fee=Decimal("0.02"))
    fill = replace(accepted, event=f"{FILL_PREFIX}opening")
    records = _closed((sent, accepted), size="0.004", price="2100", fee=Decimal("0.005"))
    leg = KeeperLossLeg(read_rounds([*records, fill]), _position("0.006", "1800"))
    assert marked_keeper_result([leg], _NOW) == Decimal("-0.830400")


def test_finished_loss_and_open_gain_offset_in_one_result() -> None:
    """Combine closed loss with positive open P&L across scopes.

    Given: One accurately finished losing round and a marked winning short on another contract.
    When: Both legs are evaluated after venue position checks.
    Then: The realized result requires no mark and the open gain offsets it.
    """
    eth_records = _closed(_opened(), finished_at=_CLOSE_SENT)
    eth = KeeperLossLeg(read_rounds(eth_records), _position("0"))
    btc = KeeperLossLeg(
        read_rounds(_opened(_BTC, side=_SELL, size="0.0003", price="80000")),
        _position("-0.0003", "70000"),
    )
    assert marked_keeper_result([eth], _NOW) == Decimal("-2.019")
    assert marked_keeper_result([eth, btc], _NOW) == Decimal("0.9585")


@pytest.mark.parametrize(
    "position",
    [
        None,
        _position("0"),
        _position("0.011", "1800"),
        _position("-0.01", "1800"),
        _position("0.01"),
        _position("0.01", "NaN"),
        _position("0.01", "0"),
        replace(_position("0.01", "1800"), mark_at=None),
        replace(_position("0.01", "1800"), mark_at=_NOW - MAX_PRICE_AGE - timedelta(seconds=1)),
        replace(_position("0.01", "1800"), mark_at=_NOW + timedelta(seconds=1)),
        replace(
            _position("0.01", "1800"),
            read_at=_NOW - MAX_LOOK_AGE - timedelta(seconds=1),
            server_time=_NOW - MAX_LOOK_AGE - timedelta(seconds=1),
        ),
        replace(_position("0.01", "1800"), server_time=_NOW + timedelta(seconds=6)),
        replace(_position("0.01", "1800"), server_time=_NOW.replace(tzinfo=None)),
        replace(_position("0.01", "1800"), read_at=_NOW.replace(tzinfo=None)),
    ],
)
def test_incomplete_legs_invalidate_the_joint_mark(position: KeeperPosition | None) -> None:
    """Prevent risk evaluation from filling missing venue evidence with assumptions.

    Given: One confirmed flat leg and one leg with invalid ownership, recency, or mark evidence.
    When: The keeper measures its joint result.
    Then: The whole measurement remains incomplete.
    """
    eth = KeeperLossLeg(read_rounds(_opened()), position)
    btc = KeeperLossLeg((), _position("0"))
    assert marked_keeper_result([btc, eth], _NOW) is None


def test_freshness_limits_are_inclusive() -> None:
    """Accept the exact existing freshness boundaries for a complete look.

    Given: A position read at the age limit and a mark at its own age limit.
    When: Both times have UTC evidence and are evaluated at the current look.
    Then: The keeper can mark the exact owned position.
    """
    position = replace(
        _position("0.01", "1800"),
        read_at=_NOW - MAX_LOOK_AGE,
        server_time=_NOW - MAX_LOOK_AGE,
        mark_at=_NOW - MAX_PRICE_AGE,
    )
    assert marked_keeper_result([KeeperLossLeg(read_rounds(_opened()), position)], _NOW) == Decimal(
        "-2.019"
    )


def test_late_missing_execution_uses_existing_finished_round_news_window() -> None:
    """Fail closed while a recent finished round may still have missing fills.

    Given: A round was marked finished without reliable execution evidence and the venue is flat.
    When: It is marked inside the news window, then again at the existing cutoff.
    Then: The recent result is unknown and the old ledger contributes only what was recorded.
    """
    records = _closed(_opened(), size="0.004", price="1800", finished_at=_CLOSE_SENT)
    rounds = read_rounds(records)
    assert marked_keeper_result([KeeperLossLeg(rounds, _position("0"))], _NOW) is None
    after = _CLOSE_SENT + NEWS_TIME
    flat = replace(_position("0"), read_at=after, server_time=after)
    assert marked_keeper_result([KeeperLossLeg(rounds, flat)], after) == Decimal("-0.813600")


def test_unknown_finished_result_with_naive_time_is_incomplete() -> None:
    """Treat an unzoned finished timestamp as incomplete when realized fills are unknown.

    Given: A finished round with only partial evidence and no timezone on its finished record.
    When: The keeper measures the result against a current venue reading.
    Then: Incomplete evidence blocks the combined mark.
    """
    records = _closed(_opened(), size="0.004", finished_at=_CLOSE_SENT.replace(tzinfo=None))
    leg = KeeperLossLeg(read_rounds(records), _position("0"))
    assert marked_keeper_result([leg], _NOW) is None


def test_unanswered_opening_cannot_imply_a_venue_position() -> None:
    """Keep unknown opening residue out of the mark.

    Given: A sent opening with no response and a venue position that matches its requested size.
    When: The keeper measures exposure.
    Then: The venue size alone does not establish ownership.
    """
    sent, _ = _opened()
    position = _position("0.01", "1800")
    rounds = read_rounds([sent])
    assert marked_keeper_result([KeeperLossLeg(rounds, position)], _NOW) is None
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    assert decide(None, rounds, look) == KeeperWait(
        f"{_REASON}, own position could not be confirmed"
    )


def test_no_legs_is_incomplete() -> None:
    """Treat an empty position look as missing evidence.

    Given: There is no contract look for this mode.
    When: The keeper asks for the combined result.
    Then: It receives no usable marked result.
    """
    assert marked_keeper_result([], _NOW) is None


def test_a_forced_close_uses_the_confirmed_owned_size() -> None:
    """Close the keeper's exact known remainder even though the round is not due.

    Given: An open own position that is freshly confirmed and a latched loss reason.
    When: The plan would otherwise hold the position.
    Then: The normal closing order is returned for the owned short size.
    """
    records = _opened(side=_SELL)
    look = KeeperLook(_NOW, position=_position("-0.01"), force_close_reason=_REASON)
    chosen = decide(None, read_rounds(records), look)
    assert isinstance(chosen, KeeperRecord)
    assert chosen.order.purpose == "close"
    assert chosen.event == SENT
    assert (chosen.side, chosen.size, chosen.reason) == (_BUY, Decimal("0.01"), _REASON)


@pytest.mark.parametrize(
    "position",
    [
        None,
        _position("0"),
        _position("0.009"),
        _position("0.011"),
        _position("-0.01"),
        replace(_position("0.01"), read_at=_NOW - MAX_LOOK_AGE - timedelta(seconds=1)),
    ],
)
def test_a_forced_close_never_uses_unconfirmed_or_mixed_size(
    position: KeeperPosition | None,
) -> None:
    """Use no blind close or guessed own share for a marked loss.

    Given: A latched loss reason and a missing, stale, or mismatched position.
    When: The keeper asks for a force close even after several blind looks.
    Then: No order is sent for that contract.
    """
    look = KeeperLook(_NOW, position=position, blind_looks=3, force_close_reason=_REASON)
    result = decide(None, read_rounds(_opened()), look)
    assert result == KeeperWait(f"{_REASON}, own position could not be confirmed")


def test_a_forced_close_rejects_offsetting_keeper_rounds() -> None:
    """Require one consistent sign for ownership of a venue net position.

    Given: A long and short own round on the same contract with a venue net matching their sum.
    When: The keeper evaluates its loss and a latched force-close decision.
    Then: The accounting remains incomplete and no force close is sent.
    """
    opposing = tuple(
        replace(item, order=replace(item.order, round_number=1))
        for item in _opened(side=_SELL, size="0.005")
    )
    rounds = read_rounds((*_opened(), *opposing))
    position = _position("0.005", "1800")
    assert marked_keeper_result([KeeperLossLeg(rounds, position)], _NOW) is None
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    assert decide(None, rounds, look) == KeeperWait(
        f"{_REASON}, own position could not be confirmed"
    )


@pytest.mark.parametrize("executed", ["0", "0.003"])
def test_unanswered_close_prevents_same_looking_force_attribution(executed: str) -> None:
    """Keep ambiguous pending close executions out of new risk decisions.

    Given: A sent reduce-only close without its answer, with either no fill or a partial fill.
    When: The venue shows the same remaining size as the keeper's records.
    Then: The risk mark remains incomplete and the loss latch sends no duplicate close.
    """
    opening = _opened()
    _, _, sent, accepted = _closed(opening)
    fills = (
        (replace(accepted, event=f"{FILL_PREFIX}partial", size=Decimal(executed)),)
        if Decimal(executed)
        else ()
    )
    rounds = read_rounds((*opening, sent, *fills))
    remaining = str(Decimal("0.01") - Decimal(executed))
    position = _position(remaining, "1800")
    assert marked_keeper_result([KeeperLossLeg(rounds, position)], _NOW) is None
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    assert decide(None, rounds, look) == KeeperWait(
        f"{_REASON}, own position could not be confirmed"
    )


def test_full_execution_proves_close_despite_missing_order_answer() -> None:
    """Accept an exact complete execution as proof without requiring a redundant response.

    Given: A sent reduce-only close and its full known fill, without an order response.
    When: The venue shows a steady flat position under a loss latch.
    Then: Marking is possible and the close flow records finality without sending another order.
    """
    opened, entry, sent, accepted = _closed(_opened())
    fill = replace(accepted, event=f"{FILL_PREFIX}full")
    rounds = read_rounds((opened, entry, sent, fill))
    position = replace(_position("0"), repeats=2)
    assert marked_keeper_result([KeeperLossLeg(rounds, position)], _NOW) == Decimal("-2.019")
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    result = decide(None, rounds, look)
    assert isinstance(result, KeeperRecord)
    assert result.event == FINISHED


def test_recently_finished_rounds_fence_unanswered_closes_until_reconciliation_cutoff() -> None:
    """Keep a recent unanswered close visible even after another attempt finished its round.

    Given: A finished round with an unanswered close and a later round holding the same contract.
    When: The risk checks see matching known size inside the reconciliation window and at its end.
    Then: The outstanding close initially bars risk actions, and the old round releases the fence.
    """
    opened, entry, sent, accepted, finished = _closed(_opened(), finished_at=_CLOSE_SENT)
    second = replace(sent.order, attempt=2)
    older = (
        opened,
        entry,
        sent,
        replace(sent, order=second),
        replace(accepted, order=second),
        finished,
    )
    later = tuple(replace(item, order=replace(item.order, round_number=1)) for item in _opened())
    rounds = read_rounds((*older, *later))
    position = _position("0.01", "1800")
    assert marked_keeper_result([KeeperLossLeg(rounds, position)], _NOW) is None
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    assert decide(None, rounds, look) == KeeperWait(
        f"{_REASON}, own position could not be confirmed"
    )

    after = _CLOSE_SENT + NEWS_TIME
    observed = replace(position, read_at=after, server_time=after, mark_at=after)
    assert marked_keeper_result([KeeperLossLeg(rounds, observed)], after) == Decimal("-4.038")
    resumed = decide(None, rounds, replace(look, now=after, position=observed))
    assert isinstance(resumed, KeeperRecord)
    assert resumed.event == SENT and resumed.order.round_number == 1


@pytest.mark.parametrize(
    "look",
    [
        KeeperLook(_END, blind_looks=3),
        KeeperLook(
            _NOW,
            wish=KeeperWish(None, _NOW, "operator requested a close"),
            position=_position("0.015"),
        ),
    ],
)
def test_loss_guard_preserves_independent_normal_closes(look: KeeperLook) -> None:
    """Keep normal close semantics when the separate loss guard cannot attribute the position.

    Given: Either a due round during a blind venue read or a close wish against a mixed position.
    When: The keeper compares the normal decision and the same decision with a loss latch.
    Then: The existing deadline or wish still yields exactly the same closing order.
    """
    rounds = read_rounds(_opened())
    normal = decide(None, rounds, look)
    assert isinstance(normal, KeeperRecord)
    assert normal.order.purpose == "close"
    assert decide(None, rounds, replace(look, force_close_reason=_REASON)) == normal


def test_a_latched_loss_blocks_opening_on_a_flat_contract() -> None:
    """Prevent otherwise eligible wishes from opening while a loss latch is present.

    Given: A flat contract, a current opening wish and a valid plan.
    When: The keeper checks the contract with a latched loss reason.
    Then: The latch prevents opening despite all ordinary conditions being met.
    """
    look = KeeperLook(
        _NOW,
        wish=KeeperWish(_BUY, _NOW, "opening is valid"),
        position=_position("0"),
        account=KeeperAccount(_NOW, 0, Decimal("100"), Decimal("2000"), _NOW),
    )
    assert isinstance(decide(_PLAN, (), look), KeeperRecord)
    assert decide(_PLAN, (), replace(look, force_close_reason=_REASON)) == KeeperWait(_REASON)


def test_latched_loss_can_finish_an_already_closed_round() -> None:
    """Let the close flow record finality without sending another order.

    Given: A fully filled close, a still-unfinished round and a steady flat venue reading.
    When: The common loss remains latched.
    Then: The next decision is a final record rather than a new closing or opening order.
    """
    position = replace(_position("0"), repeats=2)
    look = KeeperLook(_NOW, position=position, force_close_reason=_REASON)
    result = decide(_PLAN, read_rounds(_closed(_opened())), look)
    assert isinstance(result, KeeperRecord)
    assert result.event == FINISHED
