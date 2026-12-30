"""Verify wallet-wide mark-to-market loss, position attribution and execution fees."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from snapper.core.futures_keeper_loss import KeeperLossLeg
from snapper.core.futures_keeper_loss import keeper_foreign_position
from snapper.core.futures_keeper_loss import marked_keeper_result
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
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


def test_missing_finished_result_never_ages_into_certainty() -> None:
    """Fail closed while a recent finished round may still have missing fills.

    Given: A round was marked finished without reliable execution evidence and the venue is flat.
    When: It is marked inside the news window, then again at the existing cutoff.
    Then: The result stays unknown at either time, and falls back to fees plus the last loss if known.
    """
    records = _closed(_opened(), size="0.004", price="1800", finished_at=_CLOSE_SENT)
    rounds = read_rounds(records)
    assert marked_keeper_result([KeeperLossLeg(rounds, _position("0"))], _NOW) is None
    after = _CLOSE_SENT + NEWS_TIME
    flat = replace(_position("0"), read_at=after, server_time=after)
    leg = KeeperLossLeg(rounds, flat)
    assert marked_keeper_result([leg], after) is None
    [round_] = rounds
    assert marked_keeper_result([leg], after, {round_.first.client_order_id: Decimal("-2")}) == (
        Decimal("-2") - round_.fees_usd
    )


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


def test_no_legs_is_incomplete() -> None:
    """Treat an empty position look as missing evidence.

    Given: There is no contract look for this mode.
    When: The keeper asks for the combined result.
    Then: It receives no usable marked result.
    """
    assert marked_keeper_result([], _NOW) is None


def test_untracked_contract_makes_wallet_loss_unknown() -> None:
    """Fail closed on authenticated exposure outside the keeper contract inventory.

    Given: Flat keeper contracts and a position in an untracked venue contract.
    When: The guard computes the joint result.
    Then: The unsupported exposure makes it unknown.
    """
    position = replace(_position("0"), other_contract_present=True)
    assert marked_keeper_result([KeeperLossLeg((), position)], _NOW) is None


def test_missing_or_unresolved_positions_do_not_prove_outside_exposure() -> None:
    """Keep the outside-position reason tied to fresh, attributable evidence.

    Given: A missing venue snapshot, a stale one, and an unresolved keeper opening.
    When: The keeper checks why the combined result is unknown.
    Then: None of those observations prove or rule out an outside position.
    """
    sent, _ = _opened()
    fresh = _position("0.01")
    stale = replace(fresh, read_at=_NOW - 2 * MAX_LOOK_AGE)
    assert keeper_foreign_position(KeeperLossLeg((), None), _NOW) is None
    assert keeper_foreign_position(KeeperLossLeg((), stale), _NOW) is None
    assert keeper_foreign_position(KeeperLossLeg(read_rounds([sent]), fresh), _NOW) is None


@pytest.mark.parametrize("filled", ["0.01", "0.004", "0"])
def test_historical_round_with_all_executions_accounted_for_has_known_result(filled: str) -> None:
    """Keep fully accounted historical rounds usable without a retained open loss.

    Given: An old opening that filled fully, filled partly, or expired without leaving.
    When: Every executed unit has been closed and the wallet position is flat.
    Then: The settled loss is known without an audited acceptance or a prior mark.
    """
    sent, accepted = _opened(size=filled if filled != "0" else "0.01")
    sent = replace(sent, size=Decimal("0.01"))
    if filled == "0":
        records = (sent, replace(sent, event=EXPIRED, size=_ZERO, ends_at=None))
    else:
        records = _closed((sent, accepted), size=filled, finished_at=_CLOSE_SENT)
    [round_] = read_rounds(records)
    assert round_.is_over
    assert not round_.has_unknown_result
    assert (
        marked_keeper_result([KeeperLossLeg((round_,), _position("0"))], _NOW) == round_.result_usd
    )


def test_accepted_only_live_round_estimates_both_fees_until_real_fills_arrive() -> None:
    """Value the live journal's accepted-only round and replace each fee once.

    Given: Opening and closing sent and accepted records with size and price and a finished record.
    When: Fee-bearing fills arrive one at a time for the same orders.
    Then: P&L stays known and the actual fee replaces each estimate in both valuations.
    """
    records = _closed(_opened(), finished_at=_CLOSE_SENT)
    opening_fill = replace(records[1], event=f"{FILL_PREFIX}opening", fee=Decimal("0.003"))
    closing_fill = replace(records[3], event=f"{FILL_PREFIX}closing", fee=Decimal("0.004"))
    cases = (
        (records, Decimal("0.019"), Decimal("-2.019")),
        ((*records, opening_fill), Decimal("0.012"), Decimal("-2.012")),
        ((*records, opening_fill, closing_fill), Decimal("0.007"), Decimal("-2.007")),
    )
    for journal, fees, result in cases:
        rounds = read_rounds(journal)
        [round_] = rounds
        assert round_.is_over and not round_.has_unknown_result
        assert round_.fees_usd == fees > 0
        assert round_.result_usd == result
        assert marked_keeper_result([KeeperLossLeg(rounds, _position("0"))], _NOW) == result
