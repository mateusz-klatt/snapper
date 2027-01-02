"""Tests for the read-only view of the futures keeper rounds (#1420)."""

from dataclasses import asdict
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from snapper.application.futures_keeper import closed_pnl
from snapper.application.futures_keeper.round_view import KeeperRoundQuery
from snapper.application.futures_keeper.round_view import add_funding
from snapper.application.futures_keeper.round_view import describe_rounds
from snapper.application.futures_keeper.round_view import list_keeper_rounds
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_funding_store import store_round_funding
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.keeper_rounds import KEEPER_START
from tests.helpers.keeper_rounds import KEEPER_WALLET
from tests.helpers.keeper_rounds import closed_strategy_round
from tests.helpers.keeper_rounds import keeper_funding
from tests.helpers.keeper_rounds import keeper_order
from tests.helpers.keeper_rounds import keeper_record
from tests.helpers.keeper_rounds import open_operator_round
from tests.helpers.keeper_rounds import refused_round
from tests.helpers.keeper_rounds import unknown_round

_NOW = KEEPER_START + timedelta(minutes=30)


def _by_scope(*records: KeeperRecord) -> dict[KeeperScope, list[KeeperRecord]]:
    """Group records by their scope, the way the store returns them."""
    found: dict[KeeperScope, list[KeeperRecord]] = {}
    for record in records:
        found.setdefault(record.order.scope, []).append(record)
    return found


@pytest.mark.parametrize("estimate", [False, True])
async def test_closed_keeper_prices_use_native_fills(
    monkeypatch: pytest.MonkeyPatch, estimate: bool
) -> None:
    """Use native prices and close time even when the acknowledgement is also stored.

    Given: A complete round with the same opening fill ingested twice.
    When: Reading the closed price result at the closing fill's effective time.
    Then: The gain is counted once and the fee provenance follows the selected fills.
    """
    records = closed_strategy_round()
    if estimate:
        records = [
            replace(record, fee=None) if record.event.startswith(FILL_PREFIX) else record
            for record in records
        ]
    records.append(records[1])
    load = AsyncMock(return_value=_by_scope(*records, *open_operator_round()))
    monkeypatch.setattr(closed_pnl, "load_wallet_records", load)
    repo = Mock()
    close_at = KEEPER_START + timedelta(minutes=2)
    result = await closed_pnl.read_closed_keeper_pnl(
        repo, KEEPER_WALLET, KEEPER_START, close_at, _NOW
    )
    assert result is not None
    assert result["closed_round_count"] == 1
    assert result["last_close_at"] == close_at.isoformat()
    assert Decimal(str(result["realized_price"])) == Decimal("0.03")
    assert result["fee_source"] == ("estimated" if estimate else "recorded")
    assert Decimal(str(result["execution_fee"])) == Decimal("0.028215" if estimate else "0.0283")
    assert Decimal(str(result["result_before_funding"])) == Decimal(
        "0.001785" if estimate else "0.0017"
    )
    load.assert_awaited_once_with(
        repo, (KEEPER_WALLET,), (KEEPER_START - timedelta(days=1)).date(), "live", as_of=_NOW
    )


async def test_closed_keeper_prices_preserve_short_sign(monkeypatch: pytest.MonkeyPatch) -> None:
    """A short loses value when its closing price is higher.

    Given: Complete native fills for a short that closed above its entry.
    When: The keeper contribution is read.
    Then: The price result is negative independently of the fee.
    """
    records = [
        replace(
            record, side=TradeSideEnum.SELL if record.order.purpose == "open" else TradeSideEnum.BUY
        )
        for record in closed_strategy_round()
    ]
    monkeypatch.setattr(
        closed_pnl, "load_wallet_records", AsyncMock(return_value=_by_scope(*records))
    )
    result = await closed_pnl.read_closed_keeper_pnl(
        Mock(), KEEPER_WALLET, KEEPER_START, _NOW, _NOW
    )
    assert result is not None
    assert Decimal(str(result["realized_price"])) == Decimal("-0.03")


@pytest.mark.parametrize("sent_exists", [False, True])
async def test_closed_keeper_prices_refuse_same_side_close(
    monkeypatch: pytest.MonkeyPatch, sent_exists: bool
) -> None:
    """The asserted closing size does not prove a close if its native side is the same.

    Given: Buy fills for both orders of a claimed closed long.
    When: Reading with and without a closing SENT record carrying the wrong side.
    Then: The sources cannot be combined into closed-round prices.
    """
    records = closed_strategy_round()
    records[3] = replace(records[3], side=TradeSideEnum.BUY)
    records[4] = replace(records[4], side=TradeSideEnum.BUY)
    if not sent_exists:
        del records[3]
    monkeypatch.setattr(
        closed_pnl, "load_wallet_records", AsyncMock(return_value=_by_scope(*records))
    )
    assert (
        await closed_pnl.read_closed_keeper_pnl(Mock(), KEEPER_WALLET, KEEPER_START, _NOW, _NOW)
        is None
    )


@pytest.mark.parametrize(
    "gap",
    [
        "unknown",
        "ack_only",
        "before_start",
        "before_close",
        "invalid_time",
        "reused_id",
        "bad_side",
        "not_flat",
        "rounded",
    ],
)
async def test_closed_keeper_prices_require_proof(
    monkeypatch: pytest.MonkeyPatch, gap: str
) -> None:
    """Unavailable native evidence cannot produce a closed contribution.

    Given: An unproven execution, a duplicate ID across orders, or a clipped effective window.
    When: Reading the journal for a closed-round contribution.
    Then: No numbers are returned for that round.
    """
    records = closed_strategy_round()
    since, until = KEEPER_START, _NOW
    if gap == "unknown":
        records = unknown_round()
    elif gap == "ack_only":
        records[4] = replace(records[4], event=ACCEPTED)
    elif gap == "before_start":
        since += timedelta(seconds=1)
    elif gap == "before_close":
        until = KEEPER_START + timedelta(minutes=1)
    elif gap == "invalid_time":
        records[4] = replace(records[4], happened_at=KEEPER_START - timedelta(seconds=1))
    elif gap == "reused_id":
        records[4] = replace(records[4], event=records[1].event)
    elif gap == "bad_side":
        records[4] = replace(records[4], side=TradeSideEnum.BUY)
    elif gap == "not_flat":
        records[4] = replace(records[4], size=Decimal("0.0001"))
    else:
        records[4] = replace(
            records[4], price=Decimal("94100.123456789012345678901234567890123456789")
        )
    monkeypatch.setattr(
        closed_pnl, "load_wallet_records", AsyncMock(return_value=_by_scope(*records))
    )
    assert (
        await closed_pnl.read_closed_keeper_pnl(Mock(), KEEPER_WALLET, since, until, _NOW) is None
    )


def test_empty_journal_has_no_rounds() -> None:
    """No record means no round.

    Given: An empty journal.
    When: The rounds are described.
    Then: There are none.
    """
    assert describe_rounds({}, _NOW) == []


def test_closed_strategy_round_shows_prices_fees_and_result() -> None:
    """A finished round of the strategy shows what it traded and earned.

    Given: Round 0 that opened at 94000, closed at 94100 and has Kraken's fees.
    When: It is described.
    Then: The strategy started it, its fees are recorded and its result is known.
    """
    records = closed_strategy_round()

    [row] = describe_rounds(_by_scope(*records), _NOW)

    assert row.initiator == "strategy"
    assert row.round_public_id == keeper_order(0).client_order_id
    assert (row.wallet_public_id, row.mode, row.instrument) == (
        KEEPER_WALLET,
        "live",
        "BTC-USD-PERP",
    )
    assert (row.side, row.size, row.opened_size, row.closed_size, row.held_size) == (
        "buy",
        "0.0003",
        "0.0003",
        "0.0003",
        "0",
    )
    assert (row.entry_price, row.exit_price) == ("94000", "94100")
    assert (row.fee_usd, row.fee_source) == ("0.0283", "recorded")
    assert (row.outcome, row.result_usd) == ("closed", "0.0017")
    assert row.opened_at == KEEPER_START
    assert row.ends_at == KEEPER_START + timedelta(hours=1)
    assert row.last_order_at == KEEPER_START + timedelta(minutes=2)
    assert row.finished_at == row.updated_at == KEEPER_START + timedelta(minutes=3)
    assert (row.opening_orders, row.closing_orders, row.is_overdue) == (1, 1, False)


def test_open_operator_round_has_no_result_and_an_estimated_fee() -> None:
    """A test by hand that still holds its position has no result yet.

    Given: Round 1, executed by Kraken's answer without a fill that names the fee.
    When: It is described.
    Then: An operator started it, it is in progress, its result is null and its fee estimated.
    """
    [row] = describe_rounds(_by_scope(*open_operator_round()), _NOW)

    assert (row.initiator, row.round_number, row.instrument) == ("operator", 1, "ETH-USD-PERP")
    assert (row.outcome, row.result_usd, row.exit_price) == ("in_progress", None, None)
    assert (row.held_size, row.entry_price) == ("0.001", "3500")
    assert (row.fee_usd, row.fee_source) == ("0.0017500", "estimated")
    assert row.finished_at is None


def test_overdue_round_is_marked() -> None:
    """A round that is still open 15 minutes after its end is overdue.

    Given: An open round whose end passed 20 minutes ago.
    When: It is described.
    Then: It is overdue and still in progress.
    """
    [row] = describe_rounds(_by_scope(*open_operator_round()), _NOW + timedelta(hours=1))

    assert (row.is_overdue, row.outcome) == (True, "in_progress")


def test_finished_round_whose_executions_do_not_add_up_has_unknown_result() -> None:
    """The journal never invents a result.

    Given: A finished round that opened 0.0002 and closed only 0.0001.
    When: It is described.
    Then: Its outcome is unknown and its result null, while its prices stay visible.
    """
    [row] = describe_rounds(_by_scope(*unknown_round()), _NOW)

    assert (row.outcome, row.result_usd) == ("unknown", None)
    assert (row.opened_size, row.closed_size) == ("0.0002", "0.0001")
    assert (row.entry_price, row.exit_price) == ("94000", "94050")


def test_refused_opening_is_a_round_that_never_opened() -> None:
    """Kraken refused the opening, so nothing was traded.

    Given: A strategy round whose only opening order was refused.
    When: It is described.
    Then: It never opened, has no prices and no fee, and its result is zero.
    """
    [row] = describe_rounds(_by_scope(*refused_round()), _NOW)

    assert (row.outcome, row.result_usd) == ("not_opened", "0")
    assert (row.entry_price, row.exit_price) == (None, None)
    assert (row.fee_usd, row.fee_source, row.opened_size) == ("0", "none", "0")


def test_sent_order_without_answer_is_in_progress_without_fee() -> None:
    """An opening order without an answer may still execute.

    Given: A sent opening order and nothing else.
    When: It is described.
    Then: The round is in progress with no execution, price, fee or result.
    """
    [row] = describe_rounds(
        _by_scope(keeper_record(keeper_order(3), SENT, 25, "0.0002", "1")), _NOW
    )

    assert (row.outcome, row.result_usd, row.fee_source) == ("in_progress", None, "none")
    assert (row.size, row.opened_size, row.entry_price) == ("0.0002", "0", None)


def test_answer_without_fee_counts_when_it_covers_more_than_the_fills() -> None:
    """The fee is estimated when Kraken's answer reports more than the fills.

    Given: A fill with a fee for part of the size, and an answer for all of it.
    When: The round is described.
    Then: The answer counts, so the fee is estimated.
    """
    opening = keeper_order(4)
    records = [
        keeper_record(opening, SENT, 26, "0.0002", "94000"),
        keeper_record(opening, "fill:x", 26, "0.0001", "94000", "0.004"),
        keeper_record(opening, ACCEPTED, 26, "0.0002", "94000"),
    ]

    [row] = describe_rounds(_by_scope(*records), _NOW)

    assert (row.fee_source, row.opened_size) == ("estimated", "0.0002")


def test_rounds_are_newest_first_across_contracts_and_modes() -> None:
    """All contracts and modes come in one list, the newest opening first.

    Given: Rounds of two contracts, two days and a rehearsal.
    When: They are described.
    Then: They are ordered by their opening, newest first.
    """
    rows = describe_rounds(
        _by_scope(
            *closed_strategy_round(),
            *open_operator_round("dry_run"),
            *unknown_round(),
            *refused_round(),
        ),
        _NOW,
    )

    assert [(row.round_number, row.mode) for row in rows] == [
        (2, "live"),
        (1, "dry_run"),
        (0, "live"),
        (0, "live"),
    ]
    assert rows[-1].trading_day < rows[-2].trading_day
    assert all(set(asdict(row)) >= {"initiator", "fee_source", "outcome"} for row in rows)


def test_complete_funding_gives_a_result_of_its_own() -> None:
    """Funding never changes the result that the loss limit knows.

    Given: A closed round with the result 0.0017 and paid funding of 0.0004.
    When: The reading of its funding is added.
    Then: ``result_usd`` stays, and the other result contains the funding.
    """
    [row] = describe_rounds(_by_scope(*closed_strategy_round()), _NOW)
    assert (row.funding_usd, row.funding_status) == (None, "unknown")
    assert row.result_with_funding_usd is None

    found = add_funding(row, keeper_funding(keeper_order(0)))

    assert (found.funding_usd, found.funding_status) == ("-0.0004", "complete")
    assert (found.result_usd, found.result_with_funding_usd) == ("0.0017", "0.0013")


def test_funding_that_is_not_final_gives_no_result() -> None:
    """A sum with a missing part would look like a result.

    Given: A closed round, one whose executions don't add up, and an open one.
    When: A partial reading, a complete one, and one without an amount are added.
    Then: The booked funding is visible as far as it is known, and no result contains it.
    """
    [closed] = describe_rounds(_by_scope(*closed_strategy_round()), _NOW)
    [unknown] = describe_rounds(_by_scope(*unknown_round()), _NOW)
    [opened] = describe_rounds(_by_scope(*open_operator_round()), _NOW)
    complete, partial = (
        keeper_funding(keeper_order(0), is_complete=final) for final in (True, False)
    )
    unassigned = replace(complete, verdict=FundingVerdict("unassigned", "foreign_trade"))

    rows = [
        add_funding(closed, partial),
        add_funding(unknown, complete),
        add_funding(opened, unassigned),
    ]

    assert [(row.funding_usd, row.funding_status) for row in rows] == [
        ("-0.0004", "partial"),
        ("-0.0004", "complete"),
        (None, "unassigned"),
    ]
    assert {row.result_with_funding_usd for row in rows} == {None}


def test_rehearsal_and_refused_round_have_no_funding() -> None:
    """Kraken books nothing for an order that it never executed.

    Given: A rehearsal and a round whose opening Kraken refused.
    When: They are described, and somebody adds a reading.
    Then: Their status is ``none``, which differs from an unknown amount, and it stays.
    """
    rows = describe_rounds(_by_scope(*open_operator_round("dry_run"), *refused_round()), _NOW)

    assert {row.funding_status for row in rows} == {"none"}
    assert [add_funding(row, keeper_funding(keeper_order(0))) for row in rows] == rows


async def test_list_adds_the_stored_funding_of_each_round(tmp_path: Path) -> None:
    """The list reads the stored bookings and never asks Kraken.

    Given: Two stored rounds, one of them with a stored reading.
    When: The rounds are listed.
    Then: Each row has its own funding.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'v.db').as_posix()}")
    await repository.create_all()
    try:
        await store_records(repository, [*closed_strategy_round(), *open_operator_round()])
        await store_round_funding(repository, keeper_funding(keeper_order(0)), None)

        rows = await list_keeper_rounds(
            repository, KeeperRoundQuery((KEEPER_WALLET,), _NOW, days=30, limit=50)
        )
    finally:
        await repository.engine.dispose()

    assert [(row.funding_status, row.result_with_funding_usd) for row in rows] == [
        ("unknown", None),
        ("complete", "0.0013"),
    ]
