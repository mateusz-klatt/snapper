"""The order in which Kraken's ledger postings really happened."""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from itertools import permutations
from typing import cast

import pytest

from snapper.application.portfolio.margin_ledger_order import order_postings
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from tests.helpers.margin_ledger_contract import margin_ledger_contract


def _row(ledger_id: str, when: str, asset: str, *values: str) -> VenueLedgerEntryRecord:
    """Build one posting from its amount, fee and balance after it."""
    amount, fee, balance = values
    return VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid="trade",
        ledger_time_text=when,
        ledger_type="trade",
        subtype="tradespot",
        aclass="currency",
        asset=asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=datetime.fromtimestamp(121, UTC),
        observation_id="observation",
    )


def _ids(rows: Sequence[VenueLedgerEntryRecord]) -> list[str]:
    """Name the postings by their ledger IDs."""
    return [row.venue_ledger_id for row in rows]


def _fits(rows: Sequence[VenueLedgerEntryRecord], opening: str) -> bool:
    """Check independently that each balance follows from the one before it."""
    balance = Decimal(opening)
    for row in rows:
        balance += Decimal(row.amount_text) - Decimal(row.fee_text)
        if balance != Decimal(row.balance_text):
            return False
    return True


def test_postings_come_back_by_exact_time() -> None:
    """Kraken lists the newest posting first.

    Given: Postings from newest to oldest, two of them less than a millisecond apart.
    When: They are put in order.
    Then: The oldest comes first, and no digit of the time is lost.
    """
    rows = (
        _row("c", "110.12345679", "ZEUR", "1", "0", "13"),
        _row("b", "110.12345678", "ZEUR", "1", "0", "12"),
        _row("a", "99.9", "ZEUR", "1", "0", "11"),
    )
    assert _ids(order_postings(rows, {"ZEUR": "10"})) == ["a", "b", "c"]


def test_the_balance_orders_the_fills_of_one_moment() -> None:
    """Several fills of one order can have the same time.

    Given: Three purchases of one moment that took the balance from 100 to 70.
    When: They arrive in each possible order.
    Then: The result is always the one order that the balances allow.
    """
    rows = (
        _row("first", "110", "ZEUR", "-9.98", "0.02", "90"),
        _row("second", "110", "ZEUR", "-9.98", "0.02", "80"),
        _row("third", "110", "ZEUR", "-9.98", "0.02", "70"),
    )
    for given in permutations(rows):
        assert _ids(order_postings(given, {"ZEUR": "100"})) == ["first", "second", "third"]


def test_the_opening_balance_decides_when_the_balance_returns() -> None:
    """A conversion pays for a fee, and the balance ends where it started.

    Given: The recorded trades with leverage of 9 November, which list the fee first.
    When: They are put in order from an account without EURC.
    Then: Each conversion comes before the fee that it pays for, and all balances fit.
    """
    rows = [
        _row(
            row.alias,
            f"{row.at.timestamp():.6f}",
            row.asset,
            row.amount,
            row.fee,
            row.balance,
        )
        for row in margin_ledger_contract().ledgers
        if row.refid in {"T7", "T8", "T9", "T10"} and row.asset == "EURC"
    ]
    ordered = order_postings(rows, {})
    assert _ids(ordered) == ["L14", "L13", "L18", "L17", "L21", "L20", "L24", "L23"]
    assert _fits(ordered, "0")
    assert not _fits(rows, "0")


def test_a_later_moment_starts_from_the_balance_before_it() -> None:
    """Postings that lead back to their start don't tell where that was.

    Given: A first posting to 5, and then two of one moment that go down to 0 and back to 5.
    When: They arrive from oldest to newest and the other way round.
    Then: The later moment starts from 5, where the earlier one ended.
    """
    rows = (
        _row("in", "110", "EURC", "5", "0", "5"),
        _row("up", "120", "EURC", "5", "0", "5"),
        _row("down", "120", "EURC", "-5", "0", "0"),
    )
    for given in (rows, rows[::-1]):
        assert _ids(order_postings(given, {})) == ["in", "down", "up"]


def test_a_balance_that_returns_on_the_way_loses_no_posting() -> None:
    """The first posting that fits can lead to the end too early.

    Given: Postings of one moment that leave 5 three times and return to it twice.
    When: They arrive in each possible order.
    Then: Every posting is used once, each balance follows from the one before, and the
        result is always the same one of the orders that fit.
    """
    rows = (
        _row("out", "110", "EURC", "-5", "0", "0"),
        _row("up", "110", "EURC", "2", "0", "7"),
        _row("down", "110", "EURC", "-1", "1", "5"),
        _row("further up", "110", "EURC", "4", "0", "9"),
        _row("further down", "110", "EURC", "-3", "1", "5"),
    )
    first = order_postings(rows, {"EURC": "5"})
    assert sorted(_ids(first)) == sorted(_ids(rows))
    assert _fits(first, "5")
    assert {order_postings(given, {"EURC": "5"}) for given in permutations(rows)} == {first}


def test_each_asset_has_its_own_balance() -> None:
    """Both sides of a trade have one time, but no common balance.

    Given: Two fills of one moment, each with a posting in euros and one in bitcoin.
    When: They arrive in each possible order.
    Then: Each asset is in the order of its own balances, and the result is always the same.
    """
    rows = (
        _row("euro 2", "110", "ZEUR", "-10", "0", "80"),
        _row("bitcoin 2", "110", "XXBT", "1", "0", "2"),
        _row("euro 1", "110", "ZEUR", "-10", "0", "90"),
        _row("bitcoin 1", "110", "XXBT", "1", "0", "1"),
    )
    for given in permutations(rows):
        ordered = order_postings(given, {"ZEUR": "100"})
        assert _ids(ordered) == ["bitcoin 1", "bitcoin 2", "euro 1", "euro 2"]


def test_the_postings_tell_the_start_when_the_opening_balance_is_wrong() -> None:
    """A gap before the first posting must not hide where the order starts.

    Given: Two purchases of one moment that started from 90, and an account with 100.
    When: They arrive from newest to oldest.
    Then: They are in the order of their balances, so that the comparison finds the gap.
    """
    rows = (
        _row("second", "110", "ZEUR", "-10", "0", "70"),
        _row("first", "110", "ZEUR", "-10", "0", "80"),
    )
    assert _ids(order_postings(rows, {"ZEUR": "100"})) == ["first", "second"]


@pytest.mark.parametrize(
    "balances",
    [("90", "95"), ("90", "80", "55")],
)
def test_postings_that_fit_in_no_order_are_all_kept(balances: tuple[str, ...]) -> None:
    """A missing posting is the comparison's business.

    Given: Postings of one moment, one of which doesn't follow from any other.
    When: They are put in order.
    Then: None is lost, and the balances still don't fit.
    """
    rows = tuple(
        _row(f"posting {index}", "110", "ZEUR", "-10", "0", balance)
        for index, balance in enumerate(balances)
    )
    ordered = order_postings(rows, {"ZEUR": "100"})
    assert sorted(_ids(ordered)) == sorted(_ids(rows))
    assert not _fits(ordered, "100")
    assert {order_postings(given, {"ZEUR": "100"}) for given in permutations(rows)} == {ordered}


@pytest.mark.parametrize("text", ["NaN", "1e2", "1" * 65, cast(str, None)])
@pytest.mark.parametrize(
    "field", ["ledger_time_text", "amount_text", "fee_text", "balance_text", None]
)
def test_numbers_that_cannot_be_read_change_nothing(field: str | None, text: str) -> None:
    """Only the comparison refuses, with its own reason.

    Given: Postings from newest to oldest, and a text that isn't a plain decimal number,
        is too long or is missing.
    When: They are put in order.
    Then: They come back as they were.
    """
    rows = [
        _row("b", "120", "ZEUR", "1", "0", "102"),
        _row("a", "110", "ZEUR", "1", "0", "101"),
    ]
    opening = {"ZEUR": "100"}
    if field is None:
        opening["ZEUR"] = text
    else:
        rows[1] = replace(rows[1], **{field: text})
    assert order_postings(rows, opening) == tuple(rows)


def test_no_postings_need_no_order() -> None:
    """Nothing moved.

    Given: An interval without postings.
    When: They are put in order.
    Then: The result is empty.
    """
    assert order_postings((), {"ZEUR": "100"}) == ()
