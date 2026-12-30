"""Tests for Kraken ledger parsing, paging, and count reconciliation."""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime

import ccxt
import pytest

from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_CALL_COST
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PAGE_SIZE
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PASS_BUDGET_POINTS
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_LEDGER_PLACEHOLDER_COUNT
from snapper.infrastructure.exchanges.kraken_ledger import KRAKEN_TRADE_BALANCE_CALL_COST
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerReadPausedError
from snapper.infrastructure.exchanges.kraken_ledger import LedgerCollectRequest
from snapper.infrastructure.exchanges.kraken_ledger import LedgerPageQuery
from snapper.infrastructure.exchanges.kraken_ledger import classify_ledger_window
from snapper.infrastructure.exchanges.kraken_ledger import collect_ledger_window
from snapper.infrastructure.exchanges.kraken_ledger import cursor_after_success
from snapper.infrastructure.exchanges.kraken_ledger import entry_in_window
from snapper.infrastructure.exchanges.kraken_ledger import is_kraken_ledger_permission_error
from snapper.infrastructure.exchanges.kraken_ledger import is_permission_message
from snapper.infrastructure.exchanges.kraken_ledger import ledger_unix_second
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_payload
from snapper.infrastructure.exchanges.kraken_ledger import parse_trade_balance_payload
from snapper.infrastructure.exchanges.kraken_ledger import trade_balance_text

_START = 1_700_000_100
_END = 1_700_000_110


def _row(**overrides: object) -> dict[str, object]:
    """Return one valid raw ledger object, with optional field replacements."""
    row: dict[str, object] = {
        "refid": "R",
        "time": "1700000100.9",
        "type": "margin",
        "subtype": "",
        "aclass": "currency",
        "asset": "ZEUR",
        "amount": "1.2500",
        "fee": "0.0100",
        "balance": "8.0000",
    }
    row.update(overrides)
    return row


def _payload(
    ledger: dict[object, object], count: object, error: object = None
) -> dict[str, object]:
    """Return one Ledgers envelope."""
    body: dict[str, object] = {"result": {"ledger": ledger, "count": count}}
    if error is not None:
        body["error"] = error
    return body


def _entry(
    ledger_id: str,
    second: int,
    *,
    amount: str = "1.2500",
    fraction: str = "",
) -> KrakenLedgerEntry:
    """Return one parsed entry at an exact or fractional unix second."""
    return KrakenLedgerEntry(
        venue_ledger_id=ledger_id,
        refid="",
        ledger_time=f"{second}{fraction}",
        ledger_second=second,
        ledger_type="margin",
        subtype="",
        aclass="currency",
        asset="ZEUR",
        amount=amount,
        fee="0.0000",
        balance="8.0000",
    )


def _request(
    budget: int, page_size: int, cost: int = KRAKEN_LEDGER_CALL_COST
) -> LedgerCollectRequest:
    """Return a frozen window with an explicit counter budget."""
    return LedgerCollectRequest(
        start=_START,
        end=_END,
        budget_points=budget,
        call_cost=cost,
        page_size=page_size,
    )


def test_parse_ledgers_preserves_venue_text_and_floors_time() -> None:
    """Keep venue decimal text and floor the ledger second.

    Given string amounts, a fractional time, an empty refid, and a negative amount,
    When the Ledgers envelope is parsed,
    Then the original strings are retained and the second is the floor of time.
    """
    page = parse_ledgers_payload(
        _payload(
            {
                "L1": _row(refid="", amount="-1.2500"),
                "L2": _row(time=1700000100.5, amount=5, subtype="rollover"),
            },
            2,
        )
    )
    assert page.count == 2
    first, second = page.entries
    assert first.venue_ledger_id == "L1"
    assert first.refid == ""
    assert first.amount == "-1.2500"
    assert first.ledger_time == "1700000100.9"
    assert first.ledger_second == 1700000100
    assert second.amount == "5"
    assert second.ledger_time == "1700000100.5"
    assert second.subtype == "rollover"


def test_parse_ledgers_accepts_a_missing_or_empty_error_list() -> None:
    """Treat a missing or empty Kraken error list as success.

    Given one envelope with no error key and one whose error is null,
    When each envelope is parsed,
    Then both return the reported count.
    """
    missing = parse_ledgers_payload(_payload({}, 0))
    explicit_null = parse_ledgers_payload(_payload({}, 0, error=None))
    assert missing.count == 0
    assert explicit_null.count == 0


def test_parse_ledgers_rejects_malformed_envelopes() -> None:
    """Reject envelopes that are not a faithful Ledgers page.

    Given malformed bodies, ids, counts, and rows,
    When each payload is parsed,
    Then parsing raises ValueError and does not invent a posting.
    """
    payloads: tuple[object, ...] = (
        "nope",
        {"error": "bad"},
        {"error": [""], "result": {}},
        {"error": ["EGeneral:Invalid arguments"]},
        {"error": [], "result": []},
        {"error": [], "result": {"ledger": [], "count": 0}},
        {"error": [], "result": {"ledger": {"": _row()}, "count": 1}},
        {"error": [], "result": {"ledger": {1: _row()}, "count": 1}},
        {"error": [], "result": {"ledger": {}, "count": True}},
        {"error": [], "result": {"ledger": {}, "count": -1}},
        {"error": [], "result": {"ledger": {}, "count": "1"}},
        {"error": [], "result": {"ledger": {"L": "x"}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(type="")}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(type=1)}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(amount=True)}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(amount=None)}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(amount="abc")}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(amount="Infinity")}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(time=float("nan"))}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(time=float("inf"))}, "count": 1}},
        {"error": [], "result": {"ledger": {"L": _row(time="-1")}, "count": 1}},
    )
    for payload in payloads:
        with pytest.raises(ValueError):
            parse_ledgers_payload(payload)


def test_parse_ledgers_reports_missing_permission_from_the_error_list() -> None:
    """A permission error in the envelope is not a retryable parse failure.

    Given an envelope whose error list names invalid permissions,
    When the envelope is parsed,
    Then KrakenLedgerPermissionMissingError is raised.
    """
    with pytest.raises(KrakenLedgerPermissionMissingError, match="Invalid permissions"):
        parse_ledgers_payload({"error": ["EAPI:Invalid permissions"], "result": {}})


def test_permission_detection_accepts_the_exception_class_and_message() -> None:
    """Detect a missing ledger permission from the type or the text.

    Given a PermissionDenied subclass, a permission message, and an unrelated error,
    When each error is classified,
    Then only the permission cases match, including every documented marker.
    """

    class WrappedError(ccxt.PermissionDenied):
        pass

    assert is_kraken_ledger_permission_error(WrappedError("nope"))
    assert is_kraken_ledger_permission_error(RuntimeError("Permission denied"))
    assert not is_kraken_ledger_permission_error(RuntimeError("nope"))
    assert is_permission_message("EAPI:Invalid permissions")
    assert is_permission_message("Invalid permissions")
    assert is_permission_message("Permission denied")
    assert not is_permission_message("EGeneral:Invalid arguments")


def test_trade_balance_text_is_stable_and_required() -> None:
    """Keep the seven TradeBalance evidence fields as stable JSON.

    Given a complete TradeBalance envelope,
    When it is parsed and encoded,
    Then every field is retained in sorted-key JSON and a missing field is rejected.
    """
    balance = parse_trade_balance_payload(
        {
            "error": [],
            "result": {"eb": "1", "tb": "2", "m": "3", "n": "4", "c": "5", "v": "6", "ml": "7"},
        }
    )
    assert (
        trade_balance_text(balance)
        == '{"c":"5","eb":"1","m":"3","ml":"7","n":"4","tb":"2","v":"6"}'
    )
    with pytest.raises(KrakenLedgerPermissionMissingError):
        parse_trade_balance_payload({"error": ["Permission denied"], "result": {}})
    with pytest.raises(ValueError):
        parse_trade_balance_payload({"error": [], "result": {"eb": "1"}})


def test_trade_balance_without_open_margin_omits_margin_level() -> None:
    """Accept a TradeBalance envelope that carries no margin level.

    Given the envelope Kraken returns for an account with no open margin position,
    which omits ``ml``,
    When it is parsed and encoded,
    Then ``ml`` is None, the JSON evidence records it as null, and a present but
    malformed ``ml`` is still rejected.
    """
    balance = parse_trade_balance_payload(
        {
            "error": [],
            "result": {"eb": "1", "tb": "2", "m": "0", "n": "0", "c": "0", "v": "0"},
        }
    )
    assert balance.ml is None
    assert balance.cl is None
    assert (
        trade_balance_text(balance)
        == '{"c":"0","eb":"1","m":"0","ml":null,"n":"0","tb":"2","v":"0"}'
    )
    with pytest.raises(ValueError, match="field ml is invalid"):
        parse_trade_balance_payload(
            {
                "error": [],
                "result": {"eb": "1", "tb": "2", "m": "0", "n": "0", "c": "0", "v": "0", "ml": "x"},
            }
        )


@pytest.mark.parametrize("liability", ["0", "0.0000", "2962.6955", "0.000000000001"])
def test_unified_credit_liability_round_trips_exactly(liability: str) -> None:
    """Keep the original amount of credit and Flexline borrowing.

    Given a unified account reporting a credit liability,
    When the evidence is encoded and read again,
    Then even an explicit zero retains its original decimal places.
    """
    result = {"eb": "1", "tb": "2", "m": "0", "n": "0", "c": "0", "v": "0", "cl": liability}
    balance = parse_trade_balance_payload({"error": [], "result": result})
    assert balance.cl == liability
    encoded = trade_balance_text(balance)
    assert encoded == (
        '{"c":"0","cl":"' + liability + '","eb":"1","m":"0","ml":null,"n":"0","tb":"2","v":"0"}'
    )
    assert parse_trade_balance_payload({"error": [], "result": json.loads(encoded)}) == balance


@pytest.mark.parametrize(
    "liability", [None, False, 0, 0.0, "", "0 ", "0.", ".0", "-1", "-0", "+0", "1e-5", "NaN", "０"]
)
def test_invalid_credit_liability_is_not_missing(liability: object) -> None:
    """Reject an invalid credit liability even when it resembles zero.

    Given an explicit cl field outside Kraken's unsigned decimal string format,
    When the response is parsed,
    Then the invalid value prevents use of the whole summary.
    """
    result = {"eb": "1", "tb": "2", "m": "0", "n": "0", "c": "0", "v": "0", "cl": liability}
    with pytest.raises(ValueError, match="field cl is invalid"):
        parse_trade_balance_payload({"error": [], "result": result})


def test_ledger_unix_second_requires_an_aware_timestamp() -> None:
    """Floor an aware timestamp and reject a naive one.

    Given one UTC instant with a fractional second and one naive datetime,
    When each is converted to a ledger second,
    Then the aware value floors and the naive value raises ValueError.
    """
    instant = datetime(2026, 11, 23, 18, 0, 0, 900000, tzinfo=UTC)
    assert ledger_unix_second(instant) == int(instant.timestamp())
    with pytest.raises(ValueError, match="timezone-aware"):
        ledger_unix_second(datetime(2026, 11, 23, 18, 0, 0))


def test_entry_window_is_inclusive_of_the_boundary_second() -> None:
    """Include the start second and exclude the second after end.

    Given entries at the start, inside the end second, and just outside,
    When each entry is tested against the frozen window,
    Then only the boundary second and its fraction are inside.
    """
    assert entry_in_window(_entry("A", _START, fraction=".0"), _START, _END)
    assert entry_in_window(_entry("B", _END, fraction=".9"), _START, _END)
    assert not entry_in_window(_entry("C", _START - 1, fraction=".9"), _START, _END)
    assert not entry_in_window(_entry("D", _END + 1), _START, _END)


@pytest.mark.parametrize(
    ("seen", "reported", "exhausted", "unfaithful", "expected"),
    [
        (0, None, True, False, "ledger_backlog"),
        (1, None, True, True, "ledger_cursor_gap"),
        (1, None, False, True, "ledger_cursor_gap"),
        (1, 3, True, False, "ledger_backlog"),
        (1, 3, True, True, "ledger_cursor_gap"),
        (2, 2, False, True, "ledger_cursor_gap"),
        (1, 2, False, False, "ledger_cursor_gap"),
        (2, 2, False, False, "ok"),
        (3, 2, False, False, "ok"),
        (3, 2, True, False, "ledger_backlog"),
        (1, 2, False, True, "ledger_cursor_gap"),
    ],
)
def test_classify_ledger_window_distinguishes_gap_and_backlog(
    seen: int,
    reported: int | None,
    exhausted: bool,
    unfaithful: bool,
    expected: str,
) -> None:
    """Separate a short finished walk from a budget stop.

    Given unique ids, Kraken's latest exact count, and whether the walk stopped early,
    When the window is classified,
    Then unfaithful rows always produce a gap, a faithful budget stop or missing exact
        count is backlog, seeing at least count on a finished walk is ok, and fewer
        rows than count is a gap.
    """
    assert classify_ledger_window(seen, reported, exhausted, unfaithful) == expected


@pytest.mark.asyncio
async def test_collect_pages_under_a_fixed_end_until_the_count_is_met() -> None:
    """Page with ofs until a short page reconciles to Kraken's count.

    Given two pages under one frozen end whose combined ids equal count,
    When the collector walks the window,
    Then the second request continues at the first page length and the cursor overlaps
        the newest second.
    """
    pages = [
        KrakenLedgerPage(entries=(_entry("A", _START), _entry("B", _END)), count=3),
        KrakenLedgerPage(entries=(_entry("C", _END),), count=3),
    ]
    calls: list[LedgerPageQuery] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query)
        return pages.pop(0)

    outcome = await collect_ledger_window(_request(budget=6, page_size=2), fetch)
    assert [call.offset for call in calls] == [0, 2]
    assert {call.end for call in calls} == {_END}
    assert outcome.status == "ok"
    assert outcome.reported_count == 3
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A", "B", "C"]
    assert outcome.cursor_second == _END
    assert outcome.cursor_ids == ("B", "C")
    assert outcome.calls == 2


@pytest.mark.asyncio
async def test_collect_same_second_pages_advance_by_offset_and_keep_all_cursor_ids() -> None:
    """Rows sharing one second are paginated by ofs rather than moving time.

    Given two pages at the same ledger second,
    When both are collected with page size one,
    Then offsets zero and one are used and the success cursor retains both ids.
    """
    pages = [
        KrakenLedgerPage(entries=(_entry("A", _END),), count=2),
        KrakenLedgerPage(entries=(_entry("B", _END),), count=2),
        KrakenLedgerPage(entries=(), count=2),
    ]
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return pages.pop(0)

    outcome = await collect_ledger_window(_request(budget=6, page_size=1), fetch)
    assert calls == [0, 1, 2]
    assert outcome.status == "ok"
    assert outcome.cursor_second == _END
    assert outcome.cursor_ids == ("A", "B")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("resumed_second", "expected_ids"),
    [(_START, ("A", "B")), (_END, ("A", "B", "C", "D"))],
)
async def test_collect_resume_reconciles_prior_and_current_pages(
    resumed_second: int, expected_ids: tuple[str, ...]
) -> None:
    """A resumed collector starts at its persisted offset and cumulative count.

    Given a two-row first pass and a persisted newest-second cursor candidate,
    When the final nonempty page arrives with older rows or rows in the newest second,
    Then the window succeeds with four rows and the cursor retains every id in the newest second.

    Args:
        resumed_second: Timestamp of the resumed page entries.
        expected_ids: Sorted IDs retained at the confirmed cursor second.
    """
    first = await collect_ledger_window(
        _request(budget=2, page_size=2),
        _pages(KrakenLedgerPage(entries=(_entry("A", _END), _entry("B", _END)), count=4)),
    )
    resumed = LedgerCollectRequest(
        start=_START,
        end=_END,
        budget_points=4,
        call_cost=2,
        page_size=2,
        offset=first.next_ofs,
        expected_count=first.expected_count,
        received_count=first.received_count,
        window_cursor_second=first.window_cursor_second,
        window_cursor_ids=first.window_cursor_ids,
    )
    pages = [
        KrakenLedgerPage(
            entries=(_entry("C", resumed_second), _entry("D", resumed_second)), count=4
        ),
        KrakenLedgerPage(entries=(), count=4),
    ]
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return pages.pop(0)

    second = await collect_ledger_window(resumed, fetch)
    assert first.status == "ledger_backlog"
    assert calls == [2, 4]
    assert second.status == "ok"
    assert second.received_count == 4
    assert second.cursor_second == _END
    assert second.cursor_ids == expected_ids


@pytest.mark.asyncio
async def test_collect_overlap_includes_the_cursor_second() -> None:
    """The next window starts on the previous cursor second.

    Given a reconciled window whose newest second is the following start,
    When that second is fetched again with a newer posting,
    Then both the overlapped id and the new id are in the window.
    """
    first = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(_entry("OLD", _END),), count=1)),
    )
    assert first.cursor_second == _END
    second_request = LedgerCollectRequest(
        start=first.cursor_second,
        end=_END + 10,
        budget_points=2,
        call_cost=2,
        page_size=50,
    )
    second = await collect_ledger_window(
        second_request,
        _pages(
            KrakenLedgerPage(
                entries=(_entry("OLD", _END), _entry("NEW", _END + 10)),
                count=2,
            )
        ),
    )
    assert second.status == "ok"
    assert {entry.venue_ledger_id for entry in second.entries} == {"OLD", "NEW"}


@pytest.mark.asyncio
async def test_collect_count_mismatch_after_a_finished_walk_is_a_gap() -> None:
    """A finished walk that disagrees with count does not advance.

    Given a short page whose unique ids are fewer than Kraken's count,
    When the collector finishes that page,
    Then the status is ledger_cursor_gap and no success cursor is set.
    """
    outcome = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(_entry("A", _END),), count=2)),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.cursor_second is None
    assert outcome.reported_count == 2
    assert outcome.calls == 1


@pytest.mark.asyncio
async def test_collect_count_change_does_not_absorb_the_disagreeing_page() -> None:
    """A count that moves mid-walk restarts the window as a gap.

    Given a second page whose count differs from the first page,
    When the collector sees that page,
    Then the new ids are ignored, status is ledger_cursor_gap, and next_ofs resets to zero.
    """
    pages = [
        KrakenLedgerPage(entries=(_entry("A", _START), _entry("B", _END)), count=4),
        KrakenLedgerPage(entries=(_entry("C", _END), _entry("D", _END)), count=5),
    ]
    outcome = await collect_ledger_window(_request(budget=6, page_size=2), _pages(*pages))
    assert outcome.status == "ledger_cursor_gap"
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A", "B"]
    assert outcome.reported_count == 4
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.expected_count is None


@pytest.mark.asyncio
async def test_collect_resume_with_count_change_restarts_instead_of_ok() -> None:
    """A count that moves between two passes must restart from offset zero.

    Given a resumed pass starting at offset two with expected_count four, and a
        short page reporting count five because a new row shifted earlier offsets,
    When the collector reads the resumed page,
    Then it returns ledger_cursor_gap and resets offset, count, and received_count.
    """
    resumed = LedgerCollectRequest(
        start=_START,
        end=_END,
        budget_points=4,
        call_cost=2,
        page_size=2,
        offset=2,
        expected_count=4,
        received_count=2,
        window_cursor_second=_END,
        window_cursor_ids=("A",),
    )
    page = KrakenLedgerPage(entries=(_entry("B", _START),), count=5)
    outcome = await collect_ledger_window(resumed, _pages(page))
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.expected_count is None
    assert outcome.entries == ()


@pytest.mark.asyncio
async def test_collect_stops_on_permission_without_another_call() -> None:
    """A missing ledger permission consumes one call and stops.

    Given a fetcher that denies the first page,
    When the collector requests the window,
    Then it records ledger_permission_missing and does not ask for another page.
    """
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        raise KrakenLedgerPermissionMissingError("EAPI:Invalid permissions")

    outcome = await collect_ledger_window(_request(budget=6, page_size=50), fetch)
    assert calls == [0]
    assert outcome.status == "ledger_permission_missing"
    assert outcome.calls == 1
    assert outcome.points_used == KRAKEN_LEDGER_CALL_COST
    assert outcome.entries == ()


@pytest.mark.asyncio
async def test_collect_timeout_consumes_budget_and_stops_without_a_retry() -> None:
    """A timed-out page spends its call cost and ends the current pass.

    Given one successful full page followed by a timeout,
    When the collector stops,
    Then two calls and four points are recorded with resume progress after page one.
    """
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        if len(calls) == 2:
            raise TimeoutError("late response")
        return KrakenLedgerPage(entries=(_entry("A", _END), _entry("B", _END)), count=4)

    outcome = await collect_ledger_window(_request(budget=6, page_size=2), fetch)
    assert calls == [0, 2]
    assert outcome.status == "ledger_backlog"
    assert outcome.points_used == 4
    assert outcome.calls == 2
    assert outcome.next_ofs == 2
    assert outcome.expected_count == 4
    assert outcome.received_count == 2


@pytest.mark.asyncio
async def test_collect_pause_preserves_progress_without_charging_the_paused_page() -> None:
    """A paused offset fetch leaves the accepted page available for resume.

    Given a full first page and a second page that cannot start while trading uses the client,
    When the collector encounters the pause,
    Then it retains the first receipt and charges only the first call.
    """
    first_page = KrakenLedgerPage(entries=(_entry("A", _END), _entry("B", _END)), count=4)
    attempts: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        attempts.append(query.offset)
        if query.offset:
            raise KrakenLedgerReadPausedError("private reads are busy")
        return first_page

    outcome = await collect_ledger_window(_request(budget=6, page_size=2), fetch)

    assert attempts == [0, 2]
    assert outcome.status == "ledger_backlog"
    assert outcome.calls == 1
    assert outcome.points_used == KRAKEN_LEDGER_CALL_COST
    assert outcome.next_ofs == outcome.received_count == 2
    assert outcome.expected_count == 4
    assert outcome.cursor_second is None
    assert outcome.window_cursor_ids == ("A", "B")
    assert len(outcome.pages) == 1
    assert outcome.pages[0].page == first_page


@pytest.mark.asyncio
async def test_collect_budget_stops_as_backlog_before_count_is_reached() -> None:
    """The counter budget stops paging and leaves the cursor unadvanced.

    Given a full page whose count still needs another page and a budget for one call,
    When the collector spends that call,
    Then the status is ledger_backlog and no further page is requested.
    """
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return KrakenLedgerPage(entries=(_entry("A", _START), _entry("B", _END)), count=4)

    outcome = await collect_ledger_window(_request(budget=2, page_size=2), fetch)
    assert calls == [0]
    assert outcome.status == "ledger_backlog"
    assert outcome.cursor_second is None
    assert outcome.points_used == 2


@pytest.mark.asyncio
async def test_collect_zero_budget_makes_no_call() -> None:
    """A budget below one Ledgers call records backlog without a request.

    Given a positive window and zero remaining counter points,
    When the collector runs,
    Then it makes no call and reports ledger_backlog.
    """

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        raise AssertionError(query.offset)

    outcome = await collect_ledger_window(_request(budget=0, page_size=50), fetch)
    assert outcome.status == "ledger_backlog"
    assert outcome.calls == 0
    assert outcome.reported_count is None


@pytest.mark.asyncio
async def test_collect_rejects_a_non_positive_call_cost() -> None:
    """A non-positive call cost would loop without spending budget.

    Given a collector request whose call cost is zero,
    When collection starts,
    Then ValueError is raised before any page request.
    """
    with pytest.raises(ValueError, match="call cost"):
        await collect_ledger_window(_request(budget=2, page_size=50, cost=0), _pages())


@pytest.mark.asyncio
async def test_collect_identical_duplicate_stays_faithful() -> None:
    """An identical repeated id counts once.

    Given one page that repeats the same posting and reports that single id,
    When the page is absorbed,
    Then the window reconciles and keeps one row.
    """
    entry = _entry("A", _END)
    outcome = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(entry, entry), count=1)),
    )
    assert outcome.status == "ok"
    assert outcome.entries == (entry,)


@pytest.mark.asyncio
async def test_collect_conflicting_duplicate_or_outside_row_is_a_gap() -> None:
    """A contradictory or out-of-window row makes the page unfaithful.

    Given a repeated id with a different amount and a row before the window,
    When each page is collected,
    Then both results are ledger_cursor_gap.
    """
    conflicted = _entry("A", _END, amount="9")
    original = _entry("A", _END)
    conflict = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(original, conflicted), count=1)),
    )
    outside = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(_entry("B", _START - 5),), count=1)),
    )
    assert conflict.status == "ledger_cursor_gap"
    assert outside.status == "ledger_cursor_gap"
    assert outside.entries == ()


@pytest.mark.asyncio
async def test_collect_empty_reconciled_window_advances_to_end() -> None:
    """An empty count advances the cursor to the frozen end.

    Given a page with no rows and a count of zero,
    When the collector finishes,
    Then the status is ok and the cursor second is the window end.
    """
    outcome = await collect_ledger_window(
        _request(budget=2, page_size=50),
        _pages(KrakenLedgerPage(entries=(), count=0)),
    )
    assert outcome.status == "ok"
    assert outcome.cursor_second == _END
    assert outcome.cursor_ids == ()
    assert cursor_after_success((), _END) == (_END, ())


@pytest.mark.asyncio
async def test_collect_full_page_that_meets_stale_count_keeps_paging() -> None:
    """A full page keeps paging even when unique ids already meet a stale count.

    Given a full first page reporting count two while a third row lives on the next page,
    When the collector walks the window,
    Then it requests offset two, absorbs the extra row, and finishes ok on the short page.
    """
    calls: list[int] = []
    pages = [
        KrakenLedgerPage(entries=(_entry("A", _END), _entry("B", _END)), count=2),
        KrakenLedgerPage(entries=(_entry("C", _END),), count=2),
    ]

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return pages.pop(0)

    outcome = await collect_ledger_window(_request(budget=6, page_size=2), fetch)
    assert calls == [0, 2]
    assert outcome.status == "ok"
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A", "B", "C"]


def _pages(
    *pages: KrakenLedgerPage,
) -> Callable[[LedgerPageQuery], Awaitable[KrakenLedgerPage]]:
    """Return a fetcher that yields the given pages in order."""
    remaining = list(pages)

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        del query
        return remaining.pop(0)

    return fetch


def test_unrecognized_ledger_type_is_retained_as_evidence() -> None:
    """Observation preserves types that a future evaluator may not understand.

    Given an unknown type and subtype with exact venue decimal strings,
    When the ledger envelope is parsed,
    Then both fields survive without inventing a balance verdict.
    """
    page = parse_ledgers_payload(
        _payload({"L": _row(type="future_type", subtype="future_subtype")}, 1)
    )
    assert page.entries[0].ledger_type == "future_type"
    assert page.entries[0].subtype == "future_subtype"


@pytest.mark.asyncio
async def test_collect_placeholder_full_page_then_short_page_reconciles_exact_count() -> None:
    """Accept Kraken's full-page placeholder and store only the exact terminal count.

    Given a full page carrying the placeholder count followed by a short page with
        the exact count three,
    When the collector walks the window in one pass,
    Then it returns ok, persists three as reported_count and expected_count, and
        advances the overlap cursor to the newest second.
    """
    calls: list[int] = []
    pages = [
        KrakenLedgerPage(
            entries=(_entry("A", _START), _entry("B", _END)),
            count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
        ),
        KrakenLedgerPage(entries=(_entry("C", _END),), count=3),
    ]

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return pages.pop(0)

    outcome = await collect_ledger_window(_request(budget=6, page_size=2), fetch)
    assert calls == [0, 2]
    assert outcome.status == "ok"
    assert outcome.reported_count == 3
    assert outcome.expected_count == 3
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A", "B", "C"]
    assert outcome.cursor_second == _END
    assert outcome.cursor_ids == ("B", "C")


@pytest.mark.asyncio
async def test_collect_placeholder_budget_stop_and_resume_fail_closed() -> None:
    """Do not resume across passes when only placeholder counts were seen.

    Given a budgeted first pass that sees only a full placeholder page, or a
        resumed pass at a positive offset with expected_count None or legacy
        250000 after a late older-timestamp posting shifts a duplicate row onto
        the resumed page,
    When collection runs,
    Then the budget-stopped first pass returns ledger_backlog reset to offset
        zero (preserving observed entries without cursor progress), and any
        resumed pass without an exact expected_count fails closed as
        ledger_cursor_gap before calling fetch_page.
    """
    first = await collect_ledger_window(
        _request(budget=2, page_size=2),
        _pages(
            KrakenLedgerPage(
                entries=(_entry("A", _END), _entry("B", _END)),
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            )
        ),
    )
    assert first.status == "ledger_backlog"
    assert first.reported_count is None
    assert first.expected_count is None
    assert first.next_ofs == 0
    assert first.received_count == 0
    assert first.window_cursor_second is None
    assert first.window_cursor_ids == ()
    assert [entry.venue_ledger_id for entry in first.entries] == ["A", "B"]

    async def fail_if_called(query: LedgerPageQuery) -> KrakenLedgerPage:
        raise AssertionError(f"unexpected resumed fetch at offset {query.offset}")

    for expected_count in (None, KRAKEN_LEDGER_PLACEHOLDER_COUNT):
        resumed = LedgerCollectRequest(
            start=_START,
            end=_END,
            budget_points=4,
            call_cost=2,
            page_size=2,
            offset=2,
            expected_count=expected_count,
            received_count=2,
            window_cursor_second=_END,
            window_cursor_ids=("A", "B"),
        )
        outcome = await collect_ledger_window(resumed, fail_if_called)
        assert outcome.status == "ledger_cursor_gap"
        assert outcome.calls == 0
        assert outcome.points_used == 0
        assert outcome.reported_count is None
        assert outcome.expected_count is None
        assert outcome.next_ofs == 0
        assert outcome.received_count == 0
        assert outcome.window_cursor_second is None
        assert outcome.window_cursor_ids == ()
        assert outcome.cursor_second is None


@pytest.mark.asyncio
@pytest.mark.parametrize("total_entries", [50, 100])
async def test_collect_placeholder_exact_multiple_ends_on_empty_page(
    total_entries: int,
) -> None:
    """Reconcile exact multiples of Kraken's 50-row page size on the empty tail page.

    Given a window with exactly 50 or 100 entries where every full page carries the
        placeholder count and the empty tail page carries count equal to offset,
    When the collector walks the window with page size 50,
    Then it fetches through the empty page and succeeds with the exact count.
    """
    entries = tuple(_entry(f"L{index:03d}", _END) for index in range(total_entries))
    pages = [
        KrakenLedgerPage(
            entries=entries[offset : offset + KRAKEN_LEDGER_PAGE_SIZE],
            count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
        )
        for offset in range(0, total_entries, KRAKEN_LEDGER_PAGE_SIZE)
    ]
    pages.append(KrakenLedgerPage(entries=(), count=total_entries))
    calls: list[int] = []

    async def fetch(query: LedgerPageQuery) -> KrakenLedgerPage:
        calls.append(query.offset)
        return pages.pop(0)

    outcome = await collect_ledger_window(
        _request(budget=6, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        fetch,
    )
    expected_calls = list(range(0, total_entries + 1, KRAKEN_LEDGER_PAGE_SIZE))
    assert calls == expected_calls
    assert outcome.status == "ok"
    assert outcome.reported_count == total_entries
    assert outcome.expected_count == total_entries
    assert outcome.received_count == total_entries
    assert outcome.cursor_second == _END
    assert outcome.cursor_ids == tuple(f"L{index:03d}" for index in range(total_entries))


@pytest.mark.asyncio
async def test_collect_placeholder_exact_multiple_with_shifted_empty_count_is_a_gap() -> None:
    """Fail closed when the empty tail page reports more rows than were collected.

    Given 50 entries on a placeholder full page followed by an empty page reporting
        exact count 51,
    When the collector finishes the empty page,
    Then it returns ledger_cursor_gap with reported_count 51 and resets progress.
    """
    full_page = tuple(_entry(f"L{index:03d}", _END) for index in range(KRAKEN_LEDGER_PAGE_SIZE))
    outcome = await collect_ledger_window(
        _request(budget=6, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        _pages(
            KrakenLedgerPage(entries=full_page, count=KRAKEN_LEDGER_PLACEHOLDER_COUNT),
            KrakenLedgerPage(entries=(), count=KRAKEN_LEDGER_PAGE_SIZE + 1),
        ),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.reported_count == KRAKEN_LEDGER_PAGE_SIZE + 1
    assert outcome.expected_count is None
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.cursor_second is None


@pytest.mark.asyncio
@pytest.mark.parametrize("tail_entries", [(), (_entry("C", _END),)])
async def test_collect_placeholder_on_short_or_empty_page_fails_closed(
    tail_entries: tuple[KrakenLedgerEntry, ...],
) -> None:
    """Refuse to certify a window when a short or empty page carries the placeholder.

    Given a full placeholder page followed by an empty or short terminal page that
        also returns the placeholder count,
    When the collector reads the terminal page,
    Then it returns ledger_cursor_gap without absorbing the tail page or storing
        the placeholder in reported_count or expected_count.
    """
    outcome = await collect_ledger_window(
        _request(budget=6, page_size=2),
        _pages(
            KrakenLedgerPage(
                entries=(_entry("A", _START), _entry("B", _END)),
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
            KrakenLedgerPage(entries=tail_entries, count=KRAKEN_LEDGER_PLACEHOLDER_COUNT),
        ),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.reported_count is None
    assert outcome.expected_count is None
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.cursor_second is None
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A", "B"]


@pytest.mark.asyncio
async def test_collect_placeholder_full_page_preserves_prior_exact_count() -> None:
    """Keep an earlier exact count when a subsequent full page emits the placeholder.

    Given a first full page with exact count five and a second full page carrying
        the placeholder count,
    When the short terminal page reports five or shifts to six,
    Then five reconciles ok and six fails closed as ledger_cursor_gap with five
        preserved as reported_count.
    """
    ok_outcome = await collect_ledger_window(
        _request(budget=6, page_size=2),
        _pages(
            KrakenLedgerPage(entries=(_entry("A", _START), _entry("B", _START)), count=5),
            KrakenLedgerPage(
                entries=(_entry("C", _END), _entry("D", _END)),
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
            KrakenLedgerPage(entries=(_entry("E", _END),), count=5),
        ),
    )
    assert ok_outcome.status == "ok"
    assert ok_outcome.reported_count == 5
    assert ok_outcome.expected_count == 5

    gap_outcome = await collect_ledger_window(
        _request(budget=6, page_size=2),
        _pages(
            KrakenLedgerPage(entries=(_entry("A", _START), _entry("B", _START)), count=5),
            KrakenLedgerPage(
                entries=(_entry("C", _END), _entry("D", _END)),
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
            KrakenLedgerPage(entries=(_entry("E", _END),), count=6),
        ),
    )
    assert gap_outcome.status == "ledger_cursor_gap"
    assert gap_outcome.reported_count == 5
    assert gap_outcome.expected_count is None
    assert gap_outcome.next_ofs == 0
    assert gap_outcome.received_count == 0


@pytest.mark.asyncio
async def test_collect_placeholder_full_page_with_unfaithful_row_is_a_gap() -> None:
    """Flag an outside-window row on a placeholder page even without an exact count.

    Given a single budgeted full page carrying the placeholder count and one row
        outside the frozen window,
    When the budget ends before a terminal short page,
    Then the status is ledger_cursor_gap rather than ledger_backlog and no
        placeholder count is stored.
    """
    outcome = await collect_ledger_window(
        _request(budget=2, page_size=2),
        _pages(
            KrakenLedgerPage(
                entries=(_entry("A", _START), _entry("BAD", _START - 1)),
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            )
        ),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.reported_count is None
    assert outcome.expected_count is None
    assert [entry.venue_ledger_id for entry in outcome.entries] == ["A"]


@pytest.mark.asyncio
async def test_collect_resumed_exact_pass_rejects_full_placeholder_page() -> None:
    """Reject a placeholder full page on a resumed pass even with an exact count.

    Given a resumed pass at offset 100 carrying prior exact expected_count 151,
        and a full page returning placeholder count 250000 after a tied-timestamp
        swap could repeat an earlier entry,
    When the collector reads that resumed full page,
    Then it fails closed as ledger_cursor_gap without absorbing the page, keeps
        reported_count at 151, and resets offset and received_count to zero.
    """
    resumed = LedgerCollectRequest(
        start=_START,
        end=_END,
        budget_points=6,
        call_cost=KRAKEN_LEDGER_CALL_COST,
        page_size=KRAKEN_LEDGER_PAGE_SIZE,
        offset=100,
        expected_count=151,
        received_count=100,
        window_cursor_second=_END,
        window_cursor_ids=("A100",),
    )
    full_page = tuple(_entry(f"R{index:03d}", _END) for index in range(KRAKEN_LEDGER_PAGE_SIZE))
    outcome = await collect_ledger_window(
        resumed,
        _pages(
            KrakenLedgerPage(entries=full_page, count=KRAKEN_LEDGER_PLACEHOLDER_COUNT),
            KrakenLedgerPage(entries=(_entry("TAIL", _END),), count=151),
        ),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.calls == 1
    assert outcome.reported_count == 151
    assert outcome.expected_count is None
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.entries == ()
    assert outcome.cursor_second is None


@pytest.mark.asyncio
async def test_collect_margin_observer_budget_drains_99_and_backlogs_100() -> None:
    """Document the five-point observer budget bound for placeholder windows.

    Given the remaining five API-counter points after a one-point TradeBalance
        read (allowing two 50-row Ledgers calls per pass),
    When a stable placeholder window contains 99 entries versus 100 entries,
    Then 99 drains ok in one pass while 100 stops as ledger_backlog reset to
        offset zero because the empty third page exceeds the pass budget.
    """
    remaining_budget = KRAKEN_LEDGER_PASS_BUDGET_POINTS - KRAKEN_TRADE_BALANCE_CALL_COST
    entries_99 = tuple(_entry(f"N{index:03d}", _END) for index in range(99))
    ok_outcome = await collect_ledger_window(
        _request(budget=remaining_budget, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        _pages(
            KrakenLedgerPage(
                entries=entries_99[:KRAKEN_LEDGER_PAGE_SIZE],
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
            KrakenLedgerPage(entries=entries_99[KRAKEN_LEDGER_PAGE_SIZE:], count=99),
        ),
    )
    assert ok_outcome.status == "ok"
    assert ok_outcome.calls == 2
    assert ok_outcome.reported_count == 99
    assert ok_outcome.expected_count == 99
    assert ok_outcome.received_count == 99

    entries_100 = tuple(_entry(f"H{index:03d}", _END) for index in range(100))
    backlog_outcome = await collect_ledger_window(
        _request(budget=remaining_budget, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        _pages(
            KrakenLedgerPage(
                entries=entries_100[:KRAKEN_LEDGER_PAGE_SIZE],
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
            KrakenLedgerPage(
                entries=entries_100[KRAKEN_LEDGER_PAGE_SIZE:],
                count=KRAKEN_LEDGER_PLACEHOLDER_COUNT,
            ),
        ),
    )
    assert backlog_outcome.status == "ledger_backlog"
    assert backlog_outcome.calls == 2
    assert backlog_outcome.reported_count is None
    assert backlog_outcome.expected_count is None
    assert backlog_outcome.next_ofs == 0
    assert backlog_outcome.received_count == 0
    assert backlog_outcome.cursor_second is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "counts",
    [
        (101, KRAKEN_LEDGER_PLACEHOLDER_COUNT),
        (KRAKEN_LEDGER_PLACEHOLDER_COUNT, 101),
    ],
)
async def test_collect_mixed_fresh_full_pages_reset_backlog_progress(
    counts: tuple[int, int],
) -> None:
    """Reset resume progress on backlog when a fresh pass mixes exact and placeholder counts.

    Given a fresh five-point observer pass fetching two full 50-row pages whose
        counts mix exact 101 and placeholder 250000 in either order,
    When the pass budget stops before the terminal page,
    Then the status is ledger_backlog with expected_count None and offset,
        received_count, and window cursor reset to zero/None so no scalar resume
        can miss a tied-timestamp swap on the next pass.
    """
    remaining_budget = KRAKEN_LEDGER_PASS_BUDGET_POINTS - KRAKEN_TRADE_BALANCE_CALL_COST
    entries = tuple(_entry(f"M{index:03d}", _END) for index in range(100))
    outcome = await collect_ledger_window(
        _request(budget=remaining_budget, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        _pages(
            KrakenLedgerPage(entries=entries[:KRAKEN_LEDGER_PAGE_SIZE], count=counts[0]),
            KrakenLedgerPage(entries=entries[KRAKEN_LEDGER_PAGE_SIZE:], count=counts[1]),
        ),
    )
    assert outcome.status == "ledger_backlog"
    assert outcome.calls == 2
    assert outcome.reported_count == 101
    assert outcome.expected_count is None
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.window_cursor_second is None
    assert outcome.window_cursor_ids == ()
    assert outcome.cursor_second is None
    assert len(outcome.entries) == 100


@pytest.mark.asyncio
async def test_collect_placeholder_single_pass_catches_late_insert_duplicate() -> None:
    """Detect a late older-timestamp insert within a single placeholder walk.

    Given a single pass whose first full page returns 50 rows with placeholder
        count and whose second short page repeats the 50th row with exact count
        51 because an older posting shifted earlier offsets,
    When the collector finishes the short page,
    Then unique deduplication yields 50 against count 51 and returns
        ledger_cursor_gap without advancing the cursor.
    """
    full_page = tuple(_entry(f"L{index:03d}", _END) for index in range(KRAKEN_LEDGER_PAGE_SIZE))
    outcome = await collect_ledger_window(
        _request(budget=6, page_size=KRAKEN_LEDGER_PAGE_SIZE),
        _pages(
            KrakenLedgerPage(entries=full_page, count=KRAKEN_LEDGER_PLACEHOLDER_COUNT),
            KrakenLedgerPage(entries=(full_page[-1],), count=KRAKEN_LEDGER_PAGE_SIZE + 1),
        ),
    )
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.reported_count == KRAKEN_LEDGER_PAGE_SIZE + 1
    assert outcome.expected_count is None
    assert outcome.next_ofs == 0
    assert outcome.received_count == 0
    assert outcome.cursor_second is None
