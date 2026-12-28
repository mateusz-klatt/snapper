"""Verify native Kraken ledger walks under a fixed per-pass budget."""

from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import replace

import pytest

from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerEntry
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerReadPausedError
from snapper.infrastructure.exchanges.kraken_ledger import LedgerPassStatus
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerCollectRequest
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerPageQuery
from snapper.infrastructure.exchanges.kraken_ledger import collect_native_ledger_window

_REQUEST = NativeLedgerCollectRequest(100, 200, 6, 2)
_FIRST = KrakenLedgerEntry(
    "L1", "T1", "100.001", 100, "trade", "", "currency", "ZEUR", "4", "0", "4"
)
_LAST = replace(_FIRST, venue_ledger_id="L2", ledger_time="200.00", ledger_second=200)
_FIRST_PAGE = KrakenLedgerCursorPage((_FIRST,), " next+/= ")
_RECEIVED_CURSOR = " next+/= "


def _reader(
    *responses: KrakenLedgerCursorPage | Exception,
) -> tuple[
    list[NativeLedgerPageQuery],
    Callable[[NativeLedgerPageQuery], Awaitable[KrakenLedgerCursorPage]],
]:
    """Record each read and yield the supplied page or exception."""
    queries: list[NativeLedgerPageQuery] = []
    queued = iter(responses)

    async def read(query: NativeLedgerPageQuery) -> KrakenLedgerCursorPage:
        queries.append(query)
        answer = next(queued)
        if isinstance(answer, Exception):
            raise answer
        return answer

    return queries, read


async def test_native_walk_follows_empty_nonterminal_pages_and_keeps_raw_duplicates() -> None:
    """Bound every read identically and finish only when a valid page has no token.

    Given: A short first page, an empty page with a continuation, and a terminal duplicate.
    When: The collector walks all three pages with six budget points.
    Then: Every query keeps the same bounds, the receipt retains the duplicate, and only the
        terminal page closes the walk with two unique entries.
    """
    first = KrakenLedgerCursorPage((_LAST,), _RECEIVED_CURSOR)
    empty = KrakenLedgerCursorPage((), "third")
    terminal = KrakenLedgerCursorPage((_LAST, _FIRST), None)
    queries, read = _reader(first, empty, terminal)

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert queries == [
        NativeLedgerPageQuery(100, 200, None),
        NativeLedgerPageQuery(100, 200, _RECEIVED_CURSOR),
        NativeLedgerPageQuery(100, 200, "third"),
    ]
    assert outcome.status == "ok"
    assert outcome.next_cursor is None
    assert (outcome.calls, outcome.points_used) == (3, 6)
    assert outcome.entries == (_FIRST, _LAST)
    assert [item.query for item in outcome.pages] == queries
    assert [item.page for item in outcome.pages] == [first, empty, terminal]


async def test_native_budget_stop_can_resume_with_the_same_bounds() -> None:
    """Resume a budget-limited walk against the original frozen window.

    Given: Three points for the first pass, a two-point page cost, and a continuation.
    When: The next pass uses the returned token to read an empty terminal page.
    Then: Each pass makes one call, and the resumed query uses the exact token and old bounds.
    """
    first_queries, first_read = _reader(_FIRST_PAGE)
    first = await collect_native_ledger_window(replace(_REQUEST, budget_points=3), first_read)
    queries, read = _reader(KrakenLedgerCursorPage((), None))
    resume = replace(_REQUEST, cursor=first.next_cursor, seen_cursors=frozenset({_RECEIVED_CURSOR}))
    result = await collect_native_ledger_window(resume, read)

    assert first_queries == [NativeLedgerPageQuery(100, 200, None)]
    assert (first.status, first.calls, first.points_used) == ("ledger_backlog", 1, 2)
    assert first.next_cursor == _RECEIVED_CURSOR
    assert first.entries == (_FIRST,)
    assert queries == [NativeLedgerPageQuery(100, 200, _RECEIVED_CURSOR)]
    assert (result.status, result.calls, result.points_used) == ("ok", 1, 2)
    assert result.entries == ()


@pytest.mark.parametrize(
    ("error", "status", "calls", "resumable"),
    [
        (KrakenLedgerReadPausedError, "ledger_backlog", 1, True),
        (TimeoutError, "ledger_backlog", 2, True),
        (KrakenLedgerPermissionMissingError, "ledger_permission_missing", 2, True),
        (ValueError, "ledger_cursor_gap", 2, False),
    ],
)
async def test_native_interruption_retains_accepted_evidence(
    error: type[Exception], status: LedgerPassStatus, calls: int, resumable: bool
) -> None:
    """Keep accepted evidence and apply the correct budget for the interruption.

    Given: One accepted page followed by a pause, timeout, permission denial, or rejection.
    When: The collector attempts the second read.
    Then: The first page remains in the evidence, a pause consumes no points, and a rejected
        cursor clears the continuation for restart.
    """
    queries, read = _reader(_FIRST_PAGE, error("synthetic interruption"))

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert len(queries) == 2
    assert (outcome.status, outcome.calls, outcome.points_used) == (status, calls, calls * 2)
    assert outcome.next_cursor == (_RECEIVED_CURSOR if resumable else None)
    assert outcome.entries == (_FIRST,)
    assert [item.page for item in outcome.pages] == [_FIRST_PAGE]


@pytest.mark.parametrize("repeated", ["current", "ancestor"])
async def test_native_resume_rejects_repeated_cursor_but_retains_page(repeated: str) -> None:
    """Reject both self-loops and cycles into earlier passes.

    Given: A resumed walk with a current token and a recorded ancestor token.
    When: A parsed page returns either of those tokens as its continuation.
    Then: The collector reports a gap, clears the continuation, and preserves the page only
        as raw evidence.
    """
    request = replace(_REQUEST, cursor="current", seen_cursors=frozenset({"ancestor"}))
    page = KrakenLedgerCursorPage((_FIRST,), repeated)
    queries, read = _reader(page)

    outcome = await collect_native_ledger_window(request, read)

    assert queries == [NativeLedgerPageQuery(100, 200, "current")]
    assert (outcome.status, outcome.next_cursor, outcome.entries) == ("ledger_cursor_gap", None, ())
    assert [item.page for item in outcome.pages] == [page]


async def test_native_walk_rejects_a_cycle_after_several_pages() -> None:
    """Detect a cursor cycle within one batch.

    Given: Two nonterminal pages that lead through two different tokens.
    When: The third page returns the first continuation again.
    Then: The collector reports a gap and retains earlier accepted entries and all raw pages.
    """
    second = KrakenLedgerCursorPage((), "later")
    repeated = KrakenLedgerCursorPage((_LAST,), _RECEIVED_CURSOR)
    queries, read = _reader(_FIRST_PAGE, second, repeated)

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert [query.cursor for query in queries] == [None, _RECEIVED_CURSOR, "later"]
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.next_cursor is None
    assert outcome.entries == (_FIRST,)
    assert [item.page for item in outcome.pages] == [_FIRST_PAGE, second, repeated]


async def test_native_walk_remembers_the_supplied_token_without_seen_history() -> None:
    """Detect a cycle to the supplied checkpoint without a separate token history.

    Given: A resumed walk whose request supplies one token and no ancestor tokens.
    When: A page after the first continuation returns the supplied resume token.
    Then: The collector reports a gap and validates only the entry from the first page.
    """
    request = replace(_REQUEST, cursor="resume")
    first = KrakenLedgerCursorPage((_FIRST,), "second")
    repeated = KrakenLedgerCursorPage((_LAST,), "resume")
    queries, read = _reader(first, repeated)

    outcome = await collect_native_ledger_window(request, read)

    assert [query.cursor for query in queries] == ["resume", "second"]
    assert outcome.status == "ledger_cursor_gap"
    assert outcome.entries == (_FIRST,)


@pytest.mark.parametrize("wrong_time", ["100.000", "200.0001", "NaN", "not-a-decimal"])
async def test_native_wire_range_rejects_bad_timestamps(wrong_time: str) -> None:
    """Reject malformed or out-of-range ledger times on a terminal page.

    Given: A terminal page with one valid entry and one entry that has a bad timestamp.
    When: The collector checks timestamps against the exact wire bounds.
    Then: The page is retained as evidence, the result records a gap, and no entry is validated.
    """
    invalid = replace(_FIRST, ledger_time=wrong_time)
    page = KrakenLedgerCursorPage((_LAST, invalid), None)
    _, read = _reader(page)

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert outcome.status == "ledger_cursor_gap"
    assert outcome.entries == ()
    assert [item.page for item in outcome.pages] == [page]


async def test_native_contradictory_id_does_not_validate_either_version() -> None:
    """Keep both raw versions of an entry whose ID is disputed.

    Given: An accepted page with two entries and a later page that changes one entry's amount.
    When: The collector reads the later page with the reused ledger ID.
    Then: The outcome records a gap, both raw pages remain available, and only the undisputed
        entry is returned as validated.
    """
    good = KrakenLedgerCursorPage((_FIRST, _LAST), _RECEIVED_CURSOR)
    conflicting = KrakenLedgerCursorPage((replace(_FIRST, amount="9"),), None)
    _, read = _reader(good, conflicting)

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert outcome.status == "ledger_cursor_gap"
    assert outcome.entries == (_LAST,)
    assert [item.page for item in outcome.pages] == [good, conflicting]


async def test_native_malformed_parsed_token_does_not_finish_the_window() -> None:
    """Preserve parsed evidence when its continuation is blank.

    Given: A parsed page containing a posting and a whitespace-only token.
    When: The collector validates the continuation.
    Then: The result records a gap without accepting the posting or treating the page as terminal.
    """
    page = KrakenLedgerCursorPage((_FIRST,), " ")
    _, read = _reader(page)

    outcome = await collect_native_ledger_window(_REQUEST, read)

    assert outcome.status == "ledger_cursor_gap"
    assert outcome.next_cursor is None
    assert outcome.entries == ()
    assert [item.page for item in outcome.pages] == [page]


@pytest.mark.parametrize(
    ("collect_request", "status", "next_cursor"),
    [
        (replace(_REQUEST, end=99), "ledger_cursor_gap", None),
        (replace(_REQUEST, cursor=" "), "ledger_cursor_gap", None),
        (replace(_REQUEST, budget_points=1, cursor="resume"), "ledger_backlog", "resume"),
    ],
)
async def test_native_invalid_or_underfunded_request_does_not_call(
    collect_request: NativeLedgerCollectRequest, status: LedgerPassStatus, next_cursor: str | None
) -> None:
    """Resolve invalid or underfunded requests before contacting Kraken.

    Given: Reversed wire bounds, a blank resume token, or an intact token with insufficient budget.
    When: The collector checks the request before reading the first page.
    Then: There are no calls or charges, and only the valid underfunded request keeps its token.
    """
    queries, read = _reader()

    outcome = await collect_native_ledger_window(collect_request, read)

    assert queries == []
    assert (outcome.status, outcome.next_cursor) == (status, next_cursor)
    assert (outcome.calls, outcome.points_used) == (0, 0)
    assert outcome.pages == ()


async def test_native_rejects_nonpositive_page_cost() -> None:
    """Reject a zero page cost before it can defeat the per-pass budget.

    Given: A request with valid bounds and a zero page cost.
    When: The collector tries to start the bounded walk.
    Then: It raises a positive-cost error without making a venue request.
    """
    queries, read = _reader()

    with pytest.raises(ValueError, match="positive"):
        await collect_native_ledger_window(replace(_REQUEST, call_cost=0), read)

    assert queries == []
