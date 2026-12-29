"""Test native cursor pages returned by Kraken Spot Ledgers."""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from unittest.mock import AsyncMock
from unittest.mock import call

import pytest

from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerReadPausedError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerRequestTimeoutError
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerCollectRequest
from snapper.infrastructure.exchanges.kraken_ledger import NativeLedgerPageQuery
from snapper.infrastructure.exchanges.kraken_ledger import collect_native_ledger_window
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_cursor_payload
from tests.infrastructure.exchanges.test_kraken_ledger_ingest import _row

_WINDOW = NativeLedgerCollectRequest(1_700_000_100, 1_700_000_110, 6, 2)


def test_cursor_page_preserves_posting_order_and_the_exact_token() -> None:
    """Parse precise native postings and preserve an opaque continuation.

    Given a short page in venue order with a null count and a continuation,
    When the cursor page is parsed,
    Then the returned entries and token retain their exact order and spelling.
    """
    token = " opaque+/=token "
    page = parse_ledgers_cursor_payload(
        {
            "result": {
                "ledger": {"L2": _row(amount="-1.2500"), "L1": _row(fee="0.000100")},
                "count": None,
                "cursor": {"next": token},
            }
        }
    )
    assert page.next_cursor == token
    assert [entry.venue_ledger_id for entry in page.entries] == ["L2", "L1"]
    assert page.entries[0].amount == "-1.2500"
    assert page.entries[1].fee == "0.000100"
    assert page.entries[0].ledger_time == "1700000100.9"


@pytest.mark.parametrize(
    "cursor_fields",
    [{}, {"cursor": None}, {"cursor": {}}, {"cursor": {"next": None}}],
)
def test_cursor_page_ends_without_a_next_token(cursor_fields: dict[str, object]) -> None:
    """Recognize each supported form of an absent continuation.

    Given a cursor result without a next token,
    When its cursor metadata is absent, null, empty, or has a null next field,
    Then the returned page contains the final posting and no next token.
    """
    page = parse_ledgers_cursor_payload(
        {"result": {"ledger": {"L1": _row()}, "count": None, **cursor_fields}}
    )
    assert [entry.venue_ledger_id for entry in page.entries] == ["L1"]
    assert page.next_cursor is None


@pytest.mark.parametrize("count_fields", [{}, {"count": 0}, {"count": 100}, {"count": "100"}])
def test_cursor_page_requires_explicit_null_count(count_fields: dict[str, object]) -> None:
    """Reject replies that could be incomplete offset pages.

    Given a Ledgers result with a numeric, malformed, or missing count,
    When the cursor reader receives the result without a continuation token,
    Then it raises instead of returning a terminal page.
    """
    with pytest.raises(ValueError, match="count"):
        parse_ledgers_cursor_payload({"result": {"ledger": {"L1": _row()}, **count_fields}})


@pytest.mark.parametrize(
    "cursor",
    ["not-an-object", False, [], {"next": ""}, {"next": "  "}, {"next": 5}, {"next": True}],
)
def test_cursor_page_rejects_malformed_continuation(cursor: object) -> None:
    """Reject malformed cursor metadata before it can look like a terminal page.

    Given a malformed cursor object or next token,
    When the page is parsed,
    Then it raises instead of returning a missing continuation.
    """
    with pytest.raises(ValueError, match="cursor"):
        parse_ledgers_cursor_payload({"result": {"ledger": {}, "count": None, "cursor": cursor}})


async def test_timed_out_continuation_retries_with_the_same_frozen_query() -> None:
    """Retry one typed timeout and store only the accepted page evidence.

    Given a continuation page whose first read times out,
    When the capture allows a retry and one page slot remains,
    Then both attempts use the original bounds and token and consume one page slot each.
    """
    first = parse_ledgers_cursor_payload(
        {"result": {"ledger": {"L1": _row()}, "count": None, "cursor": {"next": "next"}}}
    )
    terminal = parse_ledgers_cursor_payload(
        {"result": {"ledger": {"L2": _row(time="1700000109.9")}, "count": None}}
    )
    permission = AsyncMock(return_value=True)
    read = AsyncMock(side_effect=[first, KrakenLedgerRequestTimeoutError("timeout"), terminal])
    initial = NativeLedgerPageQuery(_WINDOW.start, _WINDOW.end, None)
    continuation = replace(initial, cursor="next")

    outcome = await collect_native_ledger_window(replace(_WINDOW, retry_timeout=permission), read)

    assert read.await_args_list == [call(initial), call(continuation), call(continuation)]
    permission.assert_awaited_once_with()
    assert (outcome.status, outcome.calls, outcome.points_used) == ("ok", 3, 6)
    assert outcome.next_cursor is None
    assert outcome.entries == (*first.entries, *terminal.entries)
    assert [(item.query, item.page) for item in outcome.pages] == [
        (initial, first),
        (continuation, terminal),
    ]


async def test_retry_dispatch_scope_does_not_follow_the_next_cursor() -> None:
    """Apply the dispatch guard to the retry attempt only.

    Given: A timed-out page whose retry succeeds with a continuation.
    When: The collector retries that query and then reads the continuation.
    Then: Only the retry runs inside the dispatch scope and all three calls spend points.
    """
    initial = NativeLedgerPageQuery(_WINDOW.start, _WINDOW.end, "resume")
    continuation = replace(initial, cursor="next")
    first = parse_ledgers_cursor_payload(
        {"result": {"ledger": {"L1": _row()}, "count": None, "cursor": {"next": "next"}}}
    )
    terminal = parse_ledgers_cursor_payload(
        {"result": {"ledger": {"L2": _row(time="1700000109.9")}, "count": None}}
    )
    permission = AsyncMock(return_value=True)
    in_retry = False
    observed: list[tuple[NativeLedgerPageQuery, bool]] = []

    @contextmanager
    def retry_scope() -> Iterator[None]:
        """Record whether the collector currently holds the retry scope."""
        nonlocal in_retry
        in_retry = True
        try:
            yield
        finally:
            in_retry = False

    async def read(query: NativeLedgerPageQuery) -> KrakenLedgerCursorPage:
        """Observe the scope across all three calls while returning fixed pages."""
        observed.append((query, in_retry))
        if len(observed) == 1:
            raise KrakenLedgerRequestTimeoutError("timeout")
        return first if query == initial else terminal

    request = replace(_WINDOW, cursor="resume", retry_timeout=permission, retry_scope=retry_scope)
    outcome = await collect_native_ledger_window(request, read)

    assert observed == [(initial, False), (initial, True), (continuation, False)]
    assert not in_retry
    permission.assert_awaited_once_with()
    assert (outcome.status, outcome.calls, outcome.points_used) == ("ok", 3, 6)
    assert [(item.query, item.page) for item in outcome.pages] == [
        (initial, first),
        (continuation, terminal),
    ]


@pytest.mark.parametrize(
    ("retry_error", "charged_calls"),
    [(KrakenLedgerRequestTimeoutError, 2), (KrakenLedgerReadPausedError, 1)],
)
async def test_repeated_timeout_or_priority_pause_keeps_the_continuation(
    retry_error: type[Exception], charged_calls: int
) -> None:
    """Stop after one retry and refund an attempt stopped before dispatch.

    Given a typed timeout and enough budget for more pages,
    When the single retry times out or is paused by order traffic,
    Then the walk keeps its old token and charges only dispatched reads.
    """
    permission = AsyncMock(return_value=True)
    read = AsyncMock(side_effect=[KrakenLedgerRequestTimeoutError("timeout"), retry_error("stop")])
    request = replace(_WINDOW, cursor="resume", retry_timeout=permission)
    query = NativeLedgerPageQuery(request.start, request.end, request.cursor)

    outcome = await collect_native_ledger_window(request, read)

    assert read.await_args_list == [call(query), call(query)]
    permission.assert_awaited_once_with()
    assert outcome.status == "ledger_backlog"
    assert (outcome.calls, outcome.points_used) == (charged_calls, 2 * charged_calls)
    assert outcome.next_cursor == "resume"
    assert outcome.entries == outcome.pages == ()


@pytest.mark.parametrize(
    ("budget_points", "allowed", "permission_checks"),
    [(2, True, 0), (4, False, 1), (4, None, 0)],
)
async def test_timeout_without_budget_or_permission_keeps_the_window_open(
    budget_points: int, allowed: bool | None, permission_checks: int
) -> None:
    """Skip retry when the original capture has no remaining allowance.

    Given a typed timeout and no budget, a denied permission, or no retry policy,
    When the collector decides whether to resume the read,
    Then it records only the attempted page and retains the original continuation.
    """
    permission = AsyncMock(return_value=allowed)
    read = AsyncMock(side_effect=KrakenLedgerRequestTimeoutError("timeout"))
    request = replace(
        _WINDOW,
        budget_points=budget_points,
        cursor="resume",
        retry_timeout=permission if allowed is not None else None,
    )

    outcome = await collect_native_ledger_window(request, read)

    read.assert_awaited_once_with(NativeLedgerPageQuery(request.start, request.end, request.cursor))
    assert permission.await_count == permission_checks
    assert (outcome.status, outcome.calls, outcome.points_used) == ("ledger_backlog", 1, 2)
    assert outcome.next_cursor == "resume"
    assert outcome.entries == outcome.pages == ()
