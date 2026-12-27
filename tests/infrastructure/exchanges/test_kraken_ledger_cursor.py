"""Test native cursor pages returned by Kraken Spot Ledgers."""

import pytest

from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_cursor_payload
from tests.infrastructure.exchanges.test_kraken_ledger_ingest import _row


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
