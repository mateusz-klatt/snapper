"""One attempt to read a Kraken Spot account for a cash cut."""

import asyncio
import json
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.portfolio import margin_cut_capture
from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cash_certificate import CashCertificateRequest
from snapper.application.portfolio.margin_cash_certificate import CashCutCertificate
from snapper.application.portfolio.margin_cash_certificate import CashCutInput
from snapper.application.portfolio.margin_cash_certificate import certify_cash_cut
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_cut_capture import MarginCutRequest
from snapper.application.portfolio.margin_cut_capture import capture_margin_cut
from snapper.application.portfolio.margin_native_window import CutTimingInput
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import check_cut_timing
from snapper.config.credentials import CredentialVersion
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.json_types import JsonValue
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenAccountReply
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_START = datetime(2026, 12, 28, 21, 0, tzinfo=UTC)
_WALLET = "11111111-1111-4111-8111-111111111111"
_CREDENTIAL = CredentialVersion(
    public_id="22222222-2222-4222-8222-222222222222",
    wallet_public_id=_WALLET,
    exchange="kraken",
    credential_type="api_key_secret",
    timestamp=datetime(2026, 12, 1, 8, 30, tzinfo=UTC),
)
_SELECTION = ExecutionClientSelection(
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    environment="production",
    credential_public_id=_CREDENTIAL.public_id,
    credential_timestamp=_CREDENTIAL.timestamp,
    public_api_origin="https://api.kraken.com",
)
_FLAT = KrakenTradeBalance(
    eb="41.9", tb="41.9", m="0.0000", n="0.0000", c="0.0000", v="0.0000", ml=None
)
_ROWS: dict[str, object] = {
    "ZEUR": {"balance": "41.9475", "hold_trade": "0.0000"},
    "XXBT": {"balance": "0.0000000006", "hold_trade": "0.0000000000"},
}
_LISTED: dict[str, JsonValue] = {
    "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4},
    "XXBT": {"aclass": "currency", "altname": "XBT", "decimals": 10},
}


class _Account:
    """A Kraken account that notes every read, may be busy, and may fail one of them."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.failures: dict[str, Exception] = {}
        self.replies: dict[str, dict[str, object]] = {
            "BalanceEx": _ROWS,
            "OpenPositions": {},
            "OpenOrders": {"open": {}},
        }
        self.trade_balance = _FLAT
        self.watermarks: Sequence[int] = (7, 7)
        self.selection: ExecutionClientSelection | None = _SELECTION
        self.others: list[str] = []

    def _note(self, name: str) -> None:
        self.log.append(name)
        if name in self.failures:
            raise self.failures[name]

    def execution_client_selection(self) -> ExecutionClientSelection | None:
        return self.selection

    def busy(self) -> bool:
        """Name one other call that needs the connection, until all of them are done."""
        if self.others:
            self.log.append(self.others.pop())
            return True
        return False

    async def read_cut_account_id(self) -> str:
        self._note("cut account id")
        return "AA11"

    async def read_account_reply(self, reply: KrakenAccountReply) -> dict[str, object]:
        self._note(reply)
        return self.replies[reply]

    async def read_cut_trade_balance(self) -> KrakenTradeBalance:
        self._note("TradeBalance")
        return self.trade_balance

    async def get_spot_execution_watermark(
        self, wallet_public_id: str, exchange: str, mode: str, as_of: datetime
    ) -> tuple[int, datetime]:
        assert (wallet_public_id, exchange, mode) == (_WALLET, "kraken", "live")
        self._note("watermark")
        return self.watermarks[self.log.count("watermark") - 1], as_of

    def clock(self) -> datetime:
        self._note("clock")
        return _START + timedelta(seconds=len(self.log))

    def request(self) -> MarginCutRequest:
        """Ask for one attempt with this account."""
        return MarginCutRequest(
            client=self,
            executions=self,
            credential=_CREDENTIAL,
            busy=self.busy,
            clock=self.clock,
        )


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Note how long an attempt stands back, and let that time pass at once."""
    noted: list[float] = []

    async def wait(seconds: float) -> None:
        noted.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(margin_cut_capture, "_wait", wait)
    return noted


def _never_free() -> bool:
    """Describe a connection that others need all the time."""
    return True


async def _captured(account: _Account) -> MarginCutCapture:
    """Return the capture of an attempt that must succeed."""
    result = await capture_margin_cut(account.request())
    assert result.reason is None
    assert result.capture is not None
    return result.capture


async def test_everything_is_read_once_and_in_order() -> None:
    """Take the clock around the account reads and the watermark around everything.

    Given: A flat account without orders.
    When: One attempt runs.
    Then: The reads follow the documented order and the capture holds all of them.
    """
    account = _Account()
    capture = await _captured(account)
    assert account.log == [
        "cut account id",
        "watermark",
        "clock",
        "BalanceEx",
        "TradeBalance",
        "OpenPositions",
        "OpenOrders",
        "clock",
        "watermark",
    ]
    assert capture == MarginCutCapture(
        wallet_public_id=_WALLET,
        scope=NativeLedgerScope("AA11", _CREDENTIAL.public_id, "2026-12-01T08:30:00+00:00"),
        watermark_before=7,
        watermark_after=7,
        started_at=_START + timedelta(seconds=3),
        completed_at=_START + timedelta(seconds=8),
        balances_json=(
            '{"XXBT":{"balance":"0.0000000006","hold_trade":"0.0000000000"},'
            '"ZEUR":{"balance":"41.9475","hold_trade":"0.0000"}}'
        ),
        trade_balance=_FLAT,
        position_ids=(),
        order_ids=(),
        open_inventory_json='{"orders":{},"positions":{}}',
    )
    assert (
        capture.flat_confirmed,
        capture.open_orders_absent,
        capture.credit_absent,
    ) == (True, True, True)


async def test_open_lots_and_order_terms_keep_the_native_evidence() -> None:
    """Retain the fields needed to identify lots, partial fills and reservations.

    Given: Two lots on one opening order, a malformed row and a partly filled limit.
    When: The native replies are captured.
    Then: Original precision and all IDs survive while unrelated text is dropped.
    """
    account = _Account()
    lot = {
        "ordertxid": "O1",
        "pair": "XXBTZEUR",
        "type": "buy",
        "vol": "0.0100000000",
        "vol_closed": "0.0000000001",
        "rollovertm": "1798750000",
    }
    account.replies["OpenPositions"] = {
        "T1": {**lot, "unexpected": "ignore"},
        "T2": {**lot, "cost": float("nan")},
        "T3": None,
    }
    account.replies["OpenOrders"] = {
        "open": {
            "O2": {
                "vol": "1.25",
                "vol_exec": "0.375",
                "descr": {
                    "pair": "XBTEUR",
                    "type": "buy",
                    "price": "48054.3",
                    "order": "ignore",
                },
                "cl_ord_id": "ignore",
            },
        },
    }
    capture = await _captured(account)
    assert capture.position_ids == ("T1", "T2", "T3")
    assert capture.order_ids == ("O2",)
    assert capture.open_inventory_json is not None
    assert json.loads(capture.open_inventory_json) == {
        "positions": {"T1": lot, "T2": lot, "T3": {}},
        "orders": {
            "O2": {
                "vol": "1.25",
                "vol_exec": "0.375",
                "descr": {"pair": "XBTEUR", "type": "buy", "price": "48054.3"},
            },
        },
    }


async def test_the_comparison_reads_the_captured_balances() -> None:
    """Hand exact totals to the cash comparison.

    Given: A capture with a remainder of ten decimals.
    When: The comparison reads its balances, and the caller changes what it got.
    Then: Every digit is there, and the capture stays as it was.
    """
    capture = await _captured(_Account())
    rows = capture.balances()
    assert read_cash_balances(rows, _LISTED).balances == (
        CashBalance(CashAsset("spot", "currency", "XXBT"), "0.0000000006"),
        CashBalance(CashAsset("spot", "currency", "ZEUR"), "41.9475"),
    )
    rows.clear()
    assert set(capture.balances()) == {"ZEUR", "XXBT"}


def _cut(capture: MarginCutCapture, name: str, time_text: str) -> CashCutInput:
    """Describe a capture the way the cash comparison wants it."""
    balances = read_cash_balances(capture.balances(), _LISTED).balances
    assert balances is not None
    return CashCutInput(
        wallet_public_id=capture.wallet_public_id,
        account_scope=capture.scope.account_id,
        certificate_id=name,
        time_text=time_text,
        source_watermark=capture.watermark_after,
        balances=balances,
        attempt_id=name,
        flat_confirmed=capture.flat_confirmed,
        open_orders_absent=capture.open_orders_absent,
        liabilities_absent=capture.credit_absent,
        certified=True,
    )


def _compare(opening: MarginCutCapture, current: MarginCutCapture) -> CashCutCertificate:
    """Compare two captures between which Kraken posted nothing."""
    return certify_cash_cut(
        CashCertificateRequest(
            anchor=_cut(opening, "opening", "1000"),
            current=_cut(current, "current", "2000"),
            anchor_time_text="1000",
            current_time_text="2000",
            ledger_rows=(),
            execution_rows=(),
            instrument_assets={},
            fee_assets={},
            posting_streams={},
            window_history_proven=True,
            anchor_bucket_complete=True,
            anchor_flat_proven=opening.flat_confirmed,
            current_flat_proven=current.flat_confirmed,
            interval_margin_free_proven=True,
            open_orders_absent=current.open_orders_absent,
            liabilities_absent=current.credit_absent,
            account_scope_proven=opening.scope == current.scope,
        )
    )


@pytest.mark.parametrize(
    ("change", "status", "reason"),
    [
        (None, "matched", None),
        ("OpenPositions", "incomplete", "current_not_flat"),
        ("OpenOrders", "incomplete", "open_orders_not_excluded"),
        ("BalanceEx", "incomplete", "liabilities_not_excluded"),
    ],
    ids=["nothing open", "margin position", "open order", "used credit"],
)
async def test_two_captures_reach_a_verdict(
    change: str | None, status: str, reason: str | None
) -> None:
    """Carry the proofs of a capture through the whole cash comparison.

    Given: An opening capture, and a second one of the same or of a changed account.
    When: The two are compared and Kraken posted nothing in between.
    Then: The unchanged account matches, any other one is refused by name.
    """
    opening = await _captured(_Account())
    account = _Account()
    changed: dict[str, dict[str, object]] = {
        "OpenPositions": {"T1": {}},
        "OpenOrders": {"open": {"O1": {}}},
        "BalanceEx": {
            **_ROWS,
            "XXBT": {"balance": "0.0000000006", "hold_trade": "0", "credit_used": "0.1"},
        },
    }
    if change is not None:
        account.replies[change] = changed[change]
    verdict = _compare(opening, await _captured(account))
    assert (verdict.status, verdict.reason) == (status, reason)


@pytest.mark.parametrize(
    ("watermarks", "posted", "reason"),
    [
        ((7, 7), (), None),
        ((7, 8), (), "cut_local_prefix_moved"),
        ((7, 7), (4,), "cut_not_quiescent"),
        ((7, 7), (-100,), None),
    ],
    ids=["quiet", "local fill", "posting between the reads", "posting long before"],
)
async def test_the_ledger_decides_whether_the_reading_was_one_moment(
    watermarks: tuple[int, int], posted: tuple[int, ...], reason: str | None
) -> None:
    """Hand the clocks and watermarks to the check of the ledger window.

    Given: A capture and a ledger window that reaches past its last read.
    When: The timing check gets both and a posting next to the reads or far from them.
    Then: Only a quiet reading passes.
    """
    account = _Account()
    account.watermarks = watermarks
    capture = await _captured(account)
    start = int(_START.timestamp())
    timing = CutTimingInput(
        wire_start_second=start - 300,
        wire_end_second=start + 120,
        last_account_read_completed_at=capture.completed_at,
        balance_started_at=capture.started_at,
        first_requested_at=_START + timedelta(seconds=180),
        terminal_requested_at=_START + timedelta(seconds=181),
        settle_margin_seconds=Decimal(60),
        watermark_before=capture.watermark_before,
        watermark_after=capture.watermark_after,
        posting_times_text=tuple(str(start + second) for second in posted),
    )
    assert check_cut_timing(timing) == reason


async def test_a_moved_watermark_and_open_ids_are_kept() -> None:
    """Report what was seen and leave the verdict to the caller.

    Given: A fill that was stored during the reading, two positions and two orders.
    When: One attempt runs.
    Then: Both watermarks and all IDs are in the capture, and nothing is proven absent.
    """
    account = _Account()
    account.watermarks = (7, 8)
    account.replies["OpenPositions"] = {"T2": {}, "T1": {}}
    account.replies["OpenOrders"] = {"open": {"O2": {}, "O1": {}}}
    capture = await _captured(account)
    assert (capture.watermark_before, capture.watermark_after) == (7, 8)
    assert (capture.position_ids, capture.order_ids) == (("T1", "T2"), ("O1", "O2"))
    assert not capture.flat_confirmed
    assert not capture.open_orders_absent


@pytest.mark.parametrize(
    "summary",
    [
        replace(_FLAT, m="5.2500"),
        replace(_FLAT, n="-0.0100"),
        replace(_FLAT, c="10.5000"),
        replace(_FLAT, v="10.4900"),
        replace(_FLAT, ml="798.95"),
    ],
    ids=["margin in use", "open result", "cost of positions", "value of positions", "level"],
)
async def test_margin_in_the_summary_is_not_flat(summary: KrakenTradeBalance) -> None:
    """Believe the margin summary even if no position is listed.

    Given: An empty list of positions and one sign of margin in the summary.
    When: The capture is asked whether the account was flat.
    Then: It is not confirmed.
    """
    account = _Account()
    account.trade_balance = summary
    assert not (await _captured(account)).flat_confirmed


@pytest.mark.parametrize(
    ("liability", "passes"),
    [(None, True), ("0.0000", True), ("0.0001", False), ("-0", False), ("0e1", False)],
)
async def test_credit_liability_can_veto_clean_balances(
    liability: str | None, passes: bool
) -> None:
    """Keep the balance check separate from proof of the absence of all loans.

    Given ordinary balances with no sign of credit,
    When the trade summary reports borrowing or carries malformed evidence,
    Then the capture fails the credit check even with no open positions.
    """
    account = _Account()
    account.trade_balance = replace(_FLAT, cl=liability)
    capture = await _captured(account)
    assert capture.credit_absent is passes
    assert capture.flat_confirmed


@pytest.mark.parametrize(
    ("row", "orders_absent", "credit_absent"),
    [
        ({"balance": "1.0", "hold_trade": "0", "credit": "0.0", "credit_used": "0"}, True, True),
        ({"balance": "1.0", "hold_trade": "0.1"}, False, True),
        ({"balance": "1.0", "hold_trade": "-0.1"}, False, True),
        ({"balance": "1.0", "hold_trade": 0}, False, True),
        ({"balance": "1.0"}, False, True),
        ({"balance": "1.0", "hold_trade": "0", "credit": "5"}, True, False),
        ({"balance": "1.0", "hold_trade": "0", "credit_used": "0.01"}, True, False),
        ({"balance": "1.0", "hold_trade": "0", "credit": None}, True, False),
        ({"balance": "1.0", "hold_trade": "0", "credit_used": None}, True, False),
        ({"balance": "-0.01", "hold_trade": "0"}, True, False),
        ({"balance": 1.0, "hold_trade": "0"}, True, False),
        ({"hold_trade": "0"}, True, False),
        ("1.0", False, False),
    ],
    ids=[
        "unused credit fields",
        "held for an order",
        "negative hold",
        "hold as a number",
        "no hold field",
        "granted credit",
        "used credit",
        "granted credit without a value",
        "used credit without a value",
        "negative balance",
        "balance as a number",
        "no balance",
        "row without fields",
    ],
)
async def test_one_unclear_row_withholds_the_proof(
    row: JsonValue, orders_absent: bool, credit_absent: bool
) -> None:
    """Confirm an absence only if every row says so in a known form.

    Given: One ordinary row and one with a hold, a credit, a debt or an unknown form.
    When: The capture is asked for its proofs.
    Then: Only the proofs that this row supports are given.
    """
    account = _Account()
    account.replies["BalanceEx"] = {**_ROWS, "XXRP": row}
    capture = await _captured(account)
    assert (capture.open_orders_absent, capture.credit_absent) == (orders_absent, credit_absent)


@pytest.mark.parametrize(
    ("read", "reason", "last"),
    [
        ("cut account id", "account_identity_unavailable", 1),
        ("watermark", "watermark_unavailable", 2),
        ("BalanceEx", "balances_unavailable", 4),
        ("TradeBalance", "trade_balance_unavailable", 5),
        ("OpenPositions", "positions_unavailable", 6),
        ("OpenOrders", "open_orders_unavailable", 7),
    ],
)
@pytest.mark.parametrize(
    ("failure", "paused"),
    [
        (ValueError("malformed"), False),
        (TimeoutError(), False),
        (CircuitBreakerOpenError("open"), True),
    ],
    ids=["malformed", "timeout", "open circuit"],
)
async def test_a_failed_read_ends_the_attempt(
    read: str, reason: str, last: int, failure: Exception, paused: bool
) -> None:
    """Name the read that failed and ask Kraken for nothing more.

    Given: An account whose one read fails or is refused after earlier failures.
    When: One attempt runs.
    Then: There is no capture, and the reason names the read or the pause.
    """
    account = _Account()
    account.failures[read] = failure
    result = await capture_margin_cut(account.request())
    assert result.capture is None
    assert result.reason == ("account_reads_paused" if paused else reason)
    assert len(account.log) == last


async def test_a_read_starts_only_when_nobody_else_needs_the_connection(
    waits: list[float],
) -> None:
    """Stand back before the first read and go on by itself.

    Given: An order and another private call that need the connection.
    When: One attempt runs.
    Then: It looks again after each of them and then reads everything.
    """
    account = _Account()
    account.others = ["loss guard", "order"]
    await _captured(account)
    assert account.log[:3] == ["order", "loss guard", "cut account id"]
    assert waits == [0.25, 0.25]


async def test_a_read_that_lost_the_race_is_sent_again(waits: list[float]) -> None:
    """Don't give up when another call takes the connection at the same moment.

    Given: A connection that was free a moment ago and is taken when the read starts.
    When: The other call ends.
    Then: The same read is sent once more, and the attempt succeeds.
    """
    account = _Account()

    def read_again() -> bool:
        account.failures.clear()
        return False

    account.failures["BalanceEx"] = PrivateRestBusyError("busy")
    looks = iter([account.busy] * 2 + [read_again] * 10)
    result = await capture_margin_cut(replace(account.request(), busy=lambda: next(looks)()))
    assert result.capture is not None
    assert account.log.count("BalanceEx") == 2
    assert waits == [0.25]


@pytest.mark.parametrize("hangs", [True, False], ids=["no answer", "never free"])
async def test_an_attempt_ends_after_its_time_limit(hangs: bool) -> None:
    """Bound the time that one attempt can take.

    Given: A read that never answers, or a connection that others need all the time.
    When: The time limit has passed.
    Then: The attempt ends with a reason of its own.
    """
    account = _Account()

    async def hang() -> KrakenTradeBalance:
        await asyncio.Event().wait()
        return _FLAT

    request = replace(account.request(), time_limit=timedelta(milliseconds=20))
    if hangs:
        account.read_cut_trade_balance = hang
    else:
        request = replace(request, busy=_never_free)
    result = await capture_margin_cut(request)
    assert (result.capture, result.reason) == (None, "time_limit_reached")


async def test_a_balance_reply_without_rows_proves_nothing() -> None:
    """Take no row as no answer, not as a clean account.

    Given: An empty balance reply, no open order and no margin position.
    When: One attempt runs.
    Then: Neither orders nor credit count as absent.
    """
    account = _Account()
    account.replies["BalanceEx"] = {}
    capture = await _captured(account)
    assert (capture.order_ids, capture.position_ids) == ((), ())
    assert (capture.open_orders_absent, capture.credit_absent) == (False, False)


async def test_an_order_reply_without_a_list_is_no_proof() -> None:
    """Never read a missing list as an empty one.

    Given: A reply about open orders that lacks the list.
    When: One attempt runs.
    Then: The attempt ends without a capture.
    """
    account = _Account()
    account.replies["OpenOrders"] = {}
    result = await capture_margin_cut(account.request())
    assert (result.capture, result.reason) == (None, "open_orders_unavailable")


@pytest.mark.parametrize(
    "selection",
    [
        None,
        _SELECTION.model_copy(update={"wallet_public_id": _CREDENTIAL.public_id}),
        _SELECTION.model_copy(update={"credential_public_id": _WALLET}),
        _SELECTION.model_copy(update={"credential_timestamp": _START}),
        _SELECTION.model_copy(update={"exchange": "kraken_futures"}),
        _SELECTION.model_copy(update={"mode": "paper"}),
        _SELECTION.model_copy(update={"environment": "demo"}),
    ],
    ids=["unproven", "another wallet", "another key", "older revision", "futures", "paper", "demo"],
)
async def test_a_client_with_another_key_is_refused_before_any_read(
    selection: ExecutionClientSelection | None,
) -> None:
    """Never write one account's balances under the name of another one.

    Given: A client that uses another wallet, key, revision, venue or mode than expected.
    When: One attempt is asked for.
    Then: Nothing is read.
    """
    account = _Account()
    account.selection = selection
    result = await capture_margin_cut(account.request())
    assert (result.capture, result.reason) == (None, "credential_scope_mismatch")
    assert account.log == []


@pytest.mark.parametrize("venue", ["kraken", "kraken_futures"])
async def test_a_credential_of_another_venue_is_refused_before_any_read(venue: str) -> None:
    """Compare every part of the expected credential with the client.

    Given: An expected credential of the futures venue, and a client of Spot or of futures.
    When: One attempt is asked for.
    Then: Nothing is read, also when both agree on the futures venue.
    """
    account = _Account()
    account.selection = _SELECTION.model_copy(update={"exchange": venue})
    other = replace(_CREDENTIAL, exchange="kraken_futures")
    result = await capture_margin_cut(replace(account.request(), credential=other))
    assert (result.capture, result.reason) == (None, "credential_scope_mismatch")
    assert account.log == []


@pytest.mark.parametrize("watermarks", [(-1, 7), (True, 7), (7, -1), (7, False)])
async def test_a_malformed_watermark_ends_the_attempt(watermarks: tuple[int, int]) -> None:
    """Refuse a sequence that no history can have.

    Given: A repository that answers with a negative number or a truth value.
    When: One attempt runs.
    Then: The attempt ends without a capture.
    """
    account = _Account()
    account.watermarks = watermarks
    result = await capture_margin_cut(account.request())
    assert (result.capture, result.reason) == (None, "watermark_unavailable")


async def test_an_account_without_executions_can_be_captured() -> None:
    """Accept zero as the start of the history.

    Given: An account for which nothing was ever executed here.
    When: One attempt runs.
    Then: Both watermarks are zero.
    """
    account = _Account()
    account.watermarks = (0, 0)
    capture = await _captured(account)
    assert (capture.watermark_before, capture.watermark_after) == (0, 0)


async def test_a_cancelled_attempt_stays_cancelled() -> None:
    """Let the caller's time limit through.

    Given: A connection that is never free.
    When: The caller stops waiting.
    Then: The attempt ends as a time-out of the caller, not as a reason.
    """
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01):
            await capture_margin_cut(replace(_Account().request(), busy=_never_free))


async def test_the_default_clock_is_exact_utc() -> None:
    """Use this machine's clock when the caller names none.

    Given: A request without a clock.
    When: One attempt runs.
    Then: Both times are in UTC, in order and from now.
    """
    account = _Account()
    earliest = datetime.now(UTC)
    result = await capture_margin_cut(MarginCutRequest(account, account, _CREDENTIAL, account.busy))
    assert result.capture is not None
    assert result.capture.started_at.tzinfo is UTC
    assert earliest <= result.capture.started_at <= result.capture.completed_at <= datetime.now(UTC)
