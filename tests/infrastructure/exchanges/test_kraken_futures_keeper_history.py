"""Verify finished-round fee evidence with invented Kraken Futures responses."""

import json
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Self

import pytest
from httpx import ConnectError
from httpx import Request
from httpx import Response
from loguru import logger

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.infrastructure.exchanges import kraken_futures_keeper_history as history
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import HistoryAccessDeniedError
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError

_WALLET = "12345678-1000-4000-8000-000000000001"
_ACCOUNT = "12345678-1000-4000-8000-000000000002"
_FOREIGN = "12345678-1000-4000-8000-000000000003"
_AT = datetime(2026, 8, 24, 10, tzinfo=UTC)
_TIME = int(_AT.timestamp() * 1000)
_KEY = "invented-history-key"
_SECRET = "dGVzdC1zZWNyZXQ="
_NOW = _AT + timedelta(hours=5)
_BINDING = keeper_account_digest(_ACCOUNT, "demo")


@pytest.fixture
def round_() -> KeeperRound:
    """Build a finished round with two recorded executions."""
    scope = KeeperScope(_WALLET, "live", "ETH-USD-PERP")
    opening = KeeperOrder(scope, _AT.date(), 0, "open", 1)
    closing = KeeperOrder(scope, _AT.date(), 0, "close", 1)
    size = Decimal("0.021")
    end = _AT + timedelta(minutes=70)
    records = (
        KeeperRecord(opening, SENT, TradeSideEnum.BUY, size, _AT),
        KeeperRecord(opening, ACCEPTED, TradeSideEnum.BUY, size, _AT, Decimal("2879.24")),
        KeeperRecord(closing, SENT, TradeSideEnum.SELL, size, end),
        KeeperRecord(closing, ACCEPTED, TradeSideEnum.SELL, size, end, Decimal("2895.71")),
        KeeperRecord(opening, FINISHED, TradeSideEnum.BUY, Decimal(0), end),
    )
    return read_rounds(records)[0]


@dataclass(slots=True)
class _Page:
    """Serialized mock response and its HTTP metadata."""

    body: str
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(slots=True)
class _Session:
    """Script authenticated GET responses and record the outgoing requests offline."""

    pages: list[_Page | BaseException]
    calls: list[Request] = field(default_factory=list)

    async def __aenter__(self) -> Self:
        """Enter the fake client session."""
        return self

    async def __aexit__(self, *_error: object) -> None:
        """Close the fake client session."""

    async def handle_async_request(self, request: Request) -> Response:
        """Return the next response or raise the prescribed transport error."""
        assert request.method == "GET"
        self.calls.append(request)
        page = self.pages.pop(0)
        if isinstance(page, BaseException):
            raise page
        return Response(page.status, headers=page.headers, content=page.body, request=request)


def _install_transport(monkeypatch: pytest.MonkeyPatch, session: _Session) -> None:
    """Require a dedicated private route and install the offline transport."""

    def make_transport(*, default_exchange_tag: str, traffic_class: str) -> _Session:
        """Check the route classification on every lookup."""
        assert (default_exchange_tag, traffic_class) == ("kraken_futures", "private")
        return session

    monkeypatch.setattr(history, "PooledAsyncTransport", make_transport)


def _wire(fill: dict[str, object]) -> dict[str, object]:
    """Wrap an execution in the documented event shape."""
    return {"uid": "event-for-" + str(fill["uid"]), "event": {"execution": {"execution": fill}}}


@pytest.fixture
def fills(round_: KeeperRound) -> list[dict[str, object]]:
    """Build partial executions of the opening and one execution of the closing."""
    created = []
    for uid, order, quantity, fee in (
        ("fill-alpha", round_.openings[0], "0.013", "0.074"),
        ("fill-beta", round_.openings[0], "0.008", "0"),
        ("fill-gamma", round_.closings[0], "0.021", "-0.109"),
    ):
        fill: dict[str, object] = {
            "uid": uid,
            "order": {
                "accountUid": _ACCOUNT,
                "tradeable": "pf_ethusd",
                "direction": order.side.value.capitalize(),
                "clientId": order.order.client_order_id,
            },
            "quantity": quantity,
            "price": "2880.5",
            "timestamp": int(order.sent_at.timestamp() * 1000),
            "orderData": {"fee": fee},
        }
        created.append(fill)
    return created


def _events(fills: list[dict[str, object]], **extra: object) -> _Page:
    """Encode a documented page of executions."""
    return _Page(
        json.dumps(
            {"accountUid": _ACCOUNT, "elements": list(map(_wire, fills)), "len": len(fills)} | extra
        )
    )


def _logs(entries: Sequence[object], **extra: object) -> dict[str, object]:
    """Wrap account log entries in the documented page."""
    return {"accountUid": _ACCOUNT, "logs": entries} | extra


def _booking(entry_id: int, minute: float, **values: object) -> dict[str, object]:
    """Build one account log entry with every field that Kraken documents.

    The balance stays the same unless the values say something else.
    """
    entry: dict[str, object] = {
        "id": entry_id,
        "date": (_AT + timedelta(minutes=minute)).isoformat().replace("+00:00", "Z"),
        "asset": "usd",
        "info": "futures trade",
        "booking_uid": f"invented-{entry_id}",
        "margin_account": "flex",
        "old_balance": 12.5,
        "new_balance": 12.5,
        "old_average_entry_price": None,
        "new_average_entry_price": None,
        "trade_price": None,
        "mark_price": None,
        "realized_pnl": None,
        "fee": None,
        "execution": "",
        "collateral": None,
        "contract": "pf_ethusd",
        "funding_rate": None,
        "realized_funding": None,
    }
    return entry | values


def _traded(
    entry_id: int, minute: float, uid: str, sizes: tuple[str, str], **money: object
) -> list[dict[str, object]]:
    """Build both entries of one execution, first the money and then the position."""
    size = {"asset": "pf_ethusd", "old_balance": sizes[0], "new_balance": sizes[1]}
    return [
        _booking(entry_id, minute, execution=uid, **money),
        _booking(entry_id + 1, minute, execution=uid, **size),
    ]


def _whole_log(first: str = "0.074", last: str = "-0.109") -> list[dict[str, object]]:
    """Build the log of the finished round, with the funding of an hour and of the closing.

    Each balance follows from the one before. Two values have the noise of a binary fraction.
    """
    opened = Decimal("12.5") - Decimal(first)
    hour = opened - Decimal("0.0012")
    closed = hour - Decimal(last) - Decimal("0.0003")
    money = {"old_balance": str(opened), "new_balance": str(opened)}
    hourly = {"info": "funding rate change", "funding_rate": -0.7, "realized_funding": -0.0012}
    closing = {"realized_pnl": 0.0, "fee": last, "realized_funding": -0.0003}
    return [
        _booking(70, -50, info="transfer", contract=None, asset="eur", old_balance=None),
        *_traded(71, 0, "fill-alpha", ("0", "0.013"), fee=first, new_balance=str(opened)),
        *_traded(73, 0, "fill-beta", ("0.013", "0.021000000000000001"), fee=0, **money),
        _booking(75, 60.01, old_balance=str(opened), new_balance=float(hour), **hourly),
        *_traded(
            76,
            70,
            "fill-gamma",
            ("0.021", "0"),
            old_balance=float(hour),
            new_balance=f"{closed}00000000001",
            **closing,
        ),
    ]


async def _funding(
    round_: KeeperRound,
    now: datetime = _NOW,
    secret: str = _SECRET,
    environment: KrakenHistoryEnvironment = KrakenHistoryEnvironment.DEMO,
) -> RoundFunding | None:
    """Read the funding with a fake key and a demo-bound account digest."""
    credential = KrakenHistoryCredential(environment, _KEY, secret)
    return await history.read_round_funding(round_, _BINDING, credential, now)


async def _lookup(
    round_: KeeperRound, environment: KrakenHistoryEnvironment = KrakenHistoryEnvironment.DEMO
) -> Decimal | None:
    """Add up the fees that the log confirms, or return None if it doesn't confirm them all."""
    reading = await _funding(round_, environment=environment)
    if reading is None or reading.verdict.executions is None:
        return None
    return sum((execution.fee_usd for execution in reading.verdict.executions), Decimal(0))


async def test_execution_that_the_journal_does_not_know_is_not_the_rounds(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
) -> None:
    """A round whose closing got lost isn't flat in Kraken's log.

    Given: History includes the first close but the journal records only an empty retry.
    When: The keeper finishes the round and its funding is read.
    Then: The position is left after the round's own orders, so the funding is unassigned.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Original round with a known opening and closing order.
        fills: Executions including the first closing order missing from the journal.
    """
    opening = round_.first
    size = round_.openings[0].size
    retry = replace(round_.closings[0].order, attempt=2)
    end = round_.closings[0].sent_at + timedelta(minutes=1)
    records = (
        KeeperRecord(opening, SENT, TradeSideEnum.BUY, size, _AT),
        KeeperRecord(opening, ACCEPTED, TradeSideEnum.BUY, size, _AT, Decimal("2879.24")),
        KeeperRecord(retry, SENT, TradeSideEnum.SELL, size, end),
        KeeperRecord(retry, EMPTY, TradeSideEnum.SELL, Decimal(0), end),
        KeeperRecord(opening, FINISHED, TradeSideEnum.BUY, Decimal(0), end),
    )
    (finished,) = read_rounds(records)
    assert finished.has_unknown_result
    _install_transport(
        monkeypatch, _Session([_events(fills), _Page(json.dumps(_logs(_whole_log())))])
    )

    reading = await _funding(finished)

    assert reading is not None
    assert (reading.verdict.status, reading.verdict.reason) == ("unassigned", "position_left")


@pytest.mark.parametrize("fees", [("0.074", "-0.109"), ("0", "0")])
async def test_history_deduplicates_and_preserves_signed_fees(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    fees: tuple[str, str],
) -> None:
    """Compare a complete round using only its signed, currency-proven executions.

    Given: Several pages containing a repeated execution and unrelated executions, and a log
        that has rounded the fees and repeats an entry.
    When: The bounded history requests retrieve all executions and their currency evidence.
    Then: The client sums each fee of the log once and keeps zero and rebates as real values.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Journal round selected for reconciliation.
        fills: Invented matches for the opening and closing orders.
        fees: Opening charge and closing rebate or verified zero amounts.
    """
    first_fee, last_fee = fees
    fills[0]["orderData"] = {"fee": str(Decimal(first_fee) + Decimal("0.00004"))}
    fills[2]["orderData"] = {"fee": str(Decimal(last_fee) - Decimal("0.00004"))}
    order = {
        "clientId": round_.first.client_order_id,
        "accountUid": _ACCOUNT,
        "tradeable": "PF_ETHUSD",
        "direction": "Buy",
    }
    foreign = [
        fills[0] | {"order": order | update}
        for update in (
            {"clientId": "foreign-order"},
            {"accountUid": _FOREIGN},
            {"tradeable": "PF_XBTUSD"},
            {"direction": "Sell"},
            {"clientId": None},
        )
    ]
    page = _events([fills[0], *foreign], continuationToken="next+/=")
    page.headers["Next-Continuation-Token"] = "next+/="
    repeated = _wire(fills[0]) | {"uid": "another-event-for-the-same-execution"}
    log = _whole_log(first_fee, last_fee)
    session = _Session(
        [
            page,
            _events([fills[0]], elements=[repeated], continuationToken="other"),
            _events(fills[1:]),
            _Page(json.dumps(_logs([*log, log[1]]))),
        ]
    )
    _install_transport(monkeypatch, session)
    assert await _lookup(round_) == Decimal(first_fee) + Decimal(last_fee)
    url, headers = session.calls[0].url, session.calls[0].headers
    assert url.host == "demo-futures.kraken.com"
    assert url.path == "/api/history/v3/executions"
    assert int(url.params["since"]) < _TIME < int(url.params["before"])
    assert "Nonce" not in headers
    assert headers["APIKey"] == _KEY
    assert headers["Authent"] == (
        "UC8Kj00IHpIx3KQzR9JIzSsl4rwvdHhk5hN7RrvPRLtvzyROHk4bgM1SNGv2EzDR0SpdRKYacy8bNHvOLYTvXA=="
    )
    assert session.calls[1].url.query.endswith(b"continuation_token=next%2B%2F%3D")
    assert session.calls[3].url.path == "/api/history/v3/account-log"


@pytest.mark.parametrize(
    "problem",
    [
        "partial",
        "none",
        "overfilled",
        "conflict",
        "short",
        "bad-length",
        "full",
        "overflow",
        "repeat-token",
        "token-disagreement",
        "empty-more",
        "page-limit",
        "account",
        "environment",
        "bad-account",
        "bad-json",
        "bad-page",
        "bad-rows",
        "http",
        "bad-request",
        "network",
        "timeout",
        "body-token",
        "fee-text",
        "fee-infinite",
        "timestamp-type",
        "timestamp-outside",
        "quantity",
        "price",
        "no-price",
        "unresolved",
    ],
)
async def test_history_falls_back_when_execution_evidence_is_incomplete(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    problem: str,
) -> None:
    """Keep the estimate when the requested history window is not proven.

    Given: A round and an incomplete, foreign or unavailable execution history.
    When: The command tries to establish the actual fee.
    Then: No real value is returned and no account-log request is made.

    Args:
        monkeypatch: Installs the offline HTTP session and the page boundary for cap cases.
        round_: Journal round selected for reconciliation.
        fills: Invented matches for the opening and closing orders.
        problem: Condition that makes the execution history unusable.
    """
    pages, round_, environment = _execution_problem(monkeypatch, round_, fills, problem)
    session = _Session(pages)
    _install_transport(monkeypatch, session)
    assert await _lookup(round_, environment) is None
    assert all(request.url.path.endswith("/executions") for request in session.calls)


def _execution_problem(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    problem: str,
) -> tuple[list[_Page | BaseException], KeeperRound, KrakenHistoryEnvironment]:
    """Build the selected timeout, malformed response or a round with an unknown outcome."""
    page = _events(fills, continuationToken="same-token")
    if problem == "unresolved":
        opening = replace(round_.openings[0], executed=Decimal(0), outcome=None)
        round_ = replace(round_, openings=(opening,))
    if problem in {"full", "overflow"}:
        monkeypatch.setattr(history, "_EXECUTION_COUNT", 3)
    if problem == "token-disagreement":
        page.headers["Next-Continuation-Token"] = "another-token"
    return (
        _bad_pages(fills, page)[problem],
        round_,
        (
            KrakenHistoryEnvironment.PRODUCTION
            if problem == "environment"
            else KrakenHistoryEnvironment.DEMO
        ),
    )


def _bad_pages(
    fills: list[dict[str, object]], page: _Page
) -> dict[str, list[_Page | BaseException]]:
    """Return invented failure responses keyed by the evidence that failed."""
    return {
        "partial": [_events(fills[:2])],
        "none": [_events([])],
        "full": [_events(fills)],
        "overflow": [_events([*fills, fills[0]], continuationToken="more")],
        "overfilled": [_events([*fills, fills[0] | {"uid": "extra-execution"}])],
        "conflict": [_events([*fills, fills[0] | {"quantity": "0.014"}])],
        "short": [_events(fills, len=4)],
        "bad-length": [_events(fills, len=True)],
        "repeat-token": [page, page],
        "token-disagreement": [page],
        "empty-more": [_events([], continuationToken="another-page")],
        "page-limit": [_events(fills, continuationToken=f"page-{index}") for index in range(4)],
        "account": [_events(fills, accountUid=_FOREIGN)],
        "environment": [_events(fills)],
        "bad-account": [_events(fills, accountUid="bad-uid")],
        "bad-json": [_Page("[")],
        "bad-page": [_Page("[]")],
        "bad-rows": [_events(fills, elements={})],
        "http": [_Page("private-error", status=429)],
        "bad-request": [_Page('{"error":"requiredArgumentMissing"}', status=400)],
        "network": [ConnectError("invented connection failure")],
        "timeout": [TimeoutError()],
        "body-token": [_events(fills, continuationToken=1)],
        "fee-text": [_events([fills[0] | {"orderData": {"fee": "?"}}, *fills[1:]])],
        "fee-infinite": [_events([fills[0] | {"orderData": {"fee": "Infinity"}}, *fills[1:]])],
        "timestamp-type": [_events([fills[0] | {"timestamp": str(_TIME)}, *fills[1:]])],
        "timestamp-outside": [_events([fills[0] | {"timestamp": _TIME - 7_200_000}, *fills[1:]])],
        "quantity": [_events([fills[0] | {"quantity": "0"}, *fills[1:]])],
        "price": [_events([fills[0] | {"price": "0"}, *fills[1:]])],
        "no-price": [_events([fills[0] | {"price": None}, *fills[1:]])],
        "unresolved": [_events(fills)],
    }


@pytest.mark.parametrize(
    "values",
    [
        {"collateral": "FEE"},
        {"asset": "eur"},
        {"asset": None, "collateral": "usd"},
        {"fee": "0.0741", "new_balance": "12.4259"},
        {"fee": "0.075"},
        {"fee": True},
        {"execution": "fill-foreign"},
    ],
)
async def test_history_requires_complete_usd_bookings(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    values: dict[str, object],
) -> None:
    """Check that execution amounts alone cannot prove a USD fee.

    Given: Complete executions, and a log whose first entry in money has another currency or
        none of its own, a fee that only its balance or only its execution has, a damaged fee,
        or another execution.
    When: Kraken's reported fees are compared with the trade bookings.
    Then: The real USD fee stays unknown.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Journal round selected for reconciliation.
        fills: Invented matches for the opening and closing orders.
        values: What is wrong with the entry.
    """
    log = _whole_log()
    log[1] |= values
    session = _Session([_events(fills), _Page(json.dumps(_logs(log)))])
    _install_transport(monkeypatch, session)
    assert await _lookup(round_) is None
    assert len(session.calls) == 2


@pytest.mark.parametrize("status", [200, 400, 401, 403])
async def test_history_denial_has_no_private_details(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    caplog: pytest.LogCaptureFixture,
    status: int,
) -> None:
    """Treat authentication failures as a distinct, redacted outcome.

    Given: Kraken refuses history and includes private data in its error body.
    When: The read checks the HTTP status or Kraken error code.
    Then: The exception carries no payload and the credential is absent from logs and reprs.

    Args:
        monkeypatch: Installs the offline HTTP transport.
        round_: Journal round selected for reconciliation.
        caplog: Records logging from the history read.
        status: HTTP status of the invented denial response.
    """
    body = json.dumps({"error": "authenticationError", "details": _SECRET})
    session = _Session([_Page(body, status)])
    _install_transport(monkeypatch, session)
    credential = KrakenHistoryCredential(KrakenHistoryEnvironment.DEMO, _KEY, _SECRET)
    with pytest.raises(HistoryAccessDeniedError) as error:
        await history.read_round_funding(round_, _BINDING, credential, _NOW)
    assert not error.value.args
    assert error.value.__cause__ is None
    assert _SECRET not in caplog.text + repr(credential) + repr(error.value) + repr(session.calls)
    assert _KEY not in repr(credential)


@pytest.fixture
def log_messages() -> Iterator[list[str]]:
    """Collect what is logged, one text per message."""
    lines: list[str] = []
    sink = logger.add(lambda line: lines.append(line.rstrip("\n")), format="{message}")
    try:
        yield lines
    finally:
        logger.remove(sink)


async def test_funding_reads_every_page_of_the_log(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound, fills: list[dict[str, object]]
) -> None:
    """A finished round gets every booking and execution, with the covered part of the log.

    Given: A round over one full hour and a log that Kraken answers in three pages.
    When: The funding is read hours later.
    Then: Every page starts after the last ID, and the reading is complete. The executions
        have their own prices and the fees of the log.

    Args:
        monkeypatch: Installs the offline HTTP session and a small page.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
    """
    monkeypatch.setattr(history, "_LOG_COUNT", 4)
    log = _whole_log()
    session = _Session([_events(fills), _Page(json.dumps(_logs(log[:4])))])
    session.pages += [_Page(json.dumps(_logs(log[4:]))), _Page(json.dumps(_logs([])))]
    _install_transport(monkeypatch, session)

    reading = await _funding(round_)

    until = _AT + timedelta(hours=3, minutes=2)
    assert reading == RoundFunding(
        round_public_id=round_.first.client_order_id,
        wallet_public_id=_WALLET,
        instrument="ETH-USD-PERP",
        account_digest=_BINDING,
        verdict=FundingVerdict(
            "complete",
            "",
            (
                FundingPosting(75, _AT + timedelta(minutes=60.01), Decimal("-0.0012")),
                FundingPosting(76, _AT + timedelta(minutes=70), Decimal("-0.0003")),
            ),
            tuple(
                RoundExecution(
                    uid,
                    state.order.client_order_id,
                    state.side,
                    state.sent_at,
                    Decimal(size),
                    Decimal("2880.5"),
                    Decimal(fee),
                )
                for uid, state, size, fee in (
                    ("fill-alpha", round_.openings[0], "0.013", "0.074"),
                    ("fill-beta", round_.openings[0], "0.008", "0"),
                    ("fill-gamma", round_.closings[0], "0.021", "-0.109"),
                )
            ),
        ),
        covered_from=_AT - timedelta(hours=1),
        covered_until=until,
        observed_at=_NOW,
    )
    executions, *pages = (dict(call.url.params) for call in session.calls)
    bounds = {
        "since": str(_TIME - 3_600_000),
        "before": str(int(until.timestamp() * 1000) + 1),
        "sort": "asc",
        "count": "4",
    }
    assert executions == bounds | {"tradeable": "PF_ETHUSD", "count": "100"}
    assert pages == [bounds, bounds | {"from": "74"}, bounds | {"from": "78"}]


@pytest.mark.parametrize("missing", [("old_balance", "new_balance"), ("new_balance",)])
async def test_funding_keeps_a_missing_balance_apart_from_an_unchanged_one(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    missing: tuple[str, ...],
) -> None:
    """Two balances that Kraken doesn't name are no proof that nothing was booked.

    Given: The log of a finished round, where the booking of the full hour names no funding
        and at most one of its balances.
    When: The funding is read.
    Then: That hour stays unclear, and only the funding of the closing is in the sum.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
        missing: Balances that the booking leaves out.
    """
    log = _whole_log()
    log[5] = _booking(75, 60.01, info="funding rate change", **dict.fromkeys(missing))
    _install_transport(monkeypatch, _Session([_events(fills), _Page(json.dumps(_logs(log)))]))

    reading = await _funding(round_)

    assert reading is not None
    assert (reading.verdict.status, reading.verdict.reason) == ("partial", "entry_unclear")
    assert reading.verdict.funding_usd == Decimal("-0.0003")


@pytest.mark.parametrize("fee", [{"fee": None}, {}])
async def test_missing_fee_is_no_fee_of_zero(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    fee: dict[str, None],
) -> None:
    """Only a fee that Kraken names can be confirmed.

    Given: A complete log, and an execution that cost less than Kraken can book. Its entry in
        money has an empty fee, or no such field at all, and doesn't change the balance.
    When: The funding is read.
    Then: No execution is confirmed, and nothing is funding. With a named zero it is complete.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
        fee: What the entry has instead of a number.
    """
    fills[1]["orderData"] = {"fee": "0.00004"}
    whole, log = _whole_log(), _whole_log()
    del log[3]["fee"]
    log[3] |= fee
    pages = [_Page(json.dumps(_logs(entries))) for entries in (whole, log)]
    _install_transport(monkeypatch, _Session([_events(fills), pages[0], _events(fills), pages[1]]))

    named, missing = await _funding(round_), await _funding(round_)

    assert named is not None
    assert named.verdict.status == "complete"
    assert missing is not None
    assert missing.verdict == FundingVerdict("unassigned", "trade_unclear")


async def test_round_that_ends_at_a_full_hour_is_read_past_the_next_one(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound, fills: list[dict[str, object]]
) -> None:
    """Our clock and Kraken's can put the same end before and after a full hour.

    Given: A round that ended shortly before 12:00 by our clock and shortly after it by the
        entries of Kraken's log, which holds the last trade and the booking of 13:00.
    When: The funding is read two minutes after 12:00, and then an hour later.
    Then: The first reading waits for another booking. The second one reaches past 13:00 and is
        complete with it, so the round can't stay open for ever.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
    """
    finished = _AT + timedelta(hours=2, seconds=-1)
    ended = replace(round_, finished_at=finished)
    log = _whole_log()
    for entry in log[-2:]:
        entry["date"] = (finished + timedelta(seconds=1.1)).isoformat()
    balance = Decimal(str(log[-2]["new_balance"]))
    last = _booking(
        78,
        180.01,
        info="funding rate change",
        realized_funding="-0.0002",
        old_balance=str(balance),
        new_balance=str(balance - Decimal("0.0002")),
    )
    session = _Session([_events(fills), _Page(json.dumps(_logs(log)))])
    session.pages += [_events(fills), _Page(json.dumps(_logs([*log, last])))]
    _install_transport(monkeypatch, session)

    early = await _funding(ended, _AT + timedelta(hours=2, minutes=2))
    late = await _funding(ended, _AT + timedelta(hours=3, minutes=2, seconds=30))

    assert early is not None
    assert (early.verdict.status, early.verdict.reason) == ("partial", "hour_open")
    assert early.covered_until == early.observed_at
    assert late is not None
    assert late.verdict.status == "complete"
    assert late.verdict.funding_usd == Decimal("-0.0017")
    assert late.covered_until == _AT + timedelta(hours=3, minutes=2)
    assert late.may_replace(early)


async def test_funding_of_an_open_short_round_is_read_until_now(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound
) -> None:
    """A round that isn't finished shows what is booked so far.

    Given: A short round that is still open half an hour after a full hour.
    When: The funding is read.
    Then: The sizes are negative, the log is read until now, and the reading is partial. The
        fee of the opening is confirmed already.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round, whose opening is turned into an open short one.
    """
    now = _AT + timedelta(minutes=90)
    opening = replace(round_.openings[0], side=TradeSideEnum.SELL)
    opened = replace(round_, openings=(opening,), closings=(), finished_at=None)
    fill = {
        "uid": "fill-short",
        "order": {
            "accountUid": _ACCOUNT,
            "tradeable": "PF_ETHUSD",
            "direction": "Sell",
            "clientId": opening.order.client_order_id,
        },
        "quantity": "0.021",
        "price": "2880.5",
        "timestamp": _TIME,
        "orderData": {"fee": "0.03"},
    }
    log = [
        *_traded(5, 0, "fill-short", ("0", "-0.021"), fee="0.03", new_balance="12.47"),
        _booking(
            7,
            60.01,
            info="funding rate change",
            realized_funding="0.002",
            old_balance="12.47",
            new_balance="12.472",
        ),
    ]
    session = _Session([_events([fill]), _Page(json.dumps(_logs(log)))])
    _install_transport(monkeypatch, session)

    reading = await _funding(opened, now)

    assert reading is not None
    assert (reading.verdict.status, reading.verdict.reason) == ("partial", "round_open")
    assert reading.verdict.funding_usd == Decimal("0.002")
    assert reading.verdict.executions is not None
    assert [item.fee_usd for item in reading.verdict.executions] == [Decimal("0.03")]
    assert reading.covered_until == reading.observed_at == now


async def test_funding_needs_every_execution(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound, fills: list[dict[str, object]]
) -> None:
    """The bookings can't be given to the round before its executions are known.

    Given: An execution history that misses the closing.
    When: The funding is read.
    Then: The reading is partial without an amount, and the log isn't asked for.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
    """
    session = _Session([_events(fills[:2])])
    _install_transport(monkeypatch, session)

    reading = await _funding(round_)

    assert reading is not None
    assert reading.verdict == FundingVerdict("partial", "execution_missing")
    assert len(session.calls) == 1


@pytest.mark.parametrize(
    "failure",
    [
        (_Page("private-error", status=429), "Kraken answered HTTP 429"),
        (_Page('{"error":"apiLimitExceeded"}', status=400), "Kraken refused: apiLimitExceeded"),
        (_Page('{"error":"a private account"}', status=400), "Kraken refused: another reason"),
        (_Page('{"error":["a private account"]}', status=400), "Kraken refused: another reason"),
        (ConnectError("a private host"), "ConnectError"),
        (TimeoutError(), "TimeoutError"),
        (AllRoutesQuarantinedError("a private route"), "AllRoutesQuarantinedError"),
        (_Page(json.dumps(_logs([], accountUid=_FOREIGN))), "another account answered"),
        (
            _Page(json.dumps(_logs([], continuationToken="more"))),
            "the account log has pages of another kind",
        ),
        (_Page(json.dumps({"accountUid": _ACCOUNT})), "the list of logs is missing"),
        (
            _Page(json.dumps(_logs([_booking(1, 0, id="1")]))),
            "an entry has no ID or no time zone",
        ),
        (
            _Page(json.dumps(_logs([_booking(1, 0, date="2026-08-24T10:00:00")]))),
            "an entry has no ID or no time zone",
        ),
        (_Page(json.dumps(_logs([_booking(1, 0, date=None)]))), "a text is missing"),
        (_Page(json.dumps(_logs([_booking(1, 0, date="today")]))), "ValueError"),
        (
            _Page(json.dumps(_logs([_booking(1, 0, asset="pf_ethusd", old_balance=None)]))),
            "an entry for a position has no size",
        ),
        (
            _Page(json.dumps(_logs([_booking(1, 0, old_balance=True)]))),
            "a number is missing",
        ),
        (
            _Page(json.dumps(_logs([_booking(1, 0), _booking(1, 1)]))),
            "one log entry came with different values",
        ),
    ],
)
async def test_funding_that_cannot_be_read_is_no_reading(
    monkeypatch: pytest.MonkeyPatch,
    log_messages: list[str],
    round_: KeeperRound,
    fills: list[dict[str, object]],
    failure: tuple[_Page | BaseException, str],
) -> None:
    """A failure or a contradiction stores nothing.

    Given: Complete executions, and an account log that fails, is damaged or contradicts
        itself.
    When: The funding is read.
    Then: There is no reading, and the log says why.

    Args:
        monkeypatch: Installs the offline HTTP session.
        log_messages: What was logged.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
        failure: The answer for the account log, and how the problem is named.
    """
    page, logged = failure
    _install_transport(monkeypatch, _Session([_events(fills), page]))

    assert await _funding(round_) is None
    assert log_messages == [
        f"Futures history: reading {round_.first.client_order_id} failed: {logged}"
    ]


@pytest.mark.parametrize(
    "case",
    [
        (([0, 1, 2, 3], [0, 1]), "the account log goes back"),
        (([0, 1, 2, 3], [0, 1, 2, 3]), "the account log goes back"),
        (([0, 1, 3, 2],), "a full page of the account log isn't in order"),
    ],
)
async def test_funding_needs_pages_that_go_forward(
    monkeypatch: pytest.MonkeyPatch,
    log_messages: list[str],
    round_: KeeperRound,
    fills: list[dict[str, object]],
    case: tuple[tuple[list[int], ...], str],
) -> None:
    """A page that ignores where it should begin can hide everything that follows.

    Given: A log whose second page is the beginning again, short or full, or whose first page
        isn't in order, so that nothing says where the next one has to begin.
    When: The funding is read.
    Then: There is no reading, and the log says why.

    Args:
        monkeypatch: Installs the offline HTTP session and a small page.
        log_messages: What was logged.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
        case: Which entries of the whole log every page has, and how the problem is named.
    """
    pages, logged = case
    monkeypatch.setattr(history, "_LOG_COUNT", 4)
    log = _whole_log()
    answers = [_Page(json.dumps(_logs([log[index] for index in page]))) for page in pages]
    _install_transport(monkeypatch, _Session([_events(fills), *answers]))

    assert await _funding(round_) is None
    assert log_messages == [
        f"Futures history: reading {round_.first.client_order_id} failed: {logged}"
    ]


async def test_funding_gives_up_on_an_endless_log(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound, fills: list[dict[str, object]]
) -> None:
    """A log that never ends isn't read for ever.

    Given: An account log whose pages are always full.
    When: The funding is read.
    Then: The reading stops at the page limit without a result.

    Args:
        monkeypatch: Installs the offline HTTP session and small limits.
        round_: Finished round with its journal.
        fills: Its executions at Kraken.
    """
    monkeypatch.setattr(history, "_LOG_COUNT", 1)
    monkeypatch.setattr(history, "_MAX_LOG_PAGES", 2)
    pages = [_Page(json.dumps(_logs([_booking(index, 0)]))) for index in (1, 2)]
    session = _Session([_events(fills), *pages])
    _install_transport(monkeypatch, session)

    assert await _funding(round_) is None
    assert len(session.calls) == 3


async def test_funding_tells_a_refused_key_from_a_failure(
    monkeypatch: pytest.MonkeyPatch, round_: KeeperRound
) -> None:
    """A key without access to the history needs a person, a damaged one is a failure.

    Given: An answer that refuses the key, and a secret that can't be decoded.
    When: The funding is read.
    Then: The first is raised, the second is no reading and no request.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Finished round with its journal.
    """
    session = _Session([_Page("", status=403)])
    _install_transport(monkeypatch, session)
    with pytest.raises(HistoryAccessDeniedError):
        await _funding(round_)

    assert await _funding(round_, secret="invalid base64!") is None
    assert len(session.calls) == 1
