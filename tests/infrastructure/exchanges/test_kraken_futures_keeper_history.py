"""Verify finished-round fee evidence with invented Kraken Futures responses."""

import json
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

_WALLET = "12345678-1000-4000-8000-000000000001"
_ACCOUNT = "12345678-1000-4000-8000-000000000002"
_FOREIGN = "12345678-1000-4000-8000-000000000003"
_AT = datetime(2026, 8, 24, 10, tzinfo=UTC)
_TIME = int(_AT.timestamp() * 1000)
_KEY = "invented-history-key"
_SECRET = "dGVzdC1zZWNyZXQ="


@pytest.fixture
def round_() -> KeeperRound:
    """Build a finished round with two recorded executions."""
    scope = KeeperScope(_WALLET, "live", "ETH-USD-PERP")
    opening = KeeperOrder(scope, _AT.date(), 0, "open", 1)
    closing = KeeperOrder(scope, _AT.date(), 0, "close", 1)
    size = Decimal("0.021")
    end = _AT + timedelta(minutes=10)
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


def _log_entry(uid: str, fee: float | int, **extra: object) -> dict[str, object]:
    """Build an invented account-log entry with an explicit fee and currency."""
    entry: dict[str, object] = {
        "info": "futures trade",
        "execution": uid,
        "fee": fee,
        "collateral": "usd",
        "contract": "PF_ETHUSD",
    }
    return entry | extra


def _log(*entries: dict[str, object]) -> _Page:
    """Encode a complete account-log page."""
    return _Page(json.dumps({"accountUid": _ACCOUNT, "logs": entries}))


async def _lookup(
    round_: KeeperRound, environment: KrakenHistoryEnvironment = KrakenHistoryEnvironment.DEMO
) -> Decimal | None:
    """Read with a fake key and a demo-bound account digest."""
    binding = keeper_account_digest(_ACCOUNT, "demo")
    return await history.read_round_fee(
        round_, binding, KrakenHistoryCredential(environment, _KEY, _SECRET)
    )


async def test_history_skips_finished_round_with_missing_close(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
) -> None:
    """Keep the round fee unknown when a closing execution is missing from the journal.

    Given: History includes the first close but the journal records only an empty retry.
    When: The keeper finishes the round and requests its actual fee.
    Then: The client skips history instead of reporting only the opening fee.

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
    logs = _log(
        _log_entry("fill-alpha", 0.074),
        _log_entry("fill-beta", 0),
        _log_entry("fill-gamma", -0.109),
    )
    session = _Session([_events(fills), logs])
    _install_transport(monkeypatch, session)
    assert await _lookup(finished) is None
    assert not session.calls


@pytest.mark.parametrize("fees", [(0.074, -0.109), (0, 0)])
async def test_history_deduplicates_and_preserves_signed_fees(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    fees: tuple[float, float],
) -> None:
    """Compare a complete round using only its signed, currency-proven executions.

    Given: Several pages containing a repeated execution and unrelated executions and bookings.
    When: The bounded history requests retrieve all executions and their currency evidence.
    Then: The client sums each fill once with Decimal and keeps zero and rebates as real values.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Journal round selected for reconciliation.
        fills: Invented matches for the opening and closing orders.
        fees: Opening charge and closing rebate or verified zero amounts.
    """
    first_fee, last_fee = fees
    fills[0]["orderData"] = {"fee": str(first_fee)}
    fills[2]["orderData"] = {"fee": str(last_fee)}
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
    session = _Session(
        [
            page,
            _events([fills[0]], elements=[repeated], continuationToken="other"),
            _events(fills[1:]),
            _log(
                _log_entry("fill-alpha", first_fee),
                _log_entry("fill-beta", 0),
                _log_entry("fill-gamma", last_fee),
                _log_entry("fill-alpha", first_fee),
                _log_entry("fill-alpha", 2, info="funding rate change"),
                _log_entry("fill-alpha", 3, contract="PF_XBTUSD"),
                _log_entry("foreign-exec", 2),
                _log_entry("fill-alpha", 3) | {"fee": None},
                _log_entry("unused", 2, info="funding rate change") | {"execution": None},
            ),
        ]
    )
    _install_transport(monkeypatch, session)
    assert await _lookup(round_) == Decimal(str(first_fee)) + Decimal(str(last_fee))
    url, headers = session.calls[0].url, session.calls[0].headers
    assert url.host == "demo-futures.kraken.com"
    assert url.path == "/api/history/v3/executions"
    assert int(url.params["since"]) < _TIME < int(url.params["before"])
    assert "Nonce" not in headers
    assert headers["APIKey"] == _KEY
    assert headers["Authent"] == (
        "p8dqOCbMPA62TUdvSjHfaua7LO08z6z+A4swwTrsefhjdUu8dJj1806mk14vlZevZuwspQRKNjLqJow6tTcYjw=="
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
        "unresolved",
        "long",
        "unfinished",
        "dry-run",
        "secret",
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
    if problem == "secret":
        invalid = KrakenHistoryCredential(environment, _KEY, "invalid base64!")
        found = await history.read_round_fee(round_, "unused", invalid)
    else:
        found = await _lookup(round_, environment)
    assert found is None
    assert all(request.url.path.endswith("/executions") for request in session.calls)


def _execution_problem(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    problem: str,
) -> tuple[list[_Page | BaseException], KeeperRound, KrakenHistoryEnvironment]:
    """Build the selected timeout, malformed response or inappropriate round."""
    page = _events(fills, continuationToken="same-token")
    valid_order = round_.openings[0]
    variants = {
        "long": replace(round_, finished_at=_AT + timedelta(days=3)),
        "unfinished": replace(round_, finished_at=None),
        "dry-run": replace(
            round_,
            openings=(
                replace(
                    valid_order,
                    order=replace(
                        valid_order.order, scope=replace(round_.first.scope, mode="dry_run")
                    ),
                ),
            ),
        ),
        "unresolved": replace(
            round_, openings=(replace(valid_order, executed=Decimal(0), outcome=None),)
        ),
    }
    if problem in {"full", "overflow"}:
        monkeypatch.setattr(history, "_EXECUTION_COUNT", 3)
    if problem == "token-disagreement":
        page.headers["Next-Continuation-Token"] = "another-token"
    return (
        _bad_pages(fills, page)[problem],
        variants.get(problem, round_),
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
        "timestamp-outside": [_events([fills[0] | {"timestamp": _TIME - 300000}, *fills[1:]])],
        "quantity": [_events([fills[0] | {"quantity": "0"}, *fills[1:]])],
        "unresolved": [],
        "long": [],
        "unfinished": [],
        "dry-run": [],
        "secret": [],
    }


@pytest.mark.parametrize(
    "problem", ["currency", "missing", "full", "continued", "different-fee", "bad-fee"]
)
async def test_history_requires_complete_usd_bookings(
    monkeypatch: pytest.MonkeyPatch,
    round_: KeeperRound,
    fills: list[dict[str, object]],
    problem: str,
) -> None:
    """Check that execution amounts alone cannot prove a USD fee.

    Given: Complete executions with incomplete or conflicting account-log evidence.
    When: Kraken's reported fees are compared with the trade bookings.
    Then: The real USD fee stays unknown.

    Args:
        monkeypatch: Installs the offline HTTP session.
        round_: Journal round selected for reconciliation.
        fills: Invented matches for the opening and closing orders.
        problem: Condition that makes a trade booking unusable.
    """
    beta = _log_entry("fill-beta", 0)
    gamma = _log_entry("fill-gamma", -0.109)
    alpha = _log_entry("fill-alpha", 0.074)
    logs = {
        "currency": _log(alpha | {"collateral": "FEE"}, beta, gamma),
        "missing": _log(beta, gamma),
        "full": _log(*([alpha] * 48), beta, gamma),
        "continued": replace(_log(alpha, beta, gamma), headers={"Next-Continuation-Token": "more"}),
        "different-fee": _log(alpha | {"fee": 0.075}, beta, gamma),
        "bad-fee": _log(alpha | {"fee": True}, beta, gamma),
    }
    session = _Session([_events(fills), logs[problem]])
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
        await history.read_round_fee(round_, keeper_account_digest(_ACCOUNT, "demo"), credential)
    assert not error.value.args
    assert error.value.__cause__ is None
    assert _SECRET not in caplog.text + repr(credential) + repr(error.value) + repr(session.calls)
    assert _KEY not in repr(credential)
