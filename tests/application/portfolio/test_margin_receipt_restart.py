"""Exercise frozen Kraken windows across observer passes and committed SQLite receipts."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest

from snapper.application.portfolio import kraken_margin_ledger
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.data.models import Base
from snapper.data.models import PortfolioDriftEpisode
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges import kraken_ledger
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from snapper.infrastructure.exchanges.kraken_ledger import parse_ledgers_cursor_payload
from tests.application.portfolio.test_kraken_margin_ledger_observer import _BOUNDARY_AT
from tests.application.portfolio.test_kraken_margin_ledger_observer import _CREDENTIAL
from tests.application.portfolio.test_kraken_margin_ledger_observer import _END
from tests.application.portfolio.test_kraken_margin_ledger_observer import _PASS
from tests.application.portfolio.test_kraken_margin_ledger_observer import _SESSION
from tests.application.portfolio.test_kraken_margin_ledger_observer import _START
from tests.application.portfolio.test_kraken_margin_ledger_observer import _entry
from tests.application.portfolio.test_kraken_margin_ledger_observer import _page
from tests.application.portfolio.test_kraken_margin_ledger_observer import _Reader
from tests.application.portfolio.test_kraken_margin_ledger_observer import _request

_BOUNDS = (_START - 1, _END)


class _MalformedReply(_Reader):
    """Deliver a legacy count to Kraken's native cursor response parser."""

    async def read_venue_ledger_cursor_page(
        self, start: int, end: int, cursor: str | None = None
    ) -> KrakenLedgerCursorPage:
        """Record a dispatched request and let the native decoder reject the reply."""
        self.calls.append((start, end, cursor))
        return parse_ledgers_cursor_payload({"error": [], "result": {"ledger": {}, "count": 0}})


@dataclass(frozen=True)
class _Account:
    """Keep the original wallet while each pass reloads its own committed cursor."""

    repo: SQLAlchemyRepository
    wallet: str


@pytest.fixture
async def account() -> AsyncIterator[_Account]:
    """Set up a margin-ledger account in an isolated database."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:", caller_disposes=True)
    models = (
        Wallet,
        PortfolioReconciliationMethodConfig,
        PortfolioReconciliationObservation,
        PortfolioReconciliationState,
        PortfolioDriftEpisode,
        VenueLedgerCursor,
        VenueLedgerEntry,
        VenueLedgerWindowObservation,
    )
    try:
        async with repo.engine.begin() as connection:
            tables = [Base.metadata.tables[model.__tablename__] for model in models]
            await connection.run_sync(Base.metadata.create_all, tables=tables)
        row = await repo.create_wallet("ledger", None, False, _SESSION, 1, _BOUNDARY_AT)
        wallet = row["public_id"]
        await repo.set_portfolio_reconciliation_method_config(
            wallet, "kraken", "live", "margin_ledger_replay", _SESSION, 2, _BOUNDARY_AT
        )
        yield _Account(repo, wallet)
    finally:
        await repo.engine.dispose()


async def _observe(
    account: _Account, reader: _Reader, minute: int, *, pause_after_balance: bool = False
) -> MarginLedgerPass:
    """Advance the observer and page clocks while leaving the persisted wire bounds untouched."""
    started = _PASS + timedelta(minutes=minute)
    request = replace(
        _request(account.repo, reader),
        wallet_public_id=account.wallet,
        credential_revision=replace(_CREDENTIAL, wallet_public_id=account.wallet),
        pass_started_at=started,
        pause_check=lambda: pause_after_balance and reader.balance_calls > 0,
    )
    with (
        patch.object(kraken_margin_ledger, "datetime", wraps=datetime) as observer,
        patch.object(kraken_ledger, "datetime", wraps=datetime) as collector,
    ):
        observer.now.side_effect = [started, started + timedelta(milliseconds=500)]
        collector.now.side_effect = [
            started + timedelta(milliseconds=offset) for offset in (10, 20, 30, 40)
        ]
        receipt = await run_kraken_margin_ledger_observation(request)
    assert receipt is not None and receipt.window_end_second == _END
    assert reader.identity_calls == reader.balance_calls == 1
    return receipt


async def _proof(account: _Account, receipt: MarginLedgerPass) -> NativeWindowProof:
    """Require the full history from the original account witness in a new session."""
    async with account.repo.session() as session:
        return await load_margin_receipt_proof(
            session, account.wallet, receipt, since=_BOUNDARY_AT, settle_margin_seconds=Decimal(60)
        )


@pytest.mark.parametrize("event", ["pause", "timeout", "malformed"])
@pytest.mark.parametrize("resume", [False, True])
async def test_observer_restarts_frozen_window_after_no_accepted_page(
    account: _Account, event: str, resume: bool
) -> None:
    """Keep a known cursor gap distinct from a pause or timeout without a page.

    Given: The first ledger request pauses before dispatch, times out or returns a malformed reply.
    When: A fresh root retries the frozen window and completes directly or via continuation.
    Then: Only zero-page backlogs can be superseded and every genuine page is retained.
    """
    if event == "malformed":
        initial = _MalformedReply()
    else:
        initial = _Reader(ledger_error=TimeoutError() if event == "timeout" else None)
    first = await _observe(account, initial, 0, pause_after_balance=event == "pause")
    assert initial.calls == ([] if event == "pause" else [(*_BOUNDS, None)])
    assert first.evidence_status == (
        "ledger_cursor_gap" if event == "malformed" else "ledger_backlog"
    )
    assert not (await _proof(account, first)).certified
    cursor = await account.repo.get_venue_ledger_cursor(account.wallet, "kraken", "live")
    assert cursor is not None and cursor.native_resume is not None
    assert cursor.api_points_used == (2 if event == "pause" else 4)
    assert cursor.native_resume.next_token is None and not cursor.native_resume.seen_tokens
    async with account.repo.session() as session:
        empty = await session.get(VenueLedgerWindowObservation, first.observation_id)
        assert empty is not None and empty.received_count == 0
        assert empty.previous_observation_id is None and json.loads(empty.pages_json)["pages"] == []

    pages = [_page(_entry("first", _START + 1), cursor="more" if resume else None)]
    if resume:
        pages.append(_page(_entry("second", _START + 2), cursor="last"))
    retry = _Reader(pages)
    root = await _observe(account, retry, 1)
    assert retry.calls == [(*_BOUNDS, None)] + ([(*_BOUNDS, "more")] if resume else [])
    async with account.repo.session() as session:
        fresh = await session.get(VenueLedgerWindowObservation, root.observation_id)
        assert fresh is not None and fresh.previous_observation_id is None
    if resume:
        assert root.evidence_status == "ledger_backlog"
        assert not (await _proof(account, root)).certified
        continuation = _Reader([_page(_entry("third", _END))])
        terminal = await _observe(account, continuation, 2)
        assert continuation.calls == [(*_BOUNDS, "last")]
        async with account.repo.session() as session:
            final = await session.get(VenueLedgerWindowObservation, terminal.observation_id)
            assert final is not None and final.previous_observation_id == root.observation_id
    else:
        terminal = root
    assert terminal.evidence_status is None
    proof = await _proof(account, terminal)
    if event == "malformed":
        assert not proof.certified
    else:
        assert proof.certified and proof.chain_terminal_ids == (terminal.observation_id,)
        assert (proof.wire_start_second, proof.wire_end_second) == _BOUNDS
        assert proof.witness_since == _BOUNDARY_AT
        assert [row.venue_ledger_id for row in proof.postings] == (
            ["first", "second", "third"] if resume else ["first"]
        )
