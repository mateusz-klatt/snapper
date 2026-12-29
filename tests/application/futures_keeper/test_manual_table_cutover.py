"""End-to-end and branch tests for cutting manual live keeper tests to ``futures_keeper_requests``."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import text

import snapper.data.native_account_identity_store as identity_store
import snapper.data.native_account_read_store as read_store
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_INVALID_IDENTITY
from snapper.core.futures_keeper_requests import REQUEST_INVALID_PAYLOAD
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Symbol
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.native_account_identity_store import retain_native_account_identity
from snapper.data.native_account_read_store import begin_native_account_read
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
ACTOR = "01975a8b-3c7d-7000-8000-dddddddddddd"
SESSION = "01975a8b-3c7d-7000-8000-cccccccccccc"
SIZE = Decimal("0.005")


class _FixedDateTime:
    """Provide deterministic UTC clocks to native identity proof writers in SQLite fixtures."""

    def __init__(self, moment: datetime) -> None:
        """Remember the timestamp returned by ``now``."""
        self._moment = moment

    def now(self, zone: object) -> datetime:
        """Return the fixed aware UTC instant."""
        assert zone is UTC
        return self._moment


async def _seed_identity_proof(
    repository: SQLAlchemyRepository,
    wallet_id: str,
    account_uid: str,
    *,
    seq_base: int = 1,
) -> str:
    """Persist a real wallet, credential, read attempt, and retained native identity proof."""
    cred_id = str(uuid7())
    cred_at = MIDNIGHT - timedelta(days=1)
    async with repository.session() as session:
        session.add_all(
            [
                Wallet(
                    public_id=wallet_id,
                    session_id=SESSION,
                    sequence_id=seq_base,
                    timestamp=cred_at,
                    known_to=KNOWN_TO_MAX,
                    label=f"futures-live-{seq_base}",
                    is_paper=False,
                ),
                WalletCredential(
                    public_id=cred_id,
                    session_id=SESSION,
                    sequence_id=seq_base + 1,
                    timestamp=cred_at,
                    known_to=KNOWN_TO_MAX,
                    wallet_public_id=wallet_id,
                    exchange="kraken_futures",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture-only",
                ),
            ]
        )
        await session.commit()
    selection = ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment="production",
        credential_public_id=cred_id,
        credential_timestamp=cred_at,
        public_api_origin="https://futures.kraken.com",
    )
    attempt_id = str(uuid7())
    await begin_native_account_read(
        repository,
        selection,
        ExecutionEvidenceIdentity(
            public_id=attempt_id, session_id=SESSION, sequence_id=seq_base + 2
        ),
    )
    observation = NativeAccountPublicIdentity.model_validate(
        {
            "client_selection": selection,
            "account_uid": account_uid,
            "general_access": "READ_ONLY",
            "transfer_access": "NO_ACCESS",
            "request_started_at": MIDNIGHT,
            "observed_at": MIDNIGHT,
        }
    )
    proof = await retain_native_account_identity(
        repository,
        attempt_id,
        observation,
        ExecutionEvidenceIdentity(
            public_id=str(uuid7()), session_id=SESSION, sequence_id=seq_base + 3
        ),
    )
    return proof.public_id


async def _seed_candle(repository: SQLAlchemyRepository, contract: str, close_price: float) -> None:
    """Persist one active Kraken Futures candle supplying a stored reference price."""
    symbol = Symbol(
        native_symbol=contract,
        base=contract[:3],
        quote="USD",
        created_at=MIDNIGHT,
        timestamp=MIDNIGHT,
        known_to=KNOWN_TO_MAX,
        session_id=SESSION,
        sequence_id=50,
    )
    async with repository.session() as session:
        session.add(symbol)
        await session.commit()
    _, inst_id = await repository.ensure_instrument(
        symbol.public_id, ExchangeEnum.KRAKEN_FUTURES, SESSION, 51, MIDNIGHT
    )
    async with repository.session() as session:
        session.add(
            Candle(
                instrument_public_id=inst_id,
                open_at=MIDNIGHT,
                timeframe="1m",
                open=close_price,
                high=close_price,
                low=close_price,
                close=close_price,
                volume=1.0,
                source="native",
                complete=True,
                timestamp=MIDNIGHT,
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=52,
            )
        )
        await session.commit()


@pytest.fixture
async def live_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[SQLAlchemyRepository, FakeSettings, KeeperTables]]:
    """Create a real SQLite DB with retained live Kraken Futures identity proof and settings."""
    clock = _FixedDateTime(MIDNIGHT)
    monkeypatch.setattr(identity_store, "datetime", clock)
    monkeypatch.setattr(read_store, "datetime", clock)
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'cutover.db').as_posix()}")
    await repo.create_all()
    settings = FakeSettings()
    settings.values |= {
        LIVE_TRADING_MODE: "enabled",
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET, BTC: TARGET},
    }
    try:
        yield repo, settings, KeeperTables(repo, settings)
    finally:
        await repo.engine.dispose()


def _live_request(
    side: TradeSideEnum | None = BUY,
    *,
    instrument: str = ETH,
    size: Decimal | None = SIZE,
    asked_at: datetime = at("09:30"),
) -> KeeperRequest:
    """Build one live operator request for durable table cutover tests."""
    return KeeperRequest(
        instrument=instrument,
        mode="live",
        side=side,
        size=None if side is None else size,
        asked_at=asked_at,
        asked_by=ACTOR,
    )


async def test_real_sqlite_manual_open_idempotency_and_child_close_lifecycle(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Run live manual open, idempotent retry, and child close exclusively via ``futures_keeper_requests``.

    Given:
        A real SQLite repository with a stored Kraken Futures identity proof and candle price.
    When:
        An administrator submits a live test with an idempotency key, retries it, the real loop
        executes it, and then the administrator closes it with a close idempotency key.
    Then:
        ``futures_keeper_request`` stays None, the same idempotency key never sends a second
        order, status shows the durable request, and both open and child close end ``closed``.
    """
    repo, settings, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))
    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    original_send = kraken.send

    async def send_with_record_check(record: KeeperRecord) -> object:
        """Let ``FakeKraken`` verify against records already committed in SQLite."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record)

    kraken.send = send_with_record_check

    async def wait(seconds: float) -> None:
        """Advance clock and run one real keeper pass."""
        assert seconds == 5
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    lines: list[str] = []
    desk = KeeperDesk(tables, clock, wait, lines.append)

    answer = await desk.start_test(_live_request(), idempotency_key="open-k1")
    assert answer.startswith("The test holds 0.005 ETH-USD-PERP (buy).")
    assert settings.values.get(FUTURES_KEEPER_REQUEST) is None
    assert len(kraken.sent) == 1
    assert not kraken.forbidden

    replayed = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="open-k1", reference_price=None, now=clock()
    )
    assert replayed.status == "open"
    shown = describe(await desk.read(), clock())
    assert isinstance(shown["manual_requests"], list) and len(shown["manual_requests"]) == 1

    with pytest.raises(KeeperRequestConflictError) as mismatch:
        await tables.enqueue_manual_open(
            _live_request(side=SELL), idempotency_key="open-k1", reference_price=PRICE, now=clock()
        )
    assert mismatch.value.code == REQUEST_IDEMPOTENCY_CONFLICT

    with pytest.raises(KeeperRequestError, match="already|another|active|still has"):
        await desk.start_test(
            _live_request(instrument=BTC, size=Decimal("0.0002")),
            idempotency_key="open-k2",
            reference_price=PRICE,
        )

    clock.now += timedelta(minutes=2)
    assert await desk.close(_live_request(None), idempotency_key="close-k1") == (
        "The position is closed."
    )
    assert settings.values.get(FUTURES_KEEPER_REQUEST) is None
    assert len(kraken.sent) == 2

    replayed_close = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key="close-k1", now=clock()
    )
    assert replayed_close is not None and replayed_close.status == "closed"
    with pytest.raises(KeeperRequestConflictError):
        await tables.enqueue_manual_close(BTC, ACTOR, idempotency_key="close-k1", now=clock())
    with pytest.raises(KeeperRequestConflictError):
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="open-k1", now=clock())

    assert await desk.start_test(_live_request(), idempotency_key="open-k1") == (
        "The test is already closed."
    )
    assert len(kraken.sent) == 2
    kraken.send = original_send


async def test_real_sqlite_binding_price_and_claim_guards(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Enforce existing identity proof, price, sizing, and atomic manual claim guards.

    Given:
        A fresh SQLite repository with no proofs, multiple proofs, corrupt proofs, or missing
        stored market prices.
    When:
        ``enqueue_manual_open`` or ``claim_live_opening`` runs under each defective condition.
    Then:
        Every invalid input fails closed without creating new account bindings or orders.
    """
    repo, _, tables = live_db
    with pytest.raises(KeeperRequestValidationError) as no_side:
        await tables.enqueue_manual_open(
            _live_request(None), idempotency_key="bad-1", reference_price=PRICE, now=at("09:30")
        )
    assert no_side.value.code == REQUEST_INVALID_PAYLOAD

    with pytest.raises(KeeperRequestValidationError) as no_proof:
        await tables.enqueue_manual_open(
            _live_request(), idempotency_key="no-proof", reference_price=PRICE, now=at("09:30")
        )
    assert no_proof.value.code == REQUEST_INVALID_IDENTITY

    proof_id = await _seed_identity_proof(repo, WALLET, str(uuid7()), seq_base=1)
    with pytest.raises(KeeperRequestValidationError) as no_price:
        await tables.enqueue_manual_open(
            _live_request(), idempotency_key="no-price", reference_price=None, now=at("09:30")
        )
    assert no_price.value.code == REQUEST_INVALID_PAYLOAD

    await _seed_candle(repo, BTC, 0.0)
    with pytest.raises(KeeperRequestValidationError):
        await tables.enqueue_manual_open(
            _live_request(instrument=BTC, size=Decimal("0.0001")),
            idempotency_key="zero-candle",
            reference_price=None,
            now=at("09:30"),
        )

    opened = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="ok-1", reference_price=PRICE, now=at("09:30")
    )
    assert await tables.find_manual_request(ACTOR, "ok-1") == opened
    assert await tables.find_manual_request(ACTOR, "missing") is None
    assert await tables.get_manual_request(opened.public_id) == opened
    assert await tables.get_manual_request("not-a-uuid") is None

    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 1, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, SIZE, at("09:31"), ends_at=at("10:31"))
    wrong_contract = replace(sent, order=KeeperOrder(scope_of(BTC), MIDNIGHT.date(), 1, "open", 1))
    assert not await tables.claim_live_opening(wrong_contract, manual_request_id=opened.public_id)
    assert not await tables.claim_live_opening(sent, manual_request_id=str(uuid7()))
    expired_sent = replace(sent, happened_at=at("09:40"))
    assert not await tables.claim_live_opening(expired_sent, manual_request_id=opened.public_id)
    assert await tables.claim_live_opening(sent, manual_request_id=opened.public_id)
    assert not await tables.claim_live_opening(sent, manual_request_id=opened.public_id)
    wrong_round = replace(sent, order=KeeperOrder(scope_of(), MIDNIGHT.date(), 2, "open", 1))
    assert not await tables.claim_live_opening(wrong_round, manual_request_id=opened.public_id)

    await _seed_identity_proof(repo, str(uuid7()), str(uuid7()), seq_base=20)
    with pytest.raises(KeeperRequestValidationError) as multi:
        await tables.enqueue_manual_open(
            _live_request(), idempotency_key="multi", reference_price=PRICE, now=at("09:32")
        )
    assert multi.value.code == REQUEST_INVALID_IDENTITY

    async with repo.session() as session:
        await session.execute(text("DROP TRIGGER native_account_identity_proofs_reject_update"))
        await session.execute(
            text(
                "UPDATE native_account_identity_proofs SET canonical_payload = 'corrupt' "
                "WHERE public_id = :pid"
            ),
            {"pid": proof_id},
        )
        await session.commit()
    with pytest.raises(KeeperRequestValidationError) as corrupt:
        await tables.enqueue_manual_open(
            _live_request(), idempotency_key="ok-1", reference_price=PRICE, now=at("09:32")
        )
    assert corrupt.value.code == REQUEST_INVALID_IDENTITY


async def test_real_sqlite_sync_covers_expiry_conflict_and_no_fill_settlements(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Exercise expiry, strategy conflict, venue-unknown, and no-fill settlements on SQLite.

    Given:
        Real durable manual open rows in ``futures_keeper_requests``.
    When:
        ``sync_manual_requests`` receives dry-run, empty, overdue, strategy-conflict,
        venue-unknown, expired, refused, and unanswered rounds.
    Then:
        Every row transitions to the exact lifecycle state dictated by the round facts.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))

    await tables.sync_manual_requests(scope_of(mode="dry_run"), (), at("09:30"))
    await tables.sync_manual_requests(scope_of(), (), at("09:30"))

    overdue = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="overdue", reference_price=PRICE, now=at("09:30")
    )
    await tables.sync_manual_requests(scope_of(), (), at("09:31"))
    assert (await tables.get_manual_request(overdue.public_id)) is not None
    await tables.sync_manual_requests(scope_of(), (), at("09:36"))
    refreshed = await tables.get_manual_request(overdue.public_id)
    assert refreshed is not None and refreshed.status == "expired"

    conflict = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="conflict", reference_price=PRICE, now=at("09:37")
    )
    strat_order = KeeperOrder(scope_of(), MIDNIGHT.date(), 0, "open", 1)
    strat_round = read_rounds(
        [
            KeeperRecord(strat_order, SENT, BUY, LOT, at("09:38"), PRICE, ends_at=at("15:00")),
            KeeperRecord(strat_order, ACCEPTED, BUY, LOT, at("09:38"), PRICE),
        ]
    )
    await tables.sync_manual_requests(scope_of(), strat_round, at("09:38"))
    conflict_after = await tables.get_manual_request(conflict.public_id)
    assert conflict_after is not None and conflict_after.status == "refused"
    assert conflict_after.refusal_code == "strategy_conflict"

    for idx, (key, outcome, expected_status) in enumerate(
        (
            ("no-fill-expired", EXPIRED, "expired"),
            ("no-fill-refused", REFUSED, "refused"),
            ("no-fill-none", None, "expired"),
        ),
        start=10,
    ):
        req = await tables.enqueue_manual_open(
            _live_request(), idempotency_key=key, reference_price=PRICE, now=at("09:40")
        )
        order = KeeperOrder(scope_of(), MIDNIGHT.date(), idx, "open", 1)
        sent = KeeperRecord(order, SENT, BUY, SIZE, at("09:40"), PRICE, ends_at=at("10:40"))
        assert await tables.claim_live_opening(sent, manual_request_id=req.public_id)
        await tables.sync_manual_requests(scope_of(), (), at("09:40:05"))
        if outcome is None:
            unknown_rounds = read_rounds([sent])
            await tables.sync_manual_requests(scope_of(), unknown_rounds, at("09:40:05"))
            await tables.sync_manual_requests(scope_of(), unknown_rounds, at("09:40:30"))
            unk = await tables.get_manual_request(req.public_id)
            assert unk is not None and unk.status == "venue_unknown"
            assert (
                await tables.enqueue_manual_close(
                    ETH, ACTOR, idempotency_key=f"c-{key}", now=at("09:40:35")
                )
            ) is not None
        records = [sent]
        if outcome is not None:
            records.append(KeeperRecord(order, outcome, BUY, Decimal(0), at("09:40:10")))
        records.append(KeeperRecord(order, FINISHED, BUY, Decimal(0), at("09:41:10")))
        await tables.sync_manual_requests(scope_of(), read_rounds(records), at("09:41:15"))
        done = await tables.get_manual_request(req.public_id)
        assert done is not None and done.status == expected_status


async def test_real_sqlite_sync_covers_auto_close_and_child_close_transitions(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Exercise auto-closing and child-closing states on real SQLite rows.

    Given:
        Opened manual rows in ``futures_keeper_requests`` with and without a child close row.
    When:
        ``sync_manual_requests`` observes open, closing, repeated closing, and finished rounds.
    Then:
        Both standalone and child-close rows advance cleanly through ``closing`` to ``closed``.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))

    auto = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="auto-close", reference_price=PRICE, now=at("10:00")
    )
    a_order = KeeperOrder(scope_of(), MIDNIGHT.date(), 50, "open", 1)
    a_close = KeeperOrder(scope_of(), MIDNIGHT.date(), 50, "close", 1)
    a_sent = KeeperRecord(a_order, SENT, BUY, SIZE, at("10:00"), PRICE, ends_at=at("11:00"))
    a_acc = KeeperRecord(a_order, ACCEPTED, BUY, SIZE, at("10:00"), PRICE)
    a_csent = KeeperRecord(a_close, SENT, SELL, SIZE, at("11:00"), PRICE)
    a_cacc = KeeperRecord(a_close, ACCEPTED, SELL, SIZE, at("11:00"), PRICE)
    a_fin = KeeperRecord(a_order, FINISHED, BUY, Decimal(0), at("11:01"))
    assert await tables.claim_live_opening(a_sent, manual_request_id=auto.public_id)
    await tables.sync_manual_requests(scope_of(), read_rounds([a_sent, a_acc]), at("10:01"))
    await tables.sync_manual_requests(
        scope_of(), read_rounds([a_sent, a_acc, a_csent]), at("11:00:05")
    )
    await tables.sync_manual_requests(
        scope_of(), read_rounds([a_sent, a_acc, a_csent]), at("11:00:10")
    )
    closing_view = await tables.get_manual_request(auto.public_id)
    assert closing_view is not None and closing_view.status == "closing"
    await tables.sync_manual_requests(
        scope_of(), read_rounds([a_sent, a_acc, a_csent, a_cacc, a_fin]), at("11:01:05")
    )
    closed_view = await tables.get_manual_request(auto.public_id)
    assert closed_view is not None and closed_view.status == "closed"

    parent = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="child-open", reference_price=PRICE, now=at("11:05")
    )
    c_order = KeeperOrder(scope_of(), MIDNIGHT.date(), 51, "open", 1)
    c_close = KeeperOrder(scope_of(), MIDNIGHT.date(), 51, "close", 1)
    c_sent = KeeperRecord(c_order, SENT, BUY, SIZE, at("11:05"), PRICE, ends_at=at("12:05"))
    c_acc = KeeperRecord(c_order, ACCEPTED, BUY, SIZE, at("11:05"), PRICE)
    c_csent = KeeperRecord(c_close, SENT, SELL, SIZE, at("11:10"), PRICE)
    c_cacc = KeeperRecord(c_close, ACCEPTED, SELL, SIZE, at("11:10"), PRICE)
    c_fin = KeeperRecord(c_order, FINISHED, BUY, Decimal(0), at("11:11"))
    assert await tables.claim_live_opening(c_sent, manual_request_id=parent.public_id)
    await tables.sync_manual_requests(scope_of(), read_rounds([c_sent, c_acc]), at("11:06"))
    child = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key="child-close", now=at("11:09")
    )
    assert child is not None and child.action == "close"
    await tables.sync_manual_requests(scope_of(), read_rounds([c_sent, c_acc]), at("11:09:05"))
    await tables.sync_manual_requests(
        scope_of(), read_rounds([c_sent, c_acc, c_csent]), at("11:10:05")
    )
    await tables.sync_manual_requests(
        scope_of(), read_rounds([c_sent, c_acc, c_csent]), at("11:10:10")
    )
    child_closing = await tables.get_manual_request(child.public_id)
    assert child_closing is not None and child_closing.status == "closing"
    await tables.sync_manual_requests(
        scope_of(), read_rounds([c_sent, c_acc, c_csent, c_cacc, c_fin]), at("11:11:05")
    )
    child_closed = await tables.get_manual_request(child.public_id)
    assert child_closed is not None and child_closed.status == "closed"


async def test_real_sqlite_cancel_queued_open_and_empty_close_fallback(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Cancel a queued manual open cleanly and return None when no manual open is active.

    Given:
        A queued manual open row in SQLite followed by an empty live slot.
    When:
        ``enqueue_manual_close`` runs once on the queued row and again once none is active.
    Then:
        The queued open is refused as ``operator_cancelled`` and the empty slot returns None.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    cancelled = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cancel-me", reference_price=PRICE, now=at("11:05")
    )
    cancel_view = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key="cancel-key", now=at("11:05:10")
    )
    assert cancel_view is not None and cancel_view.status == "refused"
    assert cancel_view.refusal_code == "operator_cancelled"
    assert (
        await tables.enqueue_manual_close(
            ETH, ACTOR, idempotency_key="no-open-key", now=at("11:05:20")
        )
        is None
    )
    async with repo.session() as session:
        raw = await get_request_by_id(session, cancelled.public_id)
        assert raw is not None and raw.status == "refused"


async def test_real_sqlite_claim_rejects_mismatched_queue_head(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse atomic manual binding when ``claim_next_request`` returns a different row.

    Given:
        A queued manual open row and a mocked ``claim_next_request`` returning None.
    When:
        ``claim_live_opening`` attempts to bind that manual open row.
    Then:
        The claim returns False and stores no ``SENT`` record.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    opened = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="race-1", reference_price=PRICE, now=at("09:30")
    )
    monkeypatch.setattr(
        "snapper.application.futures_keeper.database.claim_next_request",
        AsyncMock(return_value=None),
    )
    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 7, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, SIZE, at("09:31"), ends_at=at("10:31"))
    assert not await tables.claim_live_opening(sent, manual_request_id=opened.public_id)
    assert await tables.load("live") == {}


async def test_settings_loop_and_desk_edge_branches() -> None:
    """Verify legacy-open ignore, switch-off expiry, close-over-open priority, and desk errors.

    Given:
        In-memory keeper tables, loop, and desk covering settings projection, switch-off
        expiry, in-flight close handover, refusal reporting, and database error paths.
    When:
        Each edge case executes across ``settings``, ``loop``, and ``requests``.
    Then:
        Legacy live opens are ignored, queued rows expire even with switch off, and every
        error path returns a bounded ``KeeperRequestError``.
    """
    close_no_round = ManualKeeperRequest(
        public_id=str(uuid7()),
        parent_open_public_id=str(uuid7()),
        wallet_public_id=WALLET,
        instrument=ETH,
        action="close",
        status="queued",
        side=None,
        size=None,
        asked_at=at("09:30"),
        asked_by=ACTOR,
        expires_at=None,
        round_number=None,
        first_sent_client_order_id=None,
    )
    assert close_no_round.to_keeper_request() is None
    assert close_no_round.describe()["side"] is None

    tables = FakeTables()
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    tables.instructions = replace(tables.instructions, request=_live_request(side=BUY).document)
    await loop.make_pass()
    assert kraken.sent == []

    queued = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="sw-off", reference_price=PRICE, now=at("09:30")
    )
    tables.instructions = replace(tables.instructions, switch="off", request=None)
    clock.now = at("09:36")
    await loop.make_pass()
    expired = await tables.get_manual_request(queued.public_id)
    assert expired is not None and expired.status == "expired"

    lines: list[str] = []

    async def wait(seconds: float) -> None:
        """Advance clock and run a loop pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    desk = KeeperDesk(tables, clock, wait, lines.append)
    with pytest.raises(KeeperRequestError, match="request expired"):
        await desk.start_test(_live_request(), idempotency_key="sw-off")

    tables.instructions = replace(tables.instructions, switch="on")
    await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cancel-2", reference_price=PRICE, now=clock()
    )
    with pytest.raises(KeeperRequestError, match="still has the test of ETH-USD-PERP"):
        await desk.start_test(_live_request(), idempotency_key="blocked-by-queued")
    assert await desk.close(_live_request(None), idempotency_key="c-cancel-2") == (
        "Nothing was open."
    )
    with pytest.raises(KeeperRequestError, match="refused \\(operator_cancelled\\)"):
        await desk.start_test(_live_request(), idempotency_key="cancel-2")

    q3 = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="conflict-wait", reference_price=PRICE, now=clock()
    )

    async def inject_conflict(seconds: float) -> None:
        """Refuse the waiting request with strategy conflict during wait."""
        clock.now += timedelta(seconds=seconds)
        tables.manual_requests[q3.public_id] = replace(
            q3, status="refused", refusal_code="strategy_conflict"
        )

    with pytest.raises(KeeperRequestError, match="strategy opened a position first"):
        await replace(desk, sleep=inject_conflict).start_test(
            _live_request(), idempotency_key="conflict-wait"
        )

    q4 = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="op-cancel-wait", reference_price=PRICE, now=clock()
    )

    async def inject_cancel(seconds: float) -> None:
        """Cancel the waiting request during wait."""
        clock.now += timedelta(seconds=seconds)
        tables.manual_requests[q4.public_id] = replace(
            q4, status="refused", refusal_code="operator_cancelled"
        )

    with pytest.raises(KeeperRequestError, match="refused \\(operator_cancelled\\)"):
        await replace(desk, sleep=inject_cancel).start_test(
            _live_request(), idempotency_key="op-cancel-wait"
        )


async def test_desk_error_and_unknown_write_branches() -> None:
    """Exercise desk lookup, conflict, and unknown-write error normalization.

    Given:
        In-memory keeper tables with injected failures and conflicting idempotency keys.
    When:
        ``KeeperDesk`` executes lookups, conflicting retries, and failing writes.
    Then:
        Every error normalizes to a bounded ``KeeperRequestError`` or ``KeeperRequestUnknownError``.
    """
    tables = FakeTables()
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    async def wait(seconds: float) -> None:
        """Advance clock and run a loop pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    desk = KeeperDesk(tables, clock, wait, lambda _: None)
    q2 = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cancel-2", reference_price=PRICE, now=clock()
    )
    assert await desk.close(_live_request(None), idempotency_key="c-cancel-2") == (
        "Nothing was open."
    )

    tables.failures.add("get_manual_request")
    assert await desk._look_manual(q2.public_id) is None
    tables.failures.remove("get_manual_request")

    tables.failures.add("enqueue_manual_close")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows"):
        await desk.close(_live_request(None))
    tables.failures.remove("enqueue_manual_close")

    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.close(_live_request(None, instrument=BTC), idempotency_key="cancel-2")

    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.start_test(_live_request(side=SELL), idempotency_key="cancel-2")

    tables.instructions = replace(tables.instructions, switch="dry_run")
    tables.failures.add("save_request")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows"):
        await desk.start_test(
            KeeperRequest(
                instrument=ETH,
                mode="dry_run",
                side=BUY,
                size=SIZE,
                asked_at=clock(),
                asked_by=ACTOR,
            )
        )
    tables.failures.remove("save_request")


async def test_desk_venue_unknown_close_handover_and_timeout() -> None:
    """Exercise venue-unknown close handover and close-wait timeout handling.

    Given:
        In-memory keeper tables with an in-flight ``venue_unknown`` manual opening order and
        a stalled close loop.
    When:
        ``KeeperDesk.close`` waits through ``venue_unknown`` -> ``open`` handover and later
        times out on a non-advancing loop.
    Then:
        Handover enqueues the child close and flattens cleanly, while timeout raises a bounded
        ``KeeperRequestError``.
    """
    tables = FakeTables()
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    async def wait(seconds: float) -> None:
        """Advance clock and run a loop pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    desk = KeeperDesk(tables, clock, wait, lambda _: None)
    kraken.problem = NO_REPLY
    kraken.failures.add("read_fills")
    q5 = await tables.enqueue_manual_open(
        _live_request(asked_at=clock()),
        idempotency_key="unk-open",
        reference_price=PRICE,
        now=clock(),
    )
    await loop.make_pass()
    clock.now += timedelta(seconds=25)
    await loop.make_pass()
    unk_row = await tables.get_manual_request(q5.public_id)
    assert unk_row is not None and unk_row.status == "venue_unknown"
    kraken.problem = None
    kraken.failures.remove("read_fills")
    assert await desk.close(_live_request(None), idempotency_key="close-after-unk") == (
        "The position is closed."
    )

    q6 = await tables.enqueue_manual_open(
        _live_request(asked_at=clock()),
        idempotency_key="stuck-close",
        reference_price=PRICE,
        now=clock(),
    )
    await loop.make_pass()
    assert (await tables.get_manual_request(q6.public_id)) is not None

    flaky_reads = 0

    async def dead_wait(seconds: float) -> None:
        """Advance time without running the loop and inject one transient read failure."""
        nonlocal flaky_reads
        flaky_reads += 1
        if flaky_reads == 1:
            tables.failures.add("load")
        else:
            tables.failures.discard("load")
        clock.now += timedelta(seconds=60)

    with pytest.raises(KeeperRequestError, match="Nobody knows whether the position is closed"):
        await replace(desk, sleep=dead_wait).close(
            _live_request(None), idempotency_key="stuck-close-c"
        )
    tables.failures.discard("load")
