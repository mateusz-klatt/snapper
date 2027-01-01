"""End-to-end and branch tests for cutting manual live keeper tests to ``futures_keeper_requests``."""

import asyncio
import re
from collections.abc import AsyncIterator
from collections.abc import Callable
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import Select
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy.engine import Connection

import snapper.data.native_account_identity_store as identity_store
import snapper.data.native_account_read_store as read_store
from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import BAD_SETTINGS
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
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.execution_route_authority import ExecutionEvidenceIdentity
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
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
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.json_types import JsonValue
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
from snapper.data.repository import get_repository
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
_CREDENTIAL = "01975a8b-3c7d-7000-8000-eeeeeeeeeeee"
_CREDENTIAL_AT = MIDNIGHT - timedelta(days=1)


def _selection(wallet_id: str, credential_id: str) -> ExecutionClientSelection:
    """Identify the synthetic executor credential whose retained proof protects openings."""
    return ExecutionClientSelection(
        wallet_public_id=wallet_id,
        exchange="kraken_futures",
        mode="live",
        environment="production",
        credential_public_id=credential_id,
        credential_timestamp=_CREDENTIAL_AT,
        public_api_origin="https://futures.kraken.com",
    )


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
    cred_id = _CREDENTIAL if wallet_id == WALLET else str(uuid7())
    async with repository.session() as session:
        session.add_all(
            [
                Wallet(
                    public_id=wallet_id,
                    session_id=SESSION,
                    sequence_id=seq_base,
                    timestamp=_CREDENTIAL_AT,
                    known_to=KNOWN_TO_MAX,
                    label=f"futures-live-{seq_base}",
                    is_paper=False,
                ),
                WalletCredential(
                    public_id=cred_id,
                    session_id=SESSION,
                    sequence_id=seq_base + 1,
                    timestamp=_CREDENTIAL_AT,
                    known_to=KNOWN_TO_MAX,
                    wallet_public_id=wallet_id,
                    exchange="kraken_futures",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture-only",
                ),
            ]
        )
        await session.commit()
    return await _append_identity_proof(
        repository, _selection(wallet_id, cred_id), account_uid, sequence_id=seq_base + 2
    )


async def _append_identity_proof(
    repository: SQLAlchemyRepository,
    selection: ExecutionClientSelection,
    account_uid: str,
    *,
    sequence_id: int,
    observed_at: datetime | None = None,
) -> str:
    """Append one real retained key observation for an already provisioned wallet."""
    attempt = await begin_native_account_read(
        repository,
        selection,
        ExecutionEvidenceIdentity(
            public_id=str(uuid7()), session_id=SESSION, sequence_id=sequence_id
        ),
    )
    observation = NativeAccountPublicIdentity.model_validate(
        {
            "client_selection": selection,
            "account_uid": account_uid,
            "general_access": "READ_ONLY",
            "transfer_access": "NO_ACCESS",
            "request_started_at": attempt.payload.started_at,
            "observed_at": observed_at or attempt.payload.started_at,
        }
    )
    proof = await retain_native_account_identity(
        repository,
        attempt.public_id,
        observation,
        ExecutionEvidenceIdentity(
            public_id=str(uuid7()), session_id=SESSION, sequence_id=sequence_id + 1
        ),
    )
    return proof.public_id


async def _seed_candle_instrument(
    repository: SQLAlchemyRepository, contract: str, exchange: ExchangeEnum
) -> str:
    """Persist a native contract and its price instrument on the selected exchange."""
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
    _, instrument_id = await repository.ensure_instrument(
        symbol.public_id, exchange, SESSION, 51, MIDNIGHT
    )
    return instrument_id


async def _insert_candle(
    repository: SQLAlchemyRepository,
    instrument_id: str,
    open_at: datetime,
    close_price: float,
    *,
    timeframe: str = "1m",
) -> None:
    """Persist one active candle supplying a stored reference price."""
    async with repository.session() as session:
        session.add(
            Candle(
                instrument_public_id=instrument_id,
                open_at=open_at,
                timeframe=timeframe,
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


async def _seed_candle(repository: SQLAlchemyRepository, contract: str, close_price: float) -> None:
    """Persist one active Kraken Futures candle at the fixture's default time."""
    instrument_id = await _seed_candle_instrument(repository, contract, ExchangeEnum.KRAKEN_FUTURES)
    await _insert_candle(repository, instrument_id, MIDNIGHT, close_price)


@contextmanager
def _capture_table_selects(repository: SQLAlchemyRepository, table: str) -> Iterator[list[str]]:
    """Record SELECTs against a named table that the SQLite session actually executes."""
    statements: list[str] = []

    def capture(connection: Connection, clause: object, *_: object) -> None:
        """Capture normalized SELECT text including literal bound parameters."""
        if isinstance(clause, Select):
            compiled = clause.compile(
                dialect=connection.dialect, compile_kwargs={"literal_binds": True}
            )
            statement = " ".join(str(compiled).lower().split())
            if f"from {table}" in statement:
                statements.append(statement)

    engine = repository.engine.sync_engine
    event.listen(engine, "before_execute", capture)
    try:
        yield statements
    finally:
        event.remove(engine, "before_execute", capture)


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
        yield (
            repo,
            settings,
            KeeperTables(repo, settings, selection=_selection(WALLET, _CREDENTIAL)),
        )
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

    async def send_with_record_check(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Let ``FakeKraken`` verify against records already committed in SQLite."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record, evidence=evidence)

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
    stored_flat = settings.values.get(FUTURES_KEEPER_REQUEST)
    assert isinstance(stored_flat, dict) and stored_flat.get("side") is None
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


async def test_real_sqlite_rejects_empty_keys_and_allows_omitted_keys(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Reject empty or blank idempotency keys while permitting omitted keys on live commands.

    Given:
        A real SQLite keeper loop and ``FakeKraken`` ready for live manual commands.
    When:
        Empty/whitespace keys are passed to open and flat, and omitted (``None``) keys open
        and close a live manual test.
    Then:
        Every empty or blank key fails before any DB mutation or venue send, while omitted
        keys generate fresh server-side keys and execute exactly one open and one close.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))
    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    original_send = kraken.send

    async def send_with_record_check(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Let ``FakeKraken`` verify against records already committed in SQLite."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record, evidence=evidence)

    kraken.send = send_with_record_check

    async def wait(seconds: float) -> None:
        """Advance clock and run one real keeper pass."""
        assert seconds == 5
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    desk = KeeperDesk(tables, clock, wait, lambda _: None)

    for bad_key in ("", "   ", "x" * 129):
        with pytest.raises(KeeperRequestError, match="non-blank"):
            await desk.start_test(_live_request(), idempotency_key=bad_key)
        with pytest.raises(KeeperRequestValidationError):
            await tables.enqueue_manual_open(
                _live_request(), idempotency_key=bad_key, reference_price=PRICE, now=clock()
            )
    assert kraken.sent == []
    assert (await tables.read_instructions()).manual_requests == ()

    answer = await desk.start_test(_live_request(), idempotency_key=None)
    assert answer.startswith("The test holds 0.005 ETH-USD-PERP (buy).")
    assert len(kraken.sent) == 1

    for bad_key in ("", "   ", "x" * 129):
        with pytest.raises(KeeperRequestError, match="non-blank"):
            await desk.close(_live_request(None), idempotency_key=bad_key)
        with pytest.raises(KeeperRequestValidationError):
            await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key=bad_key, now=clock())
    assert len(kraken.sent) == 1
    active = (await tables.read_instructions()).manual_requests
    assert len(active) == 1 and active[0].status == "open"

    clock.now += timedelta(minutes=2)
    assert await desk.close(_live_request(None), idempotency_key=None) == "The position is closed."
    assert len(kraken.sent) == 2
    assert (await tables.read_instructions()).manual_requests == ()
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

    account_uid = str(uuid7())
    await _seed_identity_proof(repo, WALLET, account_uid, seq_base=1)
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

    def _at_claim() -> datetime:
        """Return a deterministic pre-expiry claim instant."""
        return at("09:31")

    wrong_contract = replace(sent, order=KeeperOrder(scope_of(BTC), MIDNIGHT.date(), 1, "open", 1))
    assert not await tables.claim_live_opening(
        wrong_contract, manual_request_id=opened.public_id, claim_clock=_at_claim
    )
    assert not await tables.claim_live_opening(
        sent, manual_request_id=str(uuid7()), claim_clock=_at_claim
    )
    assert not await tables.claim_live_opening(sent, manual_request_id=opened.public_id)
    assert not await tables.claim_live_opening(
        sent, manual_request_id=opened.public_id, claim_clock=lambda: at("09:40")
    )
    assert await tables.claim_live_opening(
        sent, manual_request_id=opened.public_id, claim_clock=_at_claim
    )
    assert not await tables.claim_live_opening(
        sent, manual_request_id=opened.public_id, claim_clock=_at_claim
    )
    wrong_round = replace(sent, order=KeeperOrder(scope_of(), MIDNIGHT.date(), 2, "open", 1))
    assert not await tables.claim_live_opening(
        wrong_round, manual_request_id=opened.public_id, claim_clock=_at_claim
    )

    latest = await _append_identity_proof(
        repo, _selection(WALLET, _CREDENTIAL), account_uid, sequence_id=10
    )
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
            {"pid": latest},
        )
        await session.commit()
    with pytest.raises(KeeperRequestValidationError) as corrupt:
        await tables.enqueue_manual_open(
            _live_request(), idempotency_key="ok-1", reference_price=PRICE, now=at("09:32")
        )
    assert corrupt.value.code == REQUEST_INVALID_IDENTITY


async def test_manual_binding_limits_proof_reads_and_checks_all_wallets(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Choose the latest proof from a long wallet history and preserve wallet ambiguity.

    Given: Many retained proofs, matching observation times, and a late older observation.
    When: A manual open selects a proof and older and newer proofs appear for other wallets.
    Then: The open pins the newest tie winner, unscoped requests refuse, and replay stays pinned.
    """
    repo, _, tables = live_db
    account_uid = str(uuid7())
    await _seed_identity_proof(repo, WALLET, account_uid)
    selection = _selection(WALLET, _CREDENTIAL)
    later = MIDNIGHT + timedelta(seconds=1)
    with monkeypatch.context() as clocks:
        clocks.setattr(identity_store, "datetime", _FixedDateTime(later))
        for sequence in range(100, 162, 2):
            await _append_identity_proof(
                repo, selection, account_uid, sequence_id=sequence, observed_at=later
            )
        latest = await _append_identity_proof(
            repo, selection, account_uid, sequence_id=162, observed_at=later
        )
        await _append_identity_proof(repo, selection, account_uid, sequence_id=164)

    request = _live_request()
    with _capture_table_selects(repo, "native_account_identity_proofs") as proof_queries:
        opened = await tables.enqueue_manual_open(
            request, idempotency_key="one-wallet", reference_price=PRICE, now=at("09:30")
        )
    [ordered_proof_query] = [query for query in proof_queries if "order by" in query]
    assert re.search(r"\blimit 1\b", ordered_proof_query)
    assert "canonical_payload" not in ordered_proof_query
    async with repo.session() as session:
        row = await get_request_by_id(session, opened.public_id)
        assert row is not None
        assert (row.wallet_public_id, row.identity_proof_public_id) == (WALLET, latest)

    earlier = _FixedDateTime(MIDNIGHT - timedelta(seconds=1))
    with monkeypatch.context() as clocks:
        clocks.setattr(read_store, "datetime", earlier)
        clocks.setattr(identity_store, "datetime", earlier)
        await _seed_identity_proof(repo, str(uuid7()), account_uid, seq_base=200)
    with pytest.raises(
        KeeperRequestValidationError, match="more than one live Kraken Futures wallet"
    ) as ambiguous:
        await tables.enqueue_manual_open(
            request, idempotency_key="two-wallets", reference_price=PRICE, now=at("09:31")
        )
    assert ambiguous.value.code == REQUEST_INVALID_IDENTITY
    assert await tables.find_manual_request(ACTOR, "two-wallets") is None
    newest = _FixedDateTime(later + timedelta(seconds=1))
    with monkeypatch.context() as clocks:
        clocks.setattr(read_store, "datetime", newest)
        clocks.setattr(identity_store, "datetime", newest)
        await _seed_identity_proof(repo, str(uuid7()), str(uuid7()), seq_base=210)
    assert (
        await tables.enqueue_manual_open(
            request, idempotency_key="one-wallet", reference_price=PRICE, now=at("09:31")
        )
        == opened
    )


async def test_manual_reference_price_accepts_paper_candle_at_window_floor(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Price a manual open from one hourly Paper candle exactly 48 hours old.

    Given: A verified wallet, a Paper candle at the cutoff, and a future candle.
    When: A manual request omits its reference price.
    Then: One time-bounded query supplies the candle close and opening time.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    instrument_id = await _seed_candle_instrument(repo, ETH, ExchangeEnum.PAPER)
    now = at("09:30")
    newest_open = now - timedelta(hours=48)
    await _insert_candle(repo, instrument_id, now + timedelta(hours=1), float(PRICE) + 1)
    await _insert_candle(repo, instrument_id, now - timedelta(days=4), float(PRICE) - 1)
    await _insert_candle(repo, instrument_id, newest_open, float(PRICE), timeframe="1h")

    with _capture_table_selects(repo, "candles") as candle_queries:
        opened = await tables.enqueue_manual_open(
            _live_request(), idempotency_key="priced", reference_price=None, now=now
        )

    [query] = candle_queries
    assert "candles.open_at >=" in query
    async with repo.session() as session:
        row = await get_request_by_id(session, opened.public_id)
        assert row is not None and row.reference_price is not None
        assert Decimal(row.reference_price) == PRICE
        assert row.reference_price_at == newest_open


@pytest.mark.parametrize(
    ("age_hours", "close"),
    [(1, 0.0), (1, -1.0), (49, float(PRICE)), (-2, float(PRICE))],
    ids=["recent-zero", "recent-negative", "stale-positive", "future-positive"],
)
async def test_manual_reference_price_refuses_unusable_close_and_preserves_override(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    age_hours: int,
    close: float,
) -> None:
    """Refuse an unusable latest close and keep an explicit price on replay.

    Given: Stored candles with only stale, future or nonpositive closes to select from.
    When: A request omits its price, then a different keyed request supplies one.
    Then: The first request leaves no row, and the keyed replay keeps its explicit price.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    instrument_id = await _seed_candle_instrument(repo, ETH, ExchangeEnum.KRAKEN_FUTURES)
    now = at("09:30")
    await _insert_candle(
        repo, instrument_id, now - timedelta(hours=age_hours + 1), float(PRICE) - 1
    )
    await _insert_candle(repo, instrument_id, now - timedelta(hours=age_hours), close)
    request = _live_request()

    with (
        _capture_table_selects(repo, "candles") as candle_queries,
        pytest.raises(
            KeeperRequestValidationError, match="no usable stored market price.*--reference-price"
        ) as invalid,
    ):
        await tables.enqueue_manual_open(
            request, idempotency_key="no-price", reference_price=None, now=now
        )
    assert invalid.value.code == REQUEST_INVALID_PAYLOAD
    [query] = candle_queries
    assert "candles.open_at >=" in query
    assert await tables.find_manual_request(ACTOR, "no-price") is None

    with _capture_table_selects(repo, "candles") as candle_queries:
        opened = await tables.enqueue_manual_open(
            request, idempotency_key="override", reference_price=PRICE, now=now
        )
        replayed = await tables.enqueue_manual_open(
            request, idempotency_key="override", reference_price=None, now=at("09:31")
        )
    assert candle_queries == []
    assert replayed == opened
    async with repo.session() as session:
        row = await get_request_by_id(session, replayed.public_id)
        assert row is not None and row.reference_price is not None
        assert Decimal(row.reference_price) == PRICE
        assert row.reference_price_at == now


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
        assert await tables.claim_live_opening(
            sent, manual_request_id=req.public_id, claim_clock=lambda: at("09:40")
        )
        await tables.sync_manual_requests(scope_of(), (), at("09:40:05"))
        if outcome is None:
            unknown_rounds = read_rounds([sent])
            await tables.sync_manual_requests(scope_of(), unknown_rounds, at("09:40:05"))
            await tables.sync_manual_requests(scope_of(), unknown_rounds, at("09:40:30"))
            unk = await tables.get_manual_request(req.public_id)
            assert unk is not None and unk.status == "venue_unknown"
            with pytest.raises(KeeperRequestConflictError) as inflight:
                await tables.enqueue_manual_close(
                    ETH, ACTOR, idempotency_key="unk-key", now=at("09:40:35")
                )
            assert inflight.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
            assert (
                await tables.enqueue_manual_close(
                    ETH, ACTOR, idempotency_key=None, now=at("09:40:36")
                )
                is None
            )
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
    assert await tables.claim_live_opening(
        a_sent, manual_request_id=auto.public_id, claim_clock=lambda: at("10:00")
    )
    await tables.sync_manual_requests(scope_of(), read_rounds([a_sent, a_acc]), at("10:01"))
    await tables.sync_manual_requests(
        scope_of(), read_rounds([a_sent, a_acc, a_csent]), at("11:00:05")
    )
    await tables.sync_manual_requests(
        scope_of(), read_rounds([a_sent, a_acc, a_csent]), at("11:00:10")
    )
    closing_view = await tables.get_manual_request(auto.public_id)
    assert closing_view is not None and closing_view.status == "closing"
    with pytest.raises(KeeperRequestConflictError) as closing_keyed:
        await tables.enqueue_manual_close(
            ETH, ACTOR, idempotency_key="closing-key", now=at("11:00:15")
        )
    assert closing_keyed.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
    unkeyed_wait = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key=None, now=at("11:00:16")
    )
    assert unkeyed_wait is not None and unkeyed_wait.status == "closing"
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
    assert await tables.claim_live_opening(
        c_sent, manual_request_id=parent.public_id, claim_clock=lambda: at("11:05")
    )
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
    """Refuse keyed closes without durable replay while preserving unkeyed cancel and fallback.

    Given:
        A queued manual open A, a subsequent queued manual open B, and an empty live slot.
    When:
        Keyed and unkeyed ``enqueue_manual_close`` calls run across queued and empty states.
    Then:
        Keyed calls refuse before mutation without touching A, B, or ``futures_keeper_request``;
        unkeyed calls cancel a queued open and return None on an empty slot.
    """
    repo, settings, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    open_a = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cancel-a", reference_price=PRICE, now=at("11:05")
    )
    with pytest.raises(KeeperRequestConflictError) as queued_keyed:
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="key-k", now=at("11:05:05"))
    assert queued_keyed.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
    still_a = await tables.get_manual_request(open_a.public_id)
    assert still_a is not None and still_a.status == "queued"
    assert await tables.find_manual_request(ACTOR, "key-k") is None

    cancel_a = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key=None, now=at("11:05:10")
    )
    assert cancel_a is not None and cancel_a.status == "refused"
    assert cancel_a.refusal_code == "operator_cancelled"

    open_b = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cancel-b", reference_price=PRICE, now=at("11:05:15")
    )
    with pytest.raises(KeeperRequestConflictError) as retry_k_on_b:
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="key-k", now=at("11:05:16"))
    assert retry_k_on_b.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
    still_b = await tables.get_manual_request(open_b.public_id)
    assert still_b is not None and still_b.status == "queued"
    await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key=None, now=at("11:05:18"))

    with pytest.raises(KeeperRequestConflictError) as empty_keyed:
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="key-k", now=at("11:05:20"))
    assert empty_keyed.value.code == REQUEST_CLOSE_TARGET_NOT_FOUND
    assert settings.values.get(FUTURES_KEEPER_REQUEST) is None
    assert (
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key=None, now=at("11:05:21"))
        is None
    )
    async with repo.session() as session:
        raw = await get_request_by_id(session, open_a.public_id)
        assert raw is not None and raw.status == "refused"


async def test_real_sqlite_manual_open_blocks_expiry_at_claim_and_dispatch(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prevent manual orders from leaving when clock crosses expiry during claim or dispatch.

    Given:
        A real SQLite keeper loop starting at +299 s of a 5-minute manual open request.
    When:
        The clock advances +2 s (past +300 s expiry) once during ``claim_live_opening`` and
        once during the final ``read_instructions`` before ``venue.send``.
    Then:
        In both races ``FakeKraken.send`` is never called and no live order leaves.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))

    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    await tables.enqueue_manual_open(
        _live_request(asked_at=at("09:30")),
        idempotency_key="exp-claim",
        reference_price=PRICE,
        now=at("09:30"),
    )
    clock.now = at("09:34:59")
    orig_claim = tables.claim_live_opening

    async def delayed_claim(
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        claim_clock: object = None,
    ) -> bool:
        """Advance clock +2 s across expiry right at claim time."""
        clock.now += timedelta(seconds=2)
        return await orig_claim(record, manual_request_id=manual_request_id, claim_clock=clock)

    with monkeypatch.context() as mp:
        mp.setattr(tables, "claim_live_opening", delayed_claim)
        await loop.make_pass()
    assert kraken.sent == []

    clock.now = at("09:40")
    await tables.enqueue_manual_open(
        _live_request(asked_at=at("09:40")),
        idempotency_key="exp-dispatch",
        reference_price=PRICE,
        now=at("09:40"),
    )
    clock.now = at("09:44:59")
    orig_read = tables.read_instructions
    reads = 0

    async def delayed_second_read() -> object:
        """Advance clock +2 s across expiry during the final pre-send instructions check."""
        nonlocal reads
        reads += 1
        if reads == 2:
            clock.now += timedelta(seconds=2)
        return await orig_read()

    with monkeypatch.context() as mp:
        mp.setattr(tables, "read_instructions", delayed_second_read)
        await loop.make_pass()
    assert kraken.sent == []
    loaded = await tables.load("live")
    assert any(rec.event == EXPIRED for recs in loaded.values() for rec in recs)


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
    assert not await tables.claim_live_opening(
        sent, manual_request_id=opened.public_id, claim_clock=lambda: at("09:31")
    )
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
    assert await desk.close(_live_request(None)) == "Nothing was open."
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
    assert await desk.close(_live_request(None)) == "Nothing was open."

    tables.failures.add("get_manual_request")
    assert await desk._look_manual(q2.public_id) is None
    tables.failures.remove("get_manual_request")

    tables.failures.add("enqueue_manual_close")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows"):
        await desk.close(_live_request(None), idempotency_key="uncertain")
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


async def test_desk_inflight_refusal_cli_restart_and_timeout() -> None:
    """Refuse in-flight flats cleanly, close after CLI restart once filled, and handle timeout.

    Given:
        An in-flight ``venue_unknown`` manual opening order, a simulated CLI restart once the
        fill arrives, a closed-key replay while a new test is open, and a stalled close loop.
    When:
        ``KeeperDesk.close`` runs during ``venue_unknown``, after CLI restart on fill, on a
        closed close-key replay, and against a non-advancing loop.
    Then:
        In-flight close refuses explicitly without implying a pending flatten, post-restart
        close persists a durable child close, closed replay never touches a newer test, and
        timeout raises a bounded ``KeeperRequestError``.
    """
    tables = FakeTables()
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    async def wait(seconds: float) -> None:
        """Advance clock and run a loop pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    lines: list[str] = []
    desk = KeeperDesk(tables, clock, wait, lines.append)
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

    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk.close(_live_request(None), idempotency_key="close-while-unk")
    with pytest.raises(KeeperRequestUnknownError, match="venue_unknown"):
        await desk.start_test(_live_request(), idempotency_key="unk-open")
    assert not any("Waiting until the loop has closed" in line for line in lines)
    assert tables.instructions.request is None

    kraken.problem = None
    kraken.failures.remove("read_fills")
    clock.now += timedelta(seconds=16)
    await loop.make_pass()
    filled_row = await tables.get_manual_request(q5.public_id)
    assert filled_row is not None and filled_row.status == "open"

    restarted_desk = KeeperDesk(tables, clock, wait, lines.append)
    assert (
        await restarted_desk.close(_live_request(None), idempotency_key="close-after-restart")
        == "The position is closed."
    )

    clock.now += timedelta(minutes=1)
    q6 = await tables.enqueue_manual_open(
        _live_request(asked_at=clock()),
        idempotency_key="stuck-close",
        reference_price=PRICE,
        now=clock(),
    )
    await loop.make_pass()
    assert (await tables.get_manual_request(q6.public_id)) is not None
    assert (
        await restarted_desk.close(_live_request(None), idempotency_key="close-after-restart")
        == "The position is closed."
    )
    still_q6 = await tables.get_manual_request(q6.public_id)
    assert still_q6 is not None and still_q6.status == "open"


async def test_desk_close_timeout_tolerates_transient_read_failure() -> None:
    """Keep waiting through a transient load error and raise bounded timeout if stalled.

    Given:
        An open live manual test and a desk whose wait loop never runs the keeper.
    When:
        ``KeeperDesk.close`` encounters one transient ``load`` failure and then exhausts
        ``ANSWER_PATIENCE``.
    Then:
        The transient read error does not abort polling and timeout raises ``KeeperRequestError``.
    """
    tables = FakeTables()
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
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

    desk = KeeperDesk(tables, clock, dead_wait, lambda _: None)
    with pytest.raises(KeeperRequestError, match="Nobody knows whether the position is closed"):
        await desk.close(_live_request(None), idempotency_key="stuck-close-c")
    tables.failures.discard("load")


async def _sqlite_world(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    wish_holder: dict[str, KeeperWish | None],
) -> tuple[
    KeeperTables,
    FakeClock,
    FakeKraken,
    FuturesTargetKeeper,
    KeeperDesk,
    list[str],
]:
    """Wire a real SQLite ``KeeperTables``, ``FakeKraken``, loop, and desk for R4 regressions."""
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))
    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    original_send = kraken.send

    async def checked_send(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Sync SQLite live records into ``FakeTables`` before ``FakeKraken.send`` checks them."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record, evidence=evidence)

    async def read_wish(target: object, now: datetime) -> KeeperWish | None:
        """Return the active test strategy signal for ETH."""
        return (
            wish_holder.get("wish") if getattr(target.plan.scope, "instrument", "") == ETH else None
        )

    kraken.send = checked_send
    tables.read_wish = read_wish

    async def wait(seconds: float) -> None:
        """Advance clock and run one real keeper pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    lines: list[str] = []
    return tables, clock, kraken, loop, KeeperDesk(tables, clock, wait, lines.append), lines


@pytest.mark.parametrize("source", ["setting", "active_close", "closed_row", "cancelled_row"])
@pytest.mark.parametrize("restart", [False, True])
async def test_flat_cutoff_survives_manual_request_lifecycle(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    restart: bool,
) -> None:
    """Keep a flat's strategy cutoff after manual work expires, closes, or is cancelled.

    Given: An earlier strategy signal and a flat in the setting or durable request table.
    When: The manual request stops applying and the keeper continues or restarts.
    Then: Only a newer strategy signal may open a round.
    """
    _, settings, _ = live_db
    signals: dict[str, KeeperWish | None] = {}
    tables, clock, kraken, loop, _, _ = await _sqlite_world(live_db, signals)
    clock.now = at("09:16")
    pending = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="cutoff-open", reference_price=PRICE, now=clock()
    )
    if source == "setting":
        await tables.save_request(_live_request(None, asked_at=at("09:15")))
        clock.now = at("09:21:05")
    elif source == "cancelled_row":
        clock.now = at("09:17")
        cancelled = await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key=None, now=clock())
        assert cancelled is not None and cancelled.refusal_code == "operator_cancelled"
    else:
        await loop.make_pass()
        clock.now += timedelta(seconds=16)
        close = await tables.enqueue_manual_close(
            ETH, ACTOR, idempotency_key="cutoff-close", now=clock()
        )
        assert close is not None
        if source == "active_close":
            monkeypatch.setattr(tables, "sync_manual_requests", AsyncMock(side_effect=TimeoutError))
            settings.values[FUTURES_KEEPER_REQUEST] = {"mode": "live"}
        else:
            await tables.save_request(_live_request(None, instrument=BTC, asked_at=clock()))
        for _ in range(8):
            clock.now += timedelta(seconds=16)
            await loop.make_pass()
        assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
        row = await tables.get_manual_request(close.public_id)
        assert row is not None and row.status == (
            "queued" if source == "active_close" else "closed"
        )
        await tables.save_request(_live_request(None, instrument=BTC, asked_at=clock()))

    if restart:
        loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    signals["wish"] = KeeperWish(BUY, at("09:10"), "earlier signal")
    await loop.make_pass()
    assert not any(record.order.round_number == 0 for record in kraken.sent)
    if source == "setting":
        assert await tables.get_manual_request(pending.public_id) != pending
        assert not (await tables.read_instructions()).manual_requests
        await loop.make_pass()
        assert not kraken.sent

    clock.now = at("09:40")
    signals["wish"] = KeeperWish(SELL, at("09:39"), "newer signal")
    await loop.make_pass()
    [strategy] = [record for record in kraken.sent if record.order.round_number == 0]
    assert strategy.side == SELL and strategy.order.purpose == "open"


async def test_manual_open_waits_for_repair_of_unreadable_flat(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Keep opening blocked until the last flat can be read.

    Given: A queued manual opening and a malformed live flat setting.
    When: The keeper runs before and after the setting is repaired.
    Then: The bad setting is reported and the unexpired request opens only after repair.
    """
    _, settings, _ = live_db
    tables, clock, kraken, loop, _, _ = await _sqlite_world(live_db, {})
    pending = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="blocked-by-flat", reference_price=PRICE, now=clock()
    )
    settings.values[FUTURES_KEEPER_REQUEST] = {"mode": "live"}
    await loop.make_pass()
    assert not kraken.sent
    assert await tables.get_manual_request(pending.public_id) == pending
    assert any(BAD_SETTINGS in status.troubles for status in loop.statuses)

    settings.values[FUTURES_KEEPER_REQUEST] = _live_request(
        None, instrument=BTC, asked_at=clock()
    ).document
    await loop.make_pass()
    [opening] = kraken.sent
    assert opening.order.purpose == "open"


@pytest.mark.parametrize(
    "failure",
    ["malformed", "read_error", "settings_unreadable", "sync_error", "stop", "opening_row"],
)
async def test_durable_close_survives_instruction_and_sync_errors(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """Dispatch a durable close using readable evidence during a partial failure.

    Given: A filled manual opening and a durable keyed close with no ordinary flat.
    When: A flat setting or sync fails, live trading stops, or the row of the opening is
        damaged before the next pass.
    Then: The existing durable close still sends a reduction.
    """
    repo, settings, _ = live_db
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
    await desk.start_test(_live_request(), idempotency_key="open-before-error")
    clock.now += timedelta(seconds=16)
    await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="durable-close", now=clock())
    if failure == "malformed":
        settings.values[FUTURES_KEEPER_REQUEST] = {"mode": "live"}
        settings.values[FUTURES_KEEPER_SWITCH] = "off"
    elif failure == "read_error":
        fresh = settings.get_setting_fresh

        async def read_except_flat(key: str) -> JsonValue:
            """Simulate a read failure of only the singleton flat setting."""
            if key == FUTURES_KEEPER_REQUEST:
                raise TimeoutError("flat read failed")
            return await fresh(key)

        monkeypatch.setattr(settings, "get_setting_fresh", read_except_flat)
    elif failure == "settings_unreadable":
        monkeypatch.setattr(settings, "get_setting_fresh", AsyncMock(side_effect=TimeoutError))
    elif failure == "sync_error":
        monkeypatch.setattr(tables, "sync_manual_requests", AsyncMock(side_effect=TimeoutError))
    elif failure == "opening_row":
        async with repo.session() as session:
            await session.execute(
                text("UPDATE futures_keeper_requests SET size = 'damaged' WHERE action = 'open'")
            )
            await session.commit()
    else:
        async with repo.session() as session:
            await latch_live_halt(session, "test stop", LiveHaltActor("operator", "test", "cli"))
            await session.commit()

    await loop.make_pass()
    assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
    assert kraken.sizes[ETH] == Decimal(0)
    assert not kraken.forbidden


async def test_flat_with_damaged_account_proof(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Leave keyed replay strict and keep unkeyed flat usable after proof corruption.

    Given: A live manual position whose retained account proof becomes invalid.
    When: The operator tries a keyed flat and then an unkeyed flat.
    Then: The keyed command refuses and the unkeyed command explains and performs the close.
    """
    repo, settings, _ = live_db
    tables, clock, kraken, _, desk, lines = await _sqlite_world(live_db, {})
    await desk.start_test(_live_request(), idempotency_key="open-before-proof-damage")
    clock.now += timedelta(seconds=16)
    async with repo.session() as session:
        await session.execute(text("DROP TRIGGER native_account_identity_proofs_reject_update"))
        await session.execute(
            text("UPDATE native_account_identity_proofs SET canonical_payload = 'corrupt'")
        )
        await session.commit()

    with pytest.raises(KeeperRequestError, match="Retry flat without"):
        await desk.close(_live_request(None), idempotency_key="invalid-proof")
    assert FUTURES_KEEPER_REQUEST not in settings.values
    assert await tables.find_manual_request(ACTOR, "invalid-proof") is None
    assert len(kraken.sent) == 1

    assert await desk.close(_live_request(None)) == "The position is closed."
    assert FUTURES_KEEPER_REQUEST in settings.values
    assert any(REQUEST_INVALID_IDENTITY in line and "ordinary flat" in line for line in lines)
    assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
    assert kraken.sizes[ETH] == Decimal(0)


@pytest.mark.parametrize("exit_reason", ["flat", "signal", "scheduled"])
async def test_strategy_exits_with_an_active_manual_opening_request(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables], exit_reason: str
) -> None:
    """Keep strategy closes independent of a queued manual test and corrupt settings.

    Given: A strategy position and a queued manual test on the same contract.
    When: An earlier flat applies, the strategy changes side, or the round reaches its end.
    Then: The owned strategy position is reduced without opening a manual position.
    """
    _, settings, _ = live_db
    wish: dict[str, KeeperWish | None] = {"wish": KeeperWish(BUY, at("09:29"), "open")}
    tables, clock, kraken, loop, _, _ = await _sqlite_world(live_db, wish)
    await loop.make_pass()
    [opening] = kraken.sent
    assert opening.order.round_number == 0
    clock.now += timedelta(seconds=16)
    await tables.save_request(_live_request(None, asked_at=clock()))
    clock.now += timedelta(seconds=1)
    await tables.enqueue_manual_open(
        _live_request(),
        idempotency_key="queued-during-strategy",
        reference_price=PRICE,
        now=clock(),
    )
    if exit_reason != "flat":
        settings.values[FUTURES_KEEPER_REQUEST] = {"mode": "live"}
    if exit_reason == "scheduled":
        assert opening.ends_at is not None
        clock.now = opening.ends_at
    elif exit_reason == "signal":
        wish["wish"] = KeeperWish(SELL, clock(), "exit")

    await loop.make_pass()
    assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
    assert kraken.sizes[ETH] == Decimal(0)


@pytest.mark.parametrize("failure", ["bad_row", "table_unreadable", "journal_preflight"])
async def test_ordinary_flat_survives_partial_database_failure(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """Keep reading and applying the ordinary flat during partial database trouble.

    Given: A filled manual opening, and a damaged row or unavailable database read.
    When: Ordinary flat is submitted.
    Then: The stored flat still drives a reduction and no additional opening is sent.
    """
    repo, settings, _ = live_db
    tables, clock, kraken, _, desk, _ = await _sqlite_world(live_db, {})
    await desk.start_test(_live_request(), idempotency_key="open-before-db-failure")
    clock.now += timedelta(seconds=16)
    if failure == "bad_row":
        async with repo.session() as session:
            await session.execute(text("UPDATE futures_keeper_requests SET size = 'damaged'"))
            await session.commit()
        assert (await tables.read_instructions()).input_unreadable
        with pytest.raises(KeeperRequestError, match="keeper instructions could not be read"):
            await desk.start_test(_live_request(), idempotency_key="refused-during-row-damage")
    elif failure == "table_unreadable":
        monkeypatch.setattr(
            tables, "_read_active_manual_requests", AsyncMock(side_effect=TimeoutError)
        )
        monkeypatch.setattr(tables, "enqueue_manual_close", AsyncMock(side_effect=TimeoutError))
    else:
        load = tables.load
        read_failed = False

        async def load_after_first_failure(
            mode: KeeperMode,
        ) -> dict[KeeperScope, list[KeeperRecord]]:
            """Let the close preflight fail once before journal polling recovers."""
            nonlocal read_failed
            if not read_failed:
                read_failed = True
                raise TimeoutError("journal preflight failed")
            return await load(mode)

        monkeypatch.setattr(tables, "load", load_after_first_failure)

    assert await desk.close(_live_request(None)) == "The position is closed."
    assert FUTURES_KEEPER_REQUEST in settings.values
    assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
    assert kraken.sizes[ETH] == Decimal(0)


async def test_restart_after_manual_claim_still_honors_flat(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recover a claimed opening from the journal after the executor restarts.

    Given: A committed opening claim and an interruption before dispatch.
    When: A fresh keeper sees the reserved opening and an ordinary flat.
    Then: It never resends the opening and can reduce any matching observed exposure.
    """
    tables, clock, kraken, loop, _, _ = await _sqlite_world(live_db, {})
    pending = await tables.enqueue_manual_open(
        _live_request(),
        idempotency_key="claimed-before-restart",
        reference_price=PRICE,
        now=clock(),
    )
    with monkeypatch.context() as patch:
        patch.setattr(loop, "_opening_refusal", AsyncMock(side_effect=asyncio.CancelledError))
        with pytest.raises(asyncio.CancelledError):
            await loop.make_pass()
    assert not kraken.sent
    claimed = await tables.get_manual_request(pending.public_id)
    assert claimed is not None and claimed.status == "claimed"

    restarted = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    clock.now += timedelta(seconds=16)
    kraken.sizes[ETH] = SIZE
    await restarted.make_pass()
    assert not kraken.sent
    await tables.save_request(_live_request(None, asked_at=clock()))
    await restarted.make_pass()
    [close] = kraken.sent
    assert close.order.purpose == "close"
    assert kraken.sizes[ETH] == Decimal(0)


async def _block_live_opening(
    guard: str, tables: KeeperTables, clock: FakeClock, kraken: FakeKraken
) -> None:
    """Make the scoped live loss guard trip, lose a risk reading, or see outside exposure."""
    if guard == "trip":
        digest = await tables.read_account_digest()
        assert digest is not None
        await tables.trip_loss(
            KeeperLossTrip(WALLET, "live", clock(), Decimal(-25), Decimal(20), digest)
        )
    elif guard == "outside":
        kraken.sizes[BTC] = LOT
    else:
        read_position = kraken.read_position

        async def unknown_position(instrument: str) -> KeeperPosition:
            """Keep ETH readable for a close while the BTC risk reading is unavailable."""
            if instrument == BTC:
                raise KeeperVenueError("position unavailable")
            return await read_position(instrument)

        kraken.read_position = unknown_position


@pytest.mark.parametrize("guard", ["trip", "unknown", "outside"])
async def test_loss_guard_blocks_queued_manual_open_but_allows_flat(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables], guard: str
) -> None:
    """Keep opening risk fail closed after a manual request has been accepted.

    Given: A durable live open queued before the loss guard trips or loses usable risk evidence.
    When: The keeper visits the request and the desk then receives an unkeyed flat.
    Then: The opening never claims a journal entry and flat cancels the queued request.
    """
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
    pending = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="queued-before-guard", reference_price=PRICE, now=clock()
    )
    await _block_live_opening(guard, tables, clock, kraken)
    await loop.make_pass()
    assert (await tables.read_instructions()).manual_requests == (pending,)
    assert await tables.load("live") == {}
    assert await desk.close(_live_request(None)) == "Nothing was open."
    cancelled = await tables.get_manual_request(pending.public_id)
    assert cancelled is not None and cancelled.refusal_code == "operator_cancelled"
    assert not kraken.sent


@pytest.mark.parametrize("guard", ["trip", "unknown", "outside"])
async def test_durable_manual_close_runs_while_loss_guard_blocks_openings(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables], guard: str
) -> None:
    """Reduce a proven manual position while the same wallet cannot open.

    Given: A confirmed manual position and a tripped guard, unreadable risk, or outside exposure.
    When: A keyed flat creates a durable close and the keeper processes it.
    Then: The close sends once, completes durably, and leaves outside holdings untouched.
    """
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
    assert (await desk.start_test(_live_request(), idempotency_key="open-first")).startswith(
        "The test holds"
    )
    await _block_live_opening(guard, tables, clock, kraken)
    clock.now += timedelta(seconds=16)
    await loop.make_pass()
    outside_size = kraken.sizes[BTC]
    assert await desk.close(_live_request(None), idempotency_key="close-under-guard") == (
        "The position is closed."
    )
    close_row = await tables.find_manual_request(ACTOR, "close-under-guard")
    assert close_row is not None and close_row.status == "closed"
    assert [record.order.purpose for record in kraken.sent] == ["open", "close"]
    assert kraken.sizes == {ETH: Decimal(0), BTC: outside_size}
    assert not kraken.forbidden


@pytest.mark.parametrize("when", ["before_claim", "after_claim"])
async def test_manual_open_stays_local_if_loss_trip_races_the_claim(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
    when: str,
) -> None:
    """Make the claim fence and final loss-state read cover durable manual openings.

    Given: A queued manual request and initially usable wallet evidence.
    When: A loss trip commits just before or just after the keeper's opening claim.
    Then: The pre-claim trip prevents the binding and the post-claim trip expires it unsent.
    """
    tables, clock, kraken, loop, _, _ = await _sqlite_world(live_db, {})
    pending = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="trip-race", reference_price=PRICE, now=clock()
    )
    claim = tables.claim_live_opening

    async def claim_with_trip(
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        claim_clock: Callable[[], datetime] | None = None,
    ) -> bool:
        """Insert a real loss trip on the selected side of the transaction."""
        assert manual_request_id == pending.public_id
        if when == "before_claim":
            await _block_live_opening("trip", tables, clock, kraken)
        claimed = await claim(record, manual_request_id=manual_request_id, claim_clock=claim_clock)
        if when == "after_claim":
            assert claimed
            await _block_live_opening("trip", tables, clock, kraken)
        return claimed

    monkeypatch.setattr(tables, "claim_live_opening", claim_with_trip)
    await loop.make_pass()
    assert not kraken.sent
    records = (await tables.load("live")).get(scope_of(), [])
    expected_events = [SENT, EXPIRED] if when == "after_claim" else []
    assert [record.event for record in records] == expected_events


async def test_real_sqlite_flat_closes_venue_unknown_and_settles_unfilled_as_expired(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Close unanswered openings via unkeyed flat and settle zero-fill rounds as expired.

    Given:
        A real SQLite keeper loop where Kraken executed a manual open whose reply was lost
        and ``read_fills`` is failing (row enters ``venue_unknown``), plus a second case where
        Kraken never filled the unanswered order.
    When:
        Unkeyed ``flat`` runs in both cases.
    Then:
        The real position is closed immediately via reduce-only order and transitions to
        ``closed``; the zero-fill case never claims ``open``/``closed`` and settles ``expired``.
    """
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
    opened = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="unk-real", reference_price=PRICE, now=clock()
    )
    kraken.problem = NO_REPLY
    await loop.make_pass()
    kraken.failures.add("read_fills")
    kraken.problem = None
    clock.now += timedelta(minutes=1)
    await loop.make_pass()
    unk = await tables.get_manual_request(opened.public_id)
    assert unk is not None and unk.status == "venue_unknown"
    assert kraken.sizes[ETH] == SIZE

    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)
    done = await tables.get_manual_request(opened.public_id)
    assert done is not None and done.status == "closed"

    kraken.failures.remove("read_fills")
    await loop.make_pass()
    clock.now += timedelta(minutes=5)
    unfilled = await tables.enqueue_manual_open(
        _live_request(asked_at=clock()),
        idempotency_key="unk-empty",
        reference_price=PRICE,
        now=clock(),
    )
    kraken.problem = NO_REPLY
    await loop.make_pass()
    kraken.sizes[ETH] = Decimal(0)
    kraken.fills.clear()
    kraken.problem = None
    clock.now += timedelta(minutes=1)
    await loop.make_pass()
    unk2 = await tables.get_manual_request(unfilled.public_id)
    assert unk2 is not None and unk2.status == "venue_unknown"

    assert await desk.close(_live_request(None)) == "The position is closed."
    settled = await tables.get_manual_request(unfilled.public_id)
    assert settled is not None and settled.status == "expired"


async def test_real_sqlite_replay_open_later_and_flat_with_strategy_signal(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Answer open replays accurately after 10 minutes and keep older strategy signals suppressed.

    Given:
        A real SQLite keeper with a live manual test opened under key ``k`` and a strategy
        signal decided before ``flat``.
    When:
        The opening key is replayed 10 minutes later, and then ``flat`` closes the test during
        the strategy's opening window.
    Then:
        The replay reports the live holding without sending a second order, and after ``flat``
        the strategy does not open on the older signal.
    """
    wish: dict[str, KeeperWish | None] = {}
    tables, clock, kraken, loop, desk, lines = await _sqlite_world(live_db, wish)

    first = await desk.start_test(_live_request(), idempotency_key="replay-10m")
    assert first.startswith("The test holds 0.005 ETH-USD-PERP (buy).")
    clock.now += timedelta(minutes=10)
    await loop.make_pass()
    repeat = await desk.start_test(_live_request(), idempotency_key="replay-10m")
    assert repeat.startswith("The test holds 0.005 ETH-USD-PERP (buy).")
    assert len(kraken.sent) == 1

    wish["wish"] = KeeperWish(BUY, at("09:29"), "strategy, decided before flat")
    clock.now += timedelta(minutes=1)
    assert await desk.close(_live_request(None)) == "The position is closed."
    for _ in range(8):
        clock.now += timedelta(seconds=16)
        await loop.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    assert len(kraken.sent) == 2

    clock.now += timedelta(minutes=2)
    await tables.enqueue_manual_open(
        _live_request(instrument=BTC, size=Decimal("0.0002"), asked_at=clock()),
        idempotency_key="btc-queued",
        reference_price=PRICE,
        now=clock(),
    )
    lines.clear()
    assert await desk.close(_live_request(None, instrument=ETH)) == "Nothing was open."
    assert not any(BTC in line for line in lines)


async def test_real_sqlite_flat_cancels_queued_test_and_closes_strategy_position(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Continue into the normal flat path after cancelling a queued test when strategy holds.

    Given:
        A live strategy position already open on ETH-USD-PERP and a queued manual test stored
        in ``futures_keeper_requests``.
    When:
        An administrator runs unkeyed ``flat`` on ETH-USD-PERP.
    Then:
        The queued test is cancelled and the strategy's 0.015 ETH position is closed before
        ``flat`` returns ``The position is closed.``.
    """
    wish: dict[str, KeeperWish | None] = {"wish": KeeperWish(BUY, at("09:29"), "strategy")}
    tables, clock, kraken, loop, desk, lines = await _sqlite_world(live_db, wish)
    await loop.make_pass()
    assert kraken.sizes[ETH] == LOT
    queued = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="queued-while-strat", reference_price=PRICE, now=clock()
    )
    assert queued.status == "queued"

    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)
    assert any("cancelled before any order left" in line for line in lines)
    cancelled = await tables.get_manual_request(queued.public_id)
    assert cancelled is not None and cancelled.status == "refused"


async def test_desk_replay_status_variants_and_wait_venue_unknown() -> None:
    """Cover open, closing, overdue-claimed, and wait-time venue_unknown status replies.

    Given:
        In-memory manual open rows in ``open``, ``closing``, overdue ``claimed``, and
        wait-transitioning ``venue_unknown`` states.
    When:
        ``KeeperDesk.start_test`` runs against each durable status.
    Then:
        Every state reports its exact holding or unknown status without misreporting zero.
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

    opened = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="k-closing", reference_price=PRICE, now=clock()
    )
    await loop.make_pass()
    row_open = await tables.get_manual_request(opened.public_id)
    assert row_open is not None
    tables.manual_requests[opened.public_id] = replace(row_open, status="closing")
    assert "and is closing." in await desk.start_test(_live_request(), idempotency_key="k-closing")

    tables.records.clear()
    assert await desk.start_test(_live_request(), idempotency_key="k-closing") == (
        "The test is closing."
    )
    assert await desk.close(_live_request(None)) == "Nothing was open."
    tables.manual_requests[opened.public_id] = replace(
        row_open, status="open", first_sent_client_order_id=None
    )
    assert await desk.start_test(_live_request(), idempotency_key="k-closing") == (
        "The test holds a position in ETH-USD-PERP."
    )

    tables.manual_requests[opened.public_id] = replace(
        row_open, status="claimed", first_sent_client_order_id=str(uuid7())
    )
    clock.now += timedelta(minutes=10)
    with pytest.raises(KeeperRequestUnknownError, match="claimed"):
        await desk.start_test(_live_request(), idempotency_key="k-closing")

    tables.manual_requests[opened.public_id] = replace(row_open, status="closed")
    wait_unk = await tables.enqueue_manual_open(
        _live_request(asked_at=clock()),
        idempotency_key="k-wait-unk",
        reference_price=PRICE,
        now=clock(),
    )

    async def flip_unknown(seconds: float) -> None:
        """Transition the waiting row to venue_unknown on the first poll."""
        clock.now += timedelta(seconds=seconds)
        tables.manual_requests[wait_unk.public_id] = replace(wait_unk, status="venue_unknown")

    with pytest.raises(KeeperRequestUnknownError, match="venue_unknown"):
        await replace(desk, sleep=flip_unknown).start_test(
            _live_request(asked_at=clock()), idempotency_key="k-wait-unk"
        )


async def test_real_sqlite_first_open_no_reply_raises_unknown_and_timeout_unknown(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Report unknown on first NO_REPLY open, including when manual lookup fails until timeout.

    Given:
        A real SQLite keeper loop where the first ``desk.start_test`` executes on Kraken with
        ``NO_REPLY`` and unavailable fill reads, plus a case where ``get_manual_request``
        fails transiently until ``ANSWER_PATIENCE`` expires.
    When:
        The opening calls run and unkeyed rescue ``flat`` runs afterward.
    Then:
        Both cases raise ``KeeperRequestUnknownError`` (never "holds nothing") while Kraken
        holds the nonzero position, and unkeyed rescue ``flat`` closes the position cleanly.
    """
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
    kraken.problem = NO_REPLY
    kraken.failures.add("read_fills")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows whether the test holds"):
        await desk.start_test(_live_request(), idempotency_key="first-no-reply")
    assert kraken.sizes[ETH] == SIZE
    assert len(kraken.sent) == 1
    first_row = await tables.find_manual_request(ACTOR, "first-no-reply")
    assert first_row is not None and first_row.status == "venue_unknown"

    kraken.problem = None
    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)
    assert len(kraken.sent) == 2

    kraken.failures.remove("read_fills")
    await loop.make_pass()
    kraken.failures.add("read_fills")
    clock.now += timedelta(minutes=2)
    kraken.problem = NO_REPLY
    orig_get = tables.get_manual_request

    async def fail_get(public_id: str) -> ManualKeeperRequest | None:
        """Simulate transient manual-row read failure during wait polling."""
        raise TimeoutError("get_manual_request failed")

    tables.get_manual_request = fail_get
    with pytest.raises(KeeperRequestUnknownError, match="got the answer none so far"):
        await desk.start_test(_live_request(asked_at=clock()), idempotency_key="first-no-reply-2")
    tables.get_manual_request = orig_get
    assert kraken.sizes[ETH] == SIZE
    kraken.problem = None
    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)


async def test_real_sqlite_newer_close_beats_old_flat_and_unkeyed_retry_recovers(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Honor newer durable closes over older flat settings and recover unkeyed retries.

    Given:
        A real SQLite keeper loop with an older ``flat(t0)`` in ``futures_keeper_request``
        followed by a live open, a durable close whose setting write fails, an unkeyed retry,
        and a keyed close retry against a newer ``flat``.
    When:
        The loop runs after the interrupted setting write, unkeyed ``flat`` retries, and keyed
        ``flat`` retries with a newer setting already stored.
    Then:
        The durable close still closes the position despite the older ``flat(t0)``, unkeyed
        retry succeeds instead of raising ``REQUEST_CLOSE_ALREADY_ACTIVE``, keyed duplicate
        keys still conflict, and keyed retry preserves the newer monotonic cutoff.
    """
    tables, clock, kraken, loop, desk, lines = await _sqlite_world(live_db, {})
    t0 = clock()
    await tables.save_request(_live_request(None, asked_at=t0))

    clock.now += timedelta(minutes=1)
    assert (
        await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-t1")
    ).startswith("The test holds")
    assert kraken.sizes[ETH] == SIZE

    clock.now += timedelta(minutes=1)
    close_t2 = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key="close-t2", now=clock()
    )
    assert close_t2 is not None and close_t2.action == "close"
    with pytest.raises(KeeperRequestConflictError) as dup_keyed:
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="close-t2-other", now=clock())
    assert dup_keyed.value.code == REQUEST_CLOSE_ALREADY_ACTIVE
    for _ in range(8):
        clock.now += timedelta(seconds=16)
        await loop.make_pass()
    assert kraken.sizes[ETH] == Decimal(0)
    assert (await tables.read_instructions()).manual_requests == ()

    clock.now += timedelta(minutes=1)
    assert (
        await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-t3")
    ).startswith("The test holds")
    clock.now += timedelta(minutes=1)
    orig_save = tables.save_request

    async def broken_save(req: KeeperRequest) -> None:
        """Simulate a transient DB failure after durable close enqueue."""
        raise TimeoutError("settings write failed")

    tables.save_request = broken_save
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows"):
        await desk.close(_live_request(None))
    tables.save_request = orig_save
    assert await desk.close(_live_request(None)) == "The position is closed."
    assert any(REQUEST_CLOSE_ALREADY_ACTIVE in line and "ordinary flat" in line for line in lines)
    assert kraken.sizes[ETH] == Decimal(0)

    clock.now += timedelta(minutes=1)
    assert (
        await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-t4")
    ).startswith("The test holds")
    clock.now += timedelta(minutes=1)
    active_close = await tables.enqueue_manual_close(
        ETH, ACTOR, idempotency_key="close-t4", now=clock()
    )
    assert active_close is not None
    newer_t4 = clock() + timedelta(seconds=30)
    await tables.save_request(_live_request(None, asked_at=newer_t4))
    assert await desk.close(_live_request(None), idempotency_key="close-t4") == (
        "The position is closed."
    )
    latest_setting = (await tables.read_instructions()).request
    assert isinstance(latest_setting, dict)
    assert datetime.fromisoformat(str(latest_setting["asked_at"])) == newer_t4


async def test_dry_run_start_test_completes_without_manual_table_row() -> None:
    """Exercise the ``dry_run`` wait path where ``manual_id`` is None.

    Given:
        In-memory keeper tables in ``dry_run`` mode.
    When:
        ``KeeperDesk.start_test`` opens a rehearsal test.
    Then:
        The test succeeds through ``_wait_for_test`` with ``manual_id=None``.
    """
    tables = FakeTables()
    tables.instructions = replace(tables.instructions, switch="dry_run")
    clock = FakeClock(at("09:30"))
    kraken = FakeKraken(tables, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)

    polls = 0

    async def wait(seconds: float) -> None:
        """Skip the first poll before running the rehearsal pass."""
        nonlocal polls
        polls += 1
        clock.now += timedelta(seconds=16)
        if polls > 1:
            await loop.make_pass()

    desk = KeeperDesk(tables, clock, wait, lambda _: None)
    rehearsal = KeeperRequest(
        instrument=ETH,
        mode="dry_run",
        side=BUY,
        size=SIZE,
        asked_at=clock(),
        asked_by=ACTOR,
    )
    assert (await desk.start_test(rehearsal)).startswith("The test holds")


def _make_outage_desk(
    tables: KeeperTables, clock: FakeClock, loop: FuturesTargetKeeper, lines: list[str]
) -> KeeperDesk:
    """Build a ``KeeperDesk`` whose ``read()`` times out after precheck while loop runs once."""
    read_calls = 0
    polls = 0

    class _OutageDesk(KeeperDesk):
        """Desk wrapper failing only ``KeeperDesk.read`` during wait polling."""

        async def read(self) -> object:
            """Allow the precheck read, then raise ``TimeoutError`` on every wait poll."""
            nonlocal read_calls
            read_calls += 1
            if read_calls > 1:
                raise TimeoutError("desk read timed out")
            return await super().read()

    async def pass_once_then_tick(seconds: float) -> None:
        """Execute one real keeper pass on poll 1, then advance time without extra passes."""
        nonlocal polls
        polls += 1
        clock.now += timedelta(seconds=60)
        if polls == 1:
            await loop.make_pass()

    return _OutageDesk(tables, clock, pass_once_then_tick, lines.append)


async def test_real_sqlite_wait_uses_durable_status_when_read_times_out(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Use the surviving durable row when ``KeeperDesk.read`` times out during wait polling.

    Given:
        A real SQLite keeper loop and ``FakeKraken`` where a first live manual open runs on
        poll 1 and ``KeeperDesk.read`` then raises ``TimeoutError`` while ``get_manual_request``
        still works (both for a confirmed open fill and a confirmed zero-fill expiration).
    When:
        ``KeeperDesk.start_test`` waits through the read outage.
    Then:
        The confirmed open reports the live holding without sending a second order, and the
        confirmed zero-fill expiration still raises ``KeeperRequestError`` (not unknown).
    """
    tables, clock, kraken, loop, desk, lines = await _sqlite_world(live_db, {})
    outage_desk = _make_outage_desk(tables, clock, loop, lines)
    reply = await outage_desk.start_test(
        _live_request(asked_at=clock()), idempotency_key="open-read-timeout"
    )
    assert reply == "The test holds a position in ETH-USD-PERP."
    assert kraken.sizes[ETH] == SIZE
    assert len(kraken.sent) == 1
    assert any("TimeoutError" in line for line in lines)
    saved = await tables.find_manual_request(ACTOR, "open-read-timeout")
    assert saved is not None and saved.status == "open"

    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)

    clock.now += timedelta(minutes=2)
    orig_execute = kraken._execute
    kraken._execute = lambda record: Decimal(0)
    outage_desk_2 = _make_outage_desk(tables, clock, loop, lines)
    with pytest.raises(KeeperRequestError, match="refused \\(venue_empty\\)") as expired_exc:
        await outage_desk_2.start_test(
            _live_request(asked_at=clock()), idempotency_key="open-expired-read-timeout"
        )
    assert not isinstance(expired_exc.value, KeeperRequestUnknownError)
    kraken._execute = orig_execute


async def test_real_sqlite_wait_reports_unknown_when_all_reads_fail(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Report ``KeeperRequestUnknownError`` when neither records nor durable rows can be read.

    Given:
        A real SQLite keeper loop where a live manual open fills on poll 1 and then both
        ``KeeperDesk.read`` and ``get_manual_request`` raise ``TimeoutError`` until deadline.
    When:
        ``KeeperDesk.start_test`` exhausts ``ANSWER_PATIENCE``.
    Then:
        It raises ``KeeperRequestUnknownError`` instead of claiming zero exposure, and rescue
        ``flat`` closes the live position afterward.
    """
    tables, clock, kraken, loop, desk, lines = await _sqlite_world(live_db, {})
    orig_get = tables.get_manual_request
    outage_desk = _make_outage_desk(tables, clock, loop, lines)

    async def fail_get(public_id: str) -> ManualKeeperRequest | None:
        """Fail durable lookup while ``KeeperDesk.read`` is also timing out."""
        raise TimeoutError("manual lookup timed out")

    tables.get_manual_request = fail_get
    with pytest.raises(KeeperRequestUnknownError, match="latest records could not be read"):
        await outage_desk.start_test(
            _live_request(asked_at=clock()), idempotency_key="open-both-timeout"
        )
    assert kraken.sizes[ETH] == SIZE
    assert len(kraken.sent) == 1

    tables.get_manual_request = orig_get
    assert await desk.close(_live_request(None)) == "The position is closed."
    assert kraken.sizes[ETH] == Decimal(0)


async def _real_settings_world(tmp_path: Path, name: str, monkeypatch: pytest.MonkeyPatch) -> tuple[
    SQLAlchemyRepository,
    SettingsService,
    KeeperTables,
    FakeClock,
    FakeKraken,
    FuturesTargetKeeper,
    KeeperDesk,
    list[str],
]:
    """Wire a real SQLite repository and real ``SettingsService`` for atomic guard tests."""
    fixed = _FixedDateTime(MIDNIGHT)
    monkeypatch.setattr(identity_store, "datetime", fixed)
    monkeypatch.setattr(read_store, "datetime", fixed)
    db_url = f"sqlite+aiosqlite:///{(tmp_path / name).as_posix()}"
    SettingsService.clear_instance()
    settings = SettingsService(db_url, "tcp://127.0.0.1:1")
    repo = get_repository(db_url)
    await repo.create_all()
    await settings.update_setting(FUTURES_KEEPER_SWITCH, "on", updated_by=ACTOR)
    await settings.update_setting(
        FUTURES_KEEPER_TARGETS, {ETH: TARGET, BTC: TARGET}, updated_by=ACTOR
    )
    await settings.update_setting(LIVE_TRADING_MODE, "enabled", updated_by=ACTOR)
    tables = KeeperTables(repo, settings, selection=_selection(WALLET, _CREDENTIAL))
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))
    await _seed_candle(repo, BTC, float(PRICE))
    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    original_send = kraken.send

    async def checked_send(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Sync SQLite live records into ``FakeTables`` before ``FakeKraken.send`` checks them."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record, evidence=evidence)

    async def wait(seconds: float) -> None:
        """Advance clock and run one real keeper pass."""
        clock.now += timedelta(seconds=16)
        await loop.make_pass()

    kraken.send = checked_send
    lines: list[str] = []
    return (
        repo,
        settings,
        tables,
        clock,
        kraken,
        loop,
        KeeperDesk(tables, clock, wait, lines.append),
        lines,
    )


async def test_real_sqlite_atomic_close_retry_interleaving_preserves_newer_flat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Prevent a stale keyed close retry from regressing a concurrently committed newer flat.

    Given:
        A real SQLite database with real ``SettingsService`` where an old keyed close retry on
        ETH reads state at t1 before a newer ETH flat commits at t2, then executes its atomic
        save at t3.
    When:
        The interleaved retry completes ``KeeperDesk.close``.
    Then:
        The atomic SCD2 guard rejects the stale t0 write so ``futures_keeper_request`` stays at
        t2, and ETH still closes cleanly via its durable close child.
    """
    repo, settings, tables, clock, kraken, _, desk, lines = await _real_settings_world(
        tmp_path, "interleave.db", monkeypatch
    )
    try:
        assert (
            await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-race")
        ).startswith("The test holds")
        clock.now += timedelta(minutes=1)
        t0 = clock()
        close_row = await tables.enqueue_manual_close(
            ETH, ACTOR, idempotency_key="close-race", now=t0
        )
        assert close_row is not None
        t2 = t0 + timedelta(seconds=45)
        interleaved = False

        class _RacedDesk(KeeperDesk):
            """Desk wrapper injecting a concurrent newer flat between read and atomic save."""

            async def read(self) -> object:
                """Return pre-t2 snapshot at t1, then commit a newer t2 flat before t3."""
                nonlocal interleaved
                snap = await super().read()
                if not interleaved:
                    interleaved = True
                    await tables.save_request(_live_request(None, asked_at=t2))
                return snap

        raced_desk = _RacedDesk(tables, clock, desk.sleep, lines.append)
        assert await raced_desk.close(_live_request(None), idempotency_key="close-race") == (
            "The position is closed."
        )
        assert kraken.sizes[ETH] == Decimal(0)
        stored = await settings.get_setting_fresh(FUTURES_KEEPER_REQUEST)
        assert isinstance(stored, dict)
        assert datetime.fromisoformat(str(stored["asked_at"])) == t2
    finally:
        await repo.engine.dispose()
        SettingsService.clear_instance()


async def test_real_sqlite_atomic_close_retry_preserves_newer_other_contract_and_handles_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve newer cross-contract singleton requests and surface atomic write failures.

    Given:
        A real SQLite database with real ``SettingsService`` holding a newer BTC flat in
        ``futures_keeper_request`` while an older ETH keyed close retries, plus malformed stored
        payloads, a broken atomic write, and an older waiting BTC flat.
    When:
        The ETH keyed retry runs, malformed payloads are encountered, the atomic writer raises,
        and a newer ETH keyed close replaces an older waiting BTC flat.
    Then:
        The newer BTC command and malformed payloads are preserved,
        write failures raise ``KeeperRequestUnknownError``, and replacing an older
        waiting BTC flat emits a warning.
    """
    repo, settings, tables, clock, kraken, _, desk, lines = await _real_settings_world(
        tmp_path, "cross_contract.db", monkeypatch
    )
    try:
        initial_flat = _live_request(None, asked_at=clock() - timedelta(minutes=1))
        assert await tables.save_request_if_newer(initial_flat)
        assert await settings.get_setting_fresh(FUTURES_KEEPER_REQUEST) == initial_flat.document
        assert (
            await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-cross")
        ).startswith("The test holds")
        clock.now += timedelta(minutes=1)
        eth_t0 = clock()
        await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key="close-cross", now=eth_t0)
        btc_t2 = eth_t0 + timedelta(seconds=30)
        await tables.save_request(_live_request(None, instrument=BTC, asked_at=btc_t2))
        lines.clear()
        assert await desk.close(_live_request(None), idempotency_key="close-cross") == (
            "The position is closed."
        )
        assert kraken.sizes[ETH] == Decimal(0)
        stored_btc = await settings.get_setting_fresh(FUTURES_KEEPER_REQUEST)
        assert isinstance(stored_btc, dict)
        assert stored_btc["instrument"] == BTC
        assert datetime.fromisoformat(str(stored_btc["asked_at"])) == btc_t2
        assert not any("This replaces" in line for line in lines)

        for malformed in (
            "bad-string",
            {"instrument": ETH},
            {"asked_at": "not-a-date"},
            {"asked_at": "2026-12-16T09:00:00"},
            {"asked_at": "0001-01-01T00:00:00+01:00"},
        ):
            await settings.update_setting(FUTURES_KEEPER_REQUEST, malformed, updated_by=ACTOR)
            assert not await tables.save_request_if_newer(
                _live_request(None, asked_at=btc_t2 + timedelta(seconds=10))
            )
            assert await settings.get_setting_fresh(FUTURES_KEEPER_REQUEST) == malformed
        assert not await settings.save_futures_keeper_request_if_newer({}, ACTOR)
        await tables.save_request(_live_request(None, instrument=BTC, asked_at=btc_t2))

        assert (
            await desk.start_test(_live_request(asked_at=clock()), idempotency_key="open-warn")
        ).startswith("The test holds")
        await tables.save_request(
            _live_request(None, instrument=BTC, asked_at=clock() - timedelta(minutes=1))
        )
        clock.now += timedelta(minutes=1)
        orig_save = tables.save_request_if_newer

        async def broken_atomic_save(req: KeeperRequest) -> bool:
            """Simulate a DB timeout inside ``save_request_if_newer``."""
            raise TimeoutError("atomic save failed")

        tables.save_request_if_newer = broken_atomic_save
        with pytest.raises(KeeperRequestUnknownError, match="Nobody knows"):
            await desk.close(_live_request(None), idempotency_key="close-err")
        tables.save_request_if_newer = orig_save

        btc_order = KeeperOrder(scope_of(BTC), MIDNIGHT.date(), 0, "open", 1)
        btc_at = clock() - timedelta(minutes=2)
        await tables.save(
            [
                KeeperRecord(btc_order, SENT, BUY, LOT, btc_at, ends_at=at("15:00")),
                KeeperRecord(btc_order, ACCEPTED, BUY, LOT, btc_at, price=PRICE),
            ]
        )
        lines.clear()
        assert await desk.close(_live_request(None), idempotency_key="close-err") == (
            "The position is closed."
        )
        assert any("This replaces the request to close BTC-USD-PERP" in line for line in lines)
    finally:
        await repo.engine.dispose()
        SettingsService.clear_instance()
