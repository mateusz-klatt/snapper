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
from sqlalchemy.ext.asyncio import AsyncSession

import snapper.data.futures_keeper_request_store as request_store
import snapper.data.native_account_identity_store as identity_store
import snapper.data.native_account_read_store as read_store
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LoadedKeeperCredential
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
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.config.credentials import CredentialVersion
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
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.native_account_identity import NativeAccountPublicIdentity
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import FuturesKeeperRequest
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


async def test_exact_owner_close_under_stop_leaves_an_unrelated_round_intact(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Close only the named owner round under STOP when strategy also wants an open.

    Given: The parent partially filled, another unfinished round has the same number on a
        different day, and the synthetic venue reports their combined position.
    When: The stop is latched, the owner queues the exact close, and strategy wants an open.
    Then: Only the parent close reaches the synthetic venue for the confirmed parent quantity.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    binding = await tables.resolve_live_binding(wallet_public_id=WALLET)
    parent = await tables.enqueue_manual_open(
        _live_request(size=LOT), idempotency_key="parent", reference_price=PRICE, now=at("09:30")
    )
    order = KeeperOrder(scope_of(), at("09:33").date(), 17, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, LOT, at("09:33"), PRICE, ends_at=at("10:30"))
    accepted = replace(sent, event=ACCEPTED, size=SIZE, ends_at=None)
    sibling = replace(order, trading_day=order.trading_day - timedelta(days=1))
    earlier = replace(sent, order=sibling, happened_at=at("09:31"))
    earlier_fill = replace(earlier, event=ACCEPTED, ends_at=None)
    loaded = await _loaded_credential(tables)
    assert await tables.claim_live_opening(
        sent,
        manual_request_id=parent.public_id,
        claim_clock=lambda: at("09:33"),
        loaded_credential=loaded,
    )
    await tables.save([accepted, earlier, earlier_fill])
    rounds = read_rounds([earlier, earlier_fill, sent, accepted])
    await tables.sync_manual_requests(scope_of(), rounds, at("09:34"))
    async with repo.session() as session:
        await latch_live_halt(session, "test stop", LiveHaltActor("system", ACTOR, "system"))
        await session.commit()
    child = await tables.enqueue_live_close(
        NewKeeperCloseRequest(binding, ACTOR, "live", parent.public_id, "close-parent"),
        now=at("09:39"),
    )
    close_row = await tables.get_manual_request(child.public_id)
    assert close_row is not None
    wrong_attempt = replace(order, attempt=2)
    wrong_close = replace(
        close_row, first_sent_client_order_id=wrong_attempt.client_order_id
    ).to_keeper_request()
    assert wrong_close is not None
    assert choose_wish(rounds, wrong_close, None, at("09:40")) is None

    clock = FakeClock(at("09:40"))
    venue = FakeKraken(FakeTables(), clock)
    venue.sizes[ETH] = SIZE + LOT
    monkeypatch.setattr(
        tables, "read_wish", AsyncMock(return_value=KeeperWish(BUY, at("09:39"), "strategy"))
    )
    loop = FuturesTargetKeeper(tables, venue, WALLET, clock, loaded_credential=loaded)
    await loop.make_pass()

    [close] = venue.sent
    assert close.order == replace(order, purpose="close")
    assert close.side == SELL and close.size == SIZE
    assert venue.sizes == {ETH: LOT, BTC: Decimal(0)}
    receipt = await tables.get_manual_request(child.public_id)
    assert receipt is not None and receipt.status == "closing"


async def test_browser_enqueue_guards_recheck_modes_and_fenced_stop(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Keep the durable browser enqueue safe if state changes after route readiness checks.

    Given: Browser-compatible terms and a stop committed before the enqueue transaction.
    When: Live or rehearsal opens and close variants reach the durable enqueue methods.
    Then: The browser APIs refuse rehearsal mode, operator override, and opens under STOP.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    binding = await tables.resolve_live_binding(wallet_public_id=WALLET)
    now = at("09:30")
    opening = NewKeeperOpenRequest(binding, ACTOR, "live", ETH, BUY, SIZE, PRICE, now, "open")
    closing = NewKeeperCloseRequest(binding, ACTOR, "live", str(uuid7()), "close")
    with pytest.raises(KeeperRequestValidationError) as dry_run_open:
        await tables.enqueue_live_open(replace(opening, mode="dry_run"), now=now)
    assert dry_run_open.value.code == REQUEST_INVALID_PAYLOAD
    for rejected in (
        replace(closing, mode="dry_run"),
        replace(closing, allow_operator_override=True),
    ):
        with pytest.raises(KeeperRequestValidationError) as invalid_close:
            await tables.enqueue_live_close(rejected, now=now)
        assert invalid_close.value.code == REQUEST_INVALID_PAYLOAD
    async with repo.session() as session:
        await latch_live_halt(session, "test stop", LiveHaltActor("system", ACTOR, "system"))
        await session.commit()
    with pytest.raises(KeeperRequestConflictError) as stopped:
        await tables.enqueue_live_open(opening, now=now)
    assert stopped.value.code == LIVE_HALT_LATCHED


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


async def _loaded_credential(tables: KeeperTables) -> LoadedKeeperCredential:
    """Build the public selection fixture from its verified wallet binding."""
    binding = await tables.resolve_live_binding(wallet_public_id=WALLET)
    return LoadedKeeperCredential(
        CredentialVersion(
            public_id=binding.credential_public_id,
            wallet_public_id=binding.wallet_public_id,
            exchange="kraken_futures",
            credential_type="api_key_secret",
            timestamp=binding.credential_timestamp,
        ),
        binding.environment,
    )


async def test_manual_claim_refuses_an_unloaded_or_rotated_credential(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
) -> None:
    """Hold the selected credential and its exact epoch in the live claiming transaction.

    Given: A durable live opening and the verified credential it was submitted against.
    When: A client supplies no revision, a different selection, or a revision that has rotated.
    Then: The request stays queued and neither a round binding nor a sent record is created.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    loaded = await _loaded_credential(tables)
    assert loaded.revision is not None
    opening = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="credential-guard", reference_price=PRICE, now=at("09:30")
    )
    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 1, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, SIZE, at("09:31"), ends_at=at("10:31"))

    stale = (
        replace(loaded, revision=None),
        replace(loaded, environment="demo"),
        replace(loaded, revision=replace(loaded.revision, wallet_public_id=str(uuid7()))),
        replace(loaded, revision=replace(loaded.revision, exchange="kraken")),
        replace(loaded, revision=replace(loaded.revision, public_id=str(uuid7()))),
        replace(loaded, revision=replace(loaded.revision, timestamp=at("09:31"))),
    )
    for candidate in stale:
        assert not await tables.claim_live_opening(
            sent,
            manual_request_id=opening.public_id,
            claim_clock=lambda: at("09:31"),
            loaded_credential=candidate,
        )
    await repo.rotate_wallet_credential(
        loaded.revision.public_id, "fixture-rotated", None, SESSION, 100, at("09:31")
    )
    assert not await tables.claim_live_opening(
        sent,
        manual_request_id=opening.public_id,
        claim_clock=lambda: at("09:31"),
        loaded_credential=loaded,
    )
    assert await tables.get_manual_request(opening.public_id) == opening
    assert await tables.load("live") == {}


@pytest.mark.parametrize("change", ["halt", "rotation", "proof"])
async def test_manual_send_rechecks_the_exact_bound_opening(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    change: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse dispatch after an intervening change to the live account or halt state.

    Given: A manual request that becomes durably bound to its first client order.
    When: A dispatch check names a different order or the stop, credential, or proof changes.
    Then: Only the exact claimed order with the current credential and released stop is allowed.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    loaded = await _loaded_credential(tables)
    assert loaded.revision is not None
    opening = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="dispatch-guard", reference_price=PRICE, now=at("09:30")
    )
    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 1, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, SIZE, at("09:31"), ends_at=at("10:31"))

    async def current(record: KeeperRecord, request_id: str = opening.public_id) -> bool:
        """Check the order against the loaded credential under test."""
        return await tables.manual_open_is_current(
            record, manual_request_id=request_id, loaded_credential=loaded
        )

    assert not await current(sent)
    assert await tables.claim_live_opening(
        sent,
        manual_request_id=opening.public_id,
        claim_clock=lambda: at("09:31"),
        loaded_credential=loaded,
    )
    assert await current(sent)
    assert not await current(sent, str(uuid7()))
    assert not await current(replace(sent, event=EXPIRED, size=Decimal(0)))
    assert not await current(replace(sent, order=replace(order, attempt=2)))
    if change == "halt":
        async with repo.session() as session:
            await latch_live_halt(session, "stop", LiveHaltActor("system", ACTOR, "system"))
            await session.commit()
        assert not await tables.claim_live_opening(
            sent,
            manual_request_id=opening.public_id,
            claim_clock=lambda: at("09:31"),
            loaded_credential=loaded,
        )
    elif change == "rotation":
        await repo.rotate_wallet_credential(
            loaded.revision.public_id, "fixture-rotated", None, SESSION, 100, at("09:31")
        )
    else:
        binding = await tables.resolve_live_binding(wallet_public_id=WALLET)
        refreshed = replace(binding, identity_proof_public_id=str(uuid7()))
        monkeypatch.setattr(tables, "_resolve_live_binding", AsyncMock(return_value=refreshed))
    assert not await current(sent)


@pytest.mark.parametrize("already_bound", [False, True])
async def test_manual_claim_checks_expiry_after_request_locks(
    live_db: tuple[SQLAlchemyRepository, FakeSettings, KeeperTables],
    monkeypatch: pytest.MonkeyPatch,
    already_bound: bool,
) -> None:
    """Prevent a claimant from using a timestamp taken before a contested request lock.

    Given: A live manual opening expires one second after the claimant's first clock read,
        and its round binding may already exist without a sent record.
    When: The clock crosses expiry while the store is acquiring the binding's request locks.
    Then: The transaction leaves the request unchanged and appends no sent record.
    """
    repo, _, tables = live_db
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    loaded = await _loaded_credential(tables)
    opening = await tables.enqueue_manual_open(
        _live_request(), idempotency_key="post-lock-expiry", reference_price=PRICE, now=at("09:30")
    )
    clock = FakeClock(at("09:34:59"))
    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 1, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, SIZE, clock(), ends_at=at("10:31"))
    if already_bound:
        binding = await tables.resolve_live_binding(wallet_public_id=WALLET)
        async with repo.session() as session:
            await request_store.claim_next_request(
                session, binding.account_slot("live"), now=at("09:31")
            )
            await request_store.bind_open_round(
                session,
                opening.public_id,
                KeeperRoundBinding(order.trading_day, order.round_number, order.client_order_id),
                now=at("09:31"),
            )
            await session.commit()
    before_claim = await tables.get_manual_request(opening.public_id)
    assert before_claim is not None
    original_load = request_store._load_locked_request

    async def lock_then_advance(session: AsyncSession, public_id: str) -> FuturesKeeperRequest:
        """Reload the locked row at the exact expiry instant."""
        row = await original_load(session, public_id)
        clock.now = at("09:35")
        return row

    monkeypatch.setattr(request_store, "_load_locked_request", lock_then_advance)
    assert not await tables.claim_live_opening(
        sent, manual_request_id=opening.public_id, claim_clock=clock, loaded_credential=loaded
    )
    assert clock() == at("09:35")
    assert await tables.get_manual_request(opening.public_id) == before_claim
    assert await tables.load("live") == {}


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
    assert replace(close_no_round, round_number=7).to_keeper_request() is None
    close_on_day = replace(close_no_round, round_number=7, trading_day=at("09:30").date())
    assert close_on_day.to_keeper_request() is None
    assert replace(close_on_day, first_sent_client_order_id="malformed").to_keeper_request() is None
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

    async def checked_send(record: KeeperRecord) -> object:
        """Sync SQLite live records into ``FakeTables`` before ``FakeKraken.send`` checks them."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record)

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
    tables, clock, kraken, loop, desk, _ = await _sqlite_world(live_db, {})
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
    assert await tables.enqueue_manual_close(ETH, ACTOR, idempotency_key=None, now=clock()) is None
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
    tables = KeeperTables(repo, settings)
    await _seed_identity_proof(repo, WALLET, str(uuid7()))
    await _seed_candle(repo, ETH, float(PRICE))
    await _seed_candle(repo, BTC, float(PRICE))
    clock = FakeClock(at("09:30"))
    fake_store = FakeTables()
    kraken = FakeKraken(fake_store, clock)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock)
    original_send = kraken.send

    async def checked_send(record: KeeperRecord) -> object:
        """Sync SQLite live records into ``FakeTables`` before ``FakeKraken.send`` checks them."""
        loaded = await tables.load("live")
        fake_store.records = [r for items in loaded.values() for r in items]
        return await original_send(record)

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
        The ETH keyed retry runs, malformed payloads are overwritten, the atomic writer raises,
        and a newer ETH keyed close replaces an older waiting BTC flat.
    Then:
        The newer BTC command is preserved without clobbering, malformed payloads are safely
        replaced, write failures raise ``KeeperRequestUnknownError``, and replacing an older
        waiting BTC flat emits a warning.
    """
    repo, settings, tables, clock, kraken, _, desk, lines = await _real_settings_world(
        tmp_path, "cross_contract.db", monkeypatch
    )
    try:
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
        ):
            await settings.update_setting(FUTURES_KEEPER_REQUEST, malformed, updated_by=ACTOR)
            assert await tables.save_request_if_newer(
                _live_request(None, asked_at=btc_t2 + timedelta(seconds=10))
            )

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
