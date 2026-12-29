"""Regression tests for PR #1293 Codex Round 3 findings 1, 2, 4b, 5a, 5c, 6, 7, and 8."""

from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import update

from snapper.application.futures_keeper import database
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.database import LiveFlatOutcome
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_LIVE_EXIT
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import live_exit_storage_key
from snapper.application.futures_keeper.settings import read_live_exits
from snapper.application.futures_keeper.settings import read_live_flat_replay
from snapper.application.futures_keeper.settings import read_target
from snapper.application.services.settings import SettingsService
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperRequestStoreError
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import CLOSE_DEADLINE
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper import parse_close_deadline
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper import with_close_deadline
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Setting
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.kraken_futures_keeper_venue import KrakenFuturesKeeperVenue
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import CREDENTIAL
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import NATIVE_ACCOUNT
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of
from tests.application.futures_keeper.test_part2_cutover_and_halt import _seed_identity_proof

BUY = TradeSideEnum.BUY
SELL = TradeSideEnum.SELL
_DEMO_ACCOUNT = "01975a8b-3c7d-7000-8000-dddddddd1111"
_PROD_ACCOUNT = "01975a8b-3c7d-7000-8000-eeeeeeee2222"


async def _seed_wallet_and_credential(
    repository: SQLAlchemyRepository,
    *,
    wallet_id: str,
    credential_id: str,
    credential_ts: datetime,
) -> None:
    """Seed one active live wallet, released live halt latch, and Kraken Futures credential."""
    async with repository.session() as session:
        session.add(
            Wallet(
                public_id=wallet_id,
                label="round4-wallet",
                is_paper=False,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=credential_ts,
                known_to=KNOWN_TO_MAX,
            )
        )
        session.add(
            WalletCredential(
                public_id=credential_id,
                wallet_public_id=wallet_id,
                exchange=ExchangeEnum.KRAKEN_FUTURES.value,
                credential_type="api_key_secret",
                encrypted_payload="synthetic-ciphertext",
                session_id=str(uuid7()),
                sequence_id=2,
                timestamp=credential_ts,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()


@dataclass(frozen=True, slots=True)
class _ProofSpec:
    """Parameters for seeding one verified Kraken Futures identity proof."""

    wallet_id: str
    native_account_id: str
    environment: KeeperRequestEnvironment
    credential_id: str
    credential_ts: datetime
    sequence_id: int = 10


async def _seed_proof(repository: SQLAlchemyRepository, spec: _ProofSpec) -> None:
    """Persist one verified Kraken Futures native account identity proof."""
    selection = ExecutionClientSelection(
        wallet_public_id=spec.wallet_id,
        exchange=ExchangeEnum.KRAKEN_FUTURES.value,
        mode="live",
        environment=spec.environment,
        public_api_origin=(
            "https://futures.kraken.com"
            if spec.environment == "production"
            else "https://demo-futures.kraken.com"
        ),
        credential_public_id=spec.credential_id,
        credential_timestamp=spec.credential_ts,
    )
    await _seed_identity_proof(repository, selection, spec.native_account_id, spec.sequence_id)


async def _enable_live_settings(settings: SettingsService) -> None:
    """Enable live mode and the ETH target in real SettingsService."""
    await settings.update_setting(LIVE_TRADING_MODE, "enabled", updated_by="test")
    await settings.update_setting(FUTURES_KEEPER_SWITCH, "on", updated_by="test")
    await settings.update_setting(FUTURES_KEEPER_TARGETS, {ETH: TARGET}, updated_by="test")


async def test_flat_and_claim_live_opening_serialize_in_both_orders(
    tmp_path: Path,
) -> None:
    """Serialize ``commit_live_flat`` and ``claim_live_opening`` so neither races past the other.

    Given: Real SQLAlchemy ``KeeperTables`` and ``SettingsService`` with a live wallet and
        verified production binding.
    When: (1) A manual open claims and binds ``SENT`` before ``commit_live_flat`` enters the
        lock, and (2) ``commit_live_flat`` writes a cutoff before ``claim_live_opening`` tries
        to claim an older manual open or older strategy signal.
    Then: Case (1) detects the bound ``SENT`` under the lock and enqueues a child close
        instead of returning ``cutoff``; Case (2) refuses the manual open with
        ``operator_flat`` and rejects the strategy claim with zero ``SENT`` rows written.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'round4_f1.db'}"
    repo = SQLAlchemyRepository(db_url=db_url)
    await repo.create_all()
    settings = SettingsService(db_url, "")
    try:
        cred_ts = at("08:00")
        await _seed_wallet_and_credential(
            repo, wallet_id=WALLET, credential_id=CREDENTIAL, credential_ts=cred_ts
        )
        await _seed_proof(
            repo,
            _ProofSpec(
                wallet_id=WALLET,
                native_account_id=NATIVE_ACCOUNT,
                environment="production",
                credential_id=CREDENTIAL,
                credential_ts=cred_ts,
            ),
        )
        await _enable_live_settings(settings)
        tables = KeeperTables(repo, settings)
        binding = await tables.resolve_live_binding(wallet_public_id=WALLET)

        open_req = await tables.enqueue_live_open(
            NewKeeperOpenRequest(
                binding=binding,
                requested_by_user_public_id=OWNER_ACTOR,
                mode="live",
                instrument=ETH,
                side=BUY,
                size=LOT,
                reference_price=PRICE,
                reference_price_at=at("12:00"),
                idempotency_key="f1-open-1",
            ),
            now=at("12:00"),
        )
        claimed = await tables.claim_live_request(
            binding.account_slot("live"), WALLET, now=at("12:00:01")
        )
        assert claimed is not None and claimed.public_id == open_req.public_id
        sent_open = KeeperRecord(
            KeeperOrder(scope_of(), at("12:00").date(), 1, "open", 1),
            SENT,
            BUY,
            LOT,
            at("12:00:05"),
            PRICE,
            reason="manual open",
            ends_at=at("13:00:05"),
        )
        assert await tables.claim_live_opening(
            sent_open,
            manual_request_id=open_req.public_id,
            key=binding,
            now=at("12:00:05"),
            decided_at=at("12:00"),
        )
        flat_req = KeeperRequest(
            instrument=ETH,
            mode="live",
            side=None,
            size=None,
            asked_at=at("12:00:04"),
            asked_by=OWNER_ACTOR,
        )
        outcome = await tables.commit_live_flat(flat_req, binding, binding, now=at("12:00:04"))
        assert outcome.kind == "manual_close"
        assert outcome.close_request is not None
        assert outcome.close_request.parent_open_public_id == open_req.public_id

        finished = KeeperRecord(sent_open.order, FINISHED, BUY, NOTHING, at("12:00:30"))
        await tables.save([finished])
        claimed_close = await tables.claim_live_request(
            binding.account_slot("live"), WALLET, now=at("12:00:25")
        )
        assert claimed_close is not None
        assert claimed_close.public_id == outcome.close_request.public_id
        await tables.mark_live_closed(outcome.close_request.public_id, now=at("12:00:31"))

        open_req_2 = await tables.enqueue_live_open(
            NewKeeperOpenRequest(
                binding=binding,
                requested_by_user_public_id=OWNER_ACTOR,
                mode="live",
                instrument=ETH,
                side=BUY,
                size=LOT,
                reference_price=PRICE,
                reference_price_at=at("12:01"),
                idempotency_key="f1-open-2",
            ),
            now=at("12:01"),
        )
        await tables.claim_live_request(binding.account_slot("live"), WALLET, now=at("12:01:01"))
        cutoff_outcome = await tables.commit_live_flat(
            KeeperRequest(
                instrument=ETH,
                mode="live",
                side=None,
                size=None,
                asked_at=at("12:01:05"),
                asked_by=OWNER_ACTOR,
            ),
            binding,
            None,
            now=at("12:01:05"),
        )
        assert cutoff_outcome.kind == "cutoff"
        sent_open_2 = KeeperRecord(
            KeeperOrder(scope_of(), at("12:01").date(), 2, "open", 1),
            SENT,
            BUY,
            LOT,
            at("12:01:08"),
            PRICE,
            reason="raced open",
            ends_at=at("13:01:08"),
        )
        assert not await tables.claim_live_opening(
            sent_open_2,
            manual_request_id=open_req_2.public_id,
            key=binding,
            now=at("12:01:08"),
            decided_at=at("12:01"),
        )
        refused = await tables.get_live_request(open_req_2.public_id)
        assert refused is not None and refused.status == "refused"
        assert refused.refusal_code == OPERATOR_FLAT_REASON

        strat_sent = KeeperRecord(
            KeeperOrder(scope_of(), at("12:01").date(), 0, "open", 1),
            SENT,
            BUY,
            LOT,
            at("12:01:09"),
            PRICE,
            reason="raced strategy",
            ends_at=at("15:00"),
        )
        assert not await tables.claim_live_opening(
            strat_sent, key=binding, decided_at=at("12:01:02")
        )
    finally:
        await repo.engine.dispose()


async def test_slow_executor_clock_derives_venue_deadline_and_unbounded_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Derive closing ``processBefore`` from Kraken server time and recover without it when blind.

    Given: An open live strategy round when (1) the executor's local clock trails Kraken's
        ``server_time`` by five minutes, and (2) ``openpositions`` is unreadable with no
        recent venue clock estimate or after an expired closing attempt.
    When: ``FuturesTargetKeeper.make_pass`` sends the scheduled closing order.
    Then: Case (1) sets ``processBefore`` to ``server_time + CLOSE_DEADLINE`` (not the stale
        local clock); Case (2) sends reduce-only with ``expires_at=None`` and no deadline tag.
    """
    clock = FakeClock(at("14:55"))
    tables = FakeTables()
    kraken = FakeKraken(tables, clock)
    kraken.sizes[ETH] = LOT
    opened = KeeperOrder(scope_of(), at("09:05").date(), 0, "open", 1)
    tables.records = [
        KeeperRecord(opened, SENT, BUY, LOT, at("09:05"), PRICE, ends_at=at("15:00")),
        KeeperRecord(opened, ACCEPTED, BUY, LOT, at("09:05:01"), PRICE),
    ]
    kraken_ahead = at("15:00:05")

    async def skewed_position(_instrument: str) -> KeeperPosition:
        """Return Kraken's position five minutes ahead of local executor time."""
        return KeeperPosition(LOT, clock(), kraken_ahead, 1)

    monkeypatch.setattr(kraken, "read_position", skewed_position)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    await loop.make_pass()
    assert len(kraken.sent) == 1
    expected_deadline = kraken_ahead + CLOSE_DEADLINE
    assert kraken.sent_deadlines[0] == expected_deadline
    assert parse_close_deadline(kraken.sent[0].reason) == expected_deadline

    clock_blind = FakeClock(at("15:00:05"))
    tables_blind = FakeTables()
    kraken_blind = FakeKraken(tables_blind, clock_blind)
    kraken_blind.sizes[ETH] = LOT
    kraken_blind.failures.add("read_position")
    tables_blind.records = list(tables.records[:2])
    loop_blind = FuturesTargetKeeper(
        tables_blind, kraken_blind, WALLET, clock_blind, credential=LOADED
    )
    for _ in range(3):
        await loop_blind.make_pass()
    assert len(kraken_blind.sent) == 1
    assert kraken_blind.sent_deadlines[0] is None
    assert parse_close_deadline(kraken_blind.sent[0].reason) is None

    clock_exp = FakeClock(at("15:02:00"))
    tables_exp = FakeTables()
    kraken_exp = FakeKraken(tables_exp, clock_exp)
    kraken_exp.sizes[ETH] = LOT
    close_1 = KeeperOrder(scope_of(), at("09:05").date(), 0, "close", 1)
    tables_exp.records = [
        *tables.records[:2],
        KeeperRecord(close_1, SENT, SELL, LOT, at("15:00:05"), PRICE),
        KeeperRecord(close_1, EXPIRED, SELL, NOTHING, at("15:00:06"), reason="expired"),
    ]
    loop_exp = FuturesTargetKeeper(tables_exp, kraken_exp, WALLET, clock_exp, credential=LOADED)
    await loop_exp.make_pass()
    assert len(kraken_exp.sent) == 1
    assert kraken_exp.sent_deadlines[0] is None
    assert parse_close_deadline(kraken_exp.sent[0].reason) is None


async def test_partial_close_blocks_reopen_and_per_order_reconcile_preserves_settled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Block same-side opens on partially filled closes and isolate per-order reconciliation.

    Given: (1) A finished round with a closing order partially filled (0.005 of 0.015) and no
        terminal outcome; (2) a loop with two unanswered closing orders where order two times
        out during ``reconcile_closings``.
    When: ``decide`` evaluates a new same-side open, and ``_collect_fills`` runs.
    Then: Same-side opening stays blocked until a terminal outcome arrives, ``reconcile_closings``
        runs strictly before ``read_fills``, and order one's terminal record persists despite
        order two timing out.
    """
    scope = scope_of()
    open_order = KeeperOrder(scope, at("09:00").date(), 1, "open", 1)
    close_order = KeeperOrder(scope, at("09:00").date(), 1, "close", 1)
    partial_records = [
        KeeperRecord(open_order, SENT, BUY, LOT, at("09:00"), PRICE, ends_at=at("10:00")),
        KeeperRecord(open_order, ACCEPTED, BUY, LOT, at("09:00:01"), PRICE),
        KeeperRecord(close_order, SENT, SELL, LOT, at("10:00"), PRICE),
        KeeperRecord(
            close_order, f"{FILL_PREFIX}f1", SELL, Decimal("0.005"), at("10:00:02"), PRICE
        ),
        KeeperRecord(open_order, FINISHED, BUY, NOTHING, at("10:01")),
    ]
    plan = FakeTables().instructions
    assert isinstance(plan.targets, dict)
    target = read_target(plan.targets, scope)
    assert target is not None
    look = KeeperLook(
        now=at("10:03"),
        wish=KeeperWish(BUY, at("10:02"), "new open", round_number=2),
        position=KeeperPosition(NOTHING, at("10:03"), at("10:03"), 1),
    )
    blocked = decide(target.plan, read_rounds(partial_records), look)
    assert blocked.reason == "a closing order from an earlier round is still unsettled"

    settled_records = [
        *partial_records,
        KeeperRecord(close_order, REFUSED, SELL, NOTHING, at("10:00:05"), reason="cancelled"),
    ]
    unblocked = decide(target.plan, read_rounds(settled_records), look)
    assert unblocked.reason != "a closing order from an earlier round is still unsettled"

    clock = FakeClock(at("12:00"))
    tables = FakeTables()
    kraken = FakeKraken(tables, clock)
    close_a = KeeperOrder(scope, at("09:00").date(), 1, "close", 1)
    close_b = KeeperOrder(scope, at("09:00").date(), 2, "close", 1)
    open_b = KeeperOrder(scope, at("09:00").date(), 2, "open", 1)
    tables.records = [
        *partial_records[:3],
        KeeperRecord(open_order, FINISHED, BUY, NOTHING, at("10:01")),
        KeeperRecord(open_b, SENT, BUY, LOT, at("11:00"), PRICE, ends_at=at("11:30")),
        KeeperRecord(open_b, ACCEPTED, BUY, LOT, at("11:00:01"), PRICE),
        KeeperRecord(close_b, SENT, SELL, LOT, at("11:30"), PRICE),
        KeeperRecord(open_b, FINISHED, BUY, NOTHING, at("11:31")),
    ]
    call_order: list[str] = []

    async def per_order_reconcile(closings: list[KeeperRecord]) -> tuple[KeeperRecord, ...]:
        """Return EXPIRED for close_a and raise TimeoutError for close_b."""
        call_order.append(f"reconcile:{closings[0].order.client_order_id}")
        if closings[0].order == close_a:
            return (KeeperRecord(close_a, EXPIRED, SELL, NOTHING, at("12:00"), reason="expired"),)
        raise TimeoutError("slow batch order")

    real_read_fills = kraken.read_fills

    async def traced_read_fills(orders: list[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Trace that read_fills runs strictly after reconcile_closings."""
        call_order.append("read_fills")
        return await real_read_fills(orders)

    monkeypatch.setattr(kraken, "reconcile_closings", per_order_reconcile)
    monkeypatch.setattr(kraken, "read_fills", traced_read_fills)
    loop = FuturesTargetKeeper(tables, kraken, WALLET, clock, credential=LOADED)
    await loop.make_pass()
    assert call_order[0] == f"reconcile:{close_a.client_order_id}"
    assert "read_fills" in call_order
    assert call_order.index(f"reconcile:{close_a.client_order_id}") < call_order.index("read_fills")
    assert any(rec.order == close_a and rec.event == EXPIRED for rec in tables.records)


async def test_cross_env_proof_routing_and_keyed_strategy_flat_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify cross-env proof routing and keyed strategy flat replay against real SQLite.

    Given: A live wallet with a retained ``demo`` proof and a newer active ``production``
        credential without a stored production proof yet, plus an open strategy round.
    When: ``flat`` closes strategy round one with an idempotency key, strategy round two
        opens, and the operator retries the same keyed ``flat`` during a request-table outage.
    Then: ``flat`` verifies the active production account directly (never routing to demo),
        and the retry replays round one without touching round two while rejecting key reuse
        for a different contract.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'round4_f68.db'}"
    repo = SQLAlchemyRepository(db_url=db_url)
    await repo.create_all()
    settings = SettingsService(db_url, "")
    try:
        demo_cred = str(uuid7())
        await _seed_wallet_and_credential(
            repo, wallet_id=WALLET, credential_id=demo_cred, credential_ts=at("08:00")
        )
        await _seed_proof(
            repo,
            _ProofSpec(
                wallet_id=WALLET,
                native_account_id=_DEMO_ACCOUNT,
                environment="demo",
                credential_id=demo_cred,
                credential_ts=at("08:00"),
            ),
        )
        async with repo.session() as session:
            await session.execute(
                update(WalletCredential)
                .where(WalletCredential.public_id == demo_cred)
                .values(known_to=at("09:00"))
            )
            session.add(
                WalletCredential(
                    public_id=str(uuid7()),
                    wallet_public_id=WALLET,
                    exchange=ExchangeEnum.KRAKEN_FUTURES.value,
                    credential_type="api_key_secret",
                    encrypted_payload="synthetic-prod-ciphertext",
                    session_id=str(uuid7()),
                    sequence_id=3,
                    timestamp=at("09:00"),
                    known_to=KNOWN_TO_MAX,
                )
            )
            await session.commit()
        await _enable_live_settings(settings)

        async def resolve_prod(
            wallet: str | None, env: KeeperRequestEnvironment | None
        ) -> KeeperVerifiedAccount | None:
            """Simulate direct Kraken verification of the active production key."""
            _ = (wallet, env)
            return KeeperVerifiedAccount(WALLET, _PROD_ACCOUNT, "production")

        tables = KeeperTables(repo, settings, running_account_resolver=resolve_prod)
        clock = FakeClock(at("10:00"))
        round1_open = KeeperOrder(scope_of(), at("09:05").date(), 0, "open", 1)
        await tables.save(
            [
                KeeperRecord(round1_open, SENT, BUY, LOT, at("09:05"), PRICE, ends_at=at("15:00")),
                KeeperRecord(round1_open, ACCEPTED, BUY, LOT, at("09:05:01"), PRICE),
            ]
        )

        async def close_round1(_seconds: float) -> None:
            """Finish round 1 once the production LiveExitIntent is written."""
            raw = await settings.get_setting_fresh(FUTURES_KEEPER_LIVE_EXIT)
            exits = read_live_exits(raw, scope_of())
            assert any(
                item.environment == "production" and item.native_account_id == _PROD_ACCOUNT
                for item in exits
            )
            await tables.save([KeeperRecord(round1_open, FINISHED, BUY, NOTHING, at("10:00:05"))])
            clock.now += timedelta(seconds=5)

        desk = KeeperDesk(tables, clock, close_round1, lambda _line: None)
        flat_req = KeeperRequest(
            instrument=ETH,
            mode="live",
            side=None,
            size=None,
            asked_at=at("10:00"),
            asked_by=OWNER_ACTOR,
        )
        assert (
            await desk.close(flat_req, idempotency_key="strat-flat-key-1")
            == "The position is closed."
        )

        round2_open = KeeperOrder(scope_of(), at("09:05").date() + timedelta(days=1), 0, "open", 1)
        await tables.save(
            [
                KeeperRecord(round2_open, SENT, BUY, LOT, at("10:10"), PRICE, ends_at=at("15:00")),
                KeeperRecord(round2_open, ACCEPTED, BUY, LOT, at("10:10:01"), PRICE),
            ]
        )
        tables_outage = KeeperTables(repo, settings, running_account_resolver=resolve_prod)
        monkeypatch.setattr(
            tables_outage,
            "find_live_request_by_idempotency_key",
            AsyncMock(side_effect=TimeoutError("request table down")),
        )
        desk_retry = KeeperDesk(tables_outage, clock, AsyncMock(), lambda _line: None)
        assert (
            await desk_retry.close(flat_req, idempotency_key="strat-flat-key-1")
            == "The position is closed."
        )
        with pytest.raises(KeeperRequestError, match="different request"):
            await desk_retry.close(
                flat_req.model_copy(update={"instrument": "BTC-USD-PERP"}),
                idempotency_key="strat-flat-key-1",
            )
    finally:
        await repo.engine.dispose()


async def test_composite_env_cutoffs_and_authoritative_legacy_close_settlement(
    tmp_path: Path,
) -> None:
    """Isolate demo vs production cutoffs in settings and authoritatively settle legacy closes.

    Given: Real SQLAlchemy ``KeeperTables`` and ``SettingsService`` holding an unbounded
        legacy closing ``SENT`` record.
    When: Demo and production ETH cutoffs are both saved, and ``settle_legacy_close`` runs
        with blank note, unverified Kraken absence, verified absence, and duplicate retry.
    Then: Both environment cutoffs coexist under composite keys without clobbering each
        other, and legacy settlement records ``EXPIRED`` strictly once Kraken confirms absence.
    """
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'round4_f57.db'}"
    repo = SQLAlchemyRepository(db_url=db_url)
    await repo.create_all()
    settings = SettingsService(db_url, "")
    try:
        absent_flag = False

        async def verify_absent(
            cid: str,
            instrument: str,
            wallet: str,
            env: KeeperRequestEnvironment | None,
        ) -> tuple[bool, datetime | None]:
            """Simulate live Kraken absence check for legacy close settlement."""
            _ = (cid, instrument, wallet, env)
            return (True, at("12:30")) if absent_flag else (False, None)

        tables = KeeperTables(repo, settings, legacy_close_verifier=verify_absent)
        demo_cutoff = LiveExitIntent(
            wallet_public_id=WALLET,
            native_account_id=_DEMO_ACCOUNT,
            environment="demo",
            instrument=ETH,
            asked_at=at("11:00"),
            asked_by=OWNER_ACTOR,
        )
        prod_cutoff = LiveExitIntent(
            wallet_public_id=WALLET,
            native_account_id=_PROD_ACCOUNT,
            environment="production",
            instrument=ETH,
            asked_at=at("11:05"),
            asked_by=OWNER_ACTOR,
        )
        await tables.save_live_exit(demo_cutoff)
        await tables.save_live_exit(prod_cutoff)
        stored_map = await settings.get_setting_fresh(FUTURES_KEEPER_LIVE_EXIT)
        assert isinstance(stored_map, dict)
        assert live_exit_storage_key(WALLET, _DEMO_ACCOUNT, "demo", ETH) in stored_map
        assert live_exit_storage_key(WALLET, _PROD_ACCOUNT, "production", ETH) in stored_map
        exits = read_live_exits(stored_map, scope_of())
        assert {item.environment for item in exits} == {"demo", "production"}

        desk = KeeperDesk(tables, FakeClock(at("12:00")), AsyncMock(), lambda _line: None)
        legacy_open = KeeperOrder(scope_of(), at("09:05").date(), 0, "open", 1)
        legacy_close = KeeperOrder(scope_of(), at("09:05").date(), 0, "close", 1)
        await tables.save(
            [
                KeeperRecord(legacy_open, SENT, BUY, LOT, at("09:05"), PRICE, ends_at=at("15:00")),
                KeeperRecord(legacy_open, ACCEPTED, BUY, LOT, at("09:05:01"), PRICE),
                KeeperRecord(legacy_close, SENT, SELL, LOT, at("09:30"), PRICE),
                KeeperRecord(legacy_open, FINISHED, BUY, NOTHING, at("09:35")),
            ]
        )
        with pytest.raises(KeeperRequestError, match="non-empty evidence note"):
            await desk.settle_legacy_close(legacy_close.client_order_id, OWNER_ACTOR, "   ")
        with pytest.raises(KeeperRequestError, match="did not authoritatively confirm"):
            await desk.settle_legacy_close(legacy_close.client_order_id, OWNER_ACTOR, "checked")
        absent_flag = True
        msg = await desk.settle_legacy_close(
            legacy_close.client_order_id, OWNER_ACTOR, "verified on kraken"
        )
        assert legacy_close.client_order_id in msg
        with pytest.raises(KeeperRequestError, match="already has execution or terminal evidence"):
            await desk.settle_legacy_close(
                legacy_close.client_order_id, OWNER_ACTOR, "verified again"
            )
    finally:
        await repo.engine.dispose()


async def test_round4_database_edge_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise database savepoint, replay, corrupt-setting, and direct verifier edge paths.

    Given: A real SQLite ``KeeperTables`` with seeded wallet, proof, and settings.
    When: Exercising corrupt ``futures_keeper_live_exit`` JSON, fail-closed missing account
        cutoff checks, duplicate keyed ``save_live_exit`` and ``commit_live_flat`` replays,
        savepoint request outages, unsent manual open refusal races, and direct
        ``verify_legacy_close_absent`` credential checks.
    Then: Every fail-closed guard, nested savepoint fallback, and direct venue check behaves
        deterministically without aborting valid flat commits.
    """
    assert read_live_flat_replay(None, OWNER_ACTOR, "k") is None
    assert read_live_flat_replay({"other": {}}, OWNER_ACTOR, "k") is None

    db_url = f"sqlite+aiosqlite:///{tmp_path / 'round4_db_edges.db'}"
    repo = SQLAlchemyRepository(db_url=db_url)
    await repo.create_all()
    settings = SettingsService(db_url, "")
    try:
        cred_ts = at("08:00")
        await _seed_wallet_and_credential(
            repo, wallet_id=WALLET, credential_id=CREDENTIAL, credential_ts=cred_ts
        )
        await _seed_proof(
            repo,
            _ProofSpec(
                wallet_id=WALLET,
                native_account_id=NATIVE_ACCOUNT,
                environment="production",
                credential_id=CREDENTIAL,
                credential_ts=cred_ts,
            ),
        )
        await _enable_live_settings(settings)
        tables = KeeperTables(repo, settings)
        binding = await tables.resolve_live_binding(wallet_public_id=WALLET)

        async with repo.session() as session:
            session.add(
                Setting(
                    key=FUTURES_KEEPER_LIVE_EXIT,
                    value="{not-json",
                    category="system",
                    is_encrypted=False,
                    updated_by="test",
                    session_id=str(uuid7()),
                    sequence_id=99,
                    timestamp=at("08:01"),
                    known_to=KNOWN_TO_MAX,
                )
            )
            await session.commit()
        async with repo.session() as session:
            assert await database._read_live_exit_map_in_session(session) is None

        await settings.update_setting(
            FUTURES_KEEPER_LIVE_EXIT, {ETH: "not-a-dict"}, updated_by="test"
        )
        async with repo.session() as session:
            assert await database._live_exit_blocks_open(
                session, scope_of(), account=binding, decided_at=at("10:00")
            )

        await settings.update_setting(FUTURES_KEEPER_LIVE_EXIT, {}, updated_by="test")
        first_intent = LiveExitIntent(
            wallet_public_id=WALLET,
            native_account_id=NATIVE_ACCOUNT,
            environment="production",
            instrument=ETH,
            asked_at=at("10:00"),
            asked_by=OWNER_ACTOR,
        )
        second_intent = first_intent.model_copy(update={"asked_at": at("10:05")})
        saved_1 = await tables.save_live_exit(first_intent, idempotency_key="save-dup")
        saved_2 = await tables.save_live_exit(second_intent, idempotency_key="save-dup")
        assert saved_2.asked_at == saved_1.asked_at
        async with repo.session() as session:
            assert await database._live_exit_blocks_open(
                session, scope_of(), account=None, decided_at=at("09:59")
            )

        flat_req = KeeperRequest(
            instrument=ETH,
            mode="live",
            side=None,
            size=None,
            asked_at=at("10:06"),
            asked_by=OWNER_ACTOR,
        )
        replayed = await tables.commit_live_flat(
            flat_req, binding, binding, now=at("10:06"), idempotency_key="save-dup"
        )
        assert replayed.kind == "replay"

        older_eth = await tables.enqueue_live_open(
            NewKeeperOpenRequest(
                binding=binding,
                requested_by_user_public_id=OWNER_ACTOR,
                mode="live",
                instrument=ETH,
                side=BUY,
                size=LOT,
                reference_price=PRICE,
                reference_price_at=at("10:07"),
                idempotency_key="older-eth",
            ),
            now=at("10:07"),
        )
        await _exercise_flat_savepoints_and_claim_race(
            tables, binding, flat_req, older_eth.public_id, monkeypatch
        )
        await _verify_direct_legacy_close_paths(tables, monkeypatch)
    finally:
        await repo.engine.dispose()


async def _exercise_flat_savepoints_and_claim_race(
    tables: KeeperTables,
    binding: KeeperAccountBinding,
    flat_req: KeeperRequest,
    older_eth_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise savepoint outages, unsent refusals, and claim refusal races on SQLite."""
    with monkeypatch.context() as patch:
        patch.setattr(
            database,
            "list_active_wallet_requests",
            AsyncMock(side_effect=RuntimeError("table down")),
        )
        outage_flat = await tables.commit_live_flat(flat_req, binding, binding, now=at("10:08"))
        assert outage_flat.kind == "cutoff"

    with monkeypatch.context() as patch:
        patch.setattr(
            database,
            "mark_request_refused",
            AsyncMock(side_effect=KeeperRequestConflictError("raced")),
        )
        raced_flat = await tables.commit_live_flat(flat_req, binding, binding, now=at("10:09"))
        assert raced_flat.kind == "cutoff"

    settled_flat = await tables.commit_live_flat(flat_req, binding, binding, now=at("10:10"))
    assert settled_flat.kind == "cutoff"
    older_after = await tables.get_live_request(older_eth_id)
    assert older_after is not None and older_after.status == "refused"

    other_btc = await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=BTC,
            side=BUY,
            size=Decimal("0.0005"),
            reference_price=Decimal(40000),
            reference_price_at=at("10:11"),
            idempotency_key="other-btc",
        ),
        now=at("10:11"),
    )
    btc_flat = await tables.commit_live_flat(flat_req, binding, binding, now=at("10:12"))
    assert btc_flat.kind == "cutoff"
    btc_after = await tables.get_live_request(other_btc.public_id)
    assert btc_after is not None and btc_after.status == "queued"
    await tables.mark_live_refused(other_btc.public_id, OPERATOR_FLAT_REASON, now=at("10:12:30"))

    late_open = await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=BUY,
            size=LOT,
            reference_price=PRICE,
            reference_price_at=at("10:11:30"),
            idempotency_key="late-claim",
        ),
        now=at("10:11:30"),
    )
    await tables.claim_live_request(binding.account_slot("live"), WALLET, now=at("10:11:45"))
    sent_late = KeeperRecord(
        KeeperOrder(scope_of(), at("10:11:30").date(), 3, "open", 1),
        SENT,
        BUY,
        LOT,
        at("10:12:45"),
        PRICE,
        ends_at=at("11:12:45"),
    )
    with monkeypatch.context() as patch:
        patch.setattr(
            database,
            "mark_request_refused",
            AsyncMock(side_effect=KeeperRequestConflictError("busy")),
        )
        assert not await tables.claim_live_opening(
            sent_late, manual_request_id=late_open.public_id, key=binding, now=at("10:12:45")
        )
    assert not await tables.claim_live_opening(
        sent_late, manual_request_id=str(uuid7()), key=binding, now=at("10:12:45")
    )


async def _verify_direct_legacy_close_paths(
    tables: KeeperTables, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise all direct credential and venue outcomes of ``verify_legacy_close_absent``."""
    creds_box: dict[str, object] = {"environment": "invalid"}

    async def fake_creds(
        self: object, *, exchange: str, wallet_public_id: str
    ) -> dict[str, object]:
        """Return configured synthetic Kraken Futures credentials."""
        _ = (self, exchange, wallet_public_id)
        if creds_box.get("raise"):
            raise RuntimeError("vault unavailable")
        return dict(creds_box)

    monkeypatch.setattr(database.CredentialResolver, "get_credentials", fake_creds)
    monkeypatch.setattr(
        KrakenFuturesKeeperVenue,
        "verify_order_absent",
        AsyncMock(return_value=(True, at("12:30"))),
    )
    assert await tables.verify_legacy_close_absent("cid", ETH, wallet_public_id=WALLET) == (
        False,
        None,
    )
    creds_box = {"environment": "demo", "api_key": "k", "api_secret": "s"}
    assert await tables.verify_legacy_close_absent(
        "cid", ETH, wallet_public_id=WALLET, environment="production"
    ) == (False, None)
    creds_box = {"environment": "production", "api_key": "", "api_secret": ""}
    assert await tables.verify_legacy_close_absent("cid", ETH, wallet_public_id=WALLET) == (
        False,
        None,
    )
    creds_box = {"environment": "production", "api_key": "k", "api_secret": "s"}
    assert await tables.verify_legacy_close_absent("cid", ETH, wallet_public_id=WALLET) == (
        True,
        at("12:30"),
    )
    creds_box = {"raise": True}
    assert await tables.verify_legacy_close_absent("cid", ETH, wallet_public_id=WALLET) == (
        False,
        None,
    )


async def test_round4_requests_and_legacy_close_edge_branches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise KeeperDesk routing, replay, refusal, and legacy close error branches.

    Given: An in-memory ``FakeTables`` and ``KeeperDesk``.
    When: Exercising named-request environment resolution, running-account fallback mismatches,
        keyed cutoff and open-round replays, invalid UUID/store errors, and bounded or missing
        ``settle_legacy_close`` invocations.
    Then: Every branch maps to the exact public ``KeeperRequestError`` or
        ``KeeperRequestUnknownError`` contract.
    """
    tables = FakeTables()
    clock = FakeClock(at("12:00"))
    desk = KeeperDesk(tables, clock, AsyncMock(), lambda _line: None)
    flat_req = KeeperRequest(
        instrument=ETH,
        mode="live",
        side=None,
        size=None,
        asked_at=at("12:00"),
        asked_by=OWNER_ACTOR,
    )

    open_row = await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=BUY,
            size=LOT,
            reference_price=PRICE,
            reference_price_at=at("11:55"),
            idempotency_key="edge-open-1",
        ),
        now=at("11:55"),
    )
    tables.exit_binding = default_live_binding()
    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "resolve_live_binding",
            AsyncMock(side_effect=KeeperRequestStoreError("no_exact")),
        )
        binding, account = await desk._resolve_live_exit_account(
            wallet_public_id=WALLET, environment=None, request_id=open_row.public_id
        )
        assert binding == default_live_binding() and account == default_live_binding()
        binding_missing, _ = await desk._resolve_live_exit_account(
            wallet_public_id=WALLET, environment=None, request_id=str(uuid7())
        )
        assert binding_missing == default_live_binding()

    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "resolve_live_binding",
            AsyncMock(side_effect=KeeperRequestStoreError("no_exact")),
        )
        patch.setattr(
            tables,
            "resolve_live_exit_binding",
            AsyncMock(side_effect=RuntimeError("db_err")),
        )
        with pytest.raises(KeeperRequestError, match="no_exact"):
            await desk._resolve_live_exit_account(
                wallet_public_id=WALLET, environment=None, request_id=open_row.public_id
            )

    running_match = KeeperVerifiedAccount(WALLET, NATIVE_ACCOUNT, "production")
    assert await desk._stored_binding_for_running_account(running_match) == default_live_binding()
    running = KeeperVerifiedAccount(WALLET, _PROD_ACCOUNT, "production")
    assert await desk._stored_binding_for_running_account(running) is None
    tables.failures.add("resolve_live_exit_binding")
    assert await desk._stored_binding_for_running_account(running) is None
    tables.failures.clear()

    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "find_live_request_by_idempotency_key",
            AsyncMock(side_effect=RuntimeError("req_down")),
        )
        with pytest.raises(RuntimeError, match="req_down"):
            await desk._find_live_close_first(
                flat_req,
                wallet_public_id=WALLET,
                request_id=open_row.public_id,
                idempotency_key="k-named",
            )

    cutoff_intent = LiveExitIntent(
        wallet_public_id=WALLET,
        native_account_id=NATIVE_ACCOUNT,
        environment="production",
        instrument=ETH,
        asked_at=at("12:00"),
        asked_by=OWNER_ACTOR,
    )
    with pytest.raises(KeeperRequestError, match="Nothing was asked for"):
        await desk._replay_live_flat(
            flat_req,
            cutoff_intent,
            wallet_public_id="not-a-uuid",
            environment=None,
            request_id=None,
        )

    tables.failures.add("list_active_live_requests")
    assert (
        await desk._finish_live_flat_outcome(
            flat_req,
            LiveFlatOutcome(kind="replay", intent=cutoff_intent),
            wallet_public_id=WALLET,
            environment=None,
            request_id=None,
        )
        == "Nothing was open."
    )
    tables.failures.clear()
    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "mark_live_refused",
            AsyncMock(side_effect=KeeperRequestConflictError("raced")),
        )
        assert (
            await desk._replay_live_flat(
                flat_req,
                cutoff_intent,
                wallet_public_id=WALLET,
                environment=None,
                request_id=None,
            )
            == "Nothing was open."
        )
    assert (
        await desk._replay_live_flat(
            flat_req,
            cutoff_intent,
            wallet_public_id=WALLET,
            environment=None,
            request_id=None,
        )
        == "Nothing was open."
    )
    assert tables.manual_requests[open_row.public_id].status == "refused"
    other_btc = await tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=BTC,
            side=BUY,
            size=Decimal("0.0005"),
            reference_price=Decimal(40000),
            reference_price_at=at("11:55"),
            idempotency_key="edge-btc-1",
        ),
        now=at("11:55"),
    )
    assert (
        await desk._replay_live_flat(
            flat_req,
            cutoff_intent,
            wallet_public_id=WALLET,
            environment=None,
            request_id=None,
        )
        == "Nothing was open."
    )
    assert tables.manual_requests[other_btc.public_id].status == "queued"


async def test_round4_replay_wait_commit_errors_and_legacy_close_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise open-round keyed replay, commit error wrapping, and legacy close filters.

    Given: An in-memory ``FakeTables`` and ``KeeperDesk`` with an open strategy round and a
        bounded closing ``SENT`` record.
    When: Replaying an open-round ``LiveExitIntent`` across save failure and completion,
        failing ``commit_live_flat``, and calling ``settle_legacy_close`` with mismatched
        wallet or bounded order.
    Then: Every error maps cleanly and open-round replay waits until the round finishes.
    """
    tables = FakeTables()
    clock = FakeClock(at("12:00"))
    desk = KeeperDesk(tables, clock, AsyncMock(), lambda _line: None)
    flat_req = KeeperRequest(
        instrument=ETH,
        mode="live",
        side=None,
        size=None,
        asked_at=at("12:00"),
        asked_by=OWNER_ACTOR,
    )
    cutoff_intent = LiveExitIntent(
        wallet_public_id=WALLET,
        native_account_id=NATIVE_ACCOUNT,
        environment="production",
        instrument=ETH,
        asked_at=at("12:00"),
        asked_by=OWNER_ACTOR,
    )
    open_order = KeeperOrder(scope_of(), at("09:05").date(), 0, "open", 1)
    tables.records = [
        KeeperRecord(open_order, SENT, BUY, LOT, at("09:05"), PRICE, ends_at=at("15:00")),
        KeeperRecord(open_order, ACCEPTED, BUY, LOT, at("09:05:01"), PRICE),
    ]
    round_intent = cutoff_intent.model_copy(
        update={
            "trading_day": open_order.trading_day,
            "round_number": 0,
            "first_sent_client_order_id": open_order.client_order_id,
        }
    )
    tables.failures.add("save_live_exit")
    with pytest.raises(KeeperRequestUnknownError):
        await desk._replay_live_flat(
            flat_req,
            round_intent,
            wallet_public_id=WALLET,
            environment=None,
            request_id=None,
        )
    tables.failures.clear()

    async def finish_open(_seconds: float) -> None:
        """Finish the open strategy round while replay waits."""
        tables.records.append(KeeperRecord(open_order, FINISHED, BUY, NOTHING, at("12:00:05")))
        clock.now += timedelta(seconds=5)

    wait_desk = KeeperDesk(tables, clock, finish_open, lambda _line: None)
    assert (
        await wait_desk._replay_live_flat(
            flat_req,
            round_intent,
            wallet_public_id=WALLET,
            environment=None,
            request_id=None,
        )
        == "The position is closed."
    )

    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "commit_live_flat",
            AsyncMock(side_effect=KeeperRequestConflictError("store_conflict")),
        )
        with pytest.raises(KeeperRequestError, match="store_conflict"):
            await desk.close(flat_req)
    with monkeypatch.context() as patch:
        patch.setattr(
            tables,
            "commit_live_flat",
            AsyncMock(side_effect=RuntimeError("db_boom")),
        )
        with pytest.raises(KeeperRequestUnknownError):
            await desk.close(flat_req)

    bounded_close = KeeperOrder(scope_of(), at("09:05").date(), 0, "close", 1)
    tables.records.append(
        KeeperRecord(
            bounded_close,
            SENT,
            SELL,
            LOT,
            at("12:00"),
            PRICE,
            reason=with_close_deadline("closing", at("12:02")),
        )
    )
    with pytest.raises(KeeperRequestError, match="no live closing order has this ID"):
        await desk.settle_legacy_close(
            bounded_close.client_order_id,
            OWNER_ACTOR,
            "wrong wallet",
            wallet_public_id=str(uuid7()),
        )
    with pytest.raises(KeeperRequestError, match="no live closing order has this ID"):
        await desk.settle_legacy_close(str(uuid7()), OWNER_ACTOR, "missing id")
    with pytest.raises(KeeperRequestError, match="bounded closing orders reconcile automatically"):
        await desk.settle_legacy_close(bounded_close.client_order_id, OWNER_ACTOR, "bounded")
