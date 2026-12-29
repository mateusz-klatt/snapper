"""Integration and PostgreSQL concurrency witness tests for durable keeper requests.

SQLite tests run everywhere and verify lifecycle transitions, idempotency,
slot retention across restarts, child-close scoping, and mock-PostgreSQL lock
ordering. Real PostgreSQL concurrency tests run when ``SNAPPER_PG_WITNESS_URL``
is configured and spin up an isolated private schema per test.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid4
from uuid import uuid7

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.core.futures_keeper_requests import REQUEST_ACCOUNT_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_ALREADY_ACTIVE
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_MISMATCH
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_FOUND
from snapper.core.futures_keeper_requests import REQUEST_CLOSE_TARGET_NOT_OPEN
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_INVALID_STATE_TRANSITION
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.types import TradeSideEnum
from snapper.data import futures_keeper_request_store as store_mod
from snapper.data.futures_keeper_request_model import FuturesKeeperRequest
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.futures_keeper_request_store import list_active_requests
from snapper.data.futures_keeper_request_store import mark_request_closed
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_expired
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.models import Base
from snapper.data.repository import SQLAlchemyRepository

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_SKIP_PG = "SNAPPER_PG_WITNESS_URL is not set"
_NOW = datetime(2026, 12, 29, 1, 0, tzinfo=UTC)
_DAY = date(2026, 12, 29)


def _binding(
    *,
    wallet_id: str | None = None,
    account_id: str | None = None,
    environment: str = "production",
    digest_char: str = "a",
) -> KeeperAccountBinding:
    """Build a valid verified Kraken Futures account binding."""
    return KeeperAccountBinding(
        wallet_public_id=wallet_id or str(uuid7()),
        native_account_id=account_id or str(uuid7()),
        environment="production" if environment == "production" else "demo",
        credential_public_id=str(uuid7()),
        credential_timestamp=_NOW - timedelta(minutes=5),
        identity_proof_public_id=str(uuid7()),
        identity_proof_digest=digest_char * 64,
    )


def _open_req(
    binding: KeeperAccountBinding,
    actor: str,
    key: str,
    *,
    instrument: str = "BTC-USD-PERP",
    size: str = "0.0002",
) -> NewKeeperOpenRequest:
    """Build a valid manual open request."""
    return NewKeeperOpenRequest(
        binding=binding,
        requested_by_user_public_id=actor,
        mode="live",
        instrument=instrument,
        side=TradeSideEnum.BUY,
        size=Decimal(size),
        reference_price=Decimal("90000"),
        reference_price_at=_NOW,
        idempotency_key=key,
    )


def _close_req(
    binding: KeeperAccountBinding,
    actor: str,
    parent_open_id: str,
    key: str,
) -> NewKeeperCloseRequest:
    """Build a valid child close request bound to ``parent_open_id``."""
    return NewKeeperCloseRequest(
        binding=binding,
        requested_by_user_public_id=actor,
        mode="live",
        parent_open_public_id=parent_open_id,
        idempotency_key=key,
    )


@dataclass(frozen=True, slots=True)
class _Cluster:
    """Two independent engines pointing at the same isolated database."""

    first: SQLAlchemyRepository
    second: SQLAlchemyRepository


@pytest.fixture
async def sqlite_cluster(tmp_path: Path) -> AsyncIterator[_Cluster]:
    """Build two independent SQLAlchemy engines over one SQLite file."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'fkr.db').as_posix()}"
    first, second = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    await first.create_all()
    try:
        yield _Cluster(first, second)
    finally:
        await first.engine.dispose()
        await second.engine.dispose()


@pytest.fixture
async def pg_cluster() -> AsyncIterator[_Cluster]:
    """Build two independent engines over a private PostgreSQL schema."""
    parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
    assert (parsed.database or "").endswith(("_witness", "_scratch"))
    url = parsed.render_as_string(hide_password=False)
    schema = f"fkr_witness_{uuid4().hex}"
    first, second = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    first.engine.update_execution_options(schema_translate_map={None: schema})
    second.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with first.engine.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(
                Base.metadata.create_all,
                tables=[Base.metadata.tables[FuturesKeeperRequest.__tablename__]],
            )
        yield _Cluster(first, second)
    finally:
        try:
            async with first.engine.begin() as conn:
                await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await first.engine.dispose()
            await second.engine.dispose()


async def _open_round_in_db(
    repo: SQLAlchemyRepository,
    binding: KeeperAccountBinding,
    actor: str,
    key: str,
    round_number: int = 1,
) -> tuple[str, KeeperRoundBinding]:
    """Enqueue, claim, bind, and open one manual round in committed transactions."""
    slot = binding.account_slot("live")
    async with repo.session() as session:
        created = await enqueue_open_request(session, _open_req(binding, actor, key), now=_NOW)
        await session.commit()
    round_binding = KeeperRoundBinding(_DAY, round_number, str(uuid7()))
    async with repo.session() as session:
        claimed = await claim_next_request(session, slot, now=_NOW + timedelta(seconds=10))
        assert claimed is not None and claimed.public_id == created.public_id
        assert await claim_next_request(session, slot, now=_NOW + timedelta(seconds=11)) is None
        await bind_open_round(session, created.public_id, round_binding)
        await bind_open_round(session, created.public_id, round_binding)
        opened = await mark_request_open(
            session,
            created.public_id,
            round_binding=round_binding if round_number % 2 == 0 else None,
        )
        await session.commit()
    assert opened.status == "open"
    return created.public_id, round_binding


async def test_open_idempotency_and_alias_account_slot(sqlite_cluster: _Cluster) -> None:
    """Enforce idempotency replay, payload mismatch conflict, and alias-wallet slot locking.

    Given: One native Kraken Futures account referenced by two distinct alias wallets.
    When: An open request is committed, replayed with identical and altered payloads,
        and challenged by an alias wallet on the same native account.
    Then: Identical replay returns the original receipt, payload drift conflicts, and
        the alias wallet is blocked with ``request_account_active``.
    """
    account = str(uuid7())
    actor = str(uuid7())
    binding_a = _binding(account_id=account, digest_char="a")
    binding_alias = _binding(account_id=account, digest_char="b")
    req_open = _open_req(binding_a, actor, "open-key-1")

    async with sqlite_cluster.first.session() as session:
        created = await enqueue_open_request(session, req_open, now=_NOW)
        await session.commit()
    assert created.status == "queued"

    async with sqlite_cluster.second.session() as session:
        replayed = await enqueue_open_request(session, req_open, now=_NOW + timedelta(seconds=5))
        await session.commit()
    assert replayed.public_id == created.public_id

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as conflict:
            await enqueue_open_request(session, replace(req_open, size=Decimal("0.0001")), now=_NOW)
        assert conflict.value.code == REQUEST_IDEMPOTENCY_CONFLICT
        with pytest.raises(KeeperRequestConflictError) as inst_conflict:
            await enqueue_open_request(
                session,
                replace(
                    req_open,
                    instrument="ETH-USD-PERP",
                    size=Decimal("0.001"),
                    reference_price=Decimal("3000"),
                ),
                now=_NOW,
            )
        assert inst_conflict.value.code == REQUEST_IDEMPOTENCY_CONFLICT

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as alias_busy:
            await enqueue_open_request(
                session, _open_req(binding_alias, actor, "open-key-alias"), now=_NOW
            )
        assert alias_busy.value.code == REQUEST_ACCOUNT_ACTIVE


async def test_open_round_allows_child_close_blocks_new_open_and_releases_on_close(
    sqlite_cluster: _Cluster,
) -> None:
    """Allow one child close against an open round while blocking competing opens and closes.

    Given: A committed manual open round on one native account with an alias wallet.
    When: A new open is attempted, a child close is enqueued, replayed, challenged by a
        second close, claimed, closed, and followed by a new open.
    Then: New opens and duplicate closes conflict until the child closes both rows,
        after which the alias wallet can enqueue the next open cleanly.
    """
    account = str(uuid7())
    actor = str(uuid7())
    binding_a = _binding(account_id=account, digest_char="a")
    binding_alias = _binding(account_id=account, digest_char="b")
    slot = binding_a.account_slot("live")
    open_id, round_binding = await _open_round_in_db(sqlite_cluster.first, binding_a, actor, "o-1")

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as still_busy:
            await enqueue_open_request(
                session, _open_req(binding_alias, actor, "o-2"), now=_NOW + timedelta(minutes=1)
            )
        assert still_busy.value.code == REQUEST_ACCOUNT_ACTIVE

    close_request = _close_req(binding_a, actor, open_id, "close-key-1")
    async with sqlite_cluster.second.session() as session:
        close_row = await enqueue_close_request(
            session, close_request, now=_NOW + timedelta(minutes=2)
        )
        await session.commit()
    assert close_row.parent_open_public_id == open_id
    assert close_row.instrument == "BTC-USD-PERP"
    assert close_row.round_number == 1
    assert close_row.first_sent_client_order_id == round_binding.first_sent_client_order_id

    async with sqlite_cluster.first.session() as session:
        replayed = await enqueue_close_request(
            session, close_request, now=_NOW + timedelta(minutes=2, seconds=5)
        )
        assert replayed.public_id == close_row.public_id
        with pytest.raises(KeeperRequestConflictError) as close_key_bad:
            await enqueue_close_request(
                session, replace(close_request, parent_open_public_id=str(uuid7())), now=_NOW
            )
        assert close_key_bad.value.code == REQUEST_IDEMPOTENCY_CONFLICT
        with pytest.raises(KeeperRequestConflictError) as close_dup:
            await enqueue_close_request(
                session, _close_req(binding_a, actor, open_id, "close-key-2"), now=_NOW
            )
        assert close_dup.value.code == REQUEST_CLOSE_ALREADY_ACTIVE

    async with sqlite_cluster.first.session() as session:
        claimed_close = await claim_next_request(session, slot, now=_NOW + timedelta(minutes=3))
        assert claimed_close is not None and claimed_close.public_id == close_row.public_id
        await mark_request_closing(session, close_row.public_id)
        await mark_request_closed(session, close_row.public_id, now=_NOW + timedelta(minutes=4))
        await session.commit()

    async with sqlite_cluster.second.session() as session:
        parent_final = await get_request_by_id(session, open_id, actor_user_public_id=actor)
        child_final = await get_request_by_id(session, close_row.public_id)
        assert parent_final is not None and parent_final.status == "closed"
        assert child_final is not None and child_final.status == "closed"
        assert await list_active_requests(session, slot) == []

    async with sqlite_cluster.second.session() as session:
        next_open = await enqueue_open_request(
            session,
            _open_req(binding_alias, actor, "open-after-close"),
            now=_NOW + timedelta(minutes=5),
        )
        await session.commit()
    assert next_open.status == "queued"


async def test_unknown_slot_retention_expiry_refusal_and_auto_close(
    sqlite_cluster: _Cluster,
) -> None:
    """Retain venue_unknown slots across restarts while auto-expiring only stale queued opens.

    Given: An overdue queued open, a subsequent venue_unknown open, a refused child close,
        and a parent auto-close.
    When: Enqueue, refusal, and close transitions execute across fresh sessions.
    Then: Stale queued opens auto-expire, venue_unknown retains the slot across hours until
        explicitly resolved, a refused child restores parent status to ``open``, and parent
        auto-close terminates any queued child close atomically.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")

    async with sqlite_cluster.first.session() as session:
        stale = await enqueue_open_request(session, _open_req(binding, actor, "k-stale"), now=_NOW)
        await session.commit()

    async with sqlite_cluster.second.session() as session:
        fresh = await enqueue_open_request(
            session, _open_req(binding, actor, "k-fresh"), now=_NOW + timedelta(minutes=6)
        )
        await claim_next_request(session, slot, now=_NOW + timedelta(minutes=6, seconds=1))
        await mark_request_venue_unknown(
            session, fresh.public_id, round_binding=KeeperRoundBinding(_DAY, 2, str(uuid7()))
        )
        await session.commit()

    async with sqlite_cluster.first.session() as session:
        stale_after = await get_request_by_id(session, stale.public_id)
        assert stale_after is not None and stale_after.status == "expired"
        assert [row.public_id for row in await list_active_requests(session, slot)] == [
            fresh.public_id
        ]

    async with sqlite_cluster.first.session() as session:
        with pytest.raises(KeeperRequestConflictError) as held:
            await enqueue_open_request(
                session, _open_req(binding, actor, "k-blocked"), now=_NOW + timedelta(hours=2)
            )
        assert held.value.code == REQUEST_ACCOUNT_ACTIVE

    async with sqlite_cluster.first.session() as session:
        refused = await mark_request_refused(
            session, fresh.public_id, STRATEGY_CONFLICT_REASON, now=_NOW + timedelta(hours=2)
        )
        await session.commit()
    assert refused.status == "refused"
    assert refused.refusal_code == STRATEGY_CONFLICT_REASON

    open_id, _ = await _open_round_in_db(sqlite_cluster.second, binding, actor, "k-third", 3)
    async with sqlite_cluster.second.session() as session:
        child = await enqueue_close_request(
            session,
            _close_req(binding, actor, open_id, "k-child"),
            now=_NOW + timedelta(hours=2, minutes=3),
        )
        await claim_next_request(session, slot, now=_NOW + timedelta(hours=2, minutes=4))
        await mark_request_closing(session, child.public_id)
        await mark_request_venue_unknown(session, child.public_id)
        await mark_request_refused(
            session, child.public_id, "venue_refused", now=_NOW + timedelta(hours=2, minutes=5)
        )
        await session.commit()

    async with sqlite_cluster.first.session() as session:
        reopened = await get_request_by_id(session, open_id)
        assert reopened is not None and reopened.status == "open"

    async with sqlite_cluster.second.session() as session:
        queued_child = await enqueue_close_request(
            session,
            _close_req(binding, actor, open_id, "k-child-queued-refuse"),
            now=_NOW + timedelta(hours=2, minutes=5, seconds=30),
        )
        await mark_request_refused(
            session,
            queued_child.public_id,
            "pre_claim_refuse",
            now=_NOW + timedelta(hours=2, minutes=5, seconds=40),
        )
        child2 = await enqueue_close_request(
            session,
            _close_req(binding, actor, open_id, "k-child-2"),
            now=_NOW + timedelta(hours=2, minutes=6),
        )
        await mark_request_closing(session, open_id)
        await mark_request_closed(session, open_id, now=_NOW + timedelta(hours=2, minutes=7))
        await session.commit()

    async with sqlite_cluster.first.session() as session:
        child2_done = await get_request_by_id(session, child2.public_id)
        assert child2_done is not None and child2_done.status == "closed"


async def test_open_invalid_transitions_and_malformed_reads(sqlite_cluster: _Cluster) -> None:
    """Reject illegal state transitions on open requests and malformed UUID reads fail-closed.

    Given: A queued open request and invalid UUID strings.
    When: Premature bind, open, close, unknown, rebind, expire, and refusal calls run.
    Then: Malformed reads return None and every illegal transition raises conflict or validation.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")

    async with sqlite_cluster.first.session() as session:
        assert await get_request_by_id(session, "not-a-uuid") is None
        assert await get_request_by_id(session, str(uuid7()), actor_user_public_id="bad") is None

    async with sqlite_cluster.first.session() as session:
        queued = await enqueue_open_request(session, _open_req(binding, actor, "o-1"), now=_NOW)
        await session.commit()

    async with sqlite_cluster.first.session() as session:
        with pytest.raises(KeeperRequestConflictError):
            await bind_open_round(session, str(uuid7()), KeeperRoundBinding(_DAY, 1, str(uuid7())))
        with pytest.raises(KeeperRequestConflictError):
            await bind_open_round(
                session, queued.public_id, KeeperRoundBinding(_DAY, 1, str(uuid7()))
            )
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_open(session, queued.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, queued.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_venue_unknown(session, queued.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closed(session, queued.public_id, now=_NOW)
        with pytest.raises(KeeperRequestValidationError):
            await mark_request_refused(session, queued.public_id, "   ", now=_NOW)

        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=1))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_open(session, queued.public_id)
        await bind_open_round(session, queued.public_id, KeeperRoundBinding(_DAY, 1, str(uuid7())))
        with pytest.raises(KeeperRequestConflictError) as rebind:
            await bind_open_round(
                session, queued.public_id, KeeperRoundBinding(_DAY, 2, str(uuid7()))
            )
        assert rebind.value.code == REQUEST_INVALID_STATE_TRANSITION
        await mark_request_expired(session, queued.public_id, now=_NOW + timedelta(seconds=2))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_expired(session, queued.public_id, now=_NOW + timedelta(seconds=3))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_refused(
                session, queued.public_id, "late", now=_NOW + timedelta(seconds=3)
            )
        await session.commit()


async def test_close_target_validation_and_illegal_child_transitions(
    sqlite_cluster: _Cluster,
) -> None:
    """Refuse missing, mismatched, non-open close targets and illegal child transitions.

    Given: Missing handles, wrong actors, queued opens, and an open round with a child close.
    When: Invalid close enqueue calls and premature or post-close child transitions execute.
    Then: Every invalid close call fails closed with the expected conflict code.
    """
    binding = _binding()
    actor = str(uuid7())
    other_actor = str(uuid7())
    slot = binding.account_slot("live")

    async with sqlite_cluster.first.session() as session:
        with pytest.raises(KeeperRequestConflictError) as missing:
            await enqueue_close_request(
                session, _close_req(binding, actor, str(uuid7()), "c-missing"), now=_NOW
            )
        assert missing.value.code == REQUEST_CLOSE_TARGET_NOT_FOUND
        queued = await enqueue_open_request(session, _open_req(binding, actor, "o-q"), now=_NOW)
        with pytest.raises(KeeperRequestConflictError) as mismatch:
            await enqueue_close_request(
                session, _close_req(binding, other_actor, queued.public_id, "c-actor"), now=_NOW
            )
        assert mismatch.value.code == REQUEST_CLOSE_TARGET_MISMATCH
        with pytest.raises(KeeperRequestConflictError) as not_open:
            await enqueue_close_request(
                session, _close_req(binding, actor, queued.public_id, "c-early"), now=_NOW
            )
        assert not_open.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
        await mark_request_expired(session, queued.public_id, now=_NOW + timedelta(seconds=1))
        await session.commit()

    open_id, _ = await _open_round_in_db(sqlite_cluster.second, binding, actor, "o-2", 4)
    async with sqlite_cluster.second.session() as session:
        child = await enqueue_close_request(
            session, _close_req(binding, actor, open_id, "c-2"), now=_NOW + timedelta(seconds=2)
        )
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closed(session, child.public_id, now=_NOW + timedelta(seconds=2))
        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=3))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_venue_unknown(
                session, child.public_id, round_binding=KeeperRoundBinding(_DAY, 5, str(uuid7()))
            )
        await mark_request_closed(session, open_id, now=_NOW + timedelta(seconds=4))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, child.public_id)
        await session.commit()


async def test_postgresql_lock_order_clock_and_integrity_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify PostgreSQL advisory lock order, database clock, and IntegrityError fallback paths.

    Given: A mocked PostgreSQL session reporting dialect ``postgresql`` and simulated savepoint
        unique-index collisions on open and close inserts.
    When: Open and close enqueues run, plus SQLite local clock fallback is queried.
    Then: The native-account advisory lock always precedes the wallet lock and clock read,
        and IntegrityError fallbacks replay or raise slot conflicts cleanly.
    """
    statements: list[str] = []
    binding = _binding()
    actor = str(uuid7())
    req = _open_req(binding, actor, "pg-mock-key")
    now = _NOW

    async def execute(statement: object, *_: object) -> object:
        """Record SQL order and answer clock_timestamp and expire updates."""
        sql = str(statement)
        statements.append(sql)
        if "clock_timestamp" in sql:
            return MagicMock(scalar_one=MagicMock(return_value=now))
        return MagicMock(scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[]))))

    @asynccontextmanager
    async def ok_nested() -> AsyncIterator[None]:
        """Yield a clean savepoint."""
        yield

    session = MagicMock(
        info={"scd2_write_reserved": True},
        execute=execute,
        scalar=AsyncMock(return_value=None),
        flush=AsyncMock(),
        add=MagicMock(),
        begin_nested=ok_nested,
    )
    session.get_bind.return_value.dialect.name = "postgresql"
    stored = await enqueue_open_request(session, req)
    assert "futures_keeper_account" in statements[0]
    assert "futures_keeper_wallet" in statements[1]
    assert "clock_timestamp" in statements[2]
    assert stored.created_at == now

    @asynccontextmanager
    async def boom_nested() -> AsyncIterator[None]:
        """Simulate a unique-index race during flush."""
        raise IntegrityError("INSERT", {}, Exception("duplicate"))
        yield

    session.begin_nested = boom_nested
    session.scalar = AsyncMock(side_effect=[None, None, stored])
    assert (await enqueue_open_request(session, req, now=now)).public_id == stored.public_id

    session.scalar = AsyncMock(side_effect=[None, None, None])
    with pytest.raises(KeeperRequestConflictError) as active_err:
        await enqueue_open_request(session, req, now=now)
    assert active_err.value.code == REQUEST_ACCOUNT_ACTIVE

    parent_stub = _stub_open_row(stored.public_id, binding, actor, now)
    close_req = _close_req(binding, actor, stored.public_id, "pg-close-key")
    close_stub = _stub_close_row(parent_stub, binding, actor, "pg-close-key", now)
    session.scalar = AsyncMock(side_effect=[None, parent_stub, None, close_stub])
    assert (
        await enqueue_close_request(session, close_req, now=now)
    ).public_id == close_stub.public_id
    session.scalar = AsyncMock(side_effect=[None, parent_stub, None, None])
    with pytest.raises(KeeperRequestConflictError) as close_active_err:
        await enqueue_close_request(session, close_req, now=now)
    assert close_active_err.value.code == REQUEST_CLOSE_ALREADY_ACTIVE

    monkeypatch.setattr(store_mod, "datetime", MagicMock(now=MagicMock(return_value=now)))
    sqlite_session = MagicMock()
    sqlite_session.get_bind.return_value.dialect.name = "sqlite"
    assert await store_mod._clock(sqlite_session, None) == now

    missing_parent_session = MagicMock(scalar=AsyncMock(return_value=None))
    with pytest.raises(KeeperRequestConflictError) as missing_parent:
        await store_mod._require_closable_parent(missing_parent_session, str(uuid7()))
    assert missing_parent.value.code == REQUEST_INVALID_STATE_TRANSITION


def _stub_open_row(
    public_id: str, binding: KeeperAccountBinding, actor: str, now: datetime
) -> FuturesKeeperRequest:
    """Build an in-memory open ORM row for mocked PostgreSQL savepoint fallback tests."""
    return FuturesKeeperRequest(
        public_id=public_id,
        parent_open_public_id=None,
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment=binding.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp,
        identity_proof_public_id=binding.identity_proof_public_id,
        identity_proof_digest=binding.identity_proof_digest,
        requested_by_user_public_id=actor,
        mode="live",
        instrument="BTC-USD-PERP",
        action="open",
        idempotency_key="open-k",
        side="buy",
        size="0.0002",
        reference_price="90000",
        reference_price_at=now,
        trading_day=_DAY,
        round_number=1,
        first_sent_client_order_id=str(uuid7()),
        status="open",
        refusal_code=None,
        created_at=now,
        expires_at=now + timedelta(minutes=5),
        claimed_at=now,
        resolved_at=None,
    )


def _stub_close_row(
    parent: FuturesKeeperRequest,
    binding: KeeperAccountBinding,
    actor: str,
    key: str,
    now: datetime,
) -> FuturesKeeperRequest:
    """Build an in-memory child close ORM row for mocked PostgreSQL fallback tests."""
    return FuturesKeeperRequest(
        public_id=str(uuid7()),
        parent_open_public_id=parent.public_id,
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment=binding.environment,
        credential_public_id=binding.credential_public_id,
        credential_timestamp=binding.credential_timestamp,
        identity_proof_public_id=binding.identity_proof_public_id,
        identity_proof_digest=binding.identity_proof_digest,
        requested_by_user_public_id=actor,
        mode="live",
        instrument="BTC-USD-PERP",
        action="close",
        idempotency_key=key,
        side=None,
        size=None,
        reference_price=None,
        reference_price_at=None,
        trading_day=_DAY,
        round_number=1,
        first_sent_client_order_id=parent.first_sent_client_order_id,
        status="queued",
        refusal_code=None,
        created_at=now,
        expires_at=None,
        claimed_at=None,
        resolved_at=None,
    )


async def _attempt_open(
    repo: SQLAlchemyRepository,
    binding: KeeperAccountBinding,
    actor: str,
    key: str,
) -> str:
    """Run one open enqueue in its own session and report ``ok:<id>`` or ``conflict:<code>``."""
    async with repo.session() as session:
        try:
            row = await enqueue_open_request(session, _open_req(binding, actor, key), now=_NOW)
            await session.commit()
            return f"ok:{row.public_id}"
        except KeeperRequestConflictError as exc:
            await session.rollback()
            return f"conflict:{exc.code}"


async def _attempt_close(
    repo: SQLAlchemyRepository,
    binding: KeeperAccountBinding,
    actor: str,
    parent_id: str,
    key: str,
) -> str:
    """Run one child close enqueue in its own session and report outcome."""
    async with repo.session() as session:
        try:
            row = await enqueue_close_request(
                session, _close_req(binding, actor, parent_id, key), now=_NOW
            )
            await session.commit()
            return f"ok:{row.public_id}"
        except KeeperRequestConflictError as exc:
            await session.rollback()
            return f"conflict:{exc.code}"


@pytest.mark.skipif(not _PG_URL, reason=_SKIP_PG)
async def test_postgres_alias_wallet_waits_on_account_advisory_lock(
    pg_cluster: _Cluster,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prove via pg_blocking_pids that an alias wallet blocks on the native account advisory lock.

    Given: Two independent PostgreSQL engines using two alias wallets and credentials
        bound to the same Kraken Futures native account UID.
    When: Worker 1 holds the open transaction uncommitted while Worker 2 calls enqueue
        under the alias wallet, and Worker 1 then commits.
    Then: PostgreSQL reports Worker 2 blocked by Worker 1, Worker 2 refuses with
        ``request_account_active`` after commit, identical replay returns the committed ID,
        and mismatched payload raises ``request_idempotency_conflict``.
    """
    account_uid = str(uuid7())
    actor = str(uuid7())
    binding_a = _binding(account_id=account_uid, digest_char="a")
    binding_alias = _binding(account_id=account_uid, digest_char="b")
    waiter_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()
    real_lock_account = store_mod._lock_account

    async def report_pid_then_lock(session: AsyncSession, target_slot: KeeperAccountSlot) -> None:
        """Capture Worker 2's PostgreSQL backend PID just before waiting on the account lock."""
        if not waiter_pid.done():
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            waiter_pid.set_result(pid)
        await real_lock_account(session, target_slot)

    blocking = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:waiter_pid))")
    async with asyncio.timeout(10), pg_cluster.first.session() as holder:
        first_open = await enqueue_open_request(
            holder, _open_req(binding_a, actor, "pg-hold-key"), now=_NOW
        )
        monkeypatch.setattr(store_mod, "_lock_account", report_pid_then_lock)
        try:
            async with asyncio.TaskGroup() as tasks:
                waiter = tasks.create_task(
                    _attempt_open(pg_cluster.second, binding_alias, actor, "pg-alias-blocked")
                )
                pid = await waiter_pid
                while not await holder.scalar(blocking, {"waiter_pid": pid}):
                    assert not waiter.done()
                    await asyncio.sleep(0.01)
                await holder.commit()
        finally:
            monkeypatch.setattr(store_mod, "_lock_account", real_lock_account)
    assert waiter.result() == f"conflict:{REQUEST_ACCOUNT_ACTIVE}"

    async with pg_cluster.second.session() as session:
        replay = await enqueue_open_request(
            session, _open_req(binding_a, actor, "pg-hold-key"), now=_NOW + timedelta(seconds=5)
        )
        await session.commit()
    assert replay.public_id == first_open.public_id

    async with pg_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as mismatch:
            await enqueue_open_request(
                session,
                _open_req(binding_a, actor, "pg-hold-key", size="0.0001"),
                now=_NOW + timedelta(seconds=6),
            )
        assert mismatch.value.code == REQUEST_IDEMPOTENCY_CONFLICT


@pytest.mark.skipif(not _PG_URL, reason=_SKIP_PG)
async def test_postgres_concurrent_open_and_child_close_races(pg_cluster: _Cluster) -> None:
    """Verify two PostgreSQL workers racing opens and child closes admit strictly one winner.

    Given: Two independent PostgreSQL engines sharing one native account via same and
        alias wallets.
    When: Workers race concurrent opens across six rounds, open a round, and race two
        child closes against that open round.
    Then: Every open race admits exactly one winner, the open round blocks new opens while
        admitting strictly one child close, and closing releases the slot cleanly.
    """
    account_uid = str(uuid7())
    actor = str(uuid7())
    binding_a = _binding(account_id=account_uid, digest_char="a")
    binding_alias = _binding(account_id=account_uid, digest_char="b")
    slot = binding_a.account_slot("live")

    for iteration in range(1, 7):
        second_binding = binding_a if iteration % 2 == 0 else binding_alias
        results = await asyncio.gather(
            _attempt_open(pg_cluster.first, binding_a, actor, f"pg-race-{iteration}-a"),
            _attempt_open(pg_cluster.second, second_binding, actor, f"pg-race-{iteration}-b"),
        )
        assert sorted(item.split(":")[0] for item in results) == ["conflict", "ok"]
        winner = next(item.split(":")[1] for item in results if item.startswith("ok:"))
        async with pg_cluster.first.session() as session:
            await mark_request_refused(
                session, winner, STRATEGY_CONFLICT_REASON, now=_NOW + timedelta(minutes=1)
            )
            await session.commit()

    open_id, _ = await _open_round_in_db(pg_cluster.first, binding_a, actor, "pg-open-close")
    blocked_open = await _attempt_open(pg_cluster.second, binding_alias, actor, "pg-blocked-open")
    assert blocked_open == f"conflict:{REQUEST_ACCOUNT_ACTIVE}"

    close_results = await asyncio.gather(
        _attempt_close(pg_cluster.first, binding_a, actor, open_id, "pg-close-race-1"),
        _attempt_close(pg_cluster.second, binding_a, actor, open_id, "pg-close-race-2"),
    )
    assert sorted(item.split(":")[0] for item in close_results) == ["conflict", "ok"]
    close_id = next(item.split(":")[1] for item in close_results if item.startswith("ok:"))

    async with pg_cluster.first.session() as session:
        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=20))
        await mark_request_closing(session, close_id)
        await mark_request_closed(session, close_id, now=_NOW + timedelta(seconds=30))
        await session.commit()

    after_close = await _attempt_open(pg_cluster.second, binding_alias, actor, "pg-after-close")
    assert after_close.startswith("ok:")
