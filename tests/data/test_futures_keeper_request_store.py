"""Integration and PostgreSQL concurrency witness tests for durable keeper requests.

SQLite tests run everywhere and verify lifecycle transitions, idempotency,
slot retention across restarts, child-close scoping, ``opened_at`` guards,
fenced conclusive negative settlement, and mock-PostgreSQL lock ordering. Real
PostgreSQL concurrency tests run when ``SNAPPER_PG_WITNESS_URL`` is configured
and spin up an isolated private schema per test.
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
from sqlalchemy import select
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
from snapper.core.futures_keeper_requests import REQUEST_EXPIRED
from snapper.core.futures_keeper_requests import REQUEST_IDEMPOTENCY_CONFLICT
from snapper.core.futures_keeper_requests import REQUEST_INVALID_STATE_TRANSITION
from snapper.core.futures_keeper_requests import STRATEGY_CONFLICT_REASON
from snapper.core.futures_keeper_requests import ConclusiveNoExecutionEvidence
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperAccountSlot
from snapper.core.futures_keeper_requests import KeeperRequestConflictError
from snapper.core.futures_keeper_requests import KeeperRequestValidationError
from snapper.core.futures_keeper_requests import KeeperRoundBinding
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.types import TradeSideEnum
from snapper.data import futures_keeper_request_store as store_mod
from snapper.data.futures_keeper_request_store import bind_open_round
from snapper.data.futures_keeper_request_store import claim_next_request
from snapper.data.futures_keeper_request_store import enqueue_close_request
from snapper.data.futures_keeper_request_store import enqueue_open_request
from snapper.data.futures_keeper_request_store import find_request_by_idempotency_key
from snapper.data.futures_keeper_request_store import get_request_by_id
from snapper.data.futures_keeper_request_store import idempotency_key_is_unused
from snapper.data.futures_keeper_request_store import list_active_requests
from snapper.data.futures_keeper_request_store import mark_request_closed
from snapper.data.futures_keeper_request_store import mark_request_closing
from snapper.data.futures_keeper_request_store import mark_request_expired
from snapper.data.futures_keeper_request_store import mark_request_open
from snapper.data.futures_keeper_request_store import mark_request_refused
from snapper.data.futures_keeper_request_store import mark_request_venue_unknown
from snapper.data.futures_keeper_request_store import settle_sent_request_no_execution
from snapper.data.models import Base
from snapper.data.models import FuturesKeeperRequest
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
    size: str = "0.0002",
    reference_price: str = "90000",
) -> NewKeeperOpenRequest:
    """Build a valid manual open request."""
    return NewKeeperOpenRequest(
        binding=binding,
        requested_by_user_public_id=actor,
        mode="live",
        instrument="BTC-USD-PERP",
        side=TradeSideEnum.BUY,
        size=Decimal(size),
        reference_price=Decimal(reference_price),
        reference_price_at=_NOW,
        idempotency_key=key,
    )


def _close_req(
    binding: KeeperAccountBinding,
    actor: str,
    parent_open_id: str,
    key: str,
    *,
    allow_operator_override: bool = False,
) -> NewKeeperCloseRequest:
    """Build a valid child close request bound to ``parent_open_id``."""
    return NewKeeperCloseRequest(
        binding=binding,
        requested_by_user_public_id=actor,
        mode="live",
        parent_open_public_id=parent_open_id,
        idempotency_key=key,
        allow_operator_override=allow_operator_override,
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
        await bind_open_round(
            session, created.public_id, round_binding, now=_NOW + timedelta(seconds=12)
        )
        await bind_open_round(
            session, created.public_id, round_binding, now=_NOW + timedelta(seconds=13)
        )
        opened = await mark_request_open(
            session,
            created.public_id,
            round_binding=round_binding if round_number % 2 == 0 else None,
            now=_NOW + timedelta(seconds=15),
        )
        await session.commit()
    assert opened.status == "open"
    assert opened.opened_at is not None
    return created.public_id, round_binding


async def test_open_idempotency_with_refreshed_quote_and_alias_slot(
    sqlite_cluster: _Cluster,
) -> None:
    """Replay identical actor-chosen terms despite refreshed proof/quote while blocking aliases.

    Given: One native Kraken Futures account referenced by two alias wallets and a
        canonicalizable 90-trailing-zero reference price.
    When: An open request is committed, looked up by key, replayed with refreshed
        proof/quote and with mutated actor terms, and challenged by an alias wallet.
    Then: Identical actor terms replay the original row preserving original audit fields,
        mutated actor terms conflict, and the alias wallet gets ``request_account_active``.
    """
    account = str(uuid7())
    actor = str(uuid7())
    binding_a = _binding(account_id=account, digest_char="a")
    refreshed_a = replace(
        binding_a,
        identity_proof_public_id=str(uuid7()),
        identity_proof_digest="c" * 64,
        credential_timestamp=_NOW,
    )
    binding_alias = _binding(account_id=account, digest_char="b")
    req_open = _open_req(binding_a, actor, "open-key-1", reference_price="50000." + "0" * 90)

    async with sqlite_cluster.first.session() as session:
        created = await enqueue_open_request(session, req_open, now=_NOW)
        await session.commit()
    assert created.reference_price == "50000"

    async with sqlite_cluster.second.session() as session:
        assert await find_request_by_idempotency_key(session, "bad-uuid", "open-key-1") is None
        assert await find_request_by_idempotency_key(session, actor, "   ") is None
        found = await find_request_by_idempotency_key(session, actor, " open-key-1 ")
        assert found is not None and found.public_id == created.public_id

    async with sqlite_cluster.second.session() as session:
        replayed = await enqueue_open_request(
            session,
            replace(req_open, binding=refreshed_a, reference_price=Decimal("51000")),
            now=_NOW + timedelta(seconds=5),
        )
        await session.commit()
    assert replayed.public_id == created.public_id
    assert replayed.identity_proof_digest == binding_a.identity_proof_digest
    assert replayed.reference_price == "50000"

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as size_err:
            await enqueue_open_request(session, replace(req_open, size=Decimal("0.0001")), now=_NOW)
        assert size_err.value.code == REQUEST_IDEMPOTENCY_CONFLICT
        with pytest.raises(KeeperRequestConflictError) as inst_err:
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
        assert inst_err.value.code == REQUEST_IDEMPOTENCY_CONFLICT
        with pytest.raises(KeeperRequestConflictError) as alias_busy:
            await enqueue_open_request(
                session, _open_req(binding_alias, actor, "open-key-alias"), now=_NOW
            )
        assert alias_busy.value.code == REQUEST_ACCOUNT_ACTIVE


async def test_open_round_allows_child_close_and_operator_flat_override(
    sqlite_cluster: _Cluster,
) -> None:
    """Allow scoped owner or authorized host-operator close while blocking competing opens.

    Given: A committed manual open round on one native account with an alias wallet.
    When: Competing opens fail, an unauthorized actor close fails, an authorized host
        operator close succeeds, replays, blocks duplicate closes, and completes.
    Then: Closing atomically closes both child and parent rows and frees the account slot.
    """
    account = str(uuid7())
    actor = str(uuid7())
    host_operator = str(uuid7())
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
        with pytest.raises(KeeperRequestConflictError) as non_owner:
            await enqueue_close_request(
                session, _close_req(binding_a, host_operator, open_id, "c-denied"), now=_NOW
            )
        assert non_owner.value.code == REQUEST_CLOSE_TARGET_MISMATCH

    close_request = _close_req(
        binding_a, host_operator, open_id, "close-key-1", allow_operator_override=True
    )
    async with sqlite_cluster.second.session() as session:
        close_row = await enqueue_close_request(
            session, close_request, now=_NOW + timedelta(minutes=2)
        )
        await session.commit()
    assert close_row.parent_open_public_id == open_id
    assert close_row.first_sent_client_order_id == round_binding.first_sent_client_order_id

    async with sqlite_cluster.first.session() as session:
        replayed = await enqueue_close_request(
            session, close_request, now=_NOW + timedelta(minutes=2, seconds=5)
        )
        assert replayed.public_id == close_row.public_id
        with pytest.raises(KeeperRequestConflictError) as key_bad:
            await enqueue_close_request(
                session, replace(close_request, parent_open_public_id=str(uuid7())), now=_NOW
            )
        assert key_bad.value.code == REQUEST_IDEMPOTENCY_CONFLICT
        with pytest.raises(KeeperRequestConflictError) as dup_close:
            await enqueue_close_request(
                session, _close_req(binding_a, actor, open_id, "close-key-2"), now=_NOW
            )
        assert dup_close.value.code == REQUEST_CLOSE_ALREADY_ACTIVE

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


async def test_close_needs_the_wallet_account_and_environment_of_its_opening(
    sqlite_cluster: _Cluster,
) -> None:
    """Refuse a close whose verified binding isn't the one of its opening.

    Given: An open position of one wallet, native account and environment.
    When: Its owner asks for a close with a binding that differs in one of the three, and then
        with a new key of the same account.
    Then: The store refuses the first three as a mismatch and accepts the last one.
    """
    actor = str(uuid7())
    binding = _binding()
    open_id, _ = await _open_round_in_db(sqlite_cluster.first, binding, actor, "o-1")
    later = _NOW + timedelta(minutes=1)
    others = (
        replace(binding, wallet_public_id=str(uuid7())),
        replace(binding, native_account_id=str(uuid7())),
        replace(binding, environment="demo"),
    )
    async with sqlite_cluster.second.session() as session:
        for number, other in enumerate(others):
            with pytest.raises(KeeperRequestConflictError) as refused:
                await enqueue_close_request(
                    session, _close_req(other, actor, open_id, f"c-{number}"), now=later
                )
            assert refused.value.code == REQUEST_CLOSE_TARGET_MISMATCH

    rotated = _binding(
        wallet_id=binding.wallet_public_id, account_id=binding.native_account_id, digest_char="b"
    )
    async with sqlite_cluster.second.session() as session:
        close = await enqueue_close_request(
            session, _close_req(rotated, actor, open_id, "c-new-key"), now=later
        )
        await session.commit()
    assert (close.parent_open_public_id, close.credential_public_id) == (
        open_id,
        rotated.credential_public_id,
    )


async def test_bound_sent_uncertainty_retains_slot_and_requires_conclusive_settlement(
    sqlite_cluster: _Cluster,
) -> None:
    """Keep bound SENT and venue_unknown opens locked until conclusive negative evidence arrives.

    Given: An overdue queued open, a pre-SENT claimed open, and a bound-SENT venue_unknown open.
    When: Pre-deadline expiry, blind refusal, and restart attempts run before conclusive settlement.
    Then: Pre-SENT opens expire only at deadline, bound-SENT opens reject blind expiry/refusal
        and retain the slot across restarts until ``settle_sent_request_no_execution`` runs.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")

    async with sqlite_cluster.first.session() as session:
        pre_sent = await enqueue_open_request(session, _open_req(binding, actor, "k-pre"), now=_NOW)
        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=10))
        await session.commit()

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_expired(session, pre_sent.public_id, now=_NOW + timedelta(minutes=2))
        with pytest.raises(KeeperRequestConflictError) as late_bind:
            await bind_open_round(
                session,
                pre_sent.public_id,
                KeeperRoundBinding(_DAY, 1, str(uuid7())),
                now=_NOW + timedelta(minutes=6),
            )
        assert late_bind.value.code == REQUEST_EXPIRED
        expired = await mark_request_expired(
            session, pre_sent.public_id, now=_NOW + timedelta(minutes=6)
        )
        await session.commit()
    assert expired.status == "expired"

    sent_cid = str(uuid7())
    async with sqlite_cluster.first.session() as session:
        bound = await enqueue_open_request(
            session, _open_req(binding, actor, "k-bound"), now=_NOW + timedelta(minutes=7)
        )
        await claim_next_request(session, slot, now=_NOW + timedelta(minutes=7, seconds=1))
        await mark_request_venue_unknown(
            session, bound.public_id, round_binding=KeeperRoundBinding(_DAY, 2, sent_cid)
        )
        await session.commit()

    async with sqlite_cluster.second.session() as session:
        with pytest.raises(KeeperRequestConflictError) as held:
            await enqueue_open_request(
                session, _open_req(binding, actor, "k-blocked"), now=_NOW + timedelta(hours=2)
            )
        assert held.value.code == REQUEST_ACCOUNT_ACTIVE
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_expired(session, bound.public_id, now=_NOW + timedelta(hours=2))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_refused(
                session, bound.public_id, STRATEGY_CONFLICT_REASON, now=_NOW + timedelta(hours=2)
            )
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                bound.public_id,
                ConclusiveNoExecutionEvidence(
                    "venue_refused", str(uuid7()), "mismatch", _NOW + timedelta(minutes=8)
                ),
                now=_NOW + timedelta(hours=2),
            )
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                bound.public_id,
                ConclusiveNoExecutionEvidence("venue_expired", sent_cid, "stale", _NOW),
                now=_NOW + timedelta(hours=2),
            )
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                bound.public_id,
                ConclusiveNoExecutionEvidence(
                    "venue_expired", sent_cid, "future", _NOW + timedelta(hours=3)
                ),
                now=_NOW + timedelta(hours=2),
            )
        with pytest.raises(KeeperRequestConflictError) as still_held:
            await enqueue_open_request(
                session, _open_req(binding, actor, "k-still-held"), now=_NOW + timedelta(hours=2)
            )
        assert still_held.value.code == REQUEST_ACCOUNT_ACTIVE
        settled = await settle_sent_request_no_execution(
            session,
            bound.public_id,
            ConclusiveNoExecutionEvidence(
                "venue_expired", sent_cid, "venue_expired", _NOW + timedelta(minutes=8)
            ),
            now=_NOW + timedelta(hours=2),
        )
        await session.commit()
    assert settled.status == "expired"


async def test_opened_position_cannot_end_refused_and_auto_close_is_protected(
    sqlite_cluster: _Cluster,
) -> None:
    """Prevent opened rounds from ending refused and reject close settlement by parent open CID.

    Given: Opened rounds entering auto-close, child-owned close, and superseded waiting close.
    When: No-execution settlement runs on an opened round or a child close using the parent
        opening client order ID, and a waiting child close is refused during auto-close.
    Then: Opened rounds and close children reject no-execution settlement, child-owned
        ``venue_unknown`` stays closing until ``mark_request_closed``, and refusing a waiting
        close child never reverts an independent auto-close.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")
    open_id, rb = await _open_round_in_db(sqlite_cluster.first, binding, actor, "k-opened-1", 1)

    async with sqlite_cluster.second.session() as session:
        await mark_request_closing(session, open_id)
        await mark_request_venue_unknown(session, open_id)
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                open_id,
                ConclusiveNoExecutionEvidence(
                    "send_never_invoked",
                    rb.first_sent_client_order_id,
                    "bad",
                    _NOW + timedelta(minutes=4),
                ),
                now=_NOW + timedelta(minutes=5),
            )
        closed = await mark_request_closed(session, open_id, now=_NOW + timedelta(minutes=6))
        await session.commit()
    assert closed.status == "closed"

    open2_id, rb2 = await _open_round_in_db(sqlite_cluster.first, binding, actor, "k-opened-2", 2)
    async with sqlite_cluster.second.session() as session:
        child = await enqueue_close_request(
            session,
            _close_req(binding, actor, open2_id, "k-child-own"),
            now=_NOW + timedelta(minutes=7),
        )
        await claim_next_request(session, slot, now=_NOW + timedelta(minutes=7, seconds=5))
        await mark_request_closing(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, open2_id)
        await mark_request_venue_unknown(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                child.public_id,
                ConclusiveNoExecutionEvidence(
                    "venue_refused",
                    rb2.first_sent_client_order_id,
                    "parent_open_id_rejected",
                    _NOW + timedelta(minutes=8),
                ),
                now=_NOW + timedelta(minutes=8),
            )
        still_closing = await get_request_by_id(session, open2_id)
        still_unknown = await get_request_by_id(session, child.public_id)
        assert still_closing is not None and still_closing.status == "closing"
        assert still_unknown is not None and still_unknown.status == "venue_unknown"
        await mark_request_closed(session, child.public_id, now=_NOW + timedelta(minutes=8))
        await session.commit()

    open3_id, _ = await _open_round_in_db(sqlite_cluster.first, binding, actor, "k-opened-3", 3)
    async with sqlite_cluster.second.session() as session:
        waiting_child = await enqueue_close_request(
            session,
            _close_req(binding, actor, open3_id, "k-child-wait"),
            now=_NOW + timedelta(minutes=9),
        )
        await mark_request_closing(session, open3_id)
        await mark_request_refused(
            session,
            waiting_child.public_id,
            "superseded_by_auto_close",
            now=_NOW + timedelta(minutes=9),
        )
        parent_still_closing = await get_request_by_id(session, open3_id)
        assert parent_still_closing is not None and parent_still_closing.status == "closing"
        await mark_request_closed(session, open3_id, now=_NOW + timedelta(minutes=10))
        await session.commit()


async def test_invalid_transitions_and_close_target_errors(sqlite_cluster: _Cluster) -> None:
    """Reject illegal state transitions, malformed reads, and mismatched close targets.

    Given: Missing handles, wrong actors, queued opens, and a bound open/close pair.
    When: Invalid reads, transitions, and settlements execute.
    Then: Every invalid call raises ``KeeperRequestConflictError`` or validation error.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")

    async with sqlite_cluster.first.session() as session:
        assert await get_request_by_id(session, "not-a-uuid") is None
        assert await get_request_by_id(session, str(uuid7()), actor_user_public_id="bad") is None
        with pytest.raises(KeeperRequestConflictError) as missing:
            await enqueue_close_request(
                session, _close_req(binding, actor, str(uuid7()), "c-missing"), now=_NOW
            )
        assert missing.value.code == REQUEST_CLOSE_TARGET_NOT_FOUND
        queued = await enqueue_open_request(session, _open_req(binding, actor, "o-1"), now=_NOW)
        with pytest.raises(KeeperRequestConflictError) as not_open:
            await enqueue_close_request(
                session, _close_req(binding, actor, queued.public_id, "c-early"), now=_NOW
            )
        assert not_open.value.code == REQUEST_CLOSE_TARGET_NOT_OPEN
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
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_venue_unknown(session, queued.public_id)
        sent_cid = str(uuid7())
        await bind_open_round(
            session,
            queued.public_id,
            KeeperRoundBinding(_DAY, 1, sent_cid),
            now=_NOW + timedelta(seconds=2),
        )
        with pytest.raises(KeeperRequestConflictError) as rebind:
            await bind_open_round(
                session, queued.public_id, KeeperRoundBinding(_DAY, 2, str(uuid7())), now=_NOW
            )
        assert rebind.value.code == REQUEST_INVALID_STATE_TRANSITION
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_refused(session, queued.public_id, "blind", now=_NOW)
        refused = await settle_sent_request_no_execution(
            session,
            queued.public_id,
            ConclusiveNoExecutionEvidence(
                "send_never_invoked", sent_cid, "live_halt_latched", _NOW + timedelta(seconds=2)
            ),
            now=_NOW + timedelta(seconds=3),
        )
        assert refused.status == "refused"
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_refused(session, queued.public_id, "again", now=_NOW)
        await session.commit()


async def test_invalid_close_transitions_and_superseded_child_close(
    sqlite_cluster: _Cluster,
) -> None:
    """Reject illegal close transitions and keep parent closing when child is superseded.

    Given: An open parent request with a queued and claimed child close request.
    When: Illegal close transitions run and the parent starts closing independently.
    Then: Every illegal transition fails and refusing the superseded child keeps parent closing.
    """
    binding = _binding()
    actor = str(uuid7())
    slot = binding.account_slot("live")
    open_id, rb = await _open_round_in_db(sqlite_cluster.second, binding, actor, "o-2", 4)
    async with sqlite_cluster.second.session() as session:
        child = await enqueue_close_request(
            session, _close_req(binding, actor, open_id, "c-2"), now=_NOW + timedelta(seconds=2)
        )
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closed(session, child.public_id, now=_NOW + timedelta(seconds=2))
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                child.public_id,
                ConclusiveNoExecutionEvidence(
                    "venue_refused", rb.first_sent_client_order_id, "bad", _NOW
                ),
                now=_NOW + timedelta(seconds=2),
            )
        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=3))
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_venue_unknown(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_venue_unknown(
                session, child.public_id, round_binding=KeeperRoundBinding(_DAY, 5, str(uuid7()))
            )
        await mark_request_closing(session, open_id)
        with pytest.raises(KeeperRequestConflictError):
            await mark_request_closing(session, child.public_id)
        with pytest.raises(KeeperRequestConflictError):
            await settle_sent_request_no_execution(
                session,
                child.public_id,
                ConclusiveNoExecutionEvidence(
                    "send_never_invoked",
                    rb.first_sent_client_order_id,
                    "superseded",
                    _NOW + timedelta(seconds=4),
                ),
                now=_NOW + timedelta(seconds=4),
            )
        await mark_request_refused(
            session, child.public_id, "superseded", now=_NOW + timedelta(seconds=4)
        )
        parent_row = await get_request_by_id(session, open_id)
        assert parent_row is not None and parent_row.status == "closing"
        await mark_request_closed(session, open_id, now=_NOW + timedelta(seconds=5))
        await session.commit()


async def test_postgresql_lock_order_clock_and_integrity_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify PostgreSQL advisory lock order, database clock, and IntegrityError fallbacks.

    Given: A mocked PostgreSQL session reporting dialect ``postgresql`` and simulated savepoint
        unique-index collisions on open and close inserts.
    When: Open and close enqueues run, plus SQLite clock fallback and missing-parent check.
    Then: The native-account advisory lock precedes the wallet lock, the key lock and the
        clock read, and IntegrityError fallbacks replay or raise slot conflicts cleanly.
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
    assert "futures_keeper_request_key" in statements[2]
    assert "clock_timestamp" in statements[3]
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
        opened_at=now,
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
        opened_at=None,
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


async def test_unused_key_is_judged_for_every_owner_and_writes_nothing(
    sqlite_cluster: _Cluster,
) -> None:
    """Look for a key in the requests of all owners without changing any.

    Given: One stored opening and a key that nobody has used.
    When: Both keys are looked up under the write reservation.
    Then: Only the key without a request counts as unused, and the stored request stays.
    """
    actor = str(uuid7())
    async with sqlite_cluster.first.session() as session:
        stored = await enqueue_open_request(session, _open_req(_binding(), actor, "used"), now=_NOW)
        await session.commit()
    for key, unused in (("used", False), ("unused", True)):
        async with sqlite_cluster.second.session() as session:
            assert await idempotency_key_is_unused(session, key) is unused
    async with sqlite_cluster.first.session() as session:
        rows = (await session.scalars(select(FuturesKeeperRequest))).all()
    assert [(row.public_id, row.status) for row in rows] == [(stored.public_id, "queued")]


@pytest.mark.skipif(not _PG_URL, reason=_SKIP_PG)
@pytest.mark.parametrize("action", ["open", "close"])
@pytest.mark.parametrize("committed", [True, False])
async def test_postgres_key_lookup_waits_for_its_insert(
    pg_cluster: _Cluster, action: str, committed: bool
) -> None:
    """Prove via pg_blocking_pids that a lookup waits for the insert that holds its key.

    Given: An opening or a close is inserted but not committed on one PostgreSQL connection.
    When: Another connection asks for its key, and the insert then commits or rolls back.
    Then: The lookup is blocked by the insert and sees its outcome, while the lookup of
        another key answers at once.
    """
    actor = str(uuid7())
    binding = _binding()
    parent_id = ""
    if action == "close":
        parent_id, _ = await _open_round_in_db(pg_cluster.first, binding, actor, "parent")
    started = asyncio.Event()

    async def look_up() -> bool:
        """Report the backend of the lookup before it waits for the lock."""
        async with pg_cluster.second.session() as session:
            pid = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(pid, int)
            waiter.append(pid)
            await session.rollback()
            started.set()
            return await idempotency_key_is_unused(session, "slow")

    waiter: list[int] = []
    blocking = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:waiter_pid))")
    async with asyncio.timeout(10), pg_cluster.first.session() as holder:
        if action == "open":
            await enqueue_open_request(holder, _open_req(binding, actor, "slow"), now=_NOW)
        else:
            close = _close_req(binding, actor, parent_id, "slow")
            await enqueue_close_request(holder, close, now=_NOW)
        async with pg_cluster.second.session() as session:
            assert await idempotency_key_is_unused(session, "another")
        async with asyncio.TaskGroup() as tasks:
            lookup = tasks.create_task(look_up())
            await started.wait()
            while not await holder.scalar(blocking, {"waiter_pid": waiter[0]}):
                assert not lookup.done()
                await asyncio.sleep(0.01)
            await (holder.commit() if committed else holder.rollback())
    assert lookup.result() is not committed


@pytest.mark.skipif(not _PG_URL, reason=_SKIP_PG)
async def test_postgres_alias_wallet_waits_on_account_advisory_lock(
    pg_cluster: _Cluster,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prove via pg_blocking_pids that an alias wallet blocks on the native account advisory lock.

    Given: Two independent PostgreSQL engines using two alias wallets and credentials
        bound to the same Kraken Futures native account UID, plus a 90-trailing-zero price.
    When: Worker 1 holds the open transaction uncommitted while Worker 2 calls enqueue
        under the alias wallet, and Worker 1 then commits.
    Then: PostgreSQL reports Worker 2 blocked by Worker 1, Worker 2 refuses with
        ``request_account_active`` after commit, identical replay with refreshed proof/quote
        returns the committed ID, and mutated actor terms conflict.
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
            holder,
            _open_req(binding_a, actor, "pg-hold-key", reference_price="50000." + "0" * 90),
            now=_NOW,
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
    assert first_open.reference_price == "50000"

    async with pg_cluster.second.session() as session:
        replay = await enqueue_open_request(
            session,
            _open_req(
                replace(binding_a, identity_proof_digest="d" * 64),
                actor,
                "pg-hold-key",
                reference_price="52000",
            ),
            now=_NOW + timedelta(seconds=5),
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


async def test_reopen_preserves_opened_at_and_blocks_parent_close_while_child_closing(
    sqlite_cluster: _Cluster,
) -> None:
    """Preserve immutable ``opened_at`` on reopen and block parent auto-close during child close.

    Given: An opened manual request transitioning ``open -> closing -> venue_unknown -> open``,
        then gaining an active closing child request.
    When: ``mark_request_open`` runs from ``venue_unknown`` and ``mark_request_closing`` runs on
        the parent while the child close is in ``closing``.
    Then: The original ``opened_at`` stays unchanged and the parent auto-close raises a conflict.
    """
    binding, actor = _binding(), str(uuid7())
    slot = binding.account_slot("live")
    async with sqlite_cluster.first.session() as session:
        opened = await enqueue_open_request(
            session, _open_req(binding, actor, "k-reopen"), now=_NOW
        )
        await claim_next_request(session, slot, now=_NOW)
        await bind_open_round(
            session, opened.public_id, KeeperRoundBinding(_NOW.date(), 5, str(uuid7())), now=_NOW
        )
        row = await mark_request_open(session, opened.public_id, now=_NOW + timedelta(seconds=5))
        first_opened_at = row.opened_at
        await mark_request_closing(session, opened.public_id)
        await mark_request_venue_unknown(session, opened.public_id)
        reopened = await mark_request_open(
            session, opened.public_id, now=_NOW + timedelta(seconds=20)
        )
        assert reopened.opened_at == first_opened_at

        close_child = await enqueue_close_request(
            session,
            NewKeeperCloseRequest(
                binding=binding,
                requested_by_user_public_id=actor,
                mode="live",
                parent_open_public_id=opened.public_id,
                idempotency_key="k-child-closing",
            ),
            now=_NOW + timedelta(seconds=25),
        )
        await claim_next_request(session, slot, now=_NOW + timedelta(seconds=26))
        await mark_request_closing(session, close_child.public_id)
        await mark_request_venue_unknown(session, opened.public_id)
        with pytest.raises(KeeperRequestConflictError, match="child close request is already"):
            await mark_request_closing(session, opened.public_id)
        await session.commit()
