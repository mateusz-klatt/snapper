"""Tests for the P&L evidence journal: triggers, epoch, and the atomic seal.

The journal triggers are exercised against REAL created databases (the
``create_all`` metadata hook installs byte-identical DDL to migration
0053), so every projection below is proven at the SQL layer, not through
mocks. PostgreSQL-only runtime properties — the epoch row lock blocking a
concurrent writer until the seal commits, and trigger cloning across the
partitioned ``candles`` parent — follow from documented engine semantics
and are disclosed in the trigger module docstring; SQLite serializes
writers by construction, which these tests rely on directly.
"""

import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy import text

from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Setting
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import SQLAlchemyRepository

_WALLET = "0000face-0000-7000-8000-0000000000a1"
_OTHER = "0000face-0000-7000-8000-0000000000b7"
_T1 = datetime(2026, 7, 20, 12, 1, tzinfo=UTC)
_T2 = datetime(2026, 7, 20, 12, 2, tzinfo=UTC)
_INTENT_KEY = "pnl.recompute_intent.abc123"


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Yield a repository over a freshly created file database with triggers."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'journal.db'}")
    async with repository.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _stored(instant: datetime) -> str:
    """Render one instant exactly as the SQLite text layer stores datetimes.

    Raw ``text()`` binds pass strings so the deprecated implicit sqlite3
    datetime adapter never runs (the suite is warning-clean by contract);
    the space-separated ISO form matches the adapter's historical output,
    which keeps the journal round-trip comparable with ORM-bound reads.
    """
    return instant.isoformat(sep=" ")


async def _insert_accrual(
    repository: SQLAlchemyRepository,
    public_id: str,
    wallet: str,
    accrued_at: datetime,
) -> None:
    """Insert one journaled accrual row with the given identity."""
    async with repository.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO accrual_ledger (instrument_public_id, wallet_public_id, mode, "
                "accrual_type, accrued_at, amount, amount_asset, rate, notional, "
                "position_quantity_at_accrual, exchange, public_id, session_id, sequence_id, "
                "timestamp, known_to) VALUES ('i1', :wallet, 'live', 'funding', :accrued, 1.0, "
                "'USD', 0.1, 10.0, 1.0, 'kraken', :pid, 's', 1, :accrued, '9999-12-31 00:00:00')"
            ),
            {"wallet": wallet, "accrued": _stored(accrued_at), "pid": public_id},
        )


def _seal_request(
    floor_epoch: int,
    through: datetime,
    *,
    expected_pass: str | None = None,
) -> PnlScopeSealRequest:
    """Build one seal request over the shared test scope."""
    return PnlScopeSealRequest(
        scope_key="scope-under-test",
        wallet_public_id=_WALLET,
        intent_key=_INTENT_KEY,
        expected_pass=expected_pass,
        journal_floor_epoch=floor_epoch,
        sealed_through=through,
        bus_time=datetime.now(UTC),
        session_id="seal-session",
        sequence_id=1,
    )


async def test_insert_update_delete_project_the_reviewer_contract(
    repo: SQLAlchemyRepository,
) -> None:
    """INSERT projects NEW, UPDATE projects OLD and NEW, DELETE projects OLD.

    The unconditional double projection on UPDATE is the superset contract:
    a row moved out of a sealed window can never hide the invalidation of
    its old range (reviewer-required).
    """
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    async with repo.engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE accrual_ledger SET wallet_public_id = :other, accrued_at = :moved "
                "WHERE public_id = 'a1'"
            ),
            {"other": _OTHER, "moved": _stored(_T2)},
        )
        await conn.execute(text("DELETE FROM accrual_ledger WHERE public_id = 'a1'"))
        rows = (
            await conn.execute(
                text("SELECT epoch, wallet_scope, data_time FROM pnl_evidence_journal ORDER BY id")
            )
        ).fetchall()
    assert [row[0] for row in rows] == [1, 2, 2, 3]
    assert rows[0][1] == _WALLET
    assert rows[1][1] == _WALLET
    assert rows[2][1] == _OTHER
    assert rows[3][1] == _OTHER


async def test_the_moved_old_projection_still_invalidates_the_old_scope(
    repo: SQLAlchemyRepository,
) -> None:
    """An UPDATE moving wallet and time keeps the OLD window detectable."""
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    floor = await repo.read_pnl_evidence_epoch()
    async with repo.engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE accrual_ledger SET wallet_public_id = :other, accrued_at = :moved "
                "WHERE public_id = 'a1'"
            ),
            {"other": _OTHER, "moved": _stored(_T2)},
        )
    invalidation = await repo.find_pnl_evidence_invalidation(_WALLET, floor, _T1)
    assert invalidation is not None
    assert invalidation.earliest_data_time == _T1


async def test_the_sealed_window_boundary_is_inclusive(repo: SQLAlchemyRepository) -> None:
    """A journal entry exactly AT the horizon intersects (minute-inclusive)."""
    await _insert_accrual(repo, "a1", _WALLET, _T2)
    invalidation = await repo.find_pnl_evidence_invalidation(_WALLET, 0, _T2)
    assert invalidation is not None
    outside = await repo.find_pnl_evidence_invalidation(_WALLET, 0, _T2 - timedelta(seconds=1))
    assert outside is None


async def test_a_null_scope_mutation_intersects_every_wallet(
    repo: SQLAlchemyRepository,
) -> None:
    """A global-table mutation (no wallet scope) hits all dependent scopes."""
    async with repo.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO symbols (public_id, native_symbol, base, quote, asset_type, "
                "created_at, session_id, sequence_id, timestamp, known_to) VALUES ('sym1', "
                "'EUR/USD', 'EUR', 'USD', 'forex', :now, 's', 1, :now, '9999-12-31 00:00:00')"
            ),
            {"now": _stored(_T1)},
        )
    for wallet in (_WALLET, _OTHER):
        invalidation = await repo.find_pnl_evidence_invalidation(wallet, 0, _T1)
        assert invalidation is not None
        assert invalidation.earliest_data_time is None


async def test_a_write_after_the_floor_refuses_the_seal(repo: SQLAlchemyRepository) -> None:
    """The in-flight-writer race: a commit above ``J_pre`` refuses the seal."""
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    floor = await repo.read_pnl_evidence_epoch()
    await _insert_accrual(repo, "a2", _WALLET, _T2)
    outcome = await repo.seal_pnl_scope_pass(_seal_request(floor, _T2))
    assert outcome.sealed is False
    assert outcome.reason == "journal_hit"
    assert outcome.invalidation is not None
    assert outcome.invalidation.earliest_data_time == _T2
    assert await repo.read_pnl_scope_seal("scope-under-test") is None


async def test_a_clean_seal_advances_the_cursor_atomically(
    repo: SQLAlchemyRepository,
) -> None:
    """With no intersecting entries the cursor lands on the seal's horizon."""
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    floor = await repo.read_pnl_evidence_epoch()
    outcome = await repo.seal_pnl_scope_pass(_seal_request(floor, _T2))
    assert outcome.sealed is True
    state = await repo.read_pnl_scope_seal("scope-under-test")
    assert state is not None
    assert state.sealed_epoch == outcome.journal_epoch
    assert state.sealed_through == _T2


async def test_the_intent_clear_is_generation_guarded_in_the_seal(
    repo: SQLAlchemyRepository,
) -> None:
    """The SCD2 clear fires only for this instance's own generation.

    A foreign generation refuses the whole seal transaction (the marker and
    the cursor both stay), the matching generation supersedes the row to
    the empty-string sentinel, and an already-cleared row seals trivially.
    """
    async with repo.session() as session:
        session.add(
            Setting(
                key=_INTENT_KEY,
                value=json.dumps({"start": _T1.isoformat(), "pass": "own-generation"}),
                category="system",
                is_encrypted=False,
                public_id="set-1",
                session_id="s",
                sequence_id=1,
                timestamp=_T1,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    floor = await repo.read_pnl_evidence_epoch()
    refused = await repo.seal_pnl_scope_pass(
        _seal_request(floor, _T2, expected_pass="someone-else")
    )
    assert refused.sealed is False
    assert refused.reason == "intent_generation"
    assert await repo.read_pnl_scope_seal("scope-under-test") is None
    sealed = await repo.seal_pnl_scope_pass(
        _seal_request(floor, _T2, expected_pass="own-generation")
    )
    assert sealed.sealed is True
    async with repo.session() as session:
        value = (
            await session.execute(
                select(Setting.value).where(
                    Setting.key == _INTENT_KEY, Setting.known_to == KNOWN_TO_MAX
                )
            )
        ).scalar_one()
    assert value == ""
    again = await repo.seal_pnl_scope_pass(
        _seal_request(floor, _T2, expected_pass="own-generation")
    )
    assert again.sealed is True


async def test_a_post_clear_write_is_detectable_next_tick(
    repo: SQLAlchemyRepository,
) -> None:
    """The re-arm probe sees a restatement committed after a clean seal."""
    floor = await repo.read_pnl_evidence_epoch()
    outcome = await repo.seal_pnl_scope_pass(_seal_request(floor, _T2))
    assert outcome.sealed is True
    await _insert_accrual(repo, "late", _WALLET, _T1)
    state = await repo.read_pnl_scope_seal("scope-under-test")
    assert state is not None
    invalidation = await repo.find_pnl_evidence_invalidation(_WALLET, state.sealed_epoch, _T2)
    assert invalidation is not None
    assert invalidation.earliest_data_time == _T1


async def test_a_malformed_intent_payload_refuses_the_seal(
    repo: SQLAlchemyRepository,
) -> None:
    """An unparseable stored intent refuses fail-closed, never clears."""
    async with repo.session() as session:
        session.add(
            Setting(
                key=_INTENT_KEY,
                value="{not-json",
                category="system",
                is_encrypted=False,
                public_id="set-bad",
                session_id="s",
                sequence_id=1,
                timestamp=_T1,
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
    floor = await repo.read_pnl_evidence_epoch()
    outcome = await repo.seal_pnl_scope_pass(
        _seal_request(floor, _T2, expected_pass="own-generation")
    )
    assert outcome.sealed is False
    assert outcome.reason == "intent_generation"
