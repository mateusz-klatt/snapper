"""Tests for the P&L evidence journal: triggers, epoch, and the atomic seal.

The journal triggers are exercised against REAL created databases (the
``create_all`` metadata hook installs byte-identical DDL to migration
0053), so every projection below is proven at the SQL layer, not through
mocks. PostgreSQL-only runtime properties — the epoch row lock blocking a
concurrent writer until the seal commits, and trigger cloning across the
partitioned ``candles`` parent — follow from documented engine semantics
and are disclosed in the trigger module docstring; SQLite serializes
writers by construction, which these tests rely on directly.

Four candidate-8 properties are proven here as PHYSICAL behaviour rather
than as registry documentation:

* the reject walls — the journal refuses UPDATE and DELETE, and the epoch
  singleton refuses deletion and any rewind, while still permitting the
  forward bump every journal trigger itself performs;
* fail-closed singleton — with the epoch row absent, an evidence write
  ABORTS instead of committing unjournaled, which is the counterexample
  that sank the previous revision, where the mutation landed silently
  with no journal entry at all;
* the conditional ``settings`` spec — the mint-pin key journals, and the
  snapshotter's own durable-intent key journals NOTHING and takes no
  epoch lock, so a pass cannot flip its own seal or serialize every
  settings writer against it;
* author-time-only corrections — both annulment ledgers project a
  ``NULL`` data time, so an annulment of an arbitrarily old execution
  intersects EVERY sealed horizon, where a ``correction_time``
  projection would have let it fall outside the window and be lost.

The per-spec projection contract for all 18 registered sources is proven
by real mutation in ``test_pnl_evidence_journal_mutations``.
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
from sqlalchemy.exc import DBAPIError

from snapper.application.process_manager.executor_topology import MINT_WALLET_PIN_SETTING_KEY
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Setting
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import SQLAlchemyRepository

_WALLET = "0000face-0000-7000-8000-0000000000a1"
_OTHER = "0000face-0000-7000-8000-0000000000b7"
_THIRD = "0000face-0000-7000-8000-0000000000c3"
_T1 = datetime(2026, 7, 20, 12, 1, tzinfo=UTC)
_T2 = datetime(2026, 7, 20, 12, 2, tzinfo=UTC)
_AUTHORED_LATER = datetime(2027, 3, 1, 9, 0, tzinfo=UTC)
_INTENT_KEY = "pnl.recompute_intent.abc123"
_KNOWN_TO_TEXT = KNOWN_TO_MAX.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")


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


def _scd2_defaults(public_id: str) -> dict[str, object]:
    """Return the SCD2 bookkeeping columns every journaled table carries.

    ``known_to`` is the open-interval sentinel, so the row is ACTIVE: the
    annulment ledgers CHECK for it, and every SCD2 read path filters on
    it, so an inactive row would be a weaker mutation than production
    ever performs.
    """
    return {
        "public_id": public_id,
        "session_id": "s",
        "sequence_id": 1,
        "timestamp": _stored(_T1),
        "known_to": _KNOWN_TO_TEXT,
    }


async def _insert(
    repository: SQLAlchemyRepository,
    table: str,
    public_id: str,
    values: dict[str, object],
) -> None:
    """Really insert one row into a journaled table, raw at the SQL layer."""
    payload = {**_scd2_defaults(public_id), **values}
    names = ", ".join(f'"{name}"' for name in payload)
    binds = ", ".join(f":{name}" for name in payload)
    async with repository.engine.begin() as conn:
        await conn.execute(text(f"INSERT INTO {table} ({names}) VALUES ({binds})"), payload)


async def _journal_snapshot(repository: SQLAlchemyRepository) -> list[tuple[object, ...]]:
    """Read the whole journal, in physical append order, for comparison."""
    async with repository.engine.begin() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT epoch, source, wallet_scope, dependency_key, data_time "
                    "FROM pnl_evidence_journal ORDER BY id"
                )
            )
        ).fetchall()
    return [tuple(row) for row in rows]


async def _row_count(repository: SQLAlchemyRepository, table: str) -> int:
    """Count the physical rows currently in one table."""
    async with repository.engine.begin() as conn:
        return int((await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one())


async def _assert_the_horizon_hides_a_real_future_data_time(
    repository: SQLAlchemyRepository, floor: int
) -> None:
    """Control: an entry whose data time IS the later author time is filtered.

    This is the counterexample the annulment tests need. It proves the
    horizon filter really does drop entries above ``_T2``, so the
    annulment entries surviving that same filter can only be surviving
    because their projected data time is ``NULL``.
    """
    await _insert_accrual(repository, "control", _OTHER, _AUTHORED_LATER)
    assert await repository.find_pnl_evidence_invalidation(_OTHER, floor, _T2) is None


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


async def test_the_journal_is_physically_append_only(repo: SQLAlchemyRepository) -> None:
    """Sealed evidence history can be neither rewritten nor erased.

    A journal that could be updated or deleted would let any code path,
    migration mishap, or ad-hoc statement retract the very record a
    refused seal depends on — the seal would then pass over evidence that
    once existed.
    """
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    before = await _journal_snapshot(repo)
    assert len(before) == 1
    statements = (
        "UPDATE pnl_evidence_journal SET data_time = NULL",
        "UPDATE pnl_evidence_journal SET wallet_scope = 'rewritten'",
        "DELETE FROM pnl_evidence_journal",
    )
    for statement in statements:
        with pytest.raises(DBAPIError, match="append-only"):
            async with repo.engine.begin() as conn:
                await conn.execute(text(statement))
    assert await _journal_snapshot(repo) == before


async def test_the_epoch_singleton_refuses_deletion_and_rewind_but_allows_the_bump(
    repo: SQLAlchemyRepository,
) -> None:
    """The epoch may only ever move forward, and it must still be able to.

    A rewound epoch would put committed journal rows back ABOVE a
    scope's persisted floor's successor and make already-recorded
    mutations invisible to the next seal; a deleted row would take the
    whole linearization point with it. The forward bump is asserted in
    the same test because a guard written without its ``WHEN`` condition
    would satisfy both refusals while breaking every journal trigger,
    each of which bumps this very row.
    """
    await _insert_accrual(repo, "a1", _WALLET, _T1)
    assert await repo.read_pnl_evidence_epoch() == 1
    refusals = (
        ("DELETE FROM pnl_evidence_epoch WHERE id = 1", "must not be deleted"),
        ("UPDATE pnl_evidence_epoch SET epoch = epoch - 1 WHERE id = 1", "must not rewind"),
        ("UPDATE pnl_evidence_epoch SET epoch = 0 WHERE id = 1", "must not rewind"),
    )
    for statement, message in refusals:
        with pytest.raises(DBAPIError, match=message):
            async with repo.engine.begin() as conn:
                await conn.execute(text(statement))
    assert await repo.read_pnl_evidence_epoch() == 1
    async with repo.engine.begin() as conn:
        await conn.execute(text("UPDATE pnl_evidence_epoch SET epoch = epoch + 1 WHERE id = 1"))
    assert await repo.read_pnl_evidence_epoch() == 2


async def test_a_missing_epoch_singleton_aborts_the_evidence_write(
    repo: SQLAlchemyRepository,
) -> None:
    """With no epoch row, an evidence write ABORTS — it never lands unjournaled.

    The delete guard is dropped first precisely because it is what makes
    this state unreachable in production; dropping it reconstructs the
    pre-guard world the previous revision actually shipped, in which the
    trigger's journal INSERT simply selected zero rows and the mutation
    committed silently with no journal entry — the seal would then have
    passed over evidence that had genuinely changed. Both planes are
    exercised: the valuation ledger and a topology source.
    """
    async with repo.engine.begin() as conn:
        await conn.execute(text("DROP TRIGGER pnl_evidence_epoch_guard_delete"))
        await conn.execute(text("DELETE FROM pnl_evidence_epoch"))
    with pytest.raises(DBAPIError, match="singleton missing"):
        await _insert_accrual(repo, "a1", _WALLET, _T1)
    with pytest.raises(DBAPIError, match="singleton missing"):
        await _insert(repo, "wallets", "wal-1", {"label": "primary"})
    assert await _row_count(repo, "accrual_ledger") == 0
    assert await _row_count(repo, "wallets") == 0
    assert await _journal_snapshot(repo) == []


async def test_only_the_mint_pin_settings_key_journals(repo: SQLAlchemyRepository) -> None:
    """``settings`` journals the mint pin and nothing else, by trigger ``WHEN``.

    The snapshotter writes its own durable recompute intent into this very
    table on every pass. Journaling that write would flip the pass's own
    seal by construction; taking the epoch lock for it would serialize an
    unrelated writer against every seal. The filter therefore has to live
    on the TRIGGER, not in a read-side predicate — so this test asserts
    both halves: the pin key journals four rows across its lifecycle, and
    the intent key journals nothing and leaves the epoch untouched.
    """
    await _insert(
        repo,
        "settings",
        "set-pin",
        {
            "key": MINT_WALLET_PIN_SETTING_KEY,
            "value": _WALLET,
            "category": "system",
            "is_encrypted": 0,
        },
    )
    async with repo.engine.begin() as conn:
        await conn.execute(
            text('UPDATE settings SET "value" = :v WHERE "key" = :k'),
            {"v": _OTHER, "k": MINT_WALLET_PIN_SETTING_KEY},
        )
        await conn.execute(
            text('DELETE FROM settings WHERE "key" = :k'), {"k": MINT_WALLET_PIN_SETTING_KEY}
        )
    pinned = await _journal_snapshot(repo)
    assert [row[1] for row in pinned] == ["settings"] * 4
    assert [row[2] for row in pinned] == [None] * 4
    assert [row[3] for row in pinned] == [MINT_WALLET_PIN_SETTING_KEY] * 4
    assert [row[4] for row in pinned] == [None] * 4
    pinned_epoch = await repo.read_pnl_evidence_epoch()
    assert pinned_epoch == 3
    await _insert(
        repo,
        "settings",
        "set-intent",
        {
            "key": _INTENT_KEY,
            "value": json.dumps({"start": _T1.isoformat(), "pass": "own-generation"}),
            "category": "system",
            "is_encrypted": 0,
        },
    )
    async with repo.engine.begin() as conn:
        await conn.execute(
            text('UPDATE settings SET "value" = :v WHERE "key" = :k'),
            {"v": "", "k": _INTENT_KEY},
        )
        await conn.execute(text('DELETE FROM settings WHERE "key" = :k'), {"k": _INTENT_KEY})
    assert await _journal_snapshot(repo) == pinned
    assert await repo.read_pnl_evidence_epoch() == pinned_epoch


async def test_a_credential_mutation_invalidates_every_wallet_scope(
    repo: SQLAlchemyRepository,
) -> None:
    """A credential of a THIRD wallet still invalidates both other scopes.

    This is why ``wallet_credentials`` is registered GLOBAL rather than
    wallet-scoped: a credential appearing on a shared exchange changes
    which wallet the executor topology hands that exchange to, so the
    mutation cannot be attributed to the wallet whose row it is.
    """
    await _insert(
        repo,
        "wallet_credentials",
        "cred-1",
        {
            "wallet_public_id": _THIRD,
            "exchange": "kraken",
            "credential_type": "paper",
            "encrypted_payload": "x",
        },
    )
    for wallet in (_WALLET, _OTHER):
        invalidation = await repo.find_pnl_evidence_invalidation(wallet, 0, _T1)
        assert invalidation is not None
        assert invalidation.earliest_data_time is None


async def test_a_wallet_row_mutation_invalidates_every_wallet_scope(
    repo: SQLAlchemyRepository,
) -> None:
    """A wallet row is GLOBAL evidence: label uniqueness and the paper bit.

    The mint-pin match reads the label and ``is_paper`` of wallets other
    than the pinned one, so a wallet row's mutation is not attributable to
    its own scope either.
    """
    await _insert(repo, "wallets", "wal-1", {"label": "primary"})
    for wallet in (_WALLET, _OTHER):
        invalidation = await repo.find_pnl_evidence_invalidation(wallet, 0, _T1)
        assert invalidation is not None
        assert invalidation.earliest_data_time is None


async def test_a_scope_grant_mutation_is_confined_to_its_own_wallet(
    repo: SQLAlchemyRepository,
) -> None:
    """An operator scope grant journals wallet-scoped and stops there.

    The contrast with the two GLOBAL topology sources above is the point:
    a grant names exactly one wallet, so a maximal projection would re-arm
    every other scope on every grant change for no reason.
    """
    await _insert(
        repo,
        "wallet_operator_scope_grants",
        "grant-1",
        {
            "operator_public_id": "op-1",
            "wallet_public_id": _WALLET,
            "granted_by_user_public_id": "user-1",
            "scope_kind": "instrument",
            "instrument_public_id": "inst-1",
        },
    )
    assert await repo.find_pnl_evidence_invalidation(_WALLET, 0, _T1) is not None
    assert await repo.find_pnl_evidence_invalidation(_OTHER, 0, _T1) is None


async def test_an_annulment_intersects_a_horizon_far_below_its_correction_time(
    repo: SQLAlchemyRepository,
) -> None:
    """An annulment authored long after the fact still invalidates the seal.

    ``correction_time`` is AUTHOR time; the annulment invalidates the
    valuation at its TARGET execution's economic time, which the
    correction row does not carry. Projecting the author time — the
    previous revision's behaviour — put the entry ABOVE every plausible
    horizon, where the window filter dropped it and the invalidation was
    lost for good. The control below proves that filter really does drop
    a genuine data time at the same instant.
    """
    floor = await repo.read_pnl_evidence_epoch()
    await _insert(
        repo,
        "execution_annulments",
        "ann-1",
        {
            "target_execution_public_id": "exec-old",
            "target_execution_digest": "a" * 64,
            "wallet_public_id": _WALLET,
            "exchange": "kraken",
            "mode": "live",
            "scope_sequence": 1,
            "annulled_by_user_public_id": "user-1",
            "correction_time": _stored(_AUTHORED_LATER),
            "reason": "unwitnessed_phantom",
            "evidence_json": "{}",
        },
    )
    invalidation = await repo.find_pnl_evidence_invalidation(_WALLET, floor, _T2)
    assert invalidation is not None
    assert invalidation.entry_count == 1
    assert invalidation.earliest_data_time is None
    await _assert_the_horizon_hides_a_real_future_data_time(repo, floor)


async def test_an_annulment_visibility_row_intersects_every_sealed_horizon(
    repo: SQLAlchemyRepository,
) -> None:
    """The visibility ledger carries observation time, which is author time too.

    An observation instant says when the correction became KNOWABLE, never
    when the repudiated execution happened, so the same maximal projection
    applies and the same horizon filter must not be able to hide it.
    """
    floor = await repo.read_pnl_evidence_epoch()
    await _insert(
        repo,
        "execution_annulment_visibility",
        "vis-1",
        {
            "annulment_public_id": "ann-1",
            "annulment_id": 1,
            "observed_at": _stored(_AUTHORED_LATER),
            "wallet_public_id": _WALLET,
            "exchange": "kraken",
            "mode": "live",
        },
    )
    invalidation = await repo.find_pnl_evidence_invalidation(_WALLET, floor, _T2)
    assert invalidation is not None
    assert invalidation.entry_count == 1
    assert invalidation.earliest_data_time is None
    await _assert_the_horizon_hides_a_real_future_data_time(repo, floor)
