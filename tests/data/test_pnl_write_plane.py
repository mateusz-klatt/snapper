"""Tests for the candidate-8 P&L pass WRITE PLANE against a real database.

Every output write of one snapshotter pass — the sample chunk, the derived
suffix supersede, the durable recompute intent, and the seal — rides ONE
non-reconnecting handle and is proven here at the SQL layer, not through
mocks:

* :meth:`SQLAlchemyRepository.fold_pnl_recompute_intent` is an ATOMIC
  min-fold with the reader's own fail-closed parse. The raced
  read-then-write it replaced could be defeated by a stale holder whose
  late write RAISED the folded minimum, silently unprotecting minutes the
  successor had already promised to recompute.
* :meth:`SQLAlchemyRepository.list_portfolio_pnl_anchored_wallets` keeps a
  credential-less but anchored scope inside the tick enumeration.
* :meth:`SQLAlchemyRepository.seal_pnl_scope_pass` refuses a REGRESSED
  cursor and rolls the whole transaction back, intent clear included, so a
  host clock regression can never rewind the horizon and lose a mutation.
* :meth:`SQLAlchemyRepository._pass_write_session` refuses on a LOST fence
  BEFORE any statement, closing the stale-holder hole where a successor
  had left a minute empty and neither a unique conflict nor the optimistic
  CAS could have caught the late insert.
"""

import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncConnection
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import PortfolioPnlPoint
from snapper.data.models import Setting
from snapper.data.repository import PnlScopeFenceLostError
from snapper.data.repository import PnlScopePassLock
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from snapper.data.repository_types import PortfolioPnlSampleRow

_WALLET = "0000face-0000-7000-8000-0000000000a1"
_WALLET_B = "0000face-0000-7000-8000-0000000000b2"
_WALLET_C = "0000face-0000-7000-8000-0000000000c3"
_WALLET_D = "0000face-0000-7000-8000-0000000000d4"
_WALLET_E = "0000face-0000-7000-8000-0000000000e5"
_WALLET_F = "0000face-0000-7000-8000-0000000000f6"
_WALLET_G = "0000face-0000-7000-8000-0000000000a7"
_EPOCH = "00000000-0000-7000-8000-000000000102"
_SESSION = "00000000-0000-7000-8000-000000000103"

_T0 = datetime(2026, 7, 20, 12, 0, tzinfo=UTC)
_FLOOR = _T0 + timedelta(minutes=1)
_M1 = _T0 + timedelta(minutes=1)
_M2 = _T0 + timedelta(minutes=2)
_M3 = _T0 + timedelta(minutes=3)
_M4 = _T0 + timedelta(minutes=4)
_M5 = _T0 + timedelta(minutes=5)
_B1 = datetime(2026, 7, 20, 13, 0, tzinfo=UTC)
_B2 = datetime(2026, 7, 20, 13, 5, tzinfo=UTC)

_INTENT_KEY = "pnl.recompute_intent.wp"
_SCOPE_KEY = "write-plane-scope"
_ANCHOR_PUBLIC_ID = portfolio_pnl_anchor_public_id(_WALLET, "live", "USD")
_POOLED_KEY = "pnl.write_plane.pooled"
_FENCED_KEY = "pnl.write_plane.fenced"
_ROLLED_BACK_KEY = "pnl.write_plane.rolled_back"

_VALID_COVERAGE = {
    "leveraged_inventory_excluded": False,
    "non_finite_position_excluded": False,
    "venue_scope": "spot_only",
    "external_flows_adjusted": False,
}


@pytest.fixture
async def repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Yield a repository over a freshly created file database with triggers."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'write-plane.db'}")
    async with repository.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _incomplete_sample(point_time: datetime, public_id: str) -> PortfolioPnlSampleRow:
    """Build one canonical incomplete sample the writer's validator accepts."""
    return {
        "public_id": public_id,
        "session_id": _SESSION,
        "sequence_id": 11,
        "timestamp": point_time,
        "wallet_public_id": _WALLET,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": point_time,
        "point_kind": "sample",
        "epoch_public_id": _EPOCH,
        "calc_version": PNL_SAMPLE_CALC_VERSION,
        "valuation_status": "incomplete",
        "realized_pnl": 12.5,
        "fee_pnl": -0.75,
        "accrual_pnl": 0.2,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": None,
        "cash_usd": None,
        "position_value_usd": None,
        "drawdown": None,
        "mark_source": None,
        "mark_time": None,
        "audit_json": json.dumps(
            {
                "valuation": [],
                "observations": [],
                "reason_codes": ["missing_mark"],
                "diagnostics": [
                    {"stage": "test", "cause": "test_cause", "reason_code": "missing_mark"}
                ],
                "coverage": dict(_VALID_COVERAGE),
            }
        ),
        "watermarks_json": "{}",
    }


def _sample_scope() -> PortfolioPnlSampleScope:
    """Build the write scope pinning a sample chunk to its durable anchor."""
    return PortfolioPnlSampleScope(
        wallet_public_id=_WALLET,
        mode="live",
        valuation_ccy="USD",
        epoch_public_id=_EPOCH,
        anchor_point_time=_T0,
    )


def _anchor(wallet: str, public_id: str, **overrides: object) -> PortfolioPnlPoint:
    """Build one durable activation anchor row for the enumeration reads.

    Args:
        wallet: The anchored wallet's public id.
        public_id: This row's own identity.
        overrides: Column values replacing the live/USD ``t0`` defaults.

    Returns:
        The unpersisted anchor ORM row.
    """
    values: dict[str, object] = {
        "public_id": public_id,
        "session_id": _SESSION,
        "sequence_id": 1,
        "timestamp": _T0,
        "wallet_public_id": wallet,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": _T0,
        "point_kind": "anchor",
        "epoch_public_id": _EPOCH,
        "calc_version": "5A.13",
        "valuation_status": "complete",
        "realized_pnl": 0.0,
        "fee_pnl": 0.0,
        "accrual_pnl": 0.0,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": 5.0,
        "mark_source": "finalized_1m",
        "mark_time": _T0,
        "opening_basket_json": "{}",
        "known_to": KNOWN_TO_MAX,
    }
    values.update(overrides)
    return PortfolioPnlPoint(**values)


def _sample_point(wallet: str, public_id: str) -> PortfolioPnlPoint:
    """Build one persisted SAMPLE row, which carries no activation authority."""
    return PortfolioPnlPoint(
        public_id=public_id,
        session_id=_SESSION,
        sequence_id=1,
        timestamp=_T0,
        wallet_public_id=wallet,
        mode="live",
        valuation_ccy="USD",
        point_time=_M1,
        point_kind="sample",
        epoch_public_id=_EPOCH,
        calc_version=PNL_SAMPLE_CALC_VERSION,
        valuation_status="incomplete",
        realized_pnl=1.0,
        fee_pnl=-0.5,
        accrual_pnl=0.25,
        external_flow_adjustment=0.0,
        unrealized_pnl=None,
        mark_source=None,
        mark_time=None,
        known_to=KNOWN_TO_MAX,
    )


def _setting(key: str, value: str, public_id: str, bus_time: datetime) -> Setting:
    """Build one ACTIVE settings row carrying a raw stored payload."""
    return Setting(
        key=key,
        value=value,
        category="system",
        description=None,
        is_encrypted=False,
        updated_by=None,
        public_id=public_id,
        session_id=_SESSION,
        sequence_id=1,
        timestamp=bus_time,
        known_to=KNOWN_TO_MAX,
    )


async def _seed(repository: SQLAlchemyRepository, *rows: object) -> None:
    """Persist raw ORM rows through a pooled session."""
    async with repository.session() as session:
        for row in rows:
            session.add(row)
        await session.commit()


async def _seed_intent(repository: SQLAlchemyRepository, value: str) -> None:
    """Seed one ACTIVE durable intent row carrying a raw stored payload."""
    await _seed(
        repository,
        _setting(_INTENT_KEY, value, "00000000-0000-7000-8000-0000000001ff", _T0),
    )


async def _fold(
    repository: SQLAlchemyRepository,
    start: datetime,
    generation: str,
    bus_time: datetime = _B1,
    sequence_id: int = 1,
) -> None:
    """Run one durable min-fold over the shared test scope."""
    await repository.fold_pnl_recompute_intent(
        _INTENT_KEY,
        start,
        generation,
        floor=_FLOOR,
        bus_time=bus_time,
        session_id=_SESSION,
        sequence_id=sequence_id,
    )


async def _read_value(repository: SQLAlchemyRepository, key: str) -> str:
    """Return the single ACTIVE settings payload for one key."""
    async with repository.session() as session:
        return (
            await session.execute(
                select(Setting.value).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
            )
        ).scalar_one()


async def _read_value_or_none(repository: SQLAlchemyRepository, key: str) -> str | None:
    """Return the ACTIVE settings payload for one key, or None when absent."""
    async with repository.session() as session:
        values = (
            (
                await session.execute(
                    select(Setting.value).where(
                        Setting.key == key, Setting.known_to == KNOWN_TO_MAX
                    )
                )
            )
            .scalars()
            .all()
        )
    return values[0] if values else None


async def _folded_start(repository: SQLAlchemyRepository) -> datetime:
    """Return the folded start currently standing in the durable intent."""
    payload = json.loads(await _read_value(repository, _INTENT_KEY))
    return datetime.fromisoformat(str(payload["start"]))


async def _intent_versions(repository: SQLAlchemyRepository) -> list[Setting]:
    """Return every SCD2 version of the intent row, oldest first."""
    async with repository.session() as session:
        return list(
            (
                await session.execute(
                    select(Setting).where(Setting.key == _INTENT_KEY).order_by(Setting.id)
                )
            )
            .scalars()
            .all()
        )


async def _active_samples(repository: SQLAlchemyRepository) -> list[PortfolioPnlPoint]:
    """Return every currently active sample row for assertions."""
    async with repository.session() as session:
        return list(
            (
                await session.execute(
                    select(PortfolioPnlPoint).where(PortfolioPnlPoint.point_kind == "sample")
                )
            )
            .scalars()
            .all()
        )


def _seal_request(
    floor_epoch: int,
    through: datetime,
    expected_pass: str | None = None,
) -> PnlScopeSealRequest:
    """Build one seal request over the shared test scope."""
    return PnlScopeSealRequest(
        scope_key=_SCOPE_KEY,
        wallet_public_id=_WALLET,
        intent_key=_INTENT_KEY,
        expected_pass=expected_pass,
        journal_floor_epoch=floor_epoch,
        sealed_through=through,
        bus_time=_B1,
        session_id=_SESSION,
        sequence_id=1,
    )


async def test_a_fresh_scope_folds_the_pass_start(repo: SQLAlchemyRepository) -> None:
    """An absent intent contributes no bound, so the pass start stands alone.

    Given: no durable intent at all,
    When: a pass folds its earliest affected minute,
    Then: exactly that minute is stored, stamped with the WRITER's own
        generation.
    """
    await _fold(repo, _M3, "gen-fresh")
    payload = json.loads(await _read_value(repo, _INTENT_KEY))
    assert datetime.fromisoformat(str(payload["start"])) == _M3
    assert payload["pass"] == "gen-fresh"


async def test_a_stale_holder_cannot_raise_the_folded_minimum(
    repo: SQLAlchemyRepository,
) -> None:
    """The reviewer counterexample the raced read-then-write could not survive.

    Given: a pass that already folded the early minute ``m1``,
    When: a second (stale) holder folds the LATER minute ``m5``,
    Then: the standing minimum stays ``m1`` — a late write may only ever
        LOWER the promised recompute window, never raise it and silently
        unprotect the minutes in between — while the generation stamp still
        advances to the last writer.
    """
    await _fold(repo, _M1, "pass-a", _B1, 1)
    await _fold(repo, _M5, "pass-b", _B2, 2)
    payload = json.loads(await _read_value(repo, _INTENT_KEY))
    assert datetime.fromisoformat(str(payload["start"])) == _M1
    assert payload["pass"] == "pass-b"


async def test_a_standing_later_start_is_lowered_by_an_earlier_fold(
    repo: SQLAlchemyRepository,
) -> None:
    """An earlier pass start widens the promised window.

    Given: a standing intent whose start is later than this pass's,
    When: the earlier start folds in,
    Then: the stored minimum drops to the earlier minute.
    """
    await _seed_intent(repo, json.dumps({"start": _M5.isoformat(), "pass": "older"}))
    await _fold(repo, _M2, "gen-lower")
    assert await _folded_start(repo) == _M2


async def test_a_standing_earlier_start_survives_a_seeded_later_fold(
    repo: SQLAlchemyRepository,
) -> None:
    """A valid stored start is trusted verbatim, never widened to the floor.

    Given: a standing intent already covering an earlier minute,
    When: a later start folds in,
    Then: the earlier minute is preserved exactly and is NOT clamped to the
        scope floor.
    """
    await _seed_intent(repo, json.dumps({"start": _M2.isoformat(), "pass": "older"}))
    await _fold(repo, _M5, "gen-keep")
    assert await _folded_start(repo) == _M2


async def test_a_cleared_sentinel_folds_the_pass_start(repo: SQLAlchemyRepository) -> None:
    """A cleared intent must not resurrect the maximal window.

    Given: an intent already cleared to the empty-string sentinel,
    When: a pass folds its start,
    Then: the cleared row contributes no bound and the pass start stands.
    """
    await _seed_intent(repo, "")
    await _fold(repo, _M3, "gen-after-clear")
    assert await _folded_start(repo) == _M3


@pytest.mark.parametrize(
    "stored",
    [
        pytest.param("{not-json", id="unparseable_json"),
        pytest.param(json.dumps({"start": "not-a-timestamp", "pass": "g"}), id="unparseable_iso"),
        pytest.param(json.dumps({"start": "2026-07-20T12:05:00", "pass": "g"}), id="naive"),
        pytest.param(
            json.dumps({"start": "2026-07-20T14:05:00+02:00", "pass": "g"}),
            id="non_utc_offset",
        ),
        pytest.param(
            json.dumps({"start": "2026-07-20T12:05:30+00:00", "pass": "g"}), id="misaligned"
        ),
        pytest.param(
            json.dumps({"start": "2026-07-20T11:00:00+00:00", "pass": "g"}), id="below_floor"
        ),
        pytest.param(json.dumps(["2026-07-20T12:05:00+00:00"]), id="not_a_mapping"),
    ],
)
async def test_a_malformed_stored_intent_folds_to_the_maximal_window(
    repo: SQLAlchemyRepository, stored: str
) -> None:
    """An untrusted stored intent folds fail-closed to the widest window.

    Given: a stored intent the reader cannot trust,
    When: a LATER start folds in,
    Then: the fold collapses to the scope FLOOR — the maximal window — so a
        malformed intent can never lose the protection it stood for, and
        never silently degrades to this pass's own narrower start.
    """
    await _seed_intent(repo, stored)
    await _fold(repo, _M5, "gen-fail-closed")
    assert await _folded_start(repo) == _FLOOR


async def test_successive_folds_chain_the_scd2_history(repo: SQLAlchemyRepository) -> None:
    """The durable intent stays one logical setting, never a fork.

    Given: two folds separated in bus time,
    When: the second fold runs,
    Then: the first version is CLOSED at the second fold's bus time, the new
        version is active, and both carry one stable ``public_id``.
    """
    await _fold(repo, _M3, "gen-one", _B1, 1)
    await _fold(repo, _M2, "gen-two", _B2, 2)
    versions = await _intent_versions(repo)
    assert len(versions) == 2
    assert versions[0].known_to == _B2
    assert versions[1].known_to == KNOWN_TO_MAX
    assert versions[1].timestamp == _B2
    assert versions[0].public_id == versions[1].public_id
    assert await _folded_start(repo) == _M2


async def test_no_anchor_enumerates_no_wallet(repo: SQLAlchemyRepository) -> None:
    """An unanchored database contributes nothing to the tick enumeration."""
    assert await repo.list_portfolio_pnl_anchored_wallets("live", "USD", _M3) == []


async def test_anchored_wallets_are_distinct_sorted_and_scope_filtered(
    repo: SQLAlchemyRepository,
) -> None:
    """Only an ACTIVE in-scope anchor puts a wallet in the tick enumeration.

    Given: anchors spread across modes, currencies, and temporal states,
    When: the tick enumerates anchored wallets for live/USD at ``m3``,
    Then: a closed anchor, an anchor authored after the horizon, a
        paper-mode anchor, a EUR anchor, and a wallet holding only a
        persisted SAMPLE are all excluded, a wallet carrying two active
        anchors appears exactly once, and the result is sorted.
    """
    await _seed(
        repo,
        _anchor(_WALLET_B, "00000000-0000-7000-8000-000000000201"),
        _anchor(_WALLET_B, "00000000-0000-7000-8000-000000000208", point_time=_M2),
        _anchor(_WALLET, "00000000-0000-7000-8000-000000000202", known_to=_M1),
        _anchor(_WALLET, "00000000-0000-7000-8000-000000000203", timestamp=_M1),
        _anchor(_WALLET_C, "00000000-0000-7000-8000-000000000204", known_to=_M2),
        _anchor(_WALLET_D, "00000000-0000-7000-8000-000000000205", mode="paper"),
        _anchor(_WALLET_E, "00000000-0000-7000-8000-000000000206", valuation_ccy="EUR"),
        _anchor(_WALLET_F, "00000000-0000-7000-8000-000000000207", timestamp=_M4),
        _sample_point(_WALLET_G, "00000000-0000-7000-8000-000000000209"),
    )
    assert await repo.list_portfolio_pnl_anchored_wallets("live", "USD", _M3) == [
        _WALLET,
        _WALLET_B,
    ]


async def test_a_sample_only_wallet_is_not_anchored(repo: SQLAlchemyRepository) -> None:
    """A persisted sample carries no activation authority of its own.

    Given: an anchored wallet plus a wallet whose only live/USD row is a
        SAMPLE,
    When: a real sample is written for the anchored wallet and the tick
        enumerates anchored wallets,
    Then: only the anchored wallet appears, exactly once — neither the
        foreign sample-only wallet nor the writer's own fresh sample row may
        enter the enumeration.
    """
    await _seed(
        repo,
        _anchor(_WALLET, _ANCHOR_PUBLIC_ID),
        _sample_point(_WALLET_B, "00000000-0000-7000-8000-00000000020a"),
    )
    result = await repo.record_portfolio_pnl_samples(
        [_incomplete_sample(_M1, "11111111-0000-7000-8000-000000000001")],
        _sample_scope(),
        fence=PnlScopePassLock(None),
    )
    assert result["inserted"] == (_M1,)
    assert await repo.list_portfolio_pnl_anchored_wallets("live", "USD", _M3) == [_WALLET]


async def test_a_regressed_cursor_refuses_the_seal_and_keeps_the_intent(
    repo: SQLAlchemyRepository,
) -> None:
    """A rewound horizon rolls back the WHOLE seal, intent clear included.

    Given: a scope already sealed through ``m3`` and a standing intent,
    When: a pass whose horizon regressed to ``m2`` tries to seal with the
        matching generation,
    Then: the seal refuses with ``cursor_regression``, the persisted cursor
        is untouched, and the intent is NOT cleared — otherwise a clock
        regression would rewind the horizon AND drop the marker that would
        have forced the recompute.
    """
    floor = await repo.read_pnl_evidence_epoch()
    forward = await repo.seal_pnl_scope_pass(_seal_request(floor, _M3))
    assert forward.sealed is True
    before = await repo.read_pnl_scope_seal(_SCOPE_KEY)
    assert before is not None
    standing = json.dumps({"start": _M1.isoformat(), "pass": "gen-regressed"})
    await _seed_intent(repo, standing)
    outcome = await repo.seal_pnl_scope_pass(_seal_request(floor, _M2, "gen-regressed"))
    assert outcome.sealed is False
    assert outcome.reason == "cursor_regression"
    assert outcome.invalidation is None
    after = await repo.read_pnl_scope_seal(_SCOPE_KEY)
    assert after is not None
    assert after.sealed_through == _M3
    assert after.sealed_epoch == before.sealed_epoch
    assert await _read_value(repo, _INTENT_KEY) == standing


async def test_an_equal_and_a_forward_cursor_both_seal(repo: SQLAlchemyRepository) -> None:
    """The guard refuses only a STRICT regression, never an idempotent re-seal.

    Given: a scope sealed through ``m3``,
    When: a pass re-seals the SAME horizon and then a later one,
    Then: both succeed, so an unchanged horizon is never mistaken for a
        clock rewind.
    """
    floor = await repo.read_pnl_evidence_epoch()
    assert (await repo.seal_pnl_scope_pass(_seal_request(floor, _M3))).sealed is True
    equal = await repo.seal_pnl_scope_pass(_seal_request(floor, _M3))
    assert equal.sealed is True
    held = await repo.read_pnl_scope_seal(_SCOPE_KEY)
    assert held is not None
    assert held.sealed_through == _M3
    forward = await repo.seal_pnl_scope_pass(_seal_request(floor, _M4))
    assert forward.sealed is True
    advanced = await repo.read_pnl_scope_seal(_SCOPE_KEY)
    assert advanced is not None
    assert advanced.sealed_through == _M4


async def test_a_lost_fence_refuses_the_seal_before_the_epoch_lock(
    repo: SQLAlchemyRepository,
) -> None:
    """A LOST fence refuses the seal outright, leaving no cursor behind."""
    floor = await repo.read_pnl_evidence_epoch()
    fence = PnlScopePassLock(None)
    fence.mark_lost()
    with pytest.raises(PnlScopeFenceLostError):
        await repo.seal_pnl_scope_pass(_seal_request(floor, _M3), fence=fence)
    assert await repo.read_pnl_scope_seal(_SCOPE_KEY) is None


async def test_a_lost_fence_refuses_the_intent_fold(repo: SQLAlchemyRepository) -> None:
    """A LOST fence refuses the durable fold, so no intent row is written."""
    fence = PnlScopePassLock(None)
    fence.mark_lost()
    with pytest.raises(PnlScopeFenceLostError):
        await repo.fold_pnl_recompute_intent(
            _INTENT_KEY,
            _M1,
            "gen-lost",
            floor=_FLOOR,
            bus_time=_B1,
            session_id=_SESSION,
            sequence_id=1,
            fence=fence,
        )
    assert await _intent_versions(repo) == []


async def test_a_lost_fence_refuses_before_any_statement(repo: SQLAlchemyRepository) -> None:
    """The refusal is the FIRST thing that happens, before any checkout.

    Given: a fence already latched LOST,
    When: the pass write session is entered,
    Then: it raises before a session is ever checked out, so no partial
        statement can reach the database on a handle that can no longer
        prove exclusivity.
    """
    fence = PnlScopePassLock(None)
    fence.mark_lost()
    entered = {"count": 0}
    original_session = repo.session

    def counting_session() -> object:
        """Count session checkouts so a leaked statement is visible."""
        entered["count"] += 1
        return original_session()

    repo.session = counting_session
    try:
        with pytest.raises(PnlScopeFenceLostError, match="pnl pass fence is LOST"):
            async with repo._pass_write_session(fence):
                pytest.fail("the LOST fence must never yield a write session")
    finally:
        repo.session = original_session
    assert entered["count"] == 0


async def test_a_connectionless_fence_writes_through_the_pool(
    repo: SQLAlchemyRepository,
) -> None:
    """The SQLite sidecar fence writes through an ordinary pooled session.

    Given: a live fence with no data-plane connection,
    When: a pass write runs on it,
    Then: a pooled session serves the write and it commits — the sidecar's
        OS file lock already satisfies the single-writer contract.
    """
    async with repo._pass_write_session(PnlScopePassLock(None)) as session:
        session.add(_setting(_POOLED_KEY, "written", "00000000-0000-7000-8000-0000000002ff", _B1))
        await session.commit()
    assert await _read_value(repo, _POOLED_KEY) == "written"


async def test_a_fence_connection_carries_the_write_and_the_isolation_switch(
    repo: SQLAlchemyRepository,
) -> None:
    """The fence handle, not a pooled checkout, carries the pass write plane.

    Given: a fence owning a live data-plane connection (the PostgreSQL
        shape),
    When: a pass write runs on it,
    Then: the session binds to THAT connection, the connection is switched
        to ``READ COMMITTED`` before the block and restored to
        ``AUTOCOMMIT`` after it, and the write really lands.
    """
    connection = await repo.engine.connect()
    switches: list[str] = []

    async def recording(self: AsyncConnection, **options: str) -> AsyncConnection:
        """Record the requested isolation level without touching the driver."""
        switches.append(str(options["isolation_level"]))
        return self

    fence = PnlScopePassLock(None, None, connection)
    try:
        with patch.object(AsyncConnection, "execution_options", recording):
            async with repo._pass_write_session(fence) as session:
                assert session.bind is connection
                assert switches == ["READ COMMITTED"]
                session.add(
                    _setting(_FENCED_KEY, "fenced", "00000000-0000-7000-8000-0000000003ff", _B1)
                )
                await session.commit()
        assert switches == ["READ COMMITTED", "AUTOCOMMIT"]
        assert fence.lost is False
    finally:
        await connection.close()
    assert await _read_value(repo, _FENCED_KEY) == "fenced"


async def test_a_failed_autocommit_restore_latches_the_fence_lost(
    repo: SQLAlchemyRepository,
) -> None:
    """An idle-in-transaction fence is quarantined, never reused as healthy.

    Given: a fence connection whose AUTOCOMMIT restore fails after a write,
    When: the pass write session exits,
    Then: the failure is swallowed, the fence latches LOST fail-closed so
        every later pass write refuses on the same handle, and a CRITICAL
        line records the quarantine. Both assertions run while the
        connection is still OPEN, so only the explicit latch — never the
        cleanup close — can satisfy them.
    """
    connection = await repo.engine.connect()

    async def restore_fails(self: AsyncConnection, **options: str) -> AsyncConnection:
        """Accept the READ COMMITTED switch and refuse the AUTOCOMMIT restore."""
        if options["isolation_level"] == "AUTOCOMMIT":
            raise RuntimeError("cannot restore autocommit")
        return self

    fence = PnlScopePassLock(None, None, connection)
    messages: list[str] = []
    sink_id = logger.add(lambda message: messages.append(str(message)), level="CRITICAL")
    try:
        with patch.object(AsyncConnection, "execution_options", restore_fails):
            async with repo._pass_write_session(fence) as session:
                assert session.bind is connection
        assert connection.closed is False
        assert fence.lost is True
        assert any("latching the fence LOST" in message for message in messages)
        with pytest.raises(PnlScopeFenceLostError):
            async with repo._pass_write_session(fence):
                pytest.fail("a latched fence must refuse every later pass write")
    finally:
        logger.remove(sink_id)
        await connection.close()


async def test_a_lost_fence_refuses_the_sample_chunk_and_writes_nothing(
    repo: SQLAlchemyRepository,
) -> None:
    """The stale-holder insert-into-an-empty-slot hole is closed at the fence.

    Given: a validated sample chunk and a fence that has gone LOST,
    When: the chunk is recorded,
    Then: it raises and the minute stays EMPTY. This is the hole the pooled
        session left open: the successor had retracted the minute, so
        neither the unique-identity conflict nor the optimistic CAS would
        have caught a late insert into the empty slot.
    """
    await _seed(repo, _anchor(_WALLET, _ANCHOR_PUBLIC_ID))
    fence = PnlScopePassLock(None)
    fence.mark_lost()
    with pytest.raises(PnlScopeFenceLostError):
        await repo.record_portfolio_pnl_samples(
            [_incomplete_sample(_M1, "11111111-0000-7000-8000-000000000002")],
            _sample_scope(),
            fence=fence,
        )
    assert await _active_samples(repo) == []


async def test_a_lost_fence_refuses_the_supersede_and_leaves_the_row_intact(
    repo: SQLAlchemyRepository,
) -> None:
    """A dead handle can neither close the standing row nor publish a successor.

    Given: one active sample written under a LIVE fence,
    When: a derived-suffix supersede runs on a fence that has since gone
        LOST,
    Then: it raises and the stored minute keeps exactly one active version.
    """
    await _seed(repo, _anchor(_WALLET, _ANCHOR_PUBLIC_ID))
    original_id = "11111111-0000-7000-8000-000000000003"
    await repo.record_portfolio_pnl_samples(
        [_incomplete_sample(_M1, original_id)],
        _sample_scope(),
        fence=PnlScopePassLock(None),
    )
    fence = PnlScopePassLock(None)
    fence.mark_lost()
    with pytest.raises(PnlScopeFenceLostError):
        await repo.supersede_portfolio_pnl_sample(
            _sample_scope(),
            _incomplete_sample(_M1, "11111111-0000-7000-8000-000000000004"),
            derived_suffix_reconciliation=True,
            expected_public_id=original_id,
            fence=fence,
        )
    rows = await _active_samples(repo)
    assert len(rows) == 1
    assert rows[0].public_id == original_id
    assert rows[0].known_to == KNOWN_TO_MAX


async def test_a_failing_pass_write_rolls_the_fence_connection_back(
    repo: SQLAlchemyRepository,
) -> None:
    """A raising pass write leaves nothing half-written on the fence handle.

    Given: a fence owning a live data-plane connection carrying an uncommitted
        row,
    When: the write block raises,
    Then: the failure propagates, the session is EXPLICITLY rolled back before
        teardown, nothing lands, and the connection is still restored to
        ``AUTOCOMMIT`` without latching the fence LOST.

    The rollback is asserted as a call rather than through durability because
    this suite runs on SQLite, where ``close`` alone already ends the
    transaction and BOTH variants leave the row absent (measured). The
    difference is a PostgreSQL one: a session left mid-transaction fails the
    ``AUTOCOMMIT`` restore, which latches the fence LOST and strands the
    advisory-lock connection idle-in-transaction until the server kills it.
    The call assertion is what makes deleting the rollback fail here instead
    of only in production.
    """
    connection = await repo.engine.connect()
    switches: list[str] = []
    rollbacks: list[str] = []
    original_rollback = AsyncSession.rollback

    async def recording(self: AsyncConnection, **options: str) -> AsyncConnection:
        """Record the requested isolation level without touching the driver."""
        switches.append(str(options["isolation_level"]))
        return self

    async def recording_rollback(self: AsyncSession) -> None:
        """Record the rollback, then perform the real one."""
        rollbacks.append("rollback")
        await original_rollback(self)

    fence = PnlScopePassLock(None, None, connection)
    try:
        with (
            patch.object(AsyncConnection, "execution_options", recording),
            patch.object(AsyncSession, "rollback", recording_rollback),
            pytest.raises(RuntimeError, match="pass write exploded"),
        ):
            async with repo._pass_write_session(fence) as session:
                session.add(
                    _setting(
                        _ROLLED_BACK_KEY,
                        "half-written",
                        "00000000-0000-7000-8000-0000000004ff",
                        _B1,
                    )
                )
                await session.flush()
                raise RuntimeError("pass write exploded")
        assert fence.lost is False
    finally:
        await connection.close()
    assert rollbacks == ["rollback"]
    assert switches == ["READ COMMITTED", "AUTOCOMMIT"]
    assert await _read_value_or_none(repo, _ROLLED_BACK_KEY) is None


async def test_an_abandoned_pass_write_session_never_rolls_back(
    repo: SQLAlchemyRepository,
) -> None:
    """A session abandoned mid-block closes cleanly instead of erroring.

    Given: a pass write session entered on a live fence connection and then
        ABANDONED — its generator closed without the block ever finishing,
        which is what a garbage-collected or hard-cancelled holder leaves
        behind,
    When: the generator is closed,
    Then: the teardown completes without raising, no rollback is issued, the
        connection is restored to ``AUTOCOMMIT``, and the fence is NOT latched
        LOST. Abandonment is NOT a write failure: routing it into the failure
        branch would await a rollback inside a closing generator — which
        Python forbids at that point — and quarantining a perfectly live
        fence would stall the scope for no reason.
    """
    connection = await repo.engine.connect()
    switches: list[str] = []
    rollbacks: list[str] = []
    original_rollback = AsyncSession.rollback

    async def recording(self: AsyncConnection, **options: str) -> AsyncConnection:
        """Record the requested isolation level without touching the driver."""
        switches.append(str(options["isolation_level"]))
        return self

    async def recording_rollback(self: AsyncSession) -> None:
        """Record the rollback, then perform the real one."""
        rollbacks.append("rollback")
        await original_rollback(self)

    fence = PnlScopePassLock(None, None, connection)
    manager = repo._pass_write_session(fence)
    try:
        with (
            patch.object(AsyncConnection, "execution_options", recording),
            patch.object(AsyncSession, "rollback", recording_rollback),
        ):
            session = await manager.__aenter__()
            assert session.bind is connection
            await manager.gen.aclose()
        assert fence.lost is False
        assert connection.closed is False
    finally:
        await connection.close()
    assert rollbacks == []
    assert switches == ["READ COMMITTED", "AUTOCOMMIT"]
