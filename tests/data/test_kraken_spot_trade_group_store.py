"""Exercise the durable Kraken Spot trade group evidence on SQLite."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest
from pydantic import TypeAdapter
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data.kraken_spot_trade_group_store import load_spot_trade_group_evidence
from snapper.data.kraken_spot_trade_group_store import store_spot_trade_group_evidence
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.models import KrakenSpotTradeGroupEvidence
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeMember

_OBSERVED = datetime(2027, 1, 1, 20, 10, tzinfo=UTC)
_NEXT = _OBSERVED + timedelta(seconds=1)
_TRADE_TIME = Decimal("1798833904.123456")
_PROOF = TypeAdapter(KrakenSpotTradeGroup)


def _group(prefix: str, order_id: str = "venue-order") -> KrakenSpotTradeGroup:
    """Build two fills of equal size whose exact sum is the aggregate."""
    part = KrakenSpotTradeMember(
        trade_id=f"{prefix}-part-a",
        trade_number=1,
        time=_TRADE_TIME,
        volume=Decimal("0.0010"),
        cost=Decimal("2.34567"),
        fee=Decimal("0.00234"),
        margin=Decimal("0"),
        price=Decimal("2345.67"),
        maker=False,
    )
    return KrakenSpotTradeGroup(
        order_id=order_id,
        aggregate_trade_id=f"{prefix}-aggregate",
        pair="XETHZEUR",
        side="sell",
        time=_TRADE_TIME,
        position_id="native-position",
        leverage=0,
        volume=part.volume * 2,
        cost=part.cost * 2,
        fee=part.fee * 2,
        margin=Decimal("0"),
        ledger_ids=(f"{prefix}-ledger-a", f"{prefix}-ledger-b"),
        members=(part, replace(part, trade_id=f"{prefix}-part-b", trade_number=2)),
    )


@pytest.fixture
def scope() -> MarginCashPendingScope:
    """Name one live Spot account and the exact credential that observed it."""
    return MarginCashPendingScope(
        wallet_public_id=str(uuid7()),
        method_config_public_id=str(uuid7()),
        method_config_revision_id=3,
        account_scope="native-kraken-account",
        credential_public_id=str(uuid7()),
        credential_timestamp=_OBSERVED - timedelta(days=1),
    )


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Create the real table in an isolated SQLite file and release all connections.

    Args:
        tmp_path: Scratch directory owned by this test.

    Yields:
        Session with no existing evidence.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'spot-trade-proof.db'}")
    try:
        async with engine.begin() as connection:
            await connection.run_sync(KrakenSpotTradeGroupEvidence.__table__.create)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


async def test_read_requires_scope_refid_and_knowledge_time(
    session: AsyncSession, scope: MarginCashPendingScope
) -> None:
    """Expose evidence only at its observation time to its exact scoped reader.

    Given: Two proofs stored in reverse aggregate order for one exact account and key.
    When: Reading by reference, before the observation, or with another scope.
    Then: The exact visible matches alone are returned, in deterministic order.
    """
    first, second = _group("a"), _group("b")
    async with session.begin():
        await store_spot_trade_group_evidence(
            session, scope, first.order_id, (second, first), _OBSERVED
        )
    both = frozenset((first.aggregate_trade_id, second.aggregate_trade_id))
    earlier = _OBSERVED - timedelta(microseconds=1)
    assert await load_spot_trade_group_evidence(session, scope, both, earlier) == ()
    assert await load_spot_trade_group_evidence(session, scope, both, _OBSERVED) == (first, second)
    wanted = frozenset({second.aggregate_trade_id, *(f"missing-{i}" for i in range(500))})
    assert await load_spot_trade_group_evidence(session, scope, wanted, _NEXT) == (second,)
    for foreign in (
        replace(scope, wallet_public_id=str(uuid7())),
        replace(scope, account_scope="another-kraken-account"),
        replace(scope, credential_public_id=str(uuid7())),
        replace(scope, credential_timestamp=scope.credential_timestamp + timedelta(seconds=1)),
    ):
        assert await load_spot_trade_group_evidence(session, foreign, both, _NEXT) == ()


async def test_empty_batch_and_empty_lookup(
    session: AsyncSession, scope: MarginCashPendingScope
) -> None:
    """Return no proof and make no row for empty inputs.

    Given: A new evidence table.
    When: Storing an empty batch and requesting no IDs or an unknown ID.
    Then: No proof is returned or persisted.
    """
    async with session.begin():
        await store_spot_trade_group_evidence(session, scope, "venue-order", (), _OBSERVED)
    assert await load_spot_trade_group_evidence(session, scope, frozenset(), _NEXT) == ()
    assert await load_spot_trade_group_evidence(session, scope, frozenset({"missing"}), _NEXT) == ()
    assert (await session.scalars(select(KrakenSpotTradeGroupEvidence))).all() == []


async def test_canonical_retry_keeps_first_observation(
    session: AsyncSession, scope: MarginCashPendingScope
) -> None:
    """Keep the original row and observation time across out-of-order retries.

    Given: A persisted proof with the inputs in reverse order.
    When: The exact proof is retried in canonical order at a later time.
    Then: There is one unchanged row, visible from the first observation.
    """
    group = _group("a")
    shuffled = replace(group, members=group.members[::-1], ledger_ids=group.ledger_ids[::-1])
    async with session.begin():
        await store_spot_trade_group_evidence(
            session, scope, group.order_id, (shuffled,), _OBSERVED
        )
    async with session.begin():
        await store_spot_trade_group_evidence(session, scope, group.order_id, (group,), _NEXT)
    rows = (await session.scalars(select(KrakenSpotTradeGroupEvidence))).all()
    assert len(rows) == 1
    assert rows[0].observed_at == _OBSERVED
    assert await load_spot_trade_group_evidence(
        session, scope, frozenset({group.aggregate_trade_id}), _OBSERVED
    ) == (group,)


@pytest.mark.parametrize(
    ("changed", "requested_order"),
    [
        (replace(_group("a"), position_id="changed-position"), "venue-order"),
        (_group("a", "other-order"), "other-order"),
        (_group("b", "other-order"), "venue-order"),
        (
            replace(_group("b", "other-order"), aggregate_trade_id=_group("a").members[0].trade_id),
            "other-order",
        ),
        (
            replace(
                _group("b", "other-order"),
                members=(
                    replace(_group("b").members[0], trade_id=_group("a").aggregate_trade_id),
                    _group("b").members[1],
                ),
            ),
            "other-order",
        ),
        (
            replace(_group("b"), members=(_group("a").members[0], _group("b").members[1])),
            "venue-order",
        ),
        (replace(_group("b"), ledger_ids=(_group("a").ledger_ids[0], "b-ledger-b")), "venue-order"),
        (
            replace(
                _group("b", "other-order"), members=(_group("a").members[0], _group("b").members[1])
            ),
            "other-order",
        ),
        (
            replace(
                _group("b", "other-order"), ledger_ids=(_group("a").ledger_ids[0], "b-ledger-b")
            ),
            "other-order",
        ),
    ],
)
async def test_conflicting_proof_leaves_original_and_rolls_back_batch(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    changed: KrakenSpotTradeGroup,
    requested_order: str,
) -> None:
    """Refuse contradictory proof, wrong orders, and reused member or ledger IDs.

    Given: One persisted proof and a new batch with a clean group followed by a conflict.
    When: The conflict revises the first proof or reuses one of its native IDs.
    Then: The whole new transaction rolls back and the first proof remains readable.
    """
    original = _group("a")
    async with session.begin():
        await store_spot_trade_group_evidence(
            session, scope, original.order_id, (original,), _OBSERVED
        )
    clean = _group("c", requested_order)
    with pytest.raises(ValueError, match="conflicting_consolidated_trade_evidence"):
        async with session.begin():
            await store_spot_trade_group_evidence(
                session, scope, requested_order, (clean, changed), _NEXT
            )
    refs = frozenset(
        {clean.aggregate_trade_id, changed.aggregate_trade_id, original.aggregate_trade_id}
    )
    assert await load_spot_trade_group_evidence(session, scope, refs, _NEXT) == (original,)


async def test_oversized_proof_is_rejected_before_it_is_written(
    session: AsyncSession, scope: MarginCashPendingScope
) -> None:
    """Reject a proof whose serialized representation exceeds the byte bound.

    Given: A typed proof larger than the storage limit.
    When: Storing it through the public entry point.
    Then: The application refuses it and leaves no stored evidence.
    """
    group = replace(_group("a"), position_id="x" * 65536)
    with pytest.raises(ValueError, match="invalid_consolidated_trade_evidence"):
        async with session.begin():
            await store_spot_trade_group_evidence(
                session, scope, group.order_id, (group,), _OBSERVED
            )
    refs = frozenset({group.aggregate_trade_id})
    assert await load_spot_trade_group_evidence(session, scope, refs, _NEXT) == ()


@pytest.mark.parametrize(
    "payload",
    [
        _PROOF.dump_json(_group("b")).decode(),
        _PROOF.dump_json(_group("a", "other-order")).decode(),
        _PROOF.dump_json(replace(_group("a"), position_id="é" * 33000)).decode(),
        _PROOF.dump_json(replace(_group("a"), cost=Decimal("4"))).decode(),
        _PROOF.dump_json(
            replace(
                _group("a"),
                members=(
                    replace(_group("a").members[0], time=_TRADE_TIME + 1),
                    _group("a").members[1],
                ),
            )
        ).decode(),
        "{",
    ],
    ids=("aggregate", "order", "utf8-bytes", "total", "time", "malformed-json"),
)
async def test_inconsistent_persisted_proof_cannot_be_read(
    session: AsyncSession, scope: MarginCashPendingScope, payload: str
) -> None:
    """Fail closed on a malformed or mismatched persisted document.

    Given: A database row injected with conflicting or invalid serialized evidence.
    When: Reading its exact indexed reference.
    Then: The stored value does not become an authenticated group.
    """
    group = _group("a")
    async with session.begin():
        session.add(
            KrakenSpotTradeGroupEvidence(
                wallet_public_id=scope.wallet_public_id,
                account_scope=scope.account_scope,
                credential_public_id=scope.credential_public_id,
                credential_timestamp=scope.credential_timestamp,
                aggregate_refid=group.aggregate_trade_id,
                order_id=group.order_id,
                observed_at=_OBSERVED,
                proof_json=payload,
            )
        )
    with pytest.raises(ValueError):
        await load_spot_trade_group_evidence(
            session, scope, frozenset({group.aggregate_trade_id}), _OBSERVED
        )
