"""Verify the store of an assistant's proposals on SQLite and PostgreSQL.

The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch database at the
current migration head. Every test has its own user and removes its rows.
"""

import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import update
from sqlalchemy.engine import make_url

from snapper.core.order_proposal import MAX_WAITING_PROPOSALS
from snapper.core.order_proposal import NewProposal
from snapper.core.order_proposal import ProposalRefusedError
from snapper.core.order_proposal import ProposedOrder
from snapper.core.order_proposal import Proposer
from snapper.data.models import OrderProposal
from snapper.data.order_proposal_store import list_proposals
from snapper.data.order_proposal_store import reject_proposal
from snapper.data.order_proposal_store import store_proposal
from snapper.data.order_proposal_store import withdraw_proposal
from snapper.data.repository import SQLAlchemyRepository

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)


@dataclass(frozen=True, slots=True)
class _Desk:
    """A database, and a proposal by an assistant that only this test uses."""

    repository: SQLAlchemyRepository
    new: NewProposal

    async def propose(self, new: NewProposal | None = None) -> str:
        """Store a proposal in its own transaction and return its public ID."""
        async with self.repository.session() as session:
            fresh = replace(self.new, idempotency_key=str(uuid7()))
            row = await store_proposal(session, new or fresh)
            public_id = row.public_id
            await session.commit()
        return public_id

    def another(self, **changes: str) -> NewProposal:
        """Return the usual proposal under a new key, with some terms changed."""
        return replace(self.new, idempotency_key=str(uuid7()), **changes)

    async def statuses(self, whose: Proposer | str | None = None) -> dict[str, str]:
        """Return the status of every proposal, the newest first."""
        async with self.repository.session() as session:
            rows = await list_proposals(session, whose or self.new.proposer)
            found = {row.public_id: row.status for row in rows}
            await session.commit()
        return found

    async def withdraw(self, public_id: str, proposer: Proposer) -> bool:
        """Withdraw in its own transaction."""
        async with self.repository.session() as session:
            is_done = await withdraw_proposal(session, public_id, proposer)
            await session.commit()
        return is_done

    async def reject(self, public_id: str, owner: str) -> bool:
        """Reject in its own transaction."""
        async with self.repository.session() as session:
            is_done = await reject_proposal(session, public_id, owner)
            await session.commit()
        return is_done


@pytest.fixture(params=["sqlite", _POSTGRESQL])
async def desk(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[_Desk]:
    """Provide an empty SQLite file, or the PostgreSQL scratch database."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{(tmp_path / 'proposals.db').as_posix()}"
    else:
        parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        url = parsed.render_as_string(hide_password=False)
    repository = SQLAlchemyRepository(url)
    if request.param == "sqlite":
        await repository.create_all()
    user, wallet = str(uuid7()), str(uuid7())
    order = ProposedOrder(
        wallet_public_id=wallet,
        exchange="paper",
        instrument="BTC-EUR",
        instrument_public_id=str(uuid7()),
        mode="paper",
        side="buy",
        order_type="limit",
        quantity=0.001,
        price=79000.5,
        leverage=2,
        post_only=True,
    )
    new = NewProposal(
        order=order,
        proposer=Proposer(user, "assistant"),
        owner_user_public_id=user,
        idempotency_key="first",
        reason=" The trend has turned. ",
        reference_price=80000.0,
        reference_price_at=datetime(2026, 12, 24, 15, 20, tzinfo=UTC),
        valid_for=timedelta(minutes=10),
    )
    try:
        yield _Desk(repository, new)
    finally:
        async with repository.session() as session:
            await session.execute(
                delete(OrderProposal).where(OrderProposal.wallet_public_id == wallet)
            )
            await session.commit()
        await repository.engine.dispose()


async def test_a_proposal_is_stored_as_proposed(desk: _Desk) -> None:
    """The owner sees exactly what the assistant asked for.

    Given: A proposal for a limit order.
    When: It is stored and read back by its owner.
    Then: Every term is the same, it waits, and it ends after its ten minutes.
    """
    public_id = await desk.propose()
    async with desk.repository.session() as session:
        (row,) = await list_proposals(session, desk.new.owner_user_public_id, only_waiting=True)
    order = desk.new.order
    assert {name: getattr(row, name) for name in ProposedOrder.__slots__} == {
        name: getattr(order, name) for name in ProposedOrder.__slots__
    }
    assert (row.public_id, row.status, row.reason) == (
        public_id,
        "waiting",
        "The trend has turned.",
    )
    assert row.expires_at - row.created_at == timedelta(minutes=10)
    assert row.reference_price_at == desk.new.reference_price_at


@pytest.mark.parametrize("reason", ["  ", "x" * 501])
async def test_a_proposal_needs_a_short_reason(desk: _Desk, reason: str) -> None:
    """The owner decides by the reason, so there must be one that fits the page.

    Given: A proposal without a reason, or with a very long one.
    When: The assistant wants to store it.
    Then: It is refused.
    """
    with pytest.raises(ProposalRefusedError, match="proposal_reason_invalid"):
        await desk.propose(replace(desk.new, reason=reason))


async def test_an_assistant_cannot_flood_the_list(desk: _Desk) -> None:
    """Only a few proposals of one assistant wait at once, also if it sends them together.

    Given: An assistant that sends two proposals more than allowed, all at once.
    When: They are stored, and then one is withdrawn.
    Then: The two are refused. Another assistant isn't affected, and there is room again
        after the withdrawal.
    """
    sent = [desk.propose() for _ in range(MAX_WAITING_PROPOSALS + 2)]
    results = await asyncio.gather(*sent, return_exceptions=True)
    refused = [item for item in results if isinstance(item, ProposalRefusedError)]
    stored = [item for item in results if isinstance(item, str)]
    assert [item.code for item in refused] == ["too_many_waiting_proposals"] * 2
    assert len(stored) == MAX_WAITING_PROPOSALS

    other = replace(desk.new, proposer=replace(desk.new.proposer, client_id="another"))
    await desk.propose(other)
    assert await desk.withdraw(stored[0], desk.new.proposer)
    await desk.propose()


async def test_a_change_is_a_new_proposal(desk: _Desk) -> None:
    """The old proposal is taken back in the same step in which the new one is stored.

    Given: A waiting proposal.
    When: Another one replaces it, and then a third one names the same old proposal.
    Then: The old one is withdrawn, and the third is refused and not stored.
    """
    old = await desk.propose()
    new = await desk.propose(desk.another(replaces=old))
    with pytest.raises(ProposalRefusedError, match="proposal_not_waiting"):
        await desk.propose(desk.another(replaces=old))
    assert await desk.statuses() == {new: "waiting", old: "withdrawn"}


async def test_a_repeated_call_gets_the_same_proposal(desk: _Desk) -> None:
    """A lost answer must not show the owner two orders.

    Given: A proposal that is sent three times at once, and again after it was withdrawn.
    When: The same key then comes with another reason, from another assistant, or empty.
    Then: Every repeat names the one proposal. The other reason and the empty key are refused,
        and the other assistant gets a proposal of its own.
    """
    first, *others = await asyncio.gather(*(desk.propose(desk.new) for _ in range(3)))
    assert await desk.withdraw(first, desk.new.proposer)

    assert {*others, await desk.propose(desk.new)} == {first}
    assert await desk.statuses() == {first: "withdrawn"}
    with pytest.raises(ProposalRefusedError, match="proposal_key_reused"):
        await desk.propose(replace(desk.new, reason="Another one."))
    for key in (" ", "k" * 129):
        with pytest.raises(ProposalRefusedError, match="proposal_key_invalid"):
            await desk.propose(replace(desk.new, idempotency_key=key))
    another = replace(desk.new.proposer, client_id="another")
    assert await desk.propose(replace(desk.new, proposer=another)) != first


async def test_only_the_right_side_decides_and_only_once(desk: _Desk) -> None:
    """An assistant withdraws only its own, and only the owner rejects.

    Given: Two waiting proposals.
    When: Strangers and the right ones withdraw and reject, some of them twice.
    Then: Only the first try of the right one counts.
    """
    first, second = await desk.propose(), await desk.propose()
    proposer, owner = desk.new.proposer, desk.new.owner_user_public_id
    stranger = str(uuid7())
    assert not await desk.withdraw(first, replace(proposer, client_id="another"))
    assert not await desk.withdraw(first, replace(proposer, user_public_id=stranger))
    assert not await desk.reject(second, stranger)
    assert await desk.withdraw(first, proposer)
    assert not await desk.withdraw(first, proposer)
    assert not await desk.reject(first, owner)
    assert await desk.reject(second, owner)
    assert await desk.statuses(owner) == {second: "rejected", first: "withdrawn"}
    assert await desk.statuses(stranger) == {}


async def test_nobody_decides_an_old_proposal(desk: _Desk) -> None:
    """A proposal whose time is over ends by itself, whoever looks first.

    Given: A proposal that ended a moment ago, although its row still says that it waits.
    When: The assistant withdraws it, the owner rejects it, and the list is read.
    Then: Nobody can decide it any more, and it is expired.
    """
    public_id = await desk.propose()
    ended_at = datetime.now(UTC) - timedelta(hours=1)
    async with desk.repository.session() as session:
        await session.execute(
            update(OrderProposal)
            .where(OrderProposal.public_id == public_id)
            .values(created_at=ended_at - timedelta(minutes=1), expires_at=ended_at)
        )
        await session.commit()
    assert not await desk.withdraw(public_id, desk.new.proposer)
    assert not await desk.reject(public_id, desk.new.owner_user_public_id)
    assert await desk.statuses() == {public_id: "expired"}


async def test_postgresql_counts_one_assistant_at_a_time(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On PostgreSQL a lock per assistant comes first, and the time is the database's.

    Given: A session that says it speaks to PostgreSQL.
    When: A proposal is stored, and then withdrawn.
    Then: The lock of its assistant is taken before anything else, and the row has the time
        of the database. The withdrawal needs no lock.
    """
    now = datetime(2026, 12, 24, 15, 30, tzinfo=UTC)
    answers = iter([None, now, 0])
    statements: list[str] = []

    async def execute(statement: object, *_: object) -> object:
        """Note the statement, and answer as PostgreSQL would."""
        statements.append(str(statement))
        return MagicMock(scalar_one=MagicMock(return_value=next(answers)))

    monkeypatch.setattr("snapper.data.order_proposal_store._decide", AsyncMock(return_value=0))
    empty_scalars = AsyncMock(return_value=MagicMock(all=MagicMock(return_value=[])))
    session = MagicMock(
        execute=execute,
        flush=AsyncMock(),
        scalar=AsyncMock(return_value=None),
        scalars=empty_scalars,
    )
    session.get_bind.return_value.dialect.name = "postgresql"
    row = await store_proposal(session, desk.new)
    answers = iter([now])
    await withdraw_proposal(session, row.public_id, desk.new.proposer)
    assert len(statements) == 4
    assert "pg_advisory_xact_lock" in statements[0]
    assert "clock_timestamp" in statements[1]
    assert row.created_at == now


async def test_withdraw_non_uuid_identifier_returns_false(desk: _Desk) -> None:
    """Reject non-UUID proposal identifiers without querying PostgreSQL UUID columns.

    Given: A waiting proposal in the store.
    When: The assistant attempts to withdraw a non-UUID identifier.
    Then: withdraw_proposal returns False and leaves the waiting proposal untouched.
    """
    public_id = await desk.propose()
    assert not await desk.withdraw("not-a-uuid", desk.new.proposer)
    assert await desk.statuses() == {public_id: "waiting"}
