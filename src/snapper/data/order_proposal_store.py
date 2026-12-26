"""Store the orders that an assistant proposes, and what became of them.

Every function works in the transaction of its caller, who commits. Each one first ends the
proposals whose time is over, so nobody has to run a clean-up and an old one can't be decided.
A decision changes the row only while it still waits. So of two decisions at once, the
second one finds nothing to change.
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from unicodedata import category
from uuid import UUID
from uuid import uuid7

from sqlalchemy import CursorResult
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from snapper.core.order_proposal import MAX_KEY_LENGTH
from snapper.core.order_proposal import MAX_REASON_LENGTH
from snapper.core.order_proposal import MAX_WAITING_PROPOSALS
from snapper.core.order_proposal import NewProposal
from snapper.core.order_proposal import ProposalRefusedError
from snapper.core.order_proposal import ProposalStatus
from snapper.core.order_proposal import ProposalWish
from snapper.core.order_proposal import ProposedOrder
from snapper.core.order_proposal import Proposer
from snapper.data.models import ExecutionPlan
from snapper.data.models import OrderProposal
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision

CONFIRMATION_LEASE: Final[timedelta] = timedelta(minutes=2)
"""How long a confirmation may take before another one can start. The order has to be made or
given up well before."""
_LISTED: Final[int] = 50
"""How many proposals a list shows."""


@dataclass(frozen=True, slots=True)
class Outcome:
    """What came of a confirmation: a plan with its order, a refusal, or nothing yet."""

    plan_public_id: str | None = None
    refusal_code: str | None = None


def _plain(reason: str) -> str:
    """Keep the words of a reason and drop line breaks, control and format characters.

    The owner reads this foreign text beside the terms of the order, so it must not be able
    to move or hide them.
    """
    kept = "".join(" " if category(sign) in {"Cc", "Cf", "Zl", "Zp"} else sign for sign in reason)
    return " ".join(kept.split())


def _is_id(public_id: str) -> bool:
    """Tell whether the text can be an ID. PostgreSQL fails on a query with any other text."""
    try:
        UUID(public_id)
    except ValueError:
        return False
    return True


async def _clock(session: AsyncSession) -> datetime:
    """Return the time of the database on PostgreSQL, and of this host on SQLite."""
    if session.get_bind().dialect.name == "postgresql":
        now: datetime = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        return now
    return datetime.now(UTC)


async def _begin(session: AsyncSession, whose: Proposer | str) -> datetime:
    """Finish what is over among the proposals of one assistant or one owner.

    Args:
        session: Transaction of the caller.
        whose: The caller. Rows of others stay untouched and unlocked.

    Returns:
        The current time.
    """
    now = await _clock(session)
    await _settle_abandoned(session, _belongs_to(whose), now)
    which = _belongs_to(whose) & (OrderProposal.expires_at <= now)
    await _decide(session, which, "expired", now)
    return now


async def _take_turn(session: AsyncSession, proposer: Proposer) -> None:
    """Store the proposals of one assistant one after the other.

    Otherwise two at once would not count each other on PostgreSQL. SQLite has only one
    writer anyway.
    """
    if session.get_bind().dialect.name == "postgresql":
        await session.execute(
            text("SELECT pg_advisory_xact_lock(hashtext('order_proposals'), hashtext(:who))"),
            {"who": f"{proposer.user_public_id} {proposer.client_id}"},
        )


async def _settle_abandoned(
    session: AsyncSession, whose: ColumnElement[bool], now: datetime
) -> None:
    """Finish the confirmations that a crash, a timeout or an error left open.

    By now nothing of them can still be running, so what is stored is the whole truth.
    """
    abandoned = await session.scalars(
        select(OrderProposal)
        .where(
            whose,
            OrderProposal.status == "confirming",
            OrderProposal.claimed_at <= now - CONFIRMATION_LEASE,
        )
        .execution_options(populate_existing=True)
    )
    for row in abandoned.all():
        await settle_claim(session, row, await find_outcome(session, row))


async def _decide(
    session: AsyncSession,
    which: ColumnElement[bool],
    status: ProposalStatus,
    now: datetime,
    decided_by: str | None = None,
) -> int:
    """Give the waiting proposals of a condition their outcome, and count them."""
    result = await session.execute(
        update(OrderProposal)
        .where(OrderProposal.status == "waiting", which)
        .values(status=status, decided_at=now, decided_by_user_public_id=decided_by)
        .execution_options(synchronize_session=False)
    )
    assert isinstance(result, CursorResult)
    return result.rowcount


def _is_from(proposer: Proposer) -> ColumnElement[bool]:
    """Match the proposals of one login."""
    return (OrderProposal.proposed_by_user_public_id == proposer.user_public_id) & (
        OrderProposal.client_id == proposer.client_id
    )


async def find_repeated(
    session: AsyncSession, proposer: Proposer, key: str, wish: ProposalWish
) -> OrderProposal | None:
    """Find what an earlier call with this key has stored, whatever became of it since.

    Args:
        session: Transaction of the caller.
        proposer: The assistant.
        key: Its idempotency key.
        wish: What the assistant asks for now.

    Returns:
        The stored proposal, or None when the key is new.

    Raises:
        ProposalRefusedError: The key belongs to a different wish.
    """
    await _begin(session, proposer)
    return await _with_key(session, proposer, key, wish)


async def _with_key(
    session: AsyncSession, proposer: Proposer, key: str, wish: ProposalWish
) -> OrderProposal | None:
    """Read the proposal of a key, and refuse the key when it belongs to a different wish."""
    statement = select(OrderProposal).where(
        _is_from(proposer), OrderProposal.idempotency_key == key
    )
    row = await session.scalar(statement.execution_options(populate_existing=True))
    if row is None:
        return None
    stored = ProposalWish(
        order=ProposedOrder(**{name: getattr(row, name) for name in ProposedOrder.__slots__}),
        reason=row.reason,
        replaces=row.replaces_public_id,
    )
    if stored != replace(wish, reason=_plain(wish.reason)):
        raise ProposalRefusedError("proposal_key_reused")
    return row


def _belongs_to(whose: Proposer | str) -> ColumnElement[bool]:
    """Match the proposals of an assistant, or those that an owner decides."""
    if isinstance(whose, Proposer):
        return _is_from(whose)
    return OrderProposal.owner_user_public_id == whose


async def store_proposal(session: AsyncSession, new: NewProposal) -> OrderProposal:
    """Store a proposal, which then waits for its owner.

    Args:
        session: Transaction of the caller, who rolls it back after an error.
        new: The proposal.

    Returns:
        The stored row. A repeated call gets the row of the first one, also a decided one.

    Raises:
        ProposalRefusedError: The key or the reason is empty or too long, the key belongs to
            a different proposal, the proposal to replace doesn't
            wait any more, or too many wait already.
    """
    reason = _plain(new.reason)
    if not reason or len(reason) > MAX_REASON_LENGTH:
        raise ProposalRefusedError("proposal_reason_invalid")
    if not new.idempotency_key.strip() or len(new.idempotency_key) > MAX_KEY_LENGTH:
        raise ProposalRefusedError("proposal_key_invalid")
    await _take_turn(session, new.proposer)
    now = await _begin(session, new.proposer)
    wish = ProposalWish(order=new.order, reason=reason, replaces=new.replaces)
    repeated = await _with_key(session, new.proposer, new.idempotency_key, wish)
    if repeated is not None:
        return repeated
    if new.replaces is not None and not await _withdraw(session, new.replaces, new.proposer, now):
        raise ProposalRefusedError("proposal_not_waiting")
    waiting = select(func.count()).where(_is_from(new.proposer), OrderProposal.status == "waiting")
    if (await session.execute(waiting)).scalar_one() >= MAX_WAITING_PROPOSALS:
        raise ProposalRefusedError("too_many_waiting_proposals")
    row = OrderProposal(
        **asdict(new.order),
        public_id=str(uuid7()),
        proposed_by_user_public_id=new.proposer.user_public_id,
        client_id=new.proposer.client_id,
        idempotency_key=new.idempotency_key,
        owner_user_public_id=new.owner_user_public_id,
        reason=reason,
        reference_price=new.reference_price,
        reference_price_at=new.reference_price_at,
        replaces_public_id=new.replaces,
        status="waiting",
        created_at=now,
        expires_at=now + new.valid_for,
    )
    session.add(row)
    await session.flush()
    return row


async def _withdraw(
    session: AsyncSession, public_id: str, proposer: Proposer, now: datetime
) -> bool:
    """Withdraw a waiting proposal of this assistant and report whether there was one."""
    if not _is_id(public_id):
        return False
    which = (OrderProposal.public_id == public_id) & _is_from(proposer)
    return await _decide(session, which, "withdrawn", now, proposer.user_public_id) == 1


async def withdraw_proposal(session: AsyncSession, public_id: str, proposer: Proposer) -> bool:
    """Let an assistant take back its own proposal.

    Args:
        session: Transaction of the caller.
        public_id: The proposal.
        proposer: The assistant. Proposals of others stay as they are.

    Returns:
        Whether it still waited and is withdrawn now.
    """
    return await _withdraw(session, public_id, proposer, await _begin(session, proposer))


async def reject_proposal(session: AsyncSession, public_id: str, owner_public_id: str) -> bool:
    """Let the owner say no.

    Args:
        session: Transaction of the caller.
        public_id: The proposal.
        owner_public_id: The user who decides. Only the owner of the proposal can.

    Returns:
        Whether it still waited and is rejected now.
    """
    now = await _begin(session, owner_public_id)
    which = (OrderProposal.public_id == public_id) & _belongs_to(owner_public_id)
    return await _decide(session, which, "rejected", now, owner_public_id) == 1


async def claim_proposal(
    session: AsyncSession, public_id: str, owner_public_id: str
) -> OrderProposal | None:
    """Reserve a waiting proposal for the confirmation of its owner.

    Until it is settled or :data:`CONFIRMATION_LEASE` is over, nobody else can confirm,
    reject, withdraw or replace it, and it doesn't expire.

    Args:
        session: Transaction of the caller, who commits before the order is made.
        public_id: The proposal.
        owner_public_id: The user who confirms.

    Returns:
        The reserved proposal, or None when it doesn't wait for this user.
    """
    await _begin(session, owner_public_id)
    now = await _clock(session)
    which = (OrderProposal.public_id == public_id) & _belongs_to(owner_public_id)
    return await session.scalar(
        update(OrderProposal)
        .where(OrderProposal.status == "waiting", which)
        .values(status="confirming", claimed_at=now)
        .returning(OrderProposal)
        .execution_options(synchronize_session=False, populate_existing=True)
    )


def _same_optional_decimal(left: float | None, right: float | None) -> bool:
    """Compare two optional persisted prices numerically without float formatting drift."""
    if left is None or right is None:
        return left is None and right is None
    return Decimal(str(left)) == Decimal(str(right))


def _matches_venue(
    plan: ExecutionPlan,
    command: TradeCommand,
    params: Mapping[str, object],
    claimed: OrderProposal,
) -> bool:
    """Match effective execution venue, honoring paper-mode ``source_exchange`` remapping."""
    expected_exec = "paper" if claimed.mode == "paper" else claimed.exchange
    if plan.exchange != expected_exec or command.exchange != expected_exec:
        return False
    source_exchange = params.get("source_exchange")
    expected_source = claimed.exchange if expected_exec != claimed.exchange else None
    return source_exchange == expected_source


def _matches_price(
    params: Mapping[str, object], command: TradeCommand, claimed: OrderProposal
) -> bool:
    """Match order price, accepting paper market reference prices stamped by create_order."""
    if command.exchange == "paper" and claimed.order_type == "market" and claimed.price is None:
        if command.price is None:
            return True
        ref_price = params.get("reference_price")
        return (
            command.price > 0
            and "price" not in params
            and isinstance(ref_price, (int, float))
            and not isinstance(ref_price, bool)
            and Decimal(str(ref_price)) == Decimal(str(command.price))
        )
    return _same_optional_decimal(command.price, claimed.price)


def _matches_proposed_order(
    plan: ExecutionPlan, command: TradeCommand, claimed: OrderProposal
) -> bool:
    """Return True when the persisted plan and create command match the claimed proposal."""
    params: Mapping[str, object] = plan.params if isinstance(plan.params, Mapping) else {}
    qty = Decimal(str(claimed.quantity))
    return (
        _matches_venue(plan, command, params, claimed)
        and plan.mode == claimed.mode
        and command.mode == claimed.mode
        and plan.instrument_public_id == claimed.instrument_public_id
        and command.instrument == claimed.instrument
        and plan.side == claimed.side
        and command.side == claimed.side
        and command.order_type == claimed.order_type
        and Decimal(str(command.quantity)) == qty
        and Decimal(str(plan.total_quantity)) == qty
        and _matches_price(params, command, claimed)
        and _same_optional_decimal(command.stop_price, claimed.stop_price)
        and command.leverage == claimed.leverage
        and command.reduce_only == claimed.reduce_only
        and command.post_only == claimed.post_only
    )


async def find_outcome(session: AsyncSession, claimed: OrderProposal) -> Outcome:
    """Look up whether the order of a proposal exists.

    The plan carries the ID of its proposal as idempotency key. Only a matching create
    command makes it this proposal's order, because the plan is stored before the command
    and a collided key may belong to a different order.

    Args:
        session: Transaction of the caller.
        claimed: The reserved proposal.

    Returns:
        The plan when the owner's matching order exists. A refusal when the key is used up
        without a matching order. Nothing when there is no plan, so the owner can try again.
    """
    plan = await session.scalar(
        select(ExecutionPlan).where(
            ExecutionPlan.idempotency_key == claimed.public_id,
            where_current_revision(ExecutionPlan.known_to),
        )
    )
    if plan is None:
        return Outcome()
    command = await session.scalar(
        select(TradeCommand)
        .where(
            TradeCommand.plan_public_id == plan.public_id,
            TradeCommand.command_type == "create",
            TradeCommand.user_public_id == claimed.owner_user_public_id,
            TradeCommand.wallet_public_id == claimed.wallet_public_id,
        )
        .order_by(TradeCommand.id.asc())
        .limit(1)
    )
    if command is None or not _matches_proposed_order(plan, command, claimed):
        return Outcome(refusal_code="order_not_made")
    return Outcome(plan_public_id=plan.public_id)


async def settle_claim(
    session: AsyncSession, claimed: OrderProposal, outcome: Outcome
) -> OrderProposal:
    """Store what came of a confirmation. After an empty outcome the proposal waits again.

    Args:
        session: Transaction of the caller.
        claimed: What :func:`claim_proposal` returned.
        outcome: The order that was made, or why none was made.

    Returns:
        The proposal as it is now. If the lease ran out, that is what somebody else stored.
    """
    is_made = outcome.plan_public_id is not None
    is_over = is_made or outcome.refusal_code is not None
    status: ProposalStatus = "confirmed" if is_made else "refused" if is_over else "waiting"
    await session.execute(
        update(OrderProposal)
        .where(
            OrderProposal.status == "confirming",
            OrderProposal.public_id == claimed.public_id,
            OrderProposal.claimed_at == claimed.claimed_at,
        )
        .values(
            status=status,
            plan_public_id=outcome.plan_public_id,
            refusal_code=outcome.refusal_code,
            decided_at=await _clock(session) if is_over else None,
            decided_by_user_public_id=claimed.owner_user_public_id if is_over else None,
        )
        .execution_options(synchronize_session=False)
    )
    fresh = select(OrderProposal).where(OrderProposal.public_id == claimed.public_id)
    return (await session.scalars(fresh.execution_options(populate_existing=True))).one()


async def list_proposals(
    session: AsyncSession, whose: Proposer | str, *, only_waiting: bool = False
) -> Sequence[OrderProposal]:
    """List proposals: first those that are still open, then the newest.

    Args:
        session: Transaction of the caller.
        whose: An assistant for its own proposals, or the public ID of the owner who decides.
        only_waiting: Leave out the decided ones.

    Returns:
        At most 50 proposals.
    """
    await _begin(session, whose)
    statement = select(OrderProposal).where(_belongs_to(whose))
    if only_waiting:
        statement = statement.where(OrderProposal.status == "waiting")
    is_open = OrderProposal.status.in_(("waiting", "confirming"))
    ordered = statement.order_by(
        is_open.desc(), OrderProposal.created_at.desc(), OrderProposal.public_id.desc()
    )
    fresh = ordered.limit(_LISTED).execution_options(populate_existing=True)
    return (await session.scalars(fresh)).all()
