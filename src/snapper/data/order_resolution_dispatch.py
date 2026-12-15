"""Verify the original admission before publishing or sending a live CREATE.

An outbox row can predate durable admission, and an executor frame can outlive
a refusal or an owner reset. Recovery guards protect exposure but never give
permission to retry the original order.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from math import isfinite
from typing import Final

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.types import ExchangeEnum
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.models import OrderResolutionFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.order_locks import lock_orders
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import GuardRepository
from snapper.data.order_resolution_store import begin_guard_transaction
from snapper.data.order_resolution_store import conflicting_disposition
from snapper.data.order_resolution_store import conflicts_with_command
from snapper.data.order_resolution_store import current_creates
from snapper.data.order_resolution_store import has_other_open_guard
from snapper.data.order_resolution_store import scoped_events
from snapper.data.order_resolution_store import send_started
from snapper.data.order_resolution_store import unresolved_send

_VENUE_ACTIVITY: Final = frozenset({"order_accepted", "order_terminal", "fill_observed"})
_REFUSALS: Final = frozenset({"order_rejected", "order_breaker_open", "order_interlock_blocked"})
_PRIOR_DELIVERY: Final = _VENUE_ACTIVITY | _REFUSALS | {"order_submit_unknown"}
_UNRESOLVED_PEER: Final = "another order is unresolved and no covered exit is proven"


class DispatchGuardUnavailableError(Exception):
    """Block and alert without inferring a venue outcome or a definitive refusal."""


class DispatchAlreadyDeliveredError(DispatchGuardUnavailableError):
    """Only delivery bookkeeping or a pending local refusal notice may continue."""

    def __init__(self, kinds: frozenset[str]) -> None:
        """Preserve scoped event kinds for safe replay of a local disposition.

        Args:
            kinds: Matching executor event types under the original order lock.
        """
        self.kinds = kinds
        super().__init__("order already has submit evidence")


class DispatchRejectedError(Exception):
    """Durable evidence already rejected this CREATE, so it must never be retried."""


@contextmanager
def _guard_read() -> Iterator[None]:
    """Keep transient storage failures out of the executor's definitive rejection path."""
    try:
        yield
    except DispatchGuardUnavailableError, DispatchRejectedError:
        raise
    except Exception as exc:
        raise DispatchGuardUnavailableError("dispatch evidence unavailable") from exc


async def _admitted_command(session: AsyncSession, key: GuardKey) -> TradeCommand:
    """Require one current command and its original, untouched admission."""
    if not key.wallet_public_id or key.generation != 0:
        raise DispatchGuardUnavailableError("invalid dispatch identity")
    candidates = await current_creates(session, key)
    if len(candidates) != 1:
        raise DispatchGuardUnavailableError("missing or ambiguous live CREATE")
    command = candidates[0]
    guard = await session.scalar(
        select(OrderResolutionGuard).where(
            OrderResolutionGuard.wallet_public_id == key.wallet_public_id,
            OrderResolutionGuard.exchange == key.exchange,
            OrderResolutionGuard.client_order_id == key.client_order_id,
            OrderResolutionGuard.generation == 0,
            OrderResolutionGuard.instrument == command.instrument,
            OrderResolutionGuard.side == command.side,
            OrderResolutionGuard.quantity == command.quantity,
            OrderResolutionGuard.opened_at == command.created_at,
        )
    )
    if guard is None:
        raise DispatchGuardUnavailableError("missing or mismatched order-resolution guard")
    return command


async def _require_unsent(session: AsyncSession, key: GuardKey, command: TradeCommand) -> None:
    """Check prior delivery and guard state only after the actual request terms agree."""
    await _check_venue_evidence(session, key, command)
    fact = await session.scalar(
        select(OrderResolutionFact.fact).where(
            OrderResolutionFact.wallet_public_id == key.wallet_public_id,
            OrderResolutionFact.exchange == key.exchange,
            OrderResolutionFact.client_order_id == key.client_order_id,
        )
    )
    if fact is not None:
        raise DispatchGuardUnavailableError("order-resolution guard is no longer dispatchable")


async def _check_venue_evidence(
    session: AsyncSession, key: GuardKey, command: TradeCommand
) -> None:
    """Check prior activity even if the command lifecycle or guard sweep is behind."""
    rows = await scoped_events(session, key)
    events = [row for row in rows if row.event_type in _PRIOR_DELIVERY]
    if any(conflicts_with_command(event, command) for event in events):
        raise DispatchGuardUnavailableError("conflicting order identity")
    kinds = frozenset(event.event_type for event in events)
    if command.status not in {"created", "dispatched", "direct_dispatched"} and not (
        command.status == "failed"
        and kinds in ({"order_breaker_open"}, {"order_interlock_blocked"})
    ):
        raise DispatchGuardUnavailableError("inactive live CREATE")
    started = (
        await unresolved_send(session, key)
        if kinds & _REFUSALS
        else await send_started(session, key)
    )
    if conflicting_disposition(events, kinds, started=started, venue_id=command.exchange_order_id):
        raise DispatchGuardUnavailableError("conflicting order disposition")
    if "order_rejected" in kinds:
        raise DispatchRejectedError("live CREATE already rejected")
    if kinds:
        raise DispatchAlreadyDeliveredError(kinds)
    if started:
        raise DispatchGuardUnavailableError("prior wallet send claim requires verification")
    if command.exchange_order_id:
        raise DispatchGuardUnavailableError("order already has an exchange id")


def _wallet_terms(command: TradeCommand) -> WalletOrderTerms:
    """Keep the original reservation material for both stages of dispatch."""
    return command_wallet_terms(
        {
            "instrument": command.instrument,
            "side": command.side,
            "order_type": command.order_type,
            "quantity": command.quantity,
            "price": command.price,
            "leverage": command.leverage,
            "reduce_only": command.reduce_only,
        }
    )


async def require_dispatch_guard(
    repository: GuardRepository, key: GuardKey, instrument: str, side: str, quantity: float
) -> None:
    """Verify an outbox command or queued executor frame under the wallet and order locks.

    Only Kraken has a later wallet claim that can prove an exit. A candidate
    there must at least consume a holding. The final claim checks rounded
    terms, including any added reduce-only constraint, against fresh inventory.

    Args:
        repository: Repository for the execution scope.
        key: Actual wallet, venue and client order identity.
        instrument: Native instrument in the request.
        side: Requested side.
        quantity: Original quantity before venue rounding.
    """
    with _guard_read():
        async with repository.session() as session:
            await begin_guard_transaction(session, repository.dialect_name, key, fence=True)
            command = await _admitted_command(session, key)
            expected = (command.instrument, command.side, command.quantity)
            if not isfinite(quantity) or quantity <= 0 or (instrument, side, quantity) != expected:
                raise DispatchGuardUnavailableError("guard does not cover the requested order")
            await _require_unsent(session, key, command)
            if await has_other_open_guard(session, key, instrument):
                if key.exchange != ExchangeEnum.KRAKEN or _wallet_terms(command).consumes is None:
                    raise DispatchGuardUnavailableError(_UNRESOLVED_PEER)


async def require_wallet_dispatch_guard(
    session: AsyncSession,
    dialect: str,
    key: GuardKey,
    terms: WalletOrderTerms,
    *,
    covered_exit: bool = False,
) -> None:
    """Recheck under the wallet fence, retaining the order lock until the claim commits.

    Args:
        session: The fenced wallet transaction, already holding the account lock.
        dialect: Database dialect for order locking.
        key: Identity of the original live CREATE.
        terms: Wire terms after rounding, also checked by the wallet reservation.
        covered_exit: The claim verified full coverage of these wire terms on
            its fresh snapshot after deducting all other outstanding claims.
    """
    with _guard_read():
        await lock_orders(session, dialect, key.wallet_public_id, [key.client_order_id])
        command = await _admitted_command(session, key)
        admitted = _wallet_terms(command)
        if terms.quantity <= 0 or not admitted.covers(terms):
            raise DispatchGuardUnavailableError("guard does not cover the wire terms")
        await _require_unsent(session, key, command)
        if await has_other_open_guard(session, key, terms.instrument):
            if key.exchange != ExchangeEnum.KRAKEN or not covered_exit or terms.reduces is None:
                raise DispatchGuardUnavailableError(_UNRESOLVED_PEER)
