"""Read the wallet inventory and all outstanding claims inside one fenced transaction."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation

from loguru import logger
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement

from snapper.core.live_margin_residual import BelowMinMarginClosePin
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.strategy_order_cap import CloseInventoryOwner
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository_types import TradeCommandInsertRow

_SNAPSHOT_MAX_AGE = timedelta(seconds=90)
OPERATOR_RELEASE_FACT = "operator_release"


def is_operator_release_fact(
    fact: type[LiveWalletReservationFact],
) -> ColumnElement[bool]:
    """Match an operator release on either an open or never-accepted reservation."""
    return or_(
        and_(
            fact.fact == "closed",
            fact.detail["basis"].as_string() == "operator",
        ),
        fact.fact == OPERATOR_RELEASE_FACT,
    )


def wallet_limit_price(order_type: str, price: float | Decimal | None) -> Decimal | None:
    """Keep the price of a limit order only, as the exact value the executor sends.

    Args:
        order_type: Wire order type.
        price: Price of the command or request, when it has one.

    Returns:
        The limit price, or None for every other order type.
    """
    if order_type != "limit":
        return None
    return wallet_decimal(None if price is None else float(price))


def command_wallet_terms(row: TradeCommandInsertRow) -> WalletOrderTerms:
    """Derive the same executable terms for both reservation and exit proof.

    Args:
        row: Live command in the wallet transaction.

    Returns:
        The wallet terms the reservation must match exactly.
    """
    return WalletOrderTerms(
        row["instrument"],
        row["side"],
        row["order_type"],
        wallet_decimal(float(row["quantity"])),
        wallet_limit_price(row["order_type"], row.get("price")),
        row.get("leverage"),
        bool(row.get("reduce_only")),
        bool(row.get("post_only")),
    )


@dataclass(frozen=True)
class WalletInventory:
    """Read-only view of claims and holdings for one live Kraken wallet."""

    session: AsyncSession
    wallet_id: str

    async def reservations(self) -> dict[str, WalletReservation]:
        """Load every reservation that is not closed.

        Returns:
            Counted reservations keyed by client order ID.
        """
        rows = await self.session.scalars(
            select(LiveWalletReservation).where(
                LiveWalletReservation.wallet_id == self.wallet_id,
                ~exists().where(
                    LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
                    LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
                    LiveWalletReservationFact.fact == "closed",
                ),
            )
        )
        return await self._decode_reservations(rows.all())

    async def reservations_by_client(
        self, client_ids: Sequence[str]
    ) -> dict[str, WalletReservation]:
        """Load the selected reservations, including those with a close fact.

        Args:
            client_ids: Client order identities within this wallet.

        Returns:
            Reservations keyed by client ID with any verified sale owner restored.
        """
        if not client_ids:
            return {}
        rows = await self.session.scalars(
            select(LiveWalletReservation).where(
                LiveWalletReservation.wallet_id == self.wallet_id,
                LiveWalletReservation.client_id.in_(client_ids),
            )
        )
        return await self._decode_reservations(rows.all())

    async def nth_last_reading_at(self, count: int) -> datetime | None:
        """Tell when the account was read successfully, a number of good readings ago.

        Args:
            count: Number of good readings to go back, with 1 for the newest.

        Returns:
            Start of that reading, or None when there are fewer good ones.
        """
        observed_at: datetime | None = await self.session.scalar(
            select(LiveWalletObservation.observed_at)
            .where(
                LiveWalletObservation.wallet_id == self.wallet_id,
                LiveWalletObservation.account_id.is_not(None),
            )
            .order_by(LiveWalletObservation.id.desc())
            .offset(count - 1)
            .limit(1)
        )
        return observed_at

    async def never_accepted_since(self, since: datetime) -> dict[str, WalletReservation]:
        """Load reservations that closed because Kraken had no such order, and still has no report.

        Kraken may show such an order late. An order that has filled or ended by
        then is in no open set, so only a lookup by its client ID finds it.

        Args:
            since: Earliest close to include.

        Returns:
            Closed reservations without a terminal report, keyed by client order ID.
        """
        released = aliased(LiveWalletReservationFact)
        closed = await self.session.scalars(
            select(LiveWalletReservationFact.client_id).where(
                LiveWalletReservationFact.wallet_id == self.wallet_id,
                LiveWalletReservationFact.fact == "closed",
                LiveWalletReservationFact.recorded_at >= since,
                LiveWalletReservationFact.detail["basis"].as_string() == "never_accepted",
                ~exists().where(
                    released.wallet_id == LiveWalletReservationFact.wallet_id,
                    released.client_id == LiveWalletReservationFact.client_id,
                    released.fact == OPERATOR_RELEASE_FACT,
                ),
            )
        )
        reservations = await self.reservations_by_client(closed.all())
        return {
            client_id: item for client_id, item in reservations.items() if item.terminal is None
        }

    async def releasable_late_unusable(self, client_id: str) -> WalletReservation | None:
        """Load a never-accepted reservation whose late unusable report awaits operator release.

        Returns:
            The reservation only when it closed as ``never_accepted``, later
            received an ``unusable_report``, and has neither a usable
            ``terminal`` fact nor a prior ``operator_release`` fact.
        """
        facts = {
            fact.fact: fact
            for fact in await self.session.scalars(
                select(LiveWalletReservationFact).where(
                    LiveWalletReservationFact.wallet_id == self.wallet_id,
                    LiveWalletReservationFact.client_id == client_id,
                )
            )
        }
        closed = facts.get("closed")
        if (
            closed is None
            or (closed.detail or {}).get("basis") != "never_accepted"
            or "unusable_report" not in facts
            or "terminal" in facts
            or OPERATOR_RELEASE_FACT in facts
        ):
            return None
        return (await self.reservations_by_client([client_id])).get(client_id)

    async def _decode_reservations(
        self, rows: Sequence[LiveWalletReservation]
    ) -> dict[str, WalletReservation]:
        """Load each selected reservation's facts and reconstruct its state."""
        reserved = {row.client_id: row for row in rows}
        facts: dict[str, dict[str, LiveWalletReservationFact]] = {key: {} for key in reserved}
        for fact in await self.session.scalars(
            select(LiveWalletReservationFact).where(
                LiveWalletReservationFact.wallet_id == self.wallet_id,
                LiveWalletReservationFact.client_id.in_(reserved),
            )
        ):
            facts[fact.client_id][fact.fact] = fact
        return {key: _reservation(row, facts[key]) for key, row in reserved.items()}

    async def last_snapshot(self) -> WalletSnapshot | None:
        """Read the most recent attempt to observe the account.

        Returns:
            The snapshot, or None when there is none or the last attempt failed.
        """
        row = await self.session.scalar(
            select(LiveWalletObservation)
            .where(LiveWalletObservation.wallet_id == self.wallet_id)
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        if row is None or row.account_id is None or row.evidence is None:
            return None
        return WalletSnapshot.from_document(
            row.observed_at, row.account_id, row.evidence, spent=row.spent
        )

    async def fresh_snapshot(self) -> WalletSnapshot:
        """Require the last attempt to be complete and recent.

        Returns:
            The snapshot a command writer may rely on.
        """
        snapshot = await self.last_snapshot()
        if snapshot is None:
            raise ValueError("The last wallet snapshot is missing or failed")
        if not timedelta(0) <= datetime.now(UTC) - snapshot.requested_at <= _SNAPSHOT_MAX_AGE:
            raise ValueError("Wallet snapshot is stale")
        return snapshot


def _close_inventory_owner(row: LiveWalletReservation) -> CloseInventoryOwner | None:
    """Keep earlier and unattributed reservations distinct from corrupt ownership evidence."""
    if "close_inventory_strategy_public_id" in row.intent:
        strategy_id = row.intent["close_inventory_strategy_public_id"]
        if "close_inventory_name" in row.intent or not isinstance(strategy_id, str):
            raise ValueError("Invalid reserved inventory owner")
        return CloseInventoryOwner(strategy_id, None)
    if "close_inventory_name" not in row.intent:
        return None
    name = row.intent["close_inventory_name"]
    if not isinstance(name, str):
        raise ValueError("Invalid reserved inventory owner")
    return CloseInventoryOwner(None, name)


def _below_min_margin_pin(row: LiveWalletReservation) -> BelowMinMarginClosePin | None:
    """Restore any reservation-pinned below-minimum margin close identity fail-closed."""
    raw = row.intent.get("below_min_margin_pin")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("Invalid below_min_margin_pin in reservation intent")
    return BelowMinMarginClosePin.from_document(raw)


def _reservation(
    row: LiveWalletReservation, facts: dict[str, LiveWalletReservationFact]
) -> WalletReservation:
    """Rebuild the state of one reservation from its facts."""
    started, terminal = facts.get("started"), facts.get("terminal")
    unusable = facts.get("unusable_report")
    send = report = None
    if started is not None:
        detail = started.detail or {}
        send = WalletSend(
            str(detail["account_id"]),
            wallet_decimal(detail["quantity"]),
            datetime.fromisoformat(str(detail["deadline"])),
        )
    if terminal is not None:
        try:
            filled = wallet_decimal((terminal.detail or {}).get("filled"))
        except InvalidOperation, ValueError:
            if unusable is None or terminal.recorded_at > unusable.recorded_at:
                unusable = terminal
        else:
            report = WalletTerminal(terminal.recorded_at, filled)
    return WalletReservation(
        row.client_id,
        WalletOrderTerms.from_document(row.intent),
        wallet_decimal(row.upper_eur),
        send,
        report,
        "settled" in facts,
        "accepted" in facts or terminal is not None or unusable is not None,
        None if unusable is None else unusable.recorded_at,
        close_inventory_owner=_close_inventory_owner(row),
        below_min_margin_close=row.intent.get("below_min_margin_close") is True,
        below_min_margin_pin=_below_min_margin_pin(row),
    )


async def operator_releases(
    session: AsyncSession, wallet_id: str
) -> list[tuple[WalletReservation, bool]]:
    """Load operator-released reservations with their account snapshot confirmation.

    An ordinary release is confirmed by two consecutive unspent snapshots of
    the account that sent the order, requested after the close and agreeing on
    its position. Failed, spent or undecodable rows break the pair. Later
    observations cannot invalidate a confirmed pair. The explicit account-lost
    override releases the claim without confirmation.

    Args:
        session: Caller-owned session.
        wallet_id: Canonical public ID of the wallet.

    Returns:
        Released reservations paired with whether their snapshots confirm the close.
    """
    closed = {
        fact.client_id: fact
        for fact in await session.scalars(
            select(LiveWalletReservationFact).where(
                LiveWalletReservationFact.wallet_id == wallet_id,
                is_operator_release_fact(LiveWalletReservationFact),
            )
        )
    }
    if not closed:
        return []
    reservations = await WalletInventory(session, wallet_id).reservations_by_client(list(closed))
    ordinary = {
        client_id: closed[client_id].recorded_at
        for client_id in reservations
        if (closed[client_id].detail or {}).get("venue") != "account_unreachable"
    }
    confirmed = await _confirmed_releases(session, wallet_id, reservations, ordinary)
    return [
        (reservation, client_id not in ordinary or client_id in confirmed)
        for client_id, reservation in reservations.items()
    ]


async def _confirmed_releases(
    session: AsyncSession,
    wallet_id: str,
    reservations: dict[str, WalletReservation],
    closed_at: dict[str, datetime],
) -> set[str]:
    """Recover confirmation from the append-only observation history."""
    if not closed_at:
        return set()
    earliest = (
        select(func.min(LiveWalletObservation.id))
        .where(
            LiveWalletObservation.wallet_id == wallet_id,
            LiveWalletObservation.observed_at > min(closed_at.values()),
        )
        .scalar_subquery()
    )
    observations = await session.stream_scalars(
        select(LiveWalletObservation)
        .where(
            LiveWalletObservation.wallet_id == wallet_id,
            LiveWalletObservation.id >= earliest,
        )
        .order_by(LiveWalletObservation.id)
    )
    pending = set(closed_at)
    previous = None
    try:
        async for row in observations:
            current = _unused_snapshot(row)
            if previous is not None and current is not None:
                pending -= {
                    client_id
                    for client_id in pending
                    if _release_confirmed(
                        reservations[client_id], closed_at[client_id], previous, current
                    )
                }
                if not pending:
                    break
            previous = current
    finally:
        await observations.close()
    return closed_at.keys() - pending


def _unused_snapshot(row: LiveWalletObservation) -> WalletSnapshot | None:
    """Decode a complete snapshot that has not already closed a filled order."""
    if not (row.account_id and row.account_id.strip()) or row.evidence is None:
        return None
    try:
        snapshot = WalletSnapshot.from_document(
            row.observed_at, row.account_id, row.evidence, spent=row.spent
        )
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning(
            "Ignoring undecodable wallet observation {} for {}: {}",
            row.id,
            row.wallet_id,
            type(exc).__name__,
        )
        return None
    return None if snapshot.spent else snapshot


def _release_confirmed(
    reservation: WalletReservation,
    closed_at: datetime,
    previous: WalletSnapshot,
    current: WalletSnapshot,
) -> bool:
    """Check that the two adjacent reads of the sending account confirm the release."""
    return (
        previous.account_id == current.account_id
        and (reservation.send is None or current.account_id == reservation.send.account_id)
        and min(previous.requested_at, current.requested_at) > closed_at
        and current.can_confirm(previous)
        and previous.evidence.agrees(current.evidence, reservation.terms)
    )
