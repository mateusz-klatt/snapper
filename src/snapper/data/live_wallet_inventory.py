"""Read the wallet inventory and all outstanding claims inside one fenced transaction."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from decimal import InvalidOperation

from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository_types import TradeCommandInsertRow

_SNAPSHOT_MAX_AGE = timedelta(seconds=90)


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
        """Load the selected reservations, including those with a close fact."""
        if not client_ids:
            return {}
        rows = await self.session.scalars(
            select(LiveWalletReservation).where(
                LiveWalletReservation.wallet_id == self.wallet_id,
                LiveWalletReservation.client_id.in_(client_ids),
            )
        )
        return await self._decode_reservations(rows.all())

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
        return WalletSnapshot(
            row.observed_at, row.account_id, WalletEvidence.from_document(row.evidence), row.spent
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
    )
