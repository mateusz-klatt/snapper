"""Read and append live wallet evidence while the caller owns the wallet fence."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

from sqlalchemy import String
from sqlalchemy import cast
from sqlalchemy import exists
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from snapper.core.live_wallet_risk import UnattributedWalletFillsError
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import where_current_revision

_OBSERVATION_MAX_AGE = timedelta(seconds=90)
_VENUE = ExchangeEnum.KRAKEN


@dataclass(frozen=True)
class WalletReservation:
    """An active intent with its irrevocable venue-send claim, if any."""

    row: LiveWalletReservation
    started: bool


@dataclass(frozen=True)
class LiveWalletStore:
    """Session-bound access to one live Kraken wallet and its active credential."""

    session: AsyncSession
    wallet_id: str
    credential: tuple[str, datetime]

    @classmethod
    async def open(cls, session: AsyncSession, wallet_id: str) -> LiveWalletStore:
        """Bind the fenced wallet to its current live Kraken credential revision."""
        result = await session.execute(
            select(WalletCredential.public_id, WalletCredential.timestamp)
            .join(Wallet, Wallet.public_id == WalletCredential.wallet_public_id)
            .where(
                Wallet.public_id == wallet_id,
                where_current_revision(Wallet.known_to),
                Wallet.is_paper.is_(False),
                WalletCredential.exchange == _VENUE,
                where_current_revision(WalletCredential.known_to),
                WalletCredential.credential_type == "api_key_secret",
            )
        )
        credential = result.one()
        return cls(session, wallet_id, (credential.public_id, credential.timestamp))

    async def setting(self, key: str) -> tuple[str, bool]:
        """Read a committed live policy within the admission transaction."""
        result = await self.session.execute(
            select(Setting.value, Setting.is_encrypted).where(
                Setting.key == key, where_current_revision(Setting.known_to)
            )
        )
        row = result.one()
        return row.value, row.is_encrypted

    async def reservations(self) -> dict[str, WalletReservation]:
        """Return every unreleased intent, including starts with unknown outcomes."""
        sent = aliased(LiveWalletReservationFact)
        result = await self.session.execute(
            select(LiveWalletReservation, sent.fact)
            .outerjoin(
                sent,
                (sent.wallet_id == LiveWalletReservation.wallet_id)
                & (sent.client_id == LiveWalletReservation.client_id)
                & (sent.fact == "started"),
            )
            .where(
                LiveWalletReservation.wallet_id == self.wallet_id,
                ~exists().where(
                    LiveWalletReservationFact.wallet_id == LiveWalletReservation.wallet_id,
                    LiveWalletReservationFact.client_id == LiveWalletReservation.client_id,
                    LiveWalletReservationFact.fact == "released",
                ),
            )
        )
        return {
            row.client_id: WalletReservation(row, started is not None) for row, started in result
        }

    async def has_send_claim(self, client_id: str) -> bool:
        """Look up the permanent send claim, including already released intents."""
        return (
            await self.session.get(
                LiveWalletReservationFact, (self.wallet_id, client_id, "started")
            )
            is not None
        )

    async def observation(self) -> WalletEvidence:
        """Use only the last attempt and require it to be fresh and credential-bound."""
        row = await self._observation_row(verified_only=False)
        if row is None:
            raise ValueError("Missing wallet observation")
        if not timedelta(0) <= datetime.now(UTC) - row.observed_at <= _OBSERVATION_MAX_AGE:
            raise ValueError("Wallet observation is stale")
        return self._decode_observation(row)

    async def reconciliation_baseline(
        self, *, required: bool
    ) -> tuple[WalletEvidence, dict[str, Decimal]]:
        """Recover last proved balances and any later unproved fill quantity floors.

        Args:
            required: An existing submit requires a prior proved wallet read.

        Returns:
            The last proved observation and minimum quantities to re-prove.
        """
        floors: dict[str, Decimal] = {}
        before_id: int | None = None
        while True:
            row = await self._observation_row(verified_only=True, before_id=before_id)
            if row is None:
                break
            if not required and (row.credential_id, row.credential_at) != self.credential:
                break
            try:
                return self._decode_observation(row), floors
            except UnattributedWalletFillsError as exc:
                for client_id, quantity in exc.fills.items():
                    floors[client_id] = max(floors.get(client_id, Decimal(0)), quantity)
                before_id = row.id
        if required or floors:
            raise ValueError("Missing proved wallet reconciliation baseline")
        return WalletEvidence({}, {}, {}), floors

    async def _observation_row(
        self, *, verified_only: bool, before_id: int | None = None
    ) -> LiveWalletObservation | None:
        """Select an observation by append order, with an optional proof requirement."""
        statement = select(LiveWalletObservation).where(
            LiveWalletObservation.wallet_id == self.wallet_id
        )
        if verified_only:
            statement = statement.where(cast(LiveWalletObservation.evidence, String) != "null")
        if before_id is not None:
            statement = statement.where(LiveWalletObservation.id < before_id)
        return await self.session.scalar(
            statement.order_by(LiveWalletObservation.id.desc()).limit(1)
        )

    def _decode_observation(self, row: LiveWalletObservation) -> WalletEvidence:
        """Decode only complete evidence from the fenced credential revision."""
        if row.evidence is None:
            raise ValueError("Missing complete wallet observation")
        self.require_credential(row.credential_id, row.credential_at)
        return WalletEvidence.from_document(row.evidence)

    def require_credential(self, credential_id: str, credential_at: datetime) -> None:
        """Require exact credential continuity across read, admission and venue send."""
        if self.credential != (credential_id, credential_at):
            raise ValueError("Wallet credential revision changed")

    def record_observation(self, started_at: datetime, evidence: WalletEvidence | None) -> None:
        """Append a complete observation or a durable invalidation of earlier evidence."""
        self.session.add(
            LiveWalletObservation(
                wallet_id=self.wallet_id,
                observed_at=started_at,
                credential_id=self.credential[0],
                credential_at=self.credential[1],
                evidence=None if evidence is None else evidence.document(),
            )
        )

    def record_fact(self, client_id: str, fact: str) -> None:
        """Append a dispatch claim or a terminal fact without changing history."""
        self.session.add(
            LiveWalletReservationFact(
                wallet_id=self.wallet_id,
                client_id=client_id,
                fact=fact,
                recorded_at=datetime.now(UTC),
            )
        )

    async def local_orders(self) -> dict[str, Order]:
        """Load venue-bound order records for exact Kraken wallet reconciliation."""
        result = await self.session.scalars(
            select(Order)
            .join(Instrument, Instrument.public_id == Order.instrument_public_id)
            .where(
                Order.wallet_public_id == self.wallet_id,
                Order.mode == "live",
                where_current_revision(Order.known_to),
                Order.exchange_order_id.is_not(None),
                Instrument.exchange == _VENUE,
                where_current_revision(Instrument.known_to),
            )
        )
        return {order.exchange_order_id: order for order in result if order.exchange_order_id}

    async def require_reserved_commands(self) -> None:
        """Block when a legacy unreserved create command could still produce an order."""
        legacy = await self.session.scalar(
            select(TradeCommand.id)
            .where(
                TradeCommand.wallet_public_id == self.wallet_id,
                TradeCommand.exchange == _VENUE,
                TradeCommand.mode == "live",
                where_current_revision(TradeCommand.known_to),
                TradeCommand.command_type.in_(("create", "submit", "replace")),
                TradeCommand.status.not_in(
                    ("filled", "cancelled", "rejected", "failed", "expired")
                ),
                ~exists().where(
                    LiveWalletReservation.wallet_id == self.wallet_id,
                    LiveWalletReservation.client_id == TradeCommand.client_order_id,
                ),
            )
            .limit(1)
        )
        if legacy is not None:
            raise ValueError("Unreserved legacy live command")

    async def require_reserved_local_orders(self, local: dict[str, Order]) -> None:
        """Require local nonterminal venue orders to carry their original reservation."""
        for order in local.values():
            if order.status in {"filled", "closed", "canceled", "expired"}:
                continue
            if (
                order.client_order_id is None
                or await self.session.get(
                    LiveWalletReservation, (self.wallet_id, order.client_order_id)
                )
                is None
            ):
                raise ValueError("Unreserved local working order")

    async def command_failed_before_send(self, client_id: str) -> bool:
        """Allow retirement of commands already durably ended before any send claim."""
        return (
            await self.session.scalar(
                select(TradeCommand.id).where(
                    TradeCommand.wallet_public_id == self.wallet_id,
                    TradeCommand.exchange == _VENUE,
                    TradeCommand.client_order_id == client_id,
                    where_current_revision(TradeCommand.known_to),
                    TradeCommand.status.in_(("failed", "rejected", "cancelled", "expired")),
                    TradeCommand.exchange_order_id.is_(None),
                )
            )
            is not None
        )

    async def instruments(self) -> Sequence[tuple[str, str, str, str]]:
        """Resolve Kraken symbols, base currencies and EUR/USD marks as one catalog."""
        result = await self.session.execute(
            select(Instrument.public_id, Symbol.native_symbol, Symbol.base, Symbol.quote)
            .join(Symbol, Symbol.public_id == Instrument.symbol_public_id)
            .where(
                Instrument.exchange == _VENUE,
                where_current_revision(Instrument.known_to),
                where_current_revision(Symbol.known_to),
                Symbol.quote.in_(("EUR", "USD")),
            )
        )
        return [
            (instrument_id, native, base, str(quote))
            for instrument_id, native, base, quote in result
        ]
