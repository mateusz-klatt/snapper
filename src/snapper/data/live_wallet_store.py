"""Read and append live wallet evidence while the caller owns the wallet fence.

Reservations, their facts and account snapshots are append-only. The facts of a
reservation are ``started`` (the send claim), ``accepted`` (the first venue order
ID seen in any answer), ``terminal`` (Kraken's report), ``settled`` and
``closed``. A reservation without a ``closed`` fact counts.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import InvalidOperation

from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import parse_live_risk_setting
from snapper.core.live_wallet_risk import LIVE_WALLET_SETTLEMENT_DELAY_SECONDS
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSend
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import wallet_decimal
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
from snapper.infrastructure.security.encryption import decrypt_if_encrypted

_SNAPSHOT_MAX_AGE = timedelta(seconds=90)
_VENUE = ExchangeEnum.KRAKEN


class WalletAccountSharedError(ValueError):
    """Another live wallet already trades on the same Kraken account."""


class WalletAccountChangedError(ValueError):
    """The wallet's key names another account than its unresolved orders."""


class WalletCredentialChangedError(ValueError):
    """The venue client cannot act for the wallet's current credential revision."""


@dataclass(frozen=True)
class LiveWalletStore:
    """Session-bound access to one live Kraken wallet."""

    session: AsyncSession
    wallet_id: str

    @classmethod
    async def open(
        cls, session: AsyncSession, wallet_id: str, *, credential: CredentialVersion | None = None
    ) -> LiveWalletStore:
        """Require an active live wallet with one active Kraken credential.

        The first statement reads ``live_wallet_reservations``. Every transaction
        that uses the wallet tables therefore locks that table first, which is
        the order migration 0082 takes its exclusive locks in on a downgrade.

        Args:
            session: Session that holds the wallet fence.
            wallet_id: Canonical public ID of the wallet.
            credential: Exact client revision for operations that use venue evidence.

        Returns:
            The store for this wallet.
        """
        await session.execute(select(LiveWalletReservation.wallet_id).limit(1))
        store = cls(session, wallet_id)
        if credential is not None:
            await store._require_credential(credential)
        if not await session.scalar(select(_live_kraken_wallet(wallet_id))):
            raise ValueError("No active live Kraken wallet")
        return store

    async def _require_credential(self, credential: CredentialVersion) -> None:
        """Pin the matching revision until the guarded transaction ends.

        A send checks its credential before taking the shared halt lock. A
        sample takes the exclusive halt lock first. PostgreSQL FOR SHARE lets
        both readers pin the same revision without a lock cycle, while an
        update that retires the revision still has to wait.
        """
        matching = await self.session.scalar(
            select(WalletCredential.public_id)
            .where(
                *_kraken_credential(self.wallet_id),
                WalletCredential.public_id == credential.public_id,
                WalletCredential.timestamp == credential.timestamp,
            )
            .with_for_update(read=True)
        )
        if matching is None:
            raise WalletCredentialChangedError(
                "Kraken wallet credential changed or is missing. Restart the executor."
            )

    async def setting(self, key: str) -> str:
        """Read a committed live policy within the admission transaction.

        Args:
            key: Setting key.

        Returns:
            The decrypted value.
        """
        result = await self.session.execute(
            select(Setting.value, Setting.is_encrypted).where(
                Setting.key == key, where_current_revision(Setting.known_to)
            )
        )
        value, is_encrypted = result.one()
        return decrypt_if_encrypted(value, is_encrypted)

    async def settlement_delay(self) -> timedelta:
        """Read how long after a venue report a snapshot starts to count as proof.

        Returns:
            The configured delay.
        """
        raw = await self.setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS)
        return timedelta(
            seconds=float(parse_live_risk_setting(LIVE_WALLET_SETTLEMENT_DELAY_SECONDS, raw))
        )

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

    async def has_send_claim(self, client_id: str) -> bool:
        """Look up the permanent send claim, including already closed reservations.

        Args:
            client_id: Client order ID.

        Returns:
            Whether the order was ever claimed for sending.
        """
        return (
            await self.session.get(
                LiveWalletReservationFact, (self.wallet_id, client_id, "started")
            )
            is not None
        )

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

    def record_snapshot(self, requested_at: datetime, snapshot: WalletSnapshot | None) -> None:
        """Append a complete snapshot, or a failed attempt that invalidates earlier ones.

        Args:
            requested_at: When the first venue read of this attempt began.
            snapshot: The complete snapshot, or None after any failure.
        """
        self.session.add(
            LiveWalletObservation(
                wallet_id=self.wallet_id,
                observed_at=requested_at,
                account_id=None if snapshot is None else snapshot.account_id,
                evidence=None if snapshot is None else snapshot.evidence.document(),
                spent=snapshot is not None and snapshot.spent,
            )
        )

    def record_fact(
        self,
        client_id: str,
        fact: str,
        detail: JsonObject | None = None,
        *,
        recorded_at: datetime | None = None,
    ) -> None:
        """Append one step in the life of a reservation.

        Args:
            client_id: Client order ID.
            fact: Ledger step or ``unusable_report`` for a terminal report without usable quantity.
            detail: Evidence for the step.
            recorded_at: When the evidence arrived, by default now.
        """
        self.session.add(
            LiveWalletReservationFact(
                wallet_id=self.wallet_id,
                client_id=client_id,
                fact=fact,
                recorded_at=recorded_at or datetime.now(UTC),
                detail=detail,
            )
        )

    async def record_venue_order(self, client_id: str, exchange_id: str) -> None:
        """Keep the first venue order ID of a claimed send, whichever answer showed it.

        Args:
            client_id: Client order ID.
            exchange_id: Kraken's transaction ID.
        """
        key = (self.wallet_id, client_id)
        if (
            await self.has_send_claim(client_id)
            and await self.session.get(LiveWalletReservationFact, (*key, "accepted")) is None
        ):
            self.record_fact(client_id, "accepted", {"exchange_id": exchange_id})
            await self.session.flush()

    async def require_resolved_account(self, account_id: str) -> None:
        """Refuse a new account while orders sent to another one are unresolved.

        Args:
            account_id: Account identity reported by Kraken for the current key.
        """
        if any(
            item.send is not None and item.send.account_id != account_id
            for item in (await self.reservations()).values()
        ):
            raise WalletAccountChangedError("Unresolved orders belong to another Kraken account")

    async def require_sole_account(self, account_id: str) -> None:
        """Refuse when another live wallet trades on this Kraken account.

        The caller holds a lock on the account. The wallet that observed the
        account first keeps it while it is active on that account, or while any
        order it sent there is still counted.

        Args:
            account_id: Account identity reported by Kraken.
        """
        others = await self.session.scalars(
            select(LiveWalletObservation.wallet_id)
            .where(
                LiveWalletObservation.account_id == account_id,
                LiveWalletObservation.wallet_id != self.wallet_id,
            )
            .distinct()
        )
        for wallet_id in others.all():
            if await LiveWalletStore(self.session, wallet_id)._uses_account(account_id):
                raise WalletAccountSharedError("Kraken account already backs another live wallet")

    async def _uses_account(self, account_id: str) -> bool:
        """Check whether this wallet can still add exposure to an account."""
        latest = await self.session.scalar(
            select(LiveWalletObservation.account_id)
            .where(
                LiveWalletObservation.wallet_id == self.wallet_id,
                LiveWalletObservation.account_id.is_not(None),
            )
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        if latest == account_id and await self.session.scalar(
            select(_live_kraken_wallet(self.wallet_id))
        ):
            return True
        return any(
            item.send is not None and item.send.account_id == account_id
            for item in (await self.reservations()).values()
        )

    async def has_venue_order(self, client_id: str) -> bool:
        """Check whether the executor ever stored a venue order ID for this client ID.

        This backs up the ``accepted`` fact with the executor's own records.

        Args:
            client_id: Client order ID.

        Returns:
            Whether a local order or command row carries a venue ID.
        """
        return bool(
            await self.session.scalar(
                select(
                    or_(
                        *(
                            exists().where(
                                model.wallet_public_id == self.wallet_id,
                                model.client_order_id == client_id,
                                model.exchange_order_id.is_not(None),
                            )
                            for model in (Order, TradeCommand)
                        )
                    )
                )
            )
        )

    async def command_failed_before_send(self, client_id: str) -> bool:
        """Check for a command that ended without reaching the send claim.

        Args:
            client_id: Client order ID of a reservation with no send claim.

        Returns:
            Whether its command is durably terminal.
        """
        return bool(
            await self.session.scalar(
                select(
                    exists().where(
                        TradeCommand.wallet_public_id == self.wallet_id,
                        TradeCommand.exchange == _VENUE,
                        TradeCommand.client_order_id == client_id,
                        where_current_revision(TradeCommand.known_to),
                        TradeCommand.status.in_(("failed", "rejected", "cancelled", "expired")),
                        TradeCommand.exchange_order_id.is_(None),
                    )
                )
            )
        )

    async def instruments(self) -> Sequence[tuple[str, str, str, str]]:
        """Resolve Kraken symbols, base currencies and EUR/USD marks as one catalog.

        Returns:
            Instrument ID, native symbol, base and quote of each pair.
        """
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


async def live_kraken_wallet_ids(session: AsyncSession) -> list[str]:
    """List every active live wallet with an active Kraken credential.

    Args:
        session: Caller-owned session.

    Returns:
        Wallet public IDs in a stable order.
    """
    rows = await session.scalars(
        select(Wallet.public_id)
        .join(WalletCredential, WalletCredential.wallet_public_id == Wallet.public_id)
        .where(
            where_current_revision(Wallet.known_to),
            Wallet.is_paper.is_(False),
            WalletCredential.exchange == _VENUE,
            where_current_revision(WalletCredential.known_to),
            WalletCredential.credential_type == "api_key_secret",
        )
        .distinct()
        .order_by(Wallet.public_id)
    )
    return list(rows)


def _live_kraken_wallet(wallet_id: str) -> ColumnElement[bool]:
    """Match a current live wallet that has a current Kraken credential."""
    wallet = exists().where(
        Wallet.public_id == wallet_id,
        where_current_revision(Wallet.known_to),
        Wallet.is_paper.is_(False),
    )
    return and_(wallet, exists().where(*_kraken_credential(wallet_id)))


def _kraken_credential(wallet_id: str) -> tuple[ColumnElement[bool], ...]:
    """Select the wallet's current Kraken trading credential without reading its payload."""
    return (
        WalletCredential.wallet_public_id == wallet_id,
        WalletCredential.exchange == _VENUE,
        where_current_revision(WalletCredential.known_to),
        WalletCredential.credential_type == "api_key_secret",
    )


async def operator_releases(
    session: AsyncSession, wallet_id: str
) -> list[tuple[WalletReservation, bool]]:
    """Load operator-released reservations with their account snapshot confirmation.

    An ordinary release is confirmed by two consecutive unspent snapshots of
    the account that sent the order, requested after the close and agreeing on
    its position. Later observations cannot invalidate the pair. The explicit
    account-lost override releases the claim without confirmation.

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
                LiveWalletReservationFact.fact == "closed",
                LiveWalletReservationFact.detail["basis"].as_string() == "operator",
            )
        )
    }
    if not closed:
        return []
    reservations = await LiveWalletStore(session, wallet_id).reservations_by_client(list(closed))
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
    if row.spent or row.account_id is None or row.evidence is None:
        return None
    return WalletSnapshot(
        row.observed_at, row.account_id, WalletEvidence.from_document(row.evidence)
    )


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
        and previous.evidence.agrees(current.evidence, reservation.terms)
    )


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
        except (InvalidOperation, ValueError):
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
