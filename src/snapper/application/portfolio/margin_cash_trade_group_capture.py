"""Collect one missing Kraken Spot trade group without delaying reconciliation writes."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final

import ccxt
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.config.credentials import CredentialVersion
from snapper.data.kraken_spot_trade_group_store import store_spot_trade_group_evidence
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.margin_capture_binding import _reservation_veto
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import where_current_revision
from snapper.data.order_locks import begin_serialised
from snapper.data.order_locks import lock_wallet_fence
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.errors import RestPoolDispatchError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.implementations.kraken import background_ledger_reads
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerPermissionMissingError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookupOperation
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import read_kraken_spot_trade_groups
from snapper.infrastructure.exchanges.kraken_spot_consolidation import (
    read_kraken_spot_trade_order_id,
)

_CAPTURE_TIMEOUT_S: Final = 28.0
_MAX_REQUESTS: Final = 6


@dataclass(frozen=True, slots=True)
class SpotTradeGroupGap:
    """One ledger reference and the local orders already identified in its evidence window."""

    scope: MarginCashPendingScope
    aggregate_refid: str
    candidate_order_ids: frozenset[str]


def _client_matches(client: KrakenExchangeClient, scope: MarginCashPendingScope) -> bool:
    """Keep the authenticated lookup bound to the previously observed live key."""
    selection = client.execution_client_selection()
    return selection is not None and (
        selection.wallet_public_id,
        selection.exchange,
        selection.mode,
        selection.environment,
        selection.credential_public_id,
        selection.credential_timestamp,
    ) == (
        scope.wallet_public_id,
        scope.exchange,
        scope.mode,
        "production",
        scope.credential_public_id,
        scope.credential_timestamp,
    )


async def _read_gap(
    client: KrakenExchangeClient, gap: SpotTradeGroupGap, can_continue: Callable[[], bool]
) -> KrakenSpotTradeGroup | None:
    """Discover one allowed order and keep only the requested aggregate's full evidence."""
    calls = 0

    async def read(
        operation: KrakenPrivateLookupOperation, params: dict[str, object]
    ) -> dict[str, object]:
        """Keep the attempt bounded and let the existing observer yield for priority reads."""
        nonlocal calls
        if calls >= _MAX_REQUESTS or not can_continue():
            raise PrivateRestBusyError("Kraken Spot trade group capture cannot continue")
        calls += 1
        return await client.read_spot_trade_group_lookup(operation, params)

    with background_ledger_reads(lambda: not can_continue()):
        order_id = await read_kraken_spot_trade_order_id(read, gap.aggregate_refid)
        if order_id is None or order_id not in gap.candidate_order_ids:
            return None
        groups = await read_kraken_spot_trade_groups(read, order_id)
    matches = tuple(
        group
        for group in groups or ()
        if (group.order_id, group.aggregate_trade_id) == (order_id, gap.aggregate_refid)
    )
    return matches[0] if len(matches) == 1 else None


async def _active_method(session: AsyncSession, scope: MarginCashPendingScope) -> bool:
    """Pin the same physical comparison configuration that encountered the gap."""
    config = PortfolioReconciliationMethodConfig
    statement = (
        select(config.id)
        .where(
            config.id == scope.method_config_revision_id,
            config.public_id == scope.method_config_public_id,
            config.wallet_public_id == scope.wallet_public_id,
            config.exchange == scope.exchange,
            config.mode == scope.mode,
            config.method == "margin_ledger_replay",
            where_current_revision(config.known_to),
        )
        .with_for_update(read=True)
    )
    return await session.scalar(statement) is not None


async def _persist(
    repository: SQLAlchemyRepository,
    scope: MarginCashPendingScope,
    group: KrakenSpotTradeGroup,
    observed_at: datetime,
    can_continue: Callable[[], bool],
) -> bool:
    """Keep the proof only while the original wallet, key, method and quiet guard agree."""
    key = CredentialVersion(
        scope.credential_public_id,
        scope.wallet_public_id,
        scope.exchange,
        "api_key_secret",
        scope.credential_timestamp,
    )
    async with repository.session() as session:
        dialect = repository.dialect_name
        await begin_serialised(session, dialect)
        await lock_wallet_fence(session, dialect, scope.wallet_public_id)
        if not can_continue():
            return False
        await LiveWalletStore.open(session, scope.wallet_public_id, credential=key)
        if not await _active_method(session, scope) or await _reservation_veto(
            session, scope.wallet_public_id, None
        ):
            return False
        if not can_continue():
            return False
        await store_spot_trade_group_evidence(session, scope, group.order_id, (group,), observed_at)
        if not can_continue():
            return False
        await session.commit()
        return True


async def capture_spot_trade_group_evidence(
    repository: SQLAlchemyRepository,
    client: KrakenExchangeClient,
    gap: SpotTradeGroupGap,
    can_continue: Callable[[], bool],
) -> bool:
    """Try one low-priority acquisition at normal private REST pacing.

    The deadline covers six requests, including their usual three-second
    spacing, time for priority reads, and the short evidence write.

    Args:
        repository: Database used only after the external lookup is complete.
        client: Executor's authenticated Kraken client for the exact gap scope.
        gap: Ledger alias and frozen set of local candidate order IDs.
        can_continue: Affirmative, sticky guard for an uninterrupted observation cycle.

    Returns:
        Whether complete native membership was retained under the original scope.
    """
    try:
        async with asyncio.timeout(_CAPTURE_TIMEOUT_S):
            if (
                not gap.candidate_order_ids
                or not can_continue()
                or not _client_matches(client, gap.scope)
            ):
                return False
            group = await _read_gap(client, gap, can_continue)
            if group is None or not can_continue():
                return False
            return await _persist(repository, gap.scope, group, datetime.now(UTC), can_continue)
    except (
        ccxt.BaseError,
        OSError,
        ValueError,
        SQLAlchemyError,
        CircuitBreakerOpenError,
        KrakenLedgerPermissionMissingError,
        PrivateRestBusyError,
        RestPoolDispatchError,
    ):
        return False
