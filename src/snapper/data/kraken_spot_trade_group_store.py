"""Keep Kraken Spot group evidence immutable within its native account scope."""

import json
from dataclasses import replace
from datetime import datetime
from itertools import batched

from pydantic import TypeAdapter
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.models import KrakenSpotTradeGroupEvidence
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import validate_spot_trade_group

_GROUP = TypeAdapter(KrakenSpotTradeGroup)
_MAX_PROOF_BYTES = 64 * 1024


def _validate(group: KrakenSpotTradeGroup) -> None:
    """Keep the persistent rejection reason stable across native invariant failures."""
    try:
        validate_spot_trade_group(group)
    except ValueError as exc:
        raise ValueError("invalid_consolidated_trade_evidence") from exc


def _scope(scope: MarginCashPendingScope) -> dict[str, str | datetime]:
    """Project the immutable account and credential fields shared by both cuts."""
    return {
        "wallet_public_id": scope.wallet_public_id,
        "account_scope": scope.account_scope,
        "credential_public_id": scope.credential_public_id,
        "credential_timestamp": scope.credential_timestamp,
    }


def _restore(row: KrakenSpotTradeGroupEvidence) -> KrakenSpotTradeGroup:
    """Read typed proof and confirm its identity still matches the indexed row."""
    if len(row.proof_json.encode()) > _MAX_PROOF_BYTES:
        raise ValueError("invalid_consolidated_trade_evidence")
    group = _GROUP.validate_json(row.proof_json)
    if (group.order_id, group.aggregate_trade_id) != (row.order_id, row.aggregate_refid):
        raise ValueError("invalid_consolidated_trade_evidence")
    _validate(group)
    return group


async def load_spot_trade_group_evidence(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    refids: frozenset[str],
    as_of: datetime,
) -> tuple[KrakenSpotTradeGroup, ...]:
    """Read only group evidence visible to the exact account and ledger reference set."""
    if not refids:
        return ()
    model = KrakenSpotTradeGroupEvidence
    groups: list[KrakenSpotTradeGroup] = []
    for batch in batched(sorted(refids), 500, strict=False):
        query = (
            select(model)
            .filter_by(**_scope(scope))
            .where(model.aggregate_refid.in_(batch), model.observed_at <= as_of)
            .order_by(model.aggregate_refid)
        )
        groups.extend(_restore(row) for row in await session.scalars(query))
    return tuple(groups)


async def store_spot_trade_group_evidence(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    order_id: str,
    groups: tuple[KrakenSpotTradeGroup, ...],
    observed_at: datetime,
) -> None:
    """Append exact group proofs in the caller's short, wallet-fenced transaction.

    An identical retry is a no-op. Conflicting membership rolls back the entire
    batch. The caller verifies the active credential and observation before writing.
    Select possible overlaps by encoded identity, then compare the parsed proofs.
    """
    if not groups:
        return
    model = KrakenSpotTradeGroupEvidence
    keys = _scope(scope)
    refids = tuple(group.aggregate_trade_id for group in groups)
    identities = set(refids) | {
        identity
        for group in groups
        for identity in (*group.ledger_ids, *(part.trade_id for part in group.members))
    }
    overlaps = [
        model.proof_json.contains(json.dumps(identity, ensure_ascii=False), autoescape=True)
        for identity in sorted(identities)
    ]
    query = (
        select(model)
        .filter_by(**keys)
        .where(or_(model.order_id == order_id, model.aggregate_refid.in_(refids), *overlaps))
    )
    previous = {row.aggregate_refid: _restore(row) for row in await session.scalars(query)}
    members = {
        part.trade_id: group.aggregate_trade_id
        for group in previous.values()
        for part in group.members
    }
    ledgers = {
        ledger_id: group.aggregate_trade_id
        for group in previous.values()
        for ledger_id in group.ledger_ids
    }
    for candidate in groups:
        group = replace(
            candidate,
            ledger_ids=tuple(sorted(candidate.ledger_ids)),
            members=tuple(sorted(candidate.members, key=lambda member: member.trade_id)),
        )
        refid = group.aggregate_trade_id
        if (
            group.order_id != order_id
            or refid in members
            or any(part.trade_id in previous for part in group.members)
            or any(members.setdefault(part.trade_id, refid) != refid for part in group.members)
            or any(ledgers.setdefault(ledger_id, refid) != refid for ledger_id in group.ledger_ids)
        ):
            raise ValueError("conflicting_consolidated_trade_evidence")
        existing = previous.get(refid)
        if existing is not None:
            if existing != group:
                raise ValueError("conflicting_consolidated_trade_evidence")
            continue
        payload = _GROUP.dump_json(group)
        if len(payload) > _MAX_PROOF_BYTES:
            raise ValueError("invalid_consolidated_trade_evidence")
        _validate(group)
        session.add(
            model(
                **keys,
                aggregate_refid=refid,
                order_id=order_id,
                observed_at=observed_at,
                proof_json=payload.decode(),
            )
        )
        previous[refid] = group
