"""Prove a complete venue replay can replace previously booked executions."""

import math

from snapper.application.trade.command_request import parse_shard_key
from snapper.application.trade.fill_aliases import aliases_cover_same_fills
from snapper.application.trade.fill_aliases import fill_aliases
from snapper.application.trade.trade_service import TradeService
from snapper.data.order_locks import canonical_wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionRow
from snapper.data.repository_types import VenueEventRow


def _matches_anchor(row: ExecutionRow, event: VenueEventRow) -> bool:
    """Check native aliases, allowing a publication's trade ID to carry the exec ID."""
    native = row.get("exec_id")
    trade = row["trade_id"]
    if native:
        return native == event["exec_id"] and (not trade or trade in fill_aliases(event))
    if trade:
        return trade in fill_aliases(event)
    return not event["exec_id"] and not event["trade_id"]


def _consume_execution(row: ExecutionRow, candidates: list[VenueEventRow]) -> bool:
    """Consume one economic witness or the exact cumulative prefix it absorbed."""
    if not all(math.isfinite(value) for value in (row["size"], row["price"], row["fee"])):
        return False
    anchors = [event for event in candidates if _matches_anchor(row, event)]
    if len(anchors) != 1:
        return False
    anchor = anchors[0]
    if (row["size"], row["price"], row["fee"]) == (
        anchor["fill_size"],
        anchor["fill_price"],
        anchor["fee"] or 0.0,
    ):
        candidates.remove(anchor)
        return True
    prefix = candidates[: candidates.index(anchor) + 1]
    if len(prefix) < 2 or anchor["cum_fill_size"] != row["size"]:
        return False
    totals = (
        math.fsum(event["fill_size"] or 0.0 for event in prefix),
        math.fsum(event["fee"] or 0.0 for event in prefix),
        math.fsum((event["fill_size"] or 0.0) * (event["fill_price"] or 0.0) for event in prefix),
    )
    expected = (row["size"], row["fee"], row["size"] * row["price"])
    del candidates[: len(prefix)]
    return all(
        math.isfinite(actual) and math.isclose(actual, target, rel_tol=0, abs_tol=1e-12)
        for actual, target in zip(totals, expected, strict=True)
    )


async def replay_covers_executions(
    repository: SQLAlchemyRepository,
    shard_key: str,
    wallet: str,
    events: list[VenueEventRow],
    prior_aliases: set[str],
) -> bool:
    """Require every effective execution to have unique evidence in this replay.

    Args:
        repository: Source of execution history and order ownership.
        shard_key: Recovery scope whose position would be replaced.
        wallet: Full wallet identity for the recovering shard.
        events: Bookable venue history for the proposed replacement.
        prior_aliases: Identifiers already present in the recovered position.

    Returns:
        True when replay preserves all prior aliases and covers each scoped execution.
    """
    parsed = parse_shard_key(shard_key)
    if parsed is None:
        return False
    exchange, instrument, mode, _, _ = parsed
    history = [event for event in events if event["event_type"] == "fill_observed"]
    fills = TradeService.dedup_fill_events(history)
    aliases = {alias for event in fills for alias in fill_aliases(event)}
    if not prior_aliases.issubset(aliases):
        return False
    if len(history) != len(fills) and not aliases_cover_same_fills(aliases, aliases, history):
        return False
    rows = await repository.get_executions_for_recovery(as_of=None, exchange=exchange)
    if not isinstance(rows, list):
        return False
    scoped = [
        row
        for row in rows
        if row["instrument"] == instrument
        and row["exchange"] == exchange
        and canonical_wallet(row["wallet_public_id"] or "") == canonical_wallet(wallet)
    ]
    if not scoped:
        return True
    return await _covers_scoped_rows(
        repository,
        shard_key,
        wallet,
        scoped,
        [
            event
            for event in fills
            if event["shard_key"] == shard_key
            and event["mode"] == mode
            and event["exchange"] == exchange
            and event["instrument"] == instrument
            and canonical_wallet(event["wallet_public_id"] or "") == canonical_wallet(wallet)
        ],
    )


async def _covers_scoped_rows(
    repository: SQLAlchemyRepository,
    shard_key: str,
    wallet: str,
    rows: list[ExecutionRow],
    fills: list[VenueEventRow],
) -> bool:
    """Exclude only executions durably bound to another strategy in this wallet."""
    cids = [row["client_order_id"] for row in rows]
    lineage, ambiguous = await repository.get_fill_shard_keys_by_client_order_ids(cids)
    commands, conflicts = await repository.get_command_shard_keys_by_client_order_ids(cids)
    if ambiguous or conflicts:
        return False
    groups: dict[tuple[str | None, ...], list[VenueEventRow]] = {}
    for event in fills:
        groups.setdefault(
            (
                event["client_order_id"],
                event["exchange_order_id"],
                event["side"],
                event["fee_asset"],
            ),
            [],
        ).append(event)
    for row in rows:
        cid = row["client_order_id"]
        owner = lineage.get(cid, commands.get(cid))
        if not cid or not owner or commands.get(cid, owner) != owner:
            return False
        key, full_wallet = owner
        if not _same_scope(shard_key, key, wallet, full_wallet):
            return False
        if key == shard_key and not _consume_execution(
            row, groups.get((cid, row["exchange_order_id"], row["side"], row["fee_asset"]), [])
        ):
            return False
    return True


def _same_scope(shard_key: str, owner: str, wallet: str, full_wallet: str) -> bool:
    """Only a strategy tag may differ for otherwise scoped execution evidence."""
    target = parse_shard_key(shard_key)
    actual = parse_shard_key(owner)
    return bool(
        target
        and actual
        and target[:4] == actual[:4]
        and canonical_wallet(full_wallet) == canonical_wallet(wallet)
    )
