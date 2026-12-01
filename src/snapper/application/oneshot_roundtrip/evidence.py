"""Clock-free durable evidence for one one-shot round trip."""

import json
import math
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import uuid7

from sqlalchemy import select
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.cash_attestation import cash_attested_at
from snapper.application.oneshot_roundtrip.constants import BUY_CASH_BUFFER_RATE
from snapper.application.oneshot_roundtrip.constants import BUY_FEE_RATE
from snapper.application.oneshot_roundtrip.constants import LIVE_TRADING_MODE_KEY
from snapper.application.oneshot_roundtrip.constants import OPEN_ORDER_STATUSES
from snapper.application.oneshot_roundtrip.constants import OUTCOME_INCIDENT
from snapper.application.oneshot_roundtrip.constants import PHASE_DONE
from snapper.application.oneshot_roundtrip.constants import TERMINAL_COMMAND_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_ORDER_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_VENUE_STATUSES
from snapper.application.oneshot_roundtrip.records import OneshotCredentialRotationError
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.core.candle_price import mark_is_stale
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.types import ExchangeEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import InstrumentSpec
from snapper.data.models import MarketSnapshot
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import Tick
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.repository import OneshotScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import oneshot_anchor_statuses
from snapper.data.repository import oneshot_current_cash_balances
from snapper.data.repository import oneshot_halt_count
from snapper.data.repository import oneshot_instrument_ids
from snapper.data.repository import oneshot_journal_for_command
from snapper.data.repository import oneshot_leg_fill_events
from snapper.data.repository import oneshot_live_command_count
from snapper.data.repository import oneshot_live_order_count
from snapper.data.repository import oneshot_live_venue_count
from snapper.data.repository import oneshot_margin_count
from snapper.data.repository import oneshot_open_checkpoints
from snapper.data.repository import oneshot_open_commands
from snapper.data.repository import oneshot_open_create_command
from snapper.data.repository import oneshot_open_executions
from snapper.data.repository import oneshot_open_orders
from snapper.data.repository import oneshot_open_specs
from snapper.data.repository import oneshot_scope_venue_max_id
from snapper.data.repository import oneshot_setting_values
from snapper.data.repository import read_loaded_credential_witness

_COMMAND_TERMINAL = tuple(sorted(TERMINAL_COMMAND_STATUSES))
_ORDER_TERMINAL = tuple(sorted(TERMINAL_ORDER_STATUSES))
_VENUE_TERMINAL = tuple(sorted(TERMINAL_VENUE_STATUSES))


def quote_asset(instrument: str) -> str | None:
    """Return the quote asset of a two-token native symbol.

    Args:
        instrument: Native symbol such as ``BTC-EUR``.

    Returns:
        The quote asset, or None when the symbol is not a pair.
    """
    pair = _pair_assets(instrument)
    if pair is None:
        return None
    return pair[1]


def base_asset(instrument: str) -> str | None:
    """Return the base asset of a two-token native symbol.

    Args:
        instrument: Native symbol such as ``BTC-EUR``.

    Returns:
        The base asset, or None when the symbol is not a pair.
    """
    pair = _pair_assets(instrument)
    if pair is None:
        return None
    return pair[0]


def _pair_assets(instrument: str) -> tuple[str, str] | None:
    """Return the base and quote of a two-token native symbol.

    Args:
        instrument: Native symbol such as ``BTC-EUR``.

    Returns:
        The base and quote, or None when the symbol is not a pair.
    """
    base, separator, quote = instrument.partition("-")
    if separator != "-" or not base or not quote or "-" in quote:
        return None
    return base, quote


def execution_size(execution: Execution) -> Decimal:
    """Return the exact base size of one fill.

    Args:
        execution: Durable fill row.

    Returns:
        Exact size text when the venue supplied it, otherwise the stored float.
    """
    if execution.size_decimal:
        return Decimal(execution.size_decimal)
    return Decimal(str(execution.size))


def position_decimal(checkpoint: TradeProjectionCheckpoint) -> Decimal:
    """Return the checkpoint position as an exact decimal.

    Args:
        checkpoint: Open projection row.

    Returns:
        Exact position. Zero is the only flat value.
    """
    return Decimal(str(checkpoint.position_qty))


def checkpoint_reports_open_commands(raw: str | None) -> bool:
    """Return whether a checkpoint lists unresolved commands.

    Args:
        raw: JSON text stored on the checkpoint.

    Returns:
        True when the list is non-empty or cannot be read.
    """
    if raw is None or raw.strip() in {"", "[]"}:
        return False
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return True
    if not isinstance(parsed, list):
        return True
    return len(parsed) > 0


def _scope(request: RoundtripRequest) -> OneshotScope:
    """Return the evidence scope pinned by a poll request.

    Args:
        request: Configured round trip.

    Returns:
        Wallet, exchange, and instrument.
    """
    return OneshotScope(request.wallet_public_id, request.exchange, request.instrument)


async def trading_enabled(session: AsyncSession) -> bool:
    """Return whether the open live-trading mode is exactly enabled.

    Args:
        session: Caller-owned transaction.

    Returns:
        True only for one open ``enabled`` row.
    """
    values = await oneshot_setting_values(session, LIVE_TRADING_MODE_KEY)
    return len(values) == 1 and values[0] == "enabled"


async def halt_active(session: AsyncSession, wallet_public_id: str, strategy_name: str) -> bool:
    """Return whether a paired-execution halt is open for this strategy.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full wallet id.
        strategy_name: Journal strategy name.

    Returns:
        True when at least one open halt row matches.
    """
    return await oneshot_halt_count(session, wallet_public_id, strategy_name) > 0


async def instrument_public_id(session: AsyncSession, native: str, exchange: str) -> str | None:
    """Resolve one open instrument for a native symbol and exchange.

    Args:
        session: Caller-owned transaction.
        native: Native symbol.
        exchange: Exchange name.

    Returns:
        The instrument public id, or None unless exactly one open row matches.
    """
    rows = await oneshot_instrument_ids(session, native, exchange)
    if len(rows) != 1:
        return None
    return rows[0]


async def active_spec(session: AsyncSession, request: RoundtripRequest) -> InstrumentSpec | None:
    """Return the one open spot spec that can host this quantity.

    Args:
        session: Caller-owned transaction.
        request: Configured round trip.

    Returns:
        The spec when kind, units, lot, and minimum all accept the quantity.
    """
    instrument_id = await instrument_public_id(session, request.instrument, request.exchange)
    if instrument_id is None:
        return None
    specs = await oneshot_open_specs(session, instrument_id)
    if len(specs) != 1 or not _spec_accepts(specs[0], request.quantity):
        return None
    return specs[0]


def _spec_accepts(spec: InstrumentSpec, quantity: Decimal) -> bool:
    """Return whether one spec is spot with an aligned base quantity.

    Cash versus margin is proven from the wallet anchor, not from the
    instrument funding capability.

    Args:
        spec: Open instrument spec.
        quantity: Configured base quantity.

    Returns:
        True when the quantity is a whole number of lots at or above the minimum.
    """
    if spec.instrument_kind != "spot":
        return False
    if spec.quantity_unit != "base_asset" or spec.native_order_quantity_unit != "base_asset":
        return False
    if not isinstance(spec.lot_size, int | float) or isinstance(spec.lot_size, bool):
        return False
    if not isinstance(spec.min_order_size, int | float) or isinstance(spec.min_order_size, bool):
        return False
    lot = Decimal(str(spec.lot_size))
    minimum = Decimal(str(spec.min_order_size))
    if lot <= 0 or minimum <= 0:
        return False
    return quantity >= minimum and quantity % lot == 0


async def open_checkpoints(
    session: AsyncSession, shard_key: str, wallet_public_id: str
) -> list[TradeProjectionCheckpoint]:
    """Return open checkpoints for one shard and full wallet id.

    Args:
        session: Caller-owned transaction.
        shard_key: Canonical shard key.
        wallet_public_id: Full wallet id.

    Returns:
        Open rows. A closed row with a skewed ``known_to`` is not returned.
    """
    return await oneshot_open_checkpoints(session, shard_key, wallet_public_id)


async def scope_has_foreign_live(
    session: AsyncSession, request: RoundtripRequest, exclude_command_id: str | None
) -> bool:
    """Return whether the scope has a live order besides one command.

    Args:
        session: Caller-owned transaction.
        request: Configured round trip.
        exclude_command_id: Command that this leg already owns, if any.

    Returns:
        True when another command, order, or venue event is still unresolved,
        or when the instrument cannot be resolved.
    """
    scope = _scope(request)
    if await oneshot_live_command_count(session, scope, exclude_command_id, _COMMAND_TERMINAL):
        return True
    instrument_id = await instrument_public_id(session, request.instrument, request.exchange)
    if instrument_id is None:
        return True
    client_id = await _client_order_id(session, exclude_command_id)
    orders = await oneshot_live_order_count(
        session, request.wallet_public_id, instrument_id, client_id, _ORDER_TERMINAL
    )
    if orders:
        return True
    venues = await oneshot_live_venue_count(
        session, scope, exclude_command_id, client_id, _VENUE_TERMINAL
    )
    return bool(venues)


async def _client_order_id(session: AsyncSession, command_public_id: str | None) -> str | None:
    """Return the client order id of one command.

    Args:
        session: Caller-owned transaction.
        command_public_id: Command to exclude, or None.

    Returns:
        The client order id, or None when the command is absent.
    """
    command = await command_by_public_id(session, command_public_id)
    if command is None:
        return None
    return command.client_order_id


async def scope_is_busy(session: AsyncSession, request: RoundtripRequest) -> bool:
    """Return whether the scope has position or unresolved orders.

    Args:
        session: Caller-owned transaction.
        request: Configured round trip.

    Returns:
        True when a flat cash entry is not proven.
    """
    checkpoints = await open_checkpoints(session, request.shard_key, request.wallet_public_id)
    if not checkpoints and await _untouched_scope(session, request):
        await _bootstrap_flat_checkpoint(session, request)
        checkpoints = await open_checkpoints(session, request.shard_key, request.wallet_public_id)
    if len(checkpoints) != 1 or not _checkpoint_is_flat(checkpoints[0]):
        return True
    return await scope_has_foreign_live(session, request, None)


async def _untouched_scope(session: AsyncSession, request: RoundtripRequest) -> bool:
    """Return whether a scope has never traded and is proven flat in cash.

    Args:
        session: Caller-owned transaction.
        request: Configured round trip.

    Returns:
        True when wallet and venue evidence show a flat, funded cash scope.
    """
    if await oneshot_scope_venue_max_id(
        session, request.wallet_public_id, request.exchange, request.instrument
    ):
        return False
    if await scope_has_foreign_live(session, request, None):
        return False
    revision = await read_loaded_credential_witness(
        session, request.wallet_public_id, request.exchange
    )
    if revision is None:
        return False
    return await positive_cash_proof(session, request, revision)


async def _bootstrap_flat_checkpoint(session: AsyncSession, request: RoundtripRequest) -> None:
    """Insert one verified flat checkpoint for an untouched scope.

    Args:
        session: Caller-owned transaction.
        request: Configured round trip.
    """
    session.add(
        TradeProjectionCheckpoint(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=request.now,
            shard_key=request.shard_key,
            wallet_public_id=request.wallet_public_id,
            cash=0.0,
            peak_equity=0.0,
            position_qty=0.0,
            open_command_ids="[]",
            checkpoint_at=request.now,
        )
    )
    await session.flush()


def _checkpoint_is_flat(checkpoint: TradeProjectionCheckpoint) -> bool:
    """Return whether one checkpoint has a zero position and no open commands.

    Args:
        checkpoint: Open projection row.

    Returns:
        True only for an exact zero position and an empty open-command list.
    """
    return position_decimal(checkpoint) == 0 and not checkpoint_reports_open_commands(
        checkpoint.open_command_ids
    )


async def command_by_public_id(session: AsyncSession, public_id: str | None) -> TradeCommand | None:
    """Return the open command for a public id.

    Args:
        session: Caller-owned transaction.
        public_id: Command public id, or None when the leg was not admitted.

    Returns:
        The open command, or None when it is absent or ambiguous.
    """
    if public_id is None:
        return None
    rows = await oneshot_open_commands(session, public_id)
    if len(rows) != 1:
        return None
    return rows[0]


async def command_executions(session: AsyncSession, command: TradeCommand) -> list[Execution]:
    """Return fills attributed to a command through its current order.

    Args:
        session: Caller-owned transaction.
        command: Open trade command.

    Returns:
        Fills for the command's active order and wallet.
    """
    return await oneshot_open_executions(session, command.client_order_id, command.wallet_public_id)


async def order_progress(session: AsyncSession, command: TradeCommand, quantity: Decimal) -> str:
    """Classify the open order behind a command.

    Args:
        session: Caller-owned transaction.
        command: Open trade command.
        quantity: Requested base quantity.

    Returns:
        ``ready``, ``waiting``, or an incident reason.
    """
    orders = await oneshot_open_orders(session, command.client_order_id, command.wallet_public_id)
    if not orders:
        return "waiting"
    return _order_verdict(orders[0], quantity)


def _order_verdict(order: Order, quantity: Decimal) -> str:
    """Classify one order against the requested quantity.

    Args:
        order: Open order row.
        quantity: Requested base quantity.

    Returns:
        ``ready``, ``waiting``, or an incident reason.
    """
    filled = Decimal(str(order.filled_size))
    if order.status in OPEN_ORDER_STATUSES:
        if filled < quantity:
            return "waiting"
        return "quantity-mismatch"
    if order.status not in TERMINAL_ORDER_STATUSES or filled != quantity:
        return "partial-fill" if filled < quantity else "quantity-mismatch"
    return "ready"


def command_in_scope(command: TradeCommand, row: OneshotRoundtripJournal, side: str) -> bool:
    """Return whether a command matches the journal leg.

    Args:
        command: Open trade command.
        row: Journal row.
        side: Expected command side.

    Returns:
        True when signal, scope, and side all match.
    """
    signal_id = row.buy_signal_public_id if side == "buy" else row.sell_signal_public_id
    return (
        command.signal_public_id == signal_id
        and command.wallet_public_id == row.wallet_public_id
        and command.operator_public_id == row.operator_public_id
        and command.exchange == row.exchange
        and command.instrument == row.instrument
        and command.mode == "live"
        and command.side == side
        and command.leverage is None
        and command.reduce_only is False
    )


def fills_are_exact(
    executions: list[Execution],
    quantity: Decimal,
    quote: str,
    side: str,
    events: list[VenueEvent] | None = None,
) -> str:
    """Classify the summed deltas of one terminal leg.

    An intermediate fill may be partial. The order status is judged
    separately. Each execution row's fee asset is verified individually against
    its own matched ``VenueEvent`` native fee breakdown so a valid fill cannot
    authorize an unproven ``USD`` or zero-breakdown sibling fill.

    Args:
        executions: Fills attributed to the command.
        quantity: Requested base quantity.
        quote: Quote asset that must carry the fee.
        side: Expected fill side.
        events: Preserved leg fill events used to verify native quote fees.

    Returns:
        ``ready`` or an incident reason.
    """
    if not executions or any(execution.side != side for execution in executions):
        return "partial-fill"
    if events is not None and not _events_identity_consistent(events):
        return "fee-asset"
    expected = quote.casefold()
    if any(not _execution_fee_valid(execution, expected, events) for execution in executions):
        return "fee-asset"
    total = sum((execution_size(execution) for execution in executions), Decimal(0))
    if total != quantity:
        return "quantity-mismatch" if total > quantity else "partial-fill"
    return "ready"


def _events_identity_consistent(events: list[VenueEvent]) -> bool:
    """Return whether leg events agree on non-empty client and venue order ids."""
    clients = {event.client_order_id for event in events if event.client_order_id}
    exchanges = {event.exchange_order_id for event in events if event.exchange_order_id}
    return len(clients) <= 1 and len(exchanges) <= 1


def _matching_fill_events(execution: Execution, events: list[VenueEvent]) -> list[VenueEvent]:
    """Match an execution row to its own preserved venue event by exec or trade id."""
    if execution.exec_id:
        return [
            event
            for event in events
            if event.exec_id == execution.exec_id
            and not (execution.trade_id and event.trade_id and event.trade_id != execution.trade_id)
        ]
    if execution.trade_id:
        return [event for event in events if event.trade_id == execution.trade_id]
    return []


def _event_proves_fee(event: VenueEvent, expected: str, *, non_zero: bool) -> bool:
    """Return whether one fill event proves quote-only (or zero) native fees."""
    assets = _fee_assets(event.payload_json)
    if assets is None or (non_zero and not assets):
        return False
    return all(asset.casefold() == expected for asset in assets)


def _execution_fee_valid(
    execution: Execution,
    expected: str,
    events: list[VenueEvent] | None,
) -> bool:
    """Return whether one execution row's fee asset matches its own native proof.

    Args:
        execution: Durable fill row.
        expected: Casefolded quote asset.
        events: Preserved leg fill events, or None when called without event context.

    Returns:
        True when the stored fee asset matches the native proof for this fill.
    """
    folded = execution.fee_asset.casefold()
    if events is None:
        return folded == expected
    matched = _matching_fill_events(execution, events)
    if not matched:
        return (
            folded == expected
            and folded != "usd"
            and not execution.exec_id
            and not execution.trade_id
        )
    if folded in {expected, "usd"}:
        non_zero = folded == "usd" or execution.fee != 0
        return all(_event_proves_fee(event, expected, non_zero=non_zero) for event in matched)
    return (
        folded == ""
        and execution.fee == 0
        and all(_event_proves_fee(event, expected, non_zero=False) for event in matched)
    )


def fill_event_total(events: list[VenueEvent], quantity: Decimal) -> str:
    """Classify the summed venue fill deltas for one leg.

    Args:
        events: Fill events matched to the leg.
        quantity: Requested base quantity.

    Returns:
        ``ready`` or an incident reason.
    """
    if not events:
        return "partial-fill"
    total = Decimal(0)
    for event in events:
        if event.fill_size is None:
            return "partial-fill"
        size = Decimal(str(event.fill_size))
        if size <= 0:
            return "partial-fill"
        total += size
    if total != quantity:
        return "quantity-mismatch" if total > quantity else "partial-fill"
    return "ready"


def _event_has_valid_quote_fee(event: VenueEvent, base: str, quote: str) -> bool:
    """Return whether one venue fill event carries quote-only or explicitly zero fees."""
    assets = _fee_assets(event.payload_json)
    if assets is None:
        return False
    if not assets and event.fee is not None and event.fee != 0:
        return False
    for asset in assets:
        folded = asset.casefold()
        if folded == base.casefold() or folded != quote.casefold():
            return False
    return True


def native_fees_are_quote(events: list[VenueEvent], instrument: str) -> str:
    """Require the preserved per-asset fee list to be quote-only.

    Args:
        events: Fill events matched to the leg.
        instrument: Native symbol whose base fee is forbidden.

    Returns:
        ``ready``, ``spec``, or ``fee-asset``.
    """
    base = base_asset(instrument)
    quote = quote_asset(instrument)
    if base is None or quote is None or not events:
        return "spec" if base is None or quote is None else "fee-asset"
    if not _events_identity_consistent(events):
        return "fee-asset"
    if any(not _event_has_valid_quote_fee(event, base, quote) for event in events):
        return "fee-asset"
    return "ready"


def _fee_assets(payload: str | None) -> list[str] | None:
    """Return non-zero fee assets from a preserved breakdown.

    Args:
        payload: JSON list of ``asset`` and ``quantity`` objects.

    Returns:
        The assets, an empty list when no fee was charged, or None when
        the breakdown is missing or unreadable.
    """
    if payload is None or not payload.strip():
        return None
    try:
        parsed = json.loads(payload)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, list):
        return None
    assets: list[str] = []
    for item in parsed:
        if not isinstance(item, dict):
            return None
        asset = item.get("asset")
        quantity = item.get("quantity")
        if not isinstance(asset, str) or not asset.strip() or not isinstance(quantity, str):
            return None
        try:
            amount = Decimal(quantity)
        except ArithmeticError:
            return None
        if not amount.is_finite():
            return None
        if amount != 0:
            assets.append(asset)
    return assets


def consumed_watermark(checkpoint: TradeProjectionCheckpoint | None, event_ids: list[int]) -> bool:
    """Return whether one checkpoint row has consumed every listed event.

    Args:
        checkpoint: The same open row used to judge position.
        event_ids: Fill event ids that must already be applied.

    Returns:
        True when the watermark is present and at least the newest id.
    """
    if checkpoint is None or checkpoint.last_venue_event_id is None or not event_ids:
        return False
    return int(checkpoint.last_venue_event_id) >= max(event_ids)


def scope_evidence_current(
    checkpoint: TradeProjectionCheckpoint | None, newest_event_id: int | None
) -> bool:
    """Return whether one checkpoint has consumed the whole scope.

    Args:
        checkpoint: Open checkpoint for the scope.
        newest_event_id: Newest venue event in the scope, if any.

    Returns:
        True when there is nothing to consume, or the watermark covers it.
    """
    if checkpoint is None:
        return False
    if newest_event_id is None:
        return True
    if checkpoint.last_venue_event_id is None:
        return False
    return int(checkpoint.last_venue_event_id) >= newest_event_id


async def watermark_ready(
    session: AsyncSession,
    identity: tuple[str, str, str, str],
    checkpoint: TradeProjectionCheckpoint | None,
) -> bool:
    """Return whether the checkpoint has consumed the leg's fill events.

    Args:
        session: Caller-owned transaction.
        identity: Wallet, shard, client order id, and command id.
        checkpoint: Open checkpoint for the scope.

    Returns:
        True when every matched fill event is at or below the watermark.
    """
    wallet_public_id, shard_key, client_order_id, command_public_id = identity
    events = await oneshot_leg_fill_events(
        session, wallet_public_id, shard_key, client_order_id, command_public_id
    )
    return consumed_watermark(checkpoint, [int(event.id) for event in events])


async def require_unrotated_submit(
    repository: SQLAlchemyRepository,
    client_order_id: str,
    loaded: tuple[str, datetime] | None,
    *,
    wallet_public_id: str,
    exchange: str,
) -> bool:
    """Incident a journal when venue submit no longer uses its pinned revision.

    The comparison uses the revision the executor loaded and the witness that
    revision published. It does not read the latest credential row.

    Args:
        repository: Repository that owns the command and the journal.
        client_order_id: Client order id about to be sent to the venue.
        loaded: Public id and timestamp loaded by this executor, or None.
        wallet_public_id: Full executor wallet id.
        exchange: Executor venue.

    Returns:
        True when the command is a one-shot leg with a verified revision.

    Raises:
        OneshotCredentialRotationError: The journal is terminal or the
            executor's loaded revision does not match its pin.
        TradeCommandMaterialUnavailableError: The scoped CREATE is ambiguous.
    """
    async with repository.session() as session:
        await begin_scd2_write(session)
        try:
            command = await oneshot_open_create_command(
                session, client_order_id, wallet_public_id, exchange
            )
        except MultipleResultsFound as exc:
            raise TradeCommandMaterialUnavailableError(None, "ambiguous_durable_create") from exc
        if command is None:
            return False
        row = await oneshot_journal_for_command(session, command.public_id)
        if row is None:
            return False
        if row.phase == PHASE_DONE:
            raise OneshotCredentialRotationError("The one-shot journal is terminal.")
        witness = await read_loaded_credential_witness(session, row.wallet_public_id, row.exchange)
        pinned = (row.credential_public_id, row.credential_timestamp)
        if loaded == pinned and witness == pinned:
            return True
        row.phase = PHASE_DONE
        row.outcome = OUTCOME_INCIDENT
        row.incident_reason = "credential"
        row.updated_at = datetime.now(UTC)
        await session.commit()
    raise OneshotCredentialRotationError(
        "loaded credential revision does not match the one-shot journal"
    )


async def loaded_revision(
    session: AsyncSession, wallet_public_id: str, exchange: str
) -> tuple[str, datetime] | None:
    """Return the executor's loaded credential revision.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full wallet id.
        exchange: Exchange name.

    Returns:
        The witnessed public id and timestamp, or None when the executor
        has not published the revision it loaded.
    """
    return await read_loaded_credential_witness(session, wallet_public_id, exchange)


def _fresh_row_ask(
    observed_at: datetime | None, ask: float | None, now: datetime
) -> tuple[datetime, float] | None:
    """Return a valid executable ask when within the stale-mark threshold."""
    if observed_at is None or observed_at.tzinfo is None:
        return None
    if observed_at > now or mark_is_stale(observed_at, now):
        return None
    if ask is None or not math.isfinite(ask) or ask <= 0:
        return None
    return observed_at, ask


def _select_fresher_ask(
    tick_cand: tuple[datetime, float] | None,
    snap_cand: tuple[datetime, float] | None,
) -> float | None:
    """Return the newer fresh ask, breaking timestamp ties conservatively high."""
    if tick_cand is None:
        return None if snap_cand is None else snap_cand[1]
    if snap_cand is None or tick_cand[0] > snap_cand[0]:
        return tick_cand[1]
    if snap_cand[0] > tick_cand[0]:
        return snap_cand[1]
    return max(tick_cand[1], snap_cand[1])


async def _fresh_buy_ask(session: AsyncSession, request: RoundtripRequest) -> float | None:
    """Return the freshest durable ask no older than ``STALENESS_THRESHOLD_SECONDS``.

    Chooses option (b) — market order execution gated against fresh best-ask
    evidence plus fee and buffer — over a plain GTC limit order because
    ``TradeCommand`` carries no IOC time-in-force and ``OneShotRoundtrip`` never
    cancels resting venue orders.
    """
    instrument_id = await instrument_public_id(session, request.instrument, request.exchange)
    if instrument_id is None:
        return None
    snapshot = await session.scalar(
        select(MarketSnapshot).where(
            MarketSnapshot.instrument_public_id == instrument_id,
            MarketSnapshot.known_to == KNOWN_TO_MAX,
        )
    )
    tick = await session.scalar(
        select(Tick)
        .where(
            Tick.instrument_public_id == instrument_id,
            Tick.known_to == KNOWN_TO_MAX,
        )
        .order_by(Tick.timestamp.desc(), Tick.id.desc())
        .limit(1)
    )
    snap_cand = (
        _fresh_row_ask(snapshot.timestamp, snapshot.ask, request.now)
        if snapshot is not None
        else None
    )
    tick_cand = _fresh_row_ask(tick.timestamp, tick.ask, request.now) if tick is not None else None
    return _select_fresher_ask(tick_cand, snap_cand)


async def _bound_ask_price(session: AsyncSession, request: RoundtripRequest) -> float | None:
    """Return the executable ask bound from fresh DB quotes and the poll snapshot."""
    if request.price_source_at is not None and (
        request.price_source_at.tzinfo is None
        or request.price_source_at > request.now
        or mark_is_stale(request.price_source_at, request.now)
    ):
        return None
    if request.ask_price is not None and (
        not math.isfinite(request.ask_price) or request.ask_price <= 0
    ):
        return None
    fresh_ask = await _fresh_buy_ask(session, request)
    if fresh_ask is None:
        return None
    return fresh_ask if request.ask_price is None else max(fresh_ask, request.ask_price)


def required_buy_quote(
    quantity: Decimal, price: float | None, ask_price: float | None = None
) -> Decimal | None:
    """Return the quote balance needed for buy notional, best ask, fee, and buffer.

    Sizes an unpriced market BUY against the worst of reference ``price`` and
    executable ``ask_price`` plus ``BUY_FEE_RATE`` and ``BUY_CASH_BUFFER_RATE``.

    Args:
        quantity: Requested base quantity.
        price: Reference price carried by the signal or poll.
        ask_price: Fresh executable best ask bound when resolved.

    Returns:
        Minimum required free quote balance, or None when inputs are invalid.
    """
    if not quantity.is_finite() or quantity <= 0:
        return None
    if price is None or isinstance(price, bool) or not math.isfinite(price) or price <= 0:
        return None
    bound = Decimal(str(price))
    if ask_price is not None:
        if isinstance(ask_price, bool) or not math.isfinite(ask_price) or ask_price <= 0:
            return None
        bound = max(bound, Decimal(str(ask_price)))
    notional = quantity * bound
    return notional * (Decimal(1) + BUY_FEE_RATE + BUY_CASH_BUFFER_RATE)


async def positive_cash_proof(
    session: AsyncSession,
    request: RoundtripRequest,
    revision: tuple[str, datetime],
) -> bool:
    """Return whether cash-only funds cover the buy best-ask bound, fee, and buffer.

    Requires fresh DB ask evidence (``Tick`` or ``MarketSnapshot`` no older than
    ``STALENESS_THRESHOLD_SECONDS``) at both claim time and admission time so a
    market BUY cannot spend past attested free quote cash.

    Args:
        session: Caller-owned transaction.
        request: Scope, quantity, price, and clock for the current balance evidence.
        revision: Loaded credential public id and timestamp.

    Returns:
        True when the revision is attested, fresh ask evidence exists, and
        venue balances cover the required quote balance with zero base inventory.
    """
    bound_ask = await _bound_ask_price(session, request)
    required = (
        None
        if bound_ask is None
        else required_buy_quote(request.quantity, request.price, bound_ask)
    )
    if required is None:
        return False
    attested_at = await _cash_revision(
        session, request.wallet_public_id, request.exchange, revision
    )
    if attested_at is None:
        return False
    balances = await oneshot_current_cash_balances(
        session, request.wallet_public_id, request.exchange, attested_at, request.now
    )
    return balances is not None and _flat_funded_balances(balances, request.instrument, required)


async def cash_close_allowed(session: AsyncSession, row: OneshotRoundtripJournal) -> bool:
    """Return whether margin and borrow are proven disabled for the loaded revision.

    Args:
        session: Caller-owned transaction.
        row: Journal row pinning the credential revision.

    Returns:
        True when the loaded revision still matches the attested pin and
        no leverage or borrow evidence exists.
    """
    revision = (row.credential_public_id, row.credential_timestamp)
    return await _cash_revision(session, row.wallet_public_id, row.exchange, revision) is not None


async def _cash_revision(
    session: AsyncSession,
    wallet_public_id: str,
    exchange: str,
    revision: tuple[str, datetime],
) -> datetime | None:
    """Return whether the loaded revision is still the pinned cash revision.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full wallet id.
        exchange: Exchange name.
        revision: Public id and timestamp pinned by the journal.

    Returns:
        The attestation time when the witness matches and margin evidence is absent.
    """
    if exchange != ExchangeEnum.KRAKEN.value:
        return None
    witness = await read_loaded_credential_witness(session, wallet_public_id, exchange)
    if witness != revision:
        return None
    attested_at = await cash_attested_at(session, wallet_public_id, revision)
    if attested_at is None:
        return None
    if await oneshot_margin_count(session, wallet_public_id, exchange):
        return None
    anchors = await oneshot_anchor_statuses(session, wallet_public_id, exchange)
    return attested_at if anchors in ([], ["cash"]) else None


def _flat_funded_balances(raw: str, instrument: str, required_quote: Decimal | None = None) -> bool:
    """Return whether the private balance read shows funded quote and zero base.

    Args:
        raw: Persisted native balances from the executor.
        instrument: Native symbol.
        required_quote: Minimum free quote balance required, or None for positive.

    Returns:
        True when free quote satisfies the requirement and base total is zero.
    """
    base = base_asset(instrument)
    quote = quote_asset(instrument)
    if base is None or quote is None:
        return False
    try:
        entries = json.loads(raw, parse_float=Decimal, parse_constant=Decimal)
        if not isinstance(entries, list):
            return False
        balances = {entry["currency"]: entry for entry in entries}
        if len(entries) != len(balances):
            return False
        base_flat = _balance_amount(balances.get(base), "total") == 0
        free_quote = _balance_amount(balances.get(quote), "free")
        if required_quote is None:
            return base_flat and free_quote > 0
        return base_flat and free_quote >= required_quote
    except (ValueError, KeyError, TypeError, ArithmeticError):
        return False


def _balance_amount(entry: Mapping[str, object] | None, field: str) -> Decimal:
    """Read one amount, preferring the exact decimal the executor captured."""
    if entry is None:
        return Decimal(0)
    raw = entry.get(f"{field}_decimal")
    amount = Decimal(raw if isinstance(raw, str) else str(entry[field]))
    if not amount.is_finite():
        raise ValueError("Non-finite native balance.")
    return amount


async def signed_execution_total(
    session: AsyncSession, row: OneshotRoundtripJournal
) -> Decimal | None:
    """Return the signed base total of both legs.

    Args:
        session: Caller-owned transaction.
        row: Journal row with both command ids.

    Returns:
        The signed total, or None when either leg cannot be read.
    """
    total = Decimal(0)
    for public_id, side in (
        (row.buy_command_public_id, "buy"),
        (row.sell_command_public_id, "sell"),
    ):
        command = await command_by_public_id(session, public_id)
        if command is None:
            return None
        for execution in await command_executions(session, command):
            if execution.side != side:
                return None
            signed = execution_size(execution) if side == "buy" else -execution_size(execution)
            total += signed
    return total


_EXECUTION_IDENTITY_LIMIT = 512


def execution_identity(public_ids: list[str]) -> str | None:
    """Return the canonical execution public ids for a consumed buy.

    Args:
        public_ids: Execution public ids that formed the exact buy.

    Returns:
        Ascending ids joined by commas, or None when the identity is missing
        or does not fit the journal column.
    """
    if not public_ids or any(not item for item in public_ids):
        return None
    text = ",".join(sorted(set(public_ids)))
    if len(text) > _EXECUTION_IDENTITY_LIMIT:
        return None
    return text


def persisted_buy_proof(identity: str | None, watermark: int | None) -> tuple[str, int] | None:
    """Return the buy proof stored with a filled buy.

    Args:
        identity: Canonical execution public ids.
        watermark: Checkpoint watermark that consumed the buy's venue events.

    Returns:
        The identity and watermark, or None when either part is missing.
    """
    if identity is None or watermark is None:
        return None
    return identity, watermark
