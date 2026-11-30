"""Clock-free durable evidence for one one-shot round trip."""

import json
from decimal import Decimal

from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.oneshot_roundtrip.constants import LIVE_TRADING_MODE_KEY
from snapper.application.oneshot_roundtrip.constants import OPEN_ORDER_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_COMMAND_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_ORDER_STATUSES
from snapper.application.oneshot_roundtrip.constants import TERMINAL_VENUE_STATUSES
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.data.models import Execution
from snapper.data.models import InstrumentSpec
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import WalletCredential
from snapper.data.repository import OneshotScope
from snapper.data.repository import oneshot_anchor_statuses
from snapper.data.repository import oneshot_halt_count
from snapper.data.repository import oneshot_instrument_ids
from snapper.data.repository import oneshot_live_command_count
from snapper.data.repository import oneshot_live_order_count
from snapper.data.repository import oneshot_live_venue_count
from snapper.data.repository import oneshot_margin_count
from snapper.data.repository import oneshot_max_venue_event_id
from snapper.data.repository import oneshot_open_checkpoints
from snapper.data.repository import oneshot_open_commands
from snapper.data.repository import oneshot_open_credentials
from snapper.data.repository import oneshot_open_executions
from snapper.data.repository import oneshot_open_orders
from snapper.data.repository import oneshot_open_specs
from snapper.data.repository import oneshot_setting_values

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
    base, separator, quote = instrument.partition("-")
    if separator != "-" or not base or not quote or "-" in quote:
        return None
    return quote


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


async def active_credential(
    session: AsyncSession, wallet_public_id: str, exchange: str
) -> WalletCredential | None:
    """Return the one open credential for a wallet and exchange.

    Args:
        session: Caller-owned transaction.
        wallet_public_id: Full wallet id.
        exchange: Exchange name.

    Returns:
        The open credential, or None when the revision is missing or ambiguous.
    """
    rows = await oneshot_open_credentials(session, wallet_public_id, exchange)
    if len(rows) != 1:
        return None
    return rows[0]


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
    return bool(await oneshot_live_venue_count(session, scope, exclude_command_id, _VENUE_TERMINAL))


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
    if len(checkpoints) != 1 or not _checkpoint_is_flat(checkpoints[0]):
        return True
    return await scope_has_foreign_live(session, request, None)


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


def fills_are_exact(executions: list[Execution], quantity: Decimal, quote: str, side: str) -> str:
    """Classify exact quote-fee fills for one terminal command.

    Args:
        executions: Fills attributed to the command.
        quantity: Requested base quantity.
        quote: Quote asset that must carry the fee.
        side: Expected fill side.

    Returns:
        ``ready`` or an incident reason.
    """
    mismatched = any(
        execution.status != "filled" or execution.side != side for execution in executions
    )
    if not executions or mismatched:
        return "partial-fill"
    expected = quote.casefold()
    if any(execution.fee_asset.casefold() != expected for execution in executions):
        return "fee-asset"
    total = sum((execution_size(execution) for execution in executions), Decimal(0))
    if total != quantity:
        return "quantity-mismatch" if total > quantity else "partial-fill"
    return "ready"


async def watermark_ready(
    session: AsyncSession, command_public_id: str, checkpoint: TradeProjectionCheckpoint | None
) -> bool:
    """Return whether the checkpoint has consumed the command's events.

    Args:
        session: Caller-owned transaction.
        command_public_id: Command whose events must be consumed.
        checkpoint: Open checkpoint for the scope.

    Returns:
        True when the watermark is present and at least the newest event id.
    """
    if checkpoint is None or checkpoint.last_venue_event_id is None:
        return False
    newest = await oneshot_max_venue_event_id(session, command_public_id)
    return newest is not None and int(checkpoint.last_venue_event_id) >= newest


async def cash_close_allowed(session: AsyncSession, row: OneshotRoundtripJournal) -> bool:
    """Return whether margin and borrow are proven disabled for this credential.

    Args:
        session: Caller-owned transaction.
        row: Journal row pinning the credential revision.

    Returns:
        True when the open anchor is cash and no leverage or borrow evidence exists.
    """
    credential = await active_credential(session, row.wallet_public_id, row.exchange)
    if credential is None:
        return False
    same_revision = (
        credential.public_id == row.credential_public_id
        and credential.timestamp == row.credential_timestamp
    )
    if not same_revision:
        return False
    if await oneshot_margin_count(session, row.wallet_public_id, row.exchange):
        return False
    anchors = await oneshot_anchor_statuses(session, row.wallet_public_id, row.exchange)
    return len(anchors) == 1 and anchors[0] == "cash"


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
