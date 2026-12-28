"""Refuse to switch off a live strategy that still has something to look after.

A live strategy watches its own stop loss. Disabling or stopping its process
also stops that watch, so a position it holds would stay open without one, and
an order it still has at the venue could open one. The check runs before the
operator's change. It can't rule out a fill that lands right after it.

A config edit takes effect at the next launch. Until then the process looks
after the wallet and markets it was started with, so the check covers those of
every recorded running launch as well as those of the stored config. A live
strategy can't start without that record.

Working orders are read before holdings. An order that fills during the check
is then seen as working or as what it bought, never as neither.
"""

import asyncio
import json
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final

from loguru import logger
from sqlalchemy import ColumnElement
from sqlalchemy import and_
from sqlalchemy import exists
from sqlalchemy import false
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.process_manager.config_resolver import read_current_process_configs
from snapper.application.process_manager.strategy_admission import OWNED_INVENTORY_DUST
from snapper.application.process_manager.strategy_admission import classify_process_config
from snapper.application.process_manager.strategy_admission import live_inventory_scopes
from snapper.application.process_manager.strategy_scope import StrategyScopeError
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.live_halt_store import TERMINAL_COMMAND_STATUSES
from snapper.data.models import AiReview
from snapper.data.models import Control
from snapper.data.models import ProcessRun
from snapper.data.models import Signal
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.data.strategy_inventory import load_open_owned_quantity
from snapper.messaging.infrastructure.publisher import SequenceTracker

OVERRIDE_MESSAGE_TYPE: Final[str] = "live-strategy-override"
EXPOSED: Final[str] = "live_strategy_exposed"
UNAVAILABLE: Final[str] = "live_strategy_exposure_unavailable"
READ_TIMEOUT_SECONDS: Final[float] = 10.0
"""Longest wait for the exposure before it counts as unknown."""

_OPENING_COMMANDS: Final[tuple[str, ...]] = ("create", "submit", "replace")
_WAY_OUT: Final[str] = (
    "Close the position and cancel its orders first, "
    "or repeat the request with override_live_guard=true"
)


class StrategyGuardError(Exception):
    """A live strategy can't be switched off without an explicit override."""

    def __init__(self, code: str, problem: str) -> None:
        """Attach the machine-readable code to the instruction for the operator.

        Args:
            code: ``live_strategy_exposed`` or ``live_strategy_exposure_unavailable``.
            problem: What the check found.
        """
        self.code = code
        super().__init__(f"{problem}. {_WAY_OUT}.")


@dataclass(frozen=True, slots=True)
class OperatorAction:
    """One request to switch a strategy process off.

    Attributes:
        name: Process name.
        action: ``disable`` or ``stop``.
        operator: Authenticated user name.
        override: Whether the operator accepts an unwatched position.
    """

    name: str
    action: str
    operator: str
    override: bool


@dataclass(slots=True)
class StrategyExposure:
    """What one live strategy still has open.

    Attributes:
        holdings: Quantity per instrument, as exact text. The wallet is named
            too when more than one is involved.
        commands: Client order ID of every order command that has not ended,
            by the ID of the command.
        wallets: Resolved IDs of the wallets that were read.
    """

    holdings: dict[str, str] = field(default_factory=dict)
    commands: dict[str, str] = field(default_factory=dict)
    wallets: list[str] = field(default_factory=list)

    @property
    def orders(self) -> list[str]:
        """List the orders that have not ended.

        Returns:
            Their client order IDs, each one once.
        """
        return sorted(set(self.commands.values()))

    @property
    def problem(self) -> str | None:
        """Describe the exposure.

        Returns:
            What is open, or ``None`` when nothing is.
        """
        parts = [f"holds {quantity} {name}" for name, quantity in self.holdings.items()]
        if self.orders:
            parts.append(f"has {len(self.orders)} working order(s)")
        return " and ".join(parts) or None


async def _owned_quantity(
    session: AsyncSession, scope: StrategyInventoryScope, now: datetime
) -> Decimal:
    """Read what the strategy bought and still holds, zero for an unknown instrument."""
    try:
        return await load_open_owned_quantity(session, scope, now)
    except NoResultFound:
        return Decimal(0)


async def _working_orders(session: AsyncSession, scope: StrategyInventoryScope) -> dict[str, str]:
    """Read the strategy order commands on the scope's market that have not ended.

    Each one counts, whoever sent it, because not every order says which
    strategy that was. ``drop_foreign_orders`` removes those that do. The
    result has the client order ID by command ID, because a client order ID
    alone isn't unique.
    """
    rows = await session.execute(
        select(TradeCommand.public_id, TradeCommand.client_order_id).where(
            TradeCommand.wallet_public_id == scope.wallet_public_id,
            TradeCommand.exchange == scope.exchange,
            TradeCommand.instrument == scope.instrument,
            TradeCommand.mode == ExecutionModeEnum.LIVE.value,
            TradeCommand.source_surface == "strategy",
            TradeCommand.command_type.in_(_OPENING_COMMANDS),
            TradeCommand.status.not_in(TERMINAL_COMMAND_STATUSES),
            where_current_revision(TradeCommand.known_to),
        )
    )
    return dict(rows.all())


def _names(scope: StrategyInventoryScope) -> ColumnElement[bool]:
    """Match an order on the scope's market whose signal or AI review names the strategy."""
    if scope.strategy_name is None:
        named = exists().where(
            AiReview.public_id == TradeCommand.ai_review_public_id,
            AiReview.strategy_public_id == scope.strategy_public_id,
        )
    else:
        named = exists().where(
            Signal.public_id == TradeCommand.signal_public_id,
            where_current_revision(Signal.known_to),
            Signal.strategy_name == scope.strategy_name,
        )
    return and_(
        TradeCommand.wallet_public_id == scope.wallet_public_id,
        TradeCommand.exchange == scope.exchange,
        TradeCommand.instrument == scope.instrument,
        named,
    )


async def _matching_commands(
    session: AsyncSession, commands: list[str], conditions: list[ColumnElement[bool]]
) -> set[str]:
    """Select those of the commands that meet at least one condition."""
    rows = await session.scalars(
        select(TradeCommand.public_id).where(
            TradeCommand.public_id.in_(commands),
            where_current_revision(TradeCommand.known_to),
            or_(false(), *conditions),
        )
    )
    return set(rows)


def _label(scopes: set[StrategyInventoryScope], wallet: str, instrument: str) -> str:
    """Name a holding, with its wallet when the scopes span several."""
    several = len({scope.wallet_public_id for scope in scopes}) > 1
    return f"{instrument} (wallet {wallet})" if several else instrument


async def _short_positions(
    repository: SQLAlchemyRepository, scopes: set[StrategyInventoryScope], now: datetime
) -> dict[str, str]:
    """Read short positions on the strategy's markets, which owned buys never show."""
    markets = {(scope.wallet_public_id, scope.exchange, scope.instrument) for scope in scopes}
    wallets = sorted({scope.wallet_public_id for scope in scopes})
    return {
        _label(scopes, str(row["wallet_public_id"]), row["instrument"]): str(row["quantity"])
        for row in await repository.get_positions(now, wallet_public_ids=wallets)
        if (row["wallet_public_id"], row["exchange"], row["instrument"]) in markets
        and row["mode"] == ExecutionModeEnum.LIVE.value
        and Decimal(str(row["quantity"])) < -OWNED_INVENTORY_DUST
    }


def _is_live(name: str, config: JsonObject) -> bool:
    """Tell a live strategy from paper and core processes."""
    parameters = classify_process_config(name, config).parameters
    return (
        parameters is not None
        and parameters.get("exchange", ExchangeEnum.PAPER) != ExchangeEnum.PAPER
    )


def is_scoped_live(name: str, config: JsonObject) -> bool:
    """Tell a live strategy with a wallet from paper, core and unscoped configs.

    Args:
        name: Process name.
        config: Process config.

    Returns:
        Whether the config trades a wallet with real money.
    """
    parameters = config.get("parameters")
    return (
        _is_live(name, config)
        and isinstance(parameters, dict)
        and bool(parameters.get("wallet_public_id"))
    )


async def read_live_configs(
    repository: SQLAlchemyRepository, name: str, config: JsonObject
) -> list[JsonObject]:
    """Collect the live configs in force: the stored one and that of each running launch.

    Only a strategy has to say what it was started with. A task may record its
    run in any shape, and it holds nothing. A run counts as one of a strategy if
    the stored config is a strategy now, or was one when the run started.

    Args:
        repository: Repository holding the process runs.
        name: Process name.
        config: Stored process config.

    Returns:
        Every live config among them, empty when the process isn't live.

    Raises:
        StrategyScopeError: A running launch of a strategy doesn't say what it
            was started with, or trades live without naming its wallet.
    """
    async with repository.session() as session:
        launches = await session.execute(
            select(ProcessRun.role, ProcessRun.parameters).where(
                ProcessRun.process_name == name,
                ProcessRun.status == ProcessRunStatusEnum.RUNNING.value,
                where_current_revision(ProcessRun.known_to),
            )
        )
    is_strategy = classify_process_config(name, config).treat_as_strategy
    configs = [config]
    for role, launch in launches:
        parameters = (launch or {}).get("parameters")
        if not isinstance(parameters, dict):
            if is_strategy or role == ProcessRoleEnum.STRATEGY.value:
                raise StrategyScopeError("a running launch has no recorded parameters")
            continue
        launched: JsonObject = {**config, "parameters": parameters}
        if _is_live(name, launched) and not parameters.get("wallet_public_id"):
            raise StrategyScopeError("a running live launch names no wallet")
        configs.append(launched)
    return [candidate for candidate in configs if is_scoped_live(name, candidate)]


async def resolve_scopes(
    repository: SQLAlchemyRepository, name: str, configs: list[JsonObject]
) -> set[StrategyInventoryScope]:
    """Resolve the wallets and markets of a strategy's live configs.

    Args:
        repository: Repository holding the wallets.
        name: Process name.
        configs: Live configs whose wallets and markets count.

    Returns:
        One scope per wallet and market.

    Raises:
        StrategyScopeError: The wallet or market of a config can't be resolved.
    """
    scopes: set[StrategyInventoryScope] = set()
    for config in configs:
        resolved = await live_inventory_scopes(repository, name, config, datetime.now(UTC))
        if not resolved:
            raise StrategyScopeError("wallet or market can't be resolved")
        scopes |= resolved
    return scopes


async def read_exposure(
    repository: SQLAlchemyRepository, name: str, configs: list[JsonObject]
) -> StrategyExposure:
    """Read everything the live strategy still has open.

    Args:
        repository: Repository holding configs, orders and fills.
        name: Process name.
        configs: Live configs whose wallets and markets count.

    Returns:
        What is open.

    Raises:
        StrategyScopeError: The wallet or market of the strategy can't be resolved.
    """
    scopes = await resolve_scopes(repository, name, configs)
    ordered = sorted(scopes, key=lambda item: (item.instrument, item.wallet_public_id))
    commands: dict[str, str] = {}
    async with repository.session() as session:
        for scope in ordered:
            commands |= await _working_orders(session, scope)
    now = datetime.now(UTC)
    exposure = StrategyExposure(
        holdings=await _short_positions(repository, scopes, now),
        commands=commands,
        wallets=sorted({scope.wallet_public_id for scope in scopes}),
    )
    async with repository.session() as session:
        for scope in ordered:
            owned = await _owned_quantity(session, scope, now)
            if owned > OWNED_INVENTORY_DUST:
                label = _label(scopes, scope.wallet_public_id, scope.instrument)
                exposure.holdings[label] = str(owned)
    return exposure


async def drop_foreign_orders(
    repository: SQLAlchemyRepository,
    exposure: StrategyExposure,
    own: set[StrategyInventoryScope],
    others: set[StrategyInventoryScope],
) -> None:
    """Remove the working orders that are known to belong to somebody else.

    Such an order comes from an execution plan, or its signal or AI review
    names one of the other strategies on the same wallet and market, and not
    this one. An order that names nobody, or a strategy that isn't among the
    others, stays.

    The guard doesn't call this. It refuses to switch a strategy off while
    any strategy order is open on its market.

    Args:
        repository: Repository holding orders, signals and reviews.
        exposure: What the strategy has open. Its commands are changed in place.
        own: What names the strategy itself, per wallet and market.
        others: The same of the other strategies, as far as their checks cover it.
    """
    foreign = [TradeCommand.plan_public_id.is_not(None), *map(_names, others)]
    commands = [*exposure.commands]
    async with repository.session() as session:
        dropped = await _matching_commands(session, commands, foreign)
        dropped -= await _matching_commands(session, commands, [*map(_names, own)])
    for command in dropped:
        del exposure.commands[command]


async def _record_override(
    repository: SQLAlchemyRepository,
    action: OperatorAction,
    refusal: StrategyGuardError,
    exposure: StrategyExposure | None,
) -> None:
    """Keep who switched off which exposure, before it happens."""
    evidence: JsonObject = {
        "process": action.name,
        "operator": action.operator,
        "code": refusal.code,
        "holdings": dict(exposure.holdings) if exposure else None,
        "working_orders": list(exposure.orders) if exposure else None,
    }
    tracker = SequenceTracker()
    async with repository.session() as session:
        session.add(
            Control(
                transport="rest",
                direction="inbound",
                message_type=OVERRIDE_MESSAGE_TYPE,
                outcome="ok",
                detail=action.action,
                payload=json.dumps(evidence, sort_keys=True),
                session_id=tracker.session_id,
                sequence_id=tracker.next_sequence("rest.control"),
                timestamp=datetime.now(UTC),
            )
        )
        await session.commit()


async def guard_live_strategy(repository: SQLAlchemyRepository, action: OperatorAction) -> None:
    """Refuse to switch off a live strategy that holds a position or has open orders.

    An exposure that can't be read counts as unknown and is refused as well.
    With the override the action may go ahead, and what was open is recorded.

    Args:
        repository: Repository holding configs, orders and fills.
        action: The operator's request.

    Raises:
        StrategyGuardError: The strategy is exposed, or its exposure is
            unknown, and the operator did not override the guard.
    """
    exposure: StrategyExposure | None = None
    try:
        async with asyncio.timeout(READ_TIMEOUT_SECONDS):
            config = (await read_current_process_configs(repository)).get(action.name)
            if config is None:
                return
            configs = await read_live_configs(repository, action.name, config)
            if not configs:
                return
            exposure = await read_exposure(repository, action.name, configs)
    except Exception as exc:
        logger.warning("Live strategy guard can't read '{}': {!r}", action.name, exc)
        refusal = StrategyGuardError(
            UNAVAILABLE, f"What live strategy '{action.name}' still has open is unknown"
        )
    else:
        if exposure.problem is None:
            return
        refusal = StrategyGuardError(EXPOSED, f"Live strategy '{action.name}' {exposure.problem}")
    if not action.override:
        raise refusal
    await _record_override(repository, action, refusal, exposure)
