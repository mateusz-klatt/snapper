"""Seed the durable evidence that the live halt latch reads."""

from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import TypedDict
from typing import Unpack
from uuid import uuid7

import pytest

from snapper.application.engine.service import compute_shard_key
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.application.trade.live_halt_sweep import stop_live_trading
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.types import ExecutionMode
from snapper.core.types import OrderExchange
from snapper.data.models import Instrument
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert

HALT_READ_TEST_BOUND_SECONDS: float = 60.0
"""Halt latch read bound for tests that do not assert the bound itself.

A real SQLite read of the latch can take longer than the two second
production bound on a loaded xdist host, which then refuses the order as
``live_halt_state_unavailable`` and fails a test about something else.
Tests that check the production bound opt out with ``@pytest.mark.halt_read_bound``.
"""


def relax_timeout_defaults(
    monkeypatch: pytest.MonkeyPatch,
    *,
    module_attrs: tuple[tuple[object, str], ...] = (),
    kwarg_defaults: tuple[tuple[Callable[..., object], str], ...] = (),
    bound: float = HALT_READ_TEST_BOUND_SECONDS,
) -> None:
    """Relax module-level and keyword-only timeout defaults, failing clearly if renamed.

    Args:
        monkeypatch: Active pytest monkeypatch fixture.
        module_attrs: Pairs of ``(module, attribute_name)`` to raise to ``bound``.
        kwarg_defaults: Pairs of ``(callable, kwarg_name)`` whose ``__kwdefaults__``
            entry is raised to ``bound``.
        bound: Relaxed timeout value in seconds.

    Raises:
        AssertionError: If any configured timeout attribute or keyword-only default
            no longer exists on its target.
    """
    for module, attr in module_attrs:
        if not hasattr(module, attr):
            raise AssertionError(f"{module!r} is missing timeout attribute {attr!r}")
        monkeypatch.setattr(module, attr, bound)
    for fn, kwarg in kwarg_defaults:
        kwdefaults = getattr(fn, "__kwdefaults__", None)
        if not isinstance(kwdefaults, dict) or kwarg not in kwdefaults:
            raise AssertionError(
                f"{fn.__qualname__} is missing keyword-only timeout default {kwarg!r}"
            )
        monkeypatch.setitem(kwdefaults, kwarg, bound)


HALT_MARKET = "BTC-USD"
HALT_WALLET = "00000000-0000-7000-8000-000000000211"
HALT_INSTRUMENT = "00000000-0000-7000-8000-000000000212"
OWNER_ACTOR = LiveHaltActor("owner", "owner-id", "rest")
SYSTEM_ACTOR = LiveHaltActor("system", "drawdown", "system")


class OrderTerms(TypedDict, total=False):
    """Terms of a stored order that differ from a resting cash sell of one unit.

    Attributes:
        side: Order side.
        quantity: Order quantity.
        status: Durable command status. ``accepted`` also sets a venue id.
        exchange: Execution venue.
        leverage: Margin leverage.
        age: Time since the command was created and last changed.
    """

    side: str
    quantity: float
    status: str
    exchange: OrderExchange
    leverage: int | None
    age: timedelta


class EventFacts(TypedDict, total=False):
    """Facts of a venue event that differ from a buy fill.

    Attributes:
        side: Order side.
        size: Fill size of a fill event.
        event_type: Durable event type.
        total: Cumulative fill the venue reported.
        exchange: Execution venue.
        exec_id: Venue execution id of a fill, unique by default, None for none.
    """

    side: str
    size: float
    exec_id: str | None
    event_type: str
    total: float
    exchange: OrderExchange


def halt_order(client_id: str, **terms: Unpack[OrderTerms]) -> TradeCommand:
    """Build one stored limit order command.

    Args:
        client_id: Venue client id.
        **terms: Terms that differ from the default.

    Returns:
        An unsaved open command version.
    """
    exchange = terms.get("exchange", "kraken")
    status = terms.get("status", "accepted")
    at = datetime.now(UTC) - terms.get("age", timedelta(minutes=30))
    mode: ExecutionMode = "paper" if exchange == "paper" else "live"
    return TradeCommand(
        public_id=str(uuid7()),
        command_type="create",
        shard_key=compute_shard_key(
            instrument=HALT_MARKET,
            exchange=exchange,
            mode=mode,
            wallet_public_id=HALT_WALLET,
            strategy_tag=None,
        ),
        wallet_public_id=HALT_WALLET,
        exchange=exchange,
        instrument=HALT_MARKET,
        mode=mode,
        strategy_id="material-regression",
        client_order_id=client_id,
        venue_client_id=client_id,
        side=terms.get("side", "sell"),
        order_type="limit",
        quantity=terms.get("quantity", 1.0),
        price=100.0,
        leverage=terms.get("leverage"),
        reduce_only=False,
        post_only=False,
        status=status,
        created_at=at,
        exchange_order_id=f"venue-{client_id}" if status == "accepted" else None,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=at,
    )


def halt_event(client_id: str, **facts: Unpack[EventFacts]) -> VenueEvent:
    """Build one durable venue event of an order.

    Args:
        client_id: Venue client id of the order.
        **facts: Facts that differ from the default.

    Returns:
        An unsaved open event version.
    """
    exchange = facts.get("exchange", "kraken")
    now = datetime.now(UTC)
    event_type = facts.get("event_type", "fill_observed")
    return VenueEvent(
        event_type=event_type,
        shard_key=f"{exchange}.{HALT_MARKET}.live",
        exchange=exchange,
        instrument=HALT_MARKET,
        mode="live",
        side=facts.get("side", "buy"),
        client_order_id=client_id,
        fill_price=100.0 if event_type == "fill_observed" else None,
        fill_size=facts.get("size"),
        exec_id=facts.get("exec_id", f"exec-{uuid7()}"),
        cum_fill_size=facts.get("total"),
        wallet_public_id=HALT_WALLET,
        received_at=now,
        timestamp=now,
        session_id=str(uuid7()),
        sequence_id=1,
    )


async def add_rows(repository: SQLAlchemyRepository, *rows: TradeCommand | VenueEvent) -> None:
    """Commit rows one by one, so their ids follow the argument order.

    Args:
        repository: Isolated repository.
        rows: Commands and venue events to store.
    """
    async with repository.session() as session:
        for row in rows:
            session.add(row)
            await session.flush()
        await session.commit()


async def seed_position(
    repository: SQLAlchemyRepository,
    quantity: float,
    *,
    leverage: int | None = None,
    exchange: OrderExchange = "kraken",
    market: str = HALT_MARKET,
) -> None:
    """Open a live position through one order, its fill and the projected position.

    Args:
        repository: Isolated repository.
        quantity: Signed position.
        leverage: Leverage of the opening order.
        exchange: Execution venue.
        market: Native market symbol.
    """
    side = "buy" if quantity > 0 else "sell"
    opening = halt_order(
        "opening",
        side=side,
        quantity=abs(quantity),
        status="filled",
        exchange=exchange,
        leverage=leverage,
    )
    fill = halt_event("opening", side=side, size=abs(quantity), exchange=exchange)
    opening.instrument = fill.instrument = market
    await add_rows(repository, opening, fill)
    now = datetime.now(UTC)
    base, quote = market.split("-")
    symbol_id, session_id = str(uuid7()), str(uuid7())
    async with repository.session() as session:
        session.add_all(
            (
                Symbol(
                    public_id=symbol_id,
                    native_symbol=market,
                    base=base,
                    quote=quote,
                    created_at=now,
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=1,
                ),
                Instrument(
                    public_id=HALT_INSTRUMENT,
                    symbol_public_id=symbol_id,
                    exchange=exchange,
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=2,
                ),
                Position(
                    wallet_public_id=HALT_WALLET,
                    instrument_public_id=HALT_INSTRUMENT,
                    mode="live",
                    quantity=quantity,
                    realized_pnl=0,
                    source_venue_event_id=fill.id,
                    timestamp=now,
                    session_id=session_id,
                    sequence_id=3,
                ),
            )
        )
        await session.commit()


async def seed_cap_reduction_exemption(
    repository: SQLAlchemyRepository, value: str, *, encrypted: bool = False
) -> None:
    """Seed the raw setting in a fresh test database, including unusable values."""
    async with repository.session() as session:
        session.add(
            Setting(
                key=LIVE_CAP_REDUCTION_EXEMPTION,
                value=value,
                category="risk",
                is_encrypted=encrypted,
                timestamp=datetime.now(UTC),
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()


async def set_live_mode(
    repository: SQLAlchemyRepository, value: str, *, encrypted: bool = False
) -> None:
    """Write ``live_trading_mode`` through the temporal writer.

    Args:
        repository: Isolated repository.
        value: Stored mode value.
        encrypted: Stored encryption flag.
    """
    async with repository.session() as session:
        await begin_scd2_write(session)
        await close_and_insert(
            session,
            Setting,
            [Setting.key == "live_trading_mode"],
            {
                "key": "live_trading_mode",
                "value": value,
                "category": "risk",
                "is_encrypted": encrypted,
                "session_id": str(uuid7()),
                "sequence_id": 1,
            },
            datetime.now(UTC),
        )
        await session.commit()


async def stop(
    repository: SQLAlchemyRepository, reason: str = "Operator stop"
) -> LiveHaltSweepReport:
    """Stop live trading through the production entry point.

    Args:
        repository: Isolated repository.
        reason: Stop reason.

    Returns:
        The stop's sweep report.
    """
    return await stop_live_trading(repository, reason, OWNER_ACTOR)
