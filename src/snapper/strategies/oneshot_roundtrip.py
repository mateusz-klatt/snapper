"""Buy one configured quantity and sell it once.

The poll claims each leg in the journal before publishing the committed
signal. A lost publish is not retried. The strategy does not cancel venue
orders and does not submit a replacement after an incident. It asks the notify
service to tell the wallet's owners when an incident may leave a position open.
"""

import asyncio
import contextlib
import math
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import zmq
from loguru import logger

from snapper.application.engine.service import compute_shard_key
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.oneshot_roundtrip.constants import PHASE_DONE
from snapper.application.oneshot_roundtrip.constants import acceptable_price
from snapper.application.oneshot_roundtrip.constants import fresh_venue_time
from snapper.application.oneshot_roundtrip.evidence import active_spec
from snapper.application.oneshot_roundtrip.records import PriceSnapshot
from snapper.application.oneshot_roundtrip.records import PublishedSignal
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.application.oneshot_roundtrip.records import SignalIds
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.oneshot_roundtrip.workflow import refuse_oneshot_signal
from snapper.config.settings import get_bootstrap_settings
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import MarketDataTypeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSideEnum
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.database_outage import database_outage_boundary
from snapper.data.models import oneshot_journal_amounts
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import get_repository
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.data import TradeData
from snapper.messaging.topics.builders import parse_market_topic
from snapper.strategies.base import BaseStrategy
from snapper.strategies.base import StrategyConfig
from snapper.strategies.decorators import create_strategy_process
from snapper.strategies.decorators import register_strategy

_DEFAULT_QUANTITY = 0.00006
_OUTAGE_RETRY_S = 5.0
_OUTAGE_ALERT_POLLS = 12
_WAIT_LOG_PAUSE = timedelta(minutes=1)
"""Pause between two log lines with the same reason to wait."""


def configured_quantity(value: object) -> Decimal:
    """Parse a positive base quantity of at most one.

    Args:
        value: Raw ``params.quantity`` value.

    Returns:
        The exact decimal quantity.

    Raises:
        ValueError: The value is not a finite number in ``(0, 1]``.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("quantity must be a number")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("quantity must be finite")
    quantity = Decimal(str(value))
    if quantity <= 0 or quantity > 1:
        raise ValueError("quantity must be greater than zero and at most one")
    return quantity


def _poll_interval(value: object) -> float:
    """Return a positive poll interval in seconds.

    Args:
        value: Raw interval, or None for the default.

    Returns:
        The interval in seconds.

    Raises:
        ValueError: The interval is not a positive finite number.
    """
    if value is None:
        return 1.0
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("poll interval must be a number")
    interval = float(value)
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("poll interval must be positive")
    return interval


def _live_market_input(topic: str, instrument: str, exchange: str) -> bool:
    """Return whether a topic is a live tick or trade for one instrument.

    Args:
        topic: Configured input topic.
        instrument: The single output instrument.
        exchange: Venue the topic must name.

    Returns:
        True when the topic is a live tick or trade for that venue and instrument.
    """
    if StrategyConfig._is_paper_or_replay(topic):
        return False
    parsed = parse_market_topic(topic)
    if parsed is None or parsed.exchange != exchange or parsed.instrument != instrument:
        return False
    return parsed.data_type in {MarketDataTypeEnum.TICKS, MarketDataTypeEnum.TRADES}


def _positive_price(value: float | None) -> float | None:
    """Return a finite positive price.

    Args:
        value: Candidate price.

    Returns:
        The price, or None when it cannot be used.
    """
    if value is None or not math.isfinite(value) or value <= 0:
        return None
    return value


@register_strategy("OneShotRoundtrip")
@create_strategy_process(
    process_name="oneshot_roundtrip",
    default_config={
        "name": "oneshot_roundtrip",
        "inputs": ["market.kraken.BTC-EUR.ticks", "market.kraken.BTC-EUR.trades"],
        "outputs": ["BTC-EUR"],
        "exchange": ExchangeEnum.KRAKEN,
        "params": {"quantity": _DEFAULT_QUANTITY},
        "wallet_public_id": "",
        "operator_public_id": "",
        "max_order_base_qty": _DEFAULT_QUANTITY,
    },
)
class OneShotRoundtrip(BaseStrategy):
    """Buy one lot-aligned quantity and sell that quantity once."""

    EXCLUDED_FROM_BACKTEST = True
    SUPPORTS_MISSING_CANDLE_ALERT = False

    def __init__(self, config: StrategyConfig) -> None:
        """Validate the round trip and keep publication owned by the poll.

        Args:
            config: Strategy configuration.

        Raises:
            ValueError: The venue, quantity, cap, or inputs cannot host one live run.
        """
        super().__init__(config)
        self._quantity = configured_quantity(self.params.get("quantity"))
        cap = self.config.max_order_base_qty
        if isinstance(cap, bool) or not isinstance(cap, int | float):
            raise ValueError("max_order_base_qty must be a number")
        self._cap = Decimal(str(cap))
        if self._cap < self._quantity:
            raise ValueError("max_order_base_qty must be at least the configured quantity")
        oneshot_journal_amounts(self._quantity, self._cap)
        if self.exchange != ExchangeEnum.KRAKEN or len(self.outputs) != 1:
            raise ValueError("one-shot round trip requires one Kraken instrument")
        if not all(
            _live_market_input(topic, self.outputs[0], str(self.exchange)) for topic in self.inputs
        ):
            raise ValueError("one-shot round trip requires live ticks or trades for its output")
        self._poll_interval = _poll_interval(self.params.get("poll_interval_seconds"))
        self._lock = asyncio.Lock()
        self._price: PriceSnapshot | None = None
        self._quote: PriceSnapshot | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._logged_done = False
        self._logged_waits: dict[str, datetime] = {}
        self._clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    def reasserts_targets(self) -> bool:
        """Keep target reassertion off so a dropped signal is not repeated.

        Returns:
            Always False.
        """
        return False

    def required_candle_history(self) -> int:
        """Skip candle warm-up.

        Returns:
            Zero bars.
        """
        return 0

    async def reset(self) -> None:
        """Drop the price snapshot.

        The journal is durable and is not cleared by a reset.
        """
        async with self._lock:
            self._price = None
            self._quote = None

    async def on_tick(self, instrument: str, tick: TickData) -> None:
        """Remember a live tick and return no target.

        Args:
            instrument: Topic instrument.
            tick: Tick payload.
        """
        async with self._lock:
            self._remember(instrument, _tick_snapshot(tick))

    async def on_trade(self, instrument: str, trade: TradeData) -> None:
        """Remember a live trade and return no target.

        Args:
            instrument: Topic instrument.
            trade: Trade payload.
        """
        async with self._lock:
            self._remember(instrument, _trade_snapshot(trade))

    async def start(self) -> None:
        """Require identity and a real spot spec, then supervise the poll.

        Raises:
            ValueError: The wallet, operator, or instrument spec is not ready.
        """
        if not self.config.wallet_public_id or not self.config.operator_public_id:
            raise ValueError("one-shot round trip requires a wallet and an operator")
        with database_outage_boundary():
            await self._require_spec()
        await super().start()
        self._poll_task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
        """Join the poll before the base class closes its sockets."""
        task = self._poll_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await super().stop()

    async def _poll_loop(self) -> None:
        """Advance the journal until the process stops, waiting out a database outage.

        An unreachable database is not a strategy failure. The next poll that
        reaches it reads the journal row again, as a restarted process would,
        so a claim that did commit is observed and never made twice.

        Raises:
            RoundtripStoreError: The journal transaction failed for another
                reason. The process supervisor restarts the strategy, which
                then observes the committed row instead of claiming again.
        """
        failures = 0
        while self._running:
            try:
                with database_outage_boundary():
                    async with self._lock:
                        await self._poll_once()
            except DatabaseUnavailableError as error:
                failures += 1
                self._log_outage(failures, error)
                await asyncio.sleep(max(self._poll_interval, _OUTAGE_RETRY_S))
                continue
            if failures:
                logger.info("One-shot round trip {} reached the database again", self.name)
                failures = 0
            await asyncio.sleep(self._poll_interval)

    def _log_outage(self, failures: int, error: DatabaseUnavailableError) -> None:
        """Warn about the first failed poll, then report an error at intervals.

        Args:
            failures: Consecutive polls that could not reach the database.
            error: The outage reported by the latest poll.
        """
        if failures == 1:
            logger.warning("One-shot round trip {} waits for the database: {}", self.name, error)
        elif failures % _OUTAGE_ALERT_POLLS == 0:
            logger.error(
                "One-shot round trip {} still waits for the database after {} polls: {}",
                self.name,
                failures,
                error,
            )

    async def _poll_once(self) -> None:
        """Advance one journal step and publish only a committed envelope."""
        repository, request = self._repository(), self._request()
        result = await advance_oneshot(repository, request)
        if result.phase == PHASE_DONE and result.outcome is not None and not self._logged_done:
            logger.info("One-shot round trip {} finished: {}", self.name, result.outcome)
            self._logged_done = True
            if result.open_incident is not None:
                await self._report_open_incident(result.open_incident)
        if result.waiting is not None:
            self._log_wait(result.phase, result.waiting, request.now)
        if result.envelope is not None:
            await self._publish(result.envelope, repository, request.shard_key)

    def _log_wait(self, phase: str | None, reason: str, now: datetime) -> None:
        """Say at intervals why the next leg is not claimed, once a minute for each reason.

        Args:
            phase: Journal phase, or None before the buy.
            reason: Short reason from the poll.
            now: Time of the poll.
        """
        leg = "buy" if phase is None else "sell"
        logged = self._logged_waits.get(f"{leg}:{reason}")
        if logged is not None and now - logged < _WAIT_LOG_PAUSE:
            return
        self._logged_waits[f"{leg}:{reason}"] = now
        logger.info("One-shot round trip {} waits to {}: {}", self.name, leg, reason)

    async def _report_open_incident(self, reason: str) -> None:
        """Ask the notify service to tell the owners that nothing closes the position any more.

        The send never waits, and a failed report leaves the journal as it is.

        Args:
            reason: Incident reason from the journal.
        """
        logger.error("One-shot round trip {} may leave a position open: {}", self.name, reason)
        if self.msg_publisher is None:
            return
        tracker = self.msg_publisher.tracker
        try:
            page = StrategyCloseRefusedPage(
                sequence_id=tracker.next_sequence(STRATEGY_CLOSE_REFUSED_TOPIC),
                public_id=str(uuid7()),
                timestamp=self._clock(),
                session_id=tracker.session_id,
                strategy_name=self.name,
                wallet_public_id=self.config.wallet_public_id,
                exchange=str(self.exchange),
                instrument=self.outputs[0],
                reason=reason,
            )
            await self.msg_publisher.send(STRATEGY_CLOSE_REFUSED_TOPIC, page, flags=zmq.NOBLOCK)
        except Exception as exc:
            logger.error("Could not report a one-shot incident: {}", type(exc).__name__)

    async def _require_spec(self) -> None:
        """Refuse to start when the spot minimum and increment are unknown.

        Raises:
            ValueError: No single open spot spec accepts the configured quantity.
        """
        repository = self._repository()
        async with repository.session() as session:
            spec = await active_spec(session, self._request())
        if spec is None:
            raise ValueError("one-shot round trip requires a spot minimum and increment")

    def _repository(self) -> SQLAlchemyRepository:
        """Return the process repository.

        Returns:
            The SQLAlchemy repository.

        Raises:
            ValueError: The configured repository cannot store the journal.
        """
        repository = get_repository(get_bootstrap_settings().db_url)
        if not isinstance(repository, SQLAlchemyRepository):
            raise ValueError("one-shot round trip requires the SQL repository")
        return repository

    def _request(self) -> RoundtripRequest:
        """Build the poll request from the latest acceptable price.

        Returns:
            The request for this poll.
        """
        now = self._clock()
        price = acceptable_price(
            self._price, now, exchange=str(self.exchange), instrument=self.outputs[0]
        )
        source_at = None if self._price is None or price is None else self._price.source_at
        quote = self._quote
        if quote is not None and acceptable_price(quote, now) is None:
            quote = None
        return RoundtripRequest(
            strategy_name=self.name,
            exchange=str(self.exchange),
            instrument=self.outputs[0],
            wallet_public_id=self.config.wallet_public_id,
            operator_public_id=self.config.operator_public_id,
            quantity=self._quantity,
            cap=self._cap,
            price=price,
            now=now,
            allow_publish=self.msg_publisher is not None,
            signal_ids=self._signal_ids,
            shard_key=compute_shard_key(
                instrument=self.outputs[0],
                exchange=self.exchange,
                mode=ExecutionModeEnum.LIVE,
                wallet_public_id=self.config.wallet_public_id,
                strategy_tag=None,
            ),
            price_source_at=source_at,
            ask_price=None if quote is None else quote.ask,
            ask_source_at=None if quote is None else quote.source_at,
        )

    def _signal_ids(self) -> SignalIds:
        """Allocate a signal identity before its claim commits.

        Returns:
            The public id and bus coordinates published after commit.
        """
        topic = self._signal_topic_for(self.outputs[0])
        tracker = self.msg_publisher.tracker if self.msg_publisher is not None else self._tracker
        return SignalIds(str(uuid7()), tracker.session_id, tracker.next_sequence(topic))

    async def _publish(
        self, envelope: PublishedSignal, repository: SQLAlchemyRepository, shard_key: str
    ) -> None:
        """Publish one committed signal without storing it again.

        Args:
            envelope: The envelope returned after the claim committed.
            repository: Repository that owns the committed claim.
            shard_key: Pinned shard of the poll that committed the envelope.
        """
        if self.msg_publisher is None:
            logger.error("One-shot round trip {} lost its publisher after commit", self.name)
            return
        exchange = _order_exchange(envelope.exchange)
        if exchange is None:
            logger.error(
                "One-shot round trip {} refused a non-order venue before publish", self.name
            )
            return
        if not self._price_is_fresh(envelope):
            logger.error("One-shot round trip {} price was stale before publish", self.name)
            await refuse_oneshot_signal(
                repository,
                SignalRefusal(
                    strategy_name=self.name,
                    signal_public_id=envelope.public_id,
                    wallet_public_id=envelope.wallet_public_id,
                    exchange=envelope.exchange,
                    instrument=envelope.instrument,
                    shard_key=shard_key,
                    reason="price-stale",
                ),
            )
            return
        try:
            await self.msg_publisher.send(
                self._signal_topic_for(envelope.instrument),
                self._signal_payload(envelope, exchange),
            )
        except Exception:
            logger.exception("One-shot round trip {} publish failed", self.name)

    def _price_is_fresh(self, envelope: PublishedSignal) -> bool:
        """Return whether the committed price is still the fresh venue price.

        Args:
            envelope: The envelope returned after the claim committed.

        Returns:
            True when the snapshot still names the envelope and is inside the age limit.
        """
        if self._price is None or self._price.source_at != envelope.source_at:
            return False
        now = self._clock()
        if envelope.ask_source_at is not None and not fresh_venue_time(envelope.ask_source_at, now):
            return False
        fresh = acceptable_price(
            self._price,
            now,
            exchange=envelope.exchange,
            instrument=envelope.instrument,
        )
        return fresh is not None and fresh == envelope.price

    def _signal_payload(self, envelope: PublishedSignal, exchange: OrderExchange) -> SignalData:
        """Build the bus payload from the committed envelope.

        Args:
            envelope: The envelope returned after the claim committed.
            exchange: Order venue named by that envelope.

        Returns:
            The signal for the envelope's scope.
        """
        return SignalData(
            public_id=envelope.public_id,
            timestamp=envelope.fired_at,
            session_id=envelope.session_id,
            sequence_id=envelope.sequence_id,
            instrument=envelope.instrument,
            side=TradeSideEnum.BUY,
            strength=envelope.strength,
            reason=envelope.reason,
            price=envelope.price,
            exchange=exchange,
            strategy_name=self.name,
            fired_at=envelope.fired_at,
            wallet_public_id=envelope.wallet_public_id,
            operator_public_id=envelope.operator_public_id or None,
            origin="live",
        )

    def _remember(self, instrument: str, snapshot: PriceSnapshot | None) -> None:
        """Store the latest price snapshot for the output instrument.

        Args:
            instrument: Topic instrument.
            snapshot: Fresh snapshot, or None when the frame has no usable price.
        """
        if snapshot is None or instrument != self.outputs[0]:
            return
        if snapshot.instrument != self.outputs[0] or snapshot.venue != str(self.exchange):
            return
        self._price = snapshot
        if snapshot.ask is not None and acceptable_price(snapshot, self._clock()) is not None:
            if self._quote is None or snapshot.source_at >= self._quote.source_at:
                self._quote = snapshot


def _order_exchange(value: str) -> OrderExchange | None:
    """Return the envelope venue when it can accept an order.

    Args:
        value: Exchange stored on the committed envelope.

    Returns:
        The order exchange, or None when the name cannot place an order.
    """
    venues: dict[str, OrderExchange] = {
        ExchangeEnum.PAPER: ExchangeEnum.PAPER,
        ExchangeEnum.KRAKEN: ExchangeEnum.KRAKEN,
        ExchangeEnum.KRAKEN_FUTURES: ExchangeEnum.KRAKEN_FUTURES,
        ExchangeEnum.WALUTOMAT: ExchangeEnum.WALUTOMAT,
    }
    return venues.get(value)


def _snapshot(
    price: float | None,
    source_at: datetime,
    frame: tuple[str, bool, str, str],
    replay: tuple[datetime | None, datetime | None],
    *,
    ask: float | None = None,
) -> PriceSnapshot | None:
    """Build a snapshot when the price is finite and positive.

    Args:
        price: Candidate price.
        source_at: Venue time of the frame.
        frame: Origin, delayed flag, payload venue, and payload instrument.
        replay: Replay window start and end. Either side may be absent.
        ask: Optional executable best ask carried on tick updates.

    Returns:
        The snapshot, or None when the price cannot be used.
    """
    usable = _positive_price(price)
    if usable is None:
        return None
    origin, delayed, venue, instrument = frame
    return PriceSnapshot(
        price=usable,
        source_at=source_at,
        received_at=datetime.now(UTC),
        origin=origin,
        delayed=delayed,
        replay_window_start=replay[0],
        replay_window_end=replay[1],
        venue=venue,
        instrument=instrument,
        ask=_positive_price(ask),
    )


def _tick_snapshot(tick: TickData) -> PriceSnapshot | None:
    """Build a snapshot from a tick's last price or quote midpoint.

    Args:
        tick: Tick payload.

    Returns:
        The snapshot, or None when the tick has no venue time or usable price.
    """
    if tick.source_at is None:
        return None
    price = _positive_price(tick.last) or _positive_price(_mid(tick.bid, tick.ask))
    return _snapshot(
        price,
        tick.source_at,
        (tick.origin, tick.is_delayed, str(tick.exchange), tick.instrument),
        (tick.replay_window_start, tick.replay_window_end),
        ask=tick.ask,
    )


def _trade_snapshot(trade: TradeData) -> PriceSnapshot | None:
    """Build a snapshot from a trade print.

    Args:
        trade: Trade payload.

    Returns:
        The snapshot, or None when the print has no venue time or usable price.
    """
    if trade.executed_at is None:
        return None
    return _snapshot(
        trade.price,
        trade.executed_at,
        (trade.origin, False, str(trade.exchange), trade.instrument),
        (trade.replay_window_start, trade.replay_window_end),
    )


def _mid(bid: float | None, ask: float | None) -> float | None:
    """Return the midpoint of a two-sided quote.

    Args:
        bid: Best bid.
        ask: Best ask.

    Returns:
        The midpoint, or None when either side is missing.
    """
    if bid is None or ask is None:
        return None
    return (bid + ask) / 2.0
