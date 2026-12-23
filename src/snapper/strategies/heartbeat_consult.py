"""Heartbeat CONSULT strategy exercising the AI-review wake path.

Emits one AI-delegate CONSULT per completed candle (1h by default
config) and, on an approved decision, publishes a signal whose strength
is the configurable ``heartbeat_signal_strength`` param. The default
(0.0) keeps the historical target-flat behaviour — the emit path with
AI-review attribution is exercised without ever opening a position —
while a value in ``[0.0, 1.0]`` lets an approved round emit an actionable
PAPER long so the full signal -> order -> fill -> position execution
plane can be exercised end-to-end. The strategy proves the strategy ->
``ai_reviews`` -> MCP-delegate wake -> decision -> resume loop
(plan ``plan_2026_07_03_strategy_runtime_split_and_mcp_wake.md`` P1) and
remains PAPER-ONLY by construction (the constructor rejects any non-paper
exchange), so even an actionable strength can never carry live-order
intent. Live trading uses the separate
:class:`snapper.strategies.heartbeat_consult_live.HeartbeatConsultLive`
subclass, which adds lot sizing, a notional ceiling and a rule-based exit.

Two design points matter for reviewers of this module:

- **Detached consult round.** ``on_candle`` never awaits the consult
  inline — it spawns ``_consult_round`` as a task and returns
  immediately, so the strategy's listen loop keeps draining feed
  heartbeats while the delegate deliberates. The strategy health
  monitor classifies health from ``last_data_timestamp`` recency; an
  inline await used to stall the loop for the full decision deadline
  and page the operator with false "strategy degraded" alerts every
  round. With the round detached, the reported lag stays at the feed
  cadence regardless of the consult deadline, so the deadline may be
  raised (up to ``MAX_CONSULT_DEADLINE_SECONDS``) without any alert
  side effects. At most one round is in flight; a new window arriving
  mid-round is skipped WITHOUT consuming the window, so a later
  republish of that window can still consult once the round resolves.
  A dispatch gate closes while ``stop``/``reset`` drain the in-flight
  round so no fresh round can spawn in the drain gap — two separate
  flags (a permanent stop flag, a reset-scoped flag) so a reset
  unwound by a concurrent stop can never reopen the stop's gate.
- **Self-contained decision envelope.** Every consult carries a
  ``market`` snapshot (trailing SMA/RSI/range/volatility for the traded
  instrument) and a ``macro`` snapshot (freshness, session state, and
  movement in a configured CME equity-index future) computed from
  persisted candles. The delegate can therefore distinguish an isolated
  crypto move from a broad risk move without follow-up lookups inside the
  decision deadline. The MCP surface (``get_ohlcv``, ``list_positions``,
  ...) remains available for deeper context when the delegate has time.
  Each snapshot is independently fail-soft: an error omits only that
  section and never breaks the consult.

Identity requirements: the outbound ``ai_reviews.{user}.{strategy}.request``
frame topic validates both ids as UUID7 at publish time while the review
row commits BEFORE the best-effort publish, so a non-UUID7 id would
create pending rows whose wake frames are silently dropped. Both params
are therefore validated fail-fast at construction.
"""

import asyncio
import contextlib
import math
import statistics
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import ClassVar

from loguru import logger

from snapper.application.ai_review.service import AiReviewCreateRequest
from snapper.application.ai_review.service import AiReviewDecisionOutcome
from snapper.application.ai_review.service import DelegateBusyError
from snapper.application.ai_review.service import NoLiveDelegateError
from snapper.application.ai_review.strategy_primitive import create_ai_review_and_await
from snapper.config.settings import get_bootstrap_settings
from snapper.core.ids import is_uuid7
from snapper.core.json_types import JsonObject
from snapper.core.market_hours import CME_TZ
from snapper.core.market_hours import is_cme_closed
from snapper.core.market_hours import is_us_equity_market_closed
from snapper.core.market_hours import last_cme_reopen
from snapper.core.types import AiReviewStatusEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.data.repository import get_repository
from snapper.data.repository_types import CandleRow
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.base import StrategyConfig
from snapper.strategies.base import StrategySignal
from snapper.strategies.decorators import create_strategy_process
from snapper.strategies.decorators import register_strategy

CONSULT_SEQUENCE_STREAM = "ai_reviews.consult"
"""Named logical sequence stream for consult provenance.

Keeps ``sequence_id`` allocation for CONSULT rows separate from the
strategy's signal-topic streams so neither interleaves gaps into the
other.
"""

DEFAULT_CONSULT_DEADLINE_SECONDS = 25
"""Default decision deadline per consult round.

Kept well under the 1h bar interval and inside the 5-30s range the
:class:`AiReviewService` documents as typical, so a timed-out round
resolves long before the next bar can open a new one. Because the
consult round is detached from the listen loop, raising the configured
deadline (up to ``MAX_CONSULT_DEADLINE_SECONDS``) has no health-lag or
alerting side effects — the cap is purely about resolving each window
before the next one opens.
"""

MIN_CONSULT_DEADLINE_SECONDS = 5
MAX_CONSULT_DEADLINE_SECONDS = 300

MIN_HEARTBEAT_SIGNAL_STRENGTH = 0.0
"""Lower bound for the configurable emit strength (0.0 = target-flat, no position)."""

MAX_HEARTBEAT_SIGNAL_STRENGTH = 1.0
"""Upper bound; downstream ``SignalData.strength`` enforces the same [0.0, 1.0] cap."""

DEFAULT_HEARTBEAT_SIGNAL_STRENGTH = 0.0
"""Default emit strength.

0.0 preserves the historical target-flat heartbeat (an approved round
opens no position); a higher value in ``[0.0, 1.0]`` makes an approved
round emit an actionable paper long, exercising the execution plane.
"""

DEFAULT_FLATTEN_ON_REJECT = True
"""Default behavior when a consult resolves ``RESOLVED_REJECTED``.

When enabled on paper ``HeartbeatConsult``, a rejection emits an
unattributed target-flat signal (``strength=0.0``) so any held paper
position flattens instead of staying frozen indefinitely, while flat
state remains a no-op.
"""


def _parse_flatten_on_reject(strategy_name: str, value: object) -> bool:
    """Validate the boolean ``flatten_on_reject`` parameter.

    Args:
        strategy_name: Strategy instance name for error context.
        value: Raw parameter value from strategy configuration.

    Returns:
        Validated boolean flag.

    Raises:
        ValueError: If ``value`` is not strictly a ``bool``.
    """
    if not isinstance(value, bool):
        raise ValueError(
            f"Strategy {strategy_name}: param 'flatten_on_reject' must be a boolean, got {value!r}"
        )
    return value


SNAPSHOT_BARS = 200
"""Trailing complete bars read for the consult market snapshot.

200 bars comfortably covers the slowest indicator window (SMA 50) with
headroom for delegates that want to eyeball longer context, while the
canonical-JSON envelope stays a few hundred bytes (indicators only, the
raw series is never embedded) — far under the 16KB envelope cap.
"""

SNAPSHOT_RANGE_START = datetime(1970, 1, 1, tzinfo=UTC)
"""Open-ended lower bound for the snapshot's range query.

The snapshot needs "the trailing ``SNAPSHOT_BARS`` bars opening AT OR
BEFORE the trigger window". ``Repository.get_candles`` only applies an
``open_at`` ceiling in range mode (start AND end), so the epoch serves
as the floor and ``limit`` + ``order='desc'`` bound the depth.
"""

SMA_FAST_BARS = 20
SMA_SLOW_BARS = 50
RSI_BARS = 14
DAY_BARS = 24
"""Indicator windows, in bars of the strategy's input timeframe.

With the default 1h input, ``DAY_BARS`` spans one day — the 24-bar
change / range / volatility fields read as daily context.
"""

DEFAULT_MACRO_CONTRACT_SYMBOL = "MNQ"
"""Default CME macro proxy: the current quarterly Micro Nasdaq-100 future.

A product root without a venue suffix follows the quarterly contracts
automatically, while a full symbol such as ``MNQH7-CME`` pins one
contract. Nasdaq exposure is the more direct equity-index risk proxy for
BTC, while the micro and full-size contracts have equivalent percentage
movement.
"""

MACRO_QUARTER_CODES = {3: "H", 6: "M", 9: "U", 12: "Z"}
"""CME delivery month codes of the quarterly equity-index contracts."""

MACRO_EXPIRY_MINUTES_CT = 8 * 60 + 30
"""Chicago time, in minutes after midnight, at which a contract expires on its last day."""

MACRO_CONTRACT_CANDIDATES = 2
"""Quarterly contracts compared when the macro proxy is a product root.

The expiring contract can stop printing days before its expiry date, so
the next one must already be a candidate during the roll.
"""

DEFAULT_MACRO_STALE_AFTER_MINUTES = 10.0
"""Open-session freshness threshold for classifying the macro feed halted.

Complete one-minute candles normally persist within roughly two minutes.
Ten minutes leaves operational headroom while matching the platform's
whole-exchange incident threshold. Scheduled CME closures never use this
threshold to label an old last print faulty.
"""

MACRO_SNAPSHOT_TIMEFRAME = "1m"
MACRO_SNAPSHOT_BARS = 1500
"""Persisted macro history read per consult.

The depth covers a complete 24-hour wall-time volatility window plus its
preceding return anchor at one-minute resolution. Only derived scalars
enter the canonical JSON envelope.
"""

MACRO_ONE_HOUR = timedelta(hours=1)
MACRO_ONE_DAY = timedelta(hours=24)


def _finite_or_none(value: float) -> float | None:
    """Return ``value`` when finite, else ``None``.

    The AI-review envelope guard rejects non-finite floats outright, so
    every computed field funnels through this filter instead of risking
    the whole consult on a degenerate series.
    """
    return value if math.isfinite(value) else None


def _sma(closes: list[float], bars: int) -> float | None:
    """Simple moving average of the trailing ``bars`` closes.

    Args:
        closes: Close series in ascending bar order.
        bars: Window length.

    Returns:
        The rounded average, or ``None`` when the series is shorter
        than the window.
    """
    if len(closes) < bars:
        return None
    return _finite_or_none(round(sum(closes[-bars:]) / bars, 8))


def _rsi(closes: list[float], bars: int = RSI_BARS) -> float | None:
    """Wilder-smoothed RSI over the full series.

    Gain and loss averages derive from non-negative deltas, so non-positive
    guards detect only their exact-zero states.

    Args:
        closes: Close series in ascending bar order.
        bars: RSI period.

    Returns:
        RSI in ``[0, 100]`` rounded to 2 decimals; ``None`` when fewer
        than ``bars + 1`` closes exist; ``50.0`` for a perfectly flat
        series (no gains and no losses); ``100.0`` when losses never
        occurred.
    """
    if len(closes) < bars + 1:
        return None
    gains: list[float] = []
    losses: list[float] = []
    for prev, cur in zip(closes, closes[1:], strict=False):
        delta = cur - prev
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))
    avg_gain = sum(gains[:bars]) / bars
    avg_loss = sum(losses[:bars]) / bars
    for gain, loss in zip(gains[bars:], losses[bars:], strict=True):
        avg_gain = (avg_gain * (bars - 1) + gain) / bars
        avg_loss = (avg_loss * (bars - 1) + loss) / bars
    if avg_gain <= 0.0 and avg_loss <= 0.0:
        return 50.0
    if avg_loss <= 0.0:
        return 100.0
    return _finite_or_none(round(100.0 - 100.0 / (1.0 + avg_gain / avg_loss), 2))


def _pct_change(current: float, reference: float) -> float | None:
    """Percent change of ``current`` versus ``reference``.

    Returns:
        The rounded percent change, or ``None`` when the reference is
        not positive (a zero/negative reference has no meaningful
        percent interpretation for prices).
    """
    if reference <= 0.0:
        return None
    return _finite_or_none(round((current - reference) / reference * 100.0, 4))


def _realized_vol_pct(closes: list[float], bars: int = DAY_BARS) -> float | None:
    """Population stdev of the trailing ``bars`` simple returns, in percent.

    Args:
        closes: Close series in ascending bar order.
        bars: Number of returns in the window (needs ``bars + 1`` closes).

    Returns:
        The rounded volatility percentage, or ``None`` when the series
        is too short or the window contains ANY non-positive close
        (including the final one — a zero/negative last price would
        otherwise yield a finite but nonsensical volatility).
    """
    if len(closes) < bars + 1:
        return None
    window = closes[-(bars + 1) :]
    if any(value <= 0.0 for value in window):
        return None
    returns = [(cur - prev) / prev for prev, cur in zip(window, window[1:], strict=False)]
    return _finite_or_none(round(statistics.pstdev(returns) * 100.0, 4))


async def _build_market_snapshot(
    repo: Repository, instrument: str, candle: CandleData, as_of: datetime
) -> JsonObject:
    """Compute the self-contained market context for one consult round.

    Reads the trailing ``SNAPSHOT_BARS`` COMPLETE bars of the candle's
    own timeframe from the store with the QUERY ceiling-bounded at the
    trigger window (``end=candle.open_at``): a replayed or republished
    older bar must never see look-ahead context, and it must still get
    its own trailing history even when the store head has advanced more
    than ``SNAPSHOT_BARS`` bars past it. A defensive filter additionally
    drops any nonconforming newer row a misbehaving store might return.
    The triggering bar is appended when the store has not persisted its
    window yet (the trigger typically arrives over the bus before the
    candle writer commits it; comparing ``open_at`` keeps an
    already-persisted trigger from being counted twice). Field values
    are indicators only — the raw series stays out of the envelope so
    its canonical-JSON size is independent of ``SNAPSHOT_BARS``.
    ``None`` fields mean the usable history is too short for that
    indicator, which the delegate should read as "warming up, prefer
    MCP lookups".

    Args:
        repo: Repository handle for the candle read.
        instrument: Instrument symbol from the candle topic.
        candle: The triggering candle.
        as_of: Temporal read anchor, shared with the caller's other
            reads in this round.

    Returns:
        The ``market`` envelope section.
    """
    rows = await repo.get_candles(
        instrument,
        candle.timeframe,
        SNAPSHOT_RANGE_START,
        candle.open_at,
        candle.exchange,
        as_of,
        limit=SNAPSHOT_BARS,
        order="desc",
        complete=True,
    )
    ordered = [row for row in reversed(rows) if row["open_at"] <= candle.open_at]
    closes = [float(row["close"]) for row in ordered]
    highs = [float(row["high"]) for row in ordered]
    lows = [float(row["low"]) for row in ordered]
    if not ordered or candle.open_at > ordered[-1]["open_at"]:
        closes.append(float(candle.close))
        highs.append(float(candle.high))
        lows.append(float(candle.low))
    prev_close = closes[-2] if len(closes) >= 2 else None
    day_ref_close = closes[-(DAY_BARS + 1)] if len(closes) >= DAY_BARS + 1 else None
    return {
        "timeframe": candle.timeframe,
        "bars": len(closes),
        "last_close": _finite_or_none(round(closes[-1], 8)),
        "change_1_bar_pct": (
            _pct_change(closes[-1], prev_close) if prev_close is not None else None
        ),
        "change_24_bar_pct": (
            _pct_change(closes[-1], day_ref_close) if day_ref_close is not None else None
        ),
        "sma_20": _sma(closes, SMA_FAST_BARS),
        "sma_50": _sma(closes, SMA_SLOW_BARS),
        "rsi_14": _rsi(closes),
        "high_24_bar": (
            _finite_or_none(round(max(highs[-DAY_BARS:]), 8)) if len(highs) >= DAY_BARS else None
        ),
        "low_24_bar": (
            _finite_or_none(round(min(lows[-DAY_BARS:]), 8)) if len(lows) >= DAY_BARS else None
        ),
        "realized_vol_24_bar_pct": _realized_vol_pct(closes),
    }


def _macro_contract_symbols(contract: str, as_of: datetime) -> list[str]:
    """Return the contracts to read for a pinned symbol or a product root.

    Args:
        contract: Full native symbol, or a CME product root such as ``MNQ``.
        as_of: Instant that decides which quarterly contracts remain.

    Returns:
        The pinned symbol alone, or the nearest quarterly contracts whose
        expiry is still ahead, nearest first. A contract expires at 08:30 in
        Chicago on the third Friday, or on the last US trading day before it
        when that Friday is a stock market holiday.
    """
    if "-" in contract:
        return [contract]
    hour, minute = divmod(MACRO_EXPIRY_MINUTES_CT, 60)
    expiry_clock = as_of.astimezone(CME_TZ).replace(
        day=15, hour=hour, minute=minute, second=0, microsecond=0
    )
    symbols: list[str] = []
    for year in (expiry_clock.year, expiry_clock.year + 1):
        for month, code in MACRO_QUARTER_CODES.items():
            mid_month = expiry_clock.replace(year=year, month=month)
            expiry = mid_month + timedelta(days=(4 - mid_month.weekday()) % 7)
            while is_us_equity_market_closed(expiry.date()):
                expiry -= timedelta(days=1)
            if expiry > as_of:
                symbols.append(f"{contract}{code}{year % 10}-CME")
    return symbols[:MACRO_CONTRACT_CANDIDATES]


async def _read_macro_rows(repo: Repository, symbol: str, as_of: datetime) -> list[CandleRow]:
    """Read one contract's complete candles known at the anchor, oldest first.

    Args:
        repo: Repository handle for the candle read.
        symbol: Native quarterly CME contract symbol.
        as_of: Temporal read anchor shared by the consult.

    Returns:
        Candles up to the anchor, or an empty list when the newest one is
        too old: before the last session while CME is closed, or before the
        previous session while it is open. Such a contract has expired or
        lost its feed, and its values would describe another market.
    """
    rows = await repo.get_candles(
        symbol,
        MACRO_SNAPSHOT_TIMEFRAME,
        SNAPSHOT_RANGE_START,
        as_of,
        ExchangeEnum.KRAKEN_EQUITIES,
        as_of,
        limit=MACRO_SNAPSHOT_BARS,
        order="desc",
        complete=True,
    )
    ordered = [
        row for row in reversed(rows) if row["open_at"] <= as_of and row["timestamp"] <= as_of
    ]
    oldest_allowed = last_cme_reopen(as_of)
    if not is_cme_closed(as_of):
        oldest_allowed = last_cme_reopen(oldest_allowed - timedelta(seconds=1))
    if not ordered or ordered[-1]["open_at"] < oldest_allowed:
        return []
    return ordered


async def _select_macro_contract(
    repo: Repository, contract: str, as_of: datetime, stale_after_minutes: float
) -> tuple[str, list[CandleRow]]:
    """Choose the nearest contract whose newest print keeps up with the others.

    Prints are compared by candle time. The bus timestamp would let a late
    backfill of a silent contract look newer than live data.

    Args:
        repo: Repository handle for the candle reads.
        contract: Pinned native symbol or CME product root.
        as_of: Temporal read anchor shared by the consult.
        stale_after_minutes: How far a nearer contract may lag before the
            next one replaces it.

    Returns:
        The selected symbol and its candles, oldest first.

    Raises:
        ValueError: No candidate has a recent enough print.
    """
    candidates = [
        (symbol, rows)
        for symbol in _macro_contract_symbols(contract, as_of)
        if (rows := await _read_macro_rows(repo, symbol, as_of))
    ]
    if not candidates:
        raise ValueError(f"No complete macro candles available for {contract}")
    newest = max(rows[-1]["open_at"] for _symbol, rows in candidates)
    allowed_lag = timedelta(minutes=stale_after_minutes)
    return next(
        (symbol, rows) for symbol, rows in candidates if newest - rows[-1]["open_at"] <= allowed_lag
    )


async def _build_macro_snapshot(
    repo: Repository,
    contract: str,
    as_of: datetime,
    stale_after_minutes: float,
) -> JsonObject:
    """Compute cross-asset CME regime context for one consult round.

    Reads complete persisted one-minute candles for the pinned or
    automatically selected quarterly contract at the same temporal anchor
    as the consult's traded-market snapshot. Price horizons use candle
    event time. The envelope's ``as_of`` is the newest candle's bus
    timestamp, and ``age_minutes`` is the distance from it to the consult
    anchor. The shared CME calendar separates structural daily,
    weekend, and holiday gaps from an open-session feed incident.

    ``session="halted"`` and the presence-only ``stale=True`` flag mean
    the calendar says open but the newest print exceeds the configured
    threshold; all three derived value fields are then ``None``. During a
    scheduled closure, the last print, its honest age, and its derived
    values remain available with ``session="closed"`` and no stale flag.

    Args:
        repo: Repository handle for the candle read.
        contract: Pinned native symbol or CME product root.
        as_of: Temporal read and freshness anchor shared by the consult.
        stale_after_minutes: Maximum healthy candle age while CME is open.

    Returns:
        The ``macro`` envelope section.

    Raises:
        ValueError: No contract has a recent enough print.
    """
    symbol, ordered = await _select_macro_contract(repo, contract, as_of, stale_after_minutes)
    latest = ordered[-1]
    latest_close = float(latest["close"])
    raw_age_minutes = (as_of - latest["timestamp"]).total_seconds() / 60.0
    age_minutes = round(raw_age_minutes, 2)
    scheduled_closed = is_cme_closed(as_of)
    stale = not scheduled_closed and raw_age_minutes > stale_after_minutes
    session = "open"
    if stale:
        session = "halted"
    if scheduled_closed:
        session = "closed"

    one_hour_cutoff = latest["open_at"] - MACRO_ONE_HOUR
    one_hour_reference = next(
        (float(row["close"]) for row in reversed(ordered) if row["open_at"] <= one_hour_cutoff),
        None,
    )
    session_open = last_cme_reopen(as_of)
    session_open_row = next(
        (row for row in ordered if session_open <= row["open_at"] <= latest["open_at"]),
        None,
    )
    volatility_cutoff = latest["open_at"] - MACRO_ONE_DAY
    volatility_rows = [row for row in ordered if row["open_at"] >= volatility_cutoff]
    volatility_anchor = next(
        (row for row in reversed(ordered) if row["open_at"] < volatility_cutoff),
        None,
    )
    if volatility_anchor is not None:
        volatility_rows.insert(0, volatility_anchor)
    volatility_closes = [float(row["close"]) for row in volatility_rows]
    realized_vol = (
        _realized_vol_pct(volatility_closes, len(volatility_closes) - 1)
        if len(volatility_closes) >= 2
        else None
    )
    snapshot: JsonObject = {
        "symbol": symbol,
        "as_of": latest["timestamp"].isoformat(),
        "age_minutes": age_minutes,
        "session": session,
        "change_1h_pct": (
            None
            if stale or one_hour_reference is None
            else _pct_change(latest_close, one_hour_reference)
        ),
        "change_since_session_open_pct": (
            None
            if stale or session_open_row is None
            else _pct_change(latest_close, float(session_open_row["open"]))
        ),
        "realized_vol_24h_pct": None if stale else realized_vol,
    }
    if stale:
        snapshot["stale"] = True
    return snapshot


async def _build_research_digest(repo: Repository, as_of: datetime) -> JsonObject:
    """Build the minimal current market-view digest for one consult round.

    Args:
        repo: Repository handle for the causally eligible market-view read.
        as_of: Temporal read and freshness anchor shared by the consult.

    Returns:
        The ``research`` envelope section, or an empty object when no
        current market view exists.
    """
    view = await repo.get_latest_market_view(replay_at=as_of)
    if view is None:
        return {}
    raw_age_minutes = (as_of - view["submitted_at"]).total_seconds() / 60.0
    return {
        "market_view_public_id": view["public_id"],
        "regime": view["regime"],
        "bias": view["bias"],
        "confidence": view["confidence"],
        "age_minutes": round(raw_age_minutes, 2),
        "next_events": [
            {
                "when_utc": event["when_utc"].isoformat(),
                "name": event["name"],
                "severity": event["severity"],
            }
            for event in view["next_events"][:3]
        ],
    }


@register_strategy("HeartbeatConsult")
@create_strategy_process(
    process_name="strategy_heartbeat_consult_btc_1h",
    default_config={
        "name": "heartbeat_consult_btc_1h",
        "inputs": ["market.kraken.BTC-USD.candles.1h"],
        "outputs": ["BTC-USD"],
        "exchange": ExchangeEnum.PAPER,
        "params": {
            "ai_review_user_public_id": "",
            "ai_review_strategy_public_id": "",
            "ai_review_deadline_seconds": DEFAULT_CONSULT_DEADLINE_SECONDS,
            "heartbeat_signal_strength": DEFAULT_HEARTBEAT_SIGNAL_STRENGTH,
            "flatten_on_reject": DEFAULT_FLATTEN_ON_REJECT,
            "macro_contract_symbol": DEFAULT_MACRO_CONTRACT_SYMBOL,
            "macro_stale_after_minutes": DEFAULT_MACRO_STALE_AFTER_MINUTES,
        },
    },
)
class HeartbeatConsult(BaseStrategy):
    """One CONSULT per new candle window; approved rounds emit the signal.

    Paper-only by construction: the constructor rejects any non-paper
    exchange so the heartbeat can never carry live-order intent even if
    misconfigured. Every consult failure mode (no live delegate, all
    delegates busy, unresolvable instrument, snapshot errors, unexpected
    errors) is fail-soft — the heartbeat loop must never crash the
    strategy.

    The consult round runs DETACHED from ``on_candle``: the callback
    spawns ``_consult_round`` and returns immediately, so the listen
    loop keeps draining feed heartbeats and the health monitor's data
    lag stays at feed cadence for the whole decision deadline. At most
    one round is in flight at a time; ``stop`` and ``reset`` cancel it.

    Attributes:
        consult_user_public_id: UUID7 of the strategy owner stamped on
            every review row (DISTINCT from delegate users).
        consult_strategy_public_id: Stable UUID7 identifying this
            strategy instance on review rows and wake-frame topics;
            seeded once by the operator in the process config.
        consult_deadline_seconds: Per-round decision deadline.
        consult_signal_strength: Emit strength for an approved round in
            ``[0.0, 1.0]``; 0.0 (default) stays target-flat, higher opens
            an actionable paper long.
        flatten_on_reject: When True (default), a ``RESOLVED_REJECTED``
            outcome emits an unattributed target-flat signal on paper so
            held positions flatten rather than remaining frozen.
        macro_contract_symbol: CME product root that follows the quarterly
            roll, or a full symbol that pins one contract, used for the
            cross-asset regime snapshot.
        macro_stale_after_minutes: Open-session age threshold after which
            macro values are suppressed and the session reads halted.
    """

    REFERENCE_IDENTITY_PARAMS: ClassVar[Mapping[str, str]] = {"ai_review_user_public_id": "user"}
    SEEDED_IDENTITY_PARAMS: ClassVar[tuple[str, ...]] = ("ai_review_strategy_public_id",)
    PAPER_ONLY: ClassVar[bool] = True
    """Reject every non-paper exchange at construction.

    Only the dedicated live subclass in
    :mod:`snapper.strategies.heartbeat_consult_live` clears this flag; it
    replaces the check with its own live-venue, sizing and exit
    validation.
    """

    def __init__(self, config: StrategyConfig) -> None:
        """Validate consult identity params fail-fast and initialize state.

        Args:
            config: Strategy configuration; must use the paper exchange
                and carry UUID7 ``ai_review_user_public_id`` and
                ``ai_review_strategy_public_id`` params plus a sane
                ``ai_review_deadline_seconds`` and an optional
                ``heartbeat_signal_strength`` in ``[0.0, 1.0]``
                (default 0.0 = target-flat), plus optional macro contract
                and staleness parameters.

        Raises:
            ValueError: Non-paper exchange, missing/non-UUID7 identity
                params, an out-of-range deadline, or an out-of-range
                ``heartbeat_signal_strength``; an empty macro symbol or
                non-positive/non-finite macro staleness threshold.
        """
        super().__init__(config)
        if self.PAPER_ONLY and config.exchange != ExchangeEnum.PAPER:
            raise ValueError(
                f"Strategy {config.name}: HeartbeatConsult is paper-only, "
                f"got exchange '{config.exchange}'"
            )
        if not config.wallet_public_id or not config.operator_public_id:
            raise ValueError(
                f"Strategy {config.name}: HeartbeatConsult requires a scoped config "
                f"(wallet_public_id + operator_public_id) — admission control filters "
                f"delegates by operator membership and wallet grants, so an unscoped "
                f"heartbeat would silently never find a delegate"
            )
        user_public_id = str(self.params.get("ai_review_user_public_id", ""))
        if not is_uuid7(user_public_id):
            raise ValueError(
                f"Strategy {config.name}: param 'ai_review_user_public_id' must be a "
                f"canonical UUID7 (outbound ai_reviews.* topics reject anything else), "
                f"got '{user_public_id}'"
            )
        strategy_public_id = str(self.params.get("ai_review_strategy_public_id", ""))
        if not is_uuid7(strategy_public_id):
            raise ValueError(
                f"Strategy {config.name}: param 'ai_review_strategy_public_id' must be a "
                f"canonical UUID7 seeded once in the process config, "
                f"got '{strategy_public_id}'"
            )
        deadline_seconds = int(self.params.get("ai_review_deadline_seconds", 0) or 0)
        if not MIN_CONSULT_DEADLINE_SECONDS <= deadline_seconds <= MAX_CONSULT_DEADLINE_SECONDS:
            raise ValueError(
                f"Strategy {config.name}: param 'ai_review_deadline_seconds' must be in "
                f"[{MIN_CONSULT_DEADLINE_SECONDS}, {MAX_CONSULT_DEADLINE_SECONDS}], "
                f"got {deadline_seconds}"
            )
        signal_strength = float(
            self.params.get("heartbeat_signal_strength", DEFAULT_HEARTBEAT_SIGNAL_STRENGTH)
            or DEFAULT_HEARTBEAT_SIGNAL_STRENGTH
        )
        if not MIN_HEARTBEAT_SIGNAL_STRENGTH <= signal_strength <= MAX_HEARTBEAT_SIGNAL_STRENGTH:
            raise ValueError(
                f"Strategy {config.name}: param 'heartbeat_signal_strength' must be in "
                f"[{MIN_HEARTBEAT_SIGNAL_STRENGTH}, {MAX_HEARTBEAT_SIGNAL_STRENGTH}] "
                f"(downstream SignalData enforces the same bound), got {signal_strength}"
            )
        macro_contract_symbol = str(
            self.params.get("macro_contract_symbol", DEFAULT_MACRO_CONTRACT_SYMBOL)
        ).strip()
        if not macro_contract_symbol:
            raise ValueError(
                f"Strategy {config.name}: param 'macro_contract_symbol' must not be empty"
            )
        macro_stale_after_minutes = float(
            self.params.get("macro_stale_after_minutes", DEFAULT_MACRO_STALE_AFTER_MINUTES)
        )
        if not math.isfinite(macro_stale_after_minutes) or macro_stale_after_minutes <= 0.0:
            raise ValueError(
                f"Strategy {config.name}: param 'macro_stale_after_minutes' must be finite "
                f"and positive, got {macro_stale_after_minutes}"
            )
        self.consult_user_public_id = user_public_id
        self.consult_strategy_public_id = strategy_public_id
        self.consult_deadline_seconds = deadline_seconds
        self.consult_signal_strength = signal_strength
        self.flatten_on_reject = _parse_flatten_on_reject(
            config.name,
            self.params.get("flatten_on_reject", DEFAULT_FLATTEN_ON_REJECT),
        )
        self.macro_contract_symbol = macro_contract_symbol
        self.macro_stale_after_minutes = macro_stale_after_minutes
        self._last_consult_open_at: datetime | None = None
        self._consult_task: asyncio.Task[None] | None = None
        self._consult_stopped = False
        self._consult_reset_active = False

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Dispatch one DETACHED consult round per NEW candle window.

        A revised or republished bar for an already-consulted ``open_at``
        never re-consults (one decision per window regardless of the
        prior round's outcome). The round itself runs as a spawned task
        so this callback returns immediately and the listen loop keeps
        draining feed heartbeats — the health monitor's data lag must
        never absorb the consult deadline. When a round is still in
        flight as a NEW window arrives, that window is skipped WITHOUT
        being consumed, so a later republish can still consult it. The
        dispatch gate closes while ``stop``/``reset`` drain the
        in-flight round (their ``await`` yields to this listen loop):
        without it a candle landing in that gap would spawn a fresh
        round that outlives the shutdown or dodges the replay reset.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The triggering candle.

        Returns:
            Always ``None`` — emission happens inside the detached
            round with outcome attribution, never through the callback
            return path.
        """
        if self._last_consult_open_at is not None and candle.open_at <= self._last_consult_open_at:
            return None
        if self._consult_stopped or self._consult_reset_active:
            logger.debug(
                f"Strategy {self.name}: consult dispatch gate closed — "
                f"skipping window {candle.open_at.isoformat()} (not consumed)"
            )
            return None
        if self._consult_task is not None and not self._consult_task.done():
            logger.warning(
                f"Strategy {self.name}: consult round still in flight — "
                f"skipping window {candle.open_at.isoformat()} (not consumed)"
            )
            return None
        self._last_consult_open_at = candle.open_at
        self._consult_task = asyncio.create_task(self._consult_round(instrument, candle))
        return None

    async def _consult_round(self, instrument: str, candle: CandleData) -> None:
        """Run one detached consult round end-to-end, fail-soft throughout.

        Awaits the consult, and on an approved outcome emits the
        heartbeat signal at the configured strength with the AI-review
        attribution stamped. On a rejected outcome with
        ``flatten_on_reject`` enabled, emits an unattributed target-flat
        signal (no ``outcome`` citation, because strategy attribution
        accepts only approved reviews) so held paper positions flatten.
        Timeouts, superseded rounds, and ``None`` outcomes emit nothing.
        Every failure (consult errors are already absorbed by
        :meth:`_consult`; emit-path failures are absorbed here) is
        logged and swallowed — a detached task has no caller to
        propagate to, and the heartbeat's job is to keep probing the
        wake path every window. Cancellation propagates untouched so
        ``stop``/``reset`` can drain the round deterministically.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The triggering candle.
        """
        try:
            outcome = await self._consult(instrument, candle)
            if outcome is None:
                return
            if outcome.status == AiReviewStatusEnum.RESOLVED_APPROVED:
                await self.emit_signal(
                    StrategySignal(
                        instrument=instrument,
                        side=TradeSideEnum.BUY,
                        strength=self.consult_signal_strength,
                        reason="heartbeat approved",
                        price=candle.close,
                    ),
                    outcome=outcome,
                )
                return
            if outcome.status == AiReviewStatusEnum.RESOLVED_REJECTED and self.flatten_on_reject:
                await self.emit_signal(
                    self.emit_flat(instrument, "heartbeat rejected", candle.close)
                )
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: heartbeat round failed — {exc}")

    async def _cancel_inflight_round(self) -> None:
        """Cancel and drain the in-flight detached consult round, if any."""
        task = self._consult_task
        self._consult_task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def stop(self) -> None:
        """Cancel the in-flight consult round, then stop the strategy.

        The permanent stop flag closes the dispatch gate FIRST and
        stays set forever: draining the cancelled round yields to the
        event loop, and the listen loop (stopped only later by
        ``super().stop()``) could otherwise spawn a fresh round in that
        gap and leak it past shutdown.
        """
        self._consult_stopped = True
        await self._cancel_inflight_round()
        await super().stop()

    async def reset(self) -> None:
        """Reset per-window consult state for replay.

        The reset-scoped flag closes the dispatch gate for the duration
        of the reset so a candle landing while the cancelled round
        drains cannot spawn a round that dodges the reset (and whose
        window marker the reset would then wipe, re-enabling a
        duplicate consult). The flag is DISTINCT from the permanent
        stop flag on purpose: a reset unwound mid-drain (``stop()``
        cancelling the listen task that drives a replay reset) clears
        only its own flag in the ``finally``, so it can never reopen a
        gate that ``stop()`` closed for good.
        """
        self._consult_reset_active = True
        try:
            await self._cancel_inflight_round()
            self._last_consult_open_at = None
        finally:
            self._consult_reset_active = False
        logger.info(f"Strategy {self.name}: heartbeat consult state reset for replay")

    async def _consult(self, instrument: str, candle: CandleData) -> AiReviewDecisionOutcome | None:
        """Create + await one CONSULT round, fail-soft on every error.

        Resolves the instrument public id against the candle's SOURCE
        exchange (paper configs subscribe live-venue topics, and
        instrument rows live under the source venue), builds the
        :class:`AiReviewCreateRequest` with the validated identity
        params and independently fail-soft traded-market and macro
        snapshots, and drives ``create_ai_review_and_await``. Uses the
        process-wide cached repository exactly like DB warmup does and
        never disposes it. A snapshot failure omits only that section
        instead of skipping the round.

        Args:
            instrument: The instrument symbol from the candle topic.
            candle: The triggering candle supplying price context and
                the source exchange.

        Returns:
            The terminal decision outcome, or ``None`` when the round
            could not run or did not produce a decision.
        """
        try:
            now = datetime.now(UTC)
            repo = get_repository(get_bootstrap_settings().db_url)
            instrument_public_id = await repo.get_instrument_public_id_by_symbol(
                instrument, candle.exchange, now
            )
            if instrument_public_id is None:
                logger.warning(
                    f"Strategy {self.name}: heartbeat consult skipped — no active "
                    f"instrument row for {instrument} on {candle.exchange}"
                )
                return None
            signal_envelope: JsonObject = {
                "kind": "heartbeat",
                "instrument": instrument,
                "strategy": self.name,
                "open_at": candle.open_at.isoformat(),
                "close": float(candle.close),
                "proposed_side": TradeSideEnum.BUY.value,
                "proposed_strength": self.consult_signal_strength,
            }
            try:
                signal_envelope["market"] = await _build_market_snapshot(
                    repo, instrument, candle, now
                )
            except Exception as exc:
                logger.warning(f"Strategy {self.name}: market snapshot unavailable — {exc}")
            try:
                signal_envelope["macro"] = await _build_macro_snapshot(
                    repo,
                    self.macro_contract_symbol,
                    now,
                    self.macro_stale_after_minutes,
                )
            except Exception as exc:
                logger.warning(f"Strategy {self.name}: macro snapshot unavailable — {exc}")
            try:
                research_digest = await _build_research_digest(repo, now)
                if research_digest:
                    signal_envelope["research"] = research_digest
            except Exception as exc:
                logger.warning(f"Strategy {self.name}: research digest unavailable — {exc}")
            request = AiReviewCreateRequest(
                user_public_id=self.consult_user_public_id,
                operator_public_id=self.config.operator_public_id,
                wallet_public_id=self.config.wallet_public_id,
                instrument_public_id=instrument_public_id,
                strategy_public_id=self.consult_strategy_public_id,
                signal_envelope=signal_envelope,
                instrument_metadata={"last_price": float(candle.close)},
                deadline_seconds=self.consult_deadline_seconds,
                session_id=self._tracker.session_id,
                sequence_id=self._tracker.next_sequence(CONSULT_SEQUENCE_STREAM),
            )
            return await create_ai_review_and_await(
                request, repo=repo, deadline_seconds=self.consult_deadline_seconds
            )
        except (NoLiveDelegateError, DelegateBusyError) as exc:
            logger.info(
                f"Strategy {self.name}: heartbeat consult fell through — {type(exc).__name__}"
            )
            return None
        except Exception as exc:
            logger.warning(f"Strategy {self.name}: heartbeat consult failed — {exc}")
            return None
