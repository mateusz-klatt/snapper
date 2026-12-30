"""Isolated #1098 reproduction and unit tests for Kraken Futures candle catchup."""

import asyncio
import math
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from kraken.futures.websocket import ConnectFuturesWebsocket

from snapper.config.app import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.infrastructure.exchanges import kraken_sdk_patches
from snapper.infrastructure.exchanges._subscription_health import _SymbolEntry
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_futures_closed_candles import FuturesClosedCandle
from snapper.infrastructure.network.egress_context import _CURRENT_PUBLISHER
from snapper.infrastructure.network.egress_pool import reset_egress_pool
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.base import _PendingCandleRepair
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken_candle_catchup import CatchupCallbacks
from snapper.messaging.publishers.kraken_candle_catchup import CatchupPolicy
from snapper.messaging.publishers.kraken_candle_catchup import KrakenCandleCatchup
from snapper.messaging.publishers.kraken_candle_catchup import complete_repair_windows
from snapper.messaging.publishers.kraken_futures import KrakenFuturesMarketDataPublisher
from snapper.messaging.publishers.kraken_futures import _KrakenFuturesStrategySymbols
from snapper.messaging.publishers.minute_completion import MinuteCompletionEmitter
from snapper.messaging.publishers.native_candle_finalizer import is_complete_historical_minute

_BASE = datetime(2026, 12, 25, 16, 0, tzinfo=UTC)
_SYMBOL = "BTC-USD-PERP"
_PRODUCT = "PF_XBTUSD"


def _at(minutes: int) -> datetime:
    """Return a UTC minute offset from the 25 Dec 16:00Z four-hour opening."""
    return _BASE + timedelta(minutes=minutes)


def _minute_row(
    instrument_id: str,
    open_at: datetime,
    overrides: dict[str, object] | None = None,
) -> CandleUpsertRow:
    """Build one persisted 1m candle row for isolated Futures fixtures."""
    row: dict[str, object] = {
        "instrument_public_id": instrument_id,
        "timeframe": "1m",
        "open_at": open_at,
        "timestamp": open_at + timedelta(minutes=1, seconds=2),
        "session_id": "fixture-session",
        "sequence_id": int(open_at.timestamp()),
        "open": 100.0,
        "high": 100.0,
        "low": 100.0,
        "close": 100.0,
        "volume": 1.0,
        "vwap": 100.0,
        "trades": 1,
        "source": "calculated",
        "complete": True,
    }
    if overrides:
        row.update(overrides)
    return cast(CandleUpsertRow, row)


def _live_update(open_at: datetime, *, high: float = 100.0, volume: float = 1.0) -> CandleUpdate:
    """Build one live 1m trade-built CandleUpdate."""
    return CandleUpdate(
        symbol=_SYMBOL,
        open=100.0,
        high=high,
        low=100.0,
        close=100.0,
        vwap=100.0,
        trades=0 if volume == 0.0 else 1,
        volume=volume,
        interval_begin=open_at,
        interval=60,
        complete=True,
    )


async def _init_repo(tmp_path: Path) -> tuple[SQLAlchemyRepository, str]:
    """Create an isolated SQLite repository seeded with the BTC-USD-PERP instrument."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'futures_1098.db').as_posix()}"
    repo = SQLAlchemyRepository(url)
    await repo.create_all()
    symbol_id = str(uuid7())
    instrument_id = str(uuid7())
    now = _BASE - timedelta(hours=1)
    async with repo.session() as session:
        session.add(
            Symbol(
                public_id=symbol_id,
                native_symbol=_SYMBOL,
                base="BTC",
                quote="USD",
                created_at=now,
                timestamp=now,
                session_id="fixture-session",
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=instrument_id,
                symbol_public_id=symbol_id,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                timestamp=now,
                session_id="fixture-session",
                sequence_id=1,
            )
        )
        await session.commit()
    return repo, instrument_id


def _configured_publisher(
    repo: SQLAlchemyRepository,
    client: MagicMock,
    *,
    timeframes: list[str] | None = None,
    minute_completion: bool = True,
) -> KrakenFuturesMarketDataPublisher:
    """Build a stopped KrakenFuturesMarketDataPublisher bound to an isolated repo."""
    publisher = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL])
    settings = MagicMock(spec=AppSettings)
    settings.timeframes = timeframes if timeframes is not None else ["1m", "1h", "4h"]
    settings.candle_forward_fill = False
    settings.candle_minute_completion = minute_completion
    settings.persist_intermediate_candles = False
    publisher.settings = settings
    publisher.repository = repo
    publisher._exchange_client = client
    publisher.running = True
    publisher._minute_emitter = (
        MinuteCompletionEmitter(
            roster=publisher._confirmed_trade_roster,
            enabled=lambda: minute_completion,
            settle_seconds=8.0,
        )
        if minute_completion
        else None
    )
    return publisher


async def _seed_pre_restart_1098_corpus(repo: SQLAlchemyRepository, instrument_id: str) -> None:
    """Persist 16:00-18:55 1m bars plus already-closed 16:00 and 17:00 1h synthesized bars."""
    flat_overrides: dict[str, object] = {
        "volume": 0.0,
        "vwap": 100.0,
        "trades": 0,
        "source": "synthesized",
    }
    pre_rows = [
        _minute_row(instrument_id, _at(idx), flat_overrides if idx == 10 else None)
        for idx in range(176)
    ]
    pre_rows.extend(
        [
            _minute_row(
                instrument_id,
                _at(0),
                {
                    "timeframe": "1h",
                    "volume": 59.0,
                    "vwap": 100.0,
                    "trades": 59,
                    "source": "synthesized",
                },
            ),
            _minute_row(
                instrument_id,
                _at(60),
                {
                    "timeframe": "1h",
                    "volume": 60.0,
                    "vwap": 100.0,
                    "trades": 60,
                    "source": "synthesized",
                },
            ),
        ]
    )
    await repo.upsert_candles(pre_rows)


def _mock_1098_client() -> MagicMock:
    """Build a stub Futures client confirmed at 19:00:40Z serving the 18:56-19:00 Charts gap."""
    trade_live_at = _at(180).timestamp() + 40.0
    client = MagicMock(spec=KrakenFuturesExchangeClient)
    client.trade_live_since.return_value = trade_live_at
    client.subscription_health_snapshot.return_value = {
        ("trade", _PRODUCT): _SymbolEntry(
            channel="trade",
            symbol=_PRODUCT,
            status="confirmed",
            requested_at=trade_live_at - 5.0,
            ever_confirmed=True,
            live_since=trade_live_at,
        )
    }
    client.get_closed_1m_candles = AsyncMock(
        return_value=[
            FuturesClosedCandle(
                symbol=_SYMBOL,
                open=100.0,
                high=120.0 if idx == 178 else 100.0,
                low=100.0,
                close=100.0,
                volume=1.0,
                interval_begin=_at(idx),
                vwap=None,
                trades=None,
            )
            for idx in range(176, 181)
        ]
    )
    return client


async def _run_all_scheduled_repairs(
    publisher: KrakenFuturesMarketDataPublisher, expected_keys: set[_CandleRepairKey]
) -> None:
    """Run every scheduled repair in deterministic order and verify each commits."""
    assert expected_keys <= set(publisher._pending_candle_repairs)
    for key in sorted(expected_keys, key=lambda item: (item.timeframe, item.window_begin)):
        pending = publisher._pending_candle_repairs[key]
        result = await publisher._repair_candle_key(
            key, ExchangeEnum.KRAKEN_FUTURES, pending.expected_source_minutes
        )
        assert result is True
    publisher._pending_candle_repairs.clear()


@pytest.mark.asyncio
async def test_1098_restart_gap_fails_closed_then_recovers_1h_and_4h_idempotently(
    tmp_path: Path,
) -> None:
    """Reproduce the 25 Dec 18:56-19:00 restart gap, fail closed, and recover via catchup.

    Given: Persisted 16:00-18:55 1m bars (with a tradeless minute at 16:10), five omitted
        traded minutes at 18:56-19:00 (high=120 at 18:58), and a restart at 19:00:30Z whose
        trade subscription confirms at 19:00:40Z (live from 19:01).
    When: Live 19:00 (unconfirmed) and 19:01-20:01 bars fold, then Charts catchup restores
        18:56-19:00 and higher-TF repairs run twice.
    Then: The live aggregator refuses partial 19:00 1h and 16:00 4h bars, catchup inserts
        the 5 missing native 1m rows with null VWAP/trades, repairs persist exact OHLCV
        (high=120, volume=239) for 18:00 1h, 19:00 1h and 16:00 4h with honest null stats,
        and a repeat pass is a complete no-op.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        await _seed_pre_restart_1098_corpus(repo, instrument_id)
        client = _mock_1098_client()
        publisher = _configured_publisher(repo, client)
        agg = CandleAggregator(["1h", "4h"], forward_fill=False)
        publisher._candle_aggregator = agg
        with patch(
            "snapper.messaging.publishers.kraken_futures.native_to_kraken_futures_ws",
            return_value=_PRODUCT,
        ):
            publisher._configure_candle_grid(agg)
            await publisher._seed_aggregator_from_db([_SYMBOL], ["1h", "4h"], _at(180))
            agg.set_live_epoch(_at(180))

            assert agg.fold(_live_update(_at(180))) == []
            emitted: list[tuple[str, CandleUpdate]] = []
            live_rows = [_minute_row(instrument_id, _at(idx)) for idx in range(181, 240)]
            for idx in range(181, 242):
                emitted.extend(agg.fold(_live_update(_at(idx))))
            await repo.upsert_candles(live_rows)

            assert emitted == []
            assert [(w.timeframe, w.window_begin) for w in agg.pop_seeded_incomplete_windows()] == [
                ("1h", _at(120)),
                ("4h", _at(0)),
            ]
            assert [(tf, begin) for _, tf, begin in agg.pop_grid_voids()] == [("1h", _at(180))]
            assert not await repo.get_candles(
                _SYMBOL, "4h", _at(0), _at(0), ExchangeEnum.KRAKEN_FUTURES, None
            )

            catchup = KrakenCandleCatchup(
                repo,
                client,
                CatchupCallbacks(
                    symbols=lambda: [_SYMBOL],
                    resolve=publisher._ensure_instrument,
                    committed=publisher._reconcile_catchup_repairs,
                    active=lambda: True,
                    tracker=publisher._tracker,
                    clock=lambda: _at(241),
                ),
                CatchupPolicy(priority_symbols=(_SYMBOL,), allow_unknown_statistics=True),
            )
            await catchup.run_pass()
            await _run_all_scheduled_repairs(
                publisher,
                {
                    _CandleRepairKey(_SYMBOL, "1h", _at(120)),
                    _CandleRepairKey(_SYMBOL, "1h", _at(180)),
                    _CandleRepairKey(_SYMBOL, "4h", _at(0)),
                },
            )

            minutes = await repo.get_candles(
                _SYMBOL, "1m", _at(0), _at(239), ExchangeEnum.KRAKEN_FUTURES, None
            )
            assert len(minutes) == 240
            recovered = next(row for row in minutes if row["open_at"] == _at(178))
            assert (
                recovered["source"],
                recovered["high"],
                recovered["vwap"],
                recovered["trades"],
            ) == ("native", 120.0, None, None)
            four_hour = await repo.get_candles(
                _SYMBOL, "4h", _at(0), _at(0), ExchangeEnum.KRAKEN_FUTURES, None
            )
            assert len(four_hour) == 1
            assert (
                four_hour[0]["high"],
                four_hour[0]["volume"],
                four_hour[0]["vwap"],
                four_hour[0]["trades"],
                four_hour[0]["complete"],
            ) == (120.0, 239.0, None, None, True)
            hourly = await repo.get_candles(
                _SYMBOL, "1h", _at(120), _at(180), ExchangeEnum.KRAKEN_FUTURES, None
            )
            assert [row["open_at"] for row in hourly] == [_at(120), _at(180)]
            assert hourly[0]["high"] == 120.0 and hourly[0]["trades"] is None
            assert hourly[1]["volume"] == 60.0 and hourly[1]["vwap"] is None

            await catchup.run_pass()
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(240), frozenset())
            assert publisher._pending_candle_repairs == {}
            four_hour_again = await repo.get_candles(
                _SYMBOL, "4h", _at(0), _at(0), ExchangeEnum.KRAKEN_FUTURES, None
            )
            assert [row["public_id"] for row in four_hour_again] == [four_hour[0]["public_id"]]
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_false_zero_corrected_by_futures_ohlcv_while_true_zero_is_kept(
    tmp_path: Path,
) -> None:
    """Positive Futures Charts volume disproves a false zero while zero volume stays untouched.

    Given: Two flat synthesized zero minutes at 16:00 (actually traded) and 16:01 (quiet).
    When: ``correct_false_zero_candles_from_ohlcv`` runs in dry-run and write mode.
    Then: Only 16:00 is replaced with the native Charts row; 16:01 stays unchanged;
        empty batches return empty; non-1m rows are still refused.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        zeros = [
            _minute_row(
                instrument_id,
                _at(idx),
                {
                    "volume": 0.0,
                    "vwap": 100.0,
                    "trades": 0,
                    "source": "synthesized",
                    "timestamp": _at(idx + 1) + timedelta(seconds=5),
                },
            )
            for idx in (0, 1)
        ]
        await repo.upsert_candles(zeros)

        now = datetime.now(UTC)
        traded_native = _minute_row(
            instrument_id,
            _at(0),
            {
                "high": 105.0,
                "volume": 3.5,
                "vwap": None,
                "trades": None,
                "source": "native",
                "timestamp": now - timedelta(seconds=1),
            },
        )
        quiet_native = _minute_row(
            instrument_id,
            _at(1),
            {
                "volume": 0.0,
                "vwap": None,
                "trades": 0,
                "source": "native",
                "timestamp": now - timedelta(seconds=1),
            },
        )

        assert await repo.correct_false_zero_candles_from_ohlcv([]) == []
        dry = await repo.correct_false_zero_candles_from_ohlcv(
            [traded_native, quiet_native], dry_run=True
        )
        assert [row["open_at"] for row in dry] == [_at(0)]

        corrected = await repo.correct_false_zero_candles_from_ohlcv([traded_native, quiet_native])
        assert [row["open_at"] for row in corrected] == [_at(0)]
        stored = await repo.get_candles(
            _SYMBOL, "1m", _at(0), _at(1), ExchangeEnum.KRAKEN_FUTURES, None
        )
        assert (stored[0]["source"], stored[0]["high"], stored[0]["trades"]) == (
            "native",
            105.0,
            None,
        )
        assert stored[1]["source"] == "synthesized"

        bad_tf = cast(CandleUpsertRow, {**traded_native, "timeframe": "5m"})
        with pytest.raises(ValueError, match="not supported"):
            await repo.filter_missing_candles([bad_tf], allow_unknown_statistics=True)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_seeded_incomplete_publish_preserves_null_stats_and_zero_charts_keeps_vwap(
    tmp_path: Path,
) -> None:
    """Published repairs omit fabricated VWAP/trades, while zero-volume Charts rows keep VWAP.

    Given: Two 5m windows: one containing a traded Charts minute (vwap=None, trades=None)
        and one whose Charts minute had zero volume (vwap=None, trades=0).
    When: Non-historical repair publishes the first window and historical repair commits the second.
    Then: The first publishes and queues ``vwap=None, trades=None``, while the second
        preserves the exact real VWAP and trade count from the four traded minutes.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        rows_w1 = [
            _minute_row(instrument_id, _at(i), {"vwap": 100.0, "trades": 2}) for i in range(4)
        ] + [
            _minute_row(
                instrument_id,
                _at(4),
                {
                    "high": 110.0,
                    "volume": 2.0,
                    "vwap": None,
                    "trades": None,
                    "source": "native",
                },
            )
        ]
        rows_w2 = [
            _minute_row(instrument_id, _at(5 + i), {"vwap": 101.0, "trades": 3}) for i in range(4)
        ] + [
            _minute_row(
                instrument_id,
                _at(9),
                {"volume": 0.0, "vwap": None, "trades": 0, "source": "native"},
            )
        ]
        await repo.upsert_candles(rows_w1 + rows_w2)

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        publisher = _configured_publisher(repo, client, timeframes=["1m", "5m"])
        publisher._candle_aggregator = CandleAggregator(["5m"], forward_fill=False)
        published: list[tuple[str, object]] = []

        async def _capture(topic: str, message: object) -> str:
            published.append((topic, message))
            return "ok"

        with patch.object(publisher, "_publish_message", new=AsyncMock(side_effect=_capture)):
            key1 = _CandleRepairKey(_SYMBOL, "5m", _at(0))
            minutes1 = frozenset(_at(i) for i in range(5))
            publisher._schedule_seeded_incomplete_candle_repair_key(
                key1, minutes1, historical_only=False
            )
            assert (
                await publisher._repair_candle_key(key1, ExchangeEnum.KRAKEN_FUTURES, minutes1)
                is True
            )

        assert len(published) == 1
        assert getattr(published[0][1], "vwap") is None
        assert getattr(published[0][1], "trades") is None
        queued = publisher._candle_write_queue.get_nowait()
        assert queued["vwap"] is None and queued["trades"] is None

        key2 = _CandleRepairKey(_SYMBOL, "5m", _at(5))
        minutes2 = frozenset(_at(5 + i) for i in range(5))
        publisher._schedule_seeded_incomplete_candle_repair_key(
            key2, minutes2, historical_only=True
        )
        assert (
            await publisher._repair_candle_key(key2, ExchangeEnum.KRAKEN_FUTURES, minutes2) is True
        )
        stored_w2 = await repo.get_candles(
            _SYMBOL, "5m", _at(5), _at(5), ExchangeEnum.KRAKEN_FUTURES, None
        )
        assert len(stored_w2) == 1
        assert (stored_w2[0]["vwap"], stored_w2[0]["trades"]) == (101.0, 12)
    finally:
        await repo.engine.dispose()


def test_startup_liveness_guard_waits_for_tick_consumer_and_rebases_clocks() -> None:
    """Startup seeding does not trigger 60s liveness recovery before consumers start.

    Given: A Futures publisher whose ``_last_message_at`` is older than 60s during seeding.
    When: ``_check_feed_liveness`` runs before ``_tick_consumer_task`` exists, on the first
        tick after it exists, and again once stale.
    Then: Recovery never fires during seeding, clocks rebase on arming, and recovery
        delegates to the base guard afterwards.
    """
    publisher = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL])
    publisher._last_message_at = 0.0
    publisher._last_candle_msg_at = 0.0
    with patch(
        "snapper.messaging.publishers.base.MarketDataPublisherService._check_feed_liveness"
    ) as super_check:
        publisher._check_feed_liveness()
        assert publisher._startup_liveness_armed is False
        super_check.assert_not_called()

        publisher._tick_consumer_task = MagicMock()
        publisher._check_feed_liveness()
        assert publisher._startup_liveness_armed is True
        assert publisher._last_message_at > 0.0
        assert publisher._last_candle_msg_at > 0.0
        super_check.assert_not_called()

        publisher._check_feed_liveness()
        super_check.assert_called_once()


def test_futures_sdk_reconnect_notifies_registered_publisher() -> None:
    """SDK-internal Futures reconnects register with the publisher and fence synthesis.

    Given: A ConnectFuturesWebsocket initialized under ``_CURRENT_PUBLISHER`` pointing at
        a ``KrakenFuturesMarketDataPublisher`` with an open 4h bucket and catchup worker.
    When: ``_patched_futures_reconnect`` runs after the socket drops.
    Then: ``_on_sdk_reconnect_wait`` voids the open 4h bucket, resets the trade builder,
        marks trade streams awaiting replay, opens a minute feed break, and wakes catchup.
    """
    publisher = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL])
    client = MagicMock(spec=KrakenFuturesExchangeClient)
    client.subscription_health_snapshot.return_value = {
        ("trade", _PRODUCT): _SymbolEntry(
            channel="trade", symbol=_PRODUCT, status="confirmed", requested_at=1.0
        )
    }
    publisher._exchange_client = client
    agg = CandleAggregator(["4h"], forward_fill=False)
    agg.set_live_epoch(_at(0))
    agg.fold(_live_update(_at(0)))
    publisher._candle_aggregator = agg
    publisher._candle_catchup = MagicMock()
    publisher._minute_emitter = MagicMock()

    connector = ConnectFuturesWebsocket.__new__(ConnectFuturesWebsocket)
    connector.keep_alive = False
    connector.__dict__["_ConnectFuturesWebsocket__reconnect_num"] = 0
    connector.__dict__["_ConnectFuturesWebsocket__get_reconnect_wait"] = lambda _n: 0.0
    token = _CURRENT_PUBLISHER.set(publisher)
    try:
        with (
            patch.object(kraken_sdk_patches, "_ORIGINAL_FUTURES_INIT", return_value=None),
            patch(
                "snapper.messaging.publishers.kraken_futures.native_to_kraken_futures_ws",
                return_value=_PRODUCT,
            ),
        ):
            kraken_sdk_patches._patched_futures_init(connector)
            asyncio.run(kraken_sdk_patches._patched_futures_reconnect(connector))
    finally:
        _CURRENT_PUBLISHER.reset(token)
        reset_egress_pool()

    client.reset_trade_candle_epoch.assert_called_once()
    client.await_trade_replay.assert_called_once_with([_PRODUCT])
    publisher._candle_catchup.request.assert_called_once()
    publisher._minute_emitter.mark_feed_break.assert_called_once()
    assert _CandleRepairKey(_SYMBOL, "4h", _at(0)) in publisher._voided_candle_windows


@pytest.mark.asyncio
async def test_futures_client_closed_1m_candles_and_ws_helpers() -> None:
    """Exchange client fetches Charts 1m history, resets builder, and closes only public WS.

    Given: A ``KrakenFuturesExchangeClient`` with a mocked routed REST call, queued 1m bar,
        health tracker entry, and public WS client.
    When: ``get_closed_1m_candles``, ``trade_live_since``, ``await_trade_replay``,
        ``reset_trade_candle_epoch``, and ``disconnect_websocket`` are invoked.
    Then: Charts parameters match ``[from, to]``, returned candles validate cleanly,
        partial queue items are drained, and only the public WS closes.
    """
    client = KrakenFuturesExchangeClient()
    client._health_tracker.mark_pending("trade", _PRODUCT)
    client._health_tracker.mark_confirmed("trade", _PRODUCT)
    assert client.trade_live_since(_PRODUCT) is not None
    assert client.await_trade_replay([_PRODUCT]) == 1

    client._candle_queue.put_nowait(_live_update(_at(0)))
    client.reset_trade_candle_epoch()
    assert client._candle_queue.empty()

    ws_mock = MagicMock()
    ws_mock.close = AsyncMock()
    client._ws_client = ws_mock
    await client.disconnect_websocket()
    ws_mock.close.assert_awaited_once()
    assert client._ws_client is None
    await client.disconnect_websocket()

    captured: dict[str, object] = {}

    def _charts(params: dict[str, str | int]) -> dict[str, object]:
        captured.update(params)
        return {
            "candles": [
                {
                    "time": int(_at(0).timestamp()) * 1000,
                    "open": "100.0",
                    "high": "102.0",
                    "low": "99.0",
                    "close": "101.0",
                    "volume": "5.0",
                }
            ],
            "more_candles": False,
        }

    client._ccxt_client = SimpleNamespace(
        chartsGetPriceTypeSymbolInterval=_charts,
        urls={"api": {"charts": "https://futures.kraken.com/api/charts/"}},
    )

    async def _direct_dispatch(
        *,
        operation: str,
        kind: str,
        target: object,
        sync_call: object,
    ) -> object:
        assert operation == "closed_ohlc_catchup"
        assert kind == "public_read"
        assert target is not None
        assert callable(sync_call)
        return sync_call()

    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures."
            "native_to_kraken_futures_ws",
            return_value=_PRODUCT,
        ),
        patch.object(client, "_dispatch_routed_rest", side_effect=_direct_dispatch),
    ):
        candles = await client.get_closed_1m_candles(_SYMBOL, _at(0), _at(1))

    assert captured == {
        "symbol": _PRODUCT,
        "price_type": "trade",
        "interval": "1m",
        "from": int(_at(0).timestamp()),
        "to": int(_at(1).timestamp()) - 1,
    }
    assert len(candles) == 1
    assert (candles[0].high, candles[0].vwap, candles[0].trades) == (102.0, None, None)


def test_is_complete_historical_minute_unknown_statistics_rules() -> None:
    """Unknown VWAP and trades are accepted only when explicitly allowed.

    Given: Closed 1m rows with null, negative, or non-numeric VWAP/trades.
    When: ``is_complete_historical_minute`` runs with and without ``allow_unknown_statistics``.
    Then: Null stats pass only when allowed; negative or non-int stats always fail.
    """
    base: CandleRow = {
        "open_at": _at(0),
        "timeframe": "1m",
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 2.0,
        "vwap": None,
        "trades": None,
        "source": "native",
        "complete": True,
        "public_id": "cid",
        "timestamp": _at(1),
        "session_id": "s",
        "sequence_id": 1,
    }
    assert not is_complete_historical_minute(base, _at(2), allow_unknown_statistics=False)
    assert is_complete_historical_minute(base, _at(2), allow_unknown_statistics=True)

    neg_vwap = cast(CandleRow, {**base, "vwap": -1.0})
    assert not is_complete_historical_minute(neg_vwap, _at(2), allow_unknown_statistics=True)

    bool_trades = cast(CandleRow, {**base, "trades": True})
    assert not is_complete_historical_minute(bool_trades, _at(2), allow_unknown_statistics=True)

    assert complete_repair_windows([base], _at(0), _at(1), ["1m"], allow_unknown_statistics=True)


def test_futures_strategy_symbols_roster_and_void_filtering() -> None:
    """Strategy matching, catchup rosters, and void filters respect persistence policies.

    Given: A Futures publisher with explicit/wildcard rosters, persist policies, and unmapped pairs.
    When: Strategy membership, live-minute checks, catchup roster resolution, and voided
        recovery filtering run.
    Then: Unmapped and unpersisted pairs are excluded while valid persisted pairs are kept.
    """
    strategy_set = _KrakenFuturesStrategySymbols(
        symbols=frozenset({_SYMBOL}),
        prefixes=("market.kraken_futures.ETH-USD-PERP.candles.",),
    )
    assert _SYMBOL in strategy_set
    assert "ETH-USD-PERP" in strategy_set
    assert "DOGE-USD-PERP" not in strategy_set
    assert 123 not in strategy_set

    publisher = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL])
    assert publisher._allow_unknown_catchup_statistics() is True
    assert publisher._trade_minute_is_live(_SYMBOL, int(_at(0).timestamp())) is False
    assert publisher._refresh_catchup_strategy_symbols() is None

    client = MagicMock(spec=KrakenFuturesExchangeClient)
    client.trade_live_since.return_value = None
    publisher._exchange_client = client
    with patch(
        "snapper.messaging.publishers.kraken_futures.native_to_kraken_futures_ws",
        side_effect=lambda s: (
            _PRODUCT
            if s == _SYMBOL
            else ("PF_ETHUSD" if s == "ETH-USD-PERP" else (_ for _ in ()).throw(ValueError()))
        ),
    ):
        assert publisher._trade_minute_is_live(_SYMBOL, int(_at(0).timestamp())) is False
        assert publisher._trade_minute_is_live("BAD", int(_at(0).timestamp())) is False
        assert publisher._catchup_symbols([_SYMBOL, "BAD"]) == [_SYMBOL]

        policy = MagicMock()
        policy.iter_persisted_instruments.return_value = [
            (ExchangeEnum.KRAKEN_FUTURES, "*"),
            (ExchangeEnum.KRAKEN, "BTC-USD"),
        ]
        policy.should_persist.side_effect = lambda _ex, _dt, s: s == _SYMBOL
        publisher._persist_policy = policy
        with patch(
            "snapper.messaging.publishers.kraken_futures.get_available_kraken_futures_symbols",
            return_value=[_SYMBOL, "ETH-USD-PERP"],
        ):
            assert publisher._catchup_symbols(["*"]) == [_SYMBOL]

        publisher._recover_voided_candle_windows(
            [
                _CandleRepairKey("BAD", "1h", _at(0)),
                _CandleRepairKey("ETH-USD-PERP", "1h", _at(0)),
                _CandleRepairKey(_SYMBOL, "1h", _at(0)),
            ]
        )
        assert publisher._voided_candle_windows == {_CandleRepairKey(_SYMBOL, "1h", _at(0))}

    assert publisher._candle_repair_key_protected(_CandleRepairKey(_SYMBOL, "1h", _at(0)))
    assert not publisher._candle_repair_key_protected(
        _CandleRepairKey("ADA-USD-PERP", "1h", _at(0))
    )
    assert publisher._candle_repair_priority_symbols() is publisher._strategy_symbols
    assert publisher._catchup_strategy_priority([_SYMBOL], ()) == []
    concrete_policy = MagicMock()
    concrete_policy.iter_persisted_instruments.return_value = [
        (ExchangeEnum.KRAKEN_FUTURES, _SYMBOL),
    ]
    concrete_policy.should_persist.return_value = True
    publisher._persist_policy = concrete_policy
    with patch(
        "snapper.messaging.publishers.kraken_futures.native_to_kraken_futures_ws",
        return_value=_PRODUCT,
    ):
        assert publisher._catchup_symbols([_SYMBOL]) == [_SYMBOL]
    assert publisher._confirmed_trade_roster() == {}
    publisher._exchange_client = None
    assert publisher._confirmed_trade_roster() == {}


@pytest.mark.asyncio
async def test_futures_strategy_refresh_and_priority_backoff(
    tmp_path: Path,
) -> None:
    """Strategy lookup caches hits and backs off cleanly on DB failure.

    Given: A Futures publisher backed by an isolated SQLite repository.
    When: Strategy refresh succeeds, observes an in-flight task, then fails on DB error,
        and repair priority symbols are queried across refresh states.
    Then: Running strategy symbols are prioritized, failures back off cleanly, and
        already-voided seeded-incomplete keys are not duplicated.
    """
    repo, _ = await _init_repo(tmp_path)
    try:
        client = MagicMock(spec=KrakenFuturesExchangeClient)
        publisher = _configured_publisher(repo, client, timeframes=["1m"])
        with patch(
            "snapper.messaging.publishers.kraken_futures.list_running_strategy_inputs",
            new=AsyncMock(
                return_value=[
                    "market.kraken_futures.SOL-USD-PERP.candles.4h",
                    "market.kraken_futures.XRP-",
                ]
            ),
        ):
            await publisher._refresh_strategy_symbols()
            await publisher._refresh_strategy_symbols()
        assert "SOL-USD-PERP" in publisher._strategy_symbols
        assert publisher._catchup_strategy_priority(
            ["SOL-USD-PERP", "ADA-USD-PERP", "DOT-USD-PERP"], (_SYMBOL,)
        ) == ["SOL-USD-PERP"]

        in_flight: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        publisher._strategy_symbol_refresh_task = cast(asyncio.Task[None], in_flight)
        assert publisher._request_strategy_symbol_refresh() == math.inf
        publisher._strategy_symbol_refresh_task = None
        in_flight.cancel()

        with patch(
            "snapper.messaging.publishers.kraken_futures.list_running_strategy_inputs",
            new=AsyncMock(side_effect=RuntimeError("db down")),
        ):
            await publisher._refresh_strategy_symbols()
            await publisher._refresh_strategy_symbols()
            assert publisher._strategy_symbol_read_failed is True
            publisher._strategy_symbol_refresh_at = -math.inf
            assert publisher._candle_repair_priority_symbols() is publisher._strategy_symbols
            assert publisher._refresh_catchup_strategy_symbols() is not None
            await asyncio.gather(*list(publisher._recovery_tasks), return_exceptions=True)

        publisher._strategy_symbol_read_failed = False
        void_key = _CandleRepairKey(_SYMBOL, "5m", _at(0))
        publisher._voided_candle_windows.add(void_key)
        publisher._schedule_seeded_incomplete_candle_repair_key(void_key, frozenset({_at(0)}))
        publisher._strategy_symbol_refresh_at = math.inf
        assert publisher._candle_repair_priority_symbols() is publisher._strategy_symbols
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_futures_reconcile_guards_and_catchup_background_task(
    tmp_path: Path,
) -> None:
    """Reconciliation guards and background catchup task lifecycle handle edge cases.

    Given: A Futures publisher backed by an isolated SQLite repository.
    When: Reconciliation runs without an aggregator, without higher timeframes, and with
        native vs stale synthesized 5m rows, and extra background tasks start/stop.
    Then: Native higher-TF rows stay untouched, stale synthesized rows queue for repair,
        and the catchup task starts only when an exchange client is attached.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        stopped = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL])
        assert await stopped._start_extra_background_tasks([_SYMBOL]) == []

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        publisher = _configured_publisher(repo, client, timeframes=["1m"])
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(5), frozenset())
        publisher._candle_aggregator = CandleAggregator(["5m"], forward_fill=False)
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(5), frozenset())
        publisher.settings.timeframes = ["1m", "5m"]
        native_5m = _minute_row(instrument_id, _at(0), {"timeframe": "5m", "source": "native"})
        stale_synth = _minute_row(
            instrument_id, _at(5), {"timeframe": "5m", "source": "synthesized", "high": 999.0}
        )
        batch = [_minute_row(instrument_id, _at(i)) for i in range(10)] + [native_5m, stale_synth]
        await repo.upsert_candles(batch)
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(10), frozenset())
        assert _CandleRepairKey(_SYMBOL, "5m", _at(0)) not in publisher._pending_candle_repairs
        assert _CandleRepairKey(_SYMBOL, "5m", _at(5)) in publisher._pending_candle_repairs
        publisher._pending_candle_repairs.clear()
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(5), frozenset({_at(0)}))
        assert _CandleRepairKey(_SYMBOL, "5m", _at(0)) in publisher._pending_candle_repairs

        tasks = await publisher._start_extra_background_tasks([_SYMBOL])
        assert len(tasks) == 1
        publisher.running = False
        tasks[0].cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_liveness_recovery_preserves_quiet_contract_trade_ack() -> None:
    """Post-recovery synthesis suspension keeps fresh trade ACKs for quiet contracts.

    Given: A Futures publisher with a real client health tracker where quiet BTC-USD-PERP
        and active ETH-USD-PERP trade subscriptions were confirmed before a feed stall.
    When: ``_run_recovery_under_lock`` runs ``_attempt_liveness_recovery`` (rebuilding the
        socket), BTC-USD-PERP receives its fresh trade subscribe ACK on the rebuilt socket,
        and an ETH-USD-PERP ticker satisfies ``_await_recovery_progress``.
    Then: Pre-break ``live_since`` is cleared before socket rebuild, the post-recovery
        ``_suspend_candle_synthesis_across_break`` does not wipe the fresh BTC-USD-PERP
        ACK, BTC-USD-PERP stays eligible in ``_confirmed_trade_roster``, and
        ``MinuteCompletionEmitter`` emits a flat 1m bar on the next full minute.
    """
    publisher = KrakenFuturesMarketDataPublisher(symbols=[_SYMBOL, "ETH-USD-PERP"])
    publisher.running = True
    publisher._mark_trade_replay_pending()

    client = KrakenFuturesExchangeClient()
    publisher._exchange_client = client
    publisher._mark_trade_replay_pending()

    client._health_tracker.mark_pending("trade", _PRODUCT)
    client._health_tracker.mark_confirmed("trade", _PRODUCT)
    pre_break_live_since = client.trade_live_since(_PRODUCT)
    assert pre_break_live_since is not None

    saw_cleared_before_disconnect = False
    fresh_ack_time = _at(10).timestamp() + 15.0

    async def _disconnect() -> None:
        nonlocal saw_cleared_before_disconnect
        saw_cleared_before_disconnect = client.trade_live_since(_PRODUCT) is None

    async def _connect() -> None:
        with patch(
            "snapper.infrastructure.exchanges._subscription_health.time.time",
            return_value=fresh_ack_time,
        ):
            client._health_tracker.mark_confirmed("trade", _PRODUCT)
        publisher._last_message_at = 999999.0

    emitter = MinuteCompletionEmitter(
        roster=publisher._confirmed_trade_roster,
        enabled=lambda: True,
        settle_seconds=8.0,
    )
    publisher._minute_emitter = emitter
    publisher._last_message_at = 1.0

    with (
        patch.object(publisher, "_public_egress_wait_active", return_value=False),
        patch.object(client, "disconnect_websocket", new=AsyncMock(side_effect=_disconnect)),
        patch.object(client, "_ensure_ws_connected", new=AsyncMock(side_effect=_connect)),
        patch(
            "snapper.messaging.publishers.kraken_futures.kraken_futures_ws_to_native",
            return_value=_SYMBOL,
        ),
        patch(
            "snapper.messaging.publishers.minute_completion.time.time",
            return_value=_at(10).timestamp() + 20.0,
        ),
        patch(
            "snapper.messaging.publishers.base.datetime",
            wraps=datetime,
        ) as mock_base_dt,
    ):
        mock_base_dt.now.return_value = _at(10) + timedelta(seconds=20)
        await publisher._run_recovery_under_lock("silence")

    assert saw_cleared_before_disconnect is True
    assert client.trade_live_since(_PRODUCT) == fresh_ack_time
    with patch(
        "snapper.messaging.publishers.kraken_futures.kraken_futures_ws_to_native",
        return_value=_SYMBOL,
    ):
        assert publisher._confirmed_trade_roster() == {_SYMBOL: int(_at(11).timestamp())}
        assert emitter.due_flat_bars(_at(12).timestamp() + 8.0) == []
        for offset_s in range(0, 180, 4):
            emitter.observe_feed_frame(_at(11).timestamp() + offset_s)
        emitter.observe_real_bar(_live_update(_at(11)))
        due = emitter.due_flat_bars(_at(13).timestamp() + 8.0)
    assert [(bar.symbol, bar.interval_begin, bar.volume, bar.trades) for bar in due] == [
        (_SYMBOL, _at(12), 0.0, 0)
    ]


@pytest.mark.asyncio
async def test_restart_seed_at_window_boundary_preserves_unknown_vwap_and_trades(
    tmp_path: Path,
) -> None:
    """Restart seeding preserves null VWAP and trade counts on emitted higher-TF bars.

    Given: All 240 persisted 1m bars for 16:00-19:59 where minute 17:30 came from Charts
        catchup with positive volume, ``vwap=None``, and ``trades=None``.
    When: The publisher restarts at 20:00:15Z, seeds the 4h aggregator from DB, folds the
        20:00 live 1m bar, and publishes the emitted complete 16:00 4h bar.
    Then: Both the published ZMQ message and the queued durable 4h row retain
        ``vwap=None`` and ``trades=None`` alongside the exact OHLCV totals.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        charts_override: dict[str, object] = {
            "high": 125.0,
            "volume": 2.0,
            "vwap": None,
            "trades": None,
            "source": "native",
        }
        rows = [
            _minute_row(instrument_id, _at(idx), charts_override if idx == 90 else None)
            for idx in range(240)
        ]
        await repo.upsert_candles(rows)

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        publisher = _configured_publisher(repo, client, timeframes=["1m", "4h"])
        agg = CandleAggregator(["4h"], forward_fill=False)
        publisher._candle_aggregator = agg

        restart_now = _at(240) + timedelta(seconds=15)
        await publisher._seed_aggregator_from_db([_SYMBOL], ["4h"], restart_now)
        agg.set_live_epoch(restart_now)

        assert agg.fold(_live_update(_at(240))) == []
        emitted = agg.fold(_live_update(_at(241)))
        assert len(emitted) == 1
        tf_label, synth = emitted[0]
        assert tf_label == "4h"
        assert synth.interval_begin == _at(0)
        assert synth.complete is True

        published: list[tuple[str, object]] = []

        async def _capture(topic: str, message: object) -> str:
            published.append((topic, message))
            return "ok"

        with patch.object(publisher, "_publish_message", new=AsyncMock(side_effect=_capture)):
            await publisher._publish_synthesized_candle(synth, ExchangeEnum.KRAKEN_FUTURES, "4h")

        assert len(published) == 1
        msg = published[0][1]
        assert getattr(msg, "high") == 125.0
        assert getattr(msg, "volume") == 241.0
        assert getattr(msg, "vwap") is None
        assert getattr(msg, "trades") is None
        assert getattr(msg, "complete") is True

        queued = publisher._candle_write_queue.get_nowait()
        assert (queued["high"], queued["volume"], queued["vwap"], queued["trades"]) == (
            125.0,
            241.0,
            None,
            None,
        )
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_futures_catchup_runner_repairs_missing_4h_on_complete_1m_grid(
    tmp_path: Path,
) -> None:
    """Futures catchup repairs missing higher-TF bars even when 1m catchup writes zero rows.

    Given: An isolated SQLite repository containing all 240 complete 1m bars of 16:00-19:59
        (including Charts bars with null VWAP/trades) and no persisted 16:00 4h bar.
    When: A Futures ``KrakenCandleCatchup`` (``notify_unchanged=True``) runs ``run_pass``
        with zero 1m inserts/corrections, and a Spot policy (``notify_unchanged=False``)
        runs on the same complete 1m grid; plus ``_commit_chunks`` finishes with zero
        acknowledged changes under both policies.
    Then: The Futures catchup schedules and commits the missing 16:00 4h candle with exact
        OHLCV and null stats, while the Spot policy keeps its no-op behavior.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        charts_override: dict[str, object] = {
            "high": 115.0,
            "volume": 2.0,
            "vwap": None,
            "trades": None,
            "source": "native",
        }
        rows = [
            _minute_row(instrument_id, _at(idx), charts_override if idx == 200 else None)
            for idx in range(240)
        ]
        await repo.upsert_candles(rows)

        rest_candles = [
            FuturesClosedCandle(
                symbol=_SYMBOL,
                open=100.0,
                high=115.0 if idx == 200 else 100.0,
                low=100.0,
                close=100.0,
                volume=2.0 if idx == 200 else 1.0,
                interval_begin=_at(idx),
                vwap=None,
                trades=None,
            )
            for idx in range(180, 240)
        ]
        client = MagicMock(spec=KrakenFuturesExchangeClient)
        client.get_closed_1m_candles = AsyncMock(return_value=rest_candles)

        publisher = _configured_publisher(repo, client, timeframes=["1m", "4h"])
        publisher._candle_aggregator = CandleAggregator(["4h"], forward_fill=False)

        spot_committed = AsyncMock()
        spot_catchup = KrakenCandleCatchup(
            repo,
            client,
            CatchupCallbacks(
                symbols=lambda: [_SYMBOL],
                resolve=publisher._ensure_instrument,
                committed=spot_committed,
                active=lambda: True,
                tracker=publisher._tracker,
                clock=lambda: _at(241),
            ),
            CatchupPolicy(priority_symbols=(_SYMBOL,), allow_unknown_statistics=True),
        )
        await spot_catchup.run_pass()
        spot_committed.assert_not_awaited()

        futures_catchup = KrakenCandleCatchup(
            repo,
            client,
            CatchupCallbacks(
                symbols=lambda: [_SYMBOL],
                resolve=publisher._ensure_instrument,
                committed=publisher._reconcile_catchup_repairs,
                active=lambda: True,
                tracker=publisher._tracker,
                clock=lambda: _at(241),
            ),
            CatchupPolicy(
                priority_symbols=(_SYMBOL,),
                allow_unknown_statistics=True,
                notify_unchanged=True,
            ),
        )
        await futures_catchup.run_pass()
        await _run_all_scheduled_repairs(publisher, {_CandleRepairKey(_SYMBOL, "4h", _at(0))})

        four_hour = await repo.get_candles(
            _SYMBOL, "4h", _at(0), _at(0), ExchangeEnum.KRAKEN_FUTURES, None
        )
        assert len(four_hour) == 1
        assert (
            four_hour[0]["high"],
            four_hour[0]["volume"],
            four_hour[0]["vwap"],
            four_hour[0]["trades"],
            four_hour[0]["complete"],
        ) == (115.0, 241.0, None, None, True)

        empty_insert_committed = AsyncMock()
        raced_futures = KrakenCandleCatchup(
            repo,
            client,
            CatchupCallbacks(
                symbols=lambda: [_SYMBOL],
                resolve=publisher._ensure_instrument,
                committed=empty_insert_committed,
                active=lambda: True,
                tracker=publisher._tracker,
                insert_missing=AsyncMock(return_value=[]),
            ),
            CatchupPolicy(
                priority_symbols=(_SYMBOL,),
                allow_unknown_statistics=True,
                notify_unchanged=True,
            ),
        )
        await raced_futures._commit_chunks(_SYMBOL, _at(180), _at(240), iter([([rows[-1]], [])]))
        empty_insert_committed.assert_awaited_once_with(_SYMBOL, _at(180), _at(240), frozenset())

        raced_spot_committed = AsyncMock()
        raced_spot = KrakenCandleCatchup(
            repo,
            client,
            CatchupCallbacks(
                symbols=lambda: [_SYMBOL],
                resolve=publisher._ensure_instrument,
                committed=raced_spot_committed,
                active=lambda: True,
                tracker=publisher._tracker,
                insert_missing=AsyncMock(return_value=[]),
            ),
            CatchupPolicy(priority_symbols=(_SYMBOL,), allow_unknown_statistics=True),
        )
        await raced_spot._commit_chunks(_SYMBOL, _at(180), _at(240), iter([([rows[-1]], [])]))
        raced_spot_committed.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_futures_unchanged_catchup_skips_recheck_until_new_close_or_historical_1m_commit(
    tmp_path: Path,
) -> None:
    """Unchanged Futures catchup passes avoid redundant reads until history closes or commits.

    Given: A Futures publisher with complete 1m and matching synthesized 5m/15m history.
    When: Unchanged catchup reconciles across identical and 1-minute advancing ticks,
        a live 1m bar commits beyond the closed frontier, a new 5m window closes,
        and finally a historical 1m bar commits inside the cached 5m window.
    Then: Unchanged intra-window passes execute zero DB reads, the new 5m boundary reads
        only the newly closed 5m timeframe, live post-frontier commits preserve earlier clean
        bounds, and historical 1m commits invalidate affected timeframes cleanly.
    """
    repo, instrument_id = await _init_repo(tmp_path)
    try:
        rows = [_minute_row(instrument_id, _at(idx)) for idx in range(25)]
        rows.extend(
            [
                _minute_row(
                    instrument_id,
                    _at(begin_min),
                    {"timeframe": "5m", "source": "synthesized", "volume": 5.0, "trades": 5},
                )
                for begin_min in (0, 5, 10, 15, 20)
            ]
        )
        rows.append(
            _minute_row(
                instrument_id,
                _at(0),
                {"timeframe": "15m", "source": "synthesized", "volume": 15.0, "trades": 15},
            )
        )
        await repo.upsert_candles(rows)

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        publisher = _configured_publisher(repo, client, timeframes=["1m", "5m", "15m"])
        publisher._candle_aggregator = CandleAggregator(["5m", "15m"], forward_fill=False)
        publisher._instrument_id_to_symbol[instrument_id] = _SYMBOL

        with patch.object(repo, "get_candles", wraps=repo.get_candles) as wrapped_reads:
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(16), frozenset())
            first_pass_calls = wrapped_reads.await_count
            assert first_pass_calls == 3

            wrapped_reads.reset_mock()
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(16), frozenset())
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(1), _at(17), frozenset())
            publisher._mark_candle_writes_committed([rows[20]])
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(2), _at(18), frozenset())
            wrapped_reads.assert_not_awaited()

            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(2), _at(20), frozenset())
            assert [call.args[1] for call in wrapped_reads.await_args_list] == ["1m", "5m"]
            assert wrapped_reads.await_args_list[0].args[2] == _at(15)

            wrapped_reads.reset_mock()
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(2), _at(21), frozenset())
            wrapped_reads.assert_not_awaited()

            publisher._mark_candle_writes_committed([rows[14]])
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(2), _at(21), frozenset())
            assert [call.args[1] for call in wrapped_reads.await_args_list] == ["1m", "5m", "15m"]
    finally:
        await repo.engine.dispose()


async def _futures_world(
    tmp_path: Path, missing: set[int]
) -> tuple[SQLAlchemyRepository, str, KrakenFuturesMarketDataPublisher]:
    """Create a 20-minute Futures world optionally omitting selected minutes."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    repo, instrument = await _init_repo(tmp_path)
    await repo.upsert_candles(
        [_minute_row(instrument, _at(i)) for i in range(20) if i not in missing]
    )
    publisher = _configured_publisher(
        repo, MagicMock(spec=KrakenFuturesExchangeClient), timeframes=["1m", "5m"]
    )
    publisher._candle_aggregator = CandleAggregator(["5m"], forward_fill=False)
    publisher._instrument_id_to_symbol[instrument] = _SYMBOL
    return repo, instrument, publisher


async def _attempt_single_repair(
    publisher: KrakenFuturesMarketDataPublisher, key: _CandleRepairKey
) -> None:
    """Run one repair group execution directly for ``key``."""
    pending = publisher._pending_candle_repairs[key]
    await publisher._run_candle_repair_groups(
        ([[(key, pending.required_sequence, pending.expected_source_minutes)]], [], []),
        ExchangeEnum.KRAKEN_FUTURES,
        10,
    )


@pytest.mark.asyncio
async def test_failed_repair_window_is_rediscovered_on_next_unchanged_pass(
    tmp_path: Path,
) -> None:
    """A queued repair window is never marked clean and is rediscovered if attempts exhaust.

    Given: A complete 5m grid with a missing higher-timeframe row and transient DB failure.
    When: An unchanged catchup pass queues the repair, retries exhaust until dropped, and a
        subsequent unchanged pass runs.
    Then: The dropped window is immediately queued again instead of staying cached clean.
    """
    key = _CandleRepairKey(_SYMBOL, "5m", _at(5))
    repo, _, publisher = await _futures_world(tmp_path, set())
    try:
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert key in publisher._pending_candle_repairs
        with patch.object(
            publisher,
            "_persist_historical_candle_rows",
            AsyncMock(side_effect=RuntimeError("database away")),
        ):
            for _ in range(200):
                if key not in publisher._pending_candle_repairs:
                    break
                publisher._pending_candle_repairs[key].last_repair_round = -1
                await _attempt_single_repair(publisher, key)
        assert key not in publisher._pending_candle_repairs
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert key in publisher._pending_candle_repairs
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_concurrent_1m_commit_while_catchup_reads_prevents_stale_clean_cache(
    tmp_path: Path,
) -> None:
    """A 1m commit completing during a catchup read prevents caching stale clean state.

    Given: One minute missing before a catchup read starts, while the missing minute is
        committed and acknowledged mid-read alongside pre-populated higher-TF rows.
    When: The catchup pass finishes with the pre-commit snapshot and another unchanged pass runs.
    Then: The window is not cached as clean and the next pass queues the repair.
    """
    key = _CandleRepairKey(_SYMBOL, "5m", _at(5))
    repo, instrument, publisher = await _futures_world(tmp_path, {7})
    try:
        await repo.upsert_candles(
            [
                _minute_row(
                    instrument,
                    _at(begin_min),
                    {"timeframe": "5m", "source": "synthesized", "volume": 5.0},
                )
                for begin_min in (0, 10, 15)
            ]
        )
        real = repo.get_candles
        done: list[int] = []

        async def read(
            symbol: str, timeframe: str, *args: object, **kwargs: object
        ) -> list[CandleRow]:
            """Commit missing minute 7 during the first 1m read."""
            rows = await real(symbol, timeframe, *args, **kwargs)
            if not done and timeframe == "1m":
                done.append(1)
                row = _minute_row(instrument, _at(7))
                await repo.upsert_candles([row])
                publisher._mark_candle_writes_committed([row])
            return rows

        with patch.object(repo, "get_candles", side_effect=read):
            await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert (_SYMBOL, ("5m", _at(0))) not in {
            (s, k) for s, m in publisher._catchup_clean_windows.items() for k in m
        }
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert key in publisher._pending_candle_repairs
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_external_writer_1m_commit_and_timed_out_catchup_insert_are_discovered(
    tmp_path: Path,
) -> None:
    """Out-of-band 1m writes and post-commit timed-out catchup writes still heal on catchup.

    Given: An incomplete 5m window whose missing minute later arrives either via an external
        process write or a catchup commit that timed out before signalling changes.
    When: A subsequent unchanged catchup pass runs.
    Then: Because incomplete windows were never cached clean, the new minute is detected
        and the 5m window queues for repair.
    """
    key = _CandleRepairKey(_SYMBOL, "5m", _at(5))
    repo, instrument, publisher = await _futures_world(tmp_path, {7})
    try:
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        await repo.upsert_candles([_minute_row(instrument, _at(7))])
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert key in publisher._pending_candle_repairs
    finally:
        await repo.engine.dispose()

    repo2, _, publisher2 = await _futures_world(tmp_path / "timeout_case", {7})
    try:
        client = MagicMock(spec=KrakenFuturesExchangeClient)
        client.get_closed_1m_candles = AsyncMock(
            return_value=[
                FuturesClosedCandle(
                    symbol=_SYMBOL,
                    open=100.0,
                    high=100.0,
                    low=100.0,
                    close=100.0,
                    volume=1.0,
                    interval_begin=_at(i),
                    vwap=None,
                    trades=None,
                )
                for i in range(20)
            ]
        )
        await publisher2._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        real = repo2.insert_missing_candles
        slow = [True]

        async def insert(rows: list[CandleUpsertRow], **kwargs: object) -> list[CandleUpsertRow]:
            """Commit the missing minute then exceed attempt_seconds."""
            inserted = await real(rows, **kwargs)
            if slow.pop() if slow else False:
                await asyncio.sleep(30)
            return inserted

        worker = KrakenCandleCatchup(
            repo2,
            client,
            CatchupCallbacks(
                symbols=lambda: [_SYMBOL],
                resolve=publisher2._ensure_instrument,
                committed=publisher2._reconcile_catchup_repairs,
                active=lambda: True,
                tracker=publisher2._tracker,
                clock=lambda: _at(20),
            ),
            CatchupPolicy(
                priority_symbols=(_SYMBOL,),
                allow_unknown_statistics=True,
                notify_unchanged=True,
                attempt_seconds=1.0,
                history_minutes=20,
                priority_history_minutes=20,
            ),
        )
        with patch.object(repo2, "insert_missing_candles", side_effect=insert):
            await worker.run_pass()
            stored = await repo2.get_candles(
                _SYMBOL, "1m", _at(7), _at(7), ExchangeEnum.KRAKEN_FUTURES, None
            )
            assert len(stored) == 1
            await worker.run_pass()
            await worker.run_pass()
        assert key in publisher2._pending_candle_repairs
    finally:
        await repo2.engine.dispose()


@pytest.mark.asyncio
async def test_parked_repair_wakes_when_unchanged_catchup_reads_complete_grid_and_ttl_expires(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Complete-grid unchanged catchup wakes parked repairs and clean TTL expires at 10m.

    Given: A parked missing-source repair whose missing minute is later written externally,
        and a verified clean window cached with a 10m TTL.
    When: An unchanged catchup pass runs after the external write, and when the clock
        advances past the clean TTL after an external HTF row deletion.
    Then: The parked repair wakes immediately into ``_due_candle_repair_groups``, and the
        expired clean window re-checks storage on the next unchanged pass.
    """
    key = _CandleRepairKey(_SYMBOL, "5m", _at(5))
    repo, instrument, publisher = await _futures_world(tmp_path, {7})
    try:
        minutes = frozenset(_at(5) + timedelta(minutes=i) for i in range(5))
        publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
        await _attempt_single_repair(publisher, key)
        assert publisher._pending_candle_repairs[key].waiting_for_source is True

        await repo.upsert_candles([_minute_row(instrument, _at(7))])
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert publisher._pending_candle_repairs[key].waiting_for_source is False
        assert key in {
            entry[0] for group in publisher._due_candle_repair_groups().values() for entry in group
        }

        now_clock = [1000.0]
        monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: now_clock[0])
        await repo.upsert_candles(
            [
                _minute_row(
                    instrument,
                    _at(begin_min),
                    {"timeframe": "5m", "source": "synthesized", "volume": 5.0, "trades": 5},
                )
                for begin_min in (0, 5, 10, 15)
            ]
        )
        publisher._pending_candle_repairs.clear()
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert ("5m", _at(5)) in publisher._catchup_clean_windows[_SYMBOL]

        now_clock[0] += 800.0
        await repo.upsert_candles(
            [
                _minute_row(
                    instrument,
                    _at(5),
                    {"timeframe": "5m", "source": "synthesized", "close": 123.0, "volume": 5.0},
                )
            ]
        )
        await publisher._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())
        assert key in publisher._pending_candle_repairs
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_restart_rediscovery_within_horizon_and_exact_three_attempt_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Restart rediscovery recovers bounded windows with a fresh three-attempt budget.

    Given: A publisher with a parked 5m repair (minute 7 missing) and an older parked hole
        outside the next bounded startup horizon, plus a non-seeded 3-attempt exact repair.
    When: Slow 10-12m fallback checks fire before external minute 7 commits, and when a
        fresh publisher starts against the same SQLite database and runs bounded catchup.
    Then: The 3-attempt exact repair survives multiple 10-12m slow checks until source
        commits, restart rediscovery schedules the in-horizon window with 3 fresh attempts,
        and older holes outside the bounded lookback are left for manual backfill.
    """
    now_clock = [1000.0]
    monkeypatch.setattr("snapper.messaging.publishers.base.monotonic", lambda: now_clock[0])
    repo, instrument = await _init_repo(tmp_path)
    try:
        rows_1m = [_minute_row(instrument, _at(i)) for i in range(-120, 20) if i not in (-113, 7)]
        await repo.upsert_candles(rows_1m)

        client = MagicMock(spec=KrakenFuturesExchangeClient)
        pub1 = _configured_publisher(repo, client, timeframes=["1m", "5m"])
        pub1._candle_aggregator = CandleAggregator(["5m"], live_epoch=_at(-200), forward_fill=True)
        pub1._instrument_id_to_symbol[instrument] = _SYMBOL

        recent_key = _CandleRepairKey(_SYMBOL, "5m", _at(5))
        older_key = _CandleRepairKey(_SYMBOL, "5m", _at(-115))
        pub1._set_pending_candle_repair(
            recent_key, _PendingCandleRepair(expected_minute_count=5, historical_only=True)
        )
        pub1._set_pending_candle_repair(
            older_key, _PendingCandleRepair(expected_minute_count=5, historical_only=True)
        )
        await _attempt_single_repair(pub1, recent_key)
        await _attempt_single_repair(pub1, older_key)
        assert pub1._pending_candle_repairs[recent_key].waiting_for_source is True

        for _ in range(4):
            now_clock[0] = pub1._pending_candle_repairs[recent_key].recovery_retry_at + 1.0
            await _attempt_single_repair(pub1, recent_key)
            assert recent_key in pub1._pending_candle_repairs
            assert pub1._pending_candle_repairs[recent_key].attempts == 1

        await repo.upsert_candles(
            [_minute_row(instrument, _at(-113)), _minute_row(instrument, _at(7))]
        )

        pub2 = _configured_publisher(repo, client, timeframes=["1m", "5m"])
        pub2._candle_aggregator = CandleAggregator(["5m"], forward_fill=False)
        pub2._instrument_id_to_symbol[instrument] = _SYMBOL
        await pub2._reconcile_catchup_repairs(_SYMBOL, _at(0), _at(20), frozenset())

        assert recent_key in pub2._pending_candle_repairs
        assert pub2._pending_candle_repairs[recent_key].attempts == 0
        assert older_key not in pub2._pending_candle_repairs
        await _attempt_single_repair(pub2, recent_key)
        assert recent_key not in pub2._pending_candle_repairs
    finally:
        await repo.engine.dispose()
