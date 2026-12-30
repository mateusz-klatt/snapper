"""Tests for Kraken WS v2 instrument frame parsing, overflow tracking, and scoped catalog."""

from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import aclosing
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    KrakenSpotListingObserver,
)
from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    KrakenSpotListingStateStore,
)
from snapper.application.updaters.symbols.kraken_spot_listing_observer import ListingEventKind
from snapper.infrastructure.exchanges.implementations import kraken as exchange
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentInbox
from snapper.infrastructure.exchanges.kraken_instrument_feed import ScopedCatalogDecodeError
from snapper.infrastructure.exchanges.kraken_instrument_feed import parse_kraken_instrument_frame
from snapper.infrastructure.exchanges.kraken_instrument_feed import parse_scoped_rest_catalog
from snapper.infrastructure.exchanges.kraken_instrument_feed import scoped_catalog_result


def test_parse_kraken_instrument_frame_preserves_snapshot_and_update_boundaries() -> None:
    """Preserve frame type, assets, and pairs.

    Given: Valid ``snapshot`` and ``update`` Kraken v2 instrument payloads plus
        malformed envelopes.
    When: ``parse_kraken_instrument_frame`` decodes each payload.
    Then: Valid envelopes preserve ``frame_type``, assets, pairs, reconnect epoch,
        and overflow counts while invalid envelopes return ``None``.
    """
    ts = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    snapshot = parse_kraken_instrument_frame(
        {
            "channel": "instrument",
            "type": "snapshot",
            "data": {
                "assets": [
                    {"id": "BTC", "status": "enabled", "altname": "XBT", "aclass": "currency"},
                    {"asset": "SOL", "status": "enabled", "decimals": 9},
                ],
                "pairs": [
                    {"symbol": "BTC/USD", "base": "BTC", "quote": "USD", "status": "online"},
                    {"symbol": "SOL/EUR", "status": "post_only"},
                ],
            },
        },
        observed_at=ts,
        reconnect_epoch=2,
        overflow_count_before=1,
    )

    assert snapshot is not None
    assert snapshot.frame_type == "snapshot"
    assert snapshot.observed_at == ts
    assert snapshot.reconnect_epoch == 2
    assert snapshot.overflow_count_before == 1
    assert [a.asset_id for a in snapshot.assets] == ["BTC", "SOL"]
    assert snapshot.assets[0].altname == "XBT"
    assert snapshot.assets[1].precision == 9
    assert [p.symbol for p in snapshot.pairs] == ["BTC/USD", "SOL/EUR"]
    assert snapshot.pairs[1].base == "SOL"
    assert snapshot.pairs[1].quote == "EUR"

    update = parse_kraken_instrument_frame(
        {
            "channel": "instrument",
            "type": "update",
            "data": {"pairs": [{"symbol": "NEW/USD", "base": "NEW", "quote": "USD"}]},
        }
    )
    assert update is not None
    assert update.frame_type == "update"
    assert update.assets == ()
    assert len(update.pairs) == 1

    asset_only = parse_kraken_instrument_frame(
        {
            "channel": "instrument",
            "type": "update",
            "data": {"assets": [{"id": "NEW", "status": "enabled"}]},
        }
    )
    assert asset_only is not None
    assert len(asset_only.assets) == 1
    assert asset_only.pairs == ()

    assert (
        parse_kraken_instrument_frame({"channel": "ticker", "type": "update", "data": {}}) is None
    )
    assert (
        parse_kraken_instrument_frame({"channel": "instrument", "type": "other", "data": {}})
        is None
    )
    assert (
        parse_kraken_instrument_frame({"channel": "instrument", "type": "update", "data": []})
        is None
    )


def test_parse_scoped_rest_catalog_normalizes_rest_assets_and_pairs() -> None:
    """Decode targeted ``public/Assets`` and ``public/AssetPairs`` responses cleanly.

    Given: Scoped REST mappings containing REST-specific numeric and fee fields.
    When: ``parse_scoped_rest_catalog`` normalizes them.
    Then: Asset and pair records preserve identity and class without interpreting REST fees.
    """
    ts = datetime(2026, 12, 28, 12, 5, tzinfo=UTC)
    scoped = parse_scoped_rest_catalog(
        assets_result={
            "NEW": {"aclass": "currency", "altname": "NEW", "decimals": 8, "status": "enabled"},
        },
        pairs_result={
            "NEWUSD": {
                "wsname": "NEW/USD",
                "base": "NEW",
                "quote": "USD",
                "aclass_base": "currency",
                "aclass_quote": "currency",
                "status": "online",
                "tick_size": "0.0001",
                "fees": [[0, 0.26]],
            },
            "RAWPAIR": {"base": "ABC", "quote": "USD", "status": "online"},
        },
        observed_at=ts,
        queried_pairs=("NEW/USD",),
        queried_assets=("NEW",),
    )

    assert scoped.observed_at == ts
    assert scoped.queried_pairs == ("NEW/USD",)
    assert scoped.queried_assets == ("NEW",)
    assert [a.asset_id for a in scoped.assets] == ["NEW"]
    assert [p.symbol for p in scoped.pairs] == ["NEW/USD", "RAWPAIR"]


@pytest.mark.asyncio
async def test_kraken_client_routes_scoped_catalog_reads() -> None:
    """Use public-read routing and preserve failure versus a successful empty result.

    Given: A mocked routed REST dispatcher and scoped candidate assets and pairs.
    When: The client requests the candidate catalog and later receives malformed results.
    Then: Only candidate public reads are sent, and a malformed result raises a decode error.
    """
    client = KrakenExchangeClient()
    dispatched: list[tuple[str, str]] = []

    async def fake_dispatch(
        *,
        operation: str,
        kind: str,
        target: object,
        sync_call: object,
    ) -> dict[str, object]:
        dispatched.append((operation, kind))
        assert callable(sync_call)
        return cast(dict[str, object], sync_call())

    ccxt_mock = MagicMock()
    ccxt_mock.publicGetAssetPairs.return_value = {
        "result": {
            "NEWUSD": {
                "wsname": "NEW/USD",
                "base": "NEW",
                "quote": "USD",
                "aclass_base": "currency",
                "aclass_quote": "currency",
                "status": "online",
            }
        }
    }
    ccxt_mock.publicGetAssets.return_value = {
        "result": {"NEW": {"aclass": "currency", "altname": "NEW", "status": "enabled"}}
    }
    client._ccxt_client = ccxt_mock
    client._dispatch_routed_rest = AsyncMock(side_effect=fake_dispatch)

    scoped = await client.fetch_scoped_catalog(
        pairs=["NEW/USD", "NEW/USD", "  "],
        assets=["NEW", ""],
    )

    assert dispatched == [
        ("scoped_spot_asset_pairs", "public_read"),
        ("scoped_spot_assets", "public_read"),
    ]
    ccxt_mock.publicGetAssetPairs.assert_called_once_with({"pair": "NEW/USD"})
    ccxt_mock.publicGetAssets.assert_called_once_with({"asset": "NEW"})
    assert [p.symbol for p in scoped.pairs] == ["NEW/USD"]
    assert [a.asset_id for a in scoped.assets] == ["NEW"]

    empty = await client.fetch_scoped_catalog(pairs=[], assets=[])
    assert empty.pairs == ()
    assert empty.assets == ()

    ccxt_mock.publicGetAssetPairs.return_value = {"result": None}
    ccxt_mock.publicGetAssets.return_value = {"result": None}
    with pytest.raises(ScopedCatalogDecodeError):
        await client.fetch_scoped_catalog(pairs=["NEW/USD"], assets=["NEW"])
    with pytest.raises(ScopedCatalogDecodeError):
        await client.fetch_scoped_catalog(pairs=[], assets=["NEW"])


@pytest.mark.parametrize(
    "data",
    [
        {},
        {"assets": [{"id": "BTC"}], "pairs": None},
        {"assets": [], "pairs": [{"symbol": "BTC/USD"}]},
        {"assets": None, "pairs": [{"symbol": "BTC/USD"}]},
        {"assets": ["bad"], "pairs": [{"symbol": "BTC/USD"}]},
        {"assets": [{"id": " "}], "pairs": [{"symbol": "BTC/USD"}]},
        {"assets": [{"precision": "bad"}], "pairs": [{"symbol": "BTC/USD"}]},
        {"assets": [{"id": "BTC"}], "pairs": ["bad"]},
        {"assets": [{"id": "BTC"}], "pairs": [{"symbol": " "}]},
        {"assets": [{"id": "BTC"}], "pairs": [{"symbol": 123}]},
        {"assets": [{"id": "BTC"}], "pairs": [{"symbol": "NOSLASH"}]},
        {"assets": [{"id": "BTC"}], "pairs": [{"symbol": "NOSLASH", "base": "BTC"}]},
    ],
)
def test_incomplete_or_corrupt_snapshot_is_not_a_baseline(data: dict[str, object]) -> None:
    """Reject missing and corrupt snapshot records before reconciliation.

    Given: An instrument snapshot with a missing or invalid record.
    When: The frame parser decodes the snapshot.
    Then: The parser rejects the entire frame so it cannot change the baseline.
    """
    assert (
        parse_kraken_instrument_frame({"channel": "instrument", "type": "snapshot", "data": data})
        is None
    )


@pytest.mark.parametrize(
    ("assets", "pairs"),
    [
        ({"BAD": "bad"}, {}),
        ({"BAD": {"decimals": "bad"}}, {}),
        ({}, {"BAD": "bad"}),
        ({}, {"BAD": {"status": "online"}}),
        ({}, {"BAD": {"wsname": "BAD/USD"}}),
    ],
)
def test_invalid_rest_records_do_not_confirm_absence(
    assets: dict[str, object], pairs: dict[str, object]
) -> None:
    """Reject scoped catalog rows whose identities or status cannot be decoded.

    Given: A scoped response carrying a malformed asset or pair record.
    When: The REST projection reads the result.
    Then: The invalid response raises a decode error before it can establish absence.
    """
    with pytest.raises(ScopedCatalogDecodeError):
        parse_scoped_rest_catalog(
            assets_result=assets,
            pairs_result=pairs,
            observed_at=datetime.now(UTC),
            queried_pairs=("BAD/USD",),
            queried_assets=("BAD",),
        )


def test_unsuccessful_rest_response_cannot_prove_absence() -> None:
    """Distinguish a valid empty result from a malformed or unsuccessful reply.

    Given: Successful empty, malformed and error responses.
    When: The public REST result is extracted.
    Then: Only the successful empty object returns an empty catalog.
    """
    assert scoped_catalog_result({"error": [], "result": {}}) == {}
    for response in (
        None,
        {},
        {"error": ["unknown pair"], "result": {}},
        {"error": False, "result": {}},
    ):
        with pytest.raises(ScopedCatalogDecodeError):
            scoped_catalog_result(response)


def _message(base: str, *, frame_type: str = "snapshot") -> dict[str, object]:
    """Build one public message with a complete snapshot when requested."""
    return {
        "channel": "instrument",
        "type": frame_type,
        "data": {
            "assets": [{"id": base}],
            "pairs": [{"symbol": f"{base}/USD", "status": "online"}],
        },
    }


@pytest.mark.asyncio
async def test_overflow_reopens_only_observer_socket_and_requests_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Discard the old queue and get a new live snapshot through a public subscribe.

    Given: An isolated public observer and an existing legacy socket.
    When: A burst fills the observer queue before its consumer resumes.
    Then: The observer resubscribes for a new snapshot without touching the legacy socket.
    """
    client = KrakenExchangeClient()
    legacy_ws = MagicMock()
    client._ws_client = legacy_ws
    inboxes: list[Callable[[object], Awaitable[None]]] = []
    sockets: list[MagicMock] = []
    snapshots = iter(
        (
            _message("BTC"),
            {
                "channel": "instrument",
                "type": "snapshot",
                "data": {
                    "assets": [{"id": "BTC"}, {"id": "ETH"}],
                    "pairs": [
                        {"symbol": "ETH/USD", "status": "online"},
                        {"symbol": "BTC/USD", "status": "online"},
                    ],
                },
            },
        )
    )
    observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "listings.json"),
        catalog_fetcher=client,
    )
    client._ccxt_client = MagicMock()
    client._dispatch_routed_rest = AsyncMock(
        side_effect=[
            {"result": {"ETHUSD": {"wsname": "ETH/USD", "status": "online"}}},
            {"result": {"ETH": {"aclass": "currency"}}},
        ]
    )

    def build_public_socket(*, callback: Callable[[object], Awaitable[None]]) -> MagicMock:
        inboxes.append(callback)

        async def venue_subscribe(*, params: dict[str, object], req_id: int) -> None:
            assert params == {
                "channel": "instrument",
                "snapshot": True,
                "include_tokenized_assets": False,
            }
            assert req_id == 42
            await callback({"channel": "status"})
            await callback(next(snapshots))

        ws = MagicMock(
            start=AsyncMock(),
            close=AsyncMock(),
            subscribe=AsyncMock(side_effect=venue_subscribe),
            exception_occur=False,
        )
        sockets.append(ws)
        return ws

    async def start_public(
        start: Callable[[], Awaitable[None]], *, exchange: str, timeout_s: float
    ) -> None:
        assert exchange == "kraken"
        assert timeout_s > 0
        await start()

    monkeypatch.setattr(exchange, "start_kraken_ws", start_public)
    monkeypatch.setattr(exchange, "SpotWSClient", build_public_socket)
    async with aclosing(client.subscribe_instrument_envelopes(req_id=42)) as stream:
        first = await anext(stream)
        assert first.pairs[0].symbol == "BTC/USD"
        await observer.process_frame(first)
        await inboxes[0](_message("BTC", frame_type="update"))
        update = await anext(stream)
        assert update.frame_type == "update"
        assert await observer.process_frame(update) == []
        for _ in range(70):
            await inboxes[0](_message("LOST", frame_type="update"))
        assert first.overflow_count_before == 0
        recovery = await anext(stream)
        assert recovery.frame_type == "snapshot"
        assert recovery.pairs[0].symbol == "ETH/USD"
        assert recovery.overflow_count_before == 1
        assert recovery.reconnect_epoch == first.reconnect_epoch + 1
        events = await observer.process_frame(recovery)
        assert any(event.kind == ListingEventKind.RECOVERY_RECONCILED for event in events)
        assert set(observer.state.assets) == {"BTC", "ETH"}
        assert observer.state.assets["ETH"].first_tradable_at == recovery.observed_at
        sockets[0].close.assert_awaited_once()
    sockets[1].close.assert_awaited_once()
    assert legacy_ws.mock_calls == []
    assert client._raw_instrument_queue.empty()


@pytest.mark.asyncio
async def test_legacy_feed_does_not_open_an_observer_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep legacy instrument subscribers on the original raw-feed path.

    Given: A legacy subscriber with no instrument envelope observer.
    When: An instrument frame is handled and the legacy stream reads the pair.
    Then: The pair reaches the legacy subscriber without opening an observer socket.
    """
    client = KrakenExchangeClient()
    legacy = MagicMock(exception_occur=False, subscribe=AsyncMock())
    legacy.__aenter__.return_value = legacy
    client._ws_client = legacy
    client._ensure_ws_connected = AsyncMock()
    factory = MagicMock()
    monkeypatch.setattr(exchange, "SpotWSClient", factory)
    await client._handle_instrument_data(_message("BTC"))
    stream = client._subscribe_instruments_impl(raw=True)
    assert (await anext(stream))["symbol"] == "BTC/USD"
    legacy.exception_occur = True
    with pytest.raises(StopAsyncIteration):
        await anext(stream)
    factory.assert_not_called()


@pytest.mark.asyncio
async def test_inbox_rejects_deltas_without_snapshot_and_invalidates_on_reconnect() -> None:
    """Only complete snapshot-led observations survive a socket generation.

    Given: Updates before a snapshot and a subsequent connection-status message.
    When: The consumer reads instrument frames across these boundaries.
    Then: Only complete snapshot-led observations from the current connection are yielded.
    """
    inbox = KrakenInstrumentInbox(1, 0)
    await inbox.receive([])
    await inbox.receive(_message("BTC", frame_type="update"))
    assert [frame async for frame in inbox.frames(lambda: False)] == []

    inbox = KrakenInstrumentInbox(2, 0)
    await inbox.receive({"channel": "status"})
    await inbox.receive(_message("BTC"))
    async with aclosing(inbox.frames(lambda: False)) as stream:
        assert (await anext(stream)).frame_type == "snapshot"
        await inbox.receive(_message("ETH", frame_type="update"))
        assert (await anext(stream)).frame_type == "update"
        await inbox.receive({"channel": "status"})
        with pytest.raises(StopAsyncIteration):
            await anext(stream)


@pytest.mark.parametrize("terminal", [False, True])
@pytest.mark.asyncio
async def test_observer_socket_closes_after_bad_snapshot_or_connection_failure(
    monkeypatch: pytest.MonkeyPatch, terminal: bool
) -> None:
    """Close the observer socket after invalid evidence or a connection failure.

    Given: A public socket with an invalid first snapshot or a terminal failure.
    When: The isolated session attempts to read it and ordinary close fails.
    Then: No frame is yielded and forced cleanup applies only to that socket.
    """
    client = KrakenExchangeClient()
    inbox = KrakenInstrumentInbox(1, 0)
    await inbox.receive({"channel": "instrument", "type": "snapshot", "data": {}})
    socket = MagicMock(
        start=AsyncMock(),
        subscribe=AsyncMock(),
        close=AsyncMock(side_effect=TimeoutError),
        exception_occur=terminal,
    )
    force_close = AsyncMock()
    monkeypatch.setattr(exchange, "SpotWSClient", MagicMock(return_value=socket))
    monkeypatch.setattr(exchange, "start_kraken_ws", AsyncMock())
    monkeypatch.setattr(exchange, "force_close_ws_client", force_close)

    session = client._instrument_envelope_session(inbox, {"channel": "instrument"}, None)
    if terminal:
        with pytest.raises(ConnectionError, match="observation connection lost"):
            await anext(session)
    else:
        with pytest.raises(StopAsyncIteration):
            await anext(session)
    force_close.assert_awaited_once_with(socket)
