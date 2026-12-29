"""Tests for Kraken WS v2 instrument frame parsing, overflow tracking, and scoped catalog."""

import asyncio
from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_instrument_feed import parse_kraken_instrument_frame
from snapper.infrastructure.exchanges.kraken_instrument_feed import parse_scoped_rest_catalog


def test_parse_kraken_instrument_frame_preserves_snapshot_and_update_boundaries() -> None:
    """Preserve frame type, assets, pairs, and invalid-entry filtering.

    Given: Valid ``snapshot`` and ``update`` Kraken v2 instrument payloads plus
        malformed envelopes and entries.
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
                    {"id": "   "},
                    "not-a-dict",
                    {"precision": "bad-int"},
                ],
                "pairs": [
                    {"symbol": "BTC/USD", "base": "BTC", "quote": "USD", "status": "online"},
                    {"symbol": "SOL/EUR", "status": "post_only"},
                    {"symbol": "NOSLASH", "status": "online"},
                    {"symbol": "   "},
                    {"symbol": 123},
                    "not-a-dict",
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

    Given: Scoped REST mappings containing valid entries and malformed non-mapping entries.
    When: ``parse_scoped_rest_catalog`` normalizes them.
    Then: Valid asset and pair records preserve ``wsname`` and ``aclass`` metadata while
        malformed entries are skipped without failing recovery.
    """
    ts = datetime(2026, 12, 28, 12, 5, tzinfo=UTC)
    scoped = parse_scoped_rest_catalog(
        assets_result={
            "NEW": {"aclass": "currency", "altname": "NEW", "decimals": 8, "status": "enabled"},
            "BROKEN": "ignored",
            "BAD": {"precision": "invalid"},
        },
        pairs_result={
            "NEWUSD": {
                "wsname": "NEW/USD",
                "base": "NEW",
                "quote": "USD",
                "aclass_base": "currency",
                "aclass_quote": "currency",
                "status": "online",
            },
            "RAWPAIR": {"base": "ABC", "quote": "USD", "status": "online"},
            "BROKEN_PAIR": "ignored",
            "BAD_PAIR": {"symbol": "NOBASE"},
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
async def test_kraken_client_tracks_envelope_overflow_and_fetches_scoped_catalog() -> None:
    """Track explicit envelope overflows and route scoped catalog reads through egress.

    Given: A ``KrakenExchangeClient`` with a 1-slot instrument envelope queue and a
        mocked routed REST dispatch.
    When: Two instrument frames arrive before consumption and ``fetch_scoped_catalog``
        runs for one pair and one asset.
    Then: The overflow counter increments explicitly on queue wrap, the envelope stream
        yields the preserved frame, and scoped REST requests query only the requested
        pair/asset through ``_dispatch_routed_rest``.
    """
    client = KrakenExchangeClient()
    client._instrument_envelope_queue = asyncio.Queue(maxsize=2)
    client._instrument_reconnect_epoch = 3

    await client._handle_instrument_data(
        {
            "channel": "instrument",
            "type": "snapshot",
            "data": {
                "pairs": [{"symbol": "BTC/USD", "base": "BTC", "quote": "USD", "status": "online"}]
            },
        }
    )
    await client._handle_instrument_data(
        {
            "channel": "instrument",
            "type": "update",
            "data": {
                "pairs": [{"symbol": "ETH/USD", "base": "ETH", "quote": "USD", "status": "online"}]
            },
        }
    )
    await client._handle_instrument_data(
        {
            "channel": "instrument",
            "type": "update",
            "data": {
                "pairs": [{"symbol": "NEW/USD", "base": "NEW", "quote": "USD", "status": "online"}]
            },
        }
    )
    await client._handle_instrument_data({"channel": "instrument", "type": "unknown", "data": {}})

    assert client._instrument_envelope_overflows == 1
    first_retained = client._instrument_envelope_queue.get_nowait()
    assert first_retained.frame_type == "update"
    assert first_retained.reconnect_epoch == 3
    assert first_retained.overflow_count_before == 1
    assert first_retained.pairs[0].symbol == "ETH/USD"
    latest = client._instrument_envelope_queue.get_nowait()
    assert latest.frame_type == "update"
    assert latest.reconnect_epoch == 3
    assert latest.overflow_count_before == 1
    assert latest.pairs[0].symbol == "NEW/USD"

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
    malformed = await client.fetch_scoped_catalog(pairs=["NEW/USD"], assets=["NEW"])
    assert malformed.pairs == ()
    assert malformed.assets == ()


@pytest.mark.asyncio
async def test_subscribe_instrument_envelopes_yields_frames_and_handles_timeouts() -> None:
    """Yield decoded instrument envelopes via ``subscribe_instrument_envelopes``.

    Given: A mocked WebSocket client whose ``subscribe`` call is observed and an
        envelope queue pre-loaded with one frame after an initial idle timeout.
    When: ``subscribe_instrument_envelopes`` iterates over the channel.
    Then: Subscription requests ``channel="instrument"`` with ``include_tokenized_assets``
        forwarded, and the intact frame is yielded cleanly.
    """
    client = KrakenExchangeClient()
    subscribed_params: list[tuple[dict[str, object], int | None]] = []

    class _FakeWs:
        exception_occur = False

        async def __aenter__(self) -> _FakeWs:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def subscribe(self, *, params: dict[str, object], req_id: int | None = None) -> None:
            subscribed_params.append((params, req_id))

    fake_ws = _FakeWs()
    client._ws_client = fake_ws
    client._ensure_ws_connected = AsyncMock()

    async def _push_soon() -> None:
        await asyncio.sleep(0.15)
        await client._handle_instrument_data(
            {
                "channel": "instrument",
                "type": "snapshot",
                "data": {
                    "pairs": [
                        {"symbol": "BTC/USD", "base": "BTC", "quote": "USD", "status": "online"}
                    ]
                },
            }
        )
        fake_ws.exception_occur = True

    feeder = asyncio.create_task(_push_soon())
    received = []
    async for frame in client.subscribe_instrument_envelopes(
        req_id=42, include_tokenized_assets=False
    ):
        received.append(frame)
    await feeder

    assert subscribed_params == [
        ({"channel": "instrument", "snapshot": True, "include_tokenized_assets": False}, 42)
    ]
    assert len(received) == 1
    assert received[0].frame_type == "snapshot"
    assert received[0].pairs[0].symbol == "BTC/USD"
